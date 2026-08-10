"""Консьюмер indexer'а: решение о том, что считать необрабатываемым.

Проверяется _process — обработка одного сообщения. Устройство самого
DLQ-сообщения сюда не входит, это забота DLQPublisher (см.
test_dlq_publisher.py). Сам цикл getmany/commit покрывается
интеграционными тестами: подменять там aiokafka значило бы тестировать
заглушку, а не поведение.
"""
from uuid import uuid4

import pytest

from indexer.app.consumer import ArticleIndexerConsumer
from indexer.app.models import ArticlePublishedEvent
from tests.unit.conftest import FakeDLQPublisher, kafka_record


def _payload(article_id=None, version=1, title="Kafka", body="offsets") -> bytes:
    return ArticlePublishedEvent(
        article_id=article_id or uuid4(),
        version=version,
        title=title,
        body=body,
        author="petr",
    ).model_dump_json().encode("utf-8")


@pytest.fixture
def dlq() -> FakeDLQPublisher:
    return FakeDLQPublisher()


@pytest.fixture
def consumer(index_store, indexer_settings, dlq):
    return ArticleIndexerConsumer(indexer_settings, index_store, dlq)


class TestHappyPath:
    async def test_valid_message_is_indexed(self, consumer, index_store):
        await consumer._process(kafka_record(_payload(title="Kafka")))
        assert len(await index_store.search("kafka", 10)) == 1

    async def test_counters_after_successful_indexing(self, consumer):
        await consumer._process(kafka_record(_payload()))
        stats = consumer.stats
        assert (stats.consumed, stats.indexed, stats.skipped, stats.dlq) == (1, 1, 0, 0)
        assert stats.last_event_at is not None


class TestIdempotency:
    async def test_duplicate_is_counted_as_skipped_not_indexed(self, consumer):
        payload = _payload()
        await consumer._process(kafka_record(payload, offset=0))
        await consumer._process(kafka_record(payload, offset=1))

        stats = consumer.stats
        assert (stats.consumed, stats.indexed, stats.skipped, stats.dlq) == (2, 1, 1, 0)

    async def test_duplicate_leaves_single_index_entry(self, consumer, index_store):
        payload = _payload(title="Kafka")
        await consumer._process(kafka_record(payload, offset=0))
        await consumer._process(kafka_record(payload, offset=1))
        assert len(await index_store.search("kafka", 10)) == 1


class TestPoisonedMessages:
    @pytest.mark.parametrize(
        "value, case",
        [
            (b"{not json at all", "битый JSON"),
            (b'{"foo": 1}', "валидный JSON не по контракту"),
            (b"", "пустое тело"),
            (None, "value=None"),
            ('{"article_id": "не-uuid", "version": 1}'.encode(), "нечитаемый article_id"),
        ],
    )
    async def test_unprocessable_message_goes_straight_to_dlq(self, consumer, dlq, value, case):
        await consumer._process(kafka_record(value))
        assert consumer.stats.dlq == 1, case
        assert len(dlq.sent) == 1, case

    async def test_original_message_is_handed_to_dlq_untouched(self, consumer, dlq):
        record = kafka_record(b"{broken", offset=7, key=b"some-key")
        await consumer._process(record)
        assert dlq.sent[0].message is record

    async def test_dlq_is_given_a_reason(self, consumer, dlq):
        await consumer._process(kafka_record(b"{broken"))
        assert dlq.sent[0].reason
        assert consumer.stats.last_error == dlq.sent[0].reason

    async def test_poisoned_message_is_not_retried(self, consumer, index_store, monkeypatch):
        """Битый payload валиднее со второй попытки не станет — ретраи тут
        только задерживают весь консьюмер."""
        calls = []
        monkeypatch.setattr(
            index_store, "apply_event", lambda event: calls.append(event)
        )
        await consumer._process(kafka_record(b"{broken"))
        assert calls == []

    async def test_consumer_keeps_working_after_poison(self, consumer, index_store):
        await consumer._process(kafka_record(b"{broken", offset=0))
        await consumer._process(kafka_record(_payload(title="Живой"), offset=1))

        assert consumer.stats.dlq == 1
        assert consumer.stats.indexed == 1
        assert len(await index_store.search("живой", 10)) == 1


class TestRetries:
    async def test_transient_failure_is_retried_then_dlq(self, consumer, index_store, monkeypatch):
        attempts = {"n": 0}

        async def flaky(event):
            attempts["n"] += 1
            raise RuntimeError("boom")

        monkeypatch.setattr(index_store, "apply_event", flaky)
        await consumer._process(kafka_record(_payload()))

        assert attempts["n"] == 3  # consumer_max_attempts из фикстуры
        assert consumer.stats.dlq == 1

    async def test_recovering_before_the_last_attempt_avoids_dlq(
        self, consumer, index_store, monkeypatch
    ):
        attempts = {"n": 0}
        original = index_store.apply_event

        async def flaky_once(event):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise RuntimeError("transient")
            return await original(event)

        monkeypatch.setattr(index_store, "apply_event", flaky_once)
        await consumer._process(kafka_record(_payload(title="Kafka")))

        assert consumer.stats.dlq == 0
        assert consumer.stats.indexed == 1
        assert len(await index_store.search("kafka", 10)) == 1
