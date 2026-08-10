"""Отравленные сообщения: путь в DLQ и живучесть консьюмера.

Проверяем главное свойство из ТЗ — одно необрабатываемое сообщение не
должно вставать поперёк всего консьюмера.
"""
import pytest

from tests.conftest import unique_word
from tests.integration.conftest import (
    TOPIC,
    publish_article,
    search,
    wait_until,
)

pytestmark = pytest.mark.integration


async def _drain_dlq_for(dlq_reader, marker: bytes, timeout: float = 30.0):
    """Ищет в DLQ сообщение, содержащее marker. Возвращает сам ConsumerRecord."""

    async def poll():
        batches = await dlq_reader.getmany(timeout_ms=500)
        for messages in batches.values():
            for message in messages:
                if message.value and marker in message.value:
                    return message
        return None

    return await wait_until(poll, timeout=timeout, interval=0.0)


async def test_malformed_json_lands_in_dlq(producer, dlq_reader):
    marker = unique_word().encode("utf-8")
    garbage = b'{"broken json ' + marker

    await producer.send_and_wait(TOPIC, value=garbage, key=b"poison")

    message = await _drain_dlq_for(dlq_reader, marker)
    assert message is not None, "битое сообщение не доехало до DLQ"
    assert message.value == garbage, "в DLQ payload должен лежать как есть"


async def test_dlq_message_carries_origin_headers(producer, dlq_reader):
    marker = unique_word().encode("utf-8")
    await producer.send_and_wait(TOPIC, value=b'{"broken ' + marker, key=b"poison")

    message = await _drain_dlq_for(dlq_reader, marker)
    assert message is not None
    headers = dict(message.headers)
    assert headers["x-original-topic"].decode() == TOPIC
    assert headers["x-error-reason"], "причина отбраковки не проставлена"


async def test_valid_json_violating_contract_lands_in_dlq(producer, dlq_reader):
    marker = unique_word().encode("utf-8")
    # Синтаксически корректный JSON, но не событие article.published.
    payload = b'{"totally": "different", "marker": "' + marker + b'"}'

    await producer.send_and_wait(TOPIC, value=payload, key=b"poison")

    assert await _drain_dlq_for(dlq_reader, marker) is not None, (
        "payload не по контракту должен уходить в DLQ"
    )


async def test_consumer_survives_poison_and_keeps_indexing(producer, publisher, indexer):
    """Сообщение, которое невозможно обработать, не блокирует консьюмер."""
    await producer.send_and_wait(TOPIC, value=b"{completely broken", key=b"poison")

    health = await indexer.get("/health")
    assert health.status_code == 200, "консьюмер лёг на отравленном сообщении"

    word = unique_word()
    await publish_article(publisher, title=f"После отравы {word}")

    hits = await wait_until(lambda: search(indexer, word))
    assert hits, "после отравленного сообщения индексация встала"


async def test_dlq_counter_is_exposed_in_health(producer, indexer):
    before = (await indexer.get("/health")).json()["consumer"]["dlq"]
    await producer.send_and_wait(TOPIC, value=b"{broken again", key=b"poison")

    after = await wait_until(lambda: _dlq_grew(indexer, before))
    assert after, "счётчик dlq в /health не вырос"


async def _dlq_grew(indexer, previous: int):
    stats = (await indexer.get("/health")).json()["consumer"]
    return stats if stats["dlq"] > previous else None
