"""Outbox-релей: доставка, порядок, недоступный брокер и отбраковка."""
import asyncio

from aiokafka.errors import KafkaConnectionError, MessageSizeTooLargeError

from publisher.app.models import ArticleCreate, ArticlePublishedEvent, ArticleUpdate
from publisher.app.outbox import OutboxRelay
from publisher.app.storage import ArticleStorage

# Тик релея в фикстуре — 50мс; даём заведомый запас на несколько итераций.
SETTLE = 0.25


def _create(title="Kafka", body="offsets", author="petr") -> ArticleCreate:
    return ArticleCreate(title=title, body=body, author=author)


def _versions(fake_kafka) -> list[int]:
    return [ArticlePublishedEvent.model_validate_json(p).version for _, p in fake_kafka.sent]


class TestDelivery:
    async def test_notify_delivers_event(self, storage, relay, fake_kafka):
        article = await storage.create(_create())
        relay.notify()
        await asyncio.sleep(SETTLE)

        assert len(fake_kafka.sent) == 1
        assert fake_kafka.sent[0][0] == article.article_id

    async def test_row_is_deleted_only_after_ack(self, storage, relay, fake_kafka):
        await storage.create(_create())
        relay.notify()
        await asyncio.sleep(SETTLE)
        assert await storage.count_pending_events() == 0

    async def test_stats_reflect_progress(self, storage, relay):
        await storage.create(_create())
        relay.notify()
        await asyncio.sleep(SETTLE)

        stats = await relay.stats()
        assert stats.relay_running is True
        assert stats.published == 1
        assert stats.pending == 0
        assert stats.last_error is None

    async def test_drains_queue_larger_than_batch(self, storage, fake_kafka, publisher_settings):
        """Пачка меньше очереди — _drain должен вычерпать всё за несколько проходов."""
        publisher_settings.outbox_batch_size = 2
        relay = OutboxRelay(storage, fake_kafka, publisher_settings)
        for i in range(5):
            await storage.create(_create(title=f"t{i}"))

        await relay.start()
        try:
            await asyncio.sleep(SETTLE)
            assert len(fake_kafka.sent) == 5
            assert await storage.count_pending_events() == 0
        finally:
            await relay.stop()

    async def test_stop_marks_relay_stopped(self, storage, fake_kafka, publisher_settings):
        relay = OutboxRelay(storage, fake_kafka, publisher_settings)
        await relay.start()
        await relay.stop()
        assert (await relay.stats()).relay_running is False


class TestBrokerUnavailable:
    async def test_write_succeeds_while_broker_is_down(self, storage, relay, fake_kafka):
        fake_kafka.down = True
        article = await storage.create(_create())
        relay.notify()
        await asyncio.sleep(SETTLE)

        # Статья записана, событие ждёт своего часа — путь запроса от брокера
        # не зависит.
        assert await storage.get(article.article_id) is not None
        assert await storage.count_pending_events() == 1
        assert fake_kafka.sent == []

    async def test_relay_stays_alive_and_reports_error(self, storage, relay, fake_kafka):
        fake_kafka.down = True
        await storage.create(_create())
        relay.notify()
        await asyncio.sleep(SETTLE)

        stats = await relay.stats()
        assert stats.relay_running is True
        assert "ConnectionError" in (stats.last_error or "")

    async def test_recovers_without_restart(self, storage, relay, fake_kafka):
        fake_kafka.down = True
        await storage.create(_create())
        relay.notify()
        await asyncio.sleep(SETTLE)

        fake_kafka.down = False
        await asyncio.sleep(SETTLE)

        assert len(fake_kafka.sent) == 1
        assert await storage.count_pending_events() == 0
        assert (await relay.stats()).last_error is None


class TestOrdering:
    async def test_failure_mid_batch_does_not_let_later_events_overtake(
        self, storage, fake_kafka, publisher_settings
    ):
        """Если брокер не принял v2, то v3 не должна уехать раньше неё —
        иначе индекс применил бы версии в неверном порядке."""
        article = await storage.create(_create(title="v1"))
        await storage.update(article.article_id, ArticleUpdate(title="v2", body="b", author="a"))
        await storage.update(article.article_id, ArticleUpdate(title="v3", body="b", author="a"))

        fake_kafka.fail_on('"title":"v2"', KafkaConnectionError("broker unreachable"))
        relay = OutboxRelay(storage, fake_kafka, publisher_settings)
        await relay.start()
        try:
            await asyncio.sleep(SETTLE)
            assert _versions(fake_kafka) == [1]
            assert await storage.count_pending_events() == 2

            fake_kafka.recover()
            await asyncio.sleep(SETTLE)
            assert _versions(fake_kafka) == [1, 2, 3]
        finally:
            await relay.stop()


class TestDeadLettering:
    """Событие, которое брокер не примет никогда, не должно блокировать
    очередь — иначе одна статья-переросток парализует весь publisher."""

    async def test_oversized_event_is_dead_lettered_and_queue_moves_on(
        self, storage, fake_kafka, publisher_settings
    ):
        blocked = await storage.create(_create(title="Переросток"))
        await storage.create(_create(title="Обычная"))
        fake_kafka.fail_on('"title":"Переросток"', MessageSizeTooLargeError("too big"))

        relay = OutboxRelay(storage, fake_kafka, publisher_settings)
        await relay.start()
        try:
            await asyncio.sleep(SETTLE)

            titles = [ArticlePublishedEvent.model_validate_json(p).title for _, p in fake_kafka.sent]
            assert titles == ["Обычная"], "следующая статья не проехала мимо отбракованной"
            assert await storage.count_pending_events() == 0
            assert await storage.count_failed_events() == 1
        finally:
            await relay.stop()

        assert blocked is not None

    async def test_dead_lettered_event_is_reported_in_stats(
        self, storage, fake_kafka, publisher_settings
    ):
        await storage.create(_create(title="Переросток"))
        fake_kafka.fail_on('"title":"Переросток"', MessageSizeTooLargeError("too big"))

        relay = OutboxRelay(storage, fake_kafka, publisher_settings)
        await relay.start()
        try:
            await asyncio.sleep(SETTLE)
            stats = await relay.stats()
            assert stats.failed == 1
            assert stats.pending == 0
            assert "MessageSizeTooLargeError" in (stats.last_error or "")
        finally:
            await relay.stop()

    async def test_broker_outage_never_dead_letters(
        self, storage, fake_kafka, publisher_settings
    ):
        """Авария брокера — не вина события: попытки не считаются, иначе
        десятиминутный простой выбросил бы всю очередь."""
        publisher_settings.outbox_max_attempts = 2
        await storage.create(_create())
        fake_kafka.down = True

        relay = OutboxRelay(storage, fake_kafka, publisher_settings)
        await relay.start()
        try:
            await asyncio.sleep(SETTLE * 3)  # заведомо больше двух тиков
            assert await storage.count_failed_events() == 0
            assert await storage.count_pending_events() == 1

            fake_kafka.recover()
            await asyncio.sleep(SETTLE)
            assert len(fake_kafka.sent) == 1
        finally:
            await relay.stop()

    async def test_unknown_error_is_dead_lettered_after_attempt_limit(
        self, storage, fake_kafka, publisher_settings
    ):
        """Непредвиденная ошибка не должна превращаться в вечную блокировку."""
        publisher_settings.outbox_max_attempts = 2
        await storage.create(_create(title="Странная"))
        await storage.create(_create(title="Обычная"))
        fake_kafka.fail_on('"title":"Странная"', RuntimeError("что-то пошло не так"))

        relay = OutboxRelay(storage, fake_kafka, publisher_settings)
        await relay.start()
        try:
            await asyncio.sleep(SETTLE * 3)
            assert await storage.count_failed_events() == 1
            titles = [ArticlePublishedEvent.model_validate_json(p).title for _, p in fake_kafka.sent]
            assert titles == ["Обычная"]
        finally:
            await relay.stop()


class TestRecovery:
    async def test_picks_up_events_left_by_a_crashed_process(
        self, tmp_path, fake_kafka, publisher_settings
    ):
        """Имитация kill -9: статья записана, релей не успел ничего отправить."""
        db_path = str(tmp_path / "crashed.db")
        crashed = ArticleStorage(db_path)
        await crashed.connect()
        await crashed.create(_create(title="Осиротевшая"))
        await crashed.close()

        restarted = ArticleStorage(db_path)
        await restarted.connect()
        assert await restarted.count_pending_events() == 1

        # start() будит релей сам — notify() здесь никто не вызывает.
        relay = OutboxRelay(restarted, fake_kafka, publisher_settings)
        await relay.start()
        try:
            await asyncio.sleep(SETTLE)
            assert len(fake_kafka.sent) == 1
            assert await restarted.count_pending_events() == 0
        finally:
            await relay.stop()
            await restarted.close()
