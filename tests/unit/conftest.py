"""Фикстуры юнит-тестов.

Юнит-тесты не поднимают ни брокер, ни сеть: Kafka подменяется заглушками,
SQLite живёт в tmp_path. Весь набор отрабатывает за считаные секунды.
"""
import sys
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest
from aiokafka.errors import KafkaConnectionError

# Тесты лежат вне пакетов publisher/indexer — добавляем корень репозитория,
# чтобы импорты вида `from publisher.app...` работали при любом cwd.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from indexer.app.config import Settings as IndexerSettings  # noqa: E402
from indexer.app.index_store import IndexStore  # noqa: E402
from publisher.app.config import Settings as PublisherSettings  # noqa: E402
from publisher.app.outbox import OutboxRelay  # noqa: E402
from publisher.app.storage import ArticleStorage  # noqa: E402


class FakeKafkaProducer:
    """Продюсер-заглушка для publisher.

    Умеет «лежать» и избирательно отвергать конкретные сообщения — причём
    заданным типом ошибки, потому что релей принимает решение об отбраковке
    именно по типу.
    """

    def __init__(self) -> None:
        self.sent: list[tuple[UUID, str]] = []
        self.down = False
        # (подстрока payload, чем падать)
        self.failure: tuple[str, Exception] | None = None

    async def publish_article_published(self, article_id: UUID, payload: str) -> None:
        if self.down:
            raise KafkaConnectionError("broker is down")
        if self.failure and self.failure[0] in payload:
            raise self.failure[1]
        self.sent.append((article_id, payload))

    def fail_on(self, payload_substring: str, error: Exception) -> None:
        self.failure = (payload_substring, error)

    def recover(self) -> None:
        self.down = False
        self.failure = None


class FakeDLQProducer:
    """aiokafka-продюсер под DLQPublisher — подменяет только сам транспорт,
    так что формирование заголовков остаётся боевым."""

    def __init__(self) -> None:
        self.sent: list[SimpleNamespace] = []

    async def send_and_wait(self, topic, value=None, key=None, headers=None):
        self.sent.append(SimpleNamespace(topic=topic, value=value, key=key, headers=headers))


class FakeDLQPublisher:
    """Заглушка DLQ целиком — для тестов консьюмера, которым важен сам факт
    отбраковки, а не устройство DLQ-сообщения."""

    def __init__(self) -> None:
        self.sent: list[SimpleNamespace] = []

    async def send(self, message, reason: str) -> None:
        self.sent.append(SimpleNamespace(message=message, reason=reason))


def kafka_record(value: bytes | None, offset: int = 0, key: bytes = b"k"):
    """Минимальный дублёр aiokafka.ConsumerRecord — консьюмеру от него нужны
    только эти поля."""
    return SimpleNamespace(
        topic="article.published", partition=0, offset=offset, key=key, value=value
    )


@pytest.fixture
def publisher_settings() -> PublisherSettings:
    # Быстрый тик, чтобы тесты не ждали дефолтных двух секунд.
    return PublisherSettings(outbox_poll_interval_seconds=0.05, outbox_batch_size=100)


@pytest.fixture
def indexer_settings() -> IndexerSettings:
    return IndexerSettings(consumer_max_attempts=3, consumer_retry_backoff_seconds=0.01)


@pytest.fixture
async def storage(tmp_path: Path):
    store = ArticleStorage(str(tmp_path / "publisher.db"))
    await store.connect()
    yield store
    await store.close()


@pytest.fixture
async def index_store(tmp_path: Path):
    store = IndexStore(str(tmp_path / "indexer.db"))
    await store.connect()
    yield store
    await store.close()


@pytest.fixture
def fake_kafka() -> FakeKafkaProducer:
    return FakeKafkaProducer()


@pytest.fixture
async def relay(storage, fake_kafka, publisher_settings):
    """Запущенный outbox-релей поверх фейкового брокера."""
    r = OutboxRelay(storage, fake_kafka, publisher_settings)
    await r.start()
    yield r
    await r.stop()
