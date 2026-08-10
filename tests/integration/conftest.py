"""Обвязка интеграционных тестов.

Тесты работают с уже поднятым контуром как с чёрным ящиком: ходят в оба
сервиса по HTTP и в брокер напрямую. Никакого кода publisher/indexer они
не импортируют — проверяется в том числе проводка docker-сети и конфигов,
а не только питоновские объекты.

Если контур не поднят, набор **скипается**, а не падает: голый `pytest`
на машине без Docker должен давать зелёный прогон юнитов.
"""
import asyncio
import os
import time
from typing import Awaitable, Callable

import httpx
import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

PUBLISHER_URL = os.getenv("PUBLISHER_URL", "http://localhost:8000")
INDEXER_URL = os.getenv("INDEXER_URL", "http://localhost:8001")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC = os.getenv("KAFKA_TOPIC_ARTICLES", "article.published")
DLQ_TOPIC = os.getenv("KAFKA_TOPIC_ARTICLES_DLQ", "article.published.dlq")

# Сколько ждём, пока событие пройдёт весь путь publisher -> outbox -> Kafka
# -> indexer -> индекс. Локально это доли секунды, запас — на холодный старт
# консьюмера и ребаланс группы.
PROPAGATION_TIMEOUT = 30.0


async def wait_until(
    predicate: Callable[[], Awaitable], timeout: float = PROPAGATION_TIMEOUT, interval: float = 0.3
):
    """Опрашивает predicate, пока тот не вернёт истину. По таймауту возвращает
    последнее (ложное) значение — тест сам решает, как об этом сообщить."""
    deadline = time.monotonic() + timeout
    result = None
    while time.monotonic() < deadline:
        result = await predicate()
        if result:
            return result
        await asyncio.sleep(interval)
    return result


@pytest.fixture(scope="session", autouse=True)
def contour_is_up():
    """Скипает весь набор, если контур не поднят."""
    try:
        httpx.get(f"{PUBLISHER_URL}/health", timeout=2.0)
    except httpx.HTTPError:
        pytest.skip(
            f"контур не поднят ({PUBLISHER_URL} недоступен) — "
            "запустите `docker compose --profile test run --rm tests`",
            allow_module_level=True,
        )

    # Сервисы отвечают, но могли ещё не догрестись до healthy.
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            publisher = httpx.get(f"{PUBLISHER_URL}/health", timeout=2.0)
            indexer = httpx.get(f"{INDEXER_URL}/health", timeout=2.0)
            if publisher.status_code == 200 and indexer.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1)
    pytest.fail("publisher/indexer не стали healthy за 60с")


@pytest.fixture
async def publisher():
    async with httpx.AsyncClient(base_url=PUBLISHER_URL, timeout=10.0) as client:
        yield client


@pytest.fixture
async def indexer():
    async with httpx.AsyncClient(base_url=INDEXER_URL, timeout=10.0) as client:
        yield client


@pytest.fixture
async def producer():
    """Прямой доступ к топику — нужен, чтобы вбросить дубль или заведомо
    битое сообщение, минуя publisher."""
    p = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all")
    await p.start()
    yield p
    await p.stop()


@pytest.fixture
async def dlq_reader():
    """Консьюмер DLQ со свежей группой — читает топик с начала, чтобы
    не зависеть от того, что там уже лежало."""
    consumer = AIOKafkaConsumer(
        DLQ_TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=f"dlq-reader-{os.getpid()}-{time.monotonic_ns()}",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    yield consumer
    await consumer.stop()


async def search(client: httpx.AsyncClient, word: str) -> list[dict]:
    response = await client.get("/search", params={"q": word})
    response.raise_for_status()
    return response.json()["results"]


async def publish_article(client: httpx.AsyncClient, title: str, body: str = "тело статьи") -> str:
    response = await client.post(
        "/articles/", json={"title": title, "body": body, "author": "petr"}
    )
    assert response.status_code == 201, response.text
    return response.json()["article_id"]
