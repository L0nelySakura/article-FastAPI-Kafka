"""HTTP-контракт indexer.

Как и у publisher, lifespan не запускается: вместо живого консьюмера
в app.state кладётся заглушка с нужной статистикой.
"""
from uuid import uuid4

import httpx
import pytest

import indexer.app.main as indexer_main
from indexer.app.models import ArticlePublishedEvent, ConsumerStats
from indexer.app.service import SearchService


class StubConsumer:
    def __init__(self, running: bool = True, dlq: int = 0) -> None:
        self._stats = ConsumerStats(
            running=running, consumed=3, indexed=2, skipped=1, dlq=dlq
        )

    @property
    def stats(self) -> ConsumerStats:
        return self._stats


@pytest.fixture
async def client(index_store, indexer_settings):
    indexer_main.app.state.index_store = index_store
    indexer_main.app.state.search_service = SearchService(index_store, indexer_settings)
    indexer_main.app.state.consumer = StubConsumer()
    transport = httpx.ASGITransport(app=indexer_main.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://indexer") as c:
        yield c


async def _index(index_store, title="Kafka", body="offsets"):
    event = ArticlePublishedEvent(
        article_id=uuid4(), version=1, title=title, body=body, author="petr"
    )
    await index_store.apply_event(event)
    return event


class TestSearch:
    async def test_finds_by_word_from_title(self, client, index_store):
        event = await _index(index_store, title="Kafka в проде")
        response = await client.get("/search", params={"q": "kafka"})

        assert response.status_code == 200
        body = response.json()
        assert body["total"] == 1
        assert body["results"][0]["article_id"] == str(event.article_id)
        assert body["results"][0]["title"] == "Kafka в проде"

    async def test_finds_by_word_from_body(self, client, index_store):
        await _index(index_store, title="Заголовок", body="слово внутри тела")
        assert (await client.get("/search", params={"q": "внутри"})).json()["total"] == 1

    async def test_orders_by_occurrences(self, client, index_store):
        often = await _index(index_store, title="A", body="слон слон слон")
        await _index(index_store, title="B", body="слон")

        results = (await client.get("/search", params={"q": "слон"})).json()["results"]
        assert results[0]["article_id"] == str(often.article_id)
        assert results[0]["occurrences"] == 3

    async def test_no_match_returns_empty_list(self, client, index_store):
        await _index(index_store)
        body = (await client.get("/search", params={"q": "ничегонет"})).json()
        assert body["total"] == 0
        assert body["results"] == []

    async def test_missing_q_returns_422(self, client):
        assert (await client.get("/search")).status_code == 422

    async def test_oversized_q_returns_422(self, client):
        """Внешняя граница на длину запроса: без неё число плейсхолдеров
        в SQL растёт вместе с запросом."""
        assert (await client.get("/search", params={"q": "x" * 1001})).status_code == 422

    async def test_limit_is_respected(self, client, index_store):
        for _ in range(3):
            await _index(index_store, body="общее")
        body = (await client.get("/search", params={"q": "общее", "limit": 2})).json()
        assert body["total"] == 2

    async def test_limit_out_of_range_returns_422(self, client):
        assert (await client.get("/search", params={"q": "x", "limit": 0})).status_code == 422


class TestHealth:
    async def test_running_consumer_returns_200(self, client):
        response = await client.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"
        assert response.json()["consumer"]["indexed"] == 2

    async def test_stopped_consumer_returns_503(self, client):
        indexer_main.app.state.consumer = StubConsumer(running=False)
        response = await client.get("/health")
        assert response.status_code == 503
        assert response.json()["status"] == "degraded"

    async def test_exposes_dlq_counter(self, client):
        indexer_main.app.state.consumer = StubConsumer(dlq=5)
        assert (await client.get("/health")).json()["consumer"]["dlq"] == 5
