"""HTTP-контракт publisher.

Lifespan намеренно не запускается (ASGITransport его не вызывает) — вместо
Kafka и релея в app.state кладутся заглушки, так что тест проверяет ровно
слой роутеров и сервиса.
"""
from uuid import uuid4

import httpx
import pytest

import publisher.app.main as publisher_main
from publisher.app.models import ArticlePublishedEvent, OutboxStats
from publisher.app.service import ArticleService

PAYLOAD = {"title": "Kafka", "body": "offsets", "author": "petr"}


class StubRelay:
    def __init__(self, storage, running: bool = True, last_error: str | None = None) -> None:
        self.notified = 0
        self._storage = storage
        self._running = running
        self._last_error = last_error

    def notify(self) -> None:
        self.notified += 1

    async def stats(self) -> OutboxStats:
        return OutboxStats(
            relay_running=self._running,
            pending=await self._storage.count_pending_events(),
            failed=await self._storage.count_failed_events(),
            published=0,
            last_error=self._last_error,
        )


@pytest.fixture
def relay_stub(storage):
    return StubRelay(storage)


@pytest.fixture
async def client(storage, relay_stub):
    publisher_main.app.state.article_service = ArticleService(storage, relay_stub)
    publisher_main.app.state.outbox_relay = relay_stub
    transport = httpx.ASGITransport(app=publisher_main.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://publisher") as c:
        yield c


class TestCreate:
    async def test_returns_201_with_article_id(self, client):
        response = await client.post("/articles/", json=PAYLOAD)
        assert response.status_code == 201
        assert response.json()["article_id"]
        assert response.json()["version"] == 1

    async def test_enqueues_event_and_wakes_relay(self, client, storage, relay_stub):
        response = await client.post("/articles/", json=PAYLOAD)
        pending = await storage.fetch_pending_events(10)

        assert len(pending) == 1
        assert str(pending[0].article_id) == response.json()["article_id"]
        assert relay_stub.notified == 1

    @pytest.mark.parametrize(
        "body, case",
        [
            ({"title": "", "body": "b", "author": "a"}, "пустой title"),
            ({"title": "t", "body": "", "author": "a"}, "пустой body"),
            ({"title": "t", "body": "b"}, "нет author"),
            ({}, "пустое тело"),
            ({"title": "t", "body": "x" * 200_001, "author": "a"}, "body длиннее лимита"),
            ({"title": "t" * 301, "body": "b", "author": "a"}, "title длиннее лимита"),
        ],
    )
    async def test_validation_returns_422(self, client, body, case):
        assert (await client.post("/articles/", json=body)).status_code == 422, case

    async def test_body_at_the_limit_is_accepted(self, client):
        """Граница включительно — иначе лимит отрезал бы валидные статьи."""
        payload = {"title": "t", "body": "x" * 200_000, "author": "a"}
        assert (await client.post("/articles/", json=payload)).status_code == 201


class TestRead:
    async def test_returns_stored_article(self, client):
        article_id = (await client.post("/articles/", json=PAYLOAD)).json()["article_id"]
        response = await client.get(f"/articles/{article_id}")
        assert response.status_code == 200
        assert response.json()["title"] == "Kafka"

    async def test_unknown_id_returns_404(self, client):
        assert (await client.get(f"/articles/{uuid4()}")).status_code == 404

    async def test_malformed_id_returns_422(self, client):
        assert (await client.get("/articles/not-a-uuid")).status_code == 422


class TestUpdate:
    async def test_increments_version(self, client):
        article_id = (await client.post("/articles/", json=PAYLOAD)).json()["article_id"]
        response = await client.put(
            f"/articles/{article_id}", json={**PAYLOAD, "title": "Kafka v2"}
        )
        assert response.status_code == 200
        assert response.json()["version"] == 2

    async def test_enqueues_event_with_new_version(self, client, storage):
        article_id = (await client.post("/articles/", json=PAYLOAD)).json()["article_id"]
        await client.put(f"/articles/{article_id}", json={**PAYLOAD, "title": "Kafka v2"})

        pending = await storage.fetch_pending_events(10)
        versions = [ArticlePublishedEvent.model_validate_json(r.payload).version for r in pending]
        assert versions == [1, 2]

    async def test_unknown_id_returns_404(self, client):
        assert (await client.put(f"/articles/{uuid4()}", json=PAYLOAD)).status_code == 404


class TestHealth:
    async def test_reports_outbox_lag(self, client):
        await client.post("/articles/", json=PAYLOAD)
        response = await client.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"
        assert response.json()["outbox"]["pending"] == 1

    async def test_dead_relay_returns_503(self, client, storage):
        publisher_main.app.state.outbox_relay = StubRelay(storage, running=False)
        response = await client.get("/health")
        assert response.status_code == 503
        assert response.json()["status"] == "degraded"

    async def test_stuck_delivery_returns_503(self, client, storage):
        """Релей жив, но события перестали уезжать — это отказ контура,
        и раньше он выглядел как полностью здоровый сервис."""
        await client.post("/articles/", json=PAYLOAD)
        publisher_main.app.state.outbox_relay = StubRelay(
            storage, last_error="KafkaConnectionError: broker is down"
        )
        response = await client.get("/health")
        assert response.status_code == 503
        assert response.json()["status"] == "degraded"

    async def test_error_without_backlog_is_not_degraded(self, client, storage):
        """Одиночная осечка при пустой очереди — не повод падать в 503."""
        publisher_main.app.state.outbox_relay = StubRelay(storage, last_error="разовая осечка")
        assert (await client.get("/health")).status_code == 200

    async def test_pending_above_threshold_returns_503(self, client, storage, monkeypatch):
        from publisher.app.routers import health as health_router

        monkeypatch.setattr(health_router.settings, "outbox_pending_alert_threshold", 0)
        await client.post("/articles/", json=PAYLOAD)
        assert (await client.get("/health")).status_code == 503

    async def test_dead_lettered_events_are_reported_without_failing_health(self, client, storage):
        """Отбракованные события требуют разбора руками, но сервис при этом
        полностью работоспособен — 503 тут был бы ложной тревогой."""
        await client.post("/articles/", json=PAYLOAD)
        row = (await storage.fetch_pending_events(10))[0]
        await storage.mark_event_failed(row.id, "MessageSizeTooLargeError: too big")

        response = await client.get("/health")
        assert response.status_code == 200
        assert response.json()["outbox"]["failed"] == 1
        assert response.json()["outbox"]["pending"] == 0
