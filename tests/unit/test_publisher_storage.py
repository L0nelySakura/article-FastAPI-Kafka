"""Хранилище publisher: версионирование и transactional outbox.

Главное здесь — атомарность: статья и событие про неё пишутся одной
транзакцией, и статьи без события в БД остаться не может.
"""
from uuid import uuid4

import pytest

from publisher.app.models import ArticleCreate, ArticlePublishedEvent, ArticleUpdate
from publisher.app.storage import ArticleStorage


def _create(title="Kafka", body="offsets", author="petr") -> ArticleCreate:
    return ArticleCreate(title=title, body=body, author=author)


def _update(title="Kafka v2", body="offsets", author="petr") -> ArticleUpdate:
    return ArticleUpdate(title=title, body=body, author=author)


class TestArticles:
    async def test_create_assigns_version_one(self, storage):
        article = await storage.create(_create())
        assert article.version == 1
        assert article.article_id is not None

    async def test_get_returns_stored_article(self, storage):
        article = await storage.create(_create(title="Kafka в проде"))
        found = await storage.get(article.article_id)
        assert found is not None
        assert found.title == "Kafka в проде"
        assert found.created_at == article.created_at

    async def test_get_unknown_returns_none(self, storage):
        assert await storage.get(uuid4()) is None

    async def test_update_increments_version(self, storage):
        article = await storage.create(_create())
        updated = await storage.update(article.article_id, _update())
        assert updated.version == 2
        assert (await storage.get(article.article_id)).version == 2

    async def test_update_preserves_created_at(self, storage):
        article = await storage.create(_create())
        updated = await storage.update(article.article_id, _update())
        assert updated.created_at == article.created_at
        assert updated.updated_at > article.created_at

    async def test_update_unknown_returns_none(self, storage):
        assert await storage.update(uuid4(), _update()) is None

    async def test_survives_reconnect(self, storage, tmp_path):
        article = await storage.create(_create())
        await storage.update(article.article_id, _update())
        await storage.close()

        reopened = ArticleStorage(str(tmp_path / "publisher.db"))
        await reopened.connect()
        try:
            found = await reopened.get(article.article_id)
            assert found is not None and found.version == 2
        finally:
            await reopened.close()


class TestOutbox:
    async def test_create_enqueues_exactly_one_event(self, storage):
        article = await storage.create(_create())
        pending = await storage.fetch_pending_events(10)
        assert len(pending) == 1
        assert pending[0].article_id == article.article_id

    async def test_payload_is_valid_event(self, storage):
        await storage.create(_create(title="Kafka"))
        payload = (await storage.fetch_pending_events(10))[0].payload
        event = ArticlePublishedEvent.model_validate_json(payload)
        assert event.version == 1
        assert event.title == "Kafka"

    async def test_update_enqueues_event_with_new_version(self, storage):
        article = await storage.create(_create())
        await storage.update(article.article_id, _update())
        pending = await storage.fetch_pending_events(10)
        versions = [ArticlePublishedEvent.model_validate_json(r.payload).version for r in pending]
        assert versions == [1, 2]

    async def test_events_are_returned_in_creation_order(self, storage):
        article = await storage.create(_create())
        await storage.update(article.article_id, _update(title="v2"))
        await storage.update(article.article_id, _update(title="v3"))
        pending = await storage.fetch_pending_events(10)
        assert [r.id for r in pending] == sorted(r.id for r in pending)

    async def test_failed_event_write_rolls_back_the_article(self, storage):
        """Ключевое свойство outbox: статьи без события быть не может."""
        async def boom(article):
            raise RuntimeError("outbox insert failed")

        storage._enqueue_event = boom
        with pytest.raises(RuntimeError):
            await storage.create(_create())

        async with storage._db.execute("SELECT COUNT(*) AS n FROM articles") as cursor:
            assert (await cursor.fetchone())["n"] == 0
        assert await storage.count_pending_events() == 0

    async def test_delete_event_removes_only_that_row(self, storage):
        await storage.create(_create(title="t1"))
        await storage.create(_create(title="t2"))
        rows = await storage.fetch_pending_events(10)

        await storage.delete_event(rows[0].id)
        left = await storage.fetch_pending_events(10)
        assert [r.id for r in left] == [rows[1].id]

    async def test_ids_stay_monotonic_after_queue_is_emptied(self, storage):
        """AUTOINCREMENT: без него SQLite переиспользовал бы rowid, и порядок
        событий после опустошения очереди перестал бы гарантироваться."""
        await storage.create(_create())
        first = (await storage.fetch_pending_events(10))[0]
        await storage.delete_event(first.id)
        assert await storage.count_pending_events() == 0

        await storage.create(_create())
        second = (await storage.fetch_pending_events(10))[0]
        assert second.id > first.id

    async def test_count_pending_events(self, storage):
        assert await storage.count_pending_events() == 0
        article = await storage.create(_create())
        await storage.update(article.article_id, _update())
        assert await storage.count_pending_events() == 2


class TestOutboxDeadLetter:
    async def test_failed_event_is_not_returned_for_publishing(self, storage):
        await storage.create(_create(title="Плохая"))
        await storage.create(_create(title="Хорошая"))
        rows = await storage.fetch_pending_events(10)

        await storage.mark_event_failed(rows[0].id, "MessageSizeTooLargeError: too big")

        left = await storage.fetch_pending_events(10)
        assert [r.id for r in left] == [rows[1].id]

    async def test_failed_event_is_counted_separately(self, storage):
        await storage.create(_create())
        rows = await storage.fetch_pending_events(10)
        await storage.mark_event_failed(rows[0].id, "boom")

        assert await storage.count_pending_events() == 0
        assert await storage.count_failed_events() == 1

    async def test_failed_row_is_kept_for_investigation(self, storage):
        await storage.create(_create())
        rows = await storage.fetch_pending_events(10)
        await storage.mark_event_failed(rows[0].id, "MessageSizeTooLargeError: too big")

        async with storage._db.execute(
            "SELECT failed_at, last_error FROM outbox WHERE id = ?", (rows[0].id,)
        ) as cursor:
            row = await cursor.fetchone()
        assert row["failed_at"] is not None
        assert "MessageSizeTooLargeError" in row["last_error"]

    async def test_attempts_accumulate(self, storage):
        await storage.create(_create())
        record = (await storage.fetch_pending_events(10))[0]
        assert record.attempts == 0

        assert await storage.record_event_attempt(record.id, "boom") == 1
        assert await storage.record_event_attempt(record.id, "boom") == 2
        assert (await storage.fetch_pending_events(10))[0].attempts == 2
