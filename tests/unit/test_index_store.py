"""Поисковый индекс: идемпотентность применения событий и ранжирование."""
from uuid import uuid4

from indexer.app.index_store import tokenize
from indexer.app.models import ArticlePublishedEvent


def _event(article_id=None, version=1, title="Kafka", body="offsets", author="petr"):
    return ArticlePublishedEvent(
        article_id=article_id or uuid4(),
        version=version,
        title=title,
        body=body,
        author=author,
    )


class TestIdempotency:
    async def test_first_event_is_applied(self, index_store):
        assert await index_store.apply_event(_event()) is True

    async def test_duplicate_event_is_dropped(self, index_store):
        event = _event()
        assert await index_store.apply_event(event) is True
        assert await index_store.apply_event(event) is False

    async def test_duplicate_does_not_create_second_entry(self, index_store):
        event = _event(title="Kafka", body="kafka kafka")
        await index_store.apply_event(event)
        await index_store.apply_event(event)
        assert len(await index_store.search("kafka", 10)) == 1

    async def test_same_version_is_dropped(self, index_store):
        article_id = uuid4()
        await index_store.apply_event(_event(article_id, version=1, title="A"))
        assert await index_store.apply_event(_event(article_id, version=1, title="B")) is False

    async def test_newer_version_is_applied(self, index_store):
        article_id = uuid4()
        await index_store.apply_event(_event(article_id, version=1))
        assert await index_store.apply_event(_event(article_id, version=2)) is True

    async def test_older_version_does_not_roll_the_index_back(self, index_store):
        """Событие меньшей версии, обогнавшее свежее, должно быть отброшено."""
        article_id = uuid4()
        old = _event(article_id, version=1, title="старое", body="старое")
        new = _event(article_id, version=2, title="новое", body="новое")

        await index_store.apply_event(new)
        assert await index_store.apply_event(old) is False
        assert await index_store.search("старое", 10) == []
        assert len(await index_store.search("новое", 10)) == 1


class TestReindexing:
    async def test_update_removes_stale_tokens(self, index_store):
        """Слова, исчезнувшие при правке, не должны оставлять статью
        находимой по ним."""
        article_id = uuid4()
        await index_store.apply_event(_event(article_id, version=1, title="Kafka", body="offsets"))
        await index_store.apply_event(
            _event(article_id, version=2, title="Redpanda", body="rocks")
        )

        assert await index_store.search("kafka", 10) == []
        assert len(await index_store.search("redpanda", 10)) == 1

    async def test_update_keeps_single_entry(self, index_store):
        article_id = uuid4()
        await index_store.apply_event(_event(article_id, version=1, title="Kafka", body="общее"))
        await index_store.apply_event(_event(article_id, version=2, title="Kafka v2", body="общее"))
        assert len(await index_store.search("общее", 10)) == 1


class TestSearch:
    async def test_returns_article_id_and_title(self, index_store):
        event = _event(title="Kafka в проде")
        await index_store.apply_event(event)
        hits = await index_store.search("kafka", 10)
        assert hits[0].article_id == event.article_id
        assert hits[0].title == "Kafka в проде"

    async def test_ranks_by_number_of_occurrences(self, index_store):
        often = _event(title="A", body="слон слон слон")
        rarely = _event(title="B", body="слон")
        await index_store.apply_event(often)
        await index_store.apply_event(rarely)

        hits = await index_store.search("слон", 10)
        assert [h.article_id for h in hits] == [often.article_id, rarely.article_id]
        assert [h.occurrences for h in hits] == [3, 1]

    async def test_counts_occurrences_in_title_and_body(self, index_store):
        await index_store.apply_event(_event(title="kafka", body="kafka kafka"))
        assert (await index_store.search("kafka", 10))[0].occurrences == 3

    async def test_is_case_insensitive(self, index_store):
        await index_store.apply_event(_event(title="Kafka", body="СЛОН"))
        assert len(await index_store.search("слон", 10)) == 1
        assert len(await index_store.search("KAFKA", 10)) == 1

    async def test_no_match_returns_empty(self, index_store):
        await index_store.apply_event(_event())
        assert await index_store.search("ничегонет", 10) == []

    async def test_query_without_tokens_returns_empty(self, index_store):
        await index_store.apply_event(_event())
        assert await index_store.search("!!! ???", 10) == []

    async def test_limit_is_respected(self, index_store):
        for _ in range(3):
            await index_store.apply_event(_event(body="общее"))
        assert len(await index_store.search("общее", 2)) == 2


class TestQueryLimits:
    """Число токенов запроса напрямую становится числом плейсхолдеров
    в SQL, а SQLite отказывает после 32766 (в старых сборках — после 999)."""

    async def test_repeated_words_are_collapsed(self, index_store):
        await index_store.apply_event(_event(title="слон", body="слон"))
        hits = await index_store.search("слон " * 50, 10)
        assert len(hits) == 1
        assert hits[0].occurrences == 2

    async def test_huge_query_does_not_reach_sqlite_limit(self, index_store):
        """Раньше такой запрос разворачивался в 50k плейсхолдеров
        и падал с 'too many SQL variables'."""
        await index_store.apply_event(_event(title="слон", body="тело"))
        query = "слон " + " ".join(f"t{i}" for i in range(50_000))
        hits = await index_store.search(query, 10)
        assert len(hits) == 1

    async def test_token_cap_keeps_query_working(self, index_store):
        await index_store.apply_event(_event(title="уникум", body="тело"))
        # Искомое слово идёт первым, значит переживает обрезание по потолку.
        assert len(await index_store.search("уникум " + " ".join(f"t{i}" for i in range(500)), 10)) == 1


class TestTokenizer:
    def test_lowercases_and_splits_on_punctuation(self):
        assert tokenize("Kafka, offsets!") == ["kafka", "offsets"]

    def test_handles_cyrillic(self):
        assert tokenize("Статья про Kafka") == ["статья", "про", "kafka"]

    def test_empty_text(self):
        assert tokenize("") == []
