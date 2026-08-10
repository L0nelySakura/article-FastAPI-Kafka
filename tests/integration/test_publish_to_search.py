"""Основной сценарий из ТЗ: опубликовал -> нашёл поиском."""
import pytest

from tests.conftest import unique_word
from tests.integration.conftest import publish_article, search, wait_until

pytestmark = pytest.mark.integration


async def test_published_article_becomes_searchable(publisher, indexer):
    word = unique_word()
    article_id = await publish_article(publisher, title=f"Статья про {word}")

    hits = await wait_until(lambda: search(indexer, word))
    assert hits, f"статья не появилась в поиске по слову {word}"
    assert hits[0]["article_id"] == article_id
    assert hits[0]["title"] == f"Статья про {word}"


async def test_article_is_readable_from_publisher_immediately(publisher):
    """publisher — источник правды, ему ждать индексации незачем."""
    word = unique_word()
    article_id = await publish_article(publisher, title=f"Статья про {word}")

    response = await publisher.get(f"/articles/{article_id}")
    assert response.status_code == 200
    assert response.json()["version"] == 1


async def test_word_from_body_is_searchable(publisher, indexer):
    word = unique_word()
    await publish_article(publisher, title="Обычный заголовок", body=f"а слово {word} в теле")

    hits = await wait_until(lambda: search(indexer, word))
    assert hits, f"слово из body не нашлось: {word}"


async def test_search_ranks_by_occurrences(publisher, indexer):
    word = unique_word()
    rare_id = await publish_article(publisher, title="Редко", body=f"{word}")
    often_id = await publish_article(publisher, title="Часто", body=f"{word} {word} {word}")

    hits = await wait_until(lambda: _both_indexed(indexer, word))
    assert hits, "обе статьи не проиндексировались"
    assert [h["article_id"] for h in hits] == [often_id, rare_id]
    assert hits[0]["occurrences"] == 3


async def test_unknown_word_returns_nothing(indexer):
    assert await search(indexer, unique_word()) == []


async def _both_indexed(indexer, word):
    hits = await search(indexer, word)
    return hits if len(hits) == 2 else None
