"""Outbox на живом контуре: очередь вычерпывается, ничего не теряется."""
import pytest

from tests.conftest import unique_word
from tests.integration.conftest import publish_article, search, wait_until

pytestmark = pytest.mark.integration

BURST = 10


async def test_burst_of_articles_all_reach_the_index(publisher, indexer):
    word = unique_word()
    published = [
        await publish_article(publisher, title=f"Пачка {i} {word}", body=f"тело {i}")
        for i in range(BURST)
    ]

    hits = await wait_until(lambda: _all_indexed(indexer, word, BURST))
    assert hits, f"до индекса доехали не все {BURST} статей"
    assert sorted(h["article_id"] for h in hits) == sorted(published)


async def test_outbox_drains_to_zero(publisher, indexer):
    word = unique_word()
    for i in range(BURST):
        await publish_article(publisher, title=f"Слив {i} {word}")

    assert await wait_until(lambda: _outbox_empty(publisher)) is True, (
        "outbox не опустел — релей не вычерпал очередь"
    )
    assert await wait_until(lambda: _all_indexed(indexer, word, BURST)), (
        "outbox пуст, но статьи не доехали до индекса"
    )


async def test_publisher_health_reports_outbox(publisher):
    response = await publisher.get("/health")
    assert response.status_code == 200

    body = response.json()
    assert body["status"] == "ok"
    assert body["outbox"]["relay_running"] is True
    assert body["outbox"]["pending"] >= 0


async def _all_indexed(indexer, word: str, expected: int):
    hits = await search(indexer, word)
    return hits if len(hits) == expected else None


async def _outbox_empty(publisher):
    stats = (await publisher.get("/health")).json()["outbox"]
    return True if stats["pending"] == 0 else None
