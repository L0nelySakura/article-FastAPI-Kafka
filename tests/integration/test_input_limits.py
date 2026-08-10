"""Границы входных данных на живом контуре.

Оба лимита здесь не косметические: без ограничения на body статья-переросток
навсегда застревала в outbox и блокировала публикацию всего остального,
а без ограничения на q запрос разворачивался в такой же длины список
плейсхолдеров в SQL.
"""
import pytest

from tests.conftest import unique_word
from tests.integration.conftest import search, wait_until

pytestmark = pytest.mark.integration


async def test_oversized_body_is_rejected(publisher):
    response = await publisher.post(
        "/articles/", json={"title": "Переросток", "body": "x" * 200_001, "author": "petr"}
    )
    assert response.status_code == 422


async def test_body_at_the_limit_is_accepted(publisher):
    word = unique_word()
    response = await publisher.post(
        "/articles/",
        json={"title": f"На границе {word}", "body": "x" * 200_000, "author": "petr"},
    )
    assert response.status_code == 201


async def test_oversized_query_is_rejected(indexer):
    response = await indexer.get("/search", params={"q": "x" * 1001})
    assert response.status_code == 422


async def test_query_packed_with_repeats_still_finds_the_article(indexer, publisher):
    """Повторы схлопываются, а не превращаются в плейсхолдеры.

    Запрос набит одним и тем же словом почти под лимит длины — до фикса
    это разворачивалось в 80 плейсхолдеров вместо одного.
    """
    word = unique_word()
    await publisher.post(
        "/articles/", json={"title": f"Повторы {word}", "body": "тело", "author": "petr"}
    )
    query = " ".join([word] * 80)
    assert len(query) < 1000

    hits = await wait_until(lambda: search(indexer, query))
    assert hits, "статья не нашлась по запросу из повторов"
    assert len(hits) == 1


async def test_publisher_health_exposes_dead_letter_counter(publisher):
    """Счётчик отбраковки виден снаружи.

    Конкретное значение не проверяем: том переживает перезапуски, и
    отбракованное в прошлом прогоне событие осталось бы здесь навсегда.
    """
    outbox = (await publisher.get("/health")).json()["outbox"]
    assert "failed" in outbox
    assert isinstance(outbox["failed"], int) and outbox["failed"] >= 0
