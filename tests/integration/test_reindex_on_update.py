"""Правка статьи переиндексирует её, а не плодит дубли в индексе."""
import pytest

from tests.conftest import unique_word
from tests.integration.conftest import publish_article, search, wait_until

pytestmark = pytest.mark.integration


async def test_update_reindexes_without_duplicating(publisher, indexer):
    old_word, new_word = unique_word(), unique_word()
    article_id = await publish_article(publisher, title=f"Было {old_word}")

    assert await wait_until(lambda: search(indexer, old_word)), "исходная статья не проиндексирована"

    response = await publisher.put(
        f"/articles/{article_id}",
        json={"title": f"Стало {new_word}", "body": "тело статьи", "author": "petr"},
    )
    assert response.status_code == 200
    assert response.json()["version"] == 2

    hits = await wait_until(lambda: search(indexer, new_word))
    assert hits, f"после правки статья не нашлась по новому слову {new_word}"
    assert len(hits) == 1, "в индексе появился дубль вместо переиндексации"
    assert hits[0]["article_id"] == article_id

    # Слово из старой версии должно исчезнуть из индекса.
    assert await wait_until(lambda: _is_gone(indexer, old_word)) is True, (
        f"статья всё ещё находится по устаревшему слову {old_word}"
    )


async def test_repeated_updates_keep_single_entry(publisher, indexer):
    shared_word = unique_word()
    article_id = await publish_article(publisher, title="v1", body=f"общее {shared_word}")

    for version in range(2, 5):
        response = await publisher.put(
            f"/articles/{article_id}",
            json={"title": f"v{version}", "body": f"общее {shared_word}", "author": "petr"},
        )
        assert response.json()["version"] == version

    hits = await wait_until(lambda: _titled(indexer, shared_word, "v4"))
    assert hits, "последняя версия не доехала до индекса"
    assert len(hits) == 1, "несколько правок породили несколько записей"


async def _is_gone(indexer, word):
    # wait_until опрашивает до первого истинного значения, поэтому «пусто»
    # нельзя вернуть пустым списком — он ложный, и проверка стала бы
    # вакуумной: по таймауту тест увидел бы тот же [].
    return True if await search(indexer, word) == [] else None


async def _titled(indexer, word, title):
    hits = await search(indexer, word)
    return hits if hits and hits[0]["title"] == title else None
