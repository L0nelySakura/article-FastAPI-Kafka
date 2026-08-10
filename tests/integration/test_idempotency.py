"""Идемпотентность индексации на реальном брокере.

События вбрасываются в топик напрямую, минуя publisher — иначе дубль
с той же версией не воспроизвести: publisher на каждую правку инкрементит
version.
"""
import json
from uuid import uuid4

import pytest

from tests.conftest import unique_word
from tests.integration.conftest import TOPIC, search, wait_until

pytestmark = pytest.mark.integration


def _event(article_id: str, version: int, title: str, body: str = "тело") -> bytes:
    return json.dumps(
        {
            "article_id": article_id,
            "version": version,
            "title": title,
            "body": body,
            "author": "petr",
        }
    ).encode("utf-8")


async def _send(producer, article_id: str, payload: bytes) -> None:
    await producer.send_and_wait(TOPIC, value=payload, key=article_id.encode("utf-8"))


async def test_duplicate_event_does_not_duplicate_index_entry(producer, indexer):
    article_id, word = str(uuid4()), unique_word()
    payload = _event(article_id, version=1, title=f"Статья {word}")

    await _send(producer, article_id, payload)
    await _send(producer, article_id, payload)

    hits = await wait_until(lambda: search(indexer, word))
    assert hits, "событие не проиндексировалось"
    assert len(hits) == 1, "повторная доставка того же события создала дубль"


async def test_duplicate_increments_skipped_not_indexed(producer, indexer):
    article_id, word = str(uuid4()), unique_word()
    payload = _event(article_id, version=1, title=f"Статья {word}")

    await _send(producer, article_id, payload)
    assert await wait_until(lambda: search(indexer, word)), "первое событие не доехало"
    before = (await indexer.get("/health")).json()["consumer"]

    await _send(producer, article_id, payload)
    after = await wait_until(lambda: _skipped_grew(indexer, before["skipped"]))

    assert after, "дубль не был учтён как skipped"
    assert after["indexed"] == before["indexed"], "дубль ошибочно засчитан как индексация"


async def test_older_version_does_not_roll_the_index_back(producer, indexer):
    article_id = str(uuid4())
    old_word, new_word = unique_word(), unique_word()

    await _send(producer, article_id, _event(article_id, version=2, title=f"Новое {new_word}"))
    assert await wait_until(lambda: search(indexer, new_word)), "version=2 не доехала"

    # Опоздавшее событие меньшей версии не должно вернуть старый текст.
    before = (await indexer.get("/health")).json()["consumer"]
    await _send(producer, article_id, _event(article_id, version=1, title=f"Старое {old_word}"))

    # Сначала дожидаемся, что консьюмер именно обработал опоздавшее событие
    # и отбросил его. Без этой синхронизации проверка ниже прошла бы просто
    # потому, что событие ещё не доехало.
    assert await wait_until(lambda: _skipped_grew(indexer, before["skipped"])), (
        "опоздавшее событие не было обработано"
    )

    assert await search(indexer, old_word) == [], "индекс откатился к более старой версии"
    assert len(await search(indexer, new_word)) == 1


async def _skipped_grew(indexer, previous: int):
    stats = (await indexer.get("/health")).json()["consumer"]
    return stats if stats["skipped"] > previous else None
