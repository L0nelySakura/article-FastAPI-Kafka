import asyncio
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple
from uuid import UUID

import aiosqlite

from .models import Article, ArticleCreate, ArticlePublishedEvent, ArticleUpdate

_SCHEMA = """
CREATE TABLE IF NOT EXISTS articles (
    article_id TEXT    PRIMARY KEY,
    version    INTEGER NOT NULL,
    title      TEXT    NOT NULL,
    body       TEXT    NOT NULL,
    author     TEXT    NOT NULL,
    created_at TEXT    NOT NULL,
    updated_at TEXT    NOT NULL
);

-- Очередь на отправку, а не журнал: строка живёт только до ack от брокера,
-- дальше историю событий хранит сам топик. Поэтому таблица обычно пуста,
-- индекс поверх неё не нужен (id — алиас rowid, ORDER BY id идёт по
-- естественному порядку), и чистить её нечем и незачем.
--
-- AUTOINCREMENT здесь не косметика: без него SQLite переиспользует rowid
-- после удаления всех строк, счётчик пошёл бы по кругу, и упорядочивание
-- по id перестало бы гарантировать порядок событий.
CREATE TABLE IF NOT EXISTS outbox (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    article_id TEXT    NOT NULL,
    payload    TEXT    NOT NULL,
    created_at TEXT    NOT NULL
);
"""


class OutboxRecord(NamedTuple):
    """Строка outbox в том виде, в котором её забирает релей."""

    id: int
    article_id: UUID
    payload: str


def _row_to_article(row: aiosqlite.Row) -> Article:
    return Article(
        article_id=UUID(row["article_id"]),
        version=row["version"],
        title=row["title"],
        body=row["body"],
        author=row["author"],
        created_at=datetime.fromisoformat(row["created_at"]),
        updated_at=datetime.fromisoformat(row["updated_at"]),
    )


class ArticleStorage:
    """Хранилище статей publisher-сервиса поверх SQLite (aiosqlite).

    Реализует **transactional outbox**: статья и событие про неё пишутся
    одной транзакцией. До этого publisher делал dual write (сначала запись
    в БД, потом отправка в Kafka отдельным шагом) — падение процесса между
    этими шагами оставляло статью, про которую события не было никогда,
    и она молча не попадала в индекс. Теперь единственный способ, которым
    статья может оказаться в БД, — вместе со строкой в outbox; дальше её
    гарантированно заберёт OutboxRelay (см. outbox.py).

    Держим одно соединение на процесс: sqlite всё равно сериализует запись,
    а пул тут ничего не ускорит. asyncio.Lock защищает многошаговые
    транзакции (read-modify-write при инкременте version) — без него два
    конкурентных PUT по одному article_id могли бы прочитать одну и ту же
    текущую версию до того, как первый успеет её перезаписать.
    """

    def __init__(self, db_path: str) -> None:
        self._db_path = Path(db_path)
        self._conn: aiosqlite.Connection | None = None
        self._lock = asyncio.Lock()

    async def connect(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(self._db_path)
        self._conn.row_factory = aiosqlite.Row
        # WAL — чтобы читающий GET не вставал в очередь за пишущим POST.
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.executescript(_SCHEMA)
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def _db(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("ArticleStorage.connect() не был вызван")
        return self._conn

    # --- статьи ---------------------------------------------------------

    async def get(self, article_id: UUID) -> Article | None:
        async with self._db.execute(
            "SELECT * FROM articles WHERE article_id = ?", (str(article_id),)
        ) as cursor:
            row = await cursor.fetchone()
        return _row_to_article(row) if row is not None else None

    async def create(self, data: ArticleCreate) -> Article:
        article = Article(title=data.title, body=data.body, author=data.author)
        async with self._lock:
            try:
                await self._db.execute(
                    """
                    INSERT INTO articles
                        (article_id, version, title, body, author, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        str(article.article_id),
                        article.version,
                        article.title,
                        article.body,
                        article.author,
                        article.created_at.isoformat(),
                        article.updated_at.isoformat(),
                    ),
                )
                await self._enqueue_event(article)
                await self._db.commit()
            except Exception:
                await self._db.rollback()
                raise
        return article

    async def update(self, article_id: UUID, data: ArticleUpdate) -> Article | None:
        async with self._lock:
            async with self._db.execute(
                "SELECT * FROM articles WHERE article_id = ?", (str(article_id),)
            ) as cursor:
                row = await cursor.fetchone()
            if row is None:
                return None

            updated = _row_to_article(row).model_copy(
                update={
                    "title": data.title,
                    "body": data.body,
                    "author": data.author,
                    "version": row["version"] + 1,
                    "updated_at": datetime.now(timezone.utc),
                }
            )
            try:
                await self._db.execute(
                    """
                    UPDATE articles
                       SET title = ?, body = ?, author = ?, version = ?, updated_at = ?
                     WHERE article_id = ?
                    """,
                    (
                        updated.title,
                        updated.body,
                        updated.author,
                        updated.version,
                        updated.updated_at.isoformat(),
                        str(article_id),
                    ),
                )
                await self._enqueue_event(updated)
                await self._db.commit()
            except Exception:
                await self._db.rollback()
                raise
            return updated

    # --- outbox ---------------------------------------------------------

    async def _enqueue_event(self, article: Article) -> None:
        """Кладёт событие в outbox. Вызывается только внутри уже открытой
        транзакции create/update — отдельно вызывать нельзя, потеряется
        атомарность."""
        event = ArticlePublishedEvent.from_article(article)
        await self._db.execute(
            "INSERT INTO outbox (article_id, payload, created_at) VALUES (?, ?, ?)",
            (
                str(article.article_id),
                event.model_dump_json(),
                datetime.now(timezone.utc).isoformat(),
            ),
        )

    async def fetch_pending_events(self, limit: int) -> list[OutboxRecord]:
        """Неотправленные события в порядке возникновения.

        Порядок по id обязателен: события одной статьи должны попасть
        в Kafka в порядке версий.
        """
        async with self._db.execute(
            "SELECT id, article_id, payload FROM outbox ORDER BY id LIMIT ?",
            (limit,),
        ) as cursor:
            rows = await cursor.fetchall()
        return [
            OutboxRecord(id=row["id"], article_id=UUID(row["article_id"]), payload=row["payload"])
            for row in rows
        ]

    async def delete_event(self, outbox_id: int) -> None:
        """Убирает событие из очереди. Вызывается релеем только после ack
        от брокера — до этого строка обязана остаться на месте."""
        async with self._lock:
            await self._db.execute("DELETE FROM outbox WHERE id = ?", (outbox_id,))
            await self._db.commit()

    async def count_pending_events(self) -> int:
        async with self._db.execute("SELECT COUNT(*) AS n FROM outbox") as cursor:
            row = await cursor.fetchone()
        return row["n"]
