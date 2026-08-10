import asyncio
import logging
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

import aiosqlite

from .models import ArticlePublishedEvent, SearchHit

logger = logging.getLogger(__name__)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS indexed_articles (
    article_id TEXT    PRIMARY KEY,
    version    INTEGER NOT NULL,
    title      TEXT    NOT NULL,
    body       TEXT    NOT NULL,
    author     TEXT    NOT NULL,
    indexed_at TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS article_tokens (
    article_id  TEXT    NOT NULL,
    token       TEXT    NOT NULL,
    occurrences INTEGER NOT NULL,
    PRIMARY KEY (article_id, token),
    FOREIGN KEY (article_id) REFERENCES indexed_articles(article_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_article_tokens_token ON article_tokens(token);
"""

_TOKEN_RE = re.compile(r"\w+")

_MAX_QUERY_TOKENS = 64


def tokenize(text: str) -> list[str]:
    return _TOKEN_RE.findall(text.lower())


class IndexStore:

    def __init__(self, db_path: str) -> None:
        self._db_path = Path(db_path)
        self._conn: aiosqlite.Connection | None = None
        self._lock = asyncio.Lock()

    async def connect(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(self._db_path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute("PRAGMA foreign_keys=ON")
        await self._conn.executescript(_SCHEMA)
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def _db(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("IndexStore.connect() не был вызван")
        return self._conn

    async def apply_event(self, event: ArticlePublishedEvent) -> bool:
        article_id = str(event.article_id)

        async with self._lock:
            async with self._db.execute(
                "SELECT version FROM indexed_articles WHERE article_id = ?", (article_id,)
            ) as cursor:
                row = await cursor.fetchone()

            if row is not None and row["version"] >= event.version:
                logger.debug(
                    "event skipped as stale/duplicate id=%s version=%s indexed_version=%s",
                    article_id,
                    event.version,
                    row["version"],
                )
                return False

            try:
                await self._db.execute(
                    """
                    INSERT INTO indexed_articles
                        (article_id, version, title, body, author, indexed_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(article_id) DO UPDATE SET
                        version    = excluded.version,
                        title      = excluded.title,
                        body       = excluded.body,
                        author     = excluded.author,
                        indexed_at = excluded.indexed_at
                    """,
                    (
                        article_id,
                        event.version,
                        event.title,
                        event.body,
                        event.author,
                        datetime.now(timezone.utc).isoformat(),
                    ),
                )
                await self._db.execute(
                    "DELETE FROM article_tokens WHERE article_id = ?", (article_id,)
                )
                counts = Counter(tokenize(event.title)) + Counter(tokenize(event.body))
                if counts:
                    await self._db.executemany(
                        """
                        INSERT INTO article_tokens (article_id, token, occurrences)
                        VALUES (?, ?, ?)
                        """,
                        [(article_id, token, n) for token, n in counts.items()],
                    )
                await self._db.commit()
            except Exception:
                await self._db.rollback()
                raise

        return True

    async def search(self, query: str, limit: int) -> list[SearchHit]:
        tokens = list(dict.fromkeys(tokenize(query)))[:_MAX_QUERY_TOKENS]
        if not tokens:
            return []

        placeholders = ", ".join("?" * len(tokens))
        async with self._db.execute(
            f"""
            SELECT a.article_id      AS article_id,
                   a.title           AS title,
                   SUM(t.occurrences) AS occurrences
              FROM article_tokens t
              JOIN indexed_articles a ON a.article_id = t.article_id
             WHERE t.token IN ({placeholders})
             GROUP BY a.article_id, a.title
             ORDER BY occurrences DESC, a.title ASC
             LIMIT ?
            """,
            (*tokens, limit),
        ) as cursor:
            rows = await cursor.fetchall()

        return [
            SearchHit(
                article_id=UUID(row["article_id"]),
                title=row["title"],
                occurrences=row["occurrences"],
            )
            for row in rows
        ]
