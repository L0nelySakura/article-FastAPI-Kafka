import asyncio
from datetime import datetime, timezone
from uuid import UUID

from .models import Article, ArticleCreate, ArticleUpdate


class ArticleStorage:
    """Упрощённое хранилище статей publisher-сервиса — in-memory dict.

    Инкапсулирует персистентность за небольшим async-интерфейсом: сервисный
    слой не знает, что под капотом словарь, а не БД. Если позже понадобится
    SQLite/Postgres — меняется только этот класс, routers и service.py не
    трогаем.

    asyncio.Lock защищает read-modify-write при инкременте version на случай
    конкурентных PUT по одному article_id (без лока два одновременных PUT
    могли бы оба прочитать одну и ту же текущую версию до того, как первый
    успеет её перезаписать).
    """

    def __init__(self) -> None:
        self._articles: dict[UUID, Article] = {}
        self._lock = asyncio.Lock()

    async def get(self, article_id: UUID) -> Article | None:
        return self._articles.get(article_id)

    async def create(self, data: ArticleCreate) -> Article:
        article = Article(title=data.title, body=data.body, author=data.author)
        async with self._lock:
            self._articles[article.article_id] = article
        return article

    async def update(self, article_id: UUID, data: ArticleUpdate) -> Article | None:
        async with self._lock:
            existing = self._articles.get(article_id)
            if existing is None:
                return None
            updated = existing.model_copy(
                update={
                    "title": data.title,
                    "body": data.body,
                    "author": data.author,
                    "version": existing.version + 1,
                    "updated_at": datetime.now(timezone.utc),
                }
            )
            self._articles[article_id] = updated
            return updated
