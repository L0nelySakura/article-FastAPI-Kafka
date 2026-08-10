import logging
from uuid import UUID

from .models import Article, ArticleCreate, ArticleUpdate
from .outbox import OutboxRelay
from .storage import ArticleStorage

logger = logging.getLogger(__name__)


class ArticleService:
    def __init__(self, storage: ArticleStorage, relay: OutboxRelay) -> None:
        self._storage = storage
        self._relay = relay

    async def create_article(self, data: ArticleCreate) -> Article:
        article = await self._storage.create(data)
        self._relay.notify()
        logger.info("article created id=%s version=%s", article.article_id, article.version)
        return article

    async def update_article(self, article_id: UUID, data: ArticleUpdate) -> Article | None:
        article = await self._storage.update(article_id, data)
        if article is None:
            return None
        self._relay.notify()
        logger.info("article updated id=%s version=%s", article.article_id, article.version)
        return article

    async def get_article(self, article_id: UUID) -> Article | None:
        return await self._storage.get(article_id)
