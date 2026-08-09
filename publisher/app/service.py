import logging
from uuid import UUID

from .kafka_producer import KafkaEventPublisher
from .models import Article, ArticleCreate, ArticlePublishedEvent, ArticleUpdate
from .storage import ArticleStorage

logger = logging.getLogger(__name__)


class ArticleService:
    """Бизнес-логика publisher.

    Единственное место, которое знает и про хранилище, и про Kafka
    одновременно. Routers (HTTP-слой) вызывают только эти методы и не в
    курсе, что где-то там ещё публикуется событие в брокер.
    """

    def __init__(self, storage: ArticleStorage, publisher: KafkaEventPublisher) -> None:
        self._storage = storage
        self._publisher = publisher

    async def create_article(self, data: ArticleCreate) -> Article:
        article = await self._storage.create(data)
        await self._publish_event(article)
        logger.info("article created id=%s version=%s", article.article_id, article.version)
        return article

    async def update_article(self, article_id: UUID, data: ArticleUpdate) -> Article | None:
        article = await self._storage.update(article_id, data)
        if article is None:
            return None
        await self._publish_event(article)
        logger.info("article updated id=%s version=%s", article.article_id, article.version)
        return article

    async def get_article(self, article_id: UUID) -> Article | None:
        return await self._storage.get(article_id)

    async def _publish_event(self, article: Article) -> None:
        event = ArticlePublishedEvent(
            article_id=article.article_id,
            version=article.version,
            title=article.title,
            body=article.body,
            author=article.author,
        )
        await self._publisher.publish_article_published(event)
