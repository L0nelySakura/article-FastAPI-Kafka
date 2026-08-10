from contextlib import asynccontextmanager

from fastapi import FastAPI

from .config import settings
from .kafka_producer import KafkaEventPublisher
from .logging_config import setup_logging
from .outbox import OutboxRelay
from .routers.articles import router as articles_router
from .routers.health import router as health_router
from .service import ArticleService
from .storage import ArticleStorage


setup_logging()


@asynccontextmanager
async def lifespan(app: FastAPI):
    storage = ArticleStorage(settings.publisher_db_path)
    await storage.connect()

    publisher = KafkaEventPublisher(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_topic_articles,
    )
    await publisher.start()

    relay = OutboxRelay(storage, publisher, settings)
    await relay.start()

    app.state.outbox_relay = relay
    app.state.article_service = ArticleService(storage, relay)

    yield

    await relay.stop()
    await publisher.stop()
    await storage.close()


app = FastAPI(title="publisher", lifespan=lifespan)
app.include_router(articles_router)
app.include_router(health_router)
