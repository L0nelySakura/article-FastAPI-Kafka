import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from .config import settings
from .kafka_producer import KafkaEventPublisher
from .routers.articles import router as articles_router
from .service import ArticleService
from .storage import ArticleStorage

logging.basicConfig(level=logging.INFO)


@asynccontextmanager
async def lifespan(app: FastAPI):
    storage = ArticleStorage()
    publisher = KafkaEventPublisher(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_topic_articles,
    )
    await publisher.start()

    app.state.article_service = ArticleService(storage, publisher)

    yield

    await publisher.stop()


app = FastAPI(title="publisher", lifespan=lifespan)
app.include_router(articles_router)


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}
