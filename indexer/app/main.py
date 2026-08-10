from contextlib import asynccontextmanager

from fastapi import FastAPI

from .config import settings
from .consumer import ArticleIndexerConsumer
from .dlq import DLQPublisher
from .index_store import IndexStore
from .logging_config import setup_logging
from .routers.health import router as health_router
from .routers.search import router as search_router
from .service import SearchService


setup_logging()


@asynccontextmanager
async def lifespan(app: FastAPI):
    store = IndexStore(settings.indexer_db_path)
    await store.connect()

    dlq = DLQPublisher(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_topic_articles_dlq,
    )
    await dlq.start()

    consumer = ArticleIndexerConsumer(settings, store, dlq)
    await consumer.start()

    app.state.index_store = store
    app.state.search_service = SearchService(store, settings)
    app.state.consumer = consumer

    yield

    await consumer.stop()
    await dlq.stop()
    await store.close()


app = FastAPI(title="indexer", lifespan=lifespan)
app.include_router(search_router)
app.include_router(health_router)
