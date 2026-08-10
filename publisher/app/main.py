import logging
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Response, status

from .config import settings
from .deps import get_outbox_relay
from .kafka_producer import KafkaEventPublisher
from .models import HealthResponse
from .outbox import OutboxRelay
from .routers.articles import router as articles_router
from .service import ArticleService
from .storage import ArticleStorage

logging.basicConfig(level=logging.INFO)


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


@app.get("/health", response_model=HealthResponse)
async def health(
    response: Response,
    relay: OutboxRelay = Depends(get_outbox_relay),
) -> HealthResponse:

    stats = await relay.stats()
    if not stats.relay_running:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return HealthResponse(status="ok" if stats.relay_running else "degraded", outbox=stats)
