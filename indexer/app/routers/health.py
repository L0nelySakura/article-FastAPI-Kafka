from fastapi import APIRouter, Depends, Response, status

from ..consumer import ArticleIndexerConsumer
from ..deps import get_consumer
from ..models import HealthResponse

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthResponse)
async def health(
    response: Response,
    consumer: ArticleIndexerConsumer = Depends(get_consumer),
) -> HealthResponse:
    stats = consumer.stats
    if not stats.running:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return HealthResponse(status="ok" if stats.running else "degraded", consumer=stats)
