from fastapi import APIRouter, Depends, Response, status

from ..config import settings
from ..deps import get_outbox_relay
from ..models import HealthResponse, OutboxStats
from ..outbox import OutboxRelay

router = APIRouter(tags=["health"])


def _is_degraded(stats: OutboxStats) -> bool:
    if not stats.relay_running:
        return True
    if stats.last_error is not None and stats.pending > 0:
        return True
    return stats.pending > settings.outbox_pending_alert_threshold


@router.get("/health", response_model=HealthResponse)
async def health(
    response: Response,
    relay: OutboxRelay = Depends(get_outbox_relay),
) -> HealthResponse:
    stats = await relay.stats()
    degraded = _is_degraded(stats)
    if degraded:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return HealthResponse(status="degraded" if degraded else "ok", outbox=stats)
