from fastapi import Request

from .outbox import OutboxRelay
from .service import ArticleService


def get_article_service(request: Request) -> ArticleService:
    return request.app.state.article_service


def get_outbox_relay(request: Request) -> OutboxRelay:
    return request.app.state.outbox_relay
