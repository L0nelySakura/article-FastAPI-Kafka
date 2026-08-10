from fastapi import Request

from .consumer import ArticleIndexerConsumer
from .service import SearchService


def get_search_service(request: Request) -> SearchService:
    return request.app.state.search_service


def get_consumer(request: Request) -> ArticleIndexerConsumer:
    return request.app.state.consumer
