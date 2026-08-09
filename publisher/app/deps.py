from fastapi import Request

from .service import ArticleService


def get_article_service(request: Request) -> ArticleService:
    """Достаёт ArticleService из app.state, куда он кладётся один раз
    в lifespan при старте приложения (см. main.py)."""
    return request.app.state.article_service
