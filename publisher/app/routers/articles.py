from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, status

from ..deps import get_article_service
from ..models import ArticleCreate, ArticleResponse, ArticleUpdate
from ..service import ArticleService

router = APIRouter(prefix="/articles", tags=["articles"])


@router.post("/", response_model=ArticleResponse, status_code=status.HTTP_201_CREATED)
async def create_article(
    payload: ArticleCreate,
    service: ArticleService = Depends(get_article_service),
) -> ArticleResponse:
    article = await service.create_article(payload)
    return ArticleResponse.from_article(article)


@router.put("/{article_id}", response_model=ArticleResponse)
async def update_article(
    article_id: UUID,
    payload: ArticleUpdate,
    service: ArticleService = Depends(get_article_service),
) -> ArticleResponse:
    article = await service.update_article(article_id, payload)
    if article is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Article not found")
    return ArticleResponse.from_article(article)


@router.get("/{article_id}", response_model=ArticleResponse)
async def get_article(
    article_id: UUID,
    service: ArticleService = Depends(get_article_service),
) -> ArticleResponse:
    article = await service.get_article(article_id)
    if article is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Article not found")
    return ArticleResponse.from_article(article)
