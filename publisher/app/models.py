from datetime import datetime, timezone
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


MAX_BODY_LENGTH = 200_000


class ArticleCreate(BaseModel):

    title: str = Field(..., min_length=1, max_length=300)
    body: str = Field(..., min_length=1, max_length=MAX_BODY_LENGTH)
    author: str = Field(..., min_length=1, max_length=200)


class ArticleUpdate(BaseModel):

    title: str = Field(..., min_length=1, max_length=300)
    body: str = Field(..., min_length=1, max_length=MAX_BODY_LENGTH)
    author: str = Field(..., min_length=1, max_length=200)


class Article(BaseModel):

    article_id: UUID = Field(default_factory=uuid4)
    version: int = 1
    title: str
    body: str
    author: str
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class ArticleResponse(BaseModel):

    article_id: UUID
    version: int
    title: str
    body: str
    author: str
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_article(cls, article: Article) -> "ArticleResponse":
        return cls(**article.model_dump())


class ArticlePublishedEvent(BaseModel):

    article_id: UUID
    version: int
    title: str
    body: str
    author: str
    published_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @classmethod
    def from_article(cls, article: Article) -> "ArticlePublishedEvent":
        return cls(
            article_id=article.article_id,
            version=article.version,
            title=article.title,
            body=article.body,
            author=article.author,
        )


class OutboxStats(BaseModel):

    relay_running: bool
    pending: int
    failed: int
    published: int
    last_error: str | None = None


class HealthResponse(BaseModel):
    status: str
    outbox: OutboxStats
