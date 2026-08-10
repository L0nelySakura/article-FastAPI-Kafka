from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, Field


class ArticlePublishedEvent(BaseModel):

    article_id: UUID
    version: int = Field(..., ge=1)
    title: str
    body: str
    author: str
    published_at: datetime | None = None


class SearchHit(BaseModel):

    article_id: UUID
    title: str
    occurrences: int


class SearchResponse(BaseModel):
    query: str
    total: int
    results: list[SearchHit]


class ConsumerStats(BaseModel):

    running: bool
    consumed: int
    indexed: int
    skipped: int
    dlq: int
    last_error: str | None = None
    last_event_at: datetime | None = None


class HealthResponse(BaseModel):
    status: str
    consumer: ConsumerStats
