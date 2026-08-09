from datetime import datetime, timezone
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


class ArticleCreate(BaseModel):
    """Тело запроса POST /articles/."""

    title: str = Field(..., min_length=1, max_length=300)
    body: str = Field(..., min_length=1)
    author: str = Field(..., min_length=1, max_length=200)


class ArticleUpdate(BaseModel):
    """Тело запроса PUT /articles/{article_id}.

    Правка — полная замена контента статьи; версия инкрементируется
    сервером, клиент её не передаёт.
    """

    title: str = Field(..., min_length=1, max_length=300)
    body: str = Field(..., min_length=1)
    author: str = Field(..., min_length=1, max_length=200)


class Article(BaseModel):
    """Доменная модель статьи, как она хранится в publisher."""

    article_id: UUID = Field(default_factory=uuid4)
    version: int = 1
    title: str
    body: str
    author: str
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class ArticleResponse(BaseModel):
    """Тело ответа наружу — то, что видит клиент HTTP API."""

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
    """Доменное событие article.published.

    Индексатор применяет его идемпотентно по ключу (article_id, version):
    повторная доставка или доставка более старой версии не должна менять
    состояние индекса.
    """

    article_id: UUID
    version: int
    title: str
    body: str
    author: str
    published_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
