from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Конфигурация indexer-сервиса.

    Поля для консьюмера и DLQ уже описаны здесь, но пока не используются —
    сам консьюмер появится на шагах 5-8 DoR (background consumer, at-least-
    once, идемпотентность, DLQ). Сейчас это только каркас, чтобы сервис
    поднимался в docker-compose вместе с publisher.
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:19092"
    kafka_topic_articles: str = "article.published"
    kafka_topic_articles_dlq: str = "article.published.dlq"
    kafka_consumer_group: str = "indexer"

    app_host: str = "0.0.0.0"
    app_port: int = 8000


settings = Settings()
