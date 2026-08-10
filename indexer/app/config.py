from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:19092"
    kafka_topic_articles: str = "article.published"
    kafka_topic_articles_dlq: str = "article.published.dlq"
    kafka_consumer_group: str = "indexer"

    indexer_db_path: str = "data/indexer.db"

    consumer_poll_timeout_ms: int = 1000
    consumer_max_records: int = 100

    consumer_max_attempts: int = 3
    consumer_retry_backoff_seconds: float = 0.5

    search_default_limit: int = 20


settings = Settings()
