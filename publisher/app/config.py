from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:19092"
    kafka_topic_articles: str = "article.published"

    publisher_db_path: str = "data/publisher.db"
    outbox_poll_interval_seconds: float = 2.0

    outbox_batch_size: int = 100

    app_host: str = "0.0.0.0"
    app_port: int = 8000


settings = Settings()
