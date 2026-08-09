from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Конфигурация publisher-сервиса.

    Значения приходят из переменных окружения (задаются в docker-compose)
    либо читаются из .env при локальном запуске без Docker.
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:19092"
    kafka_topic_articles: str = "article.published"

    app_host: str = "0.0.0.0"
    app_port: int = 8000


settings = Settings()
