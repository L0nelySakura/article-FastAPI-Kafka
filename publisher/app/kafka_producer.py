import logging
from uuid import UUID

from aiokafka import AIOKafkaProducer

logger = logging.getLogger(__name__)


class KafkaEventPublisher:

    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self._topic = topic
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            acks="all",
            enable_idempotence=True,
        )

    async def start(self) -> None:
        await self._producer.start()
        logger.info("Kafka producer started (topic=%s)", self._topic)

    async def stop(self) -> None:
        await self._producer.stop()
        logger.info("Kafka producer stopped")

    async def publish_article_published(self, article_id: UUID, payload: str) -> None:

        await self._producer.send_and_wait(
            self._topic,
            value=payload.encode("utf-8"),
            key=str(article_id).encode("utf-8"),
        )
