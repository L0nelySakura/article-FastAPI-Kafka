import logging

from aiokafka import AIOKafkaProducer, ConsumerRecord

logger = logging.getLogger(__name__)


class DLQPublisher:

    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self._topic = topic
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            acks="all",
        )

    async def start(self) -> None:
        await self._producer.start()
        logger.info("DLQ publisher started (topic=%s)", self._topic)

    async def stop(self) -> None:
        await self._producer.stop()
        logger.info("DLQ publisher stopped")

    async def send(self, message: ConsumerRecord, reason: str) -> None:
        await self._producer.send_and_wait(
            self._topic,
            value=message.value,
            key=message.key,
            headers=[
                ("x-error-reason", reason.encode("utf-8")),
                ("x-original-topic", message.topic.encode("utf-8")),
                ("x-original-partition", str(message.partition).encode("utf-8")),
                ("x-original-offset", str(message.offset).encode("utf-8")),
            ],
        )
        logger.error(
            "message sent to DLQ topic=%s original_offset=%s reason=%s",
            self._topic,
            message.offset,
            reason,
        )
