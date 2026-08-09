import logging

from aiokafka import AIOKafkaProducer

from .models import ArticlePublishedEvent

logger = logging.getLogger(__name__)


class KafkaEventPublisher:
    """Инкапсулирует всё общение с Kafka на стороне publisher.

    Ключ сообщения — article_id: все события одной статьи попадают в одну
    партицию и обрабатываются индексатором строго по порядку. Это важно при
    конкурентных правках одной статьи — без этого две PUT-версии могли бы
    попасть в разные партиции и обработаться в обратном порядке, откатив
    индекс к более старой версии.
    """

    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self._topic = topic
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda event: event.model_dump_json().encode("utf-8"),
            key_serializer=lambda article_id: str(article_id).encode("utf-8"),
            acks="all",
            enable_idempotence=True,
        )

    async def start(self) -> None:
        await self._producer.start()
        logger.info("Kafka producer started (topic=%s)", self._topic)

    async def stop(self) -> None:
        await self._producer.stop()
        logger.info("Kafka producer stopped")

    async def publish_article_published(self, event: ArticlePublishedEvent) -> None:
        """Публикует событие и дожидается ack от брокера.

        Это и есть та самая гарантия "факт публикации в брокер" из условия
        задания — send_and_wait ждёт подтверждения от Kafka, а не доставки
        и обработки события индексатором (которая происходит асинхронно,
        отдельным процессом, и не блокирует этот вызов).
        """
        await self._producer.send_and_wait(
            self._topic,
            value=event,
            key=event.article_id,
        )
