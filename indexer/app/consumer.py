import asyncio
import logging
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer, ConsumerRecord
from pydantic import ValidationError

from .config import Settings
from .dlq import DLQPublisher
from .index_store import IndexStore
from .models import ArticlePublishedEvent, ConsumerStats

logger = logging.getLogger(__name__)


class PoisonedMessageError(Exception):
    """Событие невозможно обработать, не попадает в DLQ"""


class ArticleIndexerConsumer:
    def __init__(self, settings: Settings, store: IndexStore, dlq: DLQPublisher) -> None:
        self._settings = settings
        self._store = store
        self._dlq = dlq

        self._consumer: AIOKafkaConsumer | None = None
        self._task: asyncio.Task | None = None
        self._stopping = asyncio.Event()

        self._running = False
        self._consumed = 0
        self._indexed = 0
        self._skipped = 0
        self._dlq_count = 0
        self._last_error: str | None = None
        self._last_event_at: datetime | None = None

    @property
    def stats(self) -> ConsumerStats:
        return ConsumerStats(
            running=self._running,
            consumed=self._consumed,
            indexed=self._indexed,
            skipped=self._skipped,
            dlq=self._dlq_count,
            last_error=self._last_error,
            last_event_at=self._last_event_at,
        )

    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            self._settings.kafka_topic_articles,
            bootstrap_servers=self._settings.kafka_bootstrap_servers,
            group_id=self._settings.kafka_consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        await self._consumer.start()

        self._stopping.clear()
        self._running = True
        self._task = asyncio.create_task(self._run(), name="article-indexer-consumer")
        logger.info(
            "consumer started topic=%s group=%s",
            self._settings.kafka_topic_articles,
            self._settings.kafka_consumer_group,
        )

    async def stop(self) -> None:
        self._stopping.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=15)
            except asyncio.TimeoutError:
                logger.warning("consumer loop did not finish in time, cancelled")
            except Exception:
                logger.exception("consumer loop finished with an error")
            self._task = None

        if self._consumer is not None:
            await self._consumer.stop()
            self._consumer = None

        self._running = False
        logger.info("consumer stopped")

    async def _run(self) -> None:
        if self._consumer is None:
            raise RuntimeError("ArticleIndexerConsumer.start() не был вызван")
        try:
            while not self._stopping.is_set():
                batches = await self._consumer.getmany(
                    timeout_ms=self._settings.consumer_poll_timeout_ms,
                    max_records=self._settings.consumer_max_records,
                )
                if not batches:
                    continue

                for _tp, messages in batches.items():
                    for message in messages:
                        await self._process(message)
                try:
                    await self._consumer.commit()
                except Exception as exc:
                    logger.warning("offset commit failed: %s", exc)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._last_error = f"{type(exc).__name__}: {exc}"
            self._running = False
            logger.exception("consumer loop crashed")
            raise

    async def _process(self, message: ConsumerRecord) -> None:
        self._consumed += 1

        try:
            event = self._parse(message)
        except PoisonedMessageError as exc:
            logger.warning(
                "poisoned message topic=%s partition=%s offset=%s: %s",
                message.topic,
                message.partition,
                message.offset,
                exc,
            )
            await self._send_to_dlq(message, reason=str(exc))
            return

        last_exc: Exception | None = None
        for attempt in range(1, self._settings.consumer_max_attempts + 1):
            try:
                applied = await self._store.apply_event(event)
                if applied:
                    self._indexed += 1
                else:
                    self._skipped += 1
                self._last_event_at = datetime.now(timezone.utc)
                logger.info(
                    "event handled id=%s version=%s applied=%s",
                    event.article_id,
                    event.version,
                    applied,
                )
                return
            except Exception as exc:
                last_exc = exc
                logger.warning(
                    "indexing failed (attempt %s/%s) id=%s: %s",
                    attempt,
                    self._settings.consumer_max_attempts,
                    event.article_id,
                    exc,
                )
                if attempt < self._settings.consumer_max_attempts:
                    await asyncio.sleep(self._settings.consumer_retry_backoff_seconds * attempt)

        await self._send_to_dlq(
            message, reason=f"indexing failed after retries: {type(last_exc).__name__}: {last_exc}"
        )

    def _parse(self, message: ConsumerRecord) -> ArticlePublishedEvent:
        if message.value is None:
            raise PoisonedMessageError("empty message value")
        try:
            return ArticlePublishedEvent.model_validate_json(message.value)
        except ValidationError as exc:
            raise PoisonedMessageError(f"payload does not match article.published: {exc}") from exc
        except (UnicodeDecodeError, ValueError) as exc:
            raise PoisonedMessageError(f"malformed payload: {exc}") from exc

    async def _send_to_dlq(self, message: ConsumerRecord, reason: str) -> None:
        await self._dlq.send(message, reason)
        self._dlq_count += 1
        self._last_error = reason
