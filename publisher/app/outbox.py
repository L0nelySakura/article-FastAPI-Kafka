import asyncio
import logging

from aiokafka.errors import (
    InvalidTopicError,
    KafkaConnectionError,
    KafkaTimeoutError,
    MessageSizeTooLargeError,
    RecordTooLargeError,
    UnsupportedVersionError,
)

from .config import Settings
from .kafka_producer import KafkaEventPublisher
from .models import OutboxStats
from .storage import ArticleStorage, OutboxRecord

logger = logging.getLogger(__name__)

_FATAL_ERRORS = (
    MessageSizeTooLargeError,
    RecordTooLargeError,
    UnsupportedVersionError,
    InvalidTopicError,
)

_TRANSPORT_ERRORS = (KafkaConnectionError, KafkaTimeoutError)


def _is_transport_failure(exc: Exception) -> bool:
    return isinstance(exc, _TRANSPORT_ERRORS) or bool(getattr(exc, "retriable", False))


class OutboxRelay:

    def __init__(
        self,
        storage: ArticleStorage,
        publisher: KafkaEventPublisher,
        settings: Settings,
    ) -> None:
        self._storage = storage
        self._publisher = publisher
        self._settings = settings

        self._wakeup = asyncio.Event()
        self._stopping = asyncio.Event()
        self._task: asyncio.Task | None = None

        self._running = False
        self._published = 0
        self._last_error: str | None = None

    def notify(self) -> None:
        self._wakeup.set()

    async def start(self) -> None:
        self._stopping.clear()
        self._running = True
        self._task = asyncio.create_task(self._run(), name="outbox-relay")
        self._wakeup.set()
        logger.info("outbox relay started (poll=%ss)", self._settings.outbox_poll_interval_seconds)

    async def stop(self) -> None:
        self._stopping.set()
        self._wakeup.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=15)
            except asyncio.TimeoutError:
                logger.warning("outbox relay did not finish in time, cancelled")
            except Exception:
                logger.exception("outbox relay finished with an error")
            self._task = None
        self._running = False
        logger.info("outbox relay stopped")

    async def stats(self) -> OutboxStats:
        return OutboxStats(
            relay_running=self._running,
            pending=await self._storage.count_pending_events(),
            failed=await self._storage.count_failed_events(),
            published=self._published,
            last_error=self._last_error,
        )

    async def _run(self) -> None:
        try:
            while not self._stopping.is_set():
                try:
                    await asyncio.wait_for(
                        self._wakeup.wait(),
                        timeout=self._settings.outbox_poll_interval_seconds,
                    )
                except asyncio.TimeoutError:
                    pass
                self._wakeup.clear()

                await self._drain()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._last_error = f"{type(exc).__name__}: {exc}"
            self._running = False
            logger.exception("outbox relay crashed")
            raise

    async def _drain(self) -> None:
        while True:
            records = await self._storage.fetch_pending_events(self._settings.outbox_batch_size)
            if not records:
                return

            for record in records:
                try:
                    await self._publisher.publish_article_published(
                        record.article_id, record.payload
                    )
                except Exception as exc:
                    if await self._handle_failure(record, exc):
                        continue
                    return

                await self._storage.delete_event(record.id)
                self._published += 1
                self._last_error = None

            if len(records) < self._settings.outbox_batch_size:
                return

    async def _handle_failure(self, record: OutboxRecord, exc: Exception) -> bool:
        reason = f"{type(exc).__name__}: {exc}"
        self._last_error = reason

        if isinstance(exc, _FATAL_ERRORS):
            await self._storage.mark_event_failed(record.id, reason)
            logger.error("outbox event %s dead-lettered: %s", record.id, reason)
            return True

        if _is_transport_failure(exc):
            logger.warning("outbox publish blocked at id=%s: %s", record.id, reason)
            return False

        attempts = await self._storage.record_event_attempt(record.id, reason)
        if attempts >= self._settings.outbox_max_attempts:
            await self._storage.mark_event_failed(record.id, reason)
            logger.error(
                "outbox event %s dead-lettered after %s attempts: %s", record.id, attempts, reason
            )
            return True

        logger.warning(
            "outbox publish failed at id=%s (attempt %s/%s): %s",
            record.id,
            attempts,
            self._settings.outbox_max_attempts,
            reason,
        )
        return False
