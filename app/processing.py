"""Processing strategies: what "processed" means before an offset may commit.

The worker (consumer.py) owns polling and committing; a Processor owns the
definition of done.  The contract that preserves at-least-once semantics for
every consumer built on this skeleton:

* the worker commits only offsets returned by ``take_committable()``
* a processor marks a record committable only after the work for it is
  durably complete (handled, workflow enqueued, produced-and-acked, ...)

Two base strategies cover most consumers:

* :class:`RecordProcessor`  -- each record is processed individually and
  becomes committable as soon as ``handle()`` returns.
* :class:`BatchingProcessor` -- records accumulate until a size cap or an age
  deadline, then ``handle_batch()`` flushes them all at once; they become
  committable only after the flush succeeds.  This is the shape for "enqueue
  up to N ids per workflow" and "produce, then commit after broker acks".
"""

import asyncio
import logging
import time
from abc import ABC, abstractmethod
from typing import Any, Awaitable, Callable

from aiokafka import ConsumerRecord, TopicPartition
from prometheus_client import Counter

from . import metrics
from .config import Settings

log = logging.getLogger(__name__)


class PoisonMessageError(Exception):
    """A record failed all retry attempts and failure_policy is 'stop'."""


class FlushError(Exception):
    """A buffered batch failed all flush attempts."""


async def _attempt_with_retries(
    settings: Settings,
    description: str,
    fn: Callable[[], Awaitable[None]],
    failure_counter: Counter,
) -> bool:
    """Run fn() bounded by handler_timeout_s, retrying with exponential
    backoff.  Returns True on success, False once attempts are exhausted."""
    attempts = settings.handler_max_retries + 1
    for attempt in range(1, attempts + 1):
        try:
            async with asyncio.timeout(settings.handler_timeout_s):
                await fn()
            return True
        except asyncio.CancelledError:
            raise
        except Exception:
            failure_counter.inc()
            log.exception("%s failed (attempt %d/%d)", description, attempt, attempts)
            if attempt < attempts:
                await asyncio.sleep(settings.handler_retry_backoff_s * 2 ** (attempt - 1))
    return False


class Processor(ABC):
    def __init__(self, name: str, settings: Settings) -> None:
        self.name = name
        self.settings = settings
        self.processed = 0
        self.details: dict[str, Any] = {}
        self._committable: dict[TopicPartition, int] = {}

    async def start(self) -> None:
        """Open long-lived resources (clients, producers).  Called before the
        Kafka consumer joins the group; raising aborts worker startup."""

    async def stop(self) -> None:
        """Close resources.  Called after the consumer has left the group."""

    @abstractmethod
    async def process(self, record: ConsumerRecord) -> None:
        """Consume one record.  May do the work now or buffer it for later."""

    async def flush(self, *, force: bool = False) -> None:
        """Complete any buffered work.  Called every poll iteration with
        force=False (flush only if due) and with force=True on shutdown and
        partition revocation (flush whatever is buffered, however little)."""

    def discard(self) -> None:
        """Drop buffered, uncommitted work.  Called after a revocation flush
        so a failed flush cannot leave records that the partitions' new owner
        will also process sitting in our buffer."""

    def take_committable(self) -> dict[TopicPartition, int]:
        """Offsets that are now safe to commit.  Clears the internal map, so
        each offset is handed to the worker exactly once."""
        out, self._committable = self._committable, {}
        return out

    def _mark_processed(self, record: ConsumerRecord) -> None:
        tp = TopicPartition(record.topic, record.partition)
        self._committable[tp] = max(self._committable.get(tp, 0), record.offset + 1)
        self.processed += 1
        self.details["records_processed"] = self.processed


class RecordProcessor(Processor):
    """Process each record individually; committable when handle() returns.

    ``handle()`` must fully process (or durably hand off) the record before
    returning.  Failures are retried per record; after exhaustion,
    ``failure_policy`` decides between crashing the worker ("stop") and
    dropping the record ("skip").  A skipped record is *marked committable* --
    otherwise the consumer would wedge on the same poison record forever.
    """

    @abstractmethod
    async def handle(self, record: ConsumerRecord) -> None: ...

    async def process(self, record: ConsumerRecord) -> None:
        async def _once() -> None:
            start = time.perf_counter()
            await self.handle(record)
            metrics.HANDLER_DURATION.labels(record.topic).observe(time.perf_counter() - start)

        ok = await _attempt_with_retries(
            self.settings,
            f"{self.name}: handler for {record.topic}[{record.partition}] offset={record.offset}",
            _once,
            metrics.MESSAGES_FAILED.labels(record.topic),
        )
        if ok:
            metrics.MESSAGES_CONSUMED.labels(record.topic, str(record.partition)).inc()
            metrics.LAST_MESSAGE_TS.labels(self.name).set_to_current_time()
        elif self.settings.failure_policy == "skip":
            metrics.MESSAGES_SKIPPED.labels(record.topic).inc()
            log.error(
                "%s: dropping poison record %s[%d] offset=%d",
                self.name, record.topic, record.partition, record.offset,
            )
        else:
            raise PoisonMessageError(
                f"{record.topic}[{record.partition}] offset={record.offset} exhausted retries"
            )
        self._mark_processed(record)


class BatchingProcessor(Processor):
    """Accumulate records; flush at ``max_records`` or when the oldest
    buffered record reaches ``max_interval_s`` -- whichever comes first.  The
    poll loop calls ``flush()`` every iteration (~poll_timeout_ms), so the
    interval fires even while the topic is quiet.

    Offsets become committable only after ``handle_batch()`` succeeds.  There
    is deliberately no "skip" policy at batch granularity: silently dropping a
    whole batch is never a safe default, so an exhausted flush crashes the
    worker and the uncommitted records are redelivered after restart.
    """

    def __init__(
        self,
        name: str,
        settings: Settings,
        *,
        max_records: int | None = None,
        max_interval_s: float | None = None,
    ) -> None:
        super().__init__(name, settings)
        self.max_records = max_records or settings.batch_flush_max_records
        self.max_interval_s = max_interval_s or settings.batch_flush_max_interval_s
        self._buffer: list[ConsumerRecord] = []
        self._deadline: float | None = None

    @abstractmethod
    async def handle_batch(self, records: list[ConsumerRecord]) -> None: ...

    async def process(self, record: ConsumerRecord) -> None:
        if not self._buffer:
            self._deadline = time.monotonic() + self.max_interval_s
        self._buffer.append(record)
        self._track_buffer()
        if len(self._buffer) >= self.max_records:
            await self.flush(force=True)

    async def flush(self, *, force: bool = False) -> None:
        if not self._buffer:
            return
        due = (
            force
            or len(self._buffer) >= self.max_records
            or (self._deadline is not None and time.monotonic() >= self._deadline)
        )
        if not due:
            return

        records = list(self._buffer)

        async def _once() -> None:
            start = time.perf_counter()
            await self.handle_batch(records)
            metrics.FLUSH_DURATION.labels(self.name).observe(time.perf_counter() - start)

        ok = await _attempt_with_retries(
            self.settings,
            f"{self.name}: flush of {len(records)} records",
            _once,
            metrics.FLUSH_FAILURES.labels(self.name),
        )
        if not ok:
            raise FlushError(f"{self.name}: flush of {len(records)} records exhausted retries")

        for record in records:
            metrics.MESSAGES_CONSUMED.labels(record.topic, str(record.partition)).inc()
            self._mark_processed(record)
        metrics.FLUSH_SIZE.labels(self.name).observe(len(records))
        metrics.LAST_MESSAGE_TS.labels(self.name).set_to_current_time()
        self._buffer.clear()
        self._deadline = None
        self._track_buffer()

    def discard(self) -> None:
        if self._buffer:
            log.warning(
                "%s: discarding %d buffered uncommitted records (will be redelivered)",
                self.name, len(self._buffer),
            )
        self._buffer.clear()
        self._deadline = None
        self._track_buffer()

    def _track_buffer(self) -> None:
        metrics.BUFFERED_RECORDS.labels(self.name).set(len(self._buffer))
        self.details["buffered"] = len(self._buffer)
