"""The consumer worker: poll -> process -> commit, instrumented end to end.

The worker owns the Kafka consumer, the poll loop, heartbeats, offset commits,
lag reporting, and rebalance handling.  *What it means for a record to be
processed* is delegated to a :class:`app.processing.Processor`.  The worker
only ever commits offsets the processor has marked committable, which is what
preserves at-least-once semantics for every consumer built on this skeleton:
a crash at any point means redelivery, never loss.

Heartbeats: the probe beats on every poll (even an empty one, so an idle topic
stays healthy) and after every processed record (so a long batch of slow
messages stays healthy).  A missing heartbeat means the loop is wedged.

Rebalances: the async listener flushes buffered work and commits *while the
partitions are still owned* (the callback runs before revocation completes),
then discards anything left so the partitions' new owner re-reads it --
duplicates are possible, loss is not.
"""

import asyncio
import logging
import time

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.abc import ConsumerRebalanceListener
from aiokafka.errors import CommitFailedError, KafkaError

from . import metrics
from .config import Settings
from .health import Probe, State
from .processing import Processor

log = logging.getLogger(__name__)


class _RebalanceListener(ConsumerRebalanceListener):
    def __init__(self, worker: "ConsumerWorker") -> None:
        self._worker = worker

    async def on_partitions_revoked(self, revoked: set[TopicPartition]) -> None:
        await self._worker._on_partitions_revoked(revoked)

    async def on_partitions_assigned(self, assigned: set[TopicPartition]) -> None:
        self._worker._on_partitions_assigned(assigned)


class ConsumerWorker:
    def __init__(self, name: str, settings: Settings, processor: Processor, probe: Probe) -> None:
        self.name = name
        self.settings = settings
        self.processor = processor
        self.probe = probe
        self._consumer: AIOKafkaConsumer | None = None
        self._lag_next_refresh = 0.0

    async def run(self, stop: asyncio.Event) -> None:
        """Run until `stop` is set (clean exit) or an unrecoverable error (raises)."""
        s = self.settings
        self.probe.transition(State.STARTING)
        consumer = AIOKafkaConsumer(
            bootstrap_servers=s.kafka_bootstrap_servers,
            group_id=s.kafka_group_id,
            client_id=f"{s.kafka_client_id}-{self.name}",
            enable_auto_commit=False,
            auto_offset_reset=s.kafka_auto_offset_reset,
            session_timeout_ms=s.kafka_session_timeout_ms,
            max_poll_interval_ms=s.kafka_max_poll_interval_ms,
        )
        self._consumer = consumer
        try:
            # Startup is inside the try so any failure (broker down, temporal
            # unreachable) lands the probe in ERROR and closes resources.
            await self.processor.start()
            consumer.subscribe(topics=s.kafka_topics, listener=_RebalanceListener(self))
            await consumer.start()
            self.probe.transition(State.RUNNING)
            log.info(
                "worker %s consuming %s as group %s via %s",
                self.name, s.kafka_topics, s.kafka_group_id, type(self.processor).__name__,
            )
            while not stop.is_set():
                batches = await consumer.getmany(
                    timeout_ms=s.poll_timeout_ms, max_records=s.batch_max_records
                )
                # Beat on every poll, including empty ones: an idle topic is
                # healthy; a wedged loop is not, and only the latter goes quiet.
                self.probe.beat()
                if batches:
                    metrics.BATCH_SIZE.observe(sum(len(r) for r in batches.values()))
                for _tp, records in batches.items():
                    for record in records:
                        await self.processor.process(record)
                        self.probe.beat()  # progress inside a slow batch still counts
                # Interval/size-based flush; a no-op unless due.  Runs every
                # iteration (~poll_timeout_ms) so deadlines fire while idle.
                await self.processor.flush()
                await self._commit(consumer, self.processor.take_committable())
                self.probe.details.update(self.processor.details)
                await self._refresh_lag(consumer)
            # Graceful drain: complete buffered work and commit it before
            # leaving the group.
            self.probe.transition(State.STOPPING)
            await self.processor.flush(force=True)
            await self._commit(consumer, self.processor.take_committable())
        except asyncio.CancelledError:
            self.probe.transition(State.STOPPING)
            raise
        except Exception as exc:
            self.probe.transition(State.ERROR, error=repr(exc))
            raise
        finally:
            try:
                await consumer.stop()
            except Exception:
                log.exception("worker %s: error stopping consumer", self.name)
            try:
                await self.processor.stop()
            except Exception:
                log.exception("worker %s: error stopping processor", self.name)
            # Preserve ERROR for /status and the supervisor's exit code.
            if self.probe.state is not State.ERROR:
                self.probe.transition(State.STOPPED)
            log.info("worker %s stopped after %d records", self.name, self.processor.processed)

    async def _commit(
        self, consumer: AIOKafkaConsumer, offsets: dict[TopicPartition, int]
    ) -> None:
        if not offsets:
            return
        try:
            await consumer.commit(offsets)
            metrics.COMMITS.inc()
        except CommitFailedError:
            # The group rebalanced under us; the partitions' new owner rereads
            # from the last committed offset (at-least-once, so acceptable).
            metrics.COMMIT_FAILURES.inc()
            log.warning("commit failed after rebalance; records will be reprocessed by new owner")

    # --- rebalance callbacks (invoked from inside getmany) ----------------

    async def _on_partitions_revoked(self, revoked: set[TopicPartition]) -> None:
        metrics.REBALANCES.labels(self.name).inc()
        self.probe.transition(State.REBALANCING)
        try:
            # The partitions are still ours until this callback returns:
            # flush buffered work and commit so the next owner starts after it.
            await self.processor.flush(force=True)
            await self._commit(self._consumer, self.processor.take_committable())
        except Exception:
            log.exception(
                "worker %s: flush during rebalance failed; uncommitted records will be redelivered",
                self.name,
            )
        finally:
            self.processor.discard()
        for tp in revoked:
            try:
                metrics.CONSUMER_LAG.remove(tp.topic, str(tp.partition))
            except KeyError:
                pass
        log.info("worker %s: partitions revoked: %s", self.name, sorted(map(str, revoked)))

    def _on_partitions_assigned(self, assigned: set[TopicPartition]) -> None:
        self.probe.transition(State.RUNNING)
        metrics.ASSIGNED_PARTITIONS.labels(self.name).set(len(assigned))
        self.probe.details["assignment"] = sorted(f"{tp.topic}[{tp.partition}]" for tp in assigned)
        log.info("worker %s: partitions assigned: %s", self.name, sorted(map(str, assigned)))

    # --- lag --------------------------------------------------------------

    async def _refresh_lag(self, consumer: AIOKafkaConsumer) -> None:
        now = time.monotonic()
        if now < self._lag_next_refresh:
            return
        self._lag_next_refresh = now + self.settings.lag_refresh_interval_s
        total = 0
        for tp in consumer.assignment():
            try:
                highwater = consumer.highwater(tp)
                if highwater is None:
                    continue
                lag = max(0, highwater - await consumer.position(tp))
            except KafkaError:
                continue  # partition revoked mid-iteration; next refresh will catch up
            metrics.CONSUMER_LAG.labels(tp.topic, str(tp.partition)).set(lag)
            total += lag
        self.probe.details["total_lag"] = total
