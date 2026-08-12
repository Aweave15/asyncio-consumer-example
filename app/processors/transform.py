"""Use case 3: transform each message and produce it to another topic.

A BatchingProcessor used as a produce pipeline: process() buffers records,
handle_batch() sends the transformed messages and waits for broker acks on
all of them.  Offsets commit only after the acks, so a crash mid-flush
redelivers and re-produces (at-least-once on the output topic; the idempotent
producer removes broker-side duplicates within a session, and consumers of
the output topic should tolerate the rest).

Keying the output with the source record's key preserves per-key ordering
across the hop.
"""

import json
import logging
import time

from aiokafka import AIOKafkaProducer, ConsumerRecord

from .. import metrics
from ..config import Settings
from ..processing import BatchingProcessor

log = logging.getLogger(__name__)


class TransformProcessor(BatchingProcessor):
    def __init__(self, name: str, settings: Settings) -> None:
        super().__init__(name, settings)
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.settings.kafka_bootstrap_servers,
            client_id=f"{self.settings.kafka_client_id}-{self.name}",
            acks="all",
            enable_idempotence=True,
        )
        await self._producer.start()

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()  # flushes any queued sends

    async def handle_batch(self, records: list[ConsumerRecord]) -> None:
        topic = self.settings.transform_output_topic
        # send() queues and returns a future per message; awaiting them all
        # means every message in the batch is broker-acked before offsets
        # become committable.
        futures = [
            await self._producer.send(topic, value=self.transform(record), key=record.key)
            for record in records
        ]
        for future in futures:
            await future
        metrics.MESSAGES_PRODUCED.labels(topic).inc(len(records))

    def transform(self, record: ConsumerRecord) -> bytes:
        """Replace with real transformation logic.  Raising here fails the
        flush (retries, then worker crash) -- validate in process() first if
        the input topic can contain garbage you'd rather skip."""
        payload = json.loads(record.value)
        return json.dumps(
            {
                "data": payload,
                "source_topic": record.topic,
                "source_partition": record.partition,
                "source_offset": record.offset,
                "transformed_at": time.time(),
            }
        ).encode()
