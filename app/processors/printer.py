"""Use case 1: consume messages and print them.

The simplest RecordProcessor: the record is "processed" (and its offset
committable) once handle() returns.
"""

from aiokafka import ConsumerRecord

from ..processing import RecordProcessor


class PrintProcessor(RecordProcessor):
    async def handle(self, record: ConsumerRecord) -> None:
        key = record.key.decode(errors="replace") if record.key else None
        value = record.value.decode(errors="replace") if record.value else None
        print(
            f"{record.topic}[{record.partition}] offset={record.offset} key={key} value={value}",
            flush=True,
        )
