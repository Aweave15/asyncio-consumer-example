"""Use case 2: batch ids from messages into Temporal workflow starts.

A BatchingProcessor: ids accumulate until 100 are buffered *or* the oldest
buffered id is ``batch_flush_max_interval_s`` old, whichever comes first --
so 55 ids sitting for the interval still get their own workflow.

"Processed" means the workflow start RPC succeeded (fire-and-forget; we never
wait for workflow completion).  Offsets commit only after that, so a crash
between buffering and starting redelivers the ids.  At-least-once therefore
means a batch can occasionally be enqueued twice with overlapping ids -- the
workflow (or its activities) should be idempotent per id.  If exact batch
dedup matters, derive the workflow id from a hash of the sorted ids instead
of a uuid: an identical redelivered batch then collides and
WorkflowAlreadyStartedError (already treated as success below) makes the
retry a no-op.  Never derive it from offsets alone -- after a crash the same
starting offset can produce a *different* batch, and a false collision would
silently drop the extra ids.
"""

import json
import logging
import uuid

from aiokafka import ConsumerRecord
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError

from .. import metrics
from ..config import Settings
from ..processing import BatchingProcessor

log = logging.getLogger(__name__)

# The workflow's input contract: at most this many ids per start.
MAX_IDS_PER_WORKFLOW = 100


class TemporalEnqueueProcessor(BatchingProcessor):
    def __init__(self, name: str, settings: Settings) -> None:
        super().__init__(
            name,
            settings,
            max_records=min(settings.batch_flush_max_records, MAX_IDS_PER_WORKFLOW),
        )
        self._client: Client | None = None

    async def start(self) -> None:
        # Raising here aborts worker startup -> probe goes ERROR, supervisor
        # retries with backoff, /healthz eventually fails.  Same ladder as a
        # dead broker.
        self._client = await Client.connect(
            self.settings.temporal_host, namespace=self.settings.temporal_namespace
        )
        log.info(
            "connected to temporal at %s namespace=%s",
            self.settings.temporal_host, self.settings.temporal_namespace,
        )

    async def handle_batch(self, records: list[ConsumerRecord]) -> None:
        ids = [self._extract_id(record) for record in records]
        workflow_id = f"{self.settings.temporal_workflow_id_prefix}-{uuid.uuid4().hex}"
        try:
            await self._client.start_workflow(
                self.settings.temporal_workflow,
                ids,
                id=workflow_id,
                task_queue=self.settings.temporal_task_queue,
            )
        except WorkflowAlreadyStartedError:
            # Only reachable with deterministic workflow ids (see module
            # docstring): the batch was already enqueued on a prior attempt.
            log.info("workflow %s already started; treating as success", workflow_id)
        metrics.WORKFLOWS_STARTED.labels(self.settings.temporal_workflow).inc()
        log.info("started workflow %s with %d ids", workflow_id, len(ids))

    def _extract_id(self, record: ConsumerRecord):
        # A malformed record makes the whole flush fail -> retries -> worker
        # crash -> redelivery of the same poison record: the consumer wedges
        # (visibly, via /healthz).  If your topic can contain garbage, parse
        # and reject in process() instead, before the record enters a batch.
        return json.loads(record.value)[self.settings.temporal_id_field]
