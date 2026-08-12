"""Prometheus metrics, exposed on ``/metrics`` by the HTTP server.

All metrics live in the default registry.  Naming follows the convention
``kafka_*`` for consumption-level signals and ``consumer_*`` for
process/supervision-level signals.
"""

from prometheus_client import Counter, Gauge, Histogram
from prometheus_client import Enum as PromEnum

CONSUMER_STATE = PromEnum(
    "kafka_consumer_state",
    "Lifecycle state of a consumer worker",
    ["consumer"],
    states=["starting", "running", "rebalancing", "stopping", "stopped", "error"],
)

MESSAGES_CONSUMED = Counter(
    "kafka_messages_consumed_total",
    "Messages successfully processed",
    ["topic", "partition"],
)
MESSAGES_FAILED = Counter(
    "kafka_message_failures_total",
    "Handler failures, counted per attempt",
    ["topic"],
)
MESSAGES_SKIPPED = Counter(
    "kafka_messages_skipped_total",
    "Messages dropped after exhausting retries (failure_policy=skip)",
    ["topic"],
)
HANDLER_DURATION = Histogram(
    "kafka_handler_duration_seconds",
    "Wall-clock time spent in the message handler per record",
    ["topic"],
)
BATCH_SIZE = Histogram(
    "kafka_poll_batch_size",
    "Records returned per non-empty poll",
    buckets=(1, 5, 10, 25, 50, 100, 250, 500, 1000),
)
COMMITS = Counter("kafka_commits_total", "Successful offset commits")
COMMIT_FAILURES = Counter(
    "kafka_commit_failures_total",
    "Offset commits rejected (usually because the group rebalanced mid-batch)",
)
CONSUMER_LAG = Gauge(
    "kafka_consumer_lag",
    "Highwater mark minus current position, per assigned partition",
    ["topic", "partition"],
)
ASSIGNED_PARTITIONS = Gauge(
    "kafka_assigned_partitions",
    "Partitions currently assigned to this worker",
    ["consumer"],
)
REBALANCES = Counter(
    "kafka_rebalances_total",
    "Rebalance events observed (partition revocations)",
    ["consumer"],
)
LAST_MESSAGE_TS = Gauge(
    "kafka_last_message_processed_timestamp_seconds",
    "Wall-clock time the last record was successfully processed",
    ["consumer"],
)
FLUSH_DURATION = Histogram(
    "consumer_flush_duration_seconds",
    "Time to flush one accumulated batch (successful attempts)",
    ["consumer"],
)
FLUSH_SIZE = Histogram(
    "consumer_flush_size_records",
    "Records per successfully flushed batch",
    ["consumer"],
    buckets=(1, 5, 10, 25, 50, 100, 250, 500),
)
FLUSH_FAILURES = Counter(
    "consumer_flush_failures_total",
    "Failed flush attempts, counted per attempt",
    ["consumer"],
)
BUFFERED_RECORDS = Gauge(
    "consumer_buffered_records",
    "Records accumulated and awaiting flush (not yet committable)",
    ["consumer"],
)
MESSAGES_PRODUCED = Counter(
    "kafka_messages_produced_total",
    "Messages produced to output topics (broker-acked)",
    ["topic"],
)
WORKFLOWS_STARTED = Counter(
    "temporal_workflows_started_total",
    "Temporal workflows successfully started",
    ["workflow"],
)
WORKER_RESTARTS = Counter(
    "consumer_worker_restarts_total",
    "In-process worker restarts performed by the supervisor",
    ["consumer"],
)
