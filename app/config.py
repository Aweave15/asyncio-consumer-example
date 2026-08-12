"""Application configuration.

Everything is settable via environment variables with the ``APP_`` prefix
(or a local ``.env`` file), e.g. ``APP_KAFKA_GROUP_ID=my-group``.
List values are parsed as JSON: ``APP_KAFKA_TOPICS='["orders","refunds"]'``.
"""

from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="APP_", env_file=".env", extra="ignore")

    # --- Kafka connection / group ---
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topics: list[str] = ["demo.events"]
    kafka_group_id: str = "async-python-demo"
    kafka_client_id: str = "async-python-demo"
    kafka_auto_offset_reset: Literal["earliest", "latest"] = "earliest"
    kafka_session_timeout_ms: int = 10_000
    kafka_max_poll_interval_ms: int = 300_000

    # --- Consume loop ---
    poll_timeout_ms: int = 1_000
    batch_max_records: int = 500

    # --- Handler failure policy ---
    # A handler invocation is bounded by handler_timeout_s, retried up to
    # handler_max_retries times with exponential backoff.  After that:
    #   "stop": raise, crashing the worker (supervisor restarts it; safest default)
    #   "skip": drop the record, count it in kafka_messages_skipped_total
    handler_timeout_s: float = 30.0
    handler_max_retries: int = 3
    handler_retry_backoff_s: float = 1.0
    failure_policy: Literal["stop", "skip"] = "stop"

    # --- Batching (BatchingProcessor-based consumers) ---
    # Flush when this many records are buffered, or when the oldest buffered
    # record is this old -- whichever comes first.
    batch_flush_max_records: int = 100
    batch_flush_max_interval_s: float = 5.0

    # --- Temporal consumer ---
    temporal_host: str = "localhost:7233"
    temporal_namespace: str = "default"
    temporal_task_queue: str = "demo-task-queue"
    temporal_workflow: str = "ProcessIdsBatch"
    temporal_id_field: str = "id"
    temporal_workflow_id_prefix: str = "kafka-batch"

    # --- Transformer consumer ---
    transform_output_topic: str = "demo.events.transformed"

    # --- Health / observability ---
    http_port: int = 8080
    # Liveness fails if a RUNNING worker goes this long without a heartbeat.
    # Must be comfortably larger than poll_timeout_ms + handler_timeout_s.
    stall_threshold_s: float = 60.0
    lag_refresh_interval_s: float = 5.0

    # --- Lifecycle ---
    # How long to wait for workers to drain after SIGTERM before cancelling.
    # Keep this below your orchestrator's terminationGracePeriodSeconds.
    shutdown_grace_s: float = 25.0
    # In-process restart budget before the worker is parked in ERROR
    # (which fails liveness and hands recovery to the orchestrator).
    restart_max_attempts: int = 5
    restart_backoff_base_s: float = 1.0
    restart_backoff_max_s: float = 30.0
    # A worker that ran cleanly for this long gets its restart budget back.
    restart_reset_after_s: float = 300.0
