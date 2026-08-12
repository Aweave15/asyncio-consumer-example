# async-kafka-consumer-template

A skeleton for asyncio Kafka consumers (aiokafka, no Faust) whose health
endpoint tells the truth: a consumer that is crashed, stuck, or silently
wedged fails `/healthz`, not just one whose process has exited.

One image, three consumers, selected by entrypoint argument (or
`APP_CONSUMER`):

```bash
consumer printer      # consume and print each message
consumer temporal     # batch ids into Temporal workflow starts (≤100 ids each)
consumer transformer  # transform each message, produce to another topic
```

All three share the same worker, supervision, health, and metrics machinery;
each is ~40 lines of business logic. Every deployment sets its own
`APP_KAFKA_TOPICS` / `APP_KAFKA_GROUP_ID` (give each consumer its own group).

## The two core abstractions

**Probe** (`app/health.py`) — every worker owns one, combining a lifecycle
state (`starting → running ⇄ rebalancing → stopping → stopped`, or `error`)
with a heartbeat. The consume loop beats on *every* poll — including empty
polls — and after every processed record. That makes stall detection sound:
an idle topic still beats, so quiet ≠ unhealthy; the only way heartbeats stop
while the state says `running` is a genuinely wedged loop, and that fails
liveness even though the process looks fine from outside.

**Processor** (`app/processing.py`) — the worker (`app/consumer.py`) owns
polling and committing; a Processor owns *what "processed" means*. The
contract that gives every consumer at-least-once semantics:

- the worker commits only offsets the processor returns from
  `take_committable()`
- a processor marks a record committable only after its work is durably
  complete (handled / workflow-enqueued / produced-and-acked)

Two base strategies:

- `RecordProcessor` — per-record work; committable when `handle()` returns.
  Per-record retries with timeout; after exhaustion, `failure_policy` picks
  `stop` (crash worker, safest default) or `skip` (drop + count + commit past
  it, so a poison record can't wedge the group).
- `BatchingProcessor` — records accumulate until `batch_flush_max_records`
  **or** until the oldest buffered record is `batch_flush_max_interval_s` old,
  whichever comes first (so 55 records sitting for the interval still flush as
  55). `handle_batch()` flushes; offsets become committable only after it
  succeeds. No skip policy at batch granularity — an exhausted flush crashes
  the worker and the uncommitted records are redelivered.

## The three consumers

| | strategy | "processed" means | notes |
|---|---|---|---|
| `printer` | RecordProcessor | printed | `app/processors/printer.py` |
| `temporal` | BatchingProcessor | `start_workflow` RPC succeeded (fire-and-forget, never waits for completion) | ≤100 ids per workflow; batch can be re-enqueued after a crash, so make the workflow idempotent per id — or use content-hash workflow ids for exact dedup (see module docstring; never derive ids from offsets) |
| `transformer` | BatchingProcessor | transformed message broker-acked on the output topic | idempotent producer, `acks=all`; keyed by source key to preserve per-key order |

## Failure escalation ladder

1. **Work fails** (record handle or batch flush) → retried with exponential
   backoff, each attempt bounded by `handler_timeout_s` — a hung downstream
   call becomes a visible error, not a stall.
2. **Worker crashes** → supervisor restarts it in-process with backoff, up to
   `restart_max_attempts` (budget resets after `restart_reset_after_s` clean).
3. **Budget exhausted** → worker parks in `error`, `/healthz` turns 503, the
   orchestrator restarts the pod.
4. **SIGTERM** → force-flush buffered work (the partial temporal batch, queued
   produces), commit, leave the group — bounded by `shutdown_grace_s` (keep
   under `terminationGracePeriodSeconds`). HTTP server stops last so health
   stays observable during the drain. Second signal cancels immediately.

**Rebalances**: the listener flushes buffered work and commits *while the
partitions are still owned*, then discards anything left so the new owner
re-reads it — duplicates possible, loss not. That invariant (drain in-flight
work on revoke) is the main thing to protect if you add concurrent
processing.

## Endpoints

| Path | Purpose |
|---|---|
| `/healthz` | Liveness. 503 if any critical probe is `error` or stalled. Failure means "restart me". |
| `/readyz` | Readiness. 503 unless everything is `running` with a fresh heartbeat. Transient 503s during startup/rebalance are normal. |
| `/status` | Full JSON: state, heartbeat age, assignment, lag, buffered count, records processed, last error. First stop when paged. |
| `/metrics` | Prometheus exposition. |

Metrics: consumed/failed/skipped/produced counters, handler + flush duration,
flush size, buffered records, per-partition lag, assigned partitions,
rebalance and worker-restart counts, consumer state as a Prometheus enum,
workflows started, and last-processed timestamp (alert on
`time() - kafka_last_message_processed_timestamp_seconds` for freshness SLOs).

## Running locally

```bash
docker compose up -d                    # single-node Kafka on localhost:9092
python -m venv .venv && . .venv/bin/activate
pip install -e ".[temporal]"            # plain `pip install -e .` skips temporalio

# terminal 1: transform demo.events -> demo.events.transformed
APP_KAFKA_TOPICS='["demo.events"]' APP_KAFKA_GROUP_ID=transformer \
  APP_HTTP_PORT=8080 consumer transformer

# terminal 2: print the transformed output
APP_KAFKA_TOPICS='["demo.events.transformed"]' APP_KAFKA_GROUP_ID=printer \
  APP_HTTP_PORT=8081 consumer printer

# terminal 3 (needs `temporal server start-dev` running): enqueue id batches
APP_KAFKA_TOPICS='["demo.events"]' APP_KAFKA_GROUP_ID=temporal \
  APP_HTTP_PORT=8082 consumer temporal

# produce a test message
echo '{"id": 1}' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic demo.events

curl -s localhost:8080/status | python -m json.tool
```

The Dockerfile builds the single shared image; deployments override the CMD
(`printer` / `temporal` / `transformer`) or set `APP_CONSUMER`.

## Layout

```
app/
  main.py                 # entrypoint registry: the only file that knows concrete processors
  config.py               # pydantic-settings, APP_* env vars
  supervisor.py           # signals, restart budget, drain, HTTP server lifecycle
  consumer.py             # poll -> process -> commit loop, rebalance listener, lag
  processing.py           # Processor contract + RecordProcessor / BatchingProcessor
  health.py               # Probe / HealthRegistry (state machine + heartbeat)
  metrics.py              # Prometheus metric definitions
  server.py               # /healthz /readyz /status /metrics
  processors/
    printer.py            # use case 1
    temporal_enqueue.py   # use case 2
    transform.py          # use case 3
```

## Adding a consumer

Subclass `RecordProcessor` (implement `handle`) or `BatchingProcessor`
(implement `handle_batch`; open/close clients in `start`/`stop`), then add a
builder to `CONSUMERS` in `app/main.py`. Commit correctness, retries, health,
metrics, drain, and rebalance handling come from the base classes and worker.

## Extension points

- **Multiple consumers in one process**: build one Probe + ConsumerWorker
  pair each in `main.build_supervisor`; supervision, health, and drain are
  already per-worker.
- **DLQ**: produce from the `skip` branch in `RecordProcessor.process`.
- **Higher throughput**: processing is sequential within the poll loop
  (simple, ordered, correct). The next step is one worker task per assigned
  partition fed by queues — but then `on_partitions_revoked` must drain those
  queues before returning, and per-partition offsets need explicit tracking.
