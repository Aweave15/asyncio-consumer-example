"""Entrypoint and wiring: one image, one entrypoint per consumer.

    consumer printer      # use case 1: consume and print
    consumer temporal     # use case 2: batch ids into Temporal workflow starts
    consumer transformer  # use case 3: transform and produce to another topic

The consumer name can also come from the APP_CONSUMER env var (useful as the
container CMD).  Each deployment sets its own topic/group/etc via APP_* env
vars -- in particular give every consumer its own APP_KAFKA_GROUP_ID.

This module is the only place that knows concrete processors.  Builders
import lazily so e.g. running the printer never imports temporalio (which is
an optional extra).  To run several consumers in one process instead, build
one Probe + ConsumerWorker pair each and add them all to the supervisor.
"""

import argparse
import asyncio
import logging
import os
import sys
from typing import Callable

from . import metrics
from .config import Settings
from .consumer import ConsumerWorker
from .health import HealthRegistry, Probe, State
from .processing import Processor
from .supervisor import Supervisor


def _build_printer(name: str, settings: Settings) -> Processor:
    from .processors.printer import PrintProcessor

    return PrintProcessor(name, settings)


def _build_temporal(name: str, settings: Settings) -> Processor:
    from .processors.temporal_enqueue import TemporalEnqueueProcessor

    return TemporalEnqueueProcessor(name, settings)


def _build_transformer(name: str, settings: Settings) -> Processor:
    from .processors.transform import TransformProcessor

    return TransformProcessor(name, settings)


CONSUMERS: dict[str, Callable[[str, Settings], Processor]] = {
    "printer": _build_printer,
    "temporal": _build_temporal,
    "transformer": _build_transformer,
}


def build_supervisor(consumer_name: str) -> Supervisor:
    settings = Settings()
    registry = HealthRegistry()
    supervisor = Supervisor(settings, registry)

    probe = registry.register(
        Probe(
            consumer_name,
            stall_after={
                State.RUNNING: settings.stall_threshold_s,
                # Rebalances legitimately take longer than a poll cycle, but a
                # rebalance stuck for 3x the stall threshold is also a failure.
                State.REBALANCING: settings.stall_threshold_s * 3,
            },
            on_transition=lambda name, state: metrics.CONSUMER_STATE.labels(name).state(state.value),
        )
    )
    processor = CONSUMERS[consumer_name](consumer_name, settings)
    supervisor.add_worker(ConsumerWorker(consumer_name, settings, processor, probe))
    return supervisor


def main() -> None:
    parser = argparse.ArgumentParser(description="Run one of the Kafka consumers")
    parser.add_argument(
        "consumer",
        nargs="?",
        default=os.environ.get("APP_CONSUMER"),
        help=f"one of: {', '.join(sorted(CONSUMERS))} (or set APP_CONSUMER)",
    )
    args = parser.parse_args()
    if args.consumer not in CONSUMERS:
        parser.error(
            f"unknown consumer {args.consumer!r}; choose from: {', '.join(sorted(CONSUMERS))}"
        )
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    sys.exit(asyncio.run(build_supervisor(args.consumer).run()))


if __name__ == "__main__":
    main()
