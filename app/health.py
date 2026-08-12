"""Health model.

Every long-running component owns a :class:`Probe`, which combines two signals:

* a lifecycle **state** (starting / running / rebalancing / stopping / stopped
  / error), driven by explicit transitions from the component, and
* a **heartbeat** -- ``beat()`` is called whenever the component proves it is
  making progress (every poll iteration, every processed record).

Liveness therefore fails not only when a component has crashed, but also when
it is *silently stuck*: still nominally "running" but with no heartbeat inside
the stall threshold.  An idle topic does not trip this, because the consume
loop beats on every poll even when the poll returns no records -- a missing
heartbeat really means the loop is wedged.

Semantics exposed to the orchestrator:

* ``live``  -- no critical probe is in ERROR or stalled.  Wire to the liveness
  probe: a failure means "restart this pod".
* ``ready`` -- every probe is RUNNING and not stalled.  Wire to the readiness
  probe: transient false during startup/rebalance is expected and harmless.
"""

import time
from enum import Enum
from typing import Any, Callable


class State(str, Enum):
    STARTING = "starting"
    RUNNING = "running"
    REBALANCING = "rebalancing"
    STOPPING = "stopping"
    STOPPED = "stopped"
    ERROR = "error"


class Probe:
    def __init__(
        self,
        name: str,
        *,
        stall_after: dict[State, float] | None = None,
        critical: bool = True,
        on_transition: Callable[[str, State], None] | None = None,
    ) -> None:
        self.name = name
        self.critical = critical
        self.state = State.STARTING
        self.error: str | None = None
        self.details: dict[str, Any] = {}
        self.started_at = time.time()
        self._stall_after = stall_after or {}
        self._on_transition = on_transition
        self._last_beat = time.monotonic()

    def beat(self) -> None:
        self._last_beat = time.monotonic()

    def transition(self, state: State, *, error: str | None = None) -> None:
        self.state = state
        self.error = error if state is State.ERROR else None
        self.beat()  # a state change is itself a sign of life; restart the stall clock
        if self._on_transition is not None:
            self._on_transition(self.name, state)

    @property
    def seconds_since_beat(self) -> float:
        return time.monotonic() - self._last_beat

    @property
    def stalled(self) -> bool:
        limit = self._stall_after.get(self.state)
        return limit is not None and self.seconds_since_beat > limit

    @property
    def live(self) -> bool:
        return self.state is not State.ERROR and not self.stalled

    @property
    def ready(self) -> bool:
        return self.state is State.RUNNING and not self.stalled

    def snapshot(self) -> dict[str, Any]:
        return {
            "state": self.state.value,
            "live": self.live,
            "ready": self.ready,
            "stalled": self.stalled,
            "seconds_since_beat": round(self.seconds_since_beat, 3),
            "error": self.error,
            "details": self.details,
        }


class HealthRegistry:
    def __init__(self) -> None:
        self.started_at = time.time()
        self._probes: dict[str, Probe] = {}

    def register(self, probe: Probe) -> Probe:
        if probe.name in self._probes:
            raise ValueError(f"duplicate probe name: {probe.name}")
        self._probes[probe.name] = probe
        return probe

    @property
    def live(self) -> bool:
        return all(p.live for p in self._probes.values() if p.critical)

    @property
    def ready(self) -> bool:
        return all(p.ready for p in self._probes.values())

    def snapshot(self) -> dict[str, Any]:
        return {
            "live": self.live,
            "ready": self.ready,
            "uptime_s": round(time.time() - self.started_at, 1),
            "components": {name: p.snapshot() for name, p in self._probes.items()},
        }
