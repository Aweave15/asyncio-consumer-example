"""Process lifecycle: signal handling, worker supervision, HTTP server.

The failure escalation ladder this implements:

1. A record fails            -> retried with backoff (consumer.py)
2. A worker crashes          -> restarted in-process with exponential backoff,
                                up to ``restart_max_attempts``
3. Restart budget exhausted  -> worker parks in ERROR, /healthz turns 503,
                                the orchestrator restarts the whole pod
4. SIGTERM/SIGINT            -> workers drain (finish + commit the in-flight
                                batch), bounded by ``shutdown_grace_s``, then
                                the HTTP server stops last so health stays
                                observable during the drain.  A second signal
                                cancels immediately.
"""

import asyncio
import logging
import signal
import time

from . import metrics
from .config import Settings
from .consumer import ConsumerWorker
from .health import HealthRegistry, State
from .server import start_http_server

log = logging.getLogger(__name__)


class Supervisor:
    def __init__(self, settings: Settings, registry: HealthRegistry) -> None:
        self.settings = settings
        self.registry = registry
        self._workers: list[ConsumerWorker] = []
        self._stop = asyncio.Event()
        self._signals_seen = 0

    def add_worker(self, worker: ConsumerWorker) -> None:
        self._workers.append(worker)

    def request_stop(self, reason: str) -> None:
        if not self._stop.is_set():
            log.info("shutdown requested: %s", reason)
            self._stop.set()

    async def run(self) -> int:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._on_signal, sig)

        server = await start_http_server(self.registry, self.settings.http_port)
        log.info("http server on :%d (/healthz /readyz /status /metrics)", self.settings.http_port)

        tasks = [
            asyncio.create_task(self._supervise(w), name=f"supervise:{w.name}")
            for w in self._workers
        ]
        # If every worker gives up (e.g. restart budgets exhausted) there is
        # nothing left to supervise -- shut down and let the exit code +
        # liveness failure tell the orchestrator.
        watcher = asyncio.create_task(self._stop_when_all_done(tasks))

        await self._stop.wait()

        log.info("draining workers (up to %.0fs)", self.settings.shutdown_grace_s)
        _, pending = await asyncio.wait(tasks, timeout=self.settings.shutdown_grace_s)
        if pending:
            log.warning("%d worker(s) did not drain in time; cancelling", len(pending))
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        watcher.cancel()

        await server.cleanup()
        failed = [w.name for w in self._workers if w.probe.state is State.ERROR]
        if failed:
            log.error("exiting with failure; workers in error state: %s", failed)
            return 1
        log.info("clean shutdown")
        return 0

    def _on_signal(self, sig: signal.Signals) -> None:
        self._signals_seen += 1
        if self._signals_seen == 1:
            self.request_stop(f"received {sig.name}")
        else:
            log.warning("second signal (%s); cancelling immediately", sig.name)
            for task in asyncio.all_tasks():
                if task is not asyncio.current_task():
                    task.cancel()

    async def _stop_when_all_done(self, tasks: list[asyncio.Task]) -> None:
        await asyncio.gather(*tasks, return_exceptions=True)
        self.request_stop("all workers exited")

    async def _supervise(self, worker: ConsumerWorker) -> None:
        s = self.settings
        attempts = 0
        while not self._stop.is_set():
            started = time.monotonic()
            try:
                await worker.run(self._stop)
                return  # clean exit: stop was requested
            except asyncio.CancelledError:
                raise
            except Exception:
                if time.monotonic() - started > s.restart_reset_after_s:
                    attempts = 0  # it ran fine for a while; treat this as a fresh failure
                attempts += 1
                metrics.WORKER_RESTARTS.labels(worker.name).inc()
                if attempts > s.restart_max_attempts:
                    # Probe is already in ERROR (set by worker.run), so
                    # /healthz now fails and the orchestrator takes over.
                    log.exception(
                        "worker %s: restart budget exhausted (%d); leaving in error state",
                        worker.name, s.restart_max_attempts,
                    )
                    return
                delay = min(
                    s.restart_backoff_base_s * 2 ** (attempts - 1),
                    s.restart_backoff_max_s,
                )
                log.exception(
                    "worker %s crashed; restart %d/%d in %.1fs",
                    worker.name, attempts, s.restart_max_attempts, delay,
                )
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                    return  # stop requested during backoff
                except TimeoutError:
                    pass
