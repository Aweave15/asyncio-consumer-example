"""HTTP endpoints for orchestrators and humans.

* ``GET /healthz``  -- liveness.  503 if any critical component is in ERROR or
  stalled.  Wire to the orchestrator's liveness probe (failure => restart pod).
* ``GET /readyz``   -- readiness.  503 unless every component is RUNNING with a
  fresh heartbeat.  Transient 503s during startup/rebalance are expected.
* ``GET /status``   -- full JSON snapshot for humans: states, heartbeat ages,
  assignments, lag, last error.  The first place to look when paged.
* ``GET /metrics``  -- Prometheus exposition.
"""

from aiohttp import web
from prometheus_client import generate_latest

from .health import HealthRegistry


async def start_http_server(registry: HealthRegistry, port: int) -> web.AppRunner:
    async def healthz(_: web.Request) -> web.Response:
        snap = registry.snapshot()
        return web.json_response(snap, status=200 if snap["live"] else 503)

    async def readyz(_: web.Request) -> web.Response:
        snap = registry.snapshot()
        return web.json_response(snap, status=200 if snap["ready"] else 503)

    async def status(_: web.Request) -> web.Response:
        return web.json_response(registry.snapshot())

    async def metrics(_: web.Request) -> web.Response:
        # content_type kept simple; Prometheus accepts plain text/plain.
        return web.Response(body=generate_latest(), content_type="text/plain")

    app = web.Application()
    app.add_routes(
        [
            web.get("/healthz", healthz),
            web.get("/readyz", readyz),
            web.get("/status", status),
            web.get("/metrics", metrics),
        ]
    )
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, port=port)
    await site.start()
    return runner
