"""Prometheus metrics for the API, served at GET /metrics.

The load-test setup runs several uvicorn processes, so prometheus_client runs in
multiprocess mode whenever PROMETHEUS_MULTIPROC_DIR is set (docker compose sets it for
the api service and empties the directory before uvicorn starts): every process
writes its samples to files there, and /metrics adds them up. Without the variable
(e.g. a plain `uvicorn app.main:app`) the normal single-process registry is used.

Label values stay few: `route` is the route template ("/v1/notifications/{notification_id}"),
never the raw path, and anything that matched no route is "unmatched".
"""

import os
import time

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
    multiprocess,
)
from starlette.types import ASGIApp, Message, Receive, Scope, Send

NO_TENANT = "none"  # requests without a (valid) API key: /admin, /health, 401s
UNMATCHED = "unmatched"
METRICS_PATH = "/metrics"

REQUESTS = Counter(
    "http_requests_total", "HTTP requests answered, by route template.", ["route", "method", "status", "tenant"]
)
DURATION = Histogram(
    "http_request_duration_seconds",
    "Time until the response was fully sent, as the client saw it.",
    ["route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
RATE_LIMITED = Counter("rate_limited_total", "Requests answered 429 by the rate limiter.", ["tenant"])
BACKPRESSURE = Counter(
    "backpressure_total", "Requests answered 503 because the tenant's queue was full.", ["tenant"]
)


def tenant_of(scope: Scope) -> str:
    """Tenant name stored by the auth dependency (app.deps.get_current_tenant)."""
    return scope.get("state", {}).get("tenant_name", NO_TENANT)


def render() -> tuple[bytes, str]:
    """The current metrics in Prometheus text format, summed over all API processes."""
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)
    else:
        registry = REGISTRY
    return generate_latest(registry), CONTENT_TYPE_LATEST


class MetricsMiddleware:
    """Counts and times every request. Added last in app.main, so it is the outermost
    middleware: it sees exactly what the client got, including the timeout
    middleware's 504, and stops the clock when the response has been sent (a
    timed-out request keeps running in the background, but the client is done)."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] == METRICS_PATH:
            await self.app(scope, receive, send)
            return

        started = time.perf_counter()
        status = 500  # if the app fails before answering, the client gets a 500
        recorded = False

        def record() -> None:
            nonlocal recorded
            if recorded:
                return
            recorded = True
            route = getattr(scope.get("route"), "path", None) or UNMATCHED
            REQUESTS.labels(route, scope["method"], str(status), tenant_of(scope)).inc()
            DURATION.labels(route).observe(time.perf_counter() - started)

        async def send_and_measure(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body", False):
                record()

        try:
            await self.app(scope, receive, send_and_measure)
        finally:
            record()  # no-op if already recorded; covers exceptions and empty responses
