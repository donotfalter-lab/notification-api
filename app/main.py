import logging
import math
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from app.cache import redis_client
from app.config import LOADTEST_DAILY_EMAIL_QUOTA, get_settings
from app.db import engine
from app.metrics import BACKPRESSURE, RATE_LIMITED, MetricsMiddleware, render, tenant_of
from app.routers import admin, customers, health, notifications
from app.services.limits import LimitExceeded
from app.timeout import RequestTimeoutMiddleware


logger = logging.getLogger("app")


@asynccontextmanager
async def lifespan(app: FastAPI):
    if get_settings().loadtest_mode:
        logger.warning(
            "LOADTEST_MODE is on: every daily email quota is %s. Turn it off outside load tests.",
            f"{LOADTEST_DAILY_EMAIL_QUOTA:,}",
        )
    yield
    await redis_client.aclose()
    await engine.dispose()


app = FastAPI(title="Notification API", version="0.1.0", lifespan=lifespan)


@app.exception_handler(LimitExceeded)
async def limit_exceeded_handler(request: Request, exc: LimitExceeded) -> JSONResponse:
    if exc.status_code == 429:
        RATE_LIMITED.labels(tenant_of(request.scope)).inc()
    elif exc.status_code == 503:
        BACKPRESSURE.labels(tenant_of(request.scope)).inc()
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.error, "retry_after_seconds": exc.retry_after_seconds},
        headers={**exc.headers, "Retry-After": str(max(1, math.ceil(exc.retry_after_seconds)))},
    )


@app.exception_handler(PoolTimeoutError)
async def pool_timeout_handler(request: Request, exc: PoolTimeoutError) -> JSONResponse:
    logger.warning("No database connection became free in time; answering 503")
    return JSONResponse(
        status_code=503,
        content={"error": "The service is busy. Retry shortly.", "retry_after_seconds": 1},
        headers={"Retry-After": "1"},
    )


@app.middleware("http")
async def add_rate_limit_headers(request: Request, call_next):
    """Copy X-RateLimit-* (set by the rate limit dependency) onto every response,
    including 404s and 422s raised after the limit check."""
    response = await call_next(request)
    for name, value in getattr(request.state, "rate_limit_headers", {}).items():
        response.headers[name] = value
    return response


app.add_middleware(RequestTimeoutMiddleware)
app.add_middleware(MetricsMiddleware)  # added last, so it wraps everything above (even timeouts)


@app.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    """Prometheus scrape endpoint (all API processes combined)."""
    body, content_type = render()
    return Response(body, media_type=content_type)

app.include_router(health.router)
app.include_router(customers.router)
app.include_router(notifications.router)
app.include_router(admin.router)
