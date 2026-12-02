"""Connection caps, request timeouts, and waiting for the queue to drain."""

import asyncio
import re
import time
from pathlib import Path

import pytest
import yaml
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from app.config import Settings, WorkerSettings, get_settings
from app.db import make_engine
from app.services import customers as customer_service
from app.services import queue
from app.timeout import RequestTimeoutMiddleware
from scripts import wait_for_drain as drain

ROOT = Path(__file__).resolve().parent.parent
POSTGRES_USABLE_CONNECTIONS = 100 - 3  # default max_connections minus superuser-reserved


# --- connections -------------------------------------------------------------------------


def test_default_pools_fit_under_the_postgres_limit_in_the_load_test_setup():
    services = yaml.safe_load((ROOT / "docker-compose.loadtest.yml").read_text())["services"]
    default = lambda expr: int(re.search(r"\$\{%s:-(\d+)\}" % expr, str(services)).group(1))  # noqa: E731
    api_processes, workers = default("API_PROCESSES"), default("WORKER_REPLICAS")

    total = (
        api_processes * Settings.model_fields["db_pool_size"].default
        + workers * WorkerSettings.model_fields["worker_db_pool_size"].default
    )

    assert total <= Settings.model_fields["db_connection_budget"].default <= POSTGRES_USABLE_CONNECTIONS - 10


def test_pool_never_grows_past_its_size_and_callers_wait_for_a_connection(test_engine):
    settings = get_settings().model_copy(update={"db_pool_timeout_seconds": 5})

    async def go():
        engine = make_engine(settings, pool_size=2)
        peak = 0

        async def use():
            nonlocal peak
            async with engine.connect() as conn:
                peak = max(peak, engine.pool.checkedout())
                await conn.execute(text("SELECT pg_sleep(0.05)"))

        await asyncio.gather(*(use() for _ in range(10)))  # all succeed, none fail
        await engine.dispose()
        return peak

    assert asyncio.run(go()) == 2


def test_waiting_too_long_for_a_connection_raises_instead_of_hanging(test_engine):
    settings = get_settings().model_copy(update={"db_pool_timeout_seconds": 0.2})

    async def go():
        engine = make_engine(settings, pool_size=1)
        async with engine.connect():
            started = time.monotonic()
            with pytest.raises(PoolTimeoutError):
                await engine.connect()
            waited = time.monotonic() - started
        await engine.dispose()
        return waited

    assert asyncio.run(go()) < 2


def test_pool_timeout_is_answered_with_503_and_retry_after(api, monkeypatch):
    _, headers = api.tenant_with_key("acme")

    async def no_connection(*args, **kwargs):
        raise PoolTimeoutError("QueuePool limit reached")

    monkeypatch.setattr(customer_service, "list_customers", no_connection)
    r = api.client.get("/v1/customers", headers=headers)

    assert r.status_code == 503
    assert r.headers["Retry-After"] == "1"
    assert set(r.json()) == {"error", "retry_after_seconds"}


# --- request timeout -----------------------------------------------------------------------


def _slow(seconds):
    async def slow(*args, **kwargs):
        await asyncio.sleep(seconds)
        return [], 0

    return slow


def test_slow_request_gets_504(api, monkeypatch):
    _, headers = api.tenant_with_key("acme")
    monkeypatch.setattr(customer_service, "list_customers", _slow(1))
    monkeypatch.setattr(get_settings(), "request_timeout_seconds", 0.3)

    r = api.client.get("/v1/customers", headers=headers)

    assert r.status_code == 504
    assert r.headers["Retry-After"] == "1"
    assert "X-RateLimit-Limit" in r.headers


def test_client_is_answered_at_the_deadline_while_the_work_finishes(monkeypatch):
    monkeypatch.setattr(get_settings(), "request_timeout_seconds", 0.2)
    events = []

    async def slow_app(scope, receive, send):
        await asyncio.sleep(0.6)
        events.append("work finished")
        await send({"type": "http.response.start", "status": 200, "headers": []})

    async def send(message):
        if message["type"] == "http.response.start":
            events.append(message["status"])

    asyncio.run(RequestTimeoutMiddleware(slow_app)({"type": "http", "path": "/v1/x"}, None, send))

    assert events == [504, "work finished"]  # answered first; the late 200 is dropped


def test_admin_requests_get_their_own_longer_limit(api, monkeypatch):
    monkeypatch.setattr(get_settings(), "request_timeout_seconds", 0.05)
    real_stats = queue.stats

    async def slowish(redis):
        await asyncio.sleep(0.2)
        return await real_stats(redis)

    monkeypatch.setattr(queue, "stats", slowish)
    assert api.client.get("/admin/queue/stats", headers=api.admin).status_code == 200


def test_timeout_between_commit_and_enqueue_never_strands_a_notification(api, monkeypatch):
    """The row is committed, then the queue push outlasts the request timeout."""
    tenant, headers = api.tenant_with_key("acme")
    customer = api.add_customer(tenant["id"], "a@example.com")
    real_enqueue = queue.enqueue

    async def slow_enqueue(*args):
        await asyncio.sleep(0.8)
        return await real_enqueue(*args)

    monkeypatch.setattr(queue, "enqueue", slow_enqueue)
    monkeypatch.setattr(get_settings(), "request_timeout_seconds", 0.4)
    headers = {**headers, "Idempotency-Key": "k1"}
    body = {"customer_id": customer, "subject": "s", "body": "b"}

    first = api.client.post("/v1/notifications", json=body, headers=headers)
    rows = api.notification_rows()

    # Whatever the client saw, the saved row is in the queue...
    assert first.status_code == 504
    assert len(rows) == 1 and api.queued_ids(tenant["id"]) == [str(rows[0]["id"])]
    # ...and retrying returns it instead of sending a second email.
    again = api.client.post("/v1/notifications", json=body, headers=headers)
    assert again.status_code == 202 and again.json()["id"] == str(rows[0]["id"])
    assert len(api.notification_rows()) == 1


def test_postgres_stops_a_statement_that_runs_too_long(test_engine):
    settings = get_settings().model_copy(update={"db_statement_timeout_seconds": 0.2})

    async def go():
        engine = make_engine(settings, pool_size=1)
        async with engine.connect() as conn:
            with pytest.raises(DBAPIError, match="statement timeout"):
                await conn.execute(text("SELECT pg_sleep(5)"))
        await engine.dispose()

    asyncio.run(go())


# --- waiting for the queue to drain ------------------------------------------------------------


def test_drain_returns_at_once_when_the_queue_is_empty(api):
    assert api.run(lambda r: drain.wait_for_drain(r, timeout=5, interval=0.01)) is True


def test_drain_waits_for_queued_and_retrying_jobs(api):
    async def go(redis):
        await queue.enqueue(redis, "t1", "job-1")
        await redis.zadd(queue.DELAYED, {"t1|job-2": 1})
        await queue.register_worker(redis, "w1", ttl_seconds=30)
        waiting = asyncio.create_task(drain.wait_for_drain(redis, timeout=5, interval=0.01))
        await asyncio.sleep(0.1)
        assert not waiting.done()
        await queue.ack(redis, "w1", await queue.claim(redis, "w1", 5))
        await asyncio.sleep(0.1)
        assert not waiting.done()  # one is still waiting to retry
        await redis.delete(queue.DELAYED)
        return await waiting

    assert api.run(go) is True


@pytest.mark.parametrize("reason", ["timeout", "no workers"])
def test_drain_gives_up(api, monkeypatch, reason):
    monkeypatch.setattr(drain, "NO_WORKERS_GRACE_SECONDS", 0.05 if reason == "no workers" else 999)

    async def go(redis):
        await queue.enqueue(redis, "t1", "job-1")
        return await drain.wait_for_drain(redis, timeout=0.2 if reason == "timeout" else 999, interval=0.01)

    assert api.run(go) is False
