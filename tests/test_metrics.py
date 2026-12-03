"""Prometheus metrics: the API's /metrics endpoint (multiprocess mode) and the worker's
metrics. conftest.py points PROMETHEUS_MULTIPROC_DIR at a fresh directory, so these
run in the same mode as the real API. Counters keep counting across tests, so every
test uses its own tenant name or compares before and after."""

import os
import subprocess
import sys
import uuid

import pytest
from prometheus_client import CollectorRegistry, multiprocess
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import Settings, get_settings
from app.services import queue
from tests.test_rate_limit import clock  # noqa: F401 (fixture)
from tests.test_worker import RecordingSender, claim_and_process, queue_one
from worker import metrics as worker_metrics

NOTIFICATION_ROUTE = "/v1/notifications/{notification_id}"


def sample(name: str, **labels) -> float:
    """Current value summed over every process, as /metrics would report it."""
    registry = CollectorRegistry()
    multiprocess.MultiProcessCollector(registry)
    return registry.get_sample_value(name, labels) or 0.0


def unique(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


# --- /metrics ------------------------------------------------------------------------------


def test_metrics_endpoint_serves_prometheus_text(client):
    client.get("/health")
    r = client.get("/metrics")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/plain")
    assert "# TYPE http_requests_total counter" in r.text
    assert "# TYPE http_request_duration_seconds histogram" in r.text


def test_requests_are_labelled_with_the_route_template_and_tenant(api):
    name = unique("acme")
    _, headers = api.tenant_with_key(name)
    raw_id = str(uuid.uuid4())

    assert api.client.get(f"/v1/notifications/{raw_id}", headers=headers).status_code == 404

    labels = {"route": NOTIFICATION_ROUTE, "method": "GET", "status": "404", "tenant": name}
    assert sample("http_requests_total", **labels) == 1
    assert sample("http_request_duration_seconds_count", route=NOTIFICATION_ROUTE) >= 1
    assert raw_id not in api.client.get("/metrics").text  # the raw path never becomes a label


def test_paths_without_a_route_share_one_label(client):
    before = sample("http_requests_total", route="unmatched", method="GET", status="404", tenant="none")
    raw = f"/no-such-page/{uuid.uuid4()}"
    assert client.get(raw).status_code == 404

    assert sample("http_requests_total", route="unmatched", method="GET", status="404", tenant="none") == before + 1
    assert raw not in client.get("/metrics").text


def test_metrics_endpoint_does_not_count_itself(client):
    client.get("/metrics")
    assert 'route="/metrics"' not in client.get("/metrics").text


def test_rate_limited_requests_are_counted_per_tenant(api, clock, monkeypatch):  # noqa: F811
    monkeypatch.setattr(get_settings(), "rate_limit_free_burst", 1)
    name = unique("limited")
    _, headers = api.tenant_with_key(name)

    assert [api.client.get("/v1/customers", headers=headers).status_code for _ in range(2)] == [200, 429]

    assert sample("rate_limited_total", tenant=name) == 1
    assert sample("http_requests_total", route="/v1/customers", method="GET", status="429", tenant=name) == 1


def test_backpressure_is_counted_per_tenant(api, monkeypatch):
    monkeypatch.setattr(get_settings(), "tenant_max_queue", 1)
    name = unique("busy")
    tenant, headers = api.tenant_with_key(name)
    customer = api.add_customer(tenant["id"], "b@example.com")
    send = {"customer_id": customer, "subject": "s", "body": "b"}

    assert [api.client.post("/v1/notifications", json=send, headers=headers).status_code for _ in range(2)] == [202, 503]

    assert sample("backpressure_total", tenant=name) == 1
    assert sample("rate_limited_total", tenant=name) == 0


def test_metrics_from_every_api_process_are_added_up(client):
    """Load tests run 4 uvicorn processes; /metrics must report their sum."""
    tenant = unique("multi")
    code = (
        "from app.metrics import REQUESTS\n"
        f"REQUESTS.labels('/x', 'GET', '200', '{tenant}').inc(3)\n"
    )
    subprocess.run([sys.executable, "-c", code], env=os.environ, check=True)  # another process

    from app.metrics import REQUESTS
    REQUESTS.labels("/x", "GET", "200", tenant).inc(2)  # this process

    assert f'http_requests_total{{method="GET",route="/x",status="200",tenant="{tenant}"}} 5.0' in client.get("/metrics").text


# --- worker ------------------------------------------------------------------------------------


def _worker_samples(tenant: str) -> dict:
    return {
        "sent": sample("emails_sent_total", tenant=tenant, result="sent"),
        "retry": sample("emails_sent_total", tenant=tenant, result="retry"),
        "failed": sample("emails_sent_total", tenant=tenant, result="failed"),
        "retries": sample("email_retries_total"),
        "latency": sample("email_delivery_latency_seconds_count", tenant=tenant),
        "jobs": sample("job_duration_seconds_count"),
    }


def _delta(before: dict, after: dict) -> dict:
    return {k: after[k] - before[k] for k in before}


def test_a_delivered_email_is_counted_and_timed(api):
    queue_one(api)  # tenant "tenant-a"
    before = _worker_samples("tenant-a")

    claim_and_process(api, RecordingSender())

    assert _delta(before, _worker_samples("tenant-a")) == {
        "sent": 1, "retry": 0, "failed": 0, "retries": 0, "latency": 1, "jobs": 1,
    }


def test_a_failed_send_counts_as_a_retry(api):
    queue_one(api)
    before = _worker_samples("tenant-a")

    claim_and_process(api, RecordingSender(fail=True))

    assert _delta(before, _worker_samples("tenant-a")) == {
        "sent": 0, "retry": 1, "failed": 0, "retries": 1, "latency": 0, "jobs": 1,
    }


def test_last_failed_attempt_counts_as_failed(api):
    queue_one(api)
    before = _worker_samples("tenant-a")

    claim_and_process(api, RecordingSender(fail=True), worker_max_attempts=1)

    assert _delta(before, _worker_samples("tenant-a"))["failed"] == 1


def test_queue_gauges_report_every_tenant(api):
    busy = api.create_tenant(unique("busy"))
    idle = api.create_tenant(unique("idle"))

    async def go(redis):
        await queue.enqueue(redis, uuid.UUID(busy["id"]), *[uuid.uuid4() for _ in range(3)])
        await queue.claim(redis, "w1", max_inflight=5)  # one of busy's jobs is now in flight
        await redis.lpush(queue.DEAD, "x|dead-job")
        tenants = worker_metrics.TenantNames(async_sessionmaker(api.engine))
        await worker_metrics.refresh_queue_gauges(redis, tenants)

    api.run(go)
    assert sample("queue_depth", tenant=busy["name"]) == 2
    assert sample("inflight_jobs", tenant=busy["name"]) == 1
    assert sample("queue_depth", tenant=idle["name"]) == 0  # idle tenants report 0, not nothing
    assert sample("dead_letter_depth") == 1


# --- connection budget ---------------------------------------------------------------------------


def test_budget_check_leaves_room_for_the_postgres_exporter():
    ok = Settings()  # defaults: 84 for the app + 1 for postgres_exporter <= 100 - 3 reserved
    assert ok.db_connection_budget + ok.db_exporter_connections <= ok.postgres_max_connections - 3

    with pytest.raises(ValidationError, match="DB_EXPORTER_CONNECTIONS"):
        Settings(db_connection_budget=97, db_exporter_connections=1)


# --- where a job's time goes --------------------------------------------------------------------


def _phase_counts() -> dict:
    phases = ("db_connect", "db_load", "provider_delay", "smtp", "db_record", "redis")
    return {p: sample("job_phase_seconds_count", phase=p) for p in phases}


def test_a_job_records_its_database_and_redis_phases(api):
    queue_one(api)
    before = _phase_counts()

    claim_and_process(api, RecordingSender())  # a test sender: no provider_delay / smtp phases

    assert _delta(before, _phase_counts()) == {
        "db_connect": 1, "db_load": 1, "provider_delay": 0, "smtp": 0, "db_record": 1, "redis": 1,
    }


def test_the_smtp_sender_times_the_fake_delay_and_the_send_separately(monkeypatch):
    import asyncio

    from app.config import get_worker_settings
    from tests.test_worker_throughput import FakeSMTP
    from worker import email as worker_email

    FakeSMTP.script, FakeSMTP.opened = [], []
    monkeypatch.setattr(worker_email.aiosmtplib, "SMTP", FakeSMTP)
    settings = get_worker_settings().model_copy(update={"smtp_delay_ms": 20, "smtp_fail_rate": 0})
    before = (sample("job_phase_seconds_count", phase="provider_delay"),
              sample("job_phase_seconds_sum", phase="provider_delay"),
              sample("job_phase_seconds_count", phase="smtp"))

    asyncio.run(worker_email.SmtpSender(settings)(to="a@example.com", subject="s", text="t"))

    assert sample("job_phase_seconds_count", phase="provider_delay") == before[0] + 1
    assert sample("job_phase_seconds_sum", phase="provider_delay") - before[1] <= 0.02 + 0.01  # at most 20 ms
    assert sample("job_phase_seconds_count", phase="smtp") == before[2] + 1
