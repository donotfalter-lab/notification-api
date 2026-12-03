"""Prometheus metrics for the email worker, served on WORKER_METRICS_PORT (9100).

Each worker container is one process with its own /metrics; Prometheus finds every
replica through Docker's DNS (dns_sd_configs on the `worker` service name).

The queue gauges (queue_depth, inflight_jobs, queue_delayed, dead_letter_depth)
describe the shared Redis queue, so every worker reports the same values: use
max by (tenant) (...) in queries, not sum.
"""

import logging

from prometheus_client import Counter, Gauge, Histogram
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Tenant
from app.services import queue

logger = logging.getLogger("worker")

QUEUE_METRICS_INTERVAL_SECONDS = 5  # matches Prometheus's scrape interval

EMAILS_SENT = Counter(
    "emails_sent_total", "Send attempts by outcome: sent, retry (will try again), failed (gave up).",
    ["tenant", "result"],
)
EMAIL_RETRIES = Counter("email_retries_total", "Failed send attempts that were scheduled for a retry.")
DELIVERY_LATENCY = Histogram(
    "email_delivery_latency_seconds",
    "From API accepting the email (created_at) to the provider accepting it (sent_at).",
    ["tenant"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800),
)
JOB_DURATION = Histogram(
    "job_duration_seconds", "Time to process one job: lock and load, send, record the result.",
    buckets=(0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2.5, 5, 10),
)
# Where a job's time goes. Phases, in order:
#   db_connect      take a connection from the pool (waits if all are busy) + pre-ping
#   db_load         BEGIN + SELECT ... FOR UPDATE (lock and load the notification)
#   provider_delay  the fake provider latency (SMTP_DELAY_MS), only in SmtpSender
#   smtp            build the message and send it to the SMTP server
#   db_record       UPDATE with the result + COMMIT
#   redis           ack / schedule retry / dead-letter in Redis
# Wall time: includes waiting for the worker's event loop, which is busy with other jobs.
JOB_PHASE = Histogram(
    "job_phase_seconds", "Time spent in each phase of a job (see worker/metrics.py).", ["phase"],
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1, 2.5),
)
# multiprocess_mode only matters when PROMETHEUS_MULTIPROC_DIR is set (the tests).
QUEUE_DEPTH = Gauge("queue_depth", "Jobs waiting in each tenant's queue.", ["tenant"], multiprocess_mode="mostrecent")
INFLIGHT = Gauge("inflight_jobs", "Jobs being processed for each tenant, across all workers.", ["tenant"],
                 multiprocess_mode="mostrecent")
DELAYED = Gauge("queue_delayed", "Jobs waiting for their retry time.", multiprocess_mode="mostrecent")
DEAD_LETTER = Gauge("dead_letter_depth", "Jobs that failed every attempt.", multiprocess_mode="mostrecent")


class TenantNames:
    """tenant id -> name, loaded from the database only when an unknown id shows up
    (a busy worker's DB connections are all taken by jobs)."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]):
        self.sessions = sessions
        self.names: dict[str, str] = {}

    async def load(self, needed: set[str]) -> dict[str, str]:
        if not self.names or not needed <= self.names.keys():
            async with self.sessions() as session:
                rows = await session.execute(select(Tenant.id, Tenant.name))
                self.names = {str(tid): name for tid, name in rows}
        return self.names


async def refresh_queue_gauges(redis: Redis, tenants: TenantNames) -> None:
    """Read the queue state from Redis and set the gauges. Every known tenant gets a
    value (0 when idle), so a tenant whose queue empties doesn't keep its last number."""
    stats = await queue.stats(redis)
    by_tenant = {t["tenant_id"]: t for t in stats["tenants"]}
    names = await tenants.load(set(by_tenant))
    for tenant_id, name in names.items():
        t = by_tenant.get(tenant_id, {})
        QUEUE_DEPTH.labels(name).set(t.get("queued", 0))
        INFLIGHT.labels(name).set(t.get("inflight", 0))
    DELAYED.set(stats["delayed"])
    DEAD_LETTER.set(stats["dead_letter"])
