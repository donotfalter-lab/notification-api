"""Measure how much CPU one worker spends per email, optionally under cProfile.

Stop the regular workers first, so this one is the only consumer:

    docker compose stop worker
    docker compose run --rm worker python -m scripts.profile_worker --jobs 5000
    docker compose run --rm worker python -m scripts.profile_worker --jobs 5000 --no-profile
    docker compose start worker

It queues --jobs notifications spread over every tenant's customers, runs one
worker (same code and settings as the real one) until they are all finished, and
prints wall time, CPU time, CPU ms per email and, with profiling on, the top
functions by cumulative CPU time. cProfile itself adds overhead, so use
--no-profile for the per-email number.
"""

import argparse
import asyncio
import cProfile
import logging
import pstats
import time
import uuid

from redis.asyncio import Redis
from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import get_worker_settings
from app.db import make_engine
from app.models import Customer, Notification
from app.services import queue
from worker.email import SmtpSender
from worker.main import IDLE_WAIT_SECONDS, Worker


async def queue_jobs(sessions, redis: Redis, n: int) -> None:
    """Insert n queued notifications, round robin over tenants, and enqueue them."""
    async with sessions() as session:
        customers = (await session.execute(select(Customer.id, Customer.tenant_id).limit(5000))).all()
        if not customers:
            raise SystemExit("no customers: run python -m scripts.seed first")
        rows = []
        for i in range(n):
            customer_id, tenant_id = customers[i % len(customers)]
            rows.append({
                "id": uuid.uuid4(), "tenant_id": tenant_id, "customer_id": customer_id,
                "subject": "profile run", "body": "Measuring worker CPU per email.", "status": "queued",
            })
        for start in range(0, n, 1000):
            await session.execute(insert(Notification), rows[start:start + 1000])
        await session.commit()
    by_tenant: dict = {}
    for r in rows:
        by_tenant.setdefault(r["tenant_id"], []).append(r["id"])
    for tenant_id, ids in by_tenant.items():
        for start in range(0, len(ids), 1000):
            await queue.enqueue(redis, tenant_id, *ids[start:start + 1000])


async def remaining(redis: Redis) -> int:
    """Jobs not finished yet: queued, being processed, or waiting to be retried.
    Read from Redis (a few cheap calls), so the check barely shows in the profile."""
    s = await queue.stats(redis)
    return s["queued"] + s["processing"] + s["delayed"]


async def run(n: int, profiler: cProfile.Profile | None) -> None:
    settings = get_worker_settings()
    redis = Redis.from_url(settings.redis_url, decode_responses=True, socket_timeout=IDLE_WAIT_SECONDS + 5)
    engine = make_engine(settings, settings.worker_db_pool_size)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        workers = (await queue.stats(redis))["workers"]
        if workers:
            raise SystemExit(f"{workers} other worker(s) registered: run `docker compose stop worker` first")
        await queue_jobs(sessions, redis, n)
        sender = SmtpSender(settings)
        worker = Worker(settings=settings, redis=redis, sessions=sessions, send=sender)

        wall, cpu = time.perf_counter(), time.process_time()
        if profiler:
            profiler.enable()
        task = asyncio.create_task(worker.run())
        await asyncio.sleep(1)
        while await remaining(redis) > 0:
            await asyncio.sleep(1)
        worker.stopping.set()
        await task
        await sender.aclose()
        if profiler:
            profiler.disable()
        wall, cpu = time.perf_counter() - wall, time.process_time() - cpu

        print(f"\nSMTP connections opened: {sender.connections_opened}")
        print(f"{n} emails in {wall:.1f}s wall = {n / wall:.0f} emails/s with one worker")
        print(f"CPU {cpu:.1f}s = {1000 * cpu / n:.2f} ms CPU per email "
              f"(includes this script's progress checks{', and cProfile overhead' if profiler else ''})")
    finally:
        await redis.aclose()
        await engine.dispose()


def by_area(stats: pstats.Stats) -> list[tuple[str, float]]:
    """Own CPU time (tottime) grouped by library, so coroutine bookkeeping doesn't double count."""
    areas = [
        ("sqlalchemy", "SQLAlchemy (ORM, SQL compile, session)"), ("asyncpg", "asyncpg (Postgres driver)"),
        ("greenlet", "greenlet (SQLAlchemy async bridge)"), ("aiosmtplib", "aiosmtplib (SMTP protocol)"),
        ("/email/", "email package (building the message)"), ("redis", "redis-py"),
        ("/logging/", "logging"), ("asyncio", "asyncio event loop"), ("/app/", "our code (app/, worker/)"),
    ]
    totals: dict[str, float] = {}
    for (filename, _, func), (_, _, tottime, _, _) in stats.stats.items():
        key = "socket / other built-ins" if filename == "~" else next(
            (label for needle, label in areas if needle in filename), "other Python stdlib / libraries"
        )
        totals[key] = totals.get(key, 0) + tottime
    return sorted(totals.items(), key=lambda kv: -kv[1])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--jobs", type=int, default=5000)
    parser.add_argument("--top", type=int, default=15)
    parser.add_argument("--no-profile", action="store_true", help="measure CPU per email without cProfile")
    parser.add_argument("--out", default="/tmp/worker.prof", help="where to save the raw profile")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    # CPU time, not wall time: waiting on the network or asyncio.sleep doesn't count.
    profiler = None if args.no_profile else cProfile.Profile(time.process_time)
    asyncio.run(run(args.jobs, profiler))
    if profiler:
        profiler.dump_stats(args.out)
        stats = pstats.Stats(args.out)
        stats.sort_stats("cumulative").print_stats(args.top)
        stats.sort_stats("tottime").print_stats(args.top)
        total = sum(t for _, t in by_area(stats))
        print("Own CPU time by area:")
        for label, t in by_area(stats):
            print(f"  {100 * t / total:5.1f}%  {t:7.1f}s  {label}")


if __name__ == "__main__":
    main()
