"""Wait until the notification queue is empty (used by the Makefile before load tests).

    docker compose exec api python -m scripts.wait_for_drain --timeout 900

Exits 0 when nothing is queued, processing or waiting to retry; 1 if that takes
longer than the timeout, or if there is a backlog but no worker to drain it.
"""

import argparse
import asyncio
import sys
import time

from redis.asyncio import Redis

from app.config import get_settings
from app.services import queue

NO_WORKERS_GRACE_SECONDS = 30  # workers may still be starting


async def wait_for_drain(redis: Redis, timeout: float, interval: float = 2) -> bool:
    started = time.monotonic()
    last_worker_seen = started
    empty_checks = 0
    while True:
        stats = await queue.stats(redis)
        waiting = stats["queued"] + stats["processing"] + stats["delayed"]
        now = time.monotonic()
        if stats["workers"]:
            last_worker_seen = now

        # Twice in a row: the counts aren't one atomic snapshot, so a job moving
        # between lists could be missed once.
        empty_checks = empty_checks + 1 if waiting == 0 else 0
        if empty_checks == 2:
            print("queue is empty")
            return True
        if waiting:
            print(
                f"waiting for the queue to drain: queued={stats['queued']} "
                f"processing={stats['processing']} delayed={stats['delayed']} workers={stats['workers']}",
                flush=True,
            )
            if now - last_worker_seen > NO_WORKERS_GRACE_SECONDS:
                print("no workers are running, so the queue can't drain", file=sys.stderr)
                return False
        if now - started > timeout:
            print(f"queue not empty after {timeout:g}s", file=sys.stderr)
            return False
        await asyncio.sleep(interval)


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--timeout", type=float, default=900, help="seconds to wait (default 900)")
    args = parser.parse_args()
    redis = Redis.from_url(get_settings().redis_url, decode_responses=True, socket_timeout=5)
    try:
        return 0 if await wait_for_drain(redis, args.timeout) else 1
    finally:
        await redis.aclose()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
