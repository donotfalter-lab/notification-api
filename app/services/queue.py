"""Redis job queue for notifications (shared by the API and the worker).

Fair, per-tenant queueing. Every job is an *entry* "<tenant_id>|<notification_id>".

    queue:tenant:<tenant>               LIST   that tenant's ready jobs (API LPUSHes, workers pop the right end: FIFO)
    queue:active                        SET    tenants that currently have queued jobs
    queue:active:ring                   LIST   the same tenants, in round-robin order
    queue:inflight:<tenant>             SET    that tenant's jobs being processed right now, across all workers
    queue:wakeup                        LIST   tokens that wake idle workers when there's new work or a free slot
    notifications:processing:<worker>   LIST   entries a worker has claimed but not finished (reliable queue)
    notifications:delayed               ZSET   entries waiting to be retried; score = unix time when ready
    notifications:dead                  LIST   entries that failed every attempt
    notifications:workers               SET    ids of registered workers
    notifications:worker:<worker>       STRING heartbeat with a TTL; missing = worker is dead

How it protects tenants from each other:
- Round robin: each claim takes ONE job from the next tenant in the ring, so a
  tenant with 50,000 jobs and a tenant with 1 job are both served every cycle.
- Bulkhead: a tenant with TENANT_MAX_INFLIGHT jobs in flight is skipped, so it
  can never occupy more than that many worker slots.
- Reliable: a claimed job stays in the worker's processing list until it is
  finished; if the worker dies, its jobs go back to the front of their tenant's
  queue and their in-flight slots are released.

All multi-key steps are Lua scripts, so they are atomic across any number of
API containers and workers.

Phase 3 used one shared list (notifications:queue) holding bare ids; anything
left there is moved into per-tenant queues by the worker (migrate_legacy).
"""

import uuid

from redis.asyncio import Redis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Notification

TENANT_QUEUE_PREFIX = "queue:tenant:"
ACTIVE = "queue:active"
RING = "queue:active:ring"
INFLIGHT_PREFIX = "queue:inflight:"
WAKEUP = "queue:wakeup"
DELAYED = "notifications:delayed"
DEAD = "notifications:dead"
WORKERS = "notifications:workers"
LEGACY_QUEUE = "notifications:queue"  # Phase 3 single shared queue

WAKEUP_MAX_TOKENS = 100  # idle workers only need "something changed", not a count


def tenant_queue(tenant_id) -> str:
    return f"{TENANT_QUEUE_PREFIX}{tenant_id}"


def inflight_key(tenant_id) -> str:
    return f"{INFLIGHT_PREFIX}{tenant_id}"


def processing_key(worker_id: str) -> str:
    return f"notifications:processing:{worker_id}"


def heartbeat_key(worker_id: str) -> str:
    return f"notifications:worker:{worker_id}"


def make_entry(tenant_id, notification_id) -> str:
    return f"{tenant_id}|{notification_id}"


def parse_entry(entry: str) -> tuple[str | None, str]:
    """Return (tenant_id, notification_id). Phase 3 entries are a bare id (tenant None)."""
    tenant_id, sep, notification_id = entry.partition("|")
    return (tenant_id, notification_id) if sep else (None, entry)


# --- Lua -------------------------------------------------------------------------------

# Shared helper: make a tenant active (set + ring) if it isn't yet.
_ACTIVATE = """
local function activate(tenant)
    if redis.call('SADD', KEYS_ACTIVE, tenant) == 1 then
        redis.call('RPUSH', KEYS_RING, tenant)
    end
end
local function wake(n)
    for _ = 1, math.min(n, %d) do redis.call('LPUSH', KEYS_WAKEUP, '1') end
    redis.call('LTRIM', KEYS_WAKEUP, 0, %d - 1)
end
""" % (WAKEUP_MAX_TOKENS, WAKEUP_MAX_TOKENS)

# KEYS: tenant queue, active, ring, wakeup.  ARGV: tenant, entries...
# Returns the tenant's queue depth after the push.
_ENQUEUE_LUA = (
    "local KEYS_ACTIVE, KEYS_RING, KEYS_WAKEUP = KEYS[2], KEYS[3], KEYS[4]\n"
    + _ACTIVATE
    + """
for i = 2, #ARGV do redis.call('LPUSH', KEYS[1], ARGV[i]) end
activate(ARGV[1])
wake(#ARGV - 1)
return redis.call('LLEN', KEYS[1])
"""
)

# KEYS: active, ring, processing list.  ARGV: max in-flight per tenant, queue prefix, in-flight prefix.
# Rotate the ring; take one job from the first tenant that has work and a free slot.
# Returns the entry, or false if nothing is claimable right now.
_CLAIM_LUA = """
local max_inflight = tonumber(ARGV[1])
local n = redis.call('LLEN', KEYS[2])
for _ = 1, n do
    local tenant = redis.call('LMOVE', KEYS[2], KEYS[2], 'LEFT', 'RIGHT')
    if not tenant then return false end
    local q = ARGV[2] .. tenant
    if redis.call('LLEN', q) == 0 then
        -- Nothing left: retire the tenant until it gets new work.
        redis.call('LREM', KEYS[2], 1, tenant)
        redis.call('SREM', KEYS[1], tenant)
    elseif redis.call('SCARD', ARGV[3] .. tenant) < max_inflight then
        local entry = redis.call('RPOP', q)
        if redis.call('LLEN', q) == 0 then
            -- That was its last job: retire it now (it rejoins on new work).
            redis.call('LREM', KEYS[2], 1, tenant)
            redis.call('SREM', KEYS[1], tenant)
        end
        redis.call('LPUSH', KEYS[3], entry)
        local id = string.sub(entry, string.len(tenant) + 2)
        redis.call('SADD', ARGV[3] .. tenant, id)
        return entry
    end
    -- else: tenant is at its bulkhead cap; leave it for later, try the next one.
end
return false
"""

# KEYS: processing list, wakeup, [delayed | dead].  ARGV: entry, in-flight key, outcome, [score].
_FINISH_LUA = """
redis.call('LREM', KEYS[1], 1, ARGV[1])
local id = string.match(ARGV[1], '|(.*)$') or ARGV[1]
redis.call('SREM', ARGV[2], id)
if ARGV[3] == 'retry' then
    redis.call('ZADD', KEYS[3], ARGV[4], ARGV[1])
elseif ARGV[3] == 'dead' then
    redis.call('LPUSH', KEYS[3], ARGV[1])
end
-- A slot just freed up: wake an idle worker (this tenant may have been capped).
redis.call('LPUSH', KEYS[2], '1')
redis.call('LTRIM', KEYS[2], 0, %d - 1)
return 1
""" % WAKEUP_MAX_TOKENS

# KEYS: delayed, active, ring, wakeup, legacy queue.  ARGV: now, limit, queue prefix.
# Move due retries back to (the back of) their tenant's queue.
_PROMOTE_DUE_LUA = (
    "local KEYS_ACTIVE, KEYS_RING, KEYS_WAKEUP = KEYS[2], KEYS[3], KEYS[4]\n"
    + _ACTIVATE
    + """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
for _, entry in ipairs(due) do
    redis.call('ZREM', KEYS[1], entry)
    local tenant = string.match(entry, '^(.-)|')
    if tenant then
        redis.call('LPUSH', ARGV[3] .. tenant, entry)
        activate(tenant)
    else
        redis.call('LPUSH', KEYS[5], entry)  -- Phase 3 entry: migrate_legacy sorts it out
    end
end
if #due > 0 then wake(#due) end
return #due
"""
)

# KEYS: processing list, active, ring, wakeup, legacy queue.  ARGV: queue prefix, in-flight prefix.
# Return every job a (dead or stopping) worker holds to the FRONT of its tenant's queue.
_REQUEUE_PROCESSING_LUA = (
    "local KEYS_ACTIVE, KEYS_RING, KEYS_WAKEUP = KEYS[2], KEYS[3], KEYS[4]\n"
    + _ACTIVATE
    + """
local moved = 0
while true do
    local entry = redis.call('RPOP', KEYS[1])
    if not entry then break end
    local tenant, id = string.match(entry, '^(.-)|(.*)$')
    if tenant then
        redis.call('RPUSH', ARGV[1] .. tenant, entry)
        redis.call('SREM', ARGV[2] .. tenant, id)
        activate(tenant)
    else
        redis.call('RPUSH', KEYS[5], entry)
    end
    moved = moved + 1
end
if moved > 0 then wake(moved) end
return moved
"""
)


# --- API side ----------------------------------------------------------------------------


async def enqueue(redis: Redis, tenant_id: uuid.UUID, *notification_ids: uuid.UUID) -> int:
    """Queue jobs for one tenant. Returns that tenant's queue depth."""
    if not notification_ids:
        return await tenant_depth(redis, tenant_id)
    entries = [make_entry(tenant_id, i) for i in notification_ids]
    return await redis.eval(
        _ENQUEUE_LUA, 4, tenant_queue(tenant_id), ACTIVE, RING, WAKEUP, str(tenant_id), *entries
    )


async def tenant_depth(redis: Redis, tenant_id) -> int:
    return await redis.llen(tenant_queue(tenant_id))


async def _scan_ids(redis: Redis, prefix: str) -> set[str]:
    return {key[len(prefix):] async for key in redis.scan_iter(match=f"{prefix}*", count=500)}


async def stats(redis: Redis) -> dict:
    """Totals plus per-tenant depth. Tenants appear while they have queued or in-flight jobs."""
    workers = await redis.smembers(WORKERS)
    tenants = sorted(await redis.smembers(ACTIVE) | await _scan_ids(redis, INFLIGHT_PREFIX))

    pipe = redis.pipeline(transaction=False)
    pipe.zcard(DELAYED)
    pipe.llen(DEAD)
    pipe.llen(LEGACY_QUEUE)
    for worker_id in workers:
        pipe.llen(processing_key(worker_id))
    for tenant_id in tenants:
        pipe.llen(tenant_queue(tenant_id))
        pipe.scard(inflight_key(tenant_id))
    delayed, dead, legacy, *rest = await pipe.execute()
    processing = sum(rest[: len(workers)])
    per_tenant = rest[len(workers):]

    by_tenant = [
        {"tenant_id": t, "queued": per_tenant[2 * i], "inflight": per_tenant[2 * i + 1]}
        for i, t in enumerate(tenants)
    ]
    by_tenant.sort(key=lambda t: (-t["queued"], -t["inflight"], t["tenant_id"]))
    return {
        "queued": sum(t["queued"] for t in by_tenant) + legacy,
        "processing": processing,
        "delayed": delayed,
        "dead_letter": dead,
        "workers": len(workers),
        "tenants": by_tenant,
    }


async def _tenants_for(session: AsyncSession, ids: list[str]) -> dict[str, uuid.UUID]:
    """notification id -> tenant id, for entries that don't carry their tenant."""
    if not ids:
        return {}
    rows = await session.execute(
        select(Notification.id, Notification.tenant_id).where(Notification.id.in_([uuid.UUID(i) for i in ids]))
    )
    return {str(nid): tid for nid, tid in rows}


async def _enqueue_grouped(redis: Redis, pairs: list[tuple]) -> None:
    by_tenant: dict = {}
    for tenant_id, notification_id in pairs:
        by_tenant.setdefault(tenant_id, []).append(notification_id)
    for tenant_id, ids in by_tenant.items():
        await enqueue(redis, tenant_id, *ids)


async def replay_dead_letter(session: AsyncSession, redis: Redis) -> int:
    """Move every dead-lettered job back to its tenant's queue with fresh attempts."""
    entries = await redis.lrange(DEAD, 0, -1)
    if not entries:
        return 0

    parsed = [parse_entry(e) for e in entries]
    ids = [nid for _, nid in parsed]
    # Reset the rows first, so the worker treats them as new jobs.
    await session.execute(
        update(Notification).where(Notification.id.in_([uuid.UUID(i) for i in ids])).values(status="queued", attempts=0)
    )
    await session.commit()

    legacy = await _tenants_for(session, [nid for tid, nid in parsed if tid is None])
    pairs = [(tid or legacy.get(nid), nid) for tid, nid in parsed]
    await _enqueue_grouped(redis, [(t, n) for t, n in pairs if t is not None])

    # New dead jobs are LPUSHed to the head meanwhile; the ones we read are the
    # last len(entries) items, so trim exactly those off the tail.
    await redis.ltrim(DEAD, 0, -(len(entries) + 1))
    return len(entries)


# --- worker side ---------------------------------------------------------------------------


async def claim(redis: Redis, worker_id: str, max_inflight: int) -> str | None:
    """Take the next job, round-robin across tenants, respecting the per-tenant cap."""
    entry = await redis.eval(
        _CLAIM_LUA, 3, ACTIVE, RING, processing_key(worker_id),
        max_inflight, TENANT_QUEUE_PREFIX, INFLIGHT_PREFIX,
    )
    return entry or None


async def wait_for_work(redis: Redis, timeout: float) -> None:
    """Block until new work arrives or a slot frees up (or `timeout` seconds pass)."""
    await redis.blpop([WAKEUP], timeout=timeout)


async def _finish(redis: Redis, worker_id: str, entry: str, outcome: str, target: str = "", score: float = 0) -> None:
    tenant_id, _ = parse_entry(entry)
    keys = [processing_key(worker_id), WAKEUP] + ([target] if target else [])
    args = [entry, inflight_key(tenant_id) if tenant_id else "queue:inflight:-", outcome] + ([score] if target == DELAYED else [])
    await redis.eval(_FINISH_LUA, len(keys), *keys, *args)


async def ack(redis: Redis, worker_id: str, entry: str) -> None:
    await _finish(redis, worker_id, entry, "ack")


async def schedule_retry(redis: Redis, worker_id: str, entry: str, ready_at: float) -> None:
    await _finish(redis, worker_id, entry, "retry", DELAYED, ready_at)


async def dead_letter(redis: Redis, worker_id: str, entry: str) -> None:
    await _finish(redis, worker_id, entry, "dead", DEAD)


async def promote_due(redis: Redis, now: float, limit: int = 500) -> int:
    return await redis.eval(
        _PROMOTE_DUE_LUA, 5, DELAYED, ACTIVE, RING, WAKEUP, LEGACY_QUEUE, now, limit, TENANT_QUEUE_PREFIX
    )


async def register_worker(redis: Redis, worker_id: str, ttl_seconds: int) -> None:
    pipe = redis.pipeline(transaction=True)
    pipe.sadd(WORKERS, worker_id)
    pipe.set(heartbeat_key(worker_id), "1", ex=ttl_seconds)
    await pipe.execute()


async def heartbeat(redis: Redis, worker_id: str, ttl_seconds: int) -> bool:
    """Refresh the heartbeat and (re-)register. Returns True if the worker had to be
    added back to the registry: another worker presumed it dead (e.g. after the
    machine slept and heartbeats expired) or Redis lost the set."""
    pipe = redis.pipeline(transaction=True)
    pipe.sadd(WORKERS, worker_id)
    pipe.set(heartbeat_key(worker_id), "1", ex=ttl_seconds)
    added, _ = await pipe.execute()
    return bool(added)


async def requeue_processing(redis: Redis, worker_id: str) -> int:
    """Return every job a worker holds to the front of its tenant's queue."""
    return await redis.eval(
        _REQUEUE_PROCESSING_LUA, 5, processing_key(worker_id), ACTIVE, RING, WAKEUP, LEGACY_QUEUE,
        TENANT_QUEUE_PREFIX, INFLIGHT_PREFIX,
    )


async def unregister_worker(redis: Redis, worker_id: str) -> int:
    """Return any unfinished jobs to their queues and forget the worker."""
    moved = await requeue_processing(redis, worker_id)
    pipe = redis.pipeline(transaction=True)
    pipe.srem(WORKERS, worker_id)
    pipe.delete(heartbeat_key(worker_id), processing_key(worker_id))
    await pipe.execute()
    return moved


async def reap_dead_workers(redis: Redis, self_id: str) -> dict[str, int]:
    """Recover jobs from workers whose heartbeat expired. Returns {worker_id: jobs_moved}."""
    recovered = {}
    for worker_id in await redis.smembers(WORKERS):
        if worker_id == self_id or await redis.exists(heartbeat_key(worker_id)):
            continue
        recovered[worker_id] = await unregister_worker(redis, worker_id)
    return recovered


async def migrate_legacy(
    session: AsyncSession, redis: Redis, *, include_delayed: bool = True, batch: int = 500
) -> int:
    """Move Phase 3 jobs (bare ids in the shared queue or the delayed set) into
    per-tenant queues. Safe to call repeatedly; cheap when the shared queue is empty.
    Scanning the delayed set is the expensive part, so the worker does it once at startup."""
    moved = 0
    while ids := await redis.rpop(LEGACY_QUEUE, batch):
        tenants = await _tenants_for(session, ids)
        await _enqueue_grouped(redis, [(tenants[i], i) for i in ids if i in tenants])
        moved += len(ids)

    if not include_delayed:
        return moved
    legacy_delayed = [(m, s) for m, s in await redis.zrange(DELAYED, 0, -1, withscores=True) if "|" not in m]
    if legacy_delayed:
        tenants = await _tenants_for(session, [m for m, _ in legacy_delayed])
        pipe = redis.pipeline(transaction=True)
        for member, score in legacy_delayed:
            pipe.zrem(DELAYED, member)
            if member in tenants:
                pipe.zadd(DELAYED, {make_entry(tenants[member], member): score})
        await pipe.execute()
        moved += len(legacy_delayed)
    return moved
