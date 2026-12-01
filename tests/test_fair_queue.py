import asyncio
import uuid

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import get_settings
from app.services import queue
from tests.test_worker import RecordingSender, make_worker

A, B, C = "tenant-a", "tenant-b", "tenant-c"


def _ids(n):
    return [str(uuid.uuid4()) for _ in range(n)]


def _tenant_of(entry):
    return queue.parse_entry(entry)[0]


# --- round robin --------------------------------------------------------------------------


def test_round_robin_serves_every_tenant_each_cycle(api):
    async def go(redis):
        await queue.enqueue(redis, A, *_ids(50))  # the noisy one, queued first
        await queue.enqueue(redis, B, *_ids(1))
        await queue.enqueue(redis, C, *_ids(1))
        return [_tenant_of(await queue.claim(redis, "w1", max_inflight=100)) for _ in range(6)]

    order = api.run(go)
    # One job from each tenant per turn: B and C are served in the first cycle,
    # not after A's 50 jobs.
    assert order[:3] == [A, B, C]
    assert order[3:] == [A, A, A]  # B and C are empty, so A gets everything after


def test_tenant_with_empty_queue_leaves_rotation_and_rejoins_on_new_work(api):
    async def go(redis):
        await queue.enqueue(redis, A, *_ids(1))
        await queue.claim(redis, "w1", max_inflight=5)
        assert await queue.claim(redis, "w1", max_inflight=5) is None  # A now empty -> retired
        retired = await redis.smembers(queue.ACTIVE), await redis.lrange(queue.RING, 0, -1)
        await queue.enqueue(redis, A, *_ids(1))
        return retired, await redis.smembers(queue.ACTIVE), await redis.lrange(queue.RING, 0, -1)

    retired, active, ring = api.run(go)
    assert retired == (set(), [])
    assert active == {A} and ring == [A]


# --- bulkhead -------------------------------------------------------------------------------


def test_bulkhead_caps_a_tenant_across_all_workers(api):
    async def go(redis):
        await queue.enqueue(redis, A, *_ids(10))
        w1 = [await queue.claim(redis, "w1", max_inflight=5) for _ in range(3)]
        w2 = [await queue.claim(redis, "w2", max_inflight=5) for _ in range(2)]
        capped = await queue.claim(redis, "w2", max_inflight=5)  # A already has 5 in flight

        await queue.enqueue(redis, B, *_ids(1))
        other_tenant = await queue.claim(redis, "w2", max_inflight=5)  # B isn't blocked by A

        await queue.ack(redis, "w1", w1[0])  # one of A's jobs finishes
        after_ack = await queue.claim(redis, "w1", max_inflight=5)
        return w1 + w2, capped, other_tenant, after_ack, await redis.scard(queue.inflight_key(A))

    first_five, capped, other_tenant, after_ack, inflight = api.run(go)
    assert all(e is not None and _tenant_of(e) == A for e in first_five)
    assert capped is None
    assert _tenant_of(other_tenant) == B
    assert _tenant_of(after_ack) == A
    assert inflight == 5


def test_retry_and_dead_letter_release_the_bulkhead_slot(api):
    async def go(redis):
        await queue.enqueue(redis, A, *_ids(2))
        e1 = await queue.claim(redis, "w1", max_inflight=5)
        e2 = await queue.claim(redis, "w1", max_inflight=5)
        await queue.schedule_retry(redis, "w1", e1, ready_at=0)
        await queue.dead_letter(redis, "w1", e2)
        return await redis.scard(queue.inflight_key(A)), await redis.llen(queue.processing_key("w1"))

    assert api.run(go) == (0, 0)


# --- the worker end to end: a quiet tenant isn't stuck behind a noisy one ----------------------


@pytest.fixture
def blocking_wait(monkeypatch):
    async def wait_for_work(redis, timeout):
        await asyncio.sleep(min(timeout, 0.02))

    monkeypatch.setattr(queue, "wait_for_work", wait_for_work)


def test_quiet_tenant_is_served_right_away_behind_a_noisy_backlog(api, blocking_wait):
    noisy, noisy_headers = api.tenant_with_key("noisy")
    quiet, quiet_headers = api.tenant_with_key("quiet")
    nc = api.add_customer(noisy["id"], "n@example.com")
    qc = api.add_customer(quiet["id"], "q@example.com", name="Quinn Quiet")

    item = {"customer_id": nc, "subject": "digest", "body": "x"}
    assert api.client.post("/v1/notifications/batch", json={"notifications": [item] * 40}, headers=noisy_headers).status_code == 202
    r = api.client.post("/v1/notifications", json={"customer_id": qc, "subject": "reset code", "body": "123456"}, headers=quiet_headers)
    assert r.status_code == 202

    async def go(redis):
        sender = RecordingSender()
        worker = make_worker(api, redis, sender, worker_concurrency=2, tenant_max_inflight=5)
        run = asyncio.create_task(worker.run())
        while len(sender.sent) < 41:
            await asyncio.sleep(0.01)
        worker.stopping.set()
        await asyncio.wait_for(run, timeout=10)
        return [m["subject"] for m in sender.sent]

    subjects = api.run(go)
    # Phase 3's single FIFO queue would have sent it 41st. Round robin sends it in
    # the first cycle.
    assert subjects.index("reset code") <= 2


# --- backpressure ----------------------------------------------------------------------------


def _send(api, headers, customer_id):
    return api.client.post(
        "/v1/notifications", json={"customer_id": customer_id, "subject": "s", "body": "b"}, headers=headers
    )


def test_deep_queue_gets_503_for_that_tenant_only(api, monkeypatch):
    settings = get_settings()
    monkeypatch.setattr(settings, "tenant_max_queue", 3)
    a, a_headers = api.tenant_with_key("tenant-a")
    b, b_headers = api.tenant_with_key("tenant-b")
    ca, cb = api.add_customer(a["id"], "a@example.com"), api.add_customer(b["id"], "b@example.com")

    assert [_send(api, a_headers, ca).status_code for _ in range(3)] == [202] * 3

    r = _send(api, a_headers, ca)
    assert r.status_code == 503
    assert r.headers["Retry-After"] == str(settings.tenant_backpressure_retry_after_seconds)
    assert set(r.json()) == {"error", "retry_after_seconds"}
    assert "other tenants are unaffected" in r.json()["error"]

    # Another tenant at the same moment: fine.
    assert _send(api, b_headers, cb).status_code == 202
    # Nothing was saved for the rejected request.
    assert len(api.queued_ids(a["id"])) == 3 and len(api.notification_rows()) == 4


def test_batch_that_would_overfill_the_queue_is_rejected(api, monkeypatch):
    monkeypatch.setattr(get_settings(), "tenant_max_queue", 5)
    a, headers = api.tenant_with_key("tenant-a")
    ca = api.add_customer(a["id"], "a@example.com")
    item = {"customer_id": ca, "subject": "s", "body": "b"}

    assert api.client.post("/v1/notifications/batch", json={"notifications": [item] * 4}, headers=headers).status_code == 202
    r = api.client.post("/v1/notifications/batch", json={"notifications": [item] * 2}, headers=headers)
    assert r.status_code == 503
    assert len(api.queued_ids(a["id"])) == 4


def test_backpressure_lifts_once_the_queue_drains(api, monkeypatch):
    monkeypatch.setattr(get_settings(), "tenant_max_queue", 1)
    a, headers = api.tenant_with_key("tenant-a")
    ca = api.add_customer(a["id"], "a@example.com")
    assert _send(api, headers, ca).status_code == 202
    assert _send(api, headers, ca).status_code == 503

    async def drain(redis):
        entry = await queue.claim(redis, "w1", max_inflight=5)
        await queue.ack(redis, "w1", entry)

    api.run(drain)
    assert _send(api, headers, ca).status_code == 202


# --- stats ---------------------------------------------------------------------------------


def test_queue_stats_show_depth_per_tenant(api):
    a = api.create_tenant("acme")
    b = api.create_tenant("initech")

    async def go(redis):
        await queue.enqueue(redis, uuid.UUID(a["id"]), *_ids(3))
        await queue.enqueue(redis, uuid.UUID(b["id"]), *_ids(1))
        await queue.claim(redis, "w1", max_inflight=5)  # takes one of acme's (first in the ring)
        await queue.register_worker(redis, "w1", ttl_seconds=30)

    api.run(go)
    stats = api.client.get("/admin/queue/stats", headers=api.admin).json()

    assert (stats["queued"], stats["processing"], stats["workers"]) == (3, 1, 1)
    assert stats["tenants"] == [
        {"tenant_id": a["id"], "tenant": "acme", "queued": 2, "inflight": 1},
        {"tenant_id": b["id"], "tenant": "initech", "queued": 1, "inflight": 0},
    ]


# --- upgrading from the Phase 3 shared queue --------------------------------------------------


def test_legacy_jobs_move_into_their_tenants_queue(api):
    tenant, headers = api.tenant_with_key("tenant-a")
    customer = api.add_customer(tenant["id"], "a@example.com")
    queued = _send(api, headers, customer).json()["id"]
    retrying = _send(api, headers, customer).json()["id"]

    async def go(redis):
        # Pretend both were queued by Phase 3: bare ids in the old shared structures.
        await redis.delete(queue.tenant_queue(tenant["id"]))
        await redis.lpush(queue.LEGACY_QUEUE, queued)
        await redis.zadd(queue.DELAYED, {retrying: 123.0})
        async with async_sessionmaker(api.engine)() as session:
            moved = await queue.migrate_legacy(session, redis)
        return moved, await redis.llen(queue.LEGACY_QUEUE), await redis.zrange(queue.DELAYED, 0, -1, withscores=True)

    moved, legacy_left, delayed = api.run(go)
    assert moved == 2 and legacy_left == 0
    assert api.queued_ids(tenant["id"]) == [queued]
    assert delayed == [(f"{tenant['id']}|{retrying}", 123.0)]
