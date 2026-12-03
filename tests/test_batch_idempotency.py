"""Idempotency-Key on POST /v1/notifications/batch."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from redis.exceptions import RedisError
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import get_settings
from app.models import NotificationBatch
from app.schemas import NotificationBatchCreate
from app.services import notifications as service
from app.services import queue
from tests.test_worker import RecordingSender, claim_and_process

BATCH = "/v1/notifications/batch"


def _body(customer_id: str, n: int = 3, subject: str = "Weekly digest") -> dict:
    return {"notifications": [{"customer_id": customer_id, "subject": subject, "body": f"item {i}"} for i in range(n)]}


def _post(api, headers, body, key=None):
    h = {**headers, **({"Idempotency-Key": key} if key else {})}
    return api.client.post(BATCH, json=body, headers=h)


def _ids(r) -> list[str]:
    return [item["id"] for item in r.json()["items"]]


def _batch_rows(api) -> list[dict]:
    async def go():
        async with api.engine.connect() as conn:
            return [dict(r._mapping) for r in await conn.execute(select(NotificationBatch))]

    return asyncio.run(go())


@pytest.fixture
def tenant(api):
    t, headers = api.tenant_with_key("acme")
    return t, headers, api.add_customer(t["id"], "ada@example.com", name="Ada Lovelace")


# --- a retry returns the original batch ---------------------------------------------------------


def test_retry_returns_the_same_batch_and_sends_each_email_once(api, tenant):
    t, headers, customer = tenant
    first = _post(api, headers, _body(customer), key="order-42-digest")
    retry = _post(api, headers, _body(customer), key="order-42-digest")

    assert first.status_code == retry.status_code == 202
    assert _ids(retry) == _ids(first)  # same ids, same order
    assert retry.headers["Idempotent-Replayed"] == "true" and "Idempotent-Replayed" not in first.headers
    assert len(api.notification_rows()) == 3  # no new rows
    assert sorted(api.queued_ids(t["id"])) == sorted(_ids(first))  # no new jobs

    # Deliver everything that was queued: exactly 3 emails go out.
    sender = RecordingSender()
    for _ in range(3):
        claim_and_process(api, sender)
    assert len(sender.sent) == 3
    assert api.queued_ids() == []

    # A later repeat shows each notification's current status, like the single endpoint.
    again = _post(api, headers, _body(customer), key="order-42-digest")
    assert _ids(again) == _ids(first)
    assert [item["status"] for item in again.json()["items"]] == ["sent"] * 3


def test_retry_doesnt_use_quota_again(api, tenant, monkeypatch):
    _, headers, customer = tenant
    monkeypatch.setattr(get_settings(), "daily_email_quota_free", 3)

    assert _post(api, headers, _body(customer, n=3), key="k1").status_code == 202  # uses all 3
    assert _post(api, headers, _body(customer, n=3), key="k1").status_code == 202  # replay: free
    assert _post(api, headers, _body(customer, n=1), key="k2").status_code == 429  # quota really is used up


def test_body_comparison_ignores_key_order(api, tenant):
    _, headers, customer = tenant
    first = _post(api, headers, _body(customer, n=1), key="k")
    reordered = {"notifications": [{"body": "item 0", "subject": "Weekly digest", "customer_id": customer}]}
    assert _ids(_post(api, headers, reordered, key="k")) == _ids(first)


# --- conflicts ------------------------------------------------------------------------------------


def test_same_key_with_a_different_body_is_rejected(api, tenant):
    _, headers, customer = tenant
    assert _post(api, headers, _body(customer, n=2), key="k").status_code == 202

    r = _post(api, headers, _body(customer, n=3), key="k")

    assert r.status_code == 422
    assert "already used with a different request body" in r.json()["detail"]
    assert len(api.notification_rows()) == 2


def test_two_identical_requests_at_the_same_moment_create_one_batch(api, tenant):
    t, _, customer = tenant
    body = NotificationBatchCreate.model_validate(_body(customer, n=5))
    sessions = async_sessionmaker(api.engine, expire_on_commit=False)

    async def submit(redis):
        async with sessions() as session:
            claimed = await service.claim_batch(
                session, uuid.UUID(t["id"]), "same-moment", service.batch_request_hash(body),
                wait_seconds=5, stale_seconds=60,
            )
            if isinstance(claimed, list):
                return [a.id for a in claimed]
            return [a.id for a in await service.create_batch(session, redis, uuid.UUID(t["id"]), body.notifications, claim=claimed)]

    async def both(redis):
        return await asyncio.gather(submit(redis), submit(redis))

    a, b = api.run(both)
    assert a == b  # the loser got the winner's result, not an error
    assert len(api.notification_rows()) == 5
    assert len(_batch_rows(api)) == 1


def test_request_still_in_progress_gets_409_with_retry_after(api, tenant, monkeypatch):
    t, headers, customer = tenant
    monkeypatch.setattr(get_settings(), "batch_idempotency_wait_seconds", 0.1)
    body = _body(customer)
    _insert_claim(api, t["id"], "slow", body, claimed_ago=timedelta(seconds=5))  # first request still working

    r = _post(api, headers, body, key="slow")

    assert r.status_code == 409
    assert r.headers["Retry-After"] == "1"
    assert "still being processed" in r.json()["detail"]
    assert api.notification_rows() == []  # no second copy started


# --- a claim whose request died ----------------------------------------------------------------------


def test_stale_claim_is_taken_over_and_the_new_claim_is_fresh(api, tenant, monkeypatch):
    t, headers, customer = tenant
    monkeypatch.setattr(get_settings(), "batch_idempotency_wait_seconds", 0.1)
    body = _body(customer)
    _insert_claim(api, t["id"], "crashed", body, claimed_ago=timedelta(minutes=5))
    parsed = NotificationBatchCreate.model_validate(body)
    sessions = async_sessionmaker(api.engine, expire_on_commit=False)

    async def go(redis):
        async with sessions() as s1, sessions() as s2:
            args = (uuid.UUID(t["id"]), "crashed", service.batch_request_hash(parsed))
            mine = await service.claim_batch(s1, *args, wait_seconds=0.1, stale_seconds=60)  # takes it over
            with pytest.raises(service.BatchInProgress):  # a second retry can't take it over again
                await service.claim_batch(s2, *args, wait_seconds=0.1, stale_seconds=60)
            return mine

    claim = api.run(go)
    assert isinstance(claim, service.BatchClaim)
    assert datetime.now(UTC) - claim.claimed_at < timedelta(seconds=30)  # reset by the takeover

    # The new owner finishes; then the key replays normally.
    async def finish(redis):
        async with sessions() as session:
            return await service.create_batch(session, redis, uuid.UUID(t["id"]), parsed.notifications, claim=claim)

    created = api.run(finish)
    assert _ids(_post(api, headers, body, key="crashed")) == [str(a.id) for a in created]
    assert len(api.notification_rows()) == 3


def test_stale_claim_is_taken_over_through_the_api(api, tenant):
    t, headers, customer = tenant
    body = _body(customer)
    _insert_claim(api, t["id"], "crashed", body, claimed_ago=timedelta(minutes=5))

    r = _post(api, headers, body, key="crashed")

    assert r.status_code == 202 and len(api.notification_rows()) == 3
    assert [b["status"] for b in _batch_rows(api)] == ["completed"]


# --- failures don't use up the key -----------------------------------------------------------------


def test_enqueue_failure_deletes_rows_and_batch_so_a_retry_works(api, tenant, monkeypatch):
    t, headers, customer = tenant
    real_enqueue = queue.enqueue

    async def redis_down(*args, **kwargs):
        raise RedisError("connection refused")

    monkeypatch.setattr(queue, "enqueue", redis_down)
    r = _post(api, headers, _body(customer), key="k")
    assert r.status_code == 503
    assert api.notification_rows() == []
    assert _batch_rows(api) == []  # deleted explicitly: notification_ids has no foreign key

    monkeypatch.setattr(queue, "enqueue", real_enqueue)
    retry = _post(api, headers, _body(customer), key="k")
    assert retry.status_code == 202 and "Idempotent-Replayed" not in retry.headers
    assert len(api.notification_rows()) == 3 and len(api.queued_ids(t["id"])) == 3


def test_failed_first_attempt_doesnt_use_up_the_key(api, tenant):
    _, headers, customer = tenant
    bad = _body(str(uuid.uuid4()))  # unknown customer
    assert _post(api, headers, bad, key="k").status_code == 422
    assert _batch_rows(api) == []

    fixed = _post(api, headers, _body(customer), key="k")
    assert fixed.status_code == 202 and len(api.notification_rows()) == 3


def test_backpressure_releases_the_key(api, tenant, monkeypatch):
    _, headers, customer = tenant
    monkeypatch.setattr(get_settings(), "tenant_max_queue", 2)
    assert _post(api, headers, _body(customer, n=3), key="k").status_code == 503
    assert _batch_rows(api) == []


# --- unchanged without the header, and per tenant ------------------------------------------------------


def test_without_the_header_every_request_creates_a_new_batch(api, tenant):
    _, headers, customer = tenant
    first = _post(api, headers, _body(customer))
    second = _post(api, headers, _body(customer))

    assert first.status_code == second.status_code == 202
    assert set(_ids(first)).isdisjoint(_ids(second))
    assert len(api.notification_rows()) == 6
    assert _batch_rows(api) == []


def test_the_same_key_from_two_tenants_creates_two_batches(api):
    a, a_headers = api.tenant_with_key("tenant-a")
    b, b_headers = api.tenant_with_key("tenant-b")
    ca, cb = api.add_customer(a["id"], "a@example.com"), api.add_customer(b["id"], "b@example.com")

    ra = _post(api, a_headers, _body(ca), key="shared-key")
    rb = _post(api, b_headers, _body(cb), key="shared-key")

    assert ra.status_code == rb.status_code == 202
    assert "Idempotent-Replayed" not in rb.headers
    assert set(_ids(ra)).isdisjoint(_ids(rb))
    assert len(_batch_rows(api)) == 2


def test_key_length_is_validated(api, tenant):
    _, headers, customer = tenant
    assert _post(api, headers, _body(customer), key="x" * 256).status_code == 422


# --- helpers ---------------------------------------------------------------------------------------------


def _insert_claim(api, tenant_id: str, key: str, body: dict, claimed_ago: timedelta) -> None:
    """A `processing` claim as left by a first request that is still working (or died)."""
    request_hash = service.batch_request_hash(NotificationBatchCreate.model_validate(body))

    async def go():
        async with api.engine.begin() as conn:
            await conn.execute(
                NotificationBatch.__table__.insert().values(
                    id=uuid.uuid4(), tenant_id=uuid.UUID(tenant_id), idempotency_key=key,
                    request_hash=request_hash, status="processing",
                )
            )
            await conn.execute(
                update(NotificationBatch)
                .where(NotificationBatch.idempotency_key == key)
                .values(claimed_at=func.now() - claimed_ago)
            )

    asyncio.run(go())
