"""Creating and reading notifications. Sending happens in worker/, never here."""

import asyncio
import hashlib
import json
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import datetime

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import delete, func, insert, literal, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Customer, Notification, NotificationBatch
from app.schemas import NotificationBatchCreate, NotificationCreate
from app.services import queue

logger = logging.getLogger(__name__)


class UnknownCustomers(Exception):
    """One or more customer_ids don't exist for this tenant."""

    def __init__(self, customer_ids: list[uuid.UUID]):
        self.customer_ids = customer_ids
        super().__init__(f"Unknown customer_id(s): {customer_ids}")


class QueueUnavailable(Exception):
    """Redis was unreachable, so the notification was not accepted."""


class IdempotencyKeyReused(Exception):
    """The Idempotency-Key was already used with a different request body."""


class BatchInProgress(Exception):
    """A request with this Idempotency-Key is still being processed."""


@dataclass(frozen=True)
class BatchClaim:
    """This request owns the Idempotency-Key and creates the batch. `claimed_at`
    identifies the claim: if another request takes it over, ours no longer matches."""

    id: uuid.UUID
    claimed_at: datetime


@dataclass
class Accepted:
    id: uuid.UUID
    status: str
    replayed: bool = False  # True when an Idempotency-Key matched an earlier request


async def _check_customers(session: AsyncSession, tenant_id: uuid.UUID, ids: set[uuid.UUID]) -> None:
    found = set(
        await session.scalars(
            select(Customer.id).where(Customer.tenant_id == tenant_id, Customer.id.in_(ids))
        )
    )
    missing = ids - found
    if missing:
        raise UnknownCustomers(sorted(missing, key=str))


async def _enqueue_or_rollback(
    session: AsyncSession,
    redis: Redis,
    tenant_id: uuid.UUID,
    ids: list[uuid.UUID],
    batch_id: uuid.UUID | None = None,
) -> None:
    """Push to the tenant's queue; if that fails, delete the rows so a client retry starts clean.

    notification_batches.notification_ids has no foreign key, so deleting the rows
    doesn't remove their batch: it's deleted here explicitly, in the same transaction,
    so a retry with the same Idempotency-Key creates the batch again."""
    try:
        await queue.enqueue(redis, tenant_id, *ids)
    except RedisError as exc:
        logger.error("Could not enqueue %d notification(s): %s", len(ids), exc)
        await session.execute(delete(Notification).where(Notification.id.in_(ids)))
        if batch_id is not None:
            await session.execute(delete(NotificationBatch).where(NotificationBatch.id == batch_id))
        await session.commit()
        raise QueueUnavailable from exc


async def create_notification(
    session: AsyncSession,
    redis: Redis,
    tenant_id: uuid.UUID,
    data: NotificationCreate,
    idempotency_key: str | None = None,
) -> Accepted:
    await _check_customers(session, tenant_id, {data.customer_id})

    new_id = await session.scalar(
        pg_insert(Notification)
        .values(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            customer_id=data.customer_id,
            subject=data.subject,
            body=data.body,
            status="queued",
            idempotency_key=idempotency_key,
        )
        # Same tenant + same key: insert nothing (also safe if two requests race).
        .on_conflict_do_nothing(
            index_elements=["tenant_id", "idempotency_key"],
            index_where=Notification.idempotency_key.is_not(None),
        )
        .returning(Notification.id)
    )

    if new_id is None:
        await session.rollback()
        original = await session.scalar(
            select(Notification).where(
                Notification.tenant_id == tenant_id,
                Notification.idempotency_key == idempotency_key,
            )
        )
        return Accepted(id=original.id, status=original.status, replayed=True)

    await session.commit()
    await _enqueue_or_rollback(session, redis, tenant_id, [new_id])
    return Accepted(id=new_id, status="queued")


async def create_batch(
    session: AsyncSession,
    redis: Redis,
    tenant_id: uuid.UUID,
    items: list[NotificationCreate],
    claim: BatchClaim | None = None,
) -> list[Accepted]:
    """All-or-nothing: if any customer_id is unknown, nothing is created.

    With a claim (Idempotency-Key), the rows and the batch's `completed` state are
    committed in one transaction: there is never a completed batch without its rows,
    nor rows under a claim that still says `processing`."""
    await _check_customers(session, tenant_id, {item.customer_id for item in items})

    rows = [
        {
            "id": uuid.uuid4(),
            "tenant_id": tenant_id,
            "customer_id": item.customer_id,
            "subject": item.subject,
            "body": item.body,
            "status": "queued",
        }
        for item in items
    ]
    ids = [row["id"] for row in rows]
    await session.execute(insert(Notification), rows)
    if claim is not None:
        completed = await session.execute(
            update(NotificationBatch)
            .where(
                NotificationBatch.id == claim.id,
                NotificationBatch.status == "processing",
                NotificationBatch.claimed_at == claim.claimed_at,  # still ours
            )
            .values(status="completed", notification_ids=ids, completed_at=func.now())
        )
        if completed.rowcount != 1:
            # We were so slow that another request took the claim over: let it win.
            await session.rollback()
            raise BatchInProgress
    await session.commit()

    await _enqueue_or_rollback(session, redis, tenant_id, ids, batch_id=claim.id if claim else None)
    return [Accepted(id=i, status="queued") for i in ids]


# --- Idempotency-Key for batches ---------------------------------------------------------


def batch_request_hash(body: NotificationBatchCreate) -> str:
    """sha256 of the request body as canonical JSON (key order and whitespace don't matter)."""
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def claim_batch(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    idempotency_key: str,
    request_hash: str,
    *,
    wait_seconds: float,
    stale_seconds: float,
) -> BatchClaim | list[Accepted]:
    """Claim the key for this request, or return the earlier batch with the same key.

    - Key unused: a `processing` claim is committed and returned; the caller creates
      the batch. The unique constraint on (tenant_id, idempotency_key) means only one of
      two simultaneous requests can win.
    - Same key, different body: IdempotencyKeyReused.
    - Same key, batch completed: its items (same ids, current statuses), replayed=True.
    - Same key, still processing: wait up to `wait_seconds` for it to complete (a
      simultaneous duplicate gets the winner's result), else BatchInProgress (409).
    - Same key, `processing` for over `stale_seconds`: its request died before
      committing anything; take the claim over (one atomic UPDATE that also resets
      claimed_at, so nobody else can take it over from us).
    """
    deadline = time.monotonic() + wait_seconds
    stale_cutoff = func.now() - func.make_interval(0, 0, 0, 0, 0, 0, literal(stale_seconds))
    while True:
        won = (
            await session.execute(
                pg_insert(NotificationBatch)
                .values(id=uuid.uuid4(), tenant_id=tenant_id, idempotency_key=idempotency_key,
                        request_hash=request_hash, status="processing")
                .on_conflict_do_nothing(index_elements=["tenant_id", "idempotency_key"])
                .returning(NotificationBatch.id, NotificationBatch.claimed_at)
            )
        ).first()
        await session.commit()  # visible to other requests at once; also frees the connection
        if won is not None:
            return BatchClaim(won.id, won.claimed_at)

        existing = (
            await session.execute(
                select(
                    NotificationBatch.id, NotificationBatch.request_hash, NotificationBatch.status,
                    NotificationBatch.notification_ids, (NotificationBatch.claimed_at < stale_cutoff).label("stale"),
                ).where(NotificationBatch.tenant_id == tenant_id, NotificationBatch.idempotency_key == idempotency_key)
            )
        ).first()
        await session.commit()
        if existing is None:
            continue  # its owner failed and released the key in between: try to claim it

        if existing.request_hash != request_hash:
            raise IdempotencyKeyReused
        if existing.status == "completed":
            return await _batch_items(session, tenant_id, existing.notification_ids)
        if existing.stale:
            taken = (
                await session.execute(
                    update(NotificationBatch)
                    .where(NotificationBatch.id == existing.id, NotificationBatch.status == "processing",
                           NotificationBatch.claimed_at < stale_cutoff)
                    .values(claimed_at=func.clock_timestamp(), request_hash=request_hash)
                    .returning(NotificationBatch.id, NotificationBatch.claimed_at)
                )
            ).first()
            await session.commit()
            if taken is not None:
                logger.warning("Idempotency-Key %r: took over a stale batch claim", idempotency_key)
                return BatchClaim(taken.id, taken.claimed_at)
            continue  # someone else took it over first: look again
        if time.monotonic() >= deadline:
            raise BatchInProgress
        await asyncio.sleep(0.05)


async def _batch_items(session: AsyncSession, tenant_id: uuid.UUID, ids: list[uuid.UUID]) -> list[Accepted]:
    """The batch's notifications in their original order, each with its current status."""
    statuses = dict(
        (
            await session.execute(
                select(Notification.id, Notification.status).where(
                    Notification.tenant_id == tenant_id, Notification.id.in_(ids)
                )
            )
        ).all()
    )
    await session.commit()
    return [Accepted(id=i, status=statuses.get(i, "unknown"), replayed=True) for i in ids]


async def release_batch_claim(session: AsyncSession, claim: BatchClaim) -> None:
    """The request that owned the claim failed before creating the batch (unknown
    customer, quota, backpressure, ...): free the key so a retry starts clean. Only
    deletes our own `processing` claim, never a completed or taken-over one."""
    try:
        await session.rollback()
        await session.execute(
            delete(NotificationBatch).where(
                NotificationBatch.id == claim.id,
                NotificationBatch.status == "processing",
                NotificationBatch.claimed_at == claim.claimed_at,
            )
        )
        await session.commit()
    except Exception:  # the claim goes stale and is taken over after BATCH_IDEMPOTENCY_STALE_SECONDS
        logger.exception("Could not release batch claim %s", claim.id)


async def find_by_idempotency_key(
    session: AsyncSession, tenant_id: uuid.UUID, idempotency_key: str
) -> Notification | None:
    return await session.scalar(
        select(Notification).where(
            Notification.tenant_id == tenant_id, Notification.idempotency_key == idempotency_key
        )
    )


async def get_notification(
    session: AsyncSession, tenant_id: uuid.UUID, notification_id: uuid.UUID
) -> Notification | None:
    return await session.scalar(
        select(Notification).where(
            Notification.id == notification_id, Notification.tenant_id == tenant_id
        )
    )
