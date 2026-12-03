import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.cache import get_redis
from app.config import get_settings
from app.db import get_session
from app.deps import enforce_rate_limit, get_current_tenant
from app.schemas import (
    NotificationAccepted,
    NotificationBatchAccepted,
    NotificationBatchCreate,
    NotificationCreate,
    NotificationOut,
)
from app.services import notifications as notification_service
from app.services.api_keys import CurrentTenant
from app.services.limits import check_backpressure, reserve_email_quota
from app.services.notifications import BatchInProgress, IdempotencyKeyReused, QueueUnavailable, UnknownCustomers

router = APIRouter(
    prefix="/v1/notifications", tags=["notifications"], dependencies=[Depends(enforce_rate_limit)]
)


def _unknown_customers(exc: UnknownCustomers) -> HTTPException:
    # Same answer whether the customer doesn't exist or belongs to another tenant.
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail={"message": "Customer not found", "customer_ids": [str(i) for i in exc.customer_ids]},
    )


def _queue_unavailable() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Queue unavailable, notification not accepted. Retry later.",
    )


def _key_reused() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail="This Idempotency-Key was already used with a different request body. "
        "Use a new key for a different batch.",
    )


def _batch_in_progress() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail="A batch with this Idempotency-Key is still being processed. Retry shortly "
        "with the same key to get its result; it will not be created twice.",
        headers={"Retry-After": "1"},
    )


async def _backpressure(redis: Redis, tenant: CurrentTenant, adding: int) -> None:
    """503 + Retry-After for THIS tenant only, if its queue is already too deep."""
    settings = get_settings()
    await check_backpressure(
        redis, tenant.id, adding, settings.tenant_max_queue, settings.tenant_backpressure_retry_after_seconds
    )


@router.post("", response_model=NotificationAccepted, status_code=status.HTTP_202_ACCEPTED)
async def create_notification(
    body: NotificationCreate,
    response: Response,
    idempotency_key: str | None = Header(
        default=None,
        alias="Idempotency-Key",
        min_length=1,
        max_length=255,
        description="Repeat a request with the same key to get the original notification back.",
    ),
    tenant: CurrentTenant = Depends(get_current_tenant),
    session: AsyncSession = Depends(get_session),
    redis: Redis = Depends(get_redis),
):
    # A repeat of an earlier request sends nothing new: answer it before touching the quota.
    if idempotency_key:
        original = await notification_service.find_by_idempotency_key(session, tenant.id, idempotency_key)
        if original is not None:
            response.headers["Idempotent-Replayed"] = "true"
            return NotificationAccepted(id=original.id, status=original.status)

    await _backpressure(redis, tenant, 1)
    quota = await reserve_email_quota(redis, tenant.id, get_settings().plan_limits(tenant.plan), 1)
    try:
        accepted = await notification_service.create_notification(
            session, redis, tenant.id, body, idempotency_key
        )
    except UnknownCustomers as exc:
        await quota.refund()
        raise _unknown_customers(exc)
    except QueueUnavailable:
        await quota.refund()
        raise _queue_unavailable()
    except BaseException:
        await quota.refund()
        raise

    if accepted.replayed:  # lost a race with an identical request; that one was counted
        await quota.refund()
        response.headers["Idempotent-Replayed"] = "true"
    return NotificationAccepted(id=accepted.id, status=accepted.status)


@router.post(
    "/batch",
    response_model=NotificationBatchAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        409: {"description": "A request with this Idempotency-Key is still being processed. Retry shortly."},
        422: {"description": "Unknown customer, or Idempotency-Key reused with a different body."},
    },
)
async def create_notification_batch(
    body: NotificationBatchCreate,
    response: Response,
    idempotency_key: str | None = Header(
        default=None,
        alias="Idempotency-Key",
        min_length=1,
        max_length=255,
        description="Repeat a batch with the same key (and the same body) to get the original batch back.",
    ),
    tenant: CurrentTenant = Depends(get_current_tenant),
    session: AsyncSession = Depends(get_session),
    redis: Redis = Depends(get_redis),
):
    claim = None
    if idempotency_key:
        settings = get_settings()
        try:
            claimed = await notification_service.claim_batch(
                session, tenant.id, idempotency_key, notification_service.batch_request_hash(body),
                wait_seconds=settings.batch_idempotency_wait_seconds,
                stale_seconds=settings.batch_idempotency_stale_seconds,
            )
        except IdempotencyKeyReused:
            raise _key_reused()
        except BatchInProgress:
            raise _batch_in_progress()
        if isinstance(claimed, list):  # a repeat: the earlier batch, nothing new is created or counted
            response.headers["Idempotent-Replayed"] = "true"
            return NotificationBatchAccepted(items=[NotificationAccepted(id=a.id, status=a.status) for a in claimed])
        claim = claimed

    quota = None
    try:
        await _backpressure(redis, tenant, len(body.notifications))
        # Every email in the batch counts; the whole batch is rejected if it doesn't fit.
        quota = await reserve_email_quota(
            redis, tenant.id, get_settings().plan_limits(tenant.plan), len(body.notifications)
        )
        accepted = await notification_service.create_batch(
            session, redis, tenant.id, body.notifications, claim=claim
        )
    except BaseException as exc:
        if quota is not None:
            await quota.refund()
        if claim is not None:  # free the key, so a retry isn't stuck behind a failed attempt
            await notification_service.release_batch_claim(session, claim)
        if isinstance(exc, UnknownCustomers):
            raise _unknown_customers(exc)
        if isinstance(exc, QueueUnavailable):
            raise _queue_unavailable()
        if isinstance(exc, BatchInProgress):
            raise _batch_in_progress()
        raise
    return NotificationBatchAccepted(
        items=[NotificationAccepted(id=a.id, status=a.status) for a in accepted]
    )


@router.get("/{notification_id}", response_model=NotificationOut)
async def get_notification(
    notification_id: uuid.UUID,
    tenant: CurrentTenant = Depends(get_current_tenant),
    session: AsyncSession = Depends(get_session),
):
    notification = await notification_service.get_notification(session, tenant.id, notification_id)
    if notification is None:
        raise HTTPException(status_code=404, detail="Notification not found")
    return notification
