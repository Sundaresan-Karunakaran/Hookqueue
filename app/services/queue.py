from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
import random

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models import (
    AttemptStatus,
    Delivery,
    DeliveryAttempt,
    DeliveryStatus,
    Destination,
)


@dataclass(slots=True)
class DeliveryOutcome:
    """Result of executing a single outbound webhook HTTP request."""

    succeeded: bool
    status_code: int | None
    response_body: str | None
    error_message: str | None
    latency_ms: int
    retry_after_seconds: float | None = None


class DeliveryProcessingError(Exception):
    """Raised when an operation is invalid for a currently processing delivery."""


def parse_retry_after(header_value: str | None) -> float | None:
    """Parse an HTTP Retry-After header (seconds or HTTP-date) into delay seconds."""
    if not header_value:
        return None
    stripped = header_value.strip()
    try:
        seconds = float(stripped)
        return max(0.0, seconds)
    except ValueError:
        pass

    try:
        target = parsedate_to_datetime(stripped)
        if target.tzinfo is None:
            target = target.replace(tzinfo=UTC)
        delta = (target - datetime.now(UTC)).total_seconds()
        return max(0.0, delta)
    except (TypeError, ValueError):
        return None


def compute_backoff_seconds(
    attempt_count: int,
    base_delay: float,
    max_delay: float,
    retry_after_seconds: float | None = None,
) -> float:
    """Compute exponential backoff with equal jitter, respecting Retry-After."""
    exponent = max(0, attempt_count - 1)
    raw = min(max_delay, base_delay * (2**exponent))
    jittered = random.uniform(0.5 * raw, raw)
    if retry_after_seconds is not None and retry_after_seconds > 0:
        return max(jittered, min(retry_after_seconds, max_delay))
    return jittered


async def _next_attempt_number(db: AsyncSession, delivery_id: int) -> int:
    current_max = await db.scalar(
        select(func.coalesce(func.max(DeliveryAttempt.attempt_number), 0)).where(
            DeliveryAttempt.delivery_id == delivery_id
        )
    )
    return int(current_max or 0) + 1


async def claim_deliveries(
    db: AsyncSession,
    worker_id: str,
    batch_size: int,
    lease_seconds: int,
) -> list[Delivery]:
    """Claim a batch of ready pending deliveries using FOR UPDATE SKIP LOCKED."""
    claim_ids_stmt = (
        select(Delivery.id)
        .join(Delivery.destination)
        .where(
            Delivery.status == DeliveryStatus.PENDING.value,
            Delivery.next_attempt_at <= func.now(),
            Destination.is_active.is_(True),
            Destination.is_paused.is_(False),
        )
        .order_by(Delivery.next_attempt_at.asc(), Delivery.id.asc())
        .limit(batch_size)
        .with_for_update(of=Delivery, skip_locked=True)
    )
    claimed_ids = list((await db.scalars(claim_ids_stmt)).all())
    if not claimed_ids:
        await db.rollback()
        return []

    await db.execute(
        update(Delivery)
        .where(Delivery.id.in_(claimed_ids))
        .values(
            status=DeliveryStatus.PROCESSING.value,
            locked_by=worker_id,
            locked_until=func.now() + func.make_interval(0, 0, 0, 0, 0, 0, lease_seconds),
        )
    )

    deliveries = list(
        (
            await db.scalars(
                select(Delivery)
                .where(Delivery.id.in_(claimed_ids))
                .options(
                    selectinload(Delivery.event),
                    selectinload(Delivery.destination),
                )
                .order_by(Delivery.next_attempt_at.asc(), Delivery.id.asc())
            )
        ).all()
    )
    await db.commit()
    return deliveries


async def defer_rate_limited_delivery(
    db: AsyncSession,
    delivery_id: int,
    worker_id: str,
    delay_seconds: float,
) -> bool:
    """Release a delivery back to pending when throttled by a rate limiter."""
    result = await db.execute(
        update(Delivery)
        .where(
            Delivery.id == delivery_id,
            Delivery.status == DeliveryStatus.PROCESSING.value,
            Delivery.locked_by == worker_id,
        )
        .values(
            status=DeliveryStatus.PENDING.value,
            locked_by=None,
            locked_until=None,
            next_attempt_at=func.now()
            + func.make_interval(0, 0, 0, 0, 0, 0, max(0.05, float(delay_seconds))),
        )
    )
    await db.commit()
    return (result.rowcount or 0) > 0


async def complete_delivery_attempt(
    db: AsyncSession,
    delivery_id: int,
    worker_id: str,
    outcome: DeliveryOutcome,
    base_delay: float,
    max_delay: float,
) -> bool:
    """Persist attempt history and transition delivery to succeeded, retry, or DLQ."""
    delivery = await db.scalar(
        select(Delivery)
        .where(
            Delivery.id == delivery_id,
            Delivery.status == DeliveryStatus.PROCESSING.value,
            Delivery.locked_by == worker_id,
        )
        .with_for_update()
    )
    if delivery is None:
        await db.rollback()
        return False

    attempt_number = await _next_attempt_number(db, delivery.id)
    attempt = DeliveryAttempt(
        delivery_id=delivery.id,
        attempt_number=attempt_number,
        status=(
            AttemptStatus.SUCCEEDED.value
            if outcome.succeeded
            else AttemptStatus.FAILED.value
        ),
        response_status_code=outcome.status_code,
        response_body=outcome.response_body,
        error_message=outcome.error_message,
        latency_ms=outcome.latency_ms,
    )
    db.add(attempt)

    delivery.attempt_count += 1
    delivery.last_status_code = outcome.status_code
    delivery.last_error = outcome.error_message
    delivery.locked_until = None
    delivery.locked_by = None

    if outcome.succeeded:
        delivery.status = DeliveryStatus.SUCCEEDED.value
        delivery.succeeded_at = func.now()
    elif delivery.attempt_count >= delivery.max_attempts:
        delivery.status = DeliveryStatus.DEAD_LETTER.value
    else:
        delay = compute_backoff_seconds(
            attempt_count=delivery.attempt_count,
            base_delay=base_delay,
            max_delay=max_delay,
            retry_after_seconds=outcome.retry_after_seconds,
        )
        delivery.status = DeliveryStatus.PENDING.value
        delivery.next_attempt_at = func.now() + func.make_interval(
            0, 0, 0, 0, 0, 0, float(delay)
        )

    await db.commit()
    return True


async def reap_stale_leases(
    db: AsyncSession,
    base_delay: float,
    max_delay: float,
    max_batch: int = 100,
) -> int:
    """Recover deliveries whose processing lease expired after a worker crash."""
    stale_deliveries = list(
        (
            await db.scalars(
                select(Delivery)
                .where(
                    Delivery.status == DeliveryStatus.PROCESSING.value,
                    Delivery.locked_until < func.now(),
                )
                .order_by(Delivery.locked_until.asc())
                .limit(max_batch)
                .with_for_update(skip_locked=True)
            )
        ).all()
    )
    if not stale_deliveries:
        await db.rollback()
        return 0

    for delivery in stale_deliveries:
        attempt_number = await _next_attempt_number(db, delivery.id)
        db.add(
            DeliveryAttempt(
                delivery_id=delivery.id,
                attempt_number=attempt_number,
                status=AttemptStatus.FAILED.value,
                response_status_code=None,
                response_body=None,
                error_message="Worker lease expired before completion",
                latency_ms=0,
            )
        )
        delivery.attempt_count += 1
        delivery.last_error = "Worker lease expired before completion"
        delivery.locked_until = None
        delivery.locked_by = None

        if delivery.attempt_count >= delivery.max_attempts:
            delivery.status = DeliveryStatus.DEAD_LETTER.value
        else:
            delay = compute_backoff_seconds(
                attempt_count=delivery.attempt_count,
                base_delay=base_delay,
                max_delay=max_delay,
            )
            delivery.status = DeliveryStatus.PENDING.value
            delivery.next_attempt_at = func.now() + func.make_interval(
                0, 0, 0, 0, 0, 0, float(delay)
            )

    await db.commit()
    return len(stale_deliveries)


async def replay_delivery(db: AsyncSession, delivery_id: int) -> Delivery | None:
    """Re-enqueue a dead-lettered or completed delivery for immediate delivery."""
    delivery = await db.scalar(
        select(Delivery).where(Delivery.id == delivery_id).with_for_update()
    )
    if delivery is None:
        await db.rollback()
        return None
    if delivery.status == DeliveryStatus.PROCESSING.value:
        await db.rollback()
        raise DeliveryProcessingError("Cannot replay a delivery currently processing")

    delivery.status = DeliveryStatus.PENDING.value
    delivery.attempt_count = 0
    delivery.next_attempt_at = func.now()
    delivery.locked_until = None
    delivery.locked_by = None
    delivery.last_error = None
    delivery.succeeded_at = None

    await db.commit()
    await db.refresh(delivery)
    return delivery


async def replay_destination_dlq(db: AsyncSession, destination_id: int) -> int:
    """Re-enqueue all dead-letter deliveries for a given destination."""
    result = await db.execute(
        update(Delivery)
        .where(
            Delivery.destination_id == destination_id,
            Delivery.status == DeliveryStatus.DEAD_LETTER.value,
        )
        .values(
            status=DeliveryStatus.PENDING.value,
            attempt_count=0,
            next_attempt_at=func.now(),
            locked_until=None,
            locked_by=None,
            last_error=None,
            succeeded_at=None,
        )
    )
    await db.commit()
    return int(result.rowcount or 0)
