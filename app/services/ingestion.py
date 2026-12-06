from dataclasses import dataclass
import json
from typing import Any

from fastapi.datastructures import Headers
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.models import Delivery, DeliveryStatus, Destination, Event, Source
from app.security import verify_inbound_signature
from app.services.notifier import QueueNotifier

_EXCLUDED_HEADERS = frozenset(
    {"authorization", "proxy-authorization", "cookie", "host", "content-length"}
)


class IngestionError(Exception):
    """Base error for webhook ingestion failures."""


class SourceNotFoundError(IngestionError):
    """Raised when the target source slug does not exist."""


class SourceInactiveError(IngestionError):
    """Raised when the target source is disabled."""


class InvalidSignatureError(IngestionError):
    """Raised when inbound HMAC verification fails."""


class InvalidPayloadError(IngestionError):
    """Raised when the inbound body is not valid JSON."""


@dataclass(slots=True)
class IngestResult:
    """Result returned by webhook ingestion."""

    event_id: int
    deduplicated: bool
    deliveries_created: int


def _sanitize_headers(headers: Headers) -> dict[str, str]:
    return {
        k.lower(): v
        for k, v in headers.items()
        if k.lower() not in _EXCLUDED_HEADERS
    }


def _extract_external_id(headers: Headers) -> str | None:
    for candidate in ("x-idempotency-key", "idempotency-key", "x-webhook-id"):
        value = headers.get(candidate)
        if value:
            return value.strip()[:255]
    return None


async def ingest_webhook(
    db: AsyncSession,
    source_slug: str,
    raw_body: bytes,
    headers: Headers,
    notifier: QueueNotifier,
) -> IngestResult:
    """Validate, deduplicate, persist, and fan out an inbound webhook event."""
    source = await db.scalar(select(Source).where(Source.slug == source_slug))
    if source is None:
        raise SourceNotFoundError(f"Source '{source_slug}' not found")
    if not source.is_active:
        raise SourceInactiveError(f"Source '{source_slug}' is inactive")

    if source.signing_secret:
        settings = get_settings()
        sig_header = headers.get(source.signature_header)
        if not verify_inbound_signature(
            secret=source.signing_secret,
            raw_body=raw_body,
            header_value=sig_header,
            tolerance_seconds=settings.inbound_signature_tolerance_seconds,
        ):
            raise InvalidSignatureError("Invalid or missing webhook signature")

    try:
        payload: Any = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidPayloadError("Request body must be valid UTF-8 JSON") from exc

    if not isinstance(payload, (dict, list)):
        raise InvalidPayloadError("Webhook payload must be a JSON object or array")

    external_id = _extract_external_id(headers)
    event_type = headers.get("x-event-type")
    sanitized_headers = _sanitize_headers(headers)

    if external_id is not None:
        insert_stmt = (
            pg_insert(Event)
            .values(
                source_id=source.id,
                external_id=external_id,
                event_type=event_type[:100] if event_type else None,
                headers=sanitized_headers,
                payload=payload,
            )
            .on_conflict_do_nothing(constraint="uq_events_source_external_id")
            .returning(Event.id)
        )
        event_id = await db.scalar(insert_stmt)
        if event_id is None:
            existing_id = await db.scalar(
                select(Event.id).where(
                    Event.source_id == source.id,
                    Event.external_id == external_id,
                )
            )
            await db.rollback()
            if existing_id is None:
                raise RuntimeError("Failed to locate deduplicated event")
            return IngestResult(
                event_id=existing_id,
                deduplicated=True,
                deliveries_created=0,
            )
    else:
        insert_stmt = (
            pg_insert(Event)
            .values(
                source_id=source.id,
                external_id=None,
                event_type=event_type[:100] if event_type else None,
                headers=sanitized_headers,
                payload=payload,
            )
            .returning(Event.id)
        )
        event_id = await db.scalar(insert_stmt)
        assert event_id is not None

    destinations = list(
        (
            await db.scalars(
                select(Destination).where(
                    Destination.source_id == source.id,
                    Destination.is_active.is_(True),
                )
            )
        ).all()
    )

    if destinations:
        delivery_rows = [
            {
                "event_id": event_id,
                "destination_id": dest.id,
                "status": DeliveryStatus.PENDING.value,
                "max_attempts": dest.max_attempts,
            }
            for dest in destinations
        ]
        await db.execute(pg_insert(Delivery).values(delivery_rows))

    await db.commit()

    if destinations:
        await notifier.notify_new_deliveries([dest.id for dest in destinations])

    return IngestResult(
        event_id=event_id,
        deduplicated=False,
        deliveries_created=len(destinations),
    )
