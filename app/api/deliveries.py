from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.database import get_db
from app.models import Delivery, DeliveryStatus, Event
from app.schema import (
    DeliveryDetailRead,
    DeliveryRead,
    EventDetailRead,
    EventRead,
    ReplayResponse,
)
from app.services.queue import DeliveryProcessingError, replay_delivery

router = APIRouter(prefix="/api", tags=["events & deliveries"])


@router.get("/events", response_model=list[EventRead])
async def list_events(
    source_id: int | None = None,
    event_type: str | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> list[Event]:
    stmt = select(Event).order_by(Event.id.desc()).limit(limit).offset(offset)
    if source_id is not None:
        stmt = stmt.where(Event.source_id == source_id)
    if event_type is not None:
        stmt = stmt.where(Event.event_type == event_type)
    return list((await db.scalars(stmt)).all())


@router.get("/events/{event_id}", response_model=EventDetailRead)
async def get_event(event_id: int, db: AsyncSession = Depends(get_db)) -> Event:
    stmt = (
        select(Event)
        .where(Event.id == event_id)
        .options(selectinload(Event.deliveries))
    )
    event = await db.scalar(stmt)
    if event is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Event not found")
    return event


@router.get("/deliveries", response_model=list[DeliveryRead])
async def list_deliveries(
    status_filter: DeliveryStatus | None = Query(default=None, alias="status"),
    destination_id: int | None = None,
    event_id: int | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> list[Delivery]:
    stmt = select(Delivery).order_by(Delivery.id.desc()).limit(limit).offset(offset)
    if status_filter is not None:
        stmt = stmt.where(Delivery.status == status_filter.value)
    if destination_id is not None:
        stmt = stmt.where(Delivery.destination_id == destination_id)
    if event_id is not None:
        stmt = stmt.where(Delivery.event_id == event_id)
    return list((await db.scalars(stmt)).all())


@router.get("/deliveries/{delivery_id}", response_model=DeliveryDetailRead)
async def get_delivery(
    delivery_id: int, db: AsyncSession = Depends(get_db)
) -> Delivery:
    stmt = (
        select(Delivery)
        .where(Delivery.id == delivery_id)
        .options(selectinload(Delivery.attempts))
    )
    delivery = await db.scalar(stmt)
    if delivery is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Delivery not found"
        )
    return delivery


@router.post("/deliveries/{delivery_id}/replay", response_model=ReplayResponse)
async def replay_single_delivery(
    delivery_id: int, db: AsyncSession = Depends(get_db)
) -> ReplayResponse:
    try:
        delivery = await replay_delivery(db, delivery_id)
    except DeliveryProcessingError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    if delivery is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Delivery not found"
        )
    return ReplayResponse(replayed_count=1, delivery_id=delivery.id)
