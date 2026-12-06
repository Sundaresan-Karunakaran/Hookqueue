from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.models import Destination, Source
from app.schema import (
    DestinationCreate,
    DestinationRead,
    DestinationUpdate,
    ReplayResponse,
)
from app.services.queue import replay_destination_dlq

router = APIRouter(prefix="/api/destinations", tags=["destinations"])


@router.post("", response_model=DestinationRead, status_code=status.HTTP_201_CREATED)
async def create_destination(
    body: DestinationCreate, db: AsyncSession = Depends(get_db)
) -> Destination:
    source = await db.get(Source, body.source_id)
    if source is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")

    destination = Destination(
        source_id=body.source_id,
        name=body.name,
        url=str(body.url),
        signing_secret=body.signing_secret,
        custom_headers=body.custom_headers,
        max_attempts=body.max_attempts,
        timeout_seconds=body.timeout_seconds,
        rate_limit_per_second=body.rate_limit_per_second,
        is_active=body.is_active,
        is_paused=body.is_paused,
    )
    db.add(destination)
    await db.commit()
    await db.refresh(destination)
    return destination


@router.get("", response_model=list[DestinationRead])
async def list_destinations(
    source_id: int | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> list[Destination]:
    stmt = select(Destination).order_by(Destination.id.desc()).limit(limit).offset(offset)
    if source_id is not None:
        stmt = stmt.where(Destination.source_id == source_id)
    return list((await db.scalars(stmt)).all())


@router.get("/{destination_id}", response_model=DestinationRead)
async def get_destination(
    destination_id: int, db: AsyncSession = Depends(get_db)
) -> Destination:
    destination = await db.get(Destination, destination_id)
    if destination is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Destination not found"
        )
    return destination


@router.patch("/{destination_id}", response_model=DestinationRead)
async def update_destination(
    destination_id: int, body: DestinationUpdate, db: AsyncSession = Depends(get_db)
) -> Destination:
    destination = await db.get(Destination, destination_id)
    if destination is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Destination not found"
        )

    updates = body.model_dump(exclude_unset=True)
    if "url" in updates and updates["url"] is not None:
        updates["url"] = str(updates["url"])

    for field, value in updates.items():
        setattr(destination, field, value)

    await db.commit()
    await db.refresh(destination)
    return destination


@router.delete("/{destination_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_destination(
    destination_id: int, db: AsyncSession = Depends(get_db)
) -> Response:
    destination = await db.get(Destination, destination_id)
    if destination is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Destination not found"
        )
    await db.delete(destination)
    await db.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post("/{destination_id}/pause", response_model=DestinationRead)
async def pause_destination(
    destination_id: int, db: AsyncSession = Depends(get_db)
) -> Destination:
    destination = await db.get(Destination, destination_id)
    if destination is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Destination not found"
        )
    destination.is_paused = True
    await db.commit()
    await db.refresh(destination)
    return destination


@router.post("/{destination_id}/resume", response_model=DestinationRead)
async def resume_destination(
    destination_id: int, db: AsyncSession = Depends(get_db)
) -> Destination:
    destination = await db.get(Destination, destination_id)
    if destination is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Destination not found"
        )
    destination.is_paused = False
    await db.commit()
    await db.refresh(destination)
    return destination


@router.post("/{destination_id}/replay-dlq", response_model=ReplayResponse)
async def replay_dlq(
    destination_id: int, db: AsyncSession = Depends(get_db)
) -> ReplayResponse:
    destination = await db.get(Destination, destination_id)
    if destination is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Destination not found"
        )
    count = await replay_destination_dlq(db, destination_id)
    return ReplayResponse(replayed_count=count)
