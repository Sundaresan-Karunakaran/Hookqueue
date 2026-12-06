from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_notifier
from app.database import get_db
from app.schema import IngestResponse
from app.services.ingestion import (
    InvalidPayloadError,
    InvalidSignatureError,
    SourceInactiveError,
    SourceNotFoundError,
    ingest_webhook,
)
from app.services.notifier import QueueNotifier

router = APIRouter(tags=["ingest"])


@router.post(
    "/ingest/{source_slug}",
    response_model=IngestResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def receive_webhook(
    source_slug: str,
    request: Request,
    db: AsyncSession = Depends(get_db),
    notifier: QueueNotifier = Depends(get_notifier),
) -> IngestResponse:
    """Ingest a webhook payload for a source, verify HMAC, and fan out deliveries."""
    raw_body = await request.body()
    try:
        result = await ingest_webhook(
            db=db,
            source_slug=source_slug,
            raw_body=raw_body,
            headers=request.headers,
            notifier=notifier,
        )
    except SourceNotFoundError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except SourceInactiveError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except InvalidSignatureError as exc:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=str(exc)) from exc
    except InvalidPayloadError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc

    return IngestResponse(
        event_id=result.event_id,
        deduplicated=result.deduplicated,
        deliveries_created=result.deliveries_created,
    )
