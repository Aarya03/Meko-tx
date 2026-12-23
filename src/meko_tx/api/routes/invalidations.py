from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException

from meko_tx.api.deps import get_db
from meko_tx.db.engine import Database
from meko_tx.models.schemas import InvalidateRequest, InvalidationResponse
from meko_tx.services.invalidation_service import (
    InvalidVersionStateError,
    VersionNotFoundError,
    invalidate_version,
)

router = APIRouter(prefix="/v1/invalidations", tags=["invalidations"])


@router.post("", response_model=InvalidationResponse, status_code=201)
async def invalidate(body: InvalidateRequest, db: Database = Depends(get_db)) -> InvalidationResponse:
    try:
        return await invalidate_version(
            db,
            datapack_id=body.datapack_id,
            version_id=body.version_id,
            actor=body.actor,
            reason=body.reason,
            idempotency_key=body.idempotency_key,
            correction=body.correction,
        )
    except VersionNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e
    except InvalidVersionStateError as e:
        raise HTTPException(status_code=409, detail=str(e)) from e
