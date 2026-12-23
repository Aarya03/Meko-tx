from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse

from meko_tx.api.deps import get_db
from meko_tx.db.engine import Database
from meko_tx.models.schemas import CommitConflictResponse, CommitRequest, CommitResponse
from meko_tx.services.commit_service import CommitPayloadError, RunNotFoundError, commit

router = APIRouter(prefix="/v1/runs", tags=["commits"])


@router.post(
    "/{tx_id}/commit",
    response_model=CommitResponse,
    responses={409: {"model": CommitConflictResponse}},
)
async def commit_run(
    tx_id: UUID,
    body: CommitRequest,
    db: Database = Depends(get_db),
):
    try:
        result = await commit(db, tx_id=tx_id, request=body)
    except RunNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e
    except CommitPayloadError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    if isinstance(result, CommitConflictResponse):
        return JSONResponse(status_code=409, content=result.model_dump(mode="json"))
    return result
