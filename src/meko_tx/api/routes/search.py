from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request

from meko_tx.api.deps import get_db, get_meko
from meko_tx.db.engine import Database
from meko_tx.models.schemas import SearchRequest, SearchResponse
from meko_tx.services.search_service import RunNotFoundError, search_context

router = APIRouter(prefix="/v1/runs", tags=["search"])


@router.post("/{tx_id}/search", response_model=SearchResponse)
async def search(
    tx_id: UUID,
    body: SearchRequest,
    request: Request,
    db: Database = Depends(get_db),
) -> SearchResponse:
    meko = get_meko(request)
    try:
        return await search_context(
            db,
            meko,
            tx_id=tx_id,
            query=body.query,
            top_k=body.top_k,
            include_outdated=body.include_outdated,
        )
    except RunNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e
