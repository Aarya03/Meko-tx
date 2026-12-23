from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException

from meko_tx.api.deps import get_db
from meko_tx.db.engine import Database
from meko_tx.models.schemas import RunResponse, StartRunRequest
from meko_tx.services import run_service

router = APIRouter(prefix="/v1/runs", tags=["runs"])


@router.post("", response_model=RunResponse, status_code=201)
async def start_run(body: StartRunRequest, db: Database = Depends(get_db)) -> RunResponse:
    return await run_service.start_run(
        db,
        datapack_id=body.datapack_id,
        agent_id=body.agent_id,
        idempotency_key=body.idempotency_key,
    )


@router.get("/{tx_id}", response_model=RunResponse)
async def get_run(tx_id: UUID, db: Database = Depends(get_db)) -> RunResponse:
    run = await run_service.get_run(db, tx_id)
    if not run:
        raise HTTPException(status_code=404, detail=f"Run {tx_id} not found")
    return run
