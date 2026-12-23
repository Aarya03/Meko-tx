from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException

from meko_tx.api.deps import get_db
from meko_tx.db.engine import Database, run_serializable_tx
from meko_tx.db.repositories import datapacks, entities, sources
from meko_tx.models.schemas import (
    DatapackReport,
    MapSourceRequest,
    RegisterEntityKeyRequest,
    SourceMappingResponse,
    TimelineResponse,
)
from meko_tx.services import report_service

router = APIRouter(prefix="/v1/datapacks", tags=["reports"])


@router.get("/{datapack_id}/report", response_model=DatapackReport)
async def get_report(datapack_id: str, db: Database = Depends(get_db)) -> DatapackReport:
    return await report_service.get_report(db, datapack_id=datapack_id)


@router.get("/{datapack_id}/audit", response_model=DatapackReport)
async def get_audit(datapack_id: str, db: Database = Depends(get_db)) -> DatapackReport:
    # Spec names this endpoint /audit; keep /report as a friendly alias.
    return await report_service.get_report(db, datapack_id=datapack_id)


@router.get("/{datapack_id}/timeline", response_model=TimelineResponse)
async def get_timeline(datapack_id: str, db: Database = Depends(get_db)) -> TimelineResponse:
    return await report_service.get_timeline(db, datapack_id=datapack_id)


# --- Mapping/admin helpers (spec section 4) ---


@router.post("/{datapack_id}/entity-keys", status_code=201)
async def register_entity_key(
    datapack_id: str,
    body: RegisterEntityKeyRequest,
    db: Database = Depends(get_db),
) -> dict:
    async def _tx(conn):
        await datapacks.register_entity_key(conn, datapack_id, body.entity_key, body.description)
        return {"datapack_id": datapack_id, "entity_key": body.entity_key, "description": body.description}

    return await run_serializable_tx(db, _tx)


@router.get("/{datapack_id}/entity-keys")
async def list_entity_keys(datapack_id: str, db: Database = Depends(get_db)) -> dict:
    async with db.connection() as conn:
        keys = await datapacks.list_entity_keys(conn, datapack_id)
        return {"datapack_id": datapack_id, "entity_keys": keys}


@router.post("/{datapack_id}/source-mappings", response_model=SourceMappingResponse, status_code=201)
async def map_source(
    datapack_id: str,
    body: MapSourceRequest,
    db: Database = Depends(get_db),
) -> SourceMappingResponse:
    async def _tx(conn):
        # Ensure source and version exist / are consistent.
        version = await entities.get_version(conn, body.version_id)
        if not version:
            raise LookupError(f"Version {body.version_id} not found")
        if str(version["datapack_id"]) != datapack_id:
            raise LookupError(f"Version {body.version_id} does not belong to datapack '{datapack_id}'")
        await sources.upsert_source(
            conn,
            datapack_id=datapack_id,
            source_type=body.source_type.value,
            source_id=body.source_id,
        )
        await sources.map_source_to_version(
            conn,
            datapack_id=datapack_id,
            source_type=body.source_type.value,
            source_id=body.source_id,
            version_id=body.version_id,
        )
        version_ids = await sources.list_mappings_for_source(
            conn,
            datapack_id=datapack_id,
            source_type=body.source_type.value,
            source_id=body.source_id,
        )
        return SourceMappingResponse(
            datapack_id=datapack_id,
            source_type=body.source_type,
            source_id=body.source_id,
            version_ids=version_ids,
        )

    try:
        return await run_serializable_tx(db, _tx)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e)) from e
