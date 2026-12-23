"""MCP tool surface for Meko-Tx.

Exposes the spec's core tools to coding agents:
- meko_tx_start_run
- meko_tx_search
- meko_tx_commit
- meko_tx_invalidate
- meko_tx_report

Run as:
    python -m meko_tx.mcp_server
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

from mcp.server.fastmcp import FastMCP

from meko_tx.config import settings
from meko_tx.db.engine import Database
from meko_tx.logging import configure_logging, get_logger
from meko_tx.meko.client import build_meko_client
from meko_tx.models.schemas import CommitRequest, InvalidateRequest
from meko_tx.services import commit_service, invalidation_service, report_service, run_service, search_service

log = get_logger(__name__)

_db = Database(settings.DATABASE_URL)
_meko = build_meko_client()


@asynccontextmanager
async def lifespan(_server: FastMCP):
    configure_logging()
    await _db.open()
    log.info("mcp.started", meko_mode=settings.MEKO_MODE)
    try:
        yield
    finally:
        await _meko.close()
        await _db.close()
        log.info("mcp.stopped")


mcp = FastMCP("meko-tx", lifespan=lifespan)


def _json(data: Any) -> str:
    return json.dumps(data, indent=2, default=str, ensure_ascii=False)


@mcp.tool()
async def meko_tx_start_run(datapack_id: str, agent_id: str, idempotency_key: str) -> str:
    """Start a Meko-Tx run. Records the current datapack epoch.

    Call this before searching or committing. Reusing the same idempotency_key
    returns the same run (safe retry).
    """
    result = await run_service.start_run(
        _db,
        datapack_id=datapack_id,
        agent_id=agent_id,
        idempotency_key=idempotency_key,
    )
    return _json(result.model_dump(mode="json"))


@mcp.tool()
async def meko_tx_search(
    tx_id: str,
    query: str,
    top_k: int = 8,
    include_outdated: bool = True,
) -> str:
    """Search shared context through Meko and record the read set for this run.

    Returns each source with its ID, mapped entity keys, version IDs, and
    whether those versions are still current. Outdated versions are labelled,
    not hidden.
    """
    try:
        result = await search_service.search_context(
            _db,
            _meko,
            tx_id=UUID(tx_id),
            query=query,
            top_k=top_k,
            include_outdated=include_outdated,
        )
        return _json(result.model_dump(mode="json"))
    except search_service.RunNotFoundError as e:
        return _json({"error": "not_found", "message": str(e)})


@mcp.tool()
async def meko_tx_commit(
    tx_id: str,
    idempotency_key: str,
    expected_versions: list[dict[str, Any]] | None = None,
    depended_versions: list[dict[str, Any]] | None = None,
    new_versions: list[dict[str, Any]] | None = None,
    artifacts: list[dict[str, Any]] | None = None,
    message: str | None = None,
) -> str:
    """Commit a run's decision/artifacts with optimistic concurrency control.

    - expected_versions: [{entity_key, expected_version_id}] (expected_version_id null for a new key)
    - depended_versions: [{version_id}] versions this commit relied on (must have been read by the run)
    - new_versions: [{entity_key, content_summary, source_type?, source_id?}]
    - artifacts: [{external_ref, content_hash, derived_from_version_ids?, derived_from_artifact_ids?}]

    Returns COMMITTED on success. Returns CONFLICTED (with details) when a
    depended-on/expected version is stale or invalid; no versions or artifacts
    are written on conflict.
    """
    req = CommitRequest(
        idempotency_key=idempotency_key,
        expected_versions=expected_versions or [],
        depended_versions=depended_versions or [],
        new_versions=new_versions or [],
        artifacts=artifacts or [],
        message=message,
    )
    try:
        result = await commit_service.commit(_db, tx_id=UUID(tx_id), request=req)
        return _json(result.model_dump(mode="json"))
    except commit_service.RunNotFoundError as e:
        return _json({"error": "not_found", "message": str(e)})
    except commit_service.CommitPayloadError as e:
        return _json({"error": "invalid_request", "message": str(e)})


@mcp.tool()
async def meko_tx_invalidate(
    datapack_id: str,
    version_id: str,
    actor: str,
    reason: str,
    idempotency_key: str,
    correction: str | None = None,
) -> str:
    """Invalidate a version (ACTIVE or SUPERSEDED) and compute blast radius.

    Quarantines the version, marks downstream artifacts STALE, marks impacted
    runs TAINTED, and queues a corrective lesson for publication to Meko.
    """
    try:
        result = await invalidation_service.invalidate_version(
            _db,
            datapack_id=datapack_id,
            version_id=UUID(version_id),
            actor=actor,
            reason=reason,
            idempotency_key=idempotency_key,
            correction=correction,
        )
        return _json(result.model_dump(mode="json"))
    except invalidation_service.VersionNotFoundError as e:
        return _json({"error": "not_found", "message": str(e)})
    except invalidation_service.InvalidVersionStateError as e:
        return _json({"error": "invalid_state", "message": str(e)})


@mcp.tool()
async def meko_tx_report(datapack_id: str) -> str:
    """Get the audit/impact report for a datapack.

    Includes runs, active versions, recent audit events, outbox publication
    status, and counters (conflicts prevented, blast radius, etc.).
    """
    result = await report_service.get_report(_db, datapack_id=datapack_id)
    return _json(result.model_dump(mode="json"))


def run() -> None:
    mcp.run()


if __name__ == "__main__":
    run()
