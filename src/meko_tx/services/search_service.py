from __future__ import annotations

from uuid import UUID

from meko_tx.config import settings
from meko_tx.db.engine import Database, run_serializable_tx
from meko_tx.db.repositories import audit, entities, runs, sources
from meko_tx.meko.client import MekoClient
from meko_tx.models.domain import AuditEventType, SourceType, VersionStatus
from meko_tx.models.schemas import SearchResponse, SearchSourceResult, SourceVersionAnnotation


class RunNotFoundError(LookupError):
    pass


async def search_context(
    db: Database,
    meko: MekoClient,
    *,
    tx_id: UUID,
    query: str,
    top_k: int = 8,
    include_outdated: bool = True,
) -> SearchResponse:
    # Fetch run (read-only).
    async with db.connection() as conn:
        run = await runs.get_run(conn, tx_id)
    if not run:
        raise RunNotFoundError(f"Run {tx_id} not found")

    datapack_id = run["datapack_id"]
    base_epoch = int(run["base_epoch"])

    meko_result = await meko.context_search(datapack_id=datapack_id, query=query, top_k=top_k)

    async def _tx(conn):
        # Re-read run inside tx for consistency.
        current_run = await runs.get_run(conn, tx_id)
        if not current_run:
            raise RunNotFoundError(f"Run {tx_id} not found")

        results: list[SearchSourceResult] = []
        unmapped: list[str] = []
        outdated: list[str] = []

        for src in meko_result.sources:
            await sources.upsert_source(
                conn,
                datapack_id=datapack_id,
                source_type=src.source_type.value,
                source_id=src.source_id,
                title=src.title,
                uri=src.uri,
            )
            await sources.record_run_read(
                conn,
                tx_id=tx_id,
                datapack_id=datapack_id,
                source_type=src.source_type.value,
                source_id=src.source_id,
            )

            version_rows = await entities.get_versions_for_source(
                conn,
                datapack_id=datapack_id,
                source_type=src.source_type.value,
                source_id=src.source_id,
            )
            annotations: list[SourceVersionAnnotation] = []
            mapped_keys: list[str] = []
            source_is_outdated = False
            for v in version_rows:
                is_current = v["status"] == VersionStatus.ACTIVE.value
                if not is_current:
                    source_is_outdated = True
                annotations.append(
                    SourceVersionAnnotation(
                        version_id=v["version_id"],
                        entity_key=v["entity_key"],
                        status=VersionStatus(v["status"]),
                        is_current=is_current,
                        created_epoch=int(v["created_epoch"]),
                        content_summary=v["content_summary"],
                    )
                )
                if v["entity_key"] not in mapped_keys:
                    mapped_keys.append(v["entity_key"])

            is_unmapped = len(version_rows) == 0
            if is_unmapped:
                unmapped.append(src.source_id)
            if source_is_outdated:
                outdated.append(src.source_id)

            # v3: outdated versions are labelled, not hidden.
            # include_outdated=False is an explicit audit-mode convenience to hide outdated sources.
            if source_is_outdated and not include_outdated:
                continue

            results.append(
                SearchSourceResult(
                    source_type=src.source_type,
                    source_id=src.source_id,
                    title=src.title,
                    snippet=src.snippet,
                    score=src.score,
                    mapped_entity_keys=mapped_keys,
                    versions=annotations,
                    is_unmapped=is_unmapped,
                    is_outdated=source_is_outdated,
                    meko_metadata=src.metadata,
                )
            )

        await audit.log_event(
            conn,
            datapack_id=datapack_id,
            tx_id=tx_id,
            actor=str(current_run["agent_id"]),
            event_type=AuditEventType.CONTEXT_SEARCHED.value,
            details={
                "query": query,
                "top_k": top_k,
                "result_count": len(results),
                "unmapped_source_ids": unmapped,
                "outdated_source_ids": outdated,
                "meko_mode": settings.MEKO_MODE,
            },
        )

        return SearchResponse(
            tx_id=tx_id,
            datapack_id=datapack_id,
            query=query,
            base_epoch=base_epoch,
            results=results,
            unmapped_source_ids=unmapped,
            outdated_source_ids=outdated,
        )

    return await run_serializable_tx(db, _tx)
