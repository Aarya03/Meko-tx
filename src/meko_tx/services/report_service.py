from __future__ import annotations

from typing import Any

from meko_tx.db.engine import Database
from meko_tx.db.repositories import audit, datapacks, entities, outbox, runs
from meko_tx.models.domain import AuditEventType, OutboxStatus
from meko_tx.models.schemas import (
    AuditEvent,
    CommittedVersion,
    DatapackReport,
    OutboxEventView,
    RunResponse,
    TimelineEntry,
    TimelineResponse,
)


async def get_report(db: Database, *, datapack_id: str) -> DatapackReport:
    async with db.connection() as conn:
        state = await datapacks.get_datapack(conn, datapack_id)
        current_epoch = int(state["current_epoch"]) if state else 0

        run_rows = await runs.list_runs(conn, datapack_id)
        version_rows = await entities.list_versions_for_datapack(conn, datapack_id, status="ACTIVE")
        event_rows = await audit.list_events(conn, datapack_id=datapack_id, limit=500)
        outbox_rows = await outbox.list_outbox(conn, datapack_id=datapack_id)

    run_models = [RunResponse(**r) for r in run_rows]
    active_versions = [
        CommittedVersion(
            version_id=v["version_id"],
            entity_key=v["entity_key"],
            status=v["status"],
            created_epoch=int(v["created_epoch"]),
            supersedes_version_id=v["supersedes_version_id"],
        )
        for v in version_rows
    ]
    events = [
        AuditEvent(
            event_id=e["event_id"],
            datapack_id=e["datapack_id"],
            tx_id=e["tx_id"],
            actor=e["actor"],
            event_type=e["event_type"],
            details=e["details"],
            created_at=e["created_at"],
        )
        for e in event_rows
    ]
    outbox_views = [
        OutboxEventView(
            event_id=o["event_id"],
            commit_id=o["commit_id"],
            invalidation_id=o["invalidation_id"],
            status=OutboxStatus(o["status"]),
            attempt_count=int(o["attempt_count"]),
            meko_source_id=o["meko_source_id"],
            last_error=o["last_error"],
        )
        for o in outbox_rows
    ]

    counters = _compute_counters(events)

    return DatapackReport(
        datapack_id=datapack_id,
        current_epoch=current_epoch,
        runs=run_models,
        active_versions=active_versions,
        recent_events=events,
        outbox=outbox_views,
        counters=counters,
    )


async def get_timeline(db: Database, *, datapack_id: str) -> TimelineResponse:
    async with db.connection() as conn:
        event_rows = await audit.list_events(conn, datapack_id=datapack_id, limit=500)

    entries: list[TimelineEntry] = []
    for e in event_rows:
        entries.append(
            TimelineEntry(
                event_id=e["event_id"],
                created_at=e["created_at"],
                event_type=e["event_type"],
                actor=e["actor"],
                tx_id=e["tx_id"],
                summary=_summarize_event(e["event_type"], e["details"]),
                details=e["details"],
            )
        )
    return TimelineResponse(datapack_id=datapack_id, entries=entries)


def _compute_counters(events: list[AuditEvent]) -> dict[str, int]:
    conflicts_prevented = sum(1 for e in events if e.event_type == AuditEventType.COMMIT_CONFLICTED)
    invalidations = sum(1 for e in events if e.event_type == AuditEventType.VERSION_INVALIDATED)
    stale_artifacts = 0
    tainted_runs = 0
    quarantined_versions = 0
    for e in events:
        if e.event_type == AuditEventType.IMPACT_COMPUTED:
            stale_artifacts += int(e.details.get("impacted_artifacts", 0))
            tainted_runs += int(e.details.get("impacted_runs", 0))
            quarantined_versions += int(e.details.get("impacted_versions", 0))
    blast_radius_nodes = stale_artifacts + tainted_runs + quarantined_versions

    # Token savings are not directly measured by Meko-Tx (no LLM token meter here).
    # We expose an explicit 0 rather than a fabricated number. The demo can report
    # measured savings from the client side.
    tokens_saved_vs_full_restart = 0

    return {
        "conflicts_prevented": conflicts_prevented,
        "invalidations": invalidations,
        "stale_artifacts": stale_artifacts,
        "tainted_runs": tainted_runs,
        "quarantined_versions": quarantined_versions,
        "blast_radius_nodes": blast_radius_nodes,
        "tokens_saved_vs_full_restart": tokens_saved_vs_full_restart,
    }


def _summarize_event(event_type: str, details: dict[str, Any]) -> str:
    et = event_type
    if et == AuditEventType.RUN_STARTED.value:
        return f"Run started at epoch {details.get('base_epoch')}"
    if et == AuditEventType.CONTEXT_SEARCHED.value:
        q = details.get("query", "")
        n = details.get("result_count", 0)
        return f"Context search '{q}' returned {n} source(s)"
    if et == AuditEventType.COMMIT_ACCEPTED.value:
        return f"Commit accepted at epoch {details.get('new_epoch')} ({len(details.get('version_ids', []))} version(s), {len(details.get('artifact_ids', []))} artifact(s))"
    if et == AuditEventType.COMMIT_CONFLICTED.value:
        conflicts = details.get("conflicts", [])
        codes = ", ".join(c.get("code", "?") for c in conflicts[:3])
        return f"Commit CONFLICTED ({codes or 'conflict'})"
    if et == AuditEventType.VERSION_INVALIDATED.value:
        return f"Version invalidated: {details.get('entity_key', '?')} ({details.get('reason', '')})"
    if et == AuditEventType.IMPACT_COMPUTED.value:
        return (
            f"Impact: {details.get('impacted_versions', 0)} version(s), "
            f"{details.get('impacted_artifacts', 0)} artifact(s), "
            f"{details.get('impacted_runs', 0)} run(s) affected"
        )
    if et == AuditEventType.COMMIT_PUBLISHED.value:
        return f"Commit decision published to Meko ({details.get('meko_source_id', '')})"
    if et == AuditEventType.LESSON_PUBLISHED.value:
        return f"Corrective lesson published to Meko ({details.get('meko_source_id', '')})"
    if et == AuditEventType.LESSON_PUBLISH_FAILED.value:
        return f"Lesson publication failed: {details.get('error', '')}"
    return et
