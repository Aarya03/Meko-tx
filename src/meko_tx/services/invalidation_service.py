from __future__ import annotations

from uuid import UUID, uuid4

from meko_tx.db.engine import Database, run_serializable_tx
from meko_tx.db.repositories import audit, entities, invalidations, outbox
from meko_tx.models.domain import AuditEventType, VersionStatus
from meko_tx.models.schemas import (
    ImpactedArtifact,
    ImpactedRun,
    ImpactedVersion,
    InvalidationResponse,
)


class VersionNotFoundError(LookupError):
    pass


class InvalidVersionStateError(ValueError):
    pass


async def invalidate_version(
    db: Database,
    *,
    datapack_id: str,
    version_id: UUID,
    actor: str,
    reason: str,
    idempotency_key: str,
    correction: str | None = None,
) -> InvalidationResponse:
    async def _tx(conn):
        existing = await invalidations.get_by_idempotency(conn, idempotency_key=idempotency_key)
        if existing:
            # Idempotent replay: reconstruct response from current state.
            return await _build_response(
                conn,
                invalidation_id=existing["invalidation_id"],
                datapack_id=datapack_id,
                version_id=existing["version_id"],
                reason=existing["reason"],
                replayed=True,
                corrective_outbox_event_id=None,
            )

        version = await entities.get_version(conn, version_id)
        if not version:
            raise VersionNotFoundError(f"Version {version_id} not found")
        if str(version["datapack_id"]) != datapack_id:
            raise VersionNotFoundError(
                f"Version {version_id} does not belong to datapack '{datapack_id}'"
            )
        if version["status"] not in (VersionStatus.ACTIVE.value, VersionStatus.SUPERSEDED.value):
            # Already quarantined is okay only via idempotency; otherwise reject.
            raise InvalidVersionStateError(
                f"Version {version_id} is {version['status']} and cannot be invalidated "
                "(only ACTIVE or SUPERSEDED versions may be invalidated)."
            )

        invalidation_id = uuid4()
        await invalidations.create_invalidation(
            conn,
            invalidation_id=invalidation_id,
            version_id=version_id,
            actor=actor,
            reason=reason,
            idempotency_key=idempotency_key,
        )

        # 1) Quarantine the target version.
        await entities.quarantine_version(conn, version_id)

        # 2) Follow lineage edges (cycle-protected by recursive CTE UNION) and
        # mark dependent artifacts STALE. (Spec FR-5: quarantine the root version;
        # mark dependent artifacts STALE; do not quarantine downstream versions.)
        downstream_artifacts = await invalidations.find_downstream_artifacts(
            conn, root_version_id=version_id
        )
        stale_artifact_ids = [a["artifact_id"] for a in downstream_artifacts]
        if stale_artifact_ids:
            await conn.execute(
                """
                UPDATE artifacts SET status = 'STALE'
                WHERE artifact_id = ANY(%s::uuid[]) AND status = 'ACTIVE'
                """,
                (stale_artifact_ids,),
            )

        # 3) Mark runs that read or depended on the invalidated version TAINTED (spec FR-5).
        impacted_version_ids = [version_id]
        tainted_runs = await invalidations.mark_runs_tainted(
            conn, datapack_id=datapack_id, version_ids=impacted_version_ids
        )

        # 4) Queue corrective lesson.
        lesson_payload = {
            "kind": "corrective_lesson",
            "datapack_id": datapack_id,
            "invalidation_id": str(invalidation_id),
            "version_id": str(version_id),
            "entity_key": version["entity_key"],
            "rejected_premise": version["content_summary"],
            "reason": reason,
            "correction": correction
            or f"Do not rely on '{version['content_summary']}' for {version['entity_key']}. "
            "Seek the current ACTIVE version for this entity key.",
            "scope": "datapack",
            "actor": actor,
            "lesson_text": _render_lesson_text(
                entity_key=version["entity_key"],
                version_id=str(version_id),
                rejected_premise=version["content_summary"],
                reason=reason,
                correction=correction,
            ),
        }
        corrective_outbox_event_id = await outbox.enqueue(
            conn, payload=lesson_payload, invalidation_id=invalidation_id
        )

        downstream_version_ids = await invalidations.find_downstream_version_ids(conn, root_version_id=version_id)
        await audit.log_event(
            conn,
            datapack_id=datapack_id,
            tx_id=None,
            actor=actor,
            event_type=AuditEventType.VERSION_INVALIDATED.value,
            details={
                "invalidation_id": str(invalidation_id),
                "version_id": str(version_id),
                "entity_key": version["entity_key"],
                "reason": reason,
                "downstream_version_ids": [str(v) for v in downstream_version_ids],
                "stale_artifact_ids": [str(a["artifact_id"]) for a in downstream_artifacts],
                "tainted_run_ids": [str(r["tx_id"]) for r in tainted_runs],
                "corrective_outbox_event_id": str(corrective_outbox_event_id),
            },
        )
        await audit.log_event(
            conn,
            datapack_id=datapack_id,
            tx_id=None,
            actor=actor,
            event_type=AuditEventType.IMPACT_COMPUTED.value,
            details={
                "invalidation_id": str(invalidation_id),
                "root_version_id": str(version_id),
                "impacted_versions": len(downstream_version_ids),
                "impacted_artifacts": len(downstream_artifacts),
                "impacted_runs": len(tainted_runs),
            },
        )

        # Re-read artifacts after stale marking for accurate status.
        refreshed_artifacts = await invalidations.find_downstream_artifacts(conn, root_version_id=version_id)
        impacted_artifacts = [
            ImpactedArtifact(
                artifact_id=a["artifact_id"],
                external_ref=a["external_ref"],
                content_hash=a["content_hash"],
                status=a["status"],
                commit_id=a["commit_id"],
            )
            for a in refreshed_artifacts
        ]

        impacted_versions: list[ImpactedVersion] = []
        root = await entities.get_version(conn, version_id)
        if root:
            impacted_versions.append(
                ImpactedVersion(
                    version_id=root["version_id"],
                    entity_key=root["entity_key"],
                    status=VersionStatus(root["status"]),
                    created_epoch=int(root["created_epoch"]),
                )
            )

        impacted_runs = [
            ImpactedRun(tx_id=r["tx_id"], agent_id=r["agent_id"], status=r["status"]) for r in tainted_runs
        ]

        return InvalidationResponse(
            invalidation_id=invalidation_id,
            datapack_id=datapack_id,
            version_id=version_id,
            status="QUARANTINED",
            reason=reason,
            impacted_versions=impacted_versions,
            impacted_artifacts=impacted_artifacts,
            impacted_runs=impacted_runs,
            corrective_outbox_event_id=corrective_outbox_event_id,
            replayed=False,
        )

    return await run_serializable_tx(db, _tx)


async def _build_response(
    conn,
    *,
    invalidation_id: UUID,
    datapack_id: str,
    version_id: UUID,
    reason: str,
    replayed: bool,
    corrective_outbox_event_id: UUID | None,
) -> InvalidationResponse:
    root = await entities.get_version(conn, version_id)
    downstream_artifacts = await invalidations.find_downstream_artifacts(conn, root_version_id=version_id)
    downstream_version_ids = await invalidations.find_downstream_version_ids(conn, root_version_id=version_id)
    impacted_versions: list[ImpactedVersion] = []
    if root:
        impacted_versions.append(
            ImpactedVersion(
                version_id=root["version_id"],
                entity_key=root["entity_key"],
                status=VersionStatus(root["status"]),
                created_epoch=int(root["created_epoch"]),
            )
        )
    for vid in downstream_version_ids:
        v = await entities.get_version(conn, vid)
        if v:
            impacted_versions.append(
                ImpactedVersion(
                    version_id=v["version_id"],
                    entity_key=v["entity_key"],
                    status=VersionStatus(v["status"]),
                    created_epoch=int(v["created_epoch"]),
                )
            )
    impacted_artifacts = [
        ImpactedArtifact(
            artifact_id=a["artifact_id"],
            external_ref=a["external_ref"],
            content_hash=a["content_hash"],
            status=a["status"],
            commit_id=a["commit_id"],
        )
        for a in downstream_artifacts
    ]
    impacted_runs_rows = await invalidations.find_impacted_runs(
        conn, datapack_id=datapack_id, version_ids=[version_id]
    )
    impacted_runs = [
        ImpactedRun(tx_id=r["tx_id"], agent_id=r["agent_id"], status=r["status"]) for r in impacted_runs_rows
    ]
    return InvalidationResponse(
        invalidation_id=invalidation_id,
        datapack_id=datapack_id,
        version_id=version_id,
        status="QUARANTINED",
        reason=reason,
        impacted_versions=impacted_versions,
        impacted_artifacts=impacted_artifacts,
        impacted_runs=impacted_runs,
        corrective_outbox_event_id=corrective_outbox_event_id,
        replayed=replayed,
    )


def _render_lesson_text(
    *,
    entity_key: str,
    version_id: str,
    rejected_premise: str,
    reason: str,
    correction: str | None,
) -> str:
    correction_text = correction or "Use the current ACTIVE version for this entity key."
    return (
        f"[Meko-Tx corrective lesson]\n"
        f"Entity key: {entity_key}\n"
        f"Rejected version: {version_id}\n"
        f"Rejected premise: {rejected_premise}\n"
        f"Reason: {reason}\n"
        f"Correction: {correction_text}\n"
        f"Scope: datapack\n"
        f"Instruction: Do not depend on the rejected premise. Retrieve current context through Meko-Tx before committing."
    )
