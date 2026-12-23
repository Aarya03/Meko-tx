from __future__ import annotations

import hashlib
import json
from typing import Any
from uuid import UUID, uuid4

from meko_tx.config import settings
from meko_tx.db.engine import Database, run_serializable_tx
from meko_tx.db.repositories import audit, commits, datapacks, entities, outbox, runs, sources
from meko_tx.models.domain import AuditEventType, ConflictCode, RunStatus, VersionStatus
from meko_tx.models.schemas import (
    CommitConflictResponse,
    CommitRequest,
    CommitResponse,
    CommittedArtifact,
    CommittedVersion,
    ConflictDetail,
)


class RunNotFoundError(LookupError):
    pass


class CommitPayloadError(ValueError):
    pass


def _canonical_request_hash(req: CommitRequest) -> str:
    payload = req.model_dump(mode="json", exclude_none=False)
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _conflict(
    *,
    tx_id: UUID,
    datapack_id: str,
    commit_id: UUID,
    conflicts: list[ConflictDetail],
    replayed: bool = False,
) -> CommitConflictResponse:
    return CommitConflictResponse(
        status="CONFLICTED",
        tx_id=tx_id,
        datapack_id=datapack_id,
        commit_id=commit_id,
        conflicts=conflicts,
        replayed=replayed,
    )


async def commit(
    db: Database,
    *,
    tx_id: UUID,
    request: CommitRequest,
) -> CommitResponse | CommitConflictResponse:
    request_hash = _canonical_request_hash(request)

    async def _tx(conn):
        run = await runs.get_run(conn, tx_id)
        if not run:
            raise RunNotFoundError(f"Run {tx_id} not found")

        datapack_id = str(run["datapack_id"])
        agent_id = str(run["agent_id"])

        # Lock datapack row (spec FR-3 step 2).
        await datapacks.lock_datapack(conn, datapack_id)

        # Idempotency (spec FR-3 step 1).
        existing = await commits.get_commit_by_idempotency(
            conn, datapack_id=datapack_id, idempotency_key=request.idempotency_key
        )
        if existing:
            if existing["request_hash"] != request_hash:
                # Same idempotency key, different payload => error.
                raise CommitPayloadError(
                    f"Idempotency key '{request.idempotency_key}' was already used with a different request payload."
                )
            stored = dict(existing["response"])
            stored["replayed"] = True
            # Stored response can be success or conflict.
            if stored.get("status") == "COMMITTED":
                return CommitResponse(**stored)
            return CommitConflictResponse(**stored)

        # From here on we are creating a commit record for this request.
        commit_id = uuid4()
        conflicts: list[ConflictDetail] = []

        def add_conflict(
            code: ConflictCode,
            message: str,
            *,
            entity_key: str | None = None,
            expected_version_id: UUID | None = None,
            current_version_id: UUID | None = None,
            current_status: VersionStatus | None = None,
        ) -> None:
            conflicts.append(
                ConflictDetail(
                    code=code,
                    entity_key=entity_key,
                    expected_version_id=expected_version_id,
                    current_version_id=current_version_id,
                    current_status=current_status,
                    message=message,
                )
            )

        # Require RUNNING run (spec FR-3 step 2).
        if run["status"] != RunStatus.RUNNING.value:
            add_conflict(
                ConflictCode.RUN_NOT_RUNNING,
                f"Run {tx_id} is {run['status']}; only RUNNING runs may commit.",
            )

        # Basic request validation / normalization.
        expected_by_key: dict[str, UUID | None] = {}
        for ev in request.expected_versions:
            if ev.entity_key in expected_by_key:
                raise CommitPayloadError(f"Duplicate expected_versions entry for entity_key '{ev.entity_key}'.")
            expected_by_key[ev.entity_key] = ev.expected_version_id

        new_keys: list[str] = []
        for nv in request.new_versions:
            if nv.entity_key in new_keys:
                raise CommitPayloadError(f"Duplicate new_versions entry for entity_key '{nv.entity_key}'.")
            new_keys.append(nv.entity_key)

        # Every written key must declare an expected version (None for new key).
        for key in new_keys:
            if key not in expected_by_key:
                raise CommitPayloadError(
                    f"entity_key '{key}' is written but missing from expected_versions. "
                    "Provide expected_version_id, or null for a new key."
                )

        # Validate entity keys are registered.
        all_keys = set(expected_by_key.keys()) | {dv.entity_key for dv in request.new_versions}
        for key in sorted(all_keys):
            if not await datapacks.entity_key_exists(conn, datapack_id, key):
                add_conflict(
                    ConflictCode.UNKNOWN_ENTITY_KEY,
                    f"Entity key '{key}' is not registered for datapack '{datapack_id}'.",
                    entity_key=key,
                )

        # Validate expected versions (for keys being written).
        for key, expected_version_id in expected_by_key.items():
            if key not in all_keys:
                continue
            if not await datapacks.entity_key_exists(conn, datapack_id, key):
                # Already reported.
                continue
            active = await entities.get_active_version_for_key(conn, datapack_id, key)
            if expected_version_id is None:
                # New key: must not already have an active version.
                if active is not None:
                    add_conflict(
                        ConflictCode.EXPECTED_VERSION_NOT_ACTIVE,
                        f"Expected no active version for '{key}', but active version exists.",
                        entity_key=key,
                        expected_version_id=None,
                        current_version_id=active["version_id"],
                        current_status=VersionStatus(active["status"]),
                    )
            else:
                if active is None:
                    # Look up the expected version to report its actual status.
                    expected_row = await entities.get_version(conn, expected_version_id)
                    add_conflict(
                        ConflictCode.EXPECTED_VERSION_NOT_ACTIVE,
                        f"Expected version {expected_version_id} for '{key}' to be ACTIVE, but no active version exists.",
                        entity_key=key,
                        expected_version_id=expected_version_id,
                        current_version_id=None,
                        current_status=VersionStatus(expected_row["status"]) if expected_row else None,
                    )
                elif active["version_id"] != expected_version_id:
                    expected_row = await entities.get_version(conn, expected_version_id)
                    add_conflict(
                        ConflictCode.EXPECTED_VERSION_NOT_ACTIVE,
                        f"Expected version {expected_version_id} for '{key}' is not the current ACTIVE version.",
                        entity_key=key,
                        expected_version_id=expected_version_id,
                        current_version_id=active["version_id"],
                        current_status=VersionStatus(active["status"]),
                    )
                else:
                    # Matches active version; also confirm it's ACTIVE (it is by query).
                    pass

        # Validate depended versions.
        read_version_ids = await sources.run_read_version_ids(conn, tx_id=tx_id)
        seen_depended: set[UUID] = set()
        for dep in request.depended_versions:
            if dep.version_id in seen_depended:
                continue
            seen_depended.add(dep.version_id)
            v = await entities.get_version(conn, dep.version_id)
            if v is None:
                add_conflict(
                    ConflictCode.DEPENDED_VERSION_NOT_ACTIVE,
                    f"Depended version {dep.version_id} was not found.",
                    expected_version_id=dep.version_id,
                )
                continue
            if v["status"] != VersionStatus.ACTIVE.value:
                add_conflict(
                    ConflictCode.DEPENDED_VERSION_NOT_ACTIVE,
                    f"Depended version {dep.version_id} is {v['status']}, not ACTIVE.",
                    entity_key=str(v["entity_key"]),
                    expected_version_id=dep.version_id,
                    current_version_id=v["version_id"],
                    current_status=VersionStatus(v["status"]),
                )
            if dep.version_id not in read_version_ids:
                add_conflict(
                    ConflictCode.DEPENDED_VERSION_NOT_READ,
                    f"Depended version {dep.version_id} was not read by run {tx_id}.",
                    entity_key=str(v["entity_key"]),
                    expected_version_id=dep.version_id,
                    current_version_id=v["version_id"],
                    current_status=VersionStatus(v["status"]),
                )

        # Note on unmapped sources (spec section 4): "A commit that depends on an
        # unmapped source is rejected." Enforcement is structural: an unmapped source has
        # no version mapping, so it cannot appear in run_read_version_ids and therefore
        # cannot be declared as a depended version. The DEPENDED_VERSION_NOT_READ check
        # above covers this case.

        if conflicts:
            conflict_response = _conflict(
                tx_id=tx_id,
                datapack_id=datapack_id,
                commit_id=commit_id,
                conflicts=conflicts,
            )
            await commits.create_commit(
                conn,
                commit_id=commit_id,
                datapack_id=datapack_id,
                tx_id=tx_id,
                idempotency_key=request.idempotency_key,
                request_hash=request_hash,
                response=conflict_response.model_dump(mode="json"),
            )
            await runs.set_run_status(conn, tx_id, RunStatus.CONFLICTED.value)
            await audit.log_event(
                conn,
                datapack_id=datapack_id,
                tx_id=tx_id,
                actor=agent_id,
                event_type=AuditEventType.COMMIT_CONFLICTED.value,
                details={
                    "commit_id": str(commit_id),
                    "idempotency_key": request.idempotency_key,
                    "conflicts": [c.model_dump(mode="json") for c in conflicts],
                },
            )
            return conflict_response

        # Success path (spec FR-3 step 5).
        new_epoch = await datapacks.advance_epoch(conn, datapack_id)

        # Create commit row early so version/artifact FK references are valid.
        await commits.create_commit(
            conn,
            commit_id=commit_id,
            datapack_id=datapack_id,
            tx_id=tx_id,
            idempotency_key=request.idempotency_key,
            request_hash=request_hash,
            response={"status": "COMMITTED", "commit_id": str(commit_id), "tx_id": str(tx_id), "pending": True},
        )

        committed_versions: list[CommittedVersion] = []
        version_ids_by_key: dict[str, UUID] = {}

        for nv in request.new_versions:
            expected_version_id = expected_by_key.get(nv.entity_key)
            supersedes_version_id: UUID | None = None
            if expected_version_id is not None:
                # Mark current active as superseded.
                await entities.supersede_version(conn, expected_version_id)
                supersedes_version_id = expected_version_id

            version_id = uuid4()
            row = await entities.insert_version(
                conn,
                version_id=version_id,
                datapack_id=datapack_id,
                entity_key=nv.entity_key,
                content_summary=nv.content_summary,
                status=VersionStatus.ACTIVE.value,
                created_epoch=new_epoch,
                supersedes_version_id=supersedes_version_id,
                commit_id=commit_id,
            )
            version_ids_by_key[nv.entity_key] = version_id
            committed_versions.append(
                CommittedVersion(
                    version_id=row["version_id"],
                    entity_key=row["entity_key"],
                    status=VersionStatus(row["status"]),
                    created_epoch=int(row["created_epoch"]),
                    supersedes_version_id=row["supersedes_version_id"],
                )
            )

            # Optional source mapping supplied at commit time.
            if nv.source_type and nv.source_id:
                await sources.upsert_source(
                    conn,
                    datapack_id=datapack_id,
                    source_type=nv.source_type.value,
                    source_id=nv.source_id,
                )
                await sources.map_source_to_version(
                    conn,
                    datapack_id=datapack_id,
                    source_type=nv.source_type.value,
                    source_id=nv.source_id,
                    version_id=version_id,
                )

        committed_artifacts: list[CommittedArtifact] = []
        artifact_id_by_index: list[UUID] = []
        for ad in request.artifacts:
            artifact_id = uuid4()
            arow = await commits.create_artifact(
                conn,
                artifact_id=artifact_id,
                commit_id=commit_id,
                external_ref=ad.external_ref,
                content_hash=ad.content_hash,
                status="ACTIVE",
            )
            artifact_id_by_index.append(artifact_id)
            committed_artifacts.append(
                CommittedArtifact(
                    artifact_id=arow["artifact_id"],
                    external_ref=arow["external_ref"],
                    content_hash=arow["content_hash"],
                    status=arow["status"],
                )
            )

        # Lineage edges.
        depended_ids = [dep.version_id for dep in request.depended_versions]
        for dep_id in depended_ids:
            for cv in committed_versions:
                await commits.add_lineage_edge(
                    conn,
                    source_type="ENTITY_VERSION",
                    source_id=dep_id,
                    target_type="ENTITY_VERSION",
                    target_id=cv.version_id,
                )
            for ca in committed_artifacts:
                await commits.add_lineage_edge(
                    conn,
                    source_type="ENTITY_VERSION",
                    source_id=dep_id,
                    target_type="ARTIFACT",
                    target_id=ca.artifact_id,
                )

        # Explicit artifact derivation edges.
        for idx, ad in enumerate(request.artifacts):
            artifact_id = artifact_id_by_index[idx]
            for src_ver_id in ad.derived_from_version_ids:
                await commits.add_lineage_edge(
                    conn,
                    source_type="ENTITY_VERSION",
                    source_id=src_ver_id,
                    target_type="ARTIFACT",
                    target_id=artifact_id,
                )
            for src_art_id in ad.derived_from_artifact_ids:
                await commits.add_lineage_edge(
                    conn,
                    source_type="ARTIFACT",
                    source_id=src_art_id,
                    target_type="ARTIFACT",
                    target_id=artifact_id,
                )

        # Queue publication (outbox).
        outbox_payload = {
            "kind": "commit_publication",
            "datapack_id": datapack_id,
            "commit_id": str(commit_id),
            "tx_id": str(tx_id),
            "agent_id": agent_id,
            "message": request.message,
            "new_versions": [
                {
                    "version_id": str(cv.version_id),
                    "entity_key": cv.entity_key,
                    "content_summary": next(
                        (nv.content_summary for nv in request.new_versions if nv.entity_key == cv.entity_key),
                        "",
                    ),
                    "created_epoch": cv.created_epoch,
                }
                for cv in committed_versions
            ],
        }
        outbox_event_id = await outbox.enqueue(conn, payload=outbox_payload, commit_id=commit_id)

        response = CommitResponse(
            commit_id=commit_id,
            tx_id=tx_id,
            datapack_id=datapack_id,
            status="COMMITTED",
            new_epoch=new_epoch,
            versions=committed_versions,
            artifacts=committed_artifacts,
            outbox_event_id=outbox_event_id,
            replayed=False,
        )

        await commits.update_commit_response(
            conn, commit_id=commit_id, response=response.model_dump(mode="json")
        )
        await runs.set_run_status(conn, tx_id, RunStatus.COMMITTED.value)
        await audit.log_event(
            conn,
            datapack_id=datapack_id,
            tx_id=tx_id,
            actor=agent_id,
            event_type=AuditEventType.COMMIT_ACCEPTED.value,
            details={
                "commit_id": str(commit_id),
                "new_epoch": new_epoch,
                "version_ids": [str(v.version_id) for v in committed_versions],
                "artifact_ids": [str(a.artifact_id) for a in committed_artifacts],
                "outbox_event_id": str(outbox_event_id),
            },
        )

        return response

    return await run_serializable_tx(db, _tx)
