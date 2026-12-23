from __future__ import annotations

from typing import Any, TYPE_CHECKING
from uuid import UUID

if TYPE_CHECKING:
    import psycopg



async def get_by_idempotency(
    conn: Any, *, idempotency_key: str
) -> dict[str, Any] | None:
    cur = await conn.execute(
        """
        SELECT invalidation_id, version_id, actor, reason, idempotency_key, created_at
        FROM invalidations
        WHERE idempotency_key = %s
        """,
        (idempotency_key,),
    )
    return await cur.fetchone()


async def get_by_id(
    conn: Any, *, invalidation_id: UUID
) -> dict[str, Any] | None:
    cur = await conn.execute(
        """
        SELECT invalidation_id, version_id, actor, reason, idempotency_key, created_at
        FROM invalidations
        WHERE invalidation_id = %s
        """,
        (invalidation_id,),
    )
    return await cur.fetchone()


async def create_invalidation(
    conn: Any,
    *,
    invalidation_id: UUID,
    version_id: UUID,
    actor: str,
    reason: str,
    idempotency_key: str,
) -> dict[str, Any]:
    cur = await conn.execute(
        """
        INSERT INTO invalidations (invalidation_id, version_id, actor, reason, idempotency_key)
        VALUES (%s, %s, %s, %s, %s)
        RETURNING invalidation_id, version_id, actor, reason, idempotency_key, created_at
        """,
        (invalidation_id, version_id, actor, reason, idempotency_key),
    )
    row = await cur.fetchone()
    assert row is not None
    return row


async def find_downstream_version_ids(
    conn: Any, *, root_version_id: UUID
) -> list[UUID]:
    """Recursive CTE over lineage_edges to find downstream entity versions."""
    cur = await conn.execute(
        """
        WITH RECURSIVE downstream(node_type, node_id) AS (
            SELECT 'ENTITY_VERSION'::text, %s::uuid
            UNION
            SELECT le.target_type, le.target_id
            FROM lineage_edges le
            JOIN downstream d
              ON le.source_type = d.node_type AND le.source_id = d.node_id
        )
        SELECT DISTINCT node_id
        FROM downstream
        WHERE node_type = 'ENTITY_VERSION' AND node_id <> %s::uuid
        """,
        (root_version_id, root_version_id),
    )
    rows = await cur.fetchall()
    return [row["node_id"] for row in rows]


async def find_downstream_artifacts(
    conn: Any, *, root_version_id: UUID
) -> list[dict[str, Any]]:
    """Find all artifacts downstream of a version (including via downstream versions)."""
    cur = await conn.execute(
        """
        WITH RECURSIVE downstream(node_type, node_id) AS (
            SELECT 'ENTITY_VERSION'::text, %s::uuid
            UNION
            SELECT le.target_type, le.target_id
            FROM lineage_edges le
            JOIN downstream d
              ON le.source_type = d.node_type AND le.source_id = d.node_id
        )
        SELECT DISTINCT a.artifact_id, a.commit_id, a.external_ref, a.content_hash, a.status
        FROM downstream d
        JOIN artifacts a ON a.artifact_id = d.node_id
        WHERE d.node_type = 'ARTIFACT'
        ORDER BY a.external_ref
        """,
        (root_version_id,),
    )
    return list(await cur.fetchall())


async def quarantine_downstream_versions(
    conn: Any, *, root_version_id: UUID
) -> list[dict[str, Any]]:
    """Quarantine downstream entity versions (not the root; caller handles root)."""
    cur = await conn.execute(
        """
        WITH RECURSIVE downstream(node_type, node_id) AS (
            SELECT 'ENTITY_VERSION'::text, %s::uuid
            UNION
            SELECT le.target_type, le.target_id
            FROM lineage_edges le
            JOIN downstream d
              ON le.source_type = d.node_type AND le.source_id = d.node_id
        ),
        downstream_versions AS (
            SELECT DISTINCT node_id AS version_id
            FROM downstream
            WHERE node_type = 'ENTITY_VERSION' AND node_id <> %s::uuid
        )
        UPDATE entity_versions ev
        SET status = 'QUARANTINED'
        FROM downstream_versions dv
        WHERE ev.version_id = dv.version_id
          AND ev.status IN ('ACTIVE', 'SUPERSEDED')
        RETURNING ev.version_id, ev.datapack_id, ev.entity_key, ev.content_summary,
                  ev.status, ev.created_epoch, ev.supersedes_version_id, ev.commit_id
        """,
        (root_version_id, root_version_id),
    )
    return list(await cur.fetchall())


async def find_impacted_runs(
    conn: Any, *, datapack_id: str, version_ids: list[UUID]
) -> list[dict[str, Any]]:
    """Runs that read sources mapped to any of these versions, or committed downstream artifacts/versions."""
    if not version_ids:
        return []
    cur = await conn.execute(
        """
        WITH impacted AS (
            SELECT rr.tx_id
            FROM run_reads rr
            JOIN source_entity_map sem
              ON sem.datapack_id = rr.datapack_id
             AND sem.source_type = rr.source_type
             AND sem.source_id = rr.source_id
            WHERE rr.datapack_id = %s AND sem.version_id = ANY(%s::uuid[])

            UNION

            SELECT c.tx_id
            FROM commits c
            JOIN artifacts a ON a.commit_id = c.commit_id
            JOIN lineage_edges le
              ON le.target_type = 'ARTIFACT' AND le.target_id = a.artifact_id
            WHERE c.datapack_id = %s
              AND le.source_type = 'ENTITY_VERSION' AND le.source_id = ANY(%s::uuid[])

            UNION

            SELECT c.tx_id
            FROM commits c
            JOIN entity_versions ev ON ev.commit_id = c.commit_id
            JOIN lineage_edges le
              ON le.target_type = 'ENTITY_VERSION' AND le.target_id = ev.version_id
            WHERE c.datapack_id = %s
              AND le.source_type = 'ENTITY_VERSION' AND le.source_id = ANY(%s::uuid[])
        )
        SELECT ar.tx_id, ar.agent_id, ar.status
        FROM agent_runs ar
        JOIN impacted i ON i.tx_id = ar.tx_id
        WHERE ar.datapack_id = %s
        ORDER BY ar.created_at ASC
        """,
        (datapack_id, version_ids, datapack_id, version_ids, datapack_id, version_ids, datapack_id),
    )
    return list(await cur.fetchall())


async def mark_runs_tainted(
    conn: Any, *, datapack_id: str, version_ids: list[UUID]
) -> list[dict[str, Any]]:
    """Mark impacted runs as TAINTED (idempotent)."""
    if not version_ids:
        return []
    cur = await conn.execute(
        """
        WITH impacted AS (
            SELECT rr.tx_id
            FROM run_reads rr
            JOIN source_entity_map sem
              ON sem.datapack_id = rr.datapack_id
             AND sem.source_type = rr.source_type
             AND sem.source_id = rr.source_id
            WHERE rr.datapack_id = %s AND sem.version_id = ANY(%s::uuid[])

            UNION

            SELECT c.tx_id
            FROM commits c
            JOIN artifacts a ON a.commit_id = c.commit_id
            JOIN lineage_edges le
              ON le.target_type = 'ARTIFACT' AND le.target_id = a.artifact_id
            WHERE c.datapack_id = %s
              AND le.source_type = 'ENTITY_VERSION' AND le.source_id = ANY(%s::uuid[])

            UNION

            SELECT c.tx_id
            FROM commits c
            JOIN entity_versions ev ON ev.commit_id = c.commit_id
            JOIN lineage_edges le
              ON le.target_type = 'ENTITY_VERSION' AND le.target_id = ev.version_id
            WHERE c.datapack_id = %s
              AND le.source_type = 'ENTITY_VERSION' AND le.source_id = ANY(%s::uuid[])
        )
        UPDATE agent_runs ar
        SET status = 'TAINTED'
        FROM impacted
        WHERE ar.tx_id = impacted.tx_id
          AND ar.datapack_id = %s
          AND ar.status IN ('RUNNING', 'COMMITTED', 'CONFLICTED')
        RETURNING ar.tx_id, ar.agent_id, ar.status
        """,
        (datapack_id, version_ids, datapack_id, version_ids, datapack_id, version_ids, datapack_id),
    )
    return list(await cur.fetchall())
