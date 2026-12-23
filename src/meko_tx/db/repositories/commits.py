from __future__ import annotations

from typing import Any, TYPE_CHECKING
from uuid import UUID

if TYPE_CHECKING:
    import psycopg

def _jsonb(value: Any) -> Any:
    from psycopg.types.json import Jsonb as _Jsonb
    return _Jsonb(value)


async def get_commit_by_idempotency(
    conn: Any, *, datapack_id: str, idempotency_key: str
) -> dict[str, Any] | None:
    cur = await conn.execute(
        """
        SELECT commit_id, datapack_id, tx_id, idempotency_key, request_hash, response, created_at
        FROM commits
        WHERE datapack_id = %s AND idempotency_key = %s
        """,
        (datapack_id, idempotency_key),
    )
    return await cur.fetchone()


async def create_commit(
    conn: Any,
    *,
    commit_id: UUID,
    datapack_id: str,
    tx_id: UUID,
    idempotency_key: str,
    request_hash: str,
    response: dict[str, Any],
) -> dict[str, Any]:
    cur = await conn.execute(
        """
        INSERT INTO commits (commit_id, datapack_id, tx_id, idempotency_key, request_hash, response)
        VALUES (%s, %s, %s, %s, %s, %s)
        RETURNING commit_id, datapack_id, tx_id, idempotency_key, request_hash, response, created_at
        """,
        (commit_id, datapack_id, tx_id, idempotency_key, request_hash, _jsonb(response)),
    )
    row = await cur.fetchone()
    assert row is not None
    return row


async def update_commit_response(
    conn: Any, *, commit_id: UUID, response: dict[str, Any]
) -> None:
    await conn.execute(
        "UPDATE commits SET response = %s WHERE commit_id = %s",
        (_jsonb(response), commit_id),
    )


async def create_artifact(
    conn: Any,
    *,
    artifact_id: UUID,
    commit_id: UUID,
    external_ref: str,
    content_hash: str,
    status: str = "ACTIVE",
) -> dict[str, Any]:
    cur = await conn.execute(
        """
        INSERT INTO artifacts (artifact_id, commit_id, external_ref, content_hash, status)
        VALUES (%s, %s, %s, %s, %s)
        RETURNING artifact_id, commit_id, external_ref, content_hash, status, created_at
        """,
        (artifact_id, commit_id, external_ref, content_hash, status),
    )
    row = await cur.fetchone()
    assert row is not None
    return row


async def mark_artifacts_stale_for_versions(
    conn: Any, *, version_ids: list[UUID]
) -> list[dict[str, Any]]:
    """Mark artifacts STALE if they are downstream of any of the given versions."""
    if not version_ids:
        return []
    cur = await conn.execute(
        """
        WITH RECURSIVE downstream AS (
            SELECT le.source_type, le.source_id, le.target_type, le.target_id
            FROM lineage_edges le
            WHERE le.source_type = 'ENTITY_VERSION'
              AND le.source_id = ANY(%s::uuid[])
            UNION
            SELECT le.source_type, le.source_id, le.target_type, le.target_id
            FROM lineage_edges le
            JOIN downstream d
              ON le.source_type = d.target_type AND le.source_id = d.target_id
        )
        UPDATE artifacts a
        SET status = 'STALE'
        WHERE a.artifact_id IN (
            SELECT target_id FROM downstream WHERE target_type = 'ARTIFACT'
        )
          AND a.status = 'ACTIVE'
        RETURNING a.artifact_id, a.commit_id, a.external_ref, a.content_hash, a.status
        """,
        (version_ids,),
    )
    return list(await cur.fetchall())


async def add_lineage_edge(
    conn: Any,
    *,
    source_type: str,
    source_id: UUID,
    target_type: str,
    target_id: UUID,
) -> None:
    await conn.execute(
        """
        INSERT INTO lineage_edges (source_type, source_id, target_type, target_id)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT DO NOTHING
        """,
        (source_type, source_id, target_type, target_id),
    )
