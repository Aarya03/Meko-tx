from __future__ import annotations

from typing import Any, TYPE_CHECKING
from uuid import UUID

if TYPE_CHECKING:
    import psycopg



async def get_run(conn: Any, tx_id: UUID) -> dict[str, Any] | None:
    cur = await conn.execute(
        """
        SELECT tx_id, datapack_id, agent_id, base_epoch, status, idempotency_key, created_at
        FROM agent_runs
        WHERE tx_id = %s
        """,
        (tx_id,),
    )
    return await cur.fetchone()


async def get_run_by_idempotency(
    conn: Any, datapack_id: str, idempotency_key: str
) -> dict[str, Any] | None:
    cur = await conn.execute(
        """
        SELECT tx_id, datapack_id, agent_id, base_epoch, status, idempotency_key, created_at
        FROM agent_runs
        WHERE datapack_id = %s AND idempotency_key = %s
        """,
        (datapack_id, idempotency_key),
    )
    return await cur.fetchone()


async def create_run(
    conn: Any,
    *,
    tx_id: UUID,
    datapack_id: str,
    agent_id: str,
    base_epoch: int,
    idempotency_key: str,
) -> dict[str, Any]:
    cur = await conn.execute(
        """
        INSERT INTO agent_runs (tx_id, datapack_id, agent_id, base_epoch, status, idempotency_key)
        VALUES (%s, %s, %s, %s, 'RUNNING', %s)
        RETURNING tx_id, datapack_id, agent_id, base_epoch, status, idempotency_key, created_at
        """,
        (tx_id, datapack_id, agent_id, base_epoch, idempotency_key),
    )
    row = await cur.fetchone()
    assert row is not None
    return row


async def set_run_status(
    conn: Any, tx_id: UUID, status: str
) -> None:
    await conn.execute("UPDATE agent_runs SET status = %s WHERE tx_id = %s", (status, tx_id))


async def list_runs(conn: Any, datapack_id: str) -> list[dict[str, Any]]:
    cur = await conn.execute(
        """
        SELECT tx_id, datapack_id, agent_id, base_epoch, status, idempotency_key, created_at
        FROM agent_runs
        WHERE datapack_id = %s
        ORDER BY created_at ASC
        """,
        (datapack_id,),
    )
    return list(await cur.fetchall())


async def mark_runs_tainted_for_version(
    conn: Any, *, datapack_id: str, version_id: UUID
) -> list[dict[str, Any]]:
    """Mark runs TAINTED if they read or depended on the given version.

    "Depended on" is interpreted as: the run produced a commit that created a
    version/artifact linked by lineage from the invalidated version, OR the run
    explicitly read a source mapped to the version. We also include runs that
    directly read a source mapped to that version.
    """
    cur = await conn.execute(
        """
        WITH impacted AS (
            -- Runs that read a source mapped to this version.
            SELECT rr.tx_id
            FROM run_reads rr
            JOIN source_entity_map sem
              ON sem.datapack_id = rr.datapack_id
             AND sem.source_type = rr.source_type
             AND sem.source_id = rr.source_id
            WHERE rr.datapack_id = %s AND sem.version_id = %s

            UNION

            -- Runs that committed artifacts/versions downstream of this version.
            SELECT c.tx_id
            FROM commits c
            JOIN artifacts a ON a.commit_id = c.commit_id
            JOIN lineage_edges le
              ON le.target_type = 'ARTIFACT' AND le.target_id = a.artifact_id
            WHERE c.datapack_id = %s
              AND le.source_type = 'ENTITY_VERSION' AND le.source_id = %s

            UNION

            SELECT c.tx_id
            FROM commits c
            JOIN entity_versions ev ON ev.commit_id = c.commit_id
            JOIN lineage_edges le
              ON le.target_type = 'ENTITY_VERSION' AND le.target_id = ev.version_id
            WHERE c.datapack_id = %s
              AND le.source_type = 'ENTITY_VERSION' AND le.source_id = %s
        )
        UPDATE agent_runs ar
        SET status = 'TAINTED'
        FROM impacted
        WHERE ar.tx_id = impacted.tx_id
          AND ar.datapack_id = %s
          AND ar.status IN ('RUNNING', 'COMMITTED', 'CONFLICTED')
        RETURNING ar.tx_id, ar.agent_id, ar.status
        """,
        (datapack_id, version_id, datapack_id, version_id, datapack_id, version_id, datapack_id),
    )
    return list(await cur.fetchall())
