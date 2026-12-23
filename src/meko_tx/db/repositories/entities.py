from __future__ import annotations

from typing import Any, TYPE_CHECKING
from uuid import UUID

if TYPE_CHECKING:
    import psycopg



async def get_version(conn: Any, version_id: UUID) -> dict[str, Any] | None:
    cur = await conn.execute(
        """
        SELECT version_id, datapack_id, entity_key, content_summary, status,
               created_epoch, supersedes_version_id, commit_id, created_at
        FROM entity_versions
        WHERE version_id = %s
        """,
        (version_id,),
    )
    return await cur.fetchone()


async def get_active_version_for_key(
    conn: Any, datapack_id: str, entity_key: str
) -> dict[str, Any] | None:
    cur = await conn.execute(
        """
        SELECT version_id, datapack_id, entity_key, content_summary, status,
               created_epoch, supersedes_version_id, commit_id, created_at
        FROM entity_versions
        WHERE datapack_id = %s AND entity_key = %s AND status = 'ACTIVE'
        """,
        (datapack_id, entity_key),
    )
    return await cur.fetchone()


async def supersede_version(
    conn: Any, version_id: UUID
) -> None:
    await conn.execute(
        "UPDATE entity_versions SET status = 'SUPERSEDED' WHERE version_id = %s AND status = 'ACTIVE'",
        (version_id,),
    )


async def insert_version(
    conn: Any,
    *,
    version_id: UUID,
    datapack_id: str,
    entity_key: str,
    content_summary: str,
    status: str,
    created_epoch: int,
    supersedes_version_id: UUID | None,
    commit_id: UUID | None,
) -> dict[str, Any]:
    cur = await conn.execute(
        """
        INSERT INTO entity_versions (
            version_id, datapack_id, entity_key, content_summary, status,
            created_epoch, supersedes_version_id, commit_id
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING version_id, datapack_id, entity_key, content_summary, status,
                  created_epoch, supersedes_version_id, commit_id, created_at
        """,
        (
            version_id,
            datapack_id,
            entity_key,
            content_summary,
            status,
            created_epoch,
            supersedes_version_id,
            commit_id,
        ),
    )
    row = await cur.fetchone()
    assert row is not None
    return row


async def quarantine_version(
    conn: Any, version_id: UUID
) -> dict[str, Any] | None:
    cur = await conn.execute(
        """
        UPDATE entity_versions
        SET status = 'QUARANTINED'
        WHERE version_id = %s
        RETURNING version_id, datapack_id, entity_key, content_summary, status,
                  created_epoch, supersedes_version_id, commit_id, created_at
        """,
        (version_id,),
    )
    return await cur.fetchone()


async def list_versions_for_datapack(
    conn: Any, datapack_id: str, *, status: str | None = None
) -> list[dict[str, Any]]:
    if status:
        cur = await conn.execute(
            """
            SELECT version_id, datapack_id, entity_key, content_summary, status,
                   created_epoch, supersedes_version_id, commit_id, created_at
            FROM entity_versions
            WHERE datapack_id = %s AND status = %s
            ORDER BY created_epoch DESC, created_at DESC
            """,
            (datapack_id, status),
        )
    else:
        cur = await conn.execute(
            """
            SELECT version_id, datapack_id, entity_key, content_summary, status,
                   created_epoch, supersedes_version_id, commit_id, created_at
            FROM entity_versions
            WHERE datapack_id = %s
            ORDER BY created_epoch DESC, created_at DESC
            """,
            (datapack_id,),
        )
    return list(await cur.fetchall())


async def get_versions_for_source(
    conn: Any,
    *,
    datapack_id: str,
    source_type: str,
    source_id: str,
) -> list[dict[str, Any]]:
    cur = await conn.execute(
        """
        SELECT ev.version_id, ev.datapack_id, ev.entity_key, ev.content_summary, ev.status,
               ev.created_epoch, ev.supersedes_version_id, ev.commit_id, ev.created_at
        FROM source_entity_map sem
        JOIN entity_versions ev ON ev.version_id = sem.version_id
        WHERE sem.datapack_id = %s AND sem.source_type = %s AND sem.source_id = %s
        ORDER BY ev.created_epoch DESC
        """,
        (datapack_id, source_type, source_id),
    )
    return list(await cur.fetchall())


async def source_is_mapped(
    conn: Any,
    *,
    datapack_id: str,
    source_type: str,
    source_id: str,
) -> bool:
    cur = await conn.execute(
        """
        SELECT 1 FROM source_entity_map
        WHERE datapack_id = %s AND source_type = %s AND source_id = %s
        LIMIT 1
        """,
        (datapack_id, source_type, source_id),
    )
    return await cur.fetchone() is not None
