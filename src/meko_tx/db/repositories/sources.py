from __future__ import annotations

from typing import Any, TYPE_CHECKING
from uuid import UUID

if TYPE_CHECKING:
    import psycopg



async def upsert_source(
    conn: Any,
    *,
    datapack_id: str,
    source_type: str,
    source_id: str,
    title: str | None = None,
    uri: str | None = None,
) -> None:
    await conn.execute(
        """
        INSERT INTO sources (datapack_id, source_type, source_id, title, uri)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (datapack_id, source_type, source_id)
        DO UPDATE SET
            title = COALESCE(EXCLUDED.title, sources.title),
            uri = COALESCE(EXCLUDED.uri, sources.uri)
        """,
        (datapack_id, source_type, source_id, title, uri),
    )


async def record_run_read(
    conn: Any,
    *,
    tx_id: UUID,
    datapack_id: str,
    source_type: str,
    source_id: str,
) -> None:
    await conn.execute(
        """
        INSERT INTO run_reads (tx_id, datapack_id, source_type, source_id)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (tx_id, source_type, source_id) DO NOTHING
        """,
        (tx_id, datapack_id, source_type, source_id),
    )


async def run_has_read_source(
    conn: Any, *, tx_id: UUID, source_type: str, source_id: str
) -> bool:
    cur = await conn.execute(
        "SELECT 1 FROM run_reads WHERE tx_id = %s AND source_type = %s AND source_id = %s",
        (tx_id, source_type, source_id),
    )
    return await cur.fetchone() is not None


async def run_read_version_ids(
    conn: Any, *, tx_id: UUID
) -> set[UUID]:
    """Return all version IDs reachable from sources the run read."""
    cur = await conn.execute(
        """
        SELECT sem.version_id
        FROM run_reads rr
        JOIN source_entity_map sem
          ON sem.datapack_id = rr.datapack_id
         AND sem.source_type = rr.source_type
         AND sem.source_id = rr.source_id
        WHERE rr.tx_id = %s
        """,
        (tx_id,),
    )
    rows = await cur.fetchall()
    return {row["version_id"] for row in rows}


async def map_source_to_version(
    conn: Any,
    *,
    datapack_id: str,
    source_type: str,
    source_id: str,
    version_id: UUID,
) -> None:
    await conn.execute(
        """
        INSERT INTO source_entity_map (datapack_id, source_type, source_id, version_id)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT DO NOTHING
        """,
        (datapack_id, source_type, source_id, version_id),
    )


async def list_mappings_for_source(
    conn: Any,
    *,
    datapack_id: str,
    source_type: str,
    source_id: str,
) -> list[UUID]:
    cur = await conn.execute(
        """
        SELECT version_id FROM source_entity_map
        WHERE datapack_id = %s AND source_type = %s AND source_id = %s
        """,
        (datapack_id, source_type, source_id),
    )
    rows = await cur.fetchall()
    return [row["version_id"] for row in rows]
