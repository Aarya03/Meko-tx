from __future__ import annotations

from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    import psycopg



async def ensure_datapack(conn: Any, datapack_id: str) -> None:
    await conn.execute(
        """
        INSERT INTO datapack_state (datapack_id, current_epoch)
        VALUES (%s, 0)
        ON CONFLICT (datapack_id) DO NOTHING
        """,
        (datapack_id,),
    )


async def lock_datapack(conn: Any, datapack_id: str) -> dict[str, Any]:
    await ensure_datapack(conn, datapack_id)
    cur = await conn.execute(
        """
        SELECT datapack_id, current_epoch
        FROM datapack_state
        WHERE datapack_id = %s
        FOR UPDATE
        """,
        (datapack_id,),
    )
    row = await cur.fetchone()
    assert row is not None
    return row


async def get_datapack(conn: Any, datapack_id: str) -> dict[str, Any] | None:
    cur = await conn.execute(
        "SELECT datapack_id, current_epoch FROM datapack_state WHERE datapack_id = %s",
        (datapack_id,),
    )
    return await cur.fetchone()


async def advance_epoch(conn: Any, datapack_id: str) -> int:
    cur = await conn.execute(
        """
        UPDATE datapack_state
        SET current_epoch = current_epoch + 1
        WHERE datapack_id = %s
        RETURNING current_epoch
        """,
        (datapack_id,),
    )
    row = await cur.fetchone()
    assert row is not None
    return int(row["current_epoch"])


async def register_entity_key(
    conn: Any,
    datapack_id: str,
    entity_key: str,
    description: str | None = None,
) -> None:
    await ensure_datapack(conn, datapack_id)
    await conn.execute(
        """
        INSERT INTO entity_keys (datapack_id, entity_key, description)
        VALUES (%s, %s, %s)
        ON CONFLICT (datapack_id, entity_key)
        DO UPDATE SET description = COALESCE(EXCLUDED.description, entity_keys.description)
        """,
        (datapack_id, entity_key, description),
    )


async def entity_key_exists(
    conn: Any, datapack_id: str, entity_key: str
) -> bool:
    cur = await conn.execute(
        "SELECT 1 FROM entity_keys WHERE datapack_id = %s AND entity_key = %s",
        (datapack_id, entity_key),
    )
    return await cur.fetchone() is not None


async def list_entity_keys(conn: Any, datapack_id: str) -> list[dict[str, Any]]:
    cur = await conn.execute(
        """
        SELECT entity_key, description, created_at
        FROM entity_keys
        WHERE datapack_id = %s
        ORDER BY entity_key
        """,
        (datapack_id,),
    )
    return list(await cur.fetchall())
