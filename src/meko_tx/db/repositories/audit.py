from __future__ import annotations

from typing import Any, TYPE_CHECKING
from uuid import UUID, uuid4

if TYPE_CHECKING:
    import psycopg

def _jsonb(value: Any) -> Any:
    from psycopg.types.json import Jsonb as _Jsonb
    return _Jsonb(value)


async def log_event(
    conn: Any,
    *,
    datapack_id: str,
    actor: str,
    event_type: str,
    details: dict[str, Any],
    tx_id: UUID | None = None,
    event_id: UUID | None = None,
) -> UUID:
    event_id = event_id or uuid4()
    await conn.execute(
        """
        INSERT INTO audit_events (event_id, datapack_id, tx_id, actor, event_type, details)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (event_id, datapack_id, tx_id, actor, event_type, _jsonb(details)),
    )
    return event_id


async def list_events(
    conn: Any,
    *,
    datapack_id: str,
    limit: int = 200,
) -> list[dict[str, Any]]:
    cur = await conn.execute(
        """
        SELECT event_id, datapack_id, tx_id, actor, event_type, details, created_at
        FROM audit_events
        WHERE datapack_id = %s
        ORDER BY created_at ASC
        LIMIT %s
        """,
        (datapack_id, limit),
    )
    return list(await cur.fetchall())
