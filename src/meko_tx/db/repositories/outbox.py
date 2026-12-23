from __future__ import annotations

from typing import Any, TYPE_CHECKING
from uuid import UUID, uuid4

if TYPE_CHECKING:
    import psycopg

def _jsonb(value: Any) -> Any:
    from psycopg.types.json import Jsonb as _Jsonb
    return _Jsonb(value)


async def enqueue(
    conn: Any,
    *,
    payload: dict[str, Any],
    commit_id: UUID | None = None,
    invalidation_id: UUID | None = None,
    event_id: UUID | None = None,
) -> UUID:
    event_id = event_id or uuid4()
    await conn.execute(
        """
        INSERT INTO publish_outbox (event_id, commit_id, invalidation_id, payload, status)
        VALUES (%s, %s, %s, %s, 'PENDING')
        """,
        (event_id, commit_id, invalidation_id, _jsonb(payload)),
    )
    return event_id


async def list_outbox(
    conn: Any, *, datapack_id: str | None = None
) -> list[dict[str, Any]]:
    # Outbox doesn't carry datapack_id directly; join through commit/invalidation when filtering.
    if datapack_id is None:
        cur = await conn.execute(
            """
            SELECT event_id, commit_id, invalidation_id, payload, status, attempt_count,
                   meko_source_id, last_error, created_at, published_at
            FROM publish_outbox
            ORDER BY created_at ASC
            """
        )
    else:
        cur = await conn.execute(
            """
            SELECT o.event_id, o.commit_id, o.invalidation_id, o.payload, o.status, o.attempt_count,
                   o.meko_source_id, o.last_error, o.created_at, o.published_at
            FROM publish_outbox o
            LEFT JOIN commits c ON c.commit_id = o.commit_id
            LEFT JOIN invalidations i ON i.invalidation_id = o.invalidation_id
            LEFT JOIN entity_versions ev ON ev.version_id = i.version_id
            WHERE c.datapack_id = %s OR ev.datapack_id = %s
            ORDER BY o.created_at ASC
            """,
            (datapack_id, datapack_id),
        )
    return list(await cur.fetchall())


async def claim_pending(
    conn: Any, *, limit: int
) -> list[dict[str, Any]]:
    """Claim pending/failed-retryable outbox rows. Uses SKIP LOCKED."""
    cur = await conn.execute(
        """
        SELECT event_id, commit_id, invalidation_id, payload, status, attempt_count,
               meko_source_id, last_error, created_at
        FROM publish_outbox
        WHERE status = 'PENDING'
        ORDER BY created_at ASC
        LIMIT %s
        FOR UPDATE SKIP LOCKED
        """,
        (limit,),
    )
    return list(await cur.fetchall())


async def mark_published(
    conn: Any, *, event_id: UUID, meko_source_id: str | None
) -> None:
    await conn.execute(
        """
        UPDATE publish_outbox
        SET status = 'PUBLISHED', meko_source_id = %s, published_at = now(),
            attempt_count = attempt_count + 1, last_error = NULL
        WHERE event_id = %s
        """,
        (meko_source_id, event_id),
    )


async def mark_failed(
    conn: Any, *, event_id: UUID, error: str, max_attempts: int
) -> None:
    await conn.execute(
        """
        UPDATE publish_outbox
        SET attempt_count = attempt_count + 1,
            last_error = %s,
            status = CASE WHEN attempt_count + 1 >= %s THEN 'FAILED' ELSE 'PENDING' END
        WHERE event_id = %s
        """,
        (error[:4000], max_attempts, event_id),
    )
