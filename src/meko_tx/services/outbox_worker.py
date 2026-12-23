"""Outbox worker: publishes pending commit/lesson events to Meko.

Run as:
    python -m meko_tx.services.outbox_worker
"""

from __future__ import annotations

import asyncio
from typing import Any

from meko_tx.config import settings
from meko_tx.db.engine import Database, db
from meko_tx.db.repositories import audit, outbox
from meko_tx.logging import configure_logging, get_logger
from meko_tx.meko.client import MekoClient, build_meko_client
from meko_tx.models.domain import AuditEventType

log = get_logger(__name__)


async def process_once(database: Database, meko: MekoClient) -> int:
    """Claim and process a batch of pending outbox events. Returns count processed."""
    async with database.connection() as conn:
        await conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        rows = await outbox.claim_pending(conn, limit=settings.OUTBOX_BATCH_SIZE)
        await conn.commit()

    processed = 0
    for row in rows:
        try:
            await _process_event(database, meko, row)
            processed += 1
        except Exception as e:
            log.exception("outbox.event.failed", event_id=str(row["event_id"]), error=str(e))
            async with database.connection() as conn:
                await outbox.mark_failed(
                    conn,
                    event_id=row["event_id"],
                    error=str(e),
                    max_attempts=settings.OUTBOX_MAX_ATTEMPTS,
                )
                await conn.commit()
    return processed


async def _process_event(database: Database, meko: MekoClient, row: dict[str, Any]) -> None:
    payload = row["payload"]
    kind = payload.get("kind")
    datapack_id = payload.get("datapack_id", "")
    event_id = str(row["event_id"])
    idempotency_key = f"outbox:{event_id}"

    if kind == "corrective_lesson":
        content = payload.get("lesson_text") or _render_fallback_lesson(payload)
        # Include outbox event ID for dedupe (spec FR-4).
        content = f"{content}\n[outbox_event_id:{event_id}]"
        result = await meko.publish_lesson(
            datapack_id=datapack_id,
            content=content,
            metadata={
                "kind": "corrective_lesson",
                "entity_key": payload.get("entity_key"),
                "version_id": payload.get("version_id"),
                "invalidation_id": payload.get("invalidation_id"),
                "outbox_event_id": event_id,
            },
            idempotency_key=idempotency_key,
        )
        meko_source_id = result.meko_source_id
        event_type = AuditEventType.LESSON_PUBLISHED.value

    elif kind == "commit_publication":
        content = _render_commit_publication(payload, event_id)
        result = await meko.publish_memory(
            datapack_id=datapack_id,
            content=content,
            metadata={
                "kind": "commit_decision",
                "commit_id": payload.get("commit_id"),
                "tx_id": payload.get("tx_id"),
                "outbox_event_id": event_id,
            },
            idempotency_key=idempotency_key,
        )
        meko_source_id = result.meko_source_id
        event_type = AuditEventType.COMMIT_PUBLISHED.value

    else:
        raise ValueError(f"Unknown outbox payload kind: {kind!r}")

    async with database.connection() as conn:
        await outbox.mark_published(conn, event_id=row["event_id"], meko_source_id=meko_source_id)
        await audit.log_event(
            conn,
            datapack_id=datapack_id,
            actor="outbox-worker",
            event_type=event_type,
            details={
                "outbox_event_id": event_id,
                "kind": kind,
                "meko_source_id": meko_source_id,
                "commit_id": payload.get("commit_id"),
                "invalidation_id": payload.get("invalidation_id"),
            },
            tx_id=None,
        )
        await conn.commit()

    log.info("outbox.event.published", event_id=event_id, kind=kind, meko_source_id=meko_source_id)


def _render_commit_publication(payload: dict[str, Any], event_id: str) -> str:
    versions = payload.get("new_versions", [])
    lines = [
        "[Meko-Tx commit publication]",
        f"Commit: {payload.get('commit_id')}",
        f"Run: {payload.get('tx_id')}",
        f"Agent: {payload.get('agent_id')}",
    ]
    if payload.get("message"):
        lines.append(f"Message: {payload['message']}")
    for v in versions:
        lines.append(
            f"- {v.get('entity_key')}: {v.get('content_summary')} "
            f"(version={v.get('version_id')}, epoch={v.get('created_epoch')})"
        )
    lines.append(f"[outbox_event_id:{event_id}]")
    return "\n".join(lines)


def _render_fallback_lesson(payload: dict[str, Any]) -> str:
    return (
        "[Meko-Tx corrective lesson]\n"
        f"Entity key: {payload.get('entity_key')}\n"
        f"Rejected version: {payload.get('version_id')}\n"
        f"Rejected premise: {payload.get('rejected_premise')}\n"
        f"Reason: {payload.get('reason')}\n"
        f"Correction: {payload.get('correction')}\n"
        "Scope: datapack\n"
        "Instruction: Do not depend on the rejected premise. Retrieve current context through Meko-Tx before committing."
    )


async def run_loop() -> None:
    configure_logging()
    database = Database(settings.DATABASE_URL)
    meko = build_meko_client()
    await database.open()
    log.info("outbox.worker.started", poll_interval=settings.OUTBOX_POLL_INTERVAL_SECONDS)
    try:
        while True:
            try:
                n = await process_once(database, meko)
                if n == 0:
                    await asyncio.sleep(settings.OUTBOX_POLL_INTERVAL_SECONDS)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("outbox.worker.loop_error")
                await asyncio.sleep(settings.OUTBOX_POLL_INTERVAL_SECONDS)
    finally:
        await meko.close()
        await database.close()


def run() -> None:
    asyncio.run(run_loop())


if __name__ == "__main__":
    run()
