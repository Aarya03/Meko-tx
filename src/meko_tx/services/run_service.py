from __future__ import annotations

from uuid import UUID, uuid4

from meko_tx.db.engine import Database, run_serializable_tx
from meko_tx.db.repositories import audit, datapacks, runs
from meko_tx.models.domain import AuditEventType, RunStatus
from meko_tx.models.schemas import RunResponse


async def start_run(
    db: Database,
    *,
    datapack_id: str,
    agent_id: str,
    idempotency_key: str,
) -> RunResponse:
    async def _tx(conn):
        await datapacks.ensure_datapack(conn, datapack_id)
        existing = await runs.get_run_by_idempotency(conn, datapack_id, idempotency_key)
        if existing:
            return RunResponse(**existing, replayed=True)

        state = await datapacks.lock_datapack(conn, datapack_id)
        tx_id = uuid4()
        row = await runs.create_run(
            conn,
            tx_id=tx_id,
            datapack_id=datapack_id,
            agent_id=agent_id,
            base_epoch=int(state["current_epoch"]),
            idempotency_key=idempotency_key,
        )
        await audit.log_event(
            conn,
            datapack_id=datapack_id,
            tx_id=tx_id,
            actor=agent_id,
            event_type=AuditEventType.RUN_STARTED.value,
            details={
                "tx_id": str(tx_id),
                "base_epoch": int(state["current_epoch"]),
                "idempotency_key": idempotency_key,
            },
        )
        return RunResponse(**row, replayed=False)

    return await run_serializable_tx(db, _tx)


async def get_run(db: Database, tx_id: UUID) -> RunResponse | None:
    async with db.connection() as conn:
        row = await runs.get_run(conn, tx_id)
        if not row:
            return None
        return RunResponse(**row)
