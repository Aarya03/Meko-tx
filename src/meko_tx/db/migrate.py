"""CLI migration runner: applies schema.sql (idempotent)."""

from __future__ import annotations

import asyncio
import pathlib

from meko_tx.config import settings
from meko_tx.db.engine import Database
from meko_tx.logging import configure_logging, get_logger

log = get_logger("meko_tx.migrate")


async def main() -> None:
    configure_logging()
    schema_path = pathlib.Path(__file__).with_name("schema.sql")
    if not schema_path.exists():
        # Fallback for running from repo root.
        schema_path = pathlib.Path("src/meko_tx/db/schema.sql").resolve()
    sql = schema_path.read_text(encoding="utf-8")
    db = Database(settings.DATABASE_URL)
    await db.open()
    async with db.connection() as conn:
        await conn.execute(sql)
        await conn.commit()
    await db.close()
    log.info("migrate.done", schema=str(schema_path))


def run() -> None:
    asyncio.run(main())


if __name__ == "__main__":
    run()
