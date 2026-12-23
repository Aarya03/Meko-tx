"""Seed the demo datapack/entities for the payments-platform scenario.

Usage:
    python scripts/seed_demo.py

Idempotent: safe to run multiple times.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from uuid import UUID, uuid5, NAMESPACE_URL

# Allow running without `pip install -e .`
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from meko_tx.config import settings
from meko_tx.db.engine import Database
from meko_tx.db.migrate import main as migrate_main
from meko_tx.db.repositories import datapacks, entities, sources
from meko_tx.logging import configure_logging, get_logger
from meko_tx.models.domain import SourceType, VersionStatus

log = get_logger(__name__)

DATAPACK_ID = "payments-platform"
ENTITY_KEY = "api:auth/token-format"

# Deterministic IDs so the seed is idempotent.
SEED_SOURCE_ID = "seed:decision:auth-token-format:v1"
SEED_VERSION_ID = uuid5(NAMESPACE_URL, "meko-tx:seed:payments-platform:auth-token-format:v1")


async def seed() -> None:
    configure_logging()
    await migrate_main()

    db = Database(settings.DATABASE_URL)
    await db.open()
    try:
        async with db.connection() as conn:
            await datapacks.ensure_datapack(conn, DATAPACK_ID)
            await datapacks.register_entity_key(
                conn,
                DATAPACK_ID,
                ENTITY_KEY,
                description="Authentication token format used by the payments-platform API.",
            )

            # Seed source (represents the original Meko memory/decision).
            await sources.upsert_source(
                conn,
                datapack_id=DATAPACK_ID,
                source_type=SourceType.MEMORY.value,
                source_id=SEED_SOURCE_ID,
                title="Auth decision v1",
                uri="meko://memory/seed/auth-token-format/v1",
            )

            # Seed v1 version (ACTIVE) if not present.
            existing = await entities.get_version(conn, SEED_VERSION_ID)
            if not existing:
                await entities.insert_version(
                    conn,
                    version_id=SEED_VERSION_ID,
                    datapack_id=DATAPACK_ID,
                    entity_key=ENTITY_KEY,
                    content_summary="Auth uses JWT (v1): services issue and validate JWT bearer tokens.",
                    status=VersionStatus.ACTIVE.value,
                    created_epoch=0,
                    supersedes_version_id=None,
                    commit_id=None,  # seed data
                )
                await sources.map_source_to_version(
                    conn,
                    datapack_id=DATAPACK_ID,
                    source_type=SourceType.MEMORY.value,
                    source_id=SEED_SOURCE_ID,
                    version_id=SEED_VERSION_ID,
                )
                await conn.commit()
                log.info("seed.created", datapack_id=DATAPACK_ID, version_id=str(SEED_VERSION_ID))
            else:
                await conn.commit()
                log.info("seed.already_exists", datapack_id=DATAPACK_ID, version_id=str(SEED_VERSION_ID))

        print(f"Seeded datapack '{DATAPACK_ID}'")
        print(f"  entity_key: {ENTITY_KEY}")
        print(f"  v1 version: {SEED_VERSION_ID} (ACTIVE)")
        print(f"  source: {SourceType.MEMORY.value}:{SEED_SOURCE_ID}")
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(seed())
