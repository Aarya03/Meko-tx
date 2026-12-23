from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

import pytest
import pytest_asyncio

# Ensure src is importable when running tests without installation.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))


def _db_url() -> str:
    return os.environ.get("DATABASE_URL", "postgresql://yugabyte:yugabyte@localhost:5433/meko_tx")


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="session")
async def db():
    """Session-scoped DB connection pool. Skips if DB is unavailable.

    Also applies schema.sql once so integration tests can assume tables exist.
    """
    try:
        from meko_tx.db.engine import Database  # lazy import: psycopg may be unavailable
    except Exception as e:
        pytest.skip(f"Database driver not available: {e}")

    database = Database(_db_url())
    try:
        await database.open()
    except Exception as e:
        pytest.skip(f"Database not available at {_db_url()}: {e}")

    schema_path = ROOT / "src" / "meko_tx" / "db" / "schema.sql"
    sql = schema_path.read_text(encoding="utf-8")
    async with database.connection() as conn:
        await conn.execute(sql)
        await conn.commit()

    try:
        yield database
    finally:
        await database.close()
