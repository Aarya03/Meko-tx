"""Database engine/pool helpers (psycopg3, async).

YugabyteDB is PostgreSQL-compatible. We use psycopg's async pool and run
transactions at SERIALIZABLE isolation as required by the spec. Serializable
transactions may fail with SQLSTATE 40001 (serialization failure) or 40P01
(deadlock); callers should use `run_serializable_tx` for retry-safe mutations.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any, TYPE_CHECKING, TypeVar

from meko_tx.config import settings
from meko_tx.logging import get_logger

if TYPE_CHECKING:
    import psycopg
    from psycopg_pool import AsyncConnectionPool

log = get_logger(__name__)

T = TypeVar("T")

# SQLSTATE codes that are safe to retry for serializable transactions.
RETRYABLE_SQLSTATES = {"40001", "40P01"}


def _import_psycopg():
    import psycopg  # type: ignore
    from psycopg.rows import dict_row  # type: ignore
    from psycopg_pool import AsyncConnectionPool  # type: ignore

    return psycopg, dict_row, AsyncConnectionPool


class Database:
    def __init__(self, dsn: str | None = None) -> None:
        self._dsn = dsn or settings.DATABASE_URL
        self._pool: Any = None

    @property
    def pool(self) -> Any:
        if self._pool is None:
            raise RuntimeError("Database pool is not open. Call open() first.")
        return self._pool

    async def open(self) -> None:
        if self._pool is not None:
            return
        _psycopg, dict_row, AsyncConnectionPool = _import_psycopg()
        self._pool = AsyncConnectionPool(
            conninfo=self._dsn,
            min_size=settings.DB_POOL_MIN,
            max_size=settings.DB_POOL_MAX,
            kwargs={
                "autocommit": False,
                "row_factory": dict_row,
                "connect_timeout": settings.DB_CONNECT_TIMEOUT_SECONDS,
            },
            open=False,
        )
        await self._pool.open()
        await self._pool.wait()
        log.info("db.pool.opened", dsn=self._safe_dsn())

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
            log.info("db.pool.closed")

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Any]:
        async with self.pool.connection() as conn:
            yield conn

    @asynccontextmanager
    async def transaction(
        self, *, isolation_level: str | None = None
    ) -> AsyncIterator[Any]:
        async with self.connection() as conn:
            if isolation_level:
                await conn.execute(f"SET TRANSACTION ISOLATION LEVEL {isolation_level}")
            try:
                yield conn
                await conn.commit()
            except Exception:
                await conn.rollback()
                raise

    def _safe_dsn(self) -> str:
        # Avoid logging credentials.
        dsn = self._dsn
        if "@" in dsn and "://" in dsn:
            scheme, rest = dsn.split("://", 1)
            return f"{scheme}://***@{rest.split('@', 1)[1]}"
        return dsn


async def run_serializable_tx(
    db: Database,
    fn: Callable[[Any], Awaitable[T]],
    *,
    max_attempts: int = 5,
    base_delay_seconds: float = 0.05,
) -> T:
    """Run `fn` in a SERIALIZABLE transaction, retrying on safe conflicts.

    The callback must be idempotent with respect to in-memory side effects; it
    should only mutate state via the provided transaction connection.
    """
    psycopg, _, _ = _import_psycopg()
    last_err: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            async with db.connection() as conn:
                await conn.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
                try:
                    result = await fn(conn)
                    await conn.commit()
                    return result
                except Exception:
                    await conn.rollback()
                    raise
        except psycopg.Error as e:
            sqlstate = getattr(e, "sqlstate", None)
            if sqlstate in RETRYABLE_SQLSTATES and attempt < max_attempts:
                delay = base_delay_seconds * (2 ** (attempt - 1))
                log.warning(
                    "db.tx.retry",
                    attempt=attempt,
                    max_attempts=max_attempts,
                    sqlstate=sqlstate,
                    delay_seconds=delay,
                )
                await asyncio.sleep(delay)
                last_err = e
                continue
            raise
    assert last_err is not None  # for type checkers
    raise last_err


# Module-level singleton for the app.
db = Database()
