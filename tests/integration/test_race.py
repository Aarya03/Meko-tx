"""Integration tests for Meko-Tx commit races and invariants.

Requires a running YugabyteDB/Postgres (DATABASE_URL). Skips automatically when
no DB is available (see tests/conftest.py).

Covers spec section 8:
- stale commit race repeated N times: all blocked, no partial writes
- commits on unrelated keys: no false conflicts
- same idempotency key retried: one commit, no duplicates
"""

from __future__ import annotations

import asyncio
from uuid import UUID, uuid4

import pytest

from meko_tx.db.engine import Database
from meko_tx.db.repositories import datapacks, entities, sources
from meko_tx.meko.client import MockMekoClient
from meko_tx.meko.models import MekoSource
from meko_tx.models.domain import SourceType, VersionStatus
from meko_tx.models.schemas import (
    ArtifactDescriptor,
    CommitRequest,
    DependedVersion,
    ExpectedVersion,
    NewVersionWrite,
)
from meko_tx.services import commit_service, run_service, search_service


async def _setup_datapack(db: Database, *, datapack_id: str, entity_keys: list[str]) -> dict[str, str]:
    """Create datapack, keys, and a seeded ACTIVE v1 per key. Returns {key: version_id}."""
    version_ids: dict[str, str] = {}
    async with db.connection() as conn:
        await datapacks.ensure_datapack(conn, datapack_id)
        for key in entity_keys:
            await datapacks.register_entity_key(conn, datapack_id, key)
            source_id = f"seed:{datapack_id}:{key}"
            version_id = uuid4()
            await sources.upsert_source(
                conn,
                datapack_id=datapack_id,
                source_type=SourceType.MEMORY.value,
                source_id=source_id,
                title=f"seed {key}",
            )
            await entities.insert_version(
                conn,
                version_id=version_id,
                datapack_id=datapack_id,
                entity_key=key,
                content_summary=f"seed value for {key}",
                status=VersionStatus.ACTIVE.value,
                created_epoch=0,
                supersedes_version_id=None,
                commit_id=None,
            )
            await sources.map_source_to_version(
                conn,
                datapack_id=datapack_id,
                source_type=SourceType.MEMORY.value,
                source_id=source_id,
                version_id=version_id,
            )
            version_ids[key] = str(version_id)
        await conn.commit()
    return version_ids


def _meko_for(datapack_id: str, entity_keys: list[str]) -> MockMekoClient:
    meko = MockMekoClient()
    for key in entity_keys:
        meko.seed_source(
            datapack_id,
            MekoSource(
                source_type=SourceType.MEMORY,
                source_id=f"seed:{datapack_id}:{key}",
                title=f"seed {key}",
                snippet=f"seed value for {key}",
                score=1.0,
            ),
        )
    return meko


@pytest.mark.asyncio
async def test_stale_commit_race_blocks_all_stale_writers(db: Database):
    datapack = f"race-{uuid4().hex[:8]}"
    key = "api:auth/token-format"
    versions = await _setup_datapack(db, datapack_id=datapack, entity_keys=[key])
    v1 = UUID(versions[key])
    meko = _meko_for(datapack, [key])

    # 50 readers all read v1.
    n = 50
    runs = []
    for i in range(n):
        r = await run_service.start_run(db, datapack_id=datapack, agent_id=f"agent-{i}", idempotency_key=f"run-{i}")
        await search_service.search_context(db, meko, tx_id=r.tx_id, query="auth token format", top_k=5)
        runs.append(r)

    # Winner advances to v2.
    winner = await run_service.start_run(db, datapack_id=datapack, agent_id="winner", idempotency_key="winner")
    await search_service.search_context(db, meko, tx_id=winner.tx_id, query="auth token format", top_k=5)
    win = await commit_service.commit(
        db,
        tx_id=winner.tx_id,
        request=CommitRequest(
            idempotency_key="winner-commit",
            expected_versions=[ExpectedVersion(entity_key=key, expected_version_id=v1)],
            depended_versions=[DependedVersion(version_id=v1)],
            new_versions=[NewVersionWrite(entity_key=key, content_summary="v2 opaque oauth")],
            message="winner",
        ),
    )
    assert win.status == "COMMITTED"

    async def stale_attempt(r):
        return await commit_service.commit(
            db,
            tx_id=r.tx_id,
            request=CommitRequest(
                idempotency_key=f"stale-{r.tx_id}",
                expected_versions=[ExpectedVersion(entity_key=key, expected_version_id=v1)],
                depended_versions=[DependedVersion(version_id=v1)],
                new_versions=[NewVersionWrite(entity_key=key, content_summary=f"stale from {r.tx_id}")],
                message="stale",
            ),
        )

    results = await asyncio.gather(*[stale_attempt(r) for r in runs])
    conflicted = [r for r in results if r.status == "CONFLICTED"]
    committed = [r for r in results if r.status == "COMMITTED"]

    async with db.connection() as conn:
        cur = await conn.execute(
            "SELECT version_id, status FROM entity_versions WHERE datapack_id = %s ORDER BY created_epoch",
            (datapack,),
        )
        rows = list(await cur.fetchall())
        cur2 = await conn.execute(
            "SELECT count(*) AS n FROM commits WHERE datapack_id = %s AND response->>'status' = 'COMMITTED'",
            (datapack,),
        )
        committed_rows = int((await cur2.fetchone())["n"])

    assert len(conflicted) == n
    assert len(committed) == 0
    assert len(rows) == 2  # seed + winner only
    assert committed_rows == 1


@pytest.mark.asyncio
async def test_unrelated_keys_do_not_conflict(db: Database):
    datapack = f"unrelated-{uuid4().hex[:8]}"
    key_a = "api:auth/token-format"
    key_b = "api:billing/currency"
    versions = await _setup_datapack(db, datapack_id=datapack, entity_keys=[key_a, key_b])
    v_a = UUID(versions[key_a])
    v_b = UUID(versions[key_b])
    meko = _meko_for(datapack, [key_a, key_b])

    run1 = await run_service.start_run(db, datapack_id=datapack, agent_id="a1", idempotency_key="r1")
    run2 = await run_service.start_run(db, datapack_id=datapack, agent_id="a2", idempotency_key="r2")
    await search_service.search_context(db, meko, tx_id=run1.tx_id, query="auth token", top_k=5)
    await search_service.search_context(db, meko, tx_id=run2.tx_id, query="billing currency", top_k=5)

    c1 = await commit_service.commit(
        db,
        tx_id=run1.tx_id,
        request=CommitRequest(
            idempotency_key="c1",
            expected_versions=[ExpectedVersion(entity_key=key_a, expected_version_id=v_a)],
            depended_versions=[DependedVersion(version_id=v_a)],
            new_versions=[NewVersionWrite(entity_key=key_a, content_summary="auth v2")],
        ),
    )
    c2 = await commit_service.commit(
        db,
        tx_id=run2.tx_id,
        request=CommitRequest(
            idempotency_key="c2",
            expected_versions=[ExpectedVersion(entity_key=key_b, expected_version_id=v_b)],
            depended_versions=[DependedVersion(version_id=v_b)],
            new_versions=[NewVersionWrite(entity_key=key_b, content_summary="billing v2")],
        ),
    )

    assert c1.status == "COMMITTED"
    assert c2.status == "COMMITTED"


@pytest.mark.asyncio
async def test_commit_idempotency_same_payload_returns_same_response(db: Database):
    datapack = f"idemp-{uuid4().hex[:8]}"
    key = "api:auth/token-format"
    versions = await _setup_datapack(db, datapack_id=datapack, entity_keys=[key])
    v1 = UUID(versions[key])
    meko = _meko_for(datapack, [key])

    r = await run_service.start_run(db, datapack_id=datapack, agent_id="a1", idempotency_key="run-1")
    await search_service.search_context(db, meko, tx_id=r.tx_id, query="auth", top_k=5)

    req = CommitRequest(
        idempotency_key="commit-1",
        expected_versions=[ExpectedVersion(entity_key=key, expected_version_id=v1)],
        depended_versions=[DependedVersion(version_id=v1)],
        new_versions=[NewVersionWrite(entity_key=key, content_summary="v2")],
        message="same",
    )
    first = await commit_service.commit(db, tx_id=r.tx_id, request=req)
    second = await commit_service.commit(db, tx_id=r.tx_id, request=req)

    assert first.status == "COMMITTED"
    assert second.status == "COMMITTED"
    assert first.commit_id == second.commit_id
    assert second.replayed is True

    async with db.connection() as conn:
        cur = await conn.execute(
            "SELECT count(*) AS n FROM entity_versions WHERE datapack_id = %s", (datapack,)
        )
        # seed + one new version only
        assert int((await cur.fetchone())["n"]) == 2
