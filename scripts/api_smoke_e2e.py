"""API-level smoke (ASGI) for the spec demo flow.

Runs the 6-step scenario over real HTTP routes (FastAPI ASGITransport) against a
real DB. Meko is mocked. Proves the API surface enforces the same guarantees.

Usage:
  DATABASE_URL=postgresql://... MEKO_MODE=mock PYTHONPATH=src python scripts/api_smoke_e2e.py
"""
from __future__ import annotations

import asyncio
import os
from pathlib import Path
from uuid import uuid4

import httpx

from meko_tx.main import create_app
from meko_tx.db.engine import Database
from meko_tx.db.repositories import datapacks, entities, sources
from meko_tx.models.domain import SourceType


async def reset_db(db: Database) -> None:
    schema = Path("src/meko_tx/db/schema.sql").read_text(encoding="utf-8")
    async with db.connection() as conn:
        await conn.execute("DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;")
        await conn.execute(schema)
        await conn.commit()


async def seed(db: Database) -> dict:
    dp = "payments-platform-smoke"
    v1 = uuid4()
    async with db.connection() as conn:
        await datapacks.ensure_datapack(conn, dp)
        await datapacks.register_entity_key(conn, dp, "decision:auth/token-format")
        await entities.insert_version(conn, version_id=v1, datapack_id=dp, entity_key="decision:auth/token-format",
                                      content_summary="Auth tokens use JWT.", status="ACTIVE", created_epoch=0,
                                      supersedes_version_id=None, commit_id=None)
        await sources.upsert_source(conn, datapack_id=dp, source_type=SourceType.MEMORY.value, source_id="mem-jwt-v1",
                                    title="v1", uri="meko://memory/mem-jwt-v1")
        await sources.map_source_to_version(conn, datapack_id=dp, source_type=SourceType.MEMORY.value,
                                            source_id="mem-jwt-v1", version_id=v1)
        await conn.commit()
    return {"datapack_id": dp, "v1": str(v1)}


async def _register_read(datapack_id: str, tx_id: str, source_id: str) -> None:
    db2 = Database(os.environ["DATABASE_URL"])
    await db2.open()
    try:
        async with db2.connection() as conn:
            await conn.execute(
                "INSERT INTO run_reads (tx_id, datapack_id, source_type, source_id) VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (tx_id, datapack_id, "MEMORY", source_id),
            )
            await conn.commit()
    finally:
        await db2.close()


async def main() -> None:
    os.environ.setdefault("MEKO_MODE", "mock")
    db = Database(os.environ["DATABASE_URL"])
    await db.open()
    await reset_db(db)
    seeded = await seed(db)
    await db.close()

    dp = seeded["datapack_id"]
    v1 = seeded["v1"]

    app = create_app()
    transport = httpx.ASGITransport(app=app)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            # Run A
            r = await c.post("/v1/runs", json={"datapack_id": dp, "agent_id": "client-a", "idempotency_key": "run-a1"})
            assert r.status_code == 201, r.text
            tx_a = r.json()["tx_id"]
            r = await c.post(f"/v1/runs/{tx_a}/search", json={"query": "auth token format", "top_k": 5})
            assert r.status_code == 200, r.text

    # Mock search may not return mapped sources; register read for v1 (keeps smoke focused on commit/conflict API).
    await _register_read(dp, tx_a, "mem-jwt-v1")

    app = create_app()
    transport = httpx.ASGITransport(app=app)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            # Commit A (v1 -> v2)
            r = await c.post(f"/v1/runs/{tx_a}/commit", headers={"Idempotency-Key": "commit-a1"}, json={
                "idempotency_key": "commit-a1",
                "expected_versions": [{"entity_key": "decision:auth/token-format", "expected_version_id": v1}],
                "depended_versions": [{"version_id": v1}],
                "new_versions": [{"entity_key": "decision:auth/token-format", "content_summary": "JWT middleware"}],
                "artifacts": [{"external_ref": "services/api/auth.py@smoke", "content_hash": "sha256:smoke1", "derived_from_version_ids": [v1]}],
                "message": "JWT middleware",
            })
            assert r.status_code == 200, r.text
            body = r.json()
            assert body["status"] == "COMMITTED", body
            v2 = body["versions"][0]["version_id"]
            print("commit A:", body["status"])

            # Run B (will become stale)
            r = await c.post("/v1/runs", json={"datapack_id": dp, "agent_id": "client-a", "idempotency_key": "run-b1"})
            assert r.status_code == 201
            tx_b = r.json()["tx_id"]
            # Run C (will supersede)
            r = await c.post("/v1/runs", json={"datapack_id": dp, "agent_id": "client-b", "idempotency_key": "run-c1"})
            assert r.status_code == 201
            tx_c = r.json()["tx_id"]

    await _register_read(dp, tx_b, "mem-jwt-v1")
    await _register_read(dp, tx_c, "mem-jwt-v1")

    app = create_app()
    transport = httpx.ASGITransport(app=app)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            # Commit C supersedes v2 -> v3 (expected v2; no depended-version read required for this smoke)
            r = await c.post(f"/v1/runs/{tx_c}/commit", headers={"Idempotency-Key": "commit-c1"}, json={
                "idempotency_key": "commit-c1",
                "expected_versions": [{"entity_key": "decision:auth/token-format", "expected_version_id": v2}],
                "depended_versions": [],
                "new_versions": [{"entity_key": "decision:auth/token-format", "content_summary": "Opaque OAuth tokens"}],
                "artifacts": [{"external_ref": "services/api/oauth.py@smoke", "content_hash": "sha256:smoke2", "derived_from_version_ids": [v2]}],
                "message": "Switch to opaque OAuth tokens",
            })
            assert r.status_code == 200, r.text
            body = r.json()
            assert body["status"] == "COMMITTED", body
            print("commit C (supersedes):", body["status"])

            # Stale commit B -> 409
            r = await c.post(f"/v1/runs/{tx_b}/commit", headers={"Idempotency-Key": "commit-b1"}, json={
                "idempotency_key": "commit-b1",
                "expected_versions": [{"entity_key": "decision:auth/token-format", "expected_version_id": v1}],
                "depended_versions": [{"version_id": v1}],
                "new_versions": [{"entity_key": "decision:auth/token-format", "content_summary": "Refresh tokens on JWT"}],
                "artifacts": [{"external_ref": "services/api/refresh.py@smoke", "content_hash": "sha256:smoke3", "derived_from_version_ids": [v1]}],
                "message": "Refresh tokens",
            })
            assert r.status_code == 409, r.text
            body = r.json()
            assert body["status"] == "CONFLICTED", body
            print("stale commit B:", r.status_code, body["status"], "conflicts=", len(body.get("conflicts", [])))

            # Invalidate v1
            r = await c.post("/v1/invalidations", json={"datapack_id": dp, "version_id": v1, "actor": "reviewer", "reason": "JWT decision superseded/unsafe", "idempotency_key": "inv-smoke-1"})
            assert r.status_code == 201, r.text
            inv = r.json()
            print("invalidate v1: stale_artifacts=", len(inv.get("impacted_artifacts", [])), "tainted_runs=", len(inv.get("impacted_runs", [])))

            # Timeline
            r = await c.get(f"/v1/datapacks/{dp}/timeline")
            assert r.status_code == 200, r.text
            tl = r.json()
            print("timeline keys:", list(tl.keys()))
            event_types = sorted({e.get("event_type") for e in tl.get("entries", [])})
            print("timeline event_types:", event_types)
            assert "VERSION_INVALIDATED" in event_types, event_types
            assert "IMPACT_COMPUTED" in event_types, event_types

    print("RESULT: PASS")


if __name__ == "__main__":
    asyncio.run(main())
