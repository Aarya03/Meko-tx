"""Deterministic demo/race simulator for the Meko-Tx payments-platform scenario.

This script runs the v3 spec demo end-to-end against a real YugabyteDB/Postgres
(using DATABASE_URL) and a mock Meko client (no external credentials).

It demonstrates:
1. Client A run 1 reads v1 (JWT) and commits middleware artifact linked to v1.
2. Client A run 2 reads v1 and starts refresh-token handling.
3. Client B commits v2 (opaque OAuth tokens), superseding v1.
4. Client A run 2 tries to commit against v1 -> 409 CONFLICT (no partial write).
5. Reviewer invalidates v1 -> middleware artifact becomes STALE, runs TAINTED, lesson queued.
6. Fresh Client A run searches, retrieves corrective lesson, commits fixed middleware.

Usage:
    python scripts/simulate_race.py
    python scripts/simulate_race.py --race 50
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from uuid import UUID, uuid4, uuid5, NAMESPACE_URL

# Allow running without `pip install -e .`
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from meko_tx.config import settings
from meko_tx.db.engine import Database
from meko_tx.db.migrate import main as migrate_main
from meko_tx.db.repositories import datapacks, entities, sources
from meko_tx.logging import configure_logging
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
from meko_tx.services import commit_service, invalidation_service, report_service, run_service, search_service
from meko_tx.services.outbox_worker import process_once

DATAPACK_ID = "payments-platform"
ENTITY_KEY = "api:auth/token-format"
SEED_SOURCE_ID = "seed:decision:auth-token-format:v1"
SEED_VERSION_ID = uuid5(NAMESPACE_URL, "meko-tx:seed:payments-platform:auth-token-format:v1")


def j(obj) -> str:
    return json.dumps(obj, indent=2, default=str, ensure_ascii=False)


async def ensure_seed(db: Database) -> None:
    async with db.connection() as conn:
        await datapacks.ensure_datapack(conn, DATAPACK_ID)
        await datapacks.register_entity_key(
            conn,
            DATAPACK_ID,
            ENTITY_KEY,
            description="Authentication token format used by the payments-platform API.",
        )
        await sources.upsert_source(
            conn,
            datapack_id=DATAPACK_ID,
            source_type=SourceType.MEMORY.value,
            source_id=SEED_SOURCE_ID,
            title="Auth decision v1",
            uri="meko://memory/seed/auth-token-format/v1",
        )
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
                commit_id=None,
            )
            await sources.map_source_to_version(
                conn,
                datapack_id=DATAPACK_ID,
                source_type=SourceType.MEMORY.value,
                source_id=SEED_SOURCE_ID,
                version_id=SEED_VERSION_ID,
            )
        await conn.commit()


def make_meko() -> MockMekoClient:
    meko = MockMekoClient()
    meko.seed_source(
        DATAPACK_ID,
        MekoSource(
            source_type=SourceType.MEMORY,
            source_id=SEED_SOURCE_ID,
            title="Auth decision v1",
            snippet="Auth uses JWT (v1): services issue and validate JWT bearer tokens.",
            score=1.0,
            metadata={"entity_key": ENTITY_KEY, "seed": True},
        ),
    )
    return meko


async def run_demo(db: Database, meko: MockMekoClient) -> dict:
    print("\n=== Meko-Tx Demo: payments-platform stale-decision race ===\n")
    v1 = SEED_VERSION_ID

    # Step 1: Client A, run 1 reads v1 and commits JWT middleware (artifact linked to v1).
    print("Step 1: Client A (run 1) starts, reads v1, commits JWT middleware artifact")
    run_a1 = await run_service.start_run(
        db, datapack_id=DATAPACK_ID, agent_id="client-a", idempotency_key="demo:a:run1"
    )
    search_a1 = await search_service.search_context(
        db, meko, tx_id=run_a1.tx_id, query="auth token format payments middleware", top_k=5
    )
    commit_a1 = await commit_service.commit(
        db,
        tx_id=run_a1.tx_id,
        request=CommitRequest(
            idempotency_key="demo:a:run1:commit1",
            expected_versions=[],
            depended_versions=[DependedVersion(version_id=v1)],
            new_versions=[],
            artifacts=[
                ArtifactDescriptor(
                    external_ref="services/payments-api/middleware/auth_jwt.py@demo-a1",
                    content_hash="sha256:demo-a1-jwt-middleware",
                    derived_from_version_ids=[v1],
                )
            ],
            message="Implement JWT auth middleware based on v1 decision.",
        ),
    )
    print(f"  run: {run_a1.tx_id}")
    print(f"  search returned {len(search_a1.results)} source(s); outdated={search_a1.outdated_source_ids}")
    print(f"  commit status: {commit_a1.status}")
    assert commit_a1.status == "COMMITTED"
    a1_artifact_id = commit_a1.artifacts[0].artifact_id
    print(f"  artifact linked to v1: {commit_a1.artifacts[0].external_ref} ({a1_artifact_id})\n")

    # Step 2: Client A, run 2 reads v1 and starts refresh-token handling.
    print("Step 2: Client A (run 2) starts and reads current auth decision (will become stale)")
    run_a2 = await run_service.start_run(
        db, datapack_id=DATAPACK_ID, agent_id="client-a", idempotency_key="demo:a:run2"
    )
    search_a2 = await search_service.search_context(
        db, meko, tx_id=run_a2.tx_id, query="auth token format refresh token handler", top_k=5
    )
    print(f"  run: {run_a2.tx_id}")
    print(f"  search returned {len(search_a2.results)} source(s)")
    print(f"  run depends on version: {v1}\n")

    # Step 3: Client B changes decision to v2 (opaque OAuth tokens) and commits.
    print("Step 3: Client B changes decision to v2 (opaque OAuth tokens) and commits")
    run_b = await run_service.start_run(
        db, datapack_id=DATAPACK_ID, agent_id="client-b", idempotency_key="demo:b:run1"
    )
    await search_service.search_context(
        db, meko, tx_id=run_b.tx_id, query="auth token format security audit", top_k=5
    )
    commit_b = await commit_service.commit(
        db,
        tx_id=run_b.tx_id,
        request=CommitRequest(
            idempotency_key="demo:b:run1:commit1",
            expected_versions=[ExpectedVersion(entity_key=ENTITY_KEY, expected_version_id=v1)],
            depended_versions=[DependedVersion(version_id=v1)],
            new_versions=[
                NewVersionWrite(
                    entity_key=ENTITY_KEY,
                    content_summary="Auth uses opaque OAuth tokens (v2): services validate opaque tokens via introspection endpoint.",
                    source_type=SourceType.MEMORY,
                    source_id="decision:auth-token-format:v2",
                )
            ],
            artifacts=[
                ArtifactDescriptor(
                    external_ref="services/payments-api/auth/oauth_introspection.py@demo-b1",
                    content_hash="sha256:demo-b1-oauth-introspection",
                    derived_from_version_ids=[v1],
                )
            ],
            message="Security audit: replace JWT with opaque OAuth tokens.",
        ),
    )
    print(f"  run: {run_b.tx_id}")
    print(f"  commit status: {commit_b.status}")
    assert commit_b.status == "COMMITTED"
    v2_version_id = commit_b.versions[0].version_id
    print(f"  v2 version: {v2_version_id} (supersedes {commit_b.versions[0].supersedes_version_id})\n")

    # Make v2 discoverable in mock Meko (simulates published/known decision).
    meko.seed_source(
        DATAPACK_ID,
        MekoSource(
            source_type=SourceType.MEMORY,
            source_id="decision:auth-token-format:v2",
            title="Auth decision v2",
            snippet="Auth uses opaque OAuth tokens (v2): services validate opaque tokens via introspection endpoint.",
            score=1.0,
            metadata={"entity_key": ENTITY_KEY},
        ),
    )

    # Step 4: Client A run 2 tries to commit against stale v1 -> 409.
    print("Step 4: Client A (run 2) tries to commit against stale v1 -> EXPECTED 409")
    conflict = await commit_service.commit(
        db,
        tx_id=run_a2.tx_id,
        request=CommitRequest(
            idempotency_key="demo:a:run2:commit-stale",
            expected_versions=[ExpectedVersion(entity_key=ENTITY_KEY, expected_version_id=v1)],
            depended_versions=[DependedVersion(version_id=v1)],
            new_versions=[],
            artifacts=[
                ArtifactDescriptor(
                    external_ref="services/payments-api/middleware/refresh_jwt.py@demo-a2-stale",
                    content_hash="sha256:demo-a2-stale-refresh",
                    derived_from_version_ids=[v1],
                )
            ],
            message="Add JWT refresh-token handling (based on stale read).",
        ),
    )
    print(f"  commit status: {conflict.status}")
    assert conflict.status == "CONFLICTED"
    for c in conflict.conflicts:
        print(f"  conflict: {c.code} - {c.message}")
        print(f"    expected={c.expected_version_id} current={c.current_version_id}")
    print("  no versions/artifacts written.\n")

    # Step 5: Reviewer invalidates v1 with reason.
    print("Step 5: Reviewer invalidates v1 (JWT premise) with reason")
    invalidation = await invalidation_service.invalidate_version(
        db,
        datapack_id=DATAPACK_ID,
        version_id=v1,
        actor="reviewer:security",
        reason="JWT decision superseded by security audit; opaque OAuth tokens required (v2).",
        idempotency_key="demo:invalidate:v1-jwt",
        correction="Use opaque OAuth token introspection (v2). Do not validate JWT bearer tokens.",
    )
    print(f"  invalidation: {invalidation.invalidation_id}")
    print(f"  root version quarantined: {invalidation.version_id}")
    print(f"  impacted versions: {[str(v.version_id) for v in invalidation.impacted_versions]}")
    print(f"  impacted artifacts: {[a.external_ref for a in invalidation.impacted_artifacts]}")
    print(f"  impacted runs: {[(str(r.tx_id), r.status) for r in invalidation.impacted_runs]}")
    print(f"  corrective lesson outbox event: {invalidation.corrective_outbox_event_id}\n")

    # Publish queued outbox events to mock Meko.
    print("Publishing queued outbox events to Meko (mock)...")
    published = await process_once(db, meko)
    print(f"  published {published} event(s)")
    print(f"  mock Meko now has {len(meko.published_items())} published item(s)\n")

    # Step 6: Fresh Client A session searches, retrieves lesson, commits fix.
    print("Step 6: Fresh Client A session searches, retrieves lesson, commits fix")
    run_a3 = await run_service.start_run(
        db, datapack_id=DATAPACK_ID, agent_id="client-a-fresh", idempotency_key="demo:a:run3-fresh"
    )
    search_a3 = await search_service.search_context(
        db, meko, tx_id=run_a3.tx_id, query="auth token format corrective lesson oauth opaque", top_k=8
    )
    print(f"  run: {run_a3.tx_id}")
    lesson_seen = False
    for r in search_a3.results:
        marker = ""
        text = (r.snippet or "").lower() + " " + str(r.title or "").lower()
        if "lesson" in text or "correction" in text or "do not" in text:
            marker = " [LESSON/CORRECTION]"
            lesson_seen = True
        print(f"  - {r.source_type}:{r.source_id} keys={r.mapped_entity_keys} outdated={r.is_outdated}{marker}")
    print(f"  lesson/correction retrieved: {lesson_seen}")

    # Fresh agent commits fix depending on v2 (current active).
    fix = await commit_service.commit(
        db,
        tx_id=run_a3.tx_id,
        request=CommitRequest(
            idempotency_key="demo:a:run3:commit-fix",
            expected_versions=[],
            depended_versions=[DependedVersion(version_id=v2_version_id)],
            new_versions=[],
            artifacts=[
                ArtifactDescriptor(
                    external_ref="services/payments-api/middleware/auth_oauth.py@demo-a3-fix",
                    content_hash="sha256:demo-a3-oauth-middleware-fix",
                    derived_from_version_ids=[v2_version_id],
                )
            ],
            message="Fix middleware to use opaque OAuth token introspection per corrective lesson.",
        ),
    )
    print(f"\n  fix commit status: {fix.status}")
    assert fix.status == "COMMITTED"
    print(f"  fixed artifact: {fix.artifacts[0].external_ref}")

    report = await report_service.get_report(db, datapack_id=DATAPACK_ID)
    print("\n=== Report counters ===")
    print(j(report.counters))

    return {
        "conflict_status": conflict.status,
        "conflict_codes": [c.code.value for c in conflict.conflicts],
        "invalidation_impacted_artifacts": len(invalidation.impacted_artifacts),
        "invalidation_impacted_runs": len(invalidation.impacted_runs),
        "lesson_seen_in_search": lesson_seen,
        "fix_status": fix.status,
        "counters": report.counters,
    }


async def run_race(db: Database, *, iterations: int = 50) -> dict:
    """Race test: many stale commits against a moving version must all be blocked."""
    print(f"\n=== Race test: {iterations} stale commit attempts ===")
    datapack = f"race-{uuid4().hex[:8]}"
    entity_key = "api:auth/token-format"
    meko = MockMekoClient()
    seed_source = "seed:race:v1"
    seed_version = uuid4()

    async with db.connection() as conn:
        await datapacks.ensure_datapack(conn, datapack)
        await datapacks.register_entity_key(conn, datapack, entity_key)
        await sources.upsert_source(
            conn, datapack_id=datapack, source_type=SourceType.MEMORY.value, source_id=seed_source,
            title="v1", uri="meko://seed/race/v1",
        )
        await entities.insert_version(
            conn,
            version_id=seed_version,
            datapack_id=datapack,
            entity_key=entity_key,
            content_summary="Auth uses JWT v1",
            status=VersionStatus.ACTIVE.value,
            created_epoch=0,
            supersedes_version_id=None,
            commit_id=None,
        )
        await sources.map_source_to_version(
            conn, datapack_id=datapack, source_type=SourceType.MEMORY.value,
            source_id=seed_source, version_id=seed_version,
        )
        await conn.commit()

    meko.seed_source(
        datapack,
        MekoSource(source_type=SourceType.MEMORY, source_id=seed_source, title="v1",
                   snippet="Auth uses JWT v1", score=1.0),
    )

    # Start N runs that all read v1.
    runs = []
    for i in range(iterations):
        r = await run_service.start_run(
            db, datapack_id=datapack, agent_id=f"agent-{i}", idempotency_key=f"race:run:{i}"
        )
        await search_service.search_context(db, meko, tx_id=r.tx_id, query="auth token format", top_k=5)
        runs.append(r)

    # Commit v2 from a different agent (moves the active version).
    winner = await run_service.start_run(
        db, datapack_id=datapack, agent_id="winner", idempotency_key="race:winner"
    )
    await search_service.search_context(db, meko, tx_id=winner.tx_id, query="auth token format", top_k=5)
    winner_commit = await commit_service.commit(
        db,
        tx_id=winner.tx_id,
        request=CommitRequest(
            idempotency_key="race:winner:commit",
            expected_versions=[ExpectedVersion(entity_key=entity_key, expected_version_id=seed_version)],
            depended_versions=[DependedVersion(version_id=seed_version)],
            new_versions=[NewVersionWrite(entity_key=entity_key, content_summary="Auth uses opaque OAuth tokens v2")],
            message="Winner commits v2",
        ),
    )
    assert winner_commit.status == "COMMITTED"

    # All stale runs try to commit concurrently.
    async def attempt(r):
        return await commit_service.commit(
            db,
            tx_id=r.tx_id,
            request=CommitRequest(
                idempotency_key=f"race:stale:{r.tx_id}",
                expected_versions=[ExpectedVersion(entity_key=entity_key, expected_version_id=seed_version)],
                depended_versions=[DependedVersion(version_id=seed_version)],
                new_versions=[NewVersionWrite(entity_key=entity_key, content_summary=f"stale write from {r.tx_id}")],
                message="stale",
            ),
        )

    results = await asyncio.gather(*[attempt(r) for r in runs])

    conflicted = [r for r in results if getattr(r, "status", None) == "CONFLICTED"]
    committed = [r for r in results if getattr(r, "status", None) == "COMMITTED"]

    async with db.connection() as conn:
        cur = await conn.execute(
            "SELECT version_id, status, content_summary FROM entity_versions WHERE datapack_id = %s ORDER BY created_epoch",
            (datapack,),
        )
        versions = list(await cur.fetchall())
        cur2 = await conn.execute(
            "SELECT count(*) AS n FROM commits WHERE datapack_id = %s AND response->>'status' = 'COMMITTED'",
            (datapack,),
        )
        committed_count = int((await cur2.fetchone())["n"])

    print(f"  stale attempts: {iterations}")
    print(f"  conflicted:     {len(conflicted)}")
    print(f"  committed:      {len(committed)} (should be 0)")
    print(f"  total versions in DB: {len(versions)} (should be 2: seed + winner)")
    print(f"  committed commit rows: {committed_count} (should be 1: winner only)")
    ok = len(conflicted) == iterations and len(committed) == 0 and len(versions) == 2 and committed_count == 1
    print(f"  RESULT: {'PASS' if ok else 'FAIL'}")
    return {
        "iterations": iterations,
        "conflicted": len(conflicted),
        "committed": len(committed),
        "versions_in_db": len(versions),
        "committed_rows": committed_count,
        "ok": ok,
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--race", type=int, default=0, help="Run race test with N stale writers (default 0 = demo only)")
    parser.add_argument("--demo", action="store_true", help="Run the narrative demo")
    args = parser.parse_args()

    configure_logging()
    await migrate_main()

    db = Database(settings.DATABASE_URL)
    await db.open()
    meko = make_meko()
    try:
        await ensure_seed(db)
        if args.demo or args.race == 0:
            result = await run_demo(db, meko)
            print("\nDemo result summary:")
            print(j(result))

        if args.race > 0:
            race_result = await run_race(db, iterations=args.race)
            if not race_result["ok"]:
                raise SystemExit(1)
    finally:
        await meko.close()
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
