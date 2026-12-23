from __future__ import annotations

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
from meko_tx.services import commit_service, invalidation_service, run_service, search_service


@pytest.mark.asyncio
async def test_invalidation_marks_downstream_artifact_stale_and_run_tainted(db: Database):
    datapack = f"inv-{uuid4().hex[:8]}"
    key = "api:auth/token-format"
    v1 = uuid4()
    seed_source = f"seed:{datapack}:v1"

    async with db.connection() as conn:
        await datapacks.ensure_datapack(conn, datapack)
        await datapacks.register_entity_key(conn, datapack, key)
        await sources.upsert_source(
            conn, datapack_id=datapack, source_type=SourceType.MEMORY.value, source_id=seed_source, title="v1"
        )
        await entities.insert_version(
            conn,
            version_id=v1,
            datapack_id=datapack,
            entity_key=key,
            content_summary="Auth uses JWT v1",
            status=VersionStatus.ACTIVE.value,
            created_epoch=0,
            supersedes_version_id=None,
            commit_id=None,
        )
        await sources.map_source_to_version(
            conn, datapack_id=datapack, source_type=SourceType.MEMORY.value, source_id=seed_source, version_id=v1
        )
        await conn.commit()

    meko = MockMekoClient()
    meko.seed_source(
        datapack,
        MekoSource(source_type=SourceType.MEMORY, source_id=seed_source, title="v1", snippet="Auth uses JWT v1"),
    )

    # Run commits an artifact derived from v1.
    r1 = await run_service.start_run(db, datapack_id=datapack, agent_id="client-a", idempotency_key="r1")
    await search_service.search_context(db, meko, tx_id=r1.tx_id, query="auth jwt", top_k=5)
    c1 = await commit_service.commit(
        db,
        tx_id=r1.tx_id,
        request=CommitRequest(
            idempotency_key="c1",
            depended_versions=[DependedVersion(version_id=v1)],
            artifacts=[
                ArtifactDescriptor(
                    external_ref="services/payments-api/middleware/auth_jwt.py@c1",
                    content_hash="sha256:jwt",
                    derived_from_version_ids=[v1],
                )
            ],
            message="jwt middleware",
        ),
    )
    assert c1.status == "COMMITTED"

    inv = await invalidation_service.invalidate_version(
        db,
        datapack_id=datapack,
        version_id=v1,
        actor="reviewer",
        reason="JWT is unsafe here",
        idempotency_key="inv-1",
        correction="Use opaque OAuth tokens",
    )

    assert inv.status == "QUARANTINED"
    assert any(a.external_ref.endswith("auth_jwt.py@c1") for a in inv.impacted_artifacts)
    assert all(a.status.value == "STALE" or a.status == "STALE" for a in inv.impacted_artifacts)
    assert any(str(r.tx_id) == str(r1.tx_id) for r in inv.impacted_runs)

    # Confirm DB state.
    async with db.connection() as conn:
        cur = await conn.execute("SELECT status FROM entity_versions WHERE version_id = %s", (v1,))
        assert (await cur.fetchone())["status"] == "QUARANTINED"
        cur = await conn.execute("SELECT status FROM artifacts WHERE artifact_id = %s", (c1.artifacts[0].artifact_id,))
        assert (await cur.fetchone())["status"] == "STALE"
        cur = await conn.execute("SELECT status FROM agent_runs WHERE tx_id = %s", (r1.tx_id,))
        assert (await cur.fetchone())["status"] == "TAINTED"
