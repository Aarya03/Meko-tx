from __future__ import annotations

import pytest

from meko_tx.meko.client import MockMekoClient
from meko_tx.meko.models import MekoSource
from meko_tx.models.domain import SourceType
from meko_tx.services.invalidation_service import _render_lesson_text


@pytest.mark.asyncio
async def test_mock_search_returns_seeded_sources():
    meko = MockMekoClient()
    meko.seed_source(
        "dp",
        MekoSource(
            source_type=SourceType.MEMORY,
            source_id="mem-1",
            title="Auth decision",
            snippet="Auth uses JWT v1",
        ),
    )
    res = await meko.context_search(datapack_id="dp", query="auth jwt token", top_k=5)
    assert len(res.sources) == 1
    assert res.sources[0].source_id == "mem-1"


@pytest.mark.asyncio
async def test_mock_publish_lesson_is_searchable():
    meko = MockMekoClient()
    await meko.publish_lesson(
        datapack_id="dp",
        content="Corrective lesson: do not use JWT. Use opaque OAuth tokens.",
        metadata={"kind": "corrective_lesson"},
        idempotency_key="outbox:1",
    )
    res = await meko.context_search(datapack_id="dp", query="auth jwt lesson correction", top_k=5)
    assert any("lesson" in (s.snippet.lower()) for s in res.sources)


def test_render_lesson_text_contains_required_fields():
    text = _render_lesson_text(
        entity_key="api:auth/token-format",
        version_id="v-123",
        rejected_premise="Auth uses JWT v1",
        reason="Security audit",
        correction="Use opaque OAuth tokens",
    )
    assert "api:auth/token-format" in text
    assert "v-123" in text
    assert "Auth uses JWT v1" in text
    assert "Security audit" in text
    assert "Use opaque OAuth tokens" in text
    assert "Do not depend" in text
