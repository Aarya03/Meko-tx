"""Controllable mock Meko for eval scenarios.

The runner sets `next_sources` before each search step. publish calls are recorded
but not required by the scenarios.
"""

from __future__ import annotations

from typing import Any

from meko_tx.meko.models import MekoPublishedMemory, MekoSearchResult, MekoSource
from meko_tx.models.domain import SourceType


class EvalMockMeko:
    def __init__(self) -> None:
        self.next_sources: list[MekoSource] = []
        self.published: list[dict[str, Any]] = []
        self.search_calls: list[dict[str, Any]] = []
        self._counter = 0

    def set_next_sources(self, source_ids: list[str]) -> None:
        """Configure the sources that the next context_search will return."""
        self.next_sources = [
            MekoSource(
                source_type=SourceType.MEMORY,
                source_id=sid,
                title=f"Source {sid}",
                snippet=f"Content for {sid}",
                score=0.9,
                uri=f"meko://memory/{sid}",
                metadata={"mock": True},
            )
            for sid in source_ids
        ]

    async def context_search(self, *, datapack_id: str, query: str, top_k: int = 8) -> MekoSearchResult:
        self.search_calls.append({"datapack_id": datapack_id, "query": query, "top_k": top_k})
        sources = list(self.next_sources)[:top_k]
        return MekoSearchResult(query=query, sources=sources, raw={"mock": True, "count": len(sources)})

    async def publish_memory(
        self,
        *,
        datapack_id: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> MekoPublishedMemory:
        self._counter += 1
        source_id = f"mock-pub-{self._counter}"
        self.published.append(
            {
                "datapack_id": datapack_id,
                "content": content,
                "metadata": metadata or {},
                "idempotency_key": idempotency_key,
                "source_id": source_id,
            }
        )
        return MekoPublishedMemory(meko_source_id=source_id, source_type=SourceType.MEMORY, raw={"mock": True})

    async def publish_lesson(
        self,
        *,
        datapack_id: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
    ) -> MekoPublishedMemory:
        meta = dict(metadata or {})
        meta.setdefault("kind", "corrective_lesson")
        return await self.publish_memory(
            datapack_id=datapack_id, content=content, metadata=meta, idempotency_key=idempotency_key
        )

    async def close(self) -> None:
        return None
