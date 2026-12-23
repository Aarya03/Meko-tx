"""Typed models for Meko interactions.

These are intentionally small and normalized. The live adapter maps Meko's
actual response shapes into these models (see client.py).
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field

from meko_tx.models.domain import SourceType


class MekoSource(BaseModel):
    source_type: SourceType
    source_id: str
    title: str | None = None
    snippet: str = ""
    score: float | None = None
    uri: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class MekoSearchResult(BaseModel):
    query: str
    sources: list[MekoSource] = Field(default_factory=list)
    raw: dict[str, Any] = Field(default_factory=dict)


class MekoPublishedMemory(BaseModel):
    meko_source_id: str
    source_type: SourceType = SourceType.MEMORY
    raw: dict[str, Any] = Field(default_factory=dict)
