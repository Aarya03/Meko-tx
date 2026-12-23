"""Pydantic API schemas (request/response)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from meko_tx.models.domain import (
    ArtifactStatus,
    AuditEventType,
    ConflictCode,
    OutboxStatus,
    RunStatus,
    SourceType,
    VersionStatus,
)


class APIModel(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


# --- Health ---


class HealthResponse(APIModel):
    status: Literal["ok"] = "ok"
    service: str = "meko-tx"
    version: str
    meko_mode: str


# --- Runs (FR-1) ---


class StartRunRequest(APIModel):
    datapack_id: str = Field(min_length=1, max_length=200)
    agent_id: str = Field(min_length=1, max_length=200)
    idempotency_key: str = Field(min_length=1, max_length=200)


class RunResponse(APIModel):
    tx_id: UUID
    datapack_id: str
    agent_id: str
    base_epoch: int
    status: RunStatus
    idempotency_key: str
    created_at: datetime
    replayed: bool = False


# --- Search (FR-2) ---


class SearchRequest(APIModel):
    query: str = Field(min_length=1, max_length=4000)
    top_k: int = Field(default=8, ge=1, le=50)
    include_outdated: bool = True
    # Optional: agent may declare keys it cares about (for observability only).
    entity_keys: list[str] = Field(default_factory=list)


class SourceVersionAnnotation(APIModel):
    version_id: UUID
    entity_key: str
    status: VersionStatus
    is_current: bool
    created_epoch: int
    content_summary: str


class SearchSourceResult(APIModel):
    source_type: SourceType
    source_id: str
    title: str | None = None
    snippet: str
    score: float | None = None
    mapped_entity_keys: list[str] = Field(default_factory=list)
    versions: list[SourceVersionAnnotation] = Field(default_factory=list)
    is_unmapped: bool = False
    is_outdated: bool = False
    meko_metadata: dict[str, Any] = Field(default_factory=dict)


class SearchResponse(APIModel):
    tx_id: UUID
    datapack_id: str
    query: str
    base_epoch: int
    results: list[SearchSourceResult]
    unmapped_source_ids: list[str] = Field(default_factory=list)
    outdated_source_ids: list[str] = Field(default_factory=list)


# --- Commits (FR-3) ---


class ExpectedVersion(APIModel):
    entity_key: str = Field(min_length=1, max_length=500)
    # None means "this is a new key / no currently-expected version".
    expected_version_id: UUID | None = None


class NewVersionWrite(APIModel):
    entity_key: str = Field(min_length=1, max_length=500)
    content_summary: str = Field(min_length=1, max_length=4000)
    # Explicit source mapping for the version being published (Meko source may be
    # filled later by the outbox worker; this records the semantic mapping now).
    source_type: SourceType | None = None
    source_id: str | None = None


class DependedVersion(APIModel):
    version_id: UUID


class ArtifactDescriptor(APIModel):
    external_ref: str = Field(min_length=1, max_length=1000, description="e.g. file path + git commit")
    content_hash: str = Field(min_length=1, max_length=256)
    # Optional: which versions this artifact was derived from (for lineage).
    derived_from_version_ids: list[UUID] = Field(default_factory=list)
    # Optional: other artifacts this artifact was derived from.
    derived_from_artifact_ids: list[UUID] = Field(default_factory=list)


class CommitRequest(APIModel):
    idempotency_key: str = Field(min_length=1, max_length=200)
    expected_versions: list[ExpectedVersion] = Field(default_factory=list)
    depended_versions: list[DependedVersion] = Field(default_factory=list)
    new_versions: list[NewVersionWrite] = Field(default_factory=list)
    artifacts: list[ArtifactDescriptor] = Field(default_factory=list)
    # Human/agent note for audit.
    message: str | None = Field(default=None, max_length=2000)


class CommittedVersion(APIModel):
    version_id: UUID
    entity_key: str
    status: VersionStatus
    created_epoch: int
    supersedes_version_id: UUID | None = None


class CommittedArtifact(APIModel):
    artifact_id: UUID
    external_ref: str
    content_hash: str
    status: ArtifactStatus


class CommitResponse(APIModel):
    commit_id: UUID
    tx_id: UUID
    datapack_id: str
    status: Literal["COMMITTED"]
    new_epoch: int
    versions: list[CommittedVersion]
    artifacts: list[CommittedArtifact]
    outbox_event_id: UUID | None = None
    replayed: bool = False


class ConflictDetail(APIModel):
    code: ConflictCode
    entity_key: str | None = None
    expected_version_id: UUID | None = None
    current_version_id: UUID | None = None
    current_status: VersionStatus | None = None
    message: str


class CommitConflictResponse(APIModel):
    status: Literal["CONFLICTED"]
    tx_id: UUID
    datapack_id: str
    commit_id: UUID
    conflicts: list[ConflictDetail]
    replayed: bool = False


# --- Invalidation (FR-5) ---


class InvalidateRequest(APIModel):
    datapack_id: str = Field(min_length=1, max_length=200)
    version_id: UUID
    actor: str = Field(min_length=1, max_length=200)
    reason: str = Field(min_length=1, max_length=4000)
    idempotency_key: str = Field(min_length=1, max_length=200)
    correction: str | None = Field(
        default=None,
        max_length=4000,
        description="Optional corrective guidance to include in the published lesson.",
    )


class ImpactedArtifact(APIModel):
    artifact_id: UUID
    external_ref: str
    content_hash: str
    status: ArtifactStatus
    commit_id: UUID


class ImpactedRun(APIModel):
    tx_id: UUID
    agent_id: str
    status: RunStatus


class ImpactedVersion(APIModel):
    version_id: UUID
    entity_key: str
    status: VersionStatus
    created_epoch: int


class InvalidationResponse(APIModel):
    invalidation_id: UUID
    datapack_id: str
    version_id: UUID
    status: Literal["QUARANTINED"]
    reason: str
    impacted_versions: list[ImpactedVersion]
    impacted_artifacts: list[ImpactedArtifact]
    impacted_runs: list[ImpactedRun]
    corrective_outbox_event_id: UUID | None = None
    replayed: bool = False


# --- Reports (FR-6) ---


class AuditEvent(APIModel):
    event_id: UUID
    datapack_id: str
    tx_id: UUID | None = None
    actor: str
    event_type: AuditEventType
    details: dict[str, Any]
    created_at: datetime


class OutboxEventView(APIModel):
    event_id: UUID
    commit_id: UUID | None = None
    invalidation_id: UUID | None = None
    status: OutboxStatus
    attempt_count: int
    meko_source_id: str | None = None
    last_error: str | None = None


class DatapackReport(APIModel):
    datapack_id: str
    current_epoch: int
    runs: list[RunResponse]
    active_versions: list[CommittedVersion]
    recent_events: list[AuditEvent]
    outbox: list[OutboxEventView]
    counters: dict[str, int]


class TimelineEntry(APIModel):
    event_id: UUID
    created_at: datetime
    event_type: AuditEventType
    actor: str
    tx_id: UUID | None = None
    summary: str
    details: dict[str, Any]


class TimelineResponse(APIModel):
    datapack_id: str
    entries: list[TimelineEntry]


# --- Mapping admin (supports FR-4 mapping workflow) ---


class RegisterEntityKeyRequest(APIModel):
    entity_key: str = Field(min_length=1, max_length=500)
    description: str | None = Field(default=None, max_length=1000)


class MapSourceRequest(APIModel):
    source_type: SourceType
    source_id: str = Field(min_length=1, max_length=500)
    version_id: UUID


class SourceMappingResponse(APIModel):
    datapack_id: str
    source_type: SourceType
    source_id: str
    version_ids: list[UUID]
