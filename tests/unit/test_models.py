from __future__ import annotations

from uuid import uuid4

from meko_tx.models.domain import ConflictCode, RunStatus, SourceType, VersionStatus
from meko_tx.models.schemas import (
    CommitRequest,
    DependedVersion,
    ExpectedVersion,
    NewVersionWrite,
    SearchSourceResult,
    SourceVersionAnnotation,
)
from meko_tx.services.commit_service import _canonical_request_hash


def test_request_hash_is_stable_for_same_payload():
    req = CommitRequest(
        idempotency_key="k1",
        expected_versions=[ExpectedVersion(entity_key="api:auth/token-format", expected_version_id=None)],
        depended_versions=[],
        new_versions=[NewVersionWrite(entity_key="api:auth/token-format", content_summary="v1")],
        artifacts=[],
        message="hello",
    )
    h1 = _canonical_request_hash(req)
    h2 = _canonical_request_hash(req.model_copy(deep=True))
    assert h1 == h2
    assert len(h1) == 64


def test_request_hash_changes_when_payload_changes():
    base = dict(
        idempotency_key="k1",
        expected_versions=[ExpectedVersion(entity_key="api:auth/token-format", expected_version_id=None)],
        depended_versions=[],
        new_versions=[NewVersionWrite(entity_key="api:auth/token-format", content_summary="v1")],
        artifacts=[],
        message="hello",
    )
    a = CommitRequest(**base)
    b = CommitRequest(**{**base, "message": "different"})
    assert _canonical_request_hash(a) != _canonical_request_hash(b)


def test_source_annotation_marks_outdated():
    v = SourceVersionAnnotation(
        version_id=uuid4(),
        entity_key="api:auth/token-format",
        status=VersionStatus.SUPERSEDED,
        is_current=False,
        created_epoch=1,
        content_summary="old",
    )
    src = SearchSourceResult(
        source_type=SourceType.MEMORY,
        source_id="mem-1",
        snippet="old decision",
        mapped_entity_keys=["api:auth/token-format"],
        versions=[v],
        is_unmapped=False,
        is_outdated=True,
    )
    assert src.is_outdated is True
    assert src.versions[0].is_current is False


def test_domain_enums_match_spec():
    assert RunStatus.CONFLICTED.value == "CONFLICTED"
    assert RunStatus.TAINTED.value == "TAINTED"
    assert VersionStatus.QUARANTINED.value == "QUARANTINED"
    assert ConflictCode.DEPENDED_VERSION_NOT_READ.value == "DEPENDED_VERSION_NOT_READ"
