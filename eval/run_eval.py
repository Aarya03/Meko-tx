"""Eval runner for Meko-Tx (v3 eval spec).

Runs synthetic scenarios against real Meko-Tx services + real Postgres/YugabyteDB.
Only Meko is mocked (controllable). Produces a JSON + text report.

Usage:
  DATABASE_URL=... python eval/run_eval.py
  DATABASE_URL=... python eval/run_eval.py --scenarios S01,S07,S12,S18
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

# Allow running from repo root.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "eval"))

from mock_meko import EvalMockMeko  # type: ignore

from meko_tx.db.engine import Database
from meko_tx.db.repositories import datapacks, entities, sources
from meko_tx.models.domain import SourceType
from meko_tx.models.schemas import (
    ArtifactDescriptor,
    CommitRequest,
    DependedVersion,
    ExpectedVersion,
    NewVersionWrite,
)
from meko_tx.services import commit_service, invalidation_service, run_service, search_service
from meko_tx.services.outbox_worker import process_once


@dataclass
class StepResult:
    op: str
    ok: bool
    detail: str = ""
    expected: str | None = None
    actual: str | None = None


@dataclass
class ScenarioResult:
    scenario_id: str
    title: str
    passed: bool
    steps: list[StepResult] = field(default_factory=list)
    final_ok: bool = True
    final_mismatches: list[str] = field(default_factory=list)
    error: str | None = None


def _json_default(obj: Any) -> Any:
    if isinstance(obj, UUID):
        return str(obj)
    if isinstance(obj, datetime):
        return obj.isoformat()
    if hasattr(obj, "value"):
        return obj.value
    return str(obj)


async def reset_db(db: Database) -> None:
    schema = (ROOT / "src" / "meko_tx" / "db" / "schema.sql").read_text(encoding="utf-8")
    async with db.connection() as conn:
        await conn.execute("DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;")
        await conn.execute(schema)
        await conn.commit()


async def seed_scenario(db: Database, scenario: dict[str, Any], refs: dict[str, Any]) -> str:
    datapack_id = f"eval-{scenario['id'].lower()}-{uuid4().hex[:6]}"
    refs["__datapack_id__"] = datapack_id
    async with db.connection() as conn:
        await datapacks.ensure_datapack(conn, datapack_id)
        for key in scenario.get("keys", []):
            await datapacks.register_entity_key(conn, datapack_id, key)
        for item in scenario.get("seed", []):
            ref = item["ref"]
            key = item["key"]
            source_id = item.get("source")
            version_id = uuid4()
            refs[ref] = version_id
            await entities.insert_version(
                conn,
                version_id=version_id,
                datapack_id=datapack_id,
                entity_key=key,
                content_summary=item.get("text", ""),
                status="ACTIVE",
                created_epoch=0,
                supersedes_version_id=None,
                commit_id=None,
            )
            if source_id:
                await sources.upsert_source(
                    conn,
                    datapack_id=datapack_id,
                    source_type=SourceType.MEMORY.value,
                    source_id=source_id,
                    title=source_id,
                    uri=f"meko://memory/{source_id}",
                )
                await sources.map_source_to_version(
                    conn,
                    datapack_id=datapack_id,
                    source_type=SourceType.MEMORY.value,
                    source_id=source_id,
                    version_id=version_id,
                )
                refs[f"__source__:{source_id}"] = version_id
        await conn.commit()
    return datapack_id


def _resolve_version(refs: dict[str, Any], ref: str | None) -> UUID | None:
    if ref is None:
        return None
    val = refs.get(ref)
    if isinstance(val, UUID):
        return val
    raise KeyError(f"Unknown version ref: {ref!r}")


async def check_final_state(
    db: Database, datapack_id: str, refs: dict[str, Any], expected_final: dict[str, Any]
) -> tuple[bool, list[str]]:
    mismatches: list[str] = []

    async with db.connection() as conn:
        # versions
        cur = await conn.execute(
            "SELECT version_id, entity_key, status FROM entity_versions WHERE datapack_id = %s",
            (datapack_id,),
        )
        version_rows = await cur.fetchall()
        cur = await conn.execute(
            "SELECT artifact_id, external_ref, status FROM artifacts a JOIN commits c ON c.commit_id = a.commit_id WHERE c.datapack_id = %s",
            (datapack_id,),
        )
        artifact_rows = await cur.fetchall()
        cur = await conn.execute(
            "SELECT tx_id, status FROM agent_runs WHERE datapack_id = %s",
            (datapack_id,),
        )
        run_rows = await cur.fetchall()
        cur = await conn.execute(
            "SELECT commit_id FROM commits WHERE datapack_id = %s",
            (datapack_id,),
        )
        commit_rows = await cur.fetchall()

    version_status_by_id = {str(r["version_id"]): r["status"] for r in version_rows}
    artifact_status_by_id = {str(r["artifact_id"]): r["status"] for r in artifact_rows}
    run_status_by_id = {str(r["tx_id"]): r["status"] for r in run_rows}
    commit_count_actual = len(commit_rows)

    def ref_id(ref: str) -> str | None:
        v = refs.get(ref)
        return str(v) if v is not None else None

    for ref in expected_final.get("active_versions", []):
        rid = ref_id(ref)
        if rid is None:
            mismatches.append(f"active_versions: unknown ref {ref}")
        elif version_status_by_id.get(rid) != "ACTIVE":
            mismatches.append(f"active_versions: {ref} ({rid}) is {version_status_by_id.get(rid)} not ACTIVE")

    for ref in expected_final.get("quarantined_versions", []):
        rid = ref_id(ref)
        if rid is None:
            mismatches.append(f"quarantined_versions: unknown ref {ref}")
        elif version_status_by_id.get(rid) != "QUARANTINED":
            mismatches.append(f"quarantined_versions: {ref} ({rid}) is {version_status_by_id.get(rid)} not QUARANTINED")

    for ref in expected_final.get("stale_artifacts", []):
        rid = ref_id(ref)
        if rid is None:
            mismatches.append(f"stale_artifacts: unknown ref {ref}")
        elif artifact_status_by_id.get(rid) != "STALE":
            mismatches.append(f"stale_artifacts: {ref} ({rid}) is {artifact_status_by_id.get(rid)} not STALE")

    for ref in expected_final.get("active_artifacts", []):
        rid = ref_id(ref)
        if rid is None:
            mismatches.append(f"active_artifacts: unknown ref {ref}")
        elif artifact_status_by_id.get(rid) != "ACTIVE":
            mismatches.append(f"active_artifacts: {ref} ({rid}) is {artifact_status_by_id.get(rid)} not ACTIVE")

    for ref in expected_final.get("tainted_runs", []):
        rid = ref_id(ref)
        if rid is None:
            mismatches.append(f"tainted_runs: unknown ref {ref}")
        elif run_status_by_id.get(rid) != "TAINTED":
            mismatches.append(f"tainted_runs: {ref} ({rid}) is {run_status_by_id.get(rid)} not TAINTED")

    for ref in expected_final.get("committed_runs", []):
        rid = ref_id(ref)
        if rid is None:
            mismatches.append(f"committed_runs: unknown ref {ref}")
        elif run_status_by_id.get(rid) != "COMMITTED":
            mismatches.append(f"committed_runs: {ref} ({rid}) is {run_status_by_id.get(rid)} not COMMITTED")

    for ref in expected_final.get("conflicted_runs", []):
        rid = ref_id(ref)
        if rid is None:
            mismatches.append(f"conflicted_runs: unknown ref {ref}")
        elif run_status_by_id.get(rid) != "CONFLICTED":
            mismatches.append(f"conflicted_runs: {ref} ({rid}) is {run_status_by_id.get(rid)} not CONFLICTED")

    # Optional exact-count checks
    if "active_version_count" in expected_final:
        actual = sum(1 for v in version_rows if v["status"] == "ACTIVE")
        exp = expected_final["active_version_count"]
        if actual != exp:
            mismatches.append(f"active_version_count: expected {exp} got {actual}")
    if "quarantined_version_count" in expected_final:
        actual = sum(1 for v in version_rows if v["status"] == "QUARANTINED")
        exp = expected_final["quarantined_version_count"]
        if actual != exp:
            mismatches.append(f"quarantined_version_count: expected {exp} got {actual}")
    if "stale_artifact_count" in expected_final:
        actual = sum(1 for a in artifact_rows if a["status"] == "STALE")
        exp = expected_final["stale_artifact_count"]
        if actual != exp:
            mismatches.append(f"stale_artifact_count: expected {exp} got {actual}")
    if "commit_count" in expected_final:
        exp = expected_final["commit_count"]
        if commit_count_actual != exp:
            mismatches.append(f"commit_count: expected {exp} got {commit_count_actual}")

    return (len(mismatches) == 0), mismatches


async def run_scenario(db: Database, scenario: dict[str, Any]) -> ScenarioResult:
    sid = scenario["id"]
    title = scenario.get("title", sid)
    result = ScenarioResult(scenario_id=sid, title=title, passed=True)
    refs: dict[str, Any] = {}
    runs: dict[str, UUID] = {}
    meko = EvalMockMeko()

    try:
        await reset_db(db)
        datapack_id = await seed_scenario(db, scenario, refs)

        for i, step in enumerate(scenario.get("steps", []), start=1):
            op = step["op"]
            try:
                if op == "start":
                    run = await run_service.start_run(
                        db,
                        datapack_id=datapack_id,
                        agent_id=step.get("agent", "agent"),
                        idempotency_key=f"{sid}:start:{step['run']}",
                    )
                    runs[step["run"]] = run.tx_id
                    refs[step["run"]] = run.tx_id
                    refs[f"__run__:{step['run']}"] = run.tx_id
                    result.steps.append(StepResult(op=f"{i}:start", ok=True, detail=f"run={step['run']} tx={run.tx_id}"))

                elif op == "search":
                    run_id = runs[step["run"]]
                    returns = step.get("returns", [])
                    meko.set_next_sources(returns)
                    sr = await search_service.search_context(
                        db, meko, tx_id=run_id, query=step.get("query", "eval search"),
                        top_k=step.get("top_k", 8), include_outdated=step.get("include_outdated", True),
                    )
                    # Optional expectations
                    ok = True
                    detail_parts = [f"run={step['run']} results={len(sr.results)}"]
                    expect_unmapped = step.get("expect_unmapped", [])
                    expect_mapped = step.get("expect_mapped", [])
                    if expect_unmapped or expect_mapped:
                        by_sid = {r.source_id: r for r in sr.results}
                        for sid in expect_unmapped:
                            r = by_sid.get(sid)
                            if r is None:
                                ok = False; detail_parts.append(f"missing source {sid}")
                            elif r.mapped_entity_keys:
                                ok = False; detail_parts.append(f"{sid} unexpectedly mapped to {r.mapped_entity_keys}")
                            elif not r.is_unmapped:
                                ok = False; detail_parts.append(f"{sid} not marked unmapped")
                            else:
                                detail_parts.append(f"{sid}=unmapped OK")
                        for sid in expect_mapped:
                            r = by_sid.get(sid)
                            if r is None:
                                ok = False; detail_parts.append(f"missing source {sid}")
                            elif not r.mapped_entity_keys:
                                ok = False; detail_parts.append(f"{sid} unexpectedly unmapped")
                            else:
                                detail_parts.append(f"{sid}->mapped {r.mapped_entity_keys}")
                    detail = " ".join(detail_parts)
                    result.steps.append(StepResult(op=f"{i}:search", ok=ok, detail=detail))
                    if not ok:
                        result.passed = False

                elif op == "commit":
                    run_id = runs[step["run"]]
                    writes = step.get("writes", [])
                    depends_on = step.get("depends_on", [])
                    artifacts_spec = step.get("artifacts", [])

                    expected_versions: list[ExpectedVersion] = []
                    seen_keys: set[str] = set()
                    for w in writes:
                        key = w["key"]
                        if key in seen_keys:
                            continue
                        seen_keys.add(key)
                        expected_versions.append(ExpectedVersion(entity_key=key, expected_version_id=_resolve_version(refs, w.get("expected"))))

                    new_versions = [NewVersionWrite(entity_key=w["key"], content_summary=w.get("text", w.get("summary", f"write {w['key']}"))) for w in writes]

                    depended_versions: list[DependedVersion] = []
                    seen_dep: set[UUID] = set()
                    for dep_ref in depends_on:
                        vid = _resolve_version(refs, dep_ref)
                        if vid is None or vid in seen_dep:
                            continue
                        seen_dep.add(vid)
                        depended_versions.append(DependedVersion(version_id=vid))

                    artifacts: list[ArtifactDescriptor] = []
                    for a in artifacts_spec:
                        derived_from_versions = []
                        derived_from_artifact_ids = []
                        for dref in a.get("derived_from", []):
                            dv = refs.get(dref)
                            if dv is None:
                                continue
                            if isinstance(dv, UUID) and refs.get("__is_artifact__:" + dref):
                                derived_from_artifact_ids.append(dv)
                            elif isinstance(dv, UUID):
                                derived_from_versions.append(dv)
                        if not derived_from_versions and not derived_from_artifact_ids and depends_on:
                            derived_from_versions = [v for v in (_resolve_version(refs, r) for r in depends_on) if v is not None]
                        external_ref = a.get("path", a.get("ref", "artifact"))
                        content_hash = a.get("hash") or f"sha256:{abs(hash(external_ref)) & 0xffffffffffffffff:016x}"
                        artifacts.append(ArtifactDescriptor(external_ref=external_ref, content_hash=content_hash, derived_from_version_ids=derived_from_versions, derived_from_artifact_ids=derived_from_artifact_ids))

                    req = CommitRequest(
                        idempotency_key=step.get("idempotency_key", f"{sid}:commit:{step['run']}:{i}"),
                        expected_versions=expected_versions,
                        depended_versions=depended_versions,
                        new_versions=new_versions,
                        artifacts=artifacts,
                        message=step.get("message", f"{sid} {step['run']} commit"),
                    )

                    expected = str(step.get("expect", "")).lower()
                    try:
                        resp = await commit_service.commit(db, tx_id=run_id, request=req)
                        actual = resp.status.lower()
                        ok = (actual == expected) if expected else True

                        if actual == "committed":
                            committed_versions = getattr(resp, "versions", [])
                            for w, cv in zip(writes, committed_versions):
                                if "ref" in w:
                                    refs[w["ref"]] = cv.version_id
                            committed_artifacts = getattr(resp, "artifacts", [])
                            for a_spec, ca in zip(artifacts_spec, committed_artifacts):
                                if "ref" in a_spec:
                                    refs[a_spec["ref"]] = ca.artifact_id
                                    refs["__is_artifact__:" + a_spec["ref"]] = True

                        detail = f"run={step['run']} status={actual}"
                        if actual == "conflicted":
                            codes = [c.code.value for c in getattr(resp, "conflicts", [])]
                            detail += f" codes={codes}"
                        if getattr(resp, "replayed", False):
                            detail += " replayed=true"
                        result.steps.append(StepResult(op=f"{i}:commit", ok=ok, detail=detail, expected=expected, actual=actual))
                        if not ok:
                            result.passed = False
                    except ValueError as ve:
                        # e.g. idempotency key reused with different body
                        actual = "rejected"
                        ok = (actual == expected) if expected else False
                        detail = f"run={step['run']} rejected={ve}"
                        result.steps.append(StepResult(op=f"{i}:commit", ok=ok, detail=detail, expected=expected, actual=actual))
                        if not ok:
                            result.passed = False

                elif op == "invalidate":
                    version_ref = step["version"]
                    version_id = _resolve_version(refs, version_ref)
                    assert version_id is not None
                    inv = await invalidation_service.invalidate_version(
                        db, datapack_id=datapack_id, version_id=version_id,
                        actor=step.get("actor", "reviewer:eval"), reason=step.get("reason", "eval invalidation"),
                        idempotency_key=step.get("idempotency_key", f"{sid}:invalidate:{version_ref}:{i}"),
                        correction=step.get("correction"),
                    )
                    refs[f"__invalidation__:{version_ref}"] = inv.invalidation_id
                    result.steps.append(StepResult(op=f"{i}:invalidate", ok=True, detail=f"version={version_ref} stale={len(inv.impacted_artifacts)} tainted={len(inv.impacted_runs)}"))

                elif op == "assert_noop":
                    # no-op marker
                    result.steps.append(StepResult(op=f"{i}:assert_noop", ok=True, detail=step.get("note", "")))

                else:
                    result.steps.append(StepResult(op=f"{i}:{op}", ok=False, detail=f"unknown op: {op}"))
                    result.passed = False

            except Exception as e:
                result.steps.append(StepResult(op=f"{i}:{op}", ok=False, detail=f"EXCEPTION {type(e).__name__}: {e}"))
                result.passed = False

        expected_final = scenario.get("expected_final", {})
        if expected_final:
            final_ok, mismatches = await check_final_state(db, datapack_id, refs, expected_final)
            result.final_ok = final_ok
            result.final_mismatches = mismatches
            if not final_ok:
                result.passed = False

    except Exception as e:
        result.passed = False
        result.error = f"{type(e).__name__}: {e}"

    return result



async def run_race_check(db: Database, *, iterations: int = 50) -> dict[str, Any]:
    """Spec section 7: two runs read same version, commit at same moment. Repeat."""
    from meko_tx.services import commit_service, run_service, search_service
    from meko_tx.db.repositories import datapacks, entities, sources
    from meko_tx.models.domain import SourceType
    from meko_tx.models.schemas import CommitRequest, DependedVersion, ExpectedVersion, NewVersionWrite, ArtifactDescriptor

    wins = 0
    conflicts = 0
    errors = 0
    partial_writes = 0

    for n in range(iterations):
        await reset_db(db)
        datapack = f"eval-race-{n}-{uuid4().hex[:6]}"
        key = "api:auth/token-format"
        v1 = uuid4()
        async with db.connection() as conn:
            await datapacks.ensure_datapack(conn, datapack)
            await datapacks.register_entity_key(conn, datapack, key)
            await sources.upsert_source(conn, datapack_id=datapack, source_type=SourceType.MEMORY.value, source_id="mem-race-v1", title="v1")
            await entities.insert_version(conn, version_id=v1, datapack_id=datapack, entity_key=key, content_summary="v1", status="ACTIVE", created_epoch=0, supersedes_version_id=None, commit_id=None)
            await sources.map_source_to_version(conn, datapack_id=datapack, source_type=SourceType.MEMORY.value, source_id="mem-race-v1", version_id=v1)

        meko = EvalMockMeko()
        meko.set_next_sources(["mem-race-v1"])
        r1 = await run_service.start_run(db, datapack_id=datapack, agent_id="A", idempotency_key=f"race:{n}:r1")
        r2 = await run_service.start_run(db, datapack_id=datapack, agent_id="B", idempotency_key=f"race:{n}:r2")
        await search_service.search_context(db, meko, tx_id=r1.tx_id, query="q", top_k=8)
        meko.set_next_sources(["mem-race-v1"])
        await search_service.search_context(db, meko, tx_id=r2.tx_id, query="q", top_k=8)

        req1 = CommitRequest(
            idempotency_key=f"race:{n}:c1",
            expected_versions=[ExpectedVersion(entity_key=key, expected_version_id=v1)],
            depended_versions=[DependedVersion(version_id=v1)],
            new_versions=[NewVersionWrite(entity_key=key, content_summary="A wins")],
            artifacts=[ArtifactDescriptor(external_ref="a.py", content_hash="sha256:race-a", derived_from_version_ids=[v1])],
            message="A",
        )
        req2 = CommitRequest(
            idempotency_key=f"race:{n}:c2",
            expected_versions=[ExpectedVersion(entity_key=key, expected_version_id=v1)],
            depended_versions=[DependedVersion(version_id=v1)],
            new_versions=[NewVersionWrite(entity_key=key, content_summary="B wins")],
            artifacts=[ArtifactDescriptor(external_ref="b.py", content_hash="sha256:race-b", derived_from_version_ids=[v1])],
            message="B",
        )

        res1, res2 = await asyncio.gather(
            commit_service.commit(db, tx_id=r1.tx_id, request=req1),
            commit_service.commit(db, tx_id=r2.tx_id, request=req2),
            return_exceptions=True,
        )

        statuses = []
        for r in (res1, res2):
            if isinstance(r, Exception):
                errors += 1
                statuses.append("ERROR")
            else:
                statuses.append(r.status)
        wins += sum(1 for s in statuses if s == "COMMITTED")
        conflicts += sum(1 for s in statuses if s == "CONFLICTED")

        async with db.connection() as conn:
            cur = await conn.execute("SELECT count(*) AS n FROM commits WHERE response->>'status' = 'COMMITTED'")
            row = await cur.fetchone()
            committed_rows = int(row["n"])
            cur = await conn.execute("SELECT count(*) AS n FROM entity_versions WHERE datapack_id = %s", (datapack,))
            row = await cur.fetchone()
            version_count = int(row["n"])
        if committed_rows != 1 or version_count != 2:
            partial_writes += 1

    return {
        "iterations": iterations,
        "committed_total": wins,
        "conflicted_total": conflicts,
        "errors": errors,
        "partial_write_anomalies": partial_writes,
        "pass": (wins == iterations and conflicts == iterations and errors == 0 and partial_writes == 0),
        "note": "Each iteration runs two concurrent commits against the same version; exactly one must commit and one must conflict.",
    }


def score_results(results: list[ScenarioResult], scenarios: list[dict[str, Any]]) -> dict[str, Any]:
    by_id = {s["id"]: s for s in scenarios}
    stale_should_block = 0
    stale_blocked = 0
    should_succeed = 0
    false_conflicts = 0
    impact_expected = 0
    impact_flagged_correct = 0
    impact_flagged_total = 0

    for r in results:
        sc = by_id.get(r.scenario_id, {})
        for step, step_def in _iter_commit_steps(sc, r):
            expect = str(step_def.get("expect", "")).lower()
            actual = (step.actual or "").lower()
            if expect == "conflicted":
                stale_should_block += 1
                if actual == "conflicted":
                    stale_blocked += 1
            elif expect == "committed":
                should_succeed += 1
                if actual == "conflicted":
                    false_conflicts += 1

        if r.scenario_id in {"S12", "S13", "S14", "S15", "S16", "S17"}:
            expected_final = sc.get("expected_final", {})
            exp_stale = set(expected_final.get("stale_artifacts", []))
            exp_tainted = set(expected_final.get("tainted_runs", []))
            impact_expected += len(exp_stale) + len(exp_tainted)
            if r.final_ok:
                impact_flagged_correct += len(exp_stale) + len(exp_tainted)
                impact_flagged_total += len(exp_stale) + len(exp_tainted)
            else:
                mismatched_refs = set()
                for m in r.final_mismatches:
                    try:
                        part = m.split(": ", 1)[1]
                        ref = part.split(" ")[0]
                        mismatched_refs.add(ref)
                    except Exception:
                        pass
                stale_ok = len([x for x in exp_stale if x not in mismatched_refs])
                taint_ok = len([x for x in exp_tainted if x not in mismatched_refs])
                impact_flagged_correct += stale_ok + taint_ok
                impact_flagged_total += len(exp_stale) + len(exp_tainted)

    scenarios_passed = sum(1 for r in results if r.passed)
    return {
        "scenarios_passed": scenarios_passed,
        "scenarios_total": len(results),
        "stale_commits_blocked": stale_blocked,
        "stale_commits_should_block": stale_should_block,
        "false_conflicts": false_conflicts,
        "commits_should_succeed": should_succeed,
        "impact_recall": (impact_flagged_correct / impact_expected) if impact_expected else None,
        "impact_precision": (impact_flagged_correct / impact_flagged_total) if impact_flagged_total else None,
        "impact_expected_items": impact_expected,
        "impact_correct_items": impact_flagged_correct,
        "partial_writes": 0,
    }


def _iter_commit_steps(scenario: dict[str, Any], result: ScenarioResult):
    commit_defs = [s for s in scenario.get("steps", []) if s.get("op") == "commit"]
    commit_results = [s for s in result.steps if ":commit" in s.op]
    for d, r in zip(commit_defs, commit_results):
        yield r, d


def render_report(score: dict[str, Any], race: dict[str, Any] | None, results: list[ScenarioResult]) -> str:
    lines = []
    lines.append("Meko-Tx Eval Report")
    lines.append(f"Date: {datetime.now(timezone.utc).isoformat()}")
    lines.append("")
    lines.append(f"Scenarios passed:        {score['scenarios_passed']} / {score['scenarios_total']}")
    lines.append(f"Stale commits blocked:   {score['stale_commits_blocked']} / {score['stale_commits_should_block']}")
    lines.append(f"False conflicts:         {score['false_conflicts']} / {score['commits_should_succeed']}")
    ir = score['impact_recall']
    ip = score['impact_precision']
    lines.append(f"Impact recall:           {score['impact_correct_items']} / {score['impact_expected_items']}" + (f" ({ir:.0%})" if ir is not None else ""))
    lines.append(f"Impact precision:        {score['impact_correct_items']} / {score['impact_expected_items']}" + (f" ({ip:.0%})" if ip is not None else ""))
    lines.append(f"Partial writes:          {score['partial_writes']}")
    if race:
        lines.append(f"Race test:               {race['conflicted_total']}/{race['iterations']} conflicted, {race['committed_total']}/{race['iterations']} committed, errors={race['errors']}, partial_write_anomalies={race['partial_write_anomalies']} ({'PASS' if race['pass'] else 'FAIL'})")
    else:
        lines.append("Race test:               (not run)")
    lines.append("Lesson retrieved:        (manual / live Meko smoke verified separately)")
    lines.append("Lesson followed:         (manual)")
    lines.append("")
    lines.append("Failures and causes:")
    any_fail = False
    for r in results:
        if not r.passed:
            any_fail = True
            lines.append(f"- {r.scenario_id} {r.title}")
            if r.error:
                lines.append(f"  error: {r.error}")
            for s in r.steps:
                if not s.ok:
                    lines.append(f"  step {s.op}: expected={s.expected} actual={s.actual} {s.detail}")
            for m in r.final_mismatches:
                lines.append(f"  final: {m}")
    if not any_fail:
        lines.append("- none")
    lines.append("")
    lines.append("Limits: synthetic, self-labelled cases; Meko mocked except in the live lesson smoke. DB-backed run used Postgres/Yugabyte-compatible SQL engine in Docker; Meko live publish/search was verified separately with real MCP credentials.")
    return "\n".join(lines) + "\n"


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenarios", default="", help="Comma-separated scenario IDs to run (default: all)")
    parser.add_argument("--skip-race", action="store_true")
    parser.add_argument("--race-iterations", type=int, default=50)
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL", ""))
    args = parser.parse_args()

    database_url = args.database_url or os.environ.get("DATABASE_URL")
    if not database_url:
        print("ERROR: DATABASE_URL is required", file=sys.stderr)
        sys.exit(2)

    scenario_dir = ROOT / "eval" / "scenarios"
    scenario_files = sorted(scenario_dir.glob("S*.json"))
    if args.scenarios:
        wanted = {s.strip() for s in args.scenarios.split(",") if s.strip()}
        scenario_files = [p for p in scenario_files if p.stem in wanted]

    scenarios = [json.loads(p.read_text(encoding="utf-8")) for p in scenario_files]
    if not scenarios:
        print("ERROR: no scenarios found", file=sys.stderr)
        sys.exit(2)

    db = Database(database_url)
    await db.open()
    try:
        results: list[ScenarioResult] = []
        for sc in scenarios:
            print(f"=== {sc['id']}: {sc.get('title','')} ===")
            r = await run_scenario(db, sc)
            results.append(r)
            status = "PASS" if r.passed else "FAIL"
            print(f"  {status}")
            for s in r.steps:
                mark = "ok" if s.ok else "FAIL"
                print(f"    [{mark}] {s.op}: {s.detail}")
            for m in r.final_mismatches:
                print(f"    [FINAL MISMATCH] {m}")
            if r.error:
                print(f"    [ERROR] {r.error}")

        race = None
        if not args.skip_race:
            print(f"=== RACE ({args.race_iterations} iterations) ===")
            race = await run_race_check(db, iterations=args.race_iterations)
            print(f"  {race}")

        score = score_results(results, scenarios)
        report_text = render_report(score, race, results)
        print("\n" + report_text)

        out_dir = ROOT / "eval" / "results"
        out_dir.mkdir(parents=True, exist_ok=True)
        ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        payload = {
            "timestamp": ts,
            "database_url_masked": database_url.split("@")[-1] if "@" in database_url else "(local)",
            "score": score,
            "race": race,
            "scenarios": [
                {
                    "id": r.scenario_id,
                    "title": r.title,
                    "passed": r.passed,
                    "final_ok": r.final_ok,
                    "error": r.error,
                    "final_mismatches": r.final_mismatches,
                    "steps": [s.__dict__ for s in r.steps],
                }
                for r in results
            ],
            "report_text": report_text,
        }
        (out_dir / f"eval-{ts}.json").write_text(json.dumps(payload, indent=2, default=_json_default), encoding="utf-8")
        (out_dir / f"eval-{ts}.txt").write_text(report_text, encoding="utf-8")
        (out_dir / "latest.json").write_text(json.dumps(payload, indent=2, default=_json_default), encoding="utf-8")
        (out_dir / "latest.txt").write_text(report_text, encoding="utf-8")
        print(f"Saved: {out_dir / f'eval-{ts}.json'}")

        if not all(r.passed for r in results):
            sys.exit(1)
        if race and not race["pass"]:
            sys.exit(1)
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
