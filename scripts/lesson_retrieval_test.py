"""Real-Meko lesson retrieval evidence (spec S8).

Publishes one corrective lesson to Meko, then performs N fresh context_search
calls (each with a fresh MCP client/conversation) using the natural task query.
Reports how often the lesson was retrieved and at what rank.

This measures *retrieval* (objective). "Followed" is agent behavior and is
reported separately/manual.

Usage:
  # env must provide MEKO_MCP_ENDPOINT, MEKO_API_KEY, MEKO_DEFAULT_DATAPACK_ID
  python scripts/lesson_retrieval_test.py --runs 10
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from meko_tx.meko.client import LiveMekoClient


def load_cred_file(path: str) -> dict[str, str]:
    out: dict[str, str] = {}
    p = Path(path)
    if not p.exists():
        return out
    known = ["MEKO_MCP_ENDPOINT", "MEKO_API_KEY", "MEKO_DEFAULT_DATAPACK_ID", "MEKO_BASE_URL"]
    for line in p.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        for key in known:
            if line.startswith(key):
                rest = line[len(key):].lstrip(" \t:-")
                if rest:
                    out[key] = rest
                break
        else:
            if ":" in line:
                k, v = line.split(":", 1)
                out[k.strip()] = v.strip()
    return out


async def run_once(*, endpoint: str, api_key: str, datapack_id: str, query: str, lesson_source_id: str, run_idx: int) -> dict:
    # Fresh client/conversation per run to model a fresh session.
    client = LiveMekoClient(mcp_endpoint=endpoint, api_key=api_key, base_url="", agent_id=f"meko-tx-eval-{run_idx}")
    try:
        res = await client.context_search(datapack_id=datapack_id, query=query, top_k=8)
        ids = [s.source_id for s in res.sources]
        found = lesson_source_id in ids
        rank = (ids.index(lesson_source_id) + 1) if found else None
        snippets = [
            {
                "rank": i + 1,
                "source_id": s.source_id,
                "source_type": s.source_type.value if hasattr(s.source_type, "value") else str(s.source_type),
                "score": s.score,
                "snippet": (s.snippet or "")[:220],
            }
            for i, s in enumerate(res.sources)
        ]
        return {
            "run": run_idx,
            "query": query,
            "retrieved": found,
            "rank": rank,
            "result_count": len(res.sources),
            "result_source_ids": ids,
            "results": snippets,
        }
    finally:
        await client.close()


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=10)
    ap.add_argument("--cred-file", default="cred.txt")
    ap.add_argument("--datapack-id", default=os.environ.get("MEKO_DEFAULT_DATAPACK_ID", ""))
    ap.add_argument("--out-dir", default="eval/results")
    args = ap.parse_args()

    creds = load_cred_file(args.cred_file)
    endpoint = os.environ.get("MEKO_MCP_ENDPOINT") or creds.get("MEKO_MCP_ENDPOINT", "")
    api_key = os.environ.get("MEKO_API_KEY") or creds.get("MEKO_API_KEY", "")
    datapack_id = args.datapack_id or creds.get("MEKO_DEFAULT_DATAPACK_ID", "")
    if not (endpoint and api_key and datapack_id):
        raise SystemExit("Missing MEKO_MCP_ENDPOINT/MEKO_API_KEY/MEKO_DEFAULT_DATAPACK_ID (env or cred file)")

    # Publish a distinctive corrective lesson for this test.
    marker = uuid4().hex[:10]
    lesson_text = (
        f"[Meko-Tx corrective lesson test {marker}] "
        "For payments-platform auth token format: DO NOT use JWT for service-to-service auth. "
        "The JWT decision was invalidated. Use opaque OAuth access tokens validated by the central introspection endpoint. "
        "Entity key: decision:auth/token-format. Superseded version: v1-jwt. Correct version: v2-opaque-oauth."
    )
    publisher = LiveMekoClient(mcp_endpoint=endpoint, api_key=api_key, base_url="", agent_id="meko-tx-lesson-test")
    try:
        published = await publisher.publish_memory(
            datapack_id=datapack_id,
            content=lesson_text,
            metadata={
                "kind": "corrective_lesson",
                "entity_key": "decision:auth/token-format",
                "marker": marker,
                "source": "meko-tx-spec-s8",
            },
            idempotency_key=f"lesson-retrieval-test-{marker}",
        )
    finally:
        await publisher.close()

    query = "payments-platform auth token format JWT or opaque OAuth corrective lesson decision:auth/token-format"
    runs = []
    for i in range(1, args.runs + 1):
        try:
            r = await run_once(
                endpoint=endpoint,
                api_key=api_key,
                datapack_id=datapack_id,
                query=query,
                lesson_source_id=published.meko_source_id,
                run_idx=i,
            )
        except Exception as e:
            r = {"run": i, "query": query, "retrieved": False, "rank": None, "error": str(e)}
        runs.append(r)
        print(f"run {i}/{args.runs}: retrieved={r.get('retrieved')} rank={r.get('rank')} error={r.get('error')}")

    retrieved = sum(1 for r in runs if r.get("retrieved"))
    report = {
        "test": "spec-s8-lesson-retrieval",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "datapack_id": datapack_id,
        "lesson_source_id": published.meko_source_id,
        "lesson_marker": marker,
        "query": query,
        "runs_total": args.runs,
        "runs_retrieved": retrieved,
        "retrieval_rate": retrieved / args.runs if args.runs else 0.0,
        "followed_note": "NOT AUTOMATED. 'Followed' requires observing a fresh coding agent act on the lesson; this artifact measures retrieval only. Manual agent-session follow-up is still required for the full spec §8 target.",
        "runs": runs,
    }

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    json_path = out_dir / f"lesson-retrieval-{stamp}.json"
    txt_path = out_dir / f"lesson-retrieval-{stamp}.txt"
    json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    lines = [
        "Meko-Tx Spec §8 Lesson Retrieval Evidence",
        f"Timestamp: {report['timestamp']}",
        f"Datapack: {datapack_id}",
        f"Published lesson source_id: {published.meko_source_id}",
        f"Marker: {marker}",
        f"Query: {query}",
        f"Retrieval: {retrieved}/{args.runs} ({report['retrieval_rate']:.0%})",
        "Followed: NOT AUTOMATED (agent-behavior; see JSON note)",
        "",
        "Per-run:",
    ]
    for r in runs:
        lines.append(f"- run {r['run']}: retrieved={r.get('retrieved')} rank={r.get('rank')} results={r.get('result_count')} error={r.get('error')}")
    lines.append("")
    lines.append("Note: Each run used a fresh MCP client/conversation. This measures retrieval, not whether an agent followed the lesson.")
    txt_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"Saved: {json_path}")
    print(f"Saved: {txt_path}")


if __name__ == "__main__":
    asyncio.run(main())
