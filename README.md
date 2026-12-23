# Meko-Tx

> When a decision changes, see which agent work is now wrong.

Meko-Tx is a transactional control plane for multi-agent coding workflows built on **Meko** (shared context) and **YugabyteDB** (version authority, lineage, audit). It prevents stale shared-context commits, quarantines downstream work that depended on an invalidated premise, and publishes corrective lessons back to Meko so the next agent can recover.

Built for **ContextCon: Remember Everything** (YugabyteDB / Meko) — Theme 01: *Coding agents and ADLC* (with auditability as a supporting strength).

## The problem

Coding agents work in separate sessions on coupled code. One agent builds on a decision that another later changes. Shared memory helps agents find context, but it does not by itself show which work now rests on an outdated premise.

Meko-Tx makes shared context safe to act on:

1. **Records** which shared context each agent run relied on.
2. **Rejects** a shared-context commit that depends on an outdated version (HTTP 409, no partial writes).
3. **Flags** earlier work that depended on a rejected / invalidated premise (causal impact report).
4. **Publishes** a corrective lesson to Meko that the next agent retrieves and follows.

## Why this is a strong ContextCon entry

| Judging criterion | How Meko-Tx addresses it |
|---|---|
| **Use of Meko (30%)** | Meko is the live context layer: `context_search` is proxied through Meko; decisions and corrective lessons are published back as memories/knowledge; decision traces map to Meko source IDs. The full context surface is used (memory, knowledge, search, traces, datapacks). |
| **Impact & usefulness (25%)** | Prevents a real failure mode in multi-agent ADLC: stale decisions silently propagating into code. Produces an actionable impact report instead of manual log archaeology. |
| **Technical execution (20%)** | Serializable commit transactions in YugabyteDB, idempotent APIs, outbox-based publication, deterministic race test, typed Python services, REST + MCP tool surface. |
| **Innovation (15%)** | Optimistic concurrency control + causal lineage + quarantine for agent memory. Not just "store more context" — governs when context is safe to commit against. |
| **Presentation (10%)** | A <5 min demo with a visible stale-write 409, impact report, and a fresh agent correcting course from a published lesson. |

## Architecture

```text
Coding client A        Coding client B
        \                  /
         Meko-Tx MCP/REST  ---- Timeline page
          /              \
   Meko (MCP)          YugabyteDB
   context search,     runs, versions, source map,
   memories, shared    lineage, invalidations,
   knowledge, traces   audit, outbox
```

- **Meko** holds shared context and lessons, and records how they were retrieved.
- **YugabyteDB** is the system of record for version order, commit status, and lineage.
- Agents are instructed to search and commit through Meko-Tx. A direct Meko search is not tracked (by design).

## Core guarantees (MVP)

- **No stale commit:** a commit is rejected when its expected/dependent versions are no longer `ACTIVE` or were not read by the run.
- **No partial writes:** conflict/failure paths write no versions or artifacts.
- **Idempotent mutations:** `start_run`, `commit`, and `invalidate` accept idempotency keys; retries return the stored response.
- **Auditable impact:** invalidation walks the lineage graph and marks dependent artifacts `STALE` and affected runs `TAINTED`, with evidence IDs.

**Limit of the guarantee:** Meko-Tx blocks stale commits to shared context. It does not stop an agent from editing local files. Only context retrieved or declared through Meko-Tx is tracked.

## Project layout

```text
src/meko_tx/
  api/          FastAPI routes (REST surface)
  db/           YugabyteDB engine, schema, repositories
  meko/         Meko client interface + mock/live adapters
  models/       Domain enums and Pydantic schemas
  services/     Transactional business logic (runs/search/commit/invalidate/report/outbox)
  timeline/     Minimal audit timeline UI
  mcp_server.py MCP tool surface for coding agents
  main.py       FastAPI entrypoint
migrations/     SQL schema / migration
tests/          Unit + integration (race) tests
scripts/        Demo seed and race simulator
docs/           Architecture and demo runbook
```

## Quick start

### Prerequisites

- Python 3.11+
- Docker (for local YugabyteDB) — or any PostgreSQL-compatible YugabyteDB endpoint

### 1. Configure

```bash
cp .env.example .env
# Default is MEKO_MODE=mock so the full flow runs without Meko credentials.
```

### 2. Start YugabyteDB

```bash
docker compose up -d yugabyte
```

YSQL is exposed on `localhost:5433` (Postgres-compatible). The Master UI is on `http://localhost:7000`.

### 3. Install and migrate

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
source .venv/bin/activate
pip install -e ".[dev]"
python -m meko_tx.db.migrate
```

### 4. Run the API

```bash
python -m meko_tx.main
# API:      http://localhost:8080
# Timeline: http://localhost:8080/timeline
# OpenAPI:  http://localhost:8080/docs
```

### 5. (Optional) Run the outbox worker

```bash
python -m meko_tx.services.outbox_worker
```

The worker publishes pending commit/invalidation lessons to Meko (or records mock publications in `MEKO_MODE=mock`).

## API / MCP tools

| Tool / endpoint | Purpose |
|---|---|
| `POST /v1/runs` | Start a run; records datapack epoch (idempotent). |
| `POST /v1/runs/{tx_id}/search` | Proxy `context_search` through Meko, record returned sources, annotate versions/currency. |
| `POST /v1/runs/{tx_id}/commit` | OCC commit: validate expected/dependent versions, write versions/artifacts/lineage, enqueue publication. Conflicts return 409. |
| `POST /v1/invalidations` | Quarantine a version, compute impact, mark stale artifacts/tainted runs, enqueue corrective lesson. |
| `GET /v1/datapacks/{datapack_id}/report` | Audit/impact report (runs, versions, conflicts, impact, outbox status). |
| `GET /v1/datapacks/{datapack_id}/timeline` | Timeline feed for the UI. |
| `GET /health` | Health/readiness. |

The same operations are exposed as MCP tools via `python -m meko_tx.mcp_server` (`meko_tx_start_run`, `meko_tx_search`, `meko_tx_commit`, `meko_tx_invalidate`, `meko_tx_report`).

## Demo scenario (the "payments-platform" race)

Seed decision **v1: auth uses JWT** (`entity_key=api:auth/token-format`).

1. **Client A / run 1** reads v1, writes JWT middleware, commits. -> real code artifact linked to v1.
2. **Client A / run 2** reads v1 and starts refresh-token handling. -> second run holding v1.
3. **Client B** changes decision to **v2: opaque OAuth tokens** and commits. -> v2 supersedes v1.
4. **Client A / run 2** tries to commit against v1. -> **409 Conflict** (`expected v1, current v2`), no partial write.
5. **Reviewer invalidates v1** with reason. -> middleware from step 1 becomes `STALE`; affected runs become `TAINTED`; corrective lesson queued.
6. **Fresh Client A session** searches, retrieves corrective lesson, fixes middleware. -> lesson ID + trace + corrected code.

Run the scripted version:

```bash
python scripts/seed_demo.py
python scripts/simulate_race.py
```

## Tests

```bash
# Unit tests (no DB required)
pytest tests/unit

# Integration tests (requires YugabyteDB/Postgres)
docker compose up -d yugabyte
pytest tests/integration
```

The race test (`tests/integration/test_race.py`) repeats the stale-commit race and asserts: all stale commits blocked, no partial writes, no false conflicts on unrelated keys.

## Configuration

See [.env.example](.env.example). Key settings:

- `DATABASE_URL` — YugabyteDB/Postgres DSN.
- `MEKO_MODE=mock|live` — mock for deterministic local/demo runs; live for real Meko.
- `MEKO_BASE_URL` / `MEKO_API_KEY` / `MEKO_MCP_ENDPOINT` — live Meko credentials.
- `STRICT_SOURCE_MAPPING` — reject commits depending on unmapped sources (default: true).

## Eval (benchmark harness)

The eval harness (`eval/run_eval.py`) replays 24 labeled scenarios (S01–S24) plus a real concurrent race test against a real DB with Meko mocked (`eval/mock_meko.py`). It reports stale-commit blocks, false conflicts, impact recall/precision, and partial-write anomalies. S25 (`eval/scenarios/S25.json`) covers the same-idempotency-key retry case (one commit, no duplicates).

```bash
# local Yugabyte/Postgres (Docker)
DATABASE_URL=postgresql://yugabyte:yugabyte@localhost:5433/meko_tx python eval/run_eval.py --race-iterations 50
```

Results:
- **Canonical real YugabyteDB (Aeon) run:** [`eval/results/yugabyte-canonical.txt`](eval/results/yugabyte-canonical.txt) / [`eval/results/yugabyte-canonical.json`](eval/results/yugabyte-canonical.json) — 24/24 scenarios, 10/10 stale blocked, 0/29 false conflicts, 17/17 impact recall+precision (100%), 0 partial writes, race 20/20 committed/conflicted with 0 errors/anomalies (PASS), SQLSTATE 40001 serialization retries observed. DB: real YugabyteDB Aeon (`sslmode=require`).
- **Postgres/Yugabyte-compatible 50-iteration race run:** [`eval/results/eval-20261222-150951.txt`](eval/results/eval-20261222-150951.txt) — same 24/24 pass, race 50/50 PASS.
- **API smoke (real HTTP routes, real DB):** `scripts/api_smoke_e2e.py` — PASS (commit 200, stale commit 409, invalidation impact, timeline events).
- **Live Meko MCP:** publish/search verified with real credentials; corrective-lesson retrieval **10/10** fresh runs (`eval/results/lesson-retrieval-20261222-172828.*`). "Followed" is manual (spec §8.1).
- Evidence summary: [`docs/evidence.md`](docs/evidence.md).

## Meko integration notes ([VERIFY] before live demo)

The following are intentionally isolated behind `src/meko_tx/meko/client.py` and must be confirmed against the live Meko environment during the integration spike:

- exact `context_search` MCP/HTTP request/response shape and source ID fields;
- memory write / shared-knowledge promotion API and permissions;
- decision-trace retrieval surface;
- idempotent-write behavior (the outbox uses content-based dedupe as a guard);
- whether source metadata can carry entity-key mappings (Meko-Tx stores mappings in YugabyteDB regardless).

## Safety / scope

- No automatic code rewriting or replay.
- No semantic contradiction detection (conflicts are version-based, deterministic).
- No atomic transactions across Meko, YugabyteDB, Git, or CI.
- No production identity/permissions beyond `datapack_id` / `agent_id` scoping.

## License

MIT (see `LICENSE`).
