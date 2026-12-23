# Meko-Tx Demo Runbook

This runbook reproduces the v3 spec demo for ContextCon.

## Prerequisites

- Python 3.11+
- Docker (for YugabyteDB)
- Repo root: `Meko-tx/`

## Setup

```bash
cp .env.example .env
docker compose up -d yugabyte
python -m venv .venv
# Windows: .venv\Scripts\activate
source .venv/bin/activate
pip install -e ".[dev]"
python -m meko_tx.db.migrate
python scripts/seed_demo.py
```

## Option A — Scripted demo (recommended for reliability)

Runs the full 6-step scenario against YugabyteDB with a deterministic mock Meko client.

```bash
python scripts/simulate_race.py --demo
```

Expected highlights:

- Step 1: run 1 commits JWT middleware artifact linked to v1 (`COMMITTED`)
- Step 3: Client B commits v2 (`COMMITTED`, supersedes v1)
- Step 4: stale run 2 commit returns `CONFLICTED` (expected v1, current v2) — no partial write
- Step 5: invalidation quarantines v1, marks middleware artifact `STALE`, marks impacted runs `TAINTED`, queues corrective lesson
- Step 6: fresh run searches, sees lesson/correction, commits fixed OAuth artifact (`COMMITTED`)

## Option B — Race stress test

```bash
python scripts/simulate_race.py --race 50
```

Expected:

```text
conflicted: 50
committed:  0 (should be 0)
total versions in DB: 2 (seed + winner)
committed commit rows: 1 (winner only)
RESULT: PASS
```

## Option D — Eval benchmark (real DB, mocked Meko)

```bash
# Postgres/Yugabyte-compatible DB
DATABASE_URL=postgresql://yugabyte:yugabyte@localhost:5433/meko_tx \
  python eval/run_eval.py --race-iterations 50
```

Canonical real-YugabyteDB run (Aeon endpoint, `sslmode=require`): `eval/results/yugabyte-canonical.txt`.

Expected:

```text
Scenarios passed: 24 / 24
Stale commits blocked: 10 / 10
False conflicts: 0 / 29
Impact recall: 17 / 17 (100%)
Impact precision: 17 / 17 (100%)
Partial writes: 0
Race test: PASS (0 errors, 0 anomalies)
```

## Option C — Live API + timeline UI

Terminal 1:

```bash
python -m meko_tx.main
```

Terminal 2 (optional worker):

```bash
python -m meko_tx.services.outbox_worker
```

Open:

- Timeline: http://localhost:8080/timeline?datapack_id=payments-platform
- OpenAPI: http://localhost:8080/docs
- Health: http://localhost:8080/health

### Manual API walkthrough (curl)

Register key:

```bash
curl -sX POST http://localhost:8080/v1/datapacks/payments-platform/entity-keys \
  -H 'content-type: application/json' \
  -d '{"entity_key":"api:auth/token-format","description":"Auth token format"}'
```

Start run A:

```bash
curl -sX POST http://localhost:8080/v1/runs \
  -H 'content-type: application/json' \
  -d '{"datapack_id":"payments-platform","agent_id":"client-a","idempotency_key":"run-a1"}'
```

Search (records read set):

```bash
curl -sX POST http://localhost:8080/v1/runs/<TX_ID>/search \
  -H 'content-type: application/json' \
  -d '{"query":"auth token format","top_k":5}'
```

Commit (success):

```bash
curl -sX POST http://localhost:8080/v1/runs/<TX_ID>/commit \
  -H 'content-type: application/json' \
  -d '{
    "idempotency_key":"commit-a1",
    "expected_versions":[],
    "depended_versions":[{"version_id":"<V1_VERSION_ID>"}],
    "new_versions":[],
    "artifacts":[{"external_ref":"services/payments-api/middleware/auth_jwt.py@demo","content_hash":"sha256:...","derived_from_version_ids":["<V1_VERSION_ID>"]}],
    "message":"JWT middleware"
  }'
```

Stale commit (conflict): reuse an old expected/dependent version after v2 is committed.

```bash
# Expect HTTP 409 with conflict details
```

Invalidate:

```bash
curl -sX POST http://localhost:8080/v1/invalidations \
  -H 'content-type: application/json' \
  -d '{
    "datapack_id":"payments-platform",
    "version_id":"<V1_VERSION_ID>",
    "actor":"reviewer:security",
    "reason":"JWT superseded by opaque OAuth tokens",
    "idempotency_key":"inv-v1",
    "correction":"Use opaque OAuth token introspection (v2)."
  }'
```

Report:

```bash
curl -s http://localhost:8080/v1/datapacks/payments-platform/report
```

## What to show judges

1. The 409 conflict response (expected vs current version) — stale write blocked.
2. The impact report — stale artifact + tainted run + quarantined version.
3. The corrective lesson in Meko (or mock Meko published item) and the fresh run fixing the code.
4. The timeline page showing the full audit trail.
5. The race test output (`50/50 blocked, 0 partial writes`).

## Notes before live Meko demo

Confirm the items marked `[VERIFY]` in `src/meko_tx/meko/client.py`:

- `context_search` endpoint/payload/response shape
- memory publish endpoint/payload/response shape
- shared-knowledge promotion flow
- trace retrieval IDs
- idempotency/dedupe behavior
- source metadata support for entity-key mapping (Meko-Tx stores mapping in YugabyteDB anyway)
