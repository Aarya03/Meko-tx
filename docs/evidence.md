# Evidence summary (spec §8 / eval)

## Automated evidence (reproduced)

### 1) Eval harness (spec §10.2 scenarios S01–S24 + S25)

- Runner: `eval/run_eval.py` (real Meko-Tx services + real DB; Meko mocked via `eval/mock_meko.py`; DB reset per scenario).
- Canonical real YugabyteDB (Aeon) run: `eval/results/yugabyte-canonical.json` / `.txt`
  - DB: YugabyteDB Aeon (managed), masked host in JSON (`...gcp.agentic.yugabyte.cloud:55433/meko_tx?sslmode=require`)
  - Result: **24/24 PASS**
  - Stale commits blocked: 10/10
  - False conflicts on non-stale writes: 0/29
  - Impact recall: 17/17 (100%)  |  Impact precision: 17/17 (100%)
  - Partial writes on conflict: 0
  - Race (20 iters, 2 workers, real YB): committed=20, conflicts=20, anomalies=0 (**PASS**)
  - SQLSTATE 40001 retries observed (real SERIALIZABLE contention handled)
- Postgres 16 / Yugabyte-compatible stand-in run (50-iteration race): `eval/results/eval-20261222-150951.json` / `.txt` (**24/24 PASS**, race 50/50 conflicts, 0 anomalies).

Run: `make eval` (or see `docs/demo-runbook.md` Option D).

### 2) Real Meko MCP integration (live)

- Adapter: `src/meko_tx/meko/client.py` (MCP JSON-RPC streamable HTTP; bearer auth; lazy init/conversation; `memory_add` metadata as JSON string).
- Verified against real Meko endpoint/datapack (credentials in local `cred.txt`, not committed):
  - `memory_add` publish succeeded (real memory ID returned).
  - `context_search` returned published memories.
  - Meko-Tx commit published to real Meko via outbox worker.
  - Invalidation published corrective lesson to real Meko; lesson visible via `context_search`.

### 3) Lesson retrieval (spec §8.1) — automated

- Script: `scripts/lesson_retrieval_test.py` (real Meko MCP; fresh client/conversation per run).
- Result: `eval/results/lesson-retrieval-20261222-172828.json` / `.txt`
  - Retrieved: **10/10** (rank 6) for the corrective-lesson query.
  - "Followed" (agent acts on lesson): **NOT AUTOMATED** — requires fresh coding-client sessions and human/agent observation (spec §8.1).

### 4) API-level smoke (real HTTP routes, real DB)

- Script: `scripts/api_smoke_e2e.py` (FastAPI ASGITransport, real Postgres/YB DB, mock Meko).
- Proves over real HTTP endpoints: run start/search, commit accepted (200), stale commit rejected (409 CONFLICTED), invalidation (201, impacted artifacts/runs returned), timeline shows `VERSION_INVALIDATED` + `IMPACT_COMPUTED`.
- Result: **PASS** (local Postgres/Yugabyte-compatible container).

## Not automated / manual (remaining)

- **Spec §8.1 "followed" rate**: run 10 fresh coding-client sessions (Claude Code/Cursor/MCP client) that retrieve the lesson and confirm the agent acts on it; record retrieved/followed counts.
- **FR-6 cross-account/shared-knowledge promotion**: confirm with two real Meko accounts/tenants whether promoted memory is discoverable cross-account; record as product-verified or limitation.
- **Recorded two-client demo**: capture the full demo (two real clients + Meko-Tx + real Meko + invalidation + lesson visible) as a short recording/log for judges.
- **Team/pitch deck**: user/team-owned.

## How to reproduce

```bash
# Unit tests (no DB)
pip install -e '.[dev]'
pytest tests/unit -q

# Eval (real DB; Meko mocked) - Docker example
docker run --rm --network host -e DATABASE_URL='postgresql://yugabyte:yugabyte@localhost:5434/meko_tx' \
  -v "$PWD":/app -w /app python:3.12-slim \
  sh -c "pip install -q -e '.[dev]' && python eval/run_eval.py --db-url $DATABASE_URL --scenarios eval/scenarios --race 20"

# API smoke (real DB, mock Meko)
docker run --rm -e DATABASE_URL='postgresql://yugabyte:yugabyte@host.docker.internal:5434/meko_tx' \
  -e MEKO_MODE=mock -v "$PWD":/app -w /app python:3.12-slim \
  sh -c "pip install -q 'psycopg[binary,pool]>=3.2.1' 'httpx>=0.27.0' 'fastapi>=0.115.0' 'pydantic>=2.8.0' 'pydantic-settings>=2.4.0' 'structlog>=24.4.0' 'python-dotenv>=1.0.1' 'orjson>=3.10.7' 'tenacity>=9.0.0' 'uvicorn>=0.30.0' && PYTHONPATH=src python scripts/api_smoke_e2e.py"

# Lesson retrieval (real Meko; needs cred.txt / env)
docker run --rm -v "$PWD":/app -w /app python:3.12-slim \
  sh -c "pip install -q 'httpx>=0.27.0' 'pydantic>=2.8.0' 'pydantic-settings>=2.4.0' 'structlog>=24.4.0' 'python-dotenv>=1.0.1' 'orjson>=3.10.7' 'tenacity>=9.0.0' && PYTHONPATH=src python scripts/lesson_retrieval_test.py --runs 10 --cred-file cred.txt"
```
