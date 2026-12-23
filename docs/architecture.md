# Meko-Tx Architecture

## Purpose

Meko-Tx is a transactional control plane for multi-agent coding workflows. It sits between coding agents and Meko (shared context engine) and uses YugabyteDB as the authority for version order, lineage, and audit.

It solves two failures that plain shared memory does not prevent:

- **Stale commit (semantic write skew):** an agent reads context at epoch N, another agent changes the decision at N+1, and the first agent commits work based on stale context.
- **Untracked causal poisoning:** an invalidated premise leaves downstream artifacts/runs looking valid even though they were derived from bad context.

## Components

```text
Coding Agent A / B / C
        |
        | MCP tools (meko_tx_start_run/search/commit/invalidate/report)
        v
+---------------------------+
| Meko-Tx API / MCP Server  |
| - run service             |
| - search proxy + read log |
| - OCC commit validator    |
| - invalidation / impact   |
| - outbox publisher        |
+---------------------------+
      |                 |
      |                 |
      v                 v
Meko (MCP/HTTP)     YugabyteDB (YSQL / PG-compatible)
- context_search    - datapack_state (epoch)
- memories          - entity_keys / entity_versions
- shared knowledge  - sources / source_entity_map
- traces            - agent_runs / run_reads
                    - commits / artifacts
                    - lineage_edges
                    - invalidations / audit_events / publish_outbox
```

## Authority split

| Concern | Authority |
|---|---|
| Shared context retrieval, memories, lessons, traces | Meko |
| Version order, commit acceptance, lineage, audit, impact state | YugabyteDB |
| Local files / Git / CI side effects | External systems (not atomically controlled) |

## Key flows

### 1. Start run (FR-1)

- Creates `agent_runs` row with `base_epoch = datapack_state.current_epoch`.
- Idempotent on `(datapack_id, idempotency_key)`.

### 2. Search (FR-2)

- Proxies query to Meko `context_search`.
- Upserts returned sources into `sources`.
- Records each returned source in `run_reads` for the run.
- Resolves `source_entity_map -> entity_versions` to annotate:
  - mapped entity keys
  - version IDs
  - current vs outdated (`ACTIVE` is current)
  - unmapped sources
- Returns annotations; outdated versions are labeled, not hidden.

### 3. Commit (FR-3, OCC)

Runs in one serializable YugabyteDB transaction:

1. Idempotency check on `(datapack_id, idempotency_key)`.
   - same payload hash => return stored response
   - different payload hash => error
2. Lock datapack row (`SELECT ... FOR UPDATE`).
3. Validate:
   - run is `RUNNING`
   - entity keys are registered
   - every written key has an expected-version declaration
   - expected versions are current `ACTIVE` versions (or `null` for a truly new key)
   - depended versions are `ACTIVE`
   - depended versions were read by this run (mapped source recorded in `run_reads`)
4. On conflict:
   - insert commit row storing conflict response
   - mark run `CONFLICTED`
   - write audit event
   - return 409 with expected/current versions
   - **no entity versions, no artifacts, no epoch advance**
5. On success:
   - advance datapack epoch
   - supersede old active versions (where applicable)
   - insert new `ACTIVE` entity versions
   - insert artifacts
   - insert lineage edges
   - enqueue outbox publication
   - mark run `COMMITTED`
   - audit + return response

### 4. Invalidation / impact (FR-5)

Runs in one serializable transaction:

1. Record invalidation and quarantine target version.
2. Recursive CTE over `lineage_edges` finds downstream versions/artifacts (cycle-safe).
3. Mark downstream artifacts `STALE`; quarantine downstream versions.
4. Mark impacted runs `TAINTED` (runs that read/depend on affected versions).
5. Queue corrective lesson in `publish_outbox`.
6. Write audit events (`VERSION_INVALIDATED`, `IMPACT_COMPUTED`).

### 5. Outbox publication (FR-4)

- Commit/invalidation transactions enqueue outbox rows.
- Worker polls `PENDING` rows with `FOR UPDATE SKIP LOCKED`.
- Publishes to Meko (mock or live adapter).
- Stores Meko source ID and marks `PUBLISHED` / `FAILED`.
- Includes `outbox_event_id` in published content for dedupe.

## Data model (summary)

The schema is defined in `src/meko_tx/db/schema.sql` and follows the v3 functional spec:

- `datapack_state` — per-datapack epoch
- `entity_keys` — registry of conflict domains
- `agent_runs` — run lifecycle + base epoch
- `commits` — idempotent commit request/response log
- `entity_versions` — versioned decisions/facts
- `sources` / `source_entity_map` — Meko source to version mapping
- `run_reads` — read set
- `artifacts` — committed outputs (file+git ref)
- `lineage_edges` — causal graph
- `invalidations` — reviewer invalidation records
- `audit_events` — timeline/audit
- `publish_outbox` — reliable Meko publication

## Safety properties

- **No stale write:** stale expected/depended versions are rejected.
- **No partial write:** conflict path does not write versions/artifacts.
- **Idempotent mutations:** run/commit/invalidation.
- **Auditable:** every key action writes an audit event; report endpoint aggregates.
- **Deterministic conflict rule:** version/epoch checks decide; no LLM in the commit path.

## Known limits (MVP)

- No automatic code rewrite/replay.
- No semantic contradiction detection (version-based OCC only).
- No atomic transaction across Meko + YugabyteDB + Git/CI.
- No production auth beyond datapack/agent identifiers.
- Meko live API shapes are isolated behind `meko/client.py` and marked `[VERIFY]`.
