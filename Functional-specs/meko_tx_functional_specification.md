# Meko-Tx: Functional Specification (v3)

**Tagline:** When a decision changes, see which agent work is now wrong.
**Hackathon:** ContextCon: Remember Everything (YugabyteDB / Meko)
**Theme:** 01, Coding agents and ADLC (auditability is a supporting strength)
**Deadline:** 17 January 2027, 11:59 PM PT

> This is a build plan. Meko behaviour marked **[VERIFY]** must be confirmed in the integration spike. Targets are not results.

## 1. Problem and promise

Coding agents work in separate sessions on coupled code. One builds on a decision that another later changes. Shared memory helps agents find context, but does not by itself show which work now rests on an outdated premise.

Meko-Tx:

1. records which shared context each agent relied on;
2. rejects a shared-context commit that depends on an outdated version;
3. flags earlier work that depended on a rejected premise; and
4. publishes a corrective lesson to Meko that the next agent retrieves and follows.

**User:** a developer or reviewer coordinating several coding agents on one repository and one Meko datapack.

## 2. Scope

**Build**

- One datapack, one synthetic `payments-platform` repo, two real coding clients (for example Claude Code and Cursor) **[VERIFY access]**.
- Meko-Tx MCP tools: start run, search, commit, invalidate, report.
- One timeline page showing runs, sources, conflicts, publication status and impact.
- A deterministic race test.

**Stretch, only after the core demo works**

- Meko self-learning verification.
- Checkpoints and resume packages.

**Not building**

- Automatic code rewriting or replay.
- Semantic contradiction detection.
- Atomic transactions across Meko, YugabyteDB, Git or CI.
- Production identity or permissions.
- Token-savings study.

**Limit of the guarantee:** Meko-Tx blocks stale commits to shared context. It does not stop an agent editing local files. Only context retrieved or declared through Meko-Tx is tracked.

## 3. Architecture

```text
Coding client A        Coding client B
        \                  /
         Meko-Tx MCP tools ---- Timeline page
          /              \
   Meko (MCP)          YugabyteDB
   context search,     runs, versions, source map,
   memories, shared    lineage, invalidations,
   knowledge, traces   audit, outbox
```

- **Meko** holds shared context and lessons, and records how they were retrieved.
- **YugabyteDB** is the authority for version order, commit status and lineage.
- Agents are instructed to search and commit through Meko-Tx. A direct Meko search is not tracked.

## 4. Source-to-entity mapping

An `entity_key` names one thing that can conflict, such as `api:auth/token-format`.

1. Allowed keys are listed in a project registry.
2. When an agent publishes a decision or lesson, it supplies the keys. The API rejects unregistered keys.
3. The mapping from Meko source ID to keys is stored in YugabyteDB, so it does not depend on Meko metadata support.
4. A source with no mapping is labelled `UNMAPPED`. The agent or reviewer can assign keys. A commit that depends on an unmapped source is rejected.
5. Keys are never inferred from text similarity.

A source can be a memory, knowledge document or conversation message, and can map to several keys.

## 5. Data model

```sql
CREATE TABLE datapack_state (
  datapack_id TEXT PRIMARY KEY,
  current_epoch BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE entity_keys (
  datapack_id TEXT NOT NULL REFERENCES datapack_state,
  entity_key TEXT NOT NULL,
  PRIMARY KEY (datapack_id, entity_key)
);

CREATE TABLE agent_runs (
  tx_id UUID PRIMARY KEY,
  datapack_id TEXT NOT NULL REFERENCES datapack_state,
  agent_id TEXT NOT NULL,
  base_epoch BIGINT NOT NULL,
  status TEXT NOT NULL CHECK (status IN
    ('RUNNING','COMMITTED','CONFLICTED','TAINTED','ABORTED')),
  idempotency_key TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (datapack_id, idempotency_key)
);

-- One row per commit request, however many entities it writes.
CREATE TABLE commits (
  commit_id UUID PRIMARY KEY,
  datapack_id TEXT NOT NULL,
  tx_id UUID NOT NULL REFERENCES agent_runs,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  response JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (datapack_id, idempotency_key)
);

CREATE TABLE entity_versions (
  version_id UUID PRIMARY KEY,
  datapack_id TEXT NOT NULL,
  entity_key TEXT NOT NULL,
  content_summary TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('ACTIVE','SUPERSEDED','QUARANTINED')),
  created_epoch BIGINT NOT NULL,
  supersedes_version_id UUID REFERENCES entity_versions,
  commit_id UUID REFERENCES commits,   -- NULL for seed data
  FOREIGN KEY (datapack_id, entity_key) REFERENCES entity_keys
);
CREATE UNIQUE INDEX one_active_version
  ON entity_versions (datapack_id, entity_key) WHERE status = 'ACTIVE';

CREATE TABLE sources (
  datapack_id TEXT NOT NULL,
  source_type TEXT NOT NULL CHECK (source_type IN ('MEMORY','DOCUMENT','MESSAGE')),
  source_id TEXT NOT NULL,
  PRIMARY KEY (datapack_id, source_type, source_id)
);

CREATE TABLE source_entity_map (
  datapack_id TEXT NOT NULL,
  source_type TEXT NOT NULL,
  source_id TEXT NOT NULL,
  version_id UUID NOT NULL REFERENCES entity_versions,
  PRIMARY KEY (datapack_id, source_type, source_id, version_id),
  FOREIGN KEY (datapack_id, source_type, source_id) REFERENCES sources
);

CREATE TABLE run_reads (
  tx_id UUID NOT NULL REFERENCES agent_runs,
  datapack_id TEXT NOT NULL,
  source_type TEXT NOT NULL,
  source_id TEXT NOT NULL,
  retrieved_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tx_id, source_type, source_id),
  FOREIGN KEY (datapack_id, source_type, source_id) REFERENCES sources
);

CREATE TABLE artifacts (
  artifact_id UUID PRIMARY KEY,
  commit_id UUID NOT NULL REFERENCES commits,
  external_ref TEXT NOT NULL,          -- file path and Git commit
  content_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('ACTIVE','STALE'))
);

CREATE TABLE lineage_edges (
  source_type TEXT NOT NULL CHECK (source_type IN ('ENTITY_VERSION','ARTIFACT')),
  source_id UUID NOT NULL,
  target_type TEXT NOT NULL CHECK (target_type IN ('ENTITY_VERSION','ARTIFACT')),
  target_id UUID NOT NULL,
  PRIMARY KEY (source_type, source_id, target_type, target_id)
);

CREATE TABLE invalidations (
  invalidation_id UUID PRIMARY KEY,
  version_id UUID NOT NULL REFERENCES entity_versions,
  actor TEXT NOT NULL,
  reason TEXT NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE audit_events (
  event_id UUID PRIMARY KEY,
  datapack_id TEXT NOT NULL,
  tx_id UUID REFERENCES agent_runs,    -- NULL for reviewer actions
  actor TEXT NOT NULL,
  event_type TEXT NOT NULL,
  details JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE publish_outbox (
  event_id UUID PRIMARY KEY,
  commit_id UUID REFERENCES commits,
  invalidation_id UUID REFERENCES invalidations,
  payload JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('PENDING','PUBLISHED','FAILED')),
  attempt_count INT NOT NULL DEFAULT 0,
  meko_source_id TEXT,
  last_error TEXT,
  CHECK ((commit_id IS NULL) <> (invalidation_id IS NULL))
);
```

## 6. Functional requirements

### FR-1: Start a run
Creates a run and records the current epoch. The same idempotency key returns the same run.

### FR-2: Search
Calls Meko `context_search`. Records every returned source against the run. Returns each source with its ID, mapped entity keys, version IDs and whether those versions are still current. Outdated versions are labelled, not hidden.

### FR-3: Commit
Input: idempotency key, expected version for each key written (none for a new key), versions depended on, and artifact descriptors.

In one serializable transaction:

1. If the idempotency key exists with the same request hash, return the stored response. A different hash is an error.
2. Lock the datapack row. Require a `RUNNING` run.
3. Require every expected and depended-on version to be `ACTIVE`, and every depended-on version to come from the run's reads.
4. On failure, write no versions or artifacts. Store the response, set the run to `CONFLICTED`, log it, and return 409 with expected and current versions.
5. On success, advance the epoch, write versions, artifacts and lineage edges, and queue publication.

No LLM decides whether a conflict is safe.

### FR-4: Publish to Meko
A worker publishes each outbox item and stores the returned Meko ID and its version mapping. Until then the timeline shows `pending`. Include the outbox event ID in the content and search for it before retrying, to limit duplicates **[VERIFY]**.

### FR-5: Invalidate and show impact
A reviewer can invalidate an `ACTIVE` or `SUPERSEDED` version with a reason. In one transaction:

1. record the invalidation and set the version to `QUARANTINED`;
2. follow lineage edges, with cycle protection, and mark dependent artifacts `STALE`;
3. mark runs that read or depended on the version `TAINTED`; and
4. queue a corrective lesson.

The report lists what changed, why, the evidence IDs, each affected item with its path, and any unmapped sources.

### FR-6: Corrective lesson
The lesson states the rejected premise, its source ID, the correction, the reason, scope and entity key. A stable curator identity writes it as a **new** memory. The original stays as historical evidence.

If the clients use different accounts, promote the lesson to shared knowledge and confirm the second account can retrieve it. Meko documents promotion as one-way, and memory updates as limited to the original writer's agent ID.

## 7. Demo (under five minutes)

Seed decision **v1: auth uses JWT**.

| Step | Action | What the judge sees |
|---|---|---|
| 1 | Client A, run 1, reads v1, writes JWT middleware and commits | Real code, with its link to v1 |
| 2 | Client A, run 2, reads v1 and starts refresh-token handling | A second run holding v1 |
| 3 | Client B changes the decision to **v2: opaque OAuth tokens** and commits | New version and code diff |
| 4 | Client A, run 2, tries to commit | 409: expected v1, current v2 |
| 5 | Reviewer invalidates v1 with a reason | Middleware from step 1 turns `STALE` |
| 6 | A **fresh** Client A session searches, retrieves the lesson and fixes the middleware | Lesson ID, Meko trace and corrected code |

Open with the problem in 20 seconds. End on the impact report next to the fixed code.

## 8. Tests and targets

| Test | Target |
|---|---|
| Stale commit race, repeated 50 times | All stale commits blocked, no partial writes |
| Commits on unrelated keys | No false conflicts |
| One commit writing two keys, then retried | One commit, two versions, no duplicates |
| Invalidation against a known lineage | Every declared dependency found, nothing unrelated |
| Lesson retrieval from a fresh session, 10 runs | Report how often it is retrieved and followed |
| Unfamiliar reviewer reads the report | Explains what changed and what is affected within 2 minutes |

Report actual counts, including failures.

## 9. Build plan

| Dates | Work | Exit check |
|---|---|---|
| 23–24 Dec | Meko spike | A lesson written by one client is retrieved by the other. IDs, traces, promotion and limits recorded |
| 25–31 Dec | Runs, search, mapping, commit, outbox | One end-to-end commit appears in Meko |
| 1–6 Jan | Invalidation, impact report, corrective lesson | Demo steps 1–6 work by script |
| 7–10 Jan | Timeline page and race tests | Clean setup works from the README |
| 11–13 Jan | Record video, finish documentation | Submit a complete first version |
| 14–17 Jan | Buffer and stretch items | Final submission |

**If the spike fails:** if clients cannot share a lesson, or no usable source IDs come back, change the design before writing the transaction layer.
