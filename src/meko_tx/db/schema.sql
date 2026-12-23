-- Meko-Tx canonical schema (YugabyteDB / PostgreSQL compatible).
-- Source of truth: v3 functional spec, with minimal operational indexes.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS datapack_state (
  datapack_id TEXT PRIMARY KEY,
  current_epoch BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS entity_keys (
  datapack_id TEXT NOT NULL REFERENCES datapack_state,
  entity_key TEXT NOT NULL,
  description TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (datapack_id, entity_key)
);

CREATE TABLE IF NOT EXISTS agent_runs (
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
CREATE TABLE IF NOT EXISTS commits (
  commit_id UUID PRIMARY KEY,
  datapack_id TEXT NOT NULL,
  tx_id UUID NOT NULL REFERENCES agent_runs,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  response JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (datapack_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS entity_versions (
  version_id UUID PRIMARY KEY,
  datapack_id TEXT NOT NULL,
  entity_key TEXT NOT NULL,
  content_summary TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('ACTIVE','SUPERSEDED','QUARANTINED')),
  created_epoch BIGINT NOT NULL,
  supersedes_version_id UUID REFERENCES entity_versions,
  commit_id UUID REFERENCES commits,   -- NULL for seed data
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  FOREIGN KEY (datapack_id, entity_key) REFERENCES entity_keys
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_version
  ON entity_versions (datapack_id, entity_key) WHERE status = 'ACTIVE';

CREATE TABLE IF NOT EXISTS sources (
  datapack_id TEXT NOT NULL,
  source_type TEXT NOT NULL CHECK (source_type IN ('MEMORY','DOCUMENT','MESSAGE')),
  source_id TEXT NOT NULL,
  title TEXT,
  uri TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (datapack_id, source_type, source_id)
);

CREATE TABLE IF NOT EXISTS source_entity_map (
  datapack_id TEXT NOT NULL,
  source_type TEXT NOT NULL,
  source_id TEXT NOT NULL,
  version_id UUID NOT NULL REFERENCES entity_versions,
  PRIMARY KEY (datapack_id, source_type, source_id, version_id),
  FOREIGN KEY (datapack_id, source_type, source_id) REFERENCES sources
);

CREATE TABLE IF NOT EXISTS run_reads (
  tx_id UUID NOT NULL REFERENCES agent_runs,
  datapack_id TEXT NOT NULL,
  source_type TEXT NOT NULL,
  source_id TEXT NOT NULL,
  retrieved_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tx_id, source_type, source_id),
  FOREIGN KEY (datapack_id, source_type, source_id) REFERENCES sources
);

CREATE TABLE IF NOT EXISTS artifacts (
  artifact_id UUID PRIMARY KEY,
  commit_id UUID NOT NULL REFERENCES commits,
  external_ref TEXT NOT NULL,          -- file path and Git commit
  content_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('ACTIVE','STALE')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS lineage_edges (
  source_type TEXT NOT NULL CHECK (source_type IN ('ENTITY_VERSION','ARTIFACT')),
  source_id UUID NOT NULL,
  target_type TEXT NOT NULL CHECK (target_type IN ('ENTITY_VERSION','ARTIFACT')),
  target_id UUID NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (source_type, source_id, target_type, target_id)
);

CREATE TABLE IF NOT EXISTS invalidations (
  invalidation_id UUID PRIMARY KEY,
  version_id UUID NOT NULL REFERENCES entity_versions,
  actor TEXT NOT NULL,
  reason TEXT NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit_events (
  event_id UUID PRIMARY KEY,
  datapack_id TEXT NOT NULL,
  tx_id UUID REFERENCES agent_runs,    -- NULL for reviewer actions
  actor TEXT NOT NULL,
  event_type TEXT NOT NULL,
  details JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS publish_outbox (
  event_id UUID PRIMARY KEY,
  commit_id UUID REFERENCES commits,
  invalidation_id UUID REFERENCES invalidations,
  payload JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('PENDING','PUBLISHED','FAILED')),
  attempt_count INT NOT NULL DEFAULT 0,
  meko_source_id TEXT,
  last_error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ,
  CHECK ((commit_id IS NULL) <> (invalidation_id IS NULL))
);

-- Operational indexes (do not alter spec semantics).
CREATE INDEX IF NOT EXISTS idx_runs_datapack ON agent_runs (datapack_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_commits_tx ON commits (tx_id);
CREATE INDEX IF NOT EXISTS idx_entity_versions_lookup
  ON entity_versions (datapack_id, entity_key, created_epoch DESC);
CREATE INDEX IF NOT EXISTS idx_source_entity_map_source
  ON source_entity_map (datapack_id, source_type, source_id);
CREATE INDEX IF NOT EXISTS idx_run_reads_run ON run_reads (tx_id);
CREATE INDEX IF NOT EXISTS idx_artifacts_commit ON artifacts (commit_id);
CREATE INDEX IF NOT EXISTS idx_lineage_source ON lineage_edges (source_type, source_id);
CREATE INDEX IF NOT EXISTS idx_lineage_target ON lineage_edges (target_type, target_id);
CREATE INDEX IF NOT EXISTS idx_audit_datapack ON audit_events (datapack_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_outbox_status ON publish_outbox (status, created_at);
