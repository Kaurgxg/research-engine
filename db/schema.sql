CREATE EXTENSION IF NOT EXISTS vector;

-- A run = one research question with a budget. Usage counters are enforced by the orchestrator.
CREATE TABLE IF NOT EXISTS runs (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  question text NOT NULL,
  status text NOT NULL DEFAULT 'running'
    CHECK (status IN ('running','succeeded','partial','failed','cancelled')),
  budget jsonb NOT NULL DEFAULT '{}',
  usage jsonb NOT NULL DEFAULT '{}',
  config_version text NOT NULL DEFAULT 'v0',
  error text,
  created_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz
);

-- Task DAG. Claimed by workers with FOR UPDATE SKIP LOCKED.
CREATE TABLE IF NOT EXISTS tasks (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  run_id uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  key text NOT NULL,
  type text NOT NULL,
  depends_on uuid[] NOT NULL DEFAULT '{}',
  status text NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending','running','succeeded','failed','skipped')),
  optional boolean NOT NULL DEFAULT false,
  allow_failed_deps boolean NOT NULL DEFAULT false,  -- join tasks may proceed with partial upstream results
  attempts int NOT NULL DEFAULT 0,
  max_attempts int NOT NULL DEFAULT 3,
  available_at timestamptz NOT NULL DEFAULT now(),   -- backoff: not claimable before this
  locked_by text,
  locked_at timestamptz,
  input jsonb NOT NULL DEFAULT '{}',
  output jsonb,
  last_error text,
  created_at timestamptz NOT NULL DEFAULT now(),
  started_at timestamptz,
  finished_at timestamptz,
  UNIQUE (run_id, key)
);
CREATE INDEX IF NOT EXISTS tasks_claim_idx ON tasks (status, available_at);

-- Append-only trace: every state change and tool call.
CREATE TABLE IF NOT EXISTS task_events (
  id bigserial PRIMARY KEY,
  run_id uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  task_id uuid REFERENCES tasks(id) ON DELETE CASCADE,
  ts timestamptz NOT NULL DEFAULT now(),
  kind text NOT NULL,
  payload jsonb NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS task_events_run_idx ON task_events (run_id, id);

-- Every LLM call, doubling as the response cache (keyed by cache_key).
CREATE TABLE IF NOT EXISTS llm_calls (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  run_id uuid REFERENCES runs(id) ON DELETE CASCADE,
  task_id uuid REFERENCES tasks(id) ON DELETE SET NULL,
  provider text NOT NULL,
  model text NOT NULL,
  schema_name text,
  cache_key text NOT NULL,
  system text,
  prompt text,
  raw_output text,
  input_tokens int, output_tokens int, latency_ms int,
  cached boolean NOT NULL DEFAULT false,
  error text,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS llm_calls_cache_idx ON llm_calls (cache_key);

CREATE TABLE IF NOT EXISTS http_cache (
  url text PRIMARY KEY,
  content_hash text NOT NULL,
  body text NOT NULL,
  fetched_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sources (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  run_id uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  url text NOT NULL,
  domain text NOT NULL,
  title text,
  source_type text NOT NULL,           -- official | analyst | blog | other
  reliability real NOT NULL,           -- deterministic rule-based score, 0..1
  content_hash text,
  status text NOT NULL DEFAULT 'discovered',
  fetched_at timestamptz,
  UNIQUE (run_id, url)
);

CREATE TABLE IF NOT EXISTS chunks (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  source_id uuid NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
  position int NOT NULL,
  text text NOT NULL,
  embedding vector(384),               -- filled in phase 3 (bge-small / MiniLM)
  tsv tsvector GENERATED ALWAYS AS (to_tsvector('english', text)) STORED,
  UNIQUE (source_id, position)
);
CREATE INDEX IF NOT EXISTS chunks_tsv_idx ON chunks USING gin (tsv);
CREATE INDEX IF NOT EXISTS chunks_emb_idx ON chunks USING hnsw (embedding vector_cosine_ops);

-- Claims are structured data, so contradiction detection is a query, not vibes.
CREATE TABLE IF NOT EXISTS claims (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  run_id uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  task_id uuid REFERENCES tasks(id) ON DELETE CASCADE,
  subtask_key text,
  entity text NOT NULL,
  attribute text NOT NULL,
  value text NOT NULL,
  unit text,
  as_of date,
  confidence real,
  -- extracted -> (rejected | supported) -> (verified | contested | unsupported)
  status text NOT NULL DEFAULT 'extracted'
    CHECK (status IN ('extracted','rejected','supported','verified','contested','unsupported'))
);
CREATE INDEX IF NOT EXISTS claims_group_idx ON claims (run_id, entity, attribute);

CREATE TABLE IF NOT EXISTS evidence_links (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  claim_id uuid NOT NULL REFERENCES claims(id) ON DELETE CASCADE,
  chunk_id uuid NOT NULL REFERENCES chunks(id) ON DELETE CASCADE,
  quote text NOT NULL,
  relation text NOT NULL DEFAULT 'supports' CHECK (relation IN ('supports','contradicts')),
  verified boolean NOT NULL DEFAULT false,
  verification_note text
);

CREATE TABLE IF NOT EXISTS contradictions (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  run_id uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  claim_a uuid NOT NULL REFERENCES claims(id) ON DELETE CASCADE,
  claim_b uuid NOT NULL REFERENCES claims(id) ON DELETE CASCADE,
  kind text NOT NULL,
  resolution text
);

CREATE TABLE IF NOT EXISTS report_sections (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  run_id uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  position int NOT NULL,
  heading text NOT NULL,
  paragraphs jsonb NOT NULL,           -- [{text, claim_ids}]
  claim_ids uuid[] NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS eval_cases (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  question text NOT NULL,
  expected jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS eval_results (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  case_id uuid NOT NULL REFERENCES eval_cases(id) ON DELETE CASCADE,
  run_id uuid REFERENCES runs(id) ON DELETE SET NULL,
  metrics jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------------------------------------------
-- Stage 1: lease ownership. Appended as a guarded migration so existing databases upgrade on startup.
-- The DO block checks the catalog first, so an up-to-date database never takes ALTER TABLE's ACCESS EXCLUSIVE lock
-- (which would queue behind running transactions and stall every worker at start-up).
-- KNOWN LIMITATION: this file is re-executed on every start and has no version tracking. See README
-- "Schema migrations" for what that cannot express and what to replace it with.
-- ---------------------------------------------------------------------------------------------------------------
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                 WHERE table_schema = current_schema() AND table_name = 'tasks' AND column_name = 'lease_token') THEN
    ALTER TABLE tasks ADD COLUMN lease_token uuid;      -- fencing token: fresh per claim, NULL when not owned
  END IF;
  IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                 WHERE table_schema = current_schema() AND table_name = 'tasks' AND column_name = 'heartbeat_at') THEN
    ALTER TABLE tasks ADD COLUMN heartbeat_at timestamptz;   -- last proof of life from the owner
  END IF;
END $$;
