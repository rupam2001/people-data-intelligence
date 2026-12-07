-- METADATA storage ([metadata] in config.toml): pipeline bookkeeping + audit
-- runs automatically when the postgres container starts first time
-- (if you change it: docker compose down -v && docker compose up -d)

CREATE EXTENSION IF NOT EXISTS vector;

-- metadata.* tables (crawl_runs, source_tables, column_mappings, column_mappings_staging)
-- are created by src/crawler.py on first use - see DDL there

-- one row per file that arrived (written by the `land` step).
-- "landed" only means the untouched copy is stored. every later step sets its own *_at column
-- when it has fully processed the file, so a failed run is picked up again by that step only.
CREATE TABLE IF NOT EXISTS raw_files (
    file_id      SERIAL PRIMARY KEY,
    dataset      TEXT NOT NULL,          -- input folder name
    provider     TEXT NOT NULL,          -- file name without extension, e.g. provider_a
    delivery     TEXT NOT NULL,          -- 'base' or the subfolder it came in, e.g. updates
    file_name    TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    size_bytes   BIGINT NOT NULL,
    stored_at    TEXT NOT NULL,          -- s3://raw/... or a local path
    landed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    cleaned_at   TIMESTAMPTZ,            -- set by clean
    enriched_at  TIMESTAMPTZ,            -- set by enrich
    UNIQUE (dataset, sha256)
);
ALTER TABLE raw_files ADD COLUMN IF NOT EXISTS merged_at TIMESTAMPTZ;  -- set by merge (for all files of a provider)
ALTER TABLE raw_files ADD COLUMN IF NOT EXISTS normalized_at TIMESTAMPTZ;  -- set by normalize (per provider)
ALTER TABLE raw_files ADD COLUMN IF NOT EXISTS resolved_at TIMESTAMPTZ;  -- set by resolve (whole dataset)
ALTER TABLE raw_files ADD COLUMN IF NOT EXISTS profiled_at TIMESTAMPTZ;  -- set by profiles (whole dataset)
ALTER TABLE raw_files ADD COLUMN IF NOT EXISTS embedded_at TIMESTAMPTZ;  -- set by embed (whole dataset)
ALTER TABLE raw_files ADD COLUMN IF NOT EXISTS published_at TIMESTAMPTZ;  -- set by publish (whole dataset)

-- freshness per provider (src/freshness.py): one row each time merge builds a provider's current records.
-- append only, so you can see how a provider's data moved over deliveries. the newest row per provider = now
CREATE TABLE IF NOT EXISTS provider_freshness (
    id             BIGSERIAL PRIMARY KEY,
    dataset        TEXT NOT NULL,
    provider       TEXT NOT NULL,
    merged_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    records        INT NOT NULL,           -- current records after this merge
    newest_record  TIMESTAMPTZ,            -- max updated_at of the current records: how recent the data is
    oldest_record  TIMESTAMPTZ,
    no_date        INT NOT NULL,           -- current records without an updated_at
    files          INT NOT NULL,           -- landed files of the provider (base + updates ...)
    deliveries     TEXT[] NOT NULL,        -- e.g. {base,updates}
    last_landed_at TIMESTAMPTZ,            -- when its newest file arrived
    new            INT NOT NULL,           -- vs the previous merge: records that weren't there
    changed        INT NOT NULL,           --   same record, different content
    removed        INT NOT NULL,           --   gone (deleted = true won)
    unchanged      INT NOT NULL,
    deletes        INT NOT NULL,           -- records whose newest version is a delete (in all its files)
    late_ignored   INT NOT NULL,           -- update rows older than what we kept: never overwrite newer data
    older_versions INT NOT NULL            -- re-sent / superseded rows dropped
);
CREATE INDEX IF NOT EXISTS provider_freshness_latest ON provider_freshness (dataset, provider, merged_at DESC);

-- dead letters (rows / files a step couldn't process) are stored through the datastore like the steps'
-- own data (parquet in minio/local, or postgres stage.dead_letter) - see src/deadletter.py

-- latest version of each record. PK (provider, record_id)
-- TODO: source_records (payload jsonb, content_hash, updated_at, deleted, ...)
-- TODO: source_record_history  -- keep all versions incl late ones

-- one row per extracted field (value, source_text, confidence, model, prompt_version, input_hash)
-- TODO: extractions

-- human review
-- TODO: review_queue, review_decisions

-- normalisation lookups
-- TODO: companies, company_aliases, titles

-- entity resolution. links are append only (link/unlink events) so merges can be undone
-- TODO: persons, link_events, cannot_link

-- the final results (persons, person_facts, embeddings) are NOT here: they go to the [destination] storage,
-- see sql/destination.sql and src/destination.py

-- agent corrections, need approval
-- TODO: correction_proposals

-- every llm call, for cost tracking + the spending limit (src/cost.py). cached = answered from llm_cache: cost 0,
-- saved_usd = what it would have cost. append only
CREATE TABLE IF NOT EXISTS llm_calls (
    id              BIGSERIAL PRIMARY KEY,
    at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    task            TEXT,            -- enrichment / schema_mapping
    provider        TEXT,            -- gemini / openai / lmstudio
    model           TEXT,
    prompt_version  TEXT,
    dataset         TEXT,
    source_provider TEXT,            -- provider_a / b / c (the data provider, not the LLM one)
    records         INT,             -- records in this call (enrich batches)
    tokens_in       INT,
    tokens_out      INT,
    cost_usd        NUMERIC(12, 8) NOT NULL DEFAULT 0,
    saved_usd       NUMERIC(12, 8) NOT NULL DEFAULT 0,
    seconds         REAL,
    cached          BOOLEAN NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS llm_calls_at ON llm_calls (at);
CREATE INDEX IF NOT EXISTS llm_calls_dataset ON llm_calls (dataset, at);

-- llm answers, so a rerun / unchanged record doesn't call the model again (src/enrich/llm_client.py)
-- key = sha256 of (model, prompt_version, the whole prompt)
CREATE TABLE IF NOT EXISTS llm_cache (
    key            TEXT PRIMARY KEY,
    task           TEXT NOT NULL,
    model          TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    response       TEXT NOT NULL,
    tokens_in      INT,
    tokens_out     INT,
    seconds        REAL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE llm_cache ADD COLUMN IF NOT EXISTS provider TEXT;  -- lmstudio / openai / gemini

-- evaluation results (src/evaluate): every scoring of a pipeline run (kind 'run': python -m src.evaluate <dataset>,
-- the DAG's evaluate branch) and of the code on the gold sets (kind 'gate': python run_eval.py --save).
-- append only: the history shows when a score moved
CREATE TABLE IF NOT EXISTS eval_runs (
    id          BIGSERIAL PRIMARY KEY,
    kind        TEXT NOT NULL,              -- run / gate
    dataset     TEXT,                       -- null for the gate
    at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    scores      JSONB NOT NULL,             -- mapping / extraction / matching, see src/evaluate/scoring.py
    summary     JSONB,                      -- the headline numbers, for lists and the DAG viewer
    passed      BOOLEAN,                    -- gate: no regression. run: null (a report)
    note        TEXT
);
CREATE INDEX IF NOT EXISTS eval_runs_dataset ON eval_runs (dataset, at DESC);

-- the human review queue (src/review.py). enrich raises value items, resolve match items; a reviewer decides;
-- enrich / resolve apply decisions every run. one row per (record + field / skill) or pair, with its history
CREATE TABLE IF NOT EXISTS review_queue (
    id              BIGSERIAL PRIMARY KEY,
    dataset         TEXT NOT NULL,
    kind            TEXT NOT NULL CHECK (kind IN ('value', 'match')),
    reason          TEXT NOT NULL,          -- low_confidence / suspicious_text / llm_failed / unsure / refused
    provider        TEXT NOT NULL,
    record_id       TEXT NOT NULL,
    item_key        TEXT NOT NULL,          -- the field ("skills:<skill>" for a skill), "match" for a pair
    field           TEXT NOT NULL DEFAULT '',
    other_provider  TEXT NOT NULL DEFAULT '',   -- match: the second record
    other_record_id TEXT NOT NULL DEFAULT '',
    value           TEXT,                   -- what the pipeline produced (match: the score)
    source_text     TEXT,                   -- its quote (match: why the matcher was unsure)
    confidence      REAL,
    input_hash      TEXT,                   -- the input it was raised on: a decision on another input isn't applied
    status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'gone', 'accepted', 'rejected', 'edited', 'same', 'different')),
    decided_value   TEXT,                   -- edit: the right value
    decided_quote   TEXT,
    reviewed_by     TEXT,
    reviewed_at     TIMESTAMPTZ,
    note            TEXT,
    needs_apply     BOOLEAN NOT NULL DEFAULT false,  -- decided / reopened, not applied by a step yet
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    history         JSONB NOT NULL DEFAULT '[]',
    UNIQUE (dataset, kind, provider, record_id, item_key, other_provider, other_record_id)
);
CREATE INDEX IF NOT EXISTS review_queue_open ON review_queue (dataset, status);
