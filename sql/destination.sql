-- DESTINATION storage ([destination] in config.toml): the final results that search, the MCP server and reports use.
-- {schema} is replaced with [destination] schema (default "serving") by src/destination.py.
-- written only by the publish step, one dataset at a time in one transaction.

CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA IF NOT EXISTS {schema};

-- one finished profile per person (src/pipeline/profiles.py)
CREATE TABLE IF NOT EXISTS {schema}.persons (
    person_id        TEXT PRIMARY KEY,           -- from resolve, unique over all datasets
    dataset          TEXT NOT NULL,
    name             TEXT,
    email            TEXT,                       -- primary; all of them are in person_facts
    phone            TEXT,
    location         TEXT,
    company          TEXT,
    title            TEXT,
    seniority        TEXT,
    years_experience INT,
    skills           TEXT[] NOT NULL DEFAULT '{}',
    summary          TEXT,                       -- free text of the newest record that has one (for search / embed)
    providers        TEXT[] NOT NULL,
    record_count     INT NOT NULL,
    conflicts        TEXT[] NOT NULL DEFAULT '{}',  -- fields where the records disagree
    last_updated     TIMESTAMPTZ,                -- newest updated_at of its records
    published_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS persons_dataset ON {schema}.persons (dataset);
CREATE INDEX IF NOT EXISTS persons_location ON {schema}.persons (location);
CREATE INDEX IF NOT EXISTS persons_seniority ON {schema}.persons (seniority);
CREATE INDEX IF NOT EXISTS persons_skills ON {schema}.persons USING gin (skills);
-- keyword search (src/search/search.py): the same text the embed step uses (no name / email / phone), set by publish
ALTER TABLE {schema}.persons ADD COLUMN IF NOT EXISTS search_text TEXT;
ALTER TABLE {schema}.persons ADD COLUMN IF NOT EXISTS search_skills TEXT;   -- skills as text (arrays can't be in the expression)
-- title words weigh most (A), skills next (B), the rest (D). (search_tsv was the first version, without weights)
ALTER TABLE {schema}.persons DROP COLUMN IF EXISTS search_tsv;
ALTER TABLE {schema}.persons ADD COLUMN IF NOT EXISTS search_doc tsvector GENERATED ALWAYS AS (
    setweight(to_tsvector('english', coalesce(title, '')), 'A') ||
    setweight(to_tsvector('english', coalesce(search_skills, '')), 'B') ||
    setweight(to_tsvector('english', coalesce(search_text, '')), 'D')) STORED;
CREATE INDEX IF NOT EXISTS persons_search_doc ON {schema}.persons USING gin (search_doc);

-- one row per person + field + value + source record. is_primary = the value shown in persons
CREATE TABLE IF NOT EXISTS {schema}.person_facts (
    id               BIGSERIAL PRIMARY KEY,
    person_id        TEXT NOT NULL REFERENCES {schema}.persons(person_id) ON DELETE CASCADE,
    field            TEXT NOT NULL,
    value            TEXT NOT NULL,              -- normalized
    raw_value        TEXT,                       -- as enrich found it (before normalize)
    is_primary       BOOLEAN NOT NULL,
    source_provider  TEXT NOT NULL,
    source_record_id TEXT NOT NULL,
    source_text      TEXT,                       -- the words it was read from
    method           TEXT,                       -- source / rules / llm
    confidence       REAL,
    model            TEXT,
    prompt_version   TEXT,
    record_updated_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS person_facts_person ON {schema}.person_facts (person_id);
CREATE INDEX IF NOT EXISTS person_facts_record ON {schema}.person_facts (source_provider, source_record_id);

-- one vector per person (src/pipeline/embed.py). no fixed size: it depends on the embedding model (384 / 768 / 1536),
-- so a search must only compare vectors of the same model. no ANN index: exact search is instant at this size
-- (an HNSW index needs a fixed size - add one per model when there are 100k+ people)
CREATE TABLE IF NOT EXISTS {schema}.person_embeddings (
    person_id   TEXT PRIMARY KEY REFERENCES {schema}.persons(person_id) ON DELETE CASCADE,
    model       TEXT NOT NULL,               -- provider:model, e.g. local:BAAI/bge-small-en-v1.5
    dims        INT NOT NULL,
    text        TEXT NOT NULL,               -- what was embedded
    embedding   vector NOT NULL               -- unit length: cosine distance <=> = 1 - dot product
);
CREATE INDEX IF NOT EXISTS person_embeddings_model ON {schema}.person_embeddings (model);

-- which person each source record belongs to (resolve). matches.csv = provider, record_id, person_id of one dataset
-- (python -m src.export_local). not tied to persons by a foreign key: it's replaced together with them by publish
CREATE TABLE IF NOT EXISTS {schema}.matches (
    dataset          TEXT NOT NULL,
    provider         TEXT NOT NULL,
    record_id        TEXT NOT NULL,
    person_id        TEXT NOT NULL,
    method           TEXT NOT NULL,              -- how resolve linked it: model / rules (manual later)
    score            REAL,                       -- best matching pair score of the record; null = alone in its person
    raw_file_id      INT,                        -- the delivered file + line the current version came from
    row_no           INT,
    published_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, provider, record_id)
);
CREATE INDEX IF NOT EXISTS matches_person ON {schema}.matches (person_id);

-- every value enrich found, per source record (before records are combined into persons). enriched.jsonl comes
-- from here. one row per record + field (skills: one row per skill). a field the source doesn't support has no row
CREATE TABLE IF NOT EXISTS {schema}.enriched_fields (
    dataset          TEXT NOT NULL,
    provider         TEXT NOT NULL,
    record_id        TEXT NOT NULL,
    field            TEXT NOT NULL,              -- name / city / company / title / seniority / years_experience / skills ...
    value            TEXT,                       -- as extracted; null when status = unsupported
    normalized_value TEXT,                       -- after normalize (city / company / title / name), if it has one
    source_text      TEXT,                       -- the exact words the value was read from
    method           TEXT NOT NULL,              -- source (a mapped column) / rules / llm
    confidence       REAL,
    model            TEXT NOT NULL,              -- the llm model, or "rules" / "source" for values that used none
    prompt_version   TEXT NOT NULL,              -- the prompt, or the rules / mapping version
    status           TEXT NOT NULL,              -- ok / unsupported (grounding check failed -> value dropped)
    rejected_value   TEXT,                       -- what the extractor said when unsupported
    problem          TEXT,
    published_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS enriched_fields_record ON {schema}.enriched_fields (dataset, provider, record_id);

-- freshness of each provider's data as served (src/freshness.py, copied by publish): what the API / MCP report
CREATE TABLE IF NOT EXISTS {schema}.provider_freshness (
    dataset        TEXT NOT NULL,
    provider       TEXT NOT NULL,
    records        INT NOT NULL,
    newest_record  TIMESTAMPTZ,
    oldest_record  TIMESTAMPTZ,
    no_date        INT NOT NULL,
    files          INT NOT NULL,
    deliveries     TEXT[] NOT NULL,
    last_landed_at TIMESTAMPTZ,
    merged_at      TIMESTAMPTZ NOT NULL,
    new            INT NOT NULL,
    changed        INT NOT NULL,
    removed        INT NOT NULL,
    unchanged      INT NOT NULL,
    deletes        INT NOT NULL,
    late_ignored   INT NOT NULL,
    published_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, provider)
);

-- corrections proposed through the MCP server (src/mcp_server). nothing changes until a reviewer approves one;
-- then it becomes the person's value + a fact (method human_correction), and publish applies approved ones again,
-- so a correction survives reprocessing. never deleted: the audit trail of who proposed / approved what
CREATE TABLE IF NOT EXISTS {schema}.corrections (
    id              BIGSERIAL PRIMARY KEY,
    dataset         TEXT NOT NULL,
    person_id       TEXT NOT NULL,
    field           TEXT NOT NULL,              -- name / email / phone / location / company / title / seniority / years_experience
    current_value   TEXT,                       -- what was served when it was proposed
    proposed_value  TEXT NOT NULL,
    evidence        TEXT NOT NULL,              -- why (untrusted text, kept as data)
    proposed_by     TEXT NOT NULL,
    proposed_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    status          TEXT NOT NULL DEFAULT 'pending',   -- pending / approved / rejected
    reviewed_by     TEXT,
    reviewed_at     TIMESTAMPTZ,
    review_note     TEXT
);
CREATE INDEX IF NOT EXISTS corrections_person ON {schema}.corrections (person_id);
CREATE INDEX IF NOT EXISTS corrections_status ON {schema}.corrections (status, dataset);
