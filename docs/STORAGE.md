# Storage - three roles

The pipeline keeps data in three separate places. Each is configured on its own in `config.toml`, so they can
all be one Postgres, or different databases, or different servers.

| Role | What's in it | Config | Default |
|---|---|---|---|
| **metadata** | Pipeline bookkeeping and audit: `raw_files` (one row per landed file + a "done" column per step), crawler mappings (`metadata.*`), `review_queue`, `llm_cache` + `llm_calls` (cost ledger), `provider_freshness`, `eval_runs` | `[metadata]` | Postgres `localhost:5433/pdi` |
| **staging** | Every step's in-between output (clean … resolve, profiles, embed), dead letters, the trained matcher | `[staging]` | MinIO bucket `stage` (parquet) |
| **destination** | The final results that search, the MCP server and reports use: `persons`, `person_facts`, `person_embeddings` (pgvector), `matches`, `enriched_fields`, `corrections` (MCP) | `[destination]` | Postgres, same server, schema `serving` |

Landed raw files are a fourth, simple store: MinIO bucket `raw` (`[land]`).

```
 source files ──► land ──► MinIO raw/                                  metadata (PG): raw_files, mappings,
                    │                                                  llm_cache, "done" columns  ◄── every step
                    ▼
     clean ─► merge ─► enrich ─► normalize ─► resolve ─► profiles ─► embed   staging (MinIO stage/ or PG or local)
                                                                       │
                                                                    publish ──►   destination (PG schema serving)
                                                                         ▲
                                  search API (src/api.py) / MCP / reports ─┘  (read only from here)
```

Rules:
- steps read their inputs only from **staging** and write their outputs only to **staging**
- only the **publish** step writes to the **destination**, and nothing in the pipeline reads from it. So the
  destination can be emptied and rebuilt from staging: `python -m src.pipeline.publish <dataset> --redo`
  (no LLM calls, no matching)
- **metadata** says what's done; it's never the data itself

---

## Config

```toml
[metadata]                  # pipeline bookkeeping + audit (only postgres)
type = "postgres"
url = "postgresql://pdi:pdi@localhost:5433/pdi"

[staging]                   # step outputs, dead letters, the matcher
type = "minio"              # "minio", "local" (offline dev) or "postgres"
bucket = "stage"            # minio
local_dir = "out/stage"     # local
schema = "stage"            # postgres
# url = "postgresql://..."  # postgres: default = [metadata] url

[destination]               # final results (postgres + pgvector)
type = "postgres"
schema = "serving"
# url = "postgresql://..."  # default = [metadata] url

[dead_letter]
store = "staging"           # "staging" (with the step outputs) or "metadata" (postgres schema audit)
```

Environment variables win over the file (handy in docker / airflow):
`METADATA_DATABASE_URL` (or `DATABASE_URL`), `STAGING_DATABASE_URL`, `DESTINATION_DATABASE_URL`.

### Examples

| Setup | Config |
|---|---|
| Everything in one Postgres, no MinIO for staging | `[staging] type = "postgres"` (url defaults to metadata) |
| Destination in its own database | `[destination] url = "postgresql://…/pdi_serving"` (create the database first; the tables + pgvector are created on first publish) |
| Destination on another server | `[destination] url = "postgresql://user:pw@reporting-host:5432/people"` |
| Offline, no MinIO | `[staging] type = "local"`, `[land] store = "local"` |

Changing **staging** after steps have run: the "done" columns in metadata still say done, but the data isn't in the
new place - copy it, or run the steps again with `--redo`. Changing the **destination**: just
`python -m src.pipeline.publish <dataset> --redo`.

---

## The staging datastore

Steps never write parquet or SQL themselves: they call `src/datastore.py`, `write(step, dataset, provider, part, rows)` and `read(step, dataset)`.

| `[staging] type` | Stored as |
|---|---|
| `minio` (default) | `{step}/{dataset}/{provider}/{part}.parquet` in `s3://stage/` |
| `local` | the same files in `[staging] local_dir` |
| `postgres` | table `stage.{step}`, one row per record as jsonb |

- **Parts:** a *part* is one step's output for one landed file, or for one provider (`current`). Writing a part replaces it, so running a step again never duplicates rows.
- **Flat rows:** rows must be flat: str / int / float / bool / None or lists of them, one type per column, dates as ISO strings. Both backends check this the same way, so switching backend never breaks a step.

```bash
python -m src.datastore list                          # what each step has stored, with row counts
python -m src.datastore head clean <dataset> -n 3
```

---

## Code

| Role | Code | Opened with |
|---|---|---|
| metadata | `src/db.py`, tables in `sql/schema.sql` | `get_conn(cfg)` |
| staging | `src/datastore.py` (parquet in MinIO / local, or jsonb tables) | `open_datastore(cfg)` |
| destination | `src/destination.py`, tables in `sql/destination.sql` (`{schema}` filled in) | `open_destination(cfg)` |

Another kind of destination (BigQuery, Elasticsearch …) = one more class with the same methods
(`publish`, `get_person`, `persons`, `counts` …) and a line in `open_destination()`. No step changes.

## Looking at each

```bash
python -m src.datastore list                       # staging: parts per step / dataset
python -m src.destination                          # destination: where + people per dataset
python -m src.pipeline.publish --list              # same
python -m src.pipeline.profiles <dataset> --show B-1001     # a person in staging (before publish)
python -m src.pipeline.publish  <dataset> --show B-1001     # the same person as the destination serves it
docker compose exec db psql -U pdi -c "SELECT dataset, count(*) FROM serving.persons GROUP BY 1"
```

## Local mode (no docker)

`python run.py --local ...` or `PDI_LOCAL=1` (env or `.env`) switches every role at once
(`src/config.py` `apply_local`):

| Role | Local mode |
|---|---|
| metadata, destination | Postgres 16 + pgvector from the `pgserver` pip package, data in `[local] pg_dir` (`out/pg`) |
| staging | `type = "local"`: parquet files in `out/stage/` |
| land | `store = "local"`: raw copies in `out/raw/` |
| matcher | `out/stage/models/matcher.json` once trained, else the bundled `models/matcher.json` |

The server starts on the first command that needs it and stops when the last process using it exits; the data
stays. Several commands at once (pipeline + DAG viewer) share one server. The local database is separate from the
docker one: datasets, crawler mappings and the LLM answer cache are not shared between them.
