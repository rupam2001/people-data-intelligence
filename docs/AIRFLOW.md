# Airflow - User Guide

The pipeline can run two ways, on the same code and the same storage:

| | Standalone (terminal) | Airflow |
|---|---|---|
| whole pipeline | `python run.py --input <folder>` | trigger DAG `pdi_pipeline` |
| one step | `python -m src.pipeline.enrich <dataset>` | clear that task in the UI |
| where it runs | your `.venv` | the `airflow` container |

Each Airflow task runs **exactly the step's command** (`cd /opt/people-data-intelligence && python -m src.pipeline.<step> <folder>`).
Airflow only schedules, retries and keeps the logs. Nothing in `src/` knows about Airflow.

```
crawl >> check_mappings >> land >> clean >> merge >> enrich >> normalize >> resolve >> profiles >> embed >> publish >> export
                                                                                                          publish >> evaluate
```

The tasks are the same steps, in the same order, as `python run.py` (`tests/test_airflow_dag.py` checks this). A second DAG, `pdi_evaluate`, scores a dataset's last run and runs the regression gate without running any step ([EVALUATION.md](EVALUATION.md)).

---

## 1. Start it

```bash
docker compose up -d airflow        # first time: builds the image (a few minutes, torch is big)
```

Open **http://localhost:8080** (no login in local dev). First start takes ~1 min (it sets up its database).

`docker compose up -d` without `airflow` still starts only `db` + `minio` - Airflow is optional (compose profile).

Stop: `docker compose stop airflow`. Logs of Airflow itself: `docker compose logs -f airflow`.

---

## 2. Run the pipeline for a dataset

**UI**: DAGs → `pdi_pipeline` → **Trigger** → set `dataset_folder` (a folder inside the project) → Trigger. (New DAGs start paused - unpause it once.)

**CLI**:

```bash
docker compose exec airflow airflow dags unpause pdi_pipeline
docker compose exec airflow airflow dags trigger pdi_pipeline \
    -c '{"dataset_folder": "<folder>", "crawler_approval_bypass": true}'
```

The params are the same options as `run.py`:

| Param | Default | Same as `run.py` | |
|---|---|---|---|
| `dataset_folder` | `synthetic_data/dataset_02_different_columns` | `--input` | relative to the project; letters, digits, `_ . / -` only |
| `out_folder` | `out` | `--out` | where export writes `matches.csv` + `enriched.jsonl` |
| `crawler_approval_bypass` | false | `--crawler-approval-bypass` | accept the crawler's mappings without a review |
| `skip_crawl` | false | `--skip-crawl` | mappings already committed; the crawl task shows as skipped |
| `allow_review` | false | `--allow-review` | use mappings even if some columns still need review |
| `max_enrich` | empty | `--max-enrich` | at most this many records to the LLM |
| `budget_usd` | empty (config) | `--budget` | LLM spending limit, per LLM task (crawl, enrich) |
| `no_llm` | false | `--no-llm` | rules for column mapping and free text |

**Mappings that need review:** without `crawler_approval_bypass`, the crawl stages them and `check_mappings` stops the run. Review them in the crawler ([CRAWLER.md](CRAWLER.md)), then clear `check_mappings`.

**Embed is allowed to fail:** as in `run.py`, if the embedding model can't load, the `embed` task shows as **skipped** and the run goes on. Publish and export still run; search uses keywords only until embed runs again.

---

## 3. When a task fails

- Click the red task → **Logs**: the step's own output, same as in a terminal.
- Fix the cause, then **Clear** the task (with "downstream") - it runs again from there.
- Re-running is safe: every step skips what it already did and replaces its own output, nothing is duplicated.
- Every task retries once by itself after a minute (not `check_mappings`, where waiting won't commit mappings, and not `embed`, which is skipped instead).
- `evaluate` is a branch: if it fails, `export` has still written the files.
- Rows that went to dead letters don't fail a task - see them in the DAG viewer or `python -m src.deadletter list`.

Timeouts: enrich 4 h (LLM), embed 1 h, evaluate 10 min, check_mappings and export 5 min, the rest 30 min.
One run at a time (`max_active_runs=1`): two runs on one dataset would overwrite each other's staging data.

---

## 4. How the container is set up

```
airflow/
  Dockerfile         apache/airflow:3.0.0 + airflow/requirements.txt (CPU torch)
  requirements.txt   only what the steps import (no fastapi / mcp - keeps Airflow's own packages safe)
  airflow.env        what differs inside docker (below). no secrets
  start.sh           creates the "airflow" database if needed, then `airflow standalone`
  dags/pdi_pipeline.py
  logs/              task logs (not in git)
```

- The whole project is **mounted** at `/opt/people-data-intelligence`, not copied: change code → the next task uses it, no rebuild.
  Rebuild only when `airflow/requirements.txt` changes: `docker compose build airflow`.
- Same `config.toml`. Environment variables override what differs inside docker:

| | terminal | container |
|---|---|---|
| Postgres | `localhost:5433` | `db:5432` (`METADATA_DATABASE_URL`) |
| MinIO | `localhost:9100` | `minio:9000` (`S3_ENDPOINT`) |
| a local LLM (LM Studio / ollama) | `localhost:1234` | `host.docker.internal:1234` (`LMSTUDIO_BASE_URL`) |
| API keys | `.env` | the same `.env` (read through the mount; container env wins over its localhost addresses) |

- Airflow's own bookkeeping goes in a separate database `airflow` on the same Postgres server (not in `pdi`).
- The embedding model is cached in the `hf-cache` volume: downloaded on the first embed only.
- Enrich's LLM answers are cached in `llm_cache`: data already enriched in the terminal costs no LLM calls in Airflow.
- `tests/test_airflow_dag.py` fails if the DAG's steps ever differ from `CRAWL` + `STEPS` in `src/run.py`, or if a param could put anything but a flag, a number or a checked folder name into the shell.
- `PDI_LOCAL=0` in `airflow.env`: the container always uses the Docker services, even if `.env` turns local mode on.

---

## 5. Problems

| You see | Fix |
|---|---|
| DAG not in the list | wait ~30 s (re-parse interval); `docker compose exec airflow airflow dags list-import-errors` |
| `check_mappings` failed | the mappings need review: approve them in the crawler, or trigger with `crawler_approval_bypass` / `allow_review` |
| `can't reach s3/minio` / postgres errors | `docker compose up -d db minio` |
| crawl / enrich can't reach the LLM | check the API key in `.env` (read through the mount); for a local model, its server must be running on the host (port 1234). Or trigger with `no_llm` |
| port 8080 in use | change `127.0.0.1:8080:8080` in `docker-compose.yml` |
