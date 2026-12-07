# People Data Intelligence: candidate data pipeline

Takes candidate records from several providers, each with its own columns and formats, and:
- cleans them and keeps the current version of each record (updates, late updates, deletes)
- fills in missing fields from free text with rules and an LLM, keeping the evidence for every value
- works out which records are the same person
- serves the people to search and to AI agents (MCP)

One command produces `matches.csv` and `enriched.jsonl`.

**New here? Read [docs/HOW_IT_WORKS.md](docs/HOW_IT_WORKS.md)**: a one-page overview, then every step in detail. Design, results and trade-offs: [docs/engineering_note.md](docs/engineering_note.md).

## Quick start (no Docker)

```bash
python3.12 -m venv .venv && source .venv/bin/activate  # python 3.10 - 3.12 (local mode's database package isn't built for 3.13+)
pip install -r requirements.txt
# no python 3.12? with uv it's one step: uv venv --python 3.12 && source .venv/bin/activate && uv pip install -r requirements.txt
cp .env.example .env                                     # optional: GEMINI_API_KEY or OPENAI_API_KEY
python run.py --input synthetic_data/<dataset> --local --crawler-approval-bypass
```

The test datasets in `synthetic_data/` are in the repo. `python scripts/generate_data.py` regenerates them (seed 42).

- **No LLM key?** It still runs: column mapping and free text fall back to rules. `--no-llm` forces this ([docs/LLM.md](docs/LLM.md)).
- **Your own key, any OpenAI-compatible API:** set `LLM_BASE_URL`, `LLM_API_KEY` and `LLM_MODEL` (in the shell or `.env`); no config edits. Optional: `LLM_PRICE_IN` / `LLM_PRICE_OUT` (USD per 1M tokens) so the spending limit counts it ([docs/LLM.md](docs/LLM.md)).
- **`--local`** (or `PDI_LOCAL=1` in `.env`): Postgres + pgvector come from the `pgserver` pip package, with step outputs and raw copies in `out/`, so no Docker or MinIO is needed ([docs/STORAGE.md](docs/STORAGE.md)). The other tools take `--local` too.

## Or run it from a web page (DAG viewer)

```bash
python -m src.dag_viewer --local        # opens http://127.0.0.1:8020 (without --local: the Docker storage)
```

1. Click **New dataset…** and paste the folder with the provider files (absolute, or relative to the project, e.g. `synthetic_data/<dataset>`). The folder's name becomes the dataset's name.
2. Keep **run the whole pipeline** on (the same as `python run.py --input <folder>`). Under **options** set `run.py`'s arguments, e.g. tick `--crawler-approval-bypass` to skip the mapping review, or `--max-enrich 500`; the page shows the command they make.
3. Click **▶ Add and run**. The log shows live; when it ends the graph shows every step, and the two files are in `out/<dataset>/`.

From then on any single step can be re-run from the graph, with its own command-line options (`--redo`, `--provider`, `--max-enrich`, `--method rules` …), and the dataset can be deleted from the page ([docs/DAG_VIEWER.md](docs/DAG_VIEWER.md)).

## With Docker

```bash
docker compose up -d                                     # postgres (port 5433) + minio
python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
python run.py --input <folder> --crawler-approval-bypass
python -m src.dag_viewer                                 # or from the web page, on the Docker storage
```

## Commands

```bash
python run.py --input <folder>                       # whole pipeline; stops if a column mapping needs review
python run.py --input <folder> --skip-crawl          # mappings already committed
python run.py --input <folder> --out results/        # write the two files somewhere else (default out/)
python run.py --input <folder> --budget 0.50         # LLM spending limit in USD
python run.py --input <folder> --max-enrich 500      # cap records sent to the LLM; the rest use rules
python run.py --delete <dataset> [--dry-run] [--yes] # remove a dataset from every storage
python run.py --delete all --yes                     # every dataset + the LLM cache

python -m src.export_local <dataset> --out out/      # write the two files again from the destination
python -m src.review list <dataset>                  # the human review queue (or decide in the DAG viewer)
python -m src.dag_viewer                             # the pipeline as a graph; add a dataset, run steps, see every output
python -m src.api                                    # search web page + API
python -m src.mcp_server                             # agent access (MCP)
python run_eval.py                                   # regression gate: exit 1 if a score drops
pytest -q
```

`--delete` shows what it would remove and asks you to type the dataset name. It removes metadata, raw copies, staging and the destination. The input folder, exported files and the trained matcher are kept.

## Output

Written to `out/` (or `--out`):

- **`matches.csv`:** `provider,record_id,person_id`, one line per current record.
- **`enriched.jsonl`:** one line per record. Every field has its value, source text, confidence, model, prompt version, method and status.

Format: [docs/HOW_IT_WORKS.md](docs/HOW_IT_WORKS.md) §10.

## Docs

| Topic | Doc |
|---|---|
| Overview and every step | [HOW_IT_WORKS](docs/HOW_IT_WORKS.md) |
| Design, results, trade-offs, scaling | [engineering_note](docs/engineering_note.md) |
| Steps | [CRAWLER](docs/CRAWLER.md) · [LAND](docs/LAND.md) · [CLEAN](docs/CLEAN.md) · [MERGE](docs/MERGE.md) · [ENRICH](docs/ENRICH.md) · [NORMALIZE](docs/NORMALIZE.md) · [RESOLVE](docs/RESOLVE.md) · [PROFILES](docs/PROFILES.md) · [EMBED](docs/EMBED.md) |
| Storage (metadata / staging / destination) | [STORAGE](docs/STORAGE.md) |
| LLM providers, running without one | [LLM](docs/LLM.md) |
| LLM cost and spending limit | [COST](docs/COST.md) |
| Human review queue | [REVIEW](docs/REVIEW.md) |
| Bad rows and files | [DEADLETTER](docs/DEADLETTER.md) |
| Provider freshness | [FRESHNESS](docs/FRESHNESS.md) |
| Evaluation and the regression gate | [EVALUATION](docs/EVALUATION.md) |
| Search API and web page | [API](docs/API.md) |
| Agent access (MCP) | [MCP](docs/MCP.md) |
| Pipeline graph viewer | [DAG_VIEWER](docs/DAG_VIEWER.md) |
| Airflow | [AIRFLOW](docs/AIRFLOW.md) |

## Folder layout

```
run.py, run.sh      the one command (src/run.py)
config.toml         every setting; secrets only in .env
src/
  crawler/          column mapping (LLM or rules) + its web UI
  pipeline/         one module per step: land, clean, merge, enrich, normalize, resolve, profiles, embed, publish
  enrich/           extraction: rules, LLM prompt, grounding check
  matching/         blocking, pair features, matcher, clustering, lookup tables
  search/           hybrid keyword + vector search
  mcp_server/       MCP tools, callers and scopes
  evaluate/         regression gate, per-run scoring, cost comparison
  web/              the search page and the DAG viewer page
  llm.py, cost.py   every LLM call, the spending limit and ledger
  review.py         the human review queue
  purge.py          --delete
sql/                metadata and destination schemas
models/             the bundled trained matcher
eval/               gold sets, baseline scores, evaluation scripts
clients/            an independent MCP client (demo)
airflow/            the Airflow image and the two DAGs (pipeline, evaluate)
scripts/            synthetic data generator
synthetic_data/     generated datasets (each has _labels/ = answer keys; the pipeline never reads them)
tests/
docs/
out/                run outputs, local postgres, staging (git-ignored)
```

## Use of AI tools

See [docs/engineering_note.md](docs/engineering_note.md) §9.
