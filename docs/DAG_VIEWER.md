# DAG viewer - User Guide

A web page that draws the pipeline as a graph and shows what every step stored, as tables. It can also **run
one step at a time** and **delete a dataset** (below), score a run, run the regression gate and apply review decisions. A dev tool, like
the crawler UI.

```bash
python -m src.dag_viewer                      # opens http://127.0.0.1:8020
python -m src.dag_viewer --port 8021 --no-browser
```

Link to one dataset: `http://127.0.0.1:8020/?dataset=<dataset>`.

## The graph

```
 METADATA     crawl ──────┐
              land  ──────┤
 STAGING                  └► clean ► merge ► enrich ► normalize ► resolve ► profiles ► embed ─┐
                               ┆                                                    └──────────┤
                               └┄► dead letters                                                │
 DESTINATION                                                                       publish ◄───┘ ──► export
                                                                                              ┄► search API
```

- **One lane per storage role** ([STORAGE.md](STORAGE.md)), with where it is (e.g. `parquet files in s3://stage`).
- It's a real DAG: clean needs crawl's mappings **and** land's files; publish needs profiles **and** embed.
- Dashed: dead letters (an edge from each step that wrote some) and the search API (reads, not a step).
- Colour bar on each node, from the `raw_files` `*_at` columns:

| Colour | Meaning |
|---|---|
| green | done for every landed file of the dataset (crawl: mappings committed) |
| amber | done for some files - run the step again |
| grey | not run |
| red | dead letters exist - look at them |

Each node shows files done and how many rows it stored. Hover for what the step does.

## Running a step

Click a step, then **▶ Run this step**. It runs the same code as `python run.py` for that one step, in the
background; its log appears in a box above the step's details, live, and the graph and tables refresh when it ends.

| Step | Options |
|---|---|
| clean … publish | **redo**: do it again even if it's up to date (the same as `--redo` on the step's command) |
| crawl | **approve the crawler's mappings** (= `--crawler-approval-bypass`) |
| crawl, land | read the dataset's input folder: the folder of its last crawl, else `synthetic_data/<dataset>` |
| export | writes `matches.csv` + `enriched.jsonl` to `out/<dataset>/` |

- **One at a time:** while a step runs, starting another is refused (HTTP 409).
- **Doesn't cascade:** running a step doesn't run the steps after it. Run them in order, or use `python run.py`.
- **A failed step** shows why (`stopped: ...` or the error) and leaves the previous output in place, as on the command line.
- **The last run's log** is shown again when the page is reloaded.

API: `POST /api/steps/run?dataset=&step=&redo=&approve=`, then `GET /api/job?since=<lines already read>`.

## Deleting a dataset

**Delete dataset…** (next to Refresh) removes the selected dataset from every storage, like
`python run.py --delete <dataset>` ([src/purge.py](../src/purge.py)).
- **The plan first:** it lists what would go (rows and files per storage) and what is kept: the input folder, the exported files, the LLM cache and the trained matcher.
- **Type the name to confirm:** the delete button stays disabled until the box holds the dataset's name exactly. The server checks the name again.
- **Not while a step is running** (refused with 409). Afterwards the dataset disappears from the list.

API: `GET /api/delete/plan?dataset=`, `POST /api/delete?dataset=&confirm=<dataset>`.

## The tables

Click a node → its outputs as buttons (name + row count) → the first one opens as a table.

| Node | Outputs |
|---|---|
| crawl | `column_mappings`, `source_tables`, `crawl_runs`, `llm_calls` (the mapping calls) (metadata) |
| land | `raw_files` (metadata) |
| clean | one part per landed file (`provider / sha256`) |
| merge, normalize | one part per provider (`provider / current`) |
| enrich | one part per provider, plus `test run` parts from `--limit` runs; LLM spend from the ledger (metadata): `llm_cost` (per provider + model: calls, from cache, records sent, tokens, cost, saved by the cache) and `llm_calls` (every call, newest first). See [COST.md](COST.md) |
| review queue | `pending`, `decided`, `all items` from `review_queue`; amber while items are pending; an *Apply decisions* button (= `python -m src.review apply <dataset>`). See [REVIEW.md](REVIEW.md) |
| evaluate | `latest scores` (one row per metric of the newest scoring) and `eval_runs` (history); buttons to score the run now or run the regression gate. See [EVALUATION.md](EVALUATION.md) |
| resolve | `all / current` (record → person_id), `all / pairs` (scored pairs) |
| profiles | `all / persons`, `all / facts` |
| embed | `all / current` (model, text hash, text, dims) |
| dead letters | one part per step run that had failures |
| publish | `persons`, `person_facts`, `person_embeddings` (vectors themselves not shown), `matches`, `enriched_fields` (destination) |
| export | `matches.csv` and `enriched.jsonl` as they will be written, built from the destination like `src/export_local.py` (enriched.jsonl shows each field's value only; the full objects are publish → `enriched_fields`) |

- 50 rows a page, **◀ prev / next ▶**, a filter box that searches every column of the whole output.
- Lists are shown comma separated, empty cells as `∅`, long text cut off (hover a cell for all of it).
- **Refresh** re-reads everything after a pipeline run.

Endpoints behind the page: `GET /api/datasets`, `GET /api/dag?dataset=`,
`GET /api/table?dataset=&node=&output=&q=&offset=&limit=`. Only outputs the graph lists can be read.
