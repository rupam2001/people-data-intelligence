# DAG viewer - User Guide

A web page that draws the pipeline as a graph and shows what every step stored, as tables. It can also **add a new dataset
from its folder**, **run one step at a time**, **decide review items** and **delete a dataset** (below), score a run, run the regression gate and apply review decisions. A dev tool, like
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

## Adding a new dataset

**New dataset…** (top bar, or the button on an empty page) asks for the folder with the provider files: an
absolute path, or relative to the project. The folder's name becomes the dataset's name (letters, digits, `_ . -`).

**run the whole pipeline** (on by default) runs crawl → land → … → publish → export, then evaluate: the same as
`python run.py --input <folder>`. Off: crawl only; run the other steps from the graph.

Under **options** are `run.py`'s arguments, and the page shows the command they make:

| Option | |
|---|---|
| `--crawler-approval-bypass` | accept the crawler's mappings. Off: mappings that need review stop the job after crawl |
| `--allow-review` | use mappings even if some columns still need review |
| `--max-enrich N` | at most N records to the LLM; the rest by text rules |
| `--no-llm` | no LLM at all: rules for column mapping and free text |
| `--budget USD` | LLM spending limit for this run |

It refuses a folder that doesn't exist, has no `*.jsonl` / `*.csv` / `*.json` files, or a dataset that's already
in the list. The job stops at the first step that fails. When it ends, the new dataset is picked in the list. Later
single steps find the folder again (from the crawl), so it can be anywhere, not only in `synthetic_data/`.

API: `POST /api/datasets/add?folder=&run_all=` with JSON body `{"options": {"--max-enrich": 500, ...}}`.

## Running a step

Click a step, then **▶ Run this step**. It runs the same code as `python run.py` for that one step, in the
background; its log appears in a box above the step's details, live, and the graph and tables refresh when it ends.

**Options (command-line arguments):** open it under the button to set the step's own flags, the same as on its
command (`python -m src.pipeline.<step> --help`). The line below shows the command they make, and the job's log
starts with it (`$ python -m src.pipeline.enrich <dataset> --redo --max-enrich 20`), so it can be repeated in a
terminal. Empty = the default.

| Step | Options |
|---|---|
| crawl | `--approval-bypass`, `--allow-review`, `--no-llm`, `--budget` |
| land | `--store s3 / local` |
| clean | `--redo`, `--provider`, `--allow-review`, `--engine` |
| merge, normalize | `--redo`, `--provider` |
| enrich | `--redo`, `--provider`, `--engine`, `--limit N` (test run), `--max-enrich N`, `--cache true / false`, `--no-llm`, `--budget` |
| resolve | `--redo`, `--method model / rules` |
| profiles, embed, publish | `--redo` |
| export | `--out <folder>` (default `out/<dataset>/`) |

- crawl and land read the dataset's input folder: the folder of its last crawl, else `synthetic_data/<dataset>`.
- `--no-llm` / `--budget` are set (as `PDI_NO_LLM` / `LLM_BUDGET_USD`, like `run.py` does) for that job only.
- A wrong value (a negative number, an unknown choice, a flag the step doesn't have) is refused before anything runs.
- Options that only read (`--list`, `--show`) aren't here: the tables show the same.
- **One at a time:** while a step runs, starting another is refused (HTTP 409).
- **Doesn't cascade:** running a step doesn't run the steps after it. Run them in order, or use `python run.py` / **New dataset…**.
- **A failed step** shows why (`stopped: ...` or the error) and leaves the previous output in place, as on the command line.
- **The last run's log** is shown again when the page is reloaded.

API: `GET /api/steps/options` (the options of every step), `POST /api/steps/run?dataset=&step=` with JSON body
`{"options": {"--redo": true, "--max-enrich": 20}}`, then `GET /api/job?since=<lines already read>`.

## Reviewing

Click the **review queue** node. Its **Review** panel lists the items to decide (filter: pending / decided / all,
values or pairs, the reason). Click an item to see what's needed to decide it, then decide:

| Item | Shown | Decisions |
|---|---|---|
| a value (enrich) | the value, its quote and confidence, the record's fields and text (contacts masked) | **✓ Accept** · **✗ Reject** · **✎ Edit…** (the right value + a quote from the record) |
| a pair (resolve) | both records side by side (matching fields green), the matcher's score and why it was unsure | **Same person** · **Different people** |

- Fill in **reviewer** once (remembered in the browser): every decision records who made it.
- After a decision the next pending item opens. A decided item can be **reopened**; a note can be added to any item.
- It uses the same functions as `python -m src.review accept / reject / edit / same / different / reopen / note`, so
  the rules are the same: an edit's quote must be words the record really says, and the full history is kept.

**Decisions → output** (below the panel) shows how far the decisions have got:

- One box per step, enrich → normalize → resolve → profiles → embed → publish → export: green = up to date, orange =
  behind (and why: "2 value decision(s) to apply", "enrich ran after it", "publish ran after the files were
  written"), red outline = the **next** step to run.
- **Not in the output files yet:** every decision (or reopen) that hasn't reached `matches.csv` / `enriched.jsonl`,
  with the step it waits for. Value decisions start at enrich, pair decisions at resolve.
- **Step by step:** **▶ Run** on a box runs that one step (the same as **Run this step** on its node). The list
  moves on as each step runs. enrich redoes only the decided records (no LLM call), resolve redoes itself when a pair
  decision waits, the later steps only redo what changed.
- **All at once:** **▶ Apply all** runs from the first step that's behind through **export**, as a background job
  with a live log, the same as `python -m src.review apply <dataset> --out out/<dataset>`.
- Not applied, a decision is still kept: the next run applies it. Decisions survive reprocessing.

A step counts as behind when the step before it ran later (the same rule the steps use to skip work); export when
its files are older than the last publish.

API: `GET /api/review/items?dataset=&status=&kind=&reason=&offset=&limit=`, `GET /api/review/item?id=`,
`POST /api/review/decide` with JSON `{"id": 21, "action": "edit", "by": "<name>", "value": "...", "quote": "...", "note": "..."}`
(actions: accept, reject, edit, same, different, reopen, note). `GET /api/review/progress?dataset=` (steps behind + decisions waiting), `POST /api/review/apply?dataset=` (the Apply all job).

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
