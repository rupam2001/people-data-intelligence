# Clean step - User Guide

Second step of the pipeline. It has three parts - only the middle one is the actual cleaning code,
and you can swap it for your own (pandas, spark, ...), see §11:

```
1. INPUT (fixed)                 2. CLEANER (pluggable)              3. OUTPUT (fixed)
landed files not cleaned yet     parse the file                      check the cleaner's result
+ committed crawler mappings  →  rename columns to the schema    →   add provenance + content_hash
  (checked: present, reviewed)   clean every value                   drop exact duplicate rows
                                 pick rows it can't use              save rows, dead letters, mark file cleaned
```

The default cleaner (`src/pipeline/cleaners/python_cleaner.py`, plain python) does this for every file:

1. parses it - rows that can't be used become **dead letters** with a reason
2. renames the columns to the canonical schema using the crawler's **committed** mappings
3. cleans every value (spaces, null words, dates, numbers, yes/no flags, skills lists, emails)

It works one file at a time and keeps values as close to the source as it can. It does **not** pick the
newest version of a record (base vs updates, late records), fix name typos, or normalise companies / phones -
later steps do that.

---

## 1. Before you start

```bash
source .venv/bin/activate
docker compose up -d db minio
```

The dataset must be:

1. **crawled, with mappings committed** - `python src/crawler/crawler.py crawl <folder>`
2. **landed** - `python -m src.pipeline.land <folder>`

---

## 2. Clean a dataset

```bash
python -m src.pipeline.clean <dataset>
```

You can also give the folder: `python -m src.pipeline.clean <folder>`.

```
clean <dataset>: 6 cleaned, 0 already cleaned, 0 failed
   + provider_a/base/provider_a.jsonl        315 rows   11 dead letters    3 duplicates     7 rows with fixed-up values
   ...
```

| Column | Meaning |
|---|---|
| rows | clean rows saved |
| dead letters | rows that couldn't be used (see §5) |
| duplicates | exact same record twice in the file - only the first is kept |
| rows with fixed-up values | rows where a bad value was set to empty (see §4) |

| Option | What it does |
|---|---|
| `--redo` | clean files again even if already cleaned (after fixing mappings, or a change in the cleaning code) |
| `--provider provider_a` | only this provider |
| `--allow-review` | clean even though some mappings still have status `needs_review` |
| `--engine module:function` | use another cleaner for this run (see §11) |
| `--list` | show every file, its rows and open dead letters |
| `--config <path>` | use another config file |

---

## 3. What the rows look like

Every row has **all** canonical fields (empty ones are `null`) plus a few fields saying where it came from:

```json
{"dataset": "<dataset>", "provider": "provider_a", "delivery": "base",
 "raw_file_id": 38, "row_no": 2, "mapping_run": 11,
 "record_id": "100002", "candidate_name": "Aniruddha Khan", "email": "khan.aniruddha@example.com",
 "phone": null, "location": "Poona", "company": "Pinecrest", "title": "Sr. Backend Developer",
 "skills": [], "years_experience": 5, "headline": null, "profile_text": null,
 "updated_at": "2024-06-11T00:00:00Z", "deleted": false,
 "content_hash": "b1249a6b...", "issues": []}
```

| Field | Meaning |
|---|---|
| `raw_file_id`, `row_no` | which landed file and which record in it (1 = first record) |
| `mapping_run` | crawler run whose mappings were used |
| `content_hash` | fingerprint of the content **without** `updated_at` - same hash = same data |
| `issues` | values that were set to empty and why, e.g. `updated_at: bad date: 0000-00-00` |

Look at them:

```bash
python -m src.datastore head clean <dataset> -n 3
python -m src.datastore list clean
```

Where they are stored depends on `[staging]` in `config.toml` - parquet files in MinIO `stage/clean/...` by
default (see [STORAGE.md](STORAGE.md)).

---

## 4. What gets cleaned

| Field | Cleaning | Examples |
|---|---|---|
| all text | trim, single spaces, null words → `null` | `"  Suresh   Nair "` → `"Suresh Nair"`, `"N/A"` → `null` |
| `record_id` | always text | `100001` → `"100001"` |
| `updated_at` | any known format → `YYYY-MM-DDTHH:MM:SSZ` (UTC) | `27/10/2024`, `10-27-2024`, `Oct 27, 2024`, `27 October 2024`, `1729987200` → `2024-10-27T00:00:00Z` |
| `skills` | list, no blanks, no repeats | `"Go\|Rust"`, `"Go, Rust"`, `'["Go","Rust"]'` → `["Go", "Rust"]` |
| `years_experience` | number, 0–60 | `"5 yrs"` → `5`, `"5.5 years"` → `5.5`, `"7+"` → `7`, `"fresher"` → `0` |
| `deleted` | true / false | `"TRUE"`, `1`, `"yes"` → `true`; empty → `false` |
| `email` | lowercase, must look like an email | `"Asha@Example.COM"` → `"asha@example.com"` |
| `phone` | kept as written, must have 7–15 digits | `"(+91) 708 515 9580"` stays (normalize step makes it `+91...`) |

Null words: `""`, `N/A`, `NA`, `null`, `none`, `nil`, `-`, `--`, `nan`, `undefined` (any case).

A value that **can't** be cleaned (`2024-02-30`, `not-an-email`, `call me`) becomes `null`, the row is kept,
and the reason goes into the row's `issues`.

An ambiguous date needs a convention: dates written with `/` are read day first (`05/06/2024` = 5 June), and with `-` month first (`06-05-2024` = 5 June). This is an **assumption about the providers' formats**. If a provider writes dates differently, change it in the cleaner (or plug in your own, §11).

---

## 5. Dead letters

Rows the cleaner can't use, and whole files that fail (§6), become **dead letters** instead of output (stored
where `[dead_letter] store` says - MinIO by default):

| Error type | Example |
|---|---|
| `bad_json` | cut-off line, Python-style `{'a': None}` |
| `not_a_record` | `[...]`, `NaN` |
| `wrong_column_count` | CSV row with missing or extra values |
| `no_record_id` | record without an id |

```bash
python -m src.deadletter list <dataset>     # what, why, and the original line
python -m src.deadletter                                       # counts per dataset / error type
```

Cleaning a file again updates its entries: rows that now pass are marked `resolved`, rows that fail again count
another attempt. Ignore, resolve and replay them with `python -m src.deadletter` - see [DEADLETTER.md](DEADLETTER.md).

---

## 6. When a file fails

A failed file is **not** cleaned (nothing of it is saved, its last good output stays), it gets a `file` entry
as a dead letter, the other files still are cleaned, and the command exits with code 1 - so `src.run` / airflow stop before the next step.

| Message | What to do |
|---|---|
| `no committed mapping for provider_x` | crawl the dataset (and `commit` if it was a `--fresh` crawl) |
| `mappings still need review: col1, col2` | approve or fix them in the crawler (`crawler.py approve <dataset>` or the UI), or use `--allow-review` |
| `column(s) not in the mappings: col` | the file has a column the crawler never saw → `crawl --fresh`, `commit`, then clean |
| `cleaner crashed: KeyError: ...` | a bug in the cleaner code (yours, if you set `--engine`) |
| `cleaner returned bad data in row 3: updated_at must be ...` | the cleaner broke the value rules (§11) |
| `can't load cleaner 'x.y:clean'` | wrong `engine` name in `config.toml` / `--engine` |

---

## 7. Running it again

| Situation | Result |
|---|---|
| file already cleaned | skipped |
| `--redo` | cleaned again, output **replaced** (no duplicates), dead letters updated |
| new file landed (e.g. a new `updates/`) | only that file is cleaned |
| mappings changed after cleaning | not automatic - run with `--redo` |
| you switched `[staging] type` | run once with `--redo` - "cleaned" is remembered in Postgres, the data isn't in the new place yet |
| a run crashed half way | run again - files not marked cleaned are done again |

---

## 8. As part of the full pipeline

`python run.py --input <folder>` runs clean after crawl and land.

---

## 9. Start over

`--redo` cleans every file again and replaces its output and dead letters. To remove a dataset from every storage: `python run.py --delete <dataset>`.

---

## 10. Tests

```bash
python -m pytest tests/test_clean.py -q        # no database needed - default cleaner + the value rules any cleaner must follow
```

---

## 11. Use your own cleaning code (pandas, spark, ...)

Only the middle part changes. Reading the landed files, the mapping checks, the dead letters, rerun safety
and saving stay the same.

1. Copy `src/pipeline/cleaners/template_cleaner.py` to e.g. `src/pipeline/cleaners/my_cleaner.py`
2. Write `clean(inp) -> CleanResult` - the full contract is at the top of `src/pipeline/cleaners/__init__.py`
3. Use it:

```toml
# config.toml - every run
[clean]
engine = "src.pipeline.cleaners.my_cleaner:clean"
```

```bash
python -m src.pipeline.clean <dataset> --redo --engine src.pipeline.cleaners.my_cleaner:clean   # once
```

**What you get** (`inp`): `read_text()` / `read_bytes()` / `local_path()` (a real file, for `pd.read_csv` or
`spark.read.json`), `file_name`, `columns` (`{source column: canonical field or None}`), `canonical`, and
`dataset`, `provider`, `delivery`.

**What you return**: `CleanResult(rows, quarantined)`. `rows` can be a list of dicts, a pandas DataFrame or a
spark DataFrame. Each row needs `row_no` (which record of the file, 1 = first) and the canonical fields
(missing ones become null), optionally `issues`. `quarantined` = rows you couldn't use, they go to
dead letters: `[{"row_no", "reason", "raw_line"}]` + optional `error_type`, `record_id`.
To fail the whole file: `raise FileError("my_category", "why")` (`from src.pipeline.cleaners import FileError`).

**Value rules** - the step checks every row; one broken row fails the whole file and nothing is written:

| Field | Must be |
|---|---|
| `record_id` | non-empty text |
| `updated_at` | null or `YYYY-MM-DDTHH:MM:SSZ` |
| `deleted` | true / false (null → false) |
| `skills` | list of text (null → `[]`) |
| `years_experience` | number or null |
| everything else | text or null |

NaN, numpy numbers and arrays from pandas are converted for you, and `5.0` is stored as `5`, so the same record
gets the same `content_hash` whichever cleaner made it.

**Not your job:** provenance fields, `content_hash`, dropping exact duplicates, writing anything.

**Example:** `src/pipeline/cleaners/pandas_cleaner.py` is a working pandas cleaner that gives the same rows, content hashes and dead letters as the default one. It needs pandas, which isn't in `requirements.txt`:

```bash
pip install pandas
python -m src.pipeline.clean <dataset> --redo --engine src.pipeline.cleaners.pandas_cleaner:clean
```

