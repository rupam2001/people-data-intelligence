# Land step - User Guide

First step of the pipeline. It keeps an **untouched copy** of every incoming file and records it in Postgres
(`raw_files`). It does not read or change the rows - that is the `clean` step's job.

---

## 1. Before you start

Run these once per session, from the project folder:

```bash
cd people-data-intelligence
source .venv/bin/activate              # use the project's python
docker compose up -d db minio          # postgres (port 5433) + minio (port 9100, console 9101)
```

Check: `docker compose ps` should show `db` and `minio` running.

The crawler is **not** needed for this step.

---

## 2. Land a folder

```bash
python -m src.pipeline.land <folder>
```

Output:

```
land <dataset>: 6 new, 0 already landed
   + provider_a/base/provider_a.jsonl
   + provider_a/updates/provider_a.jsonl
   ...
```

Always run it with `python -m ...` from the project folder (not `python src/pipeline/land.py`).

| Option | What it does | Default |
|---|---|---|
| `--store local` | copy files to `out/raw/` instead of MinIO (no MinIO needed) | `s3` (from `[land]` in `config.toml`) |
| `--dataset <name>` | store under another name | folder name |
| `--list` | show what has landed instead of landing | |
| `--config <path>` | use another config file | `config.toml` in the project root |

Which files are picked up: `*.jsonl`, `*.csv`, etc. in the folder and its sub-folders.
`truth.csv` and anything starting with `_` (like `_labels/`) are ignored - same rules as the crawler
(`file_patterns` / `exclude` under `[crawler]` in `config.toml`).

---

## 3. What it creates

**A copy of each file** - the name is the file's sha256, so versions never overwrite each other:

```
s3://raw/<dataset>/<provider>/<delivery>/<sha256>.<ext>
s3://raw/<dataset>/provider_a/base/0b0ddb16...6503.jsonl
```

- `provider` = file name without extension (`provider_a`)
- `delivery` = `base` for files directly in the folder, otherwise the sub-folder (`updates`)
- with `--store local` the same layout is under `out/raw/`

**One row per file in Postgres**, table `raw_files`:

| Column | Meaning |
|---|---|
| `file_id` | id |
| `dataset`, `provider`, `delivery`, `file_name` | where the file came from |
| `sha256`, `size_bytes` | fingerprint and size |
| `stored_at` | where the copy is (`s3://...` or a local path) |
| `landed_at` | when it was stored |
| `cleaned_at`, `merged_at`, `enriched_at`, … `published_at` | empty until that step has processed the file: how every later step knows what is new |

---

## 4. View what has landed

```bash
python -m src.pipeline.land --list                                          # everything
python -m src.pipeline.land --list --dataset <dataset>   # one dataset
```

```
   1  <dataset>  provider_a  base   97.7 KB  0b0ddb1679  landed 2026-12-05 15:49  cleaned: -
```

Other ways to look:

- **MinIO in the browser:** http://localhost:9101 (user `minioadmin`, password `minioadmin`) → bucket `raw`
- **Postgres:** `docker compose exec db psql -U pdi -c "SELECT * FROM raw_files"`

---

## 5. Running it again

Safe to run as often as you like.

| Situation | Result |
|---|---|
| file never seen in this dataset | copied + row added |
| same content already landed | skipped (`= ... same content, skipped`) |
| provider sent the file again with **different** content | lands as a new version, old copy is kept |
| run crashed half way | run it again - files already done are skipped, the rest are landed |

"Landed" only means the copy is stored. Whether a file was cleaned or enriched is tracked by those
steps (`cleaned_at`, `enriched_at`), so a later step failing never makes `land` skip anything it shouldn't.

---

## 6. As part of the full pipeline

```bash
python run.py --input <folder>
```

Runs every step in order; land runs right after crawl. All steps: [HOW_IT_WORKS.md](HOW_IT_WORKS.md).

---

## 7. Settings (`config.toml`)

```toml
[land]
store = "s3"            # "s3" (minio) or "local"
local_dir = "out/raw"   # used when store = "local"

[s3]
endpoint = "http://localhost:9100"
bucket = "raw"
```

Environment variables override the file (useful in docker / airflow): `DATABASE_URL`, `S3_ENDPOINT`,
`S3_ACCESS_KEY`, `S3_SECRET_KEY`.

---

## 8. Common problems

| Message | Fix |
|---|---|
| `can't reach s3/minio at ...` | `docker compose up -d minio`, or add `--store local` |
| `can't connect to postgres` | `docker compose up -d db` |
| `No module named 'src'` | run from the project folder with `python -m src.pipeline.land` |
| `No module named 'psycopg'` / `'boto3'` | `source .venv/bin/activate` first |
| `not a folder: ...` | check the path |
| `no data files found in ...` | folder has no `.jsonl` / `.csv` files (or only excluded ones) |

---

## 9. Start over

Deleting only the raw copies would leave the later steps' data out of step with them. Remove a dataset from **every** storage instead:

```bash
python run.py --delete <dataset>          # shows what goes, asks you to type the name (--yes skips the question)
python run.py --delete all --yes          # every dataset
```

It is also a button in the DAG viewer. See the README.
