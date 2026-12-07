# Dead letters - User Guide

Anything a pipeline step couldn't process becomes a **dead letter**, so nothing bad is lost silently and nothing
bad flows into the next step. Same place and format for every step (`step` field).

Where they're stored is its own setting in `config.toml`:

```toml
[dead_letter]
store = "staging"           # "staging" (default) or "metadata"
```

| `store` | Where |
|---|---|
| `staging` (default) | next to the step outputs, wherever `[staging]` is ([STORAGE.md](STORAGE.md)). With MinIO: `s3://stage/dead_letter/<dataset>/<provider>/clean-<file id>.parquet` (console: http://localhost:9101) |
| `metadata` | table `audit.dead_letter` in the metadata Postgres (`SELECT * FROM audit.dead_letter`) - keeps them with the other audit data |

For one command you can override it: `python -m src.deadletter --store metadata list`.

One small part per step and landed file. When a file is processed again, its part is read, updated and written back.

Every entry has an id: `clean-38-76` = step `clean`, landed file 38, row 76; `clean-38-file` = the whole file.

| Kind | What | Example |
|---|---|---|
| `row` | one record the step couldn't use - the original line is kept in `payload` | broken JSON, no record id |
| `file` | a whole file the step refused - nothing of it was written | mappings not reviewed, cleaner crashed |

---

## 1. Statuses

```
           a later run processes it fine            a person: ignore
  open  ─────────────────────────────────►  resolved        open ──────────────► ignored
   ▲                                            │
   └────────────── fails again ─────────────────┘   (ignored stays ignored, even if it fails again)
```

| Status | Meaning |
|---|---|
| `open` | needs attention |
| `resolved` | a later run processed it without error (`resolved_by` = `auto: clean ran ok`), or a person marked it |
| `ignored` | a person decided it doesn't matter (e.g. garbage lines from an export) |

`attempts` counts how many runs it failed in. `first_seen` / `last_seen` say when.

---

## 2. See what's there

```bash
python -m src.deadletter                                     # summary per dataset / step / error type / status
python -m src.deadletter list <dataset>   # open entries with their original line
python -m src.deadletter list <dataset> --type bad_json --status all -n 100
python -m src.deadletter show clean-32-76                    # one entry, every field
```

```
  clean-32-76      provider_a file 32 row 76      bad_json: not valid json (Expecting property name enclosed in double quotes)  [open, failed 1x]
                   '{{{'
  clean-32-109     provider_a file 32 row 109     bad_json: not valid json (Expecting property name enclosed in double quotes)  [open, failed 1x]
                   "{'candidate_id': 'A000105', 'candidate_name': 'Mrs. Ayesha Gupta', ..."
```


---

## 3. Error types (clean step)

| Kind | Error type | Meaning | What to do |
|---|---|---|---|
| row | `bad_json` | line isn't valid JSON (cut off, Python-style quotes) | fix at the provider, or ignore |
| row | `not_a_record` | valid JSON but not a record (`[...]`, `NaN`) | same |
| row | `wrong_column_count` | CSV row with more / fewer values than the header | same |
| row | `no_record_id` | record without an id | same |
| row | `invalid_row` | a custom cleaner rejected it without a type | see the error text |
| file | `no_mapping` | no committed crawler mapping for this provider | crawl (and commit), then replay |
| file | `needs_review` | some mappings still `needs_review` | approve / fix in the crawler, then replay |
| file | `unknown_column` | the file has a column the crawler never saw | `crawl --fresh`, commit, then replay |
| file | `cleaner_crashed` | a bug in the cleaner code | fix the code, then replay |
| file | `bad_cleaner_output` | the cleaner returned values that break the rules (CLEAN.md §11) | fix the code, then replay |

---

## 4. Handle them

```bash
python -m src.deadletter ignore clean-32-76 clean-32-109 --note "export garbage"                 # by id
python -m src.deadletter ignore --dataset <dataset> --type bad_json --note "..."   # all open of a type
python -m src.deadletter resolve clean-32-76 --note "fixed by hand"
python -m src.deadletter reopen clean-32-76
```

**Replay** runs the step again for every file that has open entries - after you fixed a mapping or the cleaner:

```bash
python -m src.deadletter replay <dataset>
python -m src.deadletter replay <dataset> --allow-review   # passed on to clean
```

```
replayed 6 file(s): 6 ok, 0 still failing
```

Entries that now pass become `resolved` by themselves. Rows whose **raw data** is broken (e.g. `bad_json`) will
just fail again - the line in the file can't change. Fix it at the source and land the corrected file, or ignore them.

---

## 5. Good to know

- A whole-file failure never removes earlier good output: the last successful clean of that file stays.
- Deleting a landed file does **not** delete its dead letters - remove `dead_letter/<dataset>/` in MinIO too
  (or the rows in `stage.dead_letter`).
- With `minio` / `local`: two people changing the same file's dead letters at the same moment -> the last write wins.
- Switching `[dead_letter] store` doesn't move existing dead letters; run `clean --redo` to rebuild them there.
  (Your ignore / resolve decisions are not carried over.)
- The commands that run steps say where to look: `details: python -m src.deadletter list <dataset>`.
- `python -m src.pipeline.clean --list` shows open dead letters per file and flags files whose last run failed.
