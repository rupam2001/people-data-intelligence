# Merge step - User Guide

Clean keeps **every version** of a record: the base file row, the updates file row, re-sent rows and deletes.
Merge keeps the **current** one: one row per `(provider, record_id)`.

```
clean                                                   merge
A000105  base     2023-01-10                            A000105  2026-07-02   (the update)
A000105  updates  2026-07-02            ───────────►    A000200  2023-03-05
A000148  base     2023-02-01                            (A000148 is gone: deleted)
A000148  updates  2026-08-15  deleted
A000200  base     2023-03-05
```

It works **within one provider of one dataset**. It does not decide that provider A's `A000105` and provider B's
`B000077` are the same person; that's the resolve step, later.

---

## 1. Which version wins

For each `(provider, record_id)`:

| # | Rule | Why |
|---|---|---|
| 1 | the newest `updated_at` | a **late** update (older date than what we have) must not overwrite newer data |
| 2 | a row with a date beats a row without one | can't say an undated row is newer |
| 3 | same date → the later delivery (`updates` beats `base`) | a re-sent identical row, or a same-day correction |
| 4 | still the same → the later file, then the later row | |

If the winning version is a **delete** (`deleted = true`), the record is dropped. A delete that is *older* than
the newest row doesn't drop it.

Whole rows win, not single fields: update rows are full records, so nothing is mixed from two versions.

**One consequence of rule 2:** a row whose date couldn't be read (clean turns `"yesterday"` into null) loses to any dated version, even an old late update. If a provider sends unreadable dates, those records may keep an older version. The `note` line of the output counts records without dates.

---

## 2. Run it

```bash
python -m src.pipeline.merge <dataset>
```

It needs the dataset cleaned first. The whole pipeline in one go: `python run.py --input <folder>`.

```
merge <dataset>: 3 provider(s) merged, 0 up to date, 0 failed
   + provider_a    370 rows ->   321 records    43 older versions dropped    6 deleted    6 late updates ignored
     note: 4 records without updated_at, 0 with two different versions on the same date (took the later one)
```

| Column | Meaning |
|---|---|
| rows → records | clean rows read → current records written |
| older versions dropped | versions that lost to a newer one (incl. deletes) |
| deleted | records dropped because their newest version is a delete |
| late updates ignored | rows from the updates file that lost to the base row (older date) |
| note | records with no date at all (rule 4 decided), and real conflicts (same date, different content) |

---

## 3. Options

| Option | What it does |
|---|---|
| `--redo` | merge again even if nothing changed |
| `--provider provider_b` | only this provider |
| `--history A000105` | show every version of one record and which one wins |
| `--list` | records per provider, and whether it's up to date |
| `--config` | another config file |

```
$ python -m src.pipeline.merge <dataset> --history A000027
  provider_a  base     row 28    updated_at 2024-08-24T00:00:00Z  older
      Lakshmi Malhotra | Data Engineer | orbitron labs | Jaipur
  provider_a  updates  row 5     updated_at 2024-08-24T00:00:00Z  KEPT
      Lakshmi Malhotra | Data Engineer | orbitron labs | Jaipur
```

---

## 4. Where the output goes

The staging storage, like clean (`[staging]` in `config.toml`): one part per provider,
MinIO `stage/merge/<dataset>/<provider>/current.parquet` by default.

Each row = the winning clean row (all canonical fields + provenance: `raw_file_id`, `row_no`, `delivery`, ...) plus
`versions` = how many rows that record had.

```bash
python -m src.datastore head merge <dataset> -n 3
```

---

## 5. When is a provider merged again

Merge works on a whole provider (it needs base and updates together). Postgres `raw_files.merged_at` remembers
when; a provider is merged again when one of its files was cleaned after that - e.g. a new updates file was
landed and cleaned. Otherwise it's skipped (`up to date`).

If a provider has a landed file that **isn't cleaned** (clean failed for it), that provider fails with
`not cleaned yet: ...` and exit code 1. Merging without that file would give a wrong current state.
The other providers are still merged.

---

## 6. Freshness

Every merge of a provider also writes a `provider_freshness` row: records, newest and oldest `updated_at`, and what changed since the previous merge (new, changed, removed, deletes, late updates). See [FRESHNESS.md](FRESHNESS.md).

---

## 7. Start over

`--redo` merges again from the cleaned rows. To remove a dataset from every storage: `python run.py --delete <dataset>`.
