# Freshness per provider

How recent each provider's data is, what its last delivery changed, and whether the pipeline has caught up.
Code: `src/freshness.py`.

## Where it comes from

| When | What | Where |
|---|---|---|
| every **merge** of a provider | one row: records, newest / oldest `updated_at`, files and deliveries, newest file landed, and vs the previous merge: **new / changed / removed / unchanged**, plus deletes, late updates ignored, older versions dropped | metadata `provider_freshness` (append only = history) |
| **publish** | the latest row per provider | destination `serving.provider_freshness` |
| asked (CLI, `run.py`, API) | status, age, lag behind the freshest provider, pipeline delay - worked out at that moment | - |

Changes are counted per record by `record_id` + `content_hash` between the merge output before and after, so a
rerun with nothing new shows everything unchanged.

## Status

| Status | Meaning |
|---|---|
| `waiting` | files landed, not merged yet |
| `processing` | merged, but a landed file isn't published yet (the served data doesn't include it) |
| `stale` | newest record older than `[freshness] max_age_days` (30) |
| `fresh` | otherwise |

Also per provider: `age_days` (now - newest record), `behind_days` (vs the dataset's freshest provider - useful
when one provider stops sending), `pipeline_hours` (newest file landed -> published).

## Use it

```bash
python -m src.freshness                                   # every dataset
python -m src.freshness <dataset> --history    # every merge, oldest first
python -m src.freshness <dataset> --json
python -m src.freshness --backfill                        # rows for providers merged before this existed
curl 'localhost:8000/freshness?dataset=<dataset>'   # search API (the MCP tool check_freshness reads the same)
```

`python run.py` prints the report at the end. The DAG viewer shows `provider_freshness` under merge (history)
and publish (served).

## Backfilled rows

`--backfill` adds a row for providers merged before freshness was recorded. It counts every record as new, because the earlier deliveries' changes are not known.
