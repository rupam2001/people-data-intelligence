"""
step 3 of the pipeline: MERGE

clean keeps every version of a record (base file, updates file, re-sent rows, deletes). merge keeps the
CURRENT one: one row per (provider, record_id), within one dataset. it does not match records across
providers - that's the resolve step.

which version wins, per (provider, record_id):
    1. the newest updated_at                    (a row without a date loses to one with a date)
    2. same date -> the later delivery          (updates beats base)
    3. still the same -> the later file / row
    the winner is a delete (deleted = true)  -> the record is dropped
    -> a "late" update (older date than what we have) never overwrites a newer row

input   datastore step "clean" (only the provider's files that are cleaned)
output  datastore step "merge", one part per provider: merge/{dataset}/{provider}/current
        each row = the winning clean row + versions (how many rows the record had)
        + one provider_freshness row (metadata db): newest record, what changed since the last merge (src/freshness.py)
done    raw_files.merged_at for all files of the provider. a provider is merged again when one of its files
        is cleaned after the last merge (e.g. a new updates file arrived)

    python -m src.pipeline.merge dataset_02_different_columns
    python -m src.pipeline.merge dataset_02_different_columns --redo
    python -m src.pipeline.merge dataset_02_different_columns --history A000105   # all versions of a record
    python -m src.pipeline.merge --list
"""

import argparse
from collections import defaultdict
from pathlib import Path

from src import freshness
from src.config import load_config
from src.datastore import open_datastore
from src.db import ensure_schema, get_conn

OUT_PART = "current"


# ------------------------------------------------------------------ the rules (pure functions, easy to test)

def version_key(row, delivery):
    """bigger = newer. updated_at is "YYYY-MM-DDTHH:MM:SSZ" (from clean) so text order = time order"""
    return (row["updated_at"] is not None, row["updated_at"] or "", delivery != "base", delivery,
            row["raw_file_id"], row["row_no"])


def merge_rows(rows, delivery_of):
    """rows = all clean rows of ONE provider. delivery_of = {raw_file_id: delivery}.
    returns (current rows, stats)"""
    by_record = defaultdict(list)
    for r in rows:
        by_record[r["record_id"]].append(r)

    out = []
    stats = {"rows_in": len(rows), "records": 0, "older_versions": 0, "deleted": 0, "late_ignored": 0,
             "no_date": 0, "same_date_conflicts": 0}
    for rid in sorted(by_record):
        versions = sorted(by_record[rid], key=lambda r: version_key(r, delivery_of[r["raw_file_id"]]))
        win = versions[-1]
        stats["older_versions"] += len(versions) - 1
        # an update that arrived later but is older than what we keep = a late record
        stats["late_ignored"] += sum(1 for v in versions[:-1] if delivery_of[v["raw_file_id"]] != "base"
                                     and delivery_of[win["raw_file_id"]] == "base")
        if len(versions) > 1 and versions[-2]["updated_at"] == win["updated_at"] \
                and versions[-2]["content_hash"] != win["content_hash"] and not win["deleted"]:
            stats["same_date_conflicts"] += 1  # two different versions with the same date: we took the later one
        if win["deleted"]:
            stats["deleted"] += 1
            continue
        if win["updated_at"] is None:
            stats["no_date"] += 1
        out.append({**win, "versions": len(versions)})
    stats["records"] = len(out)
    return out, stats


# ------------------------------------------------------------------ the step

def provider_files(conn, dataset, provider=None):
    rows = conn.execute(
        "SELECT provider, file_id, delivery, file_name, sha256, cleaned_at, merged_at, landed_at FROM raw_files "
        "WHERE dataset=%s AND (%s::text IS NULL OR provider=%s) ORDER BY provider, delivery, file_id",
        (dataset, provider, provider)).fetchall()
    out = defaultdict(list)
    for prov, fid, dlv, name, sha, cleaned, merged, landed in rows:
        out[prov].append(dict(file_id=fid, delivery=dlv, file_name=name, sha256=sha, cleaned_at=cleaned,
                              merged_at=merged, landed_at=landed))
    return out


def needs_merge(files):
    return any(f["merged_at"] is None or f["merged_at"] < f["cleaned_at"] for f in files)


def run(cfg, folder_or_dataset, dataset=None, redo=False, provider=None):
    dataset = dataset or Path(folder_or_dataset).name
    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    providers = provider_files(conn, dataset, provider)
    if not providers:
        raise SystemExit(f"nothing landed for '{dataset}' - run land and clean first")

    result = {"step": "merge", "dataset": dataset, "new": [], "skipped": [], "failed": [], "files": []}
    for prov, files in providers.items():
        not_cleaned = [f"{f['delivery']}/{f['file_name']}" for f in files if f["cleaned_at"] is None]
        if not_cleaned:  # merging without it would give a wrong "current" state
            result["failed"].append(f"{prov}: not cleaned yet: {', '.join(not_cleaned)} - run clean first")
            continue
        if not redo and not needs_merge(files):
            result["skipped"].append(prov)
            continue
        rows = [r for f in files for r in ds.read_part("clean", dataset, prov, f["sha256"])]
        current, stats = merge_rows(rows, {f["file_id"]: f["delivery"] for f in files})
        previous = ds.read_part("merge", dataset, prov, OUT_PART)  # what this delivery changed (freshness)
        fresh = freshness.snapshot(dataset, prov, previous, current, stats, files)
        ds.write("merge", dataset, prov, OUT_PART, current)  # replaces the provider's part
        conn.execute("UPDATE raw_files SET merged_at=now() WHERE file_id = ANY(%s)", ([f["file_id"] for f in files],))
        freshness.save(conn, fresh)  # same transaction as merged_at
        conn.commit()
        result["new"].append(prov)
        result["files"].append({"provider": prov, "files": len(files), **stats,
                                **{k: fresh[k] for k in ("new", "changed", "removed")}})
    return result


# ------------------------------------------------------------------ looking at results

def history(cfg, dataset, record_id):
    """every clean version of a record, and which one merge keeps"""
    conn = get_conn(cfg)
    ds = open_datastore(cfg)
    delivery_of = dict(conn.execute("SELECT file_id, delivery FROM raw_files WHERE dataset=%s", (dataset,)).fetchall())
    versions = [r for r in ds.read("clean", dataset) if r["record_id"] == record_id]
    if not versions:
        raise SystemExit(f"no record '{record_id}' in the clean output of {dataset}")
    versions.sort(key=lambda r: version_key(r, delivery_of[r["raw_file_id"]]))
    for i, r in enumerate(versions):
        last = i == len(versions) - 1
        mark = ("DELETED -> record dropped" if r["deleted"] else "KEPT") if last else "older"
        print(f"  {r['provider']:<11} {delivery_of[r['raw_file_id']]:<8} row {r['row_no']:<5} "
              f"updated_at {r['updated_at'] or '(none)':<21} {mark}")
        if not r["deleted"]:
            print(f"      {r.get('candidate_name')} | {r.get('title')} | {r.get('company')} | {r.get('location')}")


def list_merged(cfg, dataset=None):
    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    counts = {(d, p): n for _, d, p, _, n in ds.parts("merge", dataset)}
    rows = conn.execute(
        "SELECT dataset, provider, count(*), count(cleaned_at), bool_and(merged_at IS NOT NULL AND merged_at >= cleaned_at), "
        "max(merged_at) FROM raw_files WHERE (%s::text IS NULL OR dataset=%s) GROUP BY 1, 2 ORDER BY 1, 2",
        (dataset, dataset)).fetchall()
    print(f"({ds.where()})")
    for d, p, n_files, n_clean, up_to_date, merged in rows:
        if n_clean < n_files:
            state = f"{n_files - n_clean} file(s) not cleaned yet"
        elif merged is None:
            state = "not merged yet"
        else:
            state = f"{counts.get((d, p), 0):>6} records" + ("" if up_to_date else "   (out of date - run merge)")
        print(f"  {d:<32} {p:<11} {n_files} files   {state}")


def main():
    ap = argparse.ArgumentParser(description="keep the current version of every record (per provider)")
    ap.add_argument("dataset", nargs="?", help="dataset name or its folder")
    ap.add_argument("--redo", action="store_true", help="merge again even if nothing changed")
    ap.add_argument("--provider", help="only this provider")
    ap.add_argument("--history", metavar="RECORD_ID", help="show every version of one record and which one wins")
    ap.add_argument("--list", action="store_true", help="merged record counts per provider")
    ap.add_argument("--config")
    args = ap.parse_args()

    cfg = load_config(args.config)
    name = Path(args.dataset).name if args.dataset else None
    if args.list:
        return list_merged(cfg, name)
    if not name:
        ap.error("give a dataset (or use --list)")
    if args.history:
        return history(cfg, name, args.history)

    res = run(cfg, name, redo=args.redo, provider=args.provider)
    print(f"merge {res['dataset']}: {len(res['new'])} provider(s) merged, {len(res['skipped'])} up to date, "
          f"{len(res['failed'])} failed")
    for f in res["files"]:
        print(f"   + {f['provider']:<11} {f['rows_in']:>5} rows -> {f['records']:>5} records   "
              f"{f['older_versions']:>3} older versions dropped  {f['deleted']:>3} deleted  "
              f"{f['late_ignored']:>3} late updates ignored")
        print(f"     vs last merge: {f['new']} new, {f['changed']} changed, {f['removed']} removed")
        if f["no_date"] or f["same_date_conflicts"]:
            print(f"     note: {f['no_date']} records without updated_at, "
                  f"{f['same_date_conflicts']} with two different versions on the same date (took the later one)")
    for x in res["skipped"]:
        print(f"   = {x}  (up to date, use --redo to merge again)")
    for x in res["failed"]:
        print(f"   ! {x}")
    if res["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
