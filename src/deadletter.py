"""
dead letters: rows and files a pipeline step couldn't process.

where they're stored is set in config.toml [dead_letter] store (or --store on the command line):
    staging  -> next to the step outputs ([staging]): minio s3://stage/dead_letter/{dataset}/{provider}/{step}-{id}.parquet,
                or the local folder, or table {schema}.dead_letter - whatever [staging] type is
    metadata -> table audit.dead_letter in the [metadata] postgres
(same parquet / table format as the steps' own data, via src/datastore.py)
one part per (step, landed file). recording a file's result reads its part, merges, and writes it back.

entry ids: {step}-{raw_file_id}-{row_no} for a row, {step}-{raw_file_id}-file for a whole file, e.g. clean-38-76

an entry is open until a later run processes that row/file fine (-> resolved automatically), or a person
marks it ignored / resolved. failing again bumps attempts and reopens it (unless it was ignored).

steps call:
    record_file_failure(ds, step, dataset, provider, raw_file_id, error_type, error)   # whole file failed
    record_file_result(ds, step, dataset, provider, raw_file_id, bad_rows)             # file done: its bad rows
and raise FileError(error_type, message) for a file that can't be processed.

    python -m src.deadletter                                        # summary: what's open, per dataset / type
    python -m src.deadletter list dataset_02_different_columns      # open entries (--status all, --type bad_json)
    python -m src.deadletter show clean-38-76                       # one entry in full
    python -m src.deadletter ignore clean-38-76 clean-38-80 --note "export garbage"
    python -m src.deadletter ignore --dataset dataset_02_different_columns --type bad_json
    python -m src.deadletter resolve clean-38-76 --note "fixed by hand"
    python -m src.deadletter reopen clean-38-76
    python -m src.deadletter replay dataset_02_different_columns    # run the step again for files with open entries

limits of keeping it in files: two people changing the same file's entries at the same moment -> last write wins.
"""

import argparse
import os
from collections import Counter
from datetime import datetime, timezone

from src.config import load_config
from src.datastore import PgDataStore, open_datastore
from src.db import get_conn, safe_url

DS_STEP = "dead_letter"  # name used in the datastore
STORES = ["staging", "metadata"]


def open_deadletter_store(cfg, store=None):
    """where dead letters live: [dead_letter] store in config.toml, unless store is given"""
    store = store or cfg.get("dead_letter", {}).get("store", "staging")
    if store == "staging":
        return open_datastore(cfg)
    if store == "metadata":
        return PgDataStore(get_conn(cfg), "audit", safe_url(cfg["metadata"]["url"]))
    raise SystemExit(f"unknown [dead_letter] store '{store}' - use one of: {', '.join(STORES)}")


class FileError(ValueError):
    """raise this to fail a whole file with a category, e.g. FileError("unknown_column", "...")"""

    def __init__(self, error_type, message):
        super().__init__(message)
        self.error_type = error_type


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _clip(text, n=2000):
    return None if text is None else str(text)[:n].replace("\x00", "\\x00")


def entry_id(step, raw_file_id, row_no):
    return f"{step}-{raw_file_id}-{'file' if row_no is None else row_no}"


def part_name(step, raw_file_id):
    return f"{step}-{raw_file_id}"


# ------------------------------------------------------------------ merging (pure functions, no storage)

def merge_failures(entries, failures, step, dataset, provider, raw_file_id, now):
    """entries = what's stored for this file. failures = [dict(row_no, record_id, error_type, error, payload)]
    (row_no None = the whole file). returns (entries by id, ids that failed this time)"""
    by_id = {e["id"]: e for e in entries}
    failed = set()
    for f in failures:
        i = entry_id(step, raw_file_id, f["row_no"])
        failed.add(i)
        e = by_id.get(i)
        if e is None:
            by_id[i] = dict(id=i, step=step, kind="file" if f["row_no"] is None else "row", dataset=dataset,
                            provider=provider, raw_file_id=raw_file_id, row_no=f["row_no"],
                            record_id=f.get("record_id"), error_type=f["error_type"], error=_clip(f["error"]),
                            payload=_clip(f.get("payload")), status="open", attempts=1, first_seen=now,
                            last_seen=now, resolved_by=None, resolved_at=None, note=None)
            continue
        e.update(record_id=f.get("record_id"), error_type=f["error_type"], error=_clip(f["error"]),
                 payload=_clip(f.get("payload")), attempts=e["attempts"] + 1, last_seen=now)
        if e["status"] != "ignored":  # a person's "ignore" sticks, anything else reopens
            e.update(status="open", resolved_by=None, resolved_at=None)
    return by_id, failed


def resolve_missing(by_id, failed, step, now):
    """file processed fine: open entries that didn't fail this time -> resolved"""
    for i, e in by_id.items():
        if i not in failed and e["status"] == "open":
            e.update(status="resolved", resolved_by=f"auto: {step} ran ok", resolved_at=now)


def _sorted(by_id):
    return sorted(by_id.values(), key=lambda e: (e["kind"] != "file", e["row_no"] or 0))


# ------------------------------------------------------------------ called by steps

def record_file_failure(ds, step, dataset, provider, raw_file_id, error_type, error, payload=None):
    """the whole file failed in this step. its row entries stay as they were"""
    part = part_name(step, raw_file_id)
    by_id, _ = merge_failures(ds.read_part(DS_STEP, dataset, provider, part),
                              [dict(row_no=None, error_type=error_type, error=error, payload=payload)],
                              step, dataset, provider, raw_file_id, _now())
    ds.write(DS_STEP, dataset, provider, part, _sorted(by_id))


def record_file_result(ds, step, dataset, provider, raw_file_id, bad_rows):
    """the file was processed. bad_rows = [(row_no, record_id or None, error_type, error, payload)].
    those rows are (re)recorded, everything else that was open for this file is resolved"""
    part = part_name(step, raw_file_id)
    now = _now()
    failures = [dict(row_no=n, record_id=rid, error_type=et, error=err, payload=p) for n, rid, et, err, p in bad_rows]
    by_id, failed = merge_failures(ds.read_part(DS_STEP, dataset, provider, part), failures,
                                   step, dataset, provider, raw_file_id, now)
    resolve_missing(by_id, failed, step, now)
    if by_id:
        ds.write(DS_STEP, dataset, provider, part, _sorted(by_id))


def all_entries(ds, dataset=None):
    if dataset:
        return list(ds.read(DS_STEP, dataset))
    datasets = sorted({d for _, d, *_ in ds.parts(DS_STEP)})
    return [e for d in datasets for e in ds.read(DS_STEP, d)]


def open_counts(ds, step, dataset=None):
    """{raw_file_id: open row entries}"""
    return Counter(e["raw_file_id"] for e in all_entries(ds, dataset)
                   if e["step"] == step and e["kind"] == "row" and e["status"] == "open")


def failed_files(ds, step, dataset=None):
    """raw_file_ids whose last run of this step failed (open 'file' entry)"""
    return {e["raw_file_id"] for e in all_entries(ds, dataset)
            if e["step"] == step and e["kind"] == "file" and e["status"] == "open"}


# ------------------------------------------------------------------ looking at / handling them

def summary(ds, dataset=None):
    groups = Counter()
    last = {}
    for e in all_entries(ds, dataset):
        k = (e["dataset"], e["step"], e["kind"], e["error_type"], e["status"])
        groups[k] += 1
        last[k] = max(last.get(k, ""), e["last_seen"])
    if not groups:
        return print("no dead letters")
    print(f"  {'dataset':<34} {'step':<7} {'kind':<5} {'error type':<22} {'status':<9} {'count':>5}  last seen")
    order = sorted(groups, key=lambda k: (k[0], k[1], k[4] != "open", k[4], k[2], -groups[k]))
    for k in order:
        ds_, step, kind, et, status = k
        print(f"  {ds_:<34} {step:<7} {kind:<5} {et:<22} {status:<9} {groups[k]:>5}  {last[k][:16].replace('T', ' ')}")


def list_entries(ds, dataset=None, step=None, status="open", error_type=None, limit=30):
    rows = [e for e in all_entries(ds, dataset) if (not step or e["step"] == step)
            and (status == "all" or e["status"] == status) and (not error_type or e["error_type"] == error_type)]
    rows.sort(key=lambda e: (e["dataset"], e["step"], e["kind"] != "file", e["provider"], e["raw_file_id"],
                             e["row_no"] or 0))
    if not rows:
        return print(f"no {'' if status == 'all' else status + ' '}dead letters")
    for e in rows[:limit]:
        where = f"{e['provider']} file {e['raw_file_id']}" + (f" row {e['row_no']}" if e["kind"] == "row" else " (whole)")
        extra = f"  [{e['status']}, failed {e['attempts']}x{', note: ' + e['note'] if e['note'] else ''}]"
        print(f"  {e['id']:<16} {where:<30} {e['error_type']}: {e['error'][:100]}{extra}")
        if e["payload"] and e["kind"] == "row":
            print(f"  {'':<16} {e['payload'][:140]!r}")
    if len(rows) > limit:
        print(f"  ... {len(rows) - limit} more (-n {len(rows)})")


def _find(ds, ids):
    """entry ids -> {(dataset, provider, part): [ids]} by looking at which parts exist"""
    wanted = {}
    for i in ids:
        step, file_id, _ = i.rsplit("-", 2) if i.count("-") >= 2 else (None, None, None)
        if not step:
            raise SystemExit(f"bad id {i!r} - looks like clean-38-76 or clean-38-file")
        wanted.setdefault(part_name(step, file_id), []).append(i)
    found = {}
    for _, dataset, provider, part, _ in ds.parts(DS_STEP):
        if part in wanted:
            found[(dataset, provider, part)] = wanted[part]
    return found


def show(ds, i):
    for (dataset, provider, part), _ in _find(ds, [i]).items():
        for e in ds.read_part(DS_STEP, dataset, provider, part):
            if e["id"] == i:
                for k, v in e.items():
                    print(f"  {k:<12} {v}")
                return
    raise SystemExit(f"no dead letter {i}")


def set_status(ds, status, ids, dataset=None, error_type=None, note=None, by="manual"):
    """ids, or all OPEN entries of a dataset (+ error type)"""
    if ids:
        targets = _find(ds, ids)
        match = lambda e, wanted: e["id"] in wanted  # noqa: E731
    elif dataset:
        targets = {(d, p, part): None for _, d, p, part, _ in ds.parts(DS_STEP, dataset)}
        match = lambda e, _: e["status"] == "open" and (not error_type or e["error_type"] == error_type)  # noqa: E731
    else:
        raise SystemExit("give entry ids, or --dataset (and optionally --type)")
    changed, now = 0, _now()
    for (d, p, part), wanted in targets.items():
        entries, n = ds.read_part(DS_STEP, d, p, part), 0
        for e in entries:
            if match(e, wanted):
                if status == "open":
                    e.update(status="open", resolved_by=None, resolved_at=None)
                else:
                    e.update(status=status, resolved_by=by, resolved_at=now, note=note or e["note"])
                n += 1
        if n:
            ds.write(DS_STEP, d, p, part, entries)
            changed += n
    print(f"{changed} dead letter(s) -> {status}")


def replay(cfg, ds, dataset, step="clean", allow_review=False):
    """run the step again for the files that have open dead letters (e.g. after fixing a mapping).
    rows whose raw data is broken will simply fail again - fix the data and land a new file for those"""
    file_ids = sorted({e["raw_file_id"] for e in all_entries(ds, dataset) if e["step"] == step and e["status"] == "open"})
    if not file_ids:
        return print(f"nothing open for '{dataset}' / {step}")
    if step != "clean":
        raise SystemExit(f"replay isn't set up for step '{step}' yet")
    from src.pipeline import clean  # here, not at the top: clean imports this module
    res = clean.run(cfg, dataset, redo=True, file_ids=file_ids, allow_review=allow_review, dead_letters=ds)
    print(f"replayed {len(file_ids)} file(s): {len(res['new'])} ok, {len(res['failed'])} still failing")
    for f in res["files"]:
        print(f"   + {f['file']}: {f['rows']} rows, {f['dead_letters']} dead letters")
    for x in res["failed"]:
        print(f"   ! {x}")
    summary(ds, dataset)


def main():
    ap = argparse.ArgumentParser(description="rows and files the pipeline couldn't process")
    ap.add_argument("--config")
    ap.add_argument("--store", choices=STORES, help="default: [dead_letter] store in config.toml")
    sub = ap.add_subparsers(dest="cmd")
    s = sub.add_parser("summary", help="counts per dataset / step / error type / status (default)")
    s.add_argument("dataset", nargs="?")
    ls = sub.add_parser("list", help="entries with their original line")
    ls.add_argument("dataset", nargs="?")
    ls.add_argument("--step")
    ls.add_argument("--status", default="open", choices=["open", "resolved", "ignored", "all"])
    ls.add_argument("--type", dest="error_type", help="only this error type, e.g. bad_json")
    ls.add_argument("-n", type=int, default=30)
    sh = sub.add_parser("show", help="one entry in full")
    sh.add_argument("id", help="e.g. clean-38-76")
    for name, help_ in [("ignore", "mark as ignored (won't be reopened by later runs)"),
                        ("resolve", "mark as resolved by hand"), ("reopen", "set back to open")]:
        p = sub.add_parser(name, help=help_)
        p.add_argument("ids", nargs="*", help="e.g. clean-38-76 clean-38-file")
        p.add_argument("--dataset", help="all OPEN entries of this dataset (instead of ids)")
        p.add_argument("--type", dest="error_type", help="with --dataset: only this error type")
        p.add_argument("--note")
        p.add_argument("--by", default=os.getenv("USER", "manual"))
    rp = sub.add_parser("replay", help="run the step again for files with open entries")
    rp.add_argument("dataset")
    rp.add_argument("--step", default="clean")
    rp.add_argument("--allow-review", action="store_true", help="passed to clean")
    args = ap.parse_args()

    cfg = load_config(args.config)
    ds = open_deadletter_store(cfg, args.store)
    if args.cmd in (None, "summary"):
        print(f"(dead letters in {ds.where()})")
    if args.cmd in (None, "summary"):
        summary(ds, getattr(args, "dataset", None))
    elif args.cmd == "list":
        list_entries(ds, args.dataset, args.step, args.status, args.error_type, args.n)
    elif args.cmd == "show":
        show(ds, args.id)
    elif args.cmd == "replay":
        replay(cfg, ds, args.dataset, args.step, args.allow_review)
    else:
        status = {"ignore": "ignored", "resolve": "resolved", "reopen": "open"}[args.cmd]
        set_status(ds, status, args.ids, args.dataset, args.error_type, args.note, args.by)


if __name__ == "__main__":
    main()
