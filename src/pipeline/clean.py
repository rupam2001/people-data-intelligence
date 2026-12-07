"""
step 2 of the pipeline: CLEAN

    1. INPUT    find landed files that aren't cleaned, check the crawler's committed mappings,
                hand each file to the cleaner as a CleanInput
    2. CLEANER  clean(inp) -> CleanResult. pluggable: [clean] engine in config.toml (module:function).
                default = src/pipeline/cleaners/python_cleaner.py. write your own with pandas/spark/...
                -> see src/pipeline/cleaners/__init__.py for the contract
    3. OUTPUT   check what the cleaner returned, add provenance + content_hash, drop exact duplicates,
                write rows to the datastore (step "clean"), bad rows + failed files as dead letters (datastore too),
                set raw_files.cleaned_at

    python -m src.pipeline.clean dataset_02_different_columns
    python -m src.pipeline.clean dataset_02_different_columns --redo        # clean again
    python -m src.pipeline.clean dataset_02_different_columns --engine my.module:clean
    python -m src.pipeline.clean --list                                    # files, rows, dead letters
    python -m src.deadletter list dataset_02_different_columns             # what was rejected and why

what clean does NOT do: decide which version of a record is the newest (base vs updates, late records),
fix typos in names, or normalise companies/phones. later steps do that.
"""

import argparse
import hashlib
import importlib
import json
import math
import re
import tempfile
from pathlib import Path

from src.config import load_config
from src.datastore import open_datastore
from src.db import ensure_schema, get_conn
from src.deadletter import (FileError, failed_files, open_counts, open_deadletter_store, record_file_failure,
                            record_file_result)
from src.pipeline.cleaners import CleanInput, CleanResult
from src.storage import read_stored

DEFAULT_ENGINE = "src.pipeline.cleaners.python_cleaner:clean"


# ================================================================== 1. INPUT

def load_mappings(conn, dataset):
    """{provider: {"cols": {source_column: target or None}, "run_id": n, "review": [columns]}}
    from the COMMITTED crawler mappings. rejected mappings and target null = drop the column"""
    out = {}
    rows = conn.execute(
        "SELECT m.provider, m.source_column, m.target_field, m.status, t.run_id FROM metadata.column_mappings m "
        "JOIN metadata.source_tables t ON t.dataset = m.dataset AND t.provider = m.provider "
        "WHERE m.dataset=%s ORDER BY m.provider, m.position", (dataset,)).fetchall()
    for provider, col, target, status, run_id in rows:
        p = out.setdefault(provider, {"cols": {}, "run_id": run_id, "review": []})
        p["cols"][col] = None if status == "rejected" else target
        if status == "needs_review":
            p["review"].append(col)
    return out


def check_mappings(cfg, folder_or_dataset, allow_review=False):
    """before anything runs (the first airflow task): does every provider have committed mappings clean can use?
    providers come from the folder's files (same rules as land) or, for a dataset name, from what has landed.
    -> (dataset, {provider: "ok" | problem})"""
    from src.crawler.crawler import discover  # only needed here
    path = Path(folder_or_dataset)
    dataset = path.name
    conn = get_conn(cfg)
    if path.is_dir():
        providers = sorted(discover(path.resolve(), cfg["crawler"]))
    else:
        providers = [r[0] for r in conn.execute("SELECT DISTINCT provider FROM raw_files WHERE dataset=%s ORDER BY 1",
                                                (dataset,)).fetchall()]
    maps = load_mappings(conn, dataset)
    conn.commit()
    out = {}
    for prov in providers:
        m = maps.get(prov)
        if not m:
            out[prov] = "no committed mapping - run: python src/crawler/crawler.py crawl <folder>, then commit"
        elif m["review"] and not allow_review:
            out[prov] = f"needs review: {', '.join(m['review'])} (approve them in the crawler, or --allow-review)"
        else:
            out[prov] = "ok"
    return dataset, out


def files_to_clean(conn, dataset, provider=None, file_ids=None):
    rows = conn.execute(
        "SELECT file_id, provider, delivery, file_name, sha256, stored_at, cleaned_at FROM raw_files "
        "WHERE dataset=%s AND (%s::text IS NULL OR provider=%s) AND (%s::int[] IS NULL OR file_id = ANY(%s::int[])) "
        "ORDER BY provider, delivery, file_id", (dataset, provider, provider, file_ids, file_ids)).fetchall()
    keys = ["file_id", "provider", "delivery", "file_name", "sha256", "stored_at", "cleaned_at"]
    return [dict(zip(keys, r)) for r in rows]


def make_input(cfg, f, maps, dataset, allow_review, tmp_dir):
    """one landed file -> CleanInput. raises ValueError if its mappings aren't ready"""
    m = maps.get(f["provider"])
    if not m:
        raise FileError("no_mapping", f"no committed mapping for {f['provider']} - run the crawler on this dataset first")
    if m["review"] and not allow_review:
        raise FileError("needs_review", f"mappings still need review: {', '.join(m['review'])} "
                         "(approve/fix them in the crawler, or use --allow-review)")
    return CleanInput(dataset=dataset, provider=f["provider"], delivery=f["delivery"], file_name=f["file_name"],
                      raw_file_id=f["file_id"], columns=m["cols"], canonical=list(cfg["canonical_schema"]),
                      mapping_run=m["run_id"], stored_at=f["stored_at"],
                      loader=lambda: read_stored(cfg, f["stored_at"]), tmp_dir=tmp_dir)


# ================================================================== 2. CLEANER

def load_engine(spec):
    """'package.module:function' -> the function"""
    module, _, name = spec.partition(":")
    try:
        fn = getattr(importlib.import_module(module), name or "clean")
    except (ImportError, AttributeError) as e:
        raise SystemExit(f"can't load cleaner '{spec}' ({e}). format: package.module:function")
    if not callable(fn):
        raise SystemExit(f"cleaner '{spec}' is not a function")
    return fn


# ================================================================== 3. OUTPUT

ISO_UTC = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")


def plain(v):
    """pandas / numpy values -> plain python (NaN -> None, numpy ints -> int, arrays -> lists)"""
    if type(v).__name__ in ("NAType", "NaTType"):
        return None
    if hasattr(v, "tolist") and not isinstance(v, (str, bytes)):
        v = v.tolist()
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, (list, tuple)):
        return [plain(x) for x in v]
    return v


def to_records(x):
    """list of dicts / pandas DataFrame / spark DataFrame -> list of dicts"""
    if x is None:
        return []
    if hasattr(x, "to_dict"):  # pandas
        return x.to_dict(orient="records")
    if hasattr(x, "collect"):  # spark
        return [r.asDict(recursive=True) for r in x.collect()]
    return [dict(r) for r in x]


def check_field(name, v):
    """value rules every cleaner must follow. returns the value, raises ValueError with a reason"""
    if name == "record_id":
        if not isinstance(v, str) or not v.strip():
            raise ValueError(f"record_id must be non-empty text, got {v!r}")
    elif name == "updated_at":
        if v is not None and not (isinstance(v, str) and ISO_UTC.match(v)):
            raise ValueError(f"updated_at must be null or YYYY-MM-DDTHH:MM:SSZ, got {v!r}")
    elif name == "deleted":
        v = False if v is None else v
        if not isinstance(v, bool):
            raise ValueError(f"deleted must be true/false, got {v!r}")
    elif name == "skills":
        v = [] if v is None else v
        if not isinstance(v, list) or not all(isinstance(x, str) for x in v):
            raise ValueError(f"skills must be a list of text, got {v!r}")
    elif name == "years_experience":
        if v is not None and (isinstance(v, bool) or not isinstance(v, (int, float))):
            raise ValueError(f"years_experience must be a number or null, got {v!r}")
        if isinstance(v, float) and v.is_integer():
            v = int(v)  # pandas gives 5.0 where python gives 5 - same value, same content_hash whatever the cleaner
    elif v is not None and not isinstance(v, str):
        raise ValueError(f"{name} must be text or null, got {type(v).__name__} {v!r}")
    return v


def check_output(inp, result):
    """what the cleaner returned -> (rows ready to store, quarantined, stats).
    raises ValueError if the cleaner broke the contract (then nothing of the file is written)"""
    if not isinstance(result, CleanResult):
        raise ValueError(f"cleaner must return CleanResult, got {type(result).__name__}")
    allowed = set(inp.canonical) | {"row_no", "issues"}
    rows, seen, duplicates, with_issues = [], set(), 0, 0
    for i, r in enumerate(to_records(result.rows)):
        r = {k: plain(v) for k, v in r.items()}
        where = f"row {i + 1} (row_no {r.get('row_no')})"
        extra = set(r) - allowed
        if extra:
            raise ValueError(f"cleaner returned unknown field(s) {sorted(extra)} in {where}")
        if not isinstance(r.get("row_no"), int) or isinstance(r.get("row_no"), bool) or r["row_no"] < 1:
            raise ValueError(f"{where}: row_no must be a whole number >= 1")
        out = {"dataset": inp.dataset, "provider": inp.provider, "delivery": inp.delivery,
               "raw_file_id": inp.raw_file_id, "row_no": r["row_no"], "mapping_run": inp.mapping_run}
        for f in inp.canonical:
            try:
                out[f] = check_field(f, r.get(f))
            except ValueError as e:
                raise ValueError(f"cleaner returned bad data in {where}: {e}")
        issues = r.get("issues") or []
        if not isinstance(issues, list) or not all(isinstance(x, str) for x in issues):
            raise ValueError(f"{where}: issues must be a list of text")
        # fingerprint of the content without updated_at: later steps use it to tell a real change from a repeat
        content = {f: out[f] for f in inp.canonical if f != "updated_at"}
        out["content_hash"] = hashlib.sha1(json.dumps(content, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        out["issues"] = issues
        key = (out["record_id"], out["content_hash"], out["updated_at"])
        if key in seen:  # exact same record twice in one file -> keep the first
            duplicates += 1
            continue
        seen.add(key)
        with_issues += bool(issues)
        rows.append(out)

    bad = []  # -> dead_letter: (row_no, record_id, error_type, reason, raw line)
    for q in to_records(result.quarantined):
        q = {k: plain(v) for k, v in q.items()}
        if not isinstance(q.get("row_no"), int) or not isinstance(q.get("reason"), str):
            raise ValueError(f"quarantined rows need row_no (int) and reason (text), got {q!r}")
        bad.append((q["row_no"], q.get("record_id"), q.get("error_type") or "invalid_row", q["reason"],
                    str(q.get("raw_line") or "")))
    return rows, bad, {"rows": len(rows), "dead_letters": len(bad),
                       "duplicates": duplicates, "rows_with_issues": with_issues}


def save_output(conn, ds, dl, f, dataset, rows, bad):
    # order matters: data, then dead letters, then "done". a crash before "done" just means the file is cleaned
    # again next time (same output; its dead letters count one extra attempt)
    ds.write("clean", dataset, f["provider"], f["sha256"], rows)  # replaces this file's part, so --redo is safe
    record_file_result(dl, "clean", dataset, f["provider"], f["file_id"], bad)
    conn.execute("UPDATE raw_files SET cleaned_at=now() WHERE file_id=%s", (f["file_id"],))
    conn.commit()


# ================================================================== the step: 1 -> 2 -> 3 per file

def run(cfg, folder_or_dataset, dataset=None, redo=False, provider=None, allow_review=False, engine=None,
        file_ids=None, dead_letters=None):
    dataset = dataset or Path(folder_or_dataset).name
    engine = engine or cfg.get("clean", {}).get("engine", DEFAULT_ENGINE)
    clean_fn = load_engine(engine)
    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    dl = dead_letters or open_deadletter_store(cfg)  # [dead_letter] store
    maps = load_mappings(conn, dataset)
    files = files_to_clean(conn, dataset, provider, file_ids)
    if not files:
        raise SystemExit(f"nothing landed for '{dataset}' - run: python -m src.pipeline.land <folder>")

    result = {"step": "clean", "dataset": dataset, "engine": engine, "new": [], "skipped": [], "failed": [],
              "files": []}
    for f in files:
        label = f"{f['provider']}/{f['delivery']}/{f['file_name']}"
        if f["cleaned_at"] and not redo:
            result["skipped"].append(label)
            continue
        with tempfile.TemporaryDirectory() as tmp:  # for inp.local_path(), removed after each file
            try:
                inp = make_input(cfg, f, maps, dataset, allow_review, tmp)    # 1. input
                try:
                    cleaned = clean_fn(inp)                                   # 2. cleaner
                except ValueError:
                    raise
                except Exception as e:  # noqa: BLE001 - a bug in the cleaner fails this file, not the whole run
                    raise FileError("cleaner_crashed", f"cleaner crashed: {type(e).__name__}: {e}") from e
                try:
                    rows, bad, stats = check_output(inp, cleaned)             # 3. output (check)
                except FileError:
                    raise
                except ValueError as e:
                    raise FileError("bad_cleaner_output", str(e)) from e
            except ValueError as e:  # the whole file failed -> dead letter, the rest carries on
                error_type = getattr(e, "error_type", "rejected_by_cleaner")
                record_file_failure(dl, "clean", dataset, f["provider"], f["file_id"], error_type, str(e),
                                    payload=f["stored_at"])
                result["failed"].append(f"{label}: {e}")
                continue
        save_output(conn, ds, dl, f, dataset, rows, bad)                        # 3. output (write)
        result["new"].append(label)
        result["files"].append({"file": label, **stats})
    return result


# ================================================================== looking at results

def list_cleaned(cfg, dataset=None):
    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    dl = open_deadletter_store(cfg)
    counts = {(d, part): n for _, d, _, part, n in ds.parts("clean", dataset)}
    dead = open_counts(dl, "clean", dataset)
    failed = failed_files(dl, "clean", dataset)
    rows = conn.execute(
        "SELECT f.dataset, f.provider, f.delivery, f.file_name, f.sha256, f.cleaned_at, f.file_id "
        "FROM raw_files f WHERE (%s::text IS NULL OR f.dataset=%s) ORDER BY 1, 2, 3, f.file_id",
        (dataset, dataset)).fetchall()
    if not rows:
        print("nothing landed yet")
    print(f"({ds.where()})")
    for d, prov, dlv, name, sha, cleaned, fid in rows:
        n = counts.get((d, sha))
        state = f"{n:>6} rows  {dead.get(fid, 0):>3} open dead letters" if cleaned else "   not cleaned yet"
        if fid in failed:
            state += "   ! last run failed (python -m src.deadletter list)"
        print(f"  {d:<32} {prov:<11} {dlv:<8} {name:<18} {state}")


def main():
    ap = argparse.ArgumentParser(description="clean landed files: apply mappings, fix values, bad rows to dead_letter")
    ap.add_argument("dataset", nargs="?", help="dataset name or its folder (synthetic_data/dataset_02_...)")
    ap.add_argument("--redo", action="store_true", help="clean files again even if already cleaned")
    ap.add_argument("--provider", help="only this provider")
    ap.add_argument("--allow-review", action="store_true", help="use mappings even if some still need review")
    ap.add_argument("--engine", help=f"cleaner to use, module:function (default: [clean] engine, or {DEFAULT_ENGINE})")
    ap.add_argument("--list", action="store_true", help="show files and how many rows each gave")
    ap.add_argument("--check-mappings", action="store_true",
                    help="only check every provider has usable committed mappings (exit 1 if not). no data is read")
    ap.add_argument("--config")
    args = ap.parse_args()

    cfg = load_config(args.config)
    name = Path(args.dataset).name if args.dataset else None
    if args.list:
        return list_cleaned(cfg, name)
    if not name:
        ap.error("give a dataset (or use --list)")
    if args.check_mappings:
        dataset, found = check_mappings(cfg, args.dataset, args.allow_review)
        if not found:
            raise SystemExit(f"no providers found for {dataset} (give the input folder, or land it first)")
        for prov, state in found.items():
            print(f"   {'ok' if state == 'ok' else '!!'} {prov:<12} {state}")
        bad = [p for p, st in found.items() if st != "ok"]
        if bad:
            raise SystemExit(f"mappings not ready for {dataset}: {', '.join(bad)}")
        return print(f"mappings ready for {dataset}: {', '.join(found)}")

    res = run(cfg, name, redo=args.redo, provider=args.provider, allow_review=args.allow_review, engine=args.engine)
    print(f"clean {res['dataset']} (cleaner: {res['engine']}): {len(res['new'])} cleaned, "
          f"{len(res['skipped'])} already cleaned, {len(res['failed'])} failed")
    for f in res["files"]:
        print(f"   + {f['file']:<36} {f['rows']:>6} rows  {f['dead_letters']:>3} dead letters  "
              f"{f['duplicates']:>3} duplicates  {f['rows_with_issues']:>4} rows with fixed-up values")
    for x in res["skipped"]:
        print(f"   = {x}  (already cleaned, use --redo to clean again)")
    for x in res["failed"]:
        print(f"   ! {x}")
    if res["failed"] or any(f["dead_letters"] for f in res["files"]):
        print(f"   details: python -m src.deadletter list {res['dataset']}")
    if res["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
