"""
delete a dataset from the whole pipeline - every storage, every step - as if it had never been run.

    python run.py --delete dataset_01_standard          # shows what would go, asks you to type the name
    python run.py --delete dataset_01_standard --yes    # no question (scripts, airflow)
    python run.py --delete all --yes                    # every dataset, and the LLM answer cache
    python -m src.purge dataset_01_standard --dry-run   # only show what would go

what goes, for that dataset:
    metadata     raw_files, provider_freshness, review_queue (decisions too), eval_runs, llm_calls, and the crawler's
                 crawl runs, source tables and column mappings (approved ones too)
    land         the raw copies of the delivered files (minio bucket or local folder)
    staging      every step's output (clean ... profiles, enrich index) and the dead letters
    destination  persons (+ facts, embeddings), matches, enriched_fields, provider_freshness, corrections
    files        the crawler's schema_mapping.json under [crawler] output_dir

what stays:
    the input folder itself, and the files `export` wrote to --out (they are yours, not the pipeline's)
    llm_cache   shared by every dataset (answers are keyed by the prompt, not by dataset); `--delete all` clears it
    the trained matcher (models/matcher.json in staging): it isn't data of one dataset

after it the next `python run.py --input <folder>` starts from zero: crawl, land, ... as on the first run.
the order is destination first (what people and agents see disappears first), metadata last: if it stops half way,
running it again finishes the job.
"""

import argparse
import sys
from pathlib import Path

from src.config import ROOT, load_config, use_local

ALL = "all"
# metadata tables with a dataset column (the crawler's in schema metadata: children before parents)
META_TABLES = ["review_queue", "eval_runs", "llm_calls", "provider_freshness", "raw_files"]
CRAWLER_TABLES = ["metadata.column_mappings_staging", "metadata.column_mappings", "metadata.source_tables",
                  "metadata.crawl_runs"]
DEST_TABLES = ["corrections", "matches", "enriched_fields", "provider_freshness", "persons"]  # persons: + facts, vectors


def run_sql(conn, sql, params=()):
    conn.execute(sql, params)
    conn.commit()


def exists(conn, table):
    found = conn.execute("SELECT to_regclass(%s)", (table,)).fetchone()[0]
    conn.commit()
    return found is not None


# ------------------------------------------------------------------ each storage: (what, count, delete function)

def metadata_items(conn, dataset):
    out = []
    for t in META_TABLES + CRAWLER_TABLES:
        if not exists(conn, t):
            continue
        sql = f"FROM {t} WHERE dataset=%s"
        n = conn.execute(f"SELECT count(*) {sql}", (dataset,)).fetchone()[0]
        out.append((f"metadata  {t}", n, lambda sql=sql: run_sql(conn, f"DELETE {sql}", (dataset,))))
    conn.commit()
    return out


def destination_items(dest, dataset):
    out, s = [], dest.schema
    for t in DEST_TABLES:
        sql = f"FROM {s}.{t} WHERE dataset=%s"
        n = dest.conn.execute(f"SELECT count(*) {sql}", (dataset,)).fetchone()[0]
        label = f"destination  {s}.{t}" + (" (+ their facts and embeddings)" if t == "persons" else "")
        out.append((label, n, lambda sql=sql: run_sql(dest.conn, f"DELETE {sql}", (dataset,))))
    dest.conn.commit()
    return out


def datastore_items(ds, dataset, label):
    """step outputs (+ dead letters if they live here). parquet files or postgres rows"""
    parts = ds.parts(dataset=dataset)
    if not parts:
        return []
    rows = sum(p[4] for p in parts)
    steps = sorted({p[0] for p in parts})
    if hasattr(ds, "store"):                         # FileDataStore: one parquet file per part
        keys = [f"{st}/{d}/{prov}/{part}.parquet" for st, d, prov, part, _ in parts]
        return [(f"{label}  {len(keys)} parquet files, {rows} rows ({', '.join(steps)}) in {ds.where()}", len(keys),
                 lambda: ds.store.delete(keys))]

    def delete():                                    # PgDataStore: one table per step
        for st in steps:
            ds.conn.execute(f"DELETE FROM {ds._table(st)} WHERE dataset=%s", (dataset,))
        ds.conn.commit()
    return [(f"{label}  {rows} rows ({', '.join(steps)}) in {ds.where()}", rows, delete)]


def land_items(cfg, dataset):
    from src.storage import open_store
    st = open_store(cfg, cfg["land"]["store"], cfg["land"]["local_dir"])
    keys = st.list(f"{dataset}/")
    return [(f"land  {len(keys)} raw file copies in {st.where()}/{dataset}/", len(keys), lambda: st.delete(keys))]


def file_items(cfg, dataset):
    folder = ROOT / cfg.get("crawler", {}).get("output_dir", "out/crawler") / dataset
    files = [p for p in folder.rglob("*") if p.is_file()] if folder.is_dir() else []

    def delete():
        for p in files:
            p.unlink(missing_ok=True)
        for d in sorted((p for p in folder.rglob("*") if p.is_dir()), reverse=True):
            d.rmdir()
        if folder.is_dir():
            folder.rmdir()
    return [(f"files  crawler output {folder}", len(files), delete)]


# ------------------------------------------------------------------ the plan and doing it

def datasets(cfg):
    """every dataset any storage knows about"""
    from src.db import get_conn
    from src.destination import open_destination
    from src.datastore import open_datastore
    conn, names = get_conn(cfg), set()
    for t in META_TABLES + CRAWLER_TABLES:
        if exists(conn, t):
            names |= {r[0] for r in conn.execute(f"SELECT DISTINCT dataset FROM {t} WHERE dataset IS NOT NULL")}
    conn.commit()
    dest = open_destination(cfg)
    names |= {r[0] for r in dest.conn.execute(f"SELECT DISTINCT dataset FROM {dest.schema}.matches")}
    dest.conn.commit()
    names |= {p[1] for p in open_datastore(cfg).parts()}
    return sorted(names)


def plan(cfg, dataset):
    """[(what, how many, delete function)] for one dataset, in the order they are deleted"""
    from src.datastore import open_datastore
    from src.db import get_conn
    from src.deadletter import open_deadletter_store
    from src.destination import open_destination
    items = destination_items(open_destination(cfg), dataset)
    ds = open_datastore(cfg)
    items += datastore_items(ds, dataset, "staging")
    dl = open_deadletter_store(cfg)
    if dl.where() != ds.where():                     # [dead_letter] store = "metadata": its own place
        items += datastore_items(dl, dataset, "dead letters")
    items += land_items(cfg, dataset)
    items += file_items(cfg, dataset)
    items += metadata_items(get_conn(cfg), dataset)  # last: the bookkeeping that says what was done
    return items


def cache_items(cfg):
    from src.db import get_conn
    conn = get_conn(cfg)
    if not exists(conn, "llm_cache"):
        return []
    n = conn.execute("SELECT count(*) FROM llm_cache").fetchone()[0]
    conn.commit()
    return [("metadata  llm_cache (every cached LLM answer)", n, lambda: run_sql(conn, "DELETE FROM llm_cache"))]


def show(name, items):
    total = sum(n for _, n, _ in items)
    print(f"{name}: {total} item(s)" if total else f"{name}: nothing stored")
    for what, n, _ in items:
        if n:
            print(f"   {n:>8}  {what}")
    return total


def purge(cfg, target, yes=False, dry_run=False, ask=input):
    """target = a dataset name or 'all'. -> {dataset: items deleted}"""
    names = datasets(cfg) if target == ALL else [target]
    plans = {name: plan(cfg, name) for name in names}
    if target == ALL:
        plans["(shared)"] = cache_items(cfg)
    totals = {name: show(name, items) for name, items in plans.items()}
    if not any(totals.values()):
        print("nothing to delete")
        return {}
    if dry_run:
        print("dry run: nothing deleted")
        return {}
    print("\nthis can't be undone. the input folders and exported files are not touched.")
    if not yes:
        if not sys.stdin.isatty():
            raise SystemExit("not deleted: add --yes to delete without a question")
        if ask(f"type {target!r} to delete it: ").strip() != target:
            raise SystemExit("not deleted")
    for name, items in plans.items():
        for what, n, delete in items:
            if n:
                delete()                             # each one commits on its own
        print(f"deleted {name}")
    return totals


def main(argv=None):
    ap = argparse.ArgumentParser(description="delete a dataset (or all) from every storage of the pipeline")
    ap.add_argument("dataset", help="dataset name (its input folder's name), or 'all'")
    ap.add_argument("--yes", action="store_true", help="don't ask")
    ap.add_argument("--dry-run", action="store_true", help="only show what would be deleted")
    ap.add_argument("--local", action="store_true")
    ap.add_argument("--config")
    a = ap.parse_args(argv)
    use_local(a.local)
    purge(load_config(a.config), Path(a.dataset).name, a.yes, a.dry_run)


if __name__ == "__main__":
    main()
