"""
step 1 of the pipeline: LAND

keeps an untouched copy of every incoming file (minio/s3, or a local folder) and writes one row
per file into raw_files. it does not read the rows - that is the clean step's job.

    python -m src.pipeline.land synthetic_data/dataset_02_different_columns
    python -m src.pipeline.land synthetic_data/dataset_02_different_columns --store local
    python -m src.pipeline.land --list                    # what has landed so far

rules (same for every step, so they can be chained by src/run.py or an airflow dag later):
  - run(cfg, folder, ...) does the work and returns a small dict. main() only parses the command line
  - exit code != 0 when something is wrong
  - safe to run again: a file whose sha256 is already stored for this dataset is skipped
  - it only says "arrived". whether a file was cleaned / enriched is tracked per step in raw_files
"""

import argparse
import hashlib
from pathlib import Path

from src.config import load_config
from src.crawler.crawler import discover  # same file rules as the crawler (patterns, truth.csv excluded)
from src.db import ensure_schema, get_conn
from src.storage import open_store


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):  # 1 MB at a time, files can be big
            h.update(chunk)
    return h.hexdigest()


def delivery_of(path, folder):
    """'base' for files directly in the folder, otherwise the subfolder name (updates/...)"""
    parent = path.parent.relative_to(folder)
    return "base" if str(parent) == "." else parent.as_posix()


def run(cfg, folder, dataset=None, store=None):
    folder = Path(folder).resolve()
    if not folder.is_dir():
        raise SystemExit(f"not a folder: {folder}")
    dataset = dataset or folder.name
    tables = discover(folder, cfg["crawler"])
    if not tables:
        raise SystemExit(f"no data files found in {folder}")

    conn = get_conn(cfg)
    ensure_schema(conn)
    st = open_store(cfg, store or cfg["land"]["store"], cfg["land"]["local_dir"])

    result = {"step": "land", "dataset": dataset, "new": [], "skipped": []}
    for provider, paths in sorted(tables.items()):
        for path in paths:
            sha = sha256_of(path)
            label = f"{provider}/{delivery_of(path, folder)}/{path.name}"
            if conn.execute("SELECT 1 FROM raw_files WHERE dataset=%s AND sha256=%s", (dataset, sha)).fetchone():
                result["skipped"].append(label)
                continue
            key = f"{dataset}/{provider}/{delivery_of(path, folder)}/{sha}{path.suffix}"
            stored_at = st.put(key, path)  # copy first, then write the row. a crash in between just
            conn.execute(                  # means we copy the same bytes again next time
                "INSERT INTO raw_files (dataset, provider, delivery, file_name, sha256, size_bytes, stored_at) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (dataset, sha256) DO NOTHING",
                (dataset, provider, delivery_of(path, folder), path.name, sha, path.stat().st_size, stored_at))
            conn.commit()  # one file at a time, so a crash keeps what is already done
            result["new"].append(label)
    return result


def list_files(cfg, dataset=None):
    conn = get_conn(cfg)
    ensure_schema(conn)
    rows = conn.execute(
        "SELECT file_id, dataset, provider, delivery, file_name, size_bytes, sha256, landed_at, cleaned_at "
        "FROM raw_files WHERE (%s::text IS NULL OR dataset=%s) ORDER BY dataset, provider, delivery, file_id",
        (dataset, dataset)).fetchall()
    if not rows:
        print("nothing landed yet")
    for fid, ds, prov, dlv, name, size, sha, landed, cleaned in rows:
        print(f"{fid:>4}  {ds:<32} {prov:<11} {dlv:<8} {size / 1024:>8.1f} KB  {sha[:10]}  "
              f"landed {landed:%Y-%m-%d %H:%M}  cleaned: {'yes' if cleaned else '-'}")


def main():
    ap = argparse.ArgumentParser(description="land raw files: store an untouched copy and record it in raw_files")
    ap.add_argument("folder", nargs="?", help="folder with the provider files")
    ap.add_argument("--dataset", help="name to store them under (default: folder name)")
    ap.add_argument("--store", choices=["s3", "local"], help="where to keep the copies (default: [land] store in config.toml)")
    ap.add_argument("--list", action="store_true", help="show landed files instead of landing")
    ap.add_argument("--config", help="path to config.toml (default: project root)")
    args = ap.parse_args()

    cfg = load_config(args.config)
    if args.list:
        return list_files(cfg, args.dataset or (Path(args.folder).name if args.folder else None))
    if not args.folder:
        ap.error("give a folder, or use --list")
    res = run(cfg, args.folder, args.dataset, args.store)
    print(f"land {res['dataset']}: {len(res['new'])} new, {len(res['skipped'])} already landed")
    for x in res["new"]:
        print(f"   + {x}")
    for x in res["skipped"]:
        print(f"   = {x}  (same content, skipped)")


if __name__ == "__main__":
    main()
