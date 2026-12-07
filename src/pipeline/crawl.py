"""
step 0 of the pipeline when it's run end to end (src/run.py): CRAWL + make sure the mappings can be used

    1. crawl the folder (src/crawler/crawler.py): a provider that is already mapped with the same columns is
       skipped (no LLM call), a new one is mapped and committed, one whose columns changed is STAGED
    2. approval
         default   nothing is approved for you. a staged run, or columns that still need review, stop the run
                   with the commands to review them - the same rule as the crawler on its own
         bypass    (--crawler-approval-bypass) the crawler's suggestions are accepted as they are: a staged run
                   is approved and committed, every needs_review column is approved. columns a person rejected
                   stay rejected. every auto approval is saved with updated_by = "auto-approve (run.py)", so
                   python src/crawler/crawler.py show <dataset> tells them apart from a person's decisions
    3. check: every provider in the folder has committed mappings that clean can use (clean --check-mappings)

    python -m src.pipeline.crawl synthetic_data/dataset_02_different_columns
    python -m src.pipeline.crawl synthetic_data/dataset_02_different_columns --approval-bypass
"""

import argparse
from argparse import Namespace
from pathlib import Path

from src.config import load_config
from src.crawler import crawler as C
from src.pipeline.clean import check_mappings

BYPASS_BY = "auto-approve (run.py)"


def crawl_runs(conn, dataset):
    n = conn.execute("SELECT count(*) FROM metadata.crawl_runs WHERE dataset=%s", (dataset,)).fetchone()[0]
    conn.commit()
    return n


def approve_needs_review(conn, dataset, staged_run=None):
    """needs_review -> approved, by BYPASS_BY. accepted / approved / rejected columns are left as they are"""
    if staged_run:
        sql, params = "UPDATE metadata.column_mappings_staging SET {} WHERE run_id=%s", [staged_run]
    else:
        sql, params = "UPDATE metadata.column_mappings SET {} WHERE dataset=%s", [dataset]
    cur = conn.execute(sql.format("status='approved', updated_by=%s, updated_at=now()") + " AND status='needs_review'",
                       [BYPASS_BY] + params)
    conn.commit()
    return cur.rowcount


def run(cfg, folder, approval_bypass=False, allow_review=False):
    folder = Path(folder)
    if not folder.is_dir():
        raise SystemExit(f"input folder not found: {folder}")
    dataset = folder.resolve().name  # the crawler's dataset name, same as every step's Path(folder).name
    result = {"step": "crawl", "dataset": dataset, "new": [], "skipped": [], "failed": [], "files": []}
    conn = C.db_connect(cfg)
    before = crawl_runs(conn, dataset)
    C.cmd_crawl(Namespace(folder=str(folder), dataset=dataset, depth=None, batch_size=None, model=None, fresh=False,
                          profile_only=False), cfg)
    (result["new"] if crawl_runs(conn, dataset) > before else result["skipped"]).append(dataset)

    staged = C.latest_staged_run(conn, dataset)
    conn.commit()
    if staged and not approval_bypass:
        result["failed"].append(
            f"{dataset}: the columns changed, the new mapping is staged (run {staged}). review it: "
            f"python src/crawler/crawler.py show {dataset} --staged, then commit {dataset} - "
            "or rerun with --crawler-approval-bypass to accept it as is")
        return result
    if approval_bypass:
        approved = 0
        if staged:
            approved += approve_needs_review(conn, dataset, staged)
            C.cmd_commit(Namespace(dataset=dataset, run=None), cfg)
        approved += approve_needs_review(conn, dataset)
        print(f"crawler approval bypass: {approved} column(s) approved automatically"
              + (f", staged run {staged} committed" if staged else ""))

    _, found = check_mappings(cfg, str(folder), allow_review=allow_review)
    for provider, state in found.items():
        result["files"].append({"provider": provider, "mappings": state})
        if state != "ok":
            result["failed"].append(f"{provider}: {state}" + ("" if approval_bypass else
                                                               " - or rerun with --crawler-approval-bypass"))
    return result


def main():
    ap = argparse.ArgumentParser(description="crawl a folder and check its mappings can be used")
    ap.add_argument("folder")
    ap.add_argument("--approval-bypass", action="store_true", help="accept the crawler's mappings without review")
    ap.add_argument("--allow-review", action="store_true", help="let columns that need review through unapproved")
    ap.add_argument("--config")
    args = ap.parse_args()
    res = run(load_config(args.config), args.folder, args.approval_bypass, args.allow_review)
    for f in res["files"]:
        print(f"   {f['provider']}: {f['mappings']}")
    for x in res["failed"]:
        print(f"   ! {x}")
    if res["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
