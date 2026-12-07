"""
main entry point - the "one run command" (python run.py in the project root does the same)

    python run.py --input <folder> [--out <folder>] [--crawler-approval-bypass] [--local]
    python run.py --delete <dataset>|all [--yes] [--dry-run]     # remove it from every storage (src/purge.py)
    python -m src.run --input <folder> ...

runs every pipeline step in order. each step is also a command of its own (python -m src.pipeline.land ...)
and exposes run(cfg, folder, ...) -> dict, so this file just calls them one after another.

order: crawl -> land -> clean -> merge -> enrich -> normalize -> resolve -> profiles -> embed -> publish -> export
    crawl   src/pipeline/crawl.py: maps the columns of new providers (LLM), then checks every provider has usable
            mappings. without --crawler-approval-bypass the run stops when a mapping needs a person's review;
            with it, the crawler's suggestions are approved automatically (and marked so). --skip-crawl: the
            mappings are already committed, go straight to land (that's what the airflow DAG does)
    export  src/export_local.py: the destination -> <out>/matches.csv + <out>/enriched.jsonl

no LLM key? it still runs: the crawler maps columns from their values + names (src/crawler/heuristic.py) and
enrich reads free text with rules (src/enrich/text_rules.py). --no-llm forces that (PDI_NO_LLM=1). if the
LLM stops mid-run (quota, unreachable) enrich finishes with the rules. embed: if the embedding model can't load
(offline, first run) the run goes on without vectors - search then uses keywords only.

--local: no docker needed - postgres 16 + pgvector from the pgserver pip package (data in out/pg), staging and
land in out/ instead of minio. same as PDI_LOCAL=1, which every other command honours too.

every step skips what it already did, so running the same command again is cheap and never duplicates data.
"""

import argparse
import os
import sys
from pathlib import Path

from src import export_local, freshness
from src.config import load_config, use_local
from src.destination import open_destination
from src.llm import NO_LLM_ENV, describe, llm_or_none
from src.pipeline import clean, crawl, embed, enrich, land, merge, normalize, profiles, publish, resolve

# (name, function(cfg, args)). the airflow DAG runs these same steps as tasks (tests/test_airflow_dag.py)
STEPS = [
    ("land", lambda cfg, a: land.run(cfg, a.input, store=a.store)),
    ("clean", lambda cfg, a: clean.run(cfg, a.input, allow_review=a.allow_review)),
    ("merge", lambda cfg, a: merge.run(cfg, a.input)),
    ("enrich", lambda cfg, a: enrich.run(cfg, a.input, max_enrich=getattr(a, "max_enrich", None))),  # uses the LLM: slow the first time, cached after
    ("normalize", lambda cfg, a: normalize.run(cfg, a.input)),
    ("resolve", lambda cfg, a: resolve.run(cfg, a.input)),  # needs a trained matcher (or [resolve] method = "rules")
    ("profiles", lambda cfg, a: profiles.run(cfg, a.input)),  # -> staging
    ("embed", lambda cfg, a: embed_step(cfg, a)),             # [llm.tasks.embedding] provider (local by default)
    ("publish", lambda cfg, a: publish.run(cfg, a.input)),    # staging -> [destination] (postgres schema serving)
    ("export", lambda cfg, a: export_step(cfg, a)),          # destination -> <out>/matches.csv + enriched.jsonl
]
# branches: after publish, next to export, never stop the run (the airflow DAG has the same, tests check it)
BRANCHES = [
    ("evaluate", lambda cfg, a: evaluate_step(cfg, a)),   # answer keys -> eval_runs; skipped without one
]
# runs before STEPS unless --skip-crawl. not in STEPS: in airflow a person reviews mappings, it isn't a task
CRAWL = ("crawl", lambda cfg, a: crawl.run(cfg, a.input, a.crawler_approval_bypass, a.allow_review))


def embed_step(cfg, a):
    """vectors are for search only: without them matches.csv + enriched.jsonl still come out"""
    try:
        return embed.run(cfg, a.input)
    except (SystemExit, Exception) as e:  # noqa: BLE001 - model download / provider failure
        print(f"   !! embed skipped ({type(e).__name__}: {str(e)[:200]}). published without vectors: search uses "
              f"keywords only. run python -m src.pipeline.embed {a.input} later to add them")
        return {"new": [], "skipped": [Path(a.input).name], "failed": []}


def llm_mode(cfg):
    """one line per LLM task: which model, or the no-LLM fallback and why"""
    for task, fallback in [("schema_mapping", "columns mapped from values + names"),
                           ("enrichment", "free text read by rules")]:
        s, why = llm_or_none(cfg, task)
        print(f"   {task:<15} " + (describe(s) if s else f"no LLM: {fallback}  ({why})"))


def evaluate_step(cfg, a):
    from src.evaluate.report import evaluate_run, save, show
    r = evaluate_run(cfg, Path(a.input).name, a.input)
    if "skipped" not in r:
        save(cfg, "run", r["dataset"], r)
    show(r)
    return {"new": [] if "skipped" in r else [r["dataset"]], "skipped": [r["dataset"]] if "skipped" in r else [],
            "failed": []}


def export_step(cfg, a):
    s = export_local.export(open_destination(cfg), Path(a.input).name, a.out)
    return {"new": [s["dataset"]], "skipped": [], "failed": [],
            "files": [{k: s[k] for k in ("records", "people", "found", "unsupported", "missing", "out")}]}


def true_false(v):
    """--crawler-approval-bypass, --crawler-approval-bypass true / false / =true ..."""
    s = str(v).strip().lower()
    if s in ("true", "1", "yes", "y", "on"):
        return True
    if s in ("false", "0", "no", "n", "off"):
        return False
    raise argparse.ArgumentTypeError(f"expected true or false, got {v!r}")


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="run the whole pipeline on one input folder")
    ap.add_argument("--input", help="folder with provider_a.jsonl / provider_b.csv / provider_c.jsonl "
                                                   "(+ updates/)")
    ap.add_argument("--out", default="out", help="where matches.csv + enriched.jsonl go (default: out/)")
    ap.add_argument("--crawler-approval-bypass", nargs="?", const=True, default=False, type=true_false,
                    metavar="true|false", help="accept the crawler's column mappings without a person's review")
    ap.add_argument("--skip-crawl", action="store_true", help="mappings are already committed: start at land")
    ap.add_argument("--store", choices=["s3", "local"], help="where land keeps raw copies")
    ap.add_argument("--allow-review", action="store_true", help="clean: use mappings even if some still need review")
    ap.add_argument("--local", action="store_true",
                    help="no docker: postgres from pip (pgserver) + local folders instead of minio. same as "
                         "PDI_LOCAL=1")
    ap.add_argument("--no-eval", action="store_true", help="skip the evaluate branch")
    ap.add_argument("--budget", type=float, metavar="USD",
                    help="LLM spending limit for this run (default: [llm] budget_usd). over it: enrich finishes "
                         "with the text rules")
    ap.add_argument("--max-enrich", type=int, metavar="N",
                    help="enrich: at most N records to the LLM (all providers together), the rest by text rules. "
                         "not given = no limit")
    ap.add_argument("--no-llm", action="store_true",
                    help="use no LLM at all: rules for column mapping + free text (same as PDI_NO_LLM=1). "
                         "without an LLM key this happens anyway")
    ap.add_argument("--delete", metavar="DATASET|all",
                    help="delete this dataset from every storage (metadata, land, staging, destination) instead of "
                         "running: the next run starts from zero. 'all' = every dataset + the LLM cache. shows what "
                         "goes and asks first (src/purge.py)")
    ap.add_argument("--yes", action="store_true", help="--delete without the question")
    ap.add_argument("--dry-run", action="store_true", help="--delete: only show what would be deleted")
    ap.add_argument("--config", help="config file (default: config.toml)")
    a = ap.parse_args(argv)
    if not a.input and not a.delete:
        ap.error("--input is required (or --delete <dataset>)")
    return a


def main(argv=None):
    args = parse_args(argv)
    if args.delete:
        from src import purge
        use_local(args.local)
        return purge.purge(load_config(args.config), Path(args.delete).name, args.yes, args.dry_run)
    if not Path(args.input).is_dir():
        raise SystemExit(f"input folder not found: {args.input}")
    sys.stdout.reconfigure(line_buffering=True)  # keep output in order when it goes to a log file (airflow)
    use_local(args.local)
    if args.no_llm:
        os.environ[NO_LLM_ENV] = "1"
    if args.budget is not None:
        os.environ["LLM_BUDGET_USD"] = str(args.budget)   # src/cost.py: one budget for every step of this run
    cfg = load_config(args.config)
    if cfg.get("local_mode"):
        print(f"local mode: postgres {cfg['metadata']['url'].rsplit('host=', 1)[-1]}, files in out/stage + out/raw")
    print("LLM:")
    llm_mode(cfg)
    for name, step in ([] if args.skip_crawl else [CRAWL]) + STEPS:
        print(f"\n=== {name} ===")
        res = step(cfg, args)  # a step that can't run at all raises SystemExit -> run stops here
        print(f"{name}: {len(res['new'])} done, {len(res['skipped'])} skipped (already done)")
        for f in res.get("files", []):
            print("   " + "  ".join(f"{k}: {v}" for k, v in f.items()))
        if res.get("failed"):  # some files failed -> don't run later steps on half the data
            raise SystemExit(f"{name} failed for:\n   " + "\n   ".join(res["failed"]))
    for name, branch in ([] if args.no_eval else BRANCHES):  # off publish: a failure here doesn't undo the output
        print(f"\n=== {name} (branch) ===")
        try:
            branch(cfg, args)
        except Exception as e:  # noqa: BLE001
            print(f"   !! {name} failed: {type(e).__name__}: {str(e)[:300]} (the output files are fine)")
    from src import cost
    m = cost.METER
    limit = cost.budget(cfg.get("llm"))
    print(f"\n=== LLM cost ===\n   {m.calls} calls, {m.cached} answered from the cache, {m.tokens_in} tokens in, "
          f"{m.tokens_out} out: ${m.spent:.4f}" + (f" of the ${limit:.2f} limit" if limit is not None else " (no limit)")
          + f", ${m.saved:.4f} saved by the cache. ledger: python -m src.cost")
    print("\n=== freshness ===")
    freshness.print_report(freshness.report(cfg, Path(args.input).name), freshness.max_age(cfg))
    out = Path(args.out).resolve()
    print(f"\ndone: {out / 'matches.csv'}\n      {out / 'enriched.jsonl'}")


if __name__ == "__main__":
    main()
