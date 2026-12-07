"""
step 4 of the pipeline: ENRICH

fills in profile fields from free text, and adds seniority. one provider of one dataset at a time.

    1. INPUT      merged records of the provider (datastore "merge")                  (fixed)
    2. EXTRACTOR  extract(inp) -> values. pluggable: [enrich] engine in config.toml    (src/enrich/schema.py)
                    src.enrich.extractor:extract   rules first, then the LLM (default)
                    src.enrich.rules:extract       rules only, no LLM
    3. OUTPUT     check every value (grounding, allowed values - src/enrich/validate.py),
                  write datastore "enrich" (one row per record + field, skills one row per skill),
                  records the extractor couldn't do -> dead letters, set raw_files.enriched_at

    python -m src.pipeline.enrich dataset_02_different_columns
    python -m src.pipeline.enrich dataset_02_different_columns --provider provider_c --limit 10   # try it out
    python -m src.pipeline.enrich dataset_02_different_columns --engine src.enrich.rules:extract  # no LLM
    python -m src.pipeline.enrich dataset_02_different_columns --show C000012     # what it found + where
    python -m src.pipeline.enrich dataset_02_different_columns --cache false   # ask the LLM again, save nothing
    python -m src.pipeline.enrich --list
    python -m src.pipeline.enrich dataset_02_different_columns --max-enrich 500   # at most 500 records to the LLM

--max-enrich N caps the records sent to the LLM in one run, all providers together (cached answers count too, so
the same cap always gives the same result). records over the cap are read by the text rules instead, so the
output is still complete. the provider with the most fields left for the LLM goes first (provider C: free text
only), so the cap is spent where the LLM matters most. records over the cap are text-rule reads, so the next run
picks them up ("LLM available now"), again within its cap: a capped enrichment continues run after run, the
records already read by the LLM are kept. no --max-enrich (and no [enrich] max_enrich in config.toml) = no limit.

ONLY WHAT CHANGED IS ENRICHED. datastore step "enrich_index" has one row per record: its content_hash
(input_hash) and how it was read (enriched_with: the LLM + prompt version, the text rules version, or rules) - also
for records where nothing was found. (every value row carries the same two columns.) a rerun keeps the rows of every
record that is the same as last time and redoes only:
    new / changed records                 (content_hash differs, or no rows yet)
    a model or prompt change              (read by an LLM / prompt version other than the one configured now)
    text rules, once an LLM is available  (e.g. the first run had no key, or a --max-enrich / --budget cap)
    a text rules version change
    records named in force= (review decisions, src/review.py)
--redo enriches every record again. the summary says what was kept and why the rest was redone.

LLM answers are cached (postgres llm_cache), so running it again costs nothing for unchanged records.
--cache false turns that off for one run: every batch calls the model, and nothing is read from or saved to the cache.
"""

import argparse
import importlib
import time
from pathlib import Path

from src.config import load_config
from src.datastore import open_datastore
from src.db import ensure_schema, get_conn, retry_db
from src.deadletter import open_deadletter_store, record_file_failure, record_file_result
from src.enrich.schema import EnrichInput, EnrichResult
from src.enrich.validate import check_values

DEFAULT_ENGINE = "src.enrich.extractor:extract"
OUT_PART = "current"


def load_engine(spec):
    module, _, fn = spec.partition(":")
    try:
        return getattr(importlib.import_module(module), fn or "extract")
    except (ImportError, AttributeError) as e:
        raise SystemExit(f"can't load extractor '{spec}' ({e}) - give it as module:function")


def provider_files(conn, dataset, provider=None):
    rows = conn.execute(
        "SELECT provider, file_id, merged_at, enriched_at FROM raw_files WHERE dataset=%s "
        "AND (%s::text IS NULL OR provider=%s) ORDER BY provider, file_id", (dataset, provider, provider)).fetchall()
    out = {}
    for prov, fid, merged, enriched in rows:
        out.setdefault(prov, []).append(dict(file_id=fid, merged_at=merged, enriched_at=enriched))
    return out


TEST_STEP = "enrich_test"  # where a --limit run writes, so the real "enrich" output is never touched
INDEX_STEP = "enrich_index"  # one row per record: what it looked like + how it was read (what changed next time)


def llm_need(records):
    """fields per record the LLM would still have to find after the rules - under a cap, the provider that needs it
    most goes first. (free text alone doesn't tell: in mixed datasets every provider has some; provider C has no
    columns at all, so ~5 of 7 fields are left for the LLM, provider B ~2-3)"""
    from src.enrich.extractor import todo
    from src.enrich.rules import rules_for_record
    if not records:
        return 0
    return sum(len(todo(r, {v["field"] for v in rules_for_record(r)})) for r in records) / len(records)


def why_redo(rec, seen, now, force=()):
    """seen = the record's enrich_index row from last time (or None).
    None = keep the record's previous rows, else why it must be enriched again"""
    if rec["record_id"] in force:
        return "review decision"
    if seen is None:
        return "new"
    if seen.get("input_hash") != rec.get("content_hash"):
        return "changed"
    used = seen.get("enriched_with") or "rules"
    if "|" in used and now.get("llm") and used != now["llm"]:
        return "model or prompt changed"
    if used.startswith("text_rules"):
        if used != now.get("text_rules"):
            return "text rules changed"
        if now.get("llm"):
            return "LLM available now"
    return None


def split_records(records, previous_rows, index_rows, now, force=()):
    """-> (records to enrich, rows kept from last time, Counter of reasons). no index yet (a run before this
    existed): every record counts as new - LLM answers come from the cache, so that costs nothing"""
    from collections import Counter, defaultdict
    prev = defaultdict(list)
    for r in previous_rows:
        prev[r["record_id"]].append(r)
    seen = {r["record_id"]: r for r in index_rows}
    todo, kept, why = [], [], Counter()
    for rec in records:
        reason = why_redo(rec, seen.get(rec["record_id"]), now, force)
        if reason:
            todo.append(rec)
            why[reason] += 1
        else:  # same content, same way of reading it: the old rows, pointing at the record's current file / line
            kept += [dict(r, raw_file_id=rec["raw_file_id"], row_no=rec["row_no"]) for r in prev[rec["record_id"]]]
            why["unchanged"] += 1
    return todo, kept, why


def engine_routes(engine, cfg):
    """what the engine would use now ({llm, text_rules}); {} for an engine that doesn't say"""
    fn = getattr(importlib.import_module(engine.split(":")[0]), "current_routes", None)
    return fn(cfg) if fn else {}


def run(cfg, folder_or_dataset, dataset=None, redo=False, provider=None, engine=None, limit=None, cache=True,
        max_enrich=None, force=None):
    """force = {provider: {record_id, ...}} to enrich again whatever else (review decisions)"""
    """limit = a test run on the first N records: written to datastore step "enrich_test", no dead letters,
    the provider is not marked as done. the real output, dead letters and enriched_at stay as they were"""
    dataset = dataset or Path(folder_or_dataset).name
    engine = engine or cfg.get("enrich", {}).get("engine", DEFAULT_ENGINE)
    extract = load_engine(engine)
    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    dl = open_deadletter_store(cfg)
    providers = provider_files(conn, dataset, provider)
    if not providers:
        raise SystemExit(f"nothing landed for '{dataset}' - run land, clean and merge first")

    if max_enrich is None:
        max_enrich = cfg.get("enrich", {}).get("max_enrich")
    left = None if max_enrich is None else max(0, int(max_enrich))
    records_of = {}
    if left is not None:  # spend the cap on the providers that need the LLM most (free text: provider C)
        records_of = {p: ds.read_part("merge", dataset, p, OUT_PART) for p in providers}
        providers = dict(sorted(providers.items(), key=lambda kv: -llm_need(records_of[kv[0]])))

    result = {"step": "enrich", "dataset": dataset, "engine": engine, "new": [], "skipped": [], "failed": [],
              "files": [], "max_enrich": left}
    now = engine_routes(engine, cfg) if not limit else {}
    from src import review
    force = {p: set(ids) for p, ids in (force or {}).items()}
    if conn is not None and not limit:  # decisions / reopens not applied yet: those records are redone
        for p, ids in review.forced_records(conn, dataset).items():
            force.setdefault(p, set()).update(ids)
    for prov, files in providers.items():
        if any(f["merged_at"] is None for f in files):
            result["failed"].append(f"{prov}: not merged yet - run merge first")
            continue
        up_to_date = all(f["enriched_at"] and f["enriched_at"] >= f["merged_at"] for f in files)
        records = (records_of.get(prov) or ds.read_part("merge", dataset, prov, OUT_PART))[:limit]   # 1. input
        kept, why = [], {"all": len(records)} if (redo or limit) else {}
        todo = records
        if not redo and not limit:  # only what changed, or what a model / prompt change affects
            todo, kept, why = split_records(records, ds.read_part("enrich", dataset, prov, OUT_PART),
                                            ds.read_part(INDEX_STEP, dataset, prov, OUT_PART), now,
                                            (force or {}).get(prov, ()))
            if not todo and up_to_date:
                result["skipped"].append(prov)
                continue
        inp = EnrichInput(dataset, prov, todo, cfg, conn, use_cache=cache, max_llm=left)
        start = time.time()
        try:
            out = extract(inp)                                                           # 2. extractor
            if not isinstance(out, EnrichResult):
                raise ValueError(f"extractor must return EnrichResult, got {type(out).__name__}")
            rows, failed, stats = check_values(inp, out)                                 # 3. output (check)
        except (SystemExit, KeyboardInterrupt):
            raise  # e.g. LM Studio not reachable -> stop, don't mark anything
        except Exception as e:  # noqa: BLE001 - a broken extractor fails this provider, not the run
            for f in files if not limit else []:  # a test run leaves no dead letters
                record_file_failure(dl, "enrich", dataset, prov, f["file_id"], "extractor_failed",
                                    f"{type(e).__name__}: {e}")
            result["failed"].append(f"{prov}: {type(e).__name__}: {e}")
            continue

        if left is not None:
            left = max(0, left - inp.stats.get("llm_records", 0))
        conn = inp.conn  # the extractor reconnects if the db connection was lost - carry on with its connection
        order = {r["record_id"]: i for i, r in enumerate(records)}
        by_id = {r["record_id"]: r for r in todo}
        routes = inp.stats.pop("routes", {})
        for r in rows:  # how each new row was made, for the next run's split_records
            r["input_hash"] = by_id[r["record_id"]].get("content_hash")
            r["enriched_with"] = routes.get(r["record_id"], "rules")
        queued = {}
        if conn is not None and not limit:  # the review queue: raise doubts, then apply decisions already made
            items = review.value_items(rows, todo, cfg, set(inp.stats.get("suspicious", [])),
                                       set(inp.stats.get("llm_failed", [])))
            queued = review.raise_items(conn, dataset, "value", items, {(prov, r["record_id"]) for r in todo})
            decisions = review.value_decisions(conn, dataset, prov)
            rows = review.apply_value_decisions(rows, decisions, todo)
            queued["decisions_applied"] = sum(1 for (rid, _), d in decisions.items() if rid in by_id
                                              and d["input_hash"] == by_id[rid].get("content_hash"))
        rows = sorted(kept + rows, key=lambda r: order.get(r["record_id"], len(order)))
        failed_ids = {rid for _, _, rid, _, _ in failed}
        previous = {r["record_id"]: r for r in ([] if (redo or limit) else ds.read_part(INDEX_STEP, dataset, prov, OUT_PART))}
        index = [previous[r["record_id"]] if r["record_id"] not in by_id and r["record_id"] in previous else
                 {"record_id": r["record_id"], "input_hash": r.get("content_hash"),
                  "enriched_with": routes.get(r["record_id"], "rules")}
                 for r in records if r["record_id"] not in failed_ids]   # a failed record: tried again next run
        if limit:  # a test: separate output, and no dead letters (they'd mark the other records' entries resolved)
            ds.write(TEST_STEP, dataset, prov, OUT_PART, rows)
            result["test_failures"] = result.get("test_failures", []) + [(prov, rid, err) for _, _, rid, _, err in failed]
        else:
            ds.write("enrich", dataset, prov, OUT_PART, rows)                            # 3. output (write)
            ds.write(INDEX_STEP, dataset, prov, OUT_PART, index)  # after the rows: a crash between = redo, not loss
            if conn is not None:
                review.mark_applied(conn, dataset, "value", prov, list(by_id))
            for f in files:  # dead letters per landed file (records point to the file their merged row came from)
                record_file_result(dl, "enrich", dataset, prov, f["file_id"],
                                   [(n, rid, et, err, None) for fid, n, rid, et, err in failed if fid == f["file_id"]])
            ids = [f["file_id"] for f in files]
            _, conn = retry_db(cfg["metadata"]["url"], conn, lambda c: (
                c.execute("UPDATE raw_files SET enriched_at=now() WHERE file_id = ANY(%s)", (ids,)), c.commit()),
                what="enrich")
        result["new"].append(prov)
        result["files"].append({"provider": prov, "records": len(records), "enriched": len(todo),
                                "kept": len(records) - len(todo), "why": dict(why), "review": queued,
                                **stats, "failed": len(failed),
                                **inp.stats, "seconds": round(time.time() - start, 1)})
    return result


# ------------------------------------------------------------------ looking at results

def show(cfg, dataset, record_id, test=False):
    step = TEST_STEP if test else "enrich"
    rows = [r for r in open_datastore(cfg).read(step, dataset) if r["record_id"] == record_id]
    if not rows:
        raise SystemExit(f"no {step} output for '{record_id}' in {dataset}")
    for r in rows:
        val = r["value"] if r["status"] == "ok" else f"(rejected: {r['rejected_value']!r} - {r['problem']})"
        print(f"  {r['field']:<17} {str(val):<40} {r['method']:<6} <- {str(r['source_text'])[:70]!r}")


def list_enriched(cfg, dataset=None):
    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    counts = {(d, p): n for _, d, p, _, n in ds.parts("enrich", dataset)}
    rows = conn.execute(
        "SELECT dataset, provider, bool_and(merged_at IS NOT NULL), "
        "bool_and(enriched_at IS NOT NULL AND enriched_at >= merged_at), max(enriched_at) FROM raw_files "
        "WHERE (%s::text IS NULL OR dataset=%s) GROUP BY 1, 2 ORDER BY 1, 2", (dataset, dataset)).fetchall()
    print(f"({ds.where()})")
    for d, p, merged, up_to_date, enriched in rows:
        if not merged:
            state = "not merged yet"
        elif enriched is None:
            state = "not enriched yet"
        else:
            state = f"{counts.get((d, p), 0):>6} values" + ("" if up_to_date else "   (out of date - run enrich)")
        print(f"  {d:<32} {p:<11} {state}")


def main():
    ap = argparse.ArgumentParser(description="fill in profile fields from free text (rules + LLM), with grounding")
    ap.add_argument("dataset", nargs="?", help="dataset name or its folder")
    ap.add_argument("--redo", action="store_true", help="enrich again even if nothing changed (LLM answers stay cached)")
    ap.add_argument("--provider", help="only this provider")
    ap.add_argument("--engine", help=f"extractor, module:function (default: [enrich] engine, or {DEFAULT_ENGINE})")
    ap.add_argument("--limit", type=int, help="test on the first N records per provider: written to enrich_test, "
                                              "the real output is not touched")
    ap.add_argument("--max-enrich", type=int, metavar="N",
                    help="send at most N records to the LLM in this run (all providers together); the rest are read "
                         "by the text rules. not given = no limit")
    ap.add_argument("--budget", type=float, metavar="USD",
                    help="LLM spending limit for this run (default: [llm] budget_usd in config.toml)")
    ap.add_argument("--test", action="store_true", help="with --show: look at the last --limit test run")
    ap.add_argument("--cache", choices=["true", "false"], default="true",
                    help="reuse / save LLM answers in llm_cache (default true). false = always call the model")
    ap.add_argument("--show", metavar="RECORD_ID", help="show the enriched values of one record")
    ap.add_argument("--list", action="store_true", help="values per provider")
    ap.add_argument("--config")
    args = ap.parse_args()

    cfg = load_config(args.config)
    if args.budget is not None:
        import os
        os.environ["LLM_BUDGET_USD"] = str(args.budget)
    name = Path(args.dataset).name if args.dataset else None
    if args.list:
        return list_enriched(cfg, name)
    if not name:
        ap.error("give a dataset (or use --list)")
    if args.show:
        return show(cfg, name, args.show, args.test)

    res = run(cfg, name, redo=args.redo, provider=args.provider, engine=args.engine, limit=args.limit,
              cache=args.cache == "true", max_enrich=args.max_enrich)
    print(f"enrich {res['dataset']} (extractor: {res['engine']}): {len(res['new'])} provider(s) enriched, "
          f"{len(res['skipped'])} up to date, {len(res['failed'])} failed")
    for f in res["files"]:
        why = ", ".join(f"{n} {k}" for k, n in sorted(f["why"].items(), key=lambda kv: -kv[1]))
        print(f"   + {f['provider']:<11} {f['records']:>4} records: {f['enriched']} enriched, {f['kept']} kept ({why})")
        print(f"     {'':<11} {f['enriched']:>4} enriched  {f['values']:>5} new values "
              f"(source {f['source']}, rules {f['rules']}, llm {f['llm']})  {f['unsupported']:>3} unsupported  "
              f"{f['failed']:>2} failed  {f['seconds']}s")
        if "llm_calls" in f:
            print(f"     llm {f['model']}: {f.get('llm_records', 0)} records, {f['llm_calls']} calls, "
                  f"{f['llm_cached']} cached, {f['tokens_in']} tokens in, {f['tokens_out']} out, "
                  f"${f.get('cost_usd', 0):.4f}")
        if f.get("llm_stopped"):
            print(f"     LLM stopped: {f['llm_stopped']}")
        q = f.get("review") or {}
        if q.get("new") or q.get("stale") or q.get("decisions_applied"):
            print(f"     review queue: {q.get('new', 0)} new item(s), {q.get('stale', 0)} back to pending (source "
                  f"changed), {q.get('decisions_applied', 0)} decision(s) applied   (python -m src.review list "
                  f"{res['dataset']})")
        if f.get("over_cap"):
            print(f"     {f['over_cap']} records over --max-enrich -> text rules")
    if res["max_enrich"] is not None:
        used = sum(f.get("llm_records", 0) for f in res["files"])
        print(f"   --max-enrich: {used} records sent to the LLM in this run")
    for x in res["skipped"]:
        print(f"   = {x}  (up to date, use --redo to enrich again)")
    for x in res["failed"]:
        print(f"   ! {x}")
    if args.limit:
        for prov, rid, err in res.get("test_failures", []):
            print(f"   ! {prov} {rid}: {err}")
        print(f"   (--limit {args.limit}: a test run - written to '{TEST_STEP}', the real enrich output, dead letters and "
              f"enriched_at are unchanged. look: --show <record_id> --test)")
    if not args.limit and (res["failed"] or any(f["failed"] for f in res["files"])):
        print(f"   dead letters: python -m src.deadletter list {res['dataset']} --step enrich")
    if res["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
