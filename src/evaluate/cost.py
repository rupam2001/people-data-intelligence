"""
COST COMPARISON: the baseline against the improved enrichment, on the 60 hand-checked gold records
(eval/gold/extraction.jsonl), so quality and cost come out of the same run.

    python -m src.evaluate.cost                       # all variants, real LLM calls (~80 calls, a few minutes on a
                                                      # free tier: its rate limit is most of the time)
    python -m src.evaluate.cost --variants baseline improved
    python -m src.evaluate.cost --show                # the last saved report (eval/cost_report.json)

variants (same prompt, same redaction, same checks afterwards):
    baseline        src/enrich/baseline.py: every record, whole record, all fields, one record per call, no cache
    improved        src/enrich/extractor.py: rules first (only records / fields still missing go to the LLM -
                    shorter context, fewer records), 5 records per call (batching). its answers are saved to the cache
    improved_rerun  the same again, answers from the cache (prompt caching: a rerun / unchanged record costs nothing)
    small           improved, routed to the smaller model of [llm.tasks.enrichment_small] (if it has one)

per variant: quality (f1 on the gold records, all + holdout, unsupported values), LLM records, calls, tokens,
cost, cost per record, run time, throughput. cost per record is also given for the provider mix of a real delivery
(dataset_08_large_standard: 54% A, 44% B, 3% C) - the gold set has more provider C than real data, which would
make every number look more expensive than it is - and projected to 100 million records.
"""

import argparse
import json
import time
from collections import Counter, defaultdict
from copy import deepcopy
from datetime import datetime, timezone

from src import cost
from src.config import ROOT, load_config, use_local
from src.evaluate import gold as G
from src.evaluate.gate import FIELD_NAMES
from src.evaluate.scoring import extraction_score

REPORT = ROOT / "eval" / "cost_report.json"
MIX_DATASET = "dataset_08_large_standard"
VARIANTS = ["baseline", "improved", "improved_rerun", "small"]
ENGINES = {"baseline": "src.enrich.baseline", "improved": "src.enrich.extractor",
           "improved_rerun": "src.enrich.extractor", "small": "src.enrich.extractor"}
CACHE = {"baseline": False, "improved": "write", "improved_rerun": True, "small": False}


def provider_mix(dataset=MIX_DATASET):
    truth = G.truth_of(dataset)
    n = Counter(p for p, _ in truth)
    return {p: c / sum(n.values()) for p, c in n.items()}


def routed_to_small(cfg):
    """cfg with the enrichment model swapped for the enrichment_small one (same provider). None if there is none"""
    from src.llm import llm_settings
    try:
        big, small = llm_settings(cfg, "enrichment"), llm_settings(cfg, "enrichment_small")
    except SystemExit:
        return None
    if small["provider"] != big["provider"] or small["model"] == big["model"]:
        return None
    out = deepcopy(cfg)
    out["llm"]["tasks"]["enrichment"][big["provider"]] = deepcopy(cfg["llm"]["tasks"]["enrichment_small"][big["provider"]])
    return out


def run_variant(cfg, conn, name, gold):
    import importlib

    from src.enrich.schema import EnrichInput
    from src.enrich.validate import check_values
    extract = importlib.import_module(ENGINES[name]).extract
    use_cache = CACHE[name] if conn is not None else False
    if name == "small":
        cfg = routed_to_small(cfg)
        if cfg is None:
            return {"skipped": "no smaller model for this provider in [llm.tasks.enrichment_small]"}
    by_provider = defaultdict(list)
    for g in gold:
        by_provider[g["provider"]].append(dict(g["input"], record_id=g["id"], raw_file_id=0, row_no=g["row_no"]))

    before, start = cost.METER.snapshot(), time.time()
    got, status, per_provider, models, stopped = defaultdict(dict), Counter(), {}, set(), None
    for prov, recs in by_provider.items():
        p0 = cost.METER.snapshot()
        inp = EnrichInput("gold", prov, [dict(r) for r in recs], cfg, conn, use_cache=use_cache)
        rows, failed, _ = check_values(inp, extract(inp))
        conn = inp.conn
        stopped = stopped or inp.stats.get("llm_stopped")
        models.add(inp.stats.get("model"))
        p1 = cost.METER.snapshot()
        per_provider[prov] = {"records": len(recs), "llm_records": inp.stats.get("llm_records", 0),
                              "cost_usd": p1["spent"] - p0["spent"], "failed": len(failed)}
        for r in rows:
            status[r["status"]] += 1
            if r["status"] != "ok" or r["value"] is None:
                continue
            f = FIELD_NAMES.get(r["field"], r["field"])
            if f == "skills":
                got[r["record_id"]].setdefault("skills", []).append(r["value"])
            elif f not in got[r["record_id"]] or r["method"] == "source":
                got[r["record_id"]][f] = r["value"]
    wall = time.time() - start
    if stopped and not sum(p["llm_records"] for p in per_provider.values()):  # the model never answered: no result
        return {"skipped": "the LLM never answered: " + " ".join(str(stopped).split())[:200]}
    after = cost.METER.snapshot()
    d = {k: after[k] - before[k] for k in after}

    n = len(gold)
    score_all = extraction_score({g["id"]: g["expected"] for g in gold}, got)
    score_hold = extraction_score({g["id"]: g["expected"] for g in gold if g["split"] == "holdout"}, got)
    llm_records = sum(p["llm_records"] for p in per_provider.values())
    mix = provider_mix()
    per_record_mix = sum(mix.get(p, 0) * v["cost_usd"] / v["records"] for p, v in per_provider.items())
    checked_values = status["ok"] + status["unsupported"]
    return {
        "model": sorted(m for m in models if m),
        "records": n, "llm_records": llm_records, "llm_calls": d["calls"], "cached_calls": d["cached"],
        "tokens_in": d["tokens_in"], "tokens_out": d["tokens_out"],
        "tokens_per_record": round((d["tokens_in"] + d["tokens_out"]) / n, 1),
        "cost_usd": round(d["spent"], 6), "saved_by_cache_usd": round(d["saved"], 6),
        "cost_per_record_usd": round(d["spent"] / n, 8),
        "cost_per_record_real_mix_usd": round(per_record_mix, 8),
        "cost_per_100m_records_usd": round(per_record_mix * 100_000_000, 0),
        "seconds": round(wall, 1), "seconds_in_llm": round(d["seconds"], 1),
        "seconds_rate_limit_wait": round(d["waited"], 1),
        "records_per_second": round(n / wall, 3) if wall else None,
        "records_per_second_without_rate_limit": round(n / max(wall - d["waited"], 1e-6), 3),
        "quality": {"f1_all": score_all["all"]["f1"], "f1_holdout": score_hold["all"]["f1"],
                    "precision": score_all["all"]["precision"], "recall": score_all["all"]["recall"],
                    "per_field_f1": {f: score_all[f]["f1"] for f in score_all if isinstance(score_all[f], dict)
                                     and "f1" in score_all[f] and f != "all"},
                    "unsupported_values": status["unsupported"],
                    "unsupported_rate": round(status["unsupported"] / checked_values, 4) if checked_values else None},
        "per_provider": per_provider,
        **({"llm_stopped": stopped} if stopped else {}),
    }


def compare(cfg, variants, conn=None):
    gold = G.load_extraction()
    out = {"at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "gold_records": len(gold),
           "budget_usd": cost.budget(cfg.get("llm")), "real_mix": {MIX_DATASET: provider_mix()}, "variants": {}}
    for v in variants:
        print(f"\n--- {v} ---", flush=True)
        out["variants"][v] = run_variant(cfg, conn, v, gold)
    return out


def show(r):
    V = r["variants"]
    names = [v for v in V if "skipped" not in V[v]]
    rows = [("model", lambda x: ", ".join(x["model"])),
            ("quality: F1 all / holdout", lambda x: f"{x['quality']['f1_all']:.3f} / {x['quality']['f1_holdout']:.3f}"),
            ("unsupported values (rate)", lambda x: f"{x['quality']['unsupported_values']} ({x['quality']['unsupported_rate']:.1%})"),
            ("records sent to the LLM", lambda x: f"{x['llm_records']} of {x['records']}"),
            ("LLM calls (+ from cache)", lambda x: f"{x['llm_calls']} (+{x['cached_calls']})"),
            ("tokens in / out", lambda x: f"{x['tokens_in']:,} / {x['tokens_out']:,}"),
            ("tokens per record", lambda x: f"{x['tokens_per_record']:,.0f}"),
            ("cost (60 gold records)", lambda x: f"${x['cost_usd']:.4f}"),
            ("cost / record, real mix", lambda x: f"${x['cost_per_record_real_mix_usd']:.6f}"),
            ("cost for 100M records", lambda x: f"${x['cost_per_100m_records_usd']:,.0f}"),
            ("run time (rate-limit wait)", lambda x: f"{x['seconds']:.0f}s ({x['seconds_rate_limit_wait']:.0f}s)"),
            ("records / s (no rate limit)", lambda x: f"{x['records_per_second']:.2f} ({x['records_per_second_without_rate_limit']:.2f})")]
    w = 30
    print(f"\ncost comparison on {r['gold_records']} gold records ({r['at']})")
    print(f"{'':<{w}}" + "".join(f"{n:>24}" for n in names))
    for label, fn in rows:
        print(f"{label:<{w}}" + "".join(f"{fn(V[n]):>24}" for n in names))
    for n, x in V.items():
        if "skipped" in x:
            print(f"({n}: skipped - {x['skipped']})")
        if x.get("llm_stopped"):
            print(f"({n}: the LLM stopped part way - {' '.join(str(x['llm_stopped']).split())[:200]})")
    if "baseline" in names and "improved" in names:
        b, i = V["baseline"], V["improved"]
        if b["cost_usd"]:
            print(f"\nimproved vs baseline: {1 - i['cost_usd'] / b['cost_usd']:.0%} cheaper, "
                  f"{1 - (i['tokens_in'] + i['tokens_out']) / max(1, b['tokens_in'] + b['tokens_out']):.0%} fewer tokens, "
                  f"{b['llm_calls'] / max(1, i['llm_calls']):.1f}x fewer calls, "
                  f"F1 {i['quality']['f1_all'] - b['quality']['f1_all']:+.3f}")


def main(argv=None):
    ap = argparse.ArgumentParser(description="baseline vs improved enrichment: quality, tokens, cost, speed")
    ap.add_argument("--variants", nargs="+", choices=VARIANTS, default=VARIANTS)
    ap.add_argument("--show", action="store_true", help="print the last saved report")
    ap.add_argument("--budget", type=float, help="spending limit for this comparison (default [llm] budget_usd)")
    ap.add_argument("--local", action="store_true")
    ap.add_argument("--config")
    a = ap.parse_args(argv)
    if a.show:
        show(json.loads(REPORT.read_text()))
        return 0
    if a.budget is not None:
        import os
        os.environ[cost.BUDGET_ENV] = str(a.budget)
    use_local(a.local)
    cfg = load_config(a.config)
    conn = None
    try:
        from src.db import ensure_schema, get_conn
        conn = get_conn(cfg)
        ensure_schema(conn)
    except Exception as e:  # noqa: BLE001 - no db: no cache variants, the rest still runs
        print(f"(no metadata database - {type(e).__name__}: the cache variant is skipped, nothing is logged)")
        conn = None
    variants = [v for v in a.variants if conn is not None or v != "improved_rerun"]
    r = compare(cfg, variants, conn)
    REPORT.write_text(json.dumps(r, indent=2) + "\n")
    show(r)
    print(f"\nsaved: {REPORT.relative_to(ROOT)}   ledger: python -m src.cost --dataset gold")
    return 0


if __name__ == "__main__":
    import sys
    sys.exit(main())
