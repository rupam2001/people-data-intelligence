"""
the REGRESSION GATE: scores the code on the fixed gold sets and fails (exit 1) when a score drops below
eval/baseline.json. needs no database, no MinIO and (by default) no LLM key, so it runs anywhere in seconds.

    python run_eval.py                       # column mapping + extraction (rules) + matching; exit 1 on regression
    python run_eval.py --llm                 # extraction with the configured LLM too (needs a key; cached answers
                                             # are reused when the metadata db is reachable)
    python run_eval.py --update-baseline     # after an improvement you mean to keep: save today's scores
    python run_eval.py --show-wrong          # the values it got wrong
    python run_eval.py --json

what it scores
    mapping      the no-LLM column mapper (src/crawler/heuristic.py) on every dataset with an answer key
    extraction   rules + text rules (or the LLM) on eval/gold/extraction.jsonl: per field precision / recall / f1,
                 dev and holdout apart (tune on dev; holdout is the honest number)
    matching     the trained matcher AND the rules baseline on the frozen inputs in eval/gold/matching/: pairwise
                 precision / recall / f1. for a dataset the matcher was trained on, only its holdout people count

             + the UNSUPPORTED rate: values the extractor produced that the grounding check dropped (quote not in
               the record, value not in its quote, a redaction token, a value outside its allowed set). this is the
               hallucination signal: f1 only sees what survived the check, this sees what the model made up

it fails when
    - any score is more than --tolerance (0.02) below the baseline
    - the matcher's f1 is not above the rules baseline's on a dataset
    - the unsupported rate (all gold records) is above [evaluate] max_unsupported_rate (5%), or more than
      [evaluate] unsupported_tolerance (1 point) above the baseline's
"""

import argparse
import json
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from src.config import ROOT, load_config
from src.evaluate import gold as G
from src.evaluate.scoring import extraction_score, flatten, mapping_score, pair_score, regressions

BASELINE = ROOT / "eval" / "baseline.json"
FIELD_NAMES = {"candidate_name": "name", "location": "city"}  # pipeline field -> scored field
MAX_UNSUPPORTED, UNSUPPORTED_TOLERANCE = 0.05, 0.01             # defaults of [evaluate] in config.toml


# ------------------------------------------------------------------ the three parts

def score_mapping(cfg):
    from src.crawler import crawler as C
    from src.crawler.heuristic import guess
    expected, got = {}, {}
    for folder in sorted(p for p in G.DATA.iterdir() if (p / "_labels" / "expected_schema_mapping.json").exists()):
        exp = G.expected_mapping(folder.name)
        tables = {n: C.load_table(fs) for n, fs in C.discover(folder, cfg["crawler"]).items()}
        for prov, cols in exp.items():
            g = guess(tables[prov], cfg["canonical_schema"])
            for col, target in cols.items():
                expected[(f"{folder.name}/{prov}", col)] = target
                got[(f"{folder.name}/{prov}", col)] = g.get(col, ("<no such column>",))[0]
    return mapping_score(expected, got)


def extract_values(cfg, records, provider, use_llm):
    """the enrich step's extractor + checks on gold inputs -> {record_id: {field: value}} (only values that passed)"""
    import os

    from src.enrich import extractor
    from src.enrich.schema import EnrichInput
    from src.enrich.validate import check_values
    conn = None
    if use_llm:
        try:
            from src.db import get_conn
            conn = get_conn(cfg)
        except Exception:  # noqa: BLE001 - no db: no cache, still works
            conn = None
    else:
        os.environ["PDI_NO_LLM"] = "1"
    try:
        inp = EnrichInput("gold", provider, [dict(r) for r in records], cfg, conn, use_cache=conn is not None)
        rows, _, _ = check_values(inp, extractor.extract(inp))
    finally:
        if not use_llm:
            os.environ.pop("PDI_NO_LLM", None)
    out = defaultdict(dict)
    checked = [r for r in rows if r["status"] in ("ok", "unsupported")]   # every value the grounding check saw
    for r in rows:
        if r["status"] != "ok" or r["value"] is None:
            continue
        f = FIELD_NAMES.get(r["field"], r["field"])
        if f == "skills":
            out[r["record_id"]].setdefault("skills", []).append(r["value"])
        elif f not in out[r["record_id"]] or r["method"] == "source":
            out[r["record_id"]][f] = r["value"]  # the provider's own value wins, like normalize does
    return out, inp.stats, checked


def unsupported_rate(rows):
    """checked value rows -> how many the grounding check dropped, by method and by reason"""
    bad = [r for r in rows if r["status"] == "unsupported"]
    by_method = {}
    for m in sorted({r["method"] for r in rows}):
        n, k = sum(r["method"] == m for r in rows), sum(r["method"] == m for r in bad)
        by_method[m] = {"checked": n, "unsupported": k, "rate": round(k / n, 4) if n else None}
    reasons = defaultdict(int)
    for r in bad:
        reasons[r["problem"]] += 1
    return {"checked": len(rows), "unsupported": len(bad), "rate": round(len(bad) / len(rows), 4) if rows else None,
            "by_method": by_method, "by_reason": dict(sorted(reasons.items(), key=lambda x: -x[1]))}


def score_extraction(cfg, gold, use_llm=False):
    by_provider = defaultdict(list)
    for g in gold:
        rec = dict(g["input"], record_id=g["id"], raw_file_id=0, row_no=g["row_no"])
        by_provider[g["provider"]].append(rec)
    got, stats, checked = {}, {}, []
    for prov, recs in by_provider.items():
        vals, st, rows = extract_values(cfg, recs, prov, use_llm)
        got.update(vals)
        checked += rows
        stats[prov] = {k: v for k, v in st.items() if k in ("llm_calls", "llm_cached", "tokens_in", "tokens_out", "model")}
    out = {}
    for split in ("dev", "holdout", "all"):
        part = {g["id"]: g["expected"] for g in gold if split == "all" or g["split"] == split}
        out[split] = extraction_score(part, got)
    split_of = {g["id"]: g["split"] for g in gold}
    out["unsupported"] = {s: unsupported_rate([r for r in checked if s == "all" or split_of[r["record_id"]] == s])
                          for s in ("dev", "holdout", "all")}
    out["unsupported"]["examples"] = [   # dev only, like --show-wrong: the holdout stays unseen while tuning
        {"record": r["record_id"], "field": r["field"], "value": r["rejected_value"], "quote": r["source_text"],
         "method": r["method"], "problem": r["problem"]}
        for r in checked if r["status"] == "unsupported" and split_of[r["record_id"]] == "dev"][:30]
    out["checked"] = f"{sum(g.get('checked') for g in gold)}/{len(gold)}"
    out["llm"] = stats
    return out


def score_matching(cfg):
    from src.matching.model import load_model, split_of
    from src.pipeline.resolve import link
    model = load_model(cfg) if cfg.get("staging") else None
    if model is None:
        model = json.loads((ROOT / "models" / "matcher.json").read_text())
    trained_on = set(model.get("trained_on", []))
    out = {}
    for d, records in G.load_matching().items():
        recs = [dict(r) for r in records]
        truth = {(r["provider"], r["record_id"]): r["true_person"] for r in recs if r.get("true_person")}
        keep = (lambda p: split_of(p) == "holdout") if d in trained_on else None
        res = {}
        for method in ("model", "rules"):
            pids, _, _ = link(recs, method, model if method == "model" else None)
            got = {(r["provider"], r["record_id"]): p for r, p in zip(recs, pids)}
            res[method] = pair_score(truth, got, keep)
        res["people_scored"] = "holdout only (the matcher trained on this dataset)" if keep else "all"
        out[d] = res
    return out


# ------------------------------------------------------------------ gate

def evaluate(cfg, use_llm=False):
    t0 = time.time()
    scores = {"mapping": score_mapping(cfg),
              "extraction_llm" if use_llm else "extraction_rules": score_extraction(cfg, G.load_extraction(), use_llm),
              "matching": score_matching(cfg)}
    scores["seconds"] = round(time.time() - t0, 1)
    scores["at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return scores


def failures(scores, baseline, tolerance, max_unsupported=MAX_UNSUPPORTED,
             unsupported_tolerance=UNSUPPORTED_TOLERANCE):
    problems = []
    for key in ("extraction_rules", "extraction_llm"):       # lower is better: not in the f1 comparison below
        now = ((scores.get(key) or {}).get("unsupported") or {}).get("all", {}).get("rate")
        if now is None:
            continue
        if now > max_unsupported:
            problems.append(f"{key}: {now:.1%} of the extracted values were unsupported (made up or not in the "
                            f"record), above the {max_unsupported:.0%} limit")
        was = (((baseline or {}).get(key) or {}).get("unsupported") or {}).get("all", {}).get("rate")
        if was is not None and now > was + unsupported_tolerance:
            problems.append(f"{key}.unsupported.all.rate: {was:.1%} -> {now:.1%} (more values dropped by the "
                            f"grounding check than in the baseline)")
    for d, m in scores["matching"].items():
        if (m["model"]["f1"] or 0) <= (m["rules"]["f1"] or 0):
            problems.append(f"matching {d}: the matcher (f1 {m['model']['f1']}) doesn't beat the rules baseline "
                            f"(f1 {m['rules']['f1']})")
    if baseline:
        same = {k: v for k, v in baseline.items() if k in scores}  # only the parts that ran this time
        for metric, was, now in regressions(strip(scores), strip(same), tolerance):
            problems.append(f"{metric}: {was} -> {now}")
    return problems


def strip(scores):
    """no example lists / counts in the baseline - only the scores"""
    out = {}
    for k, v in scores.items():
        if isinstance(v, dict):
            out[k] = strip({kk: vv for kk, vv in v.items() if kk not in ("wrong", "examples")})
        elif k not in ("wrong", "examples"):
            out[k] = v
    return out


def show(scores):
    m = scores["mapping"]
    print(f"column mapping (no LLM)   {m['right']}/{m['columns']} right = {m['accuracy']:.1%}")
    key = "extraction_llm" if "extraction_llm" in scores else "extraction_rules"
    ex = scores[key]
    print(f"\nextraction ({'LLM' if key.endswith('llm') else 'rules, no LLM'}), gold records checked by hand: "
          f"{ex['checked']}")
    print(f"   {'field':<17}" + "".join(f"{s + ' P / R / F1':>26}" for s in ("dev", "holdout")))
    for f in ["name", "city", "company", "title", "seniority", "years_experience", "skills", "all"]:
        cells = "".join(f"{fmt(ex[s][f]):>26}" for s in ("dev", "holdout"))
        print(f"   {f:<17}{cells}")
    u = ex.get("unsupported")
    if u:
        cell = lambda x: f"{x['unsupported']}/{x['checked']} = {x['rate']:.1%}" if x["checked"] else "-"  # noqa: E731
        print(f"   {'unsupported':<17}{cell(u['dev']):>26}{cell(u['holdout']):>26}   (values the grounding check "
              f"dropped; lower is better)")
        methods = ", ".join(f"{m} {x['unsupported']}/{x['checked']}" for m, x in u["all"]["by_method"].items())
        reasons = ", ".join(f"{r} {n}" for r, n in u["all"]["by_reason"].items()) or "none"
        print(f"   {'':<17}by method: {methods}   why: {reasons}")
    print("\nentity resolution (pairs)   model P / R / F1          rules baseline P / R / F1   people scored")
    for d, r in scores["matching"].items():
        print(f"   {d:<30} {fmt(r['model']):<24} {fmt(r['rules']):<26} {r['people_scored']}")


def fmt(s):
    v = [s.get(k) for k in ("precision", "recall", "f1")]
    return " / ".join("-" if x is None else f"{x:.2f}" for x in v)


def main(argv=None):
    ap = argparse.ArgumentParser(description="score the code on the gold sets; exit 1 on a regression")
    ap.add_argument("--llm", action="store_true", help="extraction with the configured LLM (needs a key)")
    ap.add_argument("--update-baseline", action="store_true", help="save these scores as the new baseline")
    ap.add_argument("--tolerance", type=float, default=0.02)
    ap.add_argument("--max-unsupported", type=float, metavar="RATE",
                    help="fail above this unsupported rate (default [evaluate] max_unsupported_rate = 0.05)")
    ap.add_argument("--show-wrong", action="store_true", help="the values it got wrong, and the ones it dropped")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--save", action="store_true", help="also add the result to eval_runs (metadata db)")
    ap.add_argument("--config")
    a = ap.parse_args(argv)
    cfg = load_config(a.config)
    scores = evaluate(cfg, a.llm)
    baseline = json.loads(BASELINE.read_text()) if BASELINE.exists() else None
    if a.json:
        print(json.dumps(scores, indent=2, default=str))
    else:
        show(scores)
        if a.show_wrong:
            key = "extraction_llm" if a.llm else "extraction_rules"
            print("\nwrong extraction values (dev only - the holdout stays unseen while tuning):")
            for w in scores[key]["dev"]["wrong"]:
                print(f"   {w['record']} {w['field']:<16} expected {w['expected']!r:<32} got {w['got']!r}")
            for w in scores[key].get("unsupported", {}).get("examples", []):
                print(f"   {w['record']} {w['field']:<16} DROPPED {w['value']!r:<30} quote {w['quote']!r}  "
                      f"({w['method']}: {w['problem']})")
            for w in scores["mapping"]["wrong"]:
                print(f"   mapping {w['provider']} {w['column']!r}: expected {w['expected']} got {w['got']}")
    if a.update_baseline:
        merged = dict(baseline or {})
        merged.update(strip({k: v for k, v in scores.items() if k not in ("seconds", "at")}))
        merged["updated_at"] = scores["at"]
        BASELINE.parent.mkdir(parents=True, exist_ok=True)
        BASELINE.write_text(json.dumps(merged, indent=2) + "\n")
        print(f"\nbaseline saved: {BASELINE.relative_to(ROOT)}")
        return 0
    ev = cfg.get("evaluate", {})
    problems = failures(scores, baseline, a.tolerance, a.max_unsupported if a.max_unsupported is not None else
                        ev.get("max_unsupported_rate", MAX_UNSUPPORTED),
                        ev.get("unsupported_tolerance", UNSUPPORTED_TOLERANCE))
    if a.save:
        from src.evaluate.report import save
        key = "extraction_llm" if a.llm else "extraction_rules"
        scores["summary"] = {"mapping_accuracy": scores["mapping"]["accuracy"],
                             "extraction_dev_f1": scores[key]["dev"]["all"]["f1"],
                             "extraction_holdout_f1": scores[key]["holdout"]["all"]["f1"],
                             "extraction_unsupported_rate": scores[key]["unsupported"]["all"]["rate"],
                             **{f"matching_f1 {d}": m["model"]["f1"] for d, m in scores["matching"].items()}}
        save(cfg, "gate", None, strip(scores), passed=not problems, note="; ".join(problems)[:1000] or None)
    if baseline is None:
        print("\n(no baseline yet: python run_eval.py --update-baseline)")
    if problems:
        print(f"\nFAILED - {len(problems)} problem(s):")
        for p in problems:
            print("   " + p)
        return 1
    print(f"\nok: no score below the baseline (tolerance {a.tolerance}), matcher beats rules  ({scores['seconds']} s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
