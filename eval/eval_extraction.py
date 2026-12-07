"""
how good is the enrich step? compares its output with the values the generator intended for each record
(the "facts" in synthetic_data/<dataset>/_labels/manifest.jsonl).
the hand-checked gold set (eval/gold/extraction.jsonl) is scored by the regression gate: python run_eval.py

    python eval/eval_extraction.py dataset_02_different_columns
    python eval/eval_extraction.py dataset_02_different_columns --provider provider_c
    python eval/eval_extraction.py dataset_02_different_columns --step normalize   # after normalizing

per field:
    correct       value matches the fact
    wrong         a value, but a different one
    missed        the record has the fact, enrich found nothing
    made up       the record does NOT have it (fact is null), but enrich gave a value  <- should be ~0
company / title are compared loosely here: the record often says "Flipkart Internet Pvt Ltd" or "Sr. PM" where the
fact says "Flipkart" / "Senior Product Manager". turning those into one form is the normalize step's job.
"""

import argparse
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import load_config  # noqa: E402
from src.datastore import open_datastore  # noqa: E402
from src.db import get_conn  # noqa: E402
from src.enrich.validate import norm  # noqa: E402

FIELDS = {"name": "candidate_name", "city": "location", "company": "company", "title": "title",
          "seniority": "seniority", "years_experience": "years_experience", "skills": "skills"}
COMPANY_WORDS = r"\b(pvt|private|ltd|limited|inc|llp|technologies|technology|tech|solutions|software|services|labs|systems|infotech)\b\.?"


def simple_name(s):
    return re.sub(r"^(mr|mrs|ms|dr)\.? ", "", norm(s))


def simple_company(s):
    return re.sub(r"\s+", " ", re.sub(COMPANY_WORDS, "", norm(s))).strip(" .,")


def same(fact_key, got, fact):
    if fact_key == "name":
        return simple_name(got) == simple_name(fact)
    if fact_key == "city":
        return norm(fact) in norm(got)
    if fact_key == "company":
        a, b = simple_company(got), simple_company(fact)
        return bool(a) and (a in b or b in a)
    if fact_key == "title":
        return norm(got) == norm(fact)
    return norm(got) == norm(str(fact))


def load(dataset, provider, step="enrich"):
    cfg = load_config()
    conn = get_conn(cfg)
    delivery = dict(conn.execute("SELECT file_id, delivery FROM raw_files WHERE dataset=%s", (dataset,)).fetchall())
    facts = {}
    for line in open(Path("synthetic_data") / dataset / "_labels" / "manifest.jsonl"):
        m = json.loads(line)
        if m["facts"]:
            facts[(m["provider"], "updates" if m["file"].startswith("updates") else "base", m["row_no"])] = m["facts"]
    got = defaultdict(lambda: defaultdict(list))  # record -> field -> values
    records = {}
    for r in open_datastore(cfg).read(step, dataset):
        if provider and r["provider"] != provider:
            continue
        key = (r["provider"], delivery[r["raw_file_id"]], r["row_no"])
        records[key] = r["record_id"]
        if step == "normalize":  # one wide row per record
            for field in FIELDS.values():
                v = r.get(field)
                got[key][field] = [str(x) for x in v] if isinstance(v, list) else ([] if v is None else [str(v)])
            if r["seniority"] == "unknown" and not r.get("title"):
                got[key]["seniority"] = []
        elif r["status"] == "ok":
            got[key][r["field"]].append(r["value"])
    return facts, got, records


def evaluate(facts, got, records):
    by_field = {f: Counter() for f in FIELDS}
    for key in records:
        fact = facts.get(key)
        if fact is None:
            continue
        for fk, field in FIELDS.items():
            want, vals = fact.get(fk), got[key].get(field, [])
            c = by_field[fk]
            if fk == "skills":
                w = {norm(s) for s in (want or [])}
                g = {norm(s) for s in vals}
                c["tp"] += len(w & g)
                c["fp"] += len(g - w)
                c["fn"] += len(w - g)
                if not w and g:
                    c["made up"] += 1
                continue
            if fk == "seniority" and want == "unknown" and not vals:
                c["correct"] += 1  # nothing to say, and we said nothing
                continue
            if want is None:
                c["made up" if vals else "correct"] += 1
            elif not vals:
                c["missed"] += 1
            elif same(fk, vals[0], want):
                c["correct"] += 1
            else:
                c["wrong"] += 1
                c.setdefault("examples", [])
                if len(c["examples"]) < 3:
                    c["examples"].append(f"{records[key]}: got {vals[0]!r}, fact {want!r}")
    return by_field


def main():
    ap = argparse.ArgumentParser(description="enrich output vs the generator's facts")
    ap.add_argument("dataset")
    ap.add_argument("--provider")
    ap.add_argument("--examples", action="store_true", help="show a few wrong values per field")
    ap.add_argument("--step", default="enrich", choices=["enrich", "normalize"], help="which step's output to check")
    args = ap.parse_args()
    facts, got, records = load(args.dataset, args.provider, args.step)
    res = evaluate(facts, got, records)
    n = sum(1 for k in records if k in facts)
    print(f"{args.dataset}{' / ' + args.provider if args.provider else ''} ({args.step}): {n} records with facts\n")
    print(f"  {'field':<17} {'accuracy':>8}  {'correct':>7} {'wrong':>6} {'missed':>6} {'made up':>7}")
    for fk, c in res.items():
        if fk == "skills":
            p = c["tp"] / max(1, c["tp"] + c["fp"])
            r = c["tp"] / max(1, c["tp"] + c["fn"])
            print(f"  {'skills':<17} precision {p:.0%}  recall {r:.0%}   ({c['tp']} right, {c['fp']} extra, "
                  f"{c['fn']} missed, {c['made up']} records made up)")
            continue
        total = c["correct"] + c["wrong"] + c["missed"] + c["made up"]
        print(f"  {fk:<17} {c['correct'] / max(1, total):>8.0%}  {c['correct']:>7} {c['wrong']:>6} {c['missed']:>6} "
              f"{c['made up']:>7}")
        if args.examples:
            for e in c.get("examples", []):
                print(f"      {e}")


if __name__ == "__main__":
    main()
