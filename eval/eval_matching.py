"""
how good is resolve? precision / recall against truth.csv, rules baseline vs the learned matcher.

only HOLDOUT people are scored (1/3 of person_ids, picked by hash - see src/matching/model.py), and resolve is run
on their records only, so the model never saw any of these people while training.

    pairwise   every pair of records: predicted "same person" vs truly the same person
    B-cubed    per record: how much of its predicted person is right (precision), how much of its true
               person was found (recall), averaged over records - doesn't over-count big clusters

    python eval/eval_matching.py dataset_02_different_columns
    python eval/eval_matching.py dataset_02_different_columns --split all     # every person (model saw 2/3)
    python eval/eval_matching.py dataset_02_different_columns --errors        # some wrong merges / misses
"""

import argparse
import sys
from collections import defaultdict
from itertools import combinations
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import load_config  # noqa: E402
from src.datastore import open_datastore  # noqa: E402
from src.matching.model import load_model, load_truth, split_of  # noqa: E402
from src.pipeline.resolve import link  # noqa: E402


def f1(p, r):
    return 2 * p * r / (p + r) if p + r else 0.0


def scores(truth_ids, pred_ids):
    """two lists (one entry per record) -> dict of pairwise + b-cubed precision / recall / f1"""
    n = len(truth_ids)
    tp = fp = fn = 0
    for i, j in combinations(range(n), 2):
        same_t, same_p = truth_ids[i] == truth_ids[j], pred_ids[i] == pred_ids[j]
        tp += same_t and same_p
        fp += same_p and not same_t
        fn += same_t and not same_p
    by_t, by_p = defaultdict(set), defaultdict(set)
    for i in range(n):
        by_t[truth_ids[i]].add(i)
        by_p[pred_ids[i]].add(i)
    bp = sum(len(by_p[pred_ids[i]] & by_t[truth_ids[i]]) / len(by_p[pred_ids[i]]) for i in range(n)) / n
    br = sum(len(by_p[pred_ids[i]] & by_t[truth_ids[i]]) / len(by_t[truth_ids[i]]) for i in range(n)) / n
    pp, pr = tp / (tp + fp) if tp + fp else 1.0, tp / (tp + fn) if tp + fn else 1.0
    return dict(pair_p=pp, pair_r=pr, pair_f1=f1(pp, pr), b3_p=bp, b3_r=br, b3_f1=f1(bp, br),
                wrong_merges=fp, missed=fn)


def errors(records, truth_ids, pred_ids, limit=6):
    def show(r):
        return f"{r['provider'][-1]}:{r['record_id']} {r['candidate_name']} | {r['email']} | {r['phone']} | {r['company']}"
    wrong, missed = [], []
    for i, j in combinations(range(len(records)), 2):
        if pred_ids[i] == pred_ids[j] and truth_ids[i] != truth_ids[j]:
            wrong.append((records[i], records[j]))
        elif truth_ids[i] == truth_ids[j] and pred_ids[i] != pred_ids[j]:
            missed.append((records[i], records[j]))
    for title, lst in (("wrongly merged", wrong), ("missed", missed)):
        print(f"    {title}: {len(lst)}")
        for a, b in lst[:limit]:
            print(f"      {show(a)}\n        ~ {show(b)}")


def main():
    ap = argparse.ArgumentParser(description="resolve precision / recall vs truth.csv")
    ap.add_argument("datasets", nargs="+")
    ap.add_argument("--split", default="holdout", choices=["holdout", "all"])
    ap.add_argument("--errors", action="store_true")
    args = ap.parse_args()
    cfg = load_config()
    ds = open_datastore(cfg)
    model = load_model(cfg)
    print(f"{'dataset':<34} {'method':<6} {'records':>7}   {'pair P':>6} {'pair R':>6} {'pair F1':>7}   "
          f"{'B3 P':>5} {'B3 R':>5} {'B3 F1':>5}   {'wrong merges':>12} {'missed':>6}")
    for d in args.datasets:
        truth = load_truth(d)
        records = [r for r in ds.read("normalize", d)
                   if args.split == "all" or split_of(truth[(r["provider"], r["record_id"])]) == "holdout"]
        truth_ids = [truth[(r["provider"], r["record_id"])] for r in records]
        for method in ["rules"] + (["model"] if model else []):
            settings = cfg.get("resolve", {})
            pred, _, _ = link(records, method, model, settings.get("threshold"),
                              exact_contact=settings.get("exact_contact_match", True))
            s = scores(truth_ids, pred)
            print(f"{d:<34} {method:<6} {len(records):>7}   {s['pair_p']:>6.1%} {s['pair_r']:>6.1%} {s['pair_f1']:>7.1%}   "
                  f"{s['b3_p']:>5.1%} {s['b3_r']:>5.1%} {s['b3_f1']:>5.1%}   {s['wrong_merges']:>12} {s['missed']:>6}")
            if args.errors:
                errors(records, truth_ids, pred)
    if not model:
        print("\n(no trained matcher yet - python -m src.matching.model train <dataset> ...)")


if __name__ == "__main__":
    main()
