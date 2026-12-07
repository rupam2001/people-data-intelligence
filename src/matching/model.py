"""
the learned matcher: logistic regression on pair features (features.py), trained on labelled pairs from truth.csv.

split BY PERSON: every person_id goes to "train" (2/3) or "holdout" (1/3) by a hash of the id, so the same
person is never on both sides. the model only ever sees train people; eval_matching.py scores on holdout people.

    python -m src.matching.model train dataset_02_different_columns dataset_05_misleading_columns
    python -m src.matching.model show

the model is saved as plain json (feature names, weights, threshold) - no pickle, easy to read, and scoring it needs
no sklearn. it's stored in the [staging] storage next to the step outputs (minio bucket "stage" by default),
key [resolve] model_key = models/matcher.json.
"""

import argparse
import csv
import hashlib
import json
import math
from datetime import datetime, timezone
from pathlib import Path

from src.config import ROOT, load_config
from src.datastore import open_datastore
from src.matching.blocking import candidate_pairs
from src.matching.features import FEATURES, vector

DEFAULT_KEY = "models/matcher.json"
BUNDLED = ROOT / "models" / "matcher.json"  # a trained copy in the repo, for a fresh storage (local mode)


def split_of(person_id):
    """same answer every time: 1/3 of people are holdout"""
    return "holdout" if int(hashlib.sha1(person_id.encode()).hexdigest(), 16) % 3 == 0 else "train"


def load_truth(dataset):
    path = ROOT / "synthetic_data" / dataset / "truth.csv"
    with open(path) as f:
        return {(r["provider"], r["record_id"]): r["person_id"] for r in csv.DictReader(f)}


def model_store(cfg):
    """(staging datastore, key): the same place as the step outputs"""
    return open_datastore(cfg), cfg.get("resolve", {}).get("model_key", DEFAULT_KEY)


def labelled_pairs(records, truth, split="train"):
    """candidate pairs where both records belong to people of this split -> (X, y)"""
    X, y = [], []
    for i, j in candidate_pairs(records):
        a, b = records[i], records[j]
        pa, pb = truth.get((a["provider"], a["record_id"])), truth.get((b["provider"], b["record_id"]))
        if not pa or not pb or split_of(pa) != split or split_of(pb) != split:
            continue
        X.append(vector(a, b))
        y.append(int(pa == pb))
    return X, y


def train(cfg, datasets):
    from sklearn.linear_model import LogisticRegression  # only needed for training
    ds = open_datastore(cfg)
    X, y = [], []
    for d in datasets:
        xd, yd = labelled_pairs(list(ds.read("normalize", d)), load_truth(d), "train")
        X += xd
        y += yd
        print(f"  {d}: {len(yd)} training pairs ({sum(yd)} same person)")
    if not y or len(set(y)) < 2:
        raise SystemExit("not enough labelled pairs to train - normalize the datasets first")
    clf = LogisticRegression(max_iter=2000, C=1.0).fit(X, y)
    model = {"features": FEATURES, "weights": [round(float(w), 4) for w in clf.coef_[0]],
             "bias": round(float(clf.intercept_[0]), 4), "threshold": 0.5, "review_band": [0.3, 0.7],
             "trained_on": datasets, "pairs": len(y), "positive_pairs": sum(y),
             "trained_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    store, key = model_store(cfg)
    store.put_blob(key, json.dumps(model, indent=2).encode())
    print(f"saved {store.where()}/{key}")
    return model


def load_model(cfg):
    store, key = model_store(cfg)
    data = store.get_blob(key)
    if data is None and BUNDLED.exists():  # nothing trained in this storage yet -> the copy in the repo
        print(f"   matcher: none in {store.where()}/{key}, using the bundled {BUNDLED.relative_to(ROOT)}")
        data = BUNDLED.read_bytes()
    if data is None:
        return None
    model = json.loads(data)
    if model["features"] != FEATURES:
        raise SystemExit(f"{store.where()}/{key} was trained with other features - train it again: python -m src.matching.model train ...")
    return model


def score(model, a, b):
    """probability that a and b are the same person"""
    z = model["bias"] + sum(w * x for w, x in zip(model["weights"], vector(a, b)))
    return 1 / (1 + math.exp(-z))


def main():
    ap = argparse.ArgumentParser(description="train / look at the learned matcher")
    sub = ap.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("train", help="train on the train split of these datasets (needs synthetic_data/<d>/truth.csv)")
    t.add_argument("datasets", nargs="+")
    sub.add_parser("show", help="the saved model's weights")
    ap.add_argument("--config")
    args = ap.parse_args()
    cfg = load_config(args.config)
    model = train(cfg, args.datasets) if args.cmd == "train" else load_model(cfg)
    if not model:
        raise SystemExit("no model yet - python -m src.matching.model train <dataset> ...")
    print(f"trained on {', '.join(model['trained_on'])}: {model['pairs']} pairs, threshold {model['threshold']}")
    for f, w in sorted(zip(model["features"], model["weights"]), key=lambda x: -abs(x[1])):
        print(f"  {f:<22} {w:+.2f}")
    print(f"  {'(bias)':<22} {model['bias']:+.2f}")


if __name__ == "__main__":
    main()
