"""
step 6 of the pipeline: RESOLVE (entity resolution)

which records are the same person? works on ALL providers of a dataset together:
    blocking   records that share an email / phone / name / initial+last name / first name+company become
               candidate pairs (src/matching/blocking.py) - not every record against every other one
    scoring    "model" (default): same email or phone = match, else logistic regression on pair features
               (src/matching/features.py, model.py)
               "rules": same email OR same phone OR same name + city + company (src/matching/baseline.py)
    people     union-find over pairs above the threshold, strongest first; a merge that would put two
               different phone numbers in one person is refused (src/matching/cluster.py)

input   datastore "normalize" (every provider of the dataset)
output  datastore "resolve", provider "all":
          part "current"  one row per record: provider, record_id, person_id (+ raw_file_id, row_no)
          part "pairs"    every scored pair: score, decision (match / review / no_match), reason
done    raw_files.resolved_at (all files of the dataset). resolved again when any provider was normalized again

person_id = "P-" + a hash of the cluster's first record (dataset + provider + record id), so it stays the same on a
rerun if the cluster didn't change, and never repeats across datasets.

    python -m src.pipeline.resolve dataset_02_different_columns
    python -m src.pipeline.resolve dataset_02_different_columns --method rules
    python -m src.pipeline.resolve dataset_02_different_columns --show B-1001      # this person's records
    python -m src.pipeline.resolve dataset_02_different_columns --review           # unsure pairs
"""

import argparse
import hashlib
from collections import Counter, defaultdict
from pathlib import Path

from src.config import load_config
from src.datastore import open_datastore
from src.db import ensure_schema, get_conn
from src.matching.baseline import rules_match
from src.matching.blocking import candidate_pairs
from src.matching.cluster import cluster
from src.matching.features import pair_features
from src.matching.model import load_model, score

ALL = "all"  # resolve output is per dataset, not per provider
METHODS = ["model", "rules"]


def person_id(records):
    """unique over all datasets: record ids like A000001 repeat in every dataset"""
    first = min(f"{r.get('dataset', '')}|{r['provider']}|{r['record_id']}" for r in records)
    return "P-" + hashlib.sha1(first.encode()).hexdigest()[:10]


def reason(a, b):
    """short human reason for a pair, from the features that agree"""
    f = pair_features(a, b)
    said = [k for k in ("email", "phone", "company", "city", "title") if f[k] == 1]
    if f["last_name_same"] == 1 and f["first_name_compatible"] == 1:
        said.insert(0, "name")
    elif f["name_jw"] >= 0.9:
        said.insert(0, f"similar name ({f['name_jw']:.2f})")
    against = [k for k in ("email", "phone", "company", "city") if f[k] == -1]
    return ("same " + ", ".join(said) if said else "nothing in common") + (f"; different {', '.join(against)}" if against else "")


def same_contact(a, b):
    return bool((a.get("email") and a["email"] == b.get("email")) or (a.get("phone") and a["phone"] == b.get("phone")))


def link(records, method="model", model=None, threshold=None, review_band=None, exact_contact=True, must=(),
         cannot=()):
    """records -> (person_id per record, scored pairs, stats). the core of the step, also used by eval_matching.py
    exact_contact: with the model, the same email or phone is always a match (score 1.0)
    must / cannot: [((provider, record_id), (provider, record_id))] reviewer decisions (src/review.py)"""
    pairs = candidate_pairs(records)
    index = {(r["provider"], r["record_id"]): n for n, r in enumerate(records)}
    as_idx = lambda ps: [(index[a], index[b]) for a, b in ps if a in index and b in index]  # noqa: E731
    must_i, cannot_i = as_idx(must), as_idx(cannot)
    reviewed = {frozenset(p): "same" for p in must_i} | {frozenset(p): "different" for p in cannot_i}
    pairs = list(pairs) + [p for p in must_i + cannot_i if frozenset(p) not in {frozenset(q) for q in pairs}]
    scored = []
    for i, j in pairs:
        if method == "rules":
            s, _ = rules_match(records[i], records[j])
        elif exact_contact and same_contact(records[i], records[j]):
            s = 1.0
        else:
            s = score(model, records[i], records[j])
        scored.append((s, i, j))
    if method == "rules":
        threshold, review_band = 1.0, None
    else:
        threshold = threshold if threshold is not None else model["threshold"]
        review_band = review_band or model.get("review_band")
    roots, refused = cluster(records, scored, threshold, must_i, cannot_i)

    members = defaultdict(list)
    for i, root in enumerate(roots):
        members[root].append(records[i])
    pid_of_root = {root: person_id(recs) for root, recs in members.items()}
    pids = [pid_of_root[root] for root in roots]

    pair_rows = []
    for s, i, j in sorted(scored, reverse=True):
        a, b = records[i], records[j]
        unsure = review_band and review_band[0] <= s < review_band[1]
        # what the matcher alone would say (the review queue is raised from this)...
        model_decision = ("match" if s >= threshold and pids[i] == pids[j] else "refused" if s >= threshold else
                          "review" if unsure else "no_match")
        # ...and what happened, reviewer decisions included
        decision = ("reviewer: same" if reviewed.get(frozenset((i, j))) == "same" else
                    "reviewer: different" if reviewed.get(frozenset((i, j))) == "different" else
                    "match" if s >= threshold and pids[i] == pids[j] else "refused" if s >= threshold else
                    "review" if unsure else "no_match")
        pair_rows.append(dict(provider_a=a["provider"], record_a=a["record_id"], provider_b=b["provider"],
                              record_b=b["record_id"], score=round(float(s), 4), decision=decision,
                              model_decision=model_decision, reason=reason(a, b), person_a=pids[i], person_b=pids[j]))
    sizes = Counter(len(m) for m in members.values())
    stats = dict(records=len(records), candidate_pairs=len(pairs), people=len(members), refused=refused,
                 reviewer_links=len(must_i), reviewer_splits=len(cannot_i),
                 review=sum(p["decision"] == "review" for p in pair_rows), largest=max(sizes) if sizes else 0,
                 single_record_people=sizes.get(1, 0))
    return pids, pair_rows, stats


def files_of(conn, dataset):
    return conn.execute("SELECT file_id, provider, normalized_at, resolved_at FROM raw_files WHERE dataset=%s "
                        "ORDER BY file_id", (dataset,)).fetchall()


def run(cfg, folder_or_dataset, dataset=None, redo=False, method=None):
    dataset = dataset or Path(folder_or_dataset).name
    settings = cfg.get("resolve", {})
    method = method or settings.get("method", "model")
    conn = get_conn(cfg)
    ensure_schema(conn)
    result = {"step": "resolve", "dataset": dataset, "new": [], "skipped": [], "failed": [], "files": []}
    files = files_of(conn, dataset)
    if not files:
        raise SystemExit(f"nothing landed for '{dataset}' - run the steps before resolve first")
    not_ready = sorted({p for _, p, normalized, _ in files if normalized is None})
    if not_ready:
        result["failed"].append(f"not normalized yet: {', '.join(not_ready)} - run normalize first")
        return result
    from src import review
    pending_decisions = review.needs_match_apply(conn, dataset)  # a reviewer's same / different / reopen
    if not redo and not pending_decisions and all(resolved and resolved >= normalized
                                                  for _, _, normalized, resolved in files):
        result["skipped"].append(dataset)
        return result

    model = None
    if method == "model":
        model = load_model(cfg)
        if model is None:
            raise SystemExit("no trained matcher yet: python -m src.matching.model train <dataset> ... "
                             "(or use --method rules)")
    ds = open_datastore(cfg)
    records = list(ds.read("normalize", dataset))
    must, cannot = review.match_decisions(conn, dataset, records)   # kept on every run: a fixed merge stays fixed
    pids, pair_rows, stats = link(records, method, model, settings.get("threshold"),
                                  exact_contact=settings.get("exact_contact_match", True), must=must, cannot=cannot)
    rows = [dict(dataset=dataset, provider=r["provider"], record_id=r["record_id"], raw_file_id=r["raw_file_id"],
                 row_no=r["row_no"], person_id=p, method=method) for r, p in zip(records, pids)]
    ds.write("resolve", dataset, ALL, "current", rows)
    ds.write("resolve", dataset, ALL, "pairs", pair_rows)
    conn.execute("UPDATE raw_files SET resolved_at=now() WHERE dataset=%s", (dataset,))
    conn.commit()
    if review.settings(cfg)["matches"]:
        stats["review_queue"] = review.raise_items(conn, dataset, "match", review.match_items(pair_rows, records))
    review.mark_applied(conn, dataset, "match")
    result["new"].append(dataset)
    result["files"].append({"method": method, **stats})
    return result


# ------------------------------------------------------------------ looking at results

def show(cfg, dataset, record_id):
    ds = open_datastore(cfg)
    links = ds.read_part("resolve", dataset, ALL, "current")
    pid = next((r["person_id"] for r in links if r["record_id"] == record_id or r["person_id"] == record_id), None)
    if not pid:
        raise SystemExit(f"no record or person '{record_id}' in {dataset} (resolved yet?)")
    mine = {(r["provider"], r["record_id"]) for r in links if r["person_id"] == pid}
    print(f"{pid}: {len(mine)} record(s)")
    for r in ds.read("normalize", dataset):
        if (r["provider"], r["record_id"]) in mine:
            print(f"  {r['provider']:<11} {r['record_id']:<14} {str(r['candidate_name']):<22} {str(r['email']):<30} "
                  f"{str(r['phone']):<14} {str(r['company']):<22} {r['location']}")
    print("  pairs:")
    for p in ds.read_part("resolve", dataset, ALL, "pairs"):
        if (p["provider_a"], p["record_a"]) in mine or (p["provider_b"], p["record_b"]) in mine:
            print(f"    {p['record_a']:<14} ~ {p['record_b']:<14} {p['score']:.2f} {p['decision']:<8} {p['reason']}")


def review(cfg, dataset, limit=30):
    pairs = [p for p in open_datastore(cfg).read_part("resolve", dataset, ALL, "pairs") if p["decision"] in ("review", "refused")]
    print(f"{len(pairs)} pair(s) to look at (review = unsure score, refused = would join two different phones)")
    for p in pairs[:limit]:
        print(f"  {p['record_a']:<14} ~ {p['record_b']:<14} {p['score']:.2f} {p['decision']:<8} {p['reason']}")


def main():
    ap = argparse.ArgumentParser(description="which records are the same person")
    ap.add_argument("dataset", help="dataset name or its folder")
    ap.add_argument("--redo", action="store_true", help="resolve again even if nothing changed")
    ap.add_argument("--method", choices=METHODS, help="model (default, from config) or the rules baseline")
    ap.add_argument("--show", metavar="RECORD_OR_PERSON_ID", help="all records of this person, and why")
    ap.add_argument("--review", action="store_true", help="pairs the matcher was unsure about")
    ap.add_argument("--config")
    args = ap.parse_args()

    cfg = load_config(args.config)
    name = Path(args.dataset).name
    if args.show:
        return show(cfg, name, args.show)
    if args.review:
        return review(cfg, name)
    res = run(cfg, name, redo=args.redo or bool(args.method), method=args.method)
    for x in res["skipped"]:
        print(f"resolve {name}: up to date (use --redo to resolve again)")
    for f in res["files"]:
        print(f"resolve {name} ({f['method']}): {f['records']} records -> {f['people']} people   "
              f"({f['candidate_pairs']} candidate pairs, {f['single_record_people']} people with one record, "
              f"largest {f['largest']}, {f['review']} to review, {f['refused']} merges refused)")
        if f.get("reviewer_links") or f.get("reviewer_splits"):
            print(f"   reviewer decisions kept: {f['reviewer_links']} same person, {f['reviewer_splits']} different")
        q = f.get("review_queue") or {}
        if q.get("new") or q.get("stale"):
            print(f"   review queue: {q.get('new', 0)} new pair(s), {q.get('stale', 0)} back to pending (records "
                  f"changed)   (python -m src.review list {name} --kind match)")
    for x in res["failed"]:
        print(f"   ! {x}")
    if res["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
