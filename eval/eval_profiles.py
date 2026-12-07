"""
how good are the profiles, as the [destination] serves them (run publish first)? each true person (truth.csv) is compared with the profile that holds most of their
records. the "true current" values come from the generator's per-record facts (_labels/manifest.jsonl), using only
each record's CURRENT version - the one merge kept (an update replaces the base row, deleted records are gone):

    name                 the person's name (the same in every record's facts)
    location             most records, leaving out records tagged conflict:location (they disagree on purpose)
    company              the NEWEST record not tagged older_job (older records show a previous job; a job change
                         in an update file is newer than the base rows that still show the old one)
    title, seniority     same, also leaving out conflict:title
    years_experience     the highest any record says (it grows over time)
    skills               all skills of all records -> precision / recall of the profile's skills

values are compared after a light clean (lowercase, spaces) - the profile is already normalized.
also reports how many true people were split over 2+ profiles or share a profile with someone else.

    python eval/eval_profiles.py dataset_02_different_columns [more datasets] [--examples]
"""

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import ROOT, load_config  # noqa: E402
from src.datastore import open_datastore  # noqa: E402
from src.db import get_conn  # noqa: E402
from src.destination import open_destination  # noqa: E402
from src.matching.model import load_truth  # noqa: E402

FIELDS = ["name", "location", "company", "title", "seniority", "years_experience"]


def clean(v):
    return " ".join(str(v).lower().split()) if v is not None else None


def most(values):
    values = [v for v in values if v is not None]
    return Counter(values).most_common(1)[0][0] if values else None


def current_versions(cfg, conn, dataset):
    """{(provider, delivery, row_no): updated_at} of the rows merge kept"""
    delivery = dict(conn.execute("SELECT file_id, delivery FROM raw_files WHERE dataset=%s", (dataset,)).fetchall())
    return {(r["provider"], delivery[r["raw_file_id"]], r["row_no"]): r.get("updated_at") or ""
            for r in open_datastore(cfg).read("merge", dataset)}


def true_people(dataset, current_rows):
    """{person_id: {field: value, "skills": set}} from the manifest, current record versions only"""
    by = defaultdict(list)
    for m in map(json.loads, open(ROOT / "synthetic_data" / dataset / "_labels" / "manifest.jsonl")):
        key = (m["provider"], "updates" if m["file"].startswith("updates") else "base", m["row_no"])
        if m.get("facts") and m.get("person_id") and key in current_rows:
            m["updated_at"] = current_rows[key]
            by[m["person_id"]].append(m)
    out = {}
    for pid, ms in by.items():
        current = sorted([m for m in ms if "older_job" not in m["tags"]] or ms, key=lambda m: m["updated_at"], reverse=True)
        steady = [m for m in current if "conflict:title" not in m["tags"]] or current
        out[pid] = {
            "name": most(m["facts"]["name"] for m in ms),
            "location": most(m["facts"]["city"] for m in ms if "conflict:location" not in m["tags"]),
            "company": next((m["facts"]["company"] for m in current if m["facts"]["company"]), None),
            "title": next((m["facts"]["title"] for m in steady if m["facts"]["title"]), None),
            "seniority": next((m["facts"]["seniority"] for m in steady if m["facts"]["title"]), None),
            "years_experience": max((m["facts"]["years_experience"] for m in ms if m["facts"]["years_experience"] is not None), default=None),
            "skills": {s.lower() for m in ms for s in m["facts"]["skills"] or []},
        }
    return out


def owner_of(counts):
    """the profile holding most of a person's records (ties: the smallest id, so every run gives the same answer)"""
    return min(counts, key=lambda pid: (-counts[pid], pid))


def main():
    ap = argparse.ArgumentParser(description="profiles vs the generator's people")
    ap.add_argument("datasets", nargs="+")
    ap.add_argument("--examples", action="store_true", help="a few wrong values per field")
    args = ap.parse_args()
    cfg = load_config()
    conn = get_conn(cfg)
    dest = open_destination(cfg)
    for d in args.datasets:
        truth_of = load_truth(d)
        profiles = {p["person_id"]: p for p in dest.persons(d)}  # as served by the destination
        # which profile holds each record -> which profile is each true person's
        holders = defaultdict(Counter)
        for pid, provider, rid in dest.record_owners(d):
            if (provider, rid) in truth_of:
                holders[truth_of[(provider, rid)]][pid] += 1
        owners = Counter(owner_of(c) for c in holders.values())
        people = true_people(d, current_versions(cfg, conn, d))
        right, total, wrong = Counter(), Counter(), defaultdict(list)
        sk_tp = sk_fp = sk_fn = 0
        for tp, want in people.items():
            if tp not in holders:
                continue
            prof = profiles[owner_of(holders[tp])]
            for f in FIELDS:
                if want[f] is None or (f == "seniority" and want[f] == "unknown"):
                    continue
                total[f] += 1
                if clean(prof[f]) == clean(want[f]):
                    right[f] += 1
                else:
                    wrong[f].append((tp, prof[f], want[f]))
            got = {s.lower() for s in prof["skills"] or []}
            sk_tp += len(got & want["skills"])
            sk_fp += len(got - want["skills"])
            sk_fn += len(want["skills"] - got)
        split = sum(len(c) > 1 for c in holders.values())
        shared = sum(n > 1 for n in owners.values())
        print(f"{d}: {len(holders)} true people, {len(profiles)} profiles   "
              f"({split} people split over 2+ profiles, {shared} profiles holding 2+ people)")
        for f in FIELDS:
            print(f"  {f:<17} {right[f] / total[f]:>5.0%}   ({right[f]}/{total[f]})")
            if args.examples:
                for tp, got, want in wrong[f][:4]:
                    print(f"      {tp}: got {got!r}, true {want!r}")
        print(f"  {'skills':<17} precision {sk_tp / max(1, sk_tp + sk_fp):.0%}  recall {sk_tp / max(1, sk_tp + sk_fn):.0%}\n")


if __name__ == "__main__":
    main()
