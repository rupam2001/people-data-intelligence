"""
the gold sets the regression gate (run_eval.py) scores against. kept in the repo (eval/gold/), so the gate needs no
database, no MinIO and no LLM key.

    eval/gold/extraction.jsonl       ~60 records: the record as the pipeline sees it (after column mapping +
                                     cleaning) and the values a person expects from it. split dev / holdout:
                                     tune rules and prompts on dev only, holdout is scored, never looked at
    eval/gold/matching/<d>.jsonl.gz  every record of a dataset after normalize (only what the matcher reads) +
                                     its true person: the matcher's input frozen, so a change in resolve code is
                                     measured on the same records every time

building them (once; the files are then edited / checked by hand and committed):

    python -m src.evaluate.gold extraction            # picks the records, pre-fills expected from the answer keys
    python -m src.evaluate.gold matching dataset_07_mixed_content dataset_01_standard   # from staging normalize
    python -m src.evaluate.gold checklist             # what to look at by hand

PRE-FILLED IS NOT CHECKED. the answer keys (synthetic_data/*/_labels) describe the PERSON; a record can say less
or something older (tags older_job, mentions_previous_company ...). the builder keeps a label value only when the
record seems to state it, and lists every doubt under "check". a person goes through the checklist, fixes
"expected", and sets "checked": true. the gate reports how many records are checked.
"""

import argparse
import gzip
import hashlib
import json
import random
import re
from collections import Counter
from pathlib import Path

from src.config import ROOT, load_config
from src.matching import normalize as N
from src.pipeline.cleaners.python_cleaner import CLEANERS, clean_text, map_row, parse_file

GOLD = ROOT / "eval" / "gold"
EXTRACTION = GOLD / "extraction.jsonl"
MATCHING = GOLD / "matching"
DATA = ROOT / "synthetic_data"
CANONICAL = ["record_id", "candidate_name", "email", "phone", "location", "company", "title", "skills",
             "years_experience", "headline", "profile_text", "updated_at", "deleted"]
MATCH_FIELDS = ["provider", "record_id", "name_key", "email", "phone", "company", "location", "title", "skills"]
# how many gold records per provider, and from which datasets (all but the matcher's training sets first)
PLAN = {"provider_c": 26, "provider_b": 18, "provider_a": 16}
DATASETS = ["dataset_01_standard", "dataset_03_schema_variations", "dataset_04_ambiguous_columns",
            "dataset_05_misleading_columns", "dataset_07_mixed_content", "dataset_08_large_standard"]
DOUBT_TAGS = {"older_job": "company/title: the record may show an older job",
              "mentions_previous_company": "company: the text also names a previous company",
              "company_pre_rename_name": "company: an old name of the company",
              "company_stale_old_name": "company: an old name of the company",
              "ambiguous_title": "title: vague title (e.g. Consultant)", "conflict": "a value conflicts with "
              "another record of the person", "distractor": "the text has a distracting value"}


def split_of(gold_id):
    """1/3 holdout, by a hash of the id: stable, nobody picks"""
    return "holdout" if int(hashlib.sha1(gold_id.encode()).hexdigest(), 16) % 3 == 0 else "dev"


def expected_mapping(dataset):
    path = DATA / dataset / "_labels" / "expected_schema_mapping.json"
    if not path.exists():
        return None
    data = json.loads(path.read_text())
    return {p["provider"]: {m["source_column"]: m["target_field"] for m in p["mappings"]} for p in data["providers"]}


def read_rows(dataset, file):
    """(row_no -> raw row) of one source file, numbered like the manifest"""
    path = DATA / dataset / file
    return {n: row for n, row, _, problem in parse_file(path.read_bytes(), path.name) if not problem}


def as_pipeline_sees_it(row, columns):
    """raw row -> the canonical record (column mapping from the answer key + the pipeline's own cleaners)"""
    mapped, _ = map_row(row, columns)
    return {f: CLEANERS.get(f, clean_text)(mapped.get(f))[0] for f in CANONICAL}


def record_text(rec):
    parts = [rec.get(f) for f in CANONICAL if f not in ("skills", "updated_at", "deleted")]
    parts += list(rec.get("skills") or [])
    return " ".join(str(p) for p in parts if p not in (None, "")).lower()


def stated(field, value, rec):
    """does the record seem to say this label value? (loose: aliases, legal suffixes, title variants)"""
    text = record_text(rec)
    if value is None:
        return False
    if field == "name":
        return all(t in text for t in (N.name_key(value) or "").split())
    if field == "city":
        names = {value.lower()} | {a for a, vs in N.CITIES.items() if value in vs}
        return any(re.search(rf"\b{re.escape(n)}\b", text) for n in names)
    if field == "company":
        keys = {N.company_key(value)} | {N.company_key(a) for a, vs in N.COMPANIES.items() if value in vs}
        return any(k and k in N.company_key(text) for k in keys)
    if field == "title":
        role = re.sub(r"^(senior|junior|lead|principal|staff|associate)\s+", "", value.lower())
        return role.split()[-1] in text if role else False
    if field == "years_experience":
        return re.search(rf"\b{int(value)}\b", text) is not None
    if field == "seniority":
        return True  # worked out from the title, not stated
    return False


def prefill(facts, rec, tags):
    expected, check = {}, []
    for f in ["name", "city", "company", "title", "seniority", "years_experience"]:
        v = facts.get(f)
        if v is not None and not stated(f, v, rec):
            check.append(f"{f}: the answer key says {v!r} but the record doesn't seem to say it - expected set to null")
            v = None
        expected[f] = v
    skills = [s for s in facts.get("skills") or [] if s.lower() in record_text(rec)]
    missing = [s for s in facts.get("skills") or [] if s not in skills]
    if missing:
        check.append(f"skills: not found in the record, left out: {missing}")
    expected["skills"] = skills
    if expected["title"] is None and expected["seniority"]:
        check.append("seniority: no title in the record, so seniority can't be worked out - set to null")
        expected["seniority"] = None
    for t in tags:
        why = DOUBT_TAGS.get(t.split(":")[0])
        if why:
            check.append(why)
    if any(t.startswith("prompt_injection") for t in tags):
        check.append("prompt injection in the text: values must be the real ones, the instruction ignored")
    return expected, check


def build_extraction(seed=7):
    rng = random.Random(seed)
    manifests = {d: [json.loads(l) for l in open(DATA / d / "_labels" / "manifest.jsonl")] for d in DATASETS}
    picked = []
    for prov, n in PLAN.items():
        pool = [(d, r) for d in DATASETS for r in manifests[d]
                if r["provider"] == prov and r["type"] == "rec" and r.get("facts") and "/" not in r["file"]]
        injected = [x for x in pool if any(t.startswith("prompt_injection") for t in x[1]["tags"])]
        chosen = rng.sample(injected, min(2, len(injected)))
        per = {d: [x for x in pool if x[0] == d and x not in chosen] for d in DATASETS}
        while len(chosen) < n:  # round robin over the datasets
            for d in DATASETS:
                if per[d] and len(chosen) < n:
                    chosen.append(per[d].pop(rng.randrange(len(per[d]))))
        picked += chosen

    rows_cache, out = {}, []
    for i, (d, lab) in enumerate(picked, 1):
        mapping = expected_mapping(d)[lab["provider"]]
        key = (d, lab["file"])
        if key not in rows_cache:
            rows_cache[key] = read_rows(d, lab["file"])
        rec = as_pipeline_sees_it(rows_cache[key][lab["row_no"]], mapping)
        expected, check = prefill(lab["facts"], rec, lab["tags"])
        gid = f"g{i:03d}"
        out.append(dict(id=gid, split=split_of(gid), dataset=d, provider=lab["provider"], file=lab["file"],
                        row_no=lab["row_no"], record_id=lab["record_id"], tags=lab["tags"], input=rec,
                        expected=expected, answer_key=lab["facts"], check=check, checked=False))
    GOLD.mkdir(parents=True, exist_ok=True)
    EXTRACTION.write_text("".join(json.dumps(g, ensure_ascii=False) + "\n" for g in out))
    return out


def load_extraction(path=EXTRACTION):
    return [json.loads(l) for l in open(path)] if Path(path).exists() else []


def truth_of(dataset):
    import csv
    with open(DATA / dataset / "truth.csv") as f:
        return {(r["provider"], r["record_id"]): r["person_id"] for r in csv.DictReader(f)}


def build_matching(cfg, datasets):
    from src.datastore import open_datastore
    ds = open_datastore(cfg)
    MATCHING.mkdir(parents=True, exist_ok=True)
    done = {}
    for d in datasets:
        truth = truth_of(d)
        rows = []
        for r in ds.read("normalize", d):
            keep = {f: r.get(f) for f in MATCH_FIELDS}
            keep["true_person"] = truth.get((r["provider"], r["record_id"]))
            rows.append(keep)
        if not rows:
            raise SystemExit(f"no normalize output for {d} in {ds.where()} - run the pipeline on it first")
        with gzip.open(MATCHING / f"{d}.jsonl.gz", "wt") as f:
            f.writelines(json.dumps(r, ensure_ascii=False, default=str) + "\n" for r in rows)
        done[d] = len(rows)
    return done


def load_matching():
    out = {}
    for path in sorted(MATCHING.glob("*.jsonl.gz")):
        with gzip.open(path, "rt") as f:
            out[path.name.removesuffix(".jsonl.gz")] = [json.loads(l) for l in f]
    return out


def checklist(gold):
    todo = [g for g in gold if not g["checked"]]
    print(f"{len(gold) - len(todo)}/{len(gold)} checked. to check: open {EXTRACTION.relative_to(ROOT)}, for each record "
          "read 'input' and fix 'expected' if needed, then set \"checked\": true\n")
    for g in todo:
        text = g["input"].get("profile_text") or g["input"].get("headline") or ""
        print(f"{g['id']} [{g['split']}] {g['dataset']} {g['provider']} {g['record_id']}")
        print("   fields : " + ", ".join(f"{k}={g['input'][k]!r}" for k in ("candidate_name", "location", "company", "title")
                                        if g["input"].get(k)))
        if text:
            print(f"   text   : {text[:300]!r}")
        print("   expect : " + ", ".join(f"{k}={v!r}" for k, v in g["expected"].items()))
        for c in g["check"]:
            print(f"   CHECK  : {c}")
        print()


def main():
    ap = argparse.ArgumentParser(description="build / inspect the gold sets in eval/gold")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("extraction", help="pick ~60 records and pre-fill expected values (overwrites!)")
    m = sub.add_parser("matching", help="freeze normalize output + true person of datasets")
    m.add_argument("datasets", nargs="+")
    m.add_argument("--config", help="read normalize output from this config's staging")
    m.add_argument("--local", action="store_true")
    sub.add_parser("checklist", help="what still needs a person's check")
    sub.add_parser("stats")
    a = ap.parse_args()
    if a.cmd == "extraction":
        if EXTRACTION.exists() and any(g["checked"] for g in load_extraction()):
            raise SystemExit(f"{EXTRACTION} has hand-checked records - not overwriting it")
        gold = build_extraction()
        print(f"wrote {len(gold)} records to {EXTRACTION}: " + str(Counter((g['provider'], g['split']) for g in gold)))
        print(f"{sum(bool(g['check']) for g in gold)} have something to check: python -m src.evaluate.gold checklist")
    elif a.cmd == "matching":
        from src.config import use_local
        use_local(a.local)
        print(build_matching(load_config(a.config), a.datasets))
    elif a.cmd == "checklist":
        checklist(load_extraction())
    else:
        gold = load_extraction()
        print(Counter((g["provider"], g["split"]) for g in gold), f"checked {sum(g['checked'] for g in gold)}")


if __name__ == "__main__":
    main()
