"""
EXPORT LOCAL: writes the two required output files for one dataset, from the destination (Postgres) only.

    matches.csv       provider, record_id, person_id                       <- serving.matches
    enriched.jsonl    one line per record: provider, record_id, person_id  <- serving.enriched_fields
                      + name, city, company, title, seniority, years_experience, skills

every field is {value, source_text, confidence, model, prompt_version, method, status}:
    status "ok"           value found and checked against the source text
    status "unsupported"  the extractor gave a value the source doesn't support -> value null
    status "missing"      nothing in the source -> value null
name / city / company / title also carry "normalized" (the cleaned value resolve used), when there is one.
seniority is always one of junior | mid | senior | lead | unknown. skills is a list of such objects, one per skill.
email and phone are left out: contact details stay in the destination, behind permissions.

not a pipeline step: nothing reads these files back. run it after publish (src/run.py does).

    python -m src.export_local dataset_02_different_columns              # -> ./matches.csv, ./enriched.jsonl
    python -m src.export_local synthetic_data/dataset_02_different_columns --out out/
    python -m src.export_local                                            # the only published dataset
"""

import argparse
import csv
import json
import os
from collections import defaultdict
from pathlib import Path

from src.config import load_config, use_local
from src.destination import open_destination

FIELDS = ["name", "city", "company", "title", "seniority", "years_experience"]  # + skills (a list)
WITH_NORMALIZED = {"name", "city", "company", "title"}
SENIORITY = {"junior", "mid", "senior", "lead", "unknown"}
from src.pipeline.normalize import METHOD_ORDER  # noqa: E402 - reviewer edit, then the provider's own column, ...
MATCH_HEADER = ["provider", "record_id", "person_id"]


def field_value(row):
    """one enriched_fields row -> its object in enriched.jsonl"""
    value = row["value"] if row["status"] == "ok" else None
    if row["field"] == "years_experience" and value is not None:
        value = int(float(value))
    out = dict(value=value, source_text=row["source_text"], confidence=row["confidence"], model=row["model"],
               prompt_version=row["prompt_version"], method=row["method"], status=row["status"])
    if row["field"] in WITH_NORMALIZED:
        out["normalized"] = row["normalized_value"] if value is not None else None
    return out


def missing(field):
    out = dict(value=None, source_text=None, confidence=None, model=None, prompt_version=None, method=None,
               status="missing")
    if field in WITH_NORMALIZED:
        out["normalized"] = None
    return out


def best(rows):
    """a field with more than one value for a record: a checked one first, then the provider's own column"""
    return min(rows, key=lambda r: (r["status"] != "ok", METHOD_ORDER.get(r["method"], 9)))


def enriched_records(matches, fields):
    """destination rows -> enriched.jsonl lines (dicts), one per record in matches, same order"""
    by_record = defaultdict(lambda: defaultdict(list))
    for f in fields:
        by_record[(f["provider"], f["record_id"])][f["field"]].append(f)
    out = []
    for m in matches:
        found = by_record.get((m["provider"], m["record_id"]), {})
        line = dict(provider=m["provider"], record_id=m["record_id"], person_id=m["person_id"])
        for name in FIELDS:
            line[name] = field_value(best(found[name])) if found.get(name) else missing(name)
        sen = line["seniority"]
        if sen["value"] not in SENIORITY:  # not found / unsupported / something odd -> "unknown", reason kept
            sen["value"] = "unknown"
        skills, seen = [], set()
        for r in sorted(found.get("skills", []), key=lambda r: METHOD_ORDER.get(r["method"], 9)):
            if r["status"] == "ok" and r["value"] and r["value"].lower() not in seen:
                seen.add(r["value"].lower())
                skills.append(field_value(r))
        line["skills"] = skills
        out.append(line)
    return out


def write_atomic(path, write):
    """write to a temp file next to it, then rename: a crash never leaves half a file behind"""
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as fh:
        write(fh)
    os.replace(tmp, path)


def export(dest, dataset, out_dir):
    """-> stats dict. raises SystemExit if the dataset isn't published"""
    matches = dest.matches(dataset)
    if not matches:
        raise SystemExit(f"no matches published for '{dataset}' - run the pipeline (or "
                         f"python -m src.pipeline.publish {dataset} --redo) first")
    lines = enriched_records(matches, dest.enriched_fields(dataset))
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    def write_matches(fh):
        w = csv.writer(fh)
        w.writerow(MATCH_HEADER)
        w.writerows([m[c] for c in MATCH_HEADER] for m in matches)

    def write_enriched(fh):
        for line in lines:
            fh.write(json.dumps(line, ensure_ascii=False) + "\n")

    write_atomic(out_dir / "matches.csv", write_matches)
    write_atomic(out_dir / "enriched.jsonl", write_enriched)
    status = defaultdict(int)
    for line in lines:
        for name in FIELDS:
            status[line[name]["status"]] += 1
    return dict(dataset=dataset, records=len(matches), people=len({m["person_id"] for m in matches}),
                found=status["ok"], unsupported=status["unsupported"], missing=status["missing"],
                skills=sum(len(line["skills"]) for line in lines), out=str(out_dir.resolve()))


def pick_dataset(dest, given):
    if given:
        return Path(given).name  # a dataset name or its input folder
    published = dest.datasets()
    if len(published) == 1:
        return published[0]
    raise SystemExit("give a dataset - published: " + (", ".join(published) or "none yet"))


def main():
    ap = argparse.ArgumentParser(description="write matches.csv + enriched.jsonl for a dataset from the destination")
    ap.add_argument("dataset", nargs="?", help="dataset name or its input folder (default: the only published one)")
    ap.add_argument("--out", default=".", help="folder for the two files (default: where you run it from)")
    ap.add_argument("--local", action="store_true", help="no docker: local postgres (pgserver) + local folders")
    ap.add_argument("--config")
    args = ap.parse_args()
    use_local(args.local)
    dest = open_destination(load_config(args.config))
    s = export(dest, pick_dataset(dest, args.dataset), args.out)
    print(f"export {s['dataset']}: {s['records']} records, {s['people']} people -> {s['out']}/matches.csv")
    print(f"   enriched.jsonl: {s['found']} values found, {s['unsupported']} unsupported, {s['missing']} missing, "
          f"{s['skills']} skills")


if __name__ == "__main__":
    main()
