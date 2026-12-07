"""
step 5 of the pipeline: NORMALIZE

one written form per value, so the same thing looks the same in every record:
"Bombay" -> Mumbai, "PayLattice" -> Lattice Payments, "Sr. Test Engineer" -> Senior Test Engineer,
"Nik Bose" -> Nikhil Bose, "+91 86274 41578" -> +918627441578. rules + lookup tables, no LLM
(src/matching/normalize.py, tables in src/matching/lookups/).

input   datastore "enrich" (the values) + "merge" (the record list, updated_at, free text)
output  datastore "normalize", one part per provider: normalize/{dataset}/{provider}/current
        ONE row per record (wide): candidate_name, name_key, email, phone, location, company, title, seniority,
        skills, years_experience, updated_at, profile_text + provenance + changes (what was rewritten, a log)
done    raw_files.normalized_at per provider. normalized again after enrich ran again

    python -m src.pipeline.normalize dataset_02_different_columns
    python -m src.pipeline.normalize dataset_02_different_columns --show B-1001     # before -> after
    python -m src.pipeline.normalize --list
"""

import argparse
from collections import Counter, defaultdict
from pathlib import Path

from src.config import load_config
from src.datastore import open_datastore
from src.db import ensure_schema, get_conn
from src.matching import normalize as N

OUT_PART = "current"
# if a field has two values: a reviewer's edit (src/review.py) wins, then the provider's own column, rules, the LLM
METHOD_ORDER = {"human_review": -1, "source": 0, "rules": 1, "llm": 2}
NORMALIZERS = {"email": N.normalize_email, "location": N.normalize_city, "company": N.normalize_company,
               "title": N.normalize_title, "candidate_name": N.normalize_name}


def values_by_record(enrich_rows):
    """long enrich rows -> {record_id: {field: [values]}} with only accepted values, best method first"""
    out = defaultdict(lambda: defaultdict(list))
    for r in sorted(enrich_rows, key=lambda r: METHOD_ORDER[r["method"]]):
        if r["status"] == "ok" and r["value"] is not None:
            out[r["record_id"]][r["field"]].append(r["value"])
    return out


def normalize_record(rec, vals, spellings, country):
    """one merged record + its enriched values -> one normalized row"""
    changes = Counter()
    row = {k: rec[k] for k in ("dataset", "provider", "record_id", "raw_file_id", "row_no", "updated_at")}
    for field, fn in NORMALIZERS.items():
        v = (vals.get(field) or [None])[0]
        row[field], why = fn(v)
        if why:
            changes[f"{field}: {why}"] += 1
    row["name_key"] = N.name_key(row["candidate_name"])
    row["phone"], why = N.normalize_phone((vals.get("phone") or [None])[0], country)
    if why:
        changes[f"phone: {why}"] += 1
    row["seniority"] = (vals.get("seniority") or ["unknown"])[0]
    years = (vals.get("years_experience") or [None])[0]
    row["years_experience"] = int(years) if years is not None else None
    skills = []
    for s in vals.get("skills", []):
        n = N.normalize_skill(s, spellings)
        if n.lower() not in {x.lower() for x in skills}:
            skills.append(n)
    row["skills"] = skills
    row["profile_text"] = rec.get("profile_text") or rec.get("headline")
    row["changes"] = list(changes)
    return row


def provider_files(conn, dataset, provider=None):
    rows = conn.execute(
        "SELECT provider, file_id, enriched_at, normalized_at FROM raw_files WHERE dataset=%s "
        "AND (%s::text IS NULL OR provider=%s) ORDER BY provider, file_id", (dataset, provider, provider)).fetchall()
    out = {}
    for prov, fid, enriched, normalized in rows:
        out.setdefault(prov, []).append(dict(file_id=fid, enriched_at=enriched, normalized_at=normalized))
    return out


def run(cfg, folder_or_dataset, dataset=None, redo=False, provider=None):
    dataset = dataset or Path(folder_or_dataset).name
    country = cfg.get("normalize", {}).get("default_country", "IN")
    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    providers = provider_files(conn, dataset, provider)
    if not providers:
        raise SystemExit(f"nothing landed for '{dataset}' - run the steps before normalize first")

    # the usual spelling of every skill, over the whole dataset ("python" / "Python" -> Python)
    spellings = N.skill_spellings(r["value"] for r in ds.read("enrich", dataset)
                                  if r["field"] == "skills" and r["status"] == "ok")
    result = {"step": "normalize", "dataset": dataset, "new": [], "skipped": [], "failed": [], "files": []}
    for prov, files in providers.items():
        if any(f["enriched_at"] is None for f in files):
            result["failed"].append(f"{prov}: not enriched yet - run enrich first")
            continue
        if not redo and all(f["normalized_at"] and f["normalized_at"] >= f["enriched_at"] for f in files):
            result["skipped"].append(prov)
            continue
        records = ds.read_part("merge", dataset, prov, OUT_PART)
        vals = values_by_record(ds.read_part("enrich", dataset, prov, OUT_PART))
        rows = [normalize_record(r, vals.get(r["record_id"], {}), spellings, country) for r in records]
        ds.write("normalize", dataset, prov, OUT_PART, rows)
        conn.execute("UPDATE raw_files SET normalized_at=now() WHERE file_id = ANY(%s)", ([f["file_id"] for f in files],))
        conn.commit()
        changed = Counter(c.split(":")[0] for r in rows for c in r["changes"])
        result["new"].append(prov)
        result["files"].append({"provider": prov, "records": len(rows), **{f"changed_{k}": n for k, n in sorted(changed.items())}})
    return result


# ------------------------------------------------------------------ looking at results

def show(cfg, dataset, record_id):
    ds = open_datastore(cfg)
    rows = [r for r in ds.read("normalize", dataset) if r["record_id"] == record_id]
    if not rows:
        raise SystemExit(f"no normalized record '{record_id}' in {dataset}")
    r = rows[0]
    for k in ("candidate_name", "name_key", "email", "phone", "location", "company", "title", "seniority",
              "years_experience", "skills"):
        print(f"  {k:<17} {r[k]}")
    print("  changes:")
    for c in r["changes"] or ["(none)"]:
        print(f"    {c}")


def list_normalized(cfg, dataset=None):
    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    counts = {(d, p): n for _, d, p, _, n in ds.parts("normalize", dataset)}
    rows = conn.execute(
        "SELECT dataset, provider, bool_and(enriched_at IS NOT NULL), "
        "bool_and(normalized_at IS NOT NULL AND normalized_at >= enriched_at), max(normalized_at) FROM raw_files "
        "WHERE (%s::text IS NULL OR dataset=%s) GROUP BY 1, 2 ORDER BY 1, 2", (dataset, dataset)).fetchall()
    print(f"({ds.where()})")
    for d, p, enriched, up_to_date, done in rows:
        state = ("not enriched yet" if not enriched else "not normalized yet" if done is None else
                 f"{counts.get((d, p), 0):>6} records" + ("" if up_to_date else "   (out of date - run normalize)"))
        print(f"  {d:<32} {p:<11} {state}")


def main():
    ap = argparse.ArgumentParser(description="one written form per value (cities, companies, titles, names, phones)")
    ap.add_argument("dataset", nargs="?", help="dataset name or its folder")
    ap.add_argument("--redo", action="store_true", help="normalize again even if nothing changed")
    ap.add_argument("--provider", help="only this provider")
    ap.add_argument("--show", metavar="RECORD_ID", help="one record after normalizing, and what was changed")
    ap.add_argument("--list", action="store_true", help="records per provider")
    ap.add_argument("--config")
    args = ap.parse_args()

    cfg = load_config(args.config)
    name = Path(args.dataset).name if args.dataset else None
    if args.list:
        return list_normalized(cfg, name)
    if not name:
        ap.error("give a dataset (or use --list)")
    if args.show:
        return show(cfg, name, args.show)

    res = run(cfg, name, redo=args.redo, provider=args.provider)
    print(f"normalize {res['dataset']}: {len(res['new'])} provider(s) normalized, {len(res['skipped'])} up to date, "
          f"{len(res['failed'])} failed")
    for f in res["files"]:
        changed = ", ".join(f"{k.removeprefix('changed_')} {v}" for k, v in f.items() if k.startswith("changed_"))
        print(f"   + {f['provider']:<11} {f['records']:>4} records   rewritten: {changed or 'nothing'}")
    for x in res["skipped"]:
        print(f"   = {x}  (up to date, use --redo to normalize again)")
    for x in res["failed"]:
        print(f"   ! {x}")
    if res["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
