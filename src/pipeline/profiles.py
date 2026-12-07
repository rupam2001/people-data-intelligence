"""
step 7 of the pipeline: PROFILES

one finished profile per person: resolve says which records belong together, this step picks one value per field
and keeps every value with where it came from.

input   datastore "resolve" (record -> person_id), "normalize" (the values), "enrich" (source_text, method, model ...)
output  staging "profiles", provider "all" (the publish step copies it to the [destination]):
          part "persons"   one row per person: name, email, phone, location, company, title, seniority, years,
                           skills, summary, providers, record_count, conflicts
          part "facts"     one row per person + field + value + source record: is_primary, raw_value, source_text,
                           method, confidence, model, prompt_version, record_updated_at
done    raw_files.profiled_at (whole dataset). built again when resolve ran again

how a value is picked (person has several records):
    name                 a full formal name beats an initial / nickname, then most records, then the newest
    location             most records agree (a one-off conflicting record loses), then the newest
    company, title       the newest record (people change jobs; older records show the old job)
    seniority            the one that goes with the picked title
    years_experience     the newest record that has it
    email, phone         all kept; primary = most records, then newest
    skills               all of them, most mentioned first
    summary              free text of the newest record that has one

    python -m src.pipeline.profiles dataset_02_different_columns
    python -m src.pipeline.profiles dataset_02_different_columns --show B-1001      # record or person id
    python -m src.pipeline.profiles --list
"""

import argparse
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

from src.config import load_config
from src.datastore import open_datastore
from src.db import ensure_schema, get_conn
from src.destination import FACT_COLS, PERSON_COLS
from src.matching import normalize as N
from src.pipeline.normalize import METHOD_ORDER

SCALAR = ["candidate_name", "email", "phone", "location", "company", "title", "seniority", "years_experience"]
VOTE = {"candidate_name", "location", "email", "phone"}   # the rest: newest record wins
COLUMN = {"candidate_name": "name"}                       # persons column names


def newest_first(records):
    return sorted(records, key=lambda r: (r.get("updated_at") or "", r["provider"], r["record_id"]), reverse=True)


def pick(field, records):
    """records = one person's normalize rows, newest first -> chosen value (or None)"""
    vals = [r[field] for r in records if r.get(field) not in (None, "", "unknown")]
    if not vals:
        return None
    if field in VOTE:
        counts = Counter(vals)
        # names: a full formal name beats an initial ("R. Reddy") or a nickname ("Deepu"), then most records,
        # then the newest (vals is newest first and max keeps the first of equals)
        return max(dict.fromkeys(vals), key=lambda v: (full_name(v) if field == "candidate_name" else 0, counts[v]))
    return vals[0]


def full_name(name):
    words = name.split()
    first = words[0].lower().rstrip(".")
    return int(len(words) > 1 and len(first) > 1 and first not in N.NICKNAMES)


def build_person(pid, dataset, records):
    """-> persons row (dict). records = normalize rows of one person"""
    records = newest_first(records)
    p = {"person_id": pid, "dataset": dataset}
    for field in SCALAR:
        p[COLUMN.get(field, field)] = pick(field, records)
    if p["title"]:  # seniority goes with the picked title
        p["seniority"] = next(r["seniority"] for r in records if r.get("title") == p["title"])
    p["seniority"] = p["seniority"] or "unknown"
    skills = Counter(s for r in records for s in (r.get("skills") or []))
    p["skills"] = [s for s, _ in sorted(skills.items(), key=lambda x: (-x[1], x[0]))]
    p["summary"] = next((r["profile_text"] for r in records if r.get("profile_text")), None)
    p["providers"] = sorted({r["provider"] for r in records})
    p["record_count"] = len(records)
    p["conflicts"] = [COLUMN.get(f, f) for f in ("candidate_name", "location", "company", "title")
                      if len({r[f] for r in records if r.get(f)}) > 1]
    p["last_updated"] = to_ts(records[0].get("updated_at"))
    return p


def provenance(enrich_rows, spellings):
    """enrich rows -> {(provider, record_id, field, normalized value or None): enrich row} - the row normalize used"""
    out = {}
    for r in sorted(enrich_rows, key=lambda r: METHOD_ORDER[r["method"]]):
        if r["status"] != "ok" or r["value"] is None:
            continue
        if r["field"] == "skills":
            key = (r["provider"], r["record_id"], "skills", N.normalize_skill(r["value"], spellings).lower())
        else:
            key = (r["provider"], r["record_id"], r["field"], None)
        out.setdefault(key, r)
    return out


def person_facts(person, records, prov):
    """-> person_facts rows for one person"""
    rows = []
    for r in records:
        for field in SCALAR + ["skills"]:
            values = r.get(field) or [] if field == "skills" else [r.get(field)]
            for v in values:
                if v in (None, "", "unknown"):
                    continue
                src = prov.get((r["provider"], r["record_id"], field, str(v).lower() if field == "skills" else None), {})
                primary = True if field == "skills" else str(v) == str(person[COLUMN.get(field, field)])
                rows.append(dict(person_id=person["person_id"], field=COLUMN.get(field, field), value=str(v),
                                 raw_value=src.get("value"), is_primary=primary, source_provider=r["provider"],
                                 source_record_id=r["record_id"], source_text=src.get("source_text"),
                                 method=src.get("method"), confidence=src.get("confidence"), model=src.get("model"),
                                 prompt_version=src.get("prompt_version"), record_updated_at=to_ts(r.get("updated_at"))))
    return rows


def to_ts(s):
    """-> ISO string in UTC form, or None (staging keeps dates as strings)"""
    if not s:
        return None
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).isoformat()
    except ValueError:
        return None


ALL = "all"  # profiles are per dataset, not per provider


def run(cfg, folder_or_dataset, dataset=None, redo=False):
    dataset = dataset or Path(folder_or_dataset).name
    conn = get_conn(cfg)
    ensure_schema(conn)
    result = {"step": "profiles", "dataset": dataset, "new": [], "skipped": [], "failed": [], "files": []}
    files = conn.execute("SELECT resolved_at, profiled_at FROM raw_files WHERE dataset=%s", (dataset,)).fetchall()
    if not files:
        raise SystemExit(f"nothing landed for '{dataset}' - run the steps before profiles first")
    if any(resolved is None for resolved, _ in files):
        result["failed"].append(f"{dataset}: not resolved yet - run resolve first")
        return result
    if not redo and all(profiled and profiled >= resolved for resolved, profiled in files):
        result["skipped"].append(dataset)
        return result

    ds = open_datastore(cfg)
    person_of = {(r["provider"], r["record_id"]): r["person_id"] for r in ds.read_part("resolve", dataset, ALL, "current")}
    by_person = defaultdict(list)
    for r in ds.read("normalize", dataset):
        by_person[person_of[(r["provider"], r["record_id"])]].append(r)
    enrich_rows = list(ds.read("enrich", dataset))
    spellings = N.skill_spellings(r["value"] for r in enrich_rows if r["field"] == "skills" and r["status"] == "ok")
    prov = provenance(enrich_rows, spellings)

    persons, facts = [], []
    for pid, records in sorted(by_person.items()):
        p = build_person(pid, dataset, records)
        persons.append({c: p[c] for c in PERSON_COLS})
        facts += [{c: f[c] for c in FACT_COLS} for f in person_facts(p, records, prov)]
    ds.write("profiles", dataset, ALL, "persons", persons)
    ds.write("profiles", dataset, ALL, "facts", facts)
    conn.execute("UPDATE raw_files SET profiled_at=now() WHERE dataset=%s", (dataset,))
    conn.commit()
    result["new"].append(dataset)
    result["files"].append(dict(people=len(persons), facts=len(facts),
                                multi_record=sum(p["record_count"] > 1 for p in persons),
                                with_conflicts=sum(bool(p["conflicts"]) for p in persons)))
    return result


# ------------------------------------------------------------------ looking at results (staging - before publish)

def show(cfg, dataset, some_id):
    ds = open_datastore(cfg)
    facts = ds.read_part("profiles", dataset, ALL, "facts")
    pid = some_id if some_id.startswith("P-") else next(
        (f["person_id"] for f in facts if f["source_record_id"] == some_id), None)
    p = next((x for x in ds.read_part("profiles", dataset, ALL, "persons") if x["person_id"] == pid), None)
    if not p:
        raise SystemExit(f"no profile for '{some_id}' in {dataset} (built yet?)")
    print_person(p, [f for f in facts if f["person_id"] == pid])


def print_person(p, facts):
    """used by profiles --show (staging) and publish --show (destination)"""
    print(f"{p['person_id']}  ({p['record_count']} records from {', '.join(p['providers'])})")
    for c in PERSON_COLS[2:12]:
        print(f"  {c:<17} {p[c]}")
    if p["conflicts"]:
        print(f"  records disagree on: {', '.join(p['conflicts'])}")
    print("  facts (* = shown in the profile):")
    for f in sorted(facts, key=lambda f: (f["field"], not f["is_primary"], str(f["record_updated_at"] or "")), reverse=False):
        text = repr(f["source_text"])[:50] if f["source_text"] else ""
        print(f"   {'*' if f['is_primary'] else ' '} {f['field']:<17} {f['value']:<30} {f['source_provider']:<11} "
              f"{f['source_record_id']:<14} {str(f['method']):<6} {text}")


def list_profiles(cfg, dataset=None):
    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    counts = {d: n for _, d, _, part, n in ds.parts("profiles", dataset) if part == "persons"}
    rows = conn.execute(
        "SELECT dataset, bool_and(resolved_at IS NOT NULL), "
        "bool_and(profiled_at IS NOT NULL AND profiled_at >= resolved_at), max(profiled_at) FROM raw_files "
        "WHERE (%s::text IS NULL OR dataset=%s) GROUP BY 1 ORDER BY 1", (dataset, dataset)).fetchall()
    print(f"({ds.where()})")
    for d, resolved, up_to_date, done in rows:
        state = ("not resolved yet" if not resolved else "not built yet" if done is None else
                 f"{counts.get(d, 0):>6} people" + ("" if up_to_date else "   (out of date - run profiles)"))
        print(f"  {d:<34} {state}")


def main():
    ap = argparse.ArgumentParser(description="one profile per person, with where every value came from")
    ap.add_argument("dataset", nargs="?", help="dataset name or its folder")
    ap.add_argument("--redo", action="store_true", help="build again even if nothing changed")
    ap.add_argument("--show", metavar="PERSON_OR_RECORD_ID", help="one profile and all its facts")
    ap.add_argument("--list", action="store_true", help="people per dataset")
    ap.add_argument("--config")
    args = ap.parse_args()

    cfg = load_config(args.config)
    name = Path(args.dataset).name if args.dataset else None
    if args.list:
        return list_profiles(cfg, name)
    if not name:
        ap.error("give a dataset (or use --list)")
    if args.show:
        return show(cfg, name, args.show)
    res = run(cfg, name, redo=args.redo)
    for x in res["skipped"]:
        print(f"profiles {name}: up to date (use --redo to build again)")
    for f in res["files"]:
        print(f"profiles {name}: {f['people']} people, {f['facts']} facts   ({f['multi_record']} with 2+ records, "
              f"{f['with_conflicts']} where records disagree)  -> staging; python -m src.pipeline.publish {name}")
    for x in res["failed"]:
        print(f"   ! {x}")
    if res["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
