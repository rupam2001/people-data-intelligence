"""
last step of the pipeline: PUBLISH

copies a dataset's final results from staging into the [destination] (postgres schema "serving" by default), the
data search, the MCP server and reports use. nothing is computed here - only copied - so the destination can be
emptied and rebuilt from staging any time without running the LLM or the matcher again.

input   staging "profiles" (persons + facts), "embed" (vectors, if the dataset was embedded),
        "resolve" (record -> person), "enrich" + "normalize" (every value per source record),
        metadata provider_freshness (latest per provider, src/freshness.py)
output  [destination]: persons, person_facts, person_embeddings, matches, enriched_fields, provider_freshness - the
        dataset's rows are
        replaced in one transaction. (matches.csv / enriched.jsonl are written from here by src/export_local.py)
done    raw_files.published_at (whole dataset). published again after profiles or embed ran again.
        embeddings older than the profiles are NOT published (run embed first) - stale vectors would mislead search

    python -m src.pipeline.publish dataset_02_different_columns
    python -m src.pipeline.publish dataset_02_different_columns --show B-1001     # as served: record or person id
    python -m src.pipeline.publish --list                                        # what's in the destination
"""

import argparse
from datetime import datetime
from pathlib import Path

from src import freshness
from src.config import load_config
from src.datastore import open_datastore
from src.db import ensure_schema, get_conn
from src.destination import open_destination
from src.pipeline.embed import profile_text
from src.pipeline.profiles import ALL, print_person


def ts(s):
    return datetime.fromisoformat(s) if s else None


# enrich's field names -> the names in the brief (and in enriched.jsonl)
FIELD_NAMES = {"candidate_name": "name", "location": "city"}
NORMALIZED = ("candidate_name", "location", "company", "title")  # fields normalize gives a cleaner value for
# values that used no LLM still say what produced them, so every field has a model + prompt version
NON_LLM = {"rules": ("rules", "rules_v1"), "source": ("source", "column_mapping"),
           "human_review": ("human", "review")}  # review: prompt_version "review:<item id>" (below)


def match_rows(current, pairs):
    """staging resolve "current" + "pairs" -> destination matches rows. score = the record's best matching pair"""
    best = {}
    for p in pairs:
        if p["decision"] != "match":
            continue
        for key in ((p["provider_a"], p["record_a"]), (p["provider_b"], p["record_b"])):
            best[key] = max(best.get(key, 0.0), p["score"])
    return [dict(dataset=r["dataset"], provider=r["provider"], record_id=r["record_id"], person_id=r["person_id"],
                 method=r["method"], score=best.get((r["provider"], r["record_id"])),
                 raw_file_id=r["raw_file_id"], row_no=r["row_no"]) for r in current]


def field_rows(dataset, enrich_rows, normalize_rows, records):
    """staging enrich rows (+ normalize, for the cleaned value) -> destination enriched_fields rows.
    records = {(provider, record_id)} that resolve kept; values of other records are left out"""
    normalized = {(r["provider"], r["record_id"]): r for r in normalize_rows}
    out = []
    for r in enrich_rows:
        key = (r["provider"], r["record_id"])
        if key not in records:
            continue
        model, version = (r["model"], r["prompt_version"]) if r["method"] == "llm" else NON_LLM[r["method"]]
        if r["method"] in ("rules", "human_review") and r.get("prompt_version"):  # text_rules_v1 / review:<id>
            version = r["prompt_version"]
        norm = normalized.get(key, {}).get(r["field"]) if r["field"] in NORMALIZED and r["status"] == "ok" else None
        out.append(dict(dataset=dataset, provider=r["provider"], record_id=r["record_id"],
                        field=FIELD_NAMES.get(r["field"], r["field"]), value=r["value"],
                        normalized_value=None if norm is None else str(norm), source_text=r["source_text"],
                        method=r["method"], confidence=r["confidence"], model=model or "unknown",
                        prompt_version=version or "unknown", status=r["status"],
                        rejected_value=r.get("rejected_value"), problem=r.get("problem")))
    return out


def run(cfg, folder_or_dataset, dataset=None, redo=False):
    dataset = dataset or Path(folder_or_dataset).name
    conn = get_conn(cfg)
    ensure_schema(conn)
    result = {"step": "publish", "dataset": dataset, "new": [], "skipped": [], "failed": [], "files": []}
    files = conn.execute("SELECT profiled_at, embedded_at, published_at FROM raw_files WHERE dataset=%s",
                         (dataset,)).fetchall()
    if not files:
        raise SystemExit(f"nothing landed for '{dataset}' - run the steps before publish first")
    if any(profiled is None for profiled, _, _ in files):
        result["failed"].append(f"{dataset}: no profiles yet - run profiles first")
        return result
    embedded = all(e is not None for _, e, _ in files)
    if embedded and any(e < p for p, e, _ in files):
        result["failed"].append(f"{dataset}: the embeddings are older than the profiles - run embed first")
        return result
    if not redo and all(pub and pub >= p and (e is None or pub >= e) for p, e, pub in files):
        result["skipped"].append(dataset)
        return result

    ds = open_datastore(cfg)
    persons = ds.read_part("profiles", dataset, ALL, "persons")
    facts = ds.read_part("profiles", dataset, ALL, "facts")
    vectors = ds.read_part("embed", dataset, ALL, "current") if embedded else []
    max_chars = cfg.get("embed", {}).get("max_summary_chars", 1000)
    for p in persons:
        p["search_text"] = profile_text(p, max_chars)  # for keyword search, same text as the embedding
        p["search_skills"] = " ".join(p["skills"] or [])
        p["last_updated"] = ts(p["last_updated"])
    for f in facts:
        f["record_updated_at"] = ts(f["record_updated_at"])
    matches = match_rows(ds.read_part("resolve", dataset, ALL, "current"),
                         ds.read_part("resolve", dataset, ALL, "pairs"))
    fields = field_rows(dataset, ds.read("enrich", dataset), ds.read("normalize", dataset),
                        {(m["provider"], m["record_id"]) for m in matches})
    fresh = [r for r in freshness.latest(conn, dataset) if r.get("merged_at")]
    dest = open_destination(cfg)
    dest.publish(dataset, persons, facts, vectors, matches, fields, fresh)
    conn.execute("UPDATE raw_files SET published_at=now() WHERE dataset=%s", (dataset,))
    conn.commit()
    result["new"].append(dataset)
    result["files"].append(dict(people=len(persons), facts=len(facts), vectors=len(vectors), matches=len(matches),
                                fields=len(fields), where=dest.where()))
    return result


def show(cfg, dataset, some_id):
    dest = open_destination(cfg)
    pid = some_id if some_id.startswith("P-") else dest.person_of_record(dataset, some_id)
    person, facts = dest.get_person(pid) if pid else (None, [])
    if not person:
        raise SystemExit(f"'{some_id}' isn't in the destination for {dataset} (published yet?)")
    print(f"(from {dest.where()})")
    print_person(person, facts)


def list_published(cfg):
    dest = open_destination(cfg)
    print(f"destination: {dest.where()}")
    counts = dest.counts()
    for d, (n, at, vecs) in counts.items():
        print(f"  {d:<34} {n:>6} people  {vecs:>6} vectors   published {at:%Y-%m-%d %H:%M}")
    if not counts:
        print("  (nothing published yet)")


def main():
    ap = argparse.ArgumentParser(description="copy a dataset's final results from staging to the destination")
    ap.add_argument("dataset", nargs="?", help="dataset name or its folder")
    ap.add_argument("--redo", action="store_true", help="publish again even if nothing changed")
    ap.add_argument("--show", metavar="PERSON_OR_RECORD_ID", help="a person as the destination serves it")
    ap.add_argument("--list", action="store_true", help="people per dataset in the destination")
    ap.add_argument("--config")
    args = ap.parse_args()

    cfg = load_config(args.config)
    if args.list:
        return list_published(cfg)
    if not args.dataset:
        ap.error("give a dataset (or use --list)")
    name = Path(args.dataset).name
    if args.show:
        return show(cfg, name, args.show)
    res = run(cfg, name, redo=args.redo)
    for x in res["skipped"]:
        print(f"publish {name}: up to date (use --redo to publish again)")
    for f in res["files"]:
        print(f"publish {name}: {f['people']} people, {f['facts']} facts, {f['vectors']} vectors, "
              f"{f['matches']} matches, {f['fields']} enriched fields -> {f['where']}"
              + ("" if f["vectors"] else "   (not embedded - run embed for search)"))
    for x in res["failed"]:
        print(f"   ! {x}")
    if res["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
