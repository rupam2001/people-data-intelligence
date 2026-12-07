"""
scores ONE PIPELINE RUN: what the pipeline stored for a dataset, against that dataset's answer keys. this is the
evaluate branch of the DAG (next to export, after publish) and a command you can run on its own at any time:

    python -m src.evaluate dataset_07_mixed_content              # score + save to eval_runs
    python -m src.evaluate synthetic_data/dataset_07_mixed_content --json
    python -m src.evaluate dataset_07_mixed_content --history     # earlier scores of this dataset
    python -m src.evaluate --list                                 # latest score of every dataset

answer keys it looks for, in the input folder or synthetic_data/<dataset>:
    truth.csv                          -> entity resolution: pairwise precision / recall / f1 of serving.matches,
                                          and the rules baseline on the same records (staging normalize)
    _labels/expected_schema_mapping    -> column mapping: metadata.column_mappings, right / wrong per column
    _labels/manifest.jsonl             -> extraction: serving.enriched_fields against the answer key's facts
    eval/gold/extraction.jsonl         -> extraction on the hand-checked gold records of this dataset, if any
none of them -> "skipped: no answer key" (an unseen dataset). it never changes pipeline data, only adds a row to
eval_runs, so it can run at any time, as often as you like.

the answer key's facts describe the PERSON, so "vs answer key" extraction numbers are a rough guide (a record that
doesn't mention the city counts as a miss); the gold records (expected = what the record says) are the real ones.
"""

import argparse
import csv
import json
from collections import Counter, defaultdict
from pathlib import Path

from src.config import ROOT, load_config, use_local
from src.evaluate import gold as G
from src.evaluate.scoring import FIELDS, extraction_score, mapping_score, pair_score


def answer_keys(dataset, folder=None):
    """-> {truth, mapping, manifest} paths that exist (any may be missing)"""
    places = [Path(folder)] if folder else []
    places.append(G.DATA / dataset)
    found = {}
    for base in places:
        for key, rel in [("truth", "truth.csv"), ("mapping", "_labels/expected_schema_mapping.json"),
                         ("manifest", "_labels/manifest.jsonl")]:
            if key not in found and (base / rel).exists():
                found[key] = base / rel
    return found


def stored_mapping(conn, dataset):
    rows = conn.execute("SELECT provider, source_column, target_field FROM metadata.column_mappings WHERE dataset=%s "
                        "AND status IN ('accepted', 'approved')", (dataset,)).fetchall()
    conn.commit()
    return {(p, c): t for p, c, t in rows}


def stored_values(dest, dataset):
    """serving.enriched_fields -> {(provider, record_id): {field: value}} (normalized value when there is one)
    + counts by method / status"""
    out, methods, status = defaultdict(dict), Counter(), Counter()
    for r in dest.enriched_fields(dataset):
        status[r["status"]] += 1
        if r["status"] != "ok":
            continue
        methods[r["method"]] += 1
        key, f = (r["provider"], r["record_id"]), r["field"]
        v = r["normalized_value"] or r["value"]
        if f == "skills":
            out[key].setdefault("skills", []).append(v)
        elif f in FIELDS and (f not in out[key] or r["method"] == "source"):
            out[key][f] = v
    return out, dict(methods), dict(status)


def evaluate_run(cfg, dataset, folder=None):
    from src.db import ensure_schema, get_conn
    from src.destination import open_destination
    keys = answer_keys(dataset, folder)
    result = {"dataset": dataset, "answer_keys": {k: str(v.relative_to(ROOT)) if v.is_relative_to(ROOT) else str(v)
                                                  for k, v in keys.items()}}
    if not keys:
        result["skipped"] = "no answer key (truth.csv / _labels) for this dataset - nothing to score against"
        return result
    conn = get_conn(cfg)
    ensure_schema(conn)
    dest = open_destination(cfg)

    if "mapping" in keys:
        exp = json.loads(keys["mapping"].read_text())
        expected = {(p["provider"], m["source_column"]): m["target_field"] for p in exp["providers"] for m in p["mappings"]}
        got = stored_mapping(conn, dataset)
        if got:
            result["mapping"] = mapping_score(expected, got)
            runs = conn.execute("SELECT DISTINCT r.model FROM metadata.crawl_runs r JOIN metadata.column_mappings m "
                                "ON m.run_id = r.run_id WHERE m.dataset=%s", (dataset,)).fetchall()
            conn.commit()
            result["mapping"]["by"] = sorted(r[0] for r in runs if r[0])

    values, methods, status = stored_values(dest, dataset)
    if values:
        result["enrichment"] = {"records": len(values), "values_by_method": methods, "rows_by_status": status}
        if "manifest" in keys:
            facts = {}
            for line in open(keys["manifest"]):
                lab = json.loads(line)
                if lab.get("type") == "rec" and lab.get("facts") and (lab["provider"], lab["record_id"]) in values:
                    facts[(lab["provider"], lab["record_id"])] = lab["facts"]
            s = extraction_score(facts, values)
            s.pop("wrong")
            result["extraction_vs_answer_key"] = s
        gold = [g for g in G.load_extraction() if g["dataset"] == dataset]
        if gold:
            exp = {(g["provider"], g["record_id"]): g["expected"] for g in gold}
            s = extraction_score(exp, values)
            s["checked"] = f"{sum(g.get('checked') for g in gold)}/{len(gold)}"
            result["extraction_gold"] = s

    if "truth" in keys:
        with open(keys["truth"]) as f:
            truth = {(r["provider"], r["record_id"]): r["person_id"] for r in csv.DictReader(f)}
        matches = dest.matches(dataset)
        if matches:
            from src.matching.model import load_model, split_of
            model = load_model(cfg) or {}
            keep = (lambda p: split_of(p) == "holdout") if dataset in model.get("trained_on", []) else None
            got = {(m["provider"], m["record_id"]): m["person_id"] for m in matches}
            result["matching"] = {"pipeline": pair_score(truth, got, keep),
                                  "method": sorted({m["method"] for m in matches}),
                                  "people_scored": "holdout only (matcher trained on it)" if keep else "all"}
            result["matching"]["rules_baseline"] = rules_baseline(cfg, dataset, truth, keep)
    return result


def rules_baseline(cfg, dataset, truth, keep):
    """the rules baseline on the very same normalized records (staging), for comparison"""
    try:
        from src.datastore import open_datastore
        from src.pipeline.resolve import link
        recs = list(open_datastore(cfg).read("normalize", dataset))
        pids, _, _ = link(recs, "rules")
        return pair_score(truth, {(r["provider"], r["record_id"]): p for r, p in zip(recs, pids)}, keep)
    except Exception as e:  # noqa: BLE001 - staging gone: the pipeline's score still stands
        return {"error": f"{type(e).__name__}: {str(e)[:150]}"}


def summary(r):
    """headline numbers: for the eval_runs list and the DAG viewer"""
    s = {}
    if "mapping" in r:
        s["mapping_accuracy"] = r["mapping"]["accuracy"]
    if "extraction_gold" in r:
        s["extraction_gold_f1"] = r["extraction_gold"]["all"]["f1"]
    if "extraction_vs_answer_key" in r:
        s["extraction_answer_key_f1"] = r["extraction_vs_answer_key"]["all"]["f1"]
    if "matching" in r:
        s["matching_f1"] = r["matching"]["pipeline"]["f1"]
        s["matching_precision"] = r["matching"]["pipeline"]["precision"]
        s["matching_recall"] = r["matching"]["pipeline"]["recall"]
        s["rules_baseline_f1"] = r["matching"]["rules_baseline"].get("f1")
    if "skipped" in r:
        s["skipped"] = r["skipped"]
    return s


def save(cfg, kind, dataset, scores, passed=None, note=None):
    from psycopg.types.json import Jsonb

    from src.db import ensure_schema, get_conn
    conn = get_conn(cfg)
    ensure_schema(conn)
    row = conn.execute("INSERT INTO eval_runs (kind, dataset, scores, summary, passed, note) VALUES "
                       "(%s, %s, %s, %s, %s, %s) RETURNING id, at",
                       (kind, dataset, Jsonb(scores), Jsonb(summary(scores) if kind == "run" else scores.get("summary")),
                        passed, note)).fetchone()
    conn.commit()
    return row


def history(cfg, dataset=None, limit=20):
    from src.db import ensure_schema, get_conn
    conn = get_conn(cfg)
    ensure_schema(conn)
    rows = conn.execute("SELECT id, kind, dataset, at, summary, passed FROM eval_runs WHERE (%s::text IS NULL OR "
                        "dataset=%s) ORDER BY at DESC LIMIT %s", (dataset, dataset, limit)).fetchall()
    conn.commit()
    return [dict(zip(["id", "kind", "dataset", "at", "summary", "passed"], r)) for r in rows]


def latest(cfg):
    from src.db import ensure_schema, get_conn
    conn = get_conn(cfg)
    ensure_schema(conn)
    rows = conn.execute("SELECT DISTINCT ON (dataset) id, dataset, at, summary FROM eval_runs WHERE kind='run' "
                        "ORDER BY dataset, at DESC").fetchall()
    conn.commit()
    return [dict(zip(["id", "dataset", "at", "summary"], r)) for r in rows]


def num(v):
    return "-" if v is None else f"{v:.2f}"


def show(r):
    print(f"evaluation of {r['dataset']}")
    if "skipped" in r:
        print(f"   skipped: {r['skipped']}")
        return
    if "mapping" in r:
        m = r["mapping"]
        print(f"   column mapping      {m['right']}/{m['columns']} right ({m['accuracy']:.1%})  by {', '.join(m['by'])}")
        for w in m["wrong"][:8]:
            print(f"      wrong: {w['provider']} {w['column']!r} -> {w['got']} (expected {w['expected']})")
    if "enrichment" in r:
        e = r["enrichment"]
        print(f"   enrichment          {e['records']} records, values by method {e['values_by_method']}, "
              f"rows by status {e['rows_by_status']}")
    for key, label in [("extraction_gold", "extraction (gold)"), ("extraction_vs_answer_key", "extraction (answer key)")]:
        if key in r:
            x = r[key]
            per = "  ".join(f"{f} {num(x[f]['f1'])}" for f in FIELDS)
            extra = f"  checked {x['checked']}" if "checked" in x else ""
            print(f"   {label:<19} f1 {num(x['all']['f1'])} on {x['records']} records{extra}   ({per})")
    if "matching" in r:
        m, b = r["matching"]["pipeline"], r["matching"]["rules_baseline"]
        print(f"   entity resolution   P {num(m['precision'])} R {num(m['recall'])} F1 {num(m['f1'])}  "
              f"(rules baseline F1 {num(b.get('f1'))})  people scored: {r['matching']['people_scored']}")


def main(argv=None):
    ap = argparse.ArgumentParser(description="score a pipeline run against the dataset's answer keys")
    ap.add_argument("dataset", nargs="?", help="dataset name or its input folder")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--no-save", action="store_true", help="don't add a row to eval_runs")
    ap.add_argument("--history", action="store_true")
    ap.add_argument("--list", action="store_true", help="the latest score of every dataset")
    ap.add_argument("--local", action="store_true")
    ap.add_argument("--config")
    a = ap.parse_args(argv)
    use_local(a.local)
    cfg = load_config(a.config)
    if a.list or (a.history and not a.dataset):
        rows = latest(cfg) if a.list else history(cfg)
        for r in rows:
            print(f"{r['at']:%Y-%m-%d %H:%M}  {str(r['dataset']):<34} " +
                  "  ".join(f"{k} {v if isinstance(v, str) else num(v)}" for k, v in (r["summary"] or {}).items()))
        return 0
    if not a.dataset:
        ap.error("give a dataset (or --list)")
    folder = a.dataset if Path(a.dataset).is_dir() else None
    name = Path(a.dataset).name
    if a.history:
        for r in history(cfg, name):
            print(f"{r['at']:%Y-%m-%d %H:%M}  #{r['id']}  " + "  ".join(
                f"{k} {v if isinstance(v, str) else num(v)}" for k, v in (r["summary"] or {}).items()))
        return 0
    result = evaluate_run(cfg, name, folder)
    if not a.no_save and "skipped" not in result:
        rid, at = save(cfg, "run", name, result)
        result["eval_run_id"] = rid
    print(json.dumps(result, indent=2, default=str)) if a.json else show(result)
    return 0
