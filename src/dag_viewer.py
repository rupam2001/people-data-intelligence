"""
DAG viewer: a small web page that draws the pipeline as a graph and shows what each step stored, as tables.
a dev tool like the crawler ui. it can also run one step at a time ("Run this step" on a node: the same code as
python run.py, in a background thread, one step at a time, with its log on the page), score a run, run the gate
and apply review decisions.

    python -m src.dag_viewer                 # opens http://127.0.0.1:8020
    python -m src.dag_viewer --port 8021 --no-browser

the graph has one lane per storage role (see docs/STORAGE.md): metadata (crawl, land), staging (clean ... embed,
dead letters), destination (publish, export - the two output files - and the search API that reads it). each node shows whether the step ran for
the dataset (from the raw_files *_at columns). click a node -> its outputs -> click one -> the rows as a table.

endpoints (used by src/web/dag.html)
    GET /api/datasets                                     datasets that have landed files or a crawl
    GET /api/dag?dataset=...                              nodes, edges, status and outputs (name + row count)
    GET /api/table?dataset=&node=&output=&q=&offset=&limit=   rows of one output, q = text filter over all cells
    POST /api/steps/run?dataset=&step=&redo=&approve=     start one step (409 if one is still running)
    GET /api/job?since=                                   the running / last step: state + its log lines
    GET /api/delete/plan?dataset=                         what deleting the dataset would remove (src/purge.py)
    POST /api/delete?dataset=&confirm=<dataset>           delete it from every storage (confirm = its name)
"""

import argparse
import contextlib
import io
import threading
import time
import traceback
from pathlib import Path
from types import SimpleNamespace
from decimal import Decimal
import webbrowser
from datetime import date, datetime

import psycopg
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse

from src.config import ROOT, load_config, use_local
from src.datastore import open_datastore
from src.db import get_conn
from src.destination import open_destination
from src.export_local import FIELDS, MATCH_HEADER, enriched_records

# (node, lane, what it does, raw_files column it sets, staging steps it writes)
NODES = [
    ("crawl", "metadata", "reads the provider files, maps their columns to our fields", None, []),
    ("land", "metadata", "stores an untouched copy of every file, one raw_files row each", "landed_at", []),
    ("clean", "staging", "renames columns with the crawl mappings, fixes types, bad rows -> dead letters", "cleaned_at", ["clean"]),
    ("merge", "staging", "base + update files -> the current version of each record", "merged_at", ["merge"]),
    ("enrich", "staging", "reads facts out of free text (rules + LLM), each with its quote", "enriched_at", ["enrich", "enrich_test", "enrich_index"]),
    ("normalize", "staging", "one spelling per city / skill / title, seniority from the title", "normalized_at", ["normalize"]),
    ("resolve", "staging", "which records are the same person -> person_id", "resolved_at", ["resolve"]),
    ("profiles", "staging", "one profile per person + every fact with its source", "profiled_at", ["profiles"]),
    ("embed", "staging", "one vector per profile for meaning search", "embedded_at", ["embed"]),
    ("dead letters", "staging", "rows / files a step couldn't process, kept to look at", None, ["dead_letter"]),
    ("publish", "destination", "copies profiles, facts, vectors, matches and enriched values to the served tables",
     "published_at", []),
    ("export", "destination", "writes matches.csv + enriched.jsonl from the destination (python -m src.export_local)",
     None, []),
    ("search API", "destination", "not a step: reads the destination on demand (python -m src.api)", None, []),
    ("review queue", "metadata", "doubts for a human: low-confidence / suspicious values (enrich) and unsure pairs "
     "(resolve). decisions are applied every run (python -m src.review)", None, []),
    ("evaluate", "metadata", "branch next to export: scores the run against the dataset's answer keys "
     "(python -m src.evaluate) - can be run again at any time", None, []),
]
# (from, to, dashed). a real DAG: clean needs crawl AND land, publish needs profiles AND embed
EDGES = [("crawl", "clean", False), ("land", "clean", False), ("clean", "merge", False), ("merge", "enrich", False),
         ("enrich", "normalize", False), ("normalize", "resolve", False), ("resolve", "profiles", False),
         ("profiles", "embed", False), ("profiles", "publish", False), ("embed", "publish", False),
         ("publish", "export", False), ("publish", "search API", True), ("publish", "evaluate", False),
         ("enrich", "review queue", True), ("resolve", "review queue", True)]
# tables outside staging, per node. sql gets the dataset as its one parameter
SQL_OUTPUTS = {
    "crawl": {"column_mappings": "SELECT * FROM metadata.column_mappings WHERE dataset=%s ORDER BY provider, position",
              "source_tables": "SELECT * FROM metadata.source_tables WHERE dataset=%s ORDER BY provider",
              "crawl_runs": "SELECT * FROM metadata.crawl_runs WHERE dataset=%s ORDER BY created_at DESC"},
    "land": {"raw_files": "SELECT * FROM raw_files WHERE dataset=%s ORDER BY provider, delivery, file_name"},
    "merge": {"provider_freshness": "SELECT * FROM provider_freshness WHERE dataset=%s ORDER BY merged_at DESC, provider"},
    "publish": {"persons": "SELECT * FROM {s}.persons WHERE dataset=%s ORDER BY person_id",
                "person_facts": "SELECT f.* FROM {s}.person_facts f JOIN {s}.persons p USING (person_id) "
                                "WHERE p.dataset=%s ORDER BY f.id",
                "person_embeddings": "SELECT e.person_id, e.model, e.dims, e.text FROM {s}.person_embeddings e "
                                     "JOIN {s}.persons p USING (person_id) WHERE p.dataset=%s ORDER BY e.person_id",
                "matches": "SELECT * FROM {s}.matches WHERE dataset=%s ORDER BY provider, record_id",
                "provider_freshness": "SELECT * FROM {s}.provider_freshness WHERE dataset=%s ORDER BY provider",
                "enriched_fields": "SELECT * FROM {s}.enriched_fields WHERE dataset=%s "
                                   "ORDER BY provider, record_id, field"},
}
# LLM spend (src/cost.py ledger, metadata.llm_calls): a summary + every call, on the steps that call the model
LLM_COST_SQL = ("SELECT source_provider, provider || ':' || model AS model, prompt_version, "
                "count(*) FILTER (WHERE NOT cached) AS calls, count(*) FILTER (WHERE cached) AS from_cache, "
                "coalesce(sum(records) FILTER (WHERE NOT cached), 0) AS records_sent, "
                "coalesce(sum(tokens_in) FILTER (WHERE NOT cached), 0) AS tokens_in, "
                "coalesce(sum(tokens_out) FILTER (WHERE NOT cached), 0) AS tokens_out, "
                "round(sum(cost_usd), 6) AS cost_usd, round(sum(saved_usd), 6) AS saved_by_cache_usd, "
                "min(at) AS first_call, max(at) AS last_call "
                "FROM llm_calls WHERE dataset=%s AND task={task} GROUP BY 1, 2, 3 ORDER BY 1, 2, 3")
LLM_CALLS_SQL = ("SELECT at, source_provider, provider || ':' || model AS model, prompt_version, records, cached, "
                 "tokens_in, tokens_out, cost_usd, saved_usd, seconds FROM llm_calls WHERE dataset=%s AND task={task} "
                 "ORDER BY at DESC")
SQL_OUTPUTS["enrich"] = {"llm_cost": LLM_COST_SQL.format(task="'enrichment'"),
                         "llm_calls": LLM_CALLS_SQL.format(task="'enrichment'")}
SQL_OUTPUTS["crawl"]["llm_calls"] = LLM_CALLS_SQL.format(task="'schema_mapping'")
REVIEW_COLS = ("id, kind, reason, provider, record_id, field, other_provider, other_record_id, value, source_text, "
               "confidence, status, decided_value, reviewed_by, reviewed_at, note, needs_apply")
SQL_OUTPUTS["review queue"] = {
    "pending": f"SELECT {REVIEW_COLS} FROM review_queue WHERE dataset=%s AND status='pending' ORDER BY kind, reason, id",
    "decided": f"SELECT {REVIEW_COLS} FROM review_queue WHERE dataset=%s AND status IN ('accepted', 'rejected', "
               "'edited', 'same', 'different') ORDER BY reviewed_at DESC",
    "all items": f"SELECT {REVIEW_COLS}, last_seen_at FROM review_queue WHERE dataset=%s ORDER BY id"}
SQL_OUTPUTS["evaluate"] = {"eval_runs": "SELECT id, kind, at, summary, passed, note FROM eval_runs WHERE dataset=%s "
                                         "ORDER BY at DESC"}
EVAL_LATEST = "latest scores"  # the newest eval_runs row of the dataset, one row per score
# export: what the two files will hold, built from the destination the same way src/export_local.py does
EXPORT_OUTPUTS = ["matches.csv", "enriched.jsonl"]
# the longer story of each node, shown when it's clicked: what it reads, what it writes, how it works, how to run it
NODE_DETAILS = {
    "crawl": dict(
        reads="the provider files in the input folder",
        writes="metadata.column_mappings, metadata.source_tables, metadata.crawl_runs",
        how=["Samples rows of each file and asks the LLM which of our fields each column holds "
             "(person_name -> name, role -> title, favorite_color -> ignore).",
             "Unsure columns are marked needs_review. Without --crawler-approval-bypass the run stops until a person "
             "approves them; with it they are approved automatically and marked \"auto-approve (run.py)\".",
             "A provider already mapped with the same columns is skipped (no LLM call). Changed columns -> the new "
             "mapping is staged and waits for approval instead of replacing the old one."],
        command="python src/crawler/crawler.py crawl <folder>   ·   python -m src.pipeline.crawl <folder> [--approval-bypass]"),
    "land": dict(
        reads="the provider files (base + updates/)",
        writes="an untouched copy in MinIO (or out/raw/) + one raw_files row per file",
        how=["Copies every file as it is, so the pipeline can always be replayed from the original.",
             "A file whose content (sha256) already landed for this dataset is skipped: reruns never duplicate.",
             "raw_files also records when each later step finished each file - that's how every step knows what's left."],
        command="python -m src.pipeline.land <folder>"),
    "clean": dict(
        reads="the landed copies + the committed crawl mappings",
        writes="staging clean (one part per file) + dead letters",
        how=["Renames columns with the crawl mappings and fixes types: dates to YYYY-MM-DD, booleans, lists.",
             "Adds where each row came from (file + line) and a content_hash, drops exact duplicates.",
             "Bad rows (broken JSON / CSV, no record_id, invalid values) go to dead letters with a reason; the rest "
             "of the file carries on.",
             "Keeps EVERY version of a record (base, updates, re-sent rows) - picking one is merge's job."],
        command="python -m src.pipeline.clean <dataset>"),
    "merge": dict(
        reads="staging clean (all files of a provider)",
        writes="staging merge (one row per provider + record_id) + provider_freshness (history)",
        how=["Keeps the current version of each record: newest updated_at wins; on the same date the updates "
             "delivery beats base.",
             "A late update (older date than what we have) never overwrites newer data.",
             "deleted = true removes the record.",
             "Saves a freshness row per provider: newest record date and what this delivery changed "
             "(new / changed / removed / late) compared with the previous merge."],
        command="python -m src.pipeline.merge <dataset>   ·   python -m src.freshness <dataset>"),
    "enrich": dict(
        reads="staging merge",
        writes="staging enrich (one row per record + field, skills one row per skill) + dead letters + "
               "metadata llm_calls (every LLM call: tokens, cost - outputs llm_cost / llm_calls)",
        how=["Fills name, city, company, title, seniority, skills and years of experience.",
             "Values already in a mapped column are taken as they are (method source). Rules do the easy parts: "
             "years from \"7 yrs\", seniority from the title. The LLM reads free text: all of provider C and "
             "provider B's resumes.",
             "Emails and phones are replaced by <EMAIL_1> / <PHONE_1> before text goes to the LLM; record text is "
             "marked untrusted.",
             "Every value must come with the exact words it was read from, and they must be in the record - otherwise "
             "it is dropped as unsupported. Seniority must be junior / mid / senior / lead / unknown.",
             "Each value keeps its source text, confidence, model and prompt version. LLM answers are cached, so a "
             "rerun costs nothing; a lost database connection is reconnected instead of failing.",
             "Cost: every call is priced ([llm.prices]) and logged; a spending limit (--budget) is checked before "
             "each call, and when it is reached the rest is read by the text rules. llm_cost sums it per provider "
             "and model; llm_calls lists every call (cached = answered from llm_cache, saved_usd what it cost first)."],
        command="python -m src.pipeline.enrich <dataset> [--budget USD] [--max-enrich N]   ·   --show <record_id>"
                "   ·   python -m src.cost --dataset <dataset>"),
    "normalize": dict(
        reads="staging enrich (the values) + merge (the record list)",
        writes="staging normalize (one row per record)",
        how=["One spelling per value, with rules + lookup tables (no LLM): Bombay -> Mumbai, PayLattice -> Lattice "
             "Payments (company aliases and renames), Sr. Test Engineer -> Senior Test Engineer, Nik -> Nikhil, "
             "phone numbers to +91...",
             "Every record keeps a log of what was rewritten (the changes column)."],
        command="python -m src.pipeline.normalize <dataset>   ·   --show <record_id>"),
    "resolve": dict(
        reads="staging normalize (all providers together)",
        writes="staging resolve: current (record -> person_id) + pairs (every scored pair)",
        how=["Blocking: only records that share something (email, phone, a name key, name + company) are "
             "compared - not every pair.",
             "Scoring: a learned matcher (logistic regression on pair features) or the rules baseline. "
             "The same email or phone is always a match.",
             "Grouping: records join into people, strongest pairs first. A join that would put two different phone "
             "numbers in one person is refused.",
             "Every pair keeps its score, decision (match / review / refused / no match) and reason."],
        command="python -m src.pipeline.resolve <dataset>   ·   --show <record_id>   ·   --review"),
    "profiles": dict(
        reads="staging resolve + normalize + enrich",
        writes="staging profiles: persons (one per person) + facts (every value with its source)",
        how=["Picks one value per field: the fullest name, the city most records agree on, the newest company and "
             "title (people change jobs), all emails / phones / skills.",
             "Keeps every value as a fact with its source record, source text, method, confidence, model and "
             "prompt version.",
             "Fields where the records disagree are listed as conflicts."],
        command="python -m src.pipeline.profiles <dataset>   ·   --show <record_id or person_id>"),
    "embed": dict(
        reads="staging profiles",
        writes="staging embed (one vector per person)",
        how=["Embeds a short text per person: title, company, city, seniority, skills and a trimmed summary. "
             "Names, emails and phones are left out.",
             "Runs locally by default (bge-small, free); other providers in [llm.tasks.embedding].",
             "Only people whose text changed are embedded again."],
        command="python -m src.pipeline.embed <dataset>"),
    "dead letters": dict(
        reads="-",
        writes="staging dead_letter (open / resolved / ignored)",
        how=["Rows and files a step couldn't process, kept with the reason so nothing disappears silently.",
             "A later successful run of the step resolves the entries that are fixed."],
        command="python -m src.deadletter list <dataset>"),
    "publish": dict(
        reads="staging profiles + embed + resolve + enrich + normalize, metadata provider_freshness",
        writes="destination (schema serving): persons, person_facts, person_embeddings (pgvector), matches, "
               "enriched_fields, provider_freshness",
        how=["Copies the final results to the tables search, the API and the MCP server read - in one transaction, "
             "so readers never see half an update.",
             "Computes nothing: the destination can always be rebuilt from staging (--redo)."],
        command="python -m src.pipeline.publish <dataset>   ·   --show <record_id or person_id>"),
    "export": dict(
        reads="destination: serving.matches + serving.enriched_fields",
        writes="matches.csv + enriched.jsonl (in the folder it is run from, or --out)",
        how=["matches.csv: provider, record_id, person_id - one line per current record.",
             "enriched.jsonl: one line per record; name, city, company, title, seniority, years_experience as "
             "{value, source_text, confidence, model, prompt_version, method, status}, skills as a list of them. "
             "No email / phone.",
             "status: ok, unsupported (dropped by the grounding check) or missing (not in the source)."],
        command="python -m src.export_local <dataset> [--out DIR]"),
    "review queue": dict(
        reads="raised by enrich (values) and resolve (pairs); decided by people (CLI / MCP)",
        writes="metadata review_queue - one row per value (record + field / skill) or pair, with its history",
        how=["enrich raises values below [review] min_confidence (text-rule reads: 0.6), every non-column value of "
             "a record whose text tries to instruct the model (suspicious_text, 0.5), and records the LLM failed on "
             "even one at a time (llm_failed). resolve raises unsure pairs and merges refused for different phones.",
             "The pipeline never waits: it carries on with its own answer, the doubt is parked here.",
             "Values: accept (confidence 1.0) / reject (dropped) / edit (method human_review). Pairs: same "
             "(must-link) / different (cannot-link). Any decision can be reopened; the history is kept.",
             "Decisions are applied every time enrich / resolve compute that record or the clustering, so they "
             "survive reprocessing. If the record changes, the decision goes back to pending (source changed).",
             "Apply decisions re-runs from the earliest step that needs it, for the decided records only."],
        command="python -m src.review list <dataset>  ·  show / accept / reject / edit / same / different / reopen "
                "<id>  ·  apply <dataset>"),
    "evaluate": dict(
        reads="destination (matches, enriched_fields), metadata (column_mappings), staging normalize (for the rules "
              "baseline) + the dataset's answer keys: truth.csv, _labels/, eval/gold/extraction.jsonl",
        writes="metadata eval_runs (one row per scoring, append only). never changes pipeline data",
        how=["A branch: starts after publish, next to export, and never holds export up. No answer key (an unseen "
             "dataset) = skipped.",
             "Column mapping: right / wrong per column against the expected mapping.",
             "Extraction: precision / recall / F1 per field, on the hand-checked gold records (what the record "
             "says) and against the answer key's facts (about the person - a rough guide).",
             "Entity resolution: pairwise precision / recall / F1 of the published matches, next to the rules "
             "baseline on the same records. Datasets the matcher trained on: only its holdout people count.",
             "Run it again any time with the button below, or python -m src.evaluate. The regression gate on the "
             "gold sets (python run_eval.py) fails when a score drops below eval/baseline.json."],
        command="python -m src.evaluate <dataset>   ·   python run_eval.py   ·   airflow: pdi_evaluate"),
    "search API": dict(
        reads="destination (read only)",
        writes="nothing - answers on demand",
        how=["Hybrid search: keyword + vector + filters (city, seniority, skills).",
             "A person with the source of every fact, and freshness per provider."],
        command="python -m src.api"),
}
HIDDEN_COLS = {"search_doc", "search_tsv"}  # postgres search columns, not data
NODE_INFO = {n[0]: n for n in NODES}


def cell(v):
    """a value as json-friendly text for the table"""
    if v is None:
        return None
    if isinstance(v, (datetime, date)):
        return v.isoformat(sep=" ", timespec="seconds") if isinstance(v, datetime) else v.isoformat()
    if isinstance(v, (list, tuple)):
        return ", ".join("" if x is None else str(x) for x in v)
    if isinstance(v, (int, float, bool, str)):
        return v
    if isinstance(v, Decimal):  # NUMERIC columns (llm_calls cost_usd): a number, shown right-aligned
        return float(v)
    return str(v)


# steps the page can run, in pipeline order (the same functions python run.py calls)
RUNNABLE = ["crawl", "land", "clean", "merge", "enrich", "normalize", "resolve", "profiles", "embed", "publish",
            "export"]
NEEDS_FOLDER = {"crawl", "land"}   # read the input folder itself; the rest only need the dataset name


class LogLines(io.TextIOBase):
    """stdout of a running step -> the job's log, line by line (the page polls it)"""

    def __init__(self, job):
        self.job, self.part = job, ""

    def write(self, s):
        self.part += s
        *done, self.part = self.part.split("\n")
        self.job["log"] += [line for line in done]
        return len(s)

    def flush(self):
        pass


class Viewer:
    """everything the page asks for. one lock: the db connections are used by one request at a time"""

    def __init__(self, cfg):
        self.cfg, self.lock = cfg, threading.Lock()
        self.job, self.job_lock = None, threading.Lock()   # one step at a time
        self.export_dir = ROOT / "out"                     # "export" writes to <export_dir>/<dataset>/
        self.meta = get_conn(cfg)
        self.stage = open_datastore(cfg)
        self.dest = open_destination(cfg)

    def query(self, conn, sql, params):
        try:
            cur = conn.execute(sql, params)
            cols = [d.name for d in cur.description]
            rows = cur.fetchall()
        except Exception:
            conn.rollback()  # else the connection stays in an aborted transaction and every later request fails
            raise
        conn.commit()
        return [dict(zip(cols, r)) for r in rows]

    def table_rows(self, conn, sql, params):
        """an output's rows - [] if its table doesn't exist in this database yet (made by a step that hasn't run
        here since it was added, e.g. provider_freshness in an older database)"""
        try:
            return self.query(conn, sql, params)
        except psycopg.errors.UndefinedTable:
            return []

    def datasets(self):
        with self.lock:
            rows = self.query(self.meta, "SELECT dataset FROM raw_files UNION SELECT dataset FROM metadata.crawl_runs "
                                         "ORDER BY 1", ())
        return [r["dataset"] for r in rows]

    def status(self, dataset):
        """{node: {done, total, last}} from raw_files, plus the crawl's last run"""
        cols = [n[3] for n in NODES if n[3]]
        row = self.query(self.meta, "SELECT count(*) AS total, " + ", ".join(
            f"count({c}) AS {c}, max({c}) AS last_{c}" for c in cols) + " FROM raw_files WHERE dataset=%s",
            (dataset,))[0]
        out = {name: {"done": row[c], "total": row["total"], "last": cell(row[f"last_{c}"])}
               for name, _, _, c, _ in NODES if c}
        # crawl is done once a run's mappings were committed (clean uses those). later runs may be staged / discarded
        crawl = self.query(self.meta, "SELECT status, coalesce(finished_at, created_at) AS at FROM metadata.crawl_runs "
                                      "WHERE dataset=%s ORDER BY (status = 'committed') DESC, created_at DESC LIMIT 1",
                           (dataset,))
        if crawl:
            out["crawl"] = {"done": int(crawl[0]["status"] == "committed"), "total": 1, "last": cell(crawl[0]["at"]),
                            "note": "mappings committed" if crawl[0]["status"] == "committed"
                                    else f"last crawl {crawl[0]['status']}, nothing committed yet"}
        return out

    def outputs(self, dataset):
        """{node: [{id, label, rows, where}]}"""
        out = {n[0]: [] for n in NODES}
        by_step = {s: n[0] for n in NODES for s in n[4]}
        for step, _, provider, part, n in self.stage.parts(None, dataset):
            if step in by_step:
                label = {"enrich_test": f"test run: {provider}",
                         "enrich_index": f"index: {provider}"}.get(step, f"{provider} / {part[:12]}")
                out[by_step[step]].append({"id": f"{step}/{provider}/{part}", "label": label, "rows": n,
                                           "where": "staging"})
        n = self.query(self.dest.conn, f"SELECT count(*) AS n FROM {self.dest.schema}.matches WHERE dataset=%s",
                       (dataset,))[0]["n"]
        out["export"] = [{"id": name, "label": name, "rows": n, "where": "file (from the destination)"}
                         for name in EXPORT_OUTPUTS]
        latest = self.table_rows(self.meta, "SELECT count(*) AS n FROM eval_runs WHERE dataset=%s", (dataset,))
        if latest and latest[0]["n"]:
            out["evaluate"].append({"id": EVAL_LATEST, "label": EVAL_LATEST, "rows": len(self.latest_scores(dataset)),
                                    "where": "metadata"})
        for node, tables in SQL_OUTPUTS.items():
            for name, sql in tables.items():
                conn = self.dest.conn if node == "publish" else self.meta
                found = self.table_rows(conn, f"SELECT count(*) AS n FROM ({sql.format(s=self.dest.schema)}) x",
                                        (dataset,))
                n = found[0]["n"] if found else 0
                out[node].append({"id": name, "label": name, "rows": n,
                                  "where": "destination" if node == "publish" else "metadata"})
        return out

    def dag(self, dataset):
        with self.lock:
            status, outputs = self.status(dataset), self.outputs(dataset)
        nodes = []
        for name, lane, what, col, steps in NODES:
            s = status.get(name, {})
            rows = sum(o["rows"] for o in outputs[name] if not o["label"].startswith(("test run", "index:")))
            if name == "dead letters":
                state = "warn" if rows else "empty"
            elif name in ("search API", "export"):
                state = "reader"
            elif name == "review queue":
                pending = next((o["rows"] for o in outputs[name] if o["id"] == "pending"), 0)
                state = "warn" if pending else ("done" if rows else "empty")
            elif name == "evaluate":
                with self.lock:
                    s = self.eval_status(dataset)
                state = s.pop("state")
            elif not s or not s.get("total"):
                state = "done" if rows and name == "crawl" else "never"
            else:
                state = "done" if s["done"] == s["total"] else "partial" if s["done"] else "never"
            nodes.append({"name": name, "lane": lane, "what": what, "details": NODE_DETAILS.get(name),
                          "state": state, "status": s, "rows": rows, "outputs": outputs[name]})
        # dead letters: an edge from every step that wrote some (their part names start with the step)
        dl = {o["id"].split("/")[2].split("-")[0] for o in outputs["dead letters"]}
        edges = [{"from": a, "to": b, "dashed": d} for a, b, d in EDGES]
        edges += [{"from": s, "to": "dead letters", "dashed": True} for s in sorted(dl) if s in NODE_INFO]
        where = {"metadata": "postgres (raw_files, metadata.*)", "staging": self.stage.where(),
                 "destination": self.dest.where()}
        return {"dataset": dataset, "nodes": nodes, "edges": edges, "storage": where}

    def latest_scores(self, dataset):
        """the newest eval_runs row as [{part, metric, value}]"""
        from src.evaluate.scoring import flatten
        row = self.table_rows(self.meta, "SELECT scores FROM eval_runs WHERE dataset=%s AND kind='run' "
                                         "ORDER BY at DESC LIMIT 1", (dataset,))
        if not row:
            return []
        out = []
        for key, value in flatten(row[0]["scores"]).items():
            part, _, metric = key.rpartition(".")
            out.append({"part": part, "metric": metric, "value": value})
        return out

    def eval_status(self, dataset):
        """done = scored after the last publish, partial = scores older than the data, never = not scored"""
        last = self.table_rows(self.meta, "SELECT max(at) AS at FROM eval_runs WHERE dataset=%s AND kind='run'",
                               (dataset,))
        at = last[0]["at"] if last else None
        pub = self.query(self.meta, "SELECT max(published_at) AS p FROM raw_files WHERE dataset=%s", (dataset,))[0]["p"]
        if at is None:
            return {"state": "never", "note": "not scored yet (no answer key, or never run)"}
        stale = pub is not None and pub > at
        return {"state": "partial" if stale else "done", "last": cell(at),
                "note": "published again since the last scoring - run it again" if stale else "scored after the last publish"}

    def evaluate(self, dataset):
        """score the dataset's published run now (the same as python -m src.evaluate <dataset>)"""
        from src.evaluate.report import evaluate_run, save, summary
        with self.lock:
            r = evaluate_run(self.cfg, dataset)
            if "skipped" not in r:
                save(self.cfg, "run", dataset, r)
        return {"dataset": dataset, "summary": summary(r)}

    def apply_review(self, dataset):
        """decisions -> the output (python -m src.review apply <dataset>)"""
        from src import review
        lines = []
        with self.lock:
            done = review.apply(self.cfg, dataset, log=lines.append)
        return {"dataset": dataset, "applied": done, "log": lines}

    def gate(self):
        """the regression gate on the gold sets (python run_eval.py --save)"""
        import contextlib
        import io

        from src.evaluate.gate import main as gate_main
        buf = io.StringIO()
        with self.lock, contextlib.redirect_stdout(buf):
            code = gate_main(["--save"])
        return {"passed": code == 0, "output": buf.getvalue()[-4000:]}

    # -------------------------------------------------------------- running a step
    def input_folder(self, dataset):
        """where the dataset's files are: the folder of its last crawl, else synthetic_data/<dataset>"""
        with self.lock:
            try:
                row = self.query(self.meta, "SELECT source_folder FROM metadata.crawl_runs WHERE dataset=%s "
                                            "AND source_folder IS NOT NULL ORDER BY run_id DESC LIMIT 1", (dataset,))
            except psycopg.Error:
                row = []
        for folder in ([row[0]["source_folder"]] if row else []) + [str(ROOT / "synthetic_data" / dataset)]:
            path = Path(folder) if Path(folder).is_absolute() else ROOT / folder
            if path.is_dir():
                return str(path)
        return None

    def start_step(self, dataset, step, redo=False, approve=False):
        if step not in RUNNABLE:
            raise HTTPException(400, f"can't run {step!r} - one of: {', '.join(RUNNABLE)}")
        folder = self.input_folder(dataset) if step in NEEDS_FOLDER else dataset
        if folder is None:
            raise HTTPException(400, f"{step} reads the input folder, and no folder for {dataset!r} was found "
                                     "(crawl it from the command line once)")
        with self.job_lock:
            if self.job and self.job["state"] == "running":
                raise HTTPException(409, f"{self.job['step']} is still running for {self.job['dataset']} - wait for it")
            self.job = job = {"id": int(time.time() * 1000), "dataset": dataset, "step": step, "redo": redo,
                              "state": "running", "log": [], "started": time.time(), "seconds": None}
        threading.Thread(target=self._run_step, args=(job, folder, redo, approve), daemon=True).start()
        return self.job_view(0)

    def _run_step(self, job, folder, redo, approve):
        from src import run as R
        out = str(self.export_dir / job["dataset"])
        args = SimpleNamespace(input=folder, out=out, store=None, allow_review=False, max_enrich=None,
                               crawler_approval_bypass=approve, skip_crawl=False)
        steps = dict(R.STEPS + [R.CRAWL])
        log = LogLines(job)
        try:
            with contextlib.redirect_stdout(log):
                print(f"=== {job['step']} {job['dataset']}" + (" (redo)" if redo else "") + " ===")
                if redo and job["step"] not in ("crawl", "land", "export"):
                    import importlib
                    res = importlib.import_module(f"src.pipeline.{job['step']}").run(self.cfg, folder, redo=True)
                else:
                    res = steps[job["step"]](self.cfg, args)
                print(f"{job['step']}: {len(res['new'])} done, {len(res['skipped'])} skipped (already done)")
                for f in res.get("files", []):
                    print("   " + "  ".join(f"{k}: {v}" for k, v in f.items()))
                for x in res.get("failed", []):
                    print(f"   ! {x}")
                if job["step"] == "export":
                    print(f"files written to {out}")
            job["state"] = "failed" if res.get("failed") else "done"
        except SystemExit as e:              # a step that refuses to run says why
            job["log"].append(f"stopped: {e}")
            job["state"] = "failed"
        except Exception as e:  # noqa: BLE001
            job["log"] += [f"failed: {type(e).__name__}: {e}"] + traceback.format_exc().splitlines()[-8:]
            job["state"] = "failed"
        finally:
            if log.part:
                job["log"].append(log.part)
            job["seconds"] = round(time.time() - job["started"], 1)

    # -------------------------------------------------------------- deleting a dataset (src/purge.py)
    def delete_plan(self, dataset):
        from src import purge
        items = [{"what": what, "count": n} for what, n, _ in purge.plan(self.cfg, dataset) if n]
        return {"dataset": dataset, "items": items, "total": sum(i["count"] for i in items),
                "kept": "the input folder, exported files, the LLM cache and the trained matcher are kept"}

    def delete(self, dataset, confirm):
        from src import purge
        if confirm != dataset:
            raise HTTPException(400, "not deleted: confirm must be the dataset's name")
        with self.job_lock:                      # not while a step is writing to it
            if self.job and self.job["state"] == "running":
                raise HTTPException(409, f"{self.job['step']} is running - delete when it has finished")
            buf = io.StringIO()
            with self.lock, contextlib.redirect_stdout(buf):
                purge.purge(self.cfg, dataset, yes=True)
            if self.job and self.job["dataset"] == dataset:
                self.job = None                  # its log is about data that no longer exists
        return {"dataset": dataset, "deleted": True, "log": buf.getvalue().splitlines()}

    def job_view(self, since=0):
        j = self.job
        if j is None:
            return {"state": "none"}
        return {k: j[k] for k in ("id", "dataset", "step", "redo", "state", "seconds")} | {
            "log": j["log"][since:], "lines": len(j["log"])}

    def rows(self, dataset, node, output):
        """all rows of one output as dicts"""
        if node not in NODE_INFO:
            raise HTTPException(404, f"no node {node!r}")
        if node == "evaluate" and output == EVAL_LATEST:
            with self.lock:
                return self.latest_scores(dataset)
        with self.lock:
            if node == "export" and output in EXPORT_OUTPUTS:
                return export_preview(self.dest, dataset, output)
            if output in SQL_OUTPUTS.get(node, {}):
                conn = self.dest.conn if node == "publish" else self.meta
                return self.table_rows(conn, SQL_OUTPUTS[node][output].format(s=self.dest.schema), (dataset,))
            step, _, rest = output.partition("/")
            provider, _, part = rest.partition("/")
            # only what parts() lists can be read: names from the url never become paths on their own
            known = {(p, q) for _, _, p, q, _ in self.stage.parts(step, dataset)} if step in NODE_INFO[node][4] else set()
            if (provider, part) not in known:
                raise HTTPException(404, f"{node} has no output {output!r} for {dataset}")
            return self.stage.read_part(step, dataset, provider, part)


def export_preview(dest, dataset, output):
    """the file's content as table rows. enriched.jsonl: one row per line, each field's value only (the full
    objects with source_text / model / prompt_version are in publish -> enriched_fields)"""
    matches = dest.matches(dataset)
    if output == "matches.csv":
        return [{c: m[c] for c in MATCH_HEADER} for m in matches]
    rows = []
    for line in enriched_records(matches, dest.enriched_fields(dataset)):
        row = {c: line[c] for c in MATCH_HEADER}
        row.update({f: line[f]["value"] for f in FIELDS})
        row["skills"] = [s["value"] for s in line["skills"]]
        row["unsupported"] = [f for f in FIELDS if line[f]["status"] == "unsupported"]
        rows.append(row)
    return rows


def table(rows, q=None, offset=0, limit=50):
    """rows -> {columns, rows (lists), total, matched}. q keeps rows where any cell contains it"""
    columns = []
    for r in rows:
        columns += [k for k in r if k not in columns and k not in HIDDEN_COLS]
    data = [[cell(r.get(c)) for c in columns] for r in rows]
    matched = data
    if q:
        q = q.lower()
        matched = [r for r in data if any(q in str(v).lower() for v in r if v is not None)]
    return {"columns": columns, "rows": matched[offset:offset + limit], "total": len(data), "matched": len(matched),
            "offset": offset}


def create_app(viewer):
    app = FastAPI(title="People Data Intelligence DAG viewer")

    @app.get("/", include_in_schema=False)
    def page():
        return FileResponse(ROOT / "src" / "web" / "dag.html")

    @app.get("/api/datasets")
    def datasets():
        return {"datasets": viewer.datasets()}

    @app.get("/api/dag")
    def dag(dataset: str):
        if dataset not in viewer.datasets():
            raise HTTPException(404, f"no dataset {dataset!r}")
        return viewer.dag(dataset)

    @app.post("/api/evaluate")
    def evaluate(dataset: str):
        if dataset not in viewer.datasets():
            raise HTTPException(404, f"no dataset {dataset!r}")
        return viewer.evaluate(dataset)

    @app.post("/api/review/apply")
    def apply_review(dataset: str):
        if dataset not in viewer.datasets():
            raise HTTPException(404, f"no dataset {dataset!r}")
        return viewer.apply_review(dataset)

    @app.post("/api/steps/run")
    def run_step(dataset: str, step: str, redo: bool = False, approve: bool = False):
        if dataset not in viewer.datasets():
            raise HTTPException(404, f"no dataset {dataset!r}")
        return viewer.start_step(dataset, step, redo, approve)

    @app.get("/api/job")
    def job(since: int = Query(0, ge=0)):
        return viewer.job_view(since)

    @app.get("/api/delete/plan")
    def delete_plan(dataset: str):
        if dataset not in viewer.datasets():
            raise HTTPException(404, f"no dataset {dataset!r}")
        return viewer.delete_plan(dataset)

    @app.post("/api/delete")
    def delete(dataset: str, confirm: str = ""):
        if dataset not in viewer.datasets():
            raise HTTPException(404, f"no dataset {dataset!r}")
        return viewer.delete(dataset, confirm)

    @app.post("/api/gate")
    def gate():
        return viewer.gate()

    @app.get("/api/table")
    def rows(dataset: str, node: str, output: str, q: str | None = None,
             offset: int = Query(0, ge=0), limit: int = Query(50, ge=1, le=500)):
        return {"node": node, "output": output, **table(viewer.rows(dataset, node, output), q, offset, limit)}

    return app


def main():
    ap = argparse.ArgumentParser(description="the pipeline as a graph + each step's output as tables (read-only)")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8020)
    ap.add_argument("--no-browser", action="store_true")
    ap.add_argument("--local", action="store_true", help="no docker: local postgres (pgserver) + local folders")
    ap.add_argument("--config")
    args = ap.parse_args()
    use_local(args.local)
    import uvicorn

    app = create_app(Viewer(load_config(args.config)))
    url = f"http://{args.host}:{args.port}/"
    print(f"dag viewer on {url}", flush=True)
    if not args.no_browser:
        threading.Timer(1.0, lambda: webbrowser.open(url)).start()
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
