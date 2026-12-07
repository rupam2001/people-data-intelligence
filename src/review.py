"""
the HUMAN REVIEW QUEUE: doubts the pipeline raises, decisions a person makes, and those decisions kept across every
rerun. table review_queue in the metadata database (never rebuilt, unlike staging and the destination).

who raises items (the pipeline never waits for them - it carries on with its own best answer):
    enrich    kind "value": a value below [review] min_confidence (text-rule reads are 0.6), every non-column value
              of a record whose text tries to instruct the model (suspicious_text, 0.5), and records the LLM failed
              on even one at a time (llm_failed - read by the text rules instead)
    resolve   kind "match": pairs the matcher wasn't sure about (unsure, score in its review band) and merges refused
              because the two records have different phone numbers (refused)

what a reviewer can do
    value:   accept (keep it, confidence 1.0), reject (drop it), edit --value [--quote] (method human_review)
    match:   same (always one person: must-link), different (never one person: cannot-link)
    any:     reopen (undo a decision; kept in the item's history), note
    bulk:    accept / reject / same / different with filters instead of an id (asks first)

how a decision survives reprocessing: enrich and resolve apply decisions every time they compute a record / the
clustering. a decision is tied to the input it was made on (input_hash): when the record changes, the old decision
is not applied blindly - the item goes back to pending ("source changed"), its old decision kept in history.

a decision only changes the output when that step runs again: `apply` re-runs from the earliest step with new
decisions, for just the decided records (enrich is record-level; resolve is per dataset, seconds, no LLM).

    python -m src.review list [dataset] [--kind match] [--reason suspicious_text] [--status pending]
    python -m src.review show 17
    python -m src.review accept 17 --by asha            (or PDI_REVIEWER=asha)
    python -m src.review edit 18 --value "Senior Platform Engineer" --quote "Sr. Engg - platform" --by asha
    python -m src.review different 31 --by asha --note "different phone, different city" --now
    python -m src.review accept --all --dataset dataset_07_mixed_content --reason low_confidence --field skills --by asha
    python -m src.review apply dataset_07_mixed_content [--out out/]
    python -m src.review stats
"""

import argparse
import hashlib
import json
import os
import sys

from psycopg.types.json import Jsonb

KINDS = ("value", "match")
VALUE_ACTIONS = {"accept": "accepted", "reject": "rejected", "edit": "edited"}
MATCH_ACTIONS = {"same": "same", "different": "different"}
DECIDED = set(VALUE_ACTIONS.values()) | set(MATCH_ACTIONS.values())
REVIEWER_ENV = "PDI_REVIEWER"
COLS = ["id", "dataset", "kind", "reason", "provider", "record_id", "item_key", "field", "other_provider",
        "other_record_id", "value", "source_text", "confidence", "input_hash", "status", "decided_value",
        "decided_quote", "reviewed_by", "reviewed_at", "note", "needs_apply", "created_at", "last_seen_at", "history"]


def settings(cfg):
    s = (cfg or {}).get("review", {})
    return {"min_confidence": float(s.get("min_confidence", 0.7)), "matches": bool(s.get("matches", True))}


def item_key(field, value=None):
    """one item per record + field; skills: one per skill"""
    return f"skills:{str(value).strip().lower()}" if field == "skills" else field


def match_hash(a, b):
    """what the matcher reads of both records - a change there makes a match decision stale"""
    keep = ("name_key", "email", "phone", "company", "location", "title", "skills")
    text = json.dumps([[r.get(f) for f in keep] for r in (a, b)], sort_keys=True, default=str)
    return hashlib.sha1(text.encode()).hexdigest()


def pair_key(pa, ra, pb, rb):
    """the same pair whatever the order it came in"""
    return tuple(sorted([(pa, ra), (pb, rb)]))


def _now_entry(event, by=None, **kw):
    from datetime import datetime, timezone
    return {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "event": event, "by": by, **kw}


def _rows(conn, sql, params=()):
    cur = conn.execute(sql, params)
    rows = [dict(zip(COLS, r)) for r in cur.fetchall()]
    conn.commit()
    return rows


SELECT = f"SELECT {', '.join(COLS)} FROM review_queue"


# ------------------------------------------------------------------ raising (enrich / resolve)

def raise_items(conn, dataset, kind, items, scope=None):
    """items = [{provider, record_id, item_key, field, other_provider, other_record_id, value, source_text,
    confidence, reason, input_hash}] raised by a step that looked at `scope` ({(provider, record_id)}; None = the
    whole dataset). new -> pending. seen before -> updated; a decided item whose input changed -> back to pending
    ("source changed", the decision kept in history). pending items in scope that weren't raised again -> gone.
    -> {"new", "pending", "stale", "gone"} counts"""
    have = {(r["provider"], r["record_id"], r["item_key"], r["other_provider"], r["other_record_id"]): r
            for r in _rows(conn, SELECT + " WHERE dataset=%s AND kind=%s", (dataset, kind))}
    count = {"new": 0, "pending": 0, "stale": 0, "gone": 0}
    raised = set()
    for it in items:
        key = (it["provider"], it["record_id"], it["item_key"], it.get("other_provider", ""), it.get("other_record_id", ""))
        raised.add(key)
        old = have.get(key)
        vals = (it.get("value"), it.get("source_text"), it.get("confidence"), it["reason"], it.get("input_hash"))
        if old is None:
            conn.execute("INSERT INTO review_queue (dataset, kind, reason, provider, record_id, item_key, field, "
                         "other_provider, other_record_id, value, source_text, confidence, input_hash, history) "
                         "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                         (dataset, kind, it["reason"], *key[:3], it.get("field", ""), *key[3:], *vals[:3],
                          it.get("input_hash"), Jsonb([_now_entry("raised", reason=it["reason"])])))
            count["new"] += 1
        elif old["status"] in DECIDED and old["input_hash"] != it.get("input_hash"):
            hist = old["history"] + [_now_entry("source changed", decision=old["status"], by_was=old["reviewed_by"],
                                                decided_value=old["decided_value"])]
            conn.execute("UPDATE review_queue SET status='pending', decided_value=NULL, decided_quote=NULL, "
                         "reviewed_by=NULL, reviewed_at=NULL, note='source changed since the decision', value=%s, "
                         "source_text=%s, confidence=%s, reason=%s, input_hash=%s, last_seen_at=now(), history=%s, "
                         "needs_apply=false WHERE id=%s", (*vals, Jsonb(hist), old["id"]))
            count["stale"] += 1
        elif old["status"] in DECIDED:
            conn.execute("UPDATE review_queue SET last_seen_at=now() WHERE id=%s", (old["id"],))
        else:  # pending or gone: refresh what it is about
            conn.execute("UPDATE review_queue SET status='pending', value=%s, source_text=%s, confidence=%s, "
                         "reason=%s, input_hash=%s, last_seen_at=now() WHERE id=%s", (*vals, old["id"]))
            count["pending"] += 1
    for key, old in have.items():
        in_scope = scope is None or (key[0], key[1]) in scope
        if in_scope and key not in raised and old["status"] == "pending":
            conn.execute("UPDATE review_queue SET status='gone', last_seen_at=now() WHERE id=%s", (old["id"],))
            count["gone"] += 1
    conn.commit()
    return count


def value_items(rows, records, cfg, suspicious=(), llm_failed=()):
    """enrich's new value rows (before decisions) -> review items"""
    s = settings(cfg)
    by_id = {r["record_id"]: r for r in records}
    out = []
    for r in rows:
        if r["status"] != "ok" or r["method"] == "source" or r["value"] is None or r["confidence"] >= s["min_confidence"]:
            continue
        rid = r["record_id"]
        reason = ("llm_failed" if rid in llm_failed else "suspicious_text" if rid in suspicious else "low_confidence")
        out.append(dict(provider=r["provider"], record_id=rid, item_key=item_key(r["field"], r["value"]),
                        field=r["field"], value=r["value"], source_text=r["source_text"], confidence=r["confidence"],
                        reason=reason, input_hash=by_id.get(rid, {}).get("content_hash")))
    return out


def match_items(pair_rows, records):
    """resolve's scored pairs -> review items for the ones the model wasn't sure about"""
    rec = {(r["provider"], r["record_id"]): r for r in records}
    out = []
    for p in pair_rows:
        if p.get("model_decision", p["decision"]) not in ("review", "refused"):
            continue
        (pa, ra), (pb, rb) = pair_key(p["provider_a"], p["record_a"], p["provider_b"], p["record_b"])
        out.append(dict(provider=pa, record_id=ra, item_key="match", field="", other_provider=pb, other_record_id=rb,
                        value=f"{p['score']:.2f}", source_text=p.get("reason"), confidence=p["score"],
                        reason="unsure" if p.get("model_decision", p["decision"]) == "review" else "refused",
                        input_hash=match_hash(rec[(pa, ra)], rec[(pb, rb)])))
    return out


# ------------------------------------------------------------------ applying (enrich / resolve)

def value_decisions(conn, dataset, provider):
    """{(record_id, item_key): decided item}"""
    rows = _rows(conn, SELECT + " WHERE dataset=%s AND kind='value' AND provider=%s AND status = ANY(%s)",
                 (dataset, provider, list(VALUE_ACTIONS.values())))
    return {(r["record_id"], r["item_key"]): r for r in rows}


def forced_records(conn, dataset):
    """{provider: {record_id}} with a decision (or a reopen) not applied yet"""
    out = {}
    for r in _rows(conn, SELECT + " WHERE dataset=%s AND kind='value' AND needs_apply", (dataset,)):
        out.setdefault(r["provider"], set()).add(r["record_id"])
    return out


def match_decisions(conn, dataset, records):
    """-> (must-link pairs, cannot-link pairs) of decided match items whose records didn't change since"""
    rec = {(r["provider"], r["record_id"]): r for r in records}
    must, cannot = [], []
    for r in _rows(conn, SELECT + " WHERE dataset=%s AND kind='match' AND status IN ('same', 'different')", (dataset,)):
        a, b = (r["provider"], r["record_id"]), (r["other_provider"], r["other_record_id"])
        if a not in rec or b not in rec or match_hash(rec[a], rec[b]) != r["input_hash"]:
            continue  # a record is gone or changed: resolve's raise_items puts it back to pending
        (must if r["status"] == "same" else cannot).append((a, b))
    return must, cannot


def needs_match_apply(conn, dataset):
    row = conn.execute("SELECT count(*) FROM review_queue WHERE dataset=%s AND kind='match' AND needs_apply",
                       (dataset,)).fetchone()
    conn.commit()
    return row[0] > 0


def mark_applied(conn, dataset, kind, provider=None, record_ids=None):
    sql = "UPDATE review_queue SET needs_apply=false WHERE dataset=%s AND kind=%s AND needs_apply"
    params = [dataset, kind]
    if provider is not None:
        sql += " AND provider=%s AND record_id = ANY(%s)"
        params += [provider, list(record_ids or [])]
    conn.execute(sql, params)
    conn.commit()


def apply_value_decisions(rows, decisions, records):
    """enrich's new rows of some records + decisions -> rows with the decisions in (only decisions made on the
    record as it is now: input_hash = content_hash)"""
    from src.enrich.rules import seniority_from_title
    by_id = {r["record_id"]: r for r in records}
    out = [dict(r) for r in rows]
    for (rid, key), d in decisions.items():
        rec = by_id.get(rid)
        if rec is None or d["input_hash"] != rec.get("content_hash"):
            continue
        hits = [r for r in out if r["record_id"] == rid and item_key(r["field"], r["value"]) == key]
        stamp = {"reviewed_by": d["reviewed_by"], "review_id": d["id"]}
        if d["status"] == "accepted":
            for r in hits:
                r.update(confidence=1.0, **stamp)
        elif d["status"] == "rejected":
            for r in hits:
                r.update(status="rejected_by_reviewer", problem=f"rejected by {d['reviewed_by']}"
                         + (f": {d['note']}" if d.get("note") else ""), **stamp)
            if d["field"] == "title":  # its seniority was worked out from that title
                for r in out:
                    if r["record_id"] == rid and r["field"] == "seniority" and r["method"] == "rules" and \
                            any(r["source_text"] == h["source_text"] for h in hits):
                        r.update(status="rejected_by_reviewer", problem="its title was rejected", **stamp)
        elif d["status"] == "edited":
            new = dict(value=d["decided_value"], source_text=d["decided_quote"] or f"reviewer: {d['reviewed_by']}",
                       method="human_review", confidence=1.0, model=None, prompt_version=f"review:{d['id']}",
                       status="ok", problem=None, **stamp)
            if hits:
                for r in hits:
                    r.update(new)
            else:
                base = next((r for r in out if r["record_id"] == rid), None) or {}
                out.append(dict(dataset=base.get("dataset", rec.get("dataset")), provider=rec.get("provider"),
                                record_id=rid, field=d["field"], raw_file_id=rec["raw_file_id"], row_no=rec["row_no"],
                                rejected_value=None, input_hash=rec.get("content_hash"),
                                enriched_with=base.get("enriched_with", "rules"), **new))
            if d["field"] == "title":
                out = [r for r in out if not (r["record_id"] == rid and r["field"] == "seniority")]
                out.append(dict(next(r for r in out if r["record_id"] == rid and r["field"] == "title"),
                                field="seniority", value=seniority_from_title(d["decided_value"]), method="rules",
                                prompt_version=None))
    return out


# ------------------------------------------------------------------ deciding (people)

def get(conn, item_id):
    rows = _rows(conn, SELECT + " WHERE id=%s", (item_id,))
    if not rows:
        raise SystemExit(f"no review item {item_id}")
    return rows[0]


def check_edit(item, value, quote, record):
    """None if the edit is fine, else why not (same rules as every value)"""
    from src.enrich.validate import SENIORITY, grounding_text, norm
    f = item["field"]
    if value is None or not str(value).strip():
        return "give the right value with --value (or use reject)"
    if f == "seniority" and value not in SENIORITY:
        return f"seniority must be one of {SENIORITY}"
    if f == "years_experience" and not (str(value).isdigit() and 0 <= int(value) <= 60):
        return "years_experience must be a whole number 0..60"
    if quote and record is not None and norm(quote) not in grounding_text(record):
        return "the --quote isn't in the record (it must be words the record really says)"
    return None


def decide(conn, item_id, action, by, value=None, quote=None, note=None, record=None):
    """one decision. -> the updated item"""
    if not by:
        raise SystemExit(f"who decides? --by <name> (or set {REVIEWER_ENV})")
    item = get(conn, item_id)
    actions = VALUE_ACTIONS if item["kind"] == "value" else MATCH_ACTIONS
    if action not in actions:
        raise SystemExit(f"a {item['kind']} item can be: {', '.join(actions)} (or reopen / note)")
    if item["status"] != "pending":
        raise SystemExit(f"item {item_id} is {item['status']}" + (" - reopen it first" if item["status"] in DECIDED
                                                                  else " - nothing to decide"))
    if action == "edit":
        why = check_edit(item, value, quote, record)
        if why:
            raise SystemExit(f"edit refused: {why}")
    status = actions[action]
    hist = item["history"] + [_now_entry(status, by, value=value if action == "edit" else None, note=note)]
    conn.execute("UPDATE review_queue SET status=%s, decided_value=%s, decided_quote=%s, reviewed_by=%s, "
                 "reviewed_at=now(), note=%s, needs_apply=true, history=%s WHERE id=%s",
                 (status, value if action == "edit" else None, quote if action == "edit" else None, by, note,
                  Jsonb(hist), item_id))
    conn.commit()
    return get(conn, item_id)


def reopen(conn, item_id, by, note=None):
    if not by:
        raise SystemExit(f"who reopens? --by <name> (or set {REVIEWER_ENV})")
    item = get(conn, item_id)
    if item["status"] not in DECIDED:
        raise SystemExit(f"item {item_id} is {item['status']} - only a decision can be reopened")
    hist = item["history"] + [_now_entry("reopened", by, decision=item["status"], decided_value=item["decided_value"],
                                         note=note)]
    conn.execute("UPDATE review_queue SET status='pending', decided_value=NULL, decided_quote=NULL, reviewed_by=NULL, "
                 "reviewed_at=NULL, note=%s, needs_apply=true, history=%s WHERE id=%s", (note, Jsonb(hist), item_id))
    conn.commit()
    return get(conn, item_id)


def add_note(conn, item_id, by, note):
    item = get(conn, item_id)
    conn.execute("UPDATE review_queue SET note=%s, history=%s WHERE id=%s",
                 (note, Jsonb(item["history"] + [_now_entry("note", by, note=note)]), item_id))
    conn.commit()
    return get(conn, item_id)


def find(conn, dataset=None, kind=None, reason=None, status="pending", provider=None, field=None, limit=None):
    sql, params = SELECT + " WHERE true", []
    for col, v in (("dataset", dataset), ("kind", kind), ("reason", reason), ("provider", provider), ("field", field)):
        if v:
            sql += f" AND {col}=%s"
            params.append(v)
    if status and status != "all":
        sql += " AND status=%s"
        params.append(status)
    sql += " ORDER BY dataset, kind, provider, record_id, item_key"
    if limit:
        sql += f" LIMIT {int(limit)}"
    return _rows(conn, sql, params)


def stats(conn):
    rows = conn.execute("SELECT dataset, kind, reason, status, count(*) FROM review_queue GROUP BY 1,2,3,4 "
                        "ORDER BY 1,2,3,4").fetchall()
    conn.commit()
    return rows


# ------------------------------------------------------------------ apply: decisions -> the output

def apply(cfg, dataset, out=None, log=print):
    """re-run from the earliest step with new decisions: enrich only the decided records, then the rest"""
    from src.db import get_conn
    from src.pipeline import embed, enrich, normalize, profiles, publish, resolve
    conn = get_conn(cfg)
    forced = forced_records(conn, dataset)
    matches = needs_match_apply(conn, dataset)
    if not forced and not matches:
        log(f"{dataset}: no new decisions to apply")
        return {"values": 0, "matches": False}
    n = sum(len(v) for v in forced.values())
    log(f"{dataset}: applying decisions on {n} record(s)" + (" + match decisions" if matches else ""))
    steps = []
    if forced:
        steps.append(("enrich", lambda: enrich.run(cfg, dataset, force=forced)))
        steps.append(("normalize", lambda: normalize.run(cfg, dataset)))
    steps.append(("resolve", lambda: resolve.run(cfg, dataset, redo=matches)))
    steps += [("profiles", lambda: profiles.run(cfg, dataset)), ("embed", lambda: embed.run(cfg, dataset)),
              ("publish", lambda: publish.run(cfg, dataset))]
    for name, fn in steps:
        r = fn()
        log(f"   {name}: {'done' if r.get('new') else 'up to date'}" + (f"  !! {r['failed']}" if r.get("failed") else ""))
        if r.get("failed"):
            raise SystemExit(f"{name} failed - decisions not fully applied")
    if out:
        from src.destination import open_destination
        from src.export_local import export
        export(open_destination(cfg), dataset, out)
        log(f"   export: {out}")
    return {"values": n, "matches": matches}


# ------------------------------------------------------------------ command line

def record_of(cfg, item):
    """the record (merge output) a value item is about - for showing it and checking an edit's quote"""
    from src.datastore import open_datastore
    rows = open_datastore(cfg).read_part("merge", item["dataset"], item["provider"], "current")
    return next((r for r in rows if r["record_id"] == item["record_id"]), None)


def normalized_of(cfg, dataset, provider, record_id):
    from src.datastore import open_datastore
    rows = open_datastore(cfg).read_part("normalize", dataset, provider, "current")
    return next((r for r in rows if r["record_id"] == record_id), None)


def line(i):
    what = (f"{i['field']:<16} {str(i['value'])[:34]!r:<36} conf {i['confidence']:.2f}" if i["kind"] == "value" else
            f"{i['provider']}/{i['record_id']} ~ {i['other_provider']}/{i['other_record_id']}  score {i['value']}")
    who = f"  {i['status']} by {i['reviewed_by']}" if i["status"] in DECIDED else f"  {i['status']}"
    head = f"#{i['id']:<5} {i['dataset'][:22]:<22} {i['kind']:<5} {i['reason']:<15}"
    return head + (f" {i['provider']}/{i['record_id']}  " if i["kind"] == "value" else " ") + what + who


def show(cfg, item):
    from src.privacy import mask_email, mask_phone, mask_text
    print(line(item))
    if item["kind"] == "value":
        print(f"   value       {item['value']!r}\n   quote       {item['source_text']!r}")
        rec = record_of(cfg, item)
        if rec:
            for f in ("candidate_name", "location", "company", "title", "skills", "years_experience"):
                if rec.get(f) not in (None, "", []):
                    print(f"   {f:<12}{rec[f]}")
            text = rec.get("profile_text") or rec.get("headline")
            if text:
                print(f"   text        {mask_text(text)}")
    else:
        for p, r in ((item["provider"], item["record_id"]), (item["other_provider"], item["other_record_id"])):
            n = normalized_of(cfg, item["dataset"], p, r) or {}
            print(f"   {p}/{r}: {n.get('candidate_name')} | {mask_email(n.get('email'))} | {mask_phone(n.get('phone'))}"
                  f" | {n.get('company')} | {n.get('title')} | {n.get('location')}")
        print(f"   why unsure  {item['source_text']}")
    if item["note"]:
        print(f"   note        {item['note']}")
    for h in item["history"]:
        print(f"   history     {h['at']} {h['event']}" + (f" by {h['by']}" if h.get("by") else "")
              + (f" ({h['note']})" if h.get("note") else ""))


def main(argv=None):
    from src.config import load_config, use_local
    from src.db import ensure_schema, get_conn
    ap = argparse.ArgumentParser(description="the human review queue: list, decide, apply")
    ap.add_argument("action", choices=["list", "show", "stats", "apply", "note", "reopen", *VALUE_ACTIONS,
                                       *MATCH_ACTIONS])
    ap.add_argument("target", nargs="?", help="an item id (a dataset for list / apply)")
    ap.add_argument("text", nargs="?", help="the note (for note)")
    ap.add_argument("--by", default=os.getenv(REVIEWER_ENV), help=f"who decides (default ${REVIEWER_ENV})")
    ap.add_argument("--value", help="edit: the right value")
    ap.add_argument("--quote", help="edit: the words in the record that say it (checked)")
    ap.add_argument("--note")
    ap.add_argument("--now", action="store_true", help="apply straight away (re-runs from the step that needs it)")
    ap.add_argument("--all", action="store_true", help="decide every pending item matching the filters")
    ap.add_argument("--yes", action="store_true", help="with --all: don't ask")
    ap.add_argument("--dataset")
    ap.add_argument("--kind", choices=KINDS)
    ap.add_argument("--reason")
    ap.add_argument("--status", default="pending", help="pending (default) / accepted / ... / all")
    ap.add_argument("--provider")
    ap.add_argument("--field")
    ap.add_argument("--limit", type=int, default=50)
    ap.add_argument("--out", help="apply: also write matches.csv + enriched.jsonl here")
    ap.add_argument("--local", action="store_true")
    ap.add_argument("--config")
    a = ap.parse_args(argv)
    use_local(a.local)
    cfg = load_config(a.config)
    conn = get_conn(cfg)
    ensure_schema(conn)

    if a.action == "list":
        items = find(conn, a.target or a.dataset, a.kind, a.reason, a.status, a.provider, a.field, a.limit)
        for i in items:
            print(line(i))
        print(f"({len(items)} shown{' - more with --limit' if len(items) == a.limit else ''})")
        return 0
    if a.action == "stats":
        for d, k, r, s, n in stats(conn):
            print(f"{d:<34} {k:<6} {r:<16} {s:<10} {n:>5}")
        return 0
    if a.action == "apply":
        if not (a.target or a.dataset):
            ap.error("apply which dataset?")
        apply(cfg, a.target or a.dataset, a.out)
        return 0

    if a.all:
        if a.action not in ("accept", "reject", "same", "different"):
            ap.error("--all works with accept / reject / same / different")
        items = find(conn, a.dataset, a.kind or ("match" if a.action in MATCH_ACTIONS else "value"), a.reason,
                     "pending", a.provider, a.field)
        if not items:
            print("no pending items match")
            return 0
        print(f"{a.action} {len(items)} item(s)? e.g.\n" + "\n".join("   " + line(i) for i in items[:5]))
        if not a.yes and input("type yes: ").strip().lower() != "yes":
            print("nothing changed")
            return 1
        for i in items:
            decide(conn, i["id"], a.action, a.by, note=a.note)
        print(f"{len(items)} item(s): {a.action}")
        datasets = {i["dataset"] for i in items}
    else:
        if not (a.target and a.target.isdigit()):
            ap.error("give an item id (or --all with filters)")
        item_id = int(a.target)
        if a.action == "show":
            show(cfg, get(conn, item_id))
            return 0
        if a.action == "note":
            add_note(conn, item_id, a.by, a.text or a.note)
            print(line(get(conn, item_id)))
            return 0
        if a.action == "reopen":
            item = reopen(conn, item_id, a.by, a.note)
        else:
            item = get(conn, item_id)
            rec = record_of(cfg, item) if a.action == "edit" and item["kind"] == "value" else None
            item = decide(conn, item_id, a.action, a.by, a.value, a.quote, a.note, rec)
        print(line(item))
        datasets = {item["dataset"]}
    if a.now:
        for d in sorted(datasets):
            apply(cfg, d)
    else:
        print("   takes effect when the step runs again: python -m src.review apply " + " ".join(sorted(datasets)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
