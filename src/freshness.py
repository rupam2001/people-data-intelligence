"""
FRESHNESS per provider: how recent each provider's data is, what the last delivery changed, and whether the
pipeline has caught up with what landed.

    measured by merge   every time merge builds a provider's current records it saves one row in
                        provider_freshness (metadata db, append only = history): records, newest / oldest
                        updated_at, files + deliveries, and what changed vs the previous merge
                        (new / changed / removed / unchanged), deletes, late updates ignored
    served by publish   the latest row per provider is copied to [destination] provider_freshness, which the
                        search API (GET /freshness) and the MCP server read
    reported here       status per provider, worked out when you ask:
                          waiting     files landed, not merged yet
                          processing  merged, but a landed file isn't published yet
                          stale       newest record older than [freshness] max_age_days
                          fresh       otherwise
                        + age (days since the newest record), lag behind the dataset's freshest provider,
                          and pipeline delay (newest file landed -> published)

    python -m src.freshness                         # every dataset
    python -m src.freshness dataset_02_different_columns [--provider provider_b] [--history] [--json]
    python -m src.freshness --backfill              # rows for providers merged before freshness existed
"""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from src.config import load_config, use_local

DEFAULT_MAX_AGE_DAYS = 30
COLS = ["dataset", "provider", "merged_at", "records", "newest_record", "oldest_record", "no_date", "files",
        "deliveries", "last_landed_at", "new", "changed", "removed", "unchanged", "deletes", "late_ignored",
        "older_versions"]
SERVED_COLS = [c for c in COLS if c != "older_versions"]  # what publish copies to the destination


def ts(s):
    """'2025-05-13T00:00:00Z' (clean's format) -> datetime"""
    return datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None


def changes(previous, current):
    """two merge outputs of one provider -> {new, changed, removed, unchanged} by record_id + content_hash"""
    before = {r["record_id"]: r.get("content_hash") for r in previous}
    now = {r["record_id"]: r.get("content_hash") for r in current}
    changed = sum(1 for rid, h in now.items() if rid in before and before[rid] != h)
    new = sum(1 for rid in now if rid not in before)
    return {"new": new, "changed": changed, "removed": sum(1 for rid in before if rid not in now),
            "unchanged": len(now) - new - changed}


def snapshot(dataset, provider, previous, current, stats, files):
    """one provider_freshness row. files = [{delivery, landed_at}] of the provider; stats = merge_rows stats"""
    dates = sorted(ts(r["updated_at"]) for r in current if r.get("updated_at"))
    landed = [f["landed_at"] for f in files if f.get("landed_at")]
    return dict(dataset=dataset, provider=provider, records=len(current),
                newest_record=dates[-1] if dates else None, oldest_record=dates[0] if dates else None,
                no_date=len(current) - len(dates), files=len(files),
                deliveries=sorted({f["delivery"] for f in files}, key=lambda d: (d != "base", d)),
                last_landed_at=max(landed) if landed else None, **changes(previous, current),
                deletes=stats["deleted"], late_ignored=stats["late_ignored"], older_versions=stats["older_versions"])


def save(conn, row):
    cols = [c for c in COLS if c != "merged_at" or row.get("merged_at")]  # merged_at: now(), unless given
    conn.execute(f"INSERT INTO provider_freshness ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
                 [row[c] for c in cols])


def latest(conn, dataset=None, provider=None):
    """the newest provider_freshness row per (dataset, provider), plus the pipeline's progress on its files:
    pending_files (landed, not published since) and published_at"""
    rows = conn.execute(
        f"SELECT DISTINCT ON (f.dataset, f.provider) {', '.join('f.' + c for c in COLS)} FROM provider_freshness f "
        "WHERE (%s::text IS NULL OR f.dataset=%s) AND (%s::text IS NULL OR f.provider=%s) "
        "ORDER BY f.dataset, f.provider, f.merged_at DESC", (dataset, dataset, provider, provider)).fetchall()
    out = {(r[0], r[1]): dict(zip(COLS, r)) for r in rows}
    files = conn.execute(
        "SELECT dataset, provider, count(*), max(landed_at), min(published_at), "
        "count(*) FILTER (WHERE published_at IS NULL OR published_at < landed_at) FROM raw_files "
        "WHERE (%s::text IS NULL OR dataset=%s) AND (%s::text IS NULL OR provider=%s) GROUP BY 1, 2 ORDER BY 1, 2",
        (dataset, dataset, provider, provider)).fetchall()
    conn.commit()
    result = []
    for d, p, n, landed, published, pending in files:
        row = out.get((d, p)) or dict(dataset=d, provider=p, records=None, newest_record=None, merged_at=None)
        row.update(landed_files=n, newest_landed_at=landed, published_at=published, pending_files=pending)
        result.append(row)
    return result


def backfill(cfg, dataset=None):
    """providers merged before freshness existed have no provider_freshness row. recompute one from their clean
    output (the same merge rules, nothing is written but the row), dated at their merge. it counts every record as
    new: what the earlier deliveries changed one by one wasn't recorded. -> [(dataset, provider)]"""
    from src.datastore import open_datastore
    from src.db import ensure_schema, get_conn
    from src.pipeline.merge import merge_rows, provider_files

    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    have = {tuple(r) for r in conn.execute("SELECT DISTINCT dataset, provider FROM provider_freshness").fetchall()}
    datasets = [dataset] if dataset else [r[0] for r in conn.execute("SELECT DISTINCT dataset FROM raw_files ORDER BY 1")]
    done = []
    for d in datasets:
        for prov, files in provider_files(conn, d).items():
            if (d, prov) in have or any(f["merged_at"] is None for f in files):
                continue
            rows = [r for f in files for r in ds.read_part("clean", d, prov, f["sha256"])]
            current, stats = merge_rows(rows, {f["file_id"]: f["delivery"] for f in files})
            row = snapshot(d, prov, [], current, stats, files)
            row["merged_at"] = max(f["merged_at"] for f in files)
            save(conn, row)
            done.append((d, prov))
    conn.commit()
    return done


def history(conn, dataset, provider=None):
    rows = conn.execute(f"SELECT {', '.join(COLS)} FROM provider_freshness WHERE dataset=%s "
                        "AND (%s::text IS NULL OR provider=%s) ORDER BY provider, merged_at",
                        (dataset, provider, provider)).fetchall()
    conn.commit()
    return [dict(zip(COLS, r)) for r in rows]


def assess(rows, now=None, max_age_days=DEFAULT_MAX_AGE_DAYS):
    """adds status, age_days, behind_days (vs the freshest provider of the same dataset), pipeline_hours.
    rows: from latest() (or the destination: those have no pending_files -> never waiting / processing)"""
    now = now or datetime.now(timezone.utc)
    freshest = {}
    for r in rows:
        if r.get("newest_record"):
            freshest[r["dataset"]] = max(freshest.get(r["dataset"], r["newest_record"]), r["newest_record"])
    for r in rows:
        newest = r.get("newest_record")
        r["age_days"] = round((now - newest).total_seconds() / 86400, 1) if newest else None
        r["behind_days"] = round((freshest[r["dataset"]] - newest).total_seconds() / 86400, 1) if newest else None
        landed, published = r.get("last_landed_at") or r.get("newest_landed_at"), r.get("published_at")
        r["pipeline_hours"] = round((published - landed).total_seconds() / 3600, 2) \
            if landed and published and published >= landed else None
        if r.get("merged_at") is None:
            r["status"] = "waiting"
        elif r.get("pending_files"):
            r["status"] = "processing"
        elif r["age_days"] is not None and r["age_days"] > max_age_days:
            r["status"] = "stale"
        else:
            r["status"] = "fresh"
    return rows


def max_age(cfg):
    return float(cfg.get("freshness", {}).get("max_age_days", DEFAULT_MAX_AGE_DAYS))


def report(cfg, dataset=None, provider=None):
    from src.db import ensure_schema, get_conn
    conn = get_conn(cfg)
    ensure_schema(conn)
    return assess(latest(conn, dataset, provider), max_age_days=max_age(cfg))


def day(v):
    return v.strftime("%Y-%m-%d") if v else "-"


def print_report(rows, max_age_days):
    if not rows:
        print("nothing landed yet")
        return
    print(f"{'dataset':<34} {'provider':<11} {'status':<10} {'records':>7} {'newest record':<13} {'age (d)':>8} "
          f"{'behind':>7}  {'last delivery: new / changed / removed / late':<45} published")
    for r in rows:
        last = (f"{r['new']:>4} / {r['changed']:>3} / {r['removed']:>3} / {r['late_ignored']:>3}  "
                f"({', '.join(r['deliveries'])})") if r.get("merged_at") else "-"
        pub = r["published_at"].strftime("%Y-%m-%d %H:%M") if r.get("published_at") else "-"
        print(f"{r['dataset']:<34} {r['provider']:<11} {r['status']:<10} {r['records'] if r['records'] is not None else '-':>7} "
              f"{day(r['newest_record']):<13} {r['age_days'] if r['age_days'] is not None else '-':>8} "
              f"{r['behind_days'] if r['behind_days'] is not None else '-':>7}  {last:<45} {pub}")
    print(f"(stale = newest record older than {max_age_days:g} days. behind = days behind the dataset's freshest "
          "provider. processing = a landed file isn't published yet)")


def jsonable(rows):
    return [{k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in r.items()} for r in rows]


def main():
    ap = argparse.ArgumentParser(description="how recent each provider's data is")
    ap.add_argument("dataset", nargs="?", help="dataset name or its folder (default: all)")
    ap.add_argument("--provider")
    ap.add_argument("--history", action="store_true", help="every merge of the dataset's providers, oldest first")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--backfill", action="store_true", help="add the missing rows for providers merged before "
                                                             "freshness was recorded (no step runs again)")
    ap.add_argument("--local", action="store_true", help="no docker: local postgres (pgserver) + local folders")
    ap.add_argument("--config")
    args = ap.parse_args()
    use_local(args.local)
    cfg = load_config(args.config)
    name = Path(args.dataset).name if args.dataset else None
    if args.backfill:
        done = backfill(cfg, name)
        print(f"backfilled {len(done)} provider(s): " + (", ".join(f"{d}/{p}" for d, p in done) or "none missing"))
        if done:
            print("   publish again to serve them: python -m src.pipeline.publish <dataset> --redo")
        return
    if args.history:
        if not name:
            ap.error("--history needs a dataset")
        from src.db import get_conn
        rows = history(get_conn(cfg), name, args.provider)
        if args.json:
            return print(json.dumps(jsonable(rows), indent=2))
        for r in rows:
            print(f"{r['merged_at']:%Y-%m-%d %H:%M}  {r['provider']:<11} {r['records']:>6} records  newest "
                  f"{day(r['newest_record'])}  new {r['new']:>4}  changed {r['changed']:>3}  removed {r['removed']:>3}  "
                  f"late {r['late_ignored']:>3}  ({', '.join(r['deliveries'])})")
        return
    rows = report(cfg, name, args.provider)
    if args.json:
        return print(json.dumps(jsonable(rows), indent=2))
    print_report(rows, max_age(cfg))


if __name__ == "__main__":
    main()
