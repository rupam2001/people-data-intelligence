# freshness per provider (src/freshness.py): what a delivery changed, how old the data is, and the status.
# pure functions - no db.
# run: python -m pytest tests/test_freshness.py -q

from datetime import datetime, timedelta, timezone

from src.freshness import assess, changes, snapshot
from src.pipeline.merge import merge_rows

NOW = datetime(2026, 12, 7, tzinfo=timezone.utc)


def rec(rid, h, updated="2025-05-01T00:00:00Z", file_id=1, row_no=1, deleted=False):
    return dict(record_id=rid, content_hash=h, updated_at=updated, raw_file_id=file_id, row_no=row_no, deleted=deleted)


def test_changes_between_two_merges():
    before = [rec("A1", "x"), rec("A2", "y"), rec("A3", "z")]
    after = [rec("A1", "x"), rec("A2", "y2"), rec("A4", "w")]
    assert changes(before, after) == {"new": 1, "changed": 1, "removed": 1, "unchanged": 1}
    assert changes([], after) == {"new": 3, "changed": 0, "removed": 0, "unchanged": 0}  # first delivery
    assert changes(after, after)["unchanged"] == 3  # a rerun changes nothing


def test_snapshot_after_an_updates_delivery():
    """base has A1-A3; updates changes A2, deletes A3, adds A4, re-sends A1 and has a late (older) A2"""
    base = [rec("A1", "a", file_id=1, row_no=1), rec("A2", "b", "2025-01-01T00:00:00Z", 1, 2),
            rec("A3", "c", file_id=1, row_no=3)]
    updates = [rec("A2", "b2", "2025-06-01T00:00:00Z", 2, 1), rec("A3", "c", "2025-06-02T00:00:00Z", 2, 2, True),
               rec("A4", "d", "2025-06-03T00:00:00Z", 2, 3), rec("A1", "a", file_id=2, row_no=4),
               rec("A2", "b0", "2024-01-01T00:00:00Z", 2, 5)]
    previous, _ = merge_rows(base, {1: "base"})
    current, stats = merge_rows(base + updates, {1: "base", 2: "updates"})
    landed = [dict(delivery="base", landed_at=NOW - timedelta(days=2)),
              dict(delivery="updates", landed_at=NOW - timedelta(hours=3))]
    s = snapshot("ds", "provider_a", previous, current, stats, landed)
    assert (s["records"], s["new"], s["changed"], s["removed"], s["deletes"]) == (3, 1, 1, 1, 1)
    assert s["newest_record"] == datetime(2025, 6, 3, tzinfo=timezone.utc)
    assert s["oldest_record"] == datetime(2025, 5, 1, tzinfo=timezone.utc)
    assert s["deliveries"] == ["base", "updates"] and s["last_landed_at"] == NOW - timedelta(hours=3)
    assert s["older_versions"] == 4 and s["no_date"] == 0  # A1: 1, A2: 2, A3: 1


def test_snapshot_records_without_a_date():
    s = snapshot("ds", "p", [], [rec("A1", "x", updated=None)], {"deleted": 0, "late_ignored": 0,
                                                                 "older_versions": 0}, [])
    assert s["newest_record"] is None and s["no_date"] == 1 and s["last_landed_at"] is None


def row(provider, newest, merged=True, pending=0, dataset="ds", landed=None, published=None):
    return dict(dataset=dataset, provider=provider, newest_record=newest, merged_at=NOW if merged else None,
                pending_files=pending, last_landed_at=landed, published_at=published)


def test_status_age_and_behind():
    rows = assess([row("provider_a", NOW - timedelta(days=3)), row("provider_b", NOW - timedelta(days=45)),
                   row("provider_c", None, merged=False), row("provider_d", NOW - timedelta(days=1), pending=1)],
                  now=NOW, max_age_days=30)
    a, b, c, d = rows
    assert (a["status"], a["age_days"], a["behind_days"]) == ("fresh", 3.0, 2.0)
    assert (b["status"], b["age_days"], b["behind_days"]) == ("stale", 45.0, 44.0)
    assert c["status"] == "waiting" and c["age_days"] is None
    assert d["status"] == "processing" and d["behind_days"] == 0.0  # the freshest provider of the dataset


def test_behind_is_per_dataset():
    rows = assess([row("p", NOW - timedelta(days=10), dataset="x"), row("p", NOW - timedelta(days=20), dataset="y")],
                  now=NOW)
    assert [r["behind_days"] for r in rows] == [0.0, 0.0]


def test_pipeline_delay():
    (r,) = assess([row("p", NOW, landed=NOW - timedelta(hours=2), published=NOW - timedelta(minutes=30))], now=NOW)
    assert r["pipeline_hours"] == 1.5
    (r,) = assess([row("p", NOW, landed=NOW, published=NOW - timedelta(days=1))], now=NOW)
    assert r["pipeline_hours"] is None  # published before the newest file landed -> not caught up yet
