# tests for the merge rules (pure function, no database / storage needed)
# run: python -m pytest tests/test_merge.py -q

from src.pipeline.merge import merge_rows

BASE, UPD = 1, 2                      # raw_file_ids
DELIVERY = {BASE: "base", UPD: "updates"}


def row(rid, updated_at, file_id=BASE, row_no=1, deleted=False, title="Engineer"):
    return {"record_id": rid, "updated_at": updated_at, "raw_file_id": file_id, "row_no": row_no,
            "deleted": deleted, "title": title, "content_hash": f"{rid}-{title}"}


def current(rows):
    out, stats = merge_rows(rows, DELIVERY)
    return {r["record_id"]: r for r in out}, stats


def test_single_version_is_kept():
    out, stats = current([row("A1", "2023-01-01T00:00:00Z")])
    assert out["A1"]["versions"] == 1 and stats["records"] == 1 and stats["older_versions"] == 0


def test_newer_update_wins():
    out, _ = current([row("A1", "2023-01-01T00:00:00Z", title="Engineer"),
                      row("A1", "2026-08-01T00:00:00Z", UPD, title="Senior Engineer")])
    assert out["A1"]["title"] == "Senior Engineer" and out["A1"]["versions"] == 2


def test_late_update_does_not_overwrite():
    out, stats = current([row("A1", "2024-05-01T00:00:00Z", title="Senior Engineer"),
                          row("A1", "2023-02-01T00:00:00Z", UPD, title="Engineer")])
    assert out["A1"]["title"] == "Senior Engineer" and stats["late_ignored"] == 1


def test_delete_drops_the_record():
    out, stats = current([row("A1", "2023-01-01T00:00:00Z"),
                          row("A1", "2026-09-01T00:00:00Z", UPD, deleted=True)])
    assert "A1" not in out and stats["deleted"] == 1 and stats["records"] == 0


def test_old_delete_does_not_drop_a_newer_record():
    out, _ = current([row("A1", "2025-01-01T00:00:00Z"), row("A1", "2023-01-01T00:00:00Z", UPD, deleted=True)])
    assert "A1" in out


def test_same_date_later_delivery_wins_and_conflict_is_counted():
    out, stats = current([row("A1", "2023-01-01T00:00:00Z", title="Engineer"),
                          row("A1", "2023-01-01T00:00:00Z", UPD, title="Lead")])
    assert out["A1"]["title"] == "Lead" and stats["same_date_conflicts"] == 1


def test_repeated_identical_row_is_not_a_conflict():
    out, stats = current([row("A1", "2023-01-01T00:00:00Z"), row("A1", "2023-01-01T00:00:00Z", UPD)])
    assert out["A1"]["versions"] == 2 and stats["same_date_conflicts"] == 0


def test_row_with_a_date_beats_row_without():
    out, stats = current([row("A1", None, UPD, title="no date"), row("A1", "2023-01-01T00:00:00Z", title="dated")])
    assert out["A1"]["title"] == "dated" and stats["no_date"] == 0


def test_no_date_anywhere_later_delivery_then_later_row_wins():
    out, stats = current([row("A1", None, BASE, 5, title="base"), row("A1", None, UPD, 1, title="update"),
                          row("B1", None, BASE, 1, title="first"), row("B1", None, BASE, 9, title="second")])
    assert out["A1"]["title"] == "update" and out["B1"]["title"] == "second" and stats["no_date"] == 2


def test_records_are_independent():
    out, stats = current([row("A1", "2023-01-01T00:00:00Z"), row("A2", "2023-01-01T00:00:00Z"),
                          row("A2", "2026-09-01T00:00:00Z", UPD, deleted=True)])
    assert set(out) == {"A1"} and stats == {"rows_in": 3, "records": 1, "older_versions": 1, "deleted": 1,
                                            "late_ignored": 0, "no_date": 0, "same_date_conflicts": 0}
