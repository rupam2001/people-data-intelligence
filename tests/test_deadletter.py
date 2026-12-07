# tests for dead letters - with a tiny in-memory datastore, so no minio / postgres needed.
# run: python -m pytest tests/test_deadletter.py -q

import pytest

from src import deadletter as dl


class MemoryStore:
    """same methods as the real datastore, kept in a dict"""

    def __init__(self):
        self.parts_ = {}  # (step, dataset, provider, part) -> rows

    def write(self, step, dataset, provider, part, rows):
        self.parts_[(step, dataset, provider, part)] = [dict(r) for r in rows]

    def read_part(self, step, dataset, provider, part):
        return [dict(r) for r in self.parts_.get((step, dataset, provider, part), [])]

    def read(self, step, dataset, provider=None):
        for (s, d, p, _), rows in sorted(self.parts_.items()):
            if s == step and d == dataset and (provider is None or p == provider):
                yield from (dict(r) for r in rows)

    def parts(self, step=None, dataset=None):
        return [(s, d, p, part, len(rows)) for (s, d, p, part), rows in sorted(self.parts_.items())
                if (step is None or s == step) and (dataset is None or d == dataset)]


def bad(row_no, error_type="bad_json"):
    return (row_no, None, error_type, f"broken row {row_no}", "{{{")


def entries(ds):
    return {e["id"]: e for e in dl.all_entries(ds, "ds1")}


@pytest.fixture
def ds():
    return MemoryStore()


def test_bad_rows_are_recorded_open(ds):
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [bad(76), bad(80, "no_record_id")])
    e = entries(ds)
    assert set(e) == {"clean-38-76", "clean-38-80"}
    assert e["clean-38-76"]["status"] == "open" and e["clean-38-76"]["attempts"] == 1
    assert e["clean-38-80"]["error_type"] == "no_record_id" and e["clean-38-80"]["payload"] == "{{{"
    assert ("dead_letter", "ds1", "provider_a", "clean-38", 2) in ds.parts()  # one part per step + file


def test_failing_again_counts_attempts_and_fixed_rows_resolve(ds):
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [bad(76), bad(80)])
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [bad(76)])  # row 80 is fine now
    e = entries(ds)
    assert e["clean-38-76"]["attempts"] == 2 and e["clean-38-76"]["status"] == "open"
    assert e["clean-38-80"]["status"] == "resolved" and e["clean-38-80"]["resolved_by"] == "auto: clean ran ok"


def test_resolved_row_that_fails_again_is_reopened(ds):
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [bad(76)])
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [])
    assert entries(ds)["clean-38-76"]["status"] == "resolved"
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [bad(76)])
    e = entries(ds)["clean-38-76"]
    assert e["status"] == "open" and e["attempts"] == 2 and e["resolved_by"] is None


def test_ignored_stays_ignored(ds, capsys):
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [bad(76)])
    dl.set_status(ds, "ignored", ["clean-38-76"], note="export garbage", by="me")
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [bad(76)])
    e = entries(ds)["clean-38-76"]
    assert e["status"] == "ignored" and e["attempts"] == 2 and e["note"] == "export garbage" and e["resolved_by"] == "me"


def test_whole_file_failure_then_success(ds):
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [bad(76)])
    dl.record_file_failure(ds, "clean", "ds1", "provider_a", 38, "needs_review", "mappings need review")
    e = entries(ds)
    assert e["clean-38-file"]["status"] == "open" and e["clean-38-file"]["kind"] == "file"
    assert e["clean-38-76"]["attempts"] == 1  # a file failure doesn't touch its row entries
    assert dl.failed_files(ds, "clean", "ds1") == {38}
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [bad(76)])  # fixed + run again
    e = entries(ds)
    assert e["clean-38-file"]["status"] == "resolved" and dl.failed_files(ds, "clean", "ds1") == set()
    assert e["clean-38-76"]["status"] == "open"


def test_bulk_ignore_by_type_and_reopen(ds, capsys):
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [bad(1), bad(2, "no_record_id")])
    dl.record_file_result(ds, "clean", "ds1", "provider_b", 39, [bad(5)])
    dl.set_status(ds, "ignored", [], dataset="ds1", error_type="bad_json")
    e = entries(ds)
    assert [e[i]["status"] for i in ("clean-38-1", "clean-38-2", "clean-39-5")] == ["ignored", "open", "ignored"]
    dl.set_status(ds, "open", ["clean-39-5"])
    assert entries(ds)["clean-39-5"]["status"] == "open"
    assert dl.open_counts(ds, "clean", "ds1") == {38: 1, 39: 1}


def test_clean_file_with_no_problems_writes_nothing(ds):
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [])
    assert ds.parts() == []


def test_nul_bytes_and_long_lines_are_made_safe(ds):
    dl.record_file_result(ds, "clean", "ds1", "provider_a", 38, [(1, None, "bad_json", "x", "\x00" * 3 + "a" * 5000)])
    p = entries(ds)["clean-38-1"]["payload"]
    assert p.startswith("\\x00\\x00\\x00") and len(p) <= 2000 + 9


def test_bad_id_is_explained(ds):
    with pytest.raises(SystemExit, match="looks like clean-38-76"):
        dl.set_status(ds, "ignored", ["nonsense"])
