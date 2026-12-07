# tests for the clean step. no database / minio needed - only the pure functions.
#   - the default cleaner (src/pipeline/cleaners/python_cleaner.py)
#   - the step's output check, which every cleaner's result goes through (src/pipeline/clean.py)
# run: python -m pytest tests/test_clean.py -q

import json

import pytest

from src.pipeline.clean import check_output
from src.pipeline.cleaners import CleanInput, CleanResult
from src.deadletter import FileError
from src.pipeline.cleaners.python_cleaner import (clean, clean_bool, clean_date, clean_email, clean_id, clean_phone,
                                                  clean_skills, clean_text, clean_years, error_type_of, map_row,
                                                  parse_file)

CANONICAL = ["record_id", "candidate_name", "email", "phone", "location", "company", "title", "skills",
             "years_experience", "headline", "profile_text", "updated_at", "deleted"]


# ---------------------------------------------------------------- values

@pytest.mark.parametrize("raw", ["2024-10-27", "27/10/2024", "10-27-2024", "Oct 27, 2024", "27 October 2024",
                                 1729987200, "1729987200", 1729987200000])
def test_all_date_formats_give_the_same_iso_date(raw):
    assert clean_date(raw) == ("2024-10-27T00:00:00Z", None)


def test_date_keeps_time_and_rejects_impossible_dates():
    assert clean_date("2024-10-27T10:15:00Z")[0] == "2024-10-27T10:15:00Z"
    for bad in ["2024-02-30", "0000-00-00", "yesterday", "1850-01-01"]:
        val, issue = clean_date(bad)
        assert val is None and issue


@pytest.mark.parametrize("raw", [None, "", " ", "N/A", "NULL", "-", "none", "NONE", "null"])
def test_null_tokens_become_none(raw):
    assert clean_text(raw) == (None, None)
    assert clean_date(raw) == (None, None)


def test_text_collapses_whitespace_and_drops_nul_bytes():
    assert clean_text("  Suresh   Nair ")[0] == "Suresh Nair"
    assert clean_text("a\x00b")[0] == "ab"
    assert clean_text("\x00")[0] is None


def test_ids_are_always_text():
    assert clean_id(100001)[0] == "100001"
    assert clean_id(100001.0)[0] == "100001"
    assert clean_id(" A-1 ")[0] == "A-1"


@pytest.mark.parametrize("raw", [["Python", "SQL"], "Python, SQL", "Python|SQL", '["Python", "SQL"]',
                                 ["Python", " sql ", "python", ""]])
def test_skills_all_styles(raw):
    assert [s.lower() for s in clean_skills(raw)[0]] == ["python", "sql"]


def test_skills_missing_is_empty_list():
    assert clean_skills("N/A") == ([], None)


@pytest.mark.parametrize("raw, want", [(5, 5), ("5", 5), ("5 yrs", 5), ("5.5 years", 5.5), ("7+", 7),
                                       ("fresher", 0), ("N/A", None)])
def test_years(raw, want):
    assert clean_years(raw)[0] == want


def test_years_out_of_range_or_garbage():
    assert clean_years(99) == (None, "years_experience out of range: 99")
    assert clean_years("lots")[1]
    assert clean_years(True)[0] is None  # a bool is not a number of years


@pytest.mark.parametrize("raw, want", [(True, True), ("true", True), ("TRUE", True), (1, True), ("yes", True),
                                       (False, False), ("no", False), ("", False), (None, False)])
def test_deleted_flag(raw, want):
    assert clean_bool(raw) == (want, None)


def test_email_and_phone():
    assert clean_email(" Asha.Rao@Example.COM ")[0] == "asha.rao@example.com"
    assert clean_email("sdas@") == (None, "bad email: sdas@")
    assert clean_phone("(+91) 708 515 9580")[0] == "(+91) 708 515 9580"  # format kept, normalize step fixes it
    assert clean_phone("call me")[0] is None


# ---------------------------------------------------------------- parsing

def test_jsonl_broken_lines_are_reported_with_record_numbers():
    data = "\n".join(['{"id": "1"}', "", '{"id": "2"', "[1, 2]", "NaN", "{'id': 'py'}", '{"id": "3"}']).encode()
    got = [(n, row, problem) for n, row, _, problem in parse_file(data, "x.jsonl")]
    assert [n for n, *_ in got] == [1, 2, 3, 4, 5, 6]  # the blank line isn't counted
    assert got[0][1] == {"id": "1"} and got[5][1] == {"id": "3"}
    assert all(p for _, _, p in got[1:5])  # truncated, array, NaN, python repr


def test_csv_bom_and_wrong_column_counts():
    data = '﻿id,Name \n1,Asha\n2\n3,Ravi,extra\n4,"Rao, K"\n'.encode("utf-8")
    got = list(parse_file(data, "x.csv"))
    assert got[0][1] == {"id": "1", "Name ": "Asha"}  # BOM gone, header name kept exactly (trailing space)
    assert got[1][3] == "1 columns, header has 2"
    assert got[2][3] == "3 columns, header has 2"
    assert got[3][1]["Name "] == "Rao, K"


# ---------------------------------------------------------------- mapping

def test_map_row_renames_drops_and_reports_unknown():
    cols = {"cid": "record_id", "mail": "email", "alt_mail": "email", "junk": None}
    mapped, unknown = map_row({"cid": "1", "mail": "", "alt_mail": "a@b.co", "junk": "x", "new_col": "v",
                               "empty_new": ""}, cols)
    assert mapped["record_id"] == "1"
    assert mapped["email"] == "a@b.co"  # first column WITH a value wins
    assert "junk" not in mapped.values()
    assert unknown == ["new_col"]  # unknown but empty columns don't count


# ---------------------------------------------------------------- one file end to end

def make_file(lines):
    return "\n".join(json.dumps(x) if isinstance(x, dict) else x for x in lines).encode()


COLS = {"cid": "record_id", "name": "candidate_name", "when": "updated_at", "skills": "skills", "gone": "deleted",
        "junk": None}


def make_input(lines):
    return CleanInput(dataset="ds", provider="provider_a", delivery="base", file_name="provider_a.jsonl",
                      raw_file_id=1, columns=COLS, canonical=CANONICAL, mapping_run=7, content=make_file(lines))


def run_default(lines):
    inp = make_input(lines)
    return check_output(inp, clean(inp))


def test_default_cleaner_quarantines_dedupes_and_cleans():
    rows, quarantined, stats = run_default([
        {"cid": 1, "name": "  Asha  Rao ", "when": "27/10/2024", "skills": "Python|SQL", "junk": "zz"},
        {"cid": 1, "name": "  Asha  Rao ", "when": "27/10/2024", "skills": "Python|SQL", "junk": "zz"},  # exact dup
        {"name": "no id"},                                                                               # no id
        '{"cid": "2", "name": "Rav',                                                                     # broken
        {"cid": "3", "name": "Ravi", "when": "0000-00-00", "gone": "TRUE"},
    ])
    assert stats == {"rows": 2, "dead_letters": 2, "duplicates": 1, "rows_with_issues": 1}
    assert sorted((n, et) for n, _, et, _, _ in quarantined) == [(3, "no_record_id"), (4, "bad_json")]
    a, r = rows
    assert a["record_id"] == "1" and a["candidate_name"] == "Asha Rao" and a["skills"] == ["Python", "SQL"]
    assert a["updated_at"] == "2024-10-27T00:00:00Z" and a["deleted"] is False and a["mapping_run"] == 7
    assert a["provider"] == "provider_a" and a["raw_file_id"] == 1 and a["row_no"] == 1  # provenance added
    assert set(CANONICAL) <= set(a)  # every canonical field is always there (None if missing)
    assert r["updated_at"] is None and r["issues"] == ["updated_at: bad date: 0000-00-00"] and r["deleted"] is True


def test_default_cleaner_refuses_unknown_columns():
    inp = make_input([{"cid": "1", "surprise": "value"}])
    with pytest.raises(FileError, match="not in the mappings: surprise") as e:
        clean(inp)
    assert e.value.error_type == "unknown_column"


@pytest.mark.parametrize("problem, kind", [("not valid json (Expecting value)", "bad_json"),
                                           ("not a json object (got list)", "not_a_record"),
                                           ("3 columns, header has 9", "wrong_column_count"),
                                           ("something else", "invalid_row")])
def test_dead_letter_error_types(problem, kind):
    assert error_type_of(problem) == kind


def test_same_content_same_hash_even_if_only_date_differs():
    a = run_default([{"cid": "1", "name": "A", "when": "2024-01-01"}])[0][0]
    b = run_default([{"cid": "1", "name": "A", "when": "2025-06-01"}])[0][0]
    c = run_default([{"cid": "1", "name": "B", "when": "2024-01-01"}])[0][0]
    assert a["content_hash"] == b["content_hash"] != c["content_hash"]


# ---------------------------------------------------------------- your own cleaner: the contract

INP = make_input([])


def test_custom_cleaner_minimal_rows_are_filled_in():
    rows, quarantined, stats = check_output(INP, CleanResult(
        rows=[{"row_no": 1, "record_id": "X1", "candidate_name": "Asha"}],
        quarantined=[{"row_no": 2, "reason": "my own reason", "raw_line": "???"}]))
    assert rows[0]["skills"] == [] and rows[0]["deleted"] is False and rows[0]["email"] is None
    assert rows[0]["issues"] == [] and rows[0]["content_hash"]
    assert quarantined == [(2, None, "invalid_row", "my own reason", "???")]  # error_type defaults to invalid_row


def test_numpy_and_nan_values_become_plain_python():
    import numpy as np
    rows = check_output(INP, CleanResult(rows=[{
        "row_no": np.int64(1), "record_id": "X1", "email": float("nan"), "years_experience": np.float64(5.0),
        "deleted": np.bool_(True), "skills": np.array(["Go", "Rust"])}]))[0]
    r = rows[0]
    assert r["row_no"] == 1 and type(r["row_no"]) is int
    assert r["email"] is None and r["years_experience"] == 5 and type(r["years_experience"]) is int
    assert r["deleted"] is True and r["skills"] == ["Go", "Rust"]


def test_same_record_same_hash_whatever_the_cleaner():
    a = check_output(INP, CleanResult([{"row_no": 1, "record_id": "X", "years_experience": 5}]))[0][0]
    b = check_output(INP, CleanResult([{"row_no": 1, "record_id": "X", "years_experience": 5.0}]))[0][0]
    assert a["content_hash"] == b["content_hash"]


class FakeFrame:  # behaves like a pandas DataFrame for to_records()
    def __init__(self, rows):
        self.rows = rows

    def to_dict(self, orient):
        assert orient == "records"
        return self.rows


def test_dataframe_results_are_accepted():
    rows = check_output(INP, CleanResult(FakeFrame([{"row_no": 1, "record_id": "X1"}])))[0]
    assert rows[0]["record_id"] == "X1"


@pytest.mark.parametrize("bad_row, message", [
    ({"row_no": 1, "record_id": 101}, "record_id must be non-empty text"),
    ({"row_no": 1, "record_id": ""}, "record_id must be non-empty text"),
    ({"row_no": 1, "record_id": "X", "updated_at": "27/10/2024"}, "updated_at must be null or YYYY-MM-DDTHH:MM:SSZ"),
    ({"row_no": 1, "record_id": "X", "deleted": "yes"}, "deleted must be true/false"),
    ({"row_no": 1, "record_id": "X", "skills": "Go, Rust"}, "skills must be a list of text"),
    ({"row_no": 1, "record_id": "X", "years_experience": "5 yrs"}, "years_experience must be a number"),
    ({"row_no": 1, "record_id": "X", "email": 5}, "email must be text or null"),
    ({"row_no": 1, "record_id": "X", "favourite_food": "dosa"}, "unknown field"),
    ({"record_id": "X"}, "row_no must be a whole number"),
])
def test_contract_violations_fail_the_file(bad_row, message):
    with pytest.raises(ValueError, match=message):
        check_output(INP, CleanResult([bad_row]))


def test_cleaner_must_return_clean_result():
    with pytest.raises(ValueError, match="must return CleanResult"):
        check_output(INP, [{"row_no": 1, "record_id": "X"}])
