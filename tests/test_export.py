# tests for the output files: publish's match / field rows (src/pipeline/publish.py) and export_local's
# matches.csv + enriched.jsonl (src/export_local.py). a fake destination - no db.
# run: python -m pytest tests/test_export.py -q

import csv
import json

import pytest

from src.export_local import enriched_records, export, pick_dataset
from src.pipeline.publish import field_rows, match_rows

DS = "ds_test"


def enrich_row(provider, rid, field, value, method="llm", status="ok", source_text=None, **kw):
    return dict(dataset=DS, provider=provider, record_id=rid, field=field, value=value if status == "ok" else None,
                rejected_value=value if status != "ok" else None, source_text=source_text or value, method=method,
                confidence=0.8, model="gemma" if method == "llm" else None,
                prompt_version="extract_v1" if method == "llm" else None, status=status, problem=None, **kw)


CURRENT = [dict(dataset=DS, provider="provider_a", record_id="A1", raw_file_id=1, row_no=1, person_id="P-1", method="model"),
           dict(dataset=DS, provider="provider_b", record_id="B1", raw_file_id=2, row_no=1, person_id="P-1", method="model"),
           dict(dataset=DS, provider="provider_c", record_id="C1", raw_file_id=3, row_no=1, person_id="P-2", method="model")]
PAIRS = [dict(provider_a="provider_a", record_a="A1", provider_b="provider_b", record_b="B1", score=0.97, decision="match"),
         dict(provider_a="provider_a", record_a="A1", provider_b="provider_c", record_b="C1", score=0.55, decision="review")]
ENRICH = [
    enrich_row("provider_a", "A1", "candidate_name", "Bob Rao", method="source"),
    enrich_row("provider_a", "A1", "location", "Bangalore", method="source"),
    enrich_row("provider_a", "A1", "seniority", "senior", method="rules", source_text="Senior Java Engineer"),
    enrich_row("provider_a", "A1", "email", "bob@example.com", method="source"),
    enrich_row("provider_c", "C1", "title", "APM", source_text="work as an APM"),
    enrich_row("provider_c", "C1", "years_experience", "4", method="rules", source_text="4 yrs"),
    enrich_row("provider_c", "C1", "company", "Initech", status="unsupported"),
    enrich_row("provider_c", "C1", "skills", "Java"),
    enrich_row("provider_c", "C1", "skills", "java"),  # same skill twice -> once
    enrich_row("provider_c", "C1", "skills", "Kotlin", status="unsupported"),
    enrich_row("provider_c", "GONE", "title", "CTO"),  # not in resolve (e.g. deleted) -> left out
]
NORMALIZE = [dict(provider="provider_a", record_id="A1", candidate_name="Robert Rao", location="Bengaluru"),
             dict(provider="provider_c", record_id="C1", title="Associate Product Manager", company="Initech")]


def published():
    matches = match_rows(CURRENT, PAIRS)
    return matches, field_rows(DS, ENRICH, NORMALIZE, {(m["provider"], m["record_id"]) for m in matches})


class FakeDest:
    def __init__(self, matches, fields):
        self._m, self._f = matches, fields

    def matches(self, dataset):
        return self._m if dataset == DS else []

    def enriched_fields(self, dataset):
        return self._f if dataset == DS else []

    def datasets(self):
        return [DS] if self._m else []


def test_match_rows_score_is_best_matching_pair():
    m = {r["record_id"]: r for r in match_rows(CURRENT, PAIRS)}
    assert m["A1"]["score"] == m["B1"]["score"] == 0.97
    assert m["C1"]["score"] is None  # only a "review" pair -> alone in its person
    assert m["A1"]["person_id"] == m["B1"]["person_id"] == "P-1"


def test_field_rows_names_provenance_and_dropped_records():
    _, fields = published()
    by = {(f["record_id"], f["field"], f["value"] or f["rejected_value"]): f for f in fields}
    assert ("A1", "name", "Bob Rao") in by and ("A1", "city", "Bangalore") in by  # renamed to the brief's names
    assert by[("A1", "name", "Bob Rao")]["normalized_value"] == "Robert Rao"
    assert by[("A1", "seniority", "senior")]["model"] == "rules"  # every value says what produced it
    assert by[("A1", "city", "Bangalore")]["prompt_version"] == "column_mapping"
    assert by[("C1", "title", "APM")]["model"] == "gemma" and by[("C1", "title", "APM")]["prompt_version"] == "extract_v1"
    assert by[("C1", "company", "Initech")]["normalized_value"] is None  # unsupported: no cleaned value either
    assert not any(f["record_id"] == "GONE" for f in fields)


def test_enriched_line_per_record_with_every_field():
    lines = enriched_records(*published())
    assert [(x["provider"], x["record_id"]) for x in lines] == [("provider_a", "A1"), ("provider_b", "B1"),
                                                                 ("provider_c", "C1")]
    for x in lines:
        for f in ("name", "city", "company", "title", "seniority", "years_experience"):
            assert set(x[f]) >= {"value", "source_text", "confidence", "model", "prompt_version", "status"}
        assert "email" not in x and "phone" not in x  # contact details stay out of the file


def test_enriched_values_unsupported_missing_and_types():
    a1, b1, c1 = enriched_records(*published())
    assert a1["name"]["value"] == "Bob Rao" and a1["name"]["normalized"] == "Robert Rao"
    assert a1["seniority"] == dict(value="senior", source_text="Senior Java Engineer", confidence=0.8, model="rules",
                                   prompt_version="rules_v1", method="rules", status="ok")
    assert c1["company"]["value"] is None and c1["company"]["status"] == "unsupported"
    assert c1["years_experience"]["value"] == 4  # a number, not "4"
    assert c1["title"]["source_text"] == "work as an APM"
    assert [s["value"] for s in c1["skills"]] == ["Java"]  # duplicate + unsupported skill dropped
    assert b1["name"]["value"] is None and b1["name"]["status"] == "missing"


def test_seniority_is_always_in_the_allowed_set():
    matches, fields = published()
    fields.append(dict(provider="provider_b", record_id="B1", field="seniority", value="principal", status="ok",
                       method="llm", source_text="principal", confidence=0.5, model="m", prompt_version="p",
                       normalized_value=None))
    lines = {x["record_id"]: x for x in enriched_records(matches, fields)}
    assert lines["B1"]["seniority"]["value"] == "unknown"
    assert lines["C1"]["seniority"]["value"] == "unknown" and lines["C1"]["seniority"]["status"] == "missing"


def test_export_writes_both_files(tmp_path):
    stats = export(FakeDest(*published()), DS, tmp_path)
    with open(tmp_path / "matches.csv") as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0]) == ["provider", "record_id", "person_id"]
    assert [(r["provider"], r["record_id"], r["person_id"]) for r in rows] == [
        ("provider_a", "A1", "P-1"), ("provider_b", "B1", "P-1"), ("provider_c", "C1", "P-2")]
    lines = [json.loads(x) for x in (tmp_path / "enriched.jsonl").read_text().splitlines()]
    assert len(lines) == 3 and stats["records"] == 3 and stats["people"] == 2
    assert not list(tmp_path.glob("*.tmp"))


def test_export_rerun_replaces_files(tmp_path):
    dest = FakeDest(*published())
    export(dest, DS, tmp_path)
    export(dest, DS, tmp_path)
    assert len((tmp_path / "matches.csv").read_text().splitlines()) == 4  # header + 3, not doubled


def test_export_unpublished_dataset_fails(tmp_path):
    with pytest.raises(SystemExit, match="no matches published"):
        export(FakeDest(*published()), "other", tmp_path)


def test_pick_dataset():
    dest = FakeDest(*published())
    assert pick_dataset(dest, None) == DS
    assert pick_dataset(dest, "synthetic_data/x_folder") == "x_folder"
    with pytest.raises(SystemExit):
        pick_dataset(FakeDest([], []), None)
