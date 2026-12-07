# the one run command, end to end: python run.py on a small copy of dataset_01 (75 rows), no LLM, a throwaway
# postgres. both output files come out in the agreed shape, and running it again changes nothing.
import re

import pyarrow.parquet as pq

RECORDS = 74   # 30 + 30 + 15 rows; one provider_b row has no record_id (in the source data) -> a dead letter

FIELD_KEYS = {"value", "source_text", "confidence", "model", "prompt_version", "method", "status"}
from src.export_local import FIELDS, WITH_NORMALIZED  # noqa: E402 - the agreed output fields


def test_first_run_writes_both_files(pipeline):
    pipeline.run()
    matches = pipeline.matches()
    assert list(matches[0]) == ["provider", "record_id", "person_id"]
    assert len(matches) == RECORDS and len({(m["provider"], m["record_id"]) for m in matches}) == RECORDS
    assert {m["provider"] for m in matches} == {"provider_a", "provider_b", "provider_c"}
    assert all(m["person_id"].startswith("P-") for m in matches)

    enriched = pipeline.enriched()
    assert set(enriched) == {(m["provider"], m["record_id"]) for m in matches}
    for line in enriched.values():
        assert line["person_id"] == next(m["person_id"] for m in matches if m["record_id"] == line["record_id"])
        for f in FIELDS:
            assert FIELD_KEYS <= set(line[f]), (f, line[f])
            assert ("normalized" in line[f]) == (f in WITH_NORMALIZED)
        assert line["seniority"]["value"] in ("junior", "mid", "senior", "lead", "unknown")
        for s in line["skills"]:
            assert FIELD_KEYS <= set(s) and s["status"] == "ok"
    # every value that was found carries its evidence: a quote and how it was found. (seniority not found is
    # "unknown" with status missing - the output always uses the seniority list)
    found = [line[f] for line in enriched.values() for f in FIELDS if line[f]["status"] == "ok"]
    assert found and all(v["value"] is not None and v["source_text"] and v["method"] for v in found)
    assert all(line[f]["value"] is None or line[f]["status"] == "ok" or f == "seniority"
               for line in enriched.values() for f in FIELDS)


def test_the_bad_row_is_set_aside_not_lost(pipeline):
    dead = [r for f in (pipeline.tmp / "stage" / "dead_letter").rglob("*.parquet") for r in pq.read_table(f).to_pylist()]
    assert [(d["step"], d["provider"], d["error_type"]) for d in dead] == [("clean", "provider_b", "no_record_id")]


def test_a_rerun_does_nothing_and_changes_nothing(pipeline, capsys):
    before_m, before_e = (pipeline.out / "matches.csv").read_bytes(), (pipeline.out / "enriched.jsonl").read_bytes()
    capsys.readouterr()
    pipeline.run()
    log = capsys.readouterr().out
    for step in ("land", "clean", "merge", "enrich", "normalize", "resolve", "profiles", "publish"):
        assert re.search(rf"^{step}: 0 done", log, re.M), f"{step} did work again"
    assert (pipeline.out / "matches.csv").read_bytes() == before_m
    assert (pipeline.out / "enriched.jsonl").read_bytes() == before_e


def test_nothing_is_stored_twice(pipeline):
    from src.db import get_conn
    from src.destination import open_destination
    conn = get_conn(pipeline.cfg())
    name = pipeline.input.name
    assert conn.execute("SELECT count(*) FROM raw_files WHERE dataset=%s", (name,)).fetchone()[0] == 3
    dest = open_destination(pipeline.cfg())
    rows = dest.conn.execute("SELECT count(*), count(DISTINCT (provider, record_id)) FROM serving.matches "
                             "WHERE dataset=%s", (name,)).fetchone()
    assert rows[0] == rows[1] == RECORDS


def test_review_decisions_survive_reprocessing(pipeline):
    """the assignment: "a reviewer's decision must survive reprocessing" - here through run.py and a full redo"""
    from src import review
    from src.db import get_conn
    from src.pipeline import enrich, resolve
    cfg, name = pipeline.cfg(), pipeline.input.name
    conn = get_conn(cfg)
    conn.autocommit = True                     # an open transaction would block the pipeline's schema check
    title = review.find(conn, name, kind="value", provider="provider_c", field="title")[0]
    rec = review.record_of(cfg, title)
    quote = title["source_text"]
    review.decide(conn, title["id"], "edit", "tester", "Staff Platform Engineer", quote, record=rec)
    skill = review.find(conn, name, kind="value", field="skills")[0]
    review.decide(conn, skill["id"], "reject", "tester")
    pair = review.find(conn, name, kind="match")
    assert pair, "no unsure / refused pair in the small dataset: the match half of this test wouldn't run"
    if pair:
        review.decide(conn, pair[0]["id"], "different" if pair[0]["reason"] == "unsure" else "same", "tester")

    def check():
        line = pipeline.enriched()[("provider_c", title["record_id"])]
        assert (line["title"]["value"], line["title"]["method"]) == ("Staff Platform Engineer", "human_review")
        assert line["seniority"]["value"] == "lead"
        skills = pipeline.enriched()[(skill["provider"], skill["record_id"])]["skills"]
        assert skill["value"].lower() not in {s["value"].lower() for s in skills}
        if pair:
            pid = {(m["provider"], m["record_id"]): m["person_id"] for m in pipeline.matches()}
            a, b = pid[(pair[0]["provider"], pair[0]["record_id"])], pid[(pair[0]["other_provider"],
                                                                          pair[0]["other_record_id"])]
            assert (a == b) == (pair[0]["reason"] != "unsure")

    pipeline.run()                             # the next run applies them (only the decided records are redone)
    check()
    enrich.run(cfg, str(pipeline.input), redo=True)     # reprocess everything from enrich on
    resolve.run(cfg, str(pipeline.input), redo=True)
    pipeline.run()
    check()
