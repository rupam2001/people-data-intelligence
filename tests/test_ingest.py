# new deliveries through the whole pipeline (python run.py, no LLM, a throwaway postgres): an update wins, a late
# update doesn't, a delete removes the record, only what changed is redone, a delivery sent twice is stored once,
# and a crash half way through is picked up by the next run with nothing lost or done twice.
# (row-level rules: tests/test_merge.py, broken rows: tests/test_clean.py, enrich: tests/test_incremental_enrich.py)
import re

import pytest

from src.pipeline import normalize

CHANGED, LATE, DELETED, NEW, UNTOUCHED = "A000002", "A000003", "A000004", "A009999", "A000010"


@pytest.fixture(scope="module")
def first(pipeline):
    pipeline.run()
    return {"matches": pipeline.matches(), "enriched": pipeline.enriched()}


def delivery(pipeline):
    changed = dict(pipeline.base("provider_a.jsonl", CHANGED), current_title="Principal Test Engineer",
                   updated_at="2026-11-01")
    late = dict(pipeline.base("provider_a.jsonl", LATE), current_title="Intern", updated_at="2001-01-01")
    new = dict(pipeline.base("provider_a.jsonl", UNTOUCHED), record_id=NEW, full_name="Zoya Qureshi",
               email="zoya.q@example.com", phone=None, updated_at="2026-11-01")
    return [changed, late, {"record_id": DELETED, "deleted": True, "updated_at": "2026-11-01"}, new]


def title(enriched, rid):
    return enriched[("provider_a", rid)]["title"]["value"]


def test_a_crash_half_way_leaves_the_output_as_it_was(pipeline, first, monkeypatch, capsys):
    pipeline.deliver("provider_a.jsonl", delivery(pipeline))

    def crash(*a, **k):
        raise RuntimeError("worker killed")
    monkeypatch.setattr(normalize, "run", crash)            # land, clean, merge, enrich finish; normalize dies
    capsys.readouterr()
    with pytest.raises(RuntimeError, match="worker killed"):
        pipeline.run()
    log = capsys.readouterr().out
    # enrich did only the changed and the new record (the late update and the delete change nothing to enrich)
    assert "provider: provider_a  records: 30  enriched: 2  kept: 28  why: {'unchanged': 28, 'changed': 1, 'new': 1}" in log
    assert "deleted: 1  late_ignored: 1" in log and "new: 1  changed: 1  removed: 1" in log      # merge saw it all
    # nothing was published: the served data and the files are still the last good run's
    assert pipeline.matches() == first["matches"]
    assert ("provider_a", DELETED) in pipeline.enriched()


def test_the_next_run_picks_up_where_it_stopped(pipeline, first, capsys):
    capsys.readouterr()
    pipeline.run()                                          # normalize works again
    log = capsys.readouterr().out
    for step in ("land", "clean", "merge", "enrich"):       # done before the crash: not done again
        assert re.search(rf"^{step}: 0 done", log, re.M), f"{step} ran again"
    for step in ("normalize", "resolve", "profiles", "publish"):
        assert re.search(rf"^{step}: [1-9]", log, re.M), f"{step} didn't run"


def test_the_delivery_is_in_the_output(pipeline, first):
    enriched = pipeline.enriched()
    assert title(enriched, CHANGED) == "Principal Test Engineer"                     # newer update wins
    assert enriched[("provider_a", CHANGED)]["seniority"]["value"] == "lead"   # recomputed
    assert title(enriched, LATE) == title(first["enriched"], LATE) != "Intern"        # older one doesn't
    assert ("provider_a", DELETED) not in enriched                                   # deleted = gone
    assert not any(m["record_id"] == DELETED for m in pipeline.matches())
    assert enriched[("provider_a", NEW)]["name"]["value"] == "Zoya Qureshi"           # new record in
    assert len(pipeline.matches()) == len(first["matches"])                          # -1 deleted, +1 new


def test_people_that_did_not_change_keep_their_id(pipeline, first):
    def people(matches):
        out = {}
        for m in matches:
            out.setdefault(m["person_id"], set()).add((m["provider"], m["record_id"]))
        return {frozenset(v): k for k, v in out.items()}
    before, after = people(first["matches"]), people(pipeline.matches())
    same = set(before) & set(after)
    assert len(same) > 0.8 * len(before)
    assert all(before[members] == after[members] for members in same)


def test_the_same_delivery_again_is_stored_once(pipeline, capsys):
    from src.db import get_conn
    conn = get_conn(pipeline.cfg())
    conn.autocommit = True          # no open transaction: it would block the pipeline's schema check
    count = "SELECT count(*) FROM raw_files WHERE dataset=%s"
    files = conn.execute(count, (pipeline.input.name,)).fetchone()[0]
    assert files == 4                                       # 3 base files + 1 update
    before = pipeline.enriched()
    pipeline.deliver("provider_a.jsonl", delivery(pipeline), folder="updates_resent")   # same bytes, new folder
    capsys.readouterr()
    pipeline.run()
    log = capsys.readouterr().out
    assert conn.execute(count, (pipeline.input.name,)).fetchone()[0] == files, "a copy was landed twice"
    assert re.search(r"^land: 0 done", log, re.M)
    assert pipeline.enriched() == before
