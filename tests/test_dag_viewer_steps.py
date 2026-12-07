# "Run this step" in the DAG viewer: one step at a time, in the background, the same code as python run.py, with
# its log. on a throwaway postgres + temp folders (tests/conftest.py).
import time

import pytest
from fastapi import HTTPException


@pytest.fixture(scope="module")
def viewer(pipeline, tmp_path_factory):
    pipeline.run()
    from src.dag_viewer import Viewer
    v = Viewer(pipeline.cfg())
    v.export_dir = tmp_path_factory.mktemp("export")      # never the project's own out/
    return v


def wait(viewer, seconds=120):
    end = time.time() + seconds
    while viewer.job_view()["state"] == "running":
        assert time.time() < end, "the step didn't finish"
        time.sleep(0.1)
    return viewer.job_view()


def test_a_step_runs_and_its_log_is_kept(viewer, pipeline):
    first = viewer.start_step(pipeline.input.name, "normalize")
    assert first["state"] == "running" and first["step"] == "normalize"
    j = wait(viewer)
    assert j["state"] == "done" and any("normalize: 0 done" in line for line in j["log"])   # already up to date
    assert viewer.job_view(since=j["lines"])["log"] == []                                   # polling from the end


def test_redo_does_the_work_again(viewer, pipeline):
    viewer.start_step(pipeline.input.name, "merge", redo=True)
    j = wait(viewer)
    assert j["state"] == "done" and j["redo"] and any("merge: 3 done" in line for line in j["log"])


def test_land_finds_the_input_folder_and_export_writes_files(viewer, pipeline):
    viewer.start_step(pipeline.input.name, "land")
    assert wait(viewer)["state"] == "done"                  # nothing new, but it found and read the folder
    viewer.start_step(pipeline.input.name, "export")
    j = wait(viewer)
    assert j["state"] == "done" and any("files written to" in line for line in j["log"])
    assert (viewer.export_dir / pipeline.input.name / "matches.csv").exists()


def test_one_step_at_a_time_and_only_real_steps(viewer, pipeline):
    with pytest.raises(HTTPException) as e:
        viewer.start_step(pipeline.input.name, "review queue")
    assert e.value.status_code == 400
    viewer.start_step(pipeline.input.name, "profiles", redo=True)
    with pytest.raises(HTTPException) as e:
        viewer.start_step(pipeline.input.name, "clean")         # profiles is still running
    assert e.value.status_code == 409
    assert wait(viewer)["state"] == "done"


def test_a_failing_step_says_why(viewer, pipeline, monkeypatch):
    from src.pipeline import resolve

    def broken(*a, **k):
        raise RuntimeError("matcher file is corrupt")
    monkeypatch.setattr(resolve, "run", broken)
    viewer.start_step(pipeline.input.name, "resolve")
    j = wait(viewer)
    assert j["state"] == "failed" and any("matcher file is corrupt" in line for line in j["log"])


# "New dataset…": a folder the viewer hasn't seen -> crawl -> ... -> export, like python run.py --input <folder>
def test_add_a_new_dataset_from_its_folder(viewer, pipeline, tmp_path):
    import shutil
    folder = tmp_path / "new_delivery"
    shutil.copytree(pipeline.input, folder)
    j = viewer.add_dataset(str(folder), approve=True, run_all=True)
    assert j["dataset"] == "new_delivery" and j["steps"][0] == "crawl" and j["steps"][-1] == "export"
    assert set(j["providers"]) == {"provider_a", "provider_b", "provider_c"}
    j = wait(viewer, seconds=300)
    assert j["state"] == "done", j["log"][-15:]
    assert "new_delivery" in viewer.datasets()
    assert (viewer.export_dir / "new_delivery" / "matches.csv").exists()
    assert viewer.input_folder("new_delivery") == str(folder.resolve())   # later single steps find the folder
    with pytest.raises(HTTPException) as e:                                 # already there: pick it in the list
        viewer.add_dataset(str(folder))
    assert e.value.status_code == 409
    viewer.delete("new_delivery", confirm="new_delivery")


def test_add_dataset_crawl_only(viewer, pipeline, tmp_path):
    import shutil
    folder = tmp_path / "crawl_only"
    shutil.copytree(pipeline.input, folder)
    j = viewer.add_dataset(str(folder), approve=True, run_all=False)
    assert j["steps"] == ["crawl"]
    assert wait(viewer)["state"] == "done" and "crawl_only" in viewer.datasets()
    viewer.delete("crawl_only", confirm="crawl_only")


@pytest.mark.parametrize("make, message", [
    (lambda p: str(p / "missing"), "not a folder"),
    (lambda p: str(p), "no provider files"),
    (lambda p: "", "give the folder"),
])
def test_add_dataset_explains_a_wrong_folder(viewer, tmp_path, make, message):
    (tmp_path / "notes.txt").write_text("not data")
    with pytest.raises(HTTPException) as e:
        viewer.add_dataset(make(tmp_path))
    assert e.value.status_code == 400 and message in e.value.detail


def test_add_dataset_rejects_a_name_unsafe_as_a_dataset(viewer, tmp_path):
    folder = tmp_path / "my delivery"
    folder.mkdir()
    (folder / "provider_a.jsonl").write_text('{"record_id": "1"}\n')
    with pytest.raises(HTTPException) as e:
        viewer.add_dataset(str(folder))
    assert e.value.status_code == 400 and "letters, digits" in e.value.detail


def test_viewer_opens_on_a_brand_new_database(tmp_path):
    """a fresh clone opens the viewer before any run: no tables yet. it creates them instead of a 500"""
    import pgserver

    from src.dag_viewer import Viewer
    srv = pgserver.get_server(tmp_path / "pg", cleanup_mode="delete")
    try:
        uri = srv.get_uri()
        cfg = {"metadata": {"type": "postgres", "url": uri}, "destination": {"type": "postgres", "url": uri,
               "schema": "serving"}, "staging": {"type": "local", "local_dir": str(tmp_path / "stage")}}
        v = Viewer(cfg)
        assert v.datasets() == []
        v.meta.close()
        v.dest.conn.close()
    finally:
        srv.cleanup()


# ------------------------------------------------------------------ a step's options (its command-line flags)

def test_options_become_the_steps_arguments_and_its_command(viewer, pipeline, monkeypatch):
    from src.pipeline import merge
    seen = {}

    def fake_run(cfg, folder, **kw):
        seen.update(kw)
        return {"new": [], "skipped": [folder], "failed": []}
    monkeypatch.setattr(merge, "run", fake_run)
    j = viewer.start_step(pipeline.input.name, "merge", options={"--redo": True, "--provider": "provider_b"})
    assert j["command"].endswith(f"python -m src.pipeline.merge {pipeline.input.name} --redo --provider provider_b")
    assert wait(viewer)["state"] == "done"
    assert seen == {"redo": True, "provider": "provider_b"}


def test_enrich_options_and_the_llm_env_are_set_only_for_the_job(viewer, pipeline, monkeypatch):
    import os

    from src.pipeline import enrich
    seen = {}

    def fake_run(cfg, folder, **kw):
        seen.update(kw, no_llm=os.getenv("PDI_NO_LLM"), budget=os.getenv("LLM_BUDGET_USD"))
        return {"new": [], "skipped": [folder], "failed": []}
    monkeypatch.setattr(enrich, "run", fake_run)
    monkeypatch.delenv("PDI_NO_LLM", raising=False)
    monkeypatch.delenv("LLM_BUDGET_USD", raising=False)
    viewer.start_step(pipeline.input.name, "enrich",
                      options={"--max-enrich": 50, "--cache": "false", "--no-llm": True, "--budget": 0.25})
    assert wait(viewer)["state"] == "done"
    assert seen == {"max_enrich": 50, "cache": False, "no_llm": "1", "budget": "0.25"}
    assert os.getenv("PDI_NO_LLM") is None and os.getenv("LLM_BUDGET_USD") is None   # put back afterwards


def test_export_out_option(viewer, pipeline, tmp_path):
    viewer.start_step(pipeline.input.name, "export", options={"--out": str(tmp_path / "elsewhere")})
    assert wait(viewer)["state"] == "done"
    assert (tmp_path / "elsewhere" / "matches.csv").exists()


@pytest.mark.parametrize("step, options, message", [
    ("merge", {"--limit": 5}, "no option '--limit'"),                  # an enrich flag on merge
    ("enrich", {"--max-enrich": -1}, "0 or more"),
    ("enrich", {"--max-enrich": "ten"}, "--max-enrich"),
    ("enrich", {"--cache": "maybe"}, "one of true, false"),
    ("resolve", {"--method": "llm"}, "one of model, rules"),
    ("clean", {"--provider": "a; rm -rf /"}, "letters, digits"),
    ("clean", {"--engine": "os.system"}, "--engine"),
    ("enrich", {"--budget": "free"}, "--budget"),
    ("profiles", {"--redo": "yes"}, "true or false"),
])
def test_wrong_options_are_refused_before_anything_runs(viewer, pipeline, step, options, message):
    with pytest.raises(HTTPException) as e:
        viewer.start_step(pipeline.input.name, step, options=options)
    assert e.value.status_code == 400 and message in e.value.detail
    assert viewer.job_view()["state"] != "running"


def test_every_step_offers_its_options_to_the_page():
    from src.dag_viewer import RUNNABLE, options_view
    v = options_view()
    assert set(v["steps"]) == set(RUNNABLE)
    flags = {o["flag"] for o in v["steps"]["enrich"]}
    assert {"--redo", "--max-enrich", "--budget", "--no-llm", "--cache"} <= flags
    assert {o["flag"] for o in v["pipeline"]} >= {"--crawler-approval-bypass", "--max-enrich", "--no-llm"}


def test_step_options_match_the_steps_own_command_line():
    """every flag offered is a real flag of that step's command (or run.py's --no-llm / --budget)"""
    import contextlib
    import importlib
    import io
    import sys

    from src.dag_viewer import STEP_OPTIONS
    for step, opts in STEP_OPTIONS.items():
        mod = importlib.import_module("src.export_local" if step == "export" else f"src.pipeline.{step}")
        buf = io.StringIO()
        old = sys.argv
        sys.argv = [step, "--help"]
        try:
            with contextlib.redirect_stdout(buf), pytest.raises(SystemExit):
                mod.main()
        finally:
            sys.argv = old
        for flag, kind, _, _ in opts:
            if kind not in ("env", "envfloat") or step == "enrich" and flag == "--budget":
                assert flag in buf.getvalue(), f"{step} has no {flag}"


# ------------------------------------------------------------------ deciding review items from the page

def first_item(viewer, pipeline, kind):
    r = viewer.review_items(pipeline.input.name, "pending", kind, None, 0, 200)
    return r, next((i for i in r["items"] if i["kind"] == kind), None)


def test_review_list_and_one_item_with_its_record(viewer, pipeline):
    r, item = first_item(viewer, pipeline, "value")
    assert r["total"] > 0 and item and r["pending_by_reason"]
    it = viewer.review_item(item["id"])
    assert it["dataset"] == pipeline.input.name and it["record"]            # what the reviewer needs to decide
    assert "@" not in str(it["record_text"] or "") or "***" in str(it["record_text"])   # contacts masked


def test_review_accept_reopen_and_the_rules_of_review_py(viewer, pipeline):
    _, item = first_item(viewer, pipeline, "value")
    with pytest.raises(HTTPException) as e:
        viewer.review_decide(item["id"], "accept", by="")                   # who decides is recorded
    assert e.value.status_code == 400 and "who decides" in e.value.detail
    with pytest.raises(HTTPException) as e:
        viewer.review_decide(item["id"], "same", by="tester")               # a pair action on a value
    assert e.value.status_code == 400
    it = viewer.review_decide(item["id"], "accept", by="tester", note="looks right")
    assert it["status"] == "accepted" and it["reviewed_by"] == "tester" and it["needs_apply"]
    with pytest.raises(HTTPException) as e:
        viewer.review_decide(item["id"], "reject", by="tester")             # decided: reopen first
    assert "reopen it first" in e.value.detail
    it = viewer.review_decide(item["id"], "reopen", by="tester")
    assert it["status"] == "pending" and [h["event"] for h in it["history"]][-2:] == ["accepted", "reopened"]
    it = viewer.review_decide(item["id"], "note", by="tester", note="check the resume")
    assert it["note"] == "check the resume" and it["status"] == "pending"


def test_review_edit_needs_a_quote_from_the_record(viewer, pipeline):
    _, item = first_item(viewer, pipeline, "value")
    with pytest.raises(HTTPException) as e:
        viewer.review_decide(item["id"], "edit", by="tester", value="Pune", quote="words nobody ever wrote here")
    assert e.value.status_code == 400 and "isn't in the record" in e.value.detail
    with pytest.raises(HTTPException) as e:
        viewer.review_decide(item["id"], "edit", by="tester", value="")
    assert "give the right value" in e.value.detail


def test_review_pair_same_or_different_then_apply(viewer, pipeline):
    _, pair = first_item(viewer, pipeline, "match")
    if pair is None:
        pytest.skip("the test data raised no unsure pairs")
    it = viewer.review_item(pair["id"])
    assert len(it["records"]) == 2 and all("@" not in str(r["email"] or "") or "*" in str(r["email"])
                                           for r in it["records"])
    it = viewer.review_decide(pair["id"], "different", by="tester")
    assert it["status"] == "different" and it["needs_apply"]
    done = viewer.review_items(pipeline.input.name, "decided", None, None, 0, 50)
    assert any(i["id"] == pair["id"] for i in done["items"])
    viewer.apply_review(pipeline.input.name)                                # a background job now
    assert wait(viewer, 300)["state"] == "done"
    assert viewer.review_item(pair["id"])["needs_apply"] is False


# ------------------------------------------------------------------ decisions -> the output: step by step or all

def waiting_for(viewer, pipeline, item_id):
    p = viewer.decision_progress(pipeline.input.name)
    return p, next((w["waiting_for"] for w in p["waiting"] if w["id"] == item_id), None)


def test_a_decision_shows_which_step_must_run_next_one_by_one(viewer, pipeline):
    name = pipeline.input.name
    _, item = first_item(viewer, pipeline, "value")
    viewer.review_decide(item["id"], "reject", by="tester")
    p, stage = waiting_for(viewer, pipeline, item["id"])
    assert stage == "enrich" and p["next"] == "enrich"
    assert next(s for s in p["steps"] if s["step"] == "enrich")["why"].endswith("value decision(s) to apply")
    seen = []
    for step in ["enrich", "normalize", "resolve", "profiles", "embed", "publish", "export"]:
        viewer.start_step(name, step)                                       # the person runs them one by one
        assert wait(viewer, 300)["state"] == "done", step
        p, stage = waiting_for(viewer, pipeline, item["id"])
        seen.append(stage)
    assert seen == ["normalize", "resolve", "profiles", "embed", "publish", "export", None]
    assert p["next"] is None and not any(s["behind"] for s in p["steps"])
    rows = (viewer.export_dir / name / "enriched.jsonl").read_text()
    assert item["record_id"] in rows                                         # the files were written again
    with pytest.raises(HTTPException) as e:
        viewer.apply_review(name)                                           # nothing left to apply
    assert e.value.status_code == 400 and "nothing to apply" in e.value.detail


def test_apply_all_runs_from_the_first_step_behind_through_export(viewer, pipeline):
    name = pipeline.input.name
    _, item = first_item(viewer, pipeline, "value")
    viewer.review_decide(item["id"], "accept", by="tester")
    j = viewer.apply_review(name)
    assert j["steps"] == ["enrich", "normalize", "resolve", "profiles", "embed", "publish", "export"]
    assert "src.review apply" in j["command"]
    assert wait(viewer, 300)["state"] == "done"
    p, stage = waiting_for(viewer, pipeline, item["id"])
    assert stage is None and p["next"] is None


def test_a_reopen_also_has_to_reach_the_output(viewer, pipeline):
    _, item = first_item(viewer, pipeline, "value")
    viewer.review_decide(item["id"], "accept", by="tester")
    viewer.apply_review(pipeline.input.name)
    assert wait(viewer, 300)["state"] == "done"
    viewer.review_decide(item["id"], "reopen", by="tester")                 # undoing it changes the output too
    _, stage = waiting_for(viewer, pipeline, item["id"])
    assert stage == "enrich"


# ------------------------------------------------------------------ deleting the dataset (last: it removes it)

def test_delete_shows_the_plan_and_needs_the_name(viewer, pipeline):
    name = pipeline.input.name
    plan = viewer.delete_plan(name)
    whats = " ".join(i["what"] for i in plan["items"])
    assert plan["total"] > 0 and "serving.matches" in whats and "raw_files" in whats and "land" in whats
    with pytest.raises(HTTPException) as e:
        viewer.delete(name, confirm="yes")                       # the name, not "yes"
    assert e.value.status_code == 400
    viewer.start_step(name, "profiles", redo=True)
    with pytest.raises(HTTPException) as e:
        viewer.delete(name, confirm=name)                        # not while a step writes to it
    assert e.value.status_code == 409
    wait(viewer)
    assert name in viewer.datasets()


def test_delete_removes_the_dataset(viewer, pipeline):
    name = pipeline.input.name
    out = viewer.delete(name, confirm=name)
    assert out["deleted"] and any(f"deleted {name}" in line for line in out["log"])
    assert name not in viewer.datasets()
    assert viewer.delete_plan(name)["total"] == 0
    assert viewer.job_view()["state"] == "none"                  # its old log is gone too
