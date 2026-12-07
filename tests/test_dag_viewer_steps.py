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
