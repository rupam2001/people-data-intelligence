# python run.py --delete <dataset>: the dataset disappears from every storage, nothing else does, and the next run
# starts from zero. on a throwaway postgres + temp folders (tests/conftest.py), never docker.
import pytest

from src import purge


def stored(pipeline):
    """{what: count} for the pipeline's dataset in every storage"""
    cfg = pipeline.cfg()
    return {what: n for what, n, _ in purge.plan(cfg, pipeline.input.name)}


@pytest.fixture(scope="module")
def ran(pipeline):
    pipeline.run()
    from src import review
    from src.db import get_conn
    conn = get_conn(pipeline.cfg())
    review.decide(conn, review.find(conn, pipeline.input.name, kind="value")[0]["id"], "accept", "tester")   # a decision too
    conn.commit()
    return pipeline


def test_dry_run_and_no_answer_delete_nothing(ran, monkeypatch):
    before = stored(ran)
    assert sum(before.values()) > 0 and all(before[k] for k in before if "raw_files" in k or ".matches" in k)
    from src import run
    run.main(["--delete", ran.input.name, "--dry-run", "--local", "--config", str(ran.config)])
    monkeypatch.setattr("sys.stdin.isatty", lambda: False)
    with pytest.raises(SystemExit, match="--yes"):          # a script without --yes: refused
        run.main(["--delete", ran.input.name, "--local", "--config", str(ran.config)])
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    with pytest.raises(SystemExit, match="not deleted"):    # a person who types something else
        purge.purge(ran.cfg(), ran.input.name, ask=lambda q: "no")
    assert stored(ran) == before


def test_delete_removes_it_everywhere_and_keeps_the_rest(ran):
    other = ran.cfg()
    from src.db import get_conn
    conn = get_conn(other)
    conn.execute("INSERT INTO raw_files (dataset, provider, delivery, file_name, sha256, size_bytes, stored_at) "
                 "VALUES ('another_dataset', 'provider_a', 'base', 'x.jsonl', 'abc', 1, 'x')")
    conn.commit()
    from src import run
    run.main(["--delete", ran.input.name, "--yes", "--local", "--config", str(ran.config)])
    assert all(n == 0 for n in stored(ran).values()), stored(ran)
    assert not (ran.tmp / "raw" / ran.input.name).exists()            # raw copies and their folder
    assert conn.execute("SELECT count(*) FROM raw_files WHERE dataset='another_dataset'").fetchone()[0] == 1
    conn.commit()
    assert ran.input.is_dir() and (ran.out / "matches.csv").is_file()  # input + exported files are not ours


def test_the_next_run_starts_from_zero(ran, capsys):
    capsys.readouterr()
    ran.run()
    log = capsys.readouterr().out
    for step in ("land", "clean", "merge", "enrich", "normalize", "resolve", "profiles", "publish"):
        assert f"\n{step}: 0 done" not in log, f"{step} thought it was already done"
    assert "crawl: 1 done" in log
    assert len(ran.matches()) == 74
