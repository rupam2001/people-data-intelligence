# tests for the one run command (src/run.py) and its crawl step (src/pipeline/crawl.py): options, the order of
# steps, and when crawler mappings are approved. the crawler and the db are replaced by fakes.
# run: python -m pytest tests/test_run.py -q

import pytest

import src.pipeline.crawl as crawl
import src.run as run


@pytest.mark.parametrize("argv, expected", [
    ([], False),
    (["--crawler-approval-bypass"], True),
    (["--crawler-approval-bypass", "true"], True),
    (["--crawler-approval-bypass=true"], True),
    (["--crawler-approval-bypass=False"], False),
])
def test_approval_bypass_option(argv, expected):
    assert run.parse_args(["--input", "x"] + argv).crawler_approval_bypass is expected


def test_approval_bypass_rejects_other_values(capsys):
    with pytest.raises(SystemExit):
        run.parse_args(["--input", "x", "--crawler-approval-bypass=maybe"])


def test_defaults():
    a = run.parse_args(["--input", "x"])
    assert a.out == "out" and not a.skip_crawl and not a.allow_review


def test_crawl_runs_first_then_steps_in_order_then_export(monkeypatch, tmp_path):
    called = []
    fake = lambda name: (name, lambda cfg, a: called.append(name) or {"new": [], "skipped": [], "failed": []})  # noqa: E731
    monkeypatch.setattr(run, "CRAWL", fake("crawl"))
    monkeypatch.setattr(run, "STEPS", [fake(n) for n, _ in run.STEPS])
    monkeypatch.setattr(run, "load_config", lambda path=None: {})
    monkeypatch.setattr(run.freshness, "report", lambda cfg, dataset: [])  # no db
    run.main(["--input", str(tmp_path)])
    assert called[0] == "crawl" and called[-2:] == ["publish", "export"]
    called.clear()
    run.main(["--input", str(tmp_path), "--skip-crawl"])
    assert called[0] == "land"


def test_a_failed_step_stops_the_run(monkeypatch, tmp_path):
    called = []
    monkeypatch.setattr(run, "CRAWL", ("crawl", lambda cfg, a: {"new": [], "skipped": [], "failed": ["needs review"]}))
    monkeypatch.setattr(run, "STEPS", [("land", lambda cfg, a: called.append("land"))])
    monkeypatch.setattr(run, "load_config", lambda path=None: {})
    with pytest.raises(SystemExit, match="crawl failed"):
        run.main(["--input", str(tmp_path)])
    assert called == []


def test_missing_input_folder():
    with pytest.raises(SystemExit, match="not found"):
        run.main(["--input", "/no/such/folder"])


class FakeConn:
    def __init__(self, staged):
        self.staged, self.updates, self.runs = staged, [], 1

    def execute(self, sql, params=()):
        if sql.startswith("UPDATE"):
            self.updates.append((sql, list(params)))
            return type("Cur", (), {"rowcount": 2})()
        return type("Cur", (), {"fetchone": lambda s: (self.runs,)})()

    def commit(self):
        pass


@pytest.fixture
def fake_crawler(monkeypatch):
    def setup(staged=None, mappings=None):
        conn = FakeConn(staged)
        seen = {"commit": 0}
        monkeypatch.setattr(crawl.C, "db_connect", lambda cfg: conn)
        monkeypatch.setattr(crawl.C, "cmd_crawl", lambda args, cfg: None)
        monkeypatch.setattr(crawl.C, "latest_staged_run", lambda c, d: conn.staged)

        def commit(args, cfg):
            seen["commit"] += 1
            conn.staged = None
        monkeypatch.setattr(crawl.C, "cmd_commit", commit)

        def check(cfg, folder, allow_review=False):  # needs_review is gone once something approved it
            approved = any("needs_review" in sql for sql, _ in conn.updates)
            return "ds", {p: "ok" if s == "ok" or approved else s for p, s in (mappings or {"provider_a": "ok"}).items()}
        monkeypatch.setattr(crawl, "check_mappings", check)
        return conn, seen
    return setup


def test_without_bypass_a_staged_run_stops(fake_crawler, tmp_path):
    conn, seen = fake_crawler(staged=7)
    res = crawl.run({}, tmp_path)
    assert res["failed"] and "staged" in res["failed"][0] and "--crawler-approval-bypass" in res["failed"][0]
    assert conn.updates == [] and seen["commit"] == 0  # nothing approved behind a person's back


def test_without_bypass_needs_review_stops(fake_crawler, tmp_path):
    conn, _ = fake_crawler(mappings={"provider_a": "ok", "provider_b": "needs review: designation"})
    res = crawl.run({}, tmp_path)
    assert len(res["failed"]) == 1 and res["failed"][0].startswith("provider_b")
    assert conn.updates == []


def test_bypass_approves_needs_review_and_commits_staged(fake_crawler, tmp_path):
    conn, seen = fake_crawler(staged=7, mappings={"provider_b": "needs review: designation"})
    res = crawl.run({}, tmp_path, approval_bypass=True)
    assert res["failed"] == [] and seen["commit"] == 1
    staging, committed = conn.updates
    assert "column_mappings_staging" in staging[0] and staging[1][-1] == 7
    assert "metadata.column_mappings " in committed[0] and committed[1][-1] == tmp_path.resolve().name
    for sql, params in conn.updates:  # only needs_review columns, marked as automatic
        assert "status='needs_review'" in sql and params[0] == crawl.BYPASS_BY


def test_bypass_without_staged_run(fake_crawler, tmp_path):
    conn, seen = fake_crawler()
    assert crawl.run({}, tmp_path, approval_bypass=True)["failed"] == []
    assert seen["commit"] == 0 and len(conn.updates) == 1
