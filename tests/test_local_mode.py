# local mode (src/config.py): no docker - postgres from the pgserver pip package + local folders.
# the last test starts a real local postgres in a temp folder (a second or two) and creates every table in it.
# run: python -m pytest tests/test_local_mode.py -q

import importlib.util

import pytest

import src.config as config
from src.db import connect, ensure_schema


@pytest.fixture
def clean_env(monkeypatch):
    for env in (config.LOCAL_ENV, "DATABASE_URL", "METADATA_DATABASE_URL", "STAGING_DATABASE_URL",
                "DESTINATION_DATABASE_URL"):
        monkeypatch.delenv(env, raising=False)


def test_local_mode_switch(clean_env, monkeypatch):
    assert not config.local_mode()
    config.use_local(False)
    assert not config.local_mode()
    config.use_local(True)
    assert config.local_mode()
    monkeypatch.setenv(config.LOCAL_ENV, "no")
    assert not config.local_mode()


def test_apply_local_points_everything_at_local(clean_env):
    cfg = {"metadata": {"type": "postgres", "url": "postgresql://docker:5433/x"},
           "staging": {"type": "minio", "bucket": "stage"}, "destination": {"type": "postgres"},
           "land": {"store": "s3", "local_dir": "out/raw"}}
    uri = "postgresql://postgres:@/postgres?host=/tmp/pg"
    config.apply_local(cfg, uri)
    assert all(cfg[r]["url"] == uri for r in ("metadata", "staging", "destination"))
    assert cfg["staging"]["type"] == "local" and cfg["staging"]["local_dir"] == "out/stage"
    assert cfg["land"]["store"] == "local" and cfg["local_mode"]
    import os
    assert os.environ["DATABASE_URL"] == os.environ["METADATA_DATABASE_URL"] == uri  # the crawler reads these


def test_load_config_untouched_without_local(clean_env):
    cfg = config.load_config()
    assert "local_mode" not in cfg
    assert not cfg["metadata"]["url"].endswith("/postgres?host=")  # still the configured server, nothing started


@pytest.mark.skipif(importlib.util.find_spec("pgserver") is None, reason="pgserver not installed")
def test_real_local_postgres_has_every_table(tmp_path, clean_env):
    import pgserver

    from src.crawler.crawler import db_connect
    from src.destination import PgDestination

    srv = pgserver.get_server(tmp_path / "pg", cleanup_mode="delete")
    try:
        uri = srv.get_uri()
        conn = connect(uri)
        ensure_schema(conn)                                  # metadata tables
        db_connect({"metadata": {"url": uri}}).close()       # crawler tables (metadata.*)
        dest = PgDestination(uri, "serving")                 # serving.* + pgvector
        dest.publish("ds", [], [], [], [dict(dataset="ds", provider="provider_a", record_id="A1", person_id="P-1",
                                             method="model", score=None, raw_file_id=1, row_no=1)], [])
        assert dest.matches("ds")[0]["person_id"] == "P-1"
        tables = {r[0] for r in conn.execute("SELECT table_schema || '.' || table_name FROM information_schema.tables "
                                             "WHERE table_schema IN ('public', 'metadata', 'serving')").fetchall()}
        assert {"public.raw_files", "public.llm_cache", "metadata.column_mappings", "serving.persons",
                "serving.person_embeddings", "serving.matches", "serving.enriched_fields"} <= tables
        assert conn.execute("SELECT '[1,0]'::vector <=> '[1,0]'::vector").fetchone()[0] == 0
        conn.close()
        dest.conn.close()
    finally:
        srv.cleanup()


def test_dead_processes_are_forgotten(tmp_path):
    import json
    import os

    (tmp_path / ".handle_pids.json").write_text(json.dumps([os.getpid(), 999999999]))
    config.forget_dead_users(tmp_path)
    assert json.loads((tmp_path / ".handle_pids.json").read_text()) == [os.getpid()]
    config.forget_dead_users(tmp_path / "missing")  # no server yet: nothing to do


def test_local_postgres_starts_in_a_fresh_clone_without_out(tmp_path, monkeypatch):
    """out/ is git-ignored, so a fresh clone has no parent folder for out/pg: pgserver refuses that"""
    import sys
    import types

    seen = {}

    def get_server(pg_dir, cleanup_mode):
        seen["parent_exists"] = pg_dir.parent.is_dir() if hasattr(pg_dir, "parent") else None
        return types.SimpleNamespace(get_uri=lambda: "postgresql://fake")

    monkeypatch.setitem(sys.modules, "pgserver", types.SimpleNamespace(get_server=get_server))
    monkeypatch.setattr(config, "_local_uri", None)
    pg_dir = tmp_path / "fresh_clone" / "out" / "pg"
    assert config.start_local_postgres(pg_dir) == "postgresql://fake"
    assert seen["parent_exists"] and pg_dir.parent.is_dir()
