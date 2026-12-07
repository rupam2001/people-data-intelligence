# a lost database connection (postgres restarted mid-run) is survived: src/db.py retry_db, used by the LLM cache
# (src/enrich/llm_client.py) and enrich's "done" mark. fake connections - no db.
# run: python -m pytest tests/test_reconnect.py -q

import functools

import psycopg
import pytest

import src.enrich.llm_client as llm_client
from src.db import retry_db


class FakeConn:
    """execute() raises `fail` the first `fails` times; a lost connection is marked broken like psycopg does"""

    def __init__(self, fails=0, fail=None, broken_after=True, name="conn"):
        self.fails, self.fail, self.broken_after, self.name = fails, fail, broken_after, name
        self.closed, self.broken, self.rows, self.commits = False, False, {}, 0

    def execute(self, sql, params=()):
        if self.broken:
            raise psycopg.OperationalError("the connection is lost")
        if "llm_calls" in sql:   # the cost ledger: not what these tests break (its commit isn't counted either)
            self.ledger_commit = True
            return None
        if self.fails:
            self.fails -= 1
            self.broken = self.broken_after
            raise self.fail
        if sql.startswith("SELECT"):
            row = self.rows.get(params[0])
            return type("Cur", (), {"fetchone": lambda s: (row,) if row else None})()
        self.rows.setdefault(params[0], params[4])  # INSERT ... ON CONFLICT DO NOTHING: key -> response
        return None

    def commit(self):
        if getattr(self, "ledger_commit", False):
            self.ledger_commit = False
            return
        self.commits += 1


def query(c):
    c.execute("SELECT 1", ("k",))
    return c.name


def shutdown():
    return psycopg.errors.AdminShutdown("terminating connection due to administrator command")


def test_reconnects_and_repeats_after_a_shutdown():
    old, new, waited = FakeConn(fails=1, fail=shutdown()), FakeConn(name="new"), []
    result, conn = retry_db("url", old, query, sleep=waited.append, reconnect=lambda url: new)
    assert (result, conn) == ("new", new) and waited == [2]


def test_keeps_trying_while_the_server_is_down():
    attempts = iter([psycopg.OperationalError("refused"), psycopg.OperationalError("refused"), FakeConn(name="up")])

    def reconnect(url):
        x = next(attempts)
        if isinstance(x, Exception):
            raise x
        return x

    waited = []
    result, _ = retry_db("url", FakeConn(fails=1, fail=shutdown()), query, sleep=waited.append,
                         reconnect=reconnect)
    assert result == "up" and waited == [2, 5, 10]


def test_gives_up_after_the_last_wait():
    with pytest.raises(psycopg.OperationalError):
        retry_db("url", FakeConn(fails=1, fail=shutdown()), lambda c: c.execute("SELECT 1", ("k",)), waits=(1, 1),
                 sleep=lambda s: None, reconnect=lambda url: FakeConn(fails=9, fail=shutdown()))


def test_other_errors_are_not_retried():
    reconnects = []
    with pytest.raises(psycopg.errors.UndefinedTable):  # a bad query, connection fine -> raise at once
        retry_db("url", FakeConn(fails=1, fail=psycopg.errors.UndefinedTable("no table"), broken_after=False),
                 lambda c: c.execute("SELECT 1", ("k",)), sleep=lambda s: None, reconnect=reconnects.append)
    assert reconnects == []


@pytest.fixture
def client(monkeypatch):
    calls = []

    def chat(settings, messages):
        calls.append(messages)
        return '{"r1": {"title": "Engineer"}}', {"prompt_tokens": 10, "completion_tokens": 5}

    monkeypatch.setattr(llm_client, "chat", chat)
    monkeypatch.setattr(llm_client, "llm_settings", lambda cfg, task: {"model": "m", "provider": "p"})
    new = FakeConn(name="new")
    monkeypatch.setattr(llm_client, "retry_db", functools.partial(retry_db, sleep=lambda s: None,
                                                                  reconnect=lambda url: new))
    return calls, new


def test_paid_answer_survives_the_db_going_down_while_saving(client):
    calls, new = client
    # lookup works, then the server goes down: the save hits a lost connection
    old = FakeConn()
    llm = llm_client.LLMClient({"metadata": {"url": "u"}}, old, "enrichment", "v1")
    orig = old.execute

    def execute(sql, params=()):
        if sql.startswith("INSERT"):
            old.broken = True
            raise shutdown()
        return orig(sql, params)
    old.execute = execute

    assert llm.ask_json([{"role": "user", "content": "hi"}]) == {"r1": {"title": "Engineer"}}
    assert len(calls) == 1                     # the model was asked once, not again after the reconnect
    assert llm.conn is new and len(new.rows) == 1 and new.commits == 1  # saved on the new connection
    assert llm.ask_json([{"role": "user", "content": "hi"}]) == {"r1": {"title": "Engineer"}}
    assert len(calls) == 1 and llm.cached == 1  # and the next run finds it in the cache


def test_cache_lookup_survives_a_restart(client):
    calls, new = client
    new.rows["x"] = None
    llm = llm_client.LLMClient({"metadata": {"url": "u"}}, FakeConn(fails=1, fail=shutdown()), "enrichment", "v1")
    llm.ask_json([{"role": "user", "content": "hi"}])
    assert llm.conn is new and len(calls) == 1
