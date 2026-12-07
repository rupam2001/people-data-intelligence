# tests for the DAG viewer (src/dag_viewer.py) with a fake staging store - no db needed.
# run: python -m pytest tests/test_dag_viewer.py -q

import threading
from datetime import datetime

import psycopg
import pytest
from fastapi import HTTPException

import src.dag_viewer as dv


class FakeStage:
    def parts(self, step=None, dataset=None):
        rows = [("clean", "ds", "provider_a", "abc123", 2), ("dead_letter", "ds", "provider_a", "clean-7", 1)]
        return [r for r in rows if step in (None, r[0])]

    def read_part(self, step, dataset, provider, part):
        return [{"name": "Asha", "skills": ["Java", "SQL"]}, {"name": "Ravi", "skills": [], "extra": 3}]


def viewer():
    v = object.__new__(dv.Viewer)  # skip __init__: no db connections
    v.lock, v.stage = threading.Lock(), FakeStage()
    return v


def test_table_columns_filter_and_paging():
    rows = [{"a": 1, "search_doc": "x"}, {"a": 2, "b": ["p", "q"]}, {"a": 3, "b": None}]
    t = dv.table(rows, q="q", offset=0, limit=10)
    assert t["columns"] == ["a", "b"] and t["total"] == 3 and t["matched"] == 1 and t["rows"] == [[2, "p, q"]]
    assert dv.table(rows, offset=2, limit=5)["rows"] == [[3, None]]


def test_cell():
    assert dv.cell(datetime(2026, 1, 2, 3, 4, 5)) == "2026-01-02 03:04:05"
    assert dv.cell(["a", None]) == "a, " and dv.cell(None) is None and dv.cell(2.5) == 2.5


def test_only_listed_staging_parts_can_be_read():
    v = viewer()
    assert len(v.rows("ds", "clean", "clean/provider_a/abc123")) == 2
    for node, output in [("clean", "clean/provider_a/../../etc"), ("clean", "merge/provider_a/abc123"),
                         ("merge", "clean/provider_a/abc123"), ("nope", "clean/provider_a/abc123")]:
        with pytest.raises(HTTPException):
            v.rows("ds", node, output)


def test_graph_is_a_dag_over_known_nodes():
    names = {n[0] for n in dv.NODES}
    assert all(a in names and b in names for a, b, _ in dv.EDGES)
    order = [n[0] for n in dv.NODES]
    assert all(order.index(a) < order.index(b) for a, b, _ in dv.EDGES)  # every edge points forward: no cycles


class FakeDest:
    def matches(self, dataset):
        return [dict(provider="provider_a", record_id="A1", person_id="P-1", method="model", score=0.9)]

    def enriched_fields(self, dataset):
        return [dict(provider="provider_a", record_id="A1", field="city", value="Pune", normalized_value="Pune",
                     source_text="Pune", method="source", confidence=1.0, model="source",
                     prompt_version="column_mapping", status="ok"),
                dict(provider="provider_a", record_id="A1", field="company", value=None, normalized_value=None,
                     source_text="Acme", method="llm", confidence=0.8, model="m", prompt_version="p",
                     status="unsupported")]


def test_export_node_shows_the_two_files():
    assert ("publish", "export", False) in dv.EDGES
    v = viewer()
    v.dest = FakeDest()
    assert v.rows("ds", "export", "matches.csv") == [{"provider": "provider_a", "record_id": "A1", "person_id": "P-1"}]
    (line,) = v.rows("ds", "export", "enriched.jsonl")
    assert line["city"] == "Pune" and line["company"] is None and line["unsupported"] == ["company"]
    assert line["seniority"] == "unknown" and line["skills"] == []
    with pytest.raises(HTTPException):
        v.rows("ds", "export", "other.csv")


class FailingConn:
    """like psycopg: after an error the transaction is aborted until rollback()"""

    def __init__(self, error):
        self.error, self.aborted, self.rollbacks = error, False, 0

    def execute(self, sql, params=()):
        if self.aborted:
            raise psycopg.errors.InFailedSqlTransaction("current transaction is aborted")
        if "missing_table" in sql:
            self.aborted = True
            raise self.error
        return type("Cur", (), {"description": [type("D", (), {"name": "n"})()], "fetchall": lambda s: [(7,)]})()

    def rollback(self):
        self.aborted, self.rollbacks = False, self.rollbacks + 1

    def commit(self):
        pass


def test_a_failed_query_does_not_break_the_next_ones():
    v, conn = viewer(), FailingConn(psycopg.errors.SyntaxError("bad"))
    with pytest.raises(psycopg.errors.SyntaxError):
        v.query(conn, "SELECT * FROM missing_table", ())
    assert conn.rollbacks == 1 and v.query(conn, "SELECT 1", ()) == [{"n": 7}]


def test_an_output_whose_table_does_not_exist_yet_is_empty():
    v, conn = viewer(), FailingConn(psycopg.errors.UndefinedTable("no provider_freshness"))
    assert v.table_rows(conn, "SELECT * FROM missing_table", ()) == []
    assert v.query(conn, "SELECT 1", ()) == [{"n": 7}]  # and the connection still works


def test_every_node_has_an_about_box():
    for name, *_ in dv.NODES:
        d = dv.NODE_DETAILS.get(name)
        assert d and d["reads"] and d["writes"] and d["command"] and d["how"], name
        assert all(isinstance(t, str) and t for t in d["how"]), name
    assert set(dv.NODE_DETAILS) == {n[0] for n in dv.NODES}  # no description for a node that doesn't exist
