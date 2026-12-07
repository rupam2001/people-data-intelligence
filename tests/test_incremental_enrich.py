# enrich does only what changed: unchanged records keep last run's rows; new / changed records, a model or prompt
# change, text-rule reads once an LLM is available, and forced records (review decisions) are enriched again.
import pytest

from src.enrich import extractor
from src.pipeline import enrich as step

CFG = {"llm": {}, "enrich": {"batch_size": 5}, "metadata": {"url": ""}}
TEXT = "Spoke to Manish Das today. Currently Tech Lead @ Orbitron Labs, Hyderabad."


def rec(i, text=TEXT, h=None):
    return {"record_id": f"c{i}", "profile_text": text, "content_hash": h or f"h{i}", "raw_file_id": 1, "row_no": i}


class World:
    """the merge output, the enrich output (kept between runs) and a fake LLM that says which records it saw"""

    def __init__(self, monkeypatch, records):
        self.merge = {"provider_c": records}
        self.enrich, self.index, self.asked, self.model = {}, {}, [], "m1"
        world = self

        class Store:
            def read_part(self, s, d, prov, part):
                src = {"merge": world.merge, "enrich": world.enrich, "enrich_index": world.index}[s]
                return [dict(r) for r in src.get(prov, [])]

            def write(self, s, d, prov, part, rows):
                {"enrich": world.enrich, "enrich_index": world.index}[s][prov] = rows

        class LLM:
            conn, calls, cached, tokens_in, tokens_out, cost, provider = None, 0, 0, 0, 0, 0.0, "fake"

            def __init__(self, *a, **k):
                self.model = world.model

            def ask_json(self, messages):
                ids = [l.split('"')[1] for l in messages[1]["content"].splitlines() if l.startswith("<record")]
                world.asked += [1] * len(ids)
                return {i: {"company": {"value": "Orbitron Labs", "source_text": "Tech Lead @ Orbitron Labs"}}
                        for i in ids}

        self.llm_on = True
        files = {"provider_c": [{"file_id": 1, "merged_at": 2, "enriched_at": None}]}
        self.files = files
        monkeypatch.setattr(step, "get_conn", lambda cfg: None)
        monkeypatch.setattr(step, "ensure_schema", lambda conn: None)
        monkeypatch.setattr(step, "open_datastore", lambda cfg: Store())
        monkeypatch.setattr(step, "open_deadletter_store", lambda cfg: None)
        monkeypatch.setattr(step, "provider_files", lambda conn, d, p: files)
        monkeypatch.setattr(step, "record_file_result", lambda *a: None)
        monkeypatch.setattr(step, "record_file_failure", lambda *a: pytest.fail(str(a[-1])))
        monkeypatch.setattr(step, "retry_db", lambda url, conn, fn, what: (None, conn))
        monkeypatch.setattr(extractor, "LLMClient", LLM)
        monkeypatch.setattr(extractor, "llm_or_none", lambda cfg, task: (
            ({"provider": "fake", "model": world.model}, None) if world.llm_on else (None, "no key")))

    def run(self, **kw):
        self.asked = []
        res = step.run(CFG, "ds", **kw)
        for f in self.files["provider_c"]:
            f["enriched_at"] = 3                       # what the real step sets in raw_files
        return res["files"][0] if res["files"] else {"skipped": res["skipped"]}


def test_second_run_enriches_nothing(monkeypatch):
    w = World(monkeypatch, [rec(i) for i in range(7)])
    first = w.run()
    assert first["enriched"] == 7 and len(w.asked) == 7
    assert all(r["input_hash"] and r["enriched_with"] == "fake:m1|extract_v1" for r in w.enrich["provider_c"])
    assert len(w.index["provider_c"]) == 7
    assert w.run() == {"skipped": ["provider_c"]} and w.asked == []          # nothing changed: nothing done


def test_only_the_changed_record_is_enriched(monkeypatch):
    w = World(monkeypatch, [rec(i) for i in range(7)])
    w.run()
    before = {r["record_id"] for r in w.enrich["provider_c"]}
    w.merge["provider_c"][3] = rec(3, TEXT.replace("Hyderabad", "Pune"), h="h3-new")   # an update delivery
    w.merge["provider_c"].append(rec(9))                                                # and a new record
    w.files["provider_c"][0]["merged_at"] = 4
    f = w.run()
    assert (f["enriched"], f["kept"]) == (2, 6) and f["why"] == {"unchanged": 6, "changed": 1, "new": 1}
    assert len(w.asked) == 2
    assert {r["record_id"] for r in w.enrich["provider_c"]} == before | {"c9"}       # nothing lost


def test_model_change_redoes_only_what_the_llm_read(monkeypatch):
    w = World(monkeypatch, [rec(i) for i in range(5)] + [rec(i, text="") for i in range(5, 8)])  # 3 with no text
    w.run()
    w.model = "m2"                                     # config now names another model
    f = w.run()
    assert f["why"] == {"model or prompt changed": 5, "unchanged": 3} and len(w.asked) == 5


def test_text_rule_reads_are_upgraded_once_an_llm_is_there(monkeypatch):
    w = World(monkeypatch, [rec(i) for i in range(4)])
    w.llm_on = False                                   # first run without a key: text rules
    w.run()
    assert {r["enriched_with"] for r in w.enrich["provider_c"]} == {"text_rules_v1"}
    assert w.run() == {"skipped": ["provider_c"]}      # still no key: nothing to gain, nothing redone
    w.llm_on = True
    f = w.run()
    assert f["why"] == {"LLM available now": 4} and len(w.asked) == 4


def test_llm_reads_are_kept_when_the_llm_is_gone(monkeypatch):
    w = World(monkeypatch, [rec(i) for i in range(4)])
    w.run()
    w.llm_on = False                                   # key removed: don't throw away the LLM's work
    assert w.run() == {"skipped": ["provider_c"]}


def test_forced_records_and_redo(monkeypatch):
    w = World(monkeypatch, [rec(i) for i in range(6)])
    w.run()
    f = w.run(force={"provider_c": {"c1", "c4"}})
    assert f["why"] == {"unchanged": 4, "review decision": 2} and len(w.asked) == 2
    f = w.run(redo=True)
    assert f["enriched"] == 6 and f["kept"] == 0
