# LLM cost: prices, the spending limit (checked before every call, never overshoots), the ledger, and the
# baseline vs improved comparison - with a fake model behind chat(), so no key and no money.
import json

import pytest

from src import cost, llm
from src.enrich import extractor
from src.enrich.schema import EnrichInput

S = {"provider": "gemini", "type": "gemini", "model": "m", "task": "enrichment", "max_tokens": 1000,
     "price": {"in": 1.0, "out": 10.0}}   # $1 / $10 per 1M tokens


@pytest.fixture(autouse=True)
def fresh_meter(monkeypatch):
    cost.METER.reset()
    monkeypatch.delenv(cost.BUDGET_ENV, raising=False)
    yield
    cost.METER.reset()


def fake_model(monkeypatch, tokens_in=1000, tokens_out=100, answer=None):
    """chat() reaches this instead of the API; answers every record id in the prompt"""
    def reply(s, messages):
        ids = [l.split('"')[1] for l in messages[-1]["content"].splitlines() if l.startswith("<record")]
        return json.dumps(answer or {i: {} for i in ids}), {"prompt_tokens": tokens_in, "completion_tokens": tokens_out}
    monkeypatch.setattr(llm, "_chat_gemini", reply)


def test_cost_from_prices():
    assert cost.cost(S, 1_000_000, 0) == 1.0 and cost.cost(S, 0, 100_000) == 1.0
    assert cost.price_of({"type": "openai_compatible"}) == (0.0, 0.0)          # your own server
    assert cost.price_of({"type": "openai", "model": "x"}) is None               # paid, price unknown


def test_calls_are_counted_and_logged(monkeypatch):
    fake_model(monkeypatch)
    cost.set_context(dataset="d", source_provider="provider_c", records=5)
    llm.chat(S, [{"role": "user", "content": '<record id="r1">'}])
    assert cost.METER.calls == 1 and cost.METER.spent == pytest.approx(0.002)    # 1000*1 + 100*10 per 1M
    row = cost.METER.pending[0]
    assert (row["dataset"], row["source_provider"], row["records"], row["cached"]) == ("d", "provider_c", 5, False)

    class Conn:
        def __init__(self):
            self.rows = []

        def execute(self, sql, params):
            self.rows.append(params)

        def commit(self):
            pass
    c = Conn()
    assert cost.flush(c) == 1 and len(c.rows) == 1 and not cost.METER.pending


def test_budget_stops_before_the_call_that_could_go_over(monkeypatch):
    fake_model(monkeypatch)
    monkeypatch.setenv(cost.BUDGET_ENV, "0.025")
    msg = [{"role": "user", "content": "x" * 350}]          # ~100 tokens in; worst case out = 1000 tokens = $0.01
    made = 0
    with pytest.raises(cost.BudgetExceeded):
        for _ in range(10):
            llm.chat(S, msg)
            made += 1
    # each call: $0.002 real, $0.0101 worst case. 8 fit (0.014 + 0.0101 <= 0.025), a 9th could reach 0.0261
    assert made == 8 and cost.METER.spent <= 0.025
    assert isinstance(cost.BudgetExceeded("x"), SystemExit)  # so enrich falls back to the text rules


def test_budget_refuses_a_paid_model_without_a_price(monkeypatch):
    fake_model(monkeypatch)
    monkeypatch.setenv(cost.BUDGET_ENV, "1")
    with pytest.raises(cost.BudgetExceeded, match="no price"):
        llm.chat(dict(S, price=None), [{"role": "user", "content": "x"}])
    monkeypatch.delenv(cost.BUDGET_ENV)
    llm.chat(dict(S, price=None), [{"role": "user", "content": "x"}])   # no limit: allowed, counted at $0


def test_enrich_over_budget_finishes_with_text_rules(monkeypatch):
    fake_model(monkeypatch, tokens_in=100, tokens_out=500)   # $0.0051 a call, worst case ~$0.0104
    monkeypatch.setenv(cost.BUDGET_ENV, "0.015")             # room for one batch, not two
    monkeypatch.setattr(extractor, "llm_or_none", lambda cfg, task: (dict(S), None))
    recs = [{"record_id": f"c{i}", "raw_file_id": 0, "row_no": i,
             "profile_text": "Spoke to Manish Das today. Currently Tech Lead @ Orbitron Labs, Hyderabad."}
            for i in range(10)]
    inp = EnrichInput("ds", "provider_c", recs, {"enrich": {"batch_size": 5}}, None, use_cache=False)
    res = extractor.extract(inp)
    assert inp.stats["llm_calls"] == 1 and "spending limit" in inp.stats["llm_stopped"]
    assert {v["record_id"] for v in res.values if v["method"] == "rules" and v["field"] == "company"} >= {"c5", "c9"}


def test_comparison_runs_and_baseline_costs_more(monkeypatch):
    from src.evaluate import cost as compare
    fake_model(monkeypatch, tokens_in=400, tokens_out=60)
    cfg = {"llm": {"provider": "gemini", "providers": {"gemini": {"type": "gemini", "api_key_env": "K"}},
                   "tasks": {"enrichment": {"gemini": {"model": "m"}}}, "prices": {"m": {"in": 1.0, "out": 10.0}}},
           "enrich": {"batch_size": 5}}
    monkeypatch.setenv("K", "test")
    r = compare.compare(cfg, ["baseline", "improved", "small"])
    b, i = r["variants"]["baseline"], r["variants"]["improved"]
    assert b["llm_records"] == 60 and b["llm_calls"] == 60                       # every record, one per call
    assert i["llm_records"] < 60 and i["llm_calls"] <= i["llm_records"] // 5 + 3   # only what rules missed, 5 a call (per provider)
    assert i["cost_usd"] < b["cost_usd"] / 3
    assert i["quality"]["f1_all"] > 0.5                                          # the rules alone carry a lot
    assert "skipped" in r["variants"]["small"]                                   # no enrichment_small configured
    assert set(r["real_mix"]["dataset_08_large_standard"]) == {"provider_a", "provider_b", "provider_c"}
