# evaluation (src/evaluate): the scoring maths, the gate failing on a regression, the gold sets' shape,
# and the evaluate branch skipping datasets without an answer key.
import json

import pytest

from src.evaluate import gate, gold
from src.evaluate.report import answer_keys, evaluate_run
from src.evaluate.scoring import extraction_score, mapping_score, norm_value, pair_score, regressions


def test_pair_score():
    truth = {"a": "P1", "b": "P1", "c": "P1", "d": "P2"}
    got = {"a": "x", "b": "x", "c": "y", "d": "x"}          # found a-b (right), a-d + b-d (wrong), missed a-c, b-c
    s = pair_score(truth, got)
    assert (s["tp"], s["fp"], s["fn"]) == (1, 2, 2) and s["precision"] == pytest.approx(1 / 3, abs=1e-4)
    holdout = pair_score(truth, got, keep=lambda p: p == "P2")   # only P2's records: no pairs at all
    assert holdout["true_pairs"] == 0 and holdout["precision"] is None


def test_extraction_score_normalises_and_counts_wrong_twice():
    exp = {"r1": {"city": "Bengaluru", "title": "Senior Java Engineer", "skills": ["Java", "Kafka"], "name": None}}
    got = {"r1": {"city": "Bangalore", "title": "Sr. Java Engineer", "skills": ["java", "AWS"], "name": "X Y"}}
    s = extraction_score(exp, got)
    assert s["city"]["tp"] == 1 and s["title"]["tp"] == 1               # aliases / spellings are the same value
    assert (s["skills"]["tp"], s["skills"]["fp"], s["skills"]["fn"]) == (1, 1, 1)
    assert s["name"]["fp"] == 1 and s["name"]["fn"] == 0                # a value where none was expected
    s = extraction_score({"r": {"company": "Bluepeak"}}, {"r": {"company": "Orbitron Labs"}})
    assert (s["company"]["fp"], s["company"]["fn"]) == (1, 1)
    assert norm_value("name", "Banerjee, Varun") == norm_value("name", "Varun Banerjee")


def test_mapping_score():
    s = mapping_score({("p", "a"): "email", ("p", "b"): None}, {("p", "a"): "phone", ("p", "b"): None})
    assert s["accuracy"] == 0.5 and s["wrong"] == [dict(provider="p", column="a", expected="email", got="phone")]


def test_regressions():
    base = {"x": {"f1": 0.90, "precision": 1.0}, "y": {"accuracy": 1.0}}
    assert regressions({"x": {"f1": 0.89, "precision": 1.0}, "y": {"accuracy": 1.0}}, base) == []   # in tolerance
    assert regressions({"x": {"f1": 0.80, "precision": 1.0}, "y": {"accuracy": 1.0}}, base) == [("x.f1", 0.9, 0.8)]
    assert ("y.accuracy", 1.0, None) in regressions({"x": {"f1": 0.9, "precision": 1.0}}, base)       # gone = worse


def test_gold_sets_are_in_the_repo_and_split():
    g = gold.load_extraction()
    assert len(g) >= 50 and {x["provider"] for x in g} == {"provider_a", "provider_b", "provider_c"}
    holdout = sum(x["split"] == "holdout" for x in g)
    assert 0.2 <= holdout / len(g) <= 0.45
    assert all(set(x["expected"]) == {"name", "city", "company", "title", "seniority", "years_experience", "skills"}
               for x in g)
    assert sum(any(t.startswith("prompt_injection") for t in x["tags"]) for x in g) >= 2
    assert len(gold.load_matching()) >= 2


def test_gate_passes_now_and_fails_on_a_regression(monkeypatch, capsys):
    assert gate.main([]) == 0                                     # the committed code meets its baseline
    real = gate.score_extraction

    def worse(cfg, records, use_llm=False):                       # pretend a change broke the city rules
        out = real(cfg, records, use_llm)
        for split in ("dev", "holdout", "all"):
            out[split]["city"]["f1"] = 0.5
        return out

    monkeypatch.setattr(gate, "score_extraction", worse)
    assert gate.main([]) == 1
    assert "extraction_rules.dev.city.f1" in capsys.readouterr().out


def test_gate_fails_when_matcher_does_not_beat_rules():
    scores = {"matching": {"d": {"model": {"f1": 0.8}, "rules": {"f1": 0.9}}}}
    assert "doesn't beat the rules baseline" in gate.failures(scores, None, 0.02)[0]


def test_unseen_dataset_is_skipped(tmp_path):
    (tmp_path / "provider_a.jsonl").write_text(json.dumps({"record_id": "1"}) + "\n")
    assert answer_keys("not_a_dataset", tmp_path) == {}
    r = evaluate_run({}, "not_a_dataset", tmp_path)               # no db touched: nothing to score against
    assert "no answer key" in r["skipped"]


# ------------------------------------------------------------------ unsupported values (hallucination signal)

def test_unsupported_rate_counts_by_method_and_reason():
    rows = [dict(status="ok", method="source", problem=None), dict(status="ok", method="llm", problem=None),
            dict(status="unsupported", method="llm", problem="source_text is not in the record"),
            dict(status="unsupported", method="llm", problem="source_text is not in the record")]
    u = gate.unsupported_rate(rows)
    assert (u["checked"], u["unsupported"], u["rate"]) == (4, 2, 0.5)
    assert u["by_method"]["llm"] == {"checked": 3, "unsupported": 2, "rate": 0.6667}
    assert u["by_reason"] == {"source_text is not in the record": 2}
    assert gate.unsupported_rate([])["rate"] is None


def rate_scores(rate):
    return {"matching": {}, "extraction_llm": {"unsupported": {"all": {"rate": rate}}}}


def test_gate_fails_on_too_many_unsupported_values():
    base = rate_scores(0.011)
    assert gate.failures(rate_scores(0.015), base, 0.02) == []                      # within 1 point: noise
    assert "baseline" in gate.failures(rate_scores(0.03), base, 0.02)[0]           # 1.1% -> 3%: a regression
    problems = gate.failures(rate_scores(0.08), None, 0.02)                        # no baseline: the hard limit
    assert len(problems) == 1 and "above the 5% limit" in problems[0]
    assert gate.failures(rate_scores(0.08), None, 0.02, max_unsupported=0.10) == []
    assert gate.failures(rate_scores(0.0), base, 0.02) == []                       # fewer is never a problem


def test_gate_reports_unsupported_and_fails_when_it_rises(monkeypatch, capsys):
    assert gate.main([]) == 0
    assert "unsupported" in capsys.readouterr().out
    real = gate.score_extraction

    def sloppier(cfg, records, use_llm=False):                     # pretend the extractor starts making things up
        out = real(cfg, records, use_llm)
        out["unsupported"]["all"]["rate"] = 0.07
        return out
    monkeypatch.setattr(gate, "score_extraction", sloppier)
    assert gate.main([]) == 1
    assert "unsupported" in capsys.readouterr().out
