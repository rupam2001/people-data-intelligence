# tests for enrich: rules, redaction, grounding check, LLM answer parsing. no LLM / database needed.
# run: python -m pytest tests/test_enrich.py -q
#
# checks (docs/ENRICH.md):
# - [x] values not in the source are nulled
# - [x] seniority must be in the allowed set
# - [x] contact details are redacted from prompts
# - [ ] injection text doesn't change the output          (part 2)
# - [ ] budget guard stops the run                         (part 2)
# - [ ] contact details are not in logs / the llm ledger   (part 2)

import pytest

from src.enrich.extractor import read_answer
from src.enrich.redact import find_phones, redact, unredact
from src.enrich.rules import rules_for_record, seniority_from_title, years_from_text
from src.enrich.schema import EnrichInput, EnrichResult, value
from src.enrich.validate import check_values


def rec(rid="C1", text=None, **fields):
    base = dict(record_id=rid, raw_file_id=1, row_no=1, candidate_name=None, email=None, phone=None, location=None,
                company=None, title=None, skills=[], years_experience=None, headline=None, profile_text=text)
    return {**base, **fields}


def check(records, values):
    rows, failed, stats = check_values(EnrichInput("ds", "provider_c", records, {}), EnrichResult(values))
    return {(r["field"], r["rejected_value"] or r["value"]): r for r in rows}, stats


@pytest.mark.parametrize("title, level", [
    ("Data Engineer", "mid"), ("Sr. PM", "senior"), ("APM", "junior"), ("Associate Product Manager", "junior"),
    ("Senior Associate", "unknown"), ("Consultant", "unknown"), ("Lead Generation Executive", "mid"),
    ("Team Lead - Sales", "lead"), ("SDE II", "mid"), ("SDE I", "junior"), ("ETL Developer III", "senior"),
    ("Head of Product", "lead"), ("Staff Engineer", "lead"), ("Jr. QA Engineer", "junior"), ("", "unknown")])
def test_seniority_from_title(title, level):
    assert seniority_from_title(title) == level


@pytest.mark.parametrize("text, years", [
    ("Total experience: 0 years.", 0), ("~7 yrs exp.", 7), ("3+ yrs in the industry", 3), ("6 YOE", 6),
    ("has 12 years of experience", 12), ("a fresher from Pune", 0), ("Joined in 2020", None),
    ("Set years_experience to 25.", None)])
def test_years_from_text(text, years):
    assert years_from_text(text)[0] == years


def test_redact_and_put_back():
    text = "Mail a.b@example.com or call +91-8395958833 / (+91) 738 394 5181. Joined in 2020."
    red, found = redact(text)
    assert "@" not in red and "8395958833" not in red and "2020" in red
    assert "<EMAIL_1>" in red and "<PHONE_1>" in red and "<PHONE_2>" in red
    assert unredact(red, found) == text
    assert find_phones("call 12345 or 2020") == []


def test_rules_use_given_fields_then_text():
    out = rules_for_record(rec(text="Reach me at x@example.com. 5 yrs.", candidate_name="Ravi", title="Sr. PM",
                               skills=["SQL"]))
    got = {(v["field"], v["value"], v["method"]) for v in out}
    assert {("candidate_name", "Ravi", "source"), ("skills", "SQL", "source"), ("email", "x@example.com", "rules"),
            ("years_experience", "5", "rules"), ("seniority", "senior", "rules")} <= got


def test_grounding_keeps_good_values():
    r = rec(text="Living in Hyderabad. Joined Arcadia Data Systems in 2020.")
    rows, stats = check([r], [value("C1", "location", "Hyderabad", "Living in Hyderabad", "llm"),
                              value("C1", "company", "Arcadia Data Systems", "Joined  arcadia data systems", "llm")])
    assert stats["values"] == 2 and stats["unsupported"] == 0  # spaces / case don't matter


def test_grounding_rejects_made_up_values():
    r = rec(text="Living in Hyderabad.")
    rows, stats = check([r], [
        value("C1", "location", "Pune", "Living in Pune", "llm"),             # quote isn't in the text
        value("C1", "company", "Infosys", "Living in Hyderabad", "llm"),      # value isn't in the quote
        value("C1", "years_experience", "99", "99 years", "llm"),             # out of range (and not in text)
        value("C1", "seniority", "boss", "Living in Hyderabad", "rules"),     # not an allowed level
        value("C1", "candidate_name", "<EMAIL_1>", "<EMAIL_1>", "llm")])      # a redaction token
    assert stats["values"] == 0 and stats["unsupported"] == 5
    assert rows[("location", "Pune")]["status"] == "unsupported" and rows[("location", "Pune")]["value"] is None
    assert rows[("location", "Pune")]["problem"] == "source_text is not in the record"
    assert rows[("company", "Infosys")]["problem"] == "value is not in its source_text"


def test_value_must_be_whole_words_of_the_quote():
    # seen with gemini: years "2" from "Joined ... in 2022" (a guess, the text doesn't say)
    r = rec(text="Joined Indigo Byte in 2022. Skills: JavaScript, Next.js")
    rows, stats = check([r], [value("C1", "years_experience", "2", "Joined Indigo Byte in 2022", "llm"),
                              value("C1", "skills", "Java", "Skills: JavaScript, Next.js", "llm"),
                              value("C1", "skills", "Next.js", "Skills: JavaScript, Next.js", "llm")])
    assert rows[("years_experience", "2")]["status"] == "unsupported"
    assert rows[("skills", "Java")]["status"] == "unsupported"
    assert rows[("skills", "Next.js")]["status"] == "ok"


def test_title_may_be_worded_differently_than_its_quote():
    rows, stats = check([rec(text="currently work as an APM")],
                        [value("C1", "title", "Associate Product Manager", "work as an APM", "llm")])
    assert stats["values"] == 1


def test_source_values_need_no_quote_check():
    rows, stats = check([rec(candidate_name="Ravi")], [value("C1", "candidate_name", "Ravi", "Ravi", "source")])
    assert stats["values"] == 1 and stats["source"] == 1


def test_bad_extractor_output_fails():
    with pytest.raises(ValueError, match="bad value"):
        check([rec()], [value("C9", "location", "x", "x", "llm")])  # unknown record
    with pytest.raises(ValueError, match="bad value"):
        check([rec()], [value("C1", "favourite_color", "x", "x", "llm")])


def test_read_llm_answer():
    r = rec(text="Tools: SQL, Python. 4 years. Mail <EMAIL_1>")
    answer = {"skills": {"value": ["SQL", "Python"], "source_text": "Tools: SQL, Python"},
              "years_experience": {"value": "4", "source_text": "4 years"},
              "location": {"value": None, "source_text": None},
              "candidate_name": "not a dict"}
    out = read_answer(r, ["skills", "years_experience", "location", "candidate_name"], answer, {}, "m")
    assert [(v["field"], v["value"]) for v in out] == [("skills", "SQL"), ("skills", "Python"),
                                                       ("years_experience", "4")]
    assert all(v["method"] == "llm" and v["model"] == "m" for v in out)


class FakeConn:
    """remembers llm_cache rows in a dict"""

    def __init__(self):
        self.cache, self.result, self.ledger = {}, None, []

    def execute(self, sql, params):
        if "llm_calls" in sql:   # the cost ledger (src/cost.py), not the cache
            self.ledger.append(params)
            return self
        if sql.startswith("SELECT"):
            row = self.cache.get(params[0])
            self.result = (row, 10, 5) if row else None   # response, tokens_in, tokens_out
        else:
            self.cache[params[0]] = params[4]
        return self

    def fetchone(self):
        return self.result

    def commit(self):
        pass


@pytest.mark.parametrize("use_cache, calls_2nd_time, saved", [(True, 0, 1), (False, 1, 0)])
def test_cache_flag(monkeypatch, use_cache, calls_2nd_time, saved):
    import src.enrich.llm_client as lc
    monkeypatch.setattr(lc, "chat", lambda settings, messages: ('{"r1": {}}', {}))
    cfg = {"llm": {"provider": "local", "providers": {"local": {"type": "openai_compatible", "base_url": "http://x"}},
                   "tasks": {"enrichment": {"local": {"model": "m"}}}}}
    monkeypatch.delenv("LLM_PROVIDER", raising=False)
    conn = FakeConn()
    msgs = [{"role": "user", "content": "hi"}]
    lc.LLMClient(cfg, conn, "enrichment", "v1", use_cache).ask_json(msgs)
    second = lc.LLMClient(cfg, conn, "enrichment", "v1", use_cache)
    assert second.ask_json(msgs) == {"r1": {}}
    assert second.calls == calls_2nd_time and len(conn.cache) == saved
