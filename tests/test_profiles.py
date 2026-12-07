# tests for picking profile values (src/pipeline/profiles.py). no db needed.
# run: python -m pytest tests/test_profiles.py -q

from src.pipeline.profiles import build_person, person_facts, pick, provenance


def rec(rid, updated_at, provider="provider_a", **kw):
    r = dict(provider=provider, record_id=rid, updated_at=updated_at, candidate_name=None, email=None, phone=None,
             location=None, company=None, title=None, seniority="unknown", years_experience=None, skills=[],
             profile_text=None)
    r.update(kw)
    return r


def test_newest_record_wins_company_and_title():
    records = [rec("1", "2024-01-01", company="Old Co", title="Data Engineer", seniority="mid"),
               rec("2", "2026-01-01", company="New Co", title="Senior Data Engineer", seniority="senior")]
    p = build_person("P-x", "d", records)
    assert p["company"] == "New Co" and p["title"] == "Senior Data Engineer" and p["seniority"] == "senior"
    assert set(p["conflicts"]) == {"company", "title"}


def test_location_by_vote_not_newest():
    records = [rec("1", "2024-01-01", location="Pune"), rec("2", "2025-01-01", location="Pune"),
               rec("3", "2026-01-01", location="Delhi")]  # one record disagrees
    assert build_person("P-x", "d", records)["location"] == "Pune"


def test_full_name_beats_initial_and_nickname():
    records = [rec("1", "2026-01-01", candidate_name="R. Reddy"), rec("2", "2025-06-01", candidate_name="R. Reddy"),
               rec("3", "2024-01-01", candidate_name="Rahul Reddy")]
    assert build_person("P-x", "d", records)["name"] == "Rahul Reddy"
    nick = [rec("1", "2026-01-01", candidate_name="Deepu Singh"), rec("2", "2024-01-01", candidate_name="Deepika Singh")]
    assert build_person("P-x", "d", nick)["name"] == "Deepika Singh"


def test_missing_and_unknown_are_skipped():
    records = [rec("1", "2026-01-01"), rec("2", "2024-01-01", years_experience=4, seniority="unknown")]
    p = build_person("P-x", "d", records)
    assert p["years_experience"] == 4 and p["seniority"] == "unknown" and p["company"] is None
    assert pick("company", records) is None


def test_skills_union_most_mentioned_first_and_summary_from_newest():
    records = [rec("1", "2026-01-01", skills=["Go"], profile_text="new text"),
               rec("2", "2024-01-01", skills=["Go", "Kafka"], profile_text="old text")]
    p = build_person("P-x", "d", records)
    assert p["skills"] == ["Go", "Kafka"] and p["summary"] == "new text"
    assert p["record_count"] == 2 and p["providers"] == ["provider_a"]


def test_facts_keep_every_value_with_its_source():
    records = [rec("1", "2026-01-01", email="a@x.com", skills=["Python"]),
               rec("2", "2024-01-01", provider="provider_b", email="b@x.com")]
    enrich = [dict(provider="provider_a", record_id="1", field="email", value="A@x.com", status="ok", method="source",
                   source_text="A@x.com", confidence=1.0, model=None, prompt_version=None),
              dict(provider="provider_a", record_id="1", field="skills", value="python", status="ok", method="llm",
                   source_text="python, go", confidence=1.0, model="gemini:x", prompt_version="extract_v1")]
    p = build_person("P-x", "d", records)
    facts = person_facts(p, records, provenance(enrich, {"python": "Python"}))
    emails = {f["value"]: f for f in facts if f["field"] == "email"}
    assert set(emails) == {"a@x.com", "b@x.com"}
    assert emails[p["email"]]["is_primary"] and sum(f["is_primary"] for f in emails.values()) == 1
    assert emails["a@x.com"]["raw_value"] == "A@x.com" and emails["a@x.com"]["method"] == "source"
    skill = next(f for f in facts if f["field"] == "skills")
    assert skill["value"] == "Python" and skill["model"] == "gemini:x" and skill["source_text"] == "python, go"
