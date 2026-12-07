# MCP server (src/mcp_server): scopes, masking, sources for every fact, corrections that stay pending until a
# reviewer approves them and survive a re-publish. a throwaway postgres (pgserver), never the docker one.
import asyncio
import importlib.util
from datetime import datetime, timezone

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from src.mcp_server.auth import AuthError, Caller, bearer, identify, load_callers
from src.mcp_server.server import People, build

pytestmark = pytest.mark.skipif(importlib.util.find_spec("pgserver") is None, reason="pgserver not installed")

DS = "ds_mcp"
AGENT = Caller("agent", ["people:read"])
RECRUITER = Caller("recruiter", ["people:read", "contact:read", "corrections:propose"])
REVIEWER = Caller("reviewer", ["people:read", "contact:read", "corrections:review"])
CFG = {"mcp": {"datasets": "*", "callers": {"agent": {"scopes": ["people:read"]},
                                            "reviewer": {"scopes": ["people:read", "corrections:review"]}}}}


def person(pid="P-1", title="Sr. Java Engineer"):
    p = dict(person_id=pid, dataset=DS, name="Ritika Khan", email="ritika.khan@example.com", phone="+918072810573",
             location="Bengaluru", company="Bluepeak", title=title, seniority="senior", years_experience=7,
             skills=["Java", "Kafka"], summary="Java dev. reach me at ritika.khan@example.com",
             providers=["provider_a"], record_count=1, conflicts=[], last_updated=datetime(2025, 5, 1, tzinfo=timezone.utc),
             search_text="ritika khan senior java engineer bengaluru", search_skills=["java", "kafka"])
    facts = [dict(person_id=pid, field=f, value=v, raw_value=v, is_primary=True, source_provider="provider_a",
                  source_record_id="A1", source_text=t, method=m, confidence=c, model=mo, prompt_version=pv)
             for f, v, t, m, c, mo, pv in [
                 ("name", "Ritika Khan", "Ritika Khan", "source", 1.0, None, None),
                 ("email", "ritika.khan@example.com", "ritika.khan@example.com", "source", 1.0, None, None),
                 ("title", title, title, "source", 1.0, None, None),
                 ("skills", "Kafka", "mail ritika.khan@example.com - Kafka, AWS", "llm", 0.9, "gemini", "extract_v1")]]
    return p, facts


@pytest.fixture(scope="module")
def dest(tmp_path_factory):
    import pgserver

    from src.destination import PgDestination
    srv = pgserver.get_server(tmp_path_factory.mktemp("pg"), cleanup_mode="delete")
    d = PgDestination(srv.get_uri(), "serving")
    yield d
    d.conn.close()
    srv.cleanup()


@pytest.fixture
def people(dest):
    dest.conn.execute("DELETE FROM serving.corrections")
    dest.conn.commit()
    p, facts = person()
    dest.publish(DS, [p], facts)
    return People(CFG, dest=dest, embedder=lambda texts: [[0.0] * 384 for _ in texts])


# ------------------------------------------------------------------ auth

def test_tokens_from_env_and_identify():
    callers = load_callers(CFG, env={"MCP_TOKEN_AGENT": "a" * 20})  # reviewer has no token -> can't connect
    assert [c.name for c in callers.values()] == ["agent"]
    assert identify(callers, "a" * 20).name == "agent"
    for bad in (None, "", "b" * 20):
        with pytest.raises(AuthError):
            identify(callers, bad)
    with pytest.raises(SystemExit):
        load_callers(CFG, env={"MCP_TOKEN_AGENT": "short"})
    with pytest.raises(SystemExit):
        load_callers({"mcp": {"callers": {"x": {"scopes": ["root"]}}}}, env={})
    assert bearer({"authorization": "Bearer xyz"}) == "xyz" and bearer({"authorization": "Basic xyz"}) is None


# ------------------------------------------------------------------ reading

def test_contacts_masked_without_contact_scope(people):
    seen = people.get_person(AGENT, "P-1")
    assert seen["person"]["email"] == "r***@example.com" and seen["person"]["phone"] == "+91******0573"
    assert "ritika.khan@example.com" not in str(seen)          # not in facts, source text or summary either
    found = people.search_people(AGENT, city="Bengaluru", mode="keyword", dataset=DS)
    assert found["results"][0]["email"] == "r***@example.com"
    assert "ritika.khan@example.com" in str(people.get_person(RECRUITER, "P-1"))


def test_every_fact_has_its_source(people):
    facts = people.get_person(AGENT, "P-1")["facts"]
    assert facts and all(f["source"]["provider"] and f["source"]["record_id"] and f["source"]["method"]
                         for f in facts)
    llm = next(f for f in facts if f["source"]["method"] == "llm")
    assert (llm["source"]["model"], llm["source"]["prompt_version"]) == ("gemini", "extract_v1")


def test_scopes_enforced(people):
    nobody = Caller("nobody", [])
    with pytest.raises(AuthError):
        people.search_people(nobody, query="java")
    with pytest.raises(AuthError):
        people.propose_correction(AGENT, "P-1", "title", "CEO", "trust me")
    with pytest.raises(AuthError):  # can't correct contact details you aren't allowed to see
        people.propose_correction(Caller("p", ["people:read", "corrections:propose"]), "P-1", "email",
                                  "x@example.com", "new mail")
    with pytest.raises(ToolError):
        people.get_person(AGENT, "P-nobody")


# ------------------------------------------------------------------ corrections

def test_correction_pending_until_approved_and_survives_publish(people, dest):
    c = people.propose_correction(RECRUITER, "P-1", "title", "Principal Java Engineer", "screening call")["correction"]
    assert c["status"] == "pending" and c["current_value"] == "Sr. Java Engineer"
    assert people.get_person(AGENT, "P-1")["person"]["title"] == "Sr. Java Engineer"   # nothing changed yet
    with pytest.raises(AuthError):
        people.review_correction(RECRUITER, c["id"], True)                              # proposer isn't a reviewer

    done = people.review_correction(REVIEWER, c["id"], True, "ok")["correction"]
    assert done["status"] == "approved" and done["reviewed_by"] == "reviewer"
    titles = [f for f in people.get_person(AGENT, "P-1")["facts"] if f["field"] == "title"]
    primary = [f for f in titles if f["primary"]]
    assert len(primary) == 1 and primary[0]["value"] == "Principal Java Engineer"
    assert primary[0]["source"]["method"] == "human_correction" and len(titles) == 2   # the provider's value is kept

    p, facts = person()                        # the pipeline publishes again with the provider's title
    dest.publish(DS, [p], facts)
    assert people.get_person(AGENT, "P-1")["person"]["title"] == "Principal Java Engineer"
    with pytest.raises(ToolError):
        people.review_correction(REVIEWER, c["id"], False)                              # already reviewed


def test_rejected_and_self_review_and_validation(people):
    me = Caller("both", ["people:read", "corrections:propose", "corrections:review"])
    c = people.propose_correction(me, "P-1", "city", "Pune", "moved")["correction"]
    assert c["field"] == "location"
    with pytest.raises(ToolError):
        people.review_correction(me, c["id"], True)                                     # never your own
    assert people.review_correction(REVIEWER, c["id"], False)["correction"]["status"] == "rejected"
    assert people.get_person(AGENT, "P-1")["person"]["location"] == "Bengaluru"
    for field, value in [("seniority", "god"), ("years_experience", "lots"), ("salary", "1"), ("title", "")]:
        with pytest.raises(ToolError):
            people.propose_correction(RECRUITER, "P-1", field, value, "x")
    with pytest.raises(ToolError):
        people.propose_correction(RECRUITER, "P-1", "title", "Lead", "")                # evidence required
    again = [people.propose_correction(RECRUITER, "P-1", "title", "Lead", "e")["correction"]["id"] for _ in range(2)]
    assert again[0] == again[1]                                                         # no duplicate pending


def test_proposer_sees_only_own_corrections_masked(people):
    people.propose_correction(RECRUITER, "P-1", "email", "ritika@newmail.com", "she told us")
    assert len(people.list_corrections(RECRUITER)["corrections"]) == 1
    assert people.list_corrections(Caller("other", ["corrections:propose"]))["corrections"] == []
    masked = people.list_corrections(Caller("r", ["corrections:review"]))["corrections"][0]
    assert masked["proposed_value"] == "r***@newmail.com" and masked["current_value"] == "r***@example.com"


# ------------------------------------------------------------------ over the protocol

def test_tools_over_mcp(people, monkeypatch):
    from mcp import Client
    token = "t" * 24
    server = build(CFG, people=people, callers={token: AGENT})

    async def go():
        async with Client(server) as client:
            assert {t.name for t in (await client.list_tools()).tools} >= {
                "search_people", "get_person", "check_freshness", "propose_correction", "review_correction"}
            ok = await client.call_tool("get_person", {"person_id": "P-1"})
            refused = await client.call_tool("propose_correction", {"person_id": "P-1", "field": "title",
                                                                    "value": "CEO", "evidence": "x"})
            return ok, refused

    monkeypatch.setenv("PDI_MCP_TOKEN", token)
    ok, refused = asyncio.run(go())
    assert not ok.is_error and "r***@example.com" in ok.content[0].text
    assert "ritika.khan@example.com" not in ok.content[0].text
    assert refused.is_error and "corrections:propose" in refused.content[0].text

    async def whoami():
        async with Client(server) as client:
            return await client.call_tool("whoami", {})

    monkeypatch.setenv("PDI_MCP_TOKEN", "wrong-token-wrong-token")
    res = asyncio.run(whoami())
    assert res.is_error and "unknown or missing token" in res.content[0].text
