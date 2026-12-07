# tests for the search api (src/api.py) and the search helpers (src/search/search.py).
# a fake destination + a fake search stand in for postgres, so no db / model is needed.
# run: python -m pytest tests/test_api.py -q

from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

import src.api as api
from src.search.search import SearchError, clean_filters, pick_datasets, rrf, where_sql

NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)
PERSON = dict(person_id="P-1", dataset="ds_a", name="Nikhil Bose", email="nikhil.bose@example.com",
              phone="+919935966488", location="Hyderabad", company="Vayu Mobility", title="Lead Test Engineer",
              seniority="lead", years_experience=None, skills=["Java"], summary="mail nikhil.bose@example.com",
              providers=["provider_b"], record_count=2, conflicts=[], last_updated=NOW)
FACTS = [dict(field="email", value="nikhil.bose@example.com", raw_value="nikhil.bose@example.com", is_primary=True,
              source_provider="provider_b", source_record_id="B-1", source_text="nikhil.bose@example.com",
              method="source", confidence=1.0, model=None, prompt_version=None, record_updated_at=NOW)]
CFG = {"api": {"datasets": "*", "mask_contacts": False},
       "llm": {"provider": "local", "providers": {"local": {"type": "local"}},
               "tasks": {"embedding": {"local": {"model": "fake"}}}}}


class FakeDest:
    def where(self):
        return "fake"

    def counts(self):
        return {"ds_a": (10, NOW, 10), "ds_b": (5, NOW, 5), "ds_hidden": (1, NOW, 1)}

    def embedding_model(self, d):
        return "local:fake"

    def get_person(self, pid):
        return (dict(PERSON), [dict(f) for f in FACTS]) if pid == "P-1" else (None, [])

    def freshness(self, names, provider):
        return [dict(dataset=d, provider="provider_b", records=3, newest_record=NOW, last_landed_at=NOW,
                     merged_at=NOW, new=3, changed=0, removed=0, published_at=NOW) for d in names]


def fake_search(dest, cfg, q, dataset, city, seniority, skills, limit, mode, allowed, embedder):
    names = pick_datasets(dataset, sorted(d for d in dest.counts() if allowed == "*" or d in allowed))
    r = {k: PERSON[k] for k in ("person_id", "dataset", "name", "email", "phone", "title")}
    return {"query": q, "datasets": names, "filters": clean_filters(city, seniority, skills), "count": 1,
            "results": [{**r, "score": 0.03, "why": {"vector_rank": 1}}], "warnings": []}


def make_client(monkeypatch, mask=False):
    monkeypatch.setattr(api, "search_people", fake_search)
    cfg = {**CFG, "api": {**CFG["api"], "mask_contacts": mask}}
    app = api.create_app(cfg, dest=FakeDest(), allowed=["ds_a", "ds_b"], embedder=lambda texts: [[1.0]] * len(texts))
    return TestClient(app)


@pytest.fixture
def client(monkeypatch):
    with make_client(monkeypatch) as c:
        yield c


@pytest.fixture
def masked(monkeypatch):
    with make_client(monkeypatch, mask=True) as c:
        yield c


def get(client, url):
    return client.get(url)


def test_no_auth_needed_and_web_page(client):
    assert get(client, "/health").json()["status"] == "ok"
    page = get(client, "/")
    assert page.status_code == 200 and "People search" in page.text and ".innerHTML" not in page.text  # data only via textContent


def test_dataset_is_required_and_star_means_all_served(client):
    assert get(client, "/search?q=x").status_code == 422
    r = get(client, "/search?dataset=*&q=java").json()
    assert r["datasets"] == ["ds_a", "ds_b"]  # ds_hidden is published but this server doesn't serve it
    assert get(client, "/search?dataset=ds_b&q=java").json()["datasets"] == ["ds_b"]
    bad = get(client, "/search?dataset=ds_hidden&q=java")
    assert bad.status_code == 400 and "unknown dataset" in bad.json()["detail"]


def test_contacts_shown_by_default_masked_when_configured(client, masked):
    full = get(client, "/search?dataset=*&q=x").json()["results"][0]
    assert full["email"] == "nikhil.bose@example.com" and full["phone"] == "+919935966488"
    hidden = get(masked, "/search?dataset=*&q=x").json()["results"][0]
    assert hidden["email"] == "n***@example.com" and hidden["phone"] == "+91******6488"


def test_person_facts_and_masking(client, masked):
    d = get(client, "/people/P-1").json()
    assert d["facts"][0]["value"] == "nikhil.bose@example.com" and "data" in d["note"]
    m = get(masked, "/people/P-1").json()
    assert m["person"]["email"] == "n***@example.com" and "nikhil.bose" not in m["person"]["summary"]
    f = m["facts"][0]
    assert f["value"] == f["raw_value"] == f["source_text"] == "n***@example.com"
    assert get(client, "/people/P-nope").status_code == 404


def test_datasets_and_freshness(client):
    assert [d["dataset"] for d in get(client, "/datasets").json()["datasets"]] == ["ds_a", "ds_b"]
    rows = get(client, "/freshness?dataset=*").json()["freshness"]
    assert [r["dataset"] for r in rows] == ["ds_a", "ds_b"] and rows[0]["records"] == 3


def test_masking_helpers():
    assert api.mask_phone("(+91) 993 596 6488") == "+91******6488" and api.mask_phone("123") == "123"
    assert api.mask_email("a@x.com") == "a***@x.com" and api.mask_email(None) is None
    assert api.mask_text("mail a.b@x.com, call +91 99359 66488") == "mail a***@x.com, call +91******6488"


# ------------------------------------------------------------------ search helpers

def test_pick_datasets():
    assert pick_datasets("*", ["a", "b"]) == ["a", "b"]
    assert pick_datasets(" a , b ", ["a", "b", "c"]) == ["a", "b"]
    for bad in ["", "x", "a,x"]:
        with pytest.raises(SearchError):
            pick_datasets(bad, ["a", "b"])


def test_filters_are_normalized_like_the_data():
    f = clean_filters(city="Bangalore, Karnataka", seniority="Senior", skills="k8s, python")
    assert f == {"city": "Bengaluru", "seniority": "senior", "skills": ["kubernetes", "python"]}
    with pytest.raises(SearchError):
        clean_filters(seniority="boss")
    sql, params = where_sql(["a"], f)
    assert sql.count("%s") == len(params) == 5


def test_rrf_rewards_being_high_in_both_lists():
    s = rrf({"keyword": ["a", "b", "c"], "vector": ["b", "a", "d"]})
    assert max(s, key=s.get) in ("a", "b") and s["a"] == s["b"] > s["c"] > 0 and s["d"] == s["c"]
