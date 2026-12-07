# tests for normalisation (src/matching/normalize.py) and the normalize step's record building. no db needed.
# run: python -m pytest tests/test_normalize.py -q

import pytest

from src.matching import normalize as N
from src.pipeline.normalize import normalize_record, values_by_record


@pytest.mark.parametrize("raw, want", [
    ("Nik Bose", "Nikhil Bose"), ("Mr. Ravi Kapoor", "Ravi Kapoor"), ("Kapoor, Ravi", "Ravi Kapoor"),
    ("TARUN KRISHNAMURTHY", "Tarun Krishnamurthy"), ("  Lakshmi   Nair ", "Lakshmi Nair"),
    ("Sameer A. Menon", "Sameer Menon"), ("ritika agarwal", "Ritika Agarwal"),
    ("Priya Shah", "Priya Shah"),        # priya is a full name too - not expanded
    ("Krish Iyer", "Krish Iyer"),        # ambiguous nickname (krishnan / krishna) - not expanded
    ("R. Reddy", "R. Reddy"),            # an initial can't be expanded
    ("Ravi McDonald", "Ravi McDonald"),  # mixed case is left alone
])
def test_names(raw, want):
    assert N.normalize_name(raw)[0] == want


def test_name_key():
    assert N.name_key("Ravi Kumar Kapoor") == "ravi kapoor"
    assert N.name_key("Zoë D'Souza") == "zoe souza"
    assert N.name_key(None) is None


@pytest.mark.parametrize("raw, want", [
    ("Bombay", "Mumbai"), ("Bangalore, Karnataka", "Bengaluru"), ("Remote (India)", "Remote"), ("Delhi NCR", "Delhi"),
    ("noida, up", "Noida"), ("Hyd", "Hyderabad"), ("Jaipur", "Jaipur"), ("Springfield", "Springfield")])
def test_cities(raw, want):
    assert N.normalize_city(raw)[0] == want


@pytest.mark.parametrize("raw, want", [
    ("PayLattice", "Lattice Payments"),                 # renamed (reference table)
    ("NIMBUS ANALYTICS", "Nimbus Analytics"), ("Nimbus Analytics Private Limited", "Nimbus Analytics"),
    ("Cobalt Digital Pvt. Ltd.", "Cobalt Digital"), ("ADS", "Arcadia Data Systems"),
    ("Zenith Cloud", "Zenith Cloudworks"),
    ("Zenith Clothworks Ltd", "Zenith Clothworks"),     # a DIFFERENT company, must not become Zenith Cloudworks
    ("orbitron logistics ltd", "Orbitron Logistics"),   # not Orbitron Labs
    ("Acme Widgets Pvt Ltd", "Acme Widgets"),           # unknown company: generic rules only
])
def test_companies(raw, want):
    assert N.normalize_company(raw)[0] == want


@pytest.mark.parametrize("raw, want", [
    ("Sr. Test Engineer", "Senior Test Engineer"), ("Data Scientist I", "Junior Data Scientist"),
    ("Associate Data Scientist", "Junior Data Scientist"), ("Backend Developer III", "Senior Backend Developer"),
    ("iOS Developer II", "iOS Developer"), ("staff ml engineer", "Lead ML Engineer"),
    ("Site Reliability Engineer (Team Lead)", "Lead Site Reliability Engineer"),
    ("SDE-3 (Java)", "Senior Software Engineer"), ("APM", "Associate Product Manager"),
    ("Lead Generation Executive", "Lead Generation Executive"),  # "lead" is not a level here
    ("Sales Trainee", "Sales Trainee"), ("Business Development Associate", "Business Development Associate"),
    ("Senior Associate", "Senior Associate"), ("DATA ENGINEER", "Data Engineer"), ("Tech Lead", "Tech Lead")])
def test_titles(raw, want):
    assert N.normalize_title(raw)[0] == want


@pytest.mark.parametrize("raw, want", [
    ("+91 86274 41578", "+918627441578"), ("08627-441578", "+918627441578"), ("(+91) 738 394 5181", "+917383945181"),
    ("8627441578", "+918627441578"), ("12345", None)])
def test_phones(raw, want):
    assert N.normalize_phone(raw, "IN")[0] == want


def test_skills_use_short_forms_and_the_usual_spelling():
    spellings = N.skill_spellings(["Python", "python", "Python", "kubernetes"])
    assert N.normalize_skill("PYTHON", spellings) == "Python"
    assert N.normalize_skill("k8s", spellings) == "Kubernetes"
    assert N.normalize_skill("Rust", spellings) == "Rust"


def test_normalize_record():
    rec = dict(dataset="d", provider="provider_b", record_id="B-1", raw_file_id=3, row_no=7,
               updated_at="2024-01-01T00:00:00Z", profile_text="text", headline=None)
    enrich_rows = [
        dict(record_id="B-1", field="candidate_name", value="Nik Bose", method="source", status="ok"),
        dict(record_id="B-1", field="location", value="Bombay", method="llm", status="ok"),
        dict(record_id="B-1", field="location", value="Pune", method="source", status="ok"),  # provider's wins
        dict(record_id="B-1", field="company", value="Infosys", method="llm", status="unsupported"),
        dict(record_id="B-1", field="skills", value="python", method="llm", status="ok"),
        dict(record_id="B-1", field="skills", value="Python", method="source", status="ok"),
        dict(record_id="B-1", field="years_experience", value="5", method="rules", status="ok"),
        dict(record_id="B-1", field="phone", value="08627-441578", method="source", status="ok")]
    row = normalize_record(rec, values_by_record(enrich_rows)["B-1"], {"python": "Python"}, "IN")
    assert row["candidate_name"] == "Nikhil Bose" and row["name_key"] == "nikhil bose"
    assert row["location"] == "Pune"
    assert row["company"] is None                        # the rejected value is not used
    assert row["skills"] == ["Python"] and row["years_experience"] == 5 and row["phone"] == "+918627441578"
    assert row["seniority"] == "unknown" and row["profile_text"] == "text"
    assert "candidate_name: nickname" in row["changes"]
