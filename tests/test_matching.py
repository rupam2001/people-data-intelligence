# tests for resolve (src/matching/* + src/pipeline/resolve.link). no db, no trained model file needed.
# run: python -m pytest tests/test_matching.py -q
# reviewer same / different decisions (must / cannot links): tests/test_review.py, and kept after a full redo:
# tests/test_end_to_end.py

from src.matching import normalize as N
from src.matching.baseline import rules_match
from src.matching.blocking import block_keys, candidate_pairs
from src.matching.cluster import cluster
from src.matching.features import FEATURES, pair_features
from src.pipeline.resolve import link, person_id

# a hand-made model: weights roughly like the trained one
MODEL = {"features": FEATURES, "threshold": 0.5, "review_band": [0.3, 0.7], "bias": -3.0,
         "weights": [{"phone": 4.3, "skills_jaccard": 2.8, "last_name_same": 2.5, "email": 2.3,
                      "first_name_compatible": 2.1, "city": 2.1, "email_user_sim": 1.6, "title": 1.4,
                      "company": 1.0, "name_token_set": 0.5}.get(f, 0.0) for f in FEATURES]}


def rec(provider, record_id, name=None, email=None, phone=None, company=None, city=None, title=None, skills=()):
    n, _ = N.normalize_name(name)
    c, _ = N.normalize_company(company)
    loc, _ = N.normalize_city(city)
    return dict(provider=provider, record_id=record_id, candidate_name=n, name_key=N.name_key(n), email=email,
                phone=phone, company=c, location=loc, title=title, skills=list(skills))


def test_company_alias_and_rename_normalise_to_same_company():
    a = rec("provider_a", "1", "Ravi Kapoor", company="PayLattice Pvt Ltd")
    b = rec("provider_b", "2", "Ravi Kapoor", company="Lattice Payments")
    assert a["company"] == b["company"] == "Lattice Payments"
    assert pair_features(a, b)["company"] == 1


def test_nickname_matching():
    a = rec("provider_a", "1", "Nik Bose", city="Bombay", company="Vayu Mobility")
    b = rec("provider_c", "2", "Nikhil Bose", city="Mumbai", company="Vayu")
    assert a["name_key"] == b["name_key"]
    assert (0, 1) in candidate_pairs([a, b])
    pids, _, _ = link([a, b], "model", MODEL)
    assert pids[0] == pids[1]


def test_initial_is_compatible_with_full_first_name():
    a = rec("provider_a", "1", "K. Venkataraman", city="Pune", company="Nimbus Analytics", skills=["Go", "Kafka"])
    b = rec("provider_b", "2", "Karthik Venkataraman", city="Pune", company="Nimbus Analytics", skills=["Go", "Kafka"])
    assert set(block_keys(a)) & set(block_keys(b))  # "initial_last:k venkataraman"
    f = pair_features(a, b)
    assert f["first_name_compatible"] == 1 and f["last_name_same"] == 1
    pids, _, _ = link([a, b], "model", MODEL)
    assert pids[0] == pids[1]


def test_same_name_different_people_not_merged():
    a = rec("provider_a", "1", "Rahul Sharma", email="rahul.s@example.com", phone="+919000000001",
            company="Nimbus Analytics", city="Pune", skills=["Java"])
    b = rec("provider_b", "2", "Rahul Sharma", email="rsharma@example.com", phone="+919000000002",
            company="Monsoon Games", city="Kolkata", skills=["Unity"])
    pids, pairs, _ = link([a, b], "model", MODEL)
    assert pids[0] != pids[1]
    assert rules_match(a, b) == (0.0, None)
    assert "different" in pairs[0]["reason"]


def test_same_email_is_a_match_even_if_the_rest_changed():
    a = rec("provider_a", "1", None, email="aditya.s@example.com", company="Cobalt Digital")
    b = rec("provider_a", "2", "Aditya Singh", email="aditya.s@example.com", company="Lattice Payments")
    assert link([a, b], "model", MODEL)[0][0] == link([a, b], "model", MODEL)[0][1]
    assert link([a, b], "model", MODEL, exact_contact=False)[0][0] != link([a, b], "model", MODEL, exact_contact=False)[0][1]


def test_cluster_refuses_to_join_two_different_phones():
    # a~b and b~c score high, but a and c have different phones: c must stay out
    records = [dict(phone="+911"), dict(phone=None), dict(phone="+912")]
    roots, refused = cluster(records, [(0.9, 0, 1), (0.8, 1, 2)], 0.5)
    assert roots[0] == roots[1] != roots[2] and refused == 1


def test_person_id_is_stable():
    a, b = rec("provider_a", "1", "X Y"), rec("provider_b", "2", "X Y")
    assert person_id([a, b]) == person_id([b, a]) and person_id([a]).startswith("P-")


def test_blocking_skips_huge_blocks():
    records = [dict(phone="+910000000000", provider="p", record_id=str(i)) for i in range(60)]
    assert candidate_pairs(records) == set()  # a phone shared by 60 records is not a useful block
