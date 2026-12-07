# pair features for the matcher. agreement features are +1 same / -1 different / 0 one of them is missing,
# so "no phone" is not the same as "different phone".
# (embedding cosine comes later, once the embed step exists)

from rapidfuzz import fuzz
from rapidfuzz.distance import JaroWinkler

from src.matching.normalize import NICKNAMES

FEATURES = ["name_jw", "name_token_set", "last_name_same", "first_name_compatible", "email", "email_user_sim",
            "phone", "company", "city", "title", "skills_jaccard", "same_provider"]


def agree(a, b):
    if not a or not b:
        return 0
    return 1 if str(a).lower() == str(b).lower() else -1


def first_compatible(f1, f2):
    """same first name, an initial that fits ("k" / "karthik"), or a nickname of it ("krish" / "krishnan")"""
    if f1 == f2:
        return 1
    if len(f1) == 1 or len(f2) == 1:
        return 1 if f1[0] == f2[0] else 0
    return 1 if f2 in NICKNAMES.get(f1, []) or f1 in NICKNAMES.get(f2, []) else 0


def pair_features(a, b):
    n1, n2 = a.get("name_key") or "", b.get("name_key") or ""
    w1, w2 = n1.split(), n2.split()
    e1, e2 = a.get("email") or "", b.get("email") or ""
    s1, s2 = {s.lower() for s in a.get("skills") or []}, {s.lower() for s in b.get("skills") or []}
    return {
        "name_jw": JaroWinkler.similarity(n1, n2) if n1 and n2 else 0.0,
        "name_token_set": fuzz.token_set_ratio(n1, n2) / 100 if n1 and n2 else 0.0,
        "last_name_same": agree(w1[-1] if w1 else None, w2[-1] if w2 else None),
        "first_name_compatible": first_compatible(w1[0], w2[0]) if w1 and w2 else 0,
        "email": agree(e1, e2),
        "email_user_sim": JaroWinkler.similarity(e1.split("@")[0], e2.split("@")[0]) if e1 and e2 else 0.0,
        "phone": agree(a.get("phone"), b.get("phone")),
        "company": agree(a.get("company"), b.get("company")),
        "city": agree(a.get("location"), b.get("location")),
        "title": agree(a.get("title"), b.get("title")),
        "skills_jaccard": len(s1 & s2) / len(s1 | s2) if s1 and s2 else 0.0,
        "same_provider": 1 if a.get("provider") == b.get("provider") else 0,
    }


def vector(a, b):
    f = pair_features(a, b)
    return [float(f[k]) for k in FEATURES]
