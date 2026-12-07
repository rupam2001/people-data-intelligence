"""
how good is it? pure scoring functions - no database, no files. used by the regression gate (run_eval.py) and by the
evaluate branch of the pipeline (python -m src.evaluate <dataset>).

    mapping_score(expected, got)        column mapping: right / wrong per column
    extraction_score(expected, got)     per field: precision, recall, f1 (values compared after normalising,
                                        so "Bangalore" = "Bengaluru", "Sr. Java Engineer" = "Senior Java Engineer")
    pair_score(truth, got)              entity resolution: pairwise precision, recall, f1
    regressions(now, baseline, tol)     which scores dropped by more than tol
"""

import itertools
from collections import Counter, defaultdict

from src.matching import normalize as N

FIELDS = ["name", "city", "company", "title", "seniority", "years_experience", "skills"]


def first(v):
    return v[0] if isinstance(v, tuple) else v


def norm_value(field, v):
    """a value as compared: the same normal form the pipeline uses"""
    if v is None or v == "" or v == []:
        return None
    if field == "name":  # the normal form the normalize step gives: "Mr. X" / "Last, First" / nicknames
        return first(N.name_key(first(N.normalize_name(str(v))) or str(v)))
    if field == "city":
        return (first(N.normalize_city(str(v))) or "").lower() or None
    if field == "company":
        return N.company_key(first(N.normalize_company(str(v))) or "") or None
    if field == "title":
        return str(first(N.normalize_title(str(v))) or "").lower() or None
    if field == "years_experience":
        try:
            return int(float(v))
        except (TypeError, ValueError):
            return None
    if field == "skills":
        return {str(s).strip().lower() for s in (v if isinstance(v, (list, set, tuple)) else [v]) if str(s).strip()}
    return str(v).strip().lower()


def prf(tp, fp, fn):
    p = tp / (tp + fp) if tp + fp else None
    r = tp / (tp + fn) if tp + fn else None
    f = 2 * p * r / (p + r) if p and r else (0.0 if p is not None and r is not None else None)
    return {"precision": rnd(p), "recall": rnd(r), "f1": rnd(f), "tp": tp, "fp": fp, "fn": fn}


def rnd(x):
    return None if x is None else round(x, 4)


# ------------------------------------------------------------------ column mapping

def mapping_score(expected, got):
    """expected / got: {(provider, column): target or None} -> accuracy + the wrong ones"""
    wrong = [dict(provider=p, column=c, expected=t, got=got.get((p, c), "<not mapped>"))
             for (p, c), t in sorted(expected.items(), key=lambda kv: (kv[0][0], kv[0][1]))
             if got.get((p, c), "<not mapped>") != t]
    n = len(expected)
    return {"columns": n, "right": n - len(wrong), "accuracy": rnd((n - len(wrong)) / n) if n else None,
            "wrong": wrong}


# ------------------------------------------------------------------ extraction

def extraction_score(expected, got, fields=FIELDS):
    """expected / got: {record key: {field: value}} (got: only values that passed the checks).
    a wrong value counts as a false positive AND a false negative. skills: per skill.
    -> {field: prf, "all": micro prf over the fields, "wrong": examples}"""
    counts = {f: Counter() for f in fields}
    wrong = []
    for key, exp in expected.items():
        pred = got.get(key, {})
        for f in fields:
            e, g = norm_value(f, exp.get(f)), norm_value(f, pred.get(f))
            c = counts[f]
            if f == "skills":
                e, g = e or set(), g or set()
                c["tp"] += len(e & g)
                c["fp"] += len(g - e)
                c["fn"] += len(e - g)
                continue
            if e is not None and g is not None and e == g:
                c["tp"] += 1
            elif e is not None and g is not None:
                c["fp"] += 1
                c["fn"] += 1
                wrong.append(dict(record=key, field=f, expected=exp.get(f), got=pred.get(f)))
            elif g is not None:
                c["fp"] += 1
                wrong.append(dict(record=key, field=f, expected=None, got=pred.get(f)))
            elif e is not None:
                c["fn"] += 1
    out = {f: prf(c["tp"], c["fp"], c["fn"]) for f, c in counts.items()}
    total = sum((counts[f] for f in fields), Counter())
    out["all"] = prf(total["tp"], total["fp"], total["fn"])
    out["records"] = len(expected)
    out["wrong"] = wrong
    return out


# ------------------------------------------------------------------ entity resolution

def pairs(assignment):
    """{record key: person} -> set of record-key pairs in the same person"""
    groups = defaultdict(list)
    for key, person in assignment.items():
        groups[person].append(key)
    return {p for members in groups.values() for p in itertools.combinations(sorted(members), 2)}


def pair_score(truth, got, keep=None):
    """truth / got: {record key: person id}. keep: only records whose TRUE person passes keep(person)
    (e.g. holdout people). records missing from got count as single-record people"""
    keys = [k for k in truth if keep is None or keep(truth[k])]
    t = pairs({k: truth[k] for k in keys})
    g = pairs({k: got.get(k, ("alone", k)) for k in keys})
    s = prf(len(t & g), len(g - t), len(t - g))
    s.update(records=len(keys), true_pairs=len(t), found_pairs=len(g))
    return s


# ------------------------------------------------------------------ regression check

def flatten(scores, prefix=""):
    """{"extraction": {"name": {"f1": 0.9}}} -> {"extraction.name.f1": 0.9} (numbers only)"""
    out = {}
    for k, v in scores.items():
        if isinstance(v, dict):
            out.update(flatten(v, f"{prefix}{k}."))
        elif isinstance(v, (int, float)) and not isinstance(v, bool) and k in ("precision", "recall", "f1",
                                                                              "accuracy"):
            out[prefix + k] = v
    return out


def regressions(now, baseline, tolerance=0.02):
    """-> [(metric, baseline value, now)] for every score that dropped by more than tolerance, or disappeared"""
    a, b = flatten(now), flatten(baseline)
    return [(k, b[k], a.get(k)) for k in sorted(b) if b[k] is not None and (a.get(k) is None or a[k] < b[k] - tolerance)]
