"""
rule based extraction - no LLM. also an extractor on its own (the baseline):

    [enrich] engine = "src.enrich.rules:extract"

    1. fields the provider already gave            -> method "source"
    2. email / phone / years of experience in text -> method "rules" (regex)
    3. seniority from the title's words            -> method "rules"
"""

import re

from src.enrich.redact import find_emails, find_phones
from src.enrich.schema import EnrichInput, EnrichResult, record_text, value

SOURCE_FIELDS = ["candidate_name", "email", "phone", "location", "company", "title", "years_experience"]

# "5 years", "~7 yrs exp.", "3+ yrs in the industry", "6 YOE", "Total experience: 0 years"
YEARS_RE = re.compile(r"(\d{1,2})(?:\.\d)?\s*\+?\s*(?:years?|yrs?|yoe)\b", re.I)

# titles that say nothing about seniority
VAGUE_TITLES = {"consultant", "engineer", "analyst", "associate", "member of technical staff", "individual contributor",
                "technology specialist", "senior associate", "team member"}
# checked in this order, first hit wins
SENIORITY_WORDS = [
    ("lead", r"\b(head of|principal|staff|group product manager|lead)\b"),
    ("senior", r"\b(senior|sr|sde-?3|iii)\b"),
    ("junior", r"\b(junior|jr|trainee|intern|apm|sde-?1|sde i)\b|\bi$|^associate\b|\b(sales|business development) associate\b"),
]


def seniority_from_title(title):
    """title as written -> junior | mid | senior | lead | unknown"""
    t = re.sub(r"\s+", " ", (title or "").strip().lower())
    if not t:
        return "unknown"
    if t in VAGUE_TITLES:
        return "unknown"
    t = t.replace("lead generation", "leadgen")  # "Lead Generation Executive" is not a lead role
    for level, pattern in SENIORITY_WORDS:
        if re.search(pattern, t):
            return level
    return "mid"  # a normal title without a level word, e.g. "Data Engineer", "Product Manager", "SDE-2"


def years_from_text(text):
    m = YEARS_RE.search(text or "")
    if not m:
        if re.search(r"\bfresher\b", text or "", re.I):
            return 0, re.search(r"\bfresher\b", text, re.I).group()
        return None, None
    return int(m.group(1)), m.group()


def rules_for_record(rec):
    """values for one record from rules only"""
    rid, out = rec["record_id"], []
    for f in SOURCE_FIELDS:
        v = rec.get(f)
        if v is not None and v != "":
            v = int(v) if f == "years_experience" else v
            out.append(value(rid, f, v, str(v), "source"))
    for s in rec.get("skills") or []:
        out.append(value(rid, "skills", s, s, "source"))

    text = record_text(rec)
    have = {v["field"] for v in out}
    if "email" not in have and find_emails(text):
        e = find_emails(text)[0]
        out.append(value(rid, "email", e, e, "rules"))
    if "phone" not in have and find_phones(text):
        p = find_phones(text)[0]
        out.append(value(rid, "phone", p, p, "rules"))
    if "years_experience" not in have:
        y, quote = years_from_text(text)
        if y is not None:
            out.append(value(rid, "years_experience", y, quote, "rules", 0.9))
    if rec.get("title"):
        out.append(value(rid, "seniority", seniority_from_title(rec["title"]), rec["title"], "rules", 0.9))
    return out


def extract(inp: EnrichInput) -> EnrichResult:
    return EnrichResult([v for rec in inp.records for v in rules_for_record(rec)])
