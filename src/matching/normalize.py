"""
normalisation helpers: one written form per value, so the same thing looks the same everywhere.
every function returns (normalised value, what changed or None) so the step can keep a change log.

    names      honorifics, "Last, First", spaces, CAPS, middle initials, unambiguous nicknames (lookups/nicknames.csv)
               + name_key for matching: lowercase ascii "first last"
    email      lowercase
    phone      E.164 (+919876543210) with the phonenumbers library, default country from config
    city       ", State" / "(...)" removed, old names + short forms (lookups/cities.csv)
    company    legal suffixes removed (pvt ltd, llp ...), CAPS fixed, aliases + renames (lookups/company_aliases.csv)
    title      "level + role": Sr./III/Principal ... -> Junior / - / Senior / Lead + role, special ones in titles.csv
    skills     short forms (lookups/skills.csv), else the spelling most records use
"""

import csv
import re
import unicodedata
from collections import Counter, defaultdict
from pathlib import Path

import phonenumbers

from src.enrich.rules import seniority_from_title

LOOKUPS = Path(__file__).parent / "lookups"


def load_lookup(name):
    """csv with a header, '#' lines are comments -> {alias (lowercase): [values]}"""
    out = defaultdict(list)
    with open(LOOKUPS / name, newline="") as f:
        rows = [r for r in csv.reader(f) if r and not r[0].startswith("#")]
    for alias, value in rows[1:]:
        out[alias.strip().lower()].append(value.strip())
    return out


CITIES = load_lookup("cities.csv")
NICKNAMES = load_lookup("nicknames.csv")
COMPANIES = load_lookup("company_aliases.csv")
TITLES = load_lookup("titles.csv")
SKILLS = load_lookup("skills.csv")


def ascii_fold(s):
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode()


def spaces(s):
    return re.sub(r"\s+", " ", str(s)).strip()


def nice_case(s):
    """only fix ALL CAPS / all lowercase text, leave mixed case alone (iOS, McDonald, PayLattice)"""
    if s.isupper() or s.islower():
        return " ".join(w[:1].upper() + w[1:].lower() for w in s.split(" "))
    return s


# ------------------------------------------------------------------ names

HONORIFIC = re.compile(r"^(mr|mrs|ms|miss|dr|prof|shri|smt)\.?\s+", re.I)


def normalize_name(name):
    if not name:
        return None, None
    changes = []
    s = spaces(name)
    if s != name:
        changes.append("spaces")
    if HONORIFIC.match(s):
        s, _ = HONORIFIC.subn("", s)
        changes.append("honorific")
    if "," in s:  # "Kapoor, Ravi" -> "Ravi Kapoor"
        last, _, first = s.partition(",")
        s = spaces(f"{first} {last}")
        changes.append("last, first")
    cased = nice_case(s)
    if cased != s:
        s = cased
        changes.append("capitals")
    parts = s.split(" ")
    if len(parts) > 2 and all(re.fullmatch(r"[A-Z]\.?", p) for p in parts[1:-1]):  # "Sameer A. Menon"
        s = f"{parts[0]} {parts[-1]}"
        changes.append("middle initial")
    first = s.split(" ")[0].lower()
    formal = NICKNAMES.get(first, [])
    if len(formal) == 1 and len(s.split(" ")) > 1:  # unambiguous nickname only
        s = formal[0].title() + s[len(first):]
        changes.append("nickname")
    return s, ", ".join(changes) or None


def name_key(name):
    """for matching: lowercase ascii, letters only, "first last" """
    if not name:
        return None
    words = re.sub(r"[^a-z ]", " ", ascii_fold(name).lower()).split()
    return " ".join([words[0], words[-1]]) if len(words) > 1 else (words[0] if words else None)


# ------------------------------------------------------------------ contact

def normalize_email(email):
    if not email:
        return None, None
    e = email.strip().lower()
    return e, ("lowercase" if e != email else None)


def normalize_phone(phone, country="IN"):
    if not phone:
        return None, None
    try:
        p = phonenumbers.parse(phone, country)
    except phonenumbers.NumberParseException:
        return None, f"not a phone number: {phone}"
    if not phonenumbers.is_possible_number(p):
        return None, f"not a phone number: {phone}"
    e164 = phonenumbers.format_number(p, phonenumbers.PhoneNumberFormat.E164)
    return e164, ("E.164" if e164 != phone else None)


# ------------------------------------------------------------------ city

def normalize_city(city):
    if not city:
        return None, None
    s = spaces(re.sub(r"\(.*?\)", "", city))  # "Remote (India)" -> "Remote"
    changes = ["(...) removed"] if s != spaces(city) else []
    if "," in s:  # "Pune, MH" -> "Pune"
        s = s.split(",")[0].strip()
        changes.append("state removed")
    if s.lower() in CITIES:
        new = CITIES[s.lower()][0]
        if new != s:
            changes.append(f"alias {s} -> {new}")
        s = new
    else:
        cased = nice_case(s)
        if cased != s:
            changes.append("capitals")
        s = cased
    return s, ", ".join(changes) or None


# ------------------------------------------------------------------ company

LEGAL = re.compile(r"\b(pvt\.?|private|ltd\.?|limited|llp|inc\.?|corp\.?|co\.?)(?=\s|$)", re.I)


def company_key(name):
    """lowercase, no punctuation, no legal suffixes: "Nimbus Analytics Pvt. Ltd." -> "nimbus analytics" """
    s = LEGAL.sub(" ", name)
    return spaces(re.sub(r"[^\w\s]", " ", s).lower())


def normalize_company(name):
    if not name:
        return None, None
    key = company_key(name)
    if key in COMPANIES:
        new = COMPANIES[key][0]
        return new, (f"alias {name} -> {new}" if new != name else None)
    for canonical in {v[0] for v in COMPANIES.values()}:  # a known company written differently
        if company_key(canonical) == key:
            return canonical, (f"{name} -> {canonical}" if canonical != name else None)
    s = nice_case(spaces(LEGAL.sub(" ", name).strip(" .,")))
    return s, (f"{name} -> {s}" if s != name else None)


# ------------------------------------------------------------------ title

LEVEL_PREFIX = re.compile(r"^(senior|sr\.?|junior|jr\.?|lead|principal|staff|trainee|intern|associate)\s+", re.I)
ROMAN = re.compile(r"\s+(i{1,3})$", re.I)
PREFIX = {"junior": "Junior ", "mid": "", "senior": "Senior ", "lead": "Lead ", "unknown": ""}
ACRONYMS = {"ios": "iOS", "ml": "ML", "qa": "QA", "ui": "UI", "ux": "UX", "etl": "ETL", "sre": "SRE", "sdet": "SDET",
            "devops": "DevOps", "ai": "AI", "it": "IT", "hr": "HR", "api": "API", "java": "Java"}


def title_case(s):
    return " ".join(ACRONYMS.get(w.lower(), w[:1].upper() + w[1:].lower() if (s.isupper() or s.islower()) else w)
                    for w in s.split(" "))


def normalize_title(title):
    if not title:
        return None, None
    s = spaces(title)
    plain = spaces(re.sub(r"\((?!\s*team lead).*?\)", "", s, flags=re.I))  # "SDE-3 (Java)" -> "SDE-3" for the lookup
    for t in (s, plain):
        if t.lower() in TITLES:
            new = TITLES[t.lower()][0]
            return new, (f"{title} -> {new}" if new != title else None)
    level = seniority_from_title(s)
    if level == "unknown":  # "Consultant", "Senior Associate": nothing to standardise
        return title_case(s), None
    # take the level words off the front ("Sr. Test Engineer") and the end ("Data Scientist III", "(Team Lead)").
    # anything else is part of the role name: "Sales Trainee", "Lead Generation Executive" stay as they are
    role = re.sub(r"\(\s*team lead\s*\)", "", plain if plain != s else s, flags=re.I).strip()
    if not role.lower().startswith("lead generation"):
        while LEVEL_PREFIX.match(role):
            role = LEVEL_PREFIX.sub("", role, count=1)
    role = spaces(ROMAN.sub("", role))
    if role == plain or not role:  # no level words to replace
        return title_case(s), None
    new = PREFIX[level] + title_case(role)
    return new, (f"{title} -> {new}" if new != title else None)


# ------------------------------------------------------------------ skills

def skill_spellings(all_skills):
    """most common spelling of each skill in the data: {"python": "Python", ...}"""
    by_key = defaultdict(Counter)
    for s in all_skills:
        by_key[spaces(s).lower()][spaces(s)] += 1
    return {k: c.most_common(1)[0][0] for k, c in by_key.items()}


def normalize_skill(skill, spellings):
    key = spaces(skill).lower()
    if key in SKILLS:
        return SKILLS[key][0]
    return spellings.get(key, spaces(skill))
