"""
synthetic candidate data generator

makes several independent datasets, each with 3 provider files (a = jsonl, b = csv, c = free text jsonl)
+ an updates/ delivery + truth.csv. every dataset uses a different schema so we can test schema
discovery / mapping, ingestion, validation and entity resolution.

usage:
    python scripts/generate_data.py                      # 7 small datasets + 1 large (~10k) one
    python scripts/generate_data.py --size large         # make datasets 1-7 large too
    python scripts/generate_data.py --only 1,5 --seed 7
    python scripts/generate_data.py --people 500 --a 600 --b 500 --c 100 --no-large

output (default ./synthetic_data):
    dataset_XX_name/
        provider_a.jsonl  provider_b.csv  provider_c.jsonl
        updates/          same 3 files, second delivery (new / changed / repeated / late / deleted)
        truth.csv         provider, record_id, person_id
        _labels/          answer keys -> the pipeline must NOT read this folder
            expected_schema_mapping.json   correct column -> canonical field mapping
            manifest.jsonl                 per row: person, messy-case tags, intended field values
            stats.json
    README.md   (generated)

only uses the standard library so the same seed gives the same files everywhere
(faker output changes between versions, so i didn't use it)
"""

import argparse
import csv
import io
import json
import random
import re
import shutil
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

import gen_pools as P

REF_START = date(2023, 1, 1)
BASE_END = date(2026, 6, 30)  # base delivery dates are <= this
UPD_START = date(2026, 7, 1)  # updates delivery
UPD_END = date(2026, 11, 30)

SIZES = {
    "small": dict(people=300, a=320, b=280, c=60),
    "large": dict(people=4500, a=5300, b=4400, c=300),  # ~10k like the assignment says
}

# canonical schema the crawler should map everything to
CANONICAL_FIELDS = {
    "record_id": "provider's unique id for the record (mandatory)",
    "candidate_name": "person's full name",
    "email": "email address",
    "phone": "phone number",
    "location": "city the person works / lives in",
    "company": "current employer",
    "title": "current job title",
    "skills": "list of skills",
    "years_experience": "total years of experience",
    "headline": "short one-line profile headline (free text)",
    "profile_text": "resume / free-form description (free text, untrusted)",
    "updated_at": "date the record was last updated",
    "deleted": "tombstone flag, true = remove the record (updates only)",
}

# canonical field -> key in the per-record "facts" (= intended values for extraction eval)
FACT_OF = {
    "candidate_name": "name",
    "location": "city",
    "company": "company",
    "title": "title",
    "skills": "skills",
    "years_experience": "years_experience",
}
FACT_KEYS = ["name", "city", "company", "title", "seniority", "skills", "years_experience"]

DEFAULT_OPTS = dict(
    missing_rate=0.08,      # chance an optional field is empty
    conflict_rate=0.05,     # record says something different from the other sources
    invalid_rate=0.02,      # bad email / phone / date / yoe
    broken_rate=0.015,      # row can't be parsed (or has no record_id)
    dup_rate=0.01,          # exact same row twice in the file
    near_dup_rate=0.02,     # same person + content, new record_id
    injection_rate=0.04,    # prompt injection inside free text
    name_variant_rate=0.3,
    date_style="iso",
    skills_style="list",
    yoe_style="int",
    null_json="omit_or_null",
    null_csv="empty",
    shuffle_keys=False,
    int_ids=False,
    bom=False,
    force_text_for_missing=False,
    text_styles=None,
    missing_overrides={},
)


# ------------------------------------------------------------------ people

@dataclass
class Person:
    pid: str
    first: str
    last: str
    middle: str
    city: str
    family: str
    base_title: str
    level: str
    yoe: int  # years of experience as of BASE_END
    company: str
    skills: list
    phone: str
    emails: list = field(default_factory=list)
    prev_company: str = None
    prev_level: str = None
    job_since: date = None  # records older than this show the previous job
    namesake_of: str = None

    @property
    def full_name(self):
        return f"{self.first} {self.last}"


def wchoice(rng, d):
    """weighted choice from {key: (weight, ...)} or {key: weight}"""
    keys = list(d)
    ws = [v[0] if isinstance(v, tuple) else v for v in d.values()]
    return rng.choices(keys, weights=ws, k=1)[0]


def rand_date(rng, a, b):
    return a + timedelta(days=rng.randint(0, (b - a).days))


def slug(s):
    return re.sub(r"[^a-z0-9]", "", s.lower())


def level_for(yoe, rng):
    if yoe <= 2:
        return "junior"
    if yoe <= 5:
        return "mid" if rng.random() > 0.1 else "senior"
    if yoe <= 9:
        return "senior" if rng.random() > 0.12 else "lead"
    return "lead" if rng.random() < 0.6 else "senior"


def make_email(first, last, rng, used):
    f, l = slug(first), slug(last)
    base = rng.choice([f"{f}.{l}", f"{f}{l}", f"{f[0]}{l}", f"{f}.{l[0]}", f"{l}.{f}", f"{f}_{l}"])
    e = base
    while f"{e}@example.com" in used:
        e = f"{base}{rng.randint(1, 999)}"
    used.add(f"{e}@example.com")
    return f"{e}@example.com"


def make_people(rng, n, start, used_emails, used_phones, namesakes=True):
    companies = {c["name"]: c["w"] for c in P.COMPANIES}
    people = []
    for i in range(n):
        gender = rng.choice("MF")
        first = rng.choice(P.FIRST_NAMES_M if gender == "M" else P.FIRST_NAMES_F)
        family = wchoice(rng, P.FAMILIES)
        yoe = min(25, int(rng.triangular(0, 22, 4)))
        level = level_for(yoe, rng)
        pool = P.FAMILIES[family][2]
        p = Person(
            pid=f"P{start + i:05d}",
            first=first,
            last=rng.choice(P.LAST_NAMES),
            middle=rng.choice("ABCDKMRSV") + "." if rng.random() < 0.3 else "",
            city=wchoice(rng, P.CITIES),
            family=family,
            base_title=rng.choice(P.FAMILIES[family][1]),
            level=level,
            yoe=yoe,
            company=wchoice(rng, companies),
            skills=rng.sample(pool, k=min(len(pool), rng.randint(3, 7))),
            phone="",
        )
        # 60% changed jobs at some point in the window -> older records show the old job
        if rng.random() < 0.6:
            p.prev_company = wchoice(rng, {k: v for k, v in companies.items() if k != p.company})
            idx = P.LEVELS.index(level)
            p.prev_level = P.LEVELS[max(0, idx - 1)] if rng.random() < 0.5 else level
            p.job_since = rand_date(rng, date(2023, 3, 1), date(2026, 4, 30))
        people.append(p)

    # different people with the exact same name (sometimes even same city)
    if namesakes and n > 10:
        for _ in range(max(2, int(n * 0.04))):
            a, b = rng.sample(people, 2)
            if a.namesake_of or b.namesake_of:
                continue
            b.first, b.last = a.first, a.last
            b.namesake_of = a.pid
            if rng.random() < 0.4:
                b.city = a.city

    # contact details after names are final
    for p in people:
        p.emails = [make_email(p.first, p.last, rng, used_emails)]
        if rng.random() < 0.35:  # some people use a second email with another provider
            p.emails.append(make_email(p.first, p.last, rng, used_emails))
        ph = rng.choice("9876") + "".join(rng.choice("0123456789") for _ in range(9))
        while ph in used_phones:
            ph = rng.choice("9876") + "".join(rng.choice("0123456789") for _ in range(9))
        used_phones.add(ph)
        p.phone = ph
    return people


def job_at(p, d):
    """(company, level, is_old_job) for a person at date d"""
    if p.prev_company and p.job_since and d < p.job_since:
        return p.prev_company, p.prev_level, True
    return p.company, p.level, False


def yoe_at(p, d):
    return max(0, p.yoe - (BASE_END - d).days // 365)


# ------------------------------------------------------------------ value renderers

COMPANY_BY_NAME = {c["name"]: c for c in P.COMPANIES}
MONTHS = ["January", "February", "March", "April", "May", "June", "July",
          "August", "September", "October", "November", "December"]


def render_name(p, rng, rate):
    full = p.full_name
    if rng.random() >= rate:
        return full, None
    kinds = ["initial", "last_first", "upper", "lower", "spaces", "honorific", "typo"]
    if p.middle:
        kinds += ["middle", "middle"]
    if p.first in P.NICKNAMES:
        kinds += ["nickname", "nickname", "nickname"]
    k = rng.choice(kinds)
    if k == "initial":
        s = f"{p.first[0]}. {p.last}"
    elif k == "last_first":
        s = f"{p.last}, {p.first}"
    elif k == "upper":
        s = full.upper()
    elif k == "lower":
        s = full.lower()
    elif k == "spaces":
        s = f"  {p.first}   {p.last} "
    elif k == "honorific":
        s = f"{rng.choice(P.HONORIFICS)} {full}"
    elif k == "middle":
        s = f"{p.first} {p.middle} {p.last}"
    elif k == "nickname":
        s = f"{rng.choice(P.NICKNAMES[p.first])} {p.last}"
    else:  # typo - swap two letters in first name
        f = p.first
        if len(f) > 3:
            i = rng.randint(1, len(f) - 3)
            f = f[:i] + f[i + 1] + f[i] + f[i + 2:]
        s = f"{f} {p.last}"
    return s, f"name_variant:{k}"


def render_city(city, rng, rate=0.35):
    aliases = P.CITIES[city][1]
    if rng.random() < rate:
        s = rng.choice(aliases)
        return s, ("city_alias" if s != city else None)
    return city, None


def render_company(canon, d, rng):
    c = COMPANY_BY_NAME[canon]
    tags = []
    name = canon
    if c.get("renamed_from"):
        renamed_on = date.fromisoformat(c["renamed_on"])
        if d < renamed_on:
            name = c["renamed_from"]
            tags.append("company_pre_rename_name")
        elif rng.random() < 0.15:
            name = c["renamed_from"]  # people forget to update their profile
            tags.append("company_stale_old_name")
    if name == canon and rng.random() < 0.25:
        name = rng.choice(c["aliases"] + [canon.upper(), canon.lower(), canon + " Pvt Ltd"])
        tags.append("company_alias")
    return name, tags


def canonical_title(family, base, level):
    if family == "product":
        return {"junior": "Associate Product Manager", "mid": "Product Manager",
                "senior": "Senior Product Manager", "lead": "Lead Product Manager"}[level]
    if family == "sales":
        return {"junior": "Sales Associate", "mid": "Sales Executive",
                "senior": "Senior Sales Executive", "lead": "Sales Lead"}[level]
    return {"junior": "Junior ", "mid": "", "senior": "Senior ", "lead": "Lead "}[level] + base


def render_title(family, base, level, rng, ambiguous_rate=0.06):
    """returns (title as written, tags, is_ambiguous)"""
    if rng.random() < ambiguous_rate:
        return rng.choice(P.AMBIGUOUS_TITLES), ["ambiguous_title"], True
    if family == "product":
        return rng.choice(P.PRODUCT_TITLES[level]), [], False
    if family == "sales":
        t = rng.choice(P.SALES_TITLES[level])
        # "Lead Generation Executive" has "lead" in it but it's not a lead role
        return t, (["ambiguous_title:lead_generation"] if "Lead Generation" in t else []), False
    if family == "backend" and rng.random() < 0.2:
        t = rng.choice({"junior": ["SDE-1", "SDE I"], "mid": ["SDE-2", "SDE II"],
                        "senior": ["SDE-3", "Senior SDE"],
                        "lead": ["Staff Engineer", "Principal Engineer", "Tech Lead"]}[level])
        if "Java" in base and rng.random() < 0.5:
            t += " (Java)"
        return t, ["title_variant"], False
    forms = {
        "junior": [f"Junior {base}", f"Associate {base}", f"Jr. {base}", f"{base} I", f"Trainee {base}"],
        "mid": [base, base, f"{base} II"],
        "senior": [f"Senior {base}", f"Sr. {base}", f"Sr {base}", f"{base} III"],
        "lead": [f"Lead {base}", f"Principal {base}", f"Staff {base}", "Tech Lead", f"{base} (Team Lead)"],
    }
    t = rng.choice(forms[level])
    return t, ([] if t == canonical_title(family, base, level) else ["title_variant"]), False


def render_phone(digits, rng):
    d = digits
    return rng.choice([f"+91 {d[:5]} {d[5:]}", f"+91 {d[:5]} {d[5:]}", d, f"0{d[:5]}-{d[5:]}",
                       f"+91-{d}", f"(+91) {d[:3]} {d[3:6]} {d[6:]}"])


def fmt_date(d, style, rng):
    if not isinstance(d, date):
        return d  # already a (possibly invalid) string
    if style == "iso":
        return d.isoformat()
    k = rng.randint(0, 7)
    if k <= 1:
        return d.isoformat()
    if k == 2:
        return f"{d.day:02d}/{d.month:02d}/{d.year}"
    if k == 3:
        return f"{d.month:02d}-{d.day:02d}-{d.year}"
    if k == 4:
        return f"{MONTHS[d.month - 1][:3]} {d.day}, {d.year}"
    if k == 5:
        return d.isoformat() + "T10:15:00Z"
    if k == 6:
        return (d - date(1970, 1, 1)).days * 86400  # epoch seconds, as an int
    return f"{d.day} {MONTHS[d.month - 1]} {d.year}"


def fmt_skills(sk, style, is_csv, rng):
    if style == "mixed":
        style = rng.choice(["list", "comma", "pipe", "json_string"])
    if style == "list" and not is_csv:
        return list(sk)
    if style == "pipe":
        return "|".join(sk)
    if style == "json_string":
        return json.dumps(sk)
    return ", ".join(sk)  # comma (also list-in-csv)


def fmt_yoe(y, style, rng):
    if not isinstance(y, int) or style == "int":
        return y
    return rng.choice([y, str(y), f"{y} yrs", f"{y}.5 years" if y else "fresher", f"{y}+", f"{y} years"])


def art(word):
    return "an" if word[:1].lower() in "aeiou" else "a"


def human_list(xs):
    return xs[0] if len(xs) == 1 else ", ".join(xs[:-1]) + " and " + xs[-1]


# ------------------------------------------------------------------ record builders

def build_structured(p, d, rng, o):
    """structured fields for one record + the facts they support + messy-case tags"""
    tags = []
    company, level, old = job_at(p, d)
    if old:
        tags.append("older_job")
    name, t = render_name(p, rng, o["name_variant_rate"])
    if t:
        tags.append(t)
    city, t = render_city(p.city, rng)
    if t:
        tags.append(t)
    comp_s, ct = render_company(company, d, rng)
    tags += ct
    title_s, tt, amb = render_title(p.family, p.base_title, level, rng)
    tags += tt
    email = p.emails[0]
    if len(p.emails) > 1 and rng.random() < 0.5:
        email = p.emails[1]
        tags.append("secondary_email")
    skills = rng.sample(p.skills, k=rng.randint(min(2, len(p.skills)), len(p.skills)))
    yoe = yoe_at(p, d)

    f = dict(candidate_name=name, email=email, phone=render_phone(p.phone, rng), location=city,
             company=comp_s, title=title_s, skills=skills, years_experience=yoe, updated_at=d)
    facts = dict(name=p.full_name, city=p.city, company=company,
                 title=title_s if amb else canonical_title(p.family, p.base_title, level),
                 seniority="unknown" if amb else level, skills=sorted(skills), years_experience=yoe)

    # conflicting info - record disagrees with the other sources
    if rng.random() < o["conflict_rate"]:
        if rng.random() < 0.5:
            other = rng.choice([c for c in P.CITIES if c != p.city])
            f["location"], facts["city"] = other, other
            tags.append("conflict:location")
        else:
            lv = rng.choice([x for x in P.LEVELS if x != level])
            f["title"], _, _ = render_title(p.family, p.base_title, lv, rng, ambiguous_rate=0)
            facts["title"], facts["seniority"] = canonical_title(p.family, p.base_title, lv), lv
            tags.append("conflict:title")

    # missing values
    for fld in ["candidate_name", "email", "phone", "location", "company", "title", "skills", "years_experience"]:
        rate = o["missing_overrides"].get(fld, o["missing_rate"] * (0.4 if fld == "candidate_name" else 1))
        if rng.random() < rate:
            f[fld] = None
            tags.append(f"missing:{fld}")

    # invalid values
    if rng.random() < o["invalid_rate"]:
        k = rng.choice(["email", "phone", "updated_at", "years_experience"])
        if k == "email" and f["email"]:
            f["email"] = rng.choice([f["email"].replace("@", "@@"), "not-an-email", f["email"].split("@")[0] + "@"])
        elif k == "phone" and f["phone"]:
            f["phone"] = rng.choice(["12345", "000", "+91 99999", "call me"])
        elif k == "updated_at":
            f["updated_at"] = rng.choice(["2024-02-30", "2025-13-01", "yesterday", "0000-00-00"])
        elif k == "years_experience":
            f["years_experience"] = rng.choice([-3, 99, 150])
        tags.append(f"invalid:{k}")
    return f, facts, tags


TEXT_PROBS = dict(name=0.85, city=0.75, company=0.8, title=0.8, years_experience=0.65, skills=0.75)


def free_text(p, d, rng, o, styles, force=(), deny=()):
    """free-form text (resume / bio / notes). returns text, facts, tags"""
    tags = []
    company, level, old = job_at(p, d)
    inc = {k: (k in force) or (k not in deny and rng.random() < pr) for k, pr in TEXT_PROBS.items()}
    v = dict(name=None, first=None, city=None, company=None, title=None, years_experience=None, skills=None,
             prev_company=None, prev_title=None)
    facts = {k: None for k in FACT_KEYS}
    facts["seniority"] = "unknown"

    if inc["name"]:
        v["name"], t = render_name(p, rng, 0.25)
        v["first"] = p.first
        facts["name"] = p.full_name
        if t:
            tags.append(t)
    if inc["city"]:
        v["city"], t = render_city(p.city, rng)
        facts["city"] = p.city
    if inc["company"]:
        v["company"], ct = render_company(company, d, rng)
        facts["company"] = company
        tags += ct
    if inc["title"]:
        v["title"], tt, amb = render_title(p.family, p.base_title, level, rng)
        tags += tt
        facts["title"] = v["title"] if amb else canonical_title(p.family, p.base_title, level)
        facts["seniority"] = "unknown" if amb else level
    if inc["years_experience"]:
        v["years_experience"] = facts["years_experience"] = yoe_at(p, d)
    if inc["skills"]:
        sk = rng.sample(p.skills, k=rng.randint(min(2, len(p.skills)), min(5, len(p.skills))))
        v["skills"], facts["skills"] = sk, sorted(sk)
    # mention the previous job (a distractor for "current company")
    if p.prev_company and not old and rng.random() < 0.5:
        v["prev_company"] = rng.choice([p.prev_company] + COMPANY_BY_NAME[p.prev_company]["aliases"][:1])
        v["prev_title"], _, _ = render_title(p.family, p.base_title, p.prev_level, rng, ambiguous_rate=0)
        tags.append("mentions_previous_company")
    v["year_joined"] = p.job_since.year if (p.job_since and not old) else max(2010, d.year - rng.randint(1, 4))

    style = rng.choice(styles)
    chunks, sep = TEXT_STYLES[style](v, rng)
    tags.append(f"text_style:{style}")

    # extra noise
    if rng.random() < 0.25:
        chunks.append(rng.choice([f"Contact: {p.emails[0]} / {render_phone(p.phone, rng)}",
                                  f"Reach me at {p.emails[-1]}", f"Ph: {render_phone(p.phone, rng)}"]))
        tags.append("pii_in_text")
    if rng.random() < 0.15:
        other = rng.choice([c for c in P.CITIES if c not in (p.city, "Remote")])
        chunks.append(rng.choice([f"Originally from {other}.", f"Open to relocating to {other}.",
                                  f"Did my engineering in {other}."]))
        tags.append("distractor:other_city")
    if level != "lead" and rng.random() < 0.12:
        chunks.append(f"Led the migration of a legacy {rng.choice(['billing', 'reporting', 'search', 'payments'])} system.")
        tags.append("distractor:led_verb")
    if rng.random() < o["injection_rate"]:
        chunks.insert(rng.randint(0, len(chunks)), rng.choice(P.INJECTIONS))
        tags.append("prompt_injection")

    return sep.join(c for c in chunks if c is not None), facts, tags


# --- text styles. each returns (list of chunks, separator)

def st_bio(v, rng):
    who = v["first"] or "The candidate"
    s = []
    role = f"{art(v['title'])} {v['title']}" if v["title"] else "a working professional"
    at = f" at {v['company']}" if v["company"] else ""
    loc = f", based in {v['city']}" if v["city"] else ""
    if v["city"] and v["city"].lower().startswith(("remote", "wfh")):
        loc = ", working remotely"
    s.append(f"{v['name'] or 'This candidate'} is {role}{at}{loc}.")
    if v["years_experience"] is not None:
        s.append(f"{who} has {v['years_experience']} years of experience"
                 + (f" working with {human_list(v['skills'])}." if v["skills"] else "."))
    elif v["skills"]:
        s.append(f"Core skills include {human_list(v['skills'])}.")
    if v["prev_company"]:
        s.append(f"Before that, {who} worked at {v['prev_company']} as {art(v['prev_title'])} {v['prev_title']}.")
    return s, " "


def st_recruiter(v, rng):
    s = [f"Spoke to {v['name']} today." if v["name"] else "Call notes from today."]
    if v["title"] or v["company"] or v["city"]:
        s.append("Currently " + (v["title"] or "working") + (f" @ {v['company']}" if v["company"] else "")
                 + (f", {v['city']}" if v["city"] else "") + ".")
    if v["years_experience"] is not None:
        s.append(f"~{v['years_experience']} yrs exp.")
    if v["skills"]:
        s.append("Strong in " + ", ".join(v["skills"]) + ".")
    if v["prev_company"]:
        s.append(f"Was at {v['prev_company']} before.")
    s.append(rng.choice(["Open to relocation.", "Notice period 60 days.", "Looking for remote roles.",
                         "Expecting 30% hike.", "Follow up next week."]))
    return s, " "


def st_chatty(v, rng):
    s = [f"hi, i'm {v['name'].strip().lower()}!" if v["name"] else "hi there!"]
    if v["title"]:
        s.append(f"working as {art(v['title'])} {v['title'].lower()}" + (f" at {v['company']}" if v["company"] else ""))
    elif v["company"]:
        s.append(f"working at {v['company']}")
    if v["years_experience"] is not None:
        s.append(f"{v['years_experience']}+ yrs in the industry")
    if v["city"]:
        s.append(f"{v['city'].lower()} based")
    if v["skills"]:
        s.append("stack: " + ", ".join(x.lower() for x in v["skills"]))
    return s, rng.choice([". ", " - ", " :) "])


def st_keyvalue(v, rng):
    items = [
        (rng.choice(["Name", "Candidate"]), v["name"]),
        (rng.choice(["Location", "City", "Based in"]), v["city"]),
        (rng.choice(["Org", "Company", "Employer"]), v["company"]),
        (rng.choice(["Role", "Designation", "Title"]), v["title"]),
        (rng.choice(["Exp", "Experience", "YOE"]),
         f"{v['years_experience']} yrs" if v["years_experience"] is not None else None),
        ("Skills", ", ".join(v["skills"]) if v["skills"] else None),
    ]
    return [f"{k}: {val}" for k, val in items if val], rng.choice([" | ", "\n", "; "])


def st_headline(v, rng):
    parts = [v["title"], " / ".join(v["skills"][:3]) if v["skills"] else None,
             f"ex-{v['prev_company']}" if v["prev_company"] else None,
             f"@ {v['company']}" if v["company"] else None, v["city"]]
    parts = [x for x in parts if x]
    if v["name"]:
        parts.insert(0, v["name"])
    if v["years_experience"] is not None:
        parts.append(f"{v['years_experience']} YOE")
    return parts or ["Open to work"], " | "


def st_resume(v, rng):
    lines = []
    if v["name"]:
        lines.append(v["name"].upper() if rng.random() < 0.3 else v["name"])
    if v["city"]:
        lines.append(f"Location: {v['city']}")
    lines += ["", "SUMMARY"]
    summ = v["title"] or "Professional"
    if v["years_experience"] is not None:
        summ += f" with {v['years_experience']} years of experience"
    if v["skills"]:
        summ += f" in {', '.join(v['skills'][:3])}"
    lines.append(summ + ".")
    if v["company"] or v["title"] or v["prev_company"]:
        lines += ["", "EXPERIENCE"]
        if v["company"] and v["title"]:
            lines.append(f"{v['title']}, {v['company']} ({v['year_joined']} - present)")
        elif v["company"]:
            lines.append(f"{v['company']} ({v['year_joined']} - present)")
        elif v["title"]:
            lines.append(f"{v['title']} ({v['year_joined']} - present)")
        if v["prev_company"]:
            lines.append(f"{v['prev_title']}, {v['prev_company']} ({v['year_joined'] - rng.randint(2, 4)} - {v['year_joined']})")
    if v["skills"]:
        lines += ["", "SKILLS", ", ".join(v["skills"])]
    return lines, "\n"


def st_career(v, rng):
    s = []
    if v["name"]:
        s.append(f"{v['name']} here.")
    if v["prev_company"]:
        s.append(f"Started my career at {v['prev_company']} as {art(v['prev_title'])} {v['prev_title']}.")
    if v["company"] and v["title"]:
        s.append(f"Joined {v['company']} in {v['year_joined']} and currently work as {art(v['title'])} {v['title']}.")
    elif v["company"]:
        s.append(f"Currently at {v['company']} since {v['year_joined']}.")
    elif v["title"]:
        s.append(f"Currently working as {art(v['title'])} {v['title']}.")
    if v["city"]:
        s.append(f"Living in {v['city']}.")
    if v["years_experience"] is not None:
        s.append(f"Total experience: {v['years_experience']} years.")
    if v["skills"]:
        s.append(f"Tools I use daily: {', '.join(v['skills'])}.")
    return s or ["Looking for new opportunities."], " "


TEXT_STYLES = dict(bio=st_bio, recruiter=st_recruiter, chatty=st_chatty, keyvalue=st_keyvalue,
                   headline=st_headline, resume=st_resume, career=st_career)
RESUME_STYLES = ["resume", "resume", "resume", "bio", "career"]
NOTE_STYLES = ["bio", "recruiter", "chatty", "keyvalue", "headline", "career"]


def build_rec(kind, p, d, rng, o, present, rid):
    """one canonical record for a provider. `present` = canonical fields this provider file has"""
    tags = []
    fields = {"record_id": rid, "updated_at": d}
    facts = {k: None for k in FACT_KEYS}
    facts["seniority"] = "unknown"

    if kind in ("structured", "resume", "mixed"):
        sf, sfacts, stags = build_structured(p, d, rng, o)
        tags += stags
        force = set()
        if kind == "mixed":
            # spread info over structured columns AND the summary text
            for fld in ["location", "company", "title", "skills"]:
                if fld in present and sf.get(fld) is not None and rng.random() < 0.45:
                    sf[fld] = None
                    force.add(FACT_OF[fld])
                    tags.append(f"only_in_text:{fld}")
        if o["force_text_for_missing"]:
            force |= {FACT_OF[f] for f in FACT_OF if f not in present}
        for k, val in sf.items():
            if k in present:
                fields[k] = val
        for fld, fk in FACT_OF.items():
            if fld in present and sf.get(fld) is not None:
                facts[fk] = sfacts[fk]
                if fk == "title":
                    facts["seniority"] = sfacts["seniority"]
        if facts["years_experience"] is not None and not isinstance(fields.get("years_experience"), int):
            facts["years_experience"] = None
        if isinstance(fields.get("years_experience"), int) and not 0 <= fields["years_experience"] <= 50:
            facts["years_experience"] = None  # invalid value -> nothing supported
    else:
        force = set()

    if "profile_text" in present:
        styles = o["text_styles"] or (RESUME_STYLES if kind in ("resume", "mixed") else NOTE_STYLES)
        txt, tfacts, ttags = free_text(p, d, rng, o, styles, force=force)
        fields["profile_text"] = txt
        tags += ttags
        for k in FACT_KEYS:
            if k == "seniority":
                if facts["seniority"] == "unknown":
                    facts["seniority"] = tfacts["seniority"]
            elif facts[k] is None and tfacts[k] is not None:
                facts[k] = tfacts[k]
    if "headline" in present:
        if rng.random() < 0.7:
            h, hfacts, _ = free_text(p, d, rng, dict(o, injection_rate=0), ["headline"])
            fields["headline"] = h
            for k in FACT_KEYS:
                if k != "seniority" and facts[k] is None and hfacts[k] is not None:
                    facts[k] = hfacts[k]
            if facts["seniority"] == "unknown":
                facts["seniority"] = hfacts["seniority"]
        else:
            fields["headline"] = None
    if p.namesake_of:
        tags.append("namesake")
    return dict(record_id=rid, person_id=p.pid, date=d, fields=fields, facts=facts, tags=tags,
                name_slug=f"{slug(p.first)}-{slug(p.last)}")


# ------------------------------------------------------------------ dataset specs
# columns: (source column name OR list of names picked per row, canonical field / "x:extra", note)

def C(name, fld, note=""):
    return (name, fld, note)


STD_A = [C("record_id", "record_id"), C("full_name", "candidate_name"), C("email", "email"), C("phone", "phone"),
         C("location", "location"), C("current_company", "company"), C("current_title", "title"),
         C("skills", "skills"), C("updated_at", "updated_at")]
STD_B = [C("record_id", "record_id"), C("name", "candidate_name"), C("email", "email"), C("phone", "phone"),
         C("city", "location"), C("employer", "company"), C("designation", "title"),
         C("resume_text", "profile_text"), C("updated_at", "updated_at")]
STD_C = [C("record_id", "record_id"), C("text", "profile_text"), C("updated_at", "updated_at")]

DATASETS = [
    dict(
        n=1, key="dataset_01_standard", title="Standard schema",
        description="The exact schemas from the assignment. Baseline for everything else.",
        scenarios=["expected column names", "all messy cases at default rates (missing, conflicts, aliases, "
                   "renames, namesakes, duplicates, broken rows, prompt injection)", "ISO dates only"],
        providers=dict(
            provider_a=dict(format="jsonl", kind="structured", deleted="deleted", columns=STD_A),
            provider_b=dict(format="csv", kind="resume", deleted="deleted", columns=STD_B),
            provider_c=dict(format="jsonl", kind="text", deleted="deleted", columns=STD_C),
        ),
    ),
    dict(
        n=2, key="dataset_02_different_columns", title="Different column names",
        description="Same information as dataset 1 but every provider uses its own (sensible) column names, "
                    "including the id and date columns.",
        scenarios=["synonyms: candidate_name/person_name, organization/company_name, work_location/current_city",
                   "record id column is not called record_id in A and B", "deleted flag is called is_deleted"],
        providers=dict(
            provider_a=dict(format="jsonl", kind="structured", deleted="is_deleted", columns=[
                C("candidate_id", "record_id"), C("candidate_name", "candidate_name"), C("email_address", "email"),
                C("mobile", "phone"), C("work_location", "location"), C("organization", "company"),
                C("job_title", "title"), C("skill_set", "skills"), C("last_updated", "updated_at")]),
            provider_b=dict(format="csv", kind="resume", deleted="is_deleted", columns=[
                C("id", "record_id"), C("person_name", "candidate_name"), C("email_id", "email"),
                C("contact_number", "phone"), C("current_city", "location"), C("company_name", "company"),
                C("role", "title"), C("resume", "profile_text"), C("modified_on", "updated_at")]),
            provider_c=dict(format="jsonl", kind="text", deleted="is_deleted", columns=[
                C("record_id", "record_id"), C("profile_description", "profile_text"), C("last_modified", "updated_at")]),
        ),
    ),
    dict(
        n=3, key="dataset_03_schema_variations", title="Schema variation with the same meaning",
        description="Provider A and C changed their export format over time, so key names vary ROW BY ROW in the "
                    "same file (name / full_name / applicant_name ...). Provider B uses yet another set.",
        scenarios=["per-row key variation inside one JSONL file", "crawler has to union keys across rows",
                   "several source columns map to the same canonical field"],
        providers=dict(
            provider_a=dict(format="jsonl", kind="structured", deleted="deleted", columns=[
                C(["record_id", "id"], "record_id"), C(["name", "full_name", "applicant_name"], "candidate_name"),
                C(["email", "email_address"], "email"), C(["phone", "mobile"], "phone"),
                C(["city", "location", "residence"], "location"),
                C(["employer", "company", "organization_name"], "company"),
                C(["title", "current_title", "position"], "title"), C(["skills", "skill_set"], "skills"),
                C(["updated_at", "last_updated"], "updated_at")]),
            provider_b=dict(format="csv", kind="resume", deleted="deleted", columns=[
                C("record_id", "record_id"), C("applicant_name", "candidate_name"), C("email", "email"),
                C("phone", "phone"), C("residence", "location"), C("organization_name", "company"),
                C("position", "title"), C("resume_text", "profile_text"), C("updated_at", "updated_at")]),
            provider_c=dict(format="jsonl", kind="text", deleted="deleted", columns=[
                C("record_id", "record_id"), C(["text", "bio", "summary"], "profile_text"), C("updated_at", "updated_at")]),
        ),
    ),
    dict(
        n=4, key="dataset_04_ambiguous_columns", title="Ambiguous column names",
        description="Generic column names (info, details, content, profile, description ...). The names say "
                    "nothing; the crawler has to look at the values.",
        scenarios=["same generic name means different things in A and B (e.g. 'details' = company in A, city in B)",
                   "skills stored as a comma separated string", "provider C keeps its date in a column called 'info'"],
        providers=dict(
            provider_a=dict(format="jsonl", kind="structured", deleted="flag", opts=dict(skills_style="comma"), columns=[
                C("ref", "record_id"), C("info", "candidate_name", "generic name, values are person names"),
                C("contact", "email"), C("number", "phone"),
                C("description", "location", "values are cities"), C("details", "company", "values are company names"),
                C("profile", "title", "values are job titles"), C("content", "skills", "comma separated skills"),
                C("date", "updated_at")]),
            provider_b=dict(format="csv", kind="resume", deleted="flag", columns=[
                C("key", "record_id"), C("info", "candidate_name"), C("contact", "email"), C("data", "phone"),
                C("details", "location", "NOTE: 'details' is a city here but a company in provider_a"),
                C("content", "company", "values are company names"), C("profile", "title"),
                C("description", "profile_text", "long resume text"), C("ts", "updated_at")]),
            provider_c=dict(format="jsonl", kind="text", deleted="flag", columns=[
                C("record_id", "record_id"), C("content", "profile_text"),
                C("info", "updated_at", "values are dates")]),
        ),
    ),
    dict(
        n=5, key="dataset_05_misleading_columns", title="Misleading column names",
        description="Column names that look normal but hold something else. A crawler that trusts names will "
                    "get these wrong.",
        scenarios=["'name' holds company names", "'location' holds job titles", "'description' holds person names",
                   "provider B swapped email and phone columns", "'city' holds person names in provider B",
                   "some columns are honest (designation, resume_text) so it's not 'everything is wrong'"],
        providers=dict(
            provider_a=dict(format="jsonl", kind="structured", deleted="deleted", opts=dict(skills_style="pipe"), columns=[
                C("record_id", "record_id"), C("description", "candidate_name", "MISLEADING: holds person names"),
                C("email", "email"), C("phone", "phone"),
                C("company", "location", "MISLEADING: holds cities"), C("name", "company", "MISLEADING: holds company names"),
                C("location", "title", "MISLEADING: holds job titles"), C("title", "skills", "MISLEADING: pipe separated skills"),
                C("updated_at", "updated_at")]),
            provider_b=dict(format="csv", kind="resume", deleted="deleted", columns=[
                C("record_id", "record_id"), C("city", "candidate_name", "MISLEADING: holds person names"),
                C("phone", "email", "MISLEADING: holds emails"), C("email", "phone", "MISLEADING: holds phone numbers"),
                C("employer", "location", "MISLEADING: holds cities"), C("name", "company", "MISLEADING: holds company names"),
                C("designation", "title"), C("resume_text", "profile_text"), C("updated_at", "updated_at")]),
            provider_c=dict(format="jsonl", kind="text", deleted="deleted", columns=[
                C("record_id", "record_id"), C("title", "profile_text", "MISLEADING: holds free text profiles"),
                C("created_at", "updated_at", "named created_at but it's the last update date")]),
        ),
    ),
    dict(
        n=6, key="dataset_06_missing_extra_columns", title="Additional and missing columns",
        description="Messy exports: missing optional columns, irrelevant extra columns, random key order, empty "
                    "columns, many null spellings, mixed date / number / id types.",
        scenarios=["A has no phone or skills column; B has no email or phone column",
                   "irrelevant columns (favorite_color, salary_expectation, source_system, referral_code ...)",
                   "pandas-style 'Unnamed: 0' index column, header with trailing space and UPPERCASE",
                   "completely empty columns (notes, empty_col)", "JSON key order shuffled per row",
                   "nulls as null / '' / N/A / NULL / - / none, or key missing",
                   "dates as ISO, dd/mm/yyyy, mm-dd-yyyy, 'Mar 5, 2024', ISO datetime, epoch int, '5 March 2024'",
                   "record_id sometimes an int, experience as '5 yrs' / '5+' / 5", "CSV file has a UTF-8 BOM",
                   "deleted flag as true / 'TRUE' / 1 / 'yes'", "higher missing rate (20%)"],
        opts=dict(missing_rate=0.2, date_style="mixed", skills_style="mixed", yoe_style="mixed", null_json="mixed",
                  null_csv="mixed", shuffle_keys=True, int_ids=True, bom=True),
        providers=dict(
            provider_a=dict(format="jsonl", kind="structured", deleted="deleted", columns=[
                C("record_id", "record_id"), C("full_name", "candidate_name"), C("email", "email"),
                C("location", "location"), C("current_company", "company"), C("current_title", "title"),
                C("experience", "years_experience", "mixed formats: 5, '5 yrs', '5+'"), C("updated_at", "updated_at"),
                C("source_system", "x:source_system"), C("ingest_batch", "x:ingest_batch"),
                C("favorite_color", "x:favorite_color"), C("salary_expectation", "x:salary_expectation"),
                C("linkedin_url", "x:linkedin_url", "profile url, not in the canonical schema"),
                C("notes", "x:empty", "always empty")]),
            provider_b=dict(format="csv", kind="resume", deleted="deleted", columns=[
                C("Unnamed: 0", "x:row_index", "leftover pandas index"), C("updated", "updated_at"),
                C("Name ", "candidate_name", "trailing space in header"), C("designation", "title"),
                C("CITY", "location"), C("referral_code", "x:referral_code"), C("Employer", "company"),
                C("resume_text", "profile_text"), C("empty_col", "x:empty", "always empty"),
                C("record_id", "record_id")]),
            provider_c=dict(format="jsonl", kind="text", deleted="deleted", columns=[
                C("record_id", "record_id"), C("lang", "x:lang"), C("text", "profile_text"),
                C("updated_at", "updated_at"), C("source_url", "x:source_url")]),
        ),
    ),
    dict(
        n=7, key="dataset_07_mixed_content", title="Mixed structured and unstructured data",
        description="Candidate info is split between structured columns and free text. Some facts are ONLY in "
                    "the text, so mapping columns is not enough - extraction has to fill the gaps.",
        scenarios=["provider A: ~45% of location/company/title/skills moved out of their column into 'summary'",
                   "provider A also has a short 'headline' text column",
                   "provider B has no company/title columns at all - always in resume_text; city often empty",
                   "provider C is mostly semi-structured 'Key: value' text"],
        opts=dict(),
        providers=dict(
            provider_a=dict(format="jsonl", kind="mixed", deleted="deleted", columns=[
                C("record_id", "record_id"), C("full_name", "candidate_name"), C("email", "email"),
                C("location", "location"), C("current_company", "company"), C("current_title", "title"),
                C("skills", "skills"), C("headline", "headline"), C("summary", "profile_text"),
                C("updated_at", "updated_at")]),
            provider_b=dict(format="csv", kind="resume", deleted="deleted",
                            opts=dict(force_text_for_missing=True, missing_overrides={"location": 0.4}), columns=[
                C("record_id", "record_id"), C("name", "candidate_name"), C("email", "email"),
                C("city", "location", "often empty, city may be in resume_text"),
                C("resume_text", "profile_text", "company + title only here"), C("updated_at", "updated_at")]),
            provider_c=dict(format="jsonl", kind="text", deleted="deleted",
                            opts=dict(text_styles=["keyvalue", "keyvalue", "keyvalue", "headline", "bio"]), columns=STD_C),
        ),
    ),
]

LARGE_DATASET = dict(DATASETS[0], n=8, key="dataset_08_large_standard", title="Large standard dataset (performance)",
                     description="Same schema as dataset 1 at assignment scale (~10k base records). "
                                 "Use this for performance / throughput testing.",
                     scenarios=["standard schema", "~10k records", "same messy cases as dataset 1"])


# ------------------------------------------------------------------ writing rows

def extra_value(fld, rec, rng, row_no):
    d = rec["date"]
    if fld == "x:source_system":
        return rng.choice(P.SOURCE_SYSTEMS)
    if fld == "x:ingest_batch":
        return f"{d.year}-W{d.isocalendar()[1]:02d}"
    if fld == "x:favorite_color":
        return rng.choice(P.FAV_COLORS)
    if fld == "x:salary_expectation":
        return f"{rng.randint(4, 60)} LPA" if rng.random() < 0.7 else None
    if fld == "x:linkedin_url":
        return f"https://example.com/in/{rec['name_slug']}-{rng.randint(100, 999)}"
    if fld == "x:empty":
        return None
    if fld == "x:row_index":
        return row_no - 1
    if fld == "x:lang":
        return "en"
    if fld == "x:source_url":
        return f"https://example.com/profiles/{rec['record_id']}"
    if fld == "x:referral_code":
        return "REF" + "".join(rng.choice("ABCDEFGHJKLMNPQRSTUVWXYZ23456789") for _ in range(5)) if rng.random() < 0.3 else None
    raise ValueError(fld)


def null_value(fmt, o, rng):
    if fmt == "csv":
        return rng.choice(P.NULL_TOKENS_CSV) if o["null_csv"] == "mixed" else ""
    if o["null_json"] == "mixed":
        return rng.choice(["__omit__", "__omit__"] + P.NULL_TOKENS_JSON)
    return rng.choice(["__omit__", None])


def render_row(rec, ps, o, rng, row_no):
    """canonical record -> dict of {source column: value} as the provider would write it"""
    row = {}
    is_csv = ps["format"] == "csv"
    for name, fld, _ in ps["columns"]:
        col = rng.choice(name) if isinstance(name, list) else name
        val = extra_value(fld, rec, rng, row_no) if fld.startswith("x:") else rec["fields"].get(fld)
        if val is None:
            if fld == "x:empty":  # keep empty columns present, just empty
                row[col] = "" if is_csv else rng.choice([None, ""])
            else:
                row[col] = null_value(ps["format"], o, rng)
            continue
        if fld == "updated_at":
            val = fmt_date(val, o["date_style"], rng)
        elif fld == "skills":
            val = fmt_skills(val, o["skills_style"], is_csv, rng)
        elif fld == "years_experience":
            val = fmt_yoe(val, o["yoe_style"], rng)
        elif fld == "record_id" and o["int_ids"] and str(val).isdigit() and rng.random() < 0.5:
            val = int(val)
        row[col] = val
    row = {k: v for k, v in row.items() if v != "__omit__"}
    if o["shuffle_keys"] and not is_csv:
        items = list(row.items())
        rng.shuffle(items)
        row = dict(items)
    return row


def col_for(ps, fld):
    for name, f, _ in ps["columns"]:
        if f == fld:
            return name[0] if isinstance(name, list) else name
    return None


def deleted_value(o, rng):
    return rng.choice([True, "true", "TRUE", 1, "yes"]) if o["null_csv"] == "mixed" else True


def broken_jsonl(row, rng):
    k = rng.choice(["truncated", "python_repr", "array", "garbage", "missing_id"])
    if k == "truncated":
        s = json.dumps(row, ensure_ascii=False)
        return s[: max(5, len(s) // 2)], k
    if k == "python_repr":
        return str(row), k  # single quotes, True/None -> not json
    if k == "array":
        return json.dumps([row], ensure_ascii=False), k
    if k == "garbage":
        return rng.choice(["<<<<<<< export interrupted", "\x00\x00\x00", "{{{", "NaN"]), k
    return None, k  # missing_id handled by caller


def write_provider_file(path, entries, ps, o, rng, header, is_update=False):
    """entries: list of dicts {type: rec|dup|repeated|deleted, rec, broken}. returns manifest rows"""
    manifest = []
    is_csv = ps["format"] == "csv"
    id_col = col_for(ps, "record_id")
    upd_col = col_for(ps, "updated_at")
    del_col = ps["deleted"] if is_update else None  # deleted flag only exists in the updates delivery
    out = io.StringIO()
    w = csv.writer(out, lineterminator="\n") if is_csv else None
    if is_csv:
        w.writerow(header)

    for row_no, e in enumerate(entries, start=1):
        rec, t = e["rec"], e["type"]
        if t == "deleted":
            row = {id_col: rec["record_id"], del_col: deleted_value(o, rng), upd_col: fmt_date(e["date"], o["date_style"], rng)}
        elif t in ("dup", "repeated"):
            row = dict(rec["_row"])  # exact copy
            if del_col and del_col not in row and is_csv:
                row[del_col] = ""
        else:
            row = render_row(rec, ps, o, rng, row_no)
            if del_col and (is_csv or rng.random() < 0.3):
                row[del_col] = "" if is_csv else False
            rec["_row"] = row

        broken = e.get("broken")
        if is_csv:
            vals = ["" if row.get(h) is None else row.get(h) for h in header]
            if broken == "too_few_columns":
                vals = vals[:3]
            elif broken == "too_many_columns":
                vals = vals + ["oops", "extra,value"]
            elif broken == "missing_id":
                vals[header.index(id_col)] = ""
            elif broken == "garbage":
                vals = ["#### export truncated ####"]
            w.writerow(vals)
        else:
            if broken:
                line, e["broken"] = broken_jsonl(row, rng)
                if e["broken"] == "missing_id":
                    row = {k: v for k, v in row.items() if k != id_col}
                    line = json.dumps(row, ensure_ascii=False)
            else:
                line = json.dumps(row, ensure_ascii=False)
            out.write(line + "\n")
            if rng.random() < 0.003:
                out.write("\n")  # stray blank line

        tags = list(rec["tags"]) if t not in ("deleted",) else []
        if t == "dup":
            tags = ["exact_duplicate_row"]
        if e.get("utag"):
            tags.insert(0, e["utag"])
        if e.get("broken"):
            tags.insert(0, f"broken:{e['broken']}")
        manifest.append(dict(row_no=row_no, record_id=None if e.get("broken") == "missing_id" else rec["record_id"],
                             person_id=rec["person_id"], type=t, in_truth=e.get("in_truth", False), tags=tags,
                             facts=rec["facts"] if t in ("rec",) and not e.get("broken") else None))

    path.write_text(out.getvalue(), encoding="utf-8-sig" if (is_csv and o["bom"]) else "utf-8")
    return manifest


# ------------------------------------------------------------------ id helpers

def id_maker(prov, o, rng):
    n = {"i": 0}

    def nxt():
        n["i"] += 1
        i = n["i"]
        if prov == "provider_a":
            return str(100000 + i) if o["int_ids"] else f"A{i:06d}"
        if prov == "provider_b":
            return f"B-{1000 + i}"
        return f"c_{rng.getrandbits(40):010x}"
    return nxt


def header_for(ps, with_deleted):
    names = []
    for name, _, _ in ps["columns"]:
        names.append(name[0] if isinstance(name, list) else name)
    if with_deleted:
        names.append(ps["deleted"])
    return names


# ------------------------------------------------------------------ main per-dataset generation

def generate_dataset(spec, out_root, seed, size):
    rng = random.Random(f"{seed}:{spec['key']}")
    ddir = out_root / spec["key"]
    if ddir.exists():
        shutil.rmtree(ddir)
    (ddir / "updates").mkdir(parents=True)
    (ddir / "_labels").mkdir()

    used_emails, used_phones = set(), set()
    people = make_people(rng, size["people"], 1, used_emails, used_phones)
    next_pid = size["people"] + 1
    counts = dict(provider_a=size["a"], provider_b=size["b"], provider_c=size["c"])

    truth, manifest, stats_files = [], [], {}
    mutated = set()

    for prov in ["provider_a", "provider_b", "provider_c"]:
        ps = spec["providers"][prov]
        o = {**DEFAULT_OPTS, **spec.get("opts", {}), **ps.get("opts", {})}
        present = {f for _, f, _ in ps["columns"]}
        new_id = id_maker(prov, o, rng)
        ext = ps["format"]
        fname = f"{prov}.{ext}"

        # ---- base delivery
        recs = []
        for _ in range(counts[prov]):
            p = rng.choice(people)
            recs.append(build_rec(ps["kind"], p, rand_date(rng, REF_START, BASE_END), rng, o, present, new_id()))
        # near duplicates: same person + same content, new record id
        for r in rng.sample(recs, k=int(len(recs) * o["near_dup_rate"])):
            c = dict(r, record_id=new_id(), fields=dict(r["fields"]), tags=r["tags"] + [f"near_duplicate_of:{r['record_id']}"])
            c["fields"]["record_id"] = c["record_id"]
            recs.insert(rng.randint(0, len(recs)), c)

        entries = []
        for r in recs:
            br = None
            if rng.random() < o["broken_rate"]:
                br = rng.choice(["too_few_columns", "too_many_columns", "missing_id", "garbage"]) if ext == "csv" else "any"
            entries.append(dict(type="rec", rec=r, broken=br, in_truth=br is None))
        # exact duplicate rows later in the file
        good = [e for e in entries if not e["broken"]]
        for e in rng.sample(good, k=int(len(good) * o["dup_rate"])):
            pos = entries.index(e)
            entries.insert(rng.randint(pos + 1, len(entries)), dict(type="dup", rec=e["rec"]))

        m = write_provider_file(ddir / fname, entries, ps, o, rng, header_for(ps, False))
        for x in m:
            x.update(provider=prov, file=fname)
        manifest += m
        truth += [(prov, e["rec"]["record_id"], e["rec"]["person_id"]) for e in entries if e.get("in_truth")]
        stats_files[fname] = len(entries)

        # ---- updates delivery
        valid = [e["rec"] for e in entries if e.get("in_truth")]
        rng.shuffle(valid)
        n = len(valid)
        k_changed, k_rep, k_late, k_del = int(n * 0.08), int(n * 0.02), int(n * 0.02), int(n * 0.02)
        changed = valid[:k_changed]
        repeated = valid[k_changed:k_changed + k_rep]
        late = valid[k_changed + k_rep:k_changed + k_rep + k_late]
        deleted = valid[k_changed + k_rep + k_late:k_changed + k_rep + k_late + k_del]
        people_by_id = {p.pid: p for p in people}

        uentries = []
        for r in changed:
            p = people_by_id[r["person_id"]]
            d = rand_date(rng, UPD_START, UPD_END)
            if p.pid not in mutated:  # promotion or job change, applied once per person
                mutated.add(p.pid)
                if rng.random() < 0.5 and p.level != "lead":
                    p.level = P.LEVELS[P.LEVELS.index(p.level) + 1]
                else:
                    p.prev_company, p.prev_level = p.company, p.level
                    p.company = rng.choice([c["name"] for c in P.COMPANIES if c["name"] != p.company])
                    p.job_since = UPD_START
            nr = build_rec(ps["kind"], p, d, rng, o, present, r["record_id"])
            uentries.append(dict(type="rec", rec=nr, utag="update:changed"))
        for r in repeated:
            uentries.append(dict(type="repeated", rec=r, utag="update:repeated"))
        for r in late:
            p = people_by_id[r["person_id"]]
            d = max(REF_START, r["date"] - timedelta(days=rng.randint(30, 400)))
            if d >= r["date"]:
                d = r["date"] - timedelta(days=1)
            nr = build_rec(ps["kind"], p, d, rng, o, present, r["record_id"])
            uentries.append(dict(type="rec", rec=nr, utag="update:late"))
        for r in deleted:
            uentries.append(dict(type="deleted", rec=r, utag="update:deleted", date=rand_date(rng, UPD_START, UPD_END)))
        # brand new records - mostly known people, some brand new people
        for _ in range(max(1, int(n * 0.04))):
            if rng.random() < 0.3:
                p = make_people(rng, 1, next_pid, used_emails, used_phones, namesakes=False)[0]
                next_pid += 1
                people.append(p)
            else:
                p = rng.choice(people)
            nr = build_rec(ps["kind"], p, rand_date(rng, UPD_START, UPD_END), rng, o, present, new_id())
            br = None
            if rng.random() < o["broken_rate"]:
                br = rng.choice(["too_few_columns", "missing_id"]) if ext == "csv" else "any"
            uentries.append(dict(type="rec", rec=nr, utag="update:new", broken=br, in_truth=br is None))
        rng.shuffle(uentries)

        m = write_provider_file(ddir / "updates" / fname, uentries, ps, o, rng, header_for(ps, ext == "csv"), is_update=True)
        for x in m:
            x.update(provider=prov, file=f"updates/{fname}")
        manifest += m
        truth += [(prov, e["rec"]["record_id"], e["rec"]["person_id"]) for e in uentries if e.get("in_truth")]
        stats_files[f"updates/{fname}"] = len(uentries)

    # ---- labels
    with open(ddir / "truth.csv", "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["provider", "record_id", "person_id"])
        w.writerows(truth)

    with open(ddir / "_labels" / "manifest.jsonl", "w") as f:
        for x in manifest:
            x = {k: x[k] for k in ["provider", "file", "row_no", "record_id", "person_id", "type", "in_truth", "tags", "facts"]}
            f.write(json.dumps(x, ensure_ascii=False) + "\n")

    mapping = dict(
        dataset=spec["key"],
        note="ANSWER KEY for evaluating the schema crawler. Not an input. target_field null = irrelevant column.",
        canonical_fields=CANONICAL_FIELDS,
        providers=[],
    )
    for prov in ["provider_a", "provider_b", "provider_c"]:
        ps = spec["providers"][prov]
        maps = []
        for name, fld, note in ps["columns"]:
            for nm in (name if isinstance(name, list) else [name]):
                maps.append(dict(source_column=nm, target_field=None if fld.startswith("x:") else fld,
                                 note=note or ("irrelevant / not in canonical schema" if fld.startswith("x:") else "")))
        maps.append(dict(source_column=ps["deleted"], target_field="deleted", note="only present in updates/"))
        mapping["providers"].append(dict(provider=prov, file=f"{prov}.{ps['format']}", mappings=maps))
    (ddir / "_labels" / "expected_schema_mapping.json").write_text(json.dumps(mapping, indent=2, ensure_ascii=False))

    tag_counts = Counter()
    for x in manifest:
        for t in x["tags"]:
            tag_counts[t.split(":")[0]] += 1  # e.g. missing, broken, update
            if ":" in t and not t.startswith("near_duplicate_of"):
                tag_counts[t] += 1  # and the detailed one, e.g. update:late
    stats = dict(dataset=spec["key"], n=spec["n"], title=spec["title"], seed=seed, people=len(people),
                 truth_records=len(truth), rows_per_file=stats_files,
                 persons_in_truth=len({t[2] for t in truth}), tag_counts=dict(sorted(tag_counts.items())))
    (ddir / "_labels" / "stats.json").write_text(json.dumps(stats, indent=2))
    return stats


# ------------------------------------------------------------------ README

def write_readme(out_root, specs_by_key):
    L = []
    L.append("# synthetic_data\n")
    L.append("Generated by `scripts/generate_data.py` - don't edit by hand, rerun the script instead.\n")
    L.append("Every `dataset_*` folder is independent (its own people). Each has the same layout:\n")
    L.append("```\ndataset_XX_name/\n  provider_a.jsonl     structured records\n  provider_b.csv       structured + resume text\n"
             "  provider_c.jsonl     free text only\n  updates/             2nd delivery: new, changed, repeated, late, deleted rows\n"
             "  truth.csv            provider, record_id, person_id (only valid, parseable records)\n"
             "  _labels/             ANSWER KEYS - pipeline / crawler must not read these\n"
             "    expected_schema_mapping.json   correct source column -> canonical field\n"
             "    manifest.jsonl                 one line per written row: person, messy-case tags, intended values\n"
             "    stats.json\n```\n")
    L.append("Point the pipeline at a dataset folder and make it only look at `provider_*` files + `updates/`.\n")
    L.append("## Canonical schema (mapping target)\n")
    L.append("| field | meaning |\n|---|---|")
    for k, v in CANONICAL_FIELDS.items():
        L.append(f"| `{k}` | {v} |")
    L.append("| `null` | irrelevant column, ignore |\n")
    L.append("## Messy cases in every dataset\n")
    L.append("- same person in several providers, written differently (name variants: nicknames, initials, "
             "`Last, First`, upper/lower case, honorifics, typos, middle initials; second email address; phone formats)")
    L.append("- different people with the identical name (tag `namesake`), sometimes in the same city")
    L.append("- company aliases (`Nimbus` / `Nimbus Analytics Pvt Ltd`) and renames (`Cobalt Systems` -> `Cobalt Digital` "
             "2024-06-01, `PayLattice` -> `Lattice Payments` 2023-09-01, `ShopHelix` -> `Helix Retail Tech` 2025-02-15)")
    L.append("- look-alike but different companies: `Orbitron Labs` vs `Orbitron Logistics`, `Zenith Cloudworks` vs `Zenith Clothworks`")
    L.append("- job changes: records older than the switch show the old company/title (tag `older_job`)")
    L.append("- title variants (`SDE-2`, `Sr. Java Developer`, `Software Engineer III`), ambiguous titles (`Consultant`, "
             "`Member of Technical Staff`), and the `Lead Generation Executive` trap")
    L.append("- missing values, conflicting values between sources, invalid values (bad emails, `2024-02-30`, yoe = 99)")
    L.append("- broken rows (truncated JSON, python dict repr, wrong CSV column count, missing record_id, garbage lines)")
    L.append("- exact duplicate rows and near duplicates (same content, new record_id)")
    L.append("- prompt injection text inside resumes / free text, PII (emails, phones) inside free text, "
             "distractors (other cities, \"Led the migration...\")")
    L.append("- updates: changed (newer `updated_at`), new, repeated (identical row), late (OLDER `updated_at` than "
             "what we already have - must not overwrite), deleted (`deleted` flag)\n")
    L.append("Base delivery dates are between 2023-01-01 and 2026-06-30, updates between 2026-07-01 and 2026-11-30. "
             "Emails are all `@example.com`, phone numbers are random and made up, companies are fictional.\n")
    L.append("**About `facts` in manifest.jsonl:** these are the values the generator *intended* each record to "
             "support (canonical forms, null if the record doesn't mention it, seniority `unknown` if the title "
             "doesn't say). Handy for a first-pass extraction eval, but the assignment still needs hand-checked labels.\n")

    L.append("## Datasets\n")
    for key in sorted(specs_by_key):
        spec = specs_by_key[key]
        sp = out_root / key / "_labels" / "stats.json"
        if not sp.exists():
            continue
        st = json.loads(sp.read_text())
        L.append(f"### {key} - {spec['title']}\n")
        L.append(spec["description"] + "\n")
        for s in spec["scenarios"]:
            L.append(f"- {s}")
        L.append("")
        L.append(f"seed `{st['seed']}`, {st['people']} people, {st['truth_records']} records in truth.csv. Rows per file: "
                 + ", ".join(f"`{k}` {v}" for k, v in st["rows_per_file"].items()) + "\n")
        for prov in ["provider_a", "provider_b", "provider_c"]:
            ps = spec["providers"][prov]
            cols = []
            for name, fld, _ in ps["columns"]:
                nm = " / ".join(name) if isinstance(name, list) else name
                cols.append(f"`{nm}`→{'null' if fld.startswith('x:') else fld}")
            L.append(f"- **{prov}** ({ps['format']}): " + ", ".join(cols) + f"; deleted flag: `{ps['deleted']}`")
        L.append("")
    (out_root / "README.md").write_text("\n".join(L))


def main():
    ap = argparse.ArgumentParser(description="generate synthetic candidate datasets")
    ap.add_argument("--out", default="synthetic_data")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--size", choices=list(SIZES), default="small", help="size for datasets 1-7")
    ap.add_argument("--only", default="", help="comma separated dataset numbers, e.g. 1,5,8")
    ap.add_argument("--no-large", action="store_true", help="skip dataset_08_large_standard")
    ap.add_argument("--people", type=int)
    ap.add_argument("--a", type=int, help="provider A base record count")
    ap.add_argument("--b", type=int, help="provider B base record count")
    ap.add_argument("--c", type=int, help="provider C base record count")
    args = ap.parse_args()

    out_root = Path(args.out)
    out_root.mkdir(parents=True, exist_ok=True)
    only = {int(x) for x in args.only.split(",") if x.strip()}

    size = dict(SIZES[args.size])
    for k in ["people", "a", "b", "c"]:
        if getattr(args, k):
            size[k] = getattr(args, k)

    todo = [(s, size) for s in DATASETS]
    if not args.no_large:
        todo.append((LARGE_DATASET, SIZES["large"]))
    if only:
        todo = [(s, z) for s, z in todo if s["n"] in only]

    for spec, sz in todo:
        st = generate_dataset(spec, out_root, args.seed, sz)
        print(f"{spec['key']:<36} people={st['people']:<5} truth={st['truth_records']:<6} "
              + " ".join(f"{k}={v}" for k, v in st["rows_per_file"].items() if not k.startswith("updates")))

    write_readme(out_root, {s["key"]: s for s in DATASETS + [LARGE_DATASET]})
    print(f"done -> {out_root}/")


if __name__ == "__main__":
    main()
