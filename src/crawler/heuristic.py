"""
column mapping WITHOUT an LLM: the crawler's fallback when no LLM key is set (or --no-llm).

it decides from the VALUES first, and only uses the column name to break ties, because names lie
(dataset_05: a column called "name" holds companies, "email" holds phone numbers):

    email            80%+ of values look like an email address
    phone            80%+ have 8-15 digits and no @
    updated_at       80%+ are dates (two date columns: the one named like update / modified / last / ts wins)
    deleted          only true / false / yes / no / 0 / 1
    record_id        unique, short, no spaces, has digits; the column named like an id wins over other unique
                     columns (a leftover pandas index or a referral code are left out)
    years_experience small numbers 0-60, "5 yrs", "5+", "fresher"
    profile_text     long text (avg 80+ characters)
    headline         one line of text, several words (avg 25-80 characters), not a title
    skills           lists, or 2+ items split by , ; | / in most values
    location         50%+ are cities we know (or "City, State")
    title            60%+ contain a role word (engineer, developer, manager, analyst ...)
    candidate_name   2-4 words, letters only, no role words, mostly unique
    company          the short, capitalised text column that is left, often with Ltd / Labs / Technologies ...
    anything else    None (not used): constants, empty columns, colours, urls, salary ...

it returns the same {column: (target, confidence, reason)} votes an LLM batch gives, so the crawler's checks
(value checks, duplicate targets, needs_review below min_confidence) work the same on it.
"""

import json
import re
from collections import Counter

from src.enrich.text_rules import KNOWN_CITIES, ROLE

EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[a-z]{2,}$", re.I)
DATE = re.compile(r"^\d{4}-\d{2}-\d{2}|^\d{1,2}[/-]\d{1,2}[/-]\d{2,4}|^\d{1,2} [A-Za-z]{3,9},? \d{4}|"
                  r"^[A-Za-z]{3,9} \d{1,2},? \d{4}|^\d{10}(\d{3})?$")
BOOL = {"true", "false", "yes", "no", "0", "1", "t", "f", "y", "n"}
YEARS = re.compile(r"^(\d{1,2}(\.\d)?\s*\+?\s*(years?|yrs?|yoe|y)?|fresher|\d{1,2}\s*-\s*\d{1,2}\s*(years?|yrs?)?)$",
                   re.I)
COMPANY_WORDS = re.compile(r"\b(ltd|limited|pvt|inc|llp|corp|labs?|technologies|tech|systems|software|solutions|"
                           r"analytics|digital|data|infotech|consulting|services|payments|fintech|health|games|"
                           r"studios?|retail|logistics|mobility|networks|cloud|works|group|industries)\b", re.I)
NAME_HINTS = {
    "record_id": r"(^|_)(id|key|ref|record|uid|uuid)($|_)", "candidate_name": r"name|applicant|person",
    "email": r"mail", "phone": r"phone|mobile|contact|number|tel", "location": r"city|location|residence|place",
    "company": r"company|employer|organi[sz]ation|org|firm", "title": r"title|designation|role|position|job",
    "skills": r"skill|stack|tech", "years_experience": r"experience|exp|years|yoe",
    "headline": r"headline|tagline", "profile_text": r"resume|bio|summary|text|profile|description|about|notes",
    "updated_at": r"updated|modified|last|ts|date|time|created", "deleted": r"delete|removed|flag|tombstone",
}
UPDATE_NAME = re.compile(r"updat|modif|last|^ts$|changed", re.I)


def as_text(v):
    if isinstance(v, (list, dict)):
        return json.dumps(v)
    return str(v).strip()


def share(vals, test):
    return sum(1 for v in vals if test(v)) / len(vals) if vals else 0.0


def city_like(v):
    base = re.sub(r"\(.*?\)", "", v).split(",")[0].strip().lower()
    return base in KNOWN_CITIES


def name_like(v):
    words = v.replace(",", " ").split()
    return 2 <= len(words) <= 4 and all(re.fullmatch(r"[A-Za-z][A-Za-z.'\-]*", w) for w in words) \
        and not ROLE.search(v) and not COMPANY_WORDS.search(v) and not city_like(v)


def list_like(raw, v):
    if isinstance(raw, list):
        return True
    parts = [p for p in re.split(r"[,;|/]", v) if p.strip()]
    return len(parts) >= 2 and all(len(p.strip()) <= 30 for p in parts)


def features(rows, col):
    raw = [r[col] for r in rows if col in r and r[col] not in (None, "", [], {})]
    vals = [as_text(v) for v in raw][:500]
    raw = raw[:500]
    present = len(vals) / len(rows) if rows else 0
    if not vals:
        return None
    lengths = [len(v) for v in vals]
    avg = sum(lengths) / len(lengths)
    return dict(
        n=len(vals), present=present, distinct=len(set(vals)) / len(vals), avg_len=avg,
        kinds=len({v.lower() for v in vals}),
        email=share(vals, lambda v: bool(EMAIL.match(v))),
        phone=share(vals, lambda v: 8 <= len(re.sub(r"\D", "", v)) <= 15 and "@" not in v
                    and re.fullmatch(r"[\d\s+()\-.]+", v) is not None),
        date=share(vals, lambda v: bool(DATE.match(v))),
        bool=share(vals, lambda v: v.lower() in BOOL),
        idlike=share(vals, lambda v: len(v) <= 40 and " " not in v and bool(re.search(r"\d", v))),
        intlike=share(vals, lambda v: v.isdigit()),
        years=share(vals, lambda v: bool(YEARS.match(v)) and (not v.isdigit() or int(v) <= 60)),
        lists=share(list(zip(raw, vals)), lambda rv: list_like(*rv)),
        city=share(vals, city_like),
        role=share(vals, lambda v: bool(ROLE.search(v)) and len(v) <= 80),
        name=share(vals, name_like),
        company=share(vals, lambda v: bool(COMPANY_WORDS.search(v)) and len(v) <= 60),
        capitalised=share(vals, lambda v: v[:1].isupper() and len(v) <= 60 and not re.search(r"[@\d]{3}", v)),
        words=sum(len(v.split()) for v in vals) / len(vals),
        url=share(vals, lambda v: v.lower().startswith(("http", "www."))),
        top=Counter(vals).most_common(1)[0][1] / len(vals),
    )


def candidates(col, f):
    """-> [(target, score, reason)] that the values support, best first"""
    if f is None:
        return [(None, 0.9, "always empty")]
    out = []
    if f["url"] > 0.5:
        return [(None, 0.8, "urls - not in the canonical schema")]
    if f["email"] >= 0.8:
        out.append(("email", 0.95, f"{f['email']:.0%} look like email addresses"))
    if f["phone"] >= 0.8 and f["distinct"] > 0.5 and f["date"] < 0.5:
        out.append(("phone", 0.9, f"{f['phone']:.0%} look like phone numbers"))
    if f["date"] >= 0.8:
        out.append(("updated_at", 0.85, f"{f['date']:.0%} are dates"))
    if f["bool"] >= 0.95 and f["kinds"] <= 6:   # TRUE / 1 / True ... (often only in update files)
        out.append(("deleted", 0.9, "only true / false values"))
    if f["years"] >= 0.8 and f["avg_len"] <= 10 and f["phone"] < 0.5 and (f["distinct"] < 0.5 or f["n"] < 10):
        # (years repeat a lot; a column of all different numbers is a row index / counter)
        out.append(("years_experience", 0.8, f"{f['years']:.0%} look like years of experience"))
    if f["distinct"] >= 0.7 and f["idlike"] >= 0.9 and f["avg_len"] <= 40 and f["date"] < 0.5 and f["phone"] < 0.5:
        # (not 100% unique: update files repeat the ids they change)
        out.append(("record_id", 0.7 if f["intlike"] > 0.9 else 0.85, "unique id-like values"))
    if f["avg_len"] >= 80 and f["words"] >= 10:
        out.append(("profile_text", 0.85, f"long free text (avg {f['avg_len']:.0f} characters)"))
        if f["avg_len"] < 250:   # a second text column next to the resume is the headline
            out.append(("headline", 0.55, "one line of free text, shorter than the resume"))
    elif 25 <= f["avg_len"] < 80 and f["words"] >= 4 and f["role"] < 0.6 and f["lists"] < 0.5:
        out.append(("headline", 0.6, "one line of free text"))
    if f["lists"] >= 0.6 and f["avg_len"] < 200 and f["email"] < 0.5 and f["date"] < 0.5:
        out.append(("skills", 0.85, f"{f['lists']:.0%} are lists of short items"))
    if f["city"] >= 0.5:
        out.append(("location", 0.9 if f["city"] >= 0.8 else 0.7, f"{f['city']:.0%} are known cities"))
    if f["role"] >= 0.6 and f["avg_len"] < 60 and f["lists"] < 0.6:
        out.append(("title", 0.85, f"{f['role']:.0%} contain a job role word"))
    if f["name"] >= 0.8 and f["distinct"] >= 0.5:
        out.append(("candidate_name", 0.85, f"{f['name']:.0%} look like person names"))
    if f["company"] >= 0.3 and f["capitalised"] >= 0.8 and f["role"] < 0.3 and f["city"] < 0.3 and f["name"] < 0.8 \
            and f["avg_len"] < 50:
        out.append(("company", 0.8 if f["company"] >= 0.6 else 0.65, f"{f['company']:.0%} look like company names"))
    return sorted(out, key=lambda c: -c[1])


def name_says(col, target):
    pat = NAME_HINTS.get(target)
    return bool(pat and re.search(pat, col.strip().lower()))


def guess(table, canonical):
    """table (crawler load_table) -> {column: (target or None, confidence, reason)}"""
    rows, cols = table["rows"], table["columns"]
    feats = {c: features(rows, c) for c in cols}
    options = {c: candidates(c, feats[c]) for c in cols}
    for c, opts in options.items():  # the column's name breaks ties between what the values allow
        options[c] = sorted(opts, key=lambda o: -(o[1] + (0.1 if o[0] and name_says(c, o[0]) else 0)))

    def together(a, b):  # both filled in one row? if never, they're alternative names (files that differ)
        return any(r.get(a) not in (None, "", []) and r.get(b) not in (None, "", []) for r in rows)

    picked = {}
    # one column per target per row: the strongest claim wins; a column that never appears in the same rows as
    # the winner (an alternative name: full_name / applicant_name) may share it. others try their next option
    claims = sorted(((o[1] + (0.1 if o[0] and name_says(c, o[0]) else 0), c, i)
                     for c, opts in options.items() for i, o in enumerate(opts) if o[0]), reverse=True)
    holders = {}
    for score, c, i in claims:
        target = options[c][i][0]
        if c in picked or any(together(c, h) for h in holders.get(target, [])):
            continue
        picked[c] = options[c][i]
        holders.setdefault(target, []).append(c)
    taken = {t: cs[0] for t, cs in holders.items()}

    # two date columns: the one named like an update wins updated_at (created_at alone is still the best date)
    dates = [c for c in cols if any(o[0] == "updated_at" for o in options[c])]
    if len(dates) > 1:
        best = next((c for c in dates if UPDATE_NAME.search(c)), None)
        if best and picked.get(best, (None,))[0] != "updated_at":
            for holder in holders.get("updated_at", []):
                if together(holder, best):
                    picked[holder] = (None, 0.6, "a date, but another column is the update date")
            picked[best] = next(o for o in options[best] if o[0] == "updated_at")

    # company: if still free, the best remaining capitalised short-text column
    if "company" not in {p[0] for p in picked.values()}:
        rest = [c for c in cols if c not in picked and feats[c] and feats[c]["capitalised"] >= 0.8
                and feats[c]["avg_len"] < 50 and feats[c]["role"] < 0.3 and feats[c]["city"] < 0.3
                and feats[c]["name"] < 0.8 and feats[c]["distinct"] > 0.05 and feats[c]["top"] < 0.5
                and feats[c]["date"] < 0.5 and feats[c]["lists"] < 0.5 and feats[c]["phone"] < 0.5
                and feats[c]["intlike"] < 0.5 and name_says(c, "company")]
        if rest:
            picked[rest[0]] = ("company", 0.6, "short capitalised text, named like a company")

    out = {}
    for c in cols:
        target, conf, reason = picked.get(c, (None, 0.7, "values match no canonical field"))
        if target and target not in canonical:
            target, reason = None, f"would be {target}, which isn't in the canonical schema"
        hint = " (the column name agrees)" if target and name_says(c, target) else \
            " (the column name says otherwise)" if target and any(name_says(c, t) for t in NAME_HINTS) else ""
        out[c] = (target, round(min(conf + (0.05 if hint.startswith(" (the column name agrees") else 0), 1.0), 2),
                  f"no LLM: {reason}{hint}")
    return out
