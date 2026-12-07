"""
reads name / city / company / title / skills out of free text WITHOUT an LLM: the fallback when no LLM key is set
(or the LLM can't be reached, or its quota is used up), so the pipeline still runs anywhere.

it looks for the cues people write next to a value, e.g.

    "Living in Pune" · "based in Mumbai" · "City: BLR" · "hyderabad based"        -> location
    "Currently Tech Lead @ Orbitron Labs" · "Joined Saffron Fintech in 2024"       -> title, company
    "currently work as a Staff ML Engineer" · "Designation: Sr DevOps Engineer"    -> title
    "Skills: Jenkins, Linux" · "Strong in GCP, Kubernetes" · "stack: go, aws"      -> skills
    "EXPERIENCE | Principal Java Developer, IBS (2021 - present)"                   -> title, company (current job)
    "Faisal Mathew | Junior React Developer | CSS / React | Mumbai | 2 YOE"         -> name, title, city (segments)

past jobs ("Started my career at", "ex-", "(2019 - 2023)") and other cities ("Open to relocating to",
"Originally from", "Did my engineering in") are skipped. every value comes with the words it was read from and
goes through the same checks as an LLM value (src/enrich/validate.py): the quote must be in the record and the
value in the quote. method "rules", confidence 0.6 (below the LLM's 0.8: these are pattern matches).
"""

import re

from src.matching.normalize import CITIES

VERSION = "text_rules_v1"
CONFIDENCE = 0.6

ROLE_WORDS = (r"engineer|developer|manager|analyst|scientist|designer|architect|consultant|lead|sde|sdet|sre|pm|apm|"
              r"administrator|admin|tester|qa|intern|trainee|specialist|head|director|officer|executive|"
              r"member of technical staff|individual contributor|team member|programmer|researcher|recruiter|"
              r"product owner|scrum master|devops|accountant|writer|strategist|coordinator|vp|cto|ceo|founder")
ROLE = re.compile(rf"\b({ROLE_WORDS})\b", re.I)
NOT_HERE = re.compile(r"(relocat|originally|open to|moving to|willing to|hometown|native|engineering in|studied|"
                      r"graduated|degree|college|university|did my)", re.I)
PAST = re.compile(r"(started my career|previously|formerly|earlier|used to|\bex-|worked at|was at|prior to)", re.I)

# major cities (general knowledge) + the aliases normalize knows (bangalore, gurgaon, blr, hyd ...)
MAJOR_CITIES = ["Mumbai", "Delhi", "New Delhi", "Delhi NCR", "Bengaluru", "Hyderabad", "Chennai", "Kolkata", "Pune",
                "Ahmedabad", "Jaipur", "Surat", "Lucknow", "Kanpur", "Nagpur", "Indore", "Bhopal", "Visakhapatnam",
                "Vadodara", "Gurugram", "Noida", "Ghaziabad", "Faridabad", "Chandigarh", "Kochi", "Coimbatore",
                "Thiruvananthapuram", "Mysuru", "Mangaluru", "Bhubaneswar", "Patna", "Ranchi", "Guwahati", "Dehradun",
                "Nashik", "Rajkot", "Madurai", "Vijayawada", "Goa", "Panaji", "Navi Mumbai", "Thane", "Trivandrum",
                "London", "Singapore", "Dubai", "New York", "San Francisco", "Seattle", "Berlin", "Toronto", "Sydney"]
KNOWN_CITIES = {c.lower() for c in MAJOR_CITIES} | set(CITIES) | {v.lower() for vs in CITIES.values() for v in vs}

SR = r"(?i:Sr|Jr|St|Snr)\."                                     # "Sr. PM": a dot that doesn't end the sentence
UPTO = r"(?=\s*(?:[,;|()!:]|\.(?:\s|$)|\s-\s|\s@|:\)|$| in \d| since | and | with | based| for | at | as ))"

NAME = r"([A-Za-z][A-Za-z'\-]+(?: [A-Z]\.)?(?: [A-Za-z][A-Za-z'\-]+){1,2}|[A-Z][a-z]+, [A-Z][a-z]+)"
HON = r"(?:(?:Mr|Mrs|Ms|Miss|Dr|Prof)\.?\s+)?"
NAME_PATTERNS = [
    rf"^\s*{HON}{NAME} here\b",
    rf"\bSpoke to {HON}{NAME} today\b",
    rf"\b(?:Candidate|Name|Full name|Applicant)\s*[:\-]\s*{HON}{NAME}{UPTO}",
    rf"(?:^|\|)\s*{HON}{NAME} (?:is|has|works) (?:a|an|the|working|currently)\b",
    rf"\bhi,? i'?m {NAME}\b",
    rf"\bmy name is {NAME}\b",
    rf"\A\s*{HON}{NAME}\s*(?:\||\n|$)",                                     # resume header: the name alone
]
NAME_STOP = re.compile(rf"\b({ROLE_WORDS}|candidate|summary|experience|skills|location|profile|resume|this|here|"
                       r"today|currently|spoke|working)\b", re.I)

TITLE = rf"((?:{SR} |[^.,|\n@:;()])+?(?: \([A-Za-z ]{{2,20}}\))?)"   # "backend engineer (team lead)"
TITLE_PATTERNS = [
    rf"\bcurrently work(?:ing)? as an? {TITLE}{UPTO}",
    rf"\bworking as an? {TITLE}{UPTO}",
    rf"\bCurrently {TITLE}(?: @ |, )",
    rf"\b(?:Designation|Title|Role|Current role|Position|Job title)\s*[:\-]\s*{TITLE}{UPTO}",
    rf"\bis an? {TITLE}(?=\s*(?:,|\.\s|\.$|\||\n|$| at | based | with ))",
]

# a word may only end in a dot if it's Pvt. / Co. / Intl. - otherwise "Tech. Divya has" would run on
CWORD = r"(?:(?:Pvt|Co|Intl|Bros)\.|[A-Za-z0-9&][\w&'\-]*(?:\.[A-Za-z0-9]+)*)"
COMPANY = rf"({CWORD}(?: {CWORD})*?)"
COMPANY_PATTERNS = [
    rf"\bJoined {COMPANY} in \d{{4}} and currently",
    rf"\bCurrently [^@.|\n]*?@ {COMPANY}{UPTO}",
    rf"\b(?:Employer|Company|Org|Organisation|Organization|Current company)\s*[:\-]\s*{COMPANY}{UPTO}",
    rf"\b(?:working professional|working as an? (?:{SR} |[^.|\n@])+?|is an? [^,.|\n]+?|works|working) at {COMPANY}{UPTO}",
    rf"\bCurrently (?:at|with) {COMPANY}{UPTO}",
    rf"(?:^|\|)\s*@ {COMPANY}{UPTO}",
]

CITY = r"([A-Za-z][A-Za-z]+(?: [A-Za-z][A-Za-z]+)?)"
CITY_PATTERNS = [
    rf"\b(?:Living in|lives in|located in|residing in|based (?:out of |in )?)\s*:?\s*{CITY}",
    rf"\b(?:Location|City|Current city|Based in)\s*[:\-]\s*{CITY}",
    rf"\b{CITY} based\b",
    rf"@ (?:{SR} |[^,|\n.])+, {CITY}\b",                                     # "@ Company, City"
    rf"\bCurrently (?:{SR} |[^,.|\n@])+, {CITY}\b",                           # "Currently Sr. PM, Jaipur"
]

SKILL_PATTERNS = [
    r"\b(?:Skills|Key skills|Tech stack|stack|Tools I use daily|Tools|Technologies|Core skills include|"
    r"Strong in|Expertise in|Proficient in|working with|experience in|skilled in)\s*[:\-]?\s*([^.|\n;]+)",
    r"\bSKILLS\s*\|\s*([^|\n]+)",
]
SKILL_STOP = re.compile(r"\b(years?|yrs|experience|looking|open to|relocat|remote|contact|reach|ph|email|team|"
                        r"led|migration|system|daily|industry|hike|notice)\b", re.I)

# resume blocks: "Title, Company (2021 - present)" or "Title (2022 - present)" = the current job
CURRENT_JOB = re.compile(r"(?:^|\|)[ \t]*([^|,()\n]{3,60}?)(?:,[ \t]*([^|()\n]{2,60}?))?[ \t]*\(\d{4}\s*[-–]\s*(?:present|now|current)\)",
                         re.I | re.M)


# the cleaner joins a record's lines into one ("Location: Chennai SUMMARY Sr. Test Engineer ..."), so a value can
# run into the next heading / label: trailing words like these are cut off a value
LABELS = {"summary", "experience", "skills", "education", "projects", "org", "organisation", "organization", "title",
          "role", "designation", "location", "city", "employer", "company", "contact", "ph", "phone", "email",
          "mobile", "yoe", "exp", "name", "candidate", "based", "about", "profile", "position"}


def clean(s):
    s = re.sub(r"\s+", " ", s or "").strip(" -–,.;:|!")
    words = s.split(" ")
    while len(words) > 1 and words[-1].strip(":;,.").lower() in LABELS:
        words.pop()
    s = " ".join(words).strip(" -–,.;:|!")
    while s and ((s[-1] == ")" and s.count("(") < s.count(")")) or (s[-1] == "(")):   # only a bracket with no pair
        s = s[:-1].strip()
    while s and ((s[0] == "(" and s.count(")") < s.count("(")) or s[0] == ")"):
        s = s[1:].strip()
    return s


def sentence_around(text, start, end):
    """the sentence / segment a match is in: the quote shown with the value"""
    left = max(text.rfind(c, 0, start) for c in "|\n;!")
    for m in re.finditer(r"\.\s", text[:start]):
        if not re.search(rf"\b{SR}$", text[:m.start() + 1]):
            left = max(left, m.start())
    right = [i for i in (text.find(c, end) for c in "|\n;!") if i != -1]
    for m in re.finditer(r"\.(\s|$)", text[end:]):
        if not re.search(rf"\b{SR}$", text[:end + m.start() + 1]):
            right.append(end + m.start())
            break
    quote = text[left + 1:(min(right) if right else len(text))].strip()
    return quote or text[start:end]


def cut_sentence(v):
    """'Riverstone Health Tech. Divya' -> 'Riverstone Health Tech'; 'Orbitron Labs Pvt. Ltd' stays"""
    out = []
    for w in v.split(" "):
        out.append(w)
        if w.endswith(".") and w.lower() not in ("pvt.", "co.", "intl.", "bros."):
            break
    return clean(" ".join(out))


def is_name(v):
    return 2 <= len(v.replace(",", " ").split()) <= 4 and not NAME_STOP.search(v) and not re.search(r"\d", v)


def is_city(v):
    return v.lower() in KNOWN_CITIES or (v[:1].isupper() and v[1:2].islower() and len(v) >= 3 and not ROLE.search(v)
                                         and v.lower() not in ("india", "the", "home"))


def is_company(v):
    return 2 <= len(v) <= 60 and not ROLE.search(v.split(",")[0]) and v.lower() not in KNOWN_CITIES \
        and not re.match(r"^(the|a|an|my|present|\d+|home|remote)$", v, re.I)


def is_title(v):
    return bool(ROLE.search(v)) and 2 <= len(v) <= 60 and not re.search(r"\d{4}", v) \
        and not re.search(r"\b(professional|candidate|years?|based|yrs|exp)\b", v, re.I)


def first(patterns, text, ok, flags=0):
    """first match whose value passes ok and isn't about the past -> (value, quote)"""
    for p in patterns:
        for m in re.finditer(p, text, flags | re.M):
            v = clean(m.group(1))
            if v and ok(v) and not PAST.search(text[max(0, m.start() - 40):m.start(1)]):
                return v, sentence_around(text, m.start(1), m.end(1))
    return None, None


def segments(text):
    """'Name | Title | a / b | City | 2 YOE' style lines -> name / title / company / city by what each part looks like"""
    out = {}
    parts = [p.strip() for p in text.split("|")]
    if len(parts) < 3:
        return out
    for i, p in enumerate(parts):
        if not p or PAST.search(p):
            continue
        if p.startswith("@ ") and "company" not in out and is_company(clean(p[2:])):
            out["company"] = (clean(p[2:]), p)
        elif p.lower() in KNOWN_CITIES and "location" not in out:
            out["location"] = (p, p)
        elif is_title(p) and "/" not in p and ":" not in p and "title" not in out:
            out["title"] = (re.sub(r"\s*\(.*?\)\s*$", "", p), p)   # "Java Developer (Team Lead)" -> the role
        elif i == 0 and is_name(p) and ":" not in p and "candidate_name" not in out:
            out["candidate_name"] = (p, p)
    return out


def split_skills(s):
    out = []
    for p in re.split(r",|/|;|\band\b|&|:\)|\s-\s", s):
        p = clean(p)
        if p and len(p) <= 30 and len(p.split()) <= 3 and not SKILL_STOP.search(p) and not re.match(r"^\d", p):
            out.append(p)
    return out


def text_values(text):
    """free text -> [(field, value, quote)]. nothing found for a field = not in the list"""
    if not text:
        return []
    text = re.sub(r"[ \t]+", " ", str(text))   # the validator compares with spaces collapsed too
    found = {}

    name, q = first(NAME_PATTERNS, text, is_name)
    name = re.sub(r"^(?:Mr|Mrs|Ms|Miss|Dr|Prof)\.?\s+", "", name or "", flags=re.I) or None
    if name:
        found["candidate_name"] = (name, q)

    for m in CURRENT_JOB.finditer(text):
        title, company = clean(m.group(1)), clean(m.group(2))
        if is_title(title):
            q = sentence_around(text, m.start(1), m.end())
            found["title"] = (title, q)
            if company and is_company(company):
                found["company"] = (company, q)
            break

    if "title" not in found:
        title, q = first(TITLE_PATTERNS, text, is_title, re.I)
        if title:
            found["title"] = (title, q)

    if "company" not in found:
        company, q = first(COMPANY_PATTERNS, text, is_company)
        if company:
            found["company"] = (cut_sentence(company), q)

    for p in CITY_PATTERNS:
        for m in re.finditer(p, text, re.I):
            v = clean(m.group(1))
            if is_city(v) and (v.lower() in KNOWN_CITIES or v[:1].isupper()) \
                    and not NOT_HERE.search(text[max(0, m.start() - 30):m.start(1)]):
                found["location"] = (v, sentence_around(text, m.start(1), m.end(1)))
                break
        if "location" in found:
            break

    for field, v in segments(text).items():   # the 'a | b | c' parts only fill what the sentences didn't
        found.setdefault(field, v)

    out = [(f, v, q) for f, (v, q) in found.items() if v]
    seen = set()
    for p in SKILL_PATTERNS:
        for m in re.finditer(p, text, re.I):
            q = sentence_around(text, m.start(1), m.end(1))
            for s in split_skills(m.group(1)):
                if s.lower() not in seen:
                    seen.add(s.lower())
                    out.append(("skills", s, q))
    return out
