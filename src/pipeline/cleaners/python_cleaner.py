"""
the default cleaner: plain python (csv + json modules), one row at a time.

it gets one raw file (CleanInput) and returns rows + quarantined rows (CleanResult).
see src/pipeline/cleaners/__init__.py for the contract every cleaner follows.
"""

import csv
import io
import json
import re
from datetime import datetime, timezone

from src.deadletter import FileError
from src.pipeline.cleaners import CleanInput, CleanResult

# ------------------------------------------------------------------ value cleaners
# each takes a raw value, returns (clean value, issue or None). an issue doesn't drop the row,
# the value just becomes None and the issue is kept on the row so you can see what happened.

NULLS = {"", "n/a", "na", "null", "none", "nil", "-", "--", "nan", "undefined"}


def is_null(v):
    return v is None or (isinstance(v, str) and v.strip().lower() in NULLS) or v == []


def clean_text(v):
    if is_null(v):
        return None, None
    v = re.sub(r"\s+", " ", str(v).replace("\x00", "")).strip()  # "  Suresh   Nair " -> "Suresh Nair"
    return (v or None), None  # (NUL bytes dropped: postgres can't store them)


def clean_id(v):
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    return clean_text(v)  # ints become strings, so ids are always text


EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def clean_email(v):
    v, _ = clean_text(v)
    if v is None:
        return None, None
    v = v.lower().removeprefix("mailto:")
    return (v, None) if EMAIL.match(v) else (None, f"bad email: {v[:60]}")


def clean_phone(v):
    v, _ = clean_text(v)
    if v is None:
        return None, None
    digits = re.sub(r"\D", "", v)
    # keep the original formatting - turning it into +91XXXXXXXXXX is the normalize step's job
    return (v, None) if 7 <= len(digits) <= 15 else (None, f"bad phone: {v[:40]}")


def clean_skills(v):
    if is_null(v):
        return [], None
    if isinstance(v, str) and v.strip().startswith("["):
        try:
            v = json.loads(v)  # '["Python", "SQL"]' written as a string
        except json.JSONDecodeError:
            pass
    items = v if isinstance(v, list) else re.split(r"[,;|]", str(v))
    out, seen = [], set()
    for x in items:
        x, _ = clean_text(x)
        if x and x.lower() not in seen:  # drop empties and repeats, keep the first spelling
            seen.add(x.lower())
            out.append(x)
    return out, None


def clean_years(v):
    if is_null(v):
        return None, None
    if isinstance(v, bool):
        return None, f"bad years_experience: {v}"
    if isinstance(v, (int, float)):
        n = v
    else:
        s = str(v).strip().lower()
        if s in ("fresher", "fresh", "entry level"):
            return 0, None
        m = re.search(r"\d+(\.\d+)?", s)  # "5 yrs", "5.5 years", "5+" -> the first number
        if not m:
            return None, f"bad years_experience: {s[:40]}"
        n = float(m.group()) if m.group(1) else int(m.group())
    return (n, None) if 0 <= n <= 60 else (None, f"years_experience out of range: {n}")


# the formats seen in the provider files. NOTE: 05/06/2024 is read as 5 June (day first) for "/" and
# as May 6 (month first) for "-", because that's how our providers write them. a new provider using
# another convention would need its own rule here.
DATE_FORMATS = ["%Y-%m-%d", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S",
                "%d/%m/%Y", "%m-%d-%Y", "%b %d, %Y", "%B %d, %Y", "%d %B %Y", "%d %b %Y"]


def clean_date(v):
    """any of the known formats or epoch seconds -> '2024-10-27T00:00:00Z' (always UTC, always this shape,
    so comparing two dates as strings works)"""
    if is_null(v):
        return None, None
    if isinstance(v, bool):
        return None, f"bad date: {v}"
    s = str(v).strip()
    if isinstance(v, (int, float)) or re.fullmatch(r"\d{9,13}", s):
        n = float(s)
        if n > 1e11:
            n /= 1000  # milliseconds
        d = datetime.fromtimestamp(n, timezone.utc)
    else:
        d = None
        for fmt in DATE_FORMATS:
            try:
                d = datetime.strptime(s, fmt)
                break
            except ValueError:
                continue
        if d is None:
            try:
                d = datetime.fromisoformat(s)  # anything else iso-like, with or without an offset
            except ValueError:
                return None, f"bad date: {s[:40]}"
        d = d.astimezone(timezone.utc) if d.tzinfo else d.replace(tzinfo=timezone.utc)
    if not 1990 <= d.year <= 2100:
        return None, f"date out of range: {s[:40]}"
    return d.strftime("%Y-%m-%dT%H:%M:%SZ"), None


TRUE = {"true", "t", "yes", "y", "1"}
FALSE = {"false", "f", "no", "n", "0"}


def clean_bool(v):
    if is_null(v):
        return False, None  # no flag = not deleted
    if isinstance(v, bool):
        return v, None
    s = str(v).strip().lower()
    if s in TRUE:
        return True, None
    if s in FALSE:
        return False, None
    return False, f"bad deleted flag: {s[:20]}"


CLEANERS = {"record_id": clean_id, "email": clean_email, "phone": clean_phone, "skills": clean_skills,
            "years_experience": clean_years, "updated_at": clean_date, "deleted": clean_bool}
# every other canonical field (name, location, company, title, headline, profile_text) -> clean_text


# ------------------------------------------------------------------ parsing

def parse_file(data, file_name):
    """yields (row_no, row dict or None, raw line, problem or None). row_no counts records, not lines,
    so it matches the generator's manifest (blank lines and the csv header aren't counted)"""
    text = data.decode("utf-8-sig", errors="replace")  # utf-8-sig drops the BOM some csv exports have
    if file_name.endswith(".csv"):
        reader = csv.reader(io.StringIO(text))
        header = next(reader, None)
        if not header:
            return
        # header names are used exactly as written ('Name ' with a space too) - that's how the crawler saw them
        row_no = 0
        for vals in reader:
            if not vals:
                continue
            row_no += 1
            buf = io.StringIO()
            csv.writer(buf, lineterminator="").writerow(vals)
            if len(vals) != len(header):
                yield row_no, None, buf.getvalue(), f"{len(vals)} columns, header has {len(header)}"
            else:
                yield row_no, dict(zip(header, vals)), buf.getvalue(), None
    else:
        row_no = 0
        for line in text.splitlines():
            if not line.strip():
                continue
            row_no += 1
            try:
                row = json.loads(line)
            except json.JSONDecodeError as e:
                yield row_no, None, line, f"not valid json ({e.msg})"
                continue
            if not isinstance(row, dict):
                yield row_no, None, line, f"not a json object (got {type(row).__name__})"
            else:
                yield row_no, row, line, None


# ------------------------------------------------------------------ mapping

def map_row(row, cols):
    """source columns -> canonical fields. two columns for one field: first one with a value wins.
    returns (mapped, unknown columns that have a value)"""
    mapped, unknown = {}, []
    for col, val in row.items():
        if col not in cols:
            if not is_null(val):
                unknown.append(col)
            continue
        target = cols[col]
        if target and (target not in mapped or is_null(mapped[target])):
            mapped[target] = val
    return mapped, unknown


# ------------------------------------------------------------------ the cleaner

def error_type_of(problem):
    """parse problem message -> short category for the dead letter table"""
    for prefix, kind in [("not valid json", "bad_json"), ("not a json object", "not_a_record")]:
        if problem.startswith(prefix):
            return kind
    return "wrong_column_count" if "columns, header has" in problem else "invalid_row"


def clean(inp: CleanInput) -> CleanResult:
    rows, quarantined, unknown = [], [], set()
    for row_no, row, line, problem in parse_file(inp.read_bytes(), inp.file_name):
        if problem:
            quarantined.append({"row_no": row_no, "error_type": error_type_of(problem), "reason": problem,
                                "raw_line": line})
            continue
        mapped, unk = map_row(row, inp.columns)
        unknown.update(unk)
        out, issues = {"row_no": row_no}, []
        for f in inp.canonical:
            val, issue = CLEANERS.get(f, clean_text)(mapped.get(f))
            out[f] = val
            if issue:
                issues.append(f"{f}: {issue}")
        if not out["record_id"]:
            quarantined.append({"row_no": row_no, "error_type": "no_record_id", "reason": "no record_id",
                                "raw_line": line})
            continue
        out["issues"] = issues
        rows.append(out)
    if unknown:
        raise FileError("unknown_column", f"column(s) not in the mappings: {', '.join(sorted(unknown))}. the file's columns "
                         f"changed since the crawl -> crawl again with --fresh, commit, then clean")
    return CleanResult(rows, quarantined)
