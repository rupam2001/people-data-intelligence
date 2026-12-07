"""
checks every value an extractor returned, before anything is stored (the fixed OUTPUT part of enrich).

    - field / method known, record known
    - grounding: for rules / llm values, source_text must really be in the record's text, and (for most fields)
      the value must be in source_text. otherwise the value is dropped and counted as "unsupported" - so a
      made-up value never reaches the next step
    - seniority one of junior|mid|senior|lead|unknown, years_experience a whole number 0..60
    - no <EMAIL_1> / <PHONE_1> tokens left in a value
an unsupported value is kept as a row with status "unsupported" and value null (the rejected value in
rejected_value), so you can see what the extractor tried.
"""

import re
import unicodedata

from src.enrich.schema import FIELDS, METHODS, SENIORITY, TEXT_FIELDS, VALUE_IN_QUOTE


def norm(s):
    """compare text loosely: case, accents, quotes, dashes, spaces"""
    s = unicodedata.normalize("NFKC", str(s)).lower()
    s = s.replace("’", "'").replace("‘", "'").replace("“", '"').replace("”", '"').replace("–", "-").replace("—", "-")
    return re.sub(r"\s+", " ", s).strip()


def in_quote(val, quote):
    """the value as whole words of the quote: '2' is not in 'joined in 2022', 'Java' is not in 'JavaScript'"""
    return re.search(r"(?<!\w)" + re.escape(norm(val)) + r"(?!\w)", norm(quote)) is not None


def grounding_text(rec):
    """where a quote may come from: free text + the record's own fields (for rules on given values)"""
    parts = [rec.get(f) for f in TEXT_FIELDS] + [rec.get(f) for f in FIELDS if f not in ("skills", "seniority")]
    parts += list(rec.get("skills") or [])
    return norm(" \n ".join(str(p) for p in parts if p not in (None, "")))


def problem(v, rec_text):
    """None if the value is fine, else why not"""
    val, quote = v["value"], v["source_text"]
    if val is None:
        return "no value"
    if "<EMAIL_" in val or "<PHONE_" in val:
        return "value is a redaction token"
    if v["field"] == "seniority" and val not in SENIORITY:
        return f"seniority must be one of {SENIORITY}"
    if v["field"] == "years_experience" and not (val.isdigit() and 0 <= int(val) <= 60):
        return "years_experience must be a whole number 0..60"
    if v["method"] == "source":
        return None  # the provider gave it, nothing to ground
    if not quote or norm(quote) not in rec_text:
        return "source_text is not in the record"
    if v["field"] in VALUE_IN_QUOTE and not in_quote(val, quote):
        return "value is not in its source_text"
    return None


def check_values(inp, result):
    """-> (rows to store, failed records, stats)"""
    recs = {r["record_id"]: r for r in inp.records}
    texts = {}
    rows, stats = [], {"values": 0, "unsupported": 0, "source": 0, "rules": 0, "llm": 0}
    seen = set()
    for v in result.values:
        if v.get("field") not in FIELDS or v.get("method") not in METHODS or v.get("record_id") not in recs:
            raise ValueError(f"extractor returned a bad value (field / method / record_id): {v!r}")
        rec = recs[v["record_id"]]
        key = (v["record_id"], v["field"], norm(v["value"]) if v["value"] is not None else None)
        if key in seen and v["field"] == "skills":
            continue  # same skill twice
        seen.add(key)
        if v["record_id"] not in texts:
            texts[v["record_id"]] = grounding_text(rec)
        why = problem(v, texts[v["record_id"]])
        row = dict(dataset=inp.dataset, provider=inp.provider, record_id=v["record_id"], field=v["field"],
                   value=None if why else v["value"], rejected_value=v["value"] if why else None,
                   source_text=v["source_text"], method=v["method"], confidence=v["confidence"],
                   model=v.get("model"), prompt_version=v.get("prompt_version"),
                   status="unsupported" if why else "ok", problem=why,
                   raw_file_id=rec["raw_file_id"], row_no=rec["row_no"])
        rows.append(row)
        if why:
            stats["unsupported"] += 1
        else:
            stats["values"] += 1
            stats[v["method"]] += 1

    failed = []
    for f in result.failed:
        if f.get("record_id") not in recs:
            raise ValueError(f"extractor returned a failure for an unknown record: {f!r}")
        rec = recs[f["record_id"]]
        failed.append((rec["raw_file_id"], rec["row_no"], f["record_id"], f.get("error_type") or "extract_failed",
                       str(f.get("error"))))
    return rows, failed, stats
