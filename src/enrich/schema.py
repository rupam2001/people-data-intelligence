"""
what enrichment produces, and the contract for an extractor (the pluggable middle part of the enrich step).

    1. INPUT      the merged records of one provider -> EnrichInput            (fixed, src/pipeline/enrich.py)
    2. EXTRACTOR  extract(inp) -> EnrichResult                                 (pluggable: [enrich] engine)
                    src.enrich.rules:extract       rules only, no LLM (baseline)
                    src.enrich.extractor:extract   rules first, LLM for what's left (default)
    3. OUTPUT     check every value (grounding), write datastore "enrich"      (fixed, src/enrich/validate.py)

what an extractor returns - one dict per value (skills: one per skill):
    record_id      which record
    field          one of FIELDS
    value          text (years_experience as "5", seniority one of SENIORITY), or None
    source_text    the exact words in the record the value comes from
    method         "source" (field was already there) | "rules" | "llm"
    confidence     0..1
    model, prompt_version   for llm values (None otherwise)
and failed records: {record_id, error_type, error} -> dead letters.
"""

from dataclasses import dataclass, field
from typing import Any

FIELDS = ["candidate_name", "email", "phone", "location", "company", "title", "seniority", "skills",
          "years_experience"]
LLM_FIELDS = ["candidate_name", "location", "company", "title", "skills", "years_experience"]  # what text can give
TEXT_FIELDS = ["headline", "profile_text"]  # free text in a record
SENIORITY = ["junior", "mid", "senior", "lead", "unknown"]
METHODS = ["source", "rules", "llm"]
# the value itself must be in its source_text (title / seniority can be worded differently, e.g. "APM")
VALUE_IN_QUOTE = {"candidate_name", "email", "phone", "location", "company", "skills", "years_experience"}


@dataclass
class EnrichInput:
    dataset: str
    provider: str
    records: list          # merged rows (src/pipeline/merge.py output)
    cfg: dict              # config, for llm settings
    conn: Any = None       # postgres connection (llm cache)
    use_cache: bool = True  # False = always call the LLM, don't read or save llm_cache (--cache false)
    stats: dict = field(default_factory=dict)  # an extractor can count things here (llm calls, cached, ...)
    max_llm: int | None = None  # at most this many records to the LLM (--max-enrich), the rest: text rules. None = all


@dataclass
class EnrichResult:
    values: list                                  # dicts, see above
    failed: list = field(default_factory=list)    # {record_id, error_type, error}


def value(record_id, fld, val, source_text, method, confidence=1.0, model=None, prompt_version=None):
    return dict(record_id=record_id, field=fld, value=None if val is None else str(val), source_text=source_text,
                method=method, confidence=float(confidence), model=model, prompt_version=prompt_version)


def record_text(rec):
    """all free text of a record, what the rules / llm read"""
    return "\n".join(rec[f] for f in TEXT_FIELDS if rec.get(f))
