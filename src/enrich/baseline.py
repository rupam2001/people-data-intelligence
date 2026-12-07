"""
the BASELINE extractor for the cost comparison (python -m src.evaluate.cost): the straightforward way to use an LLM
for enrichment, without any of the savings of src/enrich/extractor.py.

    - every record goes to the LLM, even when its columns already hold every field (no rules first)
    - the whole record (all its columns + free text), asking for all six fields (no shorter context)
    - one record per call (no batching)
    - no cache: run it twice, pay twice

same prompt, same model, same redaction of emails / phones (safety isn't a cost technique), same checks afterwards,
so the difference in cost and quality comes from the techniques alone. it can run in the pipeline too:
    python -m src.pipeline.enrich <dataset> --engine src.enrich.baseline:extract
"""

from src import cost
from src.enrich.extractor import PROMPT_VERSION, build_messages, read_answer
from src.enrich.llm_client import LLMClient, LLMError
from src.enrich.redact import redact
from src.enrich.rules import seniority_from_title
from src.enrich.schema import LLM_FIELDS, EnrichInput, EnrichResult, value
from src.llm import llm_or_none

# every column a record can have, as "name: value" lines (the record as it is - no picking)
COLUMNS = ["candidate_name", "location", "company", "title", "skills", "years_experience", "headline", "profile_text"]


def whole_record(rec):
    lines = []
    for f in COLUMNS:
        v = rec.get(f)
        if v in (None, "", []):
            continue
        lines.append(f"{f}: {', '.join(map(str, v)) if isinstance(v, list) else v}")
    return "\n".join(lines)


def extract(inp: EnrichInput) -> EnrichResult:
    settings, why = llm_or_none(inp.cfg, "enrichment")
    if not settings:
        raise SystemExit(f"the baseline needs an LLM ({why})")
    cost.set_context(dataset=inp.dataset, source_provider=inp.provider, records=1)
    llm = LLMClient(inp.cfg, inp.conn, "enrichment", PROMPT_VERSION, use_cache=False, settings=settings)
    values, failed, sent = [], [], 0
    for rec in inp.records:
        text = whole_record(rec)
        if not text:
            continue
        redacted, found = redact(text)
        try:
            answer = llm.ask_json(build_messages([("r1", redacted, LLM_FIELDS)]))
        except LLMError as e:
            failed.append(dict(record_id=rec["record_id"], error_type="llm_bad_json", error=str(e)))
            continue
        sent += 1
        got = read_answer(rec, LLM_FIELDS, answer.get("r1"), found, llm.model)
        values += got
        title = next((v for v in got if v["field"] == "title"), None)
        if title:
            values.append(value(rec["record_id"], "seniority", seniority_from_title(title["value"]),
                                title["source_text"], "rules", 0.8))
    inp.conn = llm.conn
    inp.stats.update(llm_calls=llm.calls, llm_cached=0, tokens_in=llm.tokens_in, tokens_out=llm.tokens_out,
                     model=f"{llm.provider}:{llm.model} (baseline)", cost_usd=round(llm.cost, 6), llm_records=sent)
    return EnrichResult(values, failed)
