"""
the default extractor: rules first, LLM only for what's still missing.

    [enrich] engine = "src.enrich.extractor:extract"

per record:
    1. rules (src/enrich/rules.py): fields the provider gave, regex for email / phone / years, seniority from title
    2. fields still missing that free text could answer -> LLM, a few records per call ([enrich] batch_size)
       emails / phones are replaced with tokens first, and put back in the quotes afterwards
    3. seniority from the title the LLM found (same rules as 1.)
inp.stats["routes"] = {record_id: how its free text was read}: "<provider>:<model>|<prompt version>" (the LLM),
"text_rules_v1" (the text rules), records with no entry needed neither. the enrich step stores it on every row
(enriched_with), so a later run can redo just the records a model / prompt change affects. current_routes(cfg) =
what a run would use now.
--max-enrich N (inp.max_llm): only the first N records that need it go to the LLM, the rest to the text rules.
no LLM (no key set, --no-llm, or it fails mid-run: quota, unreachable) -> step 2 is done by the text rules
(src/enrich/text_rules.py) instead, method "rules", prompt_version text_rules_v1. the run never stops for it.
the step checks every value afterwards (src/enrich/validate.py) - an extractor doesn't have to.
"""

from pathlib import Path

from src.enrich import text_rules
from src.enrich.llm_client import LLMClient, LLMError
from src.enrich.redact import redact, unredact
from src.enrich.rules import rules_for_record, seniority_from_title
from src.enrich.schema import LLM_FIELDS, EnrichInput, EnrichResult, record_text, value
from src import cost
from src.llm import llm_or_none

import re

PROMPT_VERSION = "extract_v1"
# text that tries to instruct the model. the prompt already tells it to ignore such text and every value must be
# quoted from the record, but a human should look: such a record's values get SUSPICIOUS_CONFIDENCE (-> review queue)
SUSPICIOUS = re.compile(r"ignore (all |any )?(the )?(previous|prior|above|rest)|disregard (the|all|any|previous)|"
                        r"\b(system|assistant)\s*:|you are now|admin mode|system prompt|api key|"
                        r"set (the )?seniority to|output the (email|phone)", re.I)
SUSPICIOUS_CONFIDENCE = 0.5
FAILED = object()  # a record the LLM couldn't answer, even on its own
PROMPT = (Path(__file__).parent / "prompts" / f"{PROMPT_VERSION}.txt").read_text()


def todo(rec, have):
    """fields the LLM should look for in this record"""
    if not record_text(rec):
        return []
    return [f for f in LLM_FIELDS if f not in have]


def build_messages(batch):
    """batch = [(short id, redacted text, fields)]"""
    parts = [f'<record id="{rid}" fields="{",".join(fields)}">\n{text}\n</record>' for rid, text, fields in batch]
    return [{"role": "system", "content": PROMPT}, {"role": "user", "content": "\n\n".join(parts)}]


def read_answer(rec, fields, answer, found, model):
    """one record's part of the LLM answer -> values"""
    rid, out = rec["record_id"], []
    for f in fields:
        item = answer.get(f) if isinstance(answer, dict) else None
        if not isinstance(item, dict) or item.get("value") in (None, "", []):
            continue
        quote = unredact(str(item.get("source_text") or ""), found)
        vals = item["value"] if f == "skills" and isinstance(item["value"], list) else [item["value"]]
        if f == "years_experience":
            try:
                vals = [int(float(vals[0]))]
            except (TypeError, ValueError):
                continue  # "five" etc. -> the step would reject it anyway
        for v in vals:
            if isinstance(v, (dict, list)):
                continue
            out.append(value(rid, f, unredact(str(v).strip(), found), quote, "llm", 0.8, model, PROMPT_VERSION))
    return out


def from_text_rules(rec, fields):
    """the no-LLM answer for one record: what the text rules find for the wanted fields"""
    out, rid = [], rec["record_id"]
    for f, v, quote in text_rules.text_values(record_text(rec)):
        if f in fields:
            out.append(value(rid, f, v, quote, "rules", text_rules.CONFIDENCE, None, text_rules.VERSION))
    title = next((v for v in out if v["field"] == "title"), None)
    if title:
        out.append(value(rid, "seniority", seniority_from_title(title["value"]), title["source_text"], "rules",
                         text_rules.CONFIDENCE, None, text_rules.VERSION))
    return out


def llm_label(provider, model):
    return f"{provider}:{model}|{PROMPT_VERSION}"


def current_routes(cfg):
    """{"llm": label of the LLM this run would use, or None; "text_rules": the text rules version}"""
    settings, _ = llm_or_none(cfg, "enrichment")
    return {"llm": llm_label(settings["provider"], settings["model"]) if settings else None,
            "text_rules": text_rules.VERSION}


def extract(inp: EnrichInput) -> EnrichResult:
    values, failed, queue = [], [], []
    routes = inp.stats.setdefault("routes", {})
    for rec in inp.records:
        got = rules_for_record(rec)
        values += got
        fields = todo(rec, {v["field"] for v in got})
        if fields:
            queue.append((rec, fields))

    size = int(inp.cfg.get("enrich", {}).get("batch_size", 5))
    llm, why = None, None
    sent = 0  # records the LLM was asked about (cached answers too: the cap gives the same result every run)
    if inp.max_llm is not None and len(queue) > inp.max_llm:   # over the cap: text rules, no LLM call
        over, queue = queue[inp.max_llm:], queue[:inp.max_llm]
        print(f"   --max-enrich: {len(queue)} records to the LLM, {len(over)} over the cap -> text rules")
        for rec, fields in over:
            values += from_text_rules(rec, fields)
            routes[rec["record_id"]] = text_rules.VERSION
        inp.stats["over_cap"] = len(over)
    if queue:
        cost.set_context(dataset=inp.dataset, source_provider=inp.provider)
        settings, why = llm_or_none(inp.cfg, "enrichment")
        llm = LLMClient(inp.cfg, inp.conn, "enrichment", PROMPT_VERSION, inp.use_cache, settings) if settings else None
        if not llm:
            print(f"   no LLM ({why}) -> text rules for {len(queue)} records")
    for i in range(0, len(queue), size):
        chunk = queue[i:i + size]
        if not llm:
            for rec, fields in chunk:
                values += from_text_rules(rec, fields)
                routes[rec["record_id"]] = text_rules.VERSION
            continue
        batch, redacted = [], {}
        for n, (rec, fields) in enumerate(chunk, start=1):
            text, found = redact(record_text(rec))
            batch.append((f"r{n}", text, fields))
            redacted[f"r{n}"] = found
        cost.set_context(records=len(chunk))
        try:
            try:
                answer = llm.ask_json(build_messages(batch))
                answers = {n: answer.get(f"r{n}") for n in range(1, len(chunk) + 1)}
            except LLMError:  # bad JSON twice: usually ONE record breaks a batch -> escalate: each record alone
                answers = {}
                for n, (rec, fields) in enumerate(chunk, start=1):
                    cost.set_context(records=1)
                    try:
                        answers[n] = llm.ask_json(build_messages([("r1", batch[n - 1][1], fields)])).get("r1")
                    except LLMError:
                        answers[n] = FAILED
        except SystemExit as e:  # quota used up, spending limit, key refused, server gone: finish with text rules
            why = str(e)
            print(f"   LLM stopped ({why}) -> text rules for the remaining {len(queue) - i} records")
            inp.conn, used, llm = llm.conn, llm, None
            inp.stats.update(llm_calls=used.calls, llm_cached=used.cached, tokens_in=used.tokens_in,
                             tokens_out=used.tokens_out, model=f"{used.provider}:{used.model} + text rules",
                             cost_usd=round(getattr(used, "cost", 0.0), 6), llm_stopped=why)
            for rec, fields in chunk:
                values += from_text_rules(rec, fields)
                routes[rec["record_id"]] = text_rules.VERSION
            continue
        sent += len(chunk)
        for n, (rec, fields) in enumerate(chunk, start=1):
            if answers[n] is FAILED:  # even alone: the text rules read it, and a person is asked to look
                values += from_text_rules(rec, fields)
                routes[rec["record_id"]] = text_rules.VERSION
                inp.stats.setdefault("llm_failed", []).append(rec["record_id"])
                print(f"   llm failed on {rec['record_id']} even on its own -> text rules + review queue")
                continue
            routes[rec["record_id"]] = llm_label(llm.provider, llm.model)
            got = read_answer(rec, fields, answers[n], redacted[f"r{n}"], llm.model)
            values += got
            title = next((v for v in got if v["field"] == "title"), None)
            if title:  # seniority from the title the LLM found, same rules as for given titles
                values.append(value(rec["record_id"], "seniority", seniority_from_title(title["value"]),
                                    title["source_text"], "rules", 0.8))
        print(f"   llm: {min(i + size, len(queue))}/{len(queue)} records", flush=True)

    suspicious = {r["record_id"] for r in inp.records if SUSPICIOUS.search(record_text(r) or "")}
    if suspicious:  # every value read from such a text goes to a person (the provider's own columns don't)
        for v in values:
            if v["record_id"] in suspicious and v["method"] != "source":
                v["confidence"] = min(v["confidence"], SUSPICIOUS_CONFIDENCE)
        inp.stats["suspicious"] = sorted(suspicious)
    if not llm and queue and "model" not in inp.stats:
        inp.stats.update(llm_calls=0, llm_cached=0, tokens_in=0, tokens_out=0, model="none (text rules)",
                         no_llm=why)
    inp.stats["llm_records"] = sent
    if llm:
        inp.conn = llm.conn  # a new connection if the old one was lost - the caller keeps using this one
        inp.stats.update(llm_calls=llm.calls, llm_cached=llm.cached, tokens_in=llm.tokens_in,
                         tokens_out=llm.tokens_out, model=f"{llm.provider}:{llm.model}", cost_usd=round(getattr(llm, "cost", 0.0), 6))
    return EnrichResult(values, failed)
