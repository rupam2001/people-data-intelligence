# Enrich step: the profile fields, each with its evidence

Enrich fills in the profile fields from each record's columns and free text, and adds **seniority**. It reads the merged records (one current version per provider + record) and works one provider of a dataset at a time.

```
merge row ─► 1. columns + rules ─► 2. anything left? ─► 3. redact + LLM ─► 4. check every value ─► datastore "enrich"
                                         │ no                  │ fails
                                         └─ done (no LLM call)  └─ text rules (no key, limit reached, bad answer)
```

How much the LLM is needed depends on the provider's shape:

| A provider with... | What enrich does |
|---|---|
| structured fields only | takes the given fields, adds seniority from the title. **No LLM** |
| structured fields + a resume / notes text | the fields as given; the LLM reads the text only for what is still missing (often skills, years) |
| only free text | everything comes from the text, read by the LLM |

## 1. Fields

| Field | From |
|---|---|
| candidate_name, location, company, title | the provider's column if mapped, else read from the text |
| skills | the provider's list, else read from the text (one output row per skill) |
| years_experience | the provider's column, else patterns ("5 yrs", "6 YOE", "fresher"), else read from the text |
| email, phone | the provider's column, else patterns in the text (never the LLM) |
| seniority | always rules on the title: `junior`, `mid`, `senior`, `lead`, `unknown` |

**Seniority rules:**

| Title contains... | Seniority |
|---|---|
| "Senior", "Sr", "III", "SDE-3" | senior |
| "Lead", "Head of", "Principal", "Staff" ("Lead Generation Executive" is not) | lead |
| "Junior", "Jr", "Trainee", "APM", "SDE I", "Associate ..." | junior |
| only a vague title ("Consultant", "Engineer", "Senior Associate") | unknown |
| any other title | mid |

## 2. Run it

```bash
python -m src.pipeline.enrich <dataset>
python -m src.pipeline.enrich <dataset> --provider provider_c --limit 10   # a quick test, kept apart
python -m src.pipeline.enrich <dataset> --show <record_id>                 # what it found, and the words it came from
python -m src.llm ping enrichment                                          # is the LLM reachable?
```

**The LLM:** the model comes from `[llm.tasks.enrichment]` in `config.toml` (Gemini, OpenAI, LM Studio or ollama; see [LLM.md](LLM.md)). With no key, or with `--no-llm`, the free text is read by the **text rules** instead.

**Per provider, the log shows:**
- records enriched and kept, with the reason for each redo
- values kept, by method (source / rules / llm)
- unsupported values (dropped by the check, §4)
- review items raised
- the LLM calls, tokens and cost

| Option | What it does |
|---|---|
| `--redo` | enrich every record again (cached LLM answers are reused) |
| `--cache false` | don't use `llm_cache` for this run (default `true`) |
| `--provider provider_c` | only this provider |
| `--budget 0.50` | LLM spending limit for this run, in USD (default `[llm] budget_usd`). When reached, the rest is read by the text rules. See [COST.md](COST.md) |
| `--max-enrich 500` | at most 500 records to the LLM in this run (see below) |
| `--limit 10` | a test on the first 10 records per provider, written to `enrich_test`; the real output is not touched (`--show <id> --test`) |
| `--engine src.enrich.rules:extract` | rules only, no LLM |
| `--show <record_id>` | what enrich found for one record, and the words it came from |
| `--list` | values per provider, up to date or not |

```
$ python -m src.pipeline.enrich <dataset> --show c_024c330613
  years_experience  0                                        rules  <- '0 years'
  candidate_name    Pranav Agarwal                           llm    <- 'Pranav Agarwal'
  company           Arcadia Data Systems                     llm    <- 'Joined Arcadia Data Systems'
  title             APM                                      llm    <- 'currently work as an APM'
  seniority         junior                                   rules  <- 'currently work as an APM'
```

## 3. Only what changed is enriched

Datastore step `enrich_index` holds one row per record, with two columns (every value row carries them too):
- `content_hash`: all of the record's fields except `updated_at`, computed in clean
- `enriched_with`: how its free text was read, for example `gemini:gemini-2.5-flash|extract_v1`, `text_rules_v1` or `rules`

A rerun **keeps the rows of every unchanged record** and enriches only:

| Reason | When |
|---|---|
| `new` | no index row yet |
| `changed` | its `content_hash` differs (an update delivery) |
| `model or prompt changed` | read by another LLM or prompt version than the one configured now. Values from columns and rules are kept |
| `LLM available now` | read by the text rules (no key, over the cap or the budget), and an LLM is configured now |
| `text rules changed` | the text rules version changed |
| `review decision` | a reviewer decided (or reopened) one of its values ([REVIEW.md](REVIEW.md)) |

- **LLM reads are kept** when the LLM is gone, so a run without a key never throws away the model's work.
- **Failed records:** a record the extractor failed on gets no index row, so it is tried again next run.
- **Skipped providers:** a provider is skipped when its files are unchanged and no record needs work.
- **The cache:** LLM answers are also cached in `llm_cache`, so even `--redo` costs nothing for prompts already asked.

## 4. Capping the LLM: `--max-enrich N`

Set it with `--max-enrich` on `run.py` or the enrich command, the Airflow param `max_enrich`, or `[enrich] max_enrich`. The flag wins.

- **What counts:** records the LLM is asked about in this run, across all providers (cached answers count too, so the same cap always gives the same result).
- **Over the cap:** those records are read by the text rules. Nothing is left empty because of the cap.
- **Order:** the provider with the most fields left for the LLM after the rules goes first, so the cap is spent where the LLM matters most.
- **Next run:** records over the cap are sent to the LLM within that run's cap, so a capped enrichment continues run after run (say, 500 a day).

## 5. What goes to the LLM

- **What is sent:** only records with free text that still miss a field, and only the missing fields. Records go 5 per call (`[enrich] batch_size`).
- **Redaction:** before sending, emails and phone numbers are replaced with `<EMAIL_1>` / `<PHONE_1>`.
- **The prompt** (`src/enrich/prompts/extract_v1.txt`):
  - the record text is marked untrusted
  - the model must quote the exact words (`source_text`) for every value
  - the model returns null when the text doesn't say

**When it fails:**
- **Unreadable JSON:** an answer that can't be read even after a retry is usually caused by one record, so the batch is split and each record asked **on its own**. A record that still fails is read by the text rules and raised to the review queue (`llm_failed`).
- **No answer at all:** quota used up, key refused, spending limit reached or the server unreachable. The rest of the run uses the text rules, and the output is still complete.

**Suspicious text:** a record whose text tries to instruct the model ("ignore all previous instructions", "system:", "set seniority to ...") still goes through the same check (§6). Every value read from its text also gets confidence 0.5, which sends it to the review queue.

## 6. The check on every value (grounding)

Whatever the extractor returns, the step checks it before storing (`src/enrich/validate.py`):

| Check | Example that is thrown away |
|---|---|
| `source_text` must really be in the record | the model quotes "Living in Pune"; the text says Hyderabad |
| the value must be in its `source_text` (not for title / seniority) | company "Infosys" from the quote "Living in Hyderabad" |
| seniority must be an allowed level, years 0 to 60 | seniority "boss", 99 years |
| no `<EMAIL_1>` tokens as values | |

**Dropped values are still stored:** `status = unsupported`, `value = null`, the attempted value in `rejected_value` and the reason in `problem`. That way you can see what the model tried. The share of such values is the **unsupported rate**, which the regression gate limits ([EVALUATION.md](EVALUATION.md)).

**Review:** values below `[review] min_confidence` (0.7) are raised to the review queue. Text-rule reads are 0.6 and suspicious text is 0.5.

## 7. Output

Datastore step `enrich`, one part per provider, one row per record + field:

| record_id | field | value | source_text | method | confidence | model | prompt_version | status |
|---|---|---|---|---|---|---|---|---|
| c_024c330613 | company | Arcadia Data Systems | Joined Arcadia Data Systems | llm | 0.8 | gemini-2.5-flash | extract_v1 | ok |

```bash
python -m src.datastore head enrich <dataset> -n 5
```

`raw_files.enriched_at` marks a provider done. It is enriched again when merge ran after that, or when a record needs work (§3).

## 8. Use your own extractor

Same idea as clean ([CLEAN.md](CLEAN.md)): input and output are fixed, the middle is yours.
- **Write it:** `extract(inp: EnrichInput) -> EnrichResult`. The contract is in `src/enrich/schema.py`.
- **Plug it in:** set `[enrich] engine = "my.module:extract"`.
- **Same check:** your values go through the same check (§6).

How well extraction does: `python run_eval.py` ([EVALUATION.md](EVALUATION.md)).
