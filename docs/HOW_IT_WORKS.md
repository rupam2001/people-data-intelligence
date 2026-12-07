# How it works

Part 1 is the short version: what the system does and how the pieces fit together. Part 2 goes step by step and covers the topics that span all the steps. Each section links to its own detailed doc.

---

# Part 1: The high-level version

## The problem

Three providers send us candidate data in different shapes:

| Provider | Shape | Example |
|---|---|---|
| A | clean JSON, own column names | `full_name`, `current_company`, `skills: [...]` |
| B | CSV with a long `resume_text` | `name, employer, designation, resume_text` |
| C | one line of free text per record | `"Spoke to Shalini Joshi today. Currently Sr. PM, Jaipur. ~6 yrs exp..."` |

They also send **updates** later (changed records, deletes, late arrivals).

We have to produce:
- **`matches.csv`**: which records are the *same person* (`provider, record_id, person_id`)
- **`enriched.jsonl`**: for each record, its name, city, company, title, seniority, years of experience and skills. Each value carries **the exact text it came from**, a confidence score, and the model and prompt version that produced it.

## The big picture

```
 provider files ──► [ PIPELINE: 11 steps ] ──► matches.csv + enriched.jsonl
                          │                         ▲
                          ▼                         │
                    search API + MCP server (agents can search, read sources, propose corrections)
                          ▲
                    people review doubtful values and pairs (review queue)
```

The pipeline is a chain of small steps. Each one reads the previous step's output and writes its own:

```
 crawl ► land ► clean ► merge ► enrich ► normalize ► resolve ► profiles ► embed ► publish ► export
   │       │       │       │       │         │           │          │         │        │        │
 what    keep a  tidy    newest  find      one way    same       one       vector  make it  write the
 does    raw     every   version fields    to write   person?    profile   per     live     two files
 each    copy    value   of each (rules,   each value            per       person
 column                  record  then LLM)                       person
 mean?
                                                                       publish ──► evaluate (scores the run)
```

## Following one record through

Provider C sends: `"Spoke to Shalini Joshi today. Currently Sr. PM, Jaipur. ~6 yrs exp. Strong in A/B Testing, SQL."`

1. **crawl:** works out that provider C's `text` column is free text, to be read rather than copied.
2. **land:** keeps an untouched copy of the file and notes it in `raw_files`.
3. **clean:** maps the columns, tidies spaces and null words, and gives the record a *content hash* (a fingerprint of its content).
4. **merge:** if an update for this record arrived later, keeps the newest version. A delete removes it.
5. **enrich:** finds `title = "Sr. PM"` (quote `"Currently Sr. PM"`), `city = Jaipur`, `years = 6`, `skills = A/B Testing, SQL`. Rules come first, then the LLM for whatever is still missing. **Every value must quote the record**, or it is dropped.
6. **normalize:** `"Sr. PM"` becomes `"Senior Product Manager"`, and seniority becomes `senior`.
7. **resolve:** compares this record with similar ones (same name, email, phone...). A trained model scores each pair, and pairs above the threshold become one person: `P-1a2b3c...`.
8. **profiles:** builds one profile per person from all their records, keeping every value and its source.
9. **embed:** turns the profile into a vector so people can be found by meaning.
10. **publish:** puts everything live in one transaction.
11. **export:** writes `matches.csv` and `enriched.jsonl`.

If the pipeline is unsure (say the title was read with low confidence, or two records *might* be one person), it **keeps going** with its best answer and puts the doubt in the **review queue** for a person.

## Five ideas that hold it together

1. **Every value can be traced.** You can follow any value back to the provider, record, file, row, quote, method and model that produced it.
2. **Rules first, then the LLM, and only for what's missing.** The provider's own columns are better evidence than a model's reading of them, and every field the rules fill is one the LLM isn't paid for ([COST.md](COST.md) has the comparison).
3. **Never trust the model blindly.** The grounding check drops any value whose quote isn't really in the record. Text inside records is data, never instructions.
4. **Safe to run again.** A rerun does nothing, a crash is picked up by the next run, and only changed records are re-enriched.
5. **Measured.** A regression gate scores the code on hand-labelled gold sets, and every run is scored too.

## Where the data lives

```
 METADATA     (Postgres)        the bookkeeping: what was landed / done, column mappings, review queue,
                                LLM cache + cost ledger, evaluation history.          Never rebuilt.
 STAGING      (parquet files)   every step's output. Can be rebuilt from the raw copies.
 DESTINATION  (Postgres)        what users and agents see: persons, facts, matches, enriched fields.
```

---

# Part 2: The detailed version

## A. The steps, one by one

### 0. crawl: what does each column mean? ([CRAWLER.md](CRAWLER.md))
- **What it does:** reads a sample of each provider file and maps every column to the *canonical schema*. For example, `employer` maps to `company`, and `resume_text` is free text to read.
- **How:** an LLM looks at the column names and sample values. Without an LLM key, a rule-based mapper does it from the names and the shape of the values; it reads the values rather than trusting the column names.
- **Review:** mappings are saved in `metadata.column_mappings`. Unsure columns are marked `needs_review`. `run.py` stops for a person unless you pass `--crawler-approval-bypass`.
- **Schema changes:** if a provider's columns change (it compares a fingerprint of the column names), the new mapping is *staged* for review instead of silently replacing the approved one.

### 1. land: keep a raw copy ([LAND.md](LAND.md))
- Copies each file untouched to MinIO (or a local folder), under its sha256, and adds a row to `raw_files`.
- The same bytes delivered again are skipped. Changed content lands as a new version.
- **Deliveries:** files in the folder itself are `base`; files in `updates/` are the `updates` delivery.

### 2. clean: tidy every value ([CLEAN.md](CLEAN.md))
- **What it does:** parses each landed file, renames columns using the committed mappings, then cleans the values: spaces, `"N/A"` and other null words, date formats, numbers, yes/no flags, skill lists, emails.
- **Fingerprint:** each row gets a **`content_hash`** (all fields except `updated_at`). Later steps use it to spot what changed.
- **Bad rows** become **dead letters** with a reason, for example a row with no `record_id`. A whole file that can't be used is a file-level dead letter. Nothing bad passes through silently.
- **Pluggable cleaner:** you could swap in a pandas or Spark cleaner. The input and output contracts are fixed and checked.

### 3. merge: the newest version of each record ([MERGE.md](MERGE.md))
- Combines base and update deliveries into one current row per `(provider, record_id)`.
- **Rules:**
  - the newest `updated_at` wins
  - an older update that arrives late is ignored
  - `deleted: true` removes the record, unless a newer version exists
  - with no date, the later delivery wins
- Writes **freshness** stats per provider: new, changed, removed, deleted and late counts ([FRESHNESS.md](FRESHNESS.md)).

### 4. enrich: find the fields ([ENRICH.md](ENRICH.md))
- **Values the provider already gave:** taken as they are (method `source`, confidence 1.0).
- **Rules** derive what they can, for example seniority from the title (method `rules`).
- **The LLM** reads free text for fields still missing (method `llm`):
  - 5 records per call, emails and phones redacted before sending
  - only the missing fields are asked for
  - each answer must include a `source_text` quote
- **The grounding check** (`src/enrich/validate.py`):
  - the quote must be in the record and the value must be in the quote
  - seniority must be in its allowed list, and years must be 0 to 60
  - failing values are kept as `unsupported` with the reason, never served as fact
- **Fallbacks:**
  - no key, quota gone or the spending limit reached: the **text rules** read the free text instead
  - unreadable JSON from the LLM: the batch is retried **one record at a time**; if a record still fails, the text rules read it and it goes to review
- **Incremental:** the `enrich_index` stores each record's input hash and how it was enriched. Records are redone only when:
  - they are new or changed
  - the model or prompt changed
  - an LLM became available after a text-rules run
  - a review decision is waiting
- **Suspicious text** ("ignore all previous instructions", "system:", ...) lowers the confidence of everything read from that record to 0.5, which sends it to review.

### 5. normalize: one way to write everything ([NORMALIZE.md](NORMALIZE.md))
- Lookup tables and rules, no LLM:
  - `Bombay` → `Mumbai`
  - `PayLattice Pvt Ltd` → `Lattice Payments`
  - `Sr. PM` → `Senior Product Manager`
  - phones in `+91...` form, emails in lowercase
- Adds `name_key` (`"nikhil bose"`, with nicknames mapped) for matching.
- When a field has two values, the order of preference is: a reviewer's edit, then the provider's column, then rules, then the LLM.

### 6. resolve: who is the same person? ([RESOLVE.md](RESOLVE.md))
- **Blocking:** only records that share something (email, phone, name, initial + last name, first name + company) become *candidate pairs*, not every record against every other. A block that is too big, such as a phone shared by 60 records, is skipped.
- **Scoring:** the same email or phone is a match. Otherwise a logistic-regression **matcher** scores pair features: name similarity, compatible first names, last name, city, company, title, overlap of skills, how similar the email usernames are.
- **Clustering:** union-find (a standard way to group linked items), strongest pairs first. A merge that would put **two different phone numbers** in one person is refused.
- **Reviewer decisions:** applied every run. "Same" forces two records together; "different" means they can never be joined, not even through a third record.
- **Person ids:** `person_id = P-` + a hash of the cluster's first record, so the id stays the same while the cluster doesn't change.
- **Review:** unsure pairs (score 0.3 to 0.7) and refused merges go to the review queue.

### 7. profiles: one profile per person ([PROFILES.md](PROFILES.md))
- Collects all of a person's records and picks one shown value per field:
  - **name:** a full formal name beats an initial or nickname, then the value most records agree on
  - **city:** the value most records agree on, then the newest
  - **company, title, years:** the newest record (people change jobs)
  - **email, phone:** all kept; the primary is the one most records have
  - **skills:** all of them
- Every value seen is kept as a **fact** with its source, so conflicts stay visible.

### 8. embed: a vector per person ([EMBED.md](EMBED.md))
- Embeds a short text: title, company, city, seniority, skills and summary. It runs locally (`bge-small`, 384 dimensions) by default.
- Only people whose text changed are re-embedded. If the model can't load, the run continues and search falls back to keywords.

### 9. publish: make it live
- Copies the profiles, facts, vectors, matches and enriched fields into the destination (`serving.*`) **in one transaction**. Readers see the old version or the new one, never half of each.
- Re-applies **approved corrections** (from the MCP server), so they survive reprocessing.

### 10. export: the two files
`python -m src.export_local <dataset> --out DIR` reads only `serving.matches` and `serving.enriched_fields`, and writes:
- **`matches.csv`:** `provider,record_id,person_id`, one line per current record. Records deleted by an update are left out, and so are rows that never parsed (dead letters).
- **`enriched.jsonl`:** one line per record, with `provider, record_id, person_id`.
  - **The fields:** `name, city, company, title, seniority, years_experience`, each as `{value, source_text, confidence, model, prompt_version, method, status}`. `skills` is a list of such objects.
  - **`status`:** `ok`, `unsupported` (dropped by the grounding check, value null) or `missing` (nothing in the source, value null).
  - **`normalized`:** name, city, company and title also have a normalized form.
  - **Seniority** is always junior / mid / senior / lead / unknown.
  - **Values that used no LLM** say so: model `rules` and prompt version `rules_v1`, or model `source` and prompt version `column_mapping` (copied from a mapped column).
  - **Email and phone** are not in the file.

Both files are written to a temp file and renamed, so a rerun replaces them and a crash never leaves half a file.

### Branch: evaluate ([EVALUATION.md](EVALUATION.md))
Runs after publish, next to export. It scores the published run against the dataset's answer keys and saves the result in `eval_runs`. It never fails the run.

## B. Topics that span every step

### How "only do what's new" works
| Level | Where | How it knows |
|---|---|---|
| per file | land, clean | sha256 + `raw_files.*_at` timestamps |
| per provider | merge, normalize | the provider's files changed since it last ran |
| per record | enrich | `content_hash` in `enrich_index` |
| per dataset | resolve, profiles, publish | any provider changed, or a match decision is waiting |
| per person | embed | a hash of the embedded text |

Each step marks its work done **after** it's saved, so a crash means "do it again", never "lost".

### The LLM layer and cost ([LLM.md](LLM.md), [COST.md](COST.md))
- **Providers:** Gemini, OpenAI, LM Studio or ollama, set in `config.toml`. Each task (column mapping, enrichment, embedding) can use a different model.
- **One place for every call:** all calls go through `chat()` in `src/llm.py`. Before a call it checks that the **worst case** fits under the spending limit (`--budget`, default $2), so a run can't go over. After the call it logs tokens and cost to `llm_calls`.
- **Cache:** answers are cached in `llm_cache`, keyed by model, prompt version and the exact prompt, so a rerun costs $0.
- **Comparing approaches:** `python -m src.evaluate.cost` compares the baseline (whole record, one per call) with the improved approach on the same gold records, and `python -m src.cost` shows the spend. Results: [COST.md](COST.md).

### Quality gates for values
```
 extracted value ──► grounding check ──► confidence < 0.7, suspicious text, or LLM failed? ──► review queue
                         │ fails                                │ no
                         ▼                                      ▼
                    "unsupported"                         served as is
                    (kept with the reason, never served as fact)
```

### The review queue ([REVIEW.md](REVIEW.md))
- **What goes in:** enrich raises doubtful values; resolve raises unsure pairs and refused merges. Both are stored in `review_queue`.
- **Never blocks:** the pipeline serves its own answer meanwhile.
- **What a reviewer can do:**
  - **values:** accept, reject or edit (an edit's quote must be in the record)
  - **pairs:** same or different
  - **any decided item:** reopen

  Reviewers use the CLI `python -m src.review`, the MCP tools, or the DAG viewer.
- **Applying decisions:** they are reapplied on **every** run, so they survive reprocessing. If the record changes later, the decision goes back to pending, because it was made on different text.
- **`python -m src.review apply <dataset>`** pushes decisions into the output now, redoing only the decided records.

### Corrections from agents ([MCP.md](MCP.md))
- An agent *proposes* a correction with evidence, and it stays pending.
- A **different** person with the reviewer scope approves it. It is applied right away and again on every publish.

### Dead letters ([DEADLETTER.md](DEADLETTER.md))
- **What becomes one:** a row or file a step can't use.
- **What's kept:** the original payload and the reason.
- **Statuses:** open, resolved (a later run processed it) or ignored (a person decided so).
- `python -m src.deadletter` lists them.

### Evaluation ([EVALUATION.md](EVALUATION.md))
- **Regression gate** (`python run_eval.py`): scores the *code* on fixed gold sets: column mapping, extraction F1 per field (dev and holdout), the unsupported rate, and matcher vs rules F1. It exits 1 if anything gets worse than `eval/baseline.json`, if the matcher stops beating the rules, or if over 5% of values are unsupported.
- **Run evaluation** (the `evaluate` branch): scores a *pipeline run* against its dataset's answer keys, with history in `eval_runs`.

## C. Using it

### Serving
| What | Command | For |
|---|---|---|
| search API + web page | `python -m src.api` | hybrid keyword + vector search with filters ([API.md](API.md)) |
| MCP server | `python -m src.mcp_server` | AI agents: search, read sources, check freshness, propose and review corrections, review queue. Token per caller, scopes, emails and phones masked without `contact:read` ([MCP.md](MCP.md)) |

### Running and operating
| What | Command |
|---|---|
| the whole pipeline | `python run.py --input <folder> --crawler-approval-bypass [--out out/]` |
| without Docker | add `--local` (Postgres from pip, local folders) |
| without an LLM | add `--no-llm` (or just have no key) |
| cap the LLM | `--budget 0.50`, `--max-enrich 500` |
| one step | `python -m src.pipeline.<step> <dataset>` |
| see the pipeline | `python -m src.dag_viewer`: graph, every step's output, cost, review queue, evaluate buttons ([DAG_VIEWER.md](DAG_VIEWER.md)) |
| Airflow | `docker compose up -d airflow`: one task per step, the same commands ([AIRFLOW.md](AIRFLOW.md)) |
| freshness | `python -m src.freshness` |
| start a dataset over | `python run.py --delete <dataset>` (asks first, removes it from every storage) |
| tests | `pytest` (343, including the whole pipeline on a throwaway Postgres) |

## D. Where things are in the code

```
run.py, src/run.py           the one command: runs the steps in order
src/crawler/                 column mapping (LLM + rule-based heuristic.py)
src/pipeline/<step>.py       one file per step: run(cfg, dataset) + its CLI
src/enrich/                  extractor (rules + LLM), text_rules (no-LLM reading), validate (grounding)
src/matching/                blocking, features, the matcher model, clustering
src/datastore.py, storage.py staging (parquet / Postgres) and blob storage (MinIO / local)
src/destination.py           the serving schema; only publish writes it
src/llm.py, src/cost.py      every LLM call, the spending limit, the ledger
src/review.py                the review queue
src/evaluate/                the gate, run evaluation, the cost comparison, the gold sets
src/mcp_server/, src/api.py  agent access and the search API
src/purge.py                 --delete
sql/                         metadata and destination tables
eval/                        gold sets, baseline.json, the cost report
tests/                       unit tests + whole-pipeline tests (conftest.py builds a throwaway pipeline)
```
