# Engineering note

One command (`python run.py --input <folder>`) turns three provider deliveries into `matches.csv` and `enriched.jsonl`, and serves the result to search and to agents. The detailed docs are linked from each section.

## 1. Architecture and data model

```
 input folder (provider_a.jsonl, provider_b.csv, provider_c.jsonl, updates/...)
      |
      v
 crawl ──> land ──> clean ──> merge ──> enrich ──> normalize ──> resolve ──> profiles ──> embed ──> publish ──┬──> export
 map       raw      apply     latest    rules,     cities,       blocking,   one per      vectors   one txn    ├──> evaluate (branch)
 columns   copies   mapping,  version   LLM for    companies,    matcher,    person +     (local)   swap       └──> search API / MCP
 (LLM or            dead      per       missing    titles,       clusters    sources
 rules)             letters   record    fields     names
                                          │                         │
                                          └──────> review queue <───┘   (a person decides; applied on every run)

 METADATA (Postgres, never rebuilt)    raw_files (*_at per step), column mappings, review_queue, llm_calls, llm_cache,
                                       eval_runs, provider_freshness
 STAGING  (parquet in MinIO / local)   one part per step + dataset + provider; rebuildable from land
 DESTINATION (Postgres, schema serving) persons, person_facts, person_embeddings, matches, enriched_fields, corrections
```

- **Steps** are separate commands with the same contract (`run(cfg, dataset) -> result`). `run.py` and the Airflow DAG call the same functions.
- **Idempotent and resumable:** each step records what it finished. A rerun does nothing, and a crash is resumed by the next run (`tests/test_ingest.py`).
- **Traceability:** every value in `enriched.jsonl` and `person_facts` carries its exact source text, method (`source` / `rules` / `llm` / `human_review`), confidence, model and prompt version, back to provider + record id + raw file + row.
- **Change tracking:** per file (land, clean), per provider (merge, normalize), per record (enrich: a content hash, only new or changed records are redone), per dataset (resolve, profiles, publish), per person (embed: a text hash).

Docs: [HOW_IT_WORKS](HOW_IT_WORKS.md), [STORAGE](STORAGE.md), [DAG_VIEWER](DAG_VIEWER.md).

## 2. Choices and trade-offs

| Choice | Why | Cost |
|---|---|---|
| Rules first, the LLM only for fields still missing, 5 records per call, cached | 74% cheaper per record, and more accurate: the provider's columns are better evidence than a model's reading of them | Two code paths (rules and LLM) to keep in step |
| Grounding check: a value is kept only if its quote is in the record and the value is in its quote | Catches made-up values and blunts prompt injection; untrusted text is data, never instructions | Drops some correct derived values (years worked out from "2019 - present") |
| A learned matcher (logistic regression on pair features) next to a rules baseline; never merge two different phones | Beats the rules on every scored dataset; explainable features | Needs labelled pairs; trained on 3 synthetic datasets |
| Review queue that never blocks the pipeline | Output is always complete; a person improves it later; decisions are reapplied on every run, so they survive reprocessing | Unreviewed doubts are served with their automatic answer (marked by confidence) |
| Runs without an LLM key: column mapping from values + names, free text by rules | Runs anywhere, and still finishes if the LLM stops mid-run | Lower recall on free text (provider C) |
| Postgres + pgvector for search and serving | One database, transactions, hybrid keyword + vector search | Not the engine for 100M people (section 7) |
| Change detection from per-step timestamps in `raw_files` | Simple and visible in the DAG viewer | Implicit; at scale it should be a change feed (section 7) |

## 3. Assumptions

- **Updates:** a record's latest `updated_at` wins. An older update arriving late is ignored, and `deleted: true` removes the record. With no date, the later delivery wins.
- **Ids:** `record_id` is unique within a provider, not across providers.
- **Seniority** comes from the title (junior / mid / senior / lead). "Principal", "Staff" and "Head of" count as lead, and a vague title is unknown.
- **Missing values:** a field the record doesn't state is missing, not guessed.
- **Gold labels:** the 60 extraction labels in `eval/gold/` reflect what the *record says*. I wrote them; a second person hasn't checked them yet.
- **Prices** are list prices per 1M tokens (`[llm.prices]`), not an invoice.

## 4. Evaluation results

`python run_eval.py` is a regression gate on fixed gold sets. It needs no database and no LLM key, and fails (exit 1) on a regression. Measured 2026-12-07.

| What | Result |
|---|---|
| Column mapping, no LLM, all datasets | 213 / 213 columns right |
| Extraction F1, rules only (dev / holdout) | 0.94 / 0.99 |
| Extraction F1 with the LLM (all / holdout) | 0.99 / 1.00 |
| Unsupported values (dropped by the grounding check) | 0% without the LLM, 1.2% with it (limit 5%) |
| Entity resolution against `truth.csv`, pairwise P / R / F1 (matcher; rules baseline) | dataset_01: 1.00 / 0.96 / 0.98 (rules 1.00 / 0.89 / 0.94) |
| | dataset_05, holdout people only: 1.00 / 0.95 / 0.98 (rules 1.00 / 0.87 / 0.93) |
| | dataset_07: 0.93 / 0.98 / 0.95 (rules 1.00 / 0.83 / 0.91) |
| Records enriched by the LLM (live runs, `serving.enriched_fields`) | dataset_07: 653 records, including all 61 provider C records. dataset_02 / 05 / 06: 289 / 294 / 306 each, all of provider C included |

- **Matching trade-off:** the matcher finds many more true pairs than the rules (recall 0.95–0.98 against 0.83–0.89). On dataset_07 it pays for this with wrong merges (precision 0.93, against 1.00 for the rules). Those are the pairs the review queue and cannot-links are for.
- The gate also fails if the matcher stops beating the rules baseline.
- Every pipeline run is scored too: the `evaluate` branch next to export, with history in `eval_runs`.
- Tests: 355, including the whole pipeline on a throwaway Postgres (output shape, reruns, update / late / delete deliveries, crash recovery, review decisions surviving a full redo).

Docs: [EVALUATION](EVALUATION.md).

## 5. LLM cost: baseline vs improved

Both use gemini-2.5-flash, the same prompt, redaction and checks, on the same 60 gold records.

| | Baseline (whole record, all fields, 1 per call) | Improved (rules first, missing fields only, 5 per call, cache) |
|---|---|---|
| F1 all / holdout | 0.936 / 0.917 | 0.986 / 0.996 |
| Unsupported values | 8.7% | 1.1% |
| Tokens per record | 570 | 218 |
| Run time, 60 records (of which free-tier rate-limit wait) | 407 s (75 s) | 119 s (9 s) |
| Throughput, records/s (without the rate limit) | 0.15 (0.18) | 0.50 (0.55) |
| Cost per record, real provider mix | $0.000622 | $0.000163 (−74%) |
| Rerun of unchanged records | full cost | $0 (cache) |

- **Spending limit:** every call goes through one function. It checks the worst case against the limit *before* calling, so a run can't go over, and logs the real cost afterwards (`llm_calls`).
- **Reaching the limit:** enrich finishes the remaining records with the text rules.

Docs: [COST](COST.md).

## 6. A failure I hit, and the fix

- **The problem:** after making enrich incremental (only new or changed records), a second run on unchanged data still re-enriched some records every time.
- **The cause:** "already done" was worked out from the enrich *output*, so a record that produced no values (an empty or useless text) left no trace and looked new on every run.
- **The fix:** a separate `enrich_index` with one row per record seen (its input hash and how it was enriched), written *after* the output, so a crash between the two means redo, not loss.
- **The check:** run 1 enriched everything, run 2 skipped the provider, and after editing one record the log said "1 enriched, 61 kept". It is now a test (`tests/test_incremental_enrich.py`).
- **The lesson:** "what was processed" must be recorded explicitly, not inferred from what was produced.

## 7. Refreshing 100 million records: design and cost

**What changes from this design:**

| Area | Now | At 100M |
|---|---|---|
| Change detection | Per-step timestamps per file | A change feed (for example Delta Change Data Feed): each step reads only the rows changed since its last version (a stored watermark) |
| Storage | One parquet part per dataset + provider | Tables partitioned by provider and a hash of the record id; steps run per partition in parallel |
| Enrich | Already per record (content hash) | Unchanged. Batch LLM APIs (about half price, hours of latency are fine overnight), parallel workers within rate limits, the same text asked once across providers |
| Resolve | The whole dataset every run | Only the blocks (same email / phone / name keys) that contain a changed record. Person ids stay stable: a person keeps the id of their earliest record unless a reviewer splits them |
| Serving | Postgres; publish swaps a dataset | Upsert changed persons. A search engine or a vector index (HNSW) per embedding model |
| Review queue | Postgres table | The same, prioritised by impact: open items grow with the change rate, not with total size |

**Projected LLM cost** ($0.000163 per record, measured, list price, gemini-2.5-flash):

| | Cost |
|---|---|
| First full enrichment (100M) | ~$16,300 (~$8,000 with a batch API) |
| Refresh, 1% of records changed | ~$163 |
| Refresh, 5% changed | ~$816 |
| Refresh, 10% changed | ~$1,630 |

- **Only changed records are paid for:** the content hash and the cache make unchanged records free. Most cost comes from free-text records (provider C type): $0.000505 each, against $0.000071 for provider A.
- **Not measured:** compute, storage and embeddings (local model). I haven't measured these; at this scale they are expected to be small next to the LLM.

**Not production-ready yet:**
- secrets management and per-tenant access
- monitoring and alerting on freshness, dead letters and spend
- load-tested throughput
- a human-checked gold set

## 8. Limits of synthetic data

- **Clean, templated text:** real resumes are longer, messier, multilingual and full of tables and PDFs. Free-text recall will be lower.
- **Few hard collisions:** few same-name different-people cases and few people with changed phone and email at once. Matcher F1 is likely optimistic.
- **Obvious injections:** the injection phrases are blunt, so the suspicious-text flag is a heuristic, not a defence. Grounding is the real defence.
- **Self-labelled gold:** the extraction gold set (60 records) is small and labelled by me. The matcher was trained on 3 of the same generator's datasets.
- **List prices:** cost figures use list prices on a free-tier key; real throughput is rate-limited.

## 9. Use of AI tools

Built with Claude Code (Anthropic) as a pair programmer: it wrote much of the code, tests and docs from my design decisions, and I reviewed, ran and changed them. I chose:
- the architecture (steps, three storages)
- rules first, then the LLM
- the review-queue behaviour
- what to measure

Every number in this note comes from a command in the repo (`python run_eval.py`, `python -m src.evaluate.cost`, `pytest`). The LLM inside the pipeline (gemini-2.5-flash) is only used for column mapping and field extraction, and its output is checked before use.
