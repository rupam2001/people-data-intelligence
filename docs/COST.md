# LLM cost: measured, limited, compared

| Command | What it does |
|---|---|
| `python run.py --input <folder> --budget 0.50` | runs with a spending limit (default `[llm] budget_usd` in `config.toml`) |
| `python -m src.cost` | what was spent, by day / task / model (ledger `llm_calls`) |
| `python -m src.evaluate.cost` | baseline vs improved on the 60 gold records (about 80 real calls) |
| `python -m src.evaluate.cost --show` | the last comparison (`eval/cost_report.json`) |

## Where the cost is counted

Every LLM call in the project goes through one function, `chat()` in `src/llm.py`. The crawler's column mapping, enrichment and `src.llm ping` all use it, so nothing can call the model without being counted.

- **Before the call:** `src/cost.py` checks the worst case. That is the estimated prompt tokens plus the full `max_tokens` of answer, at the model's price. If the worst case doesn't fit under the limit, it raises `BudgetExceeded` and the call is never made. Since the check assumes the most the call could cost, **a run can't go over its limit**.
- **After the call:** the real token counts are priced and added to the run's total. The call is logged to `llm_calls` with task, model, prompt version, dataset, source provider, records in the call, tokens, cost and seconds.
- **Cache hits:** an answer from `llm_cache` is logged too, at cost 0, with `saved_usd` set to what it cost the first time.

**About the limit:**
- **Where it's set:** `--budget` on `run.py`, enrich or the comparison. Otherwise env `LLM_BUDGET_USD`. Otherwise `[llm] budget_usd`, which is $2.00 by default.
- **Scope:** it covers one command, so `python run.py` is one budget for every step.
- **When it's reached:** enrich treats `BudgetExceeded` like any other "LLM stopped" event. The remaining records are read by the text rules, and the run still finishes with complete output files. The enrich summary prints `LLM stopped: spending limit reached ...`.
- **Missing prices:** a paid model with no price in `[llm.prices]` is refused while a limit is set, because a limit that can't count isn't a limit. Local servers (LM Studio, ollama) cost 0.

Prices are list prices in USD per 1M tokens, in `[llm.prices]`. On a free tier you pay nothing, but the numbers still make runs comparable. Check them before relying on them.

## Baseline vs improved

Both versions use the same model (gemini-2.5-flash), the same prompt, the same redaction of emails and phones, and the same checks afterwards. They run on the same 60 hand-labelled gold records (A 16, B 18, C 26; 16 held out).

| | baseline | improved | improved, rerun |
|---|---|---|---|
| what it does | every record, whole record, all fields, 1 record per call, no cache | rules first, only missing fields, 5 records per call, answers cached | same, answers from the cache |
| **quality: F1 all / holdout** | 0.936 / 0.917 | **0.986 / 0.996** | 0.986 / 0.996 |
| unsupported values (dropped by grounding) | 40 (8.7%) | **6 (1.1%)** | 6 (1.1%) |
| records sent to the LLM | 60 of 60 | 48 of 60 | 48 of 60 |
| LLM calls (+ answered from cache) | 60 | **11** | 0 (+11) |
| tokens in / out | 21,842 / 12,327 | 6,340 / 6,754 | 0 / 0 |
| tokens per record | 570 | **218** | 0 |
| cost, 60 gold records | $0.0374 | $0.0188 | $0.0000 |
| **cost per record, real provider mix** | $0.000622 | **$0.000163** (−74%) | $0 |
| run time (of which free-tier rate-limit wait) | 407 s (75 s) | 119 s (9 s) | 0.02 s |
| throughput, records/s (without the rate limit) | 0.15 (0.18) | 0.50 (0.55) | ~2,400 |

Measured 2026-12-07. The ledger agrees with the table: 71 real calls and 11 cache hits, $0.0562 spent, $0.0188 saved.

### The techniques

1. **Shorter context: rules first, only what's missing.** Provider A and B columns already hold most fields, so the rules take them as they are (method `source`). Only records with fields still missing go to the LLM, and only those fields are asked for. Provider A: 4 of 16 records went to the LLM, at $0.00007 per record against $0.00061 in the baseline.
2. **Batching.** Five records share one call, so the instructions (about 250 tokens) are paid once per five records: 11 calls instead of 60.
3. **Caching.** An answer is stored under (model, prompt version, exact prompt). A rerun, or a record that didn't change, costs nothing. A model or prompt change misses the cache on purpose.

### Why it is cheaper on the gold set (−50%) than on real data (−74%)

The gold set over-represents provider C, the free-text provider, which needs the LLM for nearly every field: 26 of 60 records, against 3% of a real delivery. Cost per record differs a lot by provider:

| per record | provider A | provider B | provider C |
|---|---|---|---|
| baseline | $0.000614 | $0.000631 | $0.000622 |
| improved | $0.000071 | $0.000252 | $0.000505 |

"Real provider mix" weights these by dataset_08_large_standard (about 10k records: 53% A, 44% B, 3% C), the dataset closest to the assignment's shape.

### Quality improved too

This was not a trade-off.
- **Fewer unsupported values:** the provider's own columns are better evidence than the model's reading of the same record. The baseline's LLM sometimes reworded column values, and the grounding check then dropped them.
- **Better skills:** skills F1 went from 0.82 to 0.97, because the skills column is taken whole instead of being re-extracted.

### The small model

The comparison has a `small` variant: the improved version routed to `[llm.tasks.enrichment_small]`.
- `gemini-2.5-flash-lite` is no longer offered to new API keys (404), so that variant was skipped.
- `config.toml` now names `gemini-3.5-flash-lite`. Add its price to `[llm.prices]` and run `python -m src.evaluate.cost --variants small` to measure it.

## 100 million records

From the measured improved cost: $0.000163 per record at list price, gemini-2.5-flash, real provider mix.

| | baseline | improved |
|---|---|---|
| first full enrichment | ~$62,000 | **~$16,300** |
| refresh, 1% of records changed | ~$620 | ~$163 |
| refresh, 5% changed | ~$3,100 | ~$816 |
| refresh, 10% changed | ~$6,200 | ~$1,630 |

A refresh only pays for changed records. The record's text is the cache key, so unchanged records are answered from the cache at no cost.

**Further levers at that scale** (not measured here):
- **Batch APIs:** OpenAI's and Gemini's batch jobs are listed at about half the price, in exchange for hours of latency. That's fine for a nightly refresh.
- **Routing:** send easy records to a smaller model, and escalate only failures to the larger one.
- **De-duplication:** the same text often arrives from several deliveries or providers; ask once, not once per record.

**Throughput:** one sequential worker managed about 0.55 records/s without the free-tier wait. At 100M records the cost stays the same, but run time needs parallel workers within the provider's rate limits. The engineering note has the full design.

## Code and tests

- `src/cost.py`: prices, limit, ledger and the `python -m src.cost` report
- `src/enrich/baseline.py`: the baseline extractor. It also runs in the pipeline: `--engine src.enrich.baseline:extract`
- `src/evaluate/cost.py`: the comparison
- `tests/test_cost.py`: pricing, the limit stopping before the call that could go over, a paid model with no price refused, enrich finishing with the text rules once the limit is reached, and the comparison end to end with a fake model
