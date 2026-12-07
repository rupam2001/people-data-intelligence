# Evaluation

Evaluation has two parts. You can run either one on its own at any time.

| | what it scores | when | fails? |
|---|---|---|---|
| **regression gate** `python run_eval.py` | the *code*, on fixed gold sets kept in the repo (`eval/gold/`) | before a commit, in CI, from the DAG viewer, in the Airflow DAG `pdi_evaluate` | exit 1 if any score drops more than 0.02 below `eval/baseline.json`, if the matcher doesn't beat the rules baseline, or if too many extracted values are unsupported (see below) |
| **run evaluation** `python -m src.evaluate <dataset>` | one *pipeline run*: what was published for a dataset, scored against that dataset's answer keys | automatically as the `evaluate` branch after publish (next to export); again on demand | never fails: it's a report, saved to `metadata.eval_runs` |

The pipeline itself never reads `synthetic_data/*/_labels` or `truth.csv`. Only evaluation reads them.

## The pipeline graph

```
... -> profiles -> embed -> publish -> export          (matches.csv + enriched.jsonl)
                               \-----> evaluate        (branch: scores -> eval_runs; skipped without an answer key)
```

`evaluate` starts after `publish`, in parallel with `export`. Neither waits for the other, and a failed evaluation never touches the output files.

- `python run.py --input <folder>` runs the branch at the end. `--no-eval` turns it off.
- In Airflow (`pdi_pipeline`), `publish >> evaluate` is set beside `publish >> export`.
- An unseen dataset with no `truth.csv` or `_labels/` is reported as `skipped: no answer key`. That's normal, not an error.

## Triggering it yourself

| where | how |
|---|---|
| terminal | `python -m src.evaluate dataset_07_mixed_content` (add `--local` for pgserver, `--json` for machine output, `--no-save` to only look) |
| terminal | `python -m src.evaluate dataset_07_mixed_content --history` lists earlier scores; `--list` shows the latest score of every dataset |
| terminal | `python run_eval.py` runs the gate; `--save` also writes the result to eval_runs |
| DAG viewer | click the **evaluate** node, then **Score this run now** or **Run the regression gate** |
| Airflow | trigger the `pdi_evaluate` DAG (params `dataset_folder`, `gate`). It runs no pipeline step |

In the DAG viewer, the evaluate node is **green** when it was scored after the last publish, **amber** when the data was published again since the last scoring, and **grey** when it was never scored. Its outputs are `latest scores` (one row per metric) and `eval_runs` (the history).

## What is scored

**Column mapping.** Each source column's target field, compared with `_labels/expected_schema_mapping.json`.
- The gate scores the no-LLM mapper on every dataset: 213/213 right.
- A run scores the committed `metadata.column_mappings`.

**Extraction.** Precision, recall and F1 for name, city, company, title, seniority, years_experience and skills.
- Values are compared after the pipeline's own normalizing, so "Bangalore" = "Bengaluru", "Sr." = "Senior", and "Banerjee, Varun" = "Varun Banerjee".
- A wrong value counts as both a false positive and a false negative.
- Skills are counted one skill at a time.

Extraction is checked against two sources:
- **Gold records** (`eval/gold/extraction.jsonl`): 60 records from providers A, B and C (26 from C), including prompt-injection ones. `expected` is what the *record says*, which is the fair target for an extractor. They are split into 44 dev and 16 holdout by a hash of the id: tune on dev, and treat holdout as the honest number.
- **Answer key** (`_labels/manifest.jsonl`, run evaluation only): facts about the *person*, which a record may not state. This is a rough guide over every record.

**Unsupported values (the hallucination signal).** F1 only sees the values that survived the grounding check. The gate also counts the values the extractor *produced* that the check dropped:
- the quote isn't in the record
- the value isn't in its quote
- the value is a redaction token
- the value is outside its allowed set (seniority, years 0–60)

These are reported per split, per method (source / rules / llm) and per reason, with the dropped dev values under `--show-wrong`.
- **Fails** if the rate over all gold records is above `[evaluate] max_unsupported_rate` (5%, or `--max-unsupported`), or more than `[evaluate] unsupported_tolerance` (1 point) above the baseline's rate.
- **Lower is better**, so it is a separate check, not part of the "dropped by more than 0.02" comparison.

**Entity resolution.** Pairwise precision, recall and F1 against `truth.csv`.
- The rules baseline is scored on the same records, so each number has a reference.
- The matcher was trained on datasets 02, 05 and 06. On those datasets only its holdout third of people is scored.
- The gate uses frozen matcher inputs (`eval/gold/matching/*.jsonl.gz`), so a change in resolve code is measured on identical records every time.

## Current numbers (gate)

```
column mapping            213/213 right
extraction (rules)        dev F1 0.94   holdout F1 0.99   unsupported 0/492 = 0.0%
extraction (LLM)          unsupported 6/520 = 1.2%  (LLM values only: 6/226 = 2.7%)
entity resolution F1      model / rules baseline
  dataset_01_standard           0.98 / 0.94
  dataset_05 (holdout people)   0.98 / 0.93
  dataset_07_mixed_content      0.95 / 0.91
```

Here is a run evaluation of `dataset_07_mixed_content` (LLM run):

```
column mapping 22/22
extraction gold F1 0.87   vs answer key F1 0.96
matching F1 0.93          rules baseline 0.88
```

The 6 values dropped with the LLM (gemini-2.5-flash, `python run_eval.py --llm --show-wrong`):
- **3 years of experience worked out from a date range** ("2019 - present" → 5). The arithmetic is right, but "5" isn't written in the record, so the check drops it. This is a strict check, not a hallucination.
- **2 skills not in the quoted text** (Microservices, Hibernate) and **1 company with a suffix added** ("Mapleleaf Infotech" → "Mapleleaf Infotech Pvt Ltd"). These are real made-up details, and the check caught them before they reached the output.

The text rules can't produce unsupported values, because they only take words that are in the record, so their rate is the 0% floor.

## Changing things

- **After an improvement:** run `python run_eval.py --show-wrong`, then `python run_eval.py --update-baseline` and commit `eval/baseline.json`.
- **Extraction with the LLM:** `python run_eval.py --llm` needs a key. It reuses cached answers when the metadata db is reachable.
- **Gold records:** `python -m src.evaluate.gold checklist` lists what still needs a human check. Fix `expected`, then set `"checked": true`. The gate reports how many are checked. `python -m src.evaluate.gold extraction` refuses to overwrite checked records.
- **Freezing a matching set:** `python -m src.evaluate.gold matching <dataset>` saves the dataset's normalize output from staging.

## Code

- `src/evaluate/scoring.py`: pure scoring functions
- `src/evaluate/gate.py`: the gate
- `src/evaluate/report.py`: run evaluation and eval_runs
- `src/evaluate/gold.py`: gold sets
- Tests: `tests/test_evaluate.py`, plus the branch checks in `tests/test_airflow_dag.py`
