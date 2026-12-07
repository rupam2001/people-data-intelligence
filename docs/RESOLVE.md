# Resolve step: which records are the same person?

Resolve works on all providers of a dataset together and gives every record a `person_id`.

```
P-bbef8d3254: 2 record(s)
  provider_b  B-1001   Nikhil Bose   nikhil_bose@example.com   +919935966488  Vayu Mobility  Hyderabad
  provider_b  B-1029   Nikhil Bose   nikhil.bose@example.com   +919935966488  Vayu Mobility  Hyderabad
  pairs:
    B-1001 ~ B-1029   1.00 match   same name, phone, company, city, title; different email
```

## 1. Run it

```bash
python -m src.pipeline.resolve <dataset>
python -m src.pipeline.resolve <dataset> --show B-1001     # a record's person, and why
python -m src.pipeline.resolve <dataset> --review          # pairs it was unsure about
python -m src.matching.model train <dataset> [<dataset> ...]   # (re)train the matcher on datasets with a truth.csv
```

| Option | What it does |
|---|---|
| `--method rules` | use the rules baseline instead of the matcher |
| `--redo` | resolve again even if nothing changed |
| `--show ID` | a record id or person id: all its records and the scored pairs |
| `--review` | pairs with an unsure score and merges that were refused |

The output line says how many records became how many people, the number of candidate pairs, how many pairs are unsure and how many merges were refused.

## 2. How it works

1. **Blocking** (`src/matching/blocking.py`): only records that share a key are compared, never every record with every other. The keys are:
   - email or phone
   - `name_key` (normalized first + last name, nicknames mapped)
   - first initial + last name (catches "K. Venkataraman" and first-name typos)
   - first name + company (catches last-name typos)

   A key shared by too many records (more than 50) says nothing about identity and is skipped.
2. **Scoring:**
   - **Same email or phone** is a match (score 1.0). Shared contact details are the strongest evidence there is. Turn this off with `[resolve] exact_contact_match = false` if your providers reuse contacts (shared office numbers, recruiter emails).
   - **Otherwise, the learned matcher** scores the pair: a logistic regression on pair features (`src/matching/features.py`).
     - **The features:** name similarity (Jaro-Winkler, token set), same last name, compatible first name (same, initial or nickname), email, how similar the email usernames are, phone, company, city, title, skills overlap and same provider.
     - **Missing values:** agreement features are +1 (same), -1 (different) or 0 (missing), so "no phone" is never read as "different phone".
   - **The baseline** (`--method rules`): same email OR same phone OR same name + city + company. It is kept so the matcher always has a reference to beat (the regression gate checks this).
3. **People** (`src/matching/cluster.py`): pairs at or above the threshold (`[resolve] threshold`, 0.5 by default) are joined with union-find (a standard way to group linked items), strongest first.
   - **Different phones block a merge:** a merge that would put **two different phone numbers** into one person is refused. This stops chains where A~B and B~C pull together two people who are clearly different.
   - **Different emails don't block:** people often have more than one email address.
4. **Reviewer decisions** ([REVIEW.md](REVIEW.md)) are applied on every run:
   - **"same"** joins two records first, even if their phones differ
   - **"different"** means no merge may ever put them in one person, directly or through other records

**Person ids:** `person_id` = `P-` + a hash of the cluster's first record (dataset + provider + record id). It stays the same on a rerun as long as the cluster doesn't change, and never repeats across datasets.

**Review queue:** pairs scored in the review band (`review_band`, 0.3–0.7 by default) and refused merges are raised to the review queue (`[review] matches`).

## 3. The matcher

- **Training:** `python -m src.matching.model train <datasets>` trains on the candidate pairs of datasets that come with a `truth.csv`. It saves `models/matcher.json` in staging (`[resolve] model_key`): plain JSON with features, weights, threshold and review band, no pickle. If there's no trained model in staging, the bundled `models/matcher.json` is used.
- **Inspecting it:** `python -m src.matching.model show` prints the weights.
- **Split by person:** each true person goes to train (2/3) or holdout (1/3) by a hash, so one person is never on both sides. Scores on a dataset the matcher trained on count only its holdout people.

How well it does: `python run_eval.py` (matcher vs the rules baseline), see [EVALUATION.md](EVALUATION.md).

## 4. Output

Datastore `resolve`, provider `all`:

| Part | Rows |
|---|---|
| `current` | one per record: `provider, record_id, person_id, raw_file_id, row_no, method` |
| `pairs` | every scored pair: `score`, `decision` (match / review / refused / no_match / reviewer: same / reviewer: different), `model_decision` (what the matcher alone said), `reason`, `person_a`, `person_b` |

`raw_files.resolved_at` marks the dataset done. The dataset is resolved again when any provider was normalized again, or when a reviewer's match decision is waiting.
