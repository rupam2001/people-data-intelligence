# Normalize step - User Guide

Normalize gives every value **one written form**, so the same thing looks the same in every record. That's what
lets the next step (resolve) see that "Nik Bose, PayLattice, Bombay" and "Nikhil Bose, Lattice Payments, Mumbai"
might be the same person. Rules + lookup tables, no LLM, takes seconds.

| Field | Before | After |
|---|---|---|
| name | `Nik Bose`, `Mr. Ravi Kapoor`, `Kapoor, Ravi`, `TARUN KRISHNAMURTHY`, `Sameer A. Menon` | `Nikhil Bose`, `Ravi Kapoor`, `Ravi Kapoor`, `Tarun Krishnamurthy`, `Sameer Menon` |
| city | `Bombay`, `Bangalore, Karnataka`, `Remote (India)`, `Hyd` | `Mumbai`, `Bengaluru`, `Remote`, `Hyderabad` |
| company | `PayLattice`, `NIMBUS ANALYTICS`, `Orbitron Labs Pvt Ltd`, `ADS` | `Lattice Payments`, `Nimbus Analytics`, `Orbitron Labs`, `Arcadia Data Systems` |
| title | `Sr. Test Engineer`, `Data Scientist I`, `Backend Developer III`, `SDE-3 (Java)`, `APM` | `Senior Test Engineer`, `Junior Data Scientist`, `Senior Backend Developer`, `Senior Software Engineer`, `Associate Product Manager` |
| phone | `+91 86274 41578`, `08627-441578`, `(+91) 738 394 5181` | `+918627441578`, `+918627441578`, `+917383945181` |
| email | `A.B@Example.com` | `a.b@example.com` |
| skills | `python`, `k8s` | `Python` (the spelling most records use), `Kubernetes` |

It also adds `name_key` (lowercase ascii "first last", e.g. `nikhil bose`) for matching.

---

## 1. Run it

```bash
python -m src.pipeline.normalize <dataset>
python -m src.pipeline.normalize <dataset> --show B-1001   # one record + what changed
python -m src.pipeline.normalize --list
```

```
normalize <dataset>: 3 provider(s) normalized, 0 up to date, 0 failed
   + provider_a   321 records   rewritten: candidate_name 56, company 108, location 79, phone 287, title 169
```

| Option | What it does |
|---|---|
| `--redo` | normalize again (e.g. after changing a lookup table) |
| `--provider provider_b` | only this provider |
| `--show B-1001` | one record after normalizing, and its change log |
| `--list` | records per provider, up to date or not |

Whole pipeline: `python run.py --input <folder>`.

---

## 2. Input and output

Reads enrich's values and merge's record list. Only values with status `ok` are used. If a field has two, a reviewer's edit wins, then the provider's own value, then rules, then the LLM. Writes datastore `normalize`, **one wide row per record**:

`candidate_name, name_key, email, phone, location, company, title, seniority, skills, years_experience,
updated_at, profile_text` + provenance (`provider, record_id, raw_file_id, row_no`) + `changes`.

`changes` is the log of what was rewritten, e.g. `["candidate_name: nickname", "phone: E.164",
"location: alias Bombay -> Mumbai"]`.

`raw_files.normalized_at` marks a provider done; it's normalized again when enrich ran after that.

---

## 3. The rules

| Field | Rules |
|---|---|
| name | spaces; honorifics (Mr., Dr., Smt ...); "Last, First" swapped; ALL CAPS / all lowercase fixed (mixed case like McDonald left alone); single middle initials dropped; a nickname is expanded **only if it has one meaning** in `nicknames.csv` |
| city | "(...)" and ", State" removed; old names and short forms from `cities.csv` |
| company | lowercase + punctuation + legal suffixes (Pvt Ltd, Private Limited, Ltd, LLP, Inc) ignored for the lookup in `company_aliases.csv`; unknown companies just lose the suffix and get fixed capitals |
| title | special titles from `titles.csv` (APM, SDE-3, Head of Product ...); otherwise the **leading** level words (Sr., Jr., Principal, Staff, Associate ...) and **trailing** numerals (I, II, III) / "(Team Lead)" become `Junior` / - / `Senior` / `Lead` + the role. Level words elsewhere are part of the role: "Sales Trainee", "Lead Generation Executive" stay |
| phone | E.164 with the `phonenumbers` library; no country code → `[normalize] default_country` (IN). Not a real number → dropped |
| skills | short forms from `skills.csv`, else the most common spelling in the dataset |

---

## 4. Lookup tables (`src/matching/lookups/`)

| File | Content | Where it comes from |
|---|---|---|
| `cities.csv` | Bombay → Mumbai, Gurgaon → Gurugram, BLR → Bengaluru ... | general knowledge |
| `nicknames.csv` | Nik → Nikhil, Tony → Anthony, Liz → Elizabeth ... | general knowledge. A name that is also a full name (Priya) is left out; a nickname with two rows (Krish → Krishnan / Krishna) isn't expanded |
| `company_aliases.csv` | PayLattice → Lattice Payments, ADS → Arcadia Data Systems ... | **reference data**: a stand-in for a company master list. The companies in the synthetic data are invented, so this list comes from the data generator; company matching looks better on that data than it would without such a list. In production, load a real company master list here |
| `titles.csv` | APM, SDE-1/2/3, Head of Product, Tech Lead ... | common title conventions |
| `skills.csv` | k8s → Kubernetes, golang → Go ... | general knowledge |

Add a row and run with `--redo` - nothing else to change. Lines starting with `#` are comments.

---

## 5. What normalize can't fix

Normalize only rewrites what a record says. It doesn't guess:

| Left as it is | Why |
|---|---|
| titles without the role ("Tech Lead", "SDE-3", "Principal Engineer") | the role ("Lead **QA** Engineer") isn't in the text |
| house conventions ("Account Manager" for what another source calls "Sales Executive") | not general knowledge; add them to `titles.csv` if your sources agree on one |
| name typos ("Rvai Agarwal") and bare initials ("K. Venkataraman") | can't be undone from one record; resolve compares email, phone and company instead |
| ambiguous nicknames ("Krish": Krishnan or Krishna?) | expanding them would be a guess |

Scores per field come from the regression gate ([EVALUATION.md](EVALUATION.md)): values are compared after normalizing.
