# Profiles step - User Guide

Resolve says which records are the same person. Profiles turns each person's records into **one finished
profile**: one value per field, plus every value it saw, with where it came from. Profiles writes to **staging**
(`stage/profiles/<dataset>/all/{persons,facts}.parquet`); the **publish** step then copies them into the
**destination** (Postgres schema `serving`), which search and the MCP server read - see [STORAGE.md](STORAGE.md).

```
P-bbef8d3254  (2 records from provider_b)
  name              Nikhil Bose
  email             nikhil.bose@example.com
  phone             +919935966488
  location          Hyderabad
  company           Vayu Mobility
  title             Lead Test Engineer
  seniority         lead
  skills            ['API Testing', 'Java', 'Postman', 'Selenium']
  facts (* = shown in the profile):
   * email     nikhil.bose@example.com   provider_b  B-1029   source  'nikhil.bose@example.com'
     email     nikhil_bose@example.com   provider_b  B-1001   source  'nikhil_bose@example.com'
   * name      Nikhil Bose               provider_b  B-1001   source  'Nik Bose'
   * skills    Selenium                  provider_b  B-1001   llm     'Postman, Java, Selenium and API Testing'
   ...
```

---

## 1. Run it

```bash
python -m src.pipeline.profiles <dataset>
python -m src.pipeline.profiles <dataset> --show B-1001        # a record id or a person id (staging)
python -m src.pipeline.profiles --list
python -m src.pipeline.publish <dataset>                      # staging -> destination
python -m src.pipeline.publish <dataset> --show B-1001         # as the destination serves it
python eval/eval_profiles.py <dataset>                        # destination vs the generator's people
```

```
profiles <dataset>: 275 people, 6389 facts   (193 with 2+ records, 125 where records disagree)
```

`--redo` builds again. Whole pipeline: `python run.py --input <folder>`.

---

## 2. How a value is picked

| Field | Rule | Why |
|---|---|---|
| name | a full formal name beats an initial ("R. Reddy") or nickname ("Deepu"), then most records, then the newest | the name doesn't change; the best-written version wins |
| location | most records, then the newest | one record with a different city is usually noise |
| company, title | the **newest** record | people change jobs: older records (and base rows replaced by an update) show the old job |
| seniority | the one that goes with the picked title | so title and seniority never disagree |
| years_experience | the newest record that has it | it grows over time |
| email, phone | **all kept** in `person_facts`; primary = most records, then newest | people often have more than one address or number |
| skills | all of them, most mentioned first | records show a sample of a person's skills |
| summary | the free text of the newest record that has one | used by search / embed |

"Newest" = the record's `updated_at` (after merge, so an update file already replaced its base row).
`conflicts` lists the fields where a person's records disagree (name, location, company, title).

---

## 3. Output

Staging `profiles`, provider `all`, two parts - and after `publish`, the same rows in the destination tables:

**`persons`** (`serving.persons`): one row per person:
`person_id, dataset, name, email, phone, location, company, title, seniority, years_experience, skills[],
summary, providers[], record_count, conflicts[], last_updated` (+ `published_at`). Indexed on dataset, location,
seniority and skills (GIN).

**`facts`** (`serving.person_facts`): one row per person + field + value + source record:
`field, value (normalized), raw_value (as enrich found it), is_primary, source_provider, source_record_id,
source_text, method (source / rules / llm / human_review / human_correction), confidence, model, prompt_version, record_updated_at`.

`person_id` comes from resolve and is unique over **all** datasets (the hash includes the dataset, because
record ids like `A000001` repeat in every dataset).

`raw_files.profiled_at` marks a dataset built (again after resolve ran again); `raw_files.published_at` marks it
published (again after profiles ran again). Publish replaces a dataset's people in one transaction, so readers
never see half a dataset or duplicates.

---

## 4. Measuring it

`python eval/eval_profiles.py <dataset>` compares each true person (from a dataset's `truth.csv`) with the profile holding most of their records, field by field. It also counts people split over several profiles and profiles holding several people. Most of those come from resolve, not from how values are picked.
