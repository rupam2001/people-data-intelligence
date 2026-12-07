# Schema Crawler - User Manual

The crawler reads the provider files in a folder, works out what each column means, and maps every
column to the canonical schema (e.g. `person_name` → `candidate_name`). It asks the configured LLM ([LLM.md](LLM.md)), or, without one, a rule-based mapper that reads the values. Results are saved in Postgres.

---

## 1. Before you start

Run these once per session, from the project folder:

```bash
cd people-data-intelligence
docker compose up -d db                          # start postgres (port 5433), or use --local
source .venv/bin/activate                        # use the project's python
python -m src.llm show                           # which LLM the crawler will use, or the rule-based fallback
```

---

## 2. Crawl a folder

```bash
python src/crawler/crawler.py crawl <folder>
```

The dataset name is the folder name. Use `--dataset <name>` to pick another.

| Option | What it does | Default |
|---|---|---|
| `--depth 0.3` | share of rows to sample (0–1). Higher = more rows, more LLM calls | 0.1 |
| `--batch-size 25` | rows sent to the LLM per call | 20 |
| `--fresh` | crawl again even if already mapped (result is **staged**, see §4) | off |
| `--profile-only` | just list files and columns, no LLM, nothing saved | off |
| `--model <name>` | use another model of the configured provider | from config |

What happens to each provider file:

| Situation | Result |
|---|---|
| never crawled before | crawled and **saved** |
| already saved, same columns | **skipped** (no LLM calls) |
| `--fresh` used, or the file's columns changed | crawled and **staged** - not live until you commit |

---

## 3. View mappings

```bash
python src/crawler/crawler.py show                                        # all datasets
python src/crawler/crawler.py show <dataset>           # one dataset
python src/crawler/crawler.py show <dataset> --provider provider_a
python src/crawler/crawler.py show <dataset> --review  # only columns that need review
python src/crawler/crawler.py runs                                        # crawl history

# look at real values of one column (read from the source files)
python src/crawler/crawler.py sample <dataset> provider_b company_name        # 20 random values
python src/crawler/crawler.py sample <dataset> provider_b company_name -n 50  # more
```

Status of a mapping:

| Status | Meaning |
|---|---|
| `accepted` | crawler is confident |
| `needs_review` | low confidence, values don't fit, or conflict - check it |
| `approved` | confirmed or fixed by a person |
| `rejected` | marked wrong by a person (ignored in relations) |

---

## 4. Re-crawl and commit (staging)

A `--fresh` crawl never changes the live mapping by itself:

```bash
python src/crawler/crawler.py crawl <folder> --fresh   # 1. crawl -> staged
python src/crawler/crawler.py show <dataset> --staged                  # 2. compare with live
python src/crawler/crawler.py commit <dataset>                         # 3a. make it live
python src/crawler/crawler.py discard <dataset>                        # 3b. or throw it away
```

In `show --staged`, the last column tells you: `NEW`, `same (...)`, or `CHANGED, was ... (...)`.

---

## 5. Fix a mapping by hand

```bash
# set the right field (status becomes approved)
python src/crawler/crawler.py set <dataset> provider_b company_name --target company

# column is irrelevant
python src/crawler/crawler.py set <dataset> provider_b company_name --target null

# only change the status
python src/crawler/crawler.py set <dataset> provider_b company_name --status approved
python src/crawler/crawler.py set <dataset> provider_b company_name --status rejected

# add a note
python src/crawler/crawler.py set <dataset> provider_b company_name --note "checked by hand"

# edit the staged run instead of the live one
python src/crawler/crawler.py set <dataset> provider_b company_name --target company --staged

# approve many at once (skips columns you rejected, unless you name them with --column)
python src/crawler/crawler.py approve <dataset>                         # everything
python src/crawler/crawler.py approve <dataset> --provider provider_a   # one provider
python src/crawler/crawler.py approve <dataset> --column provider_a/mobile --column provider_b/role

# add a mapping the crawler didn't make / delete one
python src/crawler/crawler.py add <dataset> provider_b source_system --target null --note "export metadata"
python src/crawler/crawler.py remove <dataset> provider_b source_system
```

`approve`, `add` and `remove` also take `--staged`. Rows you add by hand are kept when a later re-crawl is committed.
To ignore a real column, set its target to `null` rather than removing it (a re-crawl would bring it back).

Your manual fixes are kept when a later re-crawl agrees with them.

Valid targets: `record_id, candidate_name, email, phone, location, company, title, skills,
years_experience, headline, profile_text, updated_at, deleted`, or `null`.

---

## 6. Export to a file

```bash
python src/crawler/crawler.py export <dataset>
# -> out/crawler/<dataset>/schema_mapping.json
```

---

## 7. Web UI (optional)

```bash
python src/crawler/crawler.py ui                     # opens http://127.0.0.1:8765
python src/crawler/crawler.py ui --port 9000 --no-browser
```

Stop it with `ctrl+c`. Everything in this manual can be done from the UI:

| In the UI | Runs |
|---|---|
| **+ New crawl** (folder, depth, batch size, --fresh, --profile-only) | `crawl ...` |
| Dataset list on the left, Mappings / Relations / Runs tabs | `show --json`, `runs --json` |
| Change a **Target field** dropdown, or click ✓ / ✗ | `set ... --target / --status` |
| **sample** button on a row (show 10–100, shuffle) | `sample <dataset> <provider> <column> -n 20` |
| Tick rows → **Approve selected**, or **Approve all** | `approve ... [--column p/c] [--provider p]` |
| **Edit table** tab: change cells, **remove**, **+ Add mapping**, then **Save changes** | `set` / `remove` / `add` for each change |
| **Staged** toggle, then **Commit** / **Discard** | `show --staged`, `commit`, `discard` |
| **Re-crawl (--fresh)**, **Export JSON** | `crawl --fresh`, `export` |

The console at the bottom shows the exact command each button ran and its output.
Top right shows if Postgres and the LLM are reachable. The page only listens on your own machine (127.0.0.1).
Tip: `http://127.0.0.1:8765/#<dataset>` opens a dataset directly (`#<dataset>/staged` for its staged run).

---

## 8. Settings (`config.toml`)

| Section | What to change |
|---|---|
| `[llm]`, `[llm.providers.*]` | which provider (Gemini, OpenAI, a local model) and how to reach it - see [LLM.md](LLM.md) |
| `[llm.tasks.schema_mapping]` | `max_tokens`, and the model per provider (`[llm.tasks.schema_mapping.gemini]` ...) for the crawler |
| `[crawler]` | default depth, batch size, max LLM calls per file, review threshold (`min_confidence`) |
| `[metadata]` | database connection (mappings go to the metadata Postgres, see STORAGE.md) |
| `[canonical_schema]` | the target fields |

---

## 9. Common problems

| Message | Fix |
|---|---|
| `can't reach the LLM at ...` | check the provider with `python -m src.llm ping schema_mapping`; for a local model, start its server and load the model |
| `LLM server error 400 / 404` | model not loaded or wrong name - check `python -m src.llm models schema_mapping` and `config.toml` |
| `the model used all max_tokens ...` | set `reasoning_effort = "none"` or raise `max_tokens` in `config.toml` |
| `could not parse LLM reply` | raise `max_tokens`, or use a smaller `--batch-size` |
| `can't connect to postgres` | `docker compose up -d db` |
| `ModuleNotFoundError: psycopg` | run `source .venv/bin/activate` first |
| UI: `Address already in use` | another UI is running - stop it (ctrl+c in its terminal) or use `ui --port 9000` |
| UI button says `command not allowed` | the UI server is running old code - restart it |
| `source file(s) not found anymore` (sample) | the files were moved/deleted since the crawl - crawl the new location |
| `nothing staged for ...` | there's no `--fresh` run waiting - nothing to commit |

Start over: `python run.py --delete <dataset>` removes a dataset's mappings together with everything else it has stored.
