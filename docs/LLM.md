# LLM providers, and running without one

Every LLM call in the project goes through `chat()` in `src/llm.py`: the crawler's column mapping and enrich's field extraction. Embeddings have their own provider setting ([EMBED.md](EMBED.md)). Which provider and model are used is set in `config.toml`, with no code changes to switch. Spending is limited and logged in the same place ([COST.md](COST.md)).

| Provider name | Type | What |
|---|---|---|
| `gemini` (default) | `gemini` | the Google Gemini API |
| `openai` | `openai` | the OpenAI API |
| `lmstudio` | `openai_compatible` | a local model in LM Studio (also works for ollama, vLLM) |
| `custom` | `openai_compatible` | **any OpenAI-compatible API, set only from the environment** (below) |

## Use your own key: any OpenAI-compatible API, no config edits

Set three environment variables (in your shell or `.env`):

```bash
export LLM_BASE_URL=https://api.openai.com/v1      # any OpenAI-compatible endpoint: OpenAI, Groq, OpenRouter, vLLM, ollama ...
export LLM_API_KEY=sk-...                          # optional for local servers
export LLM_MODEL=gpt-4.1-mini
python run.py --input <folder>
```

- **What it changes:** setting `LLM_BASE_URL` makes column mapping and enrichment use the `custom` provider. `LLM_PROVIDER`, if set, still wins. Embeddings keep their own setting ([EMBED.md](EMBED.md)).
- **Spending limit:** a model listed in `[llm.prices]` is priced automatically. For any other model, set `LLM_PRICE_IN` / `LLM_PRICE_OUT` (USD per 1M tokens) so the limit can count it. Otherwise the run says that its spending isn't counted.
- **Check it first:** `python -m src.llm show` lists the model each task will use, and `python -m src.llm ping enrichment` makes one tiny call.
- **What's sent:** requests go to `{LLM_BASE_URL}/chat/completions` with the key as a bearer token. The prompt asks for JSON, so the API needs no JSON mode.

## 1. Switch provider

- **Every task:** `[llm] provider = "openai"`.
- **One task only:**
  ```toml
  [llm.tasks.enrichment]
  provider = "openai"
  ```
- **One run:** `LLM_PROVIDER=openai python -m src.pipeline.enrich ...`

## 2. API keys

Keys are never written in `config.toml`. Each provider names the env var it reads (`api_key_env`):

```bash
# in .env (copy .env.example) or your shell
GEMINI_API_KEY=...
OPENAI_API_KEY=sk-...
```

- **Where the key goes:** only in a request header, never in URLs, logs, `llm_cache` or the command output.
- **No key for the configured provider:** another provider with a key is used. If no provider has a key, see §6.

## 3. Models

Each task lists a model per provider, so switching provider is one word:

```toml
[llm.tasks.enrichment]
temperature = 0.0
max_tokens = 4000

[llm.tasks.enrichment.gemini]
model = "gemini-2.5-flash"
reasoning_effort = "none"       # -> gemini thinkingBudget 0

[llm.tasks.enrichment.openai]
model = "gpt-4.1-mini"

[llm.tasks.enrichment.lmstudio]
model = "google/gemma-4-12b-qat"
reasoning_effort = "none"       # answer directly, no "thinking"
```

Model names change over time. Check what your key can use with `python -m src.llm models <task>`. A paid model also needs a price in `[llm.prices]` while a spending limit is set ([COST.md](COST.md)).

## 4. Check the setup

```bash
python -m src.llm show                  # which provider + model every task uses
python -m src.llm models enrichment     # the provider's models, and whether yours is one of them
python -m src.llm ping enrichment       # one tiny real call
```

`python run.py` prints the same at the start: for each task, the model it uses, or the fallback and why.

## 5. Differences handled for you

| | LM Studio / ollama | OpenAI | Gemini |
|---|---|---|---|
| endpoint | `/chat/completions` | `/chat/completions` | `/models/<model>:generateContent` |
| token limit | `max_tokens` | `max_completion_tokens` | `maxOutputTokens` |
| JSON output (`json_mode`) | off (the prompt asks for JSON) | `response_format: json_object` | `responseMimeType: application/json` |
| system prompt | a message | a message | `systemInstruction` |
| `reasoning_effort = "none"` | sent as is | sent as is (only set it for reasoning models) | `thinkingBudget: 0` |
| rate limit (429) | waits as long as the API says (max 2 min), up to 5 tries; a **daily** limit stops the LLM for the run | same | same |
| server error (5xx) | retried up to 4 times | same | same |
| `requests_per_minute` (optional, per provider) | spaces requests out | same | same (e.g. 15 on a free tier) |
| from env only | `custom`: `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL` | | |

## 6. Running without an LLM

`python run.py --input <folder> --crawler-approval-bypass` works with **no API key at all**. The two LLM tasks have a rule-based fallback:

| When | What happens |
|---|---|
| no key, `--no-llm`, `PDI_NO_LLM=1` or `[llm] provider = "none"` | the rules below |
| the LLM stops mid-run (quota used up, key refused, spending limit, server gone) | enrich finishes the remaining records with the text rules; the run doesn't stop |
| the embedding model can't load (offline first run) | published without vectors; search uses keywords only; the output files are not affected |

### Column mapping without an LLM (`src/crawler/heuristic.py`)

It decides from the **values** and uses the column name only to break ties, because column names can mislead.
- **What the values look like:**
  - email, phone, date, true/false, id and years shapes
  - long text → `profile_text`, a second text column → `headline`
  - lists → `skills`
  - known cities → `location`
  - role words → `title`
  - 2–4-word person names → `candidate_name`
  - capitalised names with Ltd / Labs / Technologies … → `company`
- **Anything else maps to nothing:** index columns, salary, referral codes, empty columns.
- **Columns that never appear in the same row** may share a target.
- **Same checks as the LLM:** its answers go through the crawler's checks, and uncertain ones are marked `needs_review`.

### Free text without an LLM (`src/enrich/text_rules.py`)

- **What it looks for:** the cues people write next to a value:
  - "Living in", "based in", "City:"
  - "Currently X @ Y", "Joined Y ... work as X", "Designation:"
  - "Skills:", "Strong in", "stack:"
  - resume lines like "Title, Company (2021 - present)" and `Name | Title | skills | City`
- **What it skips:** past jobs ("Started my career at", "ex-", "(2019 - 2023)") and other cities ("Open to relocating to", "Originally from").
- **Evidence:** every value keeps the sentence it came from and passes the same grounding check as an LLM value. In the output it appears as `method: rules`, `prompt_version: text_rules_v1`, confidence 0.6 (which sends it to the review queue).
- **How it fails:** the rules are a floor, not the goal. On text written in an unfamiliar style they lose **recall** first (fields come back `missing`), not precision, because a value is only taken when its cue is there. The LLM catches phrasings no pattern covers. Compare the two with `python run_eval.py` and `python run_eval.py --llm`.

## 7. Add another provider

For one run, the `custom` provider above needs no config at all. To keep another OpenAI-compatible server (Groq, Together, OpenRouter, a vLLM box ...) as a named provider, add it to the config:

```toml
[llm.providers.groq]
type = "openai_compatible"
base_url = "https://api.groq.com/openai/v1"
api_key_env = "GROQ_API_KEY"

[llm.tasks.enrichment.groq]
model = "..."
```

A provider with its own API format needs a `_chat_<type>()` function in `src/llm.py` (about 30 lines, see `_chat_gemini`). The request and response formats of all three types are tested against a fake server (`tests/test_llm.py`).

## 8. Good to know

- **The cache** key includes the model, so answers from one provider are never reused for another.
- **Data leaves your machine** with `openai` / `gemini`. Emails and phone numbers are replaced with tokens before sending, but names, companies and resume text are sent. Use a local provider when that's not acceptable.
