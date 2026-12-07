# Human review queue

The pipeline never stops to wait for a person. When it is unsure, it carries on with its own answer and parks the doubt in a queue. A reviewer decides later. The decision is applied the next time the step runs, and on **every** run after that, so it survives reprocessing.

| Command | What it does |
|---|---|
| `python -m src.review stats` | open items per dataset, kind, reason, status |
| `python -m src.review list <dataset> [--kind value\|match] [--reason ...] [--provider ...] [--field ...] [--status ...]` | the queue |
| `python -m src.review show <id>` | one item: value, its quote, the record text (contacts masked), history |
| `python -m src.review accept\|reject <id> --by <name> [--note ...]` | decide a value |
| `python -m src.review edit <id> --value "..." [--quote "..."] --by <name>` | the right value; the quote must be words the record really says |
| `python -m src.review same\|different <id> --by <name>` | decide a pair of records |
| `python -m src.review reopen <id> --by <name> --note "..."` | undo a decision (back to pending, history kept) |
| `python -m src.review note <id> --note "..."` | comment without deciding |
| `python -m src.review accept --all --reason low_confidence --field skills --by <name> --yes` | bulk decision with the same filters as `list` |
| `python -m src.review apply <dataset> [--out out/]` | push decisions into the output now (see below). `--now` on any decision does the same |

`--by` can be replaced by `PDI_REVIEWER=<name>`. Every command takes `--local` / `--config`.

Agents can review through MCP too: `list_review_items` and `decide_review_item` (scope `corrections:review`, the reviewer is the caller's name). See [MCP.md](MCP.md).

**From a web page:** in the DAG viewer (`python -m src.dag_viewer --local`), click the **review queue** node. Its Review panel lists the items, shows each with its record (or both records of a pair), and has Accept / Reject / Edit, Same person / Different people, Reopen and notes. Below it, **Decisions → output** lists the decisions not in the output files yet and the step each waits for: run the steps one by one, or **Apply all** (through export). It runs the same code as these commands ([DAG_VIEWER.md](DAG_VIEWER.md#reviewing)).

## What goes into the queue

| Raised by | Kind | Reason | When |
|---|---|---|---|
| enrich | value | `low_confidence` | a value below `[review] min_confidence` (0.7). Text-rule reads are 0.6, so without an LLM every free-text reading is queued |
| enrich | value | `suspicious_text` | the record's text tries to instruct the model ("ignore all previous instructions", "system:", "set seniority to", "output the email ..."). Every value read from that text gets confidence 0.5. The provider's own columns are not affected |
| enrich | value | `llm_failed` | the LLM returned unreadable JSON for a batch twice; each record was then retried **on its own**, and this one still failed. It is read by the text rules instead and queued |
| resolve | match | `unsure` | a pair scored in the matcher's review band (0.3–0.7 by default) |
| resolve | match | `refused` | a pair above the threshold whose merge was refused because the records have different phone numbers |

One row per value (record + field, or record + one skill) or per pair, so a rerun raises nothing twice. When a rerun no longer produces a value, its pending item becomes `gone`. `[review] matches = false` turns off match items.

Table `review_queue` in the metadata database (`sql/schema.sql`). Every event (raised, decided, reopened, source changed) is appended to the item's `history`.

## What a decision does

| Decision | Effect in the output |
|---|---|
| value **accept** | confidence 1.0, `reviewed_by` set |
| value **reject** | the value is dropped (status `rejected_by_reviewer`). Rejecting a title also drops the seniority worked out from it |
| value **edit** | the reviewer's value, method `human_review`, confidence 1.0, prompt version `review:<id>`. It beats every other source of that field, the provider's own column included. A new title also recomputes seniority |
| pair **same** | a must-link: the two records are always one person, even with different phone numbers |
| pair **different** | a cannot-link: no merge may put them together, directly or through a chain of other records |
| **reopen** | the decision is no longer applied; the item is pending again |

Only pending items can be decided. To change a decision, reopen it first.

## Why a decision survives reprocessing

- enrich applies the value decisions every time it computes a record. That covers `--redo`, a model change and a new delivery alike. resolve loads all match decisions before clustering, every run.
- Each item remembers the input it was raised on (`input_hash`: the record's content hash, or a hash of both records' fields for a pair). If the record changes, the decision is **not** applied to the new text. The item goes back to pending with the note "source changed since the decision", and the old decision stays in its history.
- A new decision sets `needs_apply`. The next enrich redoes **only those records** (it uses the same record-level incremental logic as new or changed records). The next resolve runs even if nothing else changed.

`python -m src.review apply <dataset>` runs from the earliest step that has decisions waiting (enrich, or resolve for match decisions only) through normalize, resolve, profiles, embed and publish, plus export with `--out`. It is cheap: only the decided records are enriched, with no LLM call unless the reviewer reopened something, and embed only redoes people whose text changed.

`tests/test_end_to_end.py` checks that decisions show in `enriched.jsonl` / `matches.csv` and are still there after a full redo.

## Code and tests

- `src/review.py`: the queue, the decision rules, applying decisions, the CLI
- `src/enrich/extractor.py`: the suspicious-text flag and the one-record-at-a-time escalation
- `src/pipeline/enrich.py`, `src/pipeline/resolve.py`, `src/matching/cluster.py`: raising items and applying decisions
- `src/mcp_server/server.py`: `list_review_items`, `decide_review_item`
- `tests/test_review.py`: raising is idempotent and items go away; decision rules (name required, right action for the kind, the edit's quote must be in the record, only pending can be decided, reopen); a changed input sends a decision back to pending; accept / reject / edit applied to rows; cannot-link blocks chains and must-link beats different phones; `link` keeps reviewer decisions; suspicious text; a bad batch split so only the bad record is queued; MCP reviewers decide under their own name
