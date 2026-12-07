# Embed step - User Guide

One vector per person, so people can be found by meaning ("experienced data engineer") and not only by exact
words. Vectors are computed into **staging** and the **publish** step puts them into the **destination**
(`serving.person_embeddings`, pgvector) - see [STORAGE.md](STORAGE.md).

```
profiles (staging) ─► embed ─► stage/embed/<dataset>/all/current.parquet ─► publish ─► serving.person_embeddings
```

---

## 1. Run it

```bash
python -m src.pipeline.embed <dataset>
python -m src.pipeline.publish <dataset>
python -m src.pipeline.embed <dataset> --text P-bbef8d3254   # the text a person is embedded as
python -m src.pipeline.embed --list
python eval/eval_embed.py <dataset>                          # search quality
python -m src.llm ping embedding                                                # check the provider
```

```
   local (local) model=BAAI/bge-small-en-v1.5: 275 to embed, 0 unchanged
   embedded 64/275  (12 per second)
   ...
embed <dataset>: 275 people  (275 embedded, 0 unchanged)  local:BAAI/bge-small-en-v1.5, 384 dims, 5.6s
```

`--redo` embeds everyone again. Whole pipeline: `python run.py --input <folder>`.

---

## 2. What gets embedded

```
Lead Test Engineer at Vayu Mobility, Hyderabad. Seniority: lead. Skills: API Testing, Java, Postman, Selenium.
Location: Hyderabad, Telangana SUMMARY Professional. EXPERIENCE Vayu Mobility (2024 - present) ...
```

Title, company, city, years, seniority, skills, then the free text (cut to `max_summary_chars`). **No name, email or
phone**: they don't help search, and with a remote provider they would leave the machine. Emails / phones in the
free text become `<EMAIL_1>` / `<PHONE_1>` and the person's name is taken out.

Only changed people are embedded again: each vector keeps a hash of (model + text); same hash → the old vector is
kept. Switching the model embeds everyone again.

---

## 3. Provider (configurable, like the LLM)

```toml
[llm.tasks.embedding]
provider = "local"              # local / lmstudio / openai / gemini - its own, not [llm] provider

[llm.tasks.embedding.local]
model = "BAAI/bge-small-en-v1.5"
query_prefix = "Represent this sentence for searching relevant passages: "
```

| Provider | Model | Dims | Notes |
|---|---|---|---|
| `local` (default) | `BAAI/bge-small-en-v1.5` | 384 | sentence-transformers on this machine: free, no key, nothing leaves the machine. ~130 MB download the first time |
| `lmstudio` | `text-embedding-nomic-embed-text-v1.5` | 768 | load it in LM Studio; uses `search_document:` / `search_query:` prefixes |
| `openai` | `text-embedding-3-small` | 1536 (or `dimensions`) | `OPENAI_API_KEY` |
| `gemini` | `gemini-embedding-001` | 768 (`dimensions`) | `GEMINI_API_KEY`; up to 64 texts per call |

Check a provider with `python -m src.llm ping embedding` (`LLM_PROVIDER=lmstudio` etc. switches it for one
command). Every vector is scaled to length 1, so cosine similarity = dot product for any provider. Some models want a
different prefix for stored texts and for searches: `document_prefix` / `query_prefix`.

---

## 4. Output

Staging `embed`, provider `all`, part `current`: `person_id, model (provider:model), dims, text_hash, text,
embedding`. In the destination: `serving.person_embeddings (person_id, model, dims, text, embedding vector)`.

- The vector column has no fixed size (it depends on the model), so a search only compares vectors of one model
  (`Destination.similar(dataset, model, vector, k)`).
- No approximate-nearest-neighbour (ANN) index: exact search is fast up to tens of thousands of people. Beyond that, add an HNSW index for the model's vector size.
- Publish refuses to serve vectors older than the profiles ("run embed first"); a dataset that was never embedded is
  published without vectors.
- `raw_files.embedded_at` marks a dataset done.

---

## 5. Measuring it

`python eval/eval_embed.py <dataset>` builds queries from a dataset's answer key (title, title + skill, paraphrase), so the right people are known. It compares vector search with a keyword baseline using P@10 and MRR (whether the first hit is right).

What to expect from the two approaches:
- **Vector search** tends to put a right person first more often, and wins when the words differ (paraphrases).
- **Keyword match** wins on exact skill names ("AWS Glue", "A/B testing"), which a small embedding model blurs.

Neither alone is enough, so search combines both with filters ([API.md](API.md)).
