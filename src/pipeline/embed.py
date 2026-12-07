"""
step 8 of the pipeline: EMBED

one vector per person, for search ("senior java engineers who know kafka") and later as a matching feature.
the provider is configurable like the LLM: [llm.tasks.embedding] provider = local (default, sentence-transformers on
this machine, free) / lmstudio / openai / gemini. see docs/EMBED.md

input   staging "profiles" (persons)
output  staging "embed", provider "all", part "current": one row per person:
          person_id, model, dims, text_hash, text, embedding (unit-length list of floats)
        the publish step copies them to the [destination] (person_embeddings, pgvector)
done    raw_files.embedded_at (whole dataset). embedded again after profiles ran again

what gets embedded (no name, email or phone - they don't help search and shouldn't leave the machine):
    "Senior Data Engineer at Nimbus Analytics, Pune. 7 years of experience. Seniority: senior.
     Skills: Kafka, Spark, Python. <free text, emails / phones / the person's name taken out, cut to 1000 chars>"

only changed texts are embedded again: a person whose text (and model) is the same as last time keeps its vector.

    python -m src.pipeline.embed dataset_02_different_columns
    python -m src.pipeline.embed dataset_02_different_columns --redo        # every person again
    python -m src.pipeline.embed --list
"""

import argparse
import hashlib
import re
import time
from pathlib import Path

from src.config import load_config
from src.datastore import open_datastore
from src.db import ensure_schema, get_conn
from src.enrich.redact import redact
from src.llm import describe, embed, llm_settings
from src.pipeline.profiles import ALL


def profile_text(p, max_chars=1000):
    """the text a person is embedded as"""
    head = p.get("title") or "Professional"
    if p.get("company"):
        head += f" at {p['company']}"
    if p.get("location"):
        head += f", {p['location']}"
    lines = [head + "."]
    if p.get("years_experience") is not None:
        lines.append(f"{p['years_experience']} years of experience.")
    if p.get("seniority") and p["seniority"] != "unknown":
        lines.append(f"Seniority: {p['seniority']}.")
    if p.get("skills"):
        lines.append("Skills: " + ", ".join(p["skills"]) + ".")
    if p.get("summary"):
        text, _ = redact(p["summary"])  # emails / phones -> <EMAIL_1>
        for word in (p.get("name") or "").split():  # the person's name doesn't help search
            if len(word.rstrip(".")) > 2:
                text = re.sub(rf"\b{re.escape(word)}\b", "", text, flags=re.I)
        lines.append(" ".join(text.split())[:max_chars])
    return " ".join(lines)


def text_hash(model, text):
    return hashlib.sha256(f"{model}|{text}".encode()).hexdigest()


def run(cfg, folder_or_dataset, dataset=None, redo=False, progress=print):
    dataset = dataset or Path(folder_or_dataset).name
    conf = cfg.get("embed", {})
    conn = get_conn(cfg)
    ensure_schema(conn)
    result = {"step": "embed", "dataset": dataset, "new": [], "skipped": [], "failed": [], "files": []}
    files = conn.execute("SELECT profiled_at, embedded_at FROM raw_files WHERE dataset=%s", (dataset,)).fetchall()
    if not files:
        raise SystemExit(f"nothing landed for '{dataset}' - run the steps before embed first")
    if any(profiled is None for profiled, _ in files):
        result["failed"].append(f"{dataset}: no profiles yet - run profiles first")
        return result
    s = llm_settings(cfg, "embedding")
    model = f"{s['provider']}:{s['model']}"
    ds = open_datastore(cfg)
    old = {r["person_id"]: r for r in ds.read_part("embed", dataset, ALL, "current")}
    if not redo and all(e and e >= p for p, e in files) and all(r["model"] == model for r in old.values()):
        result["skipped"].append(dataset)
        return result

    persons = ds.read_part("profiles", dataset, ALL, "persons")
    rows, todo = [], []
    for p in persons:
        text = profile_text(p, conf.get("max_summary_chars", 1000))
        h = text_hash(model, text)
        prev = old.get(p["person_id"])
        if prev and prev["text_hash"] == h and not redo:
            rows.append(prev)  # same text, same model -> keep the vector
        else:
            todo.append({"person_id": p["person_id"], "model": model, "text_hash": h, "text": text})

    start, batch = time.time(), conf.get("batch_size", 64)
    progress(f"   {describe(s)}: {len(todo)} to embed, {len(rows)} unchanged")
    for i in range(0, len(todo), batch):
        chunk = todo[i:i + batch]
        for r, v in zip(chunk, embed(s, [r["text"] for r in chunk])):
            r["dims"], r["embedding"] = len(v), v
            rows.append(r)
        done = min(i + batch, len(todo))
        progress(f"   embedded {done}/{len(todo)}  ({done / max(time.time() - start, 1e-6):.0f} per second)")
    rows.sort(key=lambda r: r["person_id"])
    ds.write("embed", dataset, ALL, "current", rows)
    conn.execute("UPDATE raw_files SET embedded_at=now() WHERE dataset=%s", (dataset,))
    conn.commit()
    result["new"].append(dataset)
    result["files"].append(dict(people=len(rows), embedded=len(todo), reused=len(rows) - len(todo), model=model,
                                dims=rows[0]["dims"] if rows else 0, seconds=round(time.time() - start, 1)))
    return result


def list_embedded(cfg, dataset=None):
    conn = get_conn(cfg)
    ensure_schema(conn)
    ds = open_datastore(cfg)
    rows = conn.execute(
        "SELECT dataset, bool_and(profiled_at IS NOT NULL), bool_and(embedded_at IS NOT NULL AND embedded_at >= profiled_at), "
        "max(embedded_at) FROM raw_files WHERE (%s::text IS NULL OR dataset=%s) GROUP BY 1 ORDER BY 1",
        (dataset, dataset)).fetchall()
    print(f"({ds.where()})")
    for d, profiled, up_to_date, done in rows:
        if not profiled:
            state = "no profiles yet"
        elif done is None:
            state = "not embedded yet"
        else:
            vecs = ds.read_part("embed", d, ALL, "current")
            state = (f"{len(vecs):>6} vectors  {vecs[0]['model']} ({vecs[0]['dims']} dims)" if vecs else "0 vectors") + \
                ("" if up_to_date else "   (out of date - run embed)")
        print(f"  {d:<34} {state}")


def main():
    ap = argparse.ArgumentParser(description="one vector per person (for search)")
    ap.add_argument("dataset", nargs="?", help="dataset name or its folder")
    ap.add_argument("--redo", action="store_true", help="embed every person again")
    ap.add_argument("--list", action="store_true", help="vectors per dataset")
    ap.add_argument("--text", metavar="PERSON_ID", help="show the text a person is embedded as")
    ap.add_argument("--config")
    args = ap.parse_args()
    cfg = load_config(args.config)
    name = Path(args.dataset).name if args.dataset else None
    if args.list:
        return list_embedded(cfg, name)
    if not name:
        ap.error("give a dataset (or use --list)")
    if args.text:
        p = next((x for x in open_datastore(cfg).read_part("profiles", name, ALL, "persons") if x["person_id"] == args.text), None)
        if not p:
            raise SystemExit(f"no profile {args.text} in {name}")
        return print(profile_text(p, cfg.get("embed", {}).get("max_summary_chars", 1000)))
    res = run(cfg, name, redo=args.redo)
    for x in res["skipped"]:
        print(f"embed {name}: up to date (use --redo to embed again)")
    for f in res["files"]:
        print(f"embed {name}: {f['people']} people  ({f['embedded']} embedded, {f['reused']} unchanged)  "
              f"{f['model']}, {f['dims']} dims, {f['seconds']}s  -> staging; python -m src.pipeline.publish {name}")
    for x in res["failed"]:
        print(f"   ! {x}")
    if res["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
