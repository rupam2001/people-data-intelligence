"""
how good are the embeddings for search? queries are made from the generator's answer key, so we know which people
are right for each one, then the destination is searched two ways:

    vector     the query is embedded ([llm.tasks.embedding]) and the nearest people come back (pgvector)
    keyword    baseline: how many of the query's words appear in the person's embedded text

query sets (only queries with at least 3 right people are used):
    title          "Senior Data Engineer"                     right = true current title is that title
    title+skill    "Senior Data Engineer who knows Kafka"     right = that title AND the skill
    paraphrase     the title said differently ("experienced data engineer", "junior developer for data pipelines")
                   right = same as title - checks that meaning, not exact words, is found

metrics, averaged over queries: precision@10 (how many of the top 10 are right; when fewer than 10 people are
right, out of that many), recall@10 (how many of the right people are in the top 10), MRR (1 / rank of the first
right person).

    python eval/eval_embed.py dataset_02_different_columns [more datasets] [--examples]
"""

import argparse
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from eval.eval_profiles import current_versions, owner_of, true_people  # noqa: E402
from src.config import load_config  # noqa: E402
from src.db import get_conn  # noqa: E402
from src.destination import open_destination  # noqa: E402
from src.llm import embed, llm_settings  # noqa: E402
from src.matching.model import load_truth  # noqa: E402

K = 10
LEVEL_WORDS = {"Senior": "experienced", "Junior": "entry level", "Lead": "team leading"}


def paraphrase(title):
    """'Senior Data Engineer' -> 'experienced data engineer professional' (level said differently, lowercase)"""
    words = title.split()
    if words[0] in LEVEL_WORDS:
        return f"{LEVEL_WORDS[words[0]]} {' '.join(words[1:]).lower()} professional"
    return f"{title.lower()} professional, mid level"


def make_queries(truth_by_profile):
    """truth_by_profile = {profile_id: true person facts} -> {set name: [(query, set of right profile ids)]}"""
    by_title, by_title_skill = defaultdict(set), defaultdict(set)
    for pid, t in truth_by_profile.items():
        if t["title"]:
            by_title[t["title"]].add(pid)
            for s in t["skills"]:
                by_title_skill[(t["title"], s)].add(pid)
    titles = sorted((t for t, ids in by_title.items() if len(ids) >= 3), key=lambda t: (-len(by_title[t]), t))[:25]
    combos = sorted((c for c, ids in by_title_skill.items() if len(ids) >= 3), key=lambda c: (-len(by_title_skill[c]), c))[:25]
    return {
        "title": [(t, by_title[t]) for t in titles],
        "title+skill": [(f"{t} who knows {s}", by_title_skill[(t, s)]) for t, s in combos],
        "paraphrase": [(paraphrase(t), by_title[t]) for t in titles],
    }


def keyword_rank(query, texts):
    words = set(re.findall(r"\w+", query.lower())) - {"who", "knows", "with", "and", "the", "a", "of", "for"}
    scored = [(sum(w in set(re.findall(r"\w+", txt.lower())) for w in words), pid) for pid, txt in texts.items()]
    return [pid for score, pid in sorted(scored, key=lambda x: (-x[0], x[1]))[:K]]


def score(ranked, right):
    hits = [pid in right for pid in ranked[:K]]
    first = next((i + 1 for i, h in enumerate(hits) if h), None)
    return sum(hits) / min(K, len(right)), sum(hits) / len(right), (1 / first if first else 0.0)


def main():
    ap = argparse.ArgumentParser(description="search quality of the embeddings vs a keyword baseline")
    ap.add_argument("datasets", nargs="+")
    ap.add_argument("--examples", action="store_true", help="top results of a few queries")
    args = ap.parse_args()
    cfg = load_config()
    conn, dest = get_conn(cfg), open_destination(cfg)
    s = llm_settings(cfg, "embedding")
    model = f"{s['provider']}:{s['model']}"
    for d in args.datasets:
        if dest.embedding_model(d) != model:
            print(f"{d}: published vectors are '{dest.embedding_model(d)}', config says '{model}' - run embed + publish\n")
            continue
        truth_of = load_truth(d)
        holders = defaultdict(Counter)
        for pid, provider, rid in dest.record_owners(d):
            if (provider, rid) in truth_of:
                holders[pid][truth_of[(provider, rid)]] += 1
        people = true_people(d, current_versions(cfg, conn, d))
        truth_by_profile = {pid: people[owner_of(c)] for pid, c in holders.items() if owner_of(c) in people}
        texts = dict(dest.conn.execute(
            f"SELECT e.person_id, e.text FROM {dest.schema}.person_embeddings e JOIN {dest.schema}.persons p "
            "USING (person_id) WHERE p.dataset=%s", (d,)).fetchall())
        dest.conn.commit()
        print(f"{d}: {len(texts)} people, model {model}")
        print(f"  {'queries':<12} {'n':>3}   {'vector P@10':>11} {'R@10':>5} {'MRR':>5}   {'keyword P@10':>12} {'R@10':>5} {'MRR':>5}")
        for name, queries in make_queries(truth_by_profile).items():
            vecs = embed(s, [q for q, _ in queries], kind="query")
            tot = {"vector": [0, 0, 0], "keyword": [0, 0, 0]}
            for (q, right), v in zip(queries, vecs):
                ranked = {"vector": [pid for pid, _ in dest.similar(d, model, v, K)], "keyword": keyword_rank(q, texts)}
                for how in tot:
                    tot[how] = [a + b for a, b in zip(tot[how], score(ranked[how], right))]
                if args.examples and q == queries[0][0]:
                    print(f"    e.g. {q!r} ({len(right)} right): vector top 5 = "
                          + ", ".join(f"{truth_by_profile.get(p, {}).get('title')}{'+' if p in right else ''}" for p in ranked["vector"][:5]))
            n = len(queries)
            v, k = [x / n for x in tot["vector"]], [x / n for x in tot["keyword"]]
            print(f"  {name:<12} {n:>3}   {v[0]:>11.0%} {v[1]:>5.0%} {v[2]:>5.2f}   {k[0]:>12.0%} {k[1]:>5.0%} {k[2]:>5.2f}")
        print()


if __name__ == "__main__":
    main()
