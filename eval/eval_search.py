"""
how good is search (src/search/search.py)? same idea as eval_embed.py: queries made from the generator's answer key,
so the right people are known. each query is run three ways through the real search code:
    hybrid (vector + postgres full text, fused with RRF)  vs  vector only  vs  keyword only

query sets: title, title+skill, paraphrase (from eval_embed.py) and title+city (the title as text, the city as a
filter - right = that title in that city). metrics: P@10, R@10, MRR (see eval_embed.py).

    python eval/eval_search.py dataset_02_different_columns [more datasets]
"""

import argparse
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from eval.eval_embed import make_queries, score  # noqa: E402
from eval.eval_profiles import current_versions, owner_of, true_people  # noqa: E402
from src.config import load_config  # noqa: E402
from src.db import get_conn  # noqa: E402
from src.destination import open_destination  # noqa: E402
from src.llm import embed, llm_settings  # noqa: E402
from src.matching.model import load_truth  # noqa: E402
from src.search.search import MODES, search_people  # noqa: E402


def city_queries(truth_by_profile):
    groups = defaultdict(set)
    for pid, t in truth_by_profile.items():
        if t["title"] and t["location"]:
            groups[(t["title"], t["location"])].add(pid)
    best = sorted((k for k, ids in groups.items() if len(ids) >= 2), key=lambda k: (-len(groups[k]), k))[:25]
    return [((title, city), groups[(title, city)]) for title, city in best]


def main():
    ap = argparse.ArgumentParser(description="search quality: hybrid vs vector vs keyword")
    ap.add_argument("datasets", nargs="+")
    args = ap.parse_args()
    cfg = load_config()
    conn, dest = get_conn(cfg), open_destination(cfg)
    s = llm_settings(cfg, "embedding")
    cache = {}

    def embedder(texts):  # each query embedded once, reused by the three modes
        todo = [t for t in texts if t not in cache]
        for t, v in zip(todo, embed(s, todo, kind="query")):
            cache[t] = v
        return [cache[t] for t in texts]

    for d in args.datasets:
        truth_of = load_truth(d)
        holders = defaultdict(Counter)
        for pid, provider, rid in dest.record_owners(d):
            if (provider, rid) in truth_of:
                holders[pid][truth_of[(provider, rid)]] += 1
        people = true_people(d, current_versions(cfg, conn, d))
        truth = {pid: people[owner_of(c)] for pid, c in holders.items() if owner_of(c) in people}
        sets = {name: [(q, None, right) for q, right in qs] for name, qs in make_queries(truth).items()}
        sets["title+city"] = [(title, city, right) for (title, city), right in city_queries(truth)]
        print(f"{d}")
        print(f"  {'queries':<12} {'n':>3}   " + "   ".join(f"{m + ' P@10':>12} {'MRR':>5}" for m in MODES))
        for name, queries in sets.items():
            line = []
            for mode in MODES:
                tot = [0.0, 0.0, 0.0]
                for q, city, right in queries:
                    res = search_people(dest, cfg, q, d, city=city, limit=10, mode=mode, embedder=embedder)
                    tot = [a + b for a, b in zip(tot, score([r["person_id"] for r in res["results"]], right))]
                n = len(queries) or 1
                line.append(f"{tot[0] / n:>12.0%} {tot[2] / n:>5.2f}")
            print(f"  {name:<12} {len(queries):>3}   " + "   ".join(line))
        print()


if __name__ == "__main__":
    main()
