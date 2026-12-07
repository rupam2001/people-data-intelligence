"""
search people in the [destination] - on demand, read-only. used by the API server (src/api.py), the MCP server and
the command line. never part of the pipeline.

hybrid search, three parts:
    filters   city, seniority, skills - SQL WHERE (inputs normalized like the data: "Bangalore" -> Bengaluru)
    keyword   postgres full text on persons.search_doc: most query words matched first, then ts_rank with title
              words weighted most, then skills, then the rest
    vector    the query is embedded ([llm.tasks.embedding]) and compared with person_embeddings (pgvector, cosine)
the two rankings are combined with reciprocal rank fusion: score = sum of 1 / (60 + rank) over the rankings a person
is in. a person high in both lists wins; one great match in a single list still shows up.
no query (filters only) -> newest profiles first.

    python -m src.search "senior java engineer" --dataset "*" --city Bengaluru --skills Kafka
"""

import argparse
import json
import re

from src.config import load_config
from src.destination import open_destination, to_vector
from src.llm import embed, llm_settings
from src.matching.normalize import SKILLS, normalize_city

RRF_K = 60          # the usual constant: smooths ranks so the top few of each list don't dominate
CANDIDATES = 100    # how many people each ranking brings into the fusion
SENIORITY = ["junior", "mid", "senior", "lead"]
MODES = ["hybrid", "vector", "keyword"]
RESULT_COLS = ["person_id", "dataset", "name", "email", "phone", "location", "company", "title", "seniority",
               "years_experience", "skills", "providers", "record_count", "last_updated"]


class SearchError(ValueError):
    """bad input from the caller (the API turns it into a 400)"""


def published_datasets(dest, allowed="*"):
    """datasets in the destination, limited to the server's allow list ("*" = all)"""
    names = sorted(dest.counts())
    return names if allowed in ("*", None, []) else [d for d in names if d in allowed]


def pick_datasets(spec, available):
    """'*' -> all available, 'a,b' -> those (each must be available)"""
    if not spec or not spec.strip():
        raise SearchError("dataset is required: a dataset name, several separated by commas, or * for all")
    if spec.strip() == "*":
        if not available:
            raise SearchError("nothing is published yet")
        return available
    wanted = [d.strip() for d in spec.split(",") if d.strip()]
    unknown = [d for d in wanted if d not in available]
    if unknown:
        raise SearchError(f"unknown dataset(s): {', '.join(unknown)} - available: {', '.join(available) or 'none'}")
    return wanted


def clean_filters(city=None, seniority=None, skills=None):
    """normalize filter values the same way the data was normalized"""
    out = {}
    if city:
        out["city"] = normalize_city(city)[0]
    if seniority:
        if seniority.lower() not in SENIORITY:
            raise SearchError(f"seniority must be one of {', '.join(SENIORITY)}")
        out["seniority"] = seniority.lower()
    if skills:
        names = [s.strip() for s in (skills.split(",") if isinstance(skills, str) else skills) if s.strip()]
        out["skills"] = [(SKILLS.get(s.lower()) or [s])[0].lower() for s in names]
    return out


def where_sql(datasets, filters):
    """-> (sql, params) for the persons table aliased p"""
    sql, params = ["p.dataset = ANY(%s)"], [datasets]
    if "city" in filters:
        sql.append("lower(p.location) = lower(%s)")
        params.append(filters["city"])
    if "seniority" in filters:
        sql.append("p.seniority = %s")
        params.append(filters["seniority"])
    for skill in filters.get("skills", []):  # every skill asked for, any spelling case
        sql.append("EXISTS (SELECT 1 FROM unnest(p.skills) s WHERE lower(s) = %s)")
        params.append(skill)
    return " AND ".join(sql), params


def query_words(dest, query):
    """the query's words as postgres sees them: stemmed, stop words gone ('senior java engineers' -> senior, java, engin)"""
    words = [w for (w,) in dest.conn.execute("SELECT unnest(tsvector_to_array(to_tsvector('english', %s)))",
                                              (query,)).fetchall()]
    dest.conn.commit()
    return words


def keyword_ranking(dest, query, where, params):
    """[person_id] best first: people matching more of the query's words first, then ts_rank (title words weigh most)"""
    words = query_words(dest, query)
    if not words:
        return []
    s = dest.schema
    matched = " + ".join("(p.search_doc @@ %s::tsquery)::int" for _ in words)
    any_word = " | ".join("'" + w.replace("'", "''") + "'" for w in words)
    rows = dest.conn.execute(
        f"SELECT p.person_id FROM {s}.persons p WHERE p.search_doc @@ %s::tsquery AND {where} "
        f"ORDER BY ({matched}) DESC, ts_rank(p.search_doc, %s::tsquery) DESC, p.person_id LIMIT %s",
        [any_word, *params, *("'" + w.replace("'", "''") + "'" for w in words), any_word, CANDIDATES]).fetchall()
    dest.conn.commit()
    return [r[0] for r in rows]


def vector_ranking(dest, vector, model, where, params):
    """[(person_id, similarity)] best first, only vectors of this model"""
    s = dest.schema
    v = to_vector(vector)
    rows = dest.conn.execute(
        f"SELECT p.person_id, 1 - (e.embedding <=> %s::vector) FROM {s}.persons p "
        f"JOIN {s}.person_embeddings e USING (person_id) WHERE e.model = %s AND {where} "
        f"ORDER BY e.embedding <=> %s::vector, p.person_id LIMIT %s", [v, model, *params, v, CANDIDATES]).fetchall()
    dest.conn.commit()
    return [(pid, float(sim)) for pid, sim in rows]


def rrf(rankings):
    """{name: [person_id best first]} -> {person_id: score}"""
    scores = {}
    for ranked in rankings.values():
        for rank, pid in enumerate(ranked, 1):
            scores[pid] = scores.get(pid, 0.0) + 1 / (RRF_K + rank)
    return scores


def search_people(dest, cfg, query=None, dataset="*", city=None, seniority=None, skills=None, limit=10,
                  mode="hybrid", allowed="*", embedder=None):
    """-> dict with datasets, filters, results (each with why it matched) and warnings"""
    if mode not in MODES:
        raise SearchError(f"mode must be one of {', '.join(MODES)}")
    if not 1 <= int(limit) <= 100:
        raise SearchError("limit must be 1-100")
    datasets = pick_datasets(dataset, published_datasets(dest, allowed))
    filters = clean_filters(city, seniority, skills)
    where, params = where_sql(datasets, filters)
    query = (query or "").strip()
    warnings, rankings, similarity = [], {}, {}

    if query and mode in ("hybrid", "keyword"):
        rankings["keyword"] = keyword_ranking(dest, query, where, params)
    if query and mode in ("hybrid", "vector"):
        s = llm_settings(cfg, "embedding")
        model = f"{s['provider']}:{s['model']}"
        other = [d for d in datasets if dest.embedding_model(d) not in (model, None)]
        if other:
            warnings.append(f"vectors of {', '.join(other)} were made with another model - only keyword search there")
        vec = (embedder or (lambda texts: embed(s, texts, kind="query")))([query])[0]
        found = vector_ranking(dest, vec, model, where, params)
        rankings["vector"] = [pid for pid, _ in found]
        similarity = dict(found)

    if query:
        scores = rrf(rankings)
        top = sorted(scores, key=lambda pid: (-scores[pid], pid))[:limit]
    else:  # filters only
        rows = dest.conn.execute(f"SELECT p.person_id FROM {dest.schema}.persons p WHERE {where} "
                                 "ORDER BY p.last_updated DESC NULLS LAST, p.person_id LIMIT %s", [*params, limit]).fetchall()
        dest.conn.commit()
        top, scores = [r[0] for r in rows], {}

    people = {}
    if top:
        rows = dest.conn.execute(f"SELECT {', '.join('p.' + c for c in RESULT_COLS)} FROM {dest.schema}.persons p "
                                 "WHERE p.person_id = ANY(%s)", [top]).fetchall()
        dest.conn.commit()
        people = {r[0]: dict(zip(RESULT_COLS, r)) for r in rows}
    results = []
    for pid in top:
        p = people[pid]
        p["last_updated"] = p["last_updated"].isoformat() if p["last_updated"] else None
        why = {name: ranked.index(pid) + 1 for name, ranked in rankings.items() if pid in ranked}
        why = {f"{k}_rank": v for k, v in why.items()}
        if pid in similarity:
            why["vector_similarity"] = round(similarity[pid], 3)
        if filters:
            why["filters"] = sorted(filters)
        results.append({**p, "score": round(scores.get(pid, 0.0), 5), "why": why})
    return {"query": query or None, "mode": mode if query else "filters", "datasets": datasets, "filters": filters,
            "count": len(results), "results": results, "warnings": warnings}


def main():
    ap = argparse.ArgumentParser(description="search people in the destination (what the API does)")
    ap.add_argument("query", nargs="?", help="free text, e.g. 'senior java engineer'")
    ap.add_argument("--dataset", required=True, help='a dataset, several separated by commas, or "*" for all')
    ap.add_argument("--city")
    ap.add_argument("--seniority", choices=SENIORITY)
    ap.add_argument("--skills", help="comma separated, all must match")
    ap.add_argument("--limit", type=int, default=10)
    ap.add_argument("--mode", choices=MODES, default="hybrid")
    ap.add_argument("--json", action="store_true", help="print the full answer as json")
    ap.add_argument("--config")
    args = ap.parse_args()
    cfg = load_config(args.config)
    try:
        res = search_people(open_destination(cfg), cfg, args.query, args.dataset, args.city, args.seniority,
                            args.skills, args.limit, args.mode)
    except SearchError as e:
        raise SystemExit(str(e))
    if args.json:
        return print(json.dumps(res, indent=2, default=str))
    print(f"{res['count']} result(s) in {', '.join(res['datasets'])}  filters={res['filters']}  mode={res['mode']}")
    for w in res["warnings"]:
        print(f"  ! {w}")
    for r in res["results"]:
        why = ", ".join(f"{k}={v}" for k, v in r["why"].items() if k != "filters")
        print(f"  {r['score']:.4f}  {r['person_id']}  {str(r['title']):<30} {str(r['location']):<11} "
              f"{', '.join(r['skills'][:5]):<45} ({why})")


if __name__ == "__main__":
    main()
