"""
the DESTINATION storage: where the final results go - the data search, the MCP server and reports read.

config.toml:
    [destination]
    type = "postgres"       # only postgres (+ pgvector) for now
    schema = "serving"
    url = "..."             # optional, default = [metadata] url. another database or server works the same

the pipeline only WRITES here (the publish step); it never reads its own inputs from here. so the destination can be
dropped and rebuilt from staging any time: python -m src.pipeline.publish <dataset> --redo

    dest = open_destination(cfg)
    dest.publish(dataset, persons, facts, embeddings, matches, fields)   # replaces the dataset in one transaction
    dest.matches(dataset)                     # [match row] - record -> person (matches.csv)
    dest.enriched_fields(dataset)             # [field row] - what enrich found per record (enriched.jsonl)
    dest.similar(dataset, model, vector, k)   # nearest people by cosine similarity (pgvector)
    dest.get_person(person_id)                # (person dict, [facts])
    dest.counts()                             # {dataset: people}

another kind of destination (bigquery, elasticsearch ...) = another class with the same methods + a line in
open_destination(). the steps don't change.

    python -m src.destination                  # where it is + people per dataset
"""

import argparse
import re

from src.config import ROOT, load_config
from src.db import connect, safe_url

TYPES = ["postgres"]
PERSON_COLS = ["person_id", "dataset", "name", "email", "phone", "location", "company", "title", "seniority",
               "years_experience", "skills", "summary", "providers", "record_count", "conflicts", "last_updated"]
PUBLISHED_COLS = PERSON_COLS + ["search_text", "search_skills"]  # what publish writes into persons
FACT_COLS = ["person_id", "field", "value", "raw_value", "is_primary", "source_provider", "source_record_id",
             "source_text", "method", "confidence", "model", "prompt_version", "record_updated_at"]
MATCH_COLS = ["dataset", "provider", "record_id", "person_id", "method", "score", "raw_file_id", "row_no"]
FRESHNESS_COLS = ["dataset", "provider", "records", "newest_record", "oldest_record", "no_date", "files",
                  "deliveries", "last_landed_at", "merged_at", "new", "changed", "removed", "unchanged", "deletes",
                  "late_ignored"]
# corrections (MCP server): fields a correction can change = persons columns with one value each
CORRECTABLE = ["name", "email", "phone", "location", "company", "title", "seniority", "years_experience"]
CORRECTION_COLS = ["id", "dataset", "person_id", "field", "current_value", "proposed_value", "evidence", "proposed_by",
                   "proposed_at", "status", "reviewed_by", "reviewed_at", "review_note"]
ENRICHED_COLS = ["dataset", "provider", "record_id", "field", "value", "normalized_value", "source_text", "method",
                 "confidence", "model", "prompt_version", "status", "rejected_value", "problem"]


class PgDestination:
    def __init__(self, url, schema="serving"):
        if not re.fullmatch(r"[a-z_][a-z0-9_]*", schema):
            raise SystemExit(f"bad [destination] schema name {schema!r}")
        self.url, self.schema = url, schema
        self.conn = connect(url, "destination")
        self.conn.execute((ROOT / "sql" / "destination.sql").read_text().replace("{schema}", schema))
        self.conn.commit()

    def where(self):
        return f"postgres {safe_url(self.url)} schema {self.schema}"

    def publish(self, dataset, persons, facts, embeddings=(), matches=(), fields=(), freshness=()):
        """replace the dataset's people, matches and enriched fields. one transaction: readers see the old set or
        the new one, never half"""
        s = self.schema
        with self.conn.transaction():
            self.conn.execute(f"DELETE FROM {s}.persons WHERE dataset=%s", (dataset,))  # facts go too (cascade)
            self.conn.execute(f"DELETE FROM {s}.matches WHERE dataset=%s", (dataset,))
            self.conn.execute(f"DELETE FROM {s}.enriched_fields WHERE dataset=%s", (dataset,))
            self.conn.execute(f"DELETE FROM {s}.provider_freshness WHERE dataset=%s", (dataset,))
            with self.conn.cursor() as cur:
                cur.executemany(f"INSERT INTO {s}.matches ({', '.join(MATCH_COLS)}) "
                                f"VALUES ({', '.join(['%s'] * len(MATCH_COLS))})",
                                [[m.get(c) for c in MATCH_COLS] for m in matches])
                cur.executemany(f"INSERT INTO {s}.provider_freshness ({', '.join(FRESHNESS_COLS)}) "
                                f"VALUES ({', '.join(['%s'] * len(FRESHNESS_COLS))})",
                                [[f.get(c) for c in FRESHNESS_COLS] for f in freshness])
                cur.executemany(f"INSERT INTO {s}.enriched_fields ({', '.join(ENRICHED_COLS)}) "
                                f"VALUES ({', '.join(['%s'] * len(ENRICHED_COLS))})",
                                [[f.get(c) for c in ENRICHED_COLS] for f in fields])
                cur.executemany(f"INSERT INTO {s}.persons ({', '.join(PUBLISHED_COLS)}) "
                                f"VALUES ({', '.join(['%s'] * len(PUBLISHED_COLS))})",
                                [[p.get(c) for c in PUBLISHED_COLS] for p in persons])
                cur.executemany(f"INSERT INTO {s}.person_facts ({', '.join(FACT_COLS)}) "
                                f"VALUES ({', '.join(['%s'] * len(FACT_COLS))})",
                                [[f.get(c) for c in FACT_COLS] for f in facts])
                cur.executemany(f"INSERT INTO {s}.person_embeddings (person_id, model, dims, text, embedding) "
                                "VALUES (%s, %s, %s, %s, %s::vector)",
                                [[e["person_id"], e["model"], e["dims"], e["text"], to_vector(e["embedding"])]
                                 for e in embeddings])
            # approved corrections win over what the pipeline worked out - again after every publish
            for c in self.corrections(dataset=dataset, status="approved", commit=False):
                self._apply_correction(c)
        self.conn.commit()  # (conn.transaction() inside psycopg's open transaction is only a savepoint)

    # -------------------------------------------------------------- corrections (proposed via the MCP server)

    def propose_correction(self, dataset, person_id, field, current_value, value, evidence, by):
        """-> the new correction (status pending). nothing served changes until it is approved"""
        row = self.conn.execute(
            f"INSERT INTO {self.schema}.corrections (dataset, person_id, field, current_value, proposed_value, "
            f"evidence, proposed_by) VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING {', '.join(CORRECTION_COLS)}",
            (dataset, person_id, field, current_value, value, evidence, by)).fetchone()
        self.conn.commit()
        return dict(zip(CORRECTION_COLS, row))

    def corrections(self, dataset=None, status=None, person_id=None, correction_id=None, commit=True):
        rows = self.conn.execute(
            f"SELECT {', '.join(CORRECTION_COLS)} FROM {self.schema}.corrections WHERE (%s::text IS NULL OR dataset=%s) "
            "AND (%s::text IS NULL OR status=%s) AND (%s::text IS NULL OR person_id=%s) AND (%s::bigint IS NULL OR id=%s) "
            "ORDER BY id", (dataset, dataset, status, status, person_id, person_id, correction_id, correction_id)
        ).fetchall()
        if commit:
            self.conn.commit()
        return [dict(zip(CORRECTION_COLS, r)) for r in rows]

    def review_correction(self, correction_id, approve, reviewer, note=None):
        """pending -> approved (applied to the served person right away) or rejected. -> the correction, or None
        if there is no pending correction with that id"""
        with self.conn.transaction():
            row = self.conn.execute(
                f"UPDATE {self.schema}.corrections SET status=%s, reviewed_by=%s, reviewed_at=now(), review_note=%s "
                f"WHERE id=%s AND status='pending' RETURNING {', '.join(CORRECTION_COLS)}",
                ("approved" if approve else "rejected", reviewer, note, correction_id)).fetchone()
            c = dict(zip(CORRECTION_COLS, row)) if row else None
            if c and approve:
                self._apply_correction(c)
        self.conn.commit()
        return c

    def _apply_correction(self, c):
        """the corrected value becomes the person's value and the primary fact (source: the correction)"""
        if c["field"] not in CORRECTABLE:  # never build sql from anything else
            raise ValueError(f"field {c['field']!r} can't be corrected")
        s, col = self.schema, c["field"]
        cast = "::int" if col == "years_experience" else ""
        if not self.conn.execute(f"UPDATE {s}.persons SET {col}=%s{cast} WHERE person_id=%s RETURNING 1",
                                 (c["proposed_value"], c["person_id"])).fetchone():
            return False  # the person isn't served any more (e.g. re-resolved into another person)
        self.conn.execute(f"UPDATE {s}.person_facts SET is_primary=false WHERE person_id=%s AND field=%s",
                          (c["person_id"], col))
        self.conn.execute(
            f"INSERT INTO {s}.person_facts ({', '.join(FACT_COLS)}) VALUES "
            f"({', '.join(['%s'] * len(FACT_COLS))})",
            [dict(person_id=c["person_id"], field=col, value=c["proposed_value"], raw_value=c["proposed_value"],
                  is_primary=True, source_provider="correction", source_record_id=f"correction-{c['id']}",
                  source_text=c["evidence"], method="human_correction", confidence=1.0, model=None,
                  prompt_version=None, record_updated_at=c["reviewed_at"]).get(k) for k in FACT_COLS])
        return True

    def get_person(self, person_id):
        row = self.conn.execute(f"SELECT {', '.join(PERSON_COLS)} FROM {self.schema}.persons WHERE person_id=%s",
                                (person_id,)).fetchone()
        if not row:
            self.conn.commit()
            return None, []
        facts = self.conn.execute(
            f"SELECT {', '.join(FACT_COLS)} FROM {self.schema}.person_facts WHERE person_id=%s "
            "ORDER BY field, NOT is_primary, record_updated_at DESC NULLS LAST", (person_id,)).fetchall()
        self.conn.commit()
        return dict(zip(PERSON_COLS, row)), [dict(zip(FACT_COLS, f)) for f in facts]

    def person_of_record(self, dataset, record_id):
        row = self.conn.execute(
            f"SELECT f.person_id FROM {self.schema}.person_facts f JOIN {self.schema}.persons p USING (person_id) "
            "WHERE p.dataset=%s AND f.source_record_id=%s LIMIT 1", (dataset, record_id)).fetchone()
        self.conn.commit()
        return row[0] if row else None

    def persons(self, dataset):
        rows = self.conn.execute(f"SELECT {', '.join(PERSON_COLS)} FROM {self.schema}.persons WHERE dataset=%s",
                                 (dataset,)).fetchall()
        self.conn.commit()
        return [dict(zip(PERSON_COLS, r)) for r in rows]

    def matches(self, dataset):
        """[match row] - one per current source record of the dataset"""
        rows = self.conn.execute(f"SELECT {', '.join(MATCH_COLS)} FROM {self.schema}.matches WHERE dataset=%s "
                                 "ORDER BY provider, record_id", (dataset,)).fetchall()
        self.conn.commit()
        return [dict(zip(MATCH_COLS, r)) for r in rows]

    def enriched_fields(self, dataset):
        """[field row] - every value enrich found for the dataset's records"""
        rows = self.conn.execute(f"SELECT {', '.join(ENRICHED_COLS)} FROM {self.schema}.enriched_fields "
                                 "WHERE dataset=%s ORDER BY provider, record_id, field", (dataset,)).fetchall()
        self.conn.commit()
        return [dict(zip(ENRICHED_COLS, r)) for r in rows]

    def datasets(self):
        """datasets with matches published, most recently published first"""
        rows = self.conn.execute(f"SELECT dataset FROM {self.schema}.matches GROUP BY 1 "
                                 "ORDER BY max(published_at) DESC").fetchall()
        self.conn.commit()
        return [r[0] for r in rows]

    def record_owners(self, dataset):
        """[(person_id, provider, record_id)] - which person holds each source record"""
        rows = self.conn.execute(
            f"SELECT DISTINCT f.person_id, f.source_provider, f.source_record_id FROM {self.schema}.person_facts f "
            f"JOIN {self.schema}.persons p USING (person_id) WHERE p.dataset=%s", (dataset,)).fetchall()
        self.conn.commit()
        return rows

    def similar(self, dataset, model, vector, k=10):
        """[(person_id, similarity)] - the k people closest to vector (same model only), best first"""
        rows = self.conn.execute(
            f"SELECT e.person_id, 1 - (e.embedding <=> %s::vector) FROM {self.schema}.person_embeddings e "
            f"JOIN {self.schema}.persons p USING (person_id) WHERE p.dataset=%s AND e.model=%s "
            "ORDER BY e.embedding <=> %s::vector LIMIT %s",
            (to_vector(vector), dataset, model, to_vector(vector), k)).fetchall()
        self.conn.commit()
        return [(pid, float(sim)) for pid, sim in rows]

    def embedding_model(self, dataset):
        row = self.conn.execute(f"SELECT e.model, count(*) FROM {self.schema}.person_embeddings e JOIN "
                                f"{self.schema}.persons p USING (person_id) WHERE p.dataset=%s GROUP BY 1 "
                                "ORDER BY 2 DESC LIMIT 1", (dataset,)).fetchone()
        self.conn.commit()
        return row[0] if row else None

    def freshness(self, datasets, provider=None):
        """[{dataset, provider, records, newest_record, ... published_at}] as served (src/freshness.py)"""
        cols = FRESHNESS_COLS + ["published_at"]
        rows = self.conn.execute(
            f"SELECT {', '.join(cols)} FROM {self.schema}.provider_freshness WHERE dataset = ANY(%s) "
            "AND (%s::text IS NULL OR provider = %s) ORDER BY dataset, provider", (datasets, provider, provider)).fetchall()
        self.conn.commit()
        return [dict(zip(cols, r)) for r in rows]

    def counts(self):
        rows = self.conn.execute(
            f"SELECT p.dataset, count(*), max(p.published_at), count(e.person_id) FROM {self.schema}.persons p "
            f"LEFT JOIN {self.schema}.person_embeddings e USING (person_id) GROUP BY 1 ORDER BY 1").fetchall()
        self.conn.commit()
        return {d: (n, at, vecs) for d, n, at, vecs in rows}


def to_vector(v):
    """list of floats -> pgvector text form '[0.1,0.2,...]' (no extra adapter package needed)"""
    return "[" + ",".join(f"{x:.7g}" for x in v) + "]"


def open_destination(cfg):
    d = cfg.get("destination", {})
    kind = d.get("type", "postgres")
    if kind == "postgres":
        return PgDestination(d["url"], d.get("schema", "serving"))
    raise SystemExit(f"unknown [destination] type '{kind}' - use one of: {', '.join(TYPES)}")


def main():
    ap = argparse.ArgumentParser(description="where the final results are, and what's in it")
    ap.add_argument("--config")
    args = ap.parse_args()
    dest = open_destination(load_config(args.config))
    print(f"destination: {dest.where()}")
    counts = dest.counts()
    for d, (n, at, vecs) in counts.items():
        print(f"  {d:<34} {n:>6} people  {vecs:>6} vectors   published {at:%Y-%m-%d %H:%M}")
    if not counts:
        print("  (nothing published yet - python -m src.pipeline.publish <dataset>)")


if __name__ == "__main__":
    main()
