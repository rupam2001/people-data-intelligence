"""
intermediate data between pipeline steps (clean -> enrich -> normalize ...).

steps never talk to parquet or postgres directly, only to this:

    ds = open_datastore(cfg)
    ds.write("clean", dataset, provider, part, rows)   # replaces that part completely
    for row in ds.read("clean", dataset):              # every row of every part
    ds.read_part("clean", dataset, provider, part)     # just one part ([] if it isn't there)
        ...

this is the STAGING storage role, config.toml [staging] type:
    "minio"    -> parquet files  {step}/{dataset}/{provider}/{part}.parquet  in bucket [staging] bucket
    "local"    -> the same files in [staging] local_dir (offline dev)
    "postgres" -> table {schema}.{step} with the row as jsonb, in the [staging] url database

small files that aren't rows (the trained matcher) go in with put_blob / get_blob.

a "part" is a step's output for ONE landed file (we use the raw file's sha256 as its name).
writing a part replaces it, so running a step again never duplicates rows.

rows are flat dicts of str / int / float / bool / None, or lists of those. dates as ISO strings.
both backends give back exactly what was written that way.

look at what's stored:
    python -m src.datastore list                     # every step / dataset / part with row counts
    python -m src.datastore head clean dataset_02_different_columns -n 3
"""

import argparse
import io
import json
import re

import pyarrow as pa
import pyarrow.parquet as pq

from src.config import load_config
from src.db import connect, safe_url
from src.storage import open_store

NAME = re.compile(r"^[a-z][a-z0-9_]*$")  # step names end up in file paths and table names
PLAIN = (str, int, float, bool, type(None))


def kind(v):
    """type name used to check that a column keeps one type. int and float both count as number"""
    if isinstance(v, bool):
        return "bool"
    if isinstance(v, (int, float)):
        return "number"
    if isinstance(v, list):
        inner = {kind(x) for x in v if x is not None}
        return "list" if not inner else f"list of {inner.pop()}" if len(inner) == 1 else "mixed list"
    return type(v).__name__


def check_rows(step, rows):
    """same rules for both backends, so switching the backend in config.toml never breaks a step.
    (postgres jsonb would happily store anything, parquet would not)"""
    if not NAME.match(step):
        raise ValueError(f"bad step name {step!r}")
    seen = {}
    for i, row in enumerate(rows):
        for k, v in row.items():
            ok = isinstance(v, PLAIN) or (isinstance(v, list) and all(isinstance(x, PLAIN) for x in v))
            if not ok:
                raise TypeError(f"{step} row {i}, field {k!r}: {type(v).__name__} isn't allowed "
                                "(use str/int/float/bool/None or a list of them, dates as ISO strings)")
            if v is None or v == []:
                continue
            t = kind(v)
            if t == "mixed list":
                raise TypeError(f"{step} row {i}, field {k!r}: list with mixed types - fix the types first")
            if seen.setdefault(k, t) != t:
                raise TypeError(f"{step} row {i}, field {k!r}: mixed types in one column "
                                f"({seen[k]} and {t}) - fix the types first")


# ------------------------------------------------------------------ files (parquet)

class FileDataStore:
    def __init__(self, store):
        self.store = store

    def where(self):
        return f"parquet files in {self.store.where()}"

    def put_blob(self, key, data):
        self.store.put_bytes(key, data)

    def get_blob(self, key):
        """bytes, or None if it isn't there"""
        return self.store.get_bytes(key) if self.store.exists(key) else None

    def write(self, step, dataset, provider, part, rows):
        check_rows(step, rows)
        try:
            table = pa.Table.from_pylist(rows)
        except (pa.ArrowInvalid, pa.ArrowTypeError) as e:
            raise TypeError(f"{step}/{provider}: a column has mixed types, fix the types first ({e})")
        buf = io.BytesIO()
        pq.write_table(table, buf)
        self.store.put_bytes(f"{step}/{dataset}/{provider}/{part}.parquet", buf.getvalue())

    def read_part(self, step, dataset, provider, part):
        """rows of one part, [] if it doesn't exist"""
        key = f"{step}/{dataset}/{provider}/{part}.parquet"
        if not self.store.exists(key):
            return []
        return pq.read_table(io.BytesIO(self.store.get_bytes(key)), use_threads=False).to_pylist()

    def _keys(self, step, dataset=None, provider=None):
        prefix = f"{step}/" + (f"{dataset}/" if dataset else "") + (f"{provider}/" if dataset and provider else "")
        return sorted(k for k in self.store.list(prefix) if k.endswith(".parquet"))

    def read(self, step, dataset, provider=None):
        for key in self._keys(step, dataset, provider):
            # use_threads=False: pyarrow's threaded read of in-memory data can hang the process at exit
            # (seen on macOS, pyarrow 26). parts are one small file each, threads don't help anyway
            yield from pq.read_table(io.BytesIO(self.store.get_bytes(key)), use_threads=False).to_pylist()

    def parts(self, step=None, dataset=None):
        """[(step, dataset, provider, part, rows)]"""
        steps = [step] if step else sorted({k.split("/")[0] for k in self.store.list("") if k.endswith(".parquet")})
        out = []
        for s in steps:
            for key in self._keys(s, dataset):
                _, ds, prov, name = key.split("/")
                n = pq.read_metadata(io.BytesIO(self.store.get_bytes(key))).num_rows
                out.append((s, ds, prov, name.removesuffix(".parquet"), n))
        return out


# ------------------------------------------------------------------ postgres (jsonb)

class PgDataStore:
    def __init__(self, conn, schema="stage", where=""):
        if not NAME.match(schema):
            raise ValueError(f"bad schema name {schema!r}")
        self.conn, self.schema, self._where = conn, schema, where
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        conn.execute(f"CREATE TABLE IF NOT EXISTS {schema}._blobs (key TEXT PRIMARY KEY, data BYTEA NOT NULL, "
                     "written_at TIMESTAMPTZ NOT NULL DEFAULT now())")
        conn.commit()

    def where(self):
        return f"postgres {self._where} schema {self.schema}".replace("  ", " ")

    def put_blob(self, key, data):
        self.conn.execute(f"INSERT INTO {self.schema}._blobs (key, data) VALUES (%s, %s) ON CONFLICT (key) "
                          "DO UPDATE SET data = EXCLUDED.data, written_at = now()", (key, data))
        self.conn.commit()

    def get_blob(self, key):
        row = self.conn.execute(f"SELECT data FROM {self.schema}._blobs WHERE key=%s", (key,)).fetchone()
        self.conn.commit()
        return bytes(row[0]) if row else None

    def _table(self, step):
        if not NAME.match(step):
            raise ValueError(f"bad step name {step!r}")
        self.conn.execute(f"""CREATE TABLE IF NOT EXISTS {self.schema}.{step} (
            dataset TEXT NOT NULL, provider TEXT NOT NULL, part TEXT NOT NULL, row_no INT NOT NULL,
            data JSONB NOT NULL, written_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (dataset, provider, part, row_no))""")
        self.conn.commit()
        return f"{self.schema}.{step}"

    def write(self, step, dataset, provider, part, rows):
        check_rows(step, rows)
        table = self._table(step)
        with self.conn.transaction():  # delete + insert together: readers see the old part or the new one
            self.conn.execute(f"DELETE FROM {table} WHERE dataset=%s AND provider=%s AND part=%s",
                              (dataset, provider, part))
            with self.conn.cursor() as cur:
                cur.executemany(f"INSERT INTO {table} (dataset, provider, part, row_no, data) VALUES (%s,%s,%s,%s,%s)",
                                [(dataset, provider, part, i, json.dumps(r)) for i, r in enumerate(rows)])

    def read(self, step, dataset, provider=None):
        table = self._table(step)
        with self.conn.cursor(name=f"read_{step}") as cur:  # server side cursor: streams, doesn't load all
            cur.execute(f"SELECT data FROM {table} WHERE dataset=%s AND (%s::text IS NULL OR provider=%s) "
                        "ORDER BY provider, part, row_no", (dataset, provider, provider))
            for (data,) in cur:
                yield data
        self.conn.commit()

    def read_part(self, step, dataset, provider, part):
        table = self._table(step)
        rows = self.conn.execute(f"SELECT data FROM {table} WHERE dataset=%s AND provider=%s AND part=%s ORDER BY row_no",
                                 (dataset, provider, part)).fetchall()
        self.conn.commit()
        return [r[0] for r in rows]

    def parts(self, step=None, dataset=None):
        steps = [step] if step else [r[0] for r in self.conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema=%s AND table_name <> '_blobs' "
            "ORDER BY 1", (self.schema,)).fetchall()]
        out = []
        for s in steps:
            out += [(s, *r) for r in self.conn.execute(
                f"SELECT dataset, provider, part, count(*) FROM {self._table(s)} "
                "WHERE (%s::text IS NULL OR dataset=%s) GROUP BY 1, 2, 3 ORDER BY 1, 2, 3", (dataset, dataset)).fetchall()]
        return out


# ------------------------------------------------------------------ pick one from config

STAGING_TYPES = ["minio", "local", "postgres"]


def open_datastore(cfg, backend=None):
    """the [staging] storage. backend overrides [staging] type"""
    st = cfg.get("staging", {})
    backend = backend or st.get("type", "minio")
    if backend == "minio":
        return FileDataStore(open_store(cfg, "s3", st.get("local_dir", "out/stage"), st.get("bucket", "stage")))
    if backend == "local":
        return FileDataStore(open_store(cfg, "local", st.get("local_dir", "out/stage")))
    if backend == "postgres":
        return PgDataStore(connect(st["url"], "staging"), st.get("schema", "stage"), safe_url(st["url"]))
    raise SystemExit(f"unknown [staging] type '{backend}' - use one of: {', '.join(STAGING_TYPES)}")


def main():
    ap = argparse.ArgumentParser(description="look at the data the pipeline steps have stored")
    ap.add_argument("--backend", choices=STAGING_TYPES, help="default: [staging] type in config.toml")
    ap.add_argument("--config")
    sub = ap.add_subparsers(dest="cmd", required=True)
    ls = sub.add_parser("list", help="parts per step / dataset with row counts")
    ls.add_argument("step", nargs="?")
    ls.add_argument("--dataset")
    hd = sub.add_parser("head", help="first rows of a step's output")
    hd.add_argument("step")
    hd.add_argument("dataset")
    hd.add_argument("--provider")
    hd.add_argument("-n", type=int, default=5)
    args = ap.parse_args()

    ds = open_datastore(load_config(args.config), args.backend)
    print(f"({ds.where()})")
    if args.cmd == "list":
        rows = ds.parts(args.step, args.dataset)
        if not rows:
            print("nothing stored yet")
        for step, dataset, provider, part, n in rows:
            print(f"  {step:<10} {dataset:<32} {provider:<11} {part[:12]}  {n:>6} rows")
    else:
        for i, row in enumerate(ds.read(args.step, args.dataset, args.provider)):
            if i >= args.n:
                break
            print(json.dumps(row, ensure_ascii=False))


if __name__ == "__main__":
    main()
