# postgres connections. three roles can each have their own database (config.toml):
#   get_conn(cfg)          -> [metadata]     raw_files, metadata.* (crawler), llm_cache. sql/schema.sql
#   connect(url, role)     -> any of them    (src/datastore.py uses it for [staging], src/destination.py for [destination])

import re
import time

import psycopg

from src.config import ROOT


def connect(url, role="metadata"):
    try:
        return psycopg.connect(url)
    except psycopg.OperationalError as e:
        raise SystemExit(f"can't connect to the {role} postgres at {safe_url(url)} ({str(e).strip()[:120]})\n"
                         "  -> docker compose up -d db   (or check [" + role + "] url in config.toml)\n"
                         "  -> no docker? run in local mode: python run.py --local ...  (or PDI_LOCAL=1)")


def get_conn(cfg):
    """the [metadata] database: pipeline bookkeeping + audit"""
    return connect(cfg["metadata"]["url"], "metadata")


RECONNECT_WAITS = (2, 5, 10, 20, 30)  # seconds between tries: about a minute in all


def lost(conn, error):
    """the connection is gone (server restarted / stopped / network) - not a problem with the query itself"""
    return isinstance(error, psycopg.OperationalError) and (conn.closed or conn.broken)


def retry_db(url, conn, op, what="database", waits=RECONNECT_WAITS, sleep=time.sleep, reconnect=psycopg.connect):
    """op(conn) -> result. if the connection is lost while op runs, reconnect and run op again (a few times over
    about a minute), so a database restart costs seconds, not the whole step. op must be safe to repeat.
    -> (result, conn): conn is a new connection after a reconnect - keep using that one"""
    for wait in (None,) + tuple(waits):
        if wait is not None:
            print(f"   {what}: connection lost ({str(error).strip().splitlines()[0][:80]}), "
                  f"reconnecting in {wait}s", flush=True)
            sleep(wait)
            try:
                conn = reconnect(url)
            except psycopg.OperationalError as e:
                error = e
                continue
        try:
            return op(conn), conn
        except psycopg.OperationalError as e:
            if not lost(conn, e):
                raise
            error = e
    raise error


def safe_url(url):
    """postgresql://user:secret@host:5433/db -> host:5433/db (never print passwords)"""
    return re.sub(r"^.*@", "", url or "")


def ensure_schema(conn):
    """run sql/schema.sql (the metadata tables). every statement in it is CREATE ... IF NOT EXISTS, so it is safe
    to run every time. (docker only runs that file the first time the db container is created)"""
    conn.execute((ROOT / "sql" / "schema.sql").read_text())
    conn.commit()
