# settings: config.toml, with env vars (and .env) winning where they're named below

import json
import os

from dotenv import load_dotenv

load_dotenv()


# ---------------------------------------------------------------- config.toml
# every pipeline step reads the same root config.toml (the crawler does too).
# env vars win over the file, handy for docker / airflow where "localhost" is different.
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load_config(path=None):
    with open(path or ROOT / "config.toml", "rb") as f:
        cfg = tomllib.load(f)
    # three storage roles: [metadata] (bookkeeping), [staging] (step outputs), [destination] (final results).
    # staging / destination postgres urls default to the metadata one
    meta = cfg.setdefault("metadata", {"type": "postgres"})
    meta["url"] = os.getenv("METADATA_DATABASE_URL") or os.getenv("DATABASE_URL") or meta.get("url")
    for role, env in [("staging", "STAGING_DATABASE_URL"), ("destination", "DESTINATION_DATABASE_URL")]:
        sec = cfg.setdefault(role, {})
        sec["url"] = os.getenv(env) or sec.get("url") or meta["url"]
    for env, key in [("S3_ENDPOINT", "endpoint"), ("S3_ACCESS_KEY", "access_key"), ("S3_SECRET_KEY", "secret_key")]:
        if os.getenv(env):
            cfg["s3"][key] = os.environ[env]
    if local_mode():
        apply_local(cfg)
    return cfg


# ---------------------------------------------------------------- local mode: no docker, no minio
# PDI_LOCAL=1 (env or .env), or python run.py --local: postgres 16 + pgvector from the pgserver pip package,
# started in [local] pg_dir and stopped when the last process using it exits (the data stays). staging and land
# use local folders instead of minio. every command honours it, because they all load their config here.
LOCAL_ENV = "PDI_LOCAL"
_local_uri = None


def use_local(flag):
    """a --local option was given -> local mode for this process and the ones it starts"""
    if flag:
        os.environ[LOCAL_ENV] = "1"


def local_mode():
    return os.getenv(LOCAL_ENV, "").strip().lower() in ("1", "true", "yes", "on")


def start_local_postgres(pg_dir):
    """-> connection url of the local server (started once per process; another process reuses it)"""
    global _local_uri
    if _local_uri is None:
        try:
            import pgserver
        except ImportError:
            import sys
            raise SystemExit("local mode needs the pgserver package (pip install pgserver). it is only built for "
                             f"python 3.9 - 3.12, this is {sys.version.split()[0]}: make the venv with python 3.12, "
                             "or use docker (docker compose up -d) without --local") from None
        Path(pg_dir).parent.mkdir(parents=True, exist_ok=True)   # out/ isn't in a fresh clone (git-ignored)
        forget_dead_users(Path(pg_dir))
        _local_uri = pgserver.get_server(pg_dir, cleanup_mode="stop").get_uri()
    return _local_uri


def forget_dead_users(pg_dir):
    """pgserver stops the server when the last process in .handle_pids.json exits. a process that was killed never
    removes itself, and then the server would never stop - so drop pids that aren't running any more"""
    import psutil  # comes with pgserver

    path = pg_dir / ".handle_pids.json"
    try:
        pids = json.loads(path.read_text())
    except (OSError, ValueError):
        return
    alive = [p for p in pids if psutil.pid_exists(p)]
    if alive != pids:
        path.write_text(json.dumps(alive))


def apply_local(cfg, uri=None):
    """point every storage role at the local postgres + local folders. uri: for tests (no server started)"""
    local = cfg.get("local", {})
    uri = uri or start_local_postgres(ROOT / local.get("pg_dir", "out/pg"))
    for role in ("metadata", "staging", "destination"):
        cfg.setdefault(role, {})["url"] = uri
    cfg["staging"]["type"] = "local"
    cfg["staging"].setdefault("local_dir", "out/stage")
    cfg.setdefault("land", {})["store"] = "local"
    cfg["land"].setdefault("local_dir", "out/raw")
    # the crawler and child processes read the db from the env first - point them here too
    for env in ("DATABASE_URL", "METADATA_DATABASE_URL", "STAGING_DATABASE_URL", "DESTINATION_DATABASE_URL"):
        os.environ[env] = uri
    cfg["local_mode"] = True
    return cfg
