#!/usr/bin/env bash
# container entry (replaces the image entrypoint, which would check the airflow database before it exists):
# make sure airflow's own database exists in our postgres, then the image entrypoint -> scheduler + UI in one process
set -e
python - <<'PY'
import psycopg
with psycopg.connect("postgresql://pdi:pdi@db:5432/pdi", autocommit=True) as c:
    if not c.execute("SELECT 1 FROM pg_database WHERE datname = 'airflow'").fetchone():
        c.execute("CREATE DATABASE airflow")
        print("created database airflow")
PY
exec /entrypoint airflow standalone   # the image's own entrypoint (waits for the db, then runs it)
