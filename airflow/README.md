# Airflow

Runs the same pipeline steps as `python run.py`, scheduled by Airflow: one task per step, each task runs
the step's own command (`python -m src.pipeline.<step> <folder>`). Standalone use doesn't change.

```
airflow/
  README.md                 this file
  Dockerfile                apache/airflow:3.0.0 + requirements.txt (CPU torch)
  requirements.txt          only what the steps import
  start.sh                  creates the "airflow" database if needed, then airflow standalone
  airflow.env               what differs inside docker: db:5432, minio:9000, host.docker.internal for the LLM
  dags/
    pdi_pipeline.py         crawl -> ... -> publish -> export (+ evaluate branch); params = run.py's options
    pdi_evaluate.py         score a dataset's last run + the regression gate, no pipeline step
  logs/                     task logs written by Airflow (not in git)
```

The whole project is mounted at `/opt/people-data-intelligence` (so code changes need no rebuild). The service is
in the project's `docker-compose.yml` next to `db` and `minio` (compose profile `airflow`).

How to start, trigger, re-run: [docs/AIRFLOW.md](../docs/AIRFLOW.md).
