"""
evaluation on its own, triggered by hand: scores a dataset's last pipeline run again, and / or runs the regression
gate on the gold sets - without running a single pipeline step. (the pipeline DAG also has an evaluate branch.)

    UI:  Trigger pdi_evaluate -> dataset_folder = synthetic_data/dataset_07_mixed_content, gate = true
    CLI: airflow dags trigger pdi_evaluate -c '{"dataset_folder": "synthetic_data/dataset_07_mixed_content"}'

    score_run  python -m src.evaluate <folder>   -> eval_runs (skipped when the dataset has no answer key)
    gate       python run_eval.py --save        -> fails the task when a score dropped below eval/baseline.json
"""
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

PROJECT = os.getenv("PDI_HOME", "/opt/people-data-intelligence")
FOLDER = "{{ params.dataset_folder }}"  # safe in a shell: the Param pattern allows no spaces / quotes / ;

with DAG(
    dag_id="pdi_evaluate",
    description="score a dataset's last run against its answer keys + the regression gate on the gold sets",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["pdi", "evaluation"],
    params={
        "dataset_folder": Param("synthetic_data/dataset_02_different_columns", type="string",
                                pattern=r"^[A-Za-z0-9_./-]+$",
                                description="the dataset whose published run to score, relative to the project"),
        "gate": Param(True, type="boolean", description="also run the regression gate (python run_eval.py)"),
    },
) as dag:
    score_run = BashOperator(task_id="score_run", bash_command=f"cd {PROJECT} && python -m src.evaluate {FOLDER}",
                             env={"PYTHONUNBUFFERED": "1"}, append_env=True,
                             execution_timeout=timedelta(minutes=10), retries=0)
    gate = BashOperator(task_id="gate",
                        bash_command=f"cd {PROJECT} && " + "{{ 'python run_eval.py --save' if params.gate else "
                                                           "'echo gate turned off' }}",
                        env={"PYTHONUNBUFFERED": "1"}, append_env=True,
                        execution_timeout=timedelta(minutes=10), retries=0)
