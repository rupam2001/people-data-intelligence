"""
the People Data Intelligence pipeline as an Airflow DAG. one task per step, each running the SAME command as standalone:

    crawl >> check_mappings >> land >> clean >> merge >> enrich >> normalize >> resolve >> profiles >> embed
          >> publish >> export
             publish >> evaluate
    task "clean"  =  cd /opt/people-data-intelligence && python -m src.pipeline.clean <folder>

so Airflow only schedules, retries and keeps logs - the work is done by our code, exactly as in the terminal
(python run.py runs the same steps in the same order; tests/test_airflow_dag.py checks they match).
nothing from src/ is imported here (parsing the DAG stays fast, Airflow never loads torch / pyarrow).

behaves like run.py:
- crawl maps the columns. mappings that need review stop the run at check_mappings, unless
  crawler_approval_bypass is set. skip_crawl: mappings already committed (the crawl task shows as skipped).
- embed failing (model download, provider down) doesn't stop the output: the task shows as skipped and publish
  goes on without new vectors (search falls back to keywords). run embed again later.
- evaluate is a branch next to export: it scores the run against the dataset's answer keys (skipped when there
  are none) and never holds export up. to score again without re-running anything: the pdi_evaluate DAG.
- budget_usd / no_llm: the same as run.py --budget / --no-llm, for every task.

trigger with a dataset folder (relative to the project):
    UI:  Trigger -> dataset_folder = <folder>
    CLI: airflow dags trigger pdi_pipeline -c '{"dataset_folder": "<folder>", "crawler_approval_bypass": true}'

re-run from one step: clear that task (+ downstream) in the UI. every step skips what it already did, so a retry
never duplicates data. a step that fails exits 1 -> the task fails and the later steps don't run.
"""

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

PROJECT = os.getenv("PDI_HOME", "/opt/people-data-intelligence")  # where the project is mounted in the container
SKIPPED = 99  # exit code that marks a task as skipped instead of failed

# same order as CRAWL + STEPS in src/run.py (tests/test_airflow_dag.py checks they match).
# (task, command after "python -m", timeout in minutes). {folder} = the dataset folder param
STEPS = [
    ("crawl", "src.pipeline.crawl {folder}{bypass}{review}", 30),  # the LLM (or rules) maps the columns
    ("check_mappings", "src.pipeline.clean {folder} --check-mappings{review}", 5),
    ("land", "src.pipeline.land {folder}", 30),
    ("clean", "src.pipeline.clean {folder}{review}", 30),
    ("merge", "src.pipeline.merge {folder}", 30),
    ("enrich", "src.pipeline.enrich {folder}{cap}", 240),       # the LLM: slow the first time, cached after
    ("normalize", "src.pipeline.normalize {folder}", 30),
    ("resolve", "src.pipeline.resolve {folder}", 30),
    ("profiles", "src.pipeline.profiles {folder}", 30),
    ("embed", "src.pipeline.embed {folder}", 60),           # first run downloads the embedding model
    ("publish", "src.pipeline.publish {folder}", 30),
    ("export", "src.export_local {folder} --out {out}", 5),  # destination -> matches.csv + enriched.jsonl
]

# branches: start after publish, in parallel with export (same list as BRANCHES in src/run.py)
BRANCHES = [
    ("evaluate", "src.evaluate {folder}", 10),               # scores -> eval_runs. no answer key: skipped
]

# jinja, filled in from the params. everything that reaches the shell is either fixed text, a validated pattern
# (folders: no spaces / quotes / ;) or a number
FOLDER = "{{ params.dataset_folder }}"
OUT = "{{ params.out_folder }}"
REVIEW = "{{ ' --allow-review' if params.allow_review else '' }}"
BYPASS = "{{ ' --approval-bypass' if params.crawler_approval_bypass else '' }}"
CAP = "{{ (' --max-enrich %d' % params.max_enrich) if params.max_enrich is not none else '' }}"
ENV = ("{{ ('LLM_BUDGET_USD=%s ' % params.budget_usd) if params.budget_usd is not none else '' }}"
       "{{ 'PDI_NO_LLM=1 ' if params.no_llm else '' }}")
SKIP_CRAWL = ("{{ 'echo skip_crawl is set: using the committed mappings; exit " + str(SKIPPED) + "; ' "
              "if params.skip_crawl else '' }}")


def command(cmd):
    return f"cd {PROJECT} && {ENV}python -m " + cmd.format(folder=FOLDER, review=REVIEW, bypass=BYPASS, out=OUT,
                                                           cap=CAP)


with DAG(
    dag_id="pdi_pipeline",
    description="crawl -> land -> clean -> ... -> publish -> export for one dataset folder (same steps as run.py)",
    schedule=None,              # run on demand (trigger)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,          # one run at a time: two runs on the same dataset would race on its staging data
    tags=["pdi"],
    params={
        "dataset_folder": Param("synthetic_data/dataset_02_different_columns", type="string",
                                pattern=r"^[A-Za-z0-9_./-]+$",
                                description="folder with the provider files, relative to the project"),
        "out_folder": Param("out", type="string", pattern=r"^[A-Za-z0-9_./-]+$",
                            description="where export writes matches.csv + enriched.jsonl, relative to the project"),
        "crawler_approval_bypass": Param(False, type="boolean",
                                         description="crawl: accept the mappings without a human review"),
        "skip_crawl": Param(False, type="boolean", description="the mappings are already committed: don't crawl"),
        "allow_review": Param(False, type="boolean",
                              description="crawl / clean: use mappings even if some columns still need review"),
        "max_enrich": Param(None, type=["null", "integer"], minimum=0,
                            description="enrich: at most this many records to the LLM, the rest by text rules. "
                                        "empty = no limit"),
        "budget_usd": Param(None, type=["null", "number"], minimum=0,
                            description="LLM spending limit in USD per LLM task (crawl, enrich). empty = config"),
        "no_llm": Param(False, type="boolean", description="no LLM at all: rules for column mapping and free text"),
    },
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
) as dag:
    tasks, previous = {}, None
    for task_id, cmd, minutes in STEPS:
        bash = command(cmd)
        if task_id == "crawl":
            bash = SKIP_CRAWL + bash
        if task_id == "embed":   # like run.py: without vectors the output files still come out
            bash += (" || { echo '!! embed failed: publishing without new vectors, search uses keywords only. "
                     f"run embed again later'; exit {SKIPPED}; }}")
        task = BashOperator(
            task_id=task_id,
            bash_command=bash,
            env={"PYTHONUNBUFFERED": "1"},   # step output shows up in the task log as it happens
            append_env=True,                 # keep the container's env (db / minio addresses, keys)
            execution_timeout=timedelta(minutes=minutes),
            retries=0 if task_id in ("check_mappings", "embed") else 1,  # waiting won't commit mappings
            skip_on_exit_code=SKIPPED,
            trigger_rule="none_failed",      # runs after a skipped crawl / embed, never after a failed step
        )
        if previous:
            previous >> task
        tasks[task_id] = previous = task
    for task_id, cmd, minutes in BRANCHES:  # off publish, next to export: neither waits for the other
        tasks["publish"] >> BashOperator(
            task_id=task_id, bash_command=command(cmd),
            env={"PYTHONUNBUFFERED": "1"}, append_env=True, execution_timeout=timedelta(minutes=minutes), retries=0,
        )
