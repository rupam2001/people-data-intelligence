# the airflow DAG must run the same steps, in the same order, as python -m src.run.
# airflow isn't installed locally, so the DAG file is read (ast), not imported.
# run: python -m pytest tests/test_airflow_dag.py -q

import ast
import re
from pathlib import Path

from src.run import BRANCHES, CRAWL, STEPS

DAG_FILE = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "pdi_pipeline.py"


def dag_steps(name="STEPS", file=DAG_FILE):
    tree = ast.parse(file.read_text())
    node = next(n for n in tree.body if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == name)
    return ast.literal_eval(node.value)


def test_same_steps_in_same_order_as_run():
    tasks = [t for t, _, _ in dag_steps()]
    assert tasks[:2] == [CRAWL[0], "check_mappings"]
    assert tasks[2:] == [name for name, _ in STEPS]


def test_each_task_runs_its_own_step_module():
    for task, command, minutes in dag_steps():
        module = command.split()[0]
        expected = {"check_mappings": "src.pipeline.clean", "export": "src.export_local"}.get(task, f"src.pipeline.{task}")
        assert module == expected
        assert (Path(__file__).resolve().parents[1] / (module.replace(".", "/") + ".py")).exists()
        assert "{folder}" in command and minutes > 0


def test_dataset_param_cannot_inject_shell():
    patterns = re.findall(r'pattern=r"([^"]+)"', DAG_FILE.read_text())
    assert len(patterns) == 2  # dataset_folder + out_folder both end up in the shell command
    for pattern in patterns:
        assert re.fullmatch(pattern, "synthetic_data/dataset_02_different_columns")
        for bad in ["x; rm -rf /", "a b", "$(id)", "x`id`", "a'b", "a|b"]:
            assert not re.fullmatch(pattern, bad)


def test_branches_match_run_and_hang_off_publish():
    assert [t for t, _, _ in dag_steps("BRANCHES")] == [name for name, _ in BRANCHES] == ["evaluate"]
    assert dag_steps("BRANCHES")[0][1].split()[0] == "src.evaluate"
    assert 'tasks["publish"] >> BashOperator' in DAG_FILE.read_text()   # next to export, not after it


def test_run_options_reach_the_shell_only_as_flags_or_numbers():
    text = DAG_FILE.read_text()
    for param in ["crawler_approval_bypass", "skip_crawl", "allow_review", "no_llm"]:
        assert f'"{param}": Param(False, type="boolean"' in text
    assert '"budget_usd": Param(None, type=["null", "number"]' in text
    assert '"max_enrich": Param(None, type=["null", "integer"]' in text
    assert "skip_on_exit_code=SKIPPED" in text and 'trigger_rule="none_failed"' in text


def test_evaluate_dag_can_run_on_its_own():
    text = (DAG_FILE.parent / "pdi_evaluate.py").read_text()
    assert 'dag_id="pdi_evaluate"' in text and "python -m src.evaluate" in text and "run_eval.py" in text
    for pattern in re.findall(r'pattern=r"([^"]+)"', text):
        assert not re.fullmatch(pattern, "x; rm -rf /")
