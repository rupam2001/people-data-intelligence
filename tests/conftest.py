# shared fixtures. `pipeline`: a small copy of dataset_01 and a config whose database (pgserver), staging and land
# folders are all in a temp folder - the whole pipeline (python run.py) runs against it, never against docker.
import csv
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "synthetic_data" / "dataset_01_standard"
ENVS = ["PDI_LOCAL", "PDI_NO_LLM", "DATABASE_URL", "METADATA_DATABASE_URL", "STAGING_DATABASE_URL",
        "DESTINATION_DATABASE_URL", "LLM_BUDGET_USD", "PDI_REVIEWER"]


def small_copy(dst, n_a=30, n_b=30, n_c=15):
    """the first records of each provider file (no _labels, no updates: tests add their own deliveries)"""
    dst.mkdir(parents=True)
    for name, n in (("provider_a.jsonl", n_a), ("provider_c.jsonl", n_c)):
        lines = (SOURCE / name).read_text().splitlines()[:n]
        (dst / name).write_text("\n".join(lines) + "\n")
    with open(SOURCE / "provider_b.csv", newline="") as f:
        rows = list(csv.reader(f))[:n_b + 1]          # resume_text has newlines: csv, not lines
    with open(dst / "provider_b.csv", "w", newline="") as f:
        csv.writer(f).writerows(rows)
    return dst


def local_config(tmp):
    text = (ROOT / "config.toml").read_text()
    for old, new in (('pg_dir = "out/pg"', f'pg_dir = "{tmp / "pg"}"'),
                     ('local_dir = "out/stage"', f'local_dir = "{tmp / "stage"}"'),
                     ('local_dir = "out/raw"', f'local_dir = "{tmp / "raw"}"'),
                     ('output_dir = "out/crawler"', f'output_dir = "{tmp / "crawler"}"')):
        assert text.count(old) == 1, old
        text = text.replace(old, new)
    path = tmp / "config.toml"
    path.write_text(text)
    return path


class Pipeline:
    def __init__(self, tmp, name):
        self.tmp = tmp
        self.input = small_copy(tmp / name)
        self.config = local_config(tmp)
        self.out = tmp / "out"

    def run(self, *extra):
        from src import run
        run.main(["--input", str(self.input), "--out", str(self.out), "--local", "--no-llm",
                  "--crawler-approval-bypass", "--no-eval", "--config", str(self.config), *extra])

    def deliver(self, provider_file, records, folder="updates"):
        """a new delivery: lines appended to <input>/updates/<file>"""
        d = self.input / folder
        d.mkdir(exist_ok=True)
        with open(d / provider_file, "a") as f:
            for r in records:
                f.write(json.dumps(r) + "\n")

    def base(self, provider_file, record_id):
        return next(json.loads(line) for line in (self.input / provider_file).read_text().splitlines()
                    if json.loads(line)["record_id"] == record_id)

    def matches(self):
        with open(self.out / "matches.csv", newline="") as f:
            return list(csv.DictReader(f))

    def enriched(self):
        return {(r["provider"], r["record_id"]): r
                for r in map(json.loads, (self.out / "enriched.jsonl").read_text().splitlines())}

    def cfg(self):
        from src.config import load_config
        return load_config(self.config)


@pytest.fixture(scope="module")
def pipeline(request, tmp_path_factory):
    """factory per test module: one temp folder, database and dataset (named after the module)"""
    import importlib.util
    if importlib.util.find_spec("pgserver") is None:
        pytest.skip("pgserver not installed")
    import os

    import src.config as config
    saved = {env: os.environ.pop(env, None) for env in ENVS}   # run.main sets some of them: put back after
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(config, "_local_uri", None)     # this module's own server, not one started before
        from src import cost
        cost.METER.reset()                         # ledger rows other tests' fakes left behind
        cost.METER.pending.clear()
        tmp = tmp_path_factory.mktemp("pipe")
        try:
            yield Pipeline(tmp, "ds_" + request.module.__name__.split(".")[-1].removeprefix("test_"))
        finally:
            for env, value in saved.items():
                os.environ.pop(env, None)
                if value is not None:
                    os.environ[env] = value
