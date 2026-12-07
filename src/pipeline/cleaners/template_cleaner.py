"""
template for your own cleaner. copy this file (e.g. my_cleaner.py), write clean(), then point the step at it:

    config.toml:   [clean]
                   engine = "src.pipeline.cleaners.my_cleaner:clean"
    or once:       python -m src.pipeline.clean <dataset> --redo --engine src.pipeline.cleaners.my_cleaner:clean

the full contract (what you get, what you must return, value rules) is in __init__.py next to this file.
working examples: python_cleaner.py (default, plain python) and pandas_cleaner.py.
"""

from src.pipeline.cleaners import CleanInput, CleanResult


def clean(inp: CleanInput) -> CleanResult:
    # 1. read the file:   inp.read_text()  or  inp.local_path()  (csv if inp.file_name ends with .csv, else jsonl)
    # 2. rename columns:  inp.columns = {source column: canonical field or None (drop)}
    # 3. clean values so they follow the rules in __init__.py (dates as YYYY-MM-DDTHH:MM:SSZ, ...)
    # 4. rows you can't use -> quarantined, with the record number and a reason
    #
    # spark sketch:
    #   df = spark.read.json(inp.local_path())            # or spark.read.csv(..., header=True)
    #   for src, dst in inp.columns.items():
    #       df = df.withColumnRenamed(src, dst) if dst else df.drop(src)
    #   ... clean ...
    #   return CleanResult(df, quarantined=[])             # the step collects the spark DataFrame
    rows = []         # [{"row_no": 1, "record_id": "A1", "candidate_name": "...", ..., "issues": []}]
    quarantined = []  # [{"row_no": 7, "reason": "not valid json", "raw_line": "..."}]
    raise NotImplementedError("write your cleaning code here")
    return CleanResult(rows, quarantined)
