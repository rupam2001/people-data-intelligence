"""
example cleaner using pandas - shows how to plug your own code into the clean step.

needs pandas (not in requirements.txt):  pip install pandas
use it:
    python -m src.pipeline.clean dataset_02_different_columns --redo --engine src.pipeline.cleaners.pandas_cleaner:clean
or set it in config.toml:
    [clean]
    engine = "src.pipeline.cleaners.pandas_cleaner:clean"

parsing reuses the python cleaner, because pandas' read_json / read_csv fail or silently skip on broken
lines and we want each broken line in quarantine with its reason. the cleaning itself is done on a DataFrame.
"""

import pandas as pd

from src.deadletter import FileError
from src.pipeline.cleaners import CleanInput, CleanResult
from src.pipeline.cleaners import python_cleaner as py


def clean(inp: CleanInput) -> CleanResult:
    # ---- parse + rename (one dict per good record)
    good, quarantined, unknown = [], [], set()
    for row_no, row, line, problem in py.parse_file(inp.read_bytes(), inp.file_name):
        if problem:
            quarantined.append({"row_no": row_no, "error_type": py.error_type_of(problem), "reason": problem,
                                "raw_line": line})
            continue
        mapped, unk = py.map_row(row, inp.columns)
        unknown.update(unk)
        good.append({"row_no": row_no, "raw_line": line, **mapped})
    if unknown:
        raise FileError("unknown_column", f"column(s) not in the mappings: {', '.join(sorted(unknown))} -> crawl again with --fresh")

    df = pd.DataFrame(good, columns=["row_no", "raw_line", *inp.canonical])  # missing fields -> empty
    df = df.astype(object).where(df.notna(), None)
    issues = pd.Series([[] for _ in range(len(df))], index=df.index, dtype=object)

    # ---- plain text fields: vectorised
    for f in [f for f in inp.canonical if f not in py.CLEANERS]:
        s = (df[f].astype("string").str.replace("\x00", "", regex=False)
             .str.replace(r"\s+", " ", regex=True).str.strip())
        df[f] = s.where(~s.str.lower().isin(py.NULLS))

    # ---- fields with their own rules (dates, skills, years, ...): same rules, applied per value
    for f, rule in py.CLEANERS.items():
        if f not in inp.canonical:
            continue
        res = df[f].map(rule)  # -> (value, issue)
        df[f] = res.map(lambda t: t[0]).astype(object)
        for i, (_, issue) in res.items():
            if issue:
                issues[i].append(f"{f}: {issue}")

    # ---- no id -> quarantine
    no_id = df["record_id"].isna()
    quarantined += [{"row_no": r.row_no, "error_type": "no_record_id", "reason": "no record_id", "raw_line": r.raw_line}
                    for r in df[no_id].itertuples()]
    df = df[~no_id].drop(columns="raw_line")
    df["issues"] = issues[~no_id]
    return CleanResult(df, quarantined)  # a DataFrame is fine, the step turns it into plain rows
