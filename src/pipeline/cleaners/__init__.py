"""
cleaners = the middle part of the clean step. the step itself (src/pipeline/clean.py) does

    1. INPUT    find landed files, check mappings, give the cleaner a CleanInput     (fixed)
    2. CLEANER  clean(inp) -> CleanResult                                            (YOUR code)
    3. OUTPUT   check the result, add provenance, write datastore + dead letters     (fixed)

so a cleaner only has to turn ONE raw file into rows. use plain python, pandas, spark, anything.
pick it in config.toml:

    [clean]
    engine = "src.pipeline.cleaners.python_cleaner:clean"     # module:function

--------------------------------------------------------------------- what you get (CleanInput)
    inp.read_bytes() / inp.read_text()   the raw file (text without BOM)
    inp.local_path()                     a path on disk (downloaded to a temp folder if it's in s3) -
                                         for pd.read_csv(...), spark.read.json(...) etc.
    inp.file_name                        e.g. "provider_a.jsonl" -> tells you csv or jsonl
    inp.columns                          {source column: canonical field or None (= drop it)}
    inp.canonical                        the canonical field names (config.toml [canonical_schema])
    inp.dataset, inp.provider, inp.delivery, inp.raw_file_id, inp.mapping_run, inp.stored_at

--------------------------------------------------------------------- what you return (CleanResult)
    rows          list of dicts, a pandas DataFrame, or a spark DataFrame (it gets collected). each row:
                    row_no      int, which record of the file it came from (1 = first, header not counted)
                    <canonical fields>  any you leave out become null
                    issues      optional list of str, e.g. ["email: bad email: x@"]
    quarantined   rows you couldn't use -> they become dead letters. list of dicts (or a DataFrame):
                    row_no, reason, raw_line, and optionally error_type (short category, default "invalid_row")
                    and record_id

    value rules (checked by the step, a broken result fails the file and nothing is written):
      record_id         non-empty text
      updated_at        null or "YYYY-MM-DDTHH:MM:SSZ"
      deleted           true / false (null -> false)
      skills            list of text (null -> [])
      years_experience  number or null
      everything else   text or null
    NaN / numpy types from pandas are turned into plain python values for you.

    raise FileError("category", "why") (or a plain ValueError) to fail the whole file, e.g. a column that
    isn't in the mappings. the file then becomes a dead letter too, and nothing of it is written.

not your job (the step does it the same way for every cleaner): provenance fields, content_hash,
dropping exact duplicate rows, writing anything.

see template_cleaner.py for a starting point and python_cleaner.py for the default one.
"""

import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from src.deadletter import FileError  # noqa: F401  (for cleaners: from src.pipeline.cleaners import FileError)


@dataclass
class CleanInput:
    dataset: str
    provider: str
    delivery: str
    file_name: str
    raw_file_id: int
    columns: dict          # {source column: canonical field or None}
    canonical: list        # canonical field names
    mapping_run: int | None = None
    stored_at: str = ""    # s3://... or a local path, if your engine wants to read it itself
    content: bytes | None = None        # the file, if already loaded (tests pass it directly)
    loader: Callable | None = None      # how to load it otherwise
    tmp_dir: str | None = None

    def read_bytes(self):
        if self.content is None:
            self.content = self.loader()
        return self.content

    def read_text(self):
        return self.read_bytes().decode("utf-8-sig", errors="replace")  # utf-8-sig drops a BOM

    def local_path(self):
        """a real file on disk. local store -> the stored copy, s3 -> downloaded into a temp folder"""
        if self.stored_at and not self.stored_at.startswith("s3://") and Path(self.stored_at).exists():
            return self.stored_at
        folder = Path(self.tmp_dir or tempfile.mkdtemp())
        path = folder / self.file_name
        if not path.exists():
            path.write_bytes(self.read_bytes())
        return str(path)


@dataclass
class CleanResult:
    rows: Any                                   # list of dicts / pandas DataFrame / spark DataFrame
    quarantined: Any = field(default_factory=list)
