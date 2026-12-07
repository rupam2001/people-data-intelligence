"""
the one run command: the whole pipeline on one input folder -> matches.csv + enriched.jsonl

    python run.py --input synthetic_data/dataset_02_different_columns --crawler-approval-bypass
    python run.py --input <folder> --out results/        # files go to results/ (default: the current folder)
    python run.py --help

same as python -m src.run - see src/run.py for the steps and every option.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))  # so it works from any folder

from src.run import main  # noqa: E402

if __name__ == "__main__":
    main()
