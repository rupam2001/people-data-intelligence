"""the evaluation gate: python run_eval.py [--llm] [--update-baseline] [--show-wrong]. exit 1 on a regression.
see src/evaluate/gate.py and docs/EVALUATION.md"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from src.evaluate.gate import main  # noqa: E402

sys.exit(main())
