#!/usr/bin/env bash
# shortcut for python run.py: ./run.sh <input_dir> [out_dir] [more run.py options]
#   ./run.sh synthetic_data/dataset_02_different_columns out --crawler-approval-bypass
set -e
INPUT=${1:?usage: ./run.sh <input_dir> [out_dir] [run.py options]}
OUT=${2:-out}
shift $(( $# < 2 ? $# : 2 ))
HERE="$(cd "$(dirname "$0")" && pwd)"
PY=python
[ -x "$HERE/.venv/bin/python" ] && PY="$HERE/.venv/bin/python"
exec "$PY" "$HERE/run.py" --input "$INPUT" --out "$OUT" "$@"
