#!/usr/bin/env bash
#
# One-command local (no Docker) verification of the inspection-batch online
# merge solution:
#   1. runs the in-process pytest suite (business rules + merge regression);
#   2. runs the full multi-process E2E scenario (two real Datasette
#      instances + reloadable router + supervisor + two load clients) and
#      exercises the complete North retirement / cutover / shutdown flow.
#
# Uses /home/node/venv if present (the environment used to develop the
# solution); override with INSPECTION_PYTHON=/path/to/python.  The Python
# must have Datasette 1.0a47 and pytest installed (see README).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

PY="${INSPECTION_PYTHON:-/home/node/venv/bin/python}"
if [ ! -x "${PY}" ]; then
  PY="$(command -v python3)"
fi
echo "[run-local] using python: ${PY}"
"${PY}" -c "import datasette, pytest" 2>/dev/null || {
  echo "[run-local] missing datasette/pytest in ${PY}; install with:" >&2
  echo "  ${PY} -m pip install -e /workspace pytest pytest-asyncio pytest-timeout" >&2
  exit 2
}

echo "[run-local] == pytest suite (business rules + router reload) =="
"${PY}" -m pytest tests/ -q -p no:cacheprovider

echo "[run-local] == full local E2E scenario =="
SCENARIO_DURATION="${SCENARIO_DURATION:-55}" "${PY}" tools/scenario_local.py
