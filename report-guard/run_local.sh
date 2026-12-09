#!/usr/bin/env bash
#
# One-command local verification for the report-guard deliverable:
#   1. in-process pytest suite (status API/auth, pause gate for HTML/JSON/CSV,
#      cancellation of executing + queued calls, fast-report recovery under
#      load, cross-db/same-db isolation, permission passthrough);
#   2. the full real-process E2E scenario: seed the exact prompt topology
#      (slow report >=20s built only from SQLite built-ins, 2 SQL threads so
#      2 execute + 1 queue), launch a REAL Datasette subprocess with the
#      plugin, and run the black-box acceptance including the 5s pause /
#      5s fast-report timing gates.
#
# Python selection: $REPORT_GUARD_PYTHON -> /home/node/venv/bin/python -> python3
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

PY="${REPORT_GUARD_PYTHON:-/home/node/venv/bin/python}"
if [ ! -x "${PY}" ]; then
  PY="$(command -v python3)"
fi
echo "[run-local] using python: ${PY}"
"${PY}" -c "import datasette, pytest, httpx" 2>/dev/null || {
  echo "[run-local] missing datasette/pytest/httpx in ${PY}" >&2
  echo "  bootstrap example:" >&2
  echo "    python3 -m venv /home/node/venv && /home/node/venv/bin/pip install -e /workspace pytest pytest-asyncio httpx psutil" >&2
  exit 2
}

echo "[run-local] == pytest suite =="
"${PY}" -m pytest tests/ -q -p no:cacheprovider "$@"

echo "[run-local] == full local E2E scenario (real Datasette + acceptance) =="
# Default: calibrated ~26M-row slow burn measured directly (>=20s evidence).
# Fast iteration during development:
#   REPORT_GUARD_SLOW_ITERATIONS=4000000 REPORT_GUARD_MEASURE_SLOW=0 ./run_local.sh
"${PY}" tools/scenario_local.py

echo "[run-local] ALL CHECKS PASSED. Evidence: reports/local-e2e-summary.json"
