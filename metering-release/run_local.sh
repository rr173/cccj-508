#!/usr/bin/env bash
#
# One-command local verification for the metering-release deliverable:
#   1. runs the in-process pytest suite (plugin API, validation all-or-
#      nothing, slow-export pinning, drain/evict lifecycle);
#   2. seeds the exact prompt scenario (point 1: 8*2=16 -> 15*3=45 ->
#      16*4=64), launches a REAL Datasette process with the plugin, and
#      runs the black-box acceptance (slow CSV overlaps two publishes,
#      multi-version drain/release while older exports still stream).
#
# Python selection: $METERING_PYTHON -> /home/node/venv/bin/python ->
# python3.  The interpreter needs datasette 1.0a47 (editable from
# /workspace), pytest, pytest-asyncio and httpx.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

PY="${METERING_PYTHON:-/home/node/venv/bin/python}"
if [ ! -x "${PY}" ]; then
  PY="$(command -v python3)"
fi
echo "[run-local] using python: ${PY}"
"${PY}" -c "import datasette, pytest, httpx" 2>/dev/null || {
  echo "[run-local] missing datasette/pytest/httpx in ${PY}" >&2
  echo "  bootstrap example:" >&2
  echo "    python3 -m venv /home/node/venv && /home/node/venv/bin/pip install -e /workspace pytest pytest-asyncio httpx" >&2
  exit 2
}

echo "[run-local] == pytest suite =="
"${PY}" -m pytest tests/ -q -p no:cacheprovider "$@"

echo "[run-local] == full local E2E scenario (real Datasette + 70 checks) =="
# 400k rows makes the gate-held slow CSV exports exceed loopback buffer
# capacity, so the in-flight pinning/drain checks exercise real backpressure.
METERING_POINTS="${METERING_POINTS:-400000}" "${PY}" tools/scenario_local.py

echo "[run-local] ALL CHECKS PASSED. Evidence: reports/local-e2e-summary.json"
