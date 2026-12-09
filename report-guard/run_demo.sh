#!/usr/bin/env bash
#
# Start the Report Guard reference deployment interactively:
#   - seeds the prompt topology under ./demo-data (ops.db with the slow
#     built-in-CREATE recursive report slow_daily + fast_summary;
#     analytics.db with the same-named fast slow_daily; guard-config.json
#     with num_sql_threads=2 and sql_time_limit_ms=120000);
#   - starts ONE real Datasette process with the report_guard plugin.
#
# Open the admin console:
#   http://127.0.0.1:8123/-/report-guard/?token=report-guard-admin-token
#
# In another terminal, drive load and handling with the admin CLI / curl:
#   ./tools/guard_admin.py status --format table
#   for i in 1 2 3; do curl -s "http://127.0.0.1:8123/ops/slow_daily.json?iterations=12000000" & done
#   curl -H "X-Admin-Token: report-guard-admin-token" \
#        http://127.0.0.1:8123/-/report-guard/status.json
#   ./tools/guard_admin.py pause  ops slow_daily
#   ./tools/guard_admin.py resume ops slow_daily
#
# Override port/token/slow iterations with REPORT_GUARD_PORT /
# REPORT_GUARD_ADMIN_TOKEN / REPORT_GUARD_SLOW_ITERATIONS. Ctrl-C stops it.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

PY="${REPORT_GUARD_PYTHON:-/home/node/venv/bin/python}"
[ -x "${PY}" ] || PY="$(command -v python3)"
PORT="${REPORT_GUARD_PORT:-8123}"
TOKEN="${REPORT_GUARD_ADMIN_TOKEN:-report-guard-admin-token}"
SLOW_N="${REPORT_GUARD_SLOW_ITERATIONS:-12000000}"

echo "[demo] using python: ${PY}"
"${PY}" -c "import datasette" 2>/dev/null || {
  echo "[demo] ${PY} lacks datasette; install with: ${PY} -m pip install -e /workspace pytest pytest-asyncio httpx" >&2
  exit 2
}

mkdir -p demo-data
if [ ! -f demo-data/guard-config.json ]; then
  echo "[demo] seeding topology under demo-data (slow iterations=${SLOW_N})"
  "${PY}" tools/report_seed.py demo-data \
    --slow-iterations "${SLOW_N}" --no-measure --token "${TOKEN}"
fi

echo "[demo] starting Datasette on http://127.0.0.1:${PORT} (admin token: ${TOKEN})"
echo "[demo]   admin console : http://127.0.0.1:${PORT}/-/report-guard/?token=${TOKEN}"
echo "[demo]   status JSON   : http://127.0.0.1:${PORT}/-/report-guard/status.json"
echo "[demo]   status CSV    : http://127.0.0.1:${PORT}/-/report-guard/status.csv"
echo "[demo]   slow report   : http://127.0.0.1:${PORT}/ops/slow_daily.json?iterations=${SLOW_N}"
echo "[demo]   fast report   : http://127.0.0.1:${PORT}/ops/fast_summary.json"
echo "[demo]   cross-db name : http://127.0.0.1:${PORT}/analytics/slow_daily.json"

REPORT_GUARD_ADMIN_TOKEN="${TOKEN}" \
exec "${PY}" -m datasette serve \
  "$PWD/demo-data/ops.db" \
  "$PWD/demo-data/analytics.db" \
  --immutable "$PWD/demo-data/ops.db" \
  --immutable "$PWD/demo-data/analytics.db" \
  --config "$PWD/demo-data/guard-config.json" \
  --host 127.0.0.1 --port "${PORT}" \
  --plugins-dir "$PWD/plugin"
