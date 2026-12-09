#!/usr/bin/env bash
#
# Start the metrology-release reference deployment interactively:
#   - seeds the exact prompt scenario (point 1: 8*2=16 -> 15*3=45 -> 16*4=64)
#     plus negative fixtures under ./demo-data/seed;
#   - starts ONE real Datasette process with the metering_release plugin,
#     publishing the v1 pair immutable with --crossdb;
#   - state/snapshots live under ./demo-data/state.
#
# Then, in another terminal, drive the correction with the admin CLI:
#
#   ./tools/metering_admin.py status
#   ./tools/metering_admin.py publish --version v2 \
#       --readings  demo-data/seed/v2/readings.db \
#       --coefficients demo-data/seed/v2/coefficients.db
#   curl -s http://127.0.0.1:8123/-/metering/report.json | python -m json.tool | head
#   ./tools/metering_admin.py releases ... (status)
#
# Override port/token/points with METERING_PORT / METERING_ADMIN_TOKEN /
# METERING_POINTS.  Ctrl-C stops the server (snapshots remain on disk).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

PY="${METERING_PYTHON:-/home/node/venv/bin/python}"
[ -x "${PY}" ] || PY="$(command -v python3)"
PORT="${METERING_PORT:-8123}"
TOKEN="${METERING_ADMIN_TOKEN:-metering-admin-token}"
POINTS="${METERING_POINTS:-2000}"

echo "[demo] using python: ${PY}"
"${PY}" -c "import datasette" 2>/dev/null || {
  echo "[demo] ${PY} lacks datasette; install with: ${PY} -m pip install -e /workspace" >&2
  exit 2
}

# Demo state is disposable: start from a clean release store so a previous
# demo run's snapshots cannot collide with the initial v1 bootstrap.
rm -rf demo-data/state
mkdir -p demo-data/state
if [ ! -f demo-data/seed-manifest.json ]; then
  echo "[demo] seeding scenario under demo-data/seed (points=${POINTS})"
  "${PY}" tools/metering_seed.py --workdir demo-data/seed --points "${POINTS}" --json \
    > demo-data/seed-manifest.json
fi

echo "[demo] starting Datasette on http://127.0.0.1:${PORT} (admin token: ${TOKEN})"
echo "[demo]   report JSON : http://127.0.0.1:${PORT}/-/metering/report.json"
echo "[demo]   report CSV  : http://127.0.0.1:${PORT}/-/metering/report.csv"
echo "[demo]   releases    : http://127.0.0.1:${PORT}/-/metering/releases"
echo "[demo]   native URLs : http://127.0.0.1:${PORT}/readings/readings.json"
echo "[demo]                          http://127.0.0.1:${PORT}/coefficients/coefficients.json"

METERING_STATE_DIR="$PWD/demo-data/state" \
METERING_ADMIN_TOKEN="${TOKEN}" \
METERING_INITIAL_VERSION="v1" \
exec "${PY}" -m datasette serve \
  "$PWD/demo-data/seed/v1/readings.db" \
  "$PWD/demo-data/seed/v1/coefficients.db" \
  --immutable "$PWD/demo-data/seed/v1/readings.db" \
  --immutable "$PWD/demo-data/seed/v1/coefficients.db" \
  --crossdb \
  --host 127.0.0.1 --port "${PORT}" \
  --plugins-dir "$PWD/plugin"
