#!/usr/bin/env bash
#
# Bring up the full containerized inspection-merge topology and run the
# acceptance scenario on the Docker host.
#
# Topology (see docker-compose.yml):
#   north-ds, south-ds   : two independent Datasette storage containers,
#                          each with its own SQLite file/volume
#   router               : reloadable routing proxy (stable /north/v1, /south/v1)
#   supervisor           : online merge + cutover + retirement readiness API
#   north-client,
#   south-client         : independent continuous write/readback clients
#
# The script resets the router to the pre-cutover table, builds/starts the
# stack, runs tools/acceptance.py (which drives the supervisor, performs the
# v3->v4 example, cutover, stops the North storage via `docker compose stop
# north-ds`, and asserts every rule), flushes final client reports, and tears
# the stack down.  Set KEEP_STACK=1 to leave it running for inspection.
#
# Usage:  ./deploy/docker_acceptance.sh
#         ROUTER_PORT=18080 SUPERVISOR_PORT=19090 ./deploy/docker_acceptance.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${ROOT}"

ROUTER_PORT="${ROUTER_PORT:-8080}"
SUPERVISOR_PORT="${SUPERVISOR_PORT:-9090}"

if docker compose version >/dev/null 2>&1; then
  DOCKER_COMPOSE="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
  DOCKER_COMPOSE="docker-compose"
else
  echo "[docker-accept] ERROR: neither 'docker compose' nor 'docker-compose' is available" >&2
  exit 2
fi
COMPOSE="${DOCKER_COMPOSE} -f deploy/docker-compose.yml"
echo "[docker-accept] using compose: ${DOCKER_COMPOSE}"

echo "[docker-accept] root=${ROOT} router_port=${ROUTER_PORT} supervisor_port=${SUPERVISOR_PORT}"

# Reset the routing table to the original two-upstream layout (the supervisor
# rewrites routes.json in place at cutover; the bind-mounted file persists).
cp deploy/router/routes.initial.json deploy/router/routes.json
mkdir -p reports
rm -f reports/north-client.json reports/south-client.json reports/acceptance-summary.json

cleanup() {
  if [ "${KEEP_STACK:-0}" = "1" ]; then
    echo "[docker-accept] KEEP_STACK=1 -> leaving stack running"
    return
  fi
  echo "[docker-accept] tearing down stack"
  ${COMPOSE} down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "[docker-accept] building and starting containers"
${COMPOSE} up -d --build

echo "[docker-accept] waiting for supervisor control API on 127.0.0.1:${SUPERVISOR_PORT}"
python3 - "${SUPERVISOR_PORT}" <<'PY'
import sys, time, urllib.request
port = sys.argv[1]
deadline = time.time() + 120
last = None
while time.time() < deadline:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=3) as r:
            if r.status == 200:
                print("supervisor is up")
                break
    except Exception as exc:  # noqa: BLE001
        last = exc
        time.sleep(1.0)
else:
    raise SystemExit(f"supervisor did not become ready: {last}")
PY

echo "[docker-accept] running acceptance scenario"
set +e
python3 tools/acceptance.py \
  --router-base "http://127.0.0.1:${ROUTER_PORT}" \
  --supervisor "http://127.0.0.1:${SUPERVISOR_PORT}" \
  --north-report reports/north-client.json \
  --south-report reports/south-client.json \
  --shutdown-cmd "${DOCKER_COMPOSE} -f deploy/docker-compose.yml stop north-ds" \
  --no-wait-final-reports \
  --json-out reports/acceptance-summary.json
ARC=$?
set -e

echo "[docker-accept] stopping clients to flush final reports"
${COMPOSE} stop -t 30 north-client south-client >/dev/null 2>&1 || true
sleep 2

python3 - <<'PY'
import json, os
for station in ("north", "south"):
    path = f"reports/{station}-client.json"
    if not os.path.exists(path):
        print(f"[report] {station}: missing {path}")
        continue
    rep = json.load(open(path, encoding="utf-8"))
    c = rep.get("counters", {})
    print(f"[report] {station}: final={rep.get('final')} healthy={rep.get('healthy')} "
          f"requests={c.get('requests_total')} unexpected={c.get('unexpected_failures')} "
          f"readback_bad={c.get('readback_mismatch')} "
          f"resend_bad={c.get('resend_bad')} mismatch_bad={c.get('mismatch_bad')}")
    for sample in rep.get("error_samples", [])[:5]:
        print("   error:", json.dumps(sample, ensure_ascii=False)[:300])
summary_path = "reports/acceptance-summary.json"
if os.path.exists(summary_path):
    s = json.load(open(summary_path, encoding="utf-8"))
    print(f"[report] acceptance: ok={s.get('ok')} "
          f"checks={s.get('checks_passed')}/{s.get('checks_total')}")
    for f in s.get("failures", []):
        print("   FAILURE:", f[:400])
PY

if [ "${ARC}" -ne 0 ]; then
  echo "[docker-accept] ACCEPTANCE FAILED (rc=${ARC}); inspect with: ${COMPOSE} logs"
  exit "${ARC}"
fi
echo "[docker-accept] ACCEPTANCE PASSED"
