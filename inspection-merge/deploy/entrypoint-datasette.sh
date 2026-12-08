#!/bin/sh
# Entrypoint for a station Datasette storage container.
#
# 1. Idempotently create/seed the station's own SQLite file with the
#    conventional legacy same-named batches/findings tables (the starting
#    state described in the task: auto-increment ids, first batch = 1).
# 2. Start Datasette with the inspection_merge plugin loaded.  The plugin
#    adopts the legacy tables into the station-qualified canonical schema on
#    first request, preserving every existing row.
set -eu

STATION="${STATION:-north}"
DB="/data/${STATION}.db"

echo "[entrypoint] seeding ${STATION} database at ${DB}"
python /app/inspection-merge/tools/station_seed.py --station "${STATION}" --db "${DB}"

echo "[entrypoint] starting Datasette for station=${STATION} on :8001"
exec datasette serve "${DB}" \
  --host 0.0.0.0 \
  --port 8001 \
  --plugins-dir /app/inspection-merge/plugin
