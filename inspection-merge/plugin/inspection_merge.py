"""
inspection_merge -- Datasette plugin for online merging of inspection
station batch / finding data.

Conventional managed tables (the "agreed pair"):

* ``batches``  -- one row per station-local batch number:
    station        TEXT  -- station identity ("north" / "south", ...)
    id             INTEGER -- station-local integer batch number
    sample_id      TEXT  -- sample identifier
    version        INTEGER -- current review version (starts at 1, +1 per append)
    status         TEXT  -- "open" | "signed" (sign-off state)
    signed_version INTEGER -- version fixed at sign-off
    signed_at      TEXT  -- ISO timestamp of sign-off

    PRIMARY KEY (station, id)

* ``findings`` -- one row per station-local finding number:
    station        TEXT
    id             INTEGER -- station-local integer finding number
    batch_id       INTEGER -- owning batch's station-local number
    content        TEXT    -- finding content
    added_version  INTEGER -- batch version after the append that added it
    created_at     TEXT

    PRIMARY KEY (station, id)

The plugin also keeps an internal journal/idempotency table
``business_requests`` keyed by (station, request_id).  It is both the
request-idempotency store and the ordered replication journal used by the
online migration supervisor.

Business HTTP API (all JSON):

    GET  /api/inspection/v1/stations/<station>/batches/<batch_id>
    GET  /api/inspection/v1/stations/<station>/batches
    POST /api/inspection/v1/stations/<station>/batches/<batch_id>/findings
         body: {"request_id": "...", "content": "..."}
    POST /api/inspection/v1/stations/<station>/batches/<batch_id>/signoff
         body: {"request_id": "...", "version": 3}

Admin/migration API (X-Admin-Token / Bearer):

    GET  /api/inspection/v1/admin/health
    GET  /api/inspection/v1/admin/stations/<station>/export[?after_seq=N]
    POST /api/inspection/v1/admin/stations/<station>/merge

Configuration is read from plugin config ("inspection_merge") and, taking
precedence for deployment convenience, environment variables:

    INSPECTION_STATION         this instance's home station (default: "local")
    INSPECTION_ADMIN_TOKEN     shared admin token (default: "inspection-admin-token")
    INSPECTION_DATABASE        database name to manage (default: first writable db)
    INSPECTION_BUSY_TIMEOUT_MS sqlite busy timeout (default 30000)
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from typing import Any

from datasette import hookimpl
from datasette.utils.asgi import Response

PLUGIN_NAME = "inspection_merge"
API_PREFIX = "/api/inspection/v1"
# Additional path families accepted as aliases for the same contract.
API_PREFIX_ALIASES = (
    "/api/inspection/v1",
    "/api/inspection",
    "/inspection/v1",
    "/api/stations",
)

STATUS_OPEN = "open"
STATUS_SIGNED = "signed"

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


def _config(datasette) -> dict[str, Any]:
    cfg: dict[str, Any] = {}
    try:
        plugin_cfg = datasette.plugin_config(PLUGIN_NAME)
        if isinstance(plugin_cfg, dict):
            cfg.update(plugin_cfg)
    except Exception:  # pragma: no cover - config is best effort
        pass
    # Environment variables override file/plugin config.
    env_map = {
        "station": "INSPECTION_STATION",
        "admin_token": "INSPECTION_ADMIN_TOKEN",
        "database": "INSPECTION_DATABASE",
        "busy_timeout_ms": "INSPECTION_BUSY_TIMEOUT_MS",
    }
    for key, env_name in env_map.items():
        value = os.environ.get(env_name)
        if value is not None and value != "":
            cfg[key] = value
    cfg.setdefault("station", "local")
    cfg.setdefault("admin_token", "inspection-admin-token")
    cfg.setdefault("busy_timeout_ms", 30000)
    try:
        cfg["busy_timeout_ms"] = int(cfg["busy_timeout_ms"])
    except (TypeError, ValueError):
        cfg["busy_timeout_ms"] = 30000
    return cfg


# ---------------------------------------------------------------------------
# Schema management
# ---------------------------------------------------------------------------

CANONICAL_BATCHES_SQL = """
CREATE TABLE IF NOT EXISTS batches (
    station         TEXT    NOT NULL,
    id              INTEGER NOT NULL,
    sample_id       TEXT    NOT NULL DEFAULT '',
    version         INTEGER NOT NULL DEFAULT 1,
    status          TEXT    NOT NULL DEFAULT 'open',
    signed_version INTEGER,
    signed_at       TEXT,
    PRIMARY KEY (station, id)
)
"""

CANONICAL_FINDINGS_SQL = """
CREATE TABLE IF NOT EXISTS findings (
    station        TEXT    NOT NULL,
    id             INTEGER NOT NULL,
    batch_id       INTEGER NOT NULL,
    content        TEXT    NOT NULL DEFAULT '',
    added_version  INTEGER NOT NULL DEFAULT 1,
    created_at     TEXT    NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (station, id)
)
"""

REQUESTS_SQL = """
CREATE TABLE IF NOT EXISTS business_requests (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    station         TEXT    NOT NULL,
    request_id      TEXT    NOT NULL,
    method          TEXT    NOT NULL,
    path            TEXT    NOT NULL,
    operation       TEXT    NOT NULL,
    batch_id        INTEGER,
    payload_hash    TEXT    NOT NULL,
    request_json    TEXT    NOT NULL,
    response_status INTEGER NOT NULL,
    response_json   TEXT    NOT NULL,
    created_at      TEXT    NOT NULL DEFAULT (datetime('now')),
    UNIQUE (station, request_id)
)
"""

META_SQL = """
CREATE TABLE IF NOT EXISTS inspection_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
)
"""

INDEXES_SQL = [
    "CREATE INDEX IF NOT EXISTS idx_findings_station_batch "
    "ON findings(station, batch_id, id)",
    "CREATE INDEX IF NOT EXISTS idx_batches_station_status "
    "ON batches(station, status)",
    "CREATE INDEX IF NOT EXISTS idx_requests_station_seq "
    "ON business_requests(station, seq)",
]

# Module-level guard so each database file is migrated at most once per
# process.  Keyed by the database file path / Datasette database name.
_ENSURED_LOCK = threading.Lock()
_ENSURED: set[str] = set()


def _table_columns(conn: sqlite3.Connection, table: str) -> dict[str, dict[str, Any]]:
    try:
        rows = conn.execute(f'PRAGMA table_info("{table}")').fetchall()
    except sqlite3.Error:
        return {}
    cols: dict[str, dict[str, Any]] = {}
    for row in rows:
        # cid, name, type, notnull, dflt_value, pk
        cols[row[1]] = {
            "name": row[1],
            "type": (row[2] or "").upper(),
            "notnull": bool(row[3]),
            "default": row[4],
            "pk": row[5],
        }
    return cols


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    return row is not None


def _pick_column(cols: dict[str, dict[str, Any]], candidates: tuple[str, ...]) -> str | None:
    for name in candidates:
        if name in cols:
            return name
    # Case-insensitive fallback.
    lowered = {name.lower(): name for name in cols}
    for candidate in candidates:
        if candidate.lower() in lowered:
            return lowered[candidate.lower()]
    return None


def _normalize_status(value: Any, signed_flag: Any) -> tuple[str, int | None]:
    """Return (status, signed_version_hint) from legacy status columns."""
    if signed_flag is not None:
        if isinstance(signed_flag, (int, float)):
            is_signed = bool(signed_flag)
        else:
            is_signed = str(signed_flag).strip().lower() in {
                "1",
                "true",
                "yes",
                "signed",
                "signed_off",
                "signed-off",
                "confirmed",
                "approved",
                "done",
                "closed",
            }
        return (STATUS_SIGNED if is_signed else STATUS_OPEN), None
    if value is None:
        return STATUS_OPEN, None
    text = str(value).strip().lower()
    if text in {
        "signed",
        "signed_off",
        "signed-off",
        "signoff",
        "confirmed",
        "approved",
        "done",
        "closed",
        "1",
        "true",
    }:
        return STATUS_SIGNED, None
    return STATUS_OPEN, None


def _migrate_legacy_batches(conn: sqlite3.Connection, station: str) -> None:
    """Rebuild a legacy single-station ``batches`` table into canonical shape."""
    cols = _table_columns(conn, "batches")
    id_col = _pick_column(cols, ("id", "batch_id", "batch_no", "number"))
    sample_col = _pick_column(
        cols, ("sample_id", "sample_code", "sample_no", "sample_name", "sample")
    )
    version_col = _pick_column(cols, ("version", "review_version", "rev"))
    status_col = _pick_column(
        cols, ("status", "signoff_status", "review_status", "state")
    )
    signed_col = _pick_column(cols, ("signed", "is_signed", "signed_off", "is_signed_off"))
    signed_version_col = _pick_column(
        cols, ("signed_version", "reviewed_version", "signed_revision")
    )
    signed_at_col = _pick_column(
        cols, ("signed_at", "signed_time", "signoff_at", "signed_at_time")
    )

    conn.execute(CANONICAL_BATCHES_SQL.replace("CREATE TABLE IF NOT EXISTS batches",
                                                "CREATE TABLE batches_new"))
    select_parts = [f"CAST({id_col} AS INTEGER) AS id"] if id_col else "0 AS id"
    select_parts.append(f"COALESCE(CAST({sample_col} AS TEXT), '')" if sample_col else "''")
    select_parts.append(
        f"COALESCE(CAST({version_col} AS INTEGER), 1)" if version_col else "1"
    )
    # Status expression.
    if status_col:
        status_expr = (
            "CASE WHEN lower(CAST({c} AS TEXT)) IN "
            "('signed','signed_off','signed-off','signoff','confirmed','approved',"
            "'done','closed','1','true') THEN 'signed' ELSE 'open' END"
        ).format(c=status_col)
    elif signed_col:
        status_expr = (
            "CASE WHEN CAST({c} AS INTEGER) != 0 OR lower(CAST({c} AS TEXT)) IN "
            "('true','yes','signed') THEN 'signed' ELSE 'open' END"
        ).format(c=signed_col)
    else:
        status_expr = "'open'"
    select_parts.append(status_expr)
    if signed_version_col:
        select_parts.append(f"CAST({signed_version_col} AS INTEGER)")
    elif signed_col and version_col:
        select_parts.append(
            f"CASE WHEN {status_expr} = 'signed' "
            f"THEN COALESCE(CAST({version_col} AS INTEGER), 1) ELSE NULL END"
        )
    else:
        select_parts.append("NULL")
    select_parts.append(f"CAST({signed_at_col} AS TEXT)" if signed_at_col else "NULL")

    conn.execute(
        f"INSERT INTO batches_new "
        f"(station, id, sample_id, version, status, signed_version, signed_at) "
        f"SELECT ?, {', '.join(select_parts)} FROM batches",
        (station,),
    )
    conn.execute("DROP TABLE batches")
    conn.execute("ALTER TABLE batches_new RENAME TO batches")


def _migrate_legacy_findings(conn: sqlite3.Connection, station: str) -> None:
    cols = _table_columns(conn, "findings")
    if not cols:
        # No legacy findings table; create canonical directly.
        conn.execute(CANONICAL_FINDINGS_SQL)
        return
    id_col = _pick_column(cols, ("id", "finding_id", "finding_no", "number"))
    batch_col = _pick_column(cols, ("batch_id", "batch_no", "batch", "batch_ref"))
    content_col = _pick_column(
        cols, ("content", "contents", "description", "detail", "details", "message", "text")
    )
    added_version_col = _pick_column(cols, ("added_version", "version", "review_version"))
    created_col = _pick_column(cols, ("created_at", "created_time", "timestamp", "reported_at"))

    conn.execute(
        CANONICAL_FINDINGS_SQL.replace(
            "CREATE TABLE IF NOT EXISTS findings", "CREATE TABLE findings_new"
        )
    )
    select_parts = [
        f"CAST({id_col} AS INTEGER)" if id_col else "ROWID",
        f"CAST({batch_col} AS INTEGER)" if batch_col else "0",
        f"COALESCE(CAST({content_col} AS TEXT), '')" if content_col else "''",
    ]
    if added_version_col:
        select_parts.append(f"COALESCE(CAST({added_version_col} AS INTEGER), 1)")
    elif batch_col:
        select_parts.append(
            "COALESCE((SELECT b.version FROM batches b "
            "WHERE b.station = ? AND b.id = CAST(f." + batch_col + " AS INTEGER)), 1)"
        )
    else:
        select_parts.append("1")
    select_parts.append(f"CAST({created_col} AS TEXT)" if created_col else "datetime('now')")

    params: list[Any] = [station]
    sql = (
        "INSERT INTO findings_new "
        "(station, id, batch_id, content, added_version, created_at) "
        f"SELECT ?, {', '.join(select_parts)} FROM findings f"
    )
    if not added_version_col and batch_col:
        # The correlated subquery needs the station parameter first; our
        # outer SELECT already binds station as the first insert value.
        # The subquery uses a literal parameter position via a second bind.
        params.append(station)
    conn.execute(sql, params)
    conn.execute("DROP TABLE findings")
    conn.execute("ALTER TABLE findings_new RENAME TO findings")


def ensure_schema(conn: sqlite3.Connection, station: str, busy_timeout_ms: int = 30000) -> bool:
    """Create / migrate the managed schema.  Returns True if a legacy table
    was rebuilt.  Runs inside the caller's transaction."""
    conn.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
    migrated = False

    batches_exists = _table_exists(conn, "batches")
    if batches_exists and "station" not in _table_columns(conn, "batches"):
        _migrate_legacy_batches(conn, station)
        migrated = True
    else:
        conn.execute(CANONICAL_BATCHES_SQL)

    findings_exists = _table_exists(conn, "findings")
    if findings_exists and "station" not in _table_columns(conn, "findings"):
        _migrate_legacy_findings(conn, station)
        migrated = True
    else:
        conn.execute(CANONICAL_FINDINGS_SQL)

    conn.execute(REQUESTS_SQL)
    conn.execute(META_SQL)
    for index_sql in INDEXES_SQL:
        conn.execute(index_sql)
    conn.execute(
        "INSERT INTO inspection_meta(key, value) VALUES('schema_version', '1') "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value"
    )
    conn.execute(
        "INSERT INTO inspection_meta(key, value) VALUES('home_station', ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (station,),
    )
    return migrated


def initialize_database_file(path: str, station: str, *, seed: bool = False) -> None:
    """Create (and optionally seed) a station SQLite file with the canonical
    schema.  Used by the seed tool and by tests.  Opens its own connection so
    WAL mode can be set outside a Datasette transaction."""
    conn = sqlite3.connect(path)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        # autocommit-ish explicit transaction for the DDL
        conn.execute("BEGIN")
        ensure_schema(conn, station)
        if seed:
            _seed_if_empty(conn, station)
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Seed data (representative pre-existing records for both stations)
# ---------------------------------------------------------------------------

SEED_BATCHES: dict[str, list[dict[str, Any]]] = {
    "north": [
        {"id": 1, "sample_id": "SAMPLE-N-0001", "version": 2, "status": "open",
         "signed_version": None, "findings": [
             {"id": 1, "batch_id": 1, "content": "北站批次1：外观检查正常，发现轻微划痕", "added_version": 1},
             {"id": 2, "batch_id": 1, "content": "北站批次1：尺寸复测在允差内", "added_version": 2},
         ]},
        {"id": 2, "sample_id": "SAMPLE-N-0002", "version": 1, "status": "open",
         "signed_version": None, "findings": [
             {"id": 3, "batch_id": 2, "content": "北站批次2：首轮检测记录", "added_version": 1},
         ]},
        {"id": 7, "sample_id": "SAMPLE-N-HANDOVER", "version": 3, "status": "open",
         "signed_version": None, "findings": [
             {"id": 101, "batch_id": 7, "content": "北站移交批次7：版本1 初检异常项 A", "added_version": 1},
             {"id": 102, "batch_id": 7, "content": "北站移交批次7：版本2 复检确认异常项 A 成立", "added_version": 2},
             {"id": 103, "batch_id": 7, "content": "北站移交批次7：版本3 补充金相记录", "added_version": 3},
         ]},
        {"id": 8, "sample_id": "SAMPLE-N-REVIEW-8", "version": 1, "status": "open",
         "signed_version": None, "findings": [
             {"id": 201, "batch_id": 8, "content": "北站审阅批次8：待签核", "added_version": 1},
         ]},
        {"id": 9, "sample_id": "SAMPLE-N-SIGNED-9", "version": 2, "status": "signed",
         "signed_version": 2, "signed_at": "2026-12-01T09:00:00Z", "findings": [
             {"id": 301, "batch_id": 9, "content": "北站已签核批次9：发现 X", "added_version": 1},
             {"id": 302, "batch_id": 9, "content": "北站已签核批次9：复核发现 Y", "added_version": 2},
         ]},
    ],
    "south": [
        {"id": 1, "sample_id": "SAMPLE-S-0001", "version": 3, "status": "open",
         "signed_version": None, "findings": [
             {"id": 1, "batch_id": 1, "content": "南站批次1：与北站同编号但完全独立的发现一", "added_version": 1},
             {"id": 2, "batch_id": 1, "content": "南站批次1：独立发现二", "added_version": 2},
             {"id": 3, "batch_id": 1, "content": "南站批次1：独立发现三（当前版本3）", "added_version": 3},
         ]},
        {"id": 2, "sample_id": "SAMPLE-S-0002", "version": 2, "status": "open",
         "signed_version": None, "findings": [
             {"id": 4, "batch_id": 2, "content": "南站批次2：发现甲", "added_version": 1},
             {"id": 5, "batch_id": 2, "content": "南站批次2：发现乙", "added_version": 2},
         ]},
        {"id": 7, "sample_id": "SAMPLE-S-HANDOVER", "version": 2, "status": "open",
         "signed_version": None, "findings": [
             {"id": 101, "batch_id": 7, "content": "南站同编号批次7：南站自己的版本1发现", "added_version": 1},
             {"id": 102, "batch_id": 7, "content": "南站同编号批次7：南站自己的版本2发现", "added_version": 2},
         ]},
        {"id": 8, "sample_id": "SAMPLE-S-REVIEW-8", "version": 1, "status": "open",
         "signed_version": None, "findings": [
             {"id": 201, "batch_id": 8, "content": "南站审阅批次8：待签核", "added_version": 1},
         ]},
        {"id": 9, "sample_id": "SAMPLE-S-SIGNED-9", "version": 1, "status": "signed",
         "signed_version": 1, "signed_at": "2026-12-02T10:30:00Z", "findings": [
             {"id": 301, "batch_id": 9, "content": "南站已签核批次9：独立签核记录", "added_version": 1},
         ]},
    ],
}


def _seed_if_empty(conn: sqlite3.Connection, station: str) -> None:
    count = conn.execute(
        "SELECT COUNT(*) AS c FROM batches WHERE station=?", (station,)
    ).fetchone()["c"]
    if count:
        return
    for batch in SEED_BATCHES.get(station, []):
        conn.execute(
            "INSERT INTO batches(station,id,sample_id,version,status,signed_version,signed_at) "
            "VALUES(?,?,?,?,?,?,?)",
            (
                station,
                batch["id"],
                batch["sample_id"],
                batch["version"],
                batch["status"],
                batch.get("signed_version"),
                batch.get("signed_at"),
            ),
        )
        for finding in batch.get("findings", []):
            conn.execute(
                "INSERT INTO findings(station,id,batch_id,content,added_version,created_at) "
                "VALUES(?,?,?,?,?,COALESCE(?,datetime('now')))",
                (
                    station,
                    finding["id"],
                    finding["batch_id"],
                    finding["content"],
                    finding["added_version"],
                    finding.get("created_at"),
                ),
            )


# ---------------------------------------------------------------------------
# Domain service
# ---------------------------------------------------------------------------


class BusinessConflict(Exception):
    def __init__(self, code: str, message: str, status: int = 409, details: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.details = details or {}


class InvalidRequest(Exception):
    def __init__(self, message: str, details: dict | None = None):
        super().__init__(message)
        self.message = message
        self.status = 400
        self.code = "invalid_request"
        self.details = details or {}


class NotFound(Exception):
    def __init__(self, code: str, message: str, details: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = 404
        self.details = details or {}


def fingerprint(operation: str, station: str, batch_id: int, semantic: dict[str, Any]) -> str:
    canonical = {
        "op": operation,
        "station": station,
        "batch_id": batch_id,
        **semantic,
    }
    blob = json.dumps(canonical, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def finding_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "batch_id": row["batch_id"],
        "content": row["content"],
        "added_version": row["added_version"],
        "created_at": row["created_at"],
    }


def batch_to_dict(row: sqlite3.Row, findings: list[sqlite3.Row] | None = None) -> dict[str, Any]:
    data = {
        "station": row["station"],
        "id": row["id"],
        "sample_id": row["sample_id"],
        "version": row["version"],
        "status": row["status"],
        "signed_version": row["signed_version"],
        "signed_at": row["signed_at"],
    }
    if findings is not None:
        data["findings"] = [finding_to_dict(f) for f in findings]
        data["finding_count"] = len(findings)
    return data


def load_batch(conn: sqlite3.Connection, station: str, batch_id: int) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM batches WHERE station=? AND id=?", (station, batch_id)
    ).fetchone()


def load_findings(conn: sqlite3.Connection, station: str, batch_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM findings WHERE station=? AND batch_id=? ORDER BY id",
        (station, batch_id),
    ).fetchall()


def batch_snapshot(conn: sqlite3.Connection, station: str, batch_id: int) -> dict[str, Any]:
    row = load_batch(conn, station, batch_id)
    if row is None:
        raise NotFound("batch_not_found", f"站点 {station} 不存在批次 {batch_id}")
    return batch_to_dict(row, load_findings(conn, station, batch_id))


def _extract_request_fields(body: Any) -> dict[str, Any]:
    if not isinstance(body, dict):
        raise InvalidRequest("请求体必须是 JSON 对象")
    request_id = body.get("request_id") or body.get("requestId") or body.get("idempotency_key") \
        or body.get("request_no")
    if request_id is None or not str(request_id).strip():
        raise InvalidRequest("缺少请求号 request_id")
    request_id = str(request_id).strip()
    return {"request_id": request_id, "body": body}


def _error_envelope(exc: Exception) -> dict[str, Any]:
    return {
        "ok": False,
        "error": getattr(exc, "code", "internal_error"),
        "message": getattr(exc, "message", str(exc)),
        "details": getattr(exc, "details", {}) or {},
    }


def process_write(
    conn: sqlite3.Connection,
    *,
    station: str,
    batch_id: int,
    operation: str,
    path: str,
    raw_body: dict[str, Any],
) -> tuple[int, dict[str, Any], bool]:
    """Execute one business write inside the caller's IMMEDIATE transaction.

    Returns ``(http_status, response_body, replayed)``.  Every well-formed
    write request -- including business conflicts -- is persisted in
    ``business_requests`` atomically with its outcome so that a later resend
    (possibly after the cutover to the merged store) replays the original
    result.
    """
    fields = _extract_request_fields(raw_body)
    request_id = fields["request_id"]
    body = fields["body"]

    existing = conn.execute(
        "SELECT * FROM business_requests WHERE station=? AND request_id=?",
        (station, request_id),
    ).fetchone()
    if existing is not None:
        # The fingerprint must match the original semantic content.
        if existing["payload_hash"] == _hash_for(operation, station, batch_id, body):
            stored = json.loads(existing["response_json"])
            return int(existing["response_status"]), stored, True
        raise BusinessConflict(
            "request_id_content_mismatch",
            f"请求号 {request_id} 在站点 {station} 已用于不同内容的写入",
            status=409,
            details={
                "station": station,
                "request_id": request_id,
                "error": "same_request_id_different_content",
            },
        )

    # Run the state machine.  Business-level outcomes (conflicts and missing
    # batches) are still recorded as the original result of this request.
    try:
        if operation == "append_finding":
            status, payload = _do_append(conn, station, batch_id, body)
            semantic = {"content": _content_of(body)}
        elif operation == "signoff":
            status, payload = _do_signoff(conn, station, batch_id, body)
            semantic = {"version": _version_of(body)}
        else:  # pragma: no cover - routes only map known operations
            raise InvalidRequest(f"未知操作 {operation}")
    except (BusinessConflict, NotFound) as exc:
        status = exc.status
        payload = _error_envelope(exc)
        if operation == "append_finding":
            semantic = {"content": _content_of(body)}
        else:
            semantic = {"version": _version_of(body)}

    payload_hash = fingerprint(operation, station, batch_id, semantic)
    conn.execute(
        "INSERT INTO business_requests"
        "(station, request_id, method, path, operation, batch_id, payload_hash, "
        "request_json, response_status, response_json) "
        "VALUES(?,?,?,?,?,?,?,?,?,?)",
        (
            station,
            request_id,
            "POST",
            path,
            operation,
            batch_id,
            payload_hash,
            json.dumps(body, ensure_ascii=False, sort_keys=True),
            status,
            json.dumps(payload, ensure_ascii=False, sort_keys=True),
        ),
    )
    return status, payload, False


def _content_of(body: dict[str, Any]) -> str:
    content = body.get("content")
    if content is None:
        content = body.get("finding") or body.get("text") or body.get("detail") or body.get("message")
    if not isinstance(content, str):
        raise InvalidRequest("发现内容 content 必须是字符串")
    if content == "":
        raise InvalidRequest("发现内容 content 不能为空")
    return content


def _version_of(body: dict[str, Any]) -> int:
    version = body.get("version")
    if version is None:
        version = body.get("review_version") or body.get("reviewed_version")
    if isinstance(version, bool):
        raise InvalidRequest("签核版本 version 必须是整数")
    try:
        version_int = int(version)
    except (TypeError, ValueError):
        raise InvalidRequest("签核版本 version 必须是整数")
    if version_int < 1:
        raise InvalidRequest("签核版本 version 必须 >= 1")
    return version_int


def _hash_for(operation: str, station: str, batch_id: int, body: dict[str, Any]) -> str:
    if operation == "append_finding":
        return fingerprint(operation, station, batch_id, {"content": _content_of(body)})
    return fingerprint(operation, station, batch_id, {"version": _version_of(body)})


def _do_append(
    conn: sqlite3.Connection, station: str, batch_id: int, body: dict[str, Any]
) -> tuple[int, dict[str, Any]]:
    content = _content_of(body)
    batch = load_batch(conn, station, batch_id)
    if batch is None:
        raise NotFound("batch_not_found", f"站点 {station} 不存在批次 {batch_id}")
    if batch["status"] == STATUS_SIGNED:
        snapshot = batch_snapshot(conn, station, batch_id)
        raise BusinessConflict(
            "batch_signed",
            f"批次 {station}/{batch_id} 已签核于版本 {batch['signed_version']}，不再接受追加发现",
            details={
                "station": station,
                "batch_id": batch_id,
                "signed_version": batch["signed_version"],
                "batch": snapshot,
            },
        )

    current_version = int(batch["version"])
    new_version = current_version + 1
    next_finding_id = conn.execute(
        "SELECT COALESCE(MAX(id), 0) + 1 AS next_id FROM findings WHERE station=?",
        (station,),
    ).fetchone()["next_id"]
    created_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    conn.execute(
        "INSERT INTO findings(station,id,batch_id,content,added_version,created_at) "
        "VALUES(?,?,?,?,?,?)",
        (station, next_finding_id, batch_id, content, new_version, created_at),
    )
    conn.execute(
        "UPDATE batches SET version=? WHERE station=? AND id=?",
        (new_version, station, batch_id),
    )
    new_finding = conn.execute(
        "SELECT * FROM findings WHERE station=? AND id=?", (station, next_finding_id)
    ).fetchone()
    snapshot = batch_snapshot(conn, station, batch_id)
    payload = {
        "ok": True,
        "result": "finding_appended",
        "station": station,
        "batch_id": batch_id,
        "previous_version": current_version,
        "version": new_version,
        "idempotent_replay": False,
        "finding": finding_to_dict(new_finding),
        "batch": snapshot,
    }
    return 200, payload


def _do_signoff(
    conn: sqlite3.Connection, station: str, batch_id: int, body: dict[str, Any]
) -> tuple[int, dict[str, Any]]:
    reviewed_version = _version_of(body)
    batch = load_batch(conn, station, batch_id)
    if batch is None:
        raise NotFound("batch_not_found", f"站点 {station} 不存在批次 {batch_id}")

    if batch["status"] == STATUS_SIGNED:
        snapshot = batch_snapshot(conn, station, batch_id)
        raise BusinessConflict(
            "already_signed",
            f"批次 {station}/{batch_id} 已签核（固定版本 {batch['signed_version']}）",
            details={
                "station": station,
                "batch_id": batch_id,
                "signed_version": batch["signed_version"],
                "submitted_version": reviewed_version,
                "batch": snapshot,
            },
        )

    current_version = int(batch["version"])
    if reviewed_version != current_version:
        snapshot = batch_snapshot(conn, station, batch_id)
        raise BusinessConflict(
            "version_conflict",
            f"签核版本 {reviewed_version} 与当前版本 {current_version} 不一致；"
            f"请以版本 {current_version} 重新审阅签核",
            details={
                "station": station,
                "batch_id": batch_id,
                "submitted_version": reviewed_version,
                "current_version": current_version,
                "batch": snapshot,
            },
        )

    signed_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    findings = load_findings(conn, station, batch_id)
    finding_count = len(findings)
    # Fix the reviewed version and its findings: the status flip makes the
    # batch immutable; record the fixed snapshot fingerprint for audit.
    digest = hashlib.sha256(
        "|".join(f"{f['id']}:{f['content']}" for f in findings).encode("utf-8")
    ).hexdigest()
    conn.execute(
        "UPDATE batches SET status=?, signed_version=?, signed_at=? "
        "WHERE station=? AND id=?",
        (STATUS_SIGNED, reviewed_version, signed_at, station, batch_id),
    )
    # Store the fixation fingerprint in inspection_meta per batch.
    conn.execute(
        "INSERT INTO inspection_meta(key, value) VALUES(?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (f"signoff_fingerprint:{station}:{batch_id}",
         json.dumps({"version": reviewed_version, "finding_count": finding_count,
                     "fingerprint": digest, "signed_at": signed_at})),
    )
    snapshot = batch_snapshot(conn, station, batch_id)
    payload = {
        "ok": True,
        "result": "batch_signed",
        "station": station,
        "batch_id": batch_id,
        "signed_version": reviewed_version,
        "finding_count": finding_count,
        "findings_fingerprint": digest,
        "idempotent_replay": False,
        "batch": snapshot,
    }
    return 200, payload


# ---------------------------------------------------------------------------
# Datasette plugin
# ---------------------------------------------------------------------------


class InspectionMergePlugin:
    """Thin request layer; all logic lives in the module-level service."""


def _resolve_database(datasette, cfg: dict[str, Any]):
    wanted = cfg.get("database")
    databases = getattr(datasette, "databases", {}) or {}
    if wanted and wanted in databases:
        return databases[wanted]
    # Prefer an explicitly named managed db; otherwise the first real file
    # database (skip Datasette internals / in-memory).
    candidates = [
        db for name, db in databases.items()
        if not str(name).startswith("_") and name not in ("memory",)
    ]
    if candidates:
        return candidates[0]
    if databases:
        return next(iter(databases.values()))
    return None


def _db_key(db) -> str:
    path = getattr(db, "path", None)
    if path:
        return f"path:{path}"
    return f"name:{getattr(db, 'name', id(db))}"


async def _ensure_for_request(datasette, cfg: dict[str, Any], station: str | None = None):
    db = _resolve_database(datasette, cfg)
    if db is None:
        raise RuntimeError("inspection_merge: no database available")
    key = _db_key(db)
    if key in _ENSURED:
        return db
    default_station = station or cfg["station"]
    with _ENSURED_LOCK:
        if key in _ENSURED:
            return db

        def _do(conn):
            conn.row_factory = sqlite3.Row
            ensure_schema(conn, default_station, cfg["busy_timeout_ms"])

        await db.execute_write_fn(_do)
        _ENSURED.add(key)
    return db


def _json_error(exc: Exception) -> Response:
    if isinstance(exc, BusinessConflict):
        return Response.json(
            {"ok": False, "error": exc.code, "message": exc.message,
             "details": exc.details},
            status=exc.status,
        )
    if isinstance(exc, InvalidRequest):
        return Response.json(
            {"ok": False, "error": exc.code, "message": exc.message,
             "details": exc.details},
            status=exc.status,
        )
    if isinstance(exc, NotFound):
        return Response.json(
            {"ok": False, "error": exc.code, "message": exc.message,
             "details": exc.details},
            status=exc.status,
        )
    return Response.json(
        {"ok": False, "error": "internal_error", "message": str(exc)},
        status=500,
    )


def _admin_authorized(request, cfg: dict[str, Any]) -> bool:
    token = cfg.get("admin_token") or ""
    provided = request.headers.get("x-admin-token") or ""
    auth = request.headers.get("authorization") or ""
    if auth.startswith("Bearer "):
        provided = provided or auth[7:].strip()
    if not token:
        return True
    return bool(provided) and _constant_time_eq(str(provided), str(token))


def _constant_time_eq(a: str, b: str) -> bool:
    import hmac

    return hmac.compare_digest(a.encode("utf-8"), b.encode("utf-8"))


# -- views -----------------------------------------------------------------


async def view_batch_get(request, datasette):
    cfg = _config(datasette)
    try:
        station = request.url_vars["station"]
        batch_id = int(request.url_vars["batch_id"])
        db = await _ensure_for_request(datasette, cfg, station)

        def _read(conn):
            conn.row_factory = sqlite3.Row
            return batch_snapshot(conn, station, batch_id)

        snapshot = await db.execute_fn(_read)
        return Response.json({"ok": True, "station": station, "batch": snapshot})
    except Exception as exc:  # noqa: BLE001
        return _json_error(exc)


async def view_batch_item(request, datasette):
    # Same path for GET (read) -- other methods are not supported here.
    if request.method != "GET":
        return Response.json(
            {"ok": False, "error": "method_not_allowed",
             "message": f"不支持的方法 {request.method}"},
            status=405, headers={"Allow": "GET"},
        )
    return await view_batch_get(request, datasette)


async def view_findings_collection(request, datasette):
    # GET returns the batch with its findings; POST appends a finding.
    if request.method == "GET":
        return await view_batch_get(request, datasette)
    if request.method == "POST":
        return await _write_view(request, datasette, "append_finding")
    return Response.json(
        {"ok": False, "error": "method_not_allowed",
         "message": f"不支持的方法 {request.method}"},
        status=405, headers={"Allow": "GET, POST"},
    )


async def view_signoff_action(request, datasette):
    if request.method != "POST":
        return Response.json(
            {"ok": False, "error": "method_not_allowed",
             "message": f"不支持的方法 {request.method}"},
            status=405, headers={"Allow": "POST"},
        )
    return await _write_view(request, datasette, "signoff")


async def view_batches_list(request, datasette):
    cfg = _config(datasette)
    try:
        station = request.url_vars["station"]
        status_filter = request.args.get("status")
        db = await _ensure_for_request(datasette, cfg, station)

        def _read(conn):
            conn.row_factory = sqlite3.Row
            if status_filter:
                rows = conn.execute(
                    "SELECT * FROM batches WHERE station=? AND status=? ORDER BY id",
                    (station, status_filter),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM batches WHERE station=? ORDER BY id", (station,)
                ).fetchall()
            result = []
            for row in rows:
                item = batch_to_dict(row)
                item["finding_count"] = conn.execute(
                    "SELECT COUNT(*) AS c FROM findings WHERE station=? AND batch_id=?",
                    (station, row["id"]),
                ).fetchone()["c"]
                result.append(item)
            return result

        batches = await db.execute_fn(_read)
        return Response.json({"ok": True, "station": station, "batches": batches})
    except Exception as exc:  # noqa: BLE001
        return _json_error(exc)


async def _write_view(request, datasette, operation: str):
    cfg = _config(datasette)
    try:
        station = request.url_vars["station"]
        batch_id = int(request.url_vars["batch_id"])
        try:
            body = await request.json()
        except Exception:
            raise InvalidRequest("请求体不是合法 JSON")
        if not isinstance(body, dict):
            raise InvalidRequest("请求体必须是 JSON 对象")
        db = await _ensure_for_request(datasette, cfg, station)
        path = request.path

        def _do(conn):
            conn.row_factory = sqlite3.Row
            return process_write(
                conn,
                station=station,
                batch_id=batch_id,
                operation=operation,
                path=path,
                raw_body=body,
            )

        status, payload, replayed = await db.execute_write_fn(_do)
        headers = {"X-Idempotent-Replay": "1"} if replayed else {"X-Idempotent-Replay": "0"}
        if replayed and isinstance(payload, dict):
            # The journal stores the *original* envelope (with the original
            # marker); mark this delivery as a replay for the caller.
            payload["idempotent_replay"] = True
        return Response.json(payload, status=status, headers=headers)
    except Exception as exc:  # noqa: BLE001
        return _json_error(exc)


async def view_admin_health(request, datasette):
    cfg = _config(datasette)
    db = _resolve_database(datasette, cfg)
    db_name = getattr(db, "name", None) if db else None
    return Response.json(
        {
            "ok": True,
            "service": PLUGIN_NAME,
            "version": "1.0.0",
            "home_station": cfg["station"],
            "database": db_name,
            "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
    )


async def view_admin_export(request, datasette):
    cfg = _config(datasette)
    if not _admin_authorized(request, cfg):
        return Response.json(
            {"ok": False, "error": "admin_unauthorized", "message": "管理员令牌无效"},
            status=401,
        )
    try:
        station = request.url_vars["station"]
        after_seq_raw = request.args.get("after_seq")
        after_seq = int(after_seq_raw) if after_seq_raw not in (None, "") else 0
        db = await _ensure_for_request(datasette, cfg, station)

        def _read(conn):
            conn.row_factory = sqlite3.Row
            # Consistent snapshot for the full export.
            conn.commit()
            conn.execute("BEGIN")
            try:
                max_seq = conn.execute(
                    "SELECT COALESCE(MAX(seq),0) AS m FROM business_requests WHERE station=?",
                    (station,),
                ).fetchone()["m"]
                if after_seq > 0:
                    reqs = conn.execute(
                        "SELECT * FROM business_requests WHERE station=? AND seq>? ORDER BY seq",
                        (station, after_seq),
                    ).fetchall()
                    return {
                        "station": station,
                        "max_seq": int(max_seq),
                        "after_seq": after_seq,
                        "requests": [dict(r) for r in reqs],
                    }
                batches = conn.execute(
                    "SELECT * FROM batches WHERE station=? ORDER BY id", (station,)
                ).fetchall()
                findings = conn.execute(
                    "SELECT * FROM findings WHERE station=? ORDER BY id", (station,)
                ).fetchall()
                reqs = conn.execute(
                    "SELECT * FROM business_requests WHERE station=? ORDER BY seq",
                    (station,),
                ).fetchall()
                return {
                    "station": station,
                    "max_seq": int(max_seq),
                    "batches": [dict(r) for r in batches],
                    "findings": [dict(r) for r in findings],
                    "requests": [dict(r) for r in reqs],
                }
            finally:
                conn.commit()

        export = await db.execute_fn(_read)
        return Response.json({"ok": True, "export": export})
    except Exception as exc:  # noqa: BLE001
        return _json_error(exc)


async def view_admin_journal_head(request, datasette):
    cfg = _config(datasette)
    if not _admin_authorized(request, cfg):
        return Response.json(
            {"ok": False, "error": "admin_unauthorized", "message": "管理员令牌无效"},
            status=401,
        )
    try:
        station = request.url_vars["station"]
        db = await _ensure_for_request(datasette, cfg, station)

        def _read(conn):
            return conn.execute(
                "SELECT COALESCE(MAX(seq),0) AS m FROM business_requests WHERE station=?",
                (station,),
            ).fetchone()["m"]

        max_seq = await db.execute_fn(_read)
        return Response.json({"ok": True, "station": station, "max_seq": int(max_seq)})
    except Exception as exc:  # noqa: BLE001
        return _json_error(exc)


async def view_admin_merge(request, datasette):
    cfg = _config(datasette)
    if not _admin_authorized(request, cfg):
        return Response.json(
            {"ok": False, "error": "admin_unauthorized", "message": "管理员令牌无效"},
            status=401,
        )
    try:
        station = request.url_vars["station"]
        try:
            payload = await request.json()
        except Exception:
            raise InvalidRequest("请求体不是合法 JSON")
        if not isinstance(payload, dict):
            raise InvalidRequest("请求体必须是导出对象")
        db = await _ensure_for_request(datasette, cfg, station)

        def _write(conn):
            conn.row_factory = sqlite3.Row
            counts = {"batches": 0, "findings": 0, "requests": 0}
            for b in payload.get("batches", []) or []:
                conn.execute(
                    "INSERT INTO batches(station,id,sample_id,version,status,"
                    "signed_version,signed_at) VALUES(?,?,?,?,?,?,?) "
                    "ON CONFLICT(station,id) DO UPDATE SET "
                    "sample_id=excluded.sample_id, version=excluded.version, "
                    "status=excluded.status, signed_version=excluded.signed_version, "
                    "signed_at=excluded.signed_at "
                    "WHERE excluded.version >= batches.version",
                    (
                        station,
                        int(b["id"]),
                        b.get("sample_id", ""),
                        int(b.get("version", 1)),
                        b.get("status", STATUS_OPEN),
                        b.get("signed_version"),
                        b.get("signed_at"),
                    ),
                )
                counts["batches"] += 1
            for f in payload.get("findings", []) or []:
                conn.execute(
                    "INSERT OR IGNORE INTO findings(station,id,batch_id,content,"
                    "added_version,created_at) VALUES(?,?,?,?,?,?)",
                    (
                        station,
                        int(f["id"]),
                        int(f["batch_id"]),
                        f.get("content", ""),
                        int(f.get("added_version", 1)),
                        f.get("created_at"),
                    ),
                )
                counts["findings"] += 1
            for r in payload.get("requests", []) or []:
                # NOTE: do NOT carry the source ``seq`` into this table:
                # ``seq`` is the local AUTOINCREMENT primary key of the merged
                # store and South's own journal rows already occupy that key
                # space.  The source sequence is only a North-side replication
                # cursor; idempotency/verification keys on (station,
                # request_id).  Inserting an explicit seq would collide with
                # the local PK and OR IGNORE would silently drop the row.
                conn.execute(
                    "INSERT OR IGNORE INTO business_requests"
                    "(station,request_id,method,path,operation,batch_id,"
                    "payload_hash,request_json,response_status,response_json,created_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        station,
                        r["request_id"],
                        r.get("method", "POST"),
                        r.get("path", ""),
                        r.get("operation", ""),
                        r.get("batch_id"),
                        r.get("payload_hash", ""),
                        r.get("request_json", "{}"),
                        int(r.get("response_status", 200)),
                        r.get("response_json", "{}"),
                        r.get("created_at"),
                    ),
                )
                counts["requests"] += 1
            max_seq = conn.execute(
                "SELECT COALESCE(MAX(seq),0) AS m FROM business_requests WHERE station=?",
                (station,),
            ).fetchone()["m"]
            return {"ok": True, "station": station, "counts": counts, "max_seq": int(max_seq)}

        result = await db.execute_write_fn(_write)
        return Response.json(result)
    except Exception as exc:  # noqa: BLE001
        return _json_error(exc)


async def view_index(request, datasette):
    return Response.json(
        {
            "ok": True,
            "service": PLUGIN_NAME,
            "endpoints": {
                "batch_get": "/api/inspection/v1/stations/{station}/batches/{batch_id}",
                "batch_list": "/api/inspection/v1/stations/{station}/batches",
                "append": "/api/inspection/v1/stations/{station}/batches/{batch_id}/findings",
                "signoff": "/api/inspection/v1/stations/{station}/batches/{batch_id}/signoff",
                "export": "/api/inspection/v1/admin/stations/{station}/export",
                "merge": "/api/inspection/v1/admin/stations/{station}/merge",
            },
        }
    )


# -- route registration ----------------------------------------------------


def _routes_for_prefix(prefix: str):
    return [
        (rf"^{prefix}/?$", view_index),
        (rf"^{prefix}/stations/(?P<station>[^/]+)/batches/(?P<batch_id>[0-9]+)/?$",
         view_batch_item),
        (rf"^{prefix}/stations/(?P<station>[^/]+)/batches/(?P<batch_id>[0-9]+)/findings/?$",
         view_findings_collection),
        (rf"^{prefix}/stations/(?P<station>[^/]+)/batches/(?P<batch_id>[0-9]+)/signoff/?$",
         view_signoff_action),
        (rf"^{prefix}/stations/(?P<station>[^/]+)/batches/?$", view_batches_list),
        (rf"^{prefix}/admin/health/?$", view_admin_health),
        (rf"^{prefix}/admin/stations/(?P<station>[^/]+)/journal-head/?$",
         view_admin_journal_head),
        (rf"^{prefix}/admin/stations/(?P<station>[^/]+)/export/?$", view_admin_export),
        (rf"^{prefix}/admin/stations/(?P<station>[^/]+)/merge/?$", view_admin_merge),
    ]


def _routes_for_direct_station_prefix(prefix: str):
    """Alias family where the station is the first path segment after prefix,
    e.g. /api/north/batches/1 (natural guesses for external callers)."""
    return [
        (rf"^{prefix}/(?P<station>[^/]+)/batches/(?P<batch_id>[0-9]+)/?$",
         view_batch_item),
        (rf"^{prefix}/(?P<station>[^/]+)/batches/(?P<batch_id>[0-9]+)/findings/?$",
         view_findings_collection),
        (rf"^{prefix}/(?P<station>[^/]+)/batches/(?P<batch_id>[0-9]+)/signoff/?$",
         view_signoff_action),
        (rf"^{prefix}/(?P<station>[^/]+)/batches/?$", view_batches_list),
    ]


@hookimpl
def register_routes(datasette):
    routes = []
    for prefix in API_PREFIX_ALIASES:
        routes.extend(_routes_for_prefix(prefix))
    # Extra natural aliases: /api/<station>/batches/... and /v1/<station>/...
    for prefix in ("/api", "/api/v1", "/v1"):
        routes.extend(_routes_for_direct_station_prefix(prefix))
    return routes
