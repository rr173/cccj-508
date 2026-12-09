"""
metering_release -- in-process atomic release management for a metrology
laboratory's pair of read-only SQLite databases.

The lab runs ONE Datasette process publishing two read-only libraries:

* ``readings``     -- raw measurement readings (原始读数), keyed by 测点编号
                      (measurement point id);
* ``coefficients`` -- the matching calibration coefficients (校准系数), keyed
                      by the same point id.

Reports join the two libraries across databases on the point id.  The same
point number stays in use across corrections, so replacing the files on disk
behind a long-running Datasette is not enough: Datasette keeps its own
connections/caches and there is no in-process way to activate a *pair* of
corrected files together.

This plugin adds that missing release machinery:

* An admin submits a prepared pair of read-only SQLite files plus a new
  release version label (JSON paths or multipart upload).  The pair is
  validated *before* the live pointer moves: both files must open and every
  table/column the report needs must exist.  Any failure leaves both online
  databases on the previous release and returns a detailed error.
* Every published release is copied into an immutable, versioned snapshot
  directory and activated atomically.  The original Datasette database
  names, table URLs and the cross-database report entry keep working.
* Each request is pinned to the release that was current when it entered the
  ASGI stack.  The canonical report endpoint executes its cross-database SQL
  on a dedicated connection that ATTACHes exactly that release's two files,
  so a single report query can never mix versions (the task's 8*2=16 vs
  15*3=45 vs mixed 24/30 invariant).
* A CSV export holds one pinned connection/cursor for its whole lifetime:
  header through last row belong to one release even when the client reads
  slowly and several newer releases are published meanwhile.
* Leases/reference counts track active readers per release.  ``GET
  /-/metering/releases`` reports which old versions are drainable;
  ``POST .../releases/<version>/release`` closes the generation databases
  and removes the snapshot once no reader remains.  A release still serving
  an in-flight export is refused with 409 and its reader count.

Every report/export response carries ``X-Metering-Release`` (and a
fingerprint header); JSON bodies additionally contain ``release_version``
and a ``release`` object; the HTML report shows a visible badge.

HTTP contract (all JSON unless noted):

Reader endpoints (open, like the published Datasette):

    GET  /-/metering/                         plugin/service index
    GET  /-/metering/health                   liveness + current version
    GET  /-/metering/current                  current release detail
    GET  /-/metering/releases                 all releases + drain state
    GET  /-/metering/releases/<version>       one release detail
    GET  /-/metering/report[.json|.csv|.html] cross-db calibration report
                                              (?format=json|csv|html also)

Admin endpoints (token required when configured):

    POST /-/metering/releases                 publish a new pair
             JSON: {"version": "v2",
                    "readings_path": "/abs/readings-v2.db",
                    "coefficients_path": "/abs/coefficients-v2.db",
                    "note": "..."}
             or multipart/form-data with fields ``version`` and file parts
             ``readings`` and ``coefficients``.
    POST /-/metering/releases/<version>/release
                                              evict a drained old release

The same routes are also mounted under ``/api/metering/v1`` and
``/api/metering``.  Admin token: ``X-Admin-Token`` header,
``Authorization: Bearer`` or ``?token=``; configuration key
``plugins.metering_release.admin_token`` or env ``METERING_ADMIN_TOKEN``
(default dev token ``metering-admin-token``; set ``admin_enabled: false`` /
``METERING_ADMIN_ENABLED=0`` to disable auth).
"""

from __future__ import annotations

import asyncio
import collections
import contextvars
import csv
import hashlib
import html as html_lib
import io
import json
import os
import re
import shutil
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from datasette import hookimpl
from datasette.utils import escape_sqlite
from datasette.utils.asgi import Response

PLUGIN_NAME = "metering_release"

# Route prefix families.  The primary prefix is Datasette's own plugin/admin
# namespace (/-/...); the /api aliases give scripted callers stable,
# convention-shaped URLs.
API_PREFIXES = ("/-/metering", "/api/metering/v1", "/api/metering")

HEADER_RELEASE = "X-Metering-Release"
HEADER_FINGERPRINT = "X-Metering-Release-Fingerprint"

VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
ALIAS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
BEARER_RE = re.compile(r"^Bearer\s+(.+)$", re.IGNORECASE)

# Canonical metrology contract used by the reference seed/acceptance.  The
# role keys are the ATTACH aliases used by the pinned report connection and
# the default report SQL; the on-disk Datasette database names are discovered
# independently (and can be overridden in plugin config ``pair``).
DEFAULT_PAIR_SPEC: dict[str, dict[str, Any]] = {
    "readings": {
        "database": None,  # auto-detect
        "table": "readings",
        "columns": ["point_id", "reading"],
        "alias": "readings",
        "label": "原始读数库",
    },
    "coefficients": {
        "database": None,
        "table": "coefficients",
        "columns": ["point_id", "coefficient"],
        "alias": "coefficients",
        "label": "校准系数库",
    },
}

DEFAULT_REPORT_SQL = """
SELECT
    r.point_id      AS point_id,
    r.reading       AS reading,
    c.coefficient   AS coefficient,
    r.reading * c.coefficient AS result
FROM readings.readings AS r
JOIN coefficients.coefficients AS c
  ON c.point_id = r.point_id
ORDER BY r.point_id
""".strip()

# Request-scoped pin: the Release that the current ASGI request entered
# under.  Set by the asgi_wrapper middleware and read by the resolution/
# execution wrappers and the report view.
_PIN_VAR: contextvars.ContextVar["Release | None"] = contextvars.ContextVar(
    "metering_release_pin", default=None
)


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sanitize_version_for_filename(version: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", version)


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class MeteringError(Exception):
    """Base class for API failures with an HTTP status and machine code."""

    status = 400
    code = "metering_error"

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        status: int | None = None,
        details: dict[str, Any] | None = None,
        errors: list[dict[str, Any]] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if code:
            self.code = code
        if status is not None:
            self.status = status
        self.details = details or {}
        self.errors = errors or []

    def to_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"ok": False, "error": self.code, "message": self.message}
        if self.details:
            payload["details"] = self.details
        if self.errors:
            payload["errors"] = self.errors
        return payload


class AuthError(MeteringError):
    status = 401
    code = "unauthorized"


class BadPublishRequest(MeteringError):
    status = 400
    code = "bad_publish_request"


class VersionConflict(MeteringError):
    status = 409
    code = "version_exists"


class ReleaseNotFound(MeteringError):
    status = 404
    code = "release_not_found"


class ReleaseBusy(MeteringError):
    status = 409
    code = "release_busy"


class CannotReleaseCurrent(MeteringError):
    status = 409
    code = "cannot_release_current"


class PublishValidationError(MeteringError):
    status = 422
    code = "validation_failed"


class SchemaCheckError(Exception):
    """A submitted SQLite file fails the table/column contract."""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


def _as_bool(value: Any, default: bool = True) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def resolve_config(datasette) -> dict[str, Any]:
    """Merge plugin config (``plugins.metering_release``) with env overrides."""
    cfg: dict[str, Any] = {}
    try:
        plugin_cfg = datasette.plugin_config(PLUGIN_NAME)
        if isinstance(plugin_cfg, dict):
            cfg.update(plugin_cfg)
    except Exception:  # pragma: no cover - config is best effort
        pass

    env_str = {
        "state_dir": "METERING_STATE_DIR",
        "admin_token": "METERING_ADMIN_TOKEN",
        "initial_version": "METERING_INITIAL_VERSION",
        "report_sql": "METERING_REPORT_SQL",
        "report_name": "METERING_REPORT_NAME",
    }
    for key, env_name in env_str.items():
        value = os.environ.get(env_name)
        if value is not None and value != "":
            cfg[key] = value
    if os.environ.get("METERING_ADMIN_ENABLED") is not None:
        cfg["admin_enabled"] = _as_bool(os.environ["METERING_ADMIN_ENABLED"])

    cfg.setdefault("state_dir", str(Path.cwd() / ".metering-release"))
    cfg.setdefault("admin_token", "metering-admin-token")
    cfg["admin_enabled"] = _as_bool(cfg.get("admin_enabled"), default=True)
    cfg.setdefault("initial_version", "v1")
    cfg.setdefault("report_sql", DEFAULT_REPORT_SQL)
    cfg.setdefault("report_name", "calibration_report")

    # Normalize the pair contract, layering user config over the defaults.
    raw_pair = cfg.get("pair")
    pair: dict[str, dict[str, Any]] = {}
    if isinstance(raw_pair, dict):
        for role, default_spec in DEFAULT_PAIR_SPEC.items():
            user_spec = raw_pair.get(role)
            spec = dict(default_spec)
            if isinstance(user_spec, dict):
                spec.update({k: v for k, v in user_spec.items() if v is not None})
            elif isinstance(user_spec, str):
                # Shorthand: pair: { readings: readings.db } means the
                # Datasette database name to adopt.
                spec["database"] = user_spec
            pair[role] = spec
        # Allow entirely custom role sets too (advanced deployments).
        for role, user_spec in raw_pair.items():
            if role in pair:
                continue
            if isinstance(user_spec, dict):
                spec = dict(user_spec)
                spec.setdefault("table", role)
                spec.setdefault("columns", [])
                spec.setdefault("alias", role)
                pair[role] = spec
    else:
        pair = {role: dict(spec) for role, spec in DEFAULT_PAIR_SPEC.items()}
    cfg["pair"] = pair

    # Sanity-check aliases used in ATTACH statements.
    for role, spec in pair.items():
        alias = str(spec.get("alias") or role)
        if not ALIAS_RE.match(alias):
            raise ValueError(f"metering_release: invalid ATTACH alias for role {role!r}: {alias!r}")
        spec["alias"] = alias
    return cfg


# ---------------------------------------------------------------------------
# SQLite inspection / snapshotting
# ---------------------------------------------------------------------------


def _sqlite_uri(path: Path, *, immutable: bool = False, mode_ro: bool = True) -> str:
    from urllib.parse import quote

    qs = "immutable=1" if immutable else ("mode=ro" if mode_ro else "")
    return f"file:{quote(str(path.resolve()), safe='/')}?{qs}" if qs else f"file:{quote(str(path.resolve()), safe='/')}"


def probe_database(path: Path, table: str, required_columns: list[str]) -> dict[str, Any]:
    """Open ``path`` read-only and verify the report contract.

    Returns ``{"table": actual_name, "columns": [actual names...],
    "row_count": int}``.  Raises :class:`SchemaCheckError` for an
    unopenable/wrong file or a missing table/column.
    """
    try:
        conn = sqlite3.connect(_sqlite_uri(path), uri=True, timeout=15)
    except sqlite3.Error as exc:
        raise SchemaCheckError(
            "file_unreadable", f"SQLite 文件无法打开：{path}（{exc}）", {"path": str(path), "reason": str(exc)}
        ) from exc
    try:
        try:
            conn.execute("PRAGMA query_only=1")
            master = conn.execute(
                "SELECT name, type FROM sqlite_master WHERE type IN ('table','view')"
            ).fetchall()
        except sqlite3.DatabaseError as exc:
            raise SchemaCheckError(
                "file_unreadable",
                f"文件不是有效的 SQLite 数据库或已损坏：{path}（{exc}）",
                {"path": str(path), "reason": str(exc)},
            ) from exc

        tables = {str(name).lower(): str(name) for name, kind in master if kind == "table"}
        actual_table = tables.get(table.lower())
        if actual_table is None:
            raise SchemaCheckError(
                "missing_table",
                f"缺少报表所需的表 {table!r}（文件 {path.name}）",
                {
                    "path": str(path),
                    "expected_table": table,
                    "available_tables": sorted(tables.values()),
                },
            )

        # PRAGMA table_info does not accept bound identifiers; the name came
        # from sqlite_master so only double-quote escaping is needed.
        quoted = '"' + actual_table.replace('"', '""') + '"'
        col_rows = conn.execute(f"PRAGMA table_info({quoted})").fetchall()
        actual_columns = {str(row[1]).lower(): str(row[1]) for row in col_rows}
        missing = [c for c in required_columns if str(c).lower() not in actual_columns]
        if missing:
            raise SchemaCheckError(
                "missing_column",
                f"表 {actual_table!r} 缺少报表所需的列：{', '.join(missing)}（文件 {path.name}）",
                {
                    "path": str(path),
                    "table": actual_table,
                    "missing_columns": missing,
                    "available_columns": sorted(actual_columns.values()),
                },
            )

        count = conn.execute(
            f"SELECT COUNT(*) FROM {escape_sqlite(actual_table)}"
        ).fetchone()[0]
        return {
            "table": actual_table,
            "columns": [actual_columns[str(c).lower()] for c in required_columns],
            "row_count": int(count),
        }
    finally:
        conn.close()


def backup_sqlite(source: Path, destination: Path) -> None:
    """Consistent one-file snapshot via the SQLite online backup API."""
    source_uri = _sqlite_uri(source, mode_ro=True)
    src = sqlite3.connect(source_uri, uri=True, timeout=30)
    try:
        dst = sqlite3.connect(str(destination))
        try:
            src.backup(dst)
        finally:
            dst.close()
    finally:
        src.close()


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fp:
        while True:
            chunk = fp.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


# ---------------------------------------------------------------------------
# Release / lease model
#
# NOTE: these are plain classes (not @dataclass) because Datasette loads
# --plugins-dir modules via module_from_path(), which does not register the
# module in sys.modules; dataclass string-annotation resolution would then
# fail with AttributeError while processing the class.
# ---------------------------------------------------------------------------


class Lease:
    """A reference counted reader of one :class:`Release`."""

    def __init__(self, manager: "ReleaseManager", release: "Release", kind: str):
        self.manager = manager
        self.release = release
        self.kind = kind
        self.id = uuid.uuid4().hex[:12]
        self.started_at = utcnow_iso()
        self.closed = False

    def close(self) -> None:
        self.manager._close_lease(self)

    def __enter__(self) -> "Lease":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


class Release:
    """An immutable, versioned pair of snapshot databases + generation DBs."""

    def __init__(
        self,
        version: str,
        seq: int,
        dir: Path,
        files: dict[str, str],
        created_at: str,
        note: str = "",
        sources: dict[str, dict[str, Any]] | None = None,
        validation: dict[str, dict[str, Any]] | None = None,
        fingerprints: dict[str, str] | None = None,
        sizes: dict[str, int] | None = None,
    ):
        self.version = version
        self.seq = seq
        self.dir = dir
        self.files = files
        self.created_at = created_at
        self.note = note
        self.sources = sources or {}
        self.validation = validation or {}
        self.fingerprints = fingerprints or {}
        self.sizes = sizes or {}
        # "current" | "serving" (superseded, retained) | "released"
        self.state = "serving"
        self.current = False
        self.reader_count = 0
        self.export_count = 0
        self.leases: set[Lease] = set()
        # Datasette Database generation objects keyed by stable ds name.
        self.dbs: dict[str, Any] = {}
        self.memory_db: Any = None
        self.released_at: str | None = None

    def fingerprint_short(self) -> str:
        joined = "".join(self.fingerprints.get(role, "") for role in sorted(self.files))
        return hashlib.sha256(joined.encode("utf-8")).hexdigest()[:12]

    def lease_kind_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for lease in list(self.leases):
            counts[lease.kind] = counts.get(lease.kind, 0) + 1
        return counts

    def public_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "sequence": self.seq,
            "state": self.state,
            "current": self.current,
            "created_at": self.created_at,
            "note": self.note,
            "active_readers": self.reader_count,
            "active_csv_exports": self.export_count,
            "active_lease_kinds": self.lease_kind_counts(),
            "drainable": (not self.current and self.state != "released" and self.reader_count == 0),
            "released": self.state == "released",
            "released_at": self.released_at,
            "fingerprint": self.fingerprint_short(),
            "files": {
                role: {
                    "path": (str(self.dir / f"{role}.db") if self.state != "released" else None),
                    "size_bytes": self.sizes.get(role),
                    "sha256": self.fingerprints.get(role),
                    "validation": self.validation.get(role),
                }
                for role in self.files
            },
            "sources": self.sources,
        }


# ---------------------------------------------------------------------------
# Manager
# ---------------------------------------------------------------------------


class ReleaseManager:
    def __init__(self, datasette, config: dict[str, Any]):
        self.ds = datasette
        self.cfg = config
        self.state_dir = Path(config["state_dir"])
        self.releases_dir = self.state_dir / "releases"
        self.uploads_dir = self.state_dir / "uploads"
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.releases_dir.mkdir(parents=True, exist_ok=True)
        self.uploads_dir.mkdir(parents=True, exist_ok=True)
        self.log_path = self.state_dir / "publish-log.jsonl"

        self._lock = threading.RLock()
        self._publish_lock = asyncio.Lock()
        self._bootstrapped = False
        self._wraps_installed = False

        self.releases: dict[str, Release] = {}
        self.order: list[str] = []
        self.current_version: str | None = None
        self.seq_counter = 0
        # role -> {"ds_name": str, "spec": dict}
        self.managed: dict[str, dict[str, Any]] = {}
        self.managed_names: set[str] = set()

    # -- logging -----------------------------------------------------------

    def _append_log(self, event: dict[str, Any]) -> None:
        event = {"ts": utcnow_iso(), **event}
        try:
            with self.log_path.open("a", encoding="utf-8") as fp:
                fp.write(json.dumps(event, ensure_ascii=False, default=str) + "\n")
        except OSError:
            pass

    # -- discovery / bootstrap --------------------------------------------

    def _file_databases(self) -> list[tuple[str, Any]]:
        return [
            (name, db)
            for name, db in self.ds.databases.items()
            if getattr(db, "path", None) and not getattr(db, "is_memory", False)
        ]

    def discover_pair(self) -> dict[str, tuple[str, Any]]:
        """Map every configured role to an existing Datasette database.

        Explicit ``pair.<role>.database`` wins; otherwise each candidate file
        database is probed for the required table/columns.  Positional order
        is the final fallback so a two-file launch always yields a pair.
        """
        candidates = self._file_databases()
        used: set[str] = set()
        mapping: dict[str, tuple[str, Any]] = {}

        for role, spec in self.cfg["pair"].items():
            wanted = spec.get("database")
            if wanted and wanted in self.ds.databases and getattr(self.ds.databases[wanted], "path", None):
                mapping[role] = (wanted, self.ds.databases[wanted])
                used.add(wanted)
                continue

            match: tuple[str, Any] | None = None
            for name, db in candidates:
                if name in used:
                    continue
                try:
                    probe_database(Path(db.path), spec["table"], list(spec.get("columns") or []))
                except SchemaCheckError:
                    continue
                except sqlite3.Error:
                    continue
                match = (name, db)
                break
            if match is not None:
                mapping[role] = match
                used.add(match[0])
                continue

            remaining = [(name, db) for name, db in candidates if name not in used]
            if remaining:
                name, db = remaining[0]
                mapping[role] = (name, db)
                used.add(name)
            # If no database exists for a role, bootstrap still proceeds so
            # the admin API can be used to publish the corrected pair.

        self.managed = {
            role: {"ds_name": name, "spec": self.cfg["pair"][role]}
            for role, (name, _db) in mapping.items()
        }
        self.managed_names = {info["ds_name"] for info in self.managed.values()}
        return mapping

    async def bootstrap(self) -> Release | None:
        if self._bootstrapped:
            return self.releases.get(self.current_version) if self.current_version else None
        self._bootstrapped = True
        mapping = await asyncio.to_thread(self.discover_pair)

        initial_version = str(self.cfg["initial_version"])
        sources: dict[str, Path] = {}
        sources_meta: dict[str, dict[str, Any]] = {}
        for role, (name, db) in mapping.items():
            sources[role] = Path(db.path)
            sources_meta[role] = {
                "source_path": str(db.path),
                "datasette_database": name,
                "origin": "startup",
            }

        release: Release | None = None
        if sources:
            try:
                release, errors = await asyncio.to_thread(
                    self.stage_release,
                    initial_version,
                    sources,
                    1,
                    note="进程启动时采纳的在线初始版本（原始两份只读库的快照）",
                    sources_meta=sources_meta,
                    validate=True,
                )
                if errors:
                    # The baseline pair does not satisfy the contract: keep
                    # the manager alive (admin API still works) but the report
                    # endpoint returns an explicit configuration error.
                    self._append_log(
                        {"event": "bootstrap_contract_warning", "version": initial_version, "errors": errors}
                    )
            except VersionConflict:
                release = self.releases.get(initial_version)

        if release is not None:
            with self._lock:
                self.releases[release.version] = release
                if release.version not in self.order:
                    self.order.append(release.version)
                self.current_version = release.version
                release.current = True
                release.state = "current"
                self.seq_counter = max(self.seq_counter, release.seq)
            self.install_generation(release, close_previous_managed=True)
            self._append_log(
                {
                    "event": "bootstrap",
                    "current_version": release.version,
                    "managed": {r: v["ds_name"] for r, v in self.managed.items()},
                }
            )
        else:
            self._append_log({"event": "bootstrap_no_databases"})

        self.install_resolution_wraps()
        return release

    # -- staging / publishing ----------------------------------------------

    def stage_release(
        self,
        version: str,
        sources: dict[str, Path],
        seq: int,
        *,
        note: str = "",
        sources_meta: dict[str, dict[str, Any]] | None = None,
        validate: bool = True,
    ) -> tuple[Release | None, list[dict[str, Any]]]:
        """Copy each source into a staging snapshot, validate the contract.

        Returns ``(release, errors)``.  On any validation error the staging
        directory is removed and ``release`` is ``None``; the live pointer
        is untouched by the caller.
        """
        if not VERSION_RE.match(version):
            raise BadPublishRequest(
                f"版本号 {version!r} 非法：只允许 1-64 位字母、数字、点、下划线、连字符，且以字母或数字开头"
            )
        final_dir = self.releases_dir / version
        if final_dir.exists():
            raise VersionConflict(f"版本号 {version!r} 已经发布过；请使用新的发布版本号")

        stage = self.releases_dir / f".staging-{uuid.uuid4().hex[:12]}"
        stage.mkdir(parents=True)
        errors: list[dict[str, Any]] = []
        files: dict[str, str] = {}
        validation: dict[str, dict[str, Any]] = {}
        fingerprints: dict[str, str] = {}
        sizes: dict[str, int] = {}
        try:
            for role, spec in self.cfg["pair"].items():
                if role not in sources:
                    errors.append(
                        {
                            "role": role,
                            "code": "missing_file",
                            "message": f"缺少角色 {role!r} 的数据库文件（报表需要这一对库）",
                            "details": {"role": role},
                        }
                    )
                    continue
                source_path = Path(sources[role])
                if not source_path.exists() or not source_path.is_file():
                    errors.append(
                        {
                            "role": role,
                            "code": "file_not_found",
                            "message": f"{spec.get('label', role)}文件不存在或不是文件：{source_path}",
                            "details": {"role": role, "path": str(source_path)},
                        }
                    )
                    continue

                snapshot_path = stage / f"{role}.db"
                try:
                    backup_sqlite(source_path, snapshot_path)
                except sqlite3.Error as exc:
                    errors.append(
                        {
                            "role": role,
                            "code": "file_unreadable",
                            "message": f"文件无法作为 SQLite 数据库打开：{source_path}（{exc}）",
                            "details": {"role": role, "path": str(source_path), "reason": str(exc)},
                        }
                    )
                    continue

                try:
                    os.chmod(snapshot_path, 0o444)
                except OSError:
                    pass
                sizes[role] = snapshot_path.stat().st_size
                fingerprints[role] = sha256_file(snapshot_path)
                files[role] = str(snapshot_path)

                if validate:
                    try:
                        info = probe_database(
                            snapshot_path,
                            str(spec["table"]),
                            list(spec.get("columns") or []),
                        )
                        validation[role] = {"ok": True, **info}
                    except SchemaCheckError as exc:
                        validation[role] = {"ok": False, "code": exc.code, "message": exc.message, **exc.details}
                        errors.append({"role": role, **validation[role]})
                else:
                    validation[role] = {"ok": True, "table": spec["table"], "columns": spec.get("columns", [])}

            if errors:
                shutil.rmtree(stage, ignore_errors=True)
                return None, errors

            # All files valid: atomically publish the staged directory as the
            # versioned release directory (same filesystem -> rename).
            os.rename(stage, final_dir)
            final_files = {role: str(final_dir / f"{role}.db") for role in files}
            release = Release(
                version=version,
                seq=seq,
                dir=final_dir,
                files=final_files,
                created_at=utcnow_iso(),
                note=note,
                sources=sources_meta or {
                    role: {"source_path": str(p), "origin": "publish"} for role, p in sources.items()
                },
                validation=validation,
                fingerprints=fingerprints,
                sizes=sizes,
            )
            (final_dir / "release.json").write_text(
                json.dumps(release.public_dict(), ensure_ascii=False, indent=2, default=str),
                encoding="utf-8",
            )
            return release, []
        except Exception:
            shutil.rmtree(stage, ignore_errors=True)
            raise

    async def publish(
        self,
        version: str,
        sources: dict[str, Path],
        *,
        note: str = "",
        sources_meta: dict[str, dict[str, Any]] | None = None,
    ) -> tuple[Release, str | None]:
        """Validate and activate a new pair.  All-or-nothing."""
        async with self._publish_lock:
            with self._lock:
                if version in self.releases:
                    raise VersionConflict(
                        f"版本号 {version!r} 已经发布过；在线版本仍为 {self.current_version!r}",
                        details={"existing_version": version, "current_version": self.current_version},
                    )
                seq = self.seq_counter + 1

            release, errors = await asyncio.to_thread(
                self.stage_release,
                version,
                sources,
                seq,
                note=note,
                sources_meta=sources_meta,
                validate=True,
            )
            if errors or release is None:
                # Explicit failure: pointer and both online databases untouched.
                self._append_log(
                    {
                        "event": "publish_rejected",
                        "version": version,
                        "current_version": self.current_version,
                        "errors": errors,
                    }
                )
                raise PublishValidationError(
                    "更正包校验失败：两份库必须都能打开且包含报表所需的全部表和列；"
                    "本次发布未生效，两份在线库继续使用原版本。",
                    errors=errors,
                    details={"current_version": self.current_version},
                )

            with self._lock:
                if version in self.releases:  # pragma: no cover - lock serializes
                    raise VersionConflict(...)
                previous = self.current_version
                if previous and previous in self.releases:
                    self.releases[previous].current = False
                    self.releases[previous].state = "serving"
                self.releases[version] = release
                self.order.append(version)
                self.current_version = version
                release.current = True
                release.state = "current"
                self.seq_counter = seq

            self.install_generation(release)
            self._append_log(
                {
                    "event": "publish_committed",
                    "version": version,
                    "previous_version": previous,
                    "fingerprint": release.fingerprint_short(),
                    "files": {r: release.files[r] for r in release.files},
                }
            )
            return release, previous

    # -- Datasette registry generation swap --------------------------------

    def install_generation(self, release: Release, *, close_previous_managed: bool = False) -> None:
        """Point the stable Datasette database names at this release's snapshots.

        New ``Database`` objects get fresh thread-local connection ids, so
        worker threads open new connections to the new files; old generation
        objects stay alive (held by in-flight requests / this Release) until
        the version is evicted.
        """
        from datasette.database import Database

        new_databases = collections.OrderedDict(self.ds.databases)
        replaced_old: list[Any] = []

        for role, info in self.managed.items():
            ds_name = info["ds_name"]
            snapshot_path = release.files.get(role)
            if snapshot_path is None:
                continue
            old_db = new_databases.get(ds_name)
            if old_db is not None and close_previous_managed and release.seq == 1:
                replaced_old.append(old_db)
            gen = Database(self.ds, snapshot_path, is_mutable=False)
            gen.name = ds_name
            gen.route = ds_name
            release.dbs[ds_name] = gen
            new_databases[ds_name] = gen

        # A fresh _memory database makes --crossdb ATTACHes (performed from
        # prepare_connection by iterating ds.databases) point at THIS
        # generation's snapshot paths on freshly created worker connections.
        if "_memory" in new_databases:
            old_memory = new_databases["_memory"]
            mem = Database(self.ds, is_mutable=False, is_memory=True)
            mem.name = "_memory"
            mem.route = "_memory"
            release.memory_db = mem
            new_databases["_memory"] = mem
            if close_previous_managed and release.seq == 1:
                replaced_old.append(old_memory)

        # Atomic registry swap (dict assignment is the documented live-reload
        # mechanism; see Datasette.add_database).
        self.ds.databases = new_databases

        for old_db in replaced_old:
            try:
                old_db.close()
            except Exception:  # noqa: BLE001 - teardown best effort
                pass

    def install_resolution_wraps(self) -> None:
        """Pin resolution/execution to the request's entered release.

        The ASGI middleware sets ``_PIN_VAR`` per request.  Table views
        capture the resolved ``Database`` directly (so long CSV streams are
        pinned anyway); wrapping ``resolve_database`` and ``execute`` makes
        query paths honor the same pin and keeps the response header honest.
        """
        if self._wraps_installed:
            return
        self._wraps_installed = True
        ds = self.ds
        orig_resolve_database = ds.resolve_database
        orig_execute = ds.execute
        manager = self

        async def resolve_database_pinned(request):
            db = await orig_resolve_database(request)
            pin = _PIN_VAR.get()
            if pin is not None and db.name in manager.managed_names:
                gen = pin.dbs.get(db.name)
                if gen is not None:
                    try:
                        request.scope["metering_served_release"] = pin.version
                    except Exception:  # noqa: BLE001
                        pass
                    return gen
            try:
                request.scope["metering_served_release"] = manager.current_version
            except Exception:  # noqa: BLE001
                pass
            return db

        async def execute_pinned(db_name, sql, params=None, **kwargs):
            pin = _PIN_VAR.get()
            if pin is not None and db_name in manager.managed_names:
                gen = pin.dbs.get(db_name)
                if gen is not None:
                    return await gen.execute(sql, params, **kwargs)
            return await orig_execute(db_name, sql, params, **kwargs)

        ds.resolve_database = resolve_database_pinned
        ds.execute = execute_pinned

    # -- leases / drain -----------------------------------------------------

    def acquire(self, version: str | None = None, kind: str = "request") -> Lease:
        with self._lock:
            ver = version or self.current_version
            release = self.releases.get(ver) if ver else None
            if release is None:
                release = self.releases.get(self.current_version) if self.current_version else None
            if release is None:
                raise MeteringError(
                    "计量发布尚未初始化：进程启动时未发现两份数据库",
                    code="release_not_ready",
                    status=503,
                )
            lease = Lease(manager=self, release=release, kind=kind)
            release.reader_count += 1
            if kind == "csv-export":
                release.export_count += 1
            release.leases.add(lease)
            return lease

    def _close_lease(self, lease: Lease) -> None:
        with self._lock:
            if lease.closed:
                return
            lease.closed = True
            rel = lease.release
            rel.reader_count = max(0, rel.reader_count - 1)
            if lease.kind == "csv-export":
                rel.export_count = max(0, rel.export_count - 1)
            rel.leases.discard(lease)

    def get_release(self, version: str) -> Release:
        rel = self.releases.get(version)
        if rel is None:
            raise ReleaseNotFound(f"找不到发布版本 {version!r}；已知版本：{', '.join(self.order) or '（无）'}")
        return rel

    @staticmethod
    def _exclude_self_lease(rel: Release, data: dict[str, Any], self_lease: "Lease | None") -> dict[str, Any]:
        """Subtract the status request's own middleware lease from a report.

        The ASGI middleware acquires a lease before the view runs, so a status
        poll of the *current* release would otherwise count itself as a reader.
        Drain decisions for older releases are unaffected because every new
        request pins the current release; this keeps the reported idle counts
        honest.
        """
        if self_lease is None or self_lease.closed or self_lease.release is not rel:
            return data
        data["active_readers"] = max(0, int(data.get("active_readers", 0)) - 1)
        kinds = dict(data.get("active_lease_kinds") or {})
        kind = self_lease.kind
        if kinds.get(kind):
            kinds[kind] -= 1
            if kinds[kind] <= 0:
                del kinds[kind]
        data["active_lease_kinds"] = kinds
        data["drainable"] = (
            not data.get("current", False)
            and data.get("state") != "released"
            and data["active_readers"] == 0
        )
        return data

    def list_status(self, self_lease: "Lease | None" = None) -> dict[str, Any]:
        with self._lock:
            releases = []
            for v in self.order:
                rel = self.releases.get(v)
                if rel is None:
                    continue
                data = rel.public_dict()
                releases.append(self._exclude_self_lease(rel, data, self_lease))
            current = self.current_version
        return {
            "ok": True,
            "service": PLUGIN_NAME,
            "current_version": current,
            "state_dir": str(self.state_dir),
            "releases": releases,
            "managed_databases": {role: info["ds_name"] for role, info in self.managed.items()},
        }

    def release_public_dict(self, version: str, self_lease: "Lease | None" = None) -> dict[str, Any]:
        rel = self.get_release(version)
        return self._exclude_self_lease(rel, rel.public_dict(), self_lease)

    def evict(self, version: str) -> tuple[Release, bool]:
        """Close a drained superseded release and delete its snapshot files."""
        with self._lock:
            rel = self.get_release(version)
            if rel.state == "released":
                return rel, True
            if rel.current or version == self.current_version:
                raise CannotReleaseCurrent(
                    f"版本 {version!r} 是当前在线发布，不能从服务中撤下；请先发布新的更正版本。",
                    details={"version": version, "current_version": self.current_version},
                )
            if rel.reader_count > 0:
                raise ReleaseBusy(
                    f"版本 {version!r} 仍有 {rel.reader_count} 个读取者"
                    f"（其中 {rel.export_count} 个 CSV 导出尚未结束），撤下已拒绝；"
                    "这些导出会完整读完旧版，结束后即可撤下。",
                    details={
                        "version": version,
                        "active_readers": rel.reader_count,
                        "active_csv_exports": rel.export_count,
                        "drainable": False,
                    },
                )
            rel.state = "releasing"

        # Close every Datasette generation handle for this release.
        for gen in list(rel.dbs.values()):
            try:
                gen.close()
            except Exception as exc:  # noqa: BLE001
                self._append_log({"event": "evict_db_close_error", "version": version, "error": str(exc)})
        if rel.memory_db is not None:
            try:
                rel.memory_db.close()
            except Exception:  # noqa: BLE001
                pass

        try:
            shutil.rmtree(rel.dir, ignore_errors=True)
        except Exception as exc:  # noqa: BLE001
            with self._lock:
                rel.state = "serving"
            raise MeteringError(
                f"撤下版本 {version!r} 时删除快照目录失败：{exc}",
                code="release_cleanup_failed",
                status=500,
                details={"dir": str(rel.dir)},
            ) from exc

        if rel.dir.exists():
            with self._lock:
                rel.state = "serving"
            raise MeteringError(
                f"版本 {version!r} 的快照目录仍有残留文件，可能仍被占用：{rel.dir}",
                code="release_cleanup_incomplete",
                status=500,
                details={"dir": str(rel.dir)},
            )

        with self._lock:
            rel.state = "released"
            rel.released_at = utcnow_iso()
        self._append_log({"event": "release_evicted", "version": version})
        return rel, False


# ---------------------------------------------------------------------------
# Pinned report execution
# ---------------------------------------------------------------------------


def open_pinned_connection(release: Release, pair_spec: dict[str, dict[str, Any]]) -> sqlite3.Connection:
    """Open a private connection that ATTACHes exactly this release's pair."""
    conn = sqlite3.connect(":memory:", uri=True, check_same_thread=False, timeout=30)
    conn.execute("PRAGMA query_only=1")
    for role, spec in pair_spec.items():
        alias = str(spec.get("alias") or role)
        if not ALIAS_RE.match(alias):
            raise MeteringError(f"非法的 ATTACH 别名 {alias!r}", code="bad_config", status=500)
        path = Path(release.files[role])
        uri = _sqlite_uri(path, immutable=True)
        # Inline the URI as a SQL string literal (ATTACH does not accept binds
        # for the filename); escape single quotes defensively.
        literal = uri.replace("'", "''")
        conn.execute(f"ATTACH DATABASE '{literal}' AS {escape_sqlite(alias)}")
    return conn


def _run_report_json(
    release: Release, sql: str, pair_spec, params: list[Any] | tuple[Any, ...] | None = None
) -> dict[str, Any]:
    conn = open_pinned_connection(release, pair_spec)
    try:
        cursor = conn.execute(sql, params or [])
        columns = [desc[0] for desc in cursor.description] if cursor.description else []
        rows = [list(row) for row in cursor.fetchall()]
        return {"columns": columns, "rows": rows}
    finally:
        conn.close()


def report_query_for_request(manager: ReleaseManager, request) -> tuple[str, list[Any], int | None]:
    """Return ``(sql, params, limit)`` for the report request.

    The configured cross-DB report SQL always runs on the pinned release
    connection.  An optional ``?limit=N`` wraps it so callers can fetch a
    bounded page without changing the report definition.
    """
    sql = manager.cfg["report_sql"]
    params: list[Any] = []
    limit: int | None = None
    raw_limit = request.args.get("limit") if hasattr(request, "args") else None
    if raw_limit:
        try:
            limit = int(str(raw_limit))
        except (TypeError, ValueError):
            raise MeteringError(
                f"limit 必须是正整数，收到 {raw_limit!r}", code="bad_limit", status=400
            )
        if not 1 <= limit <= 1_000_000:
            raise MeteringError(
                "limit 必须在 1..1000000 之间", code="bad_limit", status=400
            )
        sql = f"SELECT * FROM ({sql}) AS _metering_report LIMIT ?"
        params = [limit]
    return sql, params, limit


async def report_json_payload(
    manager: ReleaseManager,
    release: Release,
    sql: str | None = None,
    params: list[Any] | None = None,
    limit: int | None = None,
) -> dict[str, Any]:
    result = await asyncio.to_thread(
        _run_report_json, release, sql or manager.cfg["report_sql"], manager.cfg["pair"], params
    )
    cols = result["columns"]
    rows = [dict(zip(cols, row)) for row in result["rows"]]
    return {
        "ok": True,
        "report": manager.cfg.get("report_name", "calibration_report"),
        "release_version": release.version,
        "release": release.public_dict(),
        "columns": cols,
        "rows": rows,
        "row_count": len(rows),
        "limit": limit,
        "sql": manager.cfg["report_sql"],
    }


async def report_csv_chunks(
    manager: ReleaseManager,
    release: Release,
    lease: Lease,
    sql: str | None = None,
    params: list[Any] | None = None,
):
    """Async CSV body: header + batched rows from ONE pinned cursor.

    The connection/cursor (and the lease) live for the entire iteration, so
    a slow client reading the first bytes while newer releases publish cannot
    change what this export contains.
    """
    conn: sqlite3.Connection | None = None
    cursor: sqlite3.Cursor | None = None
    try:
        conn = await asyncio.to_thread(open_pinned_connection, release, manager.cfg["pair"])
        cursor = await asyncio.to_thread(
            conn.execute, sql or manager.cfg["report_sql"], params or []
        )
        columns = [desc[0] for desc in cursor.description] if cursor.description else []

        buffer = io.StringIO()
        writer = csv.writer(buffer, dialect="excel", lineterminator="\r\n")
        writer.writerow(columns)
        yield buffer.getvalue()

        while True:
            batch = await asyncio.to_thread(cursor.fetchmany, 1000)
            if not batch:
                break
            buffer.seek(0)
            buffer.truncate(0)
            for row in batch:
                writer.writerow(row)
            yield buffer.getvalue()
    finally:
        if cursor is not None:
            try:
                cursor.close()
            except sqlite3.Error:
                pass
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass
        lease.close()


def render_report_html(payload: dict[str, Any]) -> str:
    release = payload["release"]
    cols = payload["columns"]
    rows = payload["rows"]
    head = "".join(f"<th>{html_lib.escape(str(c))}</th>" for c in cols)
    body_rows = []
    for row in rows:
        tds = "".join(f"<td>{html_lib.escape('' if row.get(c) is None else str(row.get(c)))}</td>" for c in cols)
        body_rows.append(f"<tr>{tds}</tr>")
    table = (
        '<table border="1" cellpadding="4" cellspacing="0" style="border-collapse:collapse">'
        f"<thead><tr>{head}</tr></thead><tbody>{''.join(body_rows)}</tbody></table>"
    )
    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>校准报表 · 发布版本 {html_lib.escape(payload['release_version'])}</title>
<style>body{{font-family:-apple-system,Segoe UI,Roboto,'Noto Sans CJK SC',sans-serif;margin:24px;color:#1a1a1a}}
.badge{{display:inline-block;background:#0b5cad;color:#fff;border-radius:6px;padding:4px 12px;font-weight:600}}
.meta{{color:#555;margin:8px 0 16px}} table{{font-size:14px}} th{{background:#f0f3f7}}</style></head>
<body>
<h1>测点校准报告（读数 × 校准系数）</h1>
<p><span class="badge">发布版本 {html_lib.escape(payload['release_version'])}</span>
&nbsp;<span class="meta">指纹 {html_lib.escape(release.get('fingerprint',''))} ·
生成时间 {html_lib.escape(release.get('created_at',''))} ·
行数 {payload.get('row_count', len(rows))}</span></p>
<p class="meta">本页与对应 JSON/CSV 响应均来自同一发布版本；跨库连接固定使用该版的读数库与系数库。</p>
{table}
</body></html>"""


# ---------------------------------------------------------------------------
# HTTP helpers / auth
# ---------------------------------------------------------------------------


def get_manager(datasette) -> ReleaseManager | None:
    return getattr(datasette, "_metering_manager", None)


def get_or_create_manager(datasette) -> ReleaseManager:
    manager = get_manager(datasette)
    if manager is None:
        config = resolve_config(datasette)
        manager = ReleaseManager(datasette, config)
        datasette._metering_manager = manager
    return manager


def _presented_token(request) -> str | None:
    header = request.headers.get("x-admin-token")
    if header:
        return header.strip()
    auth = request.headers.get("authorization", "")
    match = BEARER_RE.match(auth or "")
    if match:
        return match.group(1).strip()
    try:
        token = request.args.get("token")
    except Exception:  # noqa: BLE001
        token = None
    return token or None


def require_admin(request, manager: ReleaseManager) -> None:
    cfg = manager.cfg
    if not cfg.get("admin_enabled", True):
        return
    expected = str(cfg.get("admin_token") or "")
    presented = _presented_token(request)
    if not expected or presented != expected:
        raise AuthError(
            "管理员接口需要有效令牌：请通过 X-Admin-Token 头、Authorization: Bearer 或 ?token= 提供。",
            details={"auth_scheme": "X-Admin-Token / Bearer / token query"},
        )


def error_response(exc: MeteringError, *, extra_headers: dict[str, str] | None = None) -> Response:
    headers = dict(extra_headers or {})
    if isinstance(exc, AuthError):
        headers.setdefault("WWW-Authenticate", 'Bearer realm="metering-release-admin"')
    return Response.json(exc.to_payload(), status=exc.status, headers=headers)


def release_headers(release: Release) -> dict[str, str]:
    return {
        HEADER_RELEASE: release.version,
        HEADER_FINGERPRINT: release.fingerprint_short(),
    }


# ---------------------------------------------------------------------------
# Views
# ---------------------------------------------------------------------------


async def view_index(request, datasette):
    manager = get_manager(datasette)
    current = manager.current_version if manager else (manager.cfg["initial_version"] if manager else None)
    return Response.json(
        {
            "ok": True,
            "service": PLUGIN_NAME,
            "description": "计量实验室双库（读数+校准系数）进程内版本化发布与在途钉住",
            "current_version": current,
            "endpoints": {
                "health": "/-/metering/health",
                "current": "/-/metering/current",
                "releases": "/-/metering/releases",
                "release_detail": "/-/metering/releases/<version>",
                "publish": "POST /-/metering/releases",
                "evict": "POST /-/metering/releases/<version>/release",
                "report_json": "/-/metering/report.json",
                "report_csv": "/-/metering/report.csv",
                "report_html": "/-/metering/report.html",
            },
            "route_aliases": list(API_PREFIXES),
        }
    )


async def view_health(request, datasette):
    manager = get_manager(datasette)
    return Response.json(
        {
            "ok": True,
            "service": PLUGIN_NAME,
            "current_version": manager.current_version if manager else None,
            "time": utcnow_iso(),
        },
        headers={HEADER_RELEASE: manager.current_version} if manager and manager.current_version else None,
    )


async def view_current(request, datasette):
    manager = get_or_create_manager(datasette)
    if not manager._bootstrapped:
        await manager.bootstrap()
    release = manager.releases.get(manager.current_version) if manager.current_version else None
    if release is None:
        return Response.json(
            {"ok": False, "error": "release_not_ready", "message": "尚无可用发布版本"}, status=503
        )
    data = manager._exclude_self_lease(
        release, release.public_dict(), request.scope.get("metering_self_lease")
    )
    return Response.json({"ok": True, "release": data}, headers=release_headers(release))


async def view_releases_collection(request, datasette):
    manager = get_or_create_manager(datasette)
    if not manager._bootstrapped:
        await manager.bootstrap()

    if request.method == "GET":
        return Response.json(
            manager.list_status(request.scope.get("metering_self_lease"))
        )

    if request.method != "POST":
        return Response.json(
            {"ok": False, "error": "method_not_allowed", "message": "仅支持 GET / POST"}, status=405
        )

    try:
        require_admin(request, manager)
    except MeteringError as exc:
        return error_response(exc)

    try:
        version, sources, note, sources_meta = await _parse_publish_request(request, manager)
        release, previous = await manager.publish(version, sources, note=note, sources_meta=sources_meta)
    except MeteringError as exc:
        # Include the still-live version so callers can confirm all-or-nothing.
        if "current_version" not in exc.details and manager.current_version:
            exc.details["current_version"] = manager.current_version
        return error_response(exc)
    except Exception as exc:  # noqa: BLE001 - never leak a 500 without a clear body
        return error_response(
            MeteringError(f"发布处理失败：{exc}", code="publish_failed", status=500)
        )

    body = {
        "ok": True,
        "published": True,
        "message": f"发布版本 {version} 已在本进程内启用；两份库已同时切换，原库名与访问地址不变。",
        "release": release.public_dict(),
        "previous_version": previous,
        "current_version": version,
    }
    return Response.json(body, status=201, headers=release_headers(release))


async def view_release_item(request, datasette):
    manager = get_or_create_manager(datasette)
    if not manager._bootstrapped:
        await manager.bootstrap()
    version = request.url_vars.get("version") or ""
    try:
        data = manager.release_public_dict(
            version, request.scope.get("metering_self_lease")
        )
        release = manager.get_release(version)
    except MeteringError as exc:
        return error_response(exc)
    return Response.json({"ok": True, "release": data}, headers=release_headers(release))


async def view_release_evict(request, datasette):
    manager = get_or_create_manager(datasette)
    if not manager._bootstrapped:
        await manager.bootstrap()
    version = request.url_vars.get("version") or ""

    if request.method != "POST":
        return Response.json(
            {"ok": False, "error": "method_not_allowed", "message": "撤下操作请使用 POST"}, status=405
        )
    try:
        require_admin(request, manager)
        release, already = manager.evict(version)
    except MeteringError as exc:
        return error_response(exc)

    return Response.json(
        {
            "ok": True,
            "released": True,
            "already_released": already,
            "version": version,
            "message": (
                f"版本 {version} 的快照库与连接已释放。"
                if not already
                else f"版本 {version} 此前已撤下。"
            ),
            "release": release.public_dict(),
            "current_version": manager.current_version,
        },
        headers={HEADER_RELEASE: manager.current_version or ""},
    )


async def view_report(request, datasette):
    manager = get_or_create_manager(datasette)
    if not manager._bootstrapped:
        await manager.bootstrap()

    pin = _PIN_VAR.get()
    release = pin if pin is not None else (
        manager.releases.get(manager.current_version) if manager.current_version else None
    )
    if release is None:
        return Response.json(
            {"ok": False, "error": "release_not_ready", "message": "尚无可用发布版本"}, status=503
        )

    fmt = (request.url_vars.get("format") or request.args.get("format") or "").lower()
    if not fmt:
        accept = request.headers.get("accept", "")
        if "text/csv" in accept or "application/csv" in accept:
            fmt = "csv"
        elif "text/html" in accept:
            fmt = "html"
        else:
            fmt = "json"
    if fmt not in ("json", "csv", "html"):
        return Response.json(
            {"ok": False, "error": "unsupported_format", "message": f"不支持的报表格式：{fmt}"},
            status=400,
        )

    try:
        report_sql, report_params, limit = report_query_for_request(manager, request)
    except MeteringError as exc:
        return error_response(exc, extra_headers=release_headers(release))

    # The ASGI middleware already holds a ``request`` lease on this release
    # for the whole response lifetime.  We additionally track CSV exports
    # with a lease that the streaming generator closes when the last row is
    # sent; for JSON/HTML the query is fully materialized before the response
    # is returned, so close the extra lease immediately to avoid leaking it.
    kind = "csv-export" if fmt == "csv" else "report-query"
    lease = manager.acquire(release.version, kind=kind)
    try:
        if fmt == "json":
            payload = await report_json_payload(
                manager, release, report_sql, report_params, limit
            )
            lease.close()
            return Response.json(payload, headers=release_headers(release))
        if fmt == "html":
            payload = await report_json_payload(
                manager, release, report_sql, report_params, limit
            )
            lease.close()
            return Response.html(render_report_html(payload), headers=release_headers(release))
        # CSV: streaming, pinned connection/cursor for the whole export;
        # report_csv_chunks() closes ``lease`` in its finally block.
        filename = f"metering-report-{sanitize_version_for_filename(release.version)}.csv"
        headers = release_headers(release)
        headers["Content-Disposition"] = f'attachment; filename="{filename}"'
        return Response.stream(
            report_csv_chunks(manager, release, lease, report_sql, report_params),
            content_type="text/csv; charset=utf-8",
            headers=headers,
        )
    except MeteringError as exc:
        lease.close()
        return error_response(exc, extra_headers=release_headers(release))
    except sqlite3.Error as exc:
        lease.close()
        return error_response(
            MeteringError(
                f"报表 SQL 在发布版本 {release.version} 上执行失败：{exc}",
                code="report_query_failed",
                status=500,
                details={"release_version": release.version},
            ),
            extra_headers=release_headers(release),
        )


# ---------------------------------------------------------------------------
# Publish request parsing (JSON paths or multipart files)
# ---------------------------------------------------------------------------


async def _parse_publish_request(request, manager: ReleaseManager):
    """Return (version, {role: Path source}, note, sources_meta)."""
    content_type = request.headers.get("content-type", "").lower()
    version: str | None = None
    note = ""
    sources: dict[str, Path] = {}
    sources_meta: dict[str, dict[str, Any]] = {}

    if content_type.startswith("application/json") or content_type == "":
        try:
            body = await request.json()
        except Exception as exc:  # noqa: BLE001
            raise BadPublishRequest(f"请求体必须是 JSON 对象：{exc}") from exc
        if not isinstance(body, dict):
            raise BadPublishRequest("请求体必须是 JSON 对象")
        version = body.get("version") or body.get("release_version")
        note = str(body.get("note") or "")

        # Path-based submission: readings_path / coefficients_path, or
        # readings/coefficients keys, or a nested {"files": {...}} map.
        path_map: dict[str, str] = {}
        for role in manager.cfg["pair"]:
            for key in (f"{role}_path", role):
                value = body.get(key)
                if isinstance(value, str) and value.strip():
                    path_map[role] = value.strip()
                    break
        nested = body.get("files")
        if isinstance(nested, dict):
            for role, value in nested.items():
                if role in manager.cfg["pair"] and isinstance(value, str) and value.strip():
                    path_map[role] = value.strip()

        for role, raw_path in path_map.items():
            p = Path(raw_path).expanduser()
            sources[role] = p
            sources_meta[role] = {"source_path": str(p), "origin": "json-path"}

    elif content_type.startswith("multipart/form-data"):
        form = await request.form(files=True)
        version = form.get("version") or form.get("release_version")
        note = str(form.get("note") or "")
        upload_dir = manager.uploads_dir / f"publish-{uuid.uuid4().hex[:12]}"
        upload_dir.mkdir(parents=True, exist_ok=True)
        try:
            for role in manager.cfg["pair"]:
                uploaded = form.get(role)
                if uploaded is None:
                    # Also accept <role>_file field names.
                    uploaded = form.get(f"{role}_file")
                if uploaded is None:
                    continue
                if isinstance(uploaded, str):
                    # A text field carrying a server-local path.
                    p = Path(uploaded.strip()).expanduser()
                    sources[role] = p
                    sources_meta[role] = {"source_path": str(p), "origin": "form-path"}
                    continue
                dest = upload_dir / f"{role}.upload.db"
                spool = getattr(uploaded, "_file", None)
                if spool is not None:
                    await asyncio.to_thread(spool.seek, 0)
                    await asyncio.to_thread(shutil.copyfileobj, spool, dest.open("wb"))
                else:  # pragma: no cover - UploadedFile always has _file
                    data = await uploaded.read()
                    dest.write_bytes(data)
                sources[role] = dest
                sources_meta[role] = {
                    "source_path": str(dest),
                    "upload_filename": getattr(uploaded, "filename", None),
                    "upload_size": getattr(uploaded, "size", None),
                    "origin": "multipart-upload",
                }
        finally:
            # UploadedFile spool files are closed by the form parser/GC; the
            # materialized copies live in upload_dir and are removed after
            # staging by the caller via _cleanup_uploads.
            pass
        manager._last_upload_dir = upload_dir  # cleaned after publish
    else:
        raise BadPublishRequest(
            f"不支持的 Content-Type：{content_type}；请使用 application/json（路径）或 multipart/form-data（文件上传）"
        )

    if not version or not isinstance(version, str):
        raise BadPublishRequest("缺少新的发布版本号（JSON 字段 version，或表单字段 version）")
    version = version.strip()
    if not VERSION_RE.match(version):
        raise BadPublishRequest(
            f"版本号 {version!r} 非法：只允许 1-64 位字母、数字、点、下划线、连字符，且以字母或数字开头"
        )

    missing_roles = [role for role in manager.cfg["pair"] if role not in sources]
    if missing_roles:
        raise BadPublishRequest(
            "发布必须同时提交一对库，缺少角色："
            + ", ".join(missing_roles)
            + "（JSON 用 readings_path/coefficients_path；multipart 用 readings/coefficients 文件字段）"
        )

    # Schedule upload temp cleanup after the request has been processed.
    upload_dir = getattr(manager, "_last_upload_dir", None)
    if upload_dir is not None:
        manager._last_upload_dir = None
        asyncio.get_running_loop().call_later(30, lambda: shutil.rmtree(upload_dir, ignore_errors=True))

    return version, sources, note, sources_meta


# ---------------------------------------------------------------------------
# Datasette hooks
# ---------------------------------------------------------------------------


@hookimpl
async def startup(datasette):
    manager = get_or_create_manager(datasette)
    try:
        await manager.bootstrap()
    except Exception:  # noqa: BLE001 - plugin startup failure must not kill Datasette
        import logging

        logging.getLogger("datasette.metering_release").exception("metering_release bootstrap failed")


@hookimpl
def register_routes(datasette):
    routes = []

    def add(prefix: str):
        routes.extend(
            [
                (rf"^{re.escape(prefix)}/?$", view_index),
                (rf"^{re.escape(prefix)}/health/?$", view_health),
                (rf"^{re.escape(prefix)}/current/?$", view_current),
                (rf"^{re.escape(prefix)}/releases/?$", view_releases_collection),
                (rf"^{re.escape(prefix)}/releases/(?P<version>[^/]+)/release/?$", view_release_evict),
                (rf"^{re.escape(prefix)}/releases/(?P<version>[^/]+)/?$", view_release_item),
                (
                    rf"^{re.escape(prefix)}/report\.(?P<format>json|csv|html)/?$",
                    view_report,
                ),
                (rf"^{re.escape(prefix)}/report/?$", view_report),
            ]
        )

    for prefix in API_PREFIXES:
        add(prefix)
    return routes


@hookimpl
def asgi_wrapper(datasette):
    def metering_asgi_middleware(app):
        async def middleware(scope, receive, send):
            if scope.get("type") != "http":
                return await app(scope, receive, send)

            manager = get_manager(datasette)
            pin_token = None
            lease: Lease | None = None
            if manager is not None and manager._bootstrapped and manager.current_version:
                try:
                    lease = manager.acquire(kind="request")
                    pin_token = _PIN_VAR.set(lease.release)
                    scope["metering_self_lease"] = lease
                except MeteringError:
                    lease = None

            async def send_wrapper(message):
                if message.get("type") == "http.response.start" and manager is not None:
                    headers = message.setdefault("headers", [])
                    has_release = any(
                        isinstance(key, bytes) and key.lower() == HEADER_RELEASE.lower().encode()
                        for key, _value in headers
                    )
                    if not has_release:
                        version = (
                            scope.get("metering_response_release")
                            or (lease.release.version if lease is not None else manager.current_version)
                        )
                        if version:
                            headers.append((HEADER_RELEASE.encode("ascii"), str(version).encode("utf-8")))
                await send(message)

            try:
                await app(scope, receive, send_wrapper)
            finally:
                if pin_token is not None:
                    try:
                        _PIN_VAR.reset(pin_token)
                    except (LookupError, ValueError):
                        pass
                if lease is not None:
                    lease.close()

        return middleware

    return metering_asgi_middleware
