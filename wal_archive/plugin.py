"""
Datasette plugin: offline WAL archive replay (离线归档回看).

A running Datasette service accepts a checkpoint main database together with
the native SQLite WAL that starts at that checkpoint, validates the pair,
and lets callers list the checkpoint plus every complete commit and download
any of those states as a self-contained SQLite database file.

HTTP API
--------

POST /-/wal-archive/archives
    multipart/form-data with parts:
        main: checkpoint main database file
        wal:  native WAL file belonging to the same WAL generation
        archive_id: optional caller-chosen identifier
        label: optional human label
    201 -> archive descriptor JSON
    400 -> invalid/corrupt archive (nothing listable is created)

GET  /-/wal-archive/archives
    list every successfully archived archive

GET  /-/wal-archive/archives/<archive_id>
    one archive descriptor including all restorable versions

GET  /-/wal-archive/archives/<archive_id>/versions
    just the ordered version list

GET  /-/wal-archive/archives/<archive_id>/download/<seq>
    standalone SQLite file for version seq (0 = checkpoint, N = Nth commit)

Configuration (plugin config name ``wal_archive``, env overrides win)::

    WAL_ARCHIVE_ROOT       directory holding persistent archive data
    WAL_ARCHIVE_MAX_UPLOAD hard cap per uploaded file in bytes
"""

from __future__ import annotations

import os
from pathlib import Path

from datasette import hookimpl
from datasette.utils.asgi import Response

from .multipart_stream import MultipartError, parse_multipart
from .store import (
    ArchiveConflict,
    ArchiveNotFound,
    ArchiveStore,
    InvalidArchive,
    valid_archive_id,
)

PLUGIN_NAME = "wal_archive"
ROUTE_PREFIX = "/-/wal-archive"
DEFAULT_MAX_UPLOAD = 2 * 1024 * 1024 * 1024  # 2 GiB safety ceiling
MAIN_FIELD_ALIASES = ("main", "database", "main_db", "db")
WAL_FIELD_ALIASES = ("wal", "wal_file", "write_ahead_log")

_STORE_ATTR = "_wal_archive_store"


def _configured_root(datasette) -> Path:
    config = datasette.plugin_config(PLUGIN_NAME) or {}
    root = (
        os.environ.get("WAL_ARCHIVE_ROOT")
        or config.get("root")
        or config.get("archive_root")
        or str(Path.cwd() / "wal_archive_data")
    )
    return Path(root)


def _max_upload(datasette) -> int:
    config = datasette.plugin_config(PLUGIN_NAME) or {}
    raw = os.environ.get("WAL_ARCHIVE_MAX_UPLOAD") or config.get("max_upload_bytes")
    if raw:
        try:
            return int(raw)
        except (TypeError, ValueError):
            pass
    return DEFAULT_MAX_UPLOAD


def get_store(datasette) -> ArchiveStore:
    store = getattr(datasette, _STORE_ATTR, None)
    if store is None:
        store = ArchiveStore(_configured_root(datasette))
        setattr(datasette, _STORE_ATTR, store)
    return store


def _error(message: str, status: int = 400) -> Response:
    return Response.json(
        {"ok": False, "error": message, "error_type": "invalid_archive"},
        status=status,
    )


# ---------------------------------------------------------------------------
# Views
# ---------------------------------------------------------------------------


async def view_create_archive(request, datasette):
    if request.method != "POST":
        return _error("Use POST with multipart/form-data", status=405)
    store = get_store(datasette)
    max_upload = _max_upload(datasette)

    content_type = request.headers.get("content-type", "")
    if not content_type.lower().startswith("multipart/form-data"):
        return _error("Expected multipart/form-data upload")

    requested_id = (
        request.url_vars.get("archive_id")
        or (request.args.get("archive_id") if hasattr(request, "args") else None)
    )
    if not requested_id:
        # A random id is fine, but an explicitly empty id is a caller error
        # surfaced once the form fields are parsed below.
        archive_id = store.new_archive_id()
    else:
        archive_id = requested_id
        if not valid_archive_id(archive_id):
            return _error("Invalid archive_id")
        if store.has_archive(archive_id):
            return _error(f"Archive {archive_id!r} already exists", status=409)

    staging = store.staging_paths(archive_id)
    main_dest = staging["main"]
    wal_dest = staging["wal"]
    staging_dir = staging["dir"]
    destinations = {}
    for alias in MAIN_FIELD_ALIASES:
        destinations[alias] = str(main_dest)
    for alias in WAL_FIELD_ALIASES:
        destinations[alias] = str(wal_dest)

    try:
        fields, files = await parse_multipart(
            request.receive, content_type, destinations
        )
        main_field = next((name for name in MAIN_FIELD_ALIASES if name in files), None)
        wal_field = next((name for name in WAL_FIELD_ALIASES if name in files), None)
        if main_field is None or wal_field is None:
            raise MultipartError(
                "Upload must include a main database file and a WAL file"
            )

        for path in (main_dest, wal_dest):
            size = path.stat().st_size
            if size == 0:
                raise MultipartError(f"Uploaded file {path.name} is empty")
            if size > max_upload:
                raise MultipartError(f"Uploaded file {path.name} exceeds size limit")

        label = fields.get("label") or fields.get("name") or None
        if "archive_id" in fields:
            supplied = fields["archive_id"].strip()
            if not supplied:
                raise MultipartError("archive_id must not be empty")
            if not valid_archive_id(supplied):
                raise MultipartError("Invalid archive_id")
            if store.has_archive(supplied):
                raise ArchiveConflict(f"Archive {supplied!r} already exists")
            archive_id = supplied

        import asyncio

        meta = await asyncio.to_thread(
            store.commit_staging,
            archive_id,
            main_path=main_dest,
            wal_path=wal_dest,
            label=label,
        )
    except MultipartError as exc:
        store.discard_staging(staging_dir)
        return _error(f"Bad upload: {exc}")
    except ArchiveConflict as exc:
        store.discard_staging(staging_dir)
        return _error(str(exc), status=409)
    except InvalidArchive as exc:
        # commit_staging already discarded the staging dir; this is idempotent.
        store.discard_staging(staging_dir)
        return _error(str(exc))
    except Exception as exc:  # noqa: BLE001 - never leave staging junk behind
        store.discard_staging(staging_dir)
        return _error(f"Archive failed: {exc}", status=500)

    return Response.json(
        {"ok": True, "archive": meta},
        status=201,
        headers={"Location": f"{ROUTE_PREFIX}/archives/{archive_id}"},
    )


async def view_root(request, datasette):
    """GET -> service description; POST -> create archive."""
    if request.method == "POST":
        return await view_create_archive(request, datasette)
    return Response.json(
        {
            "ok": True,
            "service": PLUGIN_NAME,
            "endpoints": {
                "collection": f"{ROUTE_PREFIX}/archives",
                "item": f"{ROUTE_PREFIX}/archives/<archive_id>",
                "versions": f"{ROUTE_PREFIX}/archives/<archive_id>/versions",
                "download": f"{ROUTE_PREFIX}/archives/<archive_id>/download/<seq>",
            },
        }
    )


async def view_archive_collection(request, datasette):
    if request.method == "POST":
        return await view_create_archive(request, datasette)
    store = get_store(datasette)
    return Response.json({"ok": True, "archives": store.list_archives()})


async def view_get_archive(request, datasette):
    store = get_store(datasette)
    archive_id = request.url_vars["archive_id"]
    try:
        meta = store.get_meta(archive_id)
    except ArchiveNotFound:
        return _error(f"Archive {archive_id!r} not found", status=404)
    return Response.json({"ok": True, "archive": store.public_meta(meta)})


async def view_list_versions(request, datasette):
    store = get_store(datasette)
    archive_id = request.url_vars["archive_id"]
    try:
        meta = store.get_meta(archive_id)
    except ArchiveNotFound:
        return _error(f"Archive {archive_id!r} not found", status=404)
    return Response.json(
        {
            "ok": True,
            "archive_id": archive_id,
            "versions": meta["versions"],
        }
    )


async def view_download(request, datasette):
    store = get_store(datasette)
    archive_id = request.url_vars["archive_id"]
    try:
        seq = int(request.url_vars["seq"])
    except (TypeError, ValueError):
        return _error("Version sequence must be an integer", status=400)
    try:
        path = await _to_thread(store.ensure_snapshot, archive_id, seq)
        meta = store.get_meta(archive_id)
    except ArchiveNotFound as exc:
        return _error(str(exc), status=404)
    except InvalidArchive as exc:
        return _error(str(exc), status=500)

    version = next((v for v in meta["versions"] if v["seq"] == seq), None)
    suffix = "checkpoint" if seq == 0 else f"commit-{seq}"
    filename = f"{archive_id}-{suffix}.db"
    extra_headers = {
        "content-disposition": f'attachment; filename="{filename}"',
        "content-length": str(path.stat().st_size),
    }
    if version is not None:
        extra_headers["X-Archive-Id"] = archive_id
        extra_headers["X-Version-Seq"] = str(seq)
        extra_headers["X-Version-Kind"] = version["kind"]

    async def stream():
        # The open() itself runs in a worker thread alongside the reads, so
        # the event loop never blocks on file I/O.
        def _open():
            return open(path, "rb")

        fp = await _to_thread(_open)
        try:
            while True:
                chunk = await _to_thread(fp.read, 1024 * 1024)
                if not chunk:
                    break
                yield chunk
        finally:
            await _to_thread(fp.close)
            # Runs on normal completion and on client disconnect alike, so a
            # transient snapshot never outlives the response that used it.
            if seq != 0:
                await _to_thread(store.release_snapshot, archive_id, seq, path)

    return Response.stream(
        stream(),
        content_type="application/vnd.sqlite3",
        headers=extra_headers,
    )


async def _to_thread(fn, *args, **kwargs):
    import asyncio

    return await asyncio.to_thread(fn, *args, **kwargs)


# ---------------------------------------------------------------------------
# Plugin wiring
# ---------------------------------------------------------------------------


@hookimpl
def register_routes(datasette):
    # The collection route dispatches GET (list) vs POST (create) inside the
    # view; Datasette matches routes in registration order with re.match.
    return [
        (rf"^{ROUTE_PREFIX}/archives/?$", view_archive_collection),
        (rf"^{ROUTE_PREFIX}/?$", view_root),
        (
            rf"^{ROUTE_PREFIX}/archives/(?P<archive_id>[A-Za-z0-9_.-]+)/?$",
            view_get_archive,
        ),
        (
            rf"^{ROUTE_PREFIX}/archives/(?P<archive_id>[A-Za-z0-9_.-]+)/versions/?$",
            view_list_versions,
        ),
        (
            (
                rf"^{ROUTE_PREFIX}/archives/(?P<archive_id>[A-Za-z0-9_.-]+)"
                rf"/download/(?P<seq>[0-9]+)/?$"
            ),
            view_download,
        ),
    ]


@hookimpl
def startup(datasette):
    # Eagerly load persisted archives so restores survive a restart.
    get_store(datasette)
