"""
Persistent on-disk store for offline WAL archives.

Archive directory layout (root configurable, survives service restarts)::

    <root>/
      <archive_id>/
        main.db            # immutable copy of the checkpoint main database
        wal.bin            # immutable copy of the native WAL
        meta.json          # archive descriptor (atomic write)
        snapshots/         # at most one transient, reference-counted snapshot

Staging uploads live under ``<root>/.staging/<archive_id>-<token>/`` and are
moved into place only after the whole WAL has validated successfully. A
failed archive therefore never leaves a listable artifact behind.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import threading
import time
import uuid
from pathlib import Path

from .wal import (
    WalError,
    build_snapshot,
    read_main_page_size,
    scan_wal,
)

META_FILENAME = "meta.json"
MAIN_FILENAME = "main.db"
WAL_FILENAME = "wal.bin"
SNAPSHOT_DIRNAME = "snapshots"
STAGING_DIRNAME = ".staging"

META_VERSION = 1


class ArchiveError(Exception):
    """Base class for archive store failures."""


class InvalidArchive(ArchiveError):
    """The uploaded pair did not validate; nothing was archived."""


class ArchiveConflict(ArchiveError):
    """An archive with the requested id already exists."""


class ArchiveNotFound(ArchiveError):
    """Requested archive or version does not exist."""


_ARCHIVE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


def valid_archive_id(archive_id: str) -> bool:
    """Archive ids are safe single path segments with no traversal."""
    if not isinstance(archive_id, str) or not archive_id:
        return False
    if archive_id in (".", "..") or "/" in archive_id or "\\" in archive_id:
        return False
    return bool(_ARCHIVE_ID_RE.match(archive_id))


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write_json(path: Path, payload: dict) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", encoding="utf-8") as fp:
        json.dump(payload, fp, ensure_ascii=False, indent=2, sort_keys=True)
        fp.flush()
        os.fsync(fp.fileno())
    os.replace(tmp, path)
    _fsync_dir(path.parent)


def _directory_size(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


class ArchiveStore:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        (self.root / STAGING_DIRNAME).mkdir(exist_ok=True)
        # archive_id -> descriptor dict from meta.json
        self._archives: dict[str, dict] = {}
        # Per-archive locks guard lazy snapshot builds and reference counts.
        self._locks: dict[str, threading.Lock] = {}
        self._locks_guard = threading.Lock()
        # archive_id -> {snapshot path: active reader count}. A snapshot is
        # only deleted once its reader count drops back to zero, so a build
        # for another version can never remove a file still being streamed.
        self._snapshot_refs: dict[str, dict[Path, int]] = {}
        self._cleanup_orphans()
        self._load_existing()

    def _cleanup_orphans(self) -> None:
        """
        Reclaim files left by crashed or restarted processes.

        Snapshots are transient and reference counted only in memory, so on a
        fresh process start there are by definition no active readers: every
        retained snapshot (finished or half-built) is safe to delete. Staging
        directories from interrupted uploads are removed as well.
        """
        staging_root = self.root / STAGING_DIRNAME
        if staging_root.is_dir():
            for child in staging_root.iterdir():
                if child.is_dir():
                    shutil.rmtree(child, ignore_errors=True)
        for archive_dir in self.root.iterdir():
            snap_dir = archive_dir / SNAPSHOT_DIRNAME
            if not snap_dir.is_dir():
                continue
            for snapshot in snap_dir.iterdir():
                try:
                    snapshot.unlink()
                except OSError:
                    pass

    # ------------------------------------------------------------------
    # Startup / persistence
    # ------------------------------------------------------------------

    def _load_existing(self) -> None:
        for entry in sorted(self.root.iterdir()):
            if not entry.is_dir() or entry.name.startswith("."):
                continue
            meta_path = entry / META_FILENAME
            if not meta_path.is_file():
                continue
            try:
                with open(meta_path, encoding="utf-8") as fp:
                    meta = json.load(fp)
            except (OSError, json.JSONDecodeError):
                # A half-written directory (e.g. crash mid-rename): ignore it
                # rather than failing startup of all the good archives.
                continue
            archive_id = meta.get("archive_id")
            if not archive_id or not (entry / MAIN_FILENAME).is_file():
                continue
            self._archives[archive_id] = meta

    def _lock_for(self, archive_id: str) -> threading.Lock:
        with self._locks_guard:
            lock = self._locks.get(archive_id)
            if lock is None:
                lock = threading.Lock()
                self._locks[archive_id] = lock
            return lock

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    def list_archives(self) -> list[dict]:
        return [self.public_meta(m) for m in sorted(
            self._archives.values(), key=lambda m: m["created_at"]
        )]

    def get_meta(self, archive_id: str) -> dict:
        meta = self._archives.get(archive_id)
        if meta is None:
            raise ArchiveNotFound(archive_id)
        return meta

    def has_archive(self, archive_id: str) -> bool:
        return archive_id in self._archives

    @staticmethod
    def public_meta(meta: dict) -> dict:
        # Return a copy so callers cannot mutate stored state.
        return json.loads(json.dumps(meta))

    def main_path(self, archive_id: str) -> Path:
        self.get_meta(archive_id)
        return self.root / archive_id / MAIN_FILENAME

    def snapshot_path(self, archive_id: str, seq: int) -> Path:
        meta = self.get_meta(archive_id)
        if seq < 0 or seq >= len(meta["versions"]):
            raise ArchiveNotFound(f"version {seq}")
        return self.root / archive_id / SNAPSHOT_DIRNAME / f"v{seq}.db"

    def disk_usage(self) -> int:
        """Total bytes currently held under the archive root."""
        return _directory_size(self.root)

    # ------------------------------------------------------------------
    # Ingestion
    # ------------------------------------------------------------------

    def staging_paths(self, archive_id: str) -> dict[str, Path]:
        # Unique per attempt so two uploads choosing the same id cannot
        # overwrite each other's in-flight files.
        token = f"{archive_id}-{uuid.uuid4().hex}"
        staging = self.root / STAGING_DIRNAME / token
        staging.mkdir(parents=True, exist_ok=True)
        return {
            "main": staging / MAIN_FILENAME,
            "wal": staging / WAL_FILENAME,
            "dir": staging,
        }

    def discard_staging(self, staging_dir: Path) -> None:
        staging = Path(staging_dir)
        if staging.exists() and STAGING_DIRNAME in staging.parts:
            shutil.rmtree(staging, ignore_errors=True)

    def commit_staging(
        self, archive_id: str, *, main_path: Path, wal_path: Path, label: str | None
    ) -> dict:
        """Validate staged uploads and, if good, publish the archive."""
        if not valid_archive_id(archive_id):
            raise InvalidArchive(f"Invalid archive_id: {archive_id!r}")
        if archive_id in self._archives:
            # Caller picks the id; collisions are caller bugs.
            raise ArchiveConflict(f"Archive {archive_id!r} already exists")

        staging_dir = Path(main_path).parent
        try:
            try:
                page_size = read_main_page_size(main_path)
                scan = scan_wal(wal_path, page_size)
            except WalError as exc:
                raise InvalidArchive(str(exc)) from exc

            if not scan.commits:
                raise InvalidArchive(
                    "WAL contains no complete commit; nothing can be archived"
                )

            main_size = main_path.stat().st_size
            if main_size % scan.page_size:
                raise InvalidArchive(
                    "Main database size is not a whole number of pages"
                )
            checkpoint_pages = main_size // scan.page_size
            versions = [
                {
                    "seq": 0,
                    "kind": "checkpoint",
                    "commit_index": None,
                    "frame_count": 0,
                    "db_size_pages": checkpoint_pages,
                }
            ]
            for commit in scan.commits:
                versions.append(
                    {
                        "seq": commit.commit_index,
                        "kind": "commit",
                        "commit_index": commit.commit_index,
                        "frame_count": commit.frame_count,
                        "db_size_pages": commit.db_size_pages,
                    }
                )

            wal_size = wal_path.stat().st_size
            meta = {
                "meta_version": META_VERSION,
                "archive_id": archive_id,
                "label": label,
                "created_at": time.time(),
                "page_size": scan.page_size,
                "main_size": main_size,
                "wal_size": wal_size,
                "wal_file_size": scan.file_size,
                "frame_count": scan.total_frames,
                "commit_count": len(scan.commits),
                "salt1": scan.salt1,
                "salt2": scan.salt2,
                "big_endian_checksum": scan.big_endian_checksum,
                "versions": versions,
            }

            target_dir = self.root / archive_id
            if target_dir.exists():
                raise InvalidArchive(
                    f"Archive directory {archive_id!r} already exists"
                )
            # Publish inputs atomically as a pair.
            target_dir.mkdir(parents=True, exist_ok=False)
            try:
                os.replace(main_path, target_dir / MAIN_FILENAME)
                os.replace(wal_path, target_dir / WAL_FILENAME)
                (target_dir / SNAPSHOT_DIRNAME).mkdir()
                _atomic_write_json(target_dir / META_FILENAME, meta)
            except OSError:
                # Roll back a half-published directory so the failed archive
                # leaves neither listable metadata nor partial files behind.
                shutil.rmtree(target_dir, ignore_errors=True)
                raise
            _fsync_dir(self.root)
        except Exception:
            self.discard_staging(staging_dir)
            raise
        # Success: remove the (now empty) staging directory.
        self.discard_staging(staging_dir)

        self._archives[archive_id] = meta
        return self.public_meta(meta)

    # ------------------------------------------------------------------
    # Snapshot builds / downloads
    # ------------------------------------------------------------------

    def ensure_snapshot(self, archive_id: str, seq: int) -> Path:
        """
        Build (if needed) a standalone database file for version ``seq`` and
        return its path, marking one active reader.

        Version 0 (the checkpoint) is the stored main database itself,
        streamed directly with no extra disk copy and no reference count.
        Other versions are built on demand under a per-archive lock so
        concurrent downloads of the same version share one build.

        Built snapshots are transient and reference counted: the caller
        releases them via :meth:`release_snapshot` once the download
        finishes. A snapshot is evicted only when it has no active reader, so
        a concurrent build for another version never deletes a file that is
        still being streamed. At most one snapshot file is retained.
        """
        meta = self.get_meta(archive_id)
        if seq < 0 or seq >= len(meta["versions"]):
            raise ArchiveNotFound(f"version {seq}")

        archive_dir = self.root / archive_id
        if seq == 0:
            return archive_dir / MAIN_FILENAME

        snapshot_dir = archive_dir / SNAPSHOT_DIRNAME
        final_path = snapshot_dir / f"v{seq}.db"

        lock = self._lock_for(archive_id)
        refs = self._snapshot_refs.setdefault(archive_id, {})
        with lock:
            if final_path.is_file():
                refs[final_path] = refs.get(final_path, 0) + 1
                return final_path

            # Evict only snapshots with no active readers before allocating,
            # keeping at most one database-sized snapshot on disk.
            self._evict_unreferenced_snapshots(snapshot_dir, refs)

            main_path = archive_dir / MAIN_FILENAME
            wal_path = archive_dir / WAL_FILENAME
            page_size = meta["page_size"]
            tmp_path = snapshot_dir / (
                f".v{seq}.db.tmp-{os.getpid()}-{uuid.uuid4().hex}"
            )
            try:
                scan = scan_wal(wal_path, page_size)
                commit = scan.commits[seq - 1]
                build_snapshot(main_path, wal_path, scan, commit, tmp_path)
                os.replace(tmp_path, final_path)
                _fsync_dir(snapshot_dir)
            except (WalError, OSError, IndexError) as exc:
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
                raise InvalidArchive(
                    f"Could not build snapshot for version {seq}: {exc}"
                ) from exc
            refs[final_path] = 1
            return final_path

    @staticmethod
    def _evict_unreferenced_snapshots(snapshot_dir: Path, refs: dict) -> None:
        if not snapshot_dir.is_dir():
            return
        for child in snapshot_dir.iterdir():
            if child.name.startswith("."):
                # Crash leftover temp file; always safe to remove on startup
                # or before a new build.
                try:
                    child.unlink()
                except OSError:
                    pass
                continue
            if refs.get(child, 0) == 0:
                try:
                    child.unlink()
                except OSError:
                    pass

    def release_snapshot(self, archive_id: str, seq: int, path: Path) -> None:
        """Release one reader reference; delete the snapshot when unused."""
        if seq == 0:
            # The checkpoint download streams the immutable stored main file.
            return
        path = Path(path)
        lock = self._lock_for(archive_id)
        with lock:
            refs = self._snapshot_refs.get(archive_id, {})
            count = refs.get(path, 0)
            if count <= 1:
                refs.pop(path, None)
                try:
                    path.unlink()
                except FileNotFoundError:
                    pass
            else:
                refs[path] = count - 1

    def new_archive_id(self) -> str:
        return uuid.uuid4().hex
