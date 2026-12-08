"""
Build checkpoint/WAL fixtures for the wal_archive tests.

The generated WAL is a real SQLite WAL written by the platform's libsqlite,
not a hand-rolled binary, so checksum/salt behaviour matches production.
"""

from __future__ import annotations

import os
import shutil
import sqlite3
from pathlib import Path


def make_checkpoint(path: Path, *, page_size: int | None = None, blobs: int = 0):
    """Create a database, force a WAL checkpoint, and leave no WAL behind."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    for suffix in ("-wal", "-shm"):
        p = Path(str(path) + suffix)
        if p.exists():
            p.unlink()
    conn = sqlite3.connect(str(path))
    try:
        if page_size is not None:
            # Page size must be configured before the database is created.
            conn.execute(f"PRAGMA page_size={page_size}")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute(
            "CREATE TABLE records (id INTEGER PRIMARY KEY, commit_no INTEGER, "
            "note TEXT, payload BLOB)"
        )
        conn.execute("CREATE INDEX idx_records_note ON records(note)")
        conn.execute(
            "CREATE TABLE schema_log (seq INTEGER PRIMARY KEY, event TEXT)"
        )
        if blobs:
            conn.executemany(
                "INSERT INTO records(commit_no, note, payload) VALUES (0, ?, ?)",
                [(f"blob-{i}", os.urandom(1024)) for i in range(blobs)],
            )
        conn.execute("INSERT INTO schema_log(event) VALUES ('checkpoint')")
        conn.commit()
        # Flush everything into the main file so it is a clean checkpoint.
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    for suffix in ("-wal", "-shm"):
        p = Path(str(path) + suffix)
        if p.exists():
            p.unlink()
    return path


def append_commits(
    main_path: Path,
    commit_count: int,
    *,
    leave_uncommitted: bool = 0,
    mutate_schema: bool = False,
):
    """
    Open the checkpoint in WAL mode and write ``commit_count`` transactions.

    ``leave_uncommitted`` frames cannot be counted directly from SQL, but a
    final transaction left open contributes frames without a commit marker.
    Returns the connection (still open) so the caller controls cleanup.
    """
    conn = sqlite3.connect(str(main_path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    # Keep every frame in the WAL for the lifetime of the connection.
    conn.execute("PRAGMA wal_autocheckpoint=0")
    for i in range(1, commit_count + 1):
        conn.execute(
            "INSERT INTO records(commit_no, note, payload) VALUES (?, ?, ?)",
            (i, f"commit-{i}", f"blob-{i}".encode() * 4),
        )
        conn.execute(
            "INSERT INTO schema_log(event) VALUES (?)", (f"commit-{i}",)
        )
        if mutate_schema and i == max(1, commit_count // 2):
            conn.execute("CREATE TABLE mid_life (id INTEGER PRIMARY KEY, tag TEXT)")
            conn.execute("INSERT INTO mid_life(tag) VALUES ('born-mid-wal')")
        conn.commit()
    if leave_uncommitted:
        # A few thousand random rows exceed the page-cache spill threshold,
        # forcing complete frames for an open transaction into the WAL with
        # no final commit marker.
        conn.executemany(
            "INSERT INTO records(commit_no, note, payload) VALUES (?, ?, ?)",
            [
                (commit_count + 1, "uncommitted", os.urandom(2048))
                for _ in range(3000)
            ],
        )
    return conn


def snapshot_wal(main_path: Path, dest_wal: Path) -> Path:
    """Copy the live -wal file while its connection stays open."""
    src = Path(str(main_path) + "-wal")
    shutil.copyfile(src, dest_wal)
    return dest_wal


def checkpoint_and_close(main_path: Path, conn) -> None:
    try:
        conn.rollback()
    finally:
        conn.close()
    for suffix in ("-wal", "-shm"):
        p = Path(str(main_path) + suffix)
        if p.exists():
            p.unlink()


def build_archive_pair(
    directory: Path,
    commit_count: int = 5,
    *,
    page_size: int | None = None,
    blobs: int = 0,
    leave_uncommitted: bool = False,
    mutate_schema: bool = False,
):
    """
    Produce (main.db, wal.bin) where the WAL starts at the checkpoint main.

    Both files are snapshotted while the writer connection is still open:
    on close SQLite would checkpoint the WAL back into the main file, which
    would destroy the checkpoint-vs-WAL separation the archive relies on.
    """
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    main_path = directory / "main.db"
    wal_path = directory / "wal.bin"
    make_checkpoint(main_path, page_size=page_size, blobs=blobs)
    conn = append_commits(
        main_path,
        commit_count,
        leave_uncommitted=leave_uncommitted,
        mutate_schema=mutate_schema,
    )
    try:
        snapshot_wal(main_path, wal_path)
        checkpoint_main = directory / "main.checkpoint.db"
        shutil.copyfile(main_path, checkpoint_main)
    finally:
        checkpoint_and_close(main_path, conn)
    shutil.move(str(checkpoint_main), main_path)
    return main_path, wal_path


def expected_record_count(commit_seq: int, *, blobs: int = 0) -> int:
    """Rows in records/ at checkpoint (blobs) plus one row per commit."""
    return blobs + commit_seq
