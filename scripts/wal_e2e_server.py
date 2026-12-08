"""
End-to-end check against a real uvicorn-hosted Datasette with the
datasette-wal-archive entry-point plugin auto-loaded (no in-process register).
"""

from __future__ import annotations

import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

sys.path.insert(0, "/workspace")
from tests.wal_archive_data.fixtures import build_archive_pair


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_ready(url: str, proc) -> None:
    deadline = time.time() + 20
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("server exited: " + proc.stderr.read().decode())
        try:
            httpx.get(url, timeout=1)
            return
        except httpx.TransportError:
            time.sleep(0.15)
    raise RuntimeError("server did not become ready")


def main() -> None:
    work = Path(tempfile.mkdtemp(prefix="wal-e2e-"))
    archive_root = work / "store"
    pair = work / "pair"
    main_db, wal_file = build_archive_pair(pair, commit_count=4, blobs=2)
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    env = dict(os.environ, WAL_ARCHIVE_ROOT=str(archive_root))

    proc = subprocess.Popen(
        [
            sys.executable, "-m", "datasette", "--port", str(port),
            "--host", "127.0.0.1",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        wait_ready(base + "/-/wal-archive", proc)

        # Plugin auto-loaded via entry point?
        root = httpx.get(base + "/-/wal-archive", timeout=5)
        assert root.status_code == 200, root.text
        print("root endpoint:", root.json()["service"])

        with open(main_db, "rb") as fm, open(wal_file, "rb") as fw:
            r = httpx.post(
                base + "/-/wal-archive/archives",
                files={
                    "main": ("main.db", fm, "application/octet-stream"),
                    "wal": ("wal.bin", fw, "application/octet-stream"),
                },
                data={"archive_id": "e2e-arc", "label": "incident"},
                timeout=60,
            )
        assert r.status_code == 201, r.text
        meta = r.json()["archive"]
        assert [v["seq"] for v in meta["versions"]] == [0, 1, 2, 3, 4]
        print("created archive with", len(meta["versions"]), "versions")

        listing = httpx.get(base + "/-/wal-archive/archives", timeout=5)
        assert [a["archive_id"] for a in listing.json()["archives"]] == ["e2e-arc"]

        # Two downloads concurrently: checkpoint and a commit.
        import concurrent.futures

        def fetch(seq: int) -> bytes:
            rr = httpx.get(
                base + f"/-/wal-archive/archives/e2e-arc/download/{seq}",
                timeout=60,
                follow_redirects=True,
            )
            assert rr.status_code == 200, rr.text
            assert "attachment" in rr.headers["content-disposition"]
            return rr.content

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            f0 = pool.submit(fetch, 0)
            f3 = pool.submit(fetch, 3)
            checkpoint_bytes = f0.result()
            commit_bytes = f3.result()

        cp = work / "checkpoint.db"
        cp.write_bytes(checkpoint_bytes)
        c3 = work / "commit3.db"
        c3.write_bytes(commit_bytes)

        for path, expected in ((cp, 2), (c3, 5)):
            conn = sqlite3.connect(f"file:{path}?mode=ro&immutable=1", uri=True)
            try:
                assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
                n = conn.execute("SELECT count(*) FROM records").fetchone()[0]
                assert n == expected, (path, n, expected)
            finally:
                conn.close()
        print("downloads correct: checkpoint rows=2, commit-3 rows=5")
    finally:
        proc.terminate()
        proc.wait(timeout=15)

    # Restart: a brand new process must still list and serve the archive.
    proc2 = subprocess.Popen(
        [
            sys.executable, "-m", "datasette", "--port", str(port),
            "--host", "127.0.0.1",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        wait_ready(base + "/-/wal-archive", proc2)
        listing = httpx.get(base + "/-/wal-archive/archives", timeout=5)
        assert [a["archive_id"] for a in listing.json()["archives"]] == ["e2e-arc"]
        rr = httpx.get(
            base + "/-/wal-archive/archives/e2e-arc/download/2", timeout=60
        )
        assert rr.status_code == 200
        out = work / "after-restart.db"
        out.write_bytes(rr.content)
        conn = sqlite3.connect(f"file:{out}?mode=ro&immutable=1", uri=True)
        try:
            assert conn.execute("SELECT count(*) FROM records").fetchone()[0] == 4
        finally:
            conn.close()
        print("restart persistence OK: commit-2 rows=4")

        # Disk layout sanity: no leftover snapshots after downloads complete.
        snap_dir = archive_root / "e2e-arc" / "snapshots"
        leftovers = [p.name for p in snap_dir.iterdir() if not p.name.startswith(".")]
        assert leftovers == [], leftovers
        print("no leftover snapshot files")
    finally:
        proc2.terminate()
        proc2.wait(timeout=15)

    shutil.rmtree(work, ignore_errors=True)
    print("E2E OK")


if __name__ == "__main__":
    main()
