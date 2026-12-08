"""Smoke test for wal_archive against a real SQLite-generated WAL."""

import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, "/workspace")

from tests.wal_archive_data.fixtures import build_archive_pair
from wal_archive.wal import build_snapshot, read_main_page_size, scan_wal


def main():
    tmp = Path(tempfile.mkdtemp(prefix="wal-smoke-"))
    try:
        main_path, wal_path = build_archive_pair(
            tmp / "pair", commit_count=5, mutate_schema=True, blobs=3
        )
        page_size = read_main_page_size(main_path)
        scan = scan_wal(wal_path, page_size)
        print("page_size:", page_size)
        print("frames:", scan.total_frames, "commits:", len(scan.commits))
        assert len(scan.commits) == 5

        # Checkpoint state
        out0 = tmp / "v0.db"
        shutil.copyfile(main_path, out0)
        conn = sqlite3.connect(out0)
        assert conn.execute("SELECT count(*) FROM records").fetchone()[0] == 3
        conn.close()

        for commit in scan.commits:
            out = tmp / f"v{commit.commit_index}.db"
            build_snapshot(main_path, wal_path, scan, commit, out)
            conn = sqlite3.connect(out)
            n_records = conn.execute("SELECT count(*) FROM records").fetchone()[0]
            n_log = conn.execute("SELECT count(*) FROM schema_log").fetchone()[0]
            tables = {
                r[0]
                for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            print(
                f"commit {commit.commit_index}: records={n_records}, "
                f"log={n_log}, tables={sorted(tables)}, "
                f"size={out.stat().st_size}"
            )
            assert n_records == 3 + commit.commit_index
            assert n_log == 1 + commit.commit_index
            if commit.commit_index >= 3:
                assert "mid_life" in tables
            payload = conn.execute(
                "SELECT payload FROM records WHERE note='commit-1'"
            ).fetchone()[0]
            assert payload == b"blob-1" * 4
            conn.close()
        print("SMOKE OK")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
