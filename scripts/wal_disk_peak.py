"""
Disk-peak measurement at the scenario's 256 MiB scale.

The main database is grown to ~256 MiB with random (incompressible) BLOB
history via a sparse-seeded file where it is safe to do so; the WAL holds 32
small commits and stays under 4 MiB, mirroring the incident profile.
"""

from __future__ import annotations

import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, "/workspace")

from tests.wal_archive_data.fixtures import build_archive_pair
from wal_archive.store import ArchiveStore

TARGET = 256 * 1024 * 1024
COMMITS = 32


def main() -> None:
    work = Path(tempfile.mkdtemp(prefix="wal-peak-"))
    try:
        # ~1 KiB random blobs; enough to push the main file near 256 MiB.
        blobs = TARGET // 1024
        pair = work / "pair"
        main_db, wal_file = build_archive_pair(
            pair, commit_count=COMMITS, blobs=blobs
        )
        main_size = main_db.stat().st_size
        wal_size = wal_file.stat().st_size
        print(f"main size: {main_size / 1024 / 1024:.1f} MiB")
        print(f"wal  size: {wal_size / 1024 / 1024:.2f} MiB")
        assert wal_size <= 4 * 1024 * 1024, "WAL must stay under 4 MiB"

        root = work / "store"
        store = ArchiveStore(root)
        staging = store.staging_paths("big")
        shutil.copyfile(main_db, staging["main"])
        shutil.copyfile(wal_file, staging["wal"])

        peak = store.disk_usage()  # two input copies during upload staging
        meta = store.commit_staging(
            "big",
            main_path=staging["main"],
            wal_path=staging["wal"],
            label=None,
        )
        assert meta["commit_count"] == COMMITS
        peak = max(peak, store.disk_usage())

        # Simulate every commit point being requested and released.
        for seq in range(1, COMMITS + 1):
            path = store.ensure_snapshot("big", seq)
            peak = max(peak, store.disk_usage())
            store.release_snapshot("big", seq, path)

        budget = 4 * main_size
        ratio = peak / main_size
        print(f"peak bytes: {peak / 1024 / 1024:.1f} MiB")
        print(f"4x budget:  {budget / 1024 / 1024:.1f} MiB")
        print(f"peak / main ratio: {ratio:.3f}x")
        assert peak < budget, (peak, budget)
        print("steady state:", store.disk_usage() / 1024 / 1024, "MiB")
        print("PEAK OK")
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
