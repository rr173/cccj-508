#!/usr/bin/env python3
"""
Create the two stations' original Datasette SQLite files.

The starting state deliberately uses the *legacy conventional* shape
described in the task: both stations have databases with identically named
``batches`` / ``findings`` tables and AUTOINCREMENT integer ids, so the first
batch inserted at either station is numbered 1.  The inspection_merge plugin
adopts these tables into the station-qualified canonical schema on first use,
preserving every existing row.

Usage:
    python station_seed.py --station north --db /data/north.db
    python station_seed.py --station south --db /data/south.db
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import sys

# Scenario fixture data.  Batch 7 at north is the handover example (version 3
# with three findings); south also has a batch 7 but at version 2 with its
# own findings, proving same-numbered batches stay independent.
SEED = {
    "north": {
        "batches": [
            (1, "SAMPLE-N-0001", 2, "open", None, None),
            (2, "SAMPLE-N-0002", 1, "open", None, None),
            (3, "SAMPLE-N-0003", 1, "open", None, None),
            (4, "SAMPLE-N-0004", 1, "open", None, None),
            (5, "SAMPLE-N-0005", 1, "open", None, None),
            (6, "SAMPLE-N-0006", 1, "open", None, None),
            (7, "SAMPLE-N-HANDOVER", 3, "open", None, None),
            (8, "SAMPLE-N-REVIEW-8", 1, "open", None, None),
            (9, "SAMPLE-N-SIGNED-9", 2, "signed", 2, "2026-12-01T09:00:00Z"),
        ],
        "findings": [
            (1, 1, "北站批次1：外观检查正常，发现轻微划痕"),
            (2, 1, "北站批次1：尺寸复测在允差内"),
            (3, 2, "北站批次2：首轮检测记录"),
            (4, 3, "北站批次3：初始检测记录"),
            (5, 4, "北站批次4：初始检测记录"),
            (6, 5, "北站批次5：初始检测记录"),
            (7, 6, "北站批次6：初始检测记录"),
            (101, 7, "北站移交批次7：版本1 初检异常项 A"),
            (102, 7, "北站移交批次7：版本2 复检确认异常项 A 成立"),
            (103, 7, "北站移交批次7：版本3 补充金相记录"),
            (201, 8, "北站审阅批次8：待签核"),
            (301, 9, "北站已签核批次9：发现 X"),
            (302, 9, "北站已签核批次9：复核发现 Y"),
        ],
    },
    "south": {
        "batches": [
            (1, "SAMPLE-S-0001", 3, "open", None, None),
            (2, "SAMPLE-S-0002", 2, "open", None, None),
            (3, "SAMPLE-S-0003", 1, "open", None, None),
            (4, "SAMPLE-S-0004", 1, "open", None, None),
            (5, "SAMPLE-S-0005", 1, "open", None, None),
            (6, "SAMPLE-S-0006", 1, "open", None, None),
            (7, "SAMPLE-S-HANDOVER", 2, "open", None, None),
            (8, "SAMPLE-S-REVIEW-8", 1, "open", None, None),
            (9, "SAMPLE-S-SIGNED-9", 1, "signed", 1, "2026-12-02T10:30:00Z"),
        ],
        "findings": [
            (1, 1, "南站批次1：与北站同编号但完全独立的发现一"),
            (2, 1, "南站批次1：独立发现二"),
            (3, 1, "南站批次1：独立发现三（当前版本3）"),
            (4, 2, "南站批次2：发现甲"),
            (5, 2, "南站批次2：发现乙"),
            (6, 3, "南站批次3：初始记录"),
            (7, 4, "南站批次4：初始记录"),
            (8, 5, "南站批次5：初始记录"),
            (9, 6, "南站批次6：初始记录"),
            (101, 7, "南站同编号批次7：南站自己的版本1发现"),
            (102, 7, "南站同编号批次7：南站自己的版本2发现"),
            (201, 8, "南站审阅批次8：待签核"),
            (301, 9, "南站已签核批次9：独立签核记录"),
        ],
    },
}

LEGACY_SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    sample_id       TEXT,
    version         INTEGER NOT NULL DEFAULT 1,
    status          TEXT NOT NULL DEFAULT 'open',
    signed_version  INTEGER,
    signed_at       TEXT
);
CREATE TABLE IF NOT EXISTS findings (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id    INTEGER NOT NULL,
    content     TEXT NOT NULL
);
"""


def seed_station_db(db_path: str, station: str, *, force: bool = False) -> dict:
    if station not in SEED:
        raise ValueError(f"unknown station {station!r}; expected one of {sorted(SEED)}")
    os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
    if force and os.path.exists(db_path):
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(db_path + suffix)
            except OSError:
                pass

    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.executescript(LEGACY_SCHEMA)
        existing = conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
        if existing:
            return {"db": db_path, "station": station, "skipped": True,
                    "batches": existing}
        data = SEED[station]
        conn.executemany(
            "INSERT INTO batches(id, sample_id, version, status, signed_version, signed_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            data["batches"],
        )
        conn.executemany(
            "INSERT INTO findings(id, batch_id, content) VALUES (?, ?, ?)",
            data["findings"],
        )
        # Keep AUTOINCREMENT sequence consistent with explicit ids.
        conn.execute(
            "DELETE FROM sqlite_sequence WHERE name IN ('batches','findings')"
        )
        conn.execute(
            "INSERT INTO sqlite_sequence(name, seq) VALUES('batches', "
            "(SELECT MAX(id) FROM batches))"
        )
        conn.execute(
            "INSERT INTO sqlite_sequence(name, seq) VALUES('findings', "
            "(SELECT MAX(id) FROM findings))"
        )
        conn.commit()
        return {
            "db": db_path,
            "station": station,
            "skipped": False,
            "batches": len(data["batches"]),
            "findings": len(data["findings"]),
        }
    finally:
        conn.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Seed a station Datasette SQLite file")
    parser.add_argument("--station", required=True, choices=sorted(SEED))
    parser.add_argument("--db", required=True, help="Path to the SQLite database file")
    parser.add_argument("--force", action="store_true", help="Replace an existing file")
    args = parser.parse_args(argv)
    result = seed_station_db(args.db, args.station, force=args.force)
    print(f"[seed] {result}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
