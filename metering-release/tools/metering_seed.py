#!/usr/bin/env python3
"""
Seed tool for the metering-release deliverable.

Creates the reference metrology pair(s) used by the local E2E/acceptance:

    <workdir>/v1/readings.db      原始读数（更正前）：测点 1 = 8
    <workdir>/v1/coefficients.db  校准系数（更正前）：测点 1 = 2
    -> report point 1 result = 8 * 2 = 16

    <workdir>/v2/readings.db      更正后：测点 1 = 15
    <workdir>/v2/coefficients.db  更正后：测点 1 = 3
    -> report point 1 result = 15 * 3 = 45
       (mixed versions would wrongly give 8*3=24 or 15*2=30)

    <workdir>/v3/...              再次更正：测点 1 = 16 / 4 -> 64
                                   used to publish a third version while a
                                   v2 export is still streaming.

Plus negative fixtures:

    <workdir>/bad-table/coefficients.db   opens fine but lacks the
                                          ``coefficients`` table
    <workdir>/bad-column/coefficients.db has the table but no
                                          ``coefficient`` column
    <workdir>/bad-notsqlite/coefficients.db is plain text, not SQLite

Every database is a self-contained read-only-ready file (journal mode
DELETE, checkpointed, closed cleanly).  All values are integers so report
assertions are exact.

The module is also importable: ``create_pair(...)`` and
``expected_report_rows(...)`` are used by the acceptance driver.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path
from typing import Any, Sequence

# The contract the plugin validates by default.
READINGS_TABLE = "readings"
READINGS_COLUMNS = ("point_id", "reading")
COEFF_TABLE = "coefficients"
COEFF_COLUMNS = ("point_id", "coefficient")

REPORT_SQL = """
SELECT r.point_id AS point_id,
       r.reading AS reading,
       c.coefficient AS coefficient,
       r.reading * c.coefficient AS result
FROM readings.readings AS r
JOIN coefficients.coefficients AS c ON c.point_id = r.point_id
ORDER BY r.point_id
"""

# Prompt-canonical point-1 corrections per release sequence.
POINT1 = {
    "v1": (8, 2),    # 16
    "v2": (15, 3),   # 45
    "v3": (16, 4),   # 64
}


def _connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.execute("PRAGMA journal_mode=DELETE")
    return conn


def create_pair(
    pair_dir: str | Path,
    *,
    point1_reading: int,
    point1_coefficient: int,
    n_points: int = 12000,
    release_tag: str = "v1",
) -> dict[str, Path]:
    """Create ``readings.db`` and ``coefficients.db`` in ``pair_dir``.

    Points 1..n_points are generated deterministically with integer values;
    point 1 is forced to the given corrected values so the headline
    8/2 -> 16 and 15/3 -> 45 invariant is exact.
    """
    pair_dir = Path(pair_dir)
    readings_path = pair_dir / "readings.db"
    coeff_path = pair_dir / "coefficients.db"

    rconn = _connect(readings_path)
    try:
        rconn.execute(f"DROP TABLE IF EXISTS {READINGS_TABLE}")
        rconn.execute(
            f"CREATE TABLE {READINGS_TABLE} ("
            "point_id INTEGER PRIMARY KEY, "
            "reading INTEGER NOT NULL, "
            "note TEXT NOT NULL DEFAULT '')"
        )
        rows = []
        for pid in range(1, n_points + 1):
            if pid == 1:
                value = int(point1_reading)
                note = f"{release_tag} 测点1 读数（题面样例）"
            else:
                # Deterministic, release-stable baseline readings.
                value = 1000 + pid
                note = f"{release_tag} 常规读数"
            rows.append((pid, value, note))
        rconn.executemany(
            f"INSERT INTO {READINGS_TABLE}(point_id, reading, note) VALUES (?, ?, ?)", rows
        )
        rconn.commit()
        rconn.execute("PRAGMA wal_checkpoint(TRUNCATE)") if False else None
    finally:
        rconn.close()

    cconn = _connect(coeff_path)
    try:
        cconn.execute(f"DROP TABLE IF EXISTS {COEFF_TABLE}")
        cconn.execute(
            f"CREATE TABLE {COEFF_TABLE} ("
            "point_id INTEGER PRIMARY KEY, "
            "coefficient INTEGER NOT NULL, "
            "note TEXT NOT NULL DEFAULT '')"
        )
        rows = []
        for pid in range(1, n_points + 1):
            if pid == 1:
                value = int(point1_coefficient)
                note = f"{release_tag} 测点1 系数（题面样例）"
            else:
                # Small integer coefficients 1..3, stable across releases.
                value = 1 + (pid % 3)
                note = f"{release_tag} 常规系数"
            rows.append((pid, value, note))
        cconn.executemany(
            f"INSERT INTO {COEFF_TABLE}(point_id, coefficient, note) VALUES (?, ?, ?)", rows
        )
        cconn.commit()
    finally:
        cconn.close()

    # Make the files visibly read-only-ready (the plugin snapshots anyway).
    try:
        readings_path.chmod(0o644)
        coeff_path.chmod(0o644)
    except OSError:
        pass
    return {"readings": readings_path, "coefficients": coeff_path}


def create_bad_fixtures(workdir: str | Path, *, good_readings: str | Path | None = None) -> dict[str, dict[str, Path]]:
    """Create the three negative fixtures used by publish-validation tests.

    The valid readings file is reused from the already-seeded ``v1`` pair
    (or ``good_readings``), never regenerated with a different row count.
    """
    workdir = Path(workdir)
    if good_readings is None:
        good_readings = workdir / "v1" / "readings.db"
    good_readings = Path(good_readings)
    if not good_readings.is_file():
        raise FileNotFoundError(f"good readings file for negative fixtures not found: {good_readings}")
    paths: dict[str, dict[str, Path]] = {}

    # 1) Coefficients file opens but has no required table.
    bad_table_dir = workdir / "bad-table"
    bad_table_dir.mkdir(parents=True, exist_ok=True)
    bt_coeff = bad_table_dir / "coefficients.db"
    conn = _connect(bt_coeff)
    try:
        conn.execute("CREATE TABLE wrong_table (id INTEGER PRIMARY KEY, value TEXT)")
        conn.execute("INSERT INTO wrong_table(value) VALUES ('not-the-contract')")
        conn.commit()
    finally:
        conn.close()
    paths["bad-table"] = {"readings": good_readings, "coefficients": bt_coeff}

    # 2) Table exists but a required column is missing (factor instead of
    #    coefficient).
    bad_col_dir = workdir / "bad-column"
    bad_col_dir.mkdir(parents=True, exist_ok=True)
    bc_coeff = bad_col_dir / "coefficients.db"
    conn = _connect(bc_coeff)
    try:
        conn.execute(f"CREATE TABLE {COEFF_TABLE} (point_id INTEGER PRIMARY KEY, factor REAL)")
        conn.execute(f"INSERT INTO {COEFF_TABLE}(point_id, factor) VALUES (1, 2.0)")
        conn.commit()
    finally:
        conn.close()
    paths["bad-column"] = {"readings": good_readings, "coefficients": bc_coeff}

    # 3) The coefficients "file" is plain text, not SQLite.
    bad_notsql_dir = workdir / "bad-notsqlite"
    bad_notsql_dir.mkdir(parents=True, exist_ok=True)
    bn_coeff = bad_notsql_dir / "coefficients.db"
    bn_coeff.write_text("this is definitely not a SQLite database\n", encoding="utf-8")
    paths["bad-notsqlite"] = {"readings": good_readings, "coefficients": bn_coeff}

    return paths


def expected_report_rows(pair_dir: str | Path) -> list[tuple[int, int, int, int]]:
    """Run the canonical cross-DB report against a seed pair directory.

    Attaches the two files under the canonical aliases exactly like the
    plugin's pinned connection, returning ordered (point_id, reading,
    coefficient, result) tuples.
    """
    pair_dir = Path(pair_dir)
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute(
            f"ATTACH DATABASE '{(pair_dir / 'readings.db').as_posix()}' AS readings"
        )
        conn.execute(
            f"ATTACH DATABASE '{(pair_dir / 'coefficients.db').as_posix()}' AS coefficients"
        )
        return [tuple(r) for r in conn.execute(REPORT_SQL).fetchall()]
    finally:
        conn.close()


def point1_row(pair_dir: str | Path) -> tuple[int, int, int, int]:
    for row in expected_report_rows(pair_dir):
        if row[0] == 1:
            return row
    raise KeyError(f"point 1 missing in {pair_dir}")


def seed_all(workdir: str | Path, n_points: int = 12000) -> dict[str, Any]:
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    result: dict[str, Any] = {"workdir": str(workdir), "versions": {}, "bad": {}}
    for version, (r1, c1) in POINT1.items():
        pair_dir = workdir / version
        files = create_pair(pair_dir, point1_reading=r1, point1_coefficient=c1,
                             n_points=n_points, release_tag=version)
        result["versions"][version] = {
            "dir": str(pair_dir),
            "readings_path": str(files["readings"]),
            "coefficients_path": str(files["coefficients"]),
            "point1_expected": [1, r1, c1, r1 * c1],
            "n_points": n_points,
        }
    bad = create_bad_fixtures(workdir)
    for name, pair in bad.items():
        result["bad"][name] = {role: str(p) for role, p in pair.items()}
    return result


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Seed metering-release scenario databases")
    parser.add_argument("--workdir", required=True, help="Directory to create v1/v2/v3 + bad fixtures under")
    parser.add_argument("--points", type=int, default=12000, help="Rows per database (default 12000)")
    parser.add_argument("--json", action="store_true", help="Print the seed manifest as JSON")
    args = parser.parse_args(argv)

    manifest = seed_all(args.workdir, n_points=args.points)
    if args.json:
        print(json.dumps(manifest, ensure_ascii=False, indent=2))
    else:
        print(f"seeded metering scenario under {args.workdir}")
        for version, info in manifest["versions"].items():
            print(f"  {version}: point1={info['point1_expected']}  {info['dir']}")
        for name, info in manifest["bad"].items():
            print(f"  bad/{name}: {info['coefficients']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
