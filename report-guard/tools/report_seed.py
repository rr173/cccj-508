#!/usr/bin/env python3
"""
report_seed.py — 为 Report Guard 验收播种题面拓扑。

在给定工作目录下生成：

* ``ops.db``  —— 值班主库：
    - 表 ``business_metrics``（确定性的当日业务指标，~300 行）；
    - 具名只读报表 ``fast_summary``：空载 1 秒内返回的小报表；
    - 具名只读慢报表 ``slow_daily``：仅用 SQLite 内建运算的递归 CTE
      重计算，迭代次数由 :iterations 绑定参数给出（验收负载用大值，
      恢复后验证用小值）；
* ``analytics.db`` —— 另一库：
    - 同名报表 ``slow_daily``，但是一条立即返回的快查询，返回可区分标记
      ``analytics / 20260101 / 42``，用于验证跨库同名隔离；
* ``guard-config.json`` —— Datasette ``--config`` 文件：
    - ``settings.num_sql_threads=2``：确定性制造“2 次执行 + 1 次排队”；
    - ``settings.sql_time_limit_ms=120000``：不干预时慢查询可跑 20s+，
      不会被 Datasette 普通超时提前打断；
    - ``databases.*.queries`` 定义三张具名报表；
    - ``plugins.report_guard.admin_token``。

用法（库函数）：
    manifest = seed_all(Path("/tmp/xxx"), slow_iterations=26_000_000)

命令行：
    python report_seed.py <workdir> [--slow-iterations N] [--no-measure]

环境变量：
    REPORT_GUARD_SLOW_ITERATIONS  覆盖慢查询迭代数
    REPORT_GUARD_MEASURE_SLOW=0    跳过慢查询直连计时证据
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any

#: 校准目标：单条慢 SQL 不干预时至少占用 20 秒（取 22s 目标 + 余量）。
TARGET_BURN_SECONDS = 22.0
DEFAULT_SLOW_ITERATIONS = 26_000_000
FAST_ROWS = 320
ANALYTICS_ROWS = 120

# 慢报表 SQL：全部为 SQLite 内建运算（递归 CTE + 算术 + 内建函数）。
# :iterations 由请求参数绑定；HTTP 查询参数一律是字符串，而 SQLite 中
# INTEGER < TEXT 恒为真（存储类排序），所以必须 CAST 成 INTEGER，否则
# 递归条件会变成永真、查询跑到 sql_time_limit_ms。负载阶段打大值、
# 恢复验证打小值，而报表地址与 SQL 定义不变。
SLOW_REPORT_SQL = """
WITH RECURSIVE seq(i) AS (
    SELECT 1
    UNION ALL
    SELECT i + 1 FROM seq WHERE i < CAST(:iterations AS INTEGER)
)
SELECT
    count(*) AS iterations,
    round(
        sum(
            (i * 2654435761) % 1000003
            + length(hex(randomblob(12)))
            + (i % 997) * 0.0001
        ),
        4
    ) AS checksum
FROM seq
""".strip()

FAST_REPORT_SQL = """
SELECT id, metric, ROUND(value, 4) AS value, created_at
FROM business_metrics
ORDER BY id
LIMIT 200
""".strip()

OTHER_FAST_REPORT_SQL = """
SELECT metric, count(*) AS n, round(sum(value), 4) AS total
FROM business_metrics
GROUP BY metric
ORDER BY metric
""".strip()

ANALYTICS_SAME_NAME_SQL = """
SELECT 'analytics' AS database_name,
       'slow_daily' AS report_name,
       20260101 AS marker,
       42 AS value
""".strip()

ANALYTICS_FAST_SQL = """
SELECT id, region, ROUND(amount, 2) AS amount
FROM region_metrics
ORDER BY id
LIMIT 100
""".strip()


def _connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path))
    conn.execute("PRAGMA journal_mode=DELETE")
    return conn


def seed_ops_db(path: Path) -> dict[str, Any]:
    if path.exists():
        path.unlink()
    conn = _connect(path)
    try:
        conn.execute(
            """
            CREATE TABLE business_metrics (
                id INTEGER PRIMARY KEY,
                metric TEXT NOT NULL,
                value REAL NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        metrics = [
            ("orders_total", 1234.5),
            ("orders_paid", 987.25),
            ("revenue_cny", 86420.75),
            ("visitors", 54321.0),
            ("conversion_rate", 0.0372),
            ("refund_count", 12.0),
            ("support_tickets", 38.0),
            ("shipments", 2104.0),
        ]
        rows = []
        for i in range(1, FAST_ROWS + 1):
            name, base = metrics[i % len(metrics)]
            value = round(base + (i * 1.37) % 999.0, 4)
            day = 9 + (i % 20)
            created = f"2026-12-{day:02d} 08:{i % 60:02d}:00"
            rows.append((i, name, value, created))
        conn.executemany(
            "INSERT INTO business_metrics (id, metric, value, created_at) "
            "VALUES (?, ?, ?, ?)",
            rows,
        )
        conn.commit()
        count = conn.execute("SELECT count(*) FROM business_metrics").fetchone()[0]
        head = conn.execute(
            "SELECT id, metric, value FROM business_metrics ORDER BY id LIMIT 1"
        ).fetchone()
    finally:
        conn.close()
    return {"path": str(path), "rows": count, "first_row": list(head)}


def seed_analytics_db(path: Path) -> dict[str, Any]:
    if path.exists():
        path.unlink()
    conn = _connect(path)
    try:
        conn.execute(
            """
            CREATE TABLE region_metrics (
                id INTEGER PRIMARY KEY,
                region TEXT NOT NULL,
                amount REAL NOT NULL
            )
            """
        )
        regions = ["north", "south", "east", "west", "central"]
        rows = [
            (i, regions[i % len(regions)], round(1000 + i * 7.25, 2))
            for i in range(1, ANALYTICS_ROWS + 1)
        ]
        conn.executemany(
            "INSERT INTO region_metrics (id, region, amount) VALUES (?, ?, ?)",
            rows,
        )
        conn.commit()
        count = conn.execute("SELECT count(*) FROM region_metrics").fetchone()[0]
    finally:
        conn.close()
    return {"path": str(path), "rows": count}


def measure_slow_burn(iterations: int) -> float:
    """用真实 sqlite3 直连测量慢 SQL 在给定迭代数下的纯执行秒数。"""
    conn = sqlite3.connect(":memory:")
    try:
        t0 = time.monotonic()
        cur = conn.execute(SLOW_REPORT_SQL, {"iterations": iterations})
        cur.fetchall()
        return time.monotonic() - t0
    finally:
        conn.close()


def calibrate_iterations() -> tuple[int, float]:
    """按 2M 探针线性外推，选出让单跑约 TARGET_BURN_SECONDS 的迭代数。"""
    probe = 2_000_000
    probe_seconds = measure_slow_burn(probe)
    if probe_seconds <= 0:
        return DEFAULT_SLOW_ITERATIONS, 0.0
    estimated = int(TARGET_BURN_SECONDS * probe / probe_seconds * 1.15)
    n = max(5_000_000, min(40_000_000, estimated))
    return n, probe_seconds


def write_config(
    path: Path,
    token: str,
    *,
    slow_iterations: int,
    num_sql_threads: int = 2,
    sql_time_limit_ms: int = 120_000,
) -> dict[str, Any]:
    config = {
        "settings": {
            "num_sql_threads": num_sql_threads,
            "sql_time_limit_ms": sql_time_limit_ms,
            "max_returned_rows": 1000,
        },
        "databases": {
            "ops": {
                "queries": {
                    "slow_daily": {
                        "title": "当日慢报表（递归内建计算）",
                        "description": "仅使用 SQLite 内建运算的重计算具名只读报表。",
                        "sql": SLOW_REPORT_SQL,
                    },
                    "fast_summary": {
                        "title": "当日业务快报表",
                        "description": "空载时 1 秒内完成的小报表。",
                        "sql": FAST_REPORT_SQL,
                    },
                    "metric_breakdown": {
                        "title": "指标汇总（同库其他报表）",
                        "sql": OTHER_FAST_REPORT_SQL,
                    },
                }
            },
            "analytics": {
                "queries": {
                    "slow_daily": {
                        "title": "区域分析同名报表（快）",
                        "description": "另一数据库中与 ops.slow_daily 同名但独立的报表。",
                        "sql": ANALYTICS_SAME_NAME_SQL,
                    },
                    "region_report": {
                        "title": "区域明细快报表",
                        "sql": ANALYTICS_FAST_SQL,
                    },
                }
            },
        },
        "plugins": {
            "report_guard": {
                "admin_token": token,
                "admin_enabled": True,
            }
        },
    }
    path.write_text(json.dumps(config, ensure_ascii=False, indent=2), encoding="utf-8")
    return config


def seed_all(
    workdir: Path | str,
    *,
    slow_iterations: int | None = None,
    token: str = "report-guard-admin-token",
    measure_full_burn: bool | None = None,
) -> dict[str, Any]:
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)

    env_n = os.environ.get("REPORT_GUARD_SLOW_ITERATIONS")
    if slow_iterations is None and env_n:
        slow_iterations = int(env_n)
    if slow_iterations is None:
        slow_iterations, _probe = calibrate_iterations()

    if measure_full_burn is None:
        measure_full_burn = os.environ.get("REPORT_GUARD_MEASURE_SLOW", "1") != "0"

    ops_path = workdir / "ops.db"
    analytics_path = workdir / "analytics.db"
    ops_manifest = seed_ops_db(ops_path)
    analytics_manifest = seed_analytics_db(analytics_path)

    config_path = workdir / "guard-config.json"
    config = write_config(config_path, token, slow_iterations=slow_iterations)

    slow_burn_seconds: float | None = None
    if measure_full_burn:
        slow_burn_seconds = round(measure_slow_burn(slow_iterations), 3)

    manifest = {
        "workdir": str(workdir),
        "ops_db": ops_manifest,
        "analytics_db": analytics_manifest,
        "config_path": str(config_path),
        "slow_report": {
            "database": "ops",
            "report": "slow_daily",
            "iterations": slow_iterations,
            "sql": SLOW_REPORT_SQL,
            "uninterrupted_burn_seconds_measured": slow_burn_seconds,
            "expected_min_seconds": 20.0,
        },
        "fast_report": {"database": "ops", "report": "fast_summary", "sql": FAST_REPORT_SQL},
        "same_name_other_db": {
            "database": "analytics",
            "report": "slow_daily",
            "marker_row": ["analytics", "slow_daily", 20260101, 42],
        },
        "admin_token": token,
        "config": config,
    }
    (workdir / "seed-manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Seed Report Guard E2E topology")
    parser.add_argument("workdir", type=Path)
    parser.add_argument("--slow-iterations", type=int, default=None)
    parser.add_argument("--no-measure", action="store_true")
    parser.add_argument("--token", default="report-guard-admin-token")
    args = parser.parse_args(argv)
    manifest = seed_all(
        args.workdir,
        slow_iterations=args.slow_iterations,
        token=args.token,
        measure_full_burn=not args.no_measure,
    )
    print(json.dumps({
        "workdir": manifest["workdir"],
        "ops_rows": manifest["ops_db"]["rows"],
        "analytics_rows": manifest["analytics_db"]["rows"],
        "slow_iterations": manifest["slow_report"]["iterations"],
        "slow_burn_seconds": manifest["slow_report"]["uninterrupted_burn_seconds_measured"],
        "config": manifest["config_path"],
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
