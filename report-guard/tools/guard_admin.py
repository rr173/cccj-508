#!/usr/bin/env python3
"""
guard_admin.py — Report Guard 管理员命令行入口。

对正在运行的 Datasette（加载 report_guard 插件）执行：

    guard_admin.py status [--format json|csv|table]
    guard_admin.py pause  <database> <report>
    guard_admin.py resume <database> <report>
    guard_admin.py health

连接参数：
    --base-url URL   默认 $REPORT_GUARD_BASE_URL 或 http://127.0.0.1:8123
    --token TOKEN    默认 $REPORT_GUARD_ADMIN_TOKEN 或 report-guard-admin-token

示例：
    python guard_admin.py --base-url http://127.0.0.1:8123 status
    python guard_admin.py pause ops slow_daily
    python guard_admin.py resume ops slow_daily
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

PREFIX = "/-/report-guard"


class GuardClient:
    def __init__(self, base_url: str, token: str):
        self.base_url = base_url.rstrip("/")
        self.token = token

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        accept: str = "application/json",
        raw: bool = False,
    ) -> tuple[int, str, dict[str, str]]:
        url = self.base_url + path
        data = None
        headers = {"X-Admin-Token": self.token, "Accept": accept}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                text = resp.read().decode("utf-8", errors="replace")
                return resp.status, text, dict(resp.headers)
        except urllib.error.HTTPError as exc:
            text = exc.read().decode("utf-8", errors="replace")
            return exc.code, text, dict(exc.headers or {})
        except urllib.error.URLError as exc:
            raise SystemExit(f"无法连接 {url}: {exc.reason}") from exc

    def status(self, fmt: str = "json") -> tuple[int, Any]:
        if fmt == "csv":
            code, text, _ = self._request("GET", f"{PREFIX}/status.csv", accept="text/csv")
            return code, text
        code, text, _ = self._request("GET", f"{PREFIX}/status.json")
        try:
            return code, json.loads(text)
        except json.JSONDecodeError:
            return code, {"_raw": text}

    def action(self, action: str, database: str, report: str) -> tuple[int, dict[str, Any]]:
        code, text, _ = self._request(
            "POST", f"{PREFIX}/{action}", body={"database": database, "report": report}
        )
        try:
            return code, json.loads(text)
        except json.JSONDecodeError:
            return code, {"_raw": text}

    def health(self) -> tuple[int, dict[str, Any]]:
        code, text, _ = self._request("GET", f"{PREFIX}/health")
        try:
            return code, json.loads(text)
        except json.JSONDecodeError:
            return code, {"_raw": text}


def print_table(payload: dict[str, Any]) -> None:
    reports = payload.get("reports") or []
    if not reports:
        print("（暂无纳管报表）")
        return
    headers = ["database", "report", "state", "queued", "executing", "longest_s", "cancelled"]
    rows = []
    for r in reports:
        rows.append(
            [
                r["database"],
                r["report"],
                "PAUSED" if r["paused"] else "running",
                r["queued"],
                r["executing"],
                f"{r['longest_exec_seconds']:.2f}",
                r.get("calls_cancelled", 0),
            ]
        )
    width = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            width[i] = max(width[i], len(str(cell)))
    line = "  ".join(h.ljust(width[i]) for i, h in enumerate(headers))
    print(line)
    print("-" * len(line))
    for row in rows:
        print("  ".join(str(cell).ljust(width[i]) for i, cell in enumerate(row)))
    t = payload.get("totals") or {}
    print(f"\ntotals: queued={t.get('queued')} executing={t.get('executing')}")


def print_csv_text(text: str) -> None:
    reader = csv.reader(io.StringIO(text))
    for row in reader:
        print(",".join(row))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Report Guard 管理员 CLI")
    parser.add_argument("--base-url", default=os.environ.get("REPORT_GUARD_BASE_URL", "http://127.0.0.1:8123"))
    parser.add_argument("--token", default=os.environ.get("REPORT_GUARD_ADMIN_TOKEN", "report-guard-admin-token"))
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_status = sub.add_parser("status", help="查看各报表排队/执行/最久时长")
    p_status.add_argument("--format", choices=["json", "csv", "table"], default="table")
    sub.add_parser("health", help="健康检查")
    p_pause = sub.add_parser("pause", help="暂停指定报表并取消在途调用")
    p_pause.add_argument("database")
    p_pause.add_argument("report")
    p_resume = sub.add_parser("resume", help="恢复指定报表")
    p_resume.add_argument("database")
    p_resume.add_argument("report")
    args = parser.parse_args(argv)

    client = GuardClient(args.base_url, args.token)

    if args.cmd == "health":
        code, body = client.health()
        print(json.dumps(body, ensure_ascii=False, indent=2))
        return 0 if code == 200 and body.get("ok") else 1

    if args.cmd == "status":
        code, body = client.status("csv" if args.format == "csv" else "json")
        if code == 401:
            print(f"认证失败（401）：{body if isinstance(body, str) else body.get('message')}", file=sys.stderr)
            return 2
        if args.format == "csv":
            print_csv_text(body)
        elif args.format == "json":
            print(json.dumps(body, ensure_ascii=False, indent=2))
        else:
            print_table(body)
        return 0 if code == 200 else 1

    code, body = client.action(args.cmd, args.database, args.report)
    print(json.dumps(body, ensure_ascii=False, indent=2))
    if code == 401:
        return 2
    return 0 if code == 200 and body.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
