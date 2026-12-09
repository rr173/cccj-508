#!/usr/bin/env python3
"""
Administrative CLI for the metering-release plugin running inside a
Datasette process.  Talks to the plugin's JSON API over HTTP (stdlib only).

Examples:

    # What is live now and which old versions are drained?
    python metering_admin.py status --base-url http://127.0.0.1:8123 \\
        --token metering-admin-token

    # Publish a corrected pair as a new release (atomic in-process switch):
    python metering_admin.py publish \\
        --base-url http://127.0.0.1:8123 --token "$METERING_ADMIN_TOKEN" \\
        --version v2 \\
        --readings /data/corrected/readings.db \\
        --coefficients /data/corrected/coefficients.db \\
        --note "2026-12-09 测点1 更正 8/2 -> 15/3"

    # Evict a superseded version once no export is reading it:
    python metering_admin.py release --version v1 ...

    # Wait until a version has zero readers, then evict it:
    python metering_admin.py drain --version v1 --timeout 120 ...
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

DEFAULT_BASE_URL = "http://127.0.0.1:8123"
DEFAULT_TOKEN = "metering-admin-token"
PREFIXES = ("/-/metering", "/api/metering/v1", "/api/metering")


class AdminClient:
    def __init__(self, base_url: str, token: str | None, prefix: str = PREFIXES[0]):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.prefix = prefix

    def _request(
        self,
        method: str,
        path: str,
        *,
        payload: dict[str, Any] | None = None,
        timeout: float = 60.0,
    ) -> tuple[int, dict[str, Any], dict[str, str]]:
        url = self.base_url + self.prefix + path
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["X-Admin-Token"] = self.token
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read().decode("utf-8")
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
                status = resp.status
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            resp_headers = {k.lower(): v for k, v in (exc.headers or {}).items()}
            status = exc.code
        try:
            parsed = json.loads(body) if body else {}
        except json.JSONDecodeError:
            parsed = {"ok": False, "message": body[:1000]}
        return status, parsed, resp_headers

    def get(self, path: str) -> tuple[int, dict[str, Any], dict[str, str]]:
        return self._request("GET", path)

    def post(self, path: str, payload: dict[str, Any] | None = None) -> tuple[int, dict[str, Any], dict[str, str]]:
        return self._request("POST", path, payload=payload or {})


def _print_json(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def cmd_status(client: AdminClient, args: argparse.Namespace) -> int:
    status, body, _ = client.get("/releases")
    if status != 200:
        _print_json(body)
        return 1
    print(f"current release: {body.get('current_version')}")
    print(f"managed databases: {body.get('managed_databases')}")
    for rel in body.get("releases", []):
        flags = []
        if rel.get("current"):
            flags.append("CURRENT")
        if rel.get("released"):
            flags.append("RELEASED")
        if rel.get("drainable"):
            flags.append("DRAINABLE")
        if rel.get("active_readers"):
            flags.append(f"readers={rel['active_readers']}")
        if rel.get("active_csv_exports"):
            flags.append(f"csv_exports={rel['active_csv_exports']}")
        print(
            f"  {rel['version']:<16} seq={rel['sequence']:<3} "
            f"state={rel['state']:<9} fp={rel.get('fingerprint')} "
            f"{' '.join(flags)}"
        )
    if args.json:
        _print_json(body)
    return 0


def cmd_current(client: AdminClient, args: argparse.Namespace) -> int:
    status, body, headers = client.get("/current")
    _print_json(body)
    if headers.get("x-metering-release"):
        print(f"(response header X-Metering-Release: {headers['x-metering-release']})", file=sys.stderr)
    return 0 if status == 200 else 1


def cmd_publish(client: AdminClient, args: argparse.Namespace) -> int:
    readings = Path(args.readings).resolve()
    coefficients = Path(args.coefficients).resolve()
    missing = [str(p) for p in (readings, coefficients) if not p.is_file()]
    if missing:
        print(f"ERROR: 提交的文件不存在：{missing}", file=sys.stderr)
        return 2
    payload = {
        "version": args.version,
        "readings_path": str(readings),
        "coefficients_path": str(coefficients),
        "note": args.note or "",
    }
    status, body, headers = client.post("/releases", payload)
    _print_json(body)
    if status == 201 and body.get("ok"):
        print(
            f"\n[ok] 发布 {args.version} 已在运行中的 Datasette 进程内生效；"
            f"响应版本头 X-Metering-Release={headers.get('x-metering-release')}",
            file=sys.stderr,
        )
        return 0
    print(f"\n[failed] 发布被拒绝（HTTP {status}）；在线版本保持不变：{body.get('details', {}).get('current_version')}", file=sys.stderr)
    return 1


def cmd_release(client: AdminClient, args: argparse.Namespace) -> int:
    status, body, _ = client.post(f"/releases/{urllib.parse.quote(args.version)}/release", {})
    _print_json(body)
    if status == 200 and body.get("ok"):
        return 0
    if status == 409:
        print("\n[busy] 该版本仍有读取者；可用 `drain --version ...` 等待排空后自动撤下。", file=sys.stderr)
    return 1


def cmd_drain(client: AdminClient, args: argparse.Namespace) -> int:
    deadline = time.monotonic() + args.timeout
    last_readers = None
    while True:
        status, body, _ = client.get("/releases")
        if status != 200:
            _print_json(body)
            return 1
        rel = next((r for r in body.get("releases", []) if r.get("version") == args.version), None)
        if rel is None:
            print(f"版本 {args.version} 不存在", file=sys.stderr)
            return 1
        readers = rel.get("active_readers", 0)
        exports = rel.get("active_csv_exports", 0)
        if readers != last_readers:
            print(f"[drain] {args.version}: active_readers={readers} csv_exports={exports}")
            last_readers = readers
        if rel.get("released"):
            print(f"[drain] {args.version} 已撤下")
            return 0
        if readers == 0 and not rel.get("current"):
            status2, body2, _ = client.post(f"/releases/{urllib.parse.quote(args.version)}/release", {})
            _print_json(body2)
            return 0 if status2 == 200 and body2.get("ok") else 1
        if time.monotonic() >= deadline:
            print(f"[drain] 超时（{args.timeout}s）：{args.version} 仍有 {readers} 个读取者", file=sys.stderr)
            return 1
        time.sleep(args.interval)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="metering-release 在线发布管理")
    parser.add_argument("--base-url", default=os_environ_default(), help=f"Datasette 根地址（默认 {DEFAULT_BASE_URL}）")
    parser.add_argument("--token", default=__import__("os").environ.get("METERING_ADMIN_TOKEN", DEFAULT_TOKEN))
    parser.add_argument("--prefix", default=PREFIXES[0], help="API 前缀（默认 /-/metering）")
    sub = parser.add_subparsers(dest="command", required=True)

    p_status = sub.add_parser("status", help="列出所有发布版本与读取者/可撤下状态")
    p_status.add_argument("--json", action="store_true")
    p_status.set_defaults(func=cmd_status)

    p_current = sub.add_parser("current", help="查看当前在线版本")
    p_current.set_defaults(func=cmd_current)

    p_pub = sub.add_parser("publish", help="提交一对只读 SQLite 文件与新版本号并在进程内启用")
    p_pub.add_argument("--version", required=True)
    p_pub.add_argument("--readings", required=True, help="读数库 SQLite 文件路径")
    p_pub.add_argument("--coefficients", required=True, help="系数库 SQLite 文件路径")
    p_pub.add_argument("--note", default="")
    p_pub.set_defaults(func=cmd_publish)

    p_rel = sub.add_parser("release", help="撤下一个已排空的旧版本并释放其快照库")
    p_rel.add_argument("--version", required=True)
    p_rel.set_defaults(func=cmd_release)

    p_drain = sub.add_parser("drain", help="等待旧版本读取者归零后撤下")
    p_drain.add_argument("--version", required=True)
    p_drain.add_argument("--timeout", type=float, default=180.0)
    p_drain.add_argument("--interval", type=float, default=0.5)
    p_drain.set_defaults(func=cmd_drain)
    return parser


def os_environ_default() -> str:
    import os

    return os.environ.get("METERING_BASE_URL", DEFAULT_BASE_URL)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    client = AdminClient(args.base_url, args.token, prefix=args.prefix)
    try:
        return int(args.func(client, args))
    except urllib.error.URLError as exc:
        print(f"无法连接 Datasette（{args.base_url}）：{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
