#!/usr/bin/env python3
"""
scenario_local.py — Report Guard 全本地真实进程编排。

  1. 播种 ops.db / analytics.db + guard-config.json（含 2 SQL 线程、
     120s 时间限、慢/快/同名报表定义），并直连实测慢 SQL 不干预耗时；
  2. 选空闲端口，用**真实子进程**启动
     ``python -m datasette serve ... --config guard-config.json
     --plugins-dir plugin``；
  3. 等待 /-/report-guard/health；
  4. 运行 acceptance.run_acceptance（含 2 执行+1 排队、5s 暂停、
     快报表并发 5s 返回等题面数字场景）；
  5. 写 reports/local-e2e-summary.json，失败时打印服务日志并返回非零。

环境变量：
    REPORT_GUARD_WORKDIR   复用/指定工作目录（默认 /tmp/report-guard-e2e-<rand>）
    REPORT_GUARD_PORT      固定端口（默认随机空闲端口）
    REPORT_GUARD_ADMIN_TOKEN 管理员令牌（默认 report-guard-admin-token）
    REPORT_GUARD_SLOW_ITERATIONS  覆盖慢查询迭代数（快速自测用小值）
    REPORT_GUARD_MEASURE_SLOW=0    跳过 20s+ 直连计时
    REPORT_GUARD_KEEP=1    保留工作目录与日志
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

TOOLS_DIR = Path(__file__).resolve().parent
DELIVERABLE_DIR = TOOLS_DIR.parent
PLUGIN_DIR = DELIVERABLE_DIR / "plugin"
REPORT_PATH = DELIVERABLE_DIR / "reports" / "local-e2e-summary.json"

sys.path.insert(0, str(TOOLS_DIR))
import report_seed as seed  # noqa: E402
import acceptance as acceptance_mod  # noqa: E402


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_health(base_url: str, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"{base_url}/-/report-guard/health", timeout=3) as resp:
                if resp.status == 200:
                    return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            time.sleep(0.4)
    raise RuntimeError(f"Report Guard server did not become healthy within {timeout}s: {last_error}")


def run_cli_smoke(base_url: str, token: str) -> dict:
    """通过 tools/guard_admin.py 对真实进程做一次 CLI 冒烟（health/status/
    pause/resume 快报表），返回结构化结果。"""
    cli_path = TOOLS_DIR / "guard_admin.py"
    py = sys.executable
    results: list[dict] = []

    def run(args: list[str]) -> dict:
        proc = subprocess.run(
            [py, str(cli_path), "--base-url", base_url, "--token", token, *args],
            capture_output=True,
            text=True,
            timeout=30,
        )
        return {"args": args, "rc": proc.returncode, "stdout": proc.stdout,
                "stderr": proc.stderr}

    health = run(["health"])
    results.append({"name": "cli-health", "ok": health["rc"] == 0 and '"ok": true' in health["stdout"], **health})
    status_json = run(["status", "--format", "json"])
    results.append({"name": "cli-status-json", "ok": status_json["rc"] == 0 and '"reports"' in status_json["stdout"]
                    and "slow_daily" in status_json["stdout"], **status_json})
    status_csv = run(["status", "--format", "csv"])
    results.append({"name": "cli-status-csv", "ok": status_csv["rc"] == 0
                     and "database,report" in status_csv["stdout"]
                     and "ops,slow_daily" in status_csv["stdout"], **status_csv})
    pause_fast = run(["pause", "ops", "fast_summary"])
    results.append({"name": "cli-pause-fast", "ok": pause_fast["rc"] == 0 and '"paused": true' in pause_fast["stdout"],
                    **pause_fast})
    resume_fast = run(["resume", "ops", "fast_summary"])
    results.append({"name": "cli-resume-fast", "ok": resume_fast["rc"] == 0 and '"paused": false' in resume_fast["stdout"],
                    **resume_fast})
    ok = all(r["ok"] for r in results)
    return {"ok": ok, "checks": results}


def main() -> int:
    workdir = Path(
        os.environ.get("REPORT_GUARD_WORKDIR")
        or "/tmp/report-guard-e2e-" + os.urandom(3).hex()
    )
    workdir.mkdir(parents=True, exist_ok=True)
    port = int(os.environ.get("REPORT_GUARD_PORT") or free_port())
    token = os.environ.get("REPORT_GUARD_ADMIN_TOKEN", "report-guard-admin-token")
    keep = os.environ.get("REPORT_GUARD_KEEP") == "1"

    print(f"[scenario] workdir={workdir} port={port}")
    manifest = seed.seed_all(workdir, token=token)
    slow = manifest["slow_report"]
    print(
        f"[scenario] seeded ops_rows={manifest['ops_db']['rows']} "
        f"analytics_rows={manifest['analytics_db']['rows']} "
        f"slow_N={slow['iterations']} "
        f"slow_burn={slow['uninterrupted_burn_seconds_measured']}s"
    )

    ops_db = Path(manifest["ops_db"]["path"]).resolve()
    analytics_db = Path(manifest["analytics_db"]["path"]).resolve()
    config_path = Path(manifest["config_path"]).resolve()

    env = os.environ.copy()
    env.update(
        {
            "REPORT_GUARD_ADMIN_TOKEN": token,
            "PYTHONUNBUFFERED": "1",
        }
    )

    log_path = workdir / "datasette.log"
    log_fp = log_path.open("wb")
    cmd = [
        sys.executable,
        "-m",
        "datasette",
        "serve",
        str(ops_db),
        str(analytics_db),
        "--immutable",
        str(ops_db),
        "--immutable",
        str(analytics_db),
        "--config",
        str(config_path),
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--plugins-dir",
        str(PLUGIN_DIR),
    ]
    print(f"[scenario] starting: {' '.join(cmd)}")
    proc = subprocess.Popen(cmd, cwd=str(workdir), env=env, stdout=log_fp, stderr=subprocess.STDOUT)

    base_url = f"http://127.0.0.1:{port}"
    summary: dict | None = None
    exit_code = 1
    try:
        try:
            wait_for_health(base_url)
            print(f"[scenario] server healthy at {base_url} (log: {log_path})")
        except Exception as exc:  # noqa: BLE001
            print(f"[scenario] server failed to start: {exc}", file=sys.stderr)
            print(log_path.read_text(errors="replace")[-5000:], file=sys.stderr)
            return 2

        summary = asyncio.run(acceptance_mod.run_acceptance(base_url, token, manifest))
        cli_smoke = run_cli_smoke(base_url, token)
        summary["cli_smoke"] = cli_smoke
        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        REPORT_PATH.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        (workdir / "acceptance-summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        print(
            f"[scenario] acceptance {summary['checks_passed']}/{summary['checks_total']} "
            f"ok={summary['ok']} elapsed={summary['elapsed_s']}s"
        )
        print(f"[scenario] cli smoke ok={cli_smoke['ok']} "
              f"({sum(1 for c in cli_smoke['checks'] if c['ok'])}/{len(cli_smoke['checks'])})")
        print(f"[scenario] timings={json.dumps(summary.get('timings', {}), ensure_ascii=False)}")
        print(f"[scenario] report: {REPORT_PATH}")
        if not summary["ok"]:
            for failure in summary["failures"]:
                print(f"  FAIL {failure['name']}: {failure['detail']}", file=sys.stderr)
            print("\n----- datasette log tail -----", file=sys.stderr)
            print(log_path.read_text(errors="replace")[-8000:], file=sys.stderr)
        if not cli_smoke["ok"]:
            for check in cli_smoke["checks"]:
                if not check["ok"]:
                    print(f"  CLI FAIL {check['name']}: rc={check['rc']} "
                          f"stdout={check['stdout'][:300]} stderr={check['stderr'][:300]}",
                          file=sys.stderr)
        exit_code = 0 if (summary["ok"] and cli_smoke["ok"]) else 1
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
        log_fp.close()
        if keep or exit_code != 0:
            print(f"[scenario] keeping workdir for inspection: {workdir}")
        else:
            # 成功时清理 bulky 派生文件，但保留日志与摘要
            try:
                for db in (workdir / "ops.db", workdir / "analytics.db"):
                    db.unlink(missing_ok=True)
                for suffix in ("-wal", "-shm"):
                    Path(str(workdir / "ops.db") + suffix).unlink(missing_ok=True)
                    Path(str(workdir / "analytics.db") + suffix).unlink(missing_ok=True)
            except OSError:
                pass
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
