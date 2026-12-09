#!/usr/bin/env python3
"""
Full local, no-Docker E2E orchestration for metering-release.

  1. Seed v1/v2/v3 metrology pairs + negative fixtures in a temp work dir
     (point 1: 8*2=16 -> 15*3=45 -> 16*4=64).
  2. Launch a REAL `datasette serve` subprocess with the plugin loaded,
     the two v1 files published immutable + --crossdb, and an isolated
     METERING_STATE_DIR.
  3. Wait for the plugin health endpoint.
  4. Run tools/acceptance.py's checks in-process (slow CSV streams overlap
     publishes; drain/evict semantics; validation all-or-nothing).
  5. Write reports/local-e2e-summary.json and exit non-zero on any failure.

Environment overrides:
    METERING_WORKDIR   reuse/create this directory instead of a temp dir
    METERING_PORT      fixed port (default: a free ephemeral port)
    METERING_POINTS    rows per seeded database (default 12000)
    METERING_KEEP=1    keep the work dir and server log after the run
    METERING_TOKEN     admin token (default metering-admin-token)
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

TOOLS_DIR = Path(__file__).resolve().parent
DELIVERABLE_DIR = TOOLS_DIR.parent
PLUGIN_DIR = DELIVERABLE_DIR / "plugin"
REPORT_PATH = DELIVERABLE_DIR / "reports" / "local-e2e-summary.json"

sys.path.insert(0, str(TOOLS_DIR))
import metering_seed as seed  # noqa: E402
import acceptance as acceptance_mod  # noqa: E402


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_health(base_url: str, timeout: float = 60.0) -> None:
    import urllib.request

    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"{base_url}/-/metering/health", timeout=3) as resp:
                if resp.status == 200:
                    return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            time.sleep(0.4)
    raise RuntimeError(f"Datasette/plugin did not become healthy within {timeout}s: {last_error}")


def main() -> int:
    workdir = Path(os.environ.get("METERING_WORKDIR") or "/tmp/metering-e2e-" + os.urandom(3).hex())
    workdir.mkdir(parents=True, exist_ok=True)
    state_dir = workdir / "state"
    # Always start from a clean release store (the workdir may be reused via
    # METERING_WORKDIR); seeded data under workdir/seed is regenerated anyway.
    import shutil

    shutil.rmtree(state_dir, ignore_errors=True)
    state_dir.mkdir(parents=True, exist_ok=True)
    port = int(os.environ.get("METERING_PORT") or free_port())
    token = os.environ.get("METERING_ADMIN_TOKEN", "metering-admin-token")
    n_points = int(os.environ.get("METERING_POINTS", "400000"))
    keep = os.environ.get("METERING_KEEP") == "1"

    print(f"[scenario] workdir={workdir} port={port} points={n_points}")
    manifest = seed.seed_all(workdir / "seed", n_points=n_points)
    manifest_path = workdir / "seed-manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    v1 = manifest["versions"]["v1"]
    readings = Path(v1["readings_path"]).resolve()
    coefficients = Path(v1["coefficients_path"]).resolve()

    env = os.environ.copy()
    env.update(
        {
            "METERING_STATE_DIR": str(state_dir),
            "METERING_ADMIN_TOKEN": token,
            "METERING_INITIAL_VERSION": "v1",
            "METERING_ADMIN_ENABLED": "1",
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
        str(readings),
        str(coefficients),
        "--immutable",
        str(readings),
        "--immutable",
        str(coefficients),
        "--crossdb",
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
            print(log_path.read_text(errors="replace")[-4000:], file=sys.stderr)
            return 2

        summary = asyncio.run(
            acceptance_mod.run_acceptance(base_url, token, manifest_path, str(state_dir))
        )
        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        REPORT_PATH.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        (workdir / "acceptance-summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        print(
            f"[scenario] acceptance {summary['checks_passed']}/{summary['checks_total']} "
            f"ok={summary['ok']} elapsed={summary['elapsed_s']}s"
        )
        print(f"[scenario] report: {REPORT_PATH}")
        if not summary["ok"]:
            for failure in summary["failures"]:
                print(f"  FAIL {failure['name']}: {failure['detail']}", file=sys.stderr)
            print("\n----- datasette log tail -----", file=sys.stderr)
            print(log_path.read_text(errors="replace")[-6000:], file=sys.stderr)
        exit_code = 0 if summary["ok"] else 1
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
            # Keep the seeded data + logs? The summary is the evidence; remove
            # the bulky seeded DBs but leave the log and manifest.
            try:
                import shutil

                for p in (workdir / "seed").glob("*/"):
                    shutil.rmtree(p, ignore_errors=True)
            except OSError:
                pass
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
