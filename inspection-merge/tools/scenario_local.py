#!/usr/bin/env python3
"""
Local (no-Docker) end-to-end verification of the inspection online merge.

Spins up, as real OS processes on loopback:

* two Datasette instances (North / South), each with its own SQLite file and
  the inspection_merge plugin loaded from ../plugin;
* the reloadable router proxy (../tools/router_proxy.py) with a JSON route
  table that the supervisor rewrites at cutover;
* the migration supervisor control API (../tools/migration_supervisor.py);
* two station load clients (../tools/station_client.py) continuously writing
  and reading back.

Then drives ../tools/acceptance.py against the stack, terminates the North
Datasette process as the "storage shutdown" step, and tears everything down.

This is the exact same behavior the Docker Compose topology provides, just
without containers.  Run with the Python that has Datasette installed::

    /home/node/venv/bin/python tools/scenario_local.py
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

TOOLS_DIR = Path(__file__).resolve().parent
ROOT_DIR = TOOLS_DIR.parent
PLUGIN_DIR = ROOT_DIR / "plugin"
sys.path.insert(0, str(TOOLS_DIR))

import acceptance  # noqa: E402
import station_seed  # noqa: E402

ADMIN_TOKEN = "inspection-admin-token"
CLIENT_DURATION = float(os.environ.get("SCENARIO_DURATION", "55"))


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_url(url: str, timeout: float = 40.0, expect_json_ok: bool = False) -> None:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as resp:
                if resp.status == 200:
                    if expect_json_ok:
                        data = json.loads(resp.read().decode())
                        if data.get("ok") is False:
                            last = "ok=false"
                            time.sleep(0.3)
                            continue
                    return
        except Exception as exc:  # noqa: BLE001
            last = repr(exc)
        time.sleep(0.3)
    raise RuntimeError(f"timed out waiting for {url} (last={last})")


def port_closed(port: int, timeout: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            try:
                s.connect(("127.0.0.1", port))
                time.sleep(0.3)
            except OSError:
                return True
    return False


class ProcessGroup:
    def __init__(self):
        self.procs: dict[str, subprocess.Popen] = {}
        self.logs: dict[str, object] = {}
        self.work: Path | None = None

    def start(self, name: str, cmd: list[str], env: dict | None = None,
              cwd: Path | None = None, log_name: str | None = None):
        log_path = self.work / "logs" / (log_name or name) / ".log"
        log_path.parent.mkdir(parents=True, exist_ok=True)
        fh = open(log_path, "wb")
        self.logs[name] = fh
        full_env = os.environ.copy()
        full_env["PYTHONUNBUFFERED"] = "1"
        if env:
            full_env.update(env)
        proc = subprocess.Popen(
            cmd, cwd=str(cwd) if cwd else str(self.work),
            stdout=fh, stderr=subprocess.STDOUT, env=full_env,
            preexec_fn=os.setsid if os.name == "posix" else None,
        )
        self.procs[name] = proc
        print(f"[scenario] started {name} pid={proc.pid} log={log_path}", flush=True)
        return proc

    def stop(self, name: str, sig=signal.SIGTERM, wait: float = 15.0):
        proc = self.procs.get(name)
        if not proc or proc.poll() is not None:
            return
        try:
            os.killpg(os.getpgid(proc.pid), sig)
        except (ProcessLookupError, PermissionError):
            proc.send_signal(sig)
        try:
            proc.wait(timeout=wait)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                proc.kill()
            proc.wait(timeout=10)
        print(f"[scenario] stopped {name}", flush=True)

    def terminate_all(self):
        for name in list(self.procs):
            if name == "north-ds":
                continue  # handled explicitly by the shutdown callback
            self.stop(name)
        self.stop("north-ds")
        for fh in self.logs.values():
            try:
                fh.close()
            except Exception:  # noqa: BLE001
                pass


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="inspection-e2e-", dir="/tmp"))
    (work / "logs").mkdir()
    (work / "router").mkdir()
    (work / "reports").mkdir()
    print(f"[scenario] work dir: {work}", flush=True)

    north_db = work / "north.db"
    south_db = work / "south.db"
    station_seed.seed_station_db(str(north_db), "north", force=True)
    station_seed.seed_station_db(str(south_db), "south", force=True)

    p_north = find_free_port()
    p_south = find_free_port()
    p_router = find_free_port()
    p_router_admin = find_free_port()
    p_sup = find_free_port()

    routes_path = work / "router" / "routes.json"
    routes_config = {
        "listen": f"127.0.0.1:{p_router}",
        "admin_listen": f"127.0.0.1:{p_router_admin}",
        "upstream_timeout": 30,
        "routes": [
            {
                "name": "north",
                "prefix": "/north/v1",
                "upstream": f"http://127.0.0.1:{p_north}",
                "upstream_prefix": "/api/inspection/v1/stations/north",
            },
            {
                "name": "south",
                "prefix": "/south/v1",
                "upstream": f"http://127.0.0.1:{p_south}",
                "upstream_prefix": "/api/inspection/v1/stations/south",
            },
        ],
    }
    routes_path.write_text(json.dumps(routes_config, indent=2), encoding="utf-8")

    pg = ProcessGroup()
    pg.work = work
    py = sys.executable
    plugin_dir = str(PLUGIN_DIR)

    try:
        # --- North Datasette (original station storage) -------------------
        pg.start(
            "north-ds",
            [py, "-m", "datasette", "serve", str(north_db),
             "--host", "127.0.0.1", "--port", str(p_north),
             "--plugins-dir", plugin_dir],
            env={"INSPECTION_STATION": "north",
                 "INSPECTION_ADMIN_TOKEN": ADMIN_TOKEN},
            log_name="north-ds",
        )
        # --- South Datasette (merge target + its own station) -------------
        pg.start(
            "south-ds",
            [py, "-m", "datasette", "serve", str(south_db),
             "--host", "127.0.0.1", "--port", str(p_south),
             "--plugins-dir", plugin_dir],
            env={"INSPECTION_STATION": "south",
                 "INSPECTION_ADMIN_TOKEN": ADMIN_TOKEN},
            log_name="south-ds",
        )

        wait_url(f"http://127.0.0.1:{p_north}/api/inspection/v1/admin/health")
        wait_url(f"http://127.0.0.1:{p_south}/api/inspection/v1/admin/health")
        # Warm the plugin schema migration on both legacy databases.
        wait_url(f"http://127.0.0.1:{p_north}/api/inspection/v1/stations/north/batches/7",
                 expect_json_ok=True, timeout=60)
        wait_url(f"http://127.0.0.1:{p_south}/api/inspection/v1/stations/south/batches/7",
                 expect_json_ok=True, timeout=60)
        print("[scenario] both Datasette instances migrated and serving", flush=True)

        # --- Router --------------------------------------------------------
        pg.start(
            "router",
            [py, str(TOOLS_DIR / "router_proxy.py"), "--config", str(routes_path)],
            log_name="router",
        )
        wait_url(f"http://127.0.0.1:{p_router_admin}/health")
        wait_url(f"http://127.0.0.1:{p_router}/north/v1/batches/7", expect_json_ok=True)
        wait_url(f"http://127.0.0.1:{p_router}/south/v1/batches/7", expect_json_ok=True)

        # --- Supervisor ----------------------------------------------------
        sup_state = work / "supervisor_state.json"
        pg.start(
            "supervisor",
            [py, str(TOOLS_DIR / "migration_supervisor.py"), "--serve",
             "--control-host", "127.0.0.1", "--control-port", str(p_sup),
             "--north-base", f"http://127.0.0.1:{p_north}",
             "--south-base", f"http://127.0.0.1:{p_south}",
             "--router-config", str(routes_path),
             "--router-admin", f"http://127.0.0.1:{p_router_admin}",
             "--admin-token", ADMIN_TOKEN,
             "--state-file", str(sup_state),
             "--poll-interval", "0.1",
             "--drain-quiet-seconds", "1.2"],
            env={"POLL_INTERVAL": "0.1"},
            log_name="supervisor",
        )
        wait_url(f"http://127.0.0.1:{p_sup}/health")

        # --- Two independent load clients ----------------------------------
        # Clients hammer the regular load batches 1..6 (and signoff churn on
        # batch 8); the dedicated handover batch 7 is driven by the acceptance
        # script so its v3 -> v4 story stays deterministic.
        north_report = work / "reports" / "north-client.json"
        south_report = work / "reports" / "south-client.json"
        client_common = [
            "--batch-ids", "1,2,3,4,5,6", "--signoff-batch-ids", "8",
            "--duration", str(CLIENT_DURATION), "--workers", "2",
            "--request-gap", "0.5", "--resend-ratio", "0.15",
            "--mismatch-ratio", "0.05", "--signoff-ratio", "0.08",
        ]
        pg.start(
            "north-client",
            [py, str(TOOLS_DIR / "station_client.py"),
             "--base", f"http://127.0.0.1:{p_router}/north/v1",
             "--station", "north",
             "--supervisor-url", f"http://127.0.0.1:{p_sup}",
             "--report", str(north_report), *client_common],
            log_name="north-client",
        )
        pg.start(
            "south-client",
            [py, str(TOOLS_DIR / "station_client.py"),
             "--base", f"http://127.0.0.1:{p_router}/south/v1",
             "--station", "south",
             "--supervisor-url", f"http://127.0.0.1:{p_sup}",
             "--report", str(south_report), *client_common],
            log_name="south-client",
        )

        # --- Acceptance with real North process shutdown ------------------
        def shutdown_north():
            print("[scenario] >> shutting down NORTH datasette storage", flush=True)
            pg.stop("north-ds", sig=signal.SIGTERM, wait=20)
            if not port_closed(p_north, timeout=20):
                raise RuntimeError(f"north port {p_north} still open after shutdown")
            print("[scenario] north storage port closed", flush=True)

        cfg = acceptance.AcceptanceConfig(
            router_base=f"http://127.0.0.1:{p_router}",
            supervisor_base=f"http://127.0.0.1:{p_sup}",
            admin_token=ADMIN_TOKEN,
            report_paths={"north": str(north_report), "south": str(south_report)},
            shutdown_north=shutdown_north,
            warmup_min_requests=20,
            warmup_timeout=60,
            phase_timeout=150,
            post_shutdown_window=5.0,
            wait_for_final_reports=True,
            report_timeout=CLIENT_DURATION + 90,
            verbose=True,
        )
        summary = acceptance.run(cfg)
        (work / "acceptance-summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        # Mirror the summary into the solution reports directory for inspection.
        mirror = ROOT_DIR / "reports" / "local-e2e-summary.json"
        mirror.parent.mkdir(parents=True, exist_ok=True)
        mirror.write_text(json.dumps(
            {"work_dir": str(work), **summary}, ensure_ascii=False, indent=2),
            encoding="utf-8")

        print("\n===== CHECK LIST =====")
        for c in summary["checks"]:
            print(f"[{'PASS' if c['ok'] else 'FAIL'}] {c['name']} :: {c['detail'][:200]}")
        print(f"\nWORK DIR: {work}")
        print(f"LOGS: {work/'logs'}")
        return 0 if summary["ok"] else 1
    finally:
        pg.terminate_all()


if __name__ == "__main__":
    raise SystemExit(main())
