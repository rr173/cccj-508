#!/usr/bin/env python3
"""
Online merge + cutover supervisor for the inspection stations.

Drives the whole North -> South online retirement:

1. Baseline: export a consistent snapshot of the North Datasette
   (batches + findings + request journal) and merge it into the South
   Datasette's station-qualified ``north`` namespace.
2. Tail: continuously replay new North journal rows (every business write is
   recorded atomically with its original response) through the South business
   API using the SAME request numbers.  South idempotency makes replay
   at-least-once safe.
3. Cutover: atomically rewrite the router config so the stable North business
   prefix points at South, reload the router, and wait for the OLD North
   upstream's in-flight count to drain while continuing to tail the journal
   (this captures requests that entered the old route before reload and
   finish afterwards).
4. Verify: compare North and South's ``north`` namespace row-by-row.  Only
   then report ``can_shutdown_north_storage = true``.

Control API (stdlib http.server):

    GET  /health
    GET  /status
    POST /migration/start
    POST /cutover
    POST /verify
    POST /retirement/north/start        # start migration + optional auto cutover
    POST /retirement/north/mark-retired

Runs with the Python standard library only.
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


class HttpError(Exception):
    def __init__(self, status: int, body: str):
        super().__init__(f"HTTP {status}: {body[:300]}")
        self.status = status
        self.body = body


def http_request(
    method: str,
    url: str,
    *,
    token: str | None = None,
    body: Any = None,
    timeout: float = 15.0,
    extra_headers: dict | None = None,
) -> tuple[int, Any, dict]:
    data = None
    headers = {"Accept": "application/json"}
    if token:
        headers["X-Admin-Token"] = token
        headers["Authorization"] = f"Bearer {token}"
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if extra_headers:
        headers.update(extra_headers)
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            hdrs = {k.lower(): v for k, v in resp.headers.items()}
            try:
                parsed = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                parsed = raw
            return resp.status, parsed, hdrs
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            parsed = raw
        return exc.code, parsed, {k.lower(): v for k, v in (exc.headers or {}).items()}
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise ConnectionError(f"{method} {url} failed: {exc}") from exc


class Supervisor:
    def __init__(self, args: argparse.Namespace):
        self.north_base = args.north_base.rstrip("/")
        self.south_base = args.south_base.rstrip("/")
        self.router_config = args.router_config
        self.router_admin = args.router_admin.rstrip("/")
        self.token = args.admin_token
        self.state_file = args.state_file
        self.poll_interval = args.poll_interval
        self.quiet_seconds = args.drain_quiet_seconds
        self.cutover_timeout = args.cutover_timeout
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.repl_thread: threading.Thread | None = None
        self.cutover_thread: threading.Thread | None = None
        self.state: dict[str, Any] = {
            "phase": "idle",  # idle|migrating|cutting_over|draining|verifying|
            # ready_to_shutdown|retired|verification_failed|error
            "baseline_done": False,
            "baseline_seq": 0,
            "replicated_seq": 0,
            "replayed_requests": 0,
            "replay_errors": 0,
            "north_max_seq": 0,
            "barrier_seq": 0,
            "cutover_generation": None,
            "old_north_upstream": None,
            "can_shutdown_north_storage": False,
            "ready_at": None,
            "last_error": None,
            "events": [],
            "convergence": None,
        }
        self._load_state()

    # -- persistence / events ---------------------------------------------

    def _load_state(self):
        try:
            with open(self.state_file, "r", encoding="utf-8") as f:
                saved = json.load(f)
            for k, v in saved.items():
                if k in self.state and k != "events":
                    self.state[k] = v
            # A previous run that reached ready stays ready (idempotent resume).
        except (OSError, json.JSONDecodeError):
            pass

    def _save_state(self):
        try:
            tmp = self.state_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.state, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self.state_file)
        except OSError:
            pass

    def event(self, message: str, level: str = "info"):
        line = f"{time.strftime('%H:%M:%S')} [{level}] {message}"
        print(f"[supervisor] {line}", flush=True)
        with self.lock:
            self.state["events"].append(line)
            self.state["events"] = self.state["events"][-200:]
        self._save_state()

    def status(self) -> dict:
        with self.lock:
            return dict(self.state)

    def _set_phase(self, phase: str, **kw):
        with self.lock:
            self.state["phase"] = phase
            self.state.update(kw)
        self._save_state()

    # -- migration replication --------------------------------------------

    def _admin_url(self, base: str, path: str) -> str:
        return f"{base}/api/inspection/v1/admin{path}"

    def start_migration(self) -> dict:
        with self.lock:
            if self.repl_thread and self.repl_thread.is_alive():
                return {"ok": True, "already_running": True, "status": self.status()}
            self.stop_event.clear()
            self.repl_thread = threading.Thread(
                target=self._replication_loop, name="replication", daemon=True
            )
            self.repl_thread.start()
        self.event("迁移复制循环已启动")
        return {"ok": True, "started": True, "status": self.status()}

    def _baseline(self):
        if self.state["baseline_done"]:
            return
        self._set_phase("migrating", last_error=None)
        self.event("导出北站一致快照（batches/findings/requests）")
        status, export_resp, _ = http_request(
            "GET", self._admin_url(self.north_base, "/stations/north/export"),
            token=self.token, timeout=30,
        )
        if status != 200 or not isinstance(export_resp, dict) or "export" not in export_resp:
            raise RuntimeError(f"北站导出失败 status={status} body={export_resp}")
        export = export_resp["export"]
        self.event(
            f"快照: batches={len(export.get('batches', []))} "
            f"findings={len(export.get('findings', []))} "
            f"requests={len(export.get('requests', []))} max_seq={export['max_seq']}"
        )
        mstatus, merge_resp, _ = http_request(
            "POST", self._admin_url(self.south_base, "/stations/north/merge"),
            token=self.token, body=export, timeout=60,
        )
        if mstatus != 200 or not isinstance(merge_resp, dict) or not merge_resp.get("ok"):
            raise RuntimeError(f"南站合并失败 status={mstatus} body={merge_resp}")
        with self.lock:
            self.state["baseline_done"] = True
            self.state["baseline_seq"] = int(export["max_seq"])
            self.state["replicated_seq"] = int(export["max_seq"])
        self._save_state()
        self.event(f"基线并库完成: {merge_resp.get('counts')}")

    def _tail(self) -> list[dict]:
        after = int(self.state["replicated_seq"])
        status, resp, _ = http_request(
            "GET",
            self._admin_url(self.north_base, f"/stations/north/export?after_seq={after}"),
            token=self.token, timeout=15,
        )
        if status != 200 or not isinstance(resp, dict) or "export" not in resp:
            raise ConnectionError(f"北站 tail 导出失败 status={status}")
        export = resp["export"]
        with self.lock:
            self.state["north_max_seq"] = int(export.get("max_seq", after))
        return export.get("requests", []) or []

    def _replay_one(self, row: dict) -> bool:
        path = row["path"]
        if not path.startswith("/api/"):
            path = "/api/inspection/v1/" + path.lstrip("/")
        body = json.loads(row["request_json"]) if row.get("request_json") else {}
        url = self.south_base + path
        try:
            status, _resp, _hdrs = http_request("POST", url, body=body, timeout=20)
        except ConnectionError as exc:
            with self.lock:
                self.state["replay_errors"] += 1
                self.state["last_error"] = str(exc)
            self.event(f"重放 seq={row['seq']} request={row['request_id']} 网络失败: {exc}",
                       "warn")
            return False
        # Any HTTP status (including 409 business conflict) is the valid
        # outcome of the replayed request; the journal row is now replicated.
        with self.lock:
            self.state["replayed_requests"] += 1
            self.state["last_error"] = None
        if status >= 500:
            with self.lock:
                self.state["replay_errors"] += 1
                self.state["last_error"] = f"south replay HTTP {status}"
            self.event(f"重放 seq={row['seq']} 返回 {status}，将重试", "warn")
            return False
        return True

    def _replication_loop(self):
        try:
            self._baseline()
        except Exception as exc:  # noqa: BLE001
            self._set_phase("error", last_error=f"baseline: {exc}")
            self.event(f"基线迁移失败: {exc}", "error")
            return
        while not self.stop_event.is_set():
            # Migration is complete once the barrier is verified; North is
            # then shut down by the operator/orchestrator, so stop polling it.
            with self.lock:
                phase = self.state.get("phase")
            if phase in ("ready_to_shutdown", "retired"):
                self.stop_event.wait(1.0)
                continue
            try:
                rows = self._tail()
                for row in rows:
                    ok = self._replay_one(row)
                    if not ok:
                        break  # retry this row next tick
                    with self.lock:
                        self.state["replicated_seq"] = int(row["seq"])
                    self._save_state()
                if rows:
                    self.event(
                        f"复制推进到 seq={self.state['replicated_seq']} "
                        f"(累计重放 {self.state['replayed_requests']})"
                    )
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    self.state["last_error"] = str(exc)
                self.event(f"复制循环异常: {exc}", "warn")
            self.stop_event.wait(self.poll_interval)

    def _journal_head(self, base: str, station: str = "north") -> int:
        status, resp, _ = http_request(
            "GET", self._admin_url(base, f"/stations/{station}/journal-head"),
            token=self.token, timeout=10,
        )
        if status != 200 or not isinstance(resp, dict):
            raise ConnectionError(f"journal-head failed status={status}")
        return int(resp["max_seq"])

    def catch_up(self, timeout: float = 20.0, target_seq: int | None = None) -> bool:
        """Wait until the replication loop has replayed through target_seq
        (or the current North head)."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                head = self._journal_head(self.north_base)
                with self.lock:
                    self.state["north_max_seq"] = head
                    replicated = int(self.state["replicated_seq"])
                goal = head if target_seq is None else max(head, int(target_seq))
                if replicated >= goal and self.state.get("last_error") is None:
                    return True
            except Exception:  # noqa: BLE001
                pass
            time.sleep(self.poll_interval)
        return False

    # -- cutover -----------------------------------------------------------

    def start_cutover(self) -> dict:
        with self.lock:
            if self.cutover_thread and self.cutover_thread.is_alive():
                return {"ok": True, "already_running": True, "status": self.status()}
            self.cutover_thread = threading.Thread(
                target=self._cutover_workflow, name="cutover", daemon=True
            )
            self.cutover_thread.start()
        return {"ok": True, "cutover_started": True, "status": self.status()}

    def _read_router_config(self) -> dict:
        with open(self.router_config, "r", encoding="utf-8") as f:
            return json.load(f)

    def _write_router_config(self, cfg: dict):
        directory = os.path.dirname(os.path.abspath(self.router_config))
        tmp = os.path.join(directory, f".routes.json.{os.getpid()}.tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)
        os.replace(tmp, self.router_config)

    def _router_status(self) -> dict:
        status, resp, _ = http_request("GET", f"{self.router_admin}/status", timeout=5)
        if status != 200 or not isinstance(resp, dict):
            raise ConnectionError(f"router admin status failed: {status}")
        return resp

    def _wait_router_generation(self, expected_upstream: str, timeout: float = 10.0) -> dict:
        deadline = time.monotonic() + timeout
        last = {}
        while time.monotonic() < deadline:
            try:
                last = self._router_status()
                north = next((r for r in last.get("routes", []) if r["name"] == "north"), None)
                if north and north["upstream"].rstrip("/") == expected_upstream.rstrip("/"):
                    return last
            except ConnectionError:
                pass
            time.sleep(0.1)
        raise RuntimeError(f"路由器未在 {timeout}s 内切换到 {expected_upstream}; last={last}")

    def _drain_old_upstream(self, old_url: str) -> None:
        """Wait for in-flight requests pinned to the old North upstream."""
        deadline = time.monotonic() + self.cutover_timeout
        while time.monotonic() < deadline:
            try:
                st = self._router_status()
                up = st.get("upstreams", {}).get(old_url.rstrip("/"))
                active = up["active"] if up else 0
            except ConnectionError:
                active = 1  # cannot observe; keep waiting
            if active <= 0:
                self.event(f"旧北站路由在途请求已排空 (upstream={old_url})")
                return
            time.sleep(0.1)
        self.event(f"等待旧路由排空超时，继续最终校验 (active 仍可能计数)", "warn")

    def _wait_journal_quiet(self) -> int:
        """Wait until North journal head is stable for quiet_seconds;
        return the stable barrier sequence."""
        last_seq = -1
        stable_since = None
        barrier = 0
        deadline = time.monotonic() + self.cutover_timeout
        while time.monotonic() < deadline:
            try:
                seq = self._journal_head(self.north_base)
            except Exception as exc:  # noqa: BLE001
                self.event(f"journal quiet 轮询失败: {exc}", "warn")
                seq = last_seq
            barrier = seq
            if seq == last_seq:
                if stable_since is None:
                    stable_since = time.monotonic()
                elif time.monotonic() - stable_since >= self.quiet_seconds:
                    self.event(f"北站日志已稳定在 seq={seq} 达 {self.quiet_seconds}s（屏障点）")
                    return int(seq)
            else:
                stable_since = None
                last_seq = seq
            time.sleep(self.poll_interval)
        return int(barrier)

    def _cutover_workflow(self):
        try:
            self._set_phase("cutting_over", can_shutdown_north_storage=False, last_error=None)
            if not self.state["baseline_done"]:
                self._baseline()
            self.event("切换前尽力追上复制滞后…")
            if not self.catch_up(timeout=10):
                self.event("切换前未完全追平（将由屏障+排空校验兜底）", "warn")

            cfg = self._read_router_config()
            north_route = next((r for r in cfg["routes"] if r["name"] == "north"), None)
            if north_route is None:
                raise RuntimeError("路由配置中缺少 north 路由")
            old_upstream = north_route["upstream"].rstrip("/")
            new_upstream = self.south_base.rstrip("/")
            with self.lock:
                self.state["old_north_upstream"] = old_upstream

            if old_upstream != new_upstream:
                north_route["upstream"] = new_upstream
                self._write_router_config(cfg)
                self.event(f"路由配置已重写: north {old_upstream} -> {new_upstream}")
                # Ask the router to reload immediately (the file watcher also
                # picks it up within 0.2s).  In-flight requests keep using the
                # captured old upstream inside the proxy.
                try:
                    http_request("POST", f"{self.router_admin}/reload", timeout=5)
                except ConnectionError:
                    pass
                rst = self._wait_router_generation(new_upstream)
                with self.lock:
                    self.state["cutover_generation"] = rst.get("generation")
                self.event(f"路由器已重载到 generation {rst.get('generation')}")
            else:
                self.event("north 路由已指向南站，无需重写")

            self._set_phase("draining")
            # Requests that entered the old route before reload are still
            # pinned to old_upstream and may commit new journal rows on North.
            self._drain_old_upstream(old_upstream)
            # Journal quiet gives us the final North commit barrier B.
            barrier = self._wait_journal_quiet()
            with self.lock:
                self.state["barrier_seq"] = barrier
            # Replicate every North journal row at or before the barrier.
            if not self.catch_up(timeout=30, target_seq=barrier):
                raise RuntimeError(f"屏障 seq={barrier} 的日志未全部复制到南站")

            self._set_phase("verifying")
            convergence = self._verify_barrier(barrier)
            attempts = 0
            while not convergence["match"] and attempts < 15:
                attempts += 1
                self.event(f"屏障收敛校验未通过，重试 {attempts}: {convergence.get('diff')}", "warn")
                # More old-route tail rows may still land; advance the barrier.
                new_barrier = self._wait_journal_quiet()
                if new_barrier > barrier:
                    barrier = new_barrier
                    with self.lock:
                        self.state["barrier_seq"] = barrier
                self.catch_up(timeout=20, target_seq=barrier)
                time.sleep(0.8)
                convergence = self._verify_barrier(barrier)

            with self.lock:
                self.state["convergence"] = convergence
            if not convergence["match"]:
                self._set_phase("verification_failed", last_error=convergence.get("diff"))
                self.event(f"屏障收敛校验失败: {convergence.get('diff')}", "error")
                return

            self._set_phase(
                "ready_to_shutdown",
                can_shutdown_north_storage=True,
                ready_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            )
            self.event(f"北站屏障 seq={barrier} 全部数据已在南站核对一致；可以关停北站存储")
        except Exception as exc:  # noqa: BLE001
            self._set_phase("error", last_error=str(exc))
            self.event(f"切流工作流失败: {exc!r}", "error")

    def mark_retired(self) -> dict:
        self._set_phase("retired", can_shutdown_north_storage=False)
        self.event("北站存储已关停，北站业务全部由南站办理")
        return {"ok": True, "phase": "retired"}

    # -- verification ------------------------------------------------------

    def _export(self, base: str, station: str = "north") -> dict:
        status, resp, _ = http_request(
            "GET", self._admin_url(base, f"/stations/{station}/export"),
            token=self.token, timeout=30,
        )
        if status != 200 or not isinstance(resp, dict) or "export" not in resp:
            raise RuntimeError(f"export {base} station={station} failed status={status}")
        return resp["export"]

    def _verify_barrier(self, barrier_seq: int) -> dict:
        """Verify that everything North committed up to ``barrier_seq`` is
        faithfully present in South's ``north`` namespace.

        South is allowed to be *ahead* of the barrier because clients keep
        writing through the switched address after cutover: those are new
        requests with new request numbers.  What must match exactly is the
        North-committed barrier subset:

        * every North journal request with seq <= barrier (idempotency
          history + original outcome status) exists in South;
        * every North finding (immutable, station-local ids) exists in South
          with the same owning batch / content / added version;
        * every North batch exists in South with the same sample id; its
          South version is at least the North barrier version, and a batch
          signed on North is signed on South with the same fixed version.
        """
        north = self._export(self.north_base, "north")
        south = self._export(self.south_base, "north")
        diffs: list[str] = []

        nb = {b["id"]: b for b in north["batches"]}
        sb = {b["id"]: b for b in south["batches"]}
        for bid, b in nb.items():
            s = sb.get(bid)
            if not s:
                diffs.append(f"batch {bid} missing in south")
                continue
            if b.get("sample_id") != s.get("sample_id"):
                diffs.append(f"batch {bid}.sample_id north={b.get('sample_id')!r} "
                             f"south={s.get('sample_id')!r}")
            if int(s.get("version", 0)) < int(b.get("version", 0)):
                diffs.append(f"batch {bid}.version south={s.get('version')} "
                             f"< north barrier={b.get('version')}")
            if b.get("status") == "signed":
                if s.get("status") != "signed":
                    diffs.append(f"batch {bid} signed on north but south status={s.get('status')!r}")
                elif s.get("signed_version") != b.get("signed_version"):
                    diffs.append(f"batch {bid}.signed_version north={b.get('signed_version')} "
                                 f"south={s.get('signed_version')}")

        # Findings are immutable.  The baseline bulk merge preserves original
        # station-local ids; tail replay through the business API may assign a
        # fresh merged-sequence id for the small pre-cutover tail, and clients
        # keep appending after the switch, so South is allowed to hold extra
        # findings.  What must hold is that every North-committed finding
        # (same owning batch + content + added version) is present in South.
        def _content_multiset(rows):
            out: dict[tuple, int] = {}
            for f in rows:
                key = (int(f["batch_id"]), f.get("content", ""), int(f.get("added_version", 1)))
                out[key] = out.get(key, 0) + 1
            return out

        nf_multi = _content_multiset(north["findings"])
        sf_multi = _content_multiset(south["findings"])
        for key, count in nf_multi.items():
            if sf_multi.get(key, 0) < count:
                diffs.append(f"north finding batch={key[0]} content={key[1][:40]!r} "
                             f"added_v={key[2]} x{count} missing in south "
                             f"(south has {sf_multi.get(key, 0)})")
        # Stronger identity check for the bulk-merged historical ids: every
        # North finding id that the baseline merge carried must map to the same
        # (batch, content) on South when that exact id exists there.
        sf_by_id = {f["id"]: f for f in south["findings"]}
        for f in north["findings"]:
            s = sf_by_id.get(f["id"])
            if s is not None and (s.get("content") != f.get("content")
                                  or int(s.get("batch_id", -1)) != int(f.get("batch_id", -1))):
                diffs.append(f"finding id {f['id']} identity mismatch: "
                             f"north=({f.get('batch_id')},{f.get('content')[:30]!r}) "
                             f"south=({s.get('batch_id')},{s.get('content')[:30]!r})")

        nr = {r["request_id"]: r for r in north["requests"] if int(r["seq"]) <= barrier_seq}
        sr = {r["request_id"]: r for r in south["requests"]}
        for rid, r in nr.items():
            s = sr.get(rid)
            if not s:
                diffs.append(f"barrier request {rid} (seq {r['seq']}) missing in south")
                continue
            for col in ("operation", "payload_hash", "response_status"):
                if r.get(col) != s.get(col):
                    diffs.append(f"request {rid}.{col}: north={r.get(col)!r} south={s.get(col)!r}")

        result = {
            "match": not diffs,
            "barrier_seq": int(barrier_seq),
            "diff": "; ".join(diffs[:20]),
            "north_counts": {"batches": len(nb), "findings": len(north["findings"]),
                             "barrier_requests": len(nr), "requests_total": len(north["requests"])},
            "south_counts": {"batches": len(sb), "findings": len(south["findings"]),
                             "requests": len(sr)},
            "checked_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        return result

    def verify_now(self) -> dict:
        try:
            barrier = self._journal_head(self.north_base)
            result = self._verify_barrier(barrier)
        except Exception as exc:  # noqa: BLE001
            result = {"match": False, "diff": str(exc)}
        with self.lock:
            self.state["convergence"] = result
        self._save_state()
        return result


# ---------------------------------------------------------------------------
# Control HTTP server
# ---------------------------------------------------------------------------


def make_handler(sup: Supervisor):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            return

        def _json(self, status: int, obj: dict):
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
            self.close_connection = True

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length") or 0)
            if not length:
                return {}
            raw = self.rfile.read(length)
            try:
                return json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                return {}

        def do_GET(self):
            path = self.path.split("?", 1)[0]
            if path == "/health":
                self._json(200, {"ok": True, "service": "migration-supervisor"})
            elif path == "/status":
                self._json(200, {"ok": True, "status": sup.status()})
            elif path == "/verify":
                self._json(200, {"ok": True, "convergence": sup.verify_now()})
            else:
                self._json(404, {"ok": False, "error": "not_found"})

        def do_POST(self):
            path = self.path.split("?", 1)[0]
            try:
                if path == "/migration/start":
                    self._json(200, sup.start_migration())
                elif path == "/cutover":
                    self._json(202, sup.start_cutover())
                elif path == "/verify":
                    self._json(200, {"ok": True, "convergence": sup.verify_now()})
                elif path == "/retirement/north/start":
                    body = self._read_json()
                    out = sup.start_migration()
                    delay = body.get("cutover_after")
                    if delay is not None:
                        def _auto():
                            time.sleep(float(delay))
                            sup.start_cutover()
                        threading.Thread(target=_auto, daemon=True).start()
                        out["auto_cutover_after"] = delay
                    self._json(200, out)
                elif path == "/retirement/north/mark-retired":
                    self._json(200, sup.mark_retired())
                else:
                    self._json(404, {"ok": False, "error": "not_found"})
            except Exception as exc:  # noqa: BLE001
                self._json(500, {"ok": False, "error": str(exc)})

    return Handler


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Inspection online-merge supervisor")
    p.add_argument("--serve", action="store_true")
    p.add_argument("--control-host", default="127.0.0.1")
    p.add_argument("--control-port", type=int, default=9090)
    p.add_argument("--north-base", default=_env("NORTH_BASE", "http://127.0.0.1:8101"))
    p.add_argument("--south-base", default=_env("SOUTH_BASE", "http://127.0.0.1:8102"))
    p.add_argument("--router-config", default=_env("ROUTER_CONFIG", "routes.json"))
    p.add_argument("--router-admin", default=_env("ROUTER_ADMIN", "http://127.0.0.1:8110"))
    p.add_argument("--admin-token", default=_env("ADMIN_TOKEN", "inspection-admin-token"))
    p.add_argument("--state-file", default=_env("SUPERVISOR_STATE", "supervisor_state.json"))
    p.add_argument("--poll-interval", type=float, default=float(_env("POLL_INTERVAL", "0.25")))
    p.add_argument("--drain-quiet-seconds", type=float,
                   default=float(_env("DRAIN_QUIET_SECONDS", "1.5")))
    p.add_argument("--cutover-timeout", type=float,
                   default=float(_env("CUTOVER_TIMEOUT", "30")))
    args = p.parse_args(argv)

    sup = Supervisor(args)
    server = ThreadingHTTPServer((args.control_host, args.control_port), make_handler(sup))
    server.daemon_threads = True
    print(f"[supervisor] control API on http://{args.control_host}:{args.control_port}",
          flush=True)
    print(f"[supervisor] north={args.north_base} south={args.south_base} "
          f"router_config={args.router_config} router_admin={args.router_admin}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        sup.stop_event.set()
        server.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
