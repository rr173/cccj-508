#!/usr/bin/env python3
"""
End-to-end acceptance driver for the North -> South online merge.

Works against any running topology that exposes:

* a router with stable station prefixes (default layout):
    <router>/north/v1/...  -> North business API (pre-cutover: north Datasette,
                               post-cutover: South merged store)
    <router>/south/v1/...  -> South business API
* a migration supervisor control API (``/status``, ``/migration/start``,
  ``/cutover``, ...)
* client JSON reports written by station_client.py

It performs the exact scenario from the task statement and asserts:

* same-numbered North/South batches and findings stay distinguishable;
* appends bump versions; the v3 -> v4 handover example and stale v3 sign-off
  version conflict with v4 findings readable;
* request-number idempotency (same id+content -> original result, including a
  request whose first result was produced before cutover and is replayed
  after North storage is shut down); same id+different content -> conflict;
* supervisor reaches ``ready_to_shutdown`` with converged data;
* North storage shutdown is performed via the configured hook/command and
  afterwards all North business traffic and request replays are served by
  South;
* both load clients report zero unexpected failures / readback / idempotency
  self-check failures.

Stdlib only.  Can be run directly on the Docker host or imported by
scenario_local.py.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable


class CheckFailure(Exception):
    pass


@dataclass
class AcceptanceConfig:
    router_base: str = "http://127.0.0.1:8100"
    supervisor_base: str = "http://127.0.0.1:9090"
    admin_token: str = "inspection-admin-token"
    report_paths: dict[str, str] = field(default_factory=lambda: {
        "north": "reports/north-client.json",
        "south": "reports/south-client.json",
    })
    shutdown_north: Callable[[], None] | None = None
    shutdown_cmd: str | None = None
    warmup_min_requests: int = 20
    warmup_timeout: float = 60.0
    phase_timeout: float = 150.0
    post_shutdown_window: float = 6.0
    wait_for_final_reports: bool = True
    report_timeout: float = 120.0
    verbose: bool = True


class AcceptanceRunner:
    def __init__(self, cfg: AcceptanceConfig):
        self.cfg = cfg
        self.checks: list[dict] = []
        self.failures: list[str] = []
        self.evidence: dict[str, Any] = {}

    def log(self, msg: str):
        if self.cfg.verbose:
            print(f"[accept] {msg}", flush=True)

    def check(self, name: str, condition: bool, detail: str = ""):
        rec = {"name": name, "ok": bool(condition), "detail": detail}
        self.checks.append(rec)
        if condition:
            self.log(f"  PASS  {name} {('- ' + detail) if detail else ''}")
        else:
            self.failures.append(f"{name}: {detail}")
            self.log(f"  FAIL  {name} -- {detail}")

    # -- HTTP --------------------------------------------------------------

    def http(self, method: str, url: str, body: dict | None = None,
             headers: dict | None = None, timeout: float = 20.0):
        data = None
        hdrs = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
        if headers:
            hdrs.update(headers)
        req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                try:
                    parsed = json.loads(raw) if raw else None
                except json.JSONDecodeError:
                    parsed = raw
                return resp.status, parsed, {k.lower(): v for k, v in resp.headers.items()}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                parsed = raw
            return exc.code, parsed, {k.lower(): v for k, v in (exc.headers or {}).items()}
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            return -1, None, {"error": str(exc)}

    def north(self, path: str) -> str:
        return f"{self.cfg.router_base.rstrip('/')}/north/v1{path}"

    def south(self, path: str) -> str:
        return f"{self.cfg.router_base.rstrip('/')}/south/v1{path}"

    def sup(self, path: str) -> str:
        return f"{self.cfg.supervisor_base.rstrip('/')}{path}"

    def wait_http_ok(self, url: str, timeout: float = 30.0) -> dict:
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            status, body, _ = self.http("GET", url)
            if status == 200 and isinstance(body, dict) and body.get("ok"):
                return body
            last = (status, body)
            time.sleep(0.4)
        raise CheckFailure(f"等待 {url} 就绪超时: {last}")

    def wait_supervisor_phase(self, phases: set[str], timeout: float) -> dict:
        deadline = time.monotonic() + timeout
        last = {}
        while time.monotonic() < deadline:
            status, body, _ = self.http("GET", self.sup("/status"))
            if status == 200 and isinstance(body, dict):
                last = body.get("status", {})
                phase = last.get("phase")
                if phase in phases:
                    return last
                if phase in ("error", "verification_failed"):
                    raise CheckFailure(f"主管状态进入 {phase}: {last.get('last_error')} "
                                       f"convergence={last.get('convergence')}")
            time.sleep(0.5)
        raise CheckFailure(f"等待主管阶段 {phases} 超时，最后状态: {json.dumps(last, ensure_ascii=False)[:800]}")

    def read_report(self, station: str) -> dict | None:
        path = self.cfg.report_paths.get(station)
        if not path or not os.path.exists(path):
            return None
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except (OSError, json.JSONDecodeError):
            return None

    def wait_for_warmup(self):
        deadline = time.monotonic() + self.cfg.warmup_timeout
        while time.monotonic() < deadline:
            ok = True
            total = 0
            for station in ("north", "south"):
                rep = self.read_report(station)
                if not rep:
                    ok = False
                    break
                total += int(rep.get("counters", {}).get("requests_total", 0))
            if ok and total >= self.cfg.warmup_min_requests:
                self.log(f"流量预热完成，两侧累计请求 {total}")
                return
            time.sleep(1.0)
        self.check("client-traffic-warmup", False, "客户端报告未达到预热请求数")

    # -- main scenario -----------------------------------------------------

    def run(self) -> dict:
        t0 = time.monotonic()
        try:
            self._phase_ready_and_baseline()
            self._phase_start_migration_and_example()
            self._phase_cutover()
            self._phase_shutdown_north()
            self._phase_post_shutdown_checks()
            self._phase_client_reports()
        except CheckFailure as exc:
            self.failures.append(str(exc))
            self.log(f"场景中断: {exc}")
        except Exception as exc:  # noqa: BLE001
            self.failures.append(f"未预期异常: {exc!r}")
            self.log(f"场景异常: {exc!r}")

        elapsed = time.monotonic() - t0
        summary = {
            "ok": not self.failures,
            "checks": self.checks,
            "checks_total": len(self.checks),
            "checks_passed": sum(1 for c in self.checks if c["ok"]),
            "failures": self.failures,
            "evidence": self.evidence,
            "elapsed_s": round(elapsed, 1),
        }
        self.log(f"验收完成: {summary['checks_passed']}/{summary['checks_total']} 项通过, "
                 f"ok={summary['ok']}, 耗时 {summary['elapsed_s']}s")
        return summary

    # -- phases ------------------------------------------------------------

    def _phase_ready_and_baseline(self):
        self.log("阶段1：拓扑就绪与切流前基线")
        nb7 = self.wait_http_ok(self.north("/batches/7"))["batch"]
        sb7 = self.wait_http_ok(self.south("/batches/7"))["batch"]
        nb1 = self.wait_http_ok(self.north("/batches/1"))["batch"]
        sb1 = self.wait_http_ok(self.south("/batches/1"))["batch"]
        self.evidence["baseline"] = {
            "north_batch7_version": nb7["version"],
            "south_batch7_version": sb7["version"],
            "north_batch1_version": nb1["version"],
            "south_batch1_version": sb1["version"],
        }
        self.check("north-batch7-at-version-3", nb7["version"] == 3
                   and len(nb7["findings"]) == 3,
                   f"version={nb7['version']} findings={len(nb7['findings'])}")
        self.check("south-batch7-independent-version-2", sb7["version"] == 2
                   and len(sb7["findings"]) == 2,
                   f"version={sb7['version']}")
        self.check("same-number-batch1-distinguishable",
                   nb1["station"] == "north" and sb1["station"] == "south"
                   and {f["content"] for f in nb1["findings"]}.isdisjoint(
                       {f["content"] for f in sb1["findings"]}),
                   "north/south batch 1 contents disjoint")
        # South content must not appear under the north prefix.
        north7_contents = [f["content"] for f in nb7["findings"]]
        self.check("north7-has-north-handover-findings",
                   any("北站移交批次7" in c for c in north7_contents),
                   str(north7_contents))
        self.wait_for_warmup()

    def _phase_start_migration_and_example(self):
        self.log("阶段2：在重叠流量中执行 v3->v4 交接样例（先于基线快照），随后启动在线并库")

        # The deterministic handover example runs while the stable North
        # address still routes to the original North storage and BEFORE the
        # migration baseline snapshot, so its request journal (including the
        # original result envelope) is carried into South by the verbatim
        # baseline merge and can be replayed exactly after shutdown.
        ts = uuid.uuid4().hex[:10]
        self.append_rid = f"accept-handover-append-{ts}"
        self.stale_sign_rid = f"accept-stale-signoff-v3-{ts}"
        self.example_content = "验收样例：移交期间确认追加发现，批次由版本3变为版本4"

        st, app, _ = self.http(
            "POST", self.north("/batches/7/findings"),
            {"request_id": self.append_rid, "content": self.example_content},
        )
        self.check("handover-append-200", st == 200 and isinstance(app, dict)
                   and app.get("ok"), f"status={st} body={str(app)[:300]}")
        if st != 200:
            raise CheckFailure("交接追加失败，后续样例无法进行")
        self.example_first_version = app["version"]
        self.example_first_finding_id = app["finding"]["id"]
        self.check("handover-append-version-4", app.get("version") == 4
                   and app["batch"]["version"] == 4,
                   f"version={app.get('version')} finding_id={self.example_first_finding_id}")

        # Stale sign-off with the old reviewed version 3 must conflict.
        st, sign, _ = self.http(
            "POST", self.north("/batches/7/signoff"),
            {"request_id": self.stale_sign_rid, "version": 3},
        )
        self.check("stale-v3-signoff-conflict", st == 409 and isinstance(sign, dict)
                   and sign.get("error") == "version_conflict"
                   and sign.get("details", {}).get("current_version") == 4,
                   f"status={st} body={str(sign)[:400]}")
        self.example_stale_conflict = sign

        # And the new version-4 finding is readable through the same address.
        _, g, _ = self.http("GET", self.north("/batches/7"))
        b7 = g["batch"]
        self.check("version4-findings-readable", b7["version"] == 4
                   and any(f["content"] == self.example_content for f in b7["findings"]),
                   f"version={b7['version']} count={len(b7['findings'])}")
        self.evidence["example"] = {
            "append_request_id": self.append_rid,
            "stale_sign_request_id": self.stale_sign_rid,
            "first_version": self.example_first_version,
            "first_finding_id": self.example_first_finding_id,
        }

        # Now start the online merge; the baseline snapshot includes the
        # example requests above.
        status, body, _ = self.http("POST", self.sup("/migration/start"), body={})
        self.check("supervisor-migration-started", status == 200 and body.get("ok"),
                   f"status={status} body={str(body)[:200]}")

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            _, stt, _ = self.http("GET", self.sup("/status"))
            s = (stt or {}).get("status", {})
            if s.get("baseline_done"):
                break
            time.sleep(0.5)
        else:
            raise CheckFailure("基线并库在 60s 内未完成")
        self.log("基线并库完成（含交接样例），等待切流")

    def _phase_cutover(self):
        self.log("阶段3：触发在线切流并等待退役就绪")
        st, body, _ = self.http("POST", self.sup("/cutover"), body={})
        self.check("cutover-accepted", st == 202 and isinstance(body, dict)
                   and body.get("ok"), f"status={st} body={str(body)[:200]}")
        final = self.wait_supervisor_phase(
            {"ready_to_shutdown", "retired"}, self.cfg.phase_timeout
        )
        self.check("supervisor-ready-to-shutdown",
                   final.get("phase") == "ready_to_shutdown"
                   and final.get("can_shutdown_north_storage") is True,
                   f"phase={final.get('phase')} convergence={final.get('convergence')}")
        conv = final.get("convergence") or {}
        self.check("convergence-matches", conv.get("match") is True,
                   f"north={conv.get('north_counts')} south={conv.get('south_counts')} diff={conv.get('diff')}")
        self.evidence["cutover_status"] = {
            "phase": final.get("phase"),
            "generation": final.get("cutover_generation"),
            "old_north_upstream": final.get("old_north_upstream"),
            "convergence": conv,
            "replayed_requests": final.get("replayed_requests"),
        }
        # Give the router a moment to settle and clients to cross the reload.
        time.sleep(2.0)

    def _phase_shutdown_north(self):
        self.log("阶段4：关停北站存储")
        if self.cfg.shutdown_north is not None:
            self.cfg.shutdown_north()
            self.check("north-storage-shutdown-hook", True, "in-process callback")
        elif self.cfg.shutdown_cmd:
            self.log(f"执行关停命令: {self.cfg.shutdown_cmd}")
            proc = subprocess.run(self.cfg.shutdown_cmd, shell=True,
                                  capture_output=True, text=True, timeout=120)
            self.check("north-storage-shutdown-cmd", proc.returncode == 0,
                       f"rc={proc.returncode} stdout={proc.stdout[-300:]} stderr={proc.stderr[-300:]}")
        else:
            self.check("north-storage-shutdown", False,
                       "未提供 shutdown_north 回调或 --shutdown-cmd")
            return
        # Let any post-shutdown traffic flow.
        time.sleep(self.cfg.post_shutdown_window)
        self.http("POST", self.sup("/retirement/north/mark-retired"), body={})

    def _phase_post_shutdown_checks(self):
        self.log("阶段5：关停后经原业务地址办理北站业务与请求重送")
        # The stable north address must now be served by South.
        st, g, _ = self.http("GET", self.north("/batches/7"))
        self.check("north-address-served-after-shutdown", st == 200 and g.get("ok"),
                   f"status={st}")
        b7 = g["batch"] if isinstance(g, dict) else {}
        self.check("north-batch7-v4-after-shutdown", b7.get("version") == 4
                   and any(f["content"] == self.example_content for f in b7.get("findings", [])),
                   f"version={b7.get('version')}")

        # Resend the pre-cutover append request (first result produced at
        # North before cutover) through the unchanged address after shutdown.
        st, replay, hdrs = self.http(
            "POST", self.north("/batches/7/findings"),
            {"request_id": self.append_rid, "content": self.example_content},
        )
        self.check("pre-cutover-append-resend-replays",
                   st == 200 and isinstance(replay, dict)
                   and replay.get("version") == self.example_first_version
                   and (replay.get("finding") or {}).get("id") == self.example_first_finding_id
                   and hdrs.get("x-idempotent-replay") == "1",
                   f"status={st} replay_flag={hdrs.get('x-idempotent-replay')} "
                   f"body={str(replay)[:300]}")

        # Resend the stale v3 sign-off request: original conflict result.
        st, replay_sign, hdrs = self.http(
            "POST", self.north("/batches/7/signoff"),
            {"request_id": self.stale_sign_rid, "version": 3},
        )
        self.check("pre-cutover-stale-signoff-resend-original-conflict",
                   st == 409 and isinstance(replay_sign, dict)
                   and replay_sign.get("error") == "version_conflict"
                   and hdrs.get("x-idempotent-replay") == "1",
                   f"status={st} hdr={hdrs.get('x-idempotent-replay')} body={str(replay_sign)[:300]}")

        # A fresh stale sign-off still follows current rules on South.
        fresh_rid = f"accept-fresh-stale-{uuid.uuid4().hex[:8]}"
        st, fresh, _ = self.http(
            "POST", self.north("/batches/7/signoff"),
            {"request_id": fresh_rid, "version": 3},
        )
        self.check("fresh-stale-signoff-still-conflicts-on-south",
                   st == 409 and fresh.get("error") == "version_conflict"
                   and fresh.get("details", {}).get("current_version") == 4,
                   f"status={st} body={str(fresh)[:300]}")

        # Signed north batch 9 remains immutable via the old address.
        st, app9, _ = self.http(
            "POST", self.north("/batches/9/findings"),
            {"request_id": f"accept-after-shutdown-{uuid.uuid4().hex[:8]}",
             "content": "关停后试图追加到已签核批次"},
        )
        self.check("signed-north-batch-still-immutable",
                   st == 409 and app9.get("error") == "batch_signed",
                   f"status={st} error={app9.get('error') if isinstance(app9, dict) else None}")

        # South station namespace remains independent after the merge.
        _, gs7, _ = self.http("GET", self.south("/batches/7"))
        sb7 = gs7["batch"]
        north_marker = "北站移交批次7"
        scripted = self.example_content
        south_contents = [f["content"] for f in sb7.get("findings", [])]
        self.check("south-batch7-isolation-after-merge",
                   not any(north_marker in c or c == scripted for c in south_contents)
                   and any("南站同编号批次7" in c for c in south_contents),
                   f"south7 version={sb7.get('version')} contents={south_contents}")
        _, gs1, _ = self.http("GET", self.south("/batches/1"))
        sb1_contents = [f["content"] for f in gs1["batch"]["findings"]]
        self.check("south-batch1-isolation-after-merge",
                   any("南站批次1" in c for c in sb1_contents)
                   and not any("北站批次1" in c for c in sb1_contents),
                   f"count={len(sb1_contents)}")

        # North batch 1 also still readable with its own data via old address.
        _, gn1, _ = self.http("GET", self.north("/batches/1"))
        nb1_contents = [f["content"] for f in gn1["batch"]["findings"]]
        self.check("north-batch1-data-intact-after-cutover",
                   any("北站批次1" in c for c in nb1_contents)
                   and not any("南站批次1" in c for c in nb1_contents),
                   f"version={gn1['batch'].get('version')} count={len(nb1_contents)}")

    def _phase_client_reports(self):
        self.log("阶段6：核对两个持续写入客户端的报告")
        reports = {}
        deadline = time.monotonic() + (self.cfg.report_timeout if self.cfg.wait_for_final_reports else 2)
        for station in ("north", "south"):
            rep = None
            while time.monotonic() < deadline:
                rep = self.read_report(station)
                if rep and (rep.get("final") or not self.cfg.wait_for_final_reports):
                    break
                time.sleep(1.0)
            reports[station] = rep
            if not rep:
                self.check(f"client-report-{station}", False, "缺少客户端报告")
                continue
            c = rep.get("counters", {})
            self.evidence[f"client_{station}"] = c
            self.check(f"client-{station}-no-unexpected-failures",
                       c.get("unexpected_failures") == 0,
                       f"unexpected={c.get('unexpected_failures')} samples={rep.get('error_samples', [])[:3]}")
            self.check(f"client-{station}-readback-consistent",
                       c.get("readback_mismatch") == 0 and c.get("readback_ok", 0) > 0,
                       f"ok={c.get('readback_ok')} bad={c.get('readback_mismatch')}")
            self.check(f"client-{station}-idempotency-checks-pass",
                       c.get("resend_bad") == 0 and c.get("mismatch_bad") == 0
                       and c.get("resend_ok", 0) > 0 and c.get("mismatch_ok", 0) > 0,
                       f"resend={c.get('resend_ok')}/{c.get('resend_bad')} "
                       f"mismatch={c.get('mismatch_ok')}/{c.get('mismatch_bad')}")
            self.check(f"client-{station}-traffic-substantial",
                       c.get("requests_total", 0) >= 100,
                       f"requests={c.get('requests_total')} append_ok={c.get('append_ok')} "
                       f"conflicts={c.get('business_conflict')}")
            if rep.get("error_samples"):
                self.log(f"  {station} 错误样本: {json.dumps(rep['error_samples'][:3], ensure_ascii=False)[:600]}")


def run(cfg: AcceptanceConfig) -> dict:
    return AcceptanceRunner(cfg).run()


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Inspection online-merge acceptance driver")
    p.add_argument("--router-base", default=os.environ.get("ROUTER_BASE", "http://127.0.0.1:8100"))
    p.add_argument("--supervisor", default=os.environ.get("SUPERVISOR_BASE", "http://127.0.0.1:9090"))
    p.add_argument("--admin-token", default=os.environ.get("ADMIN_TOKEN", "inspection-admin-token"))
    p.add_argument("--north-report", default="reports/north-client.json")
    p.add_argument("--south-report", default="reports/south-client.json")
    p.add_argument("--shutdown-cmd", default=None,
                   help="Shell command that stops the North storage container/process after readiness")
    p.add_argument("--warmup-min-requests", type=int, default=20)
    p.add_argument("--phase-timeout", type=float, default=150)
    p.add_argument("--report-timeout", type=float, default=180)
    p.add_argument("--no-wait-final-reports", action="store_true")
    p.add_argument("--json-out", default=None)
    args = p.parse_args(argv)

    cfg = AcceptanceConfig(
        router_base=args.router_base,
        supervisor_base=args.supervisor,
        admin_token=args.admin_token,
        report_paths={"north": args.north_report, "south": args.south_report},
        shutdown_cmd=args.shutdown_cmd,
        warmup_min_requests=args.warmup_min_requests,
        phase_timeout=args.phase_timeout,
        report_timeout=args.report_timeout,
        wait_for_final_reports=not args.no_wait_final_reports,
    )
    summary = run(cfg)
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(summary, f, ensure_ascii=False, indent=2)
    print("\n===== ACCEPTANCE SUMMARY =====")
    for c in summary["checks"]:
        print(f"[{'PASS' if c['ok'] else 'FAIL'}] {c['name']} :: {c['detail'][:160]}")
    print(f"RESULT: {'PASS' if summary['ok'] else 'FAIL'} "
          f"({summary['checks_passed']}/{summary['checks_total']})")
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
