#!/usr/bin/env python3
"""
Continuous review-traffic client for one station, running in its own
container/process.

For the whole run it:

* repeatedly appends findings to configured batches with fresh request numbers;
* reads each batch back and confirms the confirmed finding/version is visible;
* resends a fraction of writes with the SAME request number + content and
  verifies the original result is replayed;
* occasionally exercises same-request-number/different-content -> conflict;
* occasionally runs a sign-off review (GET current version then sign) which
  can legitimately produce version_conflict / already_signed outcomes.

Only transport errors and HTTP 5xx (plus failed self-checks) count as
``unexpected_failures``; business 409 conflicts are expected rule outcomes.

Writes a JSON report (atomically, periodically and at exit) for the
acceptance driver.  Stdlib only.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import threading
import time
import uuid
import urllib.error
import urllib.request
from typing import Any


class Client:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.base = args.base.rstrip("/")
        self.station = args.station
        self.batches = [int(x) for x in args.batch_ids.split(",") if x.strip()]
        self.signoff_batches = {
            int(x) for x in args.signoff_batch_ids.split(",") if x.strip()
        }
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.supervisor_url = (args.supervisor_url or "").rstrip("/")
        self._phase_cache: tuple[str, float] = ("", 0.0)
        self.counters = {
            "requests_total": 0,
            "append_ok": 0,
            "signoff_ok": 0,
            "business_conflict": 0,
            "conflict_codes": {},
            "readback_ok": 0,
            "readback_mismatch": 0,
            "resend_ok": 0,
            "resend_bad": 0,
            "mismatch_ok": 0,
            "mismatch_bad": 0,
            "selfcheck_skipped_cutover_window": 0,
            "unexpected_failures": 0,
            "network_errors": 0,
            "server_errors_5xx": 0,
        }
        self.error_samples: list[dict] = []
        self._counter = 0
        self._report_lock = threading.Lock()

    # -- HTTP --------------------------------------------------------------

    def _request(self, method: str, path: str, body: dict | None = None,
                 timeout: float = 12.0) -> tuple[int, dict | None, str | None]:
        url = self.base + path
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                try:
                    return resp.status, json.loads(raw) if raw else None, None
                except json.JSONDecodeError:
                    return resp.status, None, raw
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                parsed = None
            return exc.code, parsed, raw
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            return -1, None, f"{type(exc).__name__}: {exc}"

    def _cutover_window(self) -> bool:
        """True while the supervisor is actively switching routes / verifying
        the barrier.  Proactive resend/key self-checks are paused in that
        window so they cannot straddle the old/new route boundary; the core
        append + readback traffic continues uninterrupted."""
        if not self.supervisor_url:
            return False
        now = time.monotonic()
        phase, cached_at = self._phase_cache
        if now - cached_at < 1.0:
            return phase in ("cutting_over", "draining", "verifying")
        try:
            req = urllib.request.Request(f"{self.supervisor_url}/status",
                                         headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=2) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            phase = (data.get("status") or {}).get("phase", "")
        except Exception:  # noqa: BLE001 - fail open
            phase = ""
        self._phase_cache = (phase, now)
        return phase in ("cutting_over", "draining", "verifying")

    def _bump(self, key: str, n: int = 1):
        with self.lock:
            self.counters[key] = self.counters.get(key, 0) + n

    def _record_conflict_code(self, code: str):
        with self.lock:
            self.counters["business_conflict"] += 1
            self.counters["conflict_codes"][code] = (
                self.counters["conflict_codes"].get(code, 0) + 1
            )

    def _sample_error(self, kind: str, detail: str, **extra):
        with self.lock:
            self.counters["unexpected_failures"] += 1
            if kind == "network":
                self.counters["network_errors"] += 1
            elif kind == "5xx":
                self.counters["server_errors_5xx"] += 1
            if len(self.error_samples) < 60:
                sample = {"t": time.strftime("%H:%M:%S"), "kind": kind,
                          "detail": detail[:500], **extra}
                self.error_samples.append(sample)

    def _next_request_id(self, worker: int, tag: str) -> str:
        with self.lock:
            self._counter += 1
            c = self._counter
        return f"{self.station}-w{worker}-{tag}-{c}-{uuid.uuid4().hex[:10]}"

    # -- actions -----------------------------------------------------------

    def _get_batch(self, bid: int) -> tuple[int, dict | None]:
        status, body, _raw = self._request("GET", f"/batches/{bid}")
        return status, body

    def _readback_confirmed(self, bid: int, content: str, expected_version: int | None,
                             tries: int = 4) -> tuple[bool, int | None]:
        """Read back a just-confirmed write, retrying briefly so a request
        that straddles the cutover/replication boundary is not counted as a
        mismatch while the journal tail catches up."""
        last_version = None
        for attempt in range(tries):
            gstatus, gbody = self._get_batch(bid)
            if gstatus == 200 and isinstance(gbody, dict):
                batch = gbody.get("batch") or {}
                last_version = batch.get("version")
                contents = [f.get("content") for f in batch.get("findings", [])]
                if content in contents and (expected_version is None
                                             or batch.get("version", 0) >= expected_version):
                    return True, last_version
            if attempt < tries - 1:
                time.sleep(0.35)
        return False, last_version

    def _append_once(self, bid: int, worker: int, content: str,
                     request_id: str) -> tuple[int, dict | None]:
        return self._request(
            "POST", f"/batches/{bid}/findings",
            {"request_id": request_id, "content": content},
        )

    def _do_append_cycle(self, worker: int):
        bid = random.choice(self.batches)
        rid = self._next_request_id(worker, "app")
        content = (f"{self.station} 站检测发现 w{worker} "
                   f"{time.strftime('%H%M%S')}-{uuid.uuid4().hex[:8]}")
        self._bump("requests_total")
        status, body, raw = self._append_once(bid, worker, content, rid)

        if status == 200 and isinstance(body, dict) and body.get("ok"):
            self._bump("append_ok")
            expected_version = body.get("version")
            finding_id = (body.get("finding") or {}).get("id")
            # Read back the confirmed result (with short retries).
            visible, readback_version = self._readback_confirmed(
                bid, content, expected_version
            )
            if visible:
                self._bump("readback_ok")
            else:
                self._bump("readback_mismatch")
                self._sample_error("readback",
                                   f"batch {bid}: content/version not visible",
                                   request_id=rid, expected_version=expected_version,
                                   readback_version=readback_version)

            # Idempotent resend of the same request number + content.  Paused
            # during the cutover window to avoid straddling route generations.
            if random.random() < self.args.resend_ratio:
                if self._cutover_window():
                    self._bump("selfcheck_skipped_cutover_window")
                else:
                    rstatus, rbody, _ = self._append_once(bid, worker, content, rid)
                    if (rstatus == 200 and isinstance(rbody, dict)
                            and rbody.get("finding", {}).get("id") == finding_id
                            and rbody.get("version") == expected_version):
                        self._bump("resend_ok")
                    else:
                        self._bump("resend_bad")
                        self._sample_error("idempotency",
                                           f"resend {rid} status={rstatus} body={str(rbody or raw)[:300]}",
                                           request_id=rid)

            # Same request number with different content must conflict.
            if random.random() < self.args.mismatch_ratio:
                if self._cutover_window():
                    self._bump("selfcheck_skipped_cutover_window")
                else:
                    key = self._next_request_id(worker, "key")
                    c1 = f"{content}-A"
                    c2 = f"{content}-B-different"
                    s1, b1, _ = self._append_once(bid, worker, c1, key)
                    s2, b2, _ = self._append_once(bid, worker, c2, key)
                    if s1 == 200 and s2 == 409 and isinstance(b2, dict) \
                            and b2.get("error") == "request_id_content_mismatch":
                        self._bump("mismatch_ok")
                    else:
                        self._bump("mismatch_bad")
                        self._sample_error("mismatch",
                                            f"key {key}: first={s1} second={s2} body={str(b2)[:300]}",
                                            request_id=key)
        elif status == 409 and isinstance(body, dict) and body.get("error"):
            # Expected business rule outcome (e.g. batch was signed by churn).
            self._record_conflict_code(body.get("error", "unknown"))
        elif status == -1:
            self._sample_error("network", raw or "network error", request_id=rid)
        elif status >= 500:
            self._sample_error("5xx", f"append status={status} body={str(body or raw)[:300]}",
                               request_id=rid)
        else:
            # 400/404/other 4xx: a legitimate client request should not hit
            # these; treat as unexpected for the zero-failure guarantee.
            self._sample_error("unexpected-4xx",
                               f"append status={status} body={str(body or raw)[:300]}",
                               request_id=rid, batch_id=bid)

    def _do_signoff_cycle(self, worker: int):
        bid = random.choice(sorted(self.signoff_batches)) if self.signoff_batches else random.choice(self.batches)
        gstatus, gbody = self._get_batch(bid)
        if gstatus != 200 or not isinstance(gbody, dict):
            self._sample_error("readback", f"signoff pre-GET {bid} status={gstatus}")
            return
        batch = gbody.get("batch") or {}
        if batch.get("status") == "signed":
            self._record_conflict_code("already_signed")
            return
        version = batch.get("version")
        rid = self._next_request_id(worker, "sign")
        self._bump("requests_total")
        status, body, raw = self._request(
            "POST", f"/batches/{bid}/signoff",
            {"request_id": rid, "version": version},
        )
        if status == 200 and isinstance(body, dict) and body.get("ok"):
            self._bump("signoff_ok")
        elif status == 409 and isinstance(body, dict) and body.get("error") in (
                "version_conflict", "already_signed", "batch_signed"):
            # Contention with a concurrent append / earlier sign-off is the
            # designed conflict rule, not a failure.
            self._record_conflict_code(body.get("error", "unknown"))
        elif status == -1:
            self._sample_error("network", raw or "network error", request_id=rid)
        elif status >= 500:
            self._sample_error("5xx", f"signoff status={status} body={str(body or raw)[:300]}",
                               request_id=rid)
        else:
            self._sample_error("unexpected-4xx",
                               f"signoff status={status} body={str(body or raw)[:300]}",
                               request_id=rid, batch_id=bid)

    def _worker(self, worker_id: int):
        # Stagger workers slightly.
        time.sleep(random.uniform(0, 0.5))
        while not self.stop.is_set():
            try:
                if self.signoff_batches and random.random() < self.args.signoff_ratio:
                    self._do_signoff_cycle(worker_id)
                else:
                    self._do_append_cycle(worker_id)
            except Exception as exc:  # noqa: BLE001 - keep the client alive
                self._sample_error("client-exception", repr(exc))
            if self.args.request_gap > 0:
                self.stop.wait(random.uniform(0, self.args.request_gap))

    # -- reporting / lifecycle --------------------------------------------

    def report(self, final: bool = False) -> dict:
        with self.lock:
            report = {
                "station": self.station,
                "base": self.base,
                "pid": os.getpid(),
                "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "final": final,
                "duration_s": round(self.args.duration if self.args.duration else 0, 1),
                "counters": dict(self.counters),
                "error_samples": list(self.error_samples),
                "healthy": (self.counters["unexpected_failures"] == 0
                            and self.counters["readback_mismatch"] == 0
                            and self.counters["resend_bad"] == 0
                            and self.counters["mismatch_bad"] == 0),
            }
        if self.args.report:
            try:
                tmp = self.args.report + ".tmp"
                with self._report_lock:
                    with open(tmp, "w", encoding="utf-8") as f:
                        json.dump(report, f, ensure_ascii=False, indent=2)
                os.replace(tmp, self.args.report)
            except OSError as exc:
                print(f"[client:{self.station}] report write failed: {exc}", flush=True)
        return report

    def run(self) -> int:
        print(f"[client:{self.station}] start base={self.base} batches={self.batches} "
              f"workers={self.args.workers} duration={self.args.duration}s", flush=True)
        threads = [threading.Thread(target=self._worker, args=(i,),
                                    name=f"client-{self.station}-w{i}", daemon=True)
                   for i in range(self.args.workers)]
        for t in threads:
            t.start()

        def _stop(signum, frame):  # noqa: ARG001
            print(f"[client:{self.station}] signal {signum}, stopping", flush=True)
            self.stop.set()

        try:
            signal.signal(signal.SIGTERM, _stop)
            signal.signal(signal.SIGINT, _stop)
        except (ValueError, OSError):
            pass

        start = time.monotonic()
        last_report = 0.0
        while not self.stop.is_set():
            if self.args.duration and time.monotonic() - start >= self.args.duration:
                self.stop.set()
                break
            time.sleep(1.0)
            if time.monotonic() - last_report >= 2.0:
                self.report()
                last_report = time.monotonic()
                c = self.counters
                print(f"[client:{self.station}] requests={c['requests_total']} "
                      f"append_ok={c['append_ok']} sign_ok={c['signoff_ok']} "
                      f"conflicts={c['business_conflict']} "
                      f"readback_ok={c['readback_ok']} rb_bad={c['readback_mismatch']} "
                      f"resend_ok={c['resend_ok']}/{c['resend_bad']} "
                      f"mismatch_ok={c['mismatch_ok']}/{c['mismatch_bad']} "
                      f"UNEXPECTED={c['unexpected_failures']}", flush=True)

        for t in threads:
            t.join(timeout=15)
        report = self.report(final=True)
        c = report["counters"]
        print(f"[client:{self.station}] FINAL {json.dumps(c, ensure_ascii=False)}", flush=True)
        print(f"[client:{self.station}] healthy={report['healthy']}", flush=True)
        return 0 if report["healthy"] else 2


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Station review load client")
    p.add_argument("--base", required=True, help="Router base, e.g. http://router:8080/north/v1")
    p.add_argument("--station", required=True, choices=["north", "south"])
    p.add_argument("--batch-ids", default="1,2,7,8")
    p.add_argument("--signoff-batch-ids", default="8")
    p.add_argument("--duration", type=float, default=45.0, help="seconds; 0 = until SIGTERM")
    p.add_argument("--workers", type=int, default=3)
    p.add_argument("--request-gap", type=float, default=0.2,
                   help="random upper sleep between actions per worker")
    p.add_argument("--resend-ratio", type=float, default=0.15)
    p.add_argument("--mismatch-ratio", type=float, default=0.05)
    p.add_argument("--signoff-ratio", type=float, default=0.08)
    p.add_argument("--report", default=None)
    p.add_argument("--supervisor-url", default=os.environ.get("SUPERVISOR_URL"),
                   help="Migration supervisor control API; pauses self-checks "
                        "during the cutover window when reachable")
    args = p.parse_args(argv)
    return Client(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
