#!/usr/bin/env python3
"""
Black-box acceptance for the metering-release plugin.

Runs against a LIVE Datasette process (started by scenario_local.py or by
hand) and exercises every requirement in the task statement:

  * baseline report 8*2 = 16 with version header/body markers;
  * native Datasette table URLs and the --crossdb SQL entry keep working and
    carry the response release header;
  * failed publishes (missing file / missing table / missing column / not a
    SQLite file / duplicate version / bad token) return explicit errors and
    leave BOTH online databases on the previous release;
  * a corrected pair publishes atomically: 15*3 = 45, then 16*4 = 64;
  * a slow CSV export started on an old release keeps its exact full content
    (header + every row identical to that release's seed pair) even though
    one or two newer versions are published while it is still being read;
  * a second old export can be in flight when the next version is published;
  * release status reports reader counts / drainability; eviction is refused
    while readers remain; an unused intermediate version is released even
    while an even older export is still streaming; the last old version is
    released only after its export finishes; the current version can never
    be evicted.

Usage:
    python acceptance.py --base-url http://127.0.0.1:8123 \
        --token metering-admin-token \
        --manifest /tmp/.../seed-manifest.json \
        [--state-dir /tmp/.../state] [--report reports/acceptance.json]
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import io
import json
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
import metering_seed as seed  # noqa: E402

PREFIX = "/-/metering"


class Check:
    def __init__(self, name: str, ok: bool, detail: str = ""):
        self.name = name
        self.ok = bool(ok)
        self.detail = detail

    def as_dict(self) -> dict[str, Any]:
        return {"name": self.name, "ok": self.ok, "detail": self.detail[:2000]}


class Acceptance:
    def __init__(self, base_url: str, token: str, manifest: dict[str, Any], state_dir: str | None):
        self.base = base_url.rstrip("/")
        self.token = token
        self.manifest = manifest
        self.state_dir = Path(state_dir) if state_dir else None
        self.checks: list[Check] = []
        self.client = httpx.AsyncClient(base_url=self.base, timeout=httpx.Timeout(120.0))

    # -- helpers -----------------------------------------------------------

    def add(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append(Check(name, ok, detail))
        if not ok:
            print(f"  FAIL {name}: {detail}", file=sys.stderr)
        else:
            print(f"  ok   {name}")
        return ok

    def auth_headers(self) -> dict[str, str]:
        return {"X-Admin-Token": self.token}

    async def get_json(self, path: str, *, headers: dict[str, str] | None = None):
        r = await self.client.get(path, headers=headers)
        try:
            return r.status_code, r.json(), dict(r.headers)
        except json.JSONDecodeError:
            return r.status_code, {"_raw": r.text[:500]}, dict(r.headers)

    async def post_json(self, path: str, *, headers: dict[str, str] | None = None,
                        json_body: dict[str, Any] | None = None):
        r = await self.client.post(path, json=json_body or {}, headers=headers)
        try:
            return r.status_code, r.json(), dict(r.headers)
        except json.JSONDecodeError:
            return r.status_code, {"_raw": r.text[:1000]}, dict(r.headers)

    async def publish(self, version: str, readings: str, coefficients: str, *,
                      token: str | None = None, note: str = ""):
        headers = {"Content-Type": "application/json"}
        headers["X-Admin-Token"] = self.token if token is None else token
        payload = {"version": version, "readings_path": readings,
                   "coefficients_path": coefficients}
        if note:
            payload["note"] = note
        r = await self.client.post(f"{PREFIX}/releases", json=payload, headers=headers)
        try:
            body = r.json()
        except json.JSONDecodeError:
            body = {"_raw": r.text[:1000]}
        return r.status_code, body, dict(r.headers)

    async def status(self) -> dict[str, Any]:
        _, body, _ = await self.get_json(f"{PREFIX}/releases")
        return body

    def release_info(self, status_body: dict[str, Any], version: str) -> dict[str, Any] | None:
        return next((r for r in status_body.get("releases", []) if r["version"] == version), None)

    async def wait_release_drained(self, version: str, timeout: float = 10.0):
        """Poll status until the version has zero open leases.

        The status request's own middleware lease is pinned to the CURRENT
        release, so an old version's counter is never inflated by this poll.
        Returns (release_dict_or_None, drained_bool).
        """
        deadline = time.monotonic() + timeout
        rel = None
        while time.monotonic() < deadline:
            body = await self.status()
            rel = self.release_info(body, version)
            if rel is not None and rel["active_readers"] == 0:
                return rel, True
            await asyncio.sleep(0.25)
        return rel, False

    @staticmethod
    def parse_csv(text: str) -> tuple[list[str], list[tuple[str, ...]]]:
        reader = csv.reader(io.StringIO(text))
        rows = list(reader)
        if not rows:
            return [], []
        return rows[0], [tuple(row) for row in rows[1:]]

    def expected_csv_rows(self, version: str) -> tuple[list[str], list[tuple[str, ...]]]:
        info = self.manifest["versions"][version]
        pair_dir = info["dir"]
        expected = seed.expected_report_rows(pair_dir)
        header = ["point_id", "reading", "coefficient", "result"]
        rows = [(str(a), str(b), str(c), str(d)) for a, b, c, d in expected]
        return header, rows

    async def open_held_csv(self, url: str) -> "HeldCsvStream":
        """Open a CSV export and consume only its beginning, then hold it.

        The returned stream's background pump reads the first chunk (so the
        header/version headers are available) and then stops pulling from the
        socket.  For a large export this applies real backpressure, keeping
        the server-side pinned cursor and its leases alive until
        ``release_and_drain()`` is called -- exactly the "client got the start
        of a big CSV and is reading slowly" situation.
        """
        req = self.client.build_request("GET", url)
        resp = await self.client.send(req, stream=True)
        if resp.status_code != 200:
            body = await resp.aread()
            raise AssertionError(f"CSV stream {url} status={resp.status_code} body={body[:300]!r}")
        held = HeldCsvStream(resp)
        await held.start()
        return held

    async def wait_export_active(self, version: str, timeout: float = 8.0) -> dict[str, Any] | None:
        """Poll status until ``version`` reports at least one open CSV export."""
        deadline = time.monotonic() + timeout
        rel = None
        while time.monotonic() < deadline:
            body = await self.status()
            rel = self.release_info(body, version)
            if rel is not None and rel.get("active_csv_exports", 0) >= 1:
                return rel
            await asyncio.sleep(0.1)
        return rel

    # -- main scenario ------------------------------------------------------

    async def run(self) -> dict[str, Any]:
        try:
            await self._run()
        finally:
            await self.client.aclose()

        passed = sum(1 for c in self.checks if c.ok)
        summary = {
            "ok": passed == len(self.checks),
            "checks_total": len(self.checks),
            "checks_passed": passed,
            "failures": [c.as_dict() for c in self.checks if not c.ok],
            "checks": [c.as_dict() for c in self.checks],
            "elapsed_s": round(getattr(self, "_elapsed", 0.0), 2),
        }
        return summary

    async def _run(self) -> None:
        started = time.monotonic()
        v1 = self.manifest["versions"]["v1"]
        v2 = self.manifest["versions"]["v2"]
        v3 = self.manifest["versions"]["v3"]
        bad = self.manifest["bad"]
        report_url = f"{PREFIX}/report"

        # 0. Health / current ------------------------------------------------
        st, body, headers = await self.get_json(f"{PREFIX}/health")
        self.add("health-200", st == 200 and body.get("ok") is True, f"status={st} body={body}")
        self.add("health-current-v1", body.get("current_version") == "v1", f"current={body.get('current_version')}")

        st, body, headers = await self.get_json(f"{PREFIX}/current")
        self.add("current-endpoint-v1", st == 200 and body["release"]["version"] == "v1", f"status={st}")
        self.add("current-header-v1", headers.get("x-metering-release") == "v1", f"hdr={headers.get('x-metering-release')}")

        # 1. Baseline report JSON: 8*2 = 16 ---------------------------------
        st, body, headers = await self.get_json(f"{report_url}.json")
        self.add("v1-json-200", st == 200, f"status={st} body={body.get('message','')}")
        self.add("v1-json-header", headers.get("x-metering-release") == "v1", f"hdr={headers.get('x-metering-release')}")
        self.add("v1-json-body-version", body.get("release_version") == "v1" and body.get("release", {}).get("version") == "v1",
                 f"release_version={body.get('release_version')}")
        p1 = next((r for r in body.get("rows", []) if r["point_id"] == 1), None)
        self.add("v1-point1-16", p1 == {"point_id": 1, "reading": 8, "coefficient": 2, "result": 16},
                 f"point1={p1}")
        self.add("v1-row-count", body.get("row_count") == v1["n_points"], f"rows={body.get('row_count')}")
        mixed_ok = all(r["result"] == r["reading"] * r["coefficient"] for r in body.get("rows", []))
        self.add("v1-all-rows-formula", mixed_ok, "every result == reading*coefficient")

        # 2. Baseline CSV export matches the v1 seed pair exactly ------------
        r = await self.client.get(f"{report_url}.csv")
        self.add("v1-csv-200", r.status_code == 200, f"status={r.status_code}")
        self.add("v1-csv-header-version", r.headers.get("x-metering-release") == "v1",
                 f"hdr={r.headers.get('x-metering-release')}")
        csv_header, csv_rows = self.parse_csv(r.text)
        exp_header, exp_rows = self.expected_csv_rows("v1")
        self.add("v1-csv-header-row", csv_header == exp_header, f"header={csv_header}")
        self.add("v1-csv-full-content", csv_rows == exp_rows,
                 f"csv_rows={len(csv_rows)} expected={len(exp_rows)} first_mismatch="
                 f"{next(((a,b) for a,b in zip(csv_rows, exp_rows) if a != b), None)}")
        p1_csv = next(row for row in csv_rows if row[0] == "1")
        self.add("v1-csv-point1", p1_csv == ("1", "8", "2", "16"), f"point1={p1_csv}")

        # 3. Native Datasette entry points keep working + version headers ----
        r = await self.client.get("/readings/readings.json?_size=5")
        native_readings_ok = (
            r.status_code == 200
            and r.headers.get("x-metering-release") == "v1"
            and r.json()["rows"][0]["point_id"] == 1
            and r.json()["rows"][0]["reading"] == 8
        )
        self.add("native-readings-table-200", r.status_code == 200, f"status={r.status_code} text={r.text[:200]}")
        self.add("native-readings-version-header", r.headers.get("x-metering-release") == "v1",
                 f"hdr={r.headers.get('x-metering-release')}")
        self.add("native-readings-content-v1", native_readings_ok,
                 f"first={r.json().get('rows', [None])[0] if r.status_code == 200 else r.text[:200]}")
        r = await self.client.get("/coefficients/coefficients.json?_size=5")
        native_coeff_ok = (
            r.status_code == 200
            and r.headers.get("x-metering-release") == "v1"
            and r.json()["rows"][0]["point_id"] == 1
            and r.json()["rows"][0]["coefficient"] == 2
        )
        self.add("native-coefficients-table-200", r.status_code == 200, f"status={r.status_code}")
        self.add("native-coefficients-version-header", r.headers.get("x-metering-release") == "v1",
                 f"hdr={r.headers.get('x-metering-release')}")
        self.add("native-coefficients-content-v1", native_coeff_ok,
                 f"first={r.json().get('rows', [None])[0] if r.status_code == 200 else r.text[:200]}")

        cross_sql = (
            "SELECT r.point_id AS point_id, r.reading AS reading, "
            "c.coefficient AS coefficient, r.reading*c.coefficient AS result "
            "FROM readings.readings r JOIN coefficients.coefficients c ON c.point_id=r.point_id "
            "ORDER BY r.point_id LIMIT 5"
        )
        r = await self.client.get(
            f"/_memory/-/query.json?_shape=arrays&sql={urllib.parse.quote(cross_sql)}"
        )
        cross_ok = r.status_code == 200
        cross_p1 = None
        if cross_ok:
            try:
                data = r.json()
                cross_p1 = next((row for row in data.get("rows", []) if row[0] == 1), None)
            except Exception as exc:  # noqa: BLE001
                cross_ok = False
                cross_p1 = f"json-error {exc}"
        self.add("native-crossdb-query-200-and-v1", cross_ok and cross_p1 == [1, 8, 2, 16],
                 f"status={r.status_code} p1={cross_p1} body={r.text[:200]}")
        self.add("native-crossdb-version-header", r.headers.get("x-metering-release") == "v1",
                 f"hdr={r.headers.get('x-metering-release')}")

        # 4. Authentication --------------------------------------------------
        st, body, _ = await self.publish("v9-auth", v2["readings_path"], v2["coefficients_path"], token="wrong-token")
        self.add("publish-bad-token-401", st == 401 and body.get("error") == "unauthorized", f"status={st} body={body}")
        r = await self.client.post(
            f"{PREFIX}/releases",
            json={"version": "v9-auth", "readings_path": v2["readings_path"],
                  "coefficients_path": v2["coefficients_path"]},
        )
        self.add("publish-missing-token-401", r.status_code == 401, f"status={r.status_code}")

        # 5. Validation failures: all-or-nothing, current stays v1 ----------
        cases = [
            ("missing-file", "v9-missing", "/nonexistent/readings.db", v1["coefficients_path"], "file_not_found"),
            ("bad-table", "v9-bad-table", v1["readings_path"], bad["bad-table"]["coefficients"], "missing_table"),
            ("bad-column", "v9-bad-column", v1["readings_path"], bad["bad-column"]["coefficients"], "missing_column"),
            ("bad-not-sqlite", "v9-bad-notsqlite", v1["readings_path"], bad["bad-notsqlite"]["coefficients"], "file_unreadable"),
        ]
        for label, version, readings, coeffs, expected_code in cases:
            st, body, _ = await self.publish(version, readings, coeffs)
            codes = [e.get("code") for e in body.get("errors", [])]
            ok = st == 422 and body.get("ok") is False and expected_code in codes
            self.add(f"reject-{label}-422-{expected_code}", ok,
                     f"status={st} codes={codes} message={body.get('message','')[:200]}")
            self.add(f"reject-{label}-keeps-current-v1", body.get("details", {}).get("current_version") == "v1",
                     f"details={body.get('details')}")

        # Duplicate version (v1 already exists) -> 409.
        st, body, _ = await self.publish("v1", v2["readings_path"], v2["coefficients_path"])
        self.add("duplicate-version-409", st == 409 and body.get("error") == "version_exists", f"status={st} body={body}")

        # After all failures the live report is still the original 16.
        st, body, _ = await self.get_json(f"{report_url}.json?limit=1")
        p1 = next((r for r in body.get("rows", []) if r["point_id"] == 1), None)
        self.add("after-failures-still-v1-16", body.get("release_version") == "v1" and p1 == {"point_id": 1, "reading": 8, "coefficient": 2, "result": 16},
                 f"version={body.get('release_version')} p1={p1}")

        # 6. Start the FIRST slow export on v1 and HOLD it open --------------
        slow_a = await self.open_held_csv(f"{report_url}.csv")
        self.add("slow-a-header-v1", slow_a.response.headers.get("x-metering-release") == "v1",
                 f"hdr={slow_a.response.headers.get('x-metering-release')}")
        first_text = slow_a.first.decode("utf-8", "replace")
        self.add("slow-a-first-chunk-has-csv-header", "point_id,reading,coefficient,result" in first_text.replace("\r\n", "\n"),
                 f"first={first_text[:120]!r}")
        active_a = await self.wait_export_active("v1")
        self.add("slow-a-export-active-server-side",
                 active_a is not None and active_a.get("active_csv_exports", 0) >= 1,
                 f"v1={active_a and {k: active_a.get(k) for k in ('active_readers','active_csv_exports','active_lease_kinds')}}")
        status_body = await self.status()
        rel_a = self.release_info(status_body, "v1")
        self.add("status-v1-shows-reader", rel_a is not None and rel_a["active_readers"] >= 1,
                 f"v1 readers={rel_a and rel_a['active_readers']}")

        # 7. Publish v2 WHILE export A is still slowly reading ----------------
        st, body, headers = await self.publish("v2", v2["readings_path"], v2["coefficients_path"])
        self.add("publish-v2-201", st == 201 and body.get("published") is True, f"status={st} body={body.get('message','')}")
        self.add("publish-v2-header", headers.get("x-metering-release") == "v2", f"hdr={headers.get('x-metering-release')}")
        self.add("publish-v2-previous", body.get("previous_version") == "v1" and body.get("current_version") == "v2",
                 f"prev={body.get('previous_version')} current={body.get('current_version')}")

        # New requests after publish MUST use v2 (45, no mixing).
        st, body, headers = await self.get_json(f"{report_url}.json?limit=1")
        p1 = next((r for r in body.get("rows", []) if r["point_id"] == 1), None)
        self.add("post-publish-v2-point1-45", headers.get("x-metering-release") == "v2"
                 and body.get("release_version") == "v2"
                 and p1 == {"point_id": 1, "reading": 15, "coefficient": 3, "result": 45},
                 f"hdr={headers.get('x-metering-release')} p1={p1}")

        # 8. Start slow export B on v2, then publish v3 while B is held -------
        slow_b = await self.open_held_csv(f"{report_url}.csv")
        self.add("slow-b-header-v2", slow_b.response.headers.get("x-metering-release") == "v2",
                 f"hdr={slow_b.response.headers.get('x-metering-release')}")
        active_b = await self.wait_export_active("v2")
        self.add("slow-b-export-active-server-side",
                 active_b is not None and active_b.get("active_csv_exports", 0) >= 1,
                 f"v2={active_b and {k: active_b.get(k) for k in ('active_readers','active_csv_exports','active_lease_kinds')}}")

        st, body, _ = await self.publish("v3", v3["readings_path"], v3["coefficients_path"],
                                         note="third correction while v2 export in flight")
        self.add("publish-v3-201-while-b-open", st == 201 and body.get("current_version") == "v3",
                 f"status={st} body={body.get('message','')}")

        st, body, headers = await self.get_json(f"{report_url}.json?limit=1")
        p1 = next((r for r in body.get("rows", []) if r["point_id"] == 1), None)
        self.add("post-publish-v3-point1-64", headers.get("x-metering-release") == "v3"
                 and p1 == {"point_id": 1, "reading": 16, "coefficient": 4, "result": 64},
                 f"hdr={headers.get('x-metering-release')} p1={p1}")

        # Status while both old exports are open.
        status_body = await self.status()
        r_v1 = self.release_info(status_body, "v1")
        r_v2 = self.release_info(status_body, "v2")
        r_v3 = self.release_info(status_body, "v3")
        self.add("status-current-v3", status_body.get("current_version") == "v3" and r_v3 and r_v3["current"] is True,
                 f"current={status_body.get('current_version')}")
        self.add("status-v1-busy-with-export-a", r_v1 and r_v1["active_readers"] >= 1 and not r_v1["drainable"],
                 f"v1={r_v1 and {k: r_v1[k] for k in ('active_readers','active_csv_exports','drainable','state')}}")
        self.add("status-v2-busy-with-export-b", r_v2 and r_v2["active_readers"] >= 1 and not r_v2["drainable"],
                 f"v2={r_v2 and {k: r_v2[k] for k in ('active_readers','active_csv_exports','drainable','state')}}")

        # Eviction must be refused for busy versions and for the current one.
        st, body, _ = await self.post_json(f"{PREFIX}/releases/v2/release", headers=self.auth_headers())
        self.add("evict-busy-v2-409", st == 409 and body.get("error") == "release_busy", f"status={st} body={body.get('message','')[:200]}")
        st, body, _ = await self.post_json(f"{PREFIX}/releases/v1/release", headers=self.auth_headers())
        self.add("evict-busy-v1-409", st == 409 and body.get("error") == "release_busy", f"status={st}")
        st, body, _ = await self.post_json(f"{PREFIX}/releases/v3/release", headers=self.auth_headers())
        self.add("evict-current-v3-409", st == 409 and body.get("error") == "cannot_release_current", f"status={st}")

        # 9. Release export B (v2) and read it to the end -> full content
        #    must be exactly v2 ------------------------------------------------
        text_b = await slow_b.release_and_drain()
        hdr_b, rows_b = self.parse_csv(text_b)
        exp_h2, exp_r2 = self.expected_csv_rows("v2")
        p1_b = next((row for row in rows_b if row[0] == "1"), None)
        self.add("slow-b-full-content-v2", hdr_b == exp_h2 and rows_b == exp_r2 and p1_b == ("1", "15", "3", "45"),
                 f"rows={len(rows_b)}/{len(exp_r2)} p1={p1_b} mismatch={next(((a,b) for a,b in zip(rows_b,exp_r2) if a!=b),None)}")

        # Wait for B's server-side leases to drain (the client has read every
        # byte; give the ASGI stack a moment to unwind and release).
        r_v2, v2_drained = await self.wait_release_drained("v2")
        status_body = await self.status()
        r_v1 = self.release_info(status_body, "v1")
        self.add("status-v2-drainable-after-b",
                 v2_drained and r_v2 and r_v2["drainable"] is True,
                 f"v2={r_v2 and {k: r_v2.get(k) for k in ('active_readers','active_csv_exports','active_lease_kinds','drainable','state')}}")
        self.add("status-v1-still-busy-a", r_v1 and r_v1["active_readers"] >= 1,
                 f"v1 readers={r_v1 and r_v1['active_readers']} kinds={r_v1 and r_v1.get('active_lease_kinds')}")

        # 10. Release the UNUSED intermediate v2 while v1 export A is still
        #     being read (the exact drain requirement) ----------------------
        st, body, _ = await self.post_json(f"{PREFIX}/releases/v2/release", headers=self.auth_headers())
        self.add("evict-drained-v2-200", st == 200 and body.get("released") is True,
                 f"status={st} body={body.get('message','')} kinds={body.get('release',{}).get('active_lease_kinds')}")
        status_body = await self.status()
        r_v2 = self.release_info(status_body, "v2")
        self.add("status-v2-marked-released", r_v2 and r_v2["released"] is True and r_v2["state"] == "released",
                 f"v2={r_v2 and {k:r_v2.get(k) for k in ('state','released','released_at')}}")
        if self.state_dir is not None:
            v2_dir = self.state_dir / "releases" / "v2"
            self.add("v2-snapshot-dir-removed", not v2_dir.exists(), f"dir={v2_dir} exists={v2_dir.exists()}")

        # Service keeps serving v3 and old export A is unaffected.
        st, body, _ = await self.get_json(f"{report_url}.json?limit=1")
        p1 = next((r for r in body.get("rows", []) if r["point_id"] == 1), None)
        self.add("after-v2-evict-current-still-v3-64", body.get("release_version") == "v3" and p1 == {"point_id": 1, "reading": 16, "coefficient": 4, "result": 64},
                 f"version={body.get('release_version')} p1={p1}")
        # A's stream is still open and still claims v1.
        self.add("slow-a-still-open-v1-header", slow_a.response.headers.get("x-metering-release") == "v1",
                 f"hdr={slow_a.response.headers.get('x-metering-release')}")

        # 11. Release export A (v1) and read it to the end -> exact v1 -------
        text_a = await slow_a.release_and_drain()
        hdr_a, rows_a = self.parse_csv(text_a)
        exp_h1, exp_r1 = self.expected_csv_rows("v1")
        p1_a = next((row for row in rows_a if row[0] == "1"), None)
        self.add("slow-a-full-content-v1", hdr_a == exp_h1 and rows_a == exp_r1 and p1_a == ("1", "8", "2", "16"),
                 f"rows={len(rows_a)}/{len(exp_r1)} p1={p1_a} mismatch={next(((a,b) for a,b in zip(rows_a,exp_r1) if a!=b),None)}")

        r_v1, v1_drained = await self.wait_release_drained("v1")
        # Evict v1 now that its last export is done.
        st, body, _ = await self.post_json(f"{PREFIX}/releases/v1/release", headers=self.auth_headers())
        self.add("evict-drained-v1-200", st == 200 and body.get("released") is True,
                 f"status={st} body={body.get('message','')} drained={v1_drained} "
                 f"kinds={r_v1 and r_v1.get('active_lease_kinds')}")
        if self.state_dir is not None:
            v1_dir = self.state_dir / "releases" / "v1"
            self.add("v1-snapshot-dir-removed", not v1_dir.exists(), f"dir={v1_dir} exists={v1_dir.exists()}")

        # Idempotent re-evict.
        st, body, _ = await self.post_json(f"{PREFIX}/releases/v1/release", headers=self.auth_headers())
        self.add("evict-v1-idempotent", st == 200 and body.get("already_released") is True, f"status={st} body={body}")

        # Unknown version -> 404.
        st, body, _ = await self.post_json(f"{PREFIX}/releases/nope/release", headers=self.auth_headers())
        self.add("evict-unknown-404", st == 404 and body.get("error") == "release_not_found", f"status={st}")

        # 12. Final state: only v3 live; native URLs now carry v3 ------------
        status_body = await self.status()
        self.add("final-current-v3", status_body.get("current_version") == "v3", f"current={status_body.get('current_version')}")
        st, body, headers = await self.get_json(f"{report_url}.json?limit=1")
        self.add("final-report-v3-64", headers.get("x-metering-release") == "v3"
                 and body.get("release_version") == "v3"
                 and next(r for r in body["rows"] if r["point_id"] == 1)["result"] == 64,
                 f"hdr={headers.get('x-metering-release')}")
        r = await self.client.get("/readings/readings.json?_size=1")
        self.add("final-native-readings-header-v3", r.headers.get("x-metering-release") == "v3",
                 f"hdr={r.headers.get('x-metering-release')}")

        # 13. Concurrency smoke: many simultaneous bounded report queries, all
        #     v3 and internally consistent (no mixed pair under load). --------
        async def one_query(i: int):
            rr = await self.client.get(f"{report_url}.json?limit=50")
            bb = rr.json()
            rows = bb.get("rows", [])
            consistent = all(x["result"] == x["reading"] * x["coefficient"] for x in rows)
            bounded = bb.get("row_count", 0) <= 50
            return rr.headers.get("x-metering-release") == "v3" and consistent and bounded

        results = await asyncio.gather(*(one_query(i) for i in range(24)))
        self.add("concurrent-queries-all-v3-consistent", all(results) and len(results) == 24,
                 f"ok={sum(results)}/24")

        self._elapsed = time.monotonic() - started


class HeldCsvStream:
    """A CSV export held open by a slow reader that has consumed only a trickle.

    The background pump reads small chunks with a delay in "hold" mode, so the
    client drains the socket slowly and TCP/ASGI backpressure keeps the
    server-side pinned cursor and its leases alive for the whole overlap
    sequence -- this does not rely on the response being larger than the
    host's (multi-MB) loopback buffers.  ``release_and_drain()`` switches to
    full speed, reads the remainder, closes the response and returns the
    decoded full text.
    """

    def __init__(self, response: httpx.Response, chunk_size: int = 2048, tick: float = 0.02):
        self.response = response
        self._aiter = response.aiter_bytes(chunk_size)
        self._chunk_size = chunk_size
        self._tick = tick
        self._chunks: list[bytes] = []
        self._fast = asyncio.Event()
        self._first_ready = asyncio.Event()
        self._task: asyncio.Task | None = None
        self.error: Exception | None = None

    async def start(self) -> "HeldCsvStream":
        self._task = asyncio.create_task(self._pump())
        await self._first_ready.wait()
        return self

    @property
    def first(self) -> bytes:
        return self._chunks[0] if self._chunks else b""

    async def _pump(self) -> None:
        try:
            while True:
                chunk = await self._aiter.__anext__()
                self._chunks.append(chunk)
                self._first_ready.set()
                if not self._fast.is_set():
                    # Slow-reader pacing: keep draining at a trickle so the
                    # server export stays in flight under backpressure.
                    await asyncio.sleep(self._tick)
        except StopAsyncIteration:
            pass
        except Exception as exc:  # noqa: BLE001 - surfaced by drain
            self.error = exc

    async def release_and_drain(self) -> str:
        self._fast.set()
        if self._task is not None:
            await self._task
        await self.response.aclose()
        if self.error is not None:
            raise self.error
        return b"".join(self._chunks).decode("utf-8", "replace")


async def run_acceptance(base_url: str, token: str, manifest_path: str | Path, state_dir: str | None) -> dict[str, Any]:
    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    acc = Acceptance(base_url, token, manifest, state_dir)
    return await acc.run()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="metering-release black-box acceptance")
    parser.add_argument("--base-url", default="http://127.0.0.1:8123")
    parser.add_argument("--token", default="metering-admin-token")
    parser.add_argument("--manifest", required=True, help="seed manifest JSON from metering_seed --json")
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--report", default=None, help="write summary JSON here")
    args = parser.parse_args(argv)

    summary = asyncio.run(run_acceptance(args.base_url, args.token, args.manifest, args.state_dir))
    if args.report:
        report_path = Path(args.report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\nreport written: {report_path}")
    print(
        f"\nacceptance: {summary['checks_passed']}/{summary['checks_total']} passed "
        f"in {summary['elapsed_s']}s -> {'OK' if summary['ok'] else 'FAILED'}"
    )
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
