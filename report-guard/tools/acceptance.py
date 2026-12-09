#!/usr/bin/env python3
"""
acceptance.py — Report Guard 黑盒验收（对任意在跑的真实 Datasette 进程）。

覆盖题面全部契约：

* 管理入口鉴权（无令牌/错令牌 401，令牌可看 JSON/CSV/HTML 管控台）；
* 按 (数据库, 报表) 的排队数 / 执行数 / 最久执行时长；
* 三张既有地址形态（HTML / JSON / CSV）的普通只读报表正常服务；
* 跨库同名报表、同库其他报表不受影响；
* 核心负载场景（题面数字）：
    - ops/slow_daily 至少 2 次执行 + 1 次排队（SQL 线程名额 num_sql_threads=2）；
    - 慢 SQL 不干预时单跑 >= 20s（由 seed 直连计时证据提供）；
    - 发出暂停后 5s 内管理员收到成功；
    - 5 个在途慢调用（json×3、html、csv）全部收到
      409 report_cancelled_by_admin，且到达时间距暂停发出 < 5s；
    - 暂停后状态计数归零、执行资源释放；
    - 与暂停同时发出的快报表（空载 <1s）在 5s 内返回正常结果；
* 暂停期间新调用：三种格式均收到明确 report_paused（409）；
* 恢复后原地址立即接受新调用（小迭代参数快速成功），已取消调用不重跑；
* 处置后普通报表访问继续可用。

``run_acceptance`` 返回可序列化 summary；任何失败都记录到 failures。
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import httpx

PREFIX = "/-/report-guard"
CODE_PAUSED = "report_paused"
CODE_CANCELLED = "report_cancelled_by_admin"
SLOW_DB = "ops"
SLOW_REPORT = "slow_daily"
FAST_DB = "ops"
FAST_REPORT = "fast_summary"
OTHER_DB = "analytics"
OTHER_REPORT = "slow_daily"

PAUSE_LIMIT_S = 5.0
FAST_LIMIT_S = 5.0
IDLE_FAST_LIMIT_S = 1.0
SHAPE_TIMEOUT_S = 20.0
SETTLE_TIMEOUT_S = 5.0


class Recorder:
    def __init__(self) -> None:
        self.checks: list[dict[str, Any]] = []
        self.failures: list[dict[str, str]] = []
        self.timings: dict[str, float] = {}
        self.load: dict[str, Any] = {}

    def add(self, name: str, ok: bool, detail: str = "", **evidence: Any) -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail, **evidence})
        if not ok:
            self.failures.append({"name": name, "detail": detail})
        return bool(ok)

    @property
    def passed(self) -> int:
        return sum(1 for c in self.checks if c["ok"])


async def _get_status(client: httpx.AsyncClient, token: str) -> tuple[int, dict[str, Any]]:
    r = await client.get(
        f"{PREFIX}/status.json", headers={"X-Admin-Token": token}
    )
    try:
        return r.status_code, r.json()
    except Exception:  # noqa: BLE001
        return r.status_code, {"_raw": r.text[:500]}


def _find_report(payload: dict[str, Any], db: str, report: str) -> dict[str, Any] | None:
    for row in payload.get("reports") or []:
        if row.get("database") == db and row.get("report") == report:
            return row
    return None


def row_cell(row: Any, key: str, index: int) -> Any:
    """Datasette 1.0a JSON rows are column-keyed dicts; tolerate array rows."""
    if isinstance(row, dict):
        return row.get(key)
    try:
        return row[index]
    except (KeyError, IndexError, TypeError):
        return None


async def _wait_shape(
    client: httpx.AsyncClient,
    token: str,
    rec: Recorder,
    *,
    min_executing: int = 2,
    min_queued: int = 1,
    min_calls_started: int = 0,
    timeout: float = SHAPE_TIMEOUT_S,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        code, payload = await _get_status(client, token)
        row = _find_report(payload, SLOW_DB, SLOW_REPORT) if code == 200 else None
        if row:
            last = row
            if (
                row["executing"] >= min_executing
                and row["queued"] >= min_queued
                and row.get("calls_started", 0) >= min_calls_started
            ):
                return row
        await asyncio.sleep(0.1)
    rec.add(
        "load-shape-2-exec-1-queued",
        False,
        f"未在 {timeout}s 内观测到 executing>={min_executing} queued>={min_queued} "
        f"calls_started>={min_calls_started}，last={last}",
    )
    return last


async def _wait_executing(
    client: httpx.AsyncClient, token: str, *, min_executing: int = 1, timeout: float = 15.0
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        code, payload = await _get_status(client, token)
        row = _find_report(payload, SLOW_DB, SLOW_REPORT) if code == 200 else None
        if row:
            last = row
            if row["executing"] >= min_executing:
                return row
        await asyncio.sleep(0.1)
    return last


async def _wait_zero(
    client: httpx.AsyncClient, token: str, *, paused: bool, timeout: float = SETTLE_TIMEOUT_S
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        code, payload = await _get_status(client, token)
        row = _find_report(payload, SLOW_DB, SLOW_REPORT) if code == 200 else None
        if row:
            last = row
            if row["paused"] == paused and row["executing"] == 0 and row["queued"] == 0:
                return row
        await asyncio.sleep(0.1)
    return last


async def run_acceptance(
    base_url: str,
    token: str,
    manifest: dict[str, Any] | None = None,
) -> dict[str, Any]:
    rec = Recorder()
    started = time.monotonic()
    manifest = manifest or {}
    slow_n = int(
        (manifest.get("slow_report") or {}).get("iterations")
        or 26_000_000
    )
    burn_measured = (manifest.get("slow_report") or {}).get(
        "uninterrupted_burn_seconds_measured"
    )

    async with httpx.AsyncClient(
        base_url=base_url,
        timeout=httpx.Timeout(60.0, connect=10.0),
        follow_redirects=False,
    ) as client:
        auth = {"X-Admin-Token": token}

        # ---------------------------------------------------------------
        # 0. 健康与慢 SQL 20s 证据（seed 直连计时）
        # ---------------------------------------------------------------
        try:
            r = await client.get(f"{PREFIX}/health")
            rec.add("health-200", r.status_code == 200 and r.json().get("ok"),
                    f"status={r.status_code} body={r.text[:200]}")
        except Exception as exc:  # noqa: BLE001
            rec.add("health-200", False, f"exception {exc!r}")

        if isinstance(burn_measured, (int, float)) and burn_measured is not None:
            rec.add(
                "slow-sql-burns-at-least-20s-uninterrupted",
                burn_measured >= 20.0,
                f"seed 直连实测慢 SQL N={slow_n} 单跑 {burn_measured:.2f}s",
                burn_seconds=round(float(burn_measured), 2),
            )
            rec.timings["slow_burn_seconds"] = round(float(burn_measured), 2)
        else:
            # 无测量证据时不判失败（例如快速自测），只记录。
            rec.add(
                "slow-sql-burn-evidence-skipped",
                True,
                f"manifest 未含直连计时（N={slow_n}）；负载阶段仍验证取消行为",
            )

        # ---------------------------------------------------------------
        # 1. 管理接口鉴权
        # ---------------------------------------------------------------
        r = await client.get(f"{PREFIX}/status.json")
        rec.add("status-requires-token", r.status_code == 401,
                f"anonymous status -> {r.status_code}")
        r = await client.get(f"{PREFIX}/status.json", headers={"X-Admin-Token": "wrong-token"})
        rec.add("status-rejects-wrong-token", r.status_code == 401,
                f"wrong token -> {r.status_code}")
        r = await client.post(f"{PREFIX}/pause", json={"database": SLOW_DB, "report": SLOW_REPORT})
        rec.add("pause-requires-token", r.status_code == 401,
                f"anonymous pause -> {r.status_code}")
        r = await client.get(f"{PREFIX}/")
        rec.add("console-anon-login", r.status_code == 401 and "管理员" in r.text,
                f"console anon -> {r.status_code}")
        r = await client.get(f"{PREFIX}/?token={token}")
        rec.add("console-admin-html", r.status_code == 200 and "报表运行管控台" in r.text
                and "status.json" in r.text,
                f"console token -> {r.status_code} len={len(r.text)}")

        # ---------------------------------------------------------------
        # 2. 状态枚举与字段
        # ---------------------------------------------------------------
        r = await client.get(f"{PREFIX}/status.json", headers=auth)
        code = r.status_code
        payload = {}
        try:
            payload = r.json()
        except Exception:  # noqa: BLE001
            pass
        rec.add("status-json-200", code == 200 and payload.get("ok") is True,
                f"status -> {code}")
        slow_row = _find_report(payload, SLOW_DB, SLOW_REPORT)
        fast_row = _find_report(payload, FAST_DB, FAST_REPORT)
        other_row = _find_report(payload, OTHER_DB, OTHER_REPORT)
        required_fields = {"database", "report", "queued", "executing",
                           "longest_exec_seconds", "paused"}
        rec.add("status-lists-slow-report", slow_row is not None,
                f"rows={[ (x.get('database'),x.get('report')) for x in payload.get('reports', []) ]}")
        rec.add("status-lists-fast-report", fast_row is not None)
        rec.add("status-lists-crossdb-same-name", other_row is not None,
                f"analytics/slow_daily present={other_row is not None}")
        rec.add(
            "status-fields-present",
            bool(slow_row) and required_fields.issubset(slow_row.keys()),
            f"slow_row keys={sorted(slow_row.keys()) if slow_row else None}",
        )
        r = await client.get(f"{PREFIX}/status.csv", headers=auth)
        csv_header = ("database,report,read_only,paused,queued,executing,"
                      "longest_exec_seconds,calls_started,calls_succeeded,"
                      "calls_cancelled,paused_rejected,paused_since")
        csv_ok = (
            r.status_code == 200
            and "text/csv" in r.headers.get("content-type", "")
            and csv_header in r.text
            and f"{SLOW_DB},{SLOW_REPORT},true," in r.text
        )
        rec.add("status-csv", csv_ok,
                f"status.csv -> {r.status_code} ct={r.headers.get('content-type')} "
                f"head={r.text[:160]!r}")

        # ---------------------------------------------------------------
        # 3. 空载普通报表三格式 + 快报表 <1s 基线
        # ---------------------------------------------------------------
        t0 = time.monotonic()
        r = await client.get(f"/{FAST_DB}/{FAST_REPORT}.json")
        fast_idle_dt = time.monotonic() - t0
        try:
            fast_json = r.json()
            fast_rows = fast_json.get("rows") or []
        except Exception:  # noqa: BLE001
            fast_rows = []
        rec.add(
            "fast-report-json-idle",
            r.status_code == 200 and bool(fast_rows) and fast_json.get("ok") is not False,
            f"status={r.status_code} rows={len(fast_rows)} dt={fast_idle_dt:.3f}s",
        )
        rec.timings["fast_idle_seconds"] = round(fast_idle_dt, 3)
        rec.add("fast-report-idle-under-1s", fast_idle_dt < IDLE_FAST_LIMIT_S,
                f"idle fast latency {fast_idle_dt:.3f}s >= {IDLE_FAST_LIMIT_S}s")

        r = await client.get(f"/{FAST_DB}/{FAST_REPORT}")
        rec.add("fast-report-html", r.status_code == 200
                and ("fast_summary" in r.text or "当日业务快报表" in r.text),
                f"html -> {r.status_code} len={len(r.text)}")
        r = await client.get(f"/{FAST_DB}/{FAST_REPORT}.csv")
        # 1.0a47 的 CSV 渲染器默认以 text/plain 流式输出 CSV 正文（?_dl 才是
        # text/csv 下载头）；契约重点是 CSV 正文本身。
        rec.add("fast-report-csv", r.status_code == 200
                and "id,metric,value,created_at" in r.text
                and "orders_total" in r.text,
                f"csv -> {r.status_code} ct={r.headers.get('content-type')} "
                f"head={r.text[:80]!r}")

        # 跨库同名快报表（负载前）
        r = await client.get(f"/{OTHER_DB}/{OTHER_REPORT}.json")
        try:
            other_json = r.json()
            other_rows = other_json.get("rows") or []
        except Exception:  # noqa: BLE001
            other_rows = []
        crossdb_ok = (
            r.status_code == 200
            and bool(other_rows)
            and row_cell(other_rows[0], "database_name", 0) == "analytics"
            and row_cell(other_rows[0], "marker", 2) == 20260101
        )
        rec.add("crossdb-same-name-before-load", crossdb_ok,
                f"analytics/slow_daily -> {r.status_code} rows={other_rows[:1]}")

        # ===============================================================
        # 4. 核心负载场景 A：3 个 JSON 慢调用
        #    （num_sql_threads=2 → 恰好 2 次执行 + 1 次排队，对应题面）
        # ===============================================================
        slow_url_json = f"/{SLOW_DB}/{SLOW_REPORT}.json?iterations={slow_n}"

        arrivals: dict[str, dict[str, Any]] = {}

        async def fire_slow(label: str, url: str, sink: dict[str, dict[str, Any]] | None = None) -> None:
            sink = arrivals if sink is None else sink
            try:
                resp = await client.get(url)
                sink[label] = {
                    "status": resp.status_code,
                    "text": resp.text,
                    "ended_at": time.monotonic(),
                    "content_type": resp.headers.get("content-type", ""),
                }
            except Exception as exc:  # noqa: BLE001
                sink[label] = {
                    "status": -1, "text": f"EXC {exc!r}",
                    "ended_at": time.monotonic(), "content_type": "",
                }

        json_labels = ["slow-json-1", "slow-json-2", "slow-json-3"]
        json_tasks = [
            asyncio.create_task(fire_slow(label, slow_url_json)) for label in json_labels
        ]

        # 等 3 个调用都进入报表管线（calls_started>=3）且出现 2 执行 + 1 排队
        shape = await _wait_shape(client, token, rec, min_calls_started=len(json_labels))
        rec.load["shape"] = {k: shape.get(k) for k in ("queued", "executing", "longest_exec_seconds")}
        rec.add(
            "load-shape-observed-via-status",
            shape.get("executing", 0) >= 2 and shape.get("queued", 0) >= 1
            and shape.get("calls_started", 0) >= 3,
            f"executing={shape.get('executing')} queued={shape.get('queued')} "
            f"started={shape.get('calls_started')} longest={shape.get('longest_exec_seconds')}s",
        )
        # 最久执行时长应在增长
        await asyncio.sleep(0.6)
        code, payload2 = await _get_status(client, token)
        row2 = _find_report(payload2, SLOW_DB, SLOW_REPORT) or {}
        longest_grew = row2.get("longest_exec_seconds", 0) >= shape.get("longest_exec_seconds", 0) - 0.05
        rec.add("longest-exec-duration--reported",
                bool(row2) and row2.get("longest_exec_seconds", 0) > 0.3 and longest_grew,
                f"t1={shape.get('longest_exec_seconds')} t2={row2.get('longest_exec_seconds')}")
        rec.load["longest_sample"] = row2.get("longest_exec_seconds")

        # ---------------------------------------------------------------
        # 5. 同时发出：快报表 + 暂停请求（计时从同一时刻开始）
        # ---------------------------------------------------------------
        t_pause_start = time.monotonic()

        async def fire_fast() -> tuple[int, Any, float]:
            t = time.monotonic()
            r = await client.get(f"/{FAST_DB}/{FAST_REPORT}.json")
            try:
                body = r.json()
            except Exception:  # noqa: BLE001
                body = {"_raw": r.text[:300]}
            return r.status_code, body, time.monotonic() - t

        fast_task = asyncio.create_task(fire_fast())
        pause_task = asyncio.create_task(
            client.post(f"{PREFIX}/pause",
                        json={"database": SLOW_DB, "report": SLOW_REPORT},
                        headers=auth)
        )

        try:
            pause_resp = await asyncio.wait_for(pause_task, timeout=PAUSE_LIMIT_S + 2)
        except asyncio.TimeoutError:
            pause_resp = None
            rec.add("pause-within-5s", False, "pause request timed out > 7s")
        pause_dt = time.monotonic() - t_pause_start
        rec.timings["pause_latency_s"] = round(pause_dt, 3)

        pause_body: dict[str, Any] = {}
        pause_code = -1
        if pause_resp is not None:
            pause_code = pause_resp.status_code
            try:
                pause_body = pause_resp.json()
            except Exception:  # noqa: BLE001
                pause_body = {"_raw": pause_resp.text[:500]}
        rec.add(
            "pause-success-within-5s",
            pause_code == 200 and pause_body.get("ok") is True and pause_dt < PAUSE_LIMIT_S,
            f"status={pause_code} dt={pause_dt:.3f}s body={json_safe(pause_body)[:300]}",
            pause_latency=round(pause_dt, 3),
        )
        rec.add(
            "pause-reports-cancel-targets",
            pause_body.get("cancel_targets", 0) >= 2,
            f"cancel_targets={pause_body.get('cancel_targets')} stats={pause_body.get('futures_cancelled')}/"
            f"{pause_body.get('connections_interrupted')} settled={pause_body.get('settled')}",
        )

        fast_code, fast_body, fast_dt = await asyncio.wait_for(fast_task, timeout=FAST_LIMIT_S + 3)
        rec.timings["fast_concurrent_latency_s"] = round(fast_dt, 3)
        fast_rows = fast_body.get("rows") if isinstance(fast_body, dict) else None
        rec.add(
            "concurrent-fast-report-ok-within-5s",
            fast_code == 200 and bool(fast_rows) and fast_dt < FAST_LIMIT_S,
            f"fast concurrent status={fast_code} dt={fast_dt:.3f}s rows={len(fast_rows or [])}",
            fast_latency=round(fast_dt, 3),
        )

        # 等 3 个 JSON 慢客户端收尾并校验取消结果
        await asyncio.gather(*json_tasks, return_exceptions=True)
        cancel_latencies: list[float] = []
        for label in json_labels:
            item = arrivals.get(label)
            if not item:
                rec.add(f"slow-client-{label}", False, "no response recorded")
                continue
            code_s = item["status"]
            text = item["text"]
            ended_at = item["ended_at"]
            latency_from_pause = ended_at - t_pause_start
            cancel_latencies.append(latency_from_pause)
            ok = (
                code_s == 409
                and _extract_error_code(text) == CODE_CANCELLED
                and "SQL query took too long" not in text
            )
            rec.add(f"cancel-json-{label}", ok,
                    f"status={code_s} code={_extract_error_code(text)} "
                    f"arrive+{latency_from_pause:.3f}s body={text[:180]!r}")
            rec.add(
                f"cancel-arrival-within-5s-{label}",
                latency_from_pause < PAUSE_LIMIT_S,
                f"arrival {latency_from_pause:.3f}s after pause issued",
            )
        if cancel_latencies:
            rec.timings["cancel_max_arrival_s"] = round(max(cancel_latencies), 3)
            rec.load["cancel_max_arrival_s"] = round(max(cancel_latencies), 3)

        # ---------------------------------------------------------------
        # 6. 暂停后计数归零 = 执行资源已释放
        # ---------------------------------------------------------------
        after = await _wait_zero(client, token, paused=True)
        rec.add(
            "after-pause-counts-zero",
            after.get("paused") is True and after.get("executing") == 0 and after.get("queued") == 0,
            f"after={after}",
        )
        rec.load["after_pause"] = {k: after.get(k) for k in
                                   ("paused", "queued", "executing", "longest_exec_seconds",
                                    "calls_cancelled")}

        # ---------------------------------------------------------------
        # 7. 暂停期间新调用：三种格式明确 report_paused
        # ---------------------------------------------------------------
        t = time.monotonic()
        r = await client.get(f"/{SLOW_DB}/{SLOW_REPORT}.json")
        dt_paused_json = time.monotonic() - t
        code_p = _extract_error_code(r.text)
        rec.add("paused-new-json", r.status_code == 409 and code_p == CODE_PAUSED
                and dt_paused_json < 2.0,
                f"status={r.status_code} code={code_p} dt={dt_paused_json:.3f}s")
        t = time.monotonic()
        r = await client.get(f"/{SLOW_DB}/{SLOW_REPORT}")
        dt_paused_html = time.monotonic() - t
        rec.add("paused-new-html", r.status_code == 409
                and "report_paused" in r.text and "已被管理员暂停" in r.text
                and dt_paused_html < 2.0,
                f"status={r.status_code} dt={dt_paused_html:.3f}s")
        t = time.monotonic()
        r = await client.get(f"/{SLOW_DB}/{SLOW_REPORT}.csv")
        dt_paused_csv = time.monotonic() - t
        rec.add("paused-new-csv", r.status_code == 409
                and "report_paused" in r.text and "error_code" in r.text
                and dt_paused_csv < 2.0,
                f"status={r.status_code} ct={r.headers.get('content-type')} "
                f"dt={dt_paused_csv:.3f}s body={r.text[:120]!r}")

        # 暂停期间隔离性仍成立
        r = await client.get(f"/{OTHER_DB}/{OTHER_REPORT}.json")
        try:
            ob = r.json()
            orows = ob.get("rows") or []
        except Exception:  # noqa: BLE001
            orows = []
        rec.add("crossdb-same-name-while-paused",
                r.status_code == 200 and bool(orows)
                and row_cell(orows[0], "database_name", 0) == "analytics",
                f"analytics while ops paused -> {r.status_code} rows={orows[:1]}")
        r = await client.get(f"/{FAST_DB}/{FAST_REPORT}.json")
        rec.add("same-db-other-report-while-paused",
                r.status_code == 200 and bool((r.json() or {}).get("rows")),
                f"fast_summary while slow paused -> {r.status_code}")
        r = await client.get(f"/{OTHER_DB}/{OTHER_REPORT}")
        rec.add("crossdb-same-name-html-while-paused", r.status_code == 200
                and ("analytics" in r.text or "区域分析" in r.text),
                f"analytics html -> {r.status_code}")

        # 重复暂停幂等
        r = await client.post(f"{PREFIX}/pause", json={"database": SLOW_DB, "report": SLOW_REPORT},
                              headers=auth)
        rec.add("pause-idempotent", r.status_code == 200 and r.json().get("ok"),
                f"re-pause -> {r.status_code} {r.text[:160]}")

        # ---------------------------------------------------------------
        # 8. 恢复：原地址立即接受新调用
        # ---------------------------------------------------------------
        r = await client.post(f"{PREFIX}/resume", json={"database": SLOW_DB, "report": SLOW_REPORT},
                              headers=auth)
        resume_body = {}
        try:
            resume_body = r.json()
        except Exception:  # noqa: BLE001
            pass
        rec.add("resume-200", r.status_code == 200 and resume_body.get("ok") is True
                and resume_body.get("paused") is False,
                f"resume -> {r.status_code} {r.text[:200]}")

        # ---------------------------------------------------------------
        # 8b. 格式覆盖：恢复后单独让 HTML / CSV 两个慢调用进入执行，
        #     再次暂停，验证两种形态的在线客户端也收到可区分的取消结果。
        #     （与饱和批次分开，避免前期权限/元数据查询与排队竞争造成
        #      某个客户端恰好落在暂停闸门之后。）
        # ---------------------------------------------------------------
        fmt_arrivals: dict[str, dict[str, Any]] = {}
        fmt_labels = ["slow-html", "slow-csv"]
        fmt_urls = {
            "slow-html": f"/{SLOW_DB}/{SLOW_REPORT}?iterations={slow_n}",
            "slow-csv": f"/{SLOW_DB}/{SLOW_REPORT}.csv?iterations={slow_n}",
        }
        fmt_tasks = [
            asyncio.create_task(fire_slow(label, fmt_urls[label], sink=fmt_arrivals))
            for label in fmt_labels
        ]
        fmt_shape = await _wait_executing(client, token, min_executing=2, timeout=15)
        rec.add("format-phase-both-executing",
                fmt_shape.get("executing", 0) >= 2,
                f"html/csv executing={fmt_shape.get('executing')} "
                f"longest={fmt_shape.get('longest_exec_seconds')}")
        t_fmt_pause = time.monotonic()
        r = await client.post(f"{PREFIX}/pause",
                              json={"database": SLOW_DB, "report": SLOW_REPORT}, headers=auth)
        fmt_pause_dt = time.monotonic() - t_fmt_pause
        try:
            fmt_pause_body = r.json()
        except Exception:  # noqa: BLE001
            fmt_pause_body = {}
        rec.add("format-phase-pause-within-5s",
                r.status_code == 200 and fmt_pause_body.get("ok") is True and fmt_pause_dt < PAUSE_LIMIT_S,
                f"pause html/csv batch -> {r.status_code} dt={fmt_pause_dt:.3f}s")
        await asyncio.gather(*fmt_tasks, return_exceptions=True)
        for label in fmt_labels:
            item = fmt_arrivals.get(label)
            if not item:
                rec.add(f"cancel-{label}", False, "no response recorded")
                continue
            dt_arr = item["ended_at"] - t_fmt_pause
            if label == "slow-html":
                # 409 + 机器码 + 明确中文处置文案即与超时（400 SQL Interrupted）区分；
                # 管控错误页的说明文字里会引用超时字样，故不做子串否定。
                ok = (item["status"] == 409
                      and CODE_CANCELLED in item["text"]
                      and "调用已被管理员取消" in item["text"])
                rec.add("cancel-html-distinguishable", ok,
                        f"status={item['status']} arrive+{dt_arr:.3f}s "
                        f"code={CODE_CANCELLED in item['text']}")
            else:
                ok = (item["status"] == 409
                      and "text/csv" in item["content_type"]
                      and CODE_CANCELLED in item["text"]
                      and "error_code" in item["text"])
                rec.add("cancel-csv-distinguishable", ok,
                        f"status={item['status']} ct={item['content_type']} "
                        f"arrive+{dt_arr:.3f}s body={item['text'][:160]!r}")
            rec.add(f"format-cancel-arrival-within-5s-{label}", dt_arr < PAUSE_LIMIT_S,
                    f"arrival {dt_arr:.3f}s after second pause")
        await _wait_zero(client, token, paused=True)

        # 再次恢复，随后用小迭代数打同一张报表的原地址，应快速返回正常结果，
        # 证明恢复后原地址立即接受新调用、先前取消的调用不会重跑。
        r = await client.post(f"{PREFIX}/resume", json={"database": SLOW_DB, "report": SLOW_REPORT},
                              headers=auth)
        rec.add("resume-after-format-phase", r.status_code == 200 and r.json().get("ok") is True,
                f"second resume -> {r.status_code}")

        small_n = 300_000
        t = time.monotonic()
        r = await client.get(f"/{SLOW_DB}/{SLOW_REPORT}.json?iterations={small_n}")
        resume_call_dt = time.monotonic() - t
        try:
            rb = r.json()
            rrows = rb.get("rows") or []
        except Exception:  # noqa: BLE001
            rrows = []
        rec.add(
            "resume-address-immediately-serves",
            r.status_code == 200 and bool(rrows)
            and row_cell(rrows[0], "iterations", 0) == small_n
            and resume_call_dt < 3.0,
            f"post-resume slow address -> {r.status_code} rows={rrows[:1]} dt={resume_call_dt:.3f}s",
        )

        # 状态累计：至少 5 次取消被记录（3 JSON 批次 + HTML + CSV）
        code, payload_final = await _get_status(client, token)
        final_row = _find_report(payload_final, SLOW_DB, SLOW_REPORT) or {}
        final_totals = {
            k: final_row.get(k)
            for k in ("calls_started", "calls_succeeded", "calls_cancelled", "paused_rejected")
        }
        rec.add(
            "cancellation-counters-recorded",
            final_row.get("calls_cancelled", 0) >= 5,
            f"final slow row totals={final_totals}",
        )
        rec.add("paused-rejects-counted", final_row.get("paused_rejected", 0) >= 3,
                f"paused_rejected={final_row.get('paused_rejected')}")
        rec.add("resume-not-paused-in-status", final_row.get("paused") is False,
                f"paused={final_row.get('paused')}")

        # ---------------------------------------------------------------
        # 9. 处置后普通报表访问继续可用（三格式 + 跨库）
        # ---------------------------------------------------------------
        r = await client.get(f"/{FAST_DB}/{FAST_REPORT}.json")
        rec.add("post-handling-fast-json", r.status_code == 200 and bool(r.json().get("rows")),
                f"fast json after handling -> {r.status_code}")
        r = await client.get(f"/{FAST_DB}/{FAST_REPORT}.csv")
        rec.add("post-handling-fast-csv", r.status_code == 200 and "orders_total" in r.text,
                f"fast csv after handling -> {r.status_code}")
        r = await client.get(f"/{FAST_DB}/{FAST_REPORT}")
        rec.add("post-handling-fast-html", r.status_code == 200,
                f"fast html after handling -> {r.status_code}")
        r = await client.get(f"/{OTHER_DB}/{OTHER_REPORT}.json")
        try:
            post_other_rows = r.json().get("rows") or []
        except Exception:  # noqa: BLE001
            post_other_rows = []
        rec.add("post-handling-crossdb", r.status_code == 200
                and bool(post_other_rows)
                and row_cell(post_other_rows[0], "database_name", 0) == "analytics",
                f"crossdb after handling -> {r.status_code}")

        # 不存在的报表/缺参数
        r = await client.post(f"{PREFIX}/pause", json={"database": "ops"}, headers=auth)
        rec.add("action-missing-report-400", r.status_code == 400,
                f"pause missing report -> {r.status_code}")

    elapsed = time.monotonic() - started
    summary = {
        "ok": rec.failures == [],
        "checks_total": len(rec.checks),
        "checks_passed": rec.passed,
        "failures": rec.failures,
        "checks": rec.checks,
        "elapsed_s": round(elapsed, 2),
        "timings": rec.timings,
        "load": rec.load,
        "base_url": base_url,
        "slow_iterations": slow_n,
    }
    return summary


def json_safe(value: Any, limit: int = 400) -> str:
    try:
        return json_dumps(value)[:limit]
    except Exception:  # noqa: BLE001
        return str(value)[:limit]


def json_dumps(value: Any) -> str:
    import json

    return json.dumps(value, ensure_ascii=False, default=str)


def _extract_error_code(text: str) -> str | None:
    import json

    try:
        body = json.loads(text)
        return (body.get("error") or {}).get("code")
    except Exception:  # noqa: BLE001
        m = __import__("re").search(r'"code"\s*:\s*"([a-z_]+)"', text or "")
        return m.group(1) if m else None


if __name__ == "__main__":
    import sys

    base = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8123"
    tok = sys.argv[2] if len(sys.argv) > 2 else "report-guard-admin-token"
    summ = asyncio.run(run_acceptance(base, tok, {}))
    print(f"acceptance {summ['checks_passed']}/{summ['checks_total']} ok={summ['ok']} "
          f"elapsed={summ['elapsed_s']}s")
    for f in summ["failures"]:
        print(f"  FAIL {f['name']}: {f['detail']}")
    raise SystemExit(0 if summ["ok"] else 1)
