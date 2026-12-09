"""
In-process tests for the report-guard Datasette plugin.

Loads the plugin through the same ``--plugins-dir`` mechanism as the real
launcher (``Datasette(plugins_dir=...)``), seeds the same two-database
topology via tools/report_seed.py, and drives Datasette's ASGI test client
for both ordinary serving and the concurrent pause/cancel timing gates.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import pytest

from datasette.app import Datasette

ROOT = Path(__file__).resolve().parent.parent
PLUGIN_DIR = ROOT / "plugin"
TOOLS_DIR = ROOT / "tools"
sys.path.insert(0, str(TOOLS_DIR))

import report_seed as seed  # noqa: E402

TOKEN = "pytest-rg-token"
PREFIX = "/-/report-guard"
SLOW = ("ops", "slow_daily")
FAST = ("ops", "fast_summary")
CROSS = ("analytics", "slow_daily")


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------


@pytest.fixture
def guard_ds(tmp_path, monkeypatch):
    manifest = seed.seed_all(
        tmp_path / "data",
        slow_iterations=2_000_000,
        token=TOKEN,
        measure_full_burn=False,
    )
    cfg = json.loads(Path(manifest["config_path"]).read_text(encoding="utf-8"))
    monkeypatch.setenv("REPORT_GUARD_ADMIN_TOKEN", TOKEN)
    monkeypatch.setenv("REPORT_GUARD_ADMIN_ENABLED", "1")
    ops = manifest["ops_db"]["path"]
    analytics = manifest["analytics_db"]["path"]
    ds = Datasette(
        [ops, analytics],
        immutables=[ops, analytics],
        config=cfg,
        plugins_dir=str(PLUGIN_DIR),
    )
    yield ds
    try:
        ds.close()
    except Exception:  # noqa: BLE001
        pass


def auth_headers(token: str = TOKEN) -> dict[str, str]:
    return {"X-Admin-Token": token}


async def status_payload(ds: Datasette) -> dict:
    r = await ds.client.get(f"{PREFIX}/status.json", headers=auth_headers())
    assert r.status_code == 200, r.text
    return r.json()


def find_row(payload: dict, db: str, report: str) -> dict | None:
    for row in payload.get("reports") or []:
        if row.get("database") == db and row.get("report") == report:
            return row
    return None


async def wait_for_row(ds: Datasette, predicate, timeout: float = 20.0) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        payload = await status_payload(ds)
        row = find_row(payload, *SLOW)
        last = row or {}
        if predicate(last):
            return last
        await __import__("asyncio").sleep(0.05)
    raise AssertionError(f"status row never matched predicate; last={last}")


# ---------------------------------------------------------------------------
# Admin entry / auth / enumeration
# ---------------------------------------------------------------------------


async def test_health_open_and_status_requires_admin(guard_ds):
    r = await guard_ds.client.get(f"{PREFIX}/health")
    assert r.status_code == 200 and r.json()["ok"] is True

    r = await guard_ds.client.get(f"{PREFIX}/status.json")
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "admin_unauthorized"

    r = await guard_ds.client.get(f"{PREFIX}/status.json", headers=auth_headers("wrong"))
    assert r.status_code == 401

    payload = await status_payload(guard_ds)
    keys = {(r["database"], r["report"]) for r in payload["reports"]}
    assert {SLOW, FAST, CROSS, ("ops", "metric_breakdown"), ("analytics", "region_report")} <= keys
    slow = find_row(payload, *SLOW)
    assert {"queued", "executing", "longest_exec_seconds", "paused"} <= set(slow)
    assert slow["paused"] is False and slow["queued"] == 0 and slow["executing"] == 0


async def test_status_csv_and_console_page(guard_ds):
    r = await guard_ds.client.get(f"{PREFIX}/status.csv", headers=auth_headers())
    assert r.status_code == 200
    assert "text/csv" in r.headers["content-type"]
    lines = r.text.strip().splitlines()
    assert lines[0].startswith("database,report,read_only,paused,queued,executing,")
    assert any(line.startswith("ops,slow_daily,") for line in lines[1:])

    r = await guard_ds.client.get(f"{PREFIX}/")
    assert r.status_code == 401 and "管理员" in r.text

    r = await guard_ds.client.get(f"{PREFIX}/?token={TOKEN}")
    assert r.status_code == 200
    assert "报表运行管控台" in r.text and "status.json" in r.text
    assert "pause" in r.text and "resume" in r.text


async def test_admin_action_requires_token(guard_ds):
    r = await guard_ds.client.post(
        f"{PREFIX}/pause", json={"database": "ops", "report": "slow_daily"}
    )
    assert r.status_code == 401
    r = await guard_ds.client.post(
        f"{PREFIX}/resume", json={"database": "ops", "report": "slow_daily"},
        headers=auth_headers("nope"),
    )
    assert r.status_code == 401


# ---------------------------------------------------------------------------
# Existing report addresses keep serving HTML / JSON / CSV + isolation
# ---------------------------------------------------------------------------


async def test_named_reports_three_formats(guard_ds):
    r = await guard_ds.client.get(f"/{FAST[0]}/{FAST[1]}.json")
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is True and body["rows"]
    assert set(body["rows"][0].keys()) >= {"id", "metric", "value"}

    r = await guard_ds.client.get(f"/{FAST[0]}/{FAST[1]}")
    assert r.status_code == 200 and "fast_summary" in r.text

    r = await guard_ds.client.get(f"/{FAST[0]}/{FAST[1]}.csv")
    assert r.status_code == 200
    assert "id,metric,value,created_at" in r.text and "orders_total" in r.text

    # 另一库的同名报表返回自己的标记结果
    r = await guard_ds.client.get(f"/{CROSS[0]}/{CROSS[1]}.json")
    assert r.status_code == 200
    row = r.json()["rows"][0]
    assert row["database_name"] == "analytics" and row["marker"] == 20260101


async def test_isolation_other_db_same_name_and_same_db_other_report(guard_ds):
    r = await guard_ds.client.post(
        f"{PREFIX}/pause", json={"database": SLOW[0], "report": SLOW[1]}, headers=auth_headers()
    )
    assert r.status_code == 200 and r.json()["paused"] is True

    # 另一库同名报表照常服务
    r = await guard_ds.client.get(f"/{CROSS[0]}/{CROSS[1]}.json")
    assert r.status_code == 200 and r.json()["rows"][0]["database_name"] == "analytics"
    r = await guard_ds.client.get(f"/{CROSS[0]}/{CROSS[1]}")
    assert r.status_code == 200 and "analytics" in r.text

    # 同库其他报表照常服务
    r = await guard_ds.client.get(f"/{FAST[0]}/{FAST[1]}.json")
    assert r.status_code == 200 and r.json()["rows"]

    r = await guard_ds.client.post(
        f"{PREFIX}/resume", json={"database": SLOW[0], "report": SLOW[1]}, headers=auth_headers()
    )
    assert r.status_code == 200 and r.json()["paused"] is False


# ---------------------------------------------------------------------------
# Pause gate for new calls (all three formats)
# ---------------------------------------------------------------------------


async def test_paused_new_calls_are_explicit_and_format_aware(guard_ds):
    r = await guard_ds.client.post(
        f"{PREFIX}/pause", json={"database": SLOW[0], "report": SLOW[1]}, headers=auth_headers()
    )
    assert r.status_code == 200

    r = await guard_ds.client.get(f"/{SLOW[0]}/{SLOW[1]}.json")
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "report_paused" and err["database"] == "ops"
    assert err["distinguishable_from_timeout"] is True

    r = await guard_ds.client.get(f"/{SLOW[0]}/{SLOW[1]}")
    assert r.status_code == 409
    assert "report_paused" in r.text and "已被管理员暂停" in r.text
    assert r.headers["x-report-guard-code"] == "report_paused"

    r = await guard_ds.client.get(f"/{SLOW[0]}/{SLOW[1]}.csv")
    assert r.status_code == 409
    assert "text/csv" in r.headers["content-type"]
    assert "report_paused" in r.text and "error_code" in r.text

    payload = await status_payload(guard_ds)
    row = find_row(payload, *SLOW)
    assert row["paused_rejected"] >= 3


async def test_resume_restores_address_and_small_call_succeeds(guard_ds):
    await guard_ds.client.post(
        f"{PREFIX}/pause", json={"database": SLOW[0], "report": SLOW[1]}, headers=auth_headers()
    )
    r = await guard_ds.client.post(
        f"{PREFIX}/resume", json={"database": SLOW[0], "report": SLOW[1]}, headers=auth_headers()
    )
    assert r.status_code == 200 and r.json()["paused"] is False

    t0 = time.monotonic()
    r = await guard_ds.client.get(f"/{SLOW[0]}/{SLOW[1]}.json?iterations=200000")
    dt = time.monotonic() - t0
    assert r.status_code == 200, r.text
    row = r.json()["rows"][0]
    # 字符串查询参数经 CAST 绑定，结果行数精确等于迭代数
    assert row["iterations"] == 200000
    assert dt < 5.0


# ---------------------------------------------------------------------------
# Load: 2 executing + 1 queued; pause cancels all; fast report survives
# ---------------------------------------------------------------------------


async def test_load_pause_cancels_executing_and_queued_and_fast_survives(guard_ds):
    import asyncio

    # 8M 迭代（字符串参数经 CAST）：足够形成执行窗口，又不会在测试里久占线程。
    slow_url = f"/{SLOW[0]}/{SLOW[1]}.json?iterations=8000000"

    async def hit(label: str):
        r = await guard_ds.client.get(slow_url)
        try:
            body = r.json()
        except Exception:  # noqa: BLE001
            body = {"_raw": r.text}
        return label, r.status_code, body, time.monotonic()

    tasks = [asyncio.create_task(hit(f"slow-{i}")) for i in range(3)]

    # 至少两个慢调用已在 SQL 线程上执行（2 个线程名额被占满）。
    await wait_for_row(
        guard_ds,
        lambda r: r.get("executing", 0) >= 2,
        timeout=20,
    )
    # 给排队/晚到的调用一个进入管线的短窗口。
    await asyncio.sleep(0.3)

    # 暂停与快报表请求同时发出（计时从同一时刻开始）。
    t_pause = time.monotonic()
    fast_task = asyncio.create_task(guard_ds.client.get(f"/{FAST[0]}/{FAST[1]}.json"))
    pause_task = asyncio.create_task(
        guard_ds.client.post(
            f"{PREFIX}/pause",
            json={"database": SLOW[0], "report": SLOW[1]},
            headers=auth_headers(),
        )
    )
    pr = await pause_task
    pause_dt = time.monotonic() - t_pause
    assert pr.status_code == 200, pr.text
    pbody = pr.json()
    assert pbody["ok"] is True and pbody["paused"] is True
    assert pause_dt < 5.0
    assert pbody["cancel_targets"] >= 2
    assert pbody["settled"] is True

    fr = await fast_task
    fast_dt = time.monotonic() - t_pause
    assert fr.status_code == 200, fr.text
    assert fr.json()["rows"], fr.text
    assert fast_dt < 5.0

    results = await asyncio.gather(*tasks, return_exceptions=True)
    codes: list[str] = []
    for result in results:
        assert not isinstance(result, Exception), result
        label, code, body, ended = result
        # 所有在途/晚到调用都得到明确的 409 处置结果；已进入执行的至少两个
        # 必须是管理员取消（report_cancelled_by_admin），晚于暂停闸门的
        # 调用得到 report_paused——两者都是题面要求的明确结果。
        assert code == 409, f"{label} status={code} body={body}"
        code_name = body["error"]["code"] if isinstance(body, dict) and "error" in body else None
        codes.append(code_name)
        assert code_name in ("report_cancelled_by_admin", "report_paused"), body
        assert ended - t_pause < 5.0
    assert codes.count("report_cancelled_by_admin") >= 2, codes

    final = await wait_for_row(
        guard_ds,
        lambda r: r.get("paused") is True
        and r.get("executing") == 0
        and r.get("queued") == 0,
        timeout=10,
    )
    assert final["calls_cancelled"] >= 2

    # 恢复，保证夹具拆除时线程池无在途长查询。
    rr = await guard_ds.client.post(
        f"{PREFIX}/resume", json={"database": SLOW[0], "report": SLOW[1]}, headers=auth_headers()
    )
    assert rr.status_code == 200


async def test_cancel_html_and_csv_clients(guard_ds):
    import asyncio

    html_url = f"/{SLOW[0]}/{SLOW[1]}?iterations=12000000"
    csv_url = f"/{SLOW[0]}/{SLOW[1]}.csv?iterations=12000000"

    async def get(url):
        return await guard_ds.client.get(url)

    html_task = asyncio.create_task(get(html_url))
    csv_task = asyncio.create_task(get(csv_url))

    await wait_for_row(guard_ds, lambda r: r.get("executing", 0) >= 2, timeout=20)

    pr = await guard_ds.client.post(
        f"{PREFIX}/pause", json={"database": SLOW[0], "report": SLOW[1]}, headers=auth_headers()
    )
    assert pr.status_code == 200

    hr = await asyncio.wait_for(html_task, timeout=10)
    cr = await asyncio.wait_for(csv_task, timeout=10)
    assert hr.status_code == 409
    assert "report_cancelled_by_admin" in hr.text and "调用已被管理员取消" in hr.text
    assert cr.status_code == 409
    assert "text/csv" in cr.headers["content-type"]
    assert "report_cancelled_by_admin" in cr.text and "error_code" in cr.text

    await guard_ds.client.post(
        f"{PREFIX}/resume", json={"database": SLOW[0], "report": SLOW[1]}, headers=auth_headers()
    )


# ---------------------------------------------------------------------------
# Existing Datasette permission model is not bypassed
# ---------------------------------------------------------------------------


async def test_default_deny_still_forbids_anonymous_report(tmp_path, monkeypatch):
    manifest = seed.seed_all(
        tmp_path / "deny-data", slow_iterations=1_000_000, token=TOKEN, measure_full_burn=False
    )
    cfg = json.loads(Path(manifest["config_path"]).read_text(encoding="utf-8"))
    monkeypatch.setenv("REPORT_GUARD_ADMIN_TOKEN", TOKEN)
    ops = manifest["ops_db"]["path"]
    analytics = manifest["analytics_db"]["path"]
    ds = Datasette(
        [ops, analytics],
        immutables=[ops, analytics],
        config=cfg,
        plugins_dir=str(PLUGIN_DIR),
        default_deny=True,
    )
    try:
        await ds.client.get(f"{PREFIX}/health")  # trigger startup
        # 匿名访问具名报表被 Datasette 既有权限规则拒绝（403），插件不绕过
        r = await ds.client.get(f"/{FAST[0]}/{FAST[1]}.json")
        assert r.status_code in (401, 403), r.status_code
        # 管理员处置入口仍只认令牌且可用
        r = await ds.client.get(f"{PREFIX}/status.json", headers=auth_headers())
        assert r.status_code == 200
        r = await ds.client.post(
            f"{PREFIX}/pause", json={"database": SLOW[0], "report": SLOW[1]},
            headers=auth_headers(),
        )
        assert r.status_code == 200 and r.json()["ok"] is True
    finally:
        ds.close()


# ---------------------------------------------------------------------------
# Route validation
# ---------------------------------------------------------------------------


async def test_action_requires_database_and_report(guard_ds):
    r = await guard_ds.client.post(
        f"{PREFIX}/pause", json={"database": "ops"}, headers=auth_headers()
    )
    assert r.status_code == 400
    r = await guard_ds.client.post(
        f"{PREFIX}/resume", json={"report": "slow_daily"}, headers=auth_headers()
    )
    assert r.status_code == 400


async def test_path_style_action_routes(guard_ds):
    r = await guard_ds.client.post(
        f"{PREFIX}/reports/ops/slow_daily/pause", headers=auth_headers()
    )
    assert r.status_code == 200 and r.json()["paused"] is True
    r = await guard_ds.client.post(
        f"{PREFIX}/reports/ops/slow_daily/resume", headers=auth_headers()
    )
    assert r.status_code == 200 and r.json()["paused"] is False
