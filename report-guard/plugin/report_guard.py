"""
report_guard.py — Datasette 报表运行管控插件（Report Guard）

为 Datasette 进程内的**具名只读查询报表**（已有地址：
``/<database>/<report>`` 的 HTML、``.json``、``.csv``）提供：

1. 按 ``(数据库名, 报表名)`` 的在线观测：排队数、执行数、当前最久一次
   执行已持续秒数（``GET /-/report-guard/status.json|.csv`` 与管控台
   ``GET /-/report-guard/``）；
2. 管理员暂停 / 恢复选定报表（``POST /-/report-guard/pause|resume``）；
3. 暂停时取消目标报表**所有已进入报表执行、但尚未完成数据库查询**的调用，
   包括仍在 SQL 线程池队列里的调用：
   - 正在执行的 SQLite 查询通过 ``sqlite3.Connection.interrupt()`` 中止；
   - 排队中的 ``concurrent.futures.Future`` 直接 ``cancel()``，并在工作线程
     真正开跑前用取消标志兜底；
   - 在线客户端收到 HTTP 409 + 明确错误码
     ``report_cancelled_by_admin``（HTML/JSON/CSV 三种形态），与 Datasette
     普通查询超时（HTTP 400 / ``SQL Interrupted``）严格区分；
   - 暂停期间的新调用收到 HTTP 409 + ``report_paused``；
   - 恢复后原地址立即接受新调用；已取消的调用不会重跑；
4. 隔离性：状态与处置键是 ``(database, report)``，另一库的同名报表、
   同库的其他报表完全不受影响；
5. 不替换任何既有报表路由、不绕过 Datasette 权限：非暂停请求原样进入
   Datasette 的 QueryView，``view-query`` 权限检查照常执行。

管理员认证（三选一或组合）：
- 请求头 ``X-Admin-Token: <token>``；
- ``Authorization: Bearer <token>``；
- 查询参数 ``?token=<token>`` 或 Cookie ``rg_admin_token``；
- Datasette 内置 root 演员（``--root`` 且 actor id 为 ``root``）。

令牌配置：插件配置 ``plugins.report_guard.admin_token``，或环境变量
``REPORT_GUARD_ADMIN_TOKEN``（默认 ``report-guard-admin-token``，仅适合
本机演练；生产请显式配置）。``REPORT_GUARD_ADMIN_ENABLED=0`` 可关闭令牌
校验（不推荐）。

本文件以标准 ``--plugins-dir`` 插件方式加载，不修改 Datasette 源码树。
"""

from __future__ import annotations

import asyncio
import contextvars
import csv
import hmac
import html as html_lib
import io
import json
import os
import re
import sys
import threading
import time
import types
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from datasette import hookimpl
from datasette.database import Database
from datasette.resources import QueryResource
from datasette.utils.asgi import Response
from datasette.views.database import QueryView

# Datasette's --plugins-dir loader (datasette.utils.module_from_path) execs
# plugin files in a fresh ModuleType that is NOT registered in sys.modules.
# With postponed annotations, dataclasses probe ``sys.modules[cls.__module__]``
# while processing every field; register a lightweight module object so that
# probe resolves instead of raising AttributeError. The registration is
# removed again at the bottom of this file: after class creation it is no
# longer needed, and Datasette's get_plugins() resource introspection probes
# plugin __name__ through importlib.resources and expects unregistered
# --plugins-dir modules to raise ModuleNotFoundError (which it catches).
_shim_module = None
if sys.modules.get(__name__) is None:
    _shim_module = types.ModuleType(__name__)
    _shim_module.__file__ = globals().get("__file__", __name__)
    sys.modules[__name__] = _shim_module

PLUGIN_NAME = "report_guard"
PREFIX = "/-/report-guard"
DEFAULT_ADMIN_TOKEN = "report-guard-admin-token"

CODE_PAUSED = "report_paused"
CODE_CANCELLED = "report_cancelled_by_admin"
CODE_UNAUTHORIZED = "admin_unauthorized"

#: 暂停后等待被取消调用在本进程内收尾的最长时间（秒）。
SETTLE_TIMEOUT_S = 3.0

_BEARER_RE = re.compile(r"^Bearer\s+(.+)$", re.IGNORECASE)


# ---------------------------------------------------------------------------
# 异常
# ---------------------------------------------------------------------------


class GuardAuthError(Exception):
    def __init__(self, message: str = "管理员接口需要有效令牌。", *, code: str = CODE_UNAUTHORIZED):
        super().__init__(message)
        self.message = message
        self.code = code


class GuardBadRequest(Exception):
    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


class GuardCancelled(Exception):
    """工作线程在真正执行报表 SQL 前发现本次调用已被管理员取消。"""

    def __init__(self, handle: "CallHandle"):
        super().__init__(f"report call {handle.call_id} cancelled by admin")
        self.handle = handle


# ---------------------------------------------------------------------------
# 运行状态数据结构
# ---------------------------------------------------------------------------


@dataclass
class Attempt:
    """一次底层 ``Database._execute_fn`` 调用（一张报表请求通常只有一次）。"""

    seq: int
    started_at: float | None = None
    ended_at: float | None = None
    conn: Any = None
    future: Any = None
    running: bool = False
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def mark_running(self, conn: Any) -> None:
        with self.lock:
            self.conn = conn
            self.started_at = time.monotonic()
            self.running = True

    def attach_future(self, future: Any) -> None:
        with self.lock:
            self.future = future

    def mark_ended(self) -> None:
        with self.lock:
            self.running = False
            if self.ended_at is None:
                self.ended_at = time.monotonic()

    def duration(self, now: float) -> float:
        with self.lock:
            if self.started_at is None:
                return 0.0
            end = self.ended_at if self.ended_at is not None else now
            return max(0.0, end - self.started_at)


@dataclass(eq=False)
class CallHandle:
    """一次进入报表执行管线的 HTTP 调用。

    ``eq=False`` 保留对象身份哈希——句柄要放进 ``ReportState.calls`` 集合。
    """

    database: str
    report: str
    fmt: str
    call_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    created_at: float = field(default_factory=time.monotonic)
    cancel_event: threading.Event = field(default_factory=threading.Event)
    guard_cancelled: bool = False
    wrapper_done: bool = False
    db_query_started: bool = False
    attempts: list[Attempt] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _attempt_seq: int = 0

    @property
    def key(self) -> tuple[str, str]:
        return (self.database, self.report)

    def begin_attempt(self) -> Attempt:
        with self.lock:
            self._attempt_seq += 1
            attempt = Attempt(seq=self._attempt_seq)
            self.attempts.append(attempt)
            return attempt

    def latest_attempt(self) -> Attempt | None:
        with self.lock:
            return self.attempts[-1] if self.attempts else None

    def note_query_started(self) -> None:
        self.db_query_started = True

    def active_attempt(self) -> Attempt | None:
        with self.lock:
            for attempt in self.attempts:
                if attempt.running:
                    return attempt
        return None

    def is_executing(self) -> bool:
        return self.active_attempt() is not None

    def request_cancel(self) -> dict[str, int]:
        """请求取消本次调用：置标志、取消排队 future、中断正在跑的连接。"""
        self.guard_cancelled = True
        self.cancel_event.set()
        futures_cancelled = 0
        connections_interrupted = 0
        with self.lock:
            attempts = list(self.attempts)
        for attempt in attempts:
            future = attempt.future
            if future is not None:
                try:
                    if future.cancel():
                        futures_cancelled += 1
                except Exception:  # noqa: BLE001 - 取消路径绝不能抛回处置接口
                    pass
            conn = attempt.conn
            if conn is not None and attempt.running:
                try:
                    conn.interrupt()
                    connections_interrupted += 1
                except Exception:  # noqa: BLE001
                    pass
        return {
            "futures_cancelled": futures_cancelled,
            "connections_interrupted": connections_interrupted,
        }


class ReportState:
    """单个 ``(database, report)`` 的状态与在途调用集合。"""

    def __init__(self, database: str, report: str):
        self.database = database
        self.report = report
        self.paused: bool = False
        self.paused_since: float | None = None
        self.calls: set[CallHandle] = set()
        self.lock = threading.Lock()
        self.totals = {
            "calls_started": 0,
            "calls_succeeded": 0,
            "calls_cancelled": 0,
            "paused_rejected": 0,
        }

    def add_call(self, handle: CallHandle) -> None:
        with self.lock:
            self.calls.add(handle)
            self.totals["calls_started"] += 1

    def remove_call(self, handle: CallHandle) -> None:
        with self.lock:
            self.calls.discard(handle)

    def record(self, key: str) -> None:
        with self.lock:
            self.totals[key] += 1

    def counts(self) -> tuple[int, int, float]:
        """返回 (排队数, 执行数, 最久执行秒数)。"""
        queued = 0
        executing = 0
        longest = 0.0
        now = time.monotonic()
        with self.lock:
            calls = list(self.calls)
        for handle in calls:
            active = handle.active_attempt()
            if active is not None:
                executing += 1
                longest = max(longest, active.duration(now))
            elif not handle.db_query_started:
                # 已进入报表管线但底层 SQL 尚未真正开跑（等线程名额 /
                # 等权限与参数准备）——计为排队。
                queued += 1
        return queued, executing, round(longest, 3)

    def snapshot(self) -> dict[str, Any]:
        queued, executing, longest = self.counts()
        with self.lock:
            totals = dict(self.totals)
        return {
            "database": self.database,
            "report": self.report,
            "key": f"{self.database}/{self.report}",
            "paused": self.paused,
            "paused_since": (
                datetime.fromtimestamp(self.paused_since, tz=timezone.utc).isoformat()
                if self.paused_since is not None
                else None
            ),
            "queued": queued,
            "executing": executing,
            "longest_exec_seconds": longest,
            **totals,
        }


class GuardCore:
    """进程内共享核心：持有 ContextVar 与每个 Datasette 实例的 Manager。

    插件文件可能被同一进程内多个 ``Datasette(plugins_dir=...)`` 重复
    exec（pytest 场景），类上挂载的本核心保证全局补丁与 ContextVar
    只有一份。
    """

    def __init__(self) -> None:
        self._current_handle: contextvars.ContextVar[CallHandle | None] = (
            contextvars.ContextVar("report_guard_current_handle", default=None)
        )
        self._managers: dict[int, GuardManager] = {}
        self._managers_lock = threading.Lock()

    def current_handle(self) -> CallHandle | None:
        return self._current_handle.get()

    def set_current(self, handle: CallHandle):
        return self._current_handle.set(handle)

    def reset_current(self, token) -> None:
        self._current_handle.reset(token)

    def manager_for(self, datasette: Any) -> "GuardManager":
        ds_id = id(datasette)
        with self._managers_lock:
            manager = self._managers.get(ds_id)
            if manager is None or getattr(datasette, "_report_guard_closed", False):
                manager = GuardManager(self, datasette)
                self._managers[ds_id] = manager
                try:
                    datasette._report_guard_manager = manager
                except Exception:  # noqa: BLE001
                    pass
            return manager


# ---------------------------------------------------------------------------
# 配置与管理员认证
# ---------------------------------------------------------------------------


def resolve_config(datasette: Any) -> dict[str, Any]:
    cfg: dict[str, Any] = {}
    try:
        plugin_cfg = datasette.plugin_config(PLUGIN_NAME)
        if isinstance(plugin_cfg, dict):
            cfg.update(plugin_cfg)
    except Exception:  # noqa: BLE001 - 配置读取失败不应影响报表服务
        pass
    env_token = os.environ.get("REPORT_GUARD_ADMIN_TOKEN")
    if env_token:
        cfg["admin_token"] = env_token
    env_enabled = os.environ.get("REPORT_GUARD_ADMIN_ENABLED")
    if env_enabled is not None and env_enabled != "":
        cfg["admin_enabled"] = env_enabled.strip().lower() in ("1", "true", "yes", "on")
    cfg.setdefault("admin_token", DEFAULT_ADMIN_TOKEN)
    cfg.setdefault("admin_enabled", True)
    return cfg


def presented_token(request: Any) -> str | None:
    headers = request.headers
    token = headers.get("x-admin-token")
    if token:
        return token.strip()
    auth = headers.get("authorization") or ""
    match = _BEARER_RE.match(auth.strip())
    if match:
        return match.group(1).strip()
    try:
        token = request.args.get("token")
    except Exception:  # noqa: BLE001
        token = None
    if token:
        return str(token).strip()
    try:
        cookie_token = request.cookies.get("rg_admin_token")
    except Exception:  # noqa: BLE001
        cookie_token = None
    return cookie_token or None


def is_admin(request: Any, manager: "GuardManager") -> bool:
    cfg = manager.cfg
    if not cfg.get("admin_enabled", True):
        return True
    actor = getattr(request, "actor", None) or {}
    if actor.get("id") == "root" and getattr(manager.datasette, "root_enabled", False):
        return True
    expected = str(cfg.get("admin_token") or "")
    presented = presented_token(request)
    if not expected or not presented:
        return False
    return hmac.compare_digest(expected, presented)


def require_admin(request: Any, manager: "GuardManager") -> None:
    if not is_admin(request, manager):
        raise GuardAuthError()


# ---------------------------------------------------------------------------
# Manager
# ---------------------------------------------------------------------------


class GuardManager:
    def __init__(self, core: GuardCore, datasette: Any):
        self.core = core
        self.datasette = datasette
        self.cfg = resolve_config(datasette)
        self.states: dict[tuple[str, str], ReportState] = {}
        self.states_lock = threading.Lock()
        self._executor_patched = False
        #: 启动时预热的内部 queries 表枚举；状态接口只读内存 + 同步配置。
        self.cached_keys: list[tuple[str, str, bool]] = []
        self.ensure_executor_patch()

    async def warm_known_keys(self) -> None:
        try:
            self.cached_keys = await collect_known_keys(self.datasette)
        except Exception:  # noqa: BLE001
            cfg_keys = config_known_keys(self.datasette)
            self.cached_keys = [(db, name, iw) for (db, name), iw in cfg_keys.items()]

    def current_known_keys(self) -> list[tuple[str, str, bool]]:
        keys = config_known_keys(self.datasette)
        for database, report, is_write in self.cached_keys:
            keys[(database, report)] = is_write
        return [(db, name, is_write) for (db, name), is_write in keys.items()]

    def ensure_executor_patch(self) -> None:
        """在 Datasette 的共享 SQL 线程池 submit 上挂一个只读的 future 登记。

        登记仅用于让暂停能够 ``future.cancel()`` 仍在队列里的调用；
        即使该补丁缺失，CallHandle 的取消标志 + 工作线程开跑前检查也能
        保证排队调用不执行 SQL。
        """
        if self._executor_patched:
            return
        executor = getattr(self.datasette, "executor", None)
        if executor is None:
            # num_sql_threads=0 的内联模式：没有线程池，查询在事件循环里
            # 同步执行；本机处置拓扑使用默认/线程模式。
            self._executor_patched = True
            return
        if getattr(executor, "_rg_submit_patched", False):
            self._executor_patched = True
            return
        original_submit = executor.submit
        core = self.core

        def submit_wrapper(fn, *args, **kwargs):
            future = original_submit(fn, *args, **kwargs)
            handle = core.current_handle()
            if handle is not None:
                attempt = handle.latest_attempt()
                if attempt is not None:
                    attempt.attach_future(future)
            return future

        try:
            executor.submit = submit_wrapper  # type: ignore[method-assign]
            executor._rg_submit_patched = True  # type: ignore[attr-defined]
            self._executor_patched = True
        except Exception:  # noqa: BLE001
            # 某些执行器实现不允许实例属性遮蔽；取消标志路径仍然有效。
            self._executor_patched = True

    def state(self, database: str, report: str) -> ReportState:
        key = (database, report)
        with self.states_lock:
            state = self.states.get(key)
            if state is None:
                state = ReportState(database, report)
                self.states[key] = state
            return state

    def get_state(self, database: str, report: str) -> ReportState | None:
        with self.states_lock:
            return self.states.get((database, report))

    async def pause(self, database: str, report: str) -> dict[str, Any]:
        state = self.state(database, report)
        with state.lock:
            already_paused = state.paused
            state.paused = True
            state.paused_since = time.time()
            handles = list(state.calls)
        cancel_stats = {"futures_cancelled": 0, "connections_interrupted": 0}
        for handle in handles:
            stats = handle.request_cancel()
            cancel_stats["futures_cancelled"] += stats["futures_cancelled"]
            cancel_stats["connections_interrupted"] += stats["connections_interrupted"]

        # 等待被取消调用的请求包装层收尾（客户端响应即将/已经发出）。
        deadline = time.monotonic() + SETTLE_TIMEOUT_S
        while time.monotonic() < deadline:
            if all(handle.wrapper_done for handle in handles):
                break
            await asyncio.sleep(0.02)

        queued, executing, longest = state.counts()
        return {
            "database": database,
            "report": report,
            "paused": True,
            "already_paused": already_paused,
            "cancel_targets": len(handles),
            "futures_cancelled": cancel_stats["futures_cancelled"],
            "connections_interrupted": cancel_stats["connections_interrupted"],
            "settled": all(handle.wrapper_done for handle in handles),
            "queued": queued,
            "executing": executing,
            "longest_exec_seconds": longest,
        }

    async def resume(self, database: str, report: str) -> dict[str, Any]:
        state = self.state(database, report)
        with state.lock:
            was_paused = state.paused
            state.paused = False
            state.paused_since = None
        queued, executing, longest = state.counts()
        return {
            "database": database,
            "report": report,
            "paused": False,
            "was_paused": was_paused,
            "queued": queued,
            "executing": executing,
            "longest_exec_seconds": longest,
        }

    def status_payload(self, known_keys: list[tuple[str, str, bool]]) -> dict[str, Any]:
        reports: list[dict[str, Any]] = []
        total_queued = 0
        total_executing = 0
        seen: set[tuple[str, str]] = set()
        for database, report, is_write in known_keys:
            seen.add((database, report))
            state = self.get_state(database, report)
            if state is None:
                reports.append(
                    {
                        "database": database,
                        "report": report,
                        "key": f"{database}/{report}",
                        "read_only": not is_write,
                        "paused": False,
                        "paused_since": None,
                        "queued": 0,
                        "executing": 0,
                        "longest_exec_seconds": 0.0,
                        "calls_started": 0,
                        "calls_succeeded": 0,
                        "calls_cancelled": 0,
                        "paused_rejected": 0,
                    }
                )
                continue
            snap = state.snapshot()
            snap["read_only"] = not is_write
            reports.append(snap)
            total_queued += snap["queued"]
            total_executing += snap["executing"]
        # 动态出现、但尚未进入定义枚举的键（例如通过 QueryStore 新建）。
        with self.states_lock:
            extra_keys = [k for k in self.states.keys() if k not in seen]
        for database, report in sorted(extra_keys):
            snap = self.states[(database, report)].snapshot()
            snap["read_only"] = True
            reports.append(snap)
            total_queued += snap["queued"]
            total_executing += snap["executing"]
        reports.sort(key=lambda r: (r["database"], r["report"]))
        return {
            "ok": True,
            "service": PLUGIN_NAME,
            "time": datetime.now(timezone.utc).isoformat(),
            "prefix": PREFIX,
            "totals": {"queued": total_queued, "executing": total_executing},
            "reports": reports,
        }


# ---------------------------------------------------------------------------
# 响应构造（取消 / 暂停的三种格式 + 管控台页面）
# ---------------------------------------------------------------------------


def _message(kind: str, database: str, report: str) -> str:
    if kind == CODE_PAUSED:
        return (
            f"报表 {database}/{report} 已被管理员暂停：本次请求未进入数据库执行。"
            "恢复后该地址会立即重新接受调用。"
        )
    return (
        f"报表 {database}/{report} 的本次调用已被管理员暂停处置取消，"
        "已在执行/排队的数据库查询均被中止或移除。"
        "这是管理员主动取消，不是普通 SQL 查询超时。"
    )


def guard_error_response(
    request: Any,
    kind: str,
    database: str,
    report: str,
    fmt: str,
    *,
    extra: dict[str, Any] | None = None,
) -> Response:
    message = _message(kind, database, report)
    headers = {
        "X-Report-Guard-Code": kind,
        "Cache-Control": "no-store",
        "Pragma": "no-cache",
    }
    payload_extra = extra or {}
    if fmt == "csv":
        buffer = io.StringIO()
        writer = csv.writer(buffer, lineterminator="\n")
        writer.writerow(["error_code", "message", "database", "report"])
        writer.writerow([kind, message, database, report])
        return Response(
            buffer.getvalue(),
            status=409,
            headers=headers,
            content_type="text/csv; charset=utf-8",
        )
    wants_json = fmt == "json" or _request_wants_json(request)
    if wants_json:
        body = {
            "ok": False,
            "error": {
                "code": kind,
                "message": message,
                "database": database,
                "report": report,
                "http_status": 409,
                "distinguishable_from_timeout": True,
                **payload_extra,
            },
        }
        return Response.json(body, status=409, headers=headers)
    return Response.html(
        render_guard_error_html(kind, database, report, message),
        status=409,
        headers=headers,
    )


def _request_wants_json(request: Any) -> bool:
    try:
        if request.args.get("_json"):
            return True
        accept = request.headers.get("accept", "") or ""
        return "application/json" in accept and "text/html" not in accept
    except Exception:  # noqa: BLE001
        return False


def render_guard_error_html(kind: str, database: str, report: str, message: str) -> str:
    is_paused = kind == CODE_PAUSED
    badge = "报表已暂停" if is_paused else "调用已被管理员取消"
    color = "#8a6d00" if is_paused else "#9b1c1c"
    bg = "#fff7e0" if is_paused else "#fdecec"
    border = "#e0b84c" if is_paused else "#e08a8a"
    safe_db = html_lib.escape(database)
    safe_report = html_lib.escape(report)
    safe_msg = html_lib.escape(message)
    code = html_lib.escape(kind)
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{badge} · {safe_db}/{safe_report}</title>
<style>
  body {{ font-family: -apple-system, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
         margin: 0; background: #f4f5f7; color: #1f2933; }}
  .wrap {{ max-width: 760px; margin: 64px auto; padding: 0 20px; }}
  .card {{ background: #fff; border: 1px solid #e4e7eb; border-radius: 12px;
           padding: 32px 36px; box-shadow: 0 6px 24px rgba(0,0,0,.06); }}
  .badge {{ display: inline-block; padding: 6px 14px; border-radius: 999px;
            font-weight: 700; font-size: 14px; color: {color};
            background: {bg}; border: 1px solid {border}; }}
  h1 {{ font-size: 22px; margin: 18px 0 8px; }}
  .target {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
             background: #f0f2f5; padding: 2px 8px; border-radius: 6px; font-size: 14px; }}
  p.msg {{ line-height: 1.7; font-size: 15px; }}
  .code {{ display: inline-block; font-family: ui-monospace, Menlo, Consolas, monospace;
           background: #102a43; color: #7fe3c0; padding: 3px 10px; border-radius: 6px;
           font-size: 13px; }}
  .hint {{ margin-top: 18px; padding: 12px 16px; border-left: 4px solid {border};
           background: {bg}; border-radius: 0 8px 8px 0; font-size: 13.5px; line-height: 1.7; }}
  .links {{ margin-top: 24px; display: flex; gap: 12px; flex-wrap: wrap; }}
  a.btn {{ display: inline-block; padding: 10px 18px; border-radius: 8px; text-decoration: none;
           font-size: 14px; font-weight: 600; }}
  a.primary {{ background: #2b6cb0; color: #fff; }}
  a.secondary {{ background: #e4e7eb; color: #1f2933; }}
  .foot {{ margin-top: 28px; color: #7b8794; font-size: 12.5px; }}
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <span class="badge">{badge}</span>
    <h1>报表 <span class="target">{safe_db}/{safe_report}</span></h1>
    <p class="msg">{safe_msg}</p>
    <p>错误码：<span class="code">{code}</span>（HTTP 409 Conflict）</p>
    <div class="hint">
      本结果由 Datasette Report Guard 管控插件产生，<strong>可与普通查询超时区分</strong>：
      普通超时通常返回 HTTP 400 与 “SQL Interrupted / SQL query took too long”；
      本页面是管理员在线处置（暂停）的明确结果。{'暂停期间该报表的新调用都会收到本提示；管理员恢复后原地址立即恢复服务，此前被取消的调用不会重新执行。' if is_paused else '被取消的查询已释放 SQL 执行名额，不会在后台继续运行，也不会自动重试。'}
    </div>
    <div class="links">
      <a class="btn primary" href="/{safe_db}/{safe_report}">重新访问报表地址（恢复后）</a>
      <a class="btn secondary" href="{PREFIX}/">打开管理员管控台</a>
      <a class="btn secondary" href="/{safe_db}/{safe_report}.json">JSON 地址</a>
      <a class="btn secondary" href="/{safe_db}/{safe_report}.csv">CSV 地址</a>
    </div>
    <div class="foot">Report Guard · 进程内报表排队/执行观测与暂停处置</div>
  </div>
</div>
</body>
</html>
"""


LOGIN_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Report Guard 管理员登录</title>
<style>
  body { font-family: -apple-system, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
         background: #f4f5f7; margin: 0; }
  .box { max-width: 420px; margin: 120px auto; background: #fff; border: 1px solid #e4e7eb;
         border-radius: 12px; padding: 32px; box-shadow: 0 6px 24px rgba(0,0,0,.06); }
  h1 { font-size: 20px; margin: 0 0 6px; }
  p { color: #52606d; font-size: 14px; line-height: 1.6; }
  input[type=password], input[type=text] { width: 100%; box-sizing: border-box; padding: 10px 12px;
         border: 1px solid #cbd2d9; border-radius: 8px; font-size: 14px; margin: 8px 0 16px; }
  button { width: 100%; padding: 11px; border: 0; border-radius: 8px; background: #2b6cb0;
           color: #fff; font-size: 15px; font-weight: 700; cursor: pointer; }
  code { background: #f0f2f5; padding: 1px 6px; border-radius: 4px; }
</style>
</head>
<body>
<div class="box">
  <h1>报表运行管控台</h1>
  <p>排队数、执行数、最久执行时长与暂停/恢复操作仅向管理员开放。请输入管理员令牌
     （<code>X-Admin-Token</code> / <code>REPORT_GUARD_ADMIN_TOKEN</code>）。</p>
  <form onsubmit="go(); return false;">
    <input type="password" id="tok" placeholder="管理员令牌" autocomplete="current-password" autofocus>
    <button type="submit">进入管控台</button>
  </form>
</div>
<script>
function go() {
  var t = document.getElementById('tok').value.trim();
  if (!t) return;
  localStorage.setItem('rg_admin_token', t);
  location.href = '/-/report-guard/?token=' + encodeURIComponent(t);
}
</script>
</body>
</html>
"""


CONSOLE_HTML = r"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>报表运行管控台 · Report Guard</title>
<style>
  :root { --ok:#1a7f4b; --warn:#8a6d00; --bad:#9b1c1c; --line:#e4e7eb; --muted:#7b8794; }
  * { box-sizing: border-box; }
  body { margin:0; font-family:-apple-system,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;
         background:#f4f5f7; color:#1f2933; }
  header { background:#102a43; color:#fff; padding:18px 28px; display:flex; align-items:center;
           gap:16px; flex-wrap:wrap; }
  header h1 { font-size:19px; margin:0; }
  header .sub { color:#9fb3c8; font-size:13px; }
  .tokenbar { margin-left:auto; display:flex; gap:8px; align-items:center; }
  .tokenbar input { padding:7px 10px; border-radius:6px; border:1px solid #334e68; background:#243b53;
            color:#fff; font-size:13px; width:220px; }
  .tokenbar button, .btn { border:0; border-radius:7px; padding:8px 14px; font-size:13px;
            font-weight:700; cursor:pointer; }
  .tokenbar button { background:#2b6cb0; color:#fff; }
  main { padding:22px 28px 60px; max-width:1280px; margin:0 auto; }
  .cards { display:flex; gap:14px; flex-wrap:wrap; margin-bottom:18px; }
  .card { background:#fff; border:1px solid var(--line); border-radius:10px; padding:14px 20px;
          min-width:150px; }
  .card .n { font-size:26px; font-weight:800; }
  .card .l { color:var(--muted); font-size:12.5px; margin-top:2px; }
  table { width:100%; border-collapse:collapse; background:#fff; border:1px solid var(--line);
          border-radius:10px; overflow:hidden; font-size:13.5px; }
  th, td { padding:11px 12px; text-align:left; border-bottom:1px solid #eef1f4; white-space:nowrap; }
  th { background:#f0f4f8; font-size:12.5px; color:#334e68; position:sticky; top:0; }
  tr:last-child td { border-bottom:0; }
  td.name { font-family:ui-monospace,Menlo,Consolas,monospace; font-weight:700; }
  td.db { color:#486581; }
  .badge { display:inline-block; padding:3px 10px; border-radius:999px; font-size:12px; font-weight:700; }
  .badge.run { background:#e3f6ec; color:var(--ok); }
  .badge.paused { background:#fff3d6; color:var(--warn); }
  .num { text-align:right; font-variant-numeric:tabular-nums; }
  .hot { color:var(--bad); font-weight:800; }
  .age { color:var(--bad); font-weight:700; }
  button.pause { background:#b7791f; color:#fff; }
  button.resume { background:#1a7f4b; color:#fff; }
  button:disabled { opacity:.45; cursor:not-allowed; }
  .addr a { color:#2b6cb0; text-decoration:none; margin-right:8px; font-size:12.5px; }
  .addr a:hover { text-decoration:underline; }
  .meta { margin:14px 2px; color:var(--muted); font-size:12.5px; display:flex; gap:18px; flex-wrap:wrap; }
  #toast { position:fixed; right:24px; bottom:24px; background:#102a43; color:#fff; padding:12px 18px;
           border-radius:9px; font-size:14px; opacity:0; transform:translateY(8px); transition:.2s;
           pointer-events:none; max-width:420px; }
  #toast.show { opacity:1; transform:translateY(0); }
  .empty { padding:40px; text-align:center; color:var(--muted); }
  .errbox { background:#fdecec; border:1px solid #e08a8a; color:var(--bad); padding:12px 16px;
            border-radius:8px; margin-bottom:14px; font-size:13.5px; display:none; }
  .legend { font-size:12.5px; color:var(--muted); margin:10px 2px 0; line-height:1.7; }
  code { background:#eef1f4; padding:1px 6px; border-radius:4px; }
</style>
</head>
<body>
<header>
  <h1>🛡️ 报表运行管控台</h1>
  <span class="sub">Report Guard · 按数据库 / 报表观测排队与执行，在线暂停 / 恢复</span>
  <div class="tokenbar">
    <input id="token" type="password" placeholder="管理员令牌" autocomplete="off">
    <button onclick="saveToken()">保存令牌</button>
  </div>
</header>
<main>
  <div class="errbox" id="errbox"></div>
  <div class="cards">
    <div class="card"><div class="n" id="c-reports">–</div><div class="l">纳管报表数</div></div>
    <div class="card"><div class="n" id="c-queued">–</div><div class="l">当前排队调用</div></div>
    <div class="card"><div class="n" id="c-executing">–</div><div class="l">当前执行调用</div></div>
    <div class="card"><div class="n" id="c-paused">–</div><div class="l">已暂停报表</div></div>
  </div>
  <table>
    <thead>
      <tr>
        <th>数据库</th><th>报表</th><th>状态</th>
        <th class="num">排队数</th><th class="num">执行数</th>
        <th class="num">最久执行(s)</th><th class="num">累计取消</th>
        <th>地址</th><th>处置</th>
      </tr>
    </thead>
    <tbody id="rows"><tr><td colspan="9" class="empty">加载中…</td></tr></tbody>
  </table>
  <div class="legend">
    数据每 1 秒自动刷新。<b>暂停</b>会立即取消该报表所有已进入执行但未完成数据库查询的调用
    （含排队中），在线客户端收到 <code>409 report_cancelled_by_admin</code>（区别于超时 400）；
    暂停期间新调用收到 <code>409 report_paused</code>；<b>恢复</b>后原地址立即恢复服务，
    已取消调用不会重跑。状态与处置按 <code>(数据库, 报表)</code> 隔离，不影响其他库/其他报表。
  </div>
  <div class="meta">
    <span id="updated">尚未刷新</span>
    <span>JSON：<code>/-/report-guard/status.json</code></span>
    <span>CSV：<code>/-/report-guard/status.csv</code></span>
  </div>
</main>
<div id="toast"></div>
<script>
const PREFIX = "/-/report-guard";
const urlToken = new URLSearchParams(location.search).get("token");
let token = urlToken || localStorage.getItem("rg_admin_token") || "";
if (urlToken) { localStorage.setItem("rg_admin_token", urlToken);
  history.replaceState({}, "", PREFIX + "/"); }
document.getElementById("token").value = token;

function saveToken() {
  token = document.getElementById("token").value.trim();
  localStorage.setItem("rg_admin_token", token);
  refresh();
  toast("令牌已保存");
}
function toast(msg) {
  const t = document.getElementById("toast");
  t.textContent = msg; t.classList.add("show");
  clearTimeout(t._h); t._h = setTimeout(() => t.classList.remove("show"), 2600);
}
function showError(msg) {
  const b = document.getElementById("errbox");
  b.style.display = "block"; b.textContent = msg;
}
function clearError() { document.getElementById("errbox").style.display = "none"; }

async function api(path, options) {
  const opts = Object.assign({ headers: { "X-Admin-Token": token } }, options || {});
  if (opts.body && !(opts.headers instanceof Headers)) {
    opts.headers = Object.assign({ "Content-Type": "application/json", "X-Admin-Token": token }, opts.headers);
  }
  const r = await fetch(PREFIX + path, opts);
  if (r.status === 401) { showError("管理员令牌无效或缺失（401）。请在右上角填写令牌。"); }
  return r;
}

function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, c =>
  ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }

async function refresh() {
  if (!token) { showError("请先填写管理员令牌。"); return; }
  try {
    const r = await api("/status.json");
    if (!r.ok) return;
    clearError();
    const data = await r.json();
    render(data);
    document.getElementById("updated").textContent =
      "最近刷新：" + new Date().toLocaleTimeString() + "（服务端 " + (data.time || "") + "）";
  } catch (e) { showError("状态获取失败：" + e); }
}

function render(data) {
  const reps = data.reports || [];
  document.getElementById("c-reports").textContent = reps.length;
  document.getElementById("c-queued").textContent = data.totals.queued;
  document.getElementById("c-executing").textContent = data.totals.executing;
  document.getElementById("c-paused").textContent = reps.filter(r => r.paused).length;
  const tbody = document.getElementById("rows");
  if (!reps.length) { tbody.innerHTML = '<tr><td colspan="9" class="empty">暂无具名报表</td></tr>'; return; }
  tbody.innerHTML = reps.map(r => {
    const longestCls = r.longest_exec_seconds >= 1 ? "age" : "num";
    const qCls = r.queued > 0 ? "num hot" : "num";
    const eCls = r.executing > 0 ? "num hot" : "num";
    const status = r.paused
      ? '<span class="badge paused">已暂停</span>'
      : '<span class="badge run">服务中</span>';
    const action = r.paused
      ? '<button class="btn resume" onclick="act(' + JSON.stringify(r.database) + ',' + JSON.stringify(r.report) + ',\'resume\')">恢复</button>'
      : '<button class="btn pause" onclick="act(' + JSON.stringify(r.database) + ',' + JSON.stringify(r.report) + ',\'pause\')">暂停</button>';
    const base = "/" + encodeURIComponent(r.database) + "/" + encodeURIComponent(r.report);
    return "<tr>"
      + '<td class="db">' + esc(r.database) + "</td>"
      + '<td class="name">' + esc(r.report) + (r.read_only === false ? ' <span class="badge paused">写</span>' : "") + "</td>"
      + "<td>" + status + "</td>"
      + '<td class="' + qCls + '">' + r.queued + "</td>"
      + '<td class="' + eCls + '">' + r.executing + "</td>"
      + '<td class="' + longestCls + '">' + Number(r.longest_exec_seconds || 0).toFixed(2) + "</td>"
      + '<td class="num">' + (r.calls_cancelled || 0) + "</td>"
      + '<td class="addr"><a href="' + base + '" target="_blank">HTML</a>'
      + '<a href="' + base + '.json" target="_blank">JSON</a>'
      + '<a href="' + base + '.csv" target="_blank">CSV</a></td>'
      + "<td>" + action + "</td>"
      + "</tr>";
  }).join("");
}

async function act(db, report, action) {
  if (action === "pause" && !confirm("确认暂停报表 " + db + "/" + report + " ？\n将立即取消其全部排队与执行中的调用。")) return;
  try {
    const r = await api("/" + action, { method: "POST", body: JSON.stringify({ database: db, report: report }) });
    const body = await r.json().catch(() => ({}));
    if (r.ok && body.ok) {
      toast((action === "pause" ? "已暂停" : "已恢复") + " " + db + "/" + report
        + (action === "pause" ? "（取消调用 " + (body.cancel_targets ?? 0) + "）" : ""));
    } else {
      toast("操作失败：" + (body.error?.message || r.status));
    }
    await refresh();
  } catch (e) { toast("操作请求失败：" + e); }
}

setInterval(refresh, 1000);
refresh();
</script>
</body>
</html>
"""


def render_status_csv(payload: dict[str, Any]) -> str:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(
        [
            "database",
            "report",
            "read_only",
            "paused",
            "queued",
            "executing",
            "longest_exec_seconds",
            "calls_started",
            "calls_succeeded",
            "calls_cancelled",
            "paused_rejected",
            "paused_since",
        ]
    )
    for r in payload["reports"]:
        writer.writerow(
            [
                r["database"],
                r["report"],
                str(r.get("read_only", True)).lower(),
                str(r["paused"]).lower(),
                r["queued"],
                r["executing"],
                f"{r['longest_exec_seconds']:.3f}",
                r.get("calls_started", 0),
                r.get("calls_succeeded", 0),
                r.get("calls_cancelled", 0),
                r.get("paused_rejected", 0),
                r.get("paused_since") or "",
            ]
        )
    return buffer.getvalue()


# ---------------------------------------------------------------------------
# 已知报表枚举
# ---------------------------------------------------------------------------


def config_known_keys(datasette: Any) -> dict[tuple[str, str], bool]:
    """同步读取配置文件中的具名查询（不碰 SQL 线程池，负载下也立即返回）。"""
    keys: dict[tuple[str, str], bool] = {}
    try:
        databases_cfg = (datasette.config or {}).get("databases") or {}
        for dbname, dbcfg in databases_cfg.items():
            if not isinstance(dbcfg, dict):
                continue
            queries = dbcfg.get("queries") or {}
            for qname, qcfg in queries.items():
                is_write = bool(isinstance(qcfg, dict) and qcfg.get("write"))
                keys[(str(dbname), str(qname))] = is_write
    except Exception:  # noqa: BLE001
        pass
    return keys


async def collect_known_keys(datasette: Any) -> list[tuple[str, str, bool]]:
    keys = config_known_keys(datasette)
    # 内部 queries 表（启动时已把 config 查询写入；也包含 QueryStore 新建）。
    # 仅在启动预热 / 非负载路径调用；状态接口本身不执行这条 SQL，避免在
    # SQL 线程池被慢报表占满时连观测接口也排队。
    try:
        internal = datasette.get_internal_database()
        result = await internal.execute(
            "SELECT database_name, name, COALESCE(is_write, 0) FROM queries"
        )
        for row in result.rows:
            keys[(str(row[0]), str(row[1]))] = bool(row[2])
    except Exception:  # noqa: BLE001 - 内部库未就绪时退化为配置枚举
        pass
    return [(db, name, is_write) for (db, name), is_write in keys.items()]


# ---------------------------------------------------------------------------
# HTTP 视图
# ---------------------------------------------------------------------------


def _auth_error_response(exc: GuardAuthError) -> Response:
    return Response.json(
        {"ok": False, "error": {"code": exc.code, "message": exc.message}},
        status=401,
        headers={"WWW-Authenticate": 'Bearer realm="report-guard-admin"',
                 "X-Report-Guard-Code": CODE_UNAUTHORIZED},
    )


async def view_health(request: Any, datasette: Any) -> Response:
    core = get_core()
    manager = core.manager_for(datasette)
    total_queued = sum(s.counts()[0] for s in manager.states.values())
    total_executing = sum(s.counts()[1] for s in manager.states.values())
    return Response.json(
        {
            "ok": True,
            "service": PLUGIN_NAME,
            "time": datetime.now(timezone.utc).isoformat(),
            "reports_tracked": len(manager.states),
            "totals": {"queued": total_queued, "executing": total_executing},
        }
    )


async def view_console(request: Any, datasette: Any) -> Response:
    core = get_core()
    manager = core.manager_for(datasette)
    if is_admin(request, manager):
        resp = Response.html(CONSOLE_HTML, status=200)
        # 用 ?token= 进入时顺便种一个 HttpOnly 之外的普通 Cookie，方便同站请求
        token = presented_token(request)
        if token and "token" in (request.query_string or ""):
            resp.set_cookie("rg_admin_token", token, max_age=3600, path="/", samesite="lax")
        return resp
    return Response.html(LOGIN_HTML, status=401)


async def view_status(request: Any, datasette: Any) -> Response:
    core = get_core()
    manager = core.manager_for(datasette)
    try:
        require_admin(request, manager)
    except GuardAuthError as exc:
        return _auth_error_response(exc)
    known = manager.current_known_keys()
    payload = manager.status_payload(known)
    fmt = (request.url_vars.get("format") or "json").lower()
    if fmt == "csv":
        return Response(
            render_status_csv(payload),
            status=200,
            content_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": 'inline; filename="report-guard-status.csv"',
                     "Cache-Control": "no-store"},
        )
    return Response.json(payload, headers={"Cache-Control": "no-store"})


async def _parse_action_request(request: Any) -> tuple[str | None, str | None, bool]:
    """返回 (database, report, wants_json)。路径参数优先。

    处置接口以 JSON API 为默认形态；只有显式 ``application/x-www-form-urlencoded``
    的 HTML 表单提交才返回 303 重定向回管控台。
    """
    url_vars = request.url_vars or {}
    db = url_vars.get("database")
    report = url_vars.get("report")
    wants_json = True
    content_type = request.headers.get("content-type", "") or ""
    if "application/json" in content_type:
        try:
            body = await request.json()
        except Exception:  # noqa: BLE001
            body = {}
        if isinstance(body, dict):
            db = db or body.get("database") or body.get("db")
            report = report or body.get("report") or body.get("name")
    elif "form-urlencoded" in content_type:
        wants_json = False
        try:
            form = await request.post_vars()
        except Exception:  # noqa: BLE001
            form = {}
        db = db or form.get("database") or form.get("db")
        report = report or form.get("report") or form.get("name")
    else:
        # 容忍无 Content-Type 但携带 JSON 体的客户端
        try:
            raw = (await request.post_body()).decode("utf-8").strip()
            if raw.startswith("{"):
                body = json.loads(raw)
                db = db or body.get("database") or body.get("db")
                report = report or body.get("report") or body.get("name")
        except Exception:  # noqa: BLE001
            pass
    if _request_wants_json(request):
        wants_json = True
    db = str(db).strip() if db else None
    report = str(report).strip() if report else None
    return db, report, wants_json


async def view_action(request: Any, datasette: Any, action: str | None = None) -> Response:
    core = get_core()
    manager = core.manager_for(datasette)
    try:
        require_admin(request, manager)
    except GuardAuthError as exc:
        return _auth_error_response(exc)

    if action is None:
        action = "pause" if request.path.rstrip("/").endswith("/pause") else "resume"
    db, report, wants_json = await _parse_action_request(request)
    if not db or not report:
        err = GuardBadRequest("必须指定 database 与 report（JSON 体或表单字段）。")
        if wants_json:
            return Response.json(
                {"ok": False, "error": {"code": "bad_request", "message": err.message}},
                status=400,
            )
        return Response.text(err.message, status=400)

    if action == "pause":
        result = await manager.pause(db, report)
        message = f"已暂停 {db}/{report}，取消在途调用 {result['cancel_targets']} 个。"
    else:
        result = await manager.resume(db, report)
        message = f"已恢复 {db}/{report}。"

    if wants_json:
        return Response.json({"ok": True, "action": action, "message": message, **result},
                             status=200, headers={"Cache-Control": "no-store"})
    # 普通 HTML 表单提交：回到管控台并带提示
    token = presented_token(request) or ""
    from urllib.parse import urlencode

    query = urlencode({"token": token, "msg": message}) if token else f"msg={message}"
    return Response(
        "",
        status=303,
        headers={"Location": f"{PREFIX}/?{query}"},
        content_type="text/plain; charset=utf-8",
    )


async def view_pause(request: Any, datasette: Any) -> Response:
    return await view_action(request, datasette, "pause")


async def view_resume(request: Any, datasette: Any) -> Response:
    return await view_action(request, datasette, "resume")


async def view_action_path(request: Any, datasette: Any) -> Response:
    # 路径形如 /reports/<db>/<report>/<pause|resume>，路由已捕获动作
    action = (request.url_vars or {}).get("action") or "pause"
    return await view_action(request, datasette, action)


# ---------------------------------------------------------------------------
# 全局补丁：包裹 QueryView.get 与 Database._execute_fn
# ---------------------------------------------------------------------------

_PATCH_MARKER = "_report_guard_patched_v1"


async def _guarded_query_get(
    original_get, self: QueryView, request: Any, datasette: Any, core: GuardCore
) -> Response:
    manager = core.manager_for(datasette)
    manager.ensure_executor_patch()

    url_vars = getattr(request, "url_vars", None) or {}
    database = url_vars.get("database")
    report = url_vars.get("table")
    # 仅拦截 /<db>/<report>[.fmt] 形态的具名报表；/-/query 临时 SQL 放行。
    if not database or not report:
        return await original_get(self, request, datasette)

    fmt = str(url_vars.get("format") or "html").lower()

    # 确认目标确实是**只读具名查询**（该路由只有在 table_view 发现不是表、
    # 且 datasette.get_query 命中存储查询时才会分发到 QueryView；这里再校验
    # 一次写查询与未知名称）。
    stored_query = None
    try:
        stored_query = await datasette.get_query(str(database), str(report))
    except Exception:  # noqa: BLE001
        stored_query = None
    if stored_query is None or getattr(stored_query, "is_write", False):
        return await original_get(self, request, datasette)

    # 已有查询权限照常生效：先做与 QueryView 相同的 view-query 可见性检查；
    # 不可见时交给原始处理器产出 Datasette 标准 403。
    try:
        visible, _private = await datasette.check_visibility(
            request.actor,
            action="view-query",
            resource=QueryResource(database=str(database), query=str(report)),
        )
    except Exception:  # noqa: BLE001 - 权限子系统异常时不改变原行为
        visible = True
    if not visible:
        return await original_get(self, request, datasette)

    state = manager.state(str(database), str(report))

    # 暂停闸门：新调用明确被告知报表已暂停，且不进入数据库执行。
    if state.paused:
        state.record("paused_rejected")
        return guard_error_response(
            request, CODE_PAUSED, str(database), str(report), fmt,
            extra={"queued": state.counts()[0], "executing": state.counts()[1]},
        )

    handle = CallHandle(str(database), str(report), fmt)
    state.add_call(handle)
    context_token = core.set_current(handle)
    try:
        response = await original_get(self, request, datasette)
        state.record("calls_succeeded")
        return response
    except BaseException as exc:  # noqa: BLE001 - 需要识别取消并改写响应
        if handle.guard_cancelled:
            state.record("calls_cancelled")
            return guard_error_response(
                request,
                CODE_CANCELLED,
                str(database),
                str(report),
                fmt,
                extra={
                    "call_id": handle.call_id,
                    "error_type": type(exc).__name__,
                },
            )
        raise
    finally:
        core.reset_current(context_token)
        state.remove_call(handle)
        handle.wrapper_done = True


async def _guarded_execute_fn(
    original_execute_fn, self: Database, fn: Any, core: GuardCore
) -> Any:
    handle = core.current_handle()
    if handle is None or handle.key[0] != self.name:
        return await original_execute_fn(self, fn)

    # 暂停可能发生在请求准备阶段、提交线程池之前：直接短路，不占名额。
    if handle.cancel_event.is_set():
        raise GuardCancelled(handle)

    attempt = handle.begin_attempt()

    def tracked_fn(conn: Any) -> Any:
        attempt.mark_running(conn)
        handle.note_query_started()
        # 兜底：future 已被取消但工作线程仍领到任务（或取消标志先于中断）。
        if handle.cancel_event.is_set():
            attempt.mark_ended()
            raise GuardCancelled(handle)
        try:
            return fn(conn)
        except BaseException:
            attempt.mark_ended()
            raise
        finally:
            attempt.mark_ended()

    return await original_execute_fn(self, tracked_fn)


def _install_global_patches() -> GuardCore:
    existing = getattr(QueryView, "_report_guard_core", None)
    if isinstance(existing, GuardCore):
        return existing
    core = GuardCore()

    if not getattr(QueryView.get, _PATCH_MARKER, False):
        original_query_get = QueryView.get

        async def guarded_query_get(self, request, datasette):
            return await _guarded_query_get(
                original_query_get, self, request, datasette, core
            )

        guarded_query_get.__name__ = "get"
        guarded_query_get.__qualname__ = "QueryView.get[report_guard]"
        setattr(guarded_query_get, _PATCH_MARKER, True)
        QueryView.get = guarded_query_get  # type: ignore[method-assign]

    if not getattr(Database._execute_fn, _PATCH_MARKER, False):
        original_execute_fn = Database._execute_fn

        async def guarded_execute_fn(self, fn):
            return await _guarded_execute_fn(original_execute_fn, self, fn, core)

        guarded_execute_fn.__name__ = "_execute_fn"
        guarded_execute_fn.__qualname__ = "Database._execute_fn[report_guard]"
        setattr(guarded_execute_fn, _PATCH_MARKER, True)
        Database._execute_fn = guarded_execute_fn  # type: ignore[method-assign]

    QueryView._report_guard_core = core  # type: ignore[attr-defined]
    Database._report_guard_core = core  # type: ignore[attr-defined]
    return core


_CORE = _install_global_patches()


def get_core() -> GuardCore:
    core = getattr(QueryView, "_report_guard_core", None)
    return core if isinstance(core, GuardCore) else _CORE


# ---------------------------------------------------------------------------
# Datasette 插件钩子
# ---------------------------------------------------------------------------


@hookimpl
def register_routes(datasette: Any):
    return [
        (rf"^{re.escape(PREFIX)}/?$", view_console),
        (rf"^{re.escape(PREFIX)}/health/?$", view_health),
        (rf"^{re.escape(PREFIX)}/status\.(?P<format>json|csv)/?$", view_status),
        (rf"^{re.escape(PREFIX)}/status/?$", view_status),
        (rf"^{re.escape(PREFIX)}/pause/?$", view_pause),
        (rf"^{re.escape(PREFIX)}/resume/?$", view_resume),
        (
            rf"^{re.escape(PREFIX)}/reports/(?P<database>[^/]+)/(?P<report>[^/]+)/"
            r"(?P<action>pause|resume)/?$",
            view_action_path,
        ),
    ]


@hookimpl
async def startup(datasette: Any):
    # 提前创建管理器（解析配置、给执行器打补丁）并预热报表枚举；
    # 任何失败都不得拖垮 Datasette。
    try:
        core = get_core()
        manager = core.manager_for(datasette)
        await manager.warm_known_keys()
    except Exception:  # noqa: BLE001
        import logging

        logging.getLogger("datasette.report_guard").exception(
            "report_guard startup initialization failed"
        )

# 移除仅为 dataclass 注解探测而存在的临时 sys.modules 登记（见文件头部说明）。
if _shim_module is not None and sys.modules.get(__name__) is _shim_module:
    sys.modules.pop(__name__, None)
