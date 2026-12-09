# 报表运行在线管控 —— 交付说明入口

本任务为 Datasette 增加**按数据库名 / 报表名的排队与执行观测**和
**管理员在线暂停 / 恢复 / 取消**能力。完整实现、契约与验证都在
**[`report-guard/`](report-guard/)** 目录：

- `report-guard/plugin/report_guard.py` —— Datasette 插件（标准
  `--plugins-dir` 加载，不改源码树）：进程内 `GuardCore/GuardManager`
  状态机；包裹 `QueryView.get`（只拦截 `/<db>/<report>` 的 HTML/JSON/CSV
  具名只读查询，先做原有 `view-query` 权限检查）与
  `Database._execute_fn`（登记排队/执行句柄、连接与 future）；
  管控台 HTML、`status.json|csv`、`pause/resume` API；暂停时
  `future.cancel()` 取消排队调用 + `sqlite3.Connection.interrupt()`
  中止执行中的慢查询 + 取消标志兜底；客户端收到 409
  `report_cancelled_by_admin` / `report_paused`，与 400 超时严格区分；
  状态与处置按 `(database, report)` 隔离。
- `report-guard/tools/` —— 播种工具（`ops.db` 慢报表
  `slow_daily` 仅用 SQLite 内建递归 CTE，27.57M 次迭代直连实测
  **25.16s**；`fast_summary` 快报表；`analytics.db` 同名快报表；
  `guard-config.json` 固定 `num_sql_threads=2`、`sql_time_limit_ms=120000`）、
  管理员 CLI（`status/pause/resume/health`）、54 项黑盒验收
  （2 执行+1 排队形态、5s 暂停闸门、快报表并发 5s 返回、三格式取消/暂停、
  跨库同名与同库其他报表隔离、恢复即服务且不重跑）、真实进程编排。
- `report-guard/tests/test_report_guard.py` —— 12 个进程内 pytest
  （鉴权、三格式、暂停闸门、负载取消与快报表存活、HTML/CSV 取消、
  default-deny 权限不绕过、路径式路由）。
- `report-guard/README.md` —— 完整 HTTP 契约、取消机制、拓扑与
  需求→证据映射。

快速验证（本容器内已执行通过，退出码 0）：

```bash
cd /workspace/report-guard
./run_local.sh        # 12 passed + 54/54 E2E + 5/5 CLI 冒烟
./run_demo.sh         # 可选：播种并在 :8123 前台启动演示管控台
```

最新证据：`report-guard/reports/local-e2e-summary.json`
（`ok=true, checks_passed=54/54, cli_smoke.ok=true`；
`slow_burn_seconds=25.16`；实测 `pause_latency_s=0.027`、
`fast_concurrent_latency_s=0.015`、`cancel_max_arrival_s=0.009`、
`fast_idle_seconds=0.015`；负载形态 `{queued:1, executing:2}`；
暂停后计数归零、3 个慢调用全部收到 409
`report_cancelled_by_admin`）。

关键不变量已被自动化覆盖：暂停在 5 秒内成功且取消查询释放 SQL 名额；
与暂停同时发出的空载 <1s 快报表在 5 秒内返回正常结果；暂停期新调用得到
明确 `report_paused`；恢复后原地址立即服务（300k 迭代精确返回），已取消
调用不重跑；另一库同名报表与同库其他报表全程按原规则服务；既有 Datasette
权限（含 `--default-deny`）照常生效。
