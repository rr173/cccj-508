# 报表运行在线管控（Datasette Report Guard）

一个自包含的 Datasette 插件 + 运维工具集，为值班场景提供**按数据库名 / 报表名的
排队与执行观测**和**管理员在线暂停 / 恢复 / 取消**能力。

它解决题面的核心痛点：同一张慢报表的并发查询占满 Datasette 的 SQL 线程名额
（`num_sql_threads`，默认 3；本交付的验收拓扑固定为 2）后，另一张平时很快的
小报表也会排在线程池队列里等慢查询退出；值班员既看不到每张报表有多少调用在等、
多少在执行、最久一次跑了多久，也无法只叫停拖慢服务的那张报表。

本目录是自包含交付物，**不修改 Datasette 源码树**（基于仓库内 Datasette
`1.0a47`，以标准 `--plugins-dir` 插件方式加载；插件文件同时兼容
`module_from_path` 的无 `sys.modules` 加载方式）。

```
report-guard/
├── README.md                     # 本文件：契约、架构、运行方式、需求→证据映射
├── run_local.sh                  # 一键验证：12 个 pytest + 真实进程 54 项黑盒验收 + 5 项 CLI 冒烟
├── pytest.ini
├── plugin/
│   └── report_guard.py           # 插件：GuardCore/GuardManager/CallHandle、
│                                 #   QueryView.get 与 Database._execute_fn 包裹、
│                                 #   状态 JSON/CSV、管控台 HTML、暂停/恢复 API、
│                                 #   conn.interrupt + future.cancel 取消
├── tools/
│   ├── report_seed.py            # 播种 ops.db（慢报表 slow_daily + 快报表
│                                 #   fast_summary 等）与 analytics.db（同名快报表），
│                                 #   生成 guard-config.json（2 SQL 线程、120s 时限、
│                                 #   具名查询定义），并直连实测慢 SQL 不干预耗时
│   ├── guard_admin.py            # 管理员 CLI：health / status(json|csv|table) / pause / resume
│   ├── acceptance.py             # 54 项黑盒验收（含 2 执行+1 排队、5s 暂停、
│                                 #   快报表并发 5s、三格式取消/暂停、跨库/同库隔离）
│   └── scenario_local.py         # 本地编排：播种→起真实 datasette 子进程→验收→
│                                 #   CLI 冒烟→写 reports/local-e2e-summary.json
├── tests/
│   └── test_report_guard.py      # 12 个进程内 pytest（ASGI test client）
└── reports/
    └── local-e2e-summary.json    # 最近一次 run_local 的证据（运行后生成）
```

---

## 1. 能力与 HTTP 契约

管控入口全部位于 `/-/report-guard/`，**状态与处置接口只向管理员开放**；
报表原有地址（`/<db>/<report>`、`.json`、`.csv`）的路由、权限与渲染完全不变，
插件只在其外层做观测与处置。

### 1.1 管理员认证

任一即可（与 metering/inspection 等既有交付一致的本机运维约定）：

- 请求头 `X-Admin-Token: <token>`；
- 请求头 `Authorization: Bearer <token>`；
- 查询参数 `?token=<token>`（管控台登录页 / 浏览器入口）；
- Cookie `rg_admin_token`（管控台登录后写入）；
- Datasette 内置 root 演员（`datasette serve --root` 且 actor `id=root`）。

令牌来源（后者覆盖前者）：插件配置
`plugins.report_guard.admin_token`（`--config` 的 JSON/YAML）→ 环境变量
`REPORT_GUARD_ADMIN_TOKEN`；默认值 `report-guard-admin-token`（仅适合本机演练，
生产请显式配置）。`REPORT_GUARD_ADMIN_ENABLED=0` 可关闭令牌校验（不推荐）。

无令牌 / 错令牌访问任何管控接口返回 `401` 与
`{"ok":false,"error":{"code":"admin_unauthorized", ...}}`。

### 1.2 管控接口

| 方法 & 路径 | 作用 | 成功响应 |
| --- | --- | --- |
| `GET /-/report-guard/` | 管理员在线管控台（自包含 HTML+JS，每秒轮询，可暂停/恢复） | 带令牌 200 HTML；无令牌 401 登录页 |
| `GET /-/report-guard/health` | 活性探针（不含敏感明细） | 200 `{ok,service,totals}` |
| `GET /-/report-guard/status.json` | 全部报表的排队/执行/最久时长/累计计数 | 200 JSON（见下） |
| `GET /-/report-guard/status.csv` | 同一状态的 CSV | 200 `text/csv` |
| `POST /-/report-guard/pause` | 暂停报表并取消其在途调用 | 200 JSON 处置结果 |
| `POST /-/report-guard/resume` | 恢复报表 | 200 JSON |
| `POST /-/report-guard/reports/<db>/<report>/pause` | 同上的路径式别名 | 200 JSON（API）/303（表单） |
| `POST /-/report-guard/reports/<db>/<report>/resume` | 同上 | 200 JSON（API）/303（表单） |

`pause` / `resume` 请求体（JSON，或 `application/x-www-form-urlencoded` 表单，
路径式也可从 URL 取键）：

```json
{ "database": "ops", "report": "slow_daily" }
```

`status.json` 响应（节选）：

```json
{
  "ok": true,
  "service": "report_guard",
  "time": "2026-12-09T05:30:00+00:00",
  "totals": { "queued": 1, "executing": 2 },
  "reports": [
    {
      "database": "ops",
      "report": "slow_daily",
      "key": "ops/slow_daily",
      "read_only": true,
      "paused": false,
      "paused_since": null,
      "queued": 1,
      "executing": 2,
      "longest_exec_seconds": 0.69,
      "calls_started": 3,
      "calls_succeeded": 0,
      "calls_cancelled": 0,
      "paused_rejected": 0
    },
    { "database": "ops", "report": "fast_summary", "paused": false,
      "queued": 0, "executing": 0, "longest_exec_seconds": 0.0, ... },
    { "database": "analytics", "report": "slow_daily", ... }
  ]
}
```

- `queued`：已进入该报表执行管线、但底层 SQLite 查询尚未在工作线程开跑的调用
  （含在 `ThreadPoolExecutor` 队列里等 SQL 名额的调用）；
- `executing`：正在工作线程执行 SQLite 查询的调用数；
- `longest_exec_seconds`：当前所有执行中调用里最久一次已持续的秒数
  （`time.monotonic()`，工作线程进入 `cursor.execute` 前打点）；
- 报表枚举来自 `--config` 的 `databases.*.queries` 与 Datasette 内部 `queries`
  表（启动时预热缓存），**状态接口本身不执行 SQL**，因此 SQL 池被慢报表占满时
  管控台与状态接口依然即时响应。

`pause` 响应（在取消动作完成并短暂等待调用收尾后返回，保证管理员收到成功时
资源已释放）：

```json
{
  "ok": true, "action": "pause",
  "database": "ops", "report": "slow_daily",
  "paused": true, "already_paused": false,
  "cancel_targets": 3,
  "futures_cancelled": 1,
  "connections_interrupted": 2,
  "settled": true,
  "queued": 0, "executing": 0, "longest_exec_seconds": 0.0
}
```

### 1.3 报表客户端看到的结果（关键区分）

| 情形 | 状态码 | 机器码 / 形态 |
| --- | --- | --- |
| 暂停时仍在排队或执行的目标报表调用被取消 | **409 Conflict** | JSON `error.code = "report_cancelled_by_admin"`；HTML 中文取消页（含错误码与“非超时”说明）；CSV 首行 `error_code,message,database,report` |
| 暂停期间新到的目标报表调用 | **409 Conflict** | `report_paused`（JSON/HTML/CSV 三形态一致），明确告知报表已暂停、恢复后地址立即可用 |
| 普通 SQL 超时（Datasette `sql_time_limit_ms`） | 400 | `SQL Interrupted` / “SQL query took too long” 页面——与 409 处置结果在状态码、错误码、文案上都可区分 |
| 非目标报表 / 另一库同名报表 / 同库其他报表 | 原样 200 | 走 Datasette 原生 HTML/JSON/CSV 与既有权限 |

取消结果带响应头 `X-Report-Guard-Code: report_cancelled_by_admin|report_paused`
与 `Cache-Control: no-store`。被取消的调用**不会在服务端重试**；恢复后原地址
（`/<db>/<report>[.json|.csv]`）立即接受新调用。

### 1.4 管理员 CLI

```bash
python tools/guard_admin.py --base-url http://127.0.0.1:8123 \
  --token report-guard-admin-token status --format table
python tools/guard_admin.py status --format json     # 或 csv
python tools/guard_admin.py pause  ops slow_daily
python tools/guard_admin.py resume ops slow_daily
python tools/guard_admin.py health
# 也可用环境变量 REPORT_GUARD_BASE_URL / REPORT_GUARD_ADMIN_TOKEN
```

---

## 2. 架构与取消机制

插件在模块加载时（通过 `module_from_path` exec，带一个仅为 dataclass 注解探测
而存在、模块末尾即移除的 `sys.modules` 临时登记）安装两个**幂等全局包裹**，
进程内共享一个 `GuardCore`（挂在 `QueryView` 类上，兼容同一 pytest 进程内
多个 `Datasette(plugins_dir=...)` 重复加载插件文件）：

1. **包裹 `datasette.views.database.QueryView.get`**
   - 仅拦截路由变量含 `database` + `table` 的具名只读查询（即
     `/(?P<database>[^/]+)/(?P<table>[^/]+)(.(?P<format>...))?` 经
     `table_view` 发现不是表、再分发到 `QueryView` 的那条路径）；`/-/query`
     临时 SQL 与写查询（`is_write`）原样放行；
   - 先用 `datasette.get_query` 确认是存储查询，再执行与 `QueryView` 相同的
     `view-query` / `QueryResource` 可见性检查；不可见则交给原处理器产出
     Datasette 标准 403——**既有查询权限照常生效，插件不绕过任何权限**；
   - 查 `ReportState.paused` 闸门：暂停即计 `paused_rejected` 并返回
     `report_paused` 三形态响应，不进入数据库执行；
   - 否则创建 `CallHandle`（登记进状态集合、设置 `contextvars`
     `_current_handle`），调用原始 `QueryView.get`；若抛出异常且
     `handle.guard_cancelled` 为真（取消由本次 pause 触发），把 Datasette
     原本会转成 400 超时页的 `QueryInterrupted` / 队列取消 `CancelledError`
     等改写为 409 `report_cancelled_by_admin`；`finally` 清除上下文、从状态
     集合移除句柄并置 `wrapper_done`。

2. **包裹 `datasette.database.Database._execute_fn`**
   - 仅当 ContextVar 中存在属于本库名的 `CallHandle` 时介入（内部库
     `_internal` 的权限/查询枚举 SQL 因库名不匹配直接透传，不被计数）；
   - 为每次底层执行建 `Attempt`，用 `tracked_fn(conn)` 包住原始闭包：
     工作线程进入时 `mark_running(conn)`（记录 `started_at`，状态转为
     执行中）；开跑前再检查取消标志兜底；退出时 `mark_ended`；
   - 给每个 Datasette 实例的 `datasette.executor.submit` 装只读登记包装，
     把 `concurrent.futures.Future` 挂到当前 Attempt 上。

**暂停取消两条腿**（`CallHandle.request_cancel`，在事件循环线程执行，
都是线程安全 / 非阻塞的）：

- **排队中**（future 尚未开始）：`future.cancel()`。`ThreadPoolExecutor`
  的工作项被取消后，工作线程取出时 `set_running_or_notify_cancel()` 返回
  False 直接跳过，**SQL 根本不会开跑**；若 cancel 返回 False（刚好已开始），
  由下面的中断 + 标志兜底；
- **执行中**：`threading.Event.set()` 后对活动连接调用
  `sqlite3.Connection.interrupt()`（底层 `sqlite3_interrupt`，可跨线程），
  正在执行的 `cursor.execute` 立即以 `OperationalError("interrupted")` 中止，
  Datasette 将其识别为 `QueryInterrupted`；实测中断延迟为毫秒级，且中断后的
  线程本地连接可继续复用（已用独立脚本验证空闲/取消后复用均正常，不会毒化
  后续查询）。

`GuardManager.pause` 置暂停位、快照全部在途句柄并逐一取消，然后以
20ms 轮询等待所有请求包装层 `wrapper_done`（上限 3s），再返回计数——因此
管理员收到 200 时，目标报表的排队/执行计数已归零、SQL 名额已释放。整个处置
只在原 Datasette 进程内生效，不重启、不改文件、不影响其他进程。

**隔离键**是 `(database, report)` 二元组：`ReportState` 按键独立持有
`paused` 标志与调用集合；`analytics/slow_daily` 与 `ops/slow_daily` 是两个
状态，`ops/fast_summary` 是同库另一键。

---

## 3. 题面负载拓扑与计时证据

`tools/report_seed.py` 在临时目录播种（默认迭代数会先做 2M 探针线性外推到
约 22s 目标并留 1.15 余量，钳制在 5M–40M；可用
`REPORT_GUARD_SLOW_ITERATIONS` 覆盖；`REPORT_GUARD_MEASURE_SLOW=0` 跳过
20s+ 直连计时）：

- `ops.db`
  - 表 `business_metrics`（320 行确定性业务指标）；
  - 快报表 `fast_summary`：`SELECT id, metric, ROUND(value,4) AS value,
    created_at FROM business_metrics ORDER BY id LIMIT 200`——空载实测
    约 0.01–0.02s（验收断言 < 1s）；
  - 慢报表 `slow_daily`：**仅使用 SQLite 内建运算**的递归 CTE
    （`WITH RECURSIVE seq ...` + 取模 / `length(hex(randomblob(12)))` /
    `sum/count/round`），迭代数用 `CAST(:iterations AS INTEGER)` 绑定
    （HTTP 参数是字符串；若不 CAST，SQLite 的 INTEGER<TEXT 存储类比较会让
    递归条件永真——这是本任务开发中实测发现并修复的夹具问题）。官方
    `run_local.sh` 自动校准选出 **27,565,774** 次迭代，直连实测不干预耗时
    **25.16s**（摘要 `timings.slow_burn_seconds=25.16`，
    `slow_report.uninterrupted_burn_seconds_measured >= 20`），满足
    “不干预至少占用 20 秒”；固定 26M 量级手工基准约 23.0s；
  - 另有同库报表 `metric_breakdown`；
- `analytics.db`：表 `region_metrics`（120 行）与**同名报表**
  `slow_daily`，但它是立即返回的标记查询
  `SELECT 'analytics' AS database_name, 'slow_daily' AS report_name,
  20260101 AS marker, 42 AS value`，用于跨库同名隔离；
- `guard-config.json`：`settings.num_sql_threads=2`（确定性制造
  “2 次执行 + 1 次排队”）、`sql_time_limit_ms=120000`（不干预时慢查询不会
  被 Datasette 1s 默认超时提前打断）、五张具名查询定义与插件令牌。

`scenario_local.py` 用**真实子进程**启动
`python -m datasette serve ops.db analytics.db --immutable ... --config
guard-config.json --plugins-dir plugin`（随机空闲端口），等待
`/-/report-guard/health` 后运行 `acceptance.run_acceptance`。

### 3.1 验收场景（54 项，节选与题面数字直接对应）

1. 鉴权：状态/暂停无令牌与错令牌均 401；管控台匿名 401 登录页、带令牌 200；
   状态 JSON/CSV 字段与枚举正确；
2. 空载三格式 + 跨库同名：`fast_summary` JSON/HTML/CSV 正常且 JSON 时延
   < 1s；`analytics/slow_daily` 返回 `analytics/20260101/42`；
3. **负载形态**：并发 3 个 `ops/slow_daily.json?iterations=<大值>`，轮询状态
   直到 `executing>=2 && queued>=1 && calls_started>=3`，断言观测到的计数、
   `longest_exec_seconds>0.3` 且随时间增长；seed 直连计时证据 ≥ 20s；
4. **5 秒处置闸门**：同一时刻发出 `fast_summary.json` 与
   `POST /pause`：
   - 暂停请求时延 **< 5s** 且 200 `ok`，`cancel_targets=3`、
     `connections_interrupted=2`、`futures_cancelled=1`、`settled=true`；
   - 并发快报表 **< 5s** 返回 200 正常行（实测约 0.01–0.05s）；
   - 3 个慢 JSON 客户端全部收到 **409 `report_cancelled_by_admin`**，
     到达时间距暂停发出 **< 5s**（实测最大约 0.01s），且响应不是超时页；
   - 暂停后状态行 `paused=true, queued=0, executing=0`；
5. **暂停期闸门**：新的 JSON/HTML/CSV 调用均 409 `report_paused`
   （< 2s）；暂停期间 `analytics/slow_daily`（JSON+HTML）与
   `ops/fast_summary` 仍 200；重复暂停幂等；
6. **HTML/CSV 取消覆盖**：恢复后并发 1 个 HTML 慢调用 + 1 个 CSV 慢调用，
   等 `executing>=2` 后再次暂停，二者分别收到 409 中文取消页与
   `text/csv` 取消错误体，到达 < 5s；随后再次恢复；
7. **恢复**：`POST /resume` 200；用 `?iterations=300000` 打同一原地址，
   200 且 `rows[0].iterations == 300000`（约 0.3s）；累计
   `calls_cancelled>=5`、`paused_rejected>=3`、状态 `paused=false`；
8. **处置后继续可用**：`fast_summary` 三格式与跨库报表全部 200；
   缺 `report` 的处置请求 400；
9. **CLI 冒烟 5 项**：`guard_admin.py health / status --format json /
   status --format csv / pause ops fast_summary / resume ops fast_summary`
   全部 rc=0 且输出符合契约。

最近一次完整 `./run_local.sh`（本容器内，退出码 0）的证据见
[`reports/local-e2e-summary.json`](reports/local-e2e-summary.json)：
**pytest 12 passed**；真实进程验收 **54/54**（`ok=true`）；CLI 冒烟
**5/5**。实测计时（摘要 `timings` / `load`）：

| 指标 | 实测值 | 题面闸门 |
| --- | --- | --- |
| 慢 SQL 不干预直连耗时（N=27,565,774） | `slow_burn_seconds=25.16` | ≥ 20s |
| 空载快报表时延 | `fast_idle_seconds=0.015` | < 1s |
| 暂停请求发出→管理员收到成功 | `pause_latency_s=0.027` | < 5s |
| 与暂停并发的快报表返回 | `fast_concurrent_latency_s=0.015` | < 5s |
| 被取消慢客户端响应到达（距暂停发出） | `cancel_max_arrival_s=0.009` | < 5s |
| 负载形态 | `shape={queued:1, executing:2}` | ≥2 执行 + ≥1 排队 |
| 暂停后状态 | `after_pause={paused:true, queued:0, executing:0, calls_cancelled:3}` | 资源释放 |

---

## 4. 快速运行

```bash
cd /workspace/report-guard
./run_local.sh
# 等价于：
#   /home/node/venv/bin/python -m pytest tests/ -q
#   /home/node/venv/bin/python tools/scenario_local.py
```

Python 选择：`$REPORT_GUARD_PYTHON` → `/home/node/venv/bin/python`
（本环境已按仓库 `pyproject.toml` 可编辑安装 Datasette 1.0a47，并装好
pytest、pytest-asyncio、httpx、psutil）→ `python3`。

快速自测（跳过 23s 直连计时、用小迭代数；约 10–20s 跑完 54 项验收）：

```bash
REPORT_GUARD_SLOW_ITERATIONS=4000000 REPORT_GUARD_MEASURE_SLOW=0 \
  REPORT_GUARD_WORKDIR=/tmp/rg-quick ./run_local.sh
```

手工演示（播种后前台启动，管控台地址
`http://127.0.0.1:8123/-/report-guard/?token=report-guard-admin-token`）：

```bash
./run_demo.sh        # 见脚本：播种到 /tmp/report-guard-demo 并在 :8123 启动
```

也可以把插件挂到你自己的 Datasette 拓扑上：

```bash
datasette serve your.db --plugins-dir /workspace/report-guard/plugin \
  --config your-config.json
# 然后：
curl -H "X-Admin-Token: report-guard-admin-token" \
  http://127.0.0.1:8123/-/report-guard/status.json
```

---

## 5. 需求 → 证据映射

| 题面要求 | 实现位置 | 自动化证据 |
| --- | --- | --- |
| 管理员按库名/报表名查看排队数、执行数、最久执行时长 | `ReportState.counts/snapshot`、`view_status`、`CONSOLE_HTML`（1s 轮询） | pytest `test_status_*`；E2E `status-*`、`load-shape-*`、`longest-exec-duration--reported`；CLI `status` |
| 在线处置入口（HTML 管控台） | `view_console` + 自包含 `CONSOLE_HTML` | E2E `console-admin-html`/`console-anon-login`；pytest `test_status_csv_and_console_page` |
| 仅管理员可看状态/处置 | `require_admin/is_admin/presented_token`（令牌/Bearer/`?token`/Cookie/root） | E2E 401 系列；pytest `test_health_open_and_status_requires_admin`、`test_admin_action_requires_token`、`test_default_deny_still_forbids_anonymous_report` |
| 范围限已有地址的 HTML/JSON/CSV 具名只读查询，不碰其他路由 | `_guarded_query_get` 仅拦 `url_vars.table` 且 `get_query` 命中的非写存储查询；不替换路由 | 全部既有报表检查；pytest `test_named_reports_three_formats` |
| 已有查询权限照常生效 | 包装层先做 `check_visibility(view-query, QueryResource)`，不可见交原处理器 | pytest `test_default_deny_still_forbids_anonymous_report`（default_deny 匿名 403、令牌管控 200） |
| 暂停取消所有已进入执行但未完成 DB 查询的调用，含排队 | `CallHandle.request_cancel`：`future.cancel()` + `conn.interrupt()` + 取消标志兜底；`_execute_fn`/submit 包裹登记 | E2E 负载批次 `cancel-json-*`、`pause-reports-cancel-targets`（2 interrupt + 1 future cancel）、`after-pause-counts-zero`；pytest `test_load_pause_...`、`test_cancel_html_and_csv_clients`；独立池模式复现脚本验证排队 future 取消与连接复用 |
| 在线客户端收到明确取消结果且区别于超时 | 409 + `report_cancelled_by_admin`，JSON/HTML/CSV 三形态；超时仍是 Datasette 400 | E2E `cancel-json-*`、`cancel-html-distinguishable`、`cancel-csv-distinguishable`、到达时延检查；pytest 对应断言 |
| 暂停期新调用明确告知已暂停 | 暂停闸门返回 409 `report_paused` 三形态 | E2E `paused-new-json/html/csv`；pytest `test_paused_new_calls_are_explicit_and_format_aware` |
| 恢复后原地址立即接受新调用，取消不重跑 | `resume` 清位；无任何重试；句柄一次性 | E2E `resume-200`、`resume-address-immediately-serves`（300k 精确行数）、`cancellation-counters-recorded`；pytest `test_resume_restores_address_and_small_call_succeeds` |
| 另一库同名 / 同库其他报表按原规则服务 | 状态键 `(database,report)` 隔离 | E2E `crossdb-same-name-before-load/while-paused/html-while-paused/post-handling-crossdb`、`same-db-other-report-while-paused`；pytest `test_isolation_other_db_same_name_and_same_db_other_report` |
| 单进程内 2 执行+1 排队、慢查询不干预 ≥20s | seed 拓扑 `num_sql_threads=2` + 26M 内建 CTE（直连实测 23.0s） | `slow-sql-burns-at-least-20s-uninterrupted`（manifest 计时入摘要）；`load-shape-observed-via-status` |
| 暂停请求 5s 内成功且取消查询释放资源 | `GuardManager.pause` 取消+等待收尾；计数归零 | `pause-success-within-5s`（实测 ~0.03s）、`after-pause-counts-zero` |
| 并发快报表空载 <1s、处置 5s 内正常返回 | `fast_summary` 轻查询；暂停释放线程名额 | `fast-report-idle-under-1s`（~0.014s）、`concurrent-fast-report-ok-within-5s`（~0.02s）、`post-handling-fast-*` |
| 处置在原进程生效、处置后普通访问继续可用 | 纯进程内插件，无重启/改文件 | 同一子进程完成全部验收；E2E 第 9 组与 CLI 冒烟 |

## 6. 已知边界与运维说明

- 观测计数覆盖**经过插件包装的具名只读报表 GET**（HTML/JSON/CSV 同一
  `QueryView.get` 漏斗）。Datasette 其他入口（表浏览、`/-/query?sql=`
  临时 SQL、写存储查询 POST、facet/计数等内部查询）不计入报表状态，也不受
  暂停影响——这与题面“范围是已有地址上的 HTML、JSON 和 CSV 具名只读查询”
  一致。
- `num_sql_threads=0`（内联模式）下 SQL 在事件循环线程同步执行，管理员
  请求无法与长查询并发；本交付拓扑与题面均使用默认线程模式（验收固定 2）。
- 取消依赖 SQLite 的 `interrupt` 协作点：纯 CPU 的内建 SQL 会在 SQLite
  VM 检查点（进度处理器/中断标志）快速中止，实测毫秒级；若未来接入自定义
  扩展函数且长时间不返回控制，中断响应会受该函数影响（题面明确报表只用
  SQLite 内建运算，无此问题）。
- 管控令牌为共享静态令牌，适合本机/受控网络的值班处置；生产环境建议通过
  `plugins.report_guard.admin_token` 或 `REPORT_GUARD_ADMIN_TOKEN` 注入
  强随机值，并前置 Datasette 官方认证 / 反向代理与审计。
