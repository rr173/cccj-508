# 计量实验室双库在线更正发布（Datasette Metering Release）

一个 Datasette 插件 + 运维工具集，为计量实验室的**两份只读 SQLite 库**
（原始读数 `readings`、配套校准系数 `coefficients`，按测点编号 `point_id`
跨库连接）增加**进程内、原子、按请求/导出钉住版本**的更正发布能力。

它解决题面描述的核心痛点：Datasette 是长驻进程，管理员即使在磁盘上用更正后的
同名文件替换原文件，已打开的连接与缓存仍可能返回旧读数/旧系数；而两份库必须
**成对、同版**切换，否则会出现混用（测点 1：`8×2=16`、`15×3=45`，混用得到
`8×3=24` 或 `15×2=30`）。

本目录是自包含交付物，**不修改 Datasette 源码树**（基于仓库内 Datasette
`1.0a47`，以标准 `--plugins-dir` 插件方式加载）。

```
metering-release/
├── README.md                     # 本文件：契约、架构、运行方式、需求→证据映射
├── run_local.sh                  # 一键验证：20 个 pytest + 真实进程 70 项黑盒验收
├── run_demo.sh                   # 手工演示：播种题面数据并前台启动 Datasette
├── pytest.ini
├── plugin/
│   └── metering_release.py      # 插件：ReleaseManager、版本快照、钉住执行、
│                                 #       管理/报表 HTTP API、ASGI 版本头与租约
├── tools/
│   ├── metering_seed.py          # 播种 v1/v2/v3（8/2→15/3→16/4）与三类坏包
│   ├── metering_admin.py         # 管理员 CLI：status / publish / release / drain
│   ├── acceptance.py            # 70 项黑盒验收（可对任意在跑拓扑执行）
│   └── scenario_local.py          # 本地编排：播种→起真实 datasette 进程→验收→出报告
├── tests/
│   └── test_metering_release.py  # 20 个进程内测试（ASGI test client + 流式钉住）
└── reports/
    └── local-e2e-summary.json    # 最近一次 run_local 的 70/70 证据
```

最近一次完整验证（本容器内）：

```
20 passed in 6.45s
[scenario] acceptance 70/70 ok=True elapsed=23.41s
[run-local] ALL CHECKS PASSED.
```

证据：[`reports/local-e2e-summary.json`](reports/local-e2e-summary.json)
（`ok=true, checks_passed=70/70, failures=[]`）。

---

## 1. 题面样例与版本不变量

播种工具生成的 canonical 数据（整数，断言精确）：

| 版本 | 测点 1 读数 | 测点 1 系数 | 报表结果 `reading*coefficient` |
|------|------------|------------|-------------------------------|
| `v1`（更正前，进程启动时采纳的在线版） | 8  | 2 | **16** |
| `v2`（第一次更正） | 15 | 3 | **45** |
| `v3`（第二次更正，用于“旧导出未结束可再发新版”） | 16 | 4 | **64** |

混用两版只会得到错误的 `8×3=24` 或 `15×2=30`。插件保证：**每条报表查询/每份导出
只在一个发布版本的一对快照文件上执行**，因此 16/45/64 之外的组合不可能由服务产生。

默认跨库报表 SQL（在每个请求私有的、ATTACH 了该版两份快照的连接上执行）：

```sql
SELECT r.point_id      AS point_id,
       r.reading       AS reading,
       c.coefficient   AS coefficient,
       r.reading * c.coefficient AS result
FROM readings.readings AS r
JOIN coefficients.coefficients AS c ON c.point_id = r.point_id
ORDER BY r.point_id;
```

表/列契约（可在插件配置 `pair` 中覆盖）：

- 读数库角色 `readings`：表 `readings`，必需列 `point_id, reading`；
- 系数库角色 `coefficients`：表 `coefficients`，必需列 `point_id, coefficient`。

---

## 2. 快速验证

```bash
cd /workspace/metering-release
./run_local.sh
# 等价于：
#   /home/node/venv/bin/python -m pytest tests/ -q
#   METERING_POINTS=400000 /home/node/venv/bin/python tools/scenario_local.py
```

`run_local.sh` 自动选择 `/home/node/venv/bin/python`（本环境已装好
`datasette==1.0a47` 可编辑安装、pytest、pytest-asyncio、httpx、psutil），
否则回退 `python3`。可用 `METERING_PYTHON=/path/python` 覆盖。

`scenario_local.py` 会：

1. 在临时目录播种 `v1/ v2/ v3/` 与 `bad-table/ bad-column/ bad-notsqlite/`；
2. 选一个空闲端口，用**真实子进程**启动
   `datasette serve v1/readings.db v1/coefficients.db --immutable ... --crossdb
   --plugins-dir plugin`，并设置隔离的 `METERING_STATE_DIR` 与管理员令牌；
3. 等 `/-/metering/health` 就绪后，在进程内运行 `acceptance.py` 的 70 项检查；
4. 把汇总写到 `reports/local-e2e-summary.json` 与工作目录，结束后关停服务。

想对**自己启动的服务**跑验收：

```bash
python tools/metering_seed.py --workdir /tmp/demo/seed --points 2000 --json \
    > /tmp/demo/manifest.json
# 另起终端：
./run_demo.sh                       # 默认 127.0.0.1:8123，令牌 metering-admin-token
# 再跑验收：
python tools/acceptance.py --base-url http://127.0.0.1:8123 \
    --token metering-admin-token --manifest /tmp/demo/manifest.json \
    --state-dir demo-data/state --report reports/manual-acceptance.json
```

---

## 3. 管理员操作（HTTP API 与 CLI）

所有管理写接口需要令牌：`X-Admin-Token: <token>` 头、
`Authorization: Bearer <token>` 或 `?token=<token>`。
令牌来自插件配置 `plugins.metering_release.admin_token` 或环境变量
`METERING_ADMIN_TOKEN`（默认开发令牌 `metering-admin-token`；
设 `METERING_ADMIN_ENABLED=0` 可关闭鉴权，仅限可信内网）。

### 3.1 提交并启用一对新文件（原子发布）

```bash
# 方式 A：JSON 传服务器本地路径（管理员已把“准备好的只读 SQLite 文件”放到本机）
curl -sS -X POST http://127.0.0.1:8123/-/metering/releases \
  -H "X-Admin-Token: metering-admin-token" \
  -H "Content-Type: application/json" \
  -d '{
        "version": "v2",
        "readings_path":   "/data/corrected/readings.db",
        "coefficients_path": "/data/corrected/coefficients.db",
        "note": "2026-12-09 测点1 更正 8/2 -> 15/3"
      }'
# 201 -> {"ok":true,"published":true,"current_version":"v2",
#         "previous_version":"v1","release":{...}}
# 响应头：X-Metering-Release: v2

# 方式 B：multipart 直接上传两个文件
curl -sS -X POST http://127.0.0.1:8123/-/metering/releases \
  -H "X-Admin-Token: metering-admin-token" \
  -F version=v2 -F note="correction" \
  -F readings=@/data/corrected/readings.db \
  -F coefficients=@/data/corrected/coefficients.db
```

CLI 等价操作：

```bash
python tools/metering_admin.py --base-url http://127.0.0.1:8123 \
  --token metering-admin-token publish --version v2 \
  --readings /data/corrected/readings.db \
  --coefficients /data/corrected/coefficients.db \
  --note "测点1 更正"
```

版本号规则：`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`（如 `v2`、`2026-12-09-corr1`），
**不可与已有版本重复**（重复返回 `409 version_exists`）。

### 3.2 校验失败 = 全部不生效

发布前会把两份文件用 SQLite 在线备份 API 复制进暂存目录，再以只读方式逐一校验：

- 文件不存在 / 不是文件 → `422 validation_failed`，错误码 `file_not_found`；
- 文件打不开 / 不是 SQLite / 已损坏 → `file_unreadable`；
- 缺报表所需表 → `missing_table`（并列出实际可用表）；
- 表存在但缺必需列 → `missing_column`（并列出实际列）；
- 只提交了一个角色 → `400 bad_publish_request`。

响应体含逐文件 `errors[]`（角色、错误码、中文说明、details）与
`details.current_version`；**任何一项失败都不会移动当前指针、不会替换在线
Database、会清理暂存目录，两份在线库继续使用原版本**。验收中四类坏包 + 缺文件 +
重复版本 + 错误令牌共 14 个拒绝检查全部通过，且失败后报表仍为 `v1 / 16`。

### 3.3 查看版本与排空状态

```bash
curl -sS http://127.0.0.1:8123/-/metering/releases | python -m json.tool
python tools/metering_admin.py status
```

每个版本返回：`version / sequence / state(current|serving|released) / current /
created_at / active_readers / active_csv_exports / active_lease_kinds /
drainable / released / fingerprint / files{role:{path,size_bytes,sha256,
validation}} / sources`。

- `active_readers`：该版本当前未结束的租约数（ASGI 请求租约 + 报表/导出租约）；
- `active_csv_exports`：其中尚未读完的 CSV 导出数；
- `drainable`：非当前版本且 `active_readers==0`（可安全撤下）。

状态查询自身的请求租约（落在 current 版本上）会在报告中从该 current 版本
计数里剔除，空闲时 `active_readers=0`（有回归测试）。

### 3.4 撤下旧版、释放库文件

```bash
# 立即撤下（仅当无读取者）
python tools/metering_admin.py release --version v1
curl -sS -X POST http://127.0.0.1:8123/-/metering/releases/v1/release \
  -H "X-Admin-Token: metering-admin-token"

# 等待排空后自动撤下（轮询）
python tools/metering_admin.py drain --version v1 --timeout 180
```

语义与错误码：

- 撤当前在线版本 → `409 cannot_release_current`（须先发新版）；
- 仍有读取者（含未读完的导出）→ `409 release_busy`，details 带
  `active_readers / active_csv_exports`，**不会强关**；
- 已撤下再撤 → `200 {already_released:true}`（幂等）；
- 未知版本 → `404 release_not_found`；
- 成功撤下会 `Database.close()` 该代两个逻辑库与 `_memory` 生成对象、
  删除 `state/releases/<version>/` 快照目录，记录保留为 `released` 历史。

验收精确覆盖了题面的排空场景：`v1` 长导出 A 与 `v2` 长导出 B 同时持有 →
发布 `v2`、`v3` → 两个忙版本撤下均 409、当前 v3 撤下 409 →
B 完整读完（逐行等于 v2 种子）→ v2 排空 → **在 A（更早的 v1 导出）仍在读时
成功撤下 v2 并删除其快照目录** → A 完整读完（逐行等于 v1 种子）→ 撤下 v1。

---

## 4. 读者侧：报表入口与版本识别

插件在三个前缀族上挂载同一套路由（`/-/metering`、`/api/metering/v1`、
`/api/metering`）：

| 方法路径 | 说明 |
|----------|------|
| `GET /-/metering/` | 服务与端点索引 |
| `GET /-/metering/health` | 存活 + `current_version` |
| `GET /-/metering/current` | 当前版本详情 |
| `GET /-/metering/releases` | 版本/租约/排空列表（GET 公开；POST 发布需令牌） |
| `GET /-/metering/releases/<v>` | 单版本详情 |
| `POST /-/metering/releases/<v>/release` | 撤下旧版（需令牌） |
| `GET /-/metering/report[.json|.csv|.html]` | 跨库校准报表（默认按 Accept 协商） |
| `GET /-/metering/report.json?limit=N` | 有界页（包装为 `SELECT * FROM (<报表SQL>) LIMIT ?`） |

**版本识别（查询与导出响应均可）：**

- 所有报表/管理响应带响应头 `X-Metering-Release: <version>` 与
  `X-Metering-Release-Fingerprint: <pair-hash12>`；插件 ASGI 中间件还会给
  经过受管库路由的原生 Datasette 响应补 `X-Metering-Release`（值为该请求
  进入时钉住的版本）；
- JSON 报表体含顶层 `release_version` 与完整 `release` 对象；
- HTML 报表页有醒目的“发布版本 vX”徽标；
- CSV 导出带 `X-Metering-Release` 头与
  `Content-Disposition: attachment; filename="metering-report-<version>.csv"`；
  CSV 正文保持纯报表列（不插入会破坏解析的版本行），版本由响应头/文件名识别。

**原有入口全部继续可用（库名、表地址、跨库 SQL）：**

- 原生表 JSON/CSV：`/readings/readings.json`、`/coefficients/coefficients.csv`
  （库名即启动时的文件名 stem；本交付的参考部署就是 `readings`/`coefficients`）；
- 原生跨库入口：`/_memory/-/query.json?sql=SELECT ... FROM readings.readings
  JOIN coefficients.coefficients ...`（服务以 `--crossdb` 启动）；
- 插件报表入口是稳定的跨库 SQL 入口，执行配置中的同一条 JOIN。

E2E 对原生表地址与 `_memory` 跨库查询都断言了 200、内容（测点 1=16/45/64）
与版本头。

---

## 5. 架构与正确性机制

### 5.1 版本化不可变快照

```
<METERING_STATE_DIR>/
├── publish-log.jsonl          # bootstrap/publish_committed/publish_rejected/evicted 事件
├── uploads/                   # multipart 上传的临时落盘副本（延迟清理）
└── releases/
    ├── .staging-<uuid>/       # 发布暂存（校验失败即删除）
    ├── v1/{readings.db,coefficients.db,release.json}
    ├── v2/{...}
    └── v3/{...}
```

- 进程启动时，插件在 `startup` 钩子里发现启动命令中的两份文件库
  （显式 `pair.<role>.database` 优先；否则用契约探针按表/列自动匹配；
  再按文件库顺序兜底），用 SQLite 备份 API 把**原始文件复制为 `v1` 快照**，
  随后把 Datasette 注册表中的同名 `Database` 原子替换为指向快照的
  `is_mutable=False`（`immutable=1`）生成对象。
- 这一步同时解决了题面的背景问题：**此后管理员在磁盘上替换原同名文件不再影响
  本进程**——在线服务读的是快照；更正必须走发布 API 显式成对激活。
- 每次发布都先暂存→备份→双文件契约校验→`rename` 为版本目录→在锁内登记并
  切换 `current_version`→安装新一代 Datasette `Database`。指针切换是同步原子的；
  校验/拷贝等阻塞工作全部在 `asyncio.to_thread` 中执行，不阻塞事件循环。

### 5.2 每请求钉住同一版（防混用）

- `asgi_wrapper` 中间件在每个 HTTP 请求进入时获取当前 release 的**请求租约**，
  并把该 `Release` 放入 `contextvars` 与 `scope["metering_self_lease"]`；
  响应体完整发送（含慢客户端背压）后在 `finally` 中释放租约。
- 插件在启动时包装实例的 `resolve_database` 与 `execute`：受管库名在请求
  上下文内解析/执行到**该请求钉住的那一代 `Database`**（每代 `Database` 有独立
  线程本地连接 id，发布后新请求拿到新对象→新连接→新快照；旧请求持有的旧
  `Database` 与其 worker 线程连接继续有效）。
- 报表端点不经过 `ds.databases`，而是用**每请求/每导出私有的 SQLite 连接**
  `ATTACH` 钉住 release 的两个快照（`immutable=1`，别名即角色名），执行配置的
  跨库 SQL。JSON 一次性取数物化；CSV 用**同一个游标按 1000 行批次流式输出**，
  连接与导出租约存活到生成器 `finally`——因此“刚收到大 CSV 开头、慢慢读取”的
  客户端，其表头到最后一行始终属于同一版；期间发布 v2、v3 也不影响该导出。
- 测试用 400k 行（≈9.3MB CSV）+ 门控挂起的客户端验证真实 TCP 背压下导出
  可持续 12s 以上保持 `active_csv_exports=1`，释放后逐行等于该版种子；
  进程内测试 `test_slow_csv_export_stays_on_old_version_across_publish` 在 ASGI
  流尚未读完时发布 v2，再排空，断言整份 CSV 与 v1 种子逐行一致、头为 v1。

### 5.3 租约计数与安全撤下

- `Lease`（`request` / `report-query` / `csv-export` 三种 kind）在
  `Release.reader_count / export_count / leases` 上计数，线程锁保护；
  租约可重入关闭（幂等）。
- 撤下只在 `reader_count==0` 且非 current 时执行：关闭该代全部
  `Database`（含新一代 `_memory`）并 `rmtree` 快照目录；忙时返回 409 与计数，
  绝不中断在途读取。
- 因此“v2 已无人使用可释放、而 v1 的更早导出仍在读”被精确支持：v2 的快照与
  句柄先释放，v1 导出不受影响，读完后 v1 才可撤。

### 5.4 并发与可用性

- 发布串行化（`asyncio.Lock` + 状态锁），重复版本/并发发布安全；
- 发布期间的普通查询、健康检查、24 路并发报表全部 200 且行内恒等式
  `result==reading*coefficient` 成立（验收 `concurrent-queries-all-v3-consistent`）；
- 插件 `startup` 异常被记录但不拖垮 Datasette；所有管理错误返回结构化 JSON
  与正确状态码；流式响应开始后出错则按 ASGI 规范断连（无法再改状态码），
  而报表 SQL 失败发生在首批之前时返回 500 JSON。

---

## 6. 配置参考

插件配置写在 Datasette metadata/config 的 `plugins.metering_release`
（`datasette serve -m metadata.json` 或 `-c datasette.yaml`），环境变量覆盖：

| 配置键 | 环境变量 | 默认 | 说明 |
|--------|----------|------|------|
| `state_dir` | `METERING_STATE_DIR` | `./.metering-release` | 快照/日志/上传目录 |
| `admin_token` | `METERING_ADMIN_TOKEN` | `metering-admin-token` | 管理令牌 |
| `admin_enabled` | `METERING_ADMIN_ENABLED` | `true` | 设 `false` 关闭鉴权 |
| `initial_version` | `METERING_INITIAL_VERSION` | `v1` | 启动采纳的初始版本号 |
| `report_sql` | `METERING_REPORT_SQL` | 第 1 节的 JOIN | 跨库报表 SQL（别名 `readings`/`coefficients`） |
| `report_name` | `METERING_REPORT_NAME` | `calibration_report` | 报表名 |
| `pair.readings.table/columns/alias/database` | — | `readings / [point_id,reading] / readings / 自动` | 读数契约；`database` 指定 Datasette 库名 |
| `pair.coefficients.table/columns/alias/database` | — | `coefficients / [point_id,coefficient] / coefficients / 自动` | 系数契约 |

参考启动命令（与 `run_demo.sh` / `scenario_local.py` 一致）：

```bash
datasette serve \
  /data/readings.db /data/coefficients.db \
  --immutable /data/readings.db --immutable /data/coefficients.db \
  --crossdb --host 127.0.0.1 --port 8123 \
  --plugins-dir /workspace/metering-release/plugin
```

> 说明：`--immutable` 让 Datasette 以 `immutable=1` 打开原始只读库；插件启动后
> 实际服务的是 state 目录内的版本快照。是否加 `--crossdb` 只影响原生 `_memory`
> 跨库入口；插件报表端点自带 ATTACH，不依赖该开关。

---

## 7. 需求 → 证据映射

| 题面要求 | 实现 | 自动化证据 |
|----------|------|-----------|
| 一个 Datasette 进程发布两份只读库，库名/表地址/跨库入口不变 | 插件以 `--plugins-dir` 加载；注册表同名代换；原生表与 `_memory` 路由保留 | E2E `native-readings-*`、`native-coefficients-*`、`native-crossdb-query-200-and-v1`、`final-native-readings-header-v3`；pytest `test_native_table_and_crossdb_entry_keep_working_with_version_header` |
| 管理员提交一对准备好的文件 + 新版本号，在原进程启用 | `POST /-/metering/releases`（JSON 路径 / multipart）+ `metering_admin.py publish`；原子指针切换 | E2E `publish-v2-201/-header/-previous`、`publish-v3-201-while-b-open`；pytest `test_publish_v2_..._45`、`test_publish_multipart_upload`、CLI 手工冒烟 |
| 每条报告查询只用同一版数据+系数；16/45，混用 24/30 不出现 | 每请求 pin release；报表私有连接同时 ATTACH 该版两快照；CSV 单游标全程 | E2E `v1-point1-16`、`post-publish-v2-point1-45`、`post-publish-v3-point1-64`、`v1-csv-full-content`、`slow-a/b-full-content-*`（逐行比对种子）、`concurrent-queries-*`；pytest `test_slow_csv_export_stays_on_old_version_across_publish`、`test_report_csv_v1_matches_seed_exactly` |
| 发布成功后新请求必须用新版 | 提交后原子翻转 `current_version` 与注册表；新请求新 pin/新连接 | E2E `post-publish-v2-point1-45`、`post-publish-v3-point1-64`、`final-report-v3-64`；pytest `test_publish_v2_atomically_switches_pair_and_reports_45` |
| 读者能从查询/导出响应识别版本 | `X-Metering-Release`/指纹头、JSON `release_version`、HTML 徽标、CSV 头+文件名 | E2E 所有 `*-header-version`、`v1-json-body-version`；pytest `test_report_json_..._carries_version`、`test_html_report_shows_version_badge` |
| 任一文件打不开/缺表/缺列 → 明确失败，两库继续原版 | 发布前双文件备份+契约校验，失败不切指针、清暂存 | E2E 14 个 `reject-*`/`duplicate-*`/`publish-bad-token` 检查；pytest 三类参数化 `test_invalid_pairs_rejected_and_v1_kept`、`test_missing_file_and_missing_role_are_clear_failures`、`test_duplicate_version_conflicts` |
| 发布期间合法读取不中断/报错 | 校验与拷贝在线程池；切换为同步原子操作；读路径不受影响 | E2E 发布重叠期全部读检查与 24 路并发；pytest 全套 |
| 大 CSV 开头已发出、客户端慢读时，表头到末行同版；发布可在旧客户端未收完时生效 | CSV 单 pinned 游标 + 租约贯穿生成器；门控挂起客户端 + 400k 行真实背压实验 | E2E `slow-a-*`/`slow-b-*`（含 `slow-a/b-export-active-server-side`、`slow-a/b-full-content-*`）；pytest 流式钉住测试 |
| 同一旧导出未结束可再发下一版 | 多代 release 并存、各自租约/快照 | E2E 在 A(v1)、B(v2) 均持有时发布 v3（`publish-v3-201-while-b-open`） |
| 管理员知道哪些旧版可撤下；无人使用的旧库可释放；更早导出仍在读时也能释放中间版 | 租约计数 + `drainable` + `GET /releases` + `release`/`drain`；忙时 409；撤下关连接删目录 | E2E `status-v1/v2-busy-*`、`evict-busy-*`、`status-v2-drainable-after-b`、`evict-drained-v2-200`、`v2-snapshot-dir-removed`（A 仍读）、`evict-drained-v1-200`、`v1-snapshot-dir-removed`、幂等/404/当前保护；pytest `test_evict_lifecycle_and_current_protection`、`test_evict_busy_version_refused`、`test_leases_drain_after_*`、`test_idle_status_reports_zero_readers_excluding_self` |
| 磁盘同名文件被替换不影响在跑服务（题面前置问题） | 启动即把原始库复制为不可变版本快照，在线服务只认快照 | 架构 5.1；E2E 全程使用播种源文件但服务读 state 快照；发布流程本身即显式更正通道 |

---

## 8. 测试清单

**pytest（20 项，`tests/test_metering_release.py`，进程内 ASGI）**：
种子不变量、健康/当前、JSON/CSV/HTML 版本识别与精确内容、原生表与
`_memory` 跨库入口、令牌鉴权、JSON/multipart 发布、三类坏包参数化拒绝、
缺文件/缺角色、重复版本、**流式导出跨发布钉住**、租约排空回归、
撤下生命周期/当前保护/忙时拒绝、空闲计数不自爆、双 Datasette 实例管理器隔离。

**黑盒验收（70 项，`tools/acceptance.py`，对真实 uvicorn 进程）**：
基线 v1 报表 16 与全量 CSV 逐行比对、原生三入口与版本头、鉴权、
四类校验失败的错误码与“保持 v1”、重复版本、两个门控长导出（400k 行规模、
真实 TCP 背压）与 v2/v3 发布重叠、忙撤 409、B 读完精确 v2、
v2 在 A 仍读时撤下并删目录、A 读完精确 v1 后撤下、幂等/404/当前保护、
终态 v3=64、24 路并发一致性。

复现：

```bash
cd /workspace/metering-release && ./run_local.sh
# 仅 pytest：
/home/node/venv/bin/python -m pytest tests/ -q
# 仅重跑黑盒（需先有在跑服务与 manifest）：
/home/node/venv/bin/python tools/scenario_local.py
```

## 9. 设计边界与说明

- 插件只管理“一对只读库 + 报表 SQL”的版本化发布；不做写入、不修改两份业务库。
- 快照默认是源文件的完整副本（备份 API 一致性拷贝）；磁盘占用 ≈ 每版两份库大小，
  撤下版本即删除。需要长期保留多版时由管理员按 `drainable` 状态显式撤下。
- 版本号是管理员提供的字符串标签；内部另有单调 `sequence` 记录发布顺序。
- 鉴权为共享令牌（适合实验室内网/本机管理）；如需更强鉴权可在前置反向代理或
  Datasette actor/权限体系上叠加（插件路由同样经过 Datasette ASGI 栈）。
- 本交付与仓库中已有的 `inspection-merge/`（两站并库）、`wal_archive/`
  （WAL 归档/流式）是相互独立的任务交付物，互不依赖，也未改动 Datasette 源码。
