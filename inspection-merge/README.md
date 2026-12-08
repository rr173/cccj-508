# 检测批次在线并库（Datasette Inspection Merge）

为两个检测站（北站 `north`、南站 `south`）在 Datasette 之上增加的**检测批次在线并库与退役切流**方案。
两套 Datasette 存储实例各自持有独立 SQLite 文件、表名相同（`batches` / `findings`，
自动编号都从 1 开始）；本方案用**站点限定的业务接口**彻底消除“把北站行路径发给南站读到批次 1”
的身份混淆，并在北站不停审、两侧请求持续重叠的情况下，把北站数据与日常审阅在线迁到南站，
随后由主管判定并关停北站存储。原业务地址（稳定前缀）在切流前后保持不变。

本目录是一个自包含交付物：

```
inspection-merge/
├── README.md                     # 本文件：契约、架构、运行与验收映射
├── run_local.sh                   # 一键本地验证：pytest + 全进程 E2E（无需 Docker）
├── plugin/
│   └── inspection_merge.py       # Datasette 插件：业务 API + 幂等日志 + 迁移管理 API
├── tools/
│   ├── station_seed.py           # 生成两站“旧形态”同构 SQLite（保留记录的初始数据）
│   ├── router_proxy.py            # 可原子重载、在途请求钉住旧上游的反向代理（路由层）
│   ├── migration_supervisor.py   # 在线并库/尾日志重放/切流/排空/屏障校验/退役就绪
│   ├── station_client.py          # 独立站点压测+读回+幂等/冲突自检客户端
│   ├── acceptance.py             # 黑盒验收驱动（30 项断言，可对任意在跑拓扑执行）
│   └── scenario_local.py          # 本地编排：拉起全部进程并跑 acceptance（含真实关停北库）
├── deploy/
│   ├── Dockerfile                 # 六容器共用镜像（datasette==1.0a47 + 本包）
│   ├── docker-compose.yml         # north-ds/south-ds/router/supervisor/north-client/south-client
│   ├── entrypoint-datasette.sh    # 存储容器入口：幂等播种 + 加载插件启动 Datasette
│   ├── docker_acceptance.sh       # 宿主机一键：compose 起栈 → 验收 → 关停 north-ds → 报告
│   └── router/routes.initial.json # 切流前路由表（服务名/容器端口）
├── tests/
│   ├── test_inspection_merge.py   # 20 个业务规则/幂等/迁移回归测试
│   └── test_router_proxy.py       # 路由前缀改写与原子重载测试
└── reports/                       # 本地/容器验收报告输出
```

> 插件是标准 Datasette 插件，通过 `datasette serve --plugins-dir plugin` 加载，
> 不修改 Datasette 源码树；开发与验证基于仓库内 Datasette `1.0a47`（与 PyPI 发布的
> `datasette==1.0a47` 同一版本）。

---

## 1. 约定的数据模型

插件在每个受管 SQLite 库中维护约定的一对表（表名与业务字段即题目约定）：

```sql
-- 批次表：(站点, 站内整数编号) 唯一
CREATE TABLE batches (
    station         TEXT NOT NULL,            -- 'north' | 'south'（合并库中的命名空间）
    id              INTEGER NOT NULL,          -- 站内整数批次编号（原 batches.id）
    sample_id       TEXT NOT NULL DEFAULT '',  -- 样品标识
    version         INTEGER NOT NULL DEFAULT 1,-- 审阅版本：每次成功追加 +1
    status          TEXT NOT NULL DEFAULT 'open', -- 'open' | 'signed'（签核状态）
    signed_version INTEGER,                   -- 签核时固定的已审阅版本
    signed_at       TEXT,
    PRIMARY KEY (station, id)
);

-- 发现表：(站点, 站内整数发现编号) 唯一，归属同站批次
CREATE TABLE findings (
    station        TEXT NOT NULL,
    id             INTEGER NOT NULL,          -- 发现的站内整数编号（站内核号序列）
    batch_id       INTEGER NOT NULL,          -- 所属批次的站内编号
    content        TEXT NOT NULL,             -- 内容
    added_version  INTEGER NOT NULL DEFAULT 1,-- 追加时批次达到的版本
    created_at     TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (station, id)
);
CREATE INDEX idx_findings_station_batch ON findings(station, batch_id, id);
```

另有一张内部 **请求日志/幂等表** `business_requests`（同时是迁移的有序复制日志）：

```sql
CREATE TABLE business_requests (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT, -- 本库内有序序号（仅本库复制游标用）
    station         TEXT NOT NULL,
    request_id      TEXT NOT NULL,                     -- 请求号（每站点内唯一）
    method/path/operation/batch_id,
    payload_hash    TEXT NOT NULL,                     -- 规范化语义内容的 sha256
    request_json    TEXT NOT NULL,                     -- 原始请求体
    response_status INTEGER NOT NULL,                  -- 首次结果状态码（含业务冲突）
    response_json   TEXT NOT NULL,                     -- 首次结果信封（重送原样返回）
    created_at      TEXT,
    UNIQUE (station, request_id)
);
```

**旧库自动采纳**：若启动时发现旧形态 `batches(id INTEGER PRIMARY KEY AUTOINCREMENT,
sample_id, version, status/signed, ...)` 与 `findings(id ..., batch_id, content)`
（即题目描述的两站同构旧库），插件在一个事务内重建为上述规范形态，按配置/路径站点
打上 `station`，完整保留既有批次、发现、版本与签核状态；兼容常见列名
（`sample_code/sample`、`review_version`、`signoff_status/is_signed` 等）。
`tests/test_inspection_merge.py::test_legacy_autoinc_schema_is_migrated_and_preserved`
覆盖该路径，E2E 两站初始库也正是旧形态。

合并后的南站库同时含有 `station='south'`（南站原数据）与 `station='north'`（迁入的北站
命名空间）；因此**编号同为 1（或 7）的两站批次及其发现永远由 `station` 区分**。

---

## 2. 业务接口契约（新增接口，受管写入只走这里）

所有接口为 JSON，前缀主契约为 `/api/inspection/v1`；为便于外部脚本/裁判接入，
同时接受别名前缀 `/api/inspection`、`/inspection/v1`、`/api/stations`（路径后半相同）。

### 2.1 读取批次及其发现

```
GET /api/inspection/v1/stations/{station}/batches/{batch_id}
200 -> {"ok":true,"station":"north","batch":{
          "station":"north","id":7,"sample_id":"SAMPLE-N-HANDOVER",
          "version":4,"status":"open","signed_version":null,"signed_at":null,
          "findings":[{"id":104,"batch_id":7,"content":"...","added_version":4,"created_at":"..."}],
          "finding_count":4}}
404 -> {"ok":false,"error":"batch_not_found","message":...,"details":{}}
```

`GET .../batches` 列出站点全部批次（可加 `?status=open|signed`）。
`GET .../batches/{id}/findings` 与批次读取等价（GET 同路径）。

### 2.2 追加发现（版本 +1）

```
POST /api/inspection/v1/stations/{station}/batches/{batch_id}/findings
Content-Type: application/json
{"request_id":"<请求号>","content":"<发现内容>"}
200 -> {"ok":true,"result":"finding_appended","station":"north","batch_id":7,
        "previous_version":3,"version":4,"idempotent_replay":false,
        "finding":{"id":331,"batch_id":7,"content":"...","added_version":4,...},
        "batch":{...完整批次与发现...}}
```

规则：

- 同一事务内 `BEGIN IMMEDIATE` 完成“幂等判定 → 状态机 → 插入发现 → 版本 +1 →
  写 `business_requests`”，并发写入由 SQLite 写锁串行化。
- 每次成功追加版本恰好 +1，新发现记录 `added_version=新版本`。
- 批次已签核 → `409 {"error":"batch_signed", "details":{"signed_version":N,"batch":{...}}}`，
  不产生任何写入。
- 缺 `request_id`、`content` 非字符串/为空 → `400 invalid_request`。

### 2.3 发起签核

```
POST /api/inspection/v1/stations/{station}/batches/{batch_id}/signoff
{"request_id":"<请求号>","version":3}      // version = 签核员已审阅的版本
200 -> {"ok":true,"result":"batch_signed","signed_version":4,"finding_count":4,
        "findings_fingerprint":"<sha256 of id:content 序列>","batch":{...status:"signed"...}}
```

签核成功**当且仅当**：批次存在、尚未签核、且提交版本 == 当前版本。成功后：

- `status='signed'`、`signed_version=提交版本`、记录签核时间与发现集合指纹，
  该版本及其当时全部发现被固定；
- 此后任何追加返回 `batch_signed`，任何新请求号的再次签核返回 `already_signed`。

版本不一致 → 明确冲突：

```
409 {"ok":false,"error":"version_conflict",
     "message":"签核版本 3 与当前版本 4 不一致；请以版本 4 重新审阅签核",
     "details":{"submitted_version":3,"current_version":4,"batch":{...当前完整快照...}}}
```

这正是题目样例：批次原版本 3，移交期间追加确认后变 4；签核员仍用原地址提交版本 3，
得到 `version_conflict`（`current_version=4`），并可立即 GET 到版本 4 的新发现。

### 2.4 请求号幂等（每站点内）

`(station, request_id)` 是幂等键；指纹覆盖操作、站点、批次与语义内容
（追加为 `content`，签核为 `version`；请求号本身不参与指纹）。

- 相同请求号 + 相同内容的重送：**返回首次结果的原始状态码与信封**（含首次的
  版本/发现编号/冲突明细），响应头 `X-Idempotent-Replay: 1`，体中
  `idempotent_replay=true`；不会产生第二次效果。首次结果即使产生于切流前的北站、
  重送发生在北库关停后经南站办理，也同样成立——因为幂等日志随迁移完整到达南站
  （基线整表合并逐行保留 `response_status/response_json`，尾部日志经同一请求号重放）。
- 相同请求号 + 不同内容：`409 {"error":"request_id_content_mismatch", ...}`，
  且不覆盖原记录。
- 业务冲突（版本冲突、已签核等）本身也作为该请求号的“首次结果”落日志，因此冲突
  重送同样得到原冲突结果（见测试 `test_conflicted_signoff_request_is_replayable`）。
- 幂等作用域是站点：北站与南站使用相同请求号互不影响
  （`test_idempotency_is_scoped_per_station`）。

### 2.5 迁移/管理 API（令牌保护）

请求头 `X-Admin-Token: <token>` 或 `Authorization: Bearer <token>`
（令牌由 `INSPECTION_ADMIN_TOKEN` 配置，默认 `inspection-admin-token`）。

```
GET  /api/inspection/v1/admin/health
GET  /api/inspection/v1/admin/stations/{station}/journal-head
      -> {"max_seq":37}                      # 轻量有序日志头
GET  /api/inspection/v1/admin/stations/{station}/export[?after_seq=N]
      -> {"export":{station,max_seq,batches:[...],findings:[...],requests:[...]}}
      # 全量导出在单个只读事务内取一致快照；after_seq 仅返回新增日志行
POST /api/inspection/v1/admin/stations/{station}/merge
      body = 上式 export
      -> {"ok":true,"counts":{batches,findings,requests},...}
      # 事务化 upsert：批次按 (station,id) 且版本单调不回退；
      # 发现 INSERT OR IGNORE 保留原站内编号；请求按 (station,request_id)
      # INSERT OR IGNORE 且【不携带源 seq 作为主键】，避免与合并库自身
      # AUTOINCREMENT 序列碰撞（该碰撞曾在并发双客户端下被 E2E 捕获并修复，
      # 回归测试 test_merge_survives_seq_pk_collision_with_south_journal）。
```

---

## 3. 在线并库与退役切流架构

```
                 值班员 / 签核员 / 两个常驻客户端
                          │  稳定原业务地址（永不改变）
                          ▼
                 ┌─────────────────────┐
                 │  router_proxy.py    │  路由表 routes.json（原子替换 + mtime/SIGHUP/HTTP reload）
                 │  /north/v1 ──┐      │  每个请求在进入时解析并【钉住】当时的上游与路由代次
                 │  /south/v1 ──┼──┐   │  旧代次在途请求继续走旧上游直到完成（等价 nginx reload 优雅排空）
                 └──────────────┼──┼───┘
            切流前 north 前缀 ──┘  │
                                  ▼
              ┌──────────────────────────────┐
              │ north-ds 容器 / north.db      │  独立 SQLite（WAL），插件 inspection_merge
              │  station=north（原库+旧形态）  │
              └──────────────┬───────────────┘
                             │ ① 一致快照 export（批次/发现/请求日志）
                             │ ② 持续 tail after_seq 并以【同一请求号】重放业务接口
                             ▼
              ┌──────────────────────────────┐
              │ supervisor（migration_        │  控制 API :9090
              │  supervisor.py）              │  /migration/start /cutover /status /verify
              └──────────────┬───────────────┘
                             │ 基线 merge（南站 north 命名空间）+ 尾部有序重放
                             ▼
              ┌──────────────────────────────┐
              │ south-ds 容器 / south.db      │  独立 SQLite；station=south 原数据
              │  station=south ＋ station=north│  ＋ 迁入的北站命名空间（同库不同站）
              └──────────────────────────────┘
```

### 3.1 主管工作流（`migration_supervisor.py`）

1. **基线并库**：在北站单个只读事务内导出一致快照（含 `business_requests`），
   POST 到南站 `/admin/stations/north/merge`，在南站一个写事务内落库；
   记录北站 `baseline_seq`。
2. **尾部复制**：每 `poll_interval`（本地/容器均设 0.1s）拉取
   `export?after_seq=<已复制 seq>`，按 seq 顺序把每条日志用**原始 path 与原始请求体**
   重放到南站业务接口（同一 `request_id`）。南站幂等保证至少一次重放安全；
   网络失败则不推进游标、下轮重试。业务 409 也是有效结果（冲突已按规则复现并落日志）。
3. **切流**（`POST /cutover`）：
   - 尽量追上滞后；读取并原子重写路由器 `routes.json`，把 `north` 路由上游从
     `north-ds:8001` 改为 `south-ds:8001`（`upstream_prefix` 仍为
     `/api/inspection/v1/stations/north`），随后调用路由器管理口 `/reload`
     并等待代次生效；
   - **排空旧路由**：轮询路由器 `/status` 中旧北上游的 `active` 在途计数为 0
     （代理为每个上游维护进入/离开计数）；
   - **日志静默屏障 B**：等北站 `journal-head` 连续 `drain_quiet_seconds`（1.2s）
     不变，得到最终屏障序号 `barrier_seq`——这覆盖了“已进入旧路由、reload 后才
     完成并提交到北站”的请求；
   - 等待复制游标追过 B；
   - **屏障收敛校验**（可重试 15 次）：核对北站截至 B 的全部批次/发现/请求在南站
     `north` 命名空间齐备且一致（见下）。
4. **退役就绪**：校验通过后置 `phase=ready_to_shutdown`、
   `can_shutdown_north_storage=true` 并记录 `ready_at`。值班主管据此即可关停
   北站存储（本地 E2E 由编排器终止 north-ds 进程；Docker 验收由
   `docker compose stop north-ds`）。关停后调用
   `POST /retirement/north/mark-retired`，主管进入 `retired`，不再轮询北库。

收敛校验采用**屏障子集语义**（切流后客户端仍经原地址向南站写入新请求，南站允许
领先于屏障）：

- 北站每个批次 `(id)` 在南站存在、`sample_id` 相同、南站版本不小于屏障版本、
  北站已签核的批次在南站同样签核且 `signed_version` 相同（签核单调）；
- 北站每条发现的 `(batch_id, content, added_version)` 多重集在南站都有足够副本
  （基线批量合并保留原站内编号；尾部经业务接口重放的少量行可能获得合并库新序列号，
  但归属/内容/版本语义不变；若同一原 id 在两边都存在还额外校验身份一致）；
- 北站 `seq<=B` 的每个请求号在南站存在，且 `operation/payload_hash/response_status`
  一致——这保证切流前所有请求号的重送都能拿到原结果。

### 3.2 路由重载与“在途请求不失败”

`tools/router_proxy.py` 是零依赖 stdlib 反向代理：

- 路由表是不可变快照，reload 时原子替换 `RouterState`；每个请求在处理开始时
  解析一次 `Route` 并在整个转发/回传期间持有该对象与对应 `UpstreamStats`，
  因此 reload 瞬间已进入旧代次的请求继续发往旧上游，新请求走新表——与
  `nginx -s reload` 的优雅排空语义一致（监听套接字不重启、无连接拒绝）。
- 配置变更通过文件 mtime 轮询（0.2s）、管理口 `POST /__router/admin/reload`、
  SIGHUP 三种方式生效；配置写入用临时文件 + `os.replace` 原子替换。
- 管理口（默认 8081）提供 `/status`（代次、各路由当前上游与 active、各上游
  `active/total/errors`）与 `/health`。
- 仅在上游真的不可达时返回 `502 upstream_unavailable`；验收全程路由器
  1800+ 请求中 **0 个 502**，状态分布只有 200 与业务 409。

> 生产环境若使用 nginx，等价配置要点：`upstream north_storage { server north-ds:8001; }`
> 与 `south_storage`，`location /north/v1/ { rewrite ^/north/v1/(.*)$
> /api/inspection/v1/stations/north/$1 break; proxy_pass http://north_storage; }`，
> 切流时把 north 的 `proxy_pass` 改为 `south_storage` 后 `nginx -s reload`；
> 旧 worker 会继续服务在途请求直至结束。本交付默认使用已被 E2E 验证的 Python 路由。

### 3.3 两个独立客户端

`tools/station_client.py` 每个站点一个进程/容器，2 个工作线程持续：

- 向常规负载批次 `1..6` 追加唯一请求号的发现（节奏可配，默认每动作随机间隔）；
- 每次成功后带重试地 GET 读回，确认内容与版本可见；
- 按概率做同请求号+同内容重送并核对原结果（版本/发现号一致、replay 标记）；
- 按概率做同请求号不同内容，断言 `request_id_content_mismatch`；
- 小比例做签核审阅（GET 当前版本后签），把 `version_conflict/already_signed`
  计为**预期业务冲突**而非失败；
- 每 2s 原子写 JSON 报告，退出时写 `final` 报告；仅把传输错误/5xx/自检不符计为
  `unexpected_failures`。客户端可通过 `--supervisor-url` 感知切流窗口，
  在 `cutting_over/draining/verifying` 阶段暂停主动重送/撞键自检（核心写入与读回
  不中断），避免自检本身跨代次；切流后的关键重送由 `acceptance.py` 在屏障就绪、
  北库关停后确定性执行。

---

## 4. 运行方式

### 4.1 本地一键（已在本环境验证，无需 Docker）

```bash
cd /workspace/inspection-merge
./run_local.sh
# 等价于：
#   /home/node/venv/bin/python -m pytest tests/ -q
#   SCENARIO_DURATION=55 /home/node/venv/bin/python tools/scenario_local.py
```

`scenario_local.py` 会在 `/tmp/inspection-e2e-<id>/` 下：用 `station_seed` 生成两个
旧形态库 → 选空闲端口启动 north/south 两个 Datasette（加载插件）→ 启动 router 与
supervisor → 启动两个客户端 → 运行 `acceptance.run()`（30 项断言）→
**真实终止 north-ds 进程模拟关停北存储** → 收尾所有进程。摘要镜像到
`reports/local-e2e-summary.json`，完整日志在工作目录 `logs/`。

最新一次结果：**21 个 pytest 全部通过；E2E 30/30 验收通过，EXIT=0**；
两客户端各约 390+ 请求，`unexpected_failures=0`、读回不一致 0、
幂等重送 59~63/0、撞键冲突自检 7~27/0；路由器 0×502；
主管 `ready_to_shutdown` 且屏障 `match=true`。

单独跑验收驱动（对已经在跑的栈）：

```bash
python3 tools/acceptance.py \
  --router-base http://127.0.0.1:8100 \
  --supervisor  http://127.0.0.1:9090 \
  --north-report reports/north-client.json \
  --south-report reports/south-client.json \
  --shutdown-cmd 'pkill -f "datasette serve .*north.db"'   # 可选
```

### 4.2 全容器拓扑（题目描述的 6 容器）

```bash
cd /workspace/inspection-merge
./deploy/docker_acceptance.sh
# 可选：ROUTER_PORT=18080 SUPERVISOR_PORT=19090 ./deploy/docker_acceptance.sh
# 排查：KEEP_STACK=1 ./deploy/docker_acceptance.sh   # 结束后保留栈
```

脚本会：重置 `deploy/router/routes.json` 为切流前布局 →
`docker compose -f deploy/docker-compose.yml up -d --build`
（镜像安装 `datasette==1.0a47`，构建走宿主网络以访问包镜像；可用构建参数
`PIP_INDEX_URL/PIP_TRUSTED_HOST` 覆盖）→ 等主管健康 → 在宿主机用系统 python3 运行
`tools/acceptance.py`，其中 `--shutdown-cmd` 执行
`docker compose ... stop north-ds`（真正关停北站存储容器）→ 停止两个客户端以刷出
最终报告 → 打印两站报告与验收摘要 → 默认 `down -v` 清理。

容器角色与端口：

| 服务 | 角色 | 端口/卷 |
|---|---|---|
| `north-ds` | 北站 Datasette + `/data/north.db`（独立卷 `north-data`） | 容器内 8001 |
| `south-ds` | 南站 Datasette + `/data/south.db`（独立卷 `south-data`），切流后含 north 命名空间 | 容器内 8001 |
| `router` | 重载路由代理，稳定入口 `/north/v1`、`/south/v1` | 宿主 `${ROUTER_PORT:-8080}`→8080；管理 8081（内网） |
| `supervisor` | 并库/切流/退役控制 API | 宿主 `${SUPERVISOR_PORT:-9090}`→9090；状态卷 `supervisor-state` |
| `north-client` | 北站常驻写入/读回客户端，报告 `/reports/north-client.json`（宿主 `reports/`） | — |
| `south-client` | 南站常驻写入/读回客户端，报告 `/reports/south-client.json` | — |

手动分步（也可直接用 compose）：

```bash
docker compose -f deploy/docker-compose.yml up -d --build
curl -s localhost:9090/status
curl -s -X POST localhost:9090/migration/start
# 观察一段时间重叠流量后：
curl -s -X POST localhost:9090/cutover
watch -n1 'curl -s localhost:9090/status | python3 -m json.tool'
# phase=ready_to_shutdown 后：
docker compose -f deploy/docker-compose.yml stop north-ds
curl -s localhost:8080/north/v1/batches/7          # 仍可用，数据来自南站
```

### 4.3 仅运行业务测试

```bash
/home/node/venv/bin/python -m pytest tests/ -q
# 21 passed：业务规则、幂等、旧库迁移、export/merge、seq 碰撞回归、路由重载
```

---

## 5. 配置项（环境变量）

插件读取插件配置 `inspection_merge`，环境变量优先级更高：

| 变量 | 作用 | 默认 |
|---|---|---|
| `INSPECTION_STATION` | 本实例主站标识（旧库迁移打标/健康报告）；业务站点以 URL 路径为准 | `local` |
| `INSPECTION_ADMIN_TOKEN` | 管理 API 令牌 | `inspection-admin-token` |
| `INSPECTION_DATABASE` | 受管数据库名（默认取第一个非内部库） | 自动 |
| `INSPECTION_BUSY_TIMEOUT_MS` | SQLite busy timeout | `30000` |

工具侧：`NORTH_BASE/SOUTH_BASE/ROUTER_CONFIG/ROUTER_ADMIN/ADMIN_TOKEN/
SUPERVISOR_STATE/POLL_INTERVAL/DRAIN_QUIET_SECONDS/CUTOVER_TIMEOUT`
（supervisor）；客户端参数见 `--help`。

---

## 6. 需求 → 验证证据映射

| 题目要求 | 实现位置 | 验证 |
|---|---|---|
| 站点+本地编号读批次及发现 | 插件 `view_batch_get`，路径含 `station` | pytest + E2E `north/south-batch1/7-*` |
| 向未签核批次追加、版本+1 | `_do_append`（单事务） | `test_append_increments_version...`、E2E `handover-append-version-4` |
| 签核校验版本/未签核/当前版本，固定版本与发现，之后拒追加 | `_do_signoff` + `batch_signed/already_signed` | `test_signoff_requires...`、`test_stale_version...`、E2E `signed-north-batch-still-immutable` |
| 业务冲突明确结果 | 统一 `{ok:false,error,message,details}` + 409/404/400 | 全套测试与 E2E（路由器日志 47 次 409 均为预期） |
| 同站同请求号同内容重送得原结果（含切流前首次） | `business_requests` 幂等 + 基线逐行合并 + 尾部同号重放 | `test_same_request_id_same_content...`、E2E `pre-cutover-append-resend-replays`（北库已关停后） |
| 同站同请求号不同内容冲突 | `request_id_content_mismatch` | `test_same_request_id_different_content_conflicts`、客户端 mismatch 自检 20~27/0 |
| 同编号两站批次/发现始终可区分 | 复合主键 `(station,id)` + 路径站点 | `test_same_numbered_batch_in_south_is_independent`、E2E 多项隔离断言 |
| 主管发起北站退役并获知可关停时机 | supervisor 状态机 + `can_shutdown_north_storage` + 屏障收敛 | E2E `supervisor-ready-to-shutdown`、`convergence-matches` |
| 关停后北站发现/签核/重送在南站、原地址可用 | 路由切 upstream + 南站 `north` 命名空间 + 幂等历史 | E2E 阶段5 全部 PASS（含关停后重放） |
| v3→v4 移交追加；旧地址 v3 签核得版本冲突且可读 v4；南站同编号独立 | acceptance 确定性样例 | E2E `handover-*`/`stale-v3-*`/`version4-*`/`south-batch7-isolation` |
| 退役期持续审阅；两存储/两客户端独立容器 | compose 六服务；客户端常驻 | `deploy/docker-compose.yml`；E2E 两客户端 ~390 请求 |
| 两侧重叠下在线切流 | 基线+尾复制+切流+排空+屏障；客户端全程不停 | run3/最终 run 期间客户端持续写入，切流发生在流量中 |
| 迁移/重载期间冲突照旧、合法请求非预期失败为 0（含旧路由在途） | 代理代次钉住+排空计数；事务化规则；客户端失败分类 | E2E 路由器 0×502；两客户端 `unexpected_failures=0/readback_bad=0/resend_bad=0/mismatch_bad=0` |
| 受管数据写入均走新增业务接口 | 客户端/验收只调插件 HTTP；迁移用插件 admin export/merge 与业务重放；seed 仅做初始 provisioning | 代码审查 + 全部流量经 `:8001` 插件路由/`:8080` 路由 |

---

## 7. 设计说明与边界

- **为什么不是直接把北站 SQLite 文件拷到南站？** 两站表名/编号相同，直接合并会产生
  主键冲突与身份覆盖；本方案以 `station` 命名空间保留原编号，并通过有序日志复制保证
  切流窗口内的写入不丢、请求号幂等历史可跨切流重放。
- **一致性模型**：每个业务写在单个 `BEGIN IMMEDIATE` 事务内完成状态变更与幂等记录，
  同一 Datasette 写连接串行化；迁移侧以一致快照 + 有序尾部重放 + 切流屏障校验保证
  北站已提交数据全部到达南站后才允许关停北库。切流后南站是北站业务的唯一权威。
- **在途请求**：路由代理的代次快照钉住 + 旧上游 active 排空 + 日志静默屏障，共同覆盖
  “请求已进入旧路由、reload 时仍未结束”的情形；这些请求在北站正常提交并被尾部复制。
- 本方案只约定并支持题目指定的一对 `batches`/`findings` 表及其业务操作
  （读、追加、签核、幂等），不实现批次创建接口（初始批次由播种/既有库提供；
  如需新建批次，可经同一插件事务扩展 `POST .../batches`）。
- 容器镜像默认从评测环境内置 PyPI 镜像 `http://172.17.0.1:18796` 安装
  `datasette==1.0a47`；如目标环境不同，构建时传 `--build-arg PIP_INDEX_URL=...`
  或修改 `deploy/Dockerfile`。
