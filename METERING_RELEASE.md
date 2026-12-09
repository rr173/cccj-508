# 计量实验室双库在线更正发布 —— 交付说明入口

本任务的完整实现、契约与验证都在 **[`metering-release/`](metering-release/)** 目录：

- `metering-release/plugin/metering_release.py` —— Datasette 插件：一对只读 SQLite
  库（读数 + 校准系数）的版本化快照发布、发布前表/列契约校验（全或无）、
  进程内原子切换、**每请求/每 CSV 导出钉住同一版**（contextvar 钉选 +
  代换 `Database` 代 + 私有 ATTACH 连接与单游标流）、租约计数与排空/撤下、
  `X-Metering-Release` 版本头与 JSON/HTML/CSV 版本标识、管理员 HTTP API。
- `metering-release/tools/` —— 播种工具（题面 8/2→16、15/3→45、16/4→64 与
  缺表/缺列/非 SQLite 坏包）、管理员 CLI（`status/publish/release/drain`）、
  70 项黑盒验收（含 400k 行门控慢导出与多版重叠撤下）、本地真实进程编排。
- `metering-release/tests/` —— 20 个进程内 pytest（含流式导出跨发布钉住、
  租约排空、坏包全或无、撤下生命周期）。
- `metering-release/README.md` —— 完整 API 契约、架构机制、配置与
  需求→证据映射。

快速验证（本容器内已执行通过）：

```bash
cd /workspace/metering-release
./run_local.sh        # 20 passed + 70/70 E2E 验收，退出码 0
./run_demo.sh         # 可选：播种题面数据并在 :8123 前台启动演示服务
```

最新证据：`metering-release/reports/local-e2e-summary.json`
（`ok=true, 70/70, failures=[]`；pytest `20 passed`）。

关键不变量已被自动化覆盖：测点 1 两版分别为 `8×2=16` 与 `15×3=45`（第三版
`16×4=64`），混用的 `24/30` 不可能产生；坏文件/缺表/缺列发布被拒且两在线库
保持原版；慢 CSV 导出从表头到末行同版且可跨越两次发布；旧导出未结束时可继续
发新版；无人使用的旧版可撤下并释放快照，而更早版本的导出仍在读时中间版也能
先释放。
