# 检测批次在线并库 —— 交付说明入口

本任务的完整实现、契约与验证都在 **[`inspection-merge/`](inspection-merge/)** 目录：

- `inspection-merge/plugin/inspection_merge.py` —— Datasette 插件：站点限定的批次/发现
  业务接口、版本与签核规则、每站点请求号幂等、迁移导出/合并管理接口、旧同构库自动采纳。
- `inspection-merge/tools/` —— 在线并库主管（`migration_supervisor.py`）、可原子重载且
  在途请求钉住旧上游的路由（`router_proxy.py`）、两站常驻客户端（`station_client.py`）、
  30 项黑盒验收（`acceptance.py`）、本地全进程编排（`scenario_local.py`）、播种工具。
- `inspection-merge/deploy/` —— 六容器 Docker Compose 拓扑与一键验收脚本
  `docker_acceptance.sh`。
- `inspection-merge/tests/` —— 21 个自动化测试（业务规则/幂等/旧库迁移/合并碰撞/路由重载）。
- `inspection-merge/README.md` —— 完整 API 契约、切流协议、运行方式与需求→证据映射。

快速验证（本容器内已执行通过）：

```bash
cd /workspace/inspection-merge
./run_local.sh                 # 21 pytest + 30/30 E2E 验收，两客户端零非预期失败
# 或全容器：
./deploy/docker_acceptance.sh  # docker compose 起六容器并完成在线切流/关停北站
```

最新本地 E2E 证据：`inspection-merge/reports/local-e2e-summary.json`（`ok=true, 30/30`）。
