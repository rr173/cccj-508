# 离线归档回看 —— 交付说明入口

本任务为 Datasette 增加 **离线 SQLite WAL 归档回看** 能力。完整实现、契约与
验证都在 [`wal_archive/`](wal_archive/) 与配套测试中：

- `wal_archive/wal.py` — 原生 WAL 二进制格式处理：文件头/帧校验（魔数、世代盐值、
  运行校验和，支持大端/小端字序）、提交点识别、按页重建任意提交时刻的独立数据库。
- `wal_archive/multipart_stream.py` — 流式 `multipart/form-data` 解析，上传直接落盘到
  暂存目录，带边界近邻字节防护与任意 chunk 切分健壮性。
- `wal_archive/store.py` — 持久化归档存储：暂存→整体校验→原子发布，`meta.json`
  描述符原子写，临时快照按引用计数构建/释放，重启后重新加载并回收遗留文件。
- `wal_archive/plugin.py` — Datasette 插件（entry point `wal_archive`）：HTTP 路由、
  上传校验、版本列举、独立文件下载（流式发送，结束即释放快照）。
- `wal_archive/README.md` — 安装、配置、磁盘布局、HTTP API 与校验规则的完整文档。
- `tests/test_wal_archive.py` — 34 项测试（WAL 格式、损坏拒绝、存储持久化、HTTP、
  并发、磁盘预算、页大小、大端校验和）。
- `tests/test_wal_multipart.py` — 14 项 multipart 解析单元测试（含随机切分 fuzz、
  边界近邻字节、截断与错误 content-type）。
- `tests/wal_archive_data/` — 真实 libsqlite 生成的检查点/WAL 夹具，以及损坏/截断/
  大端合成工具。
- `scripts/wal_smoke.py`、`wal_e2e_server.py`、`wal_disk_peak.py` — 冒烟、真实
  uvicorn 服务端到端（含重启）、256 MiB 规模磁盘峰值实测脚本。

## HTTP 契约

| 方法 & 路径 | 作用 |
| --- | --- |
| `POST /-/wal-archive/archives` | multipart 上传 `main` + `wal`（可选 `archive_id`、`label`），成功 201，损坏 400，冲突 409 |
| `GET /-/wal-archive/archives` | 列出全部归档 |
| `GET /-/wal-archive/archives/<id>` | 单个归档描述（含全部版本） |
| `GET /-/wal-archive/archives/<id>/versions` | 按提交顺序列出检查点（seq=0）与各完整提交 |
| `GET /-/wal-archive/archives/<id>/download/<seq>` | 下载该时刻无需 WAL 的完整 SQLite 文件 |

## 需求 → 证据映射

| 需求 | 实现位置 | 测试证据 |
| --- | --- | --- |
| 接收检查点主库 + 同世代原生 WAL，不收集运行库、不跨世代拼接 | `plugin.view_create_archive`、`store.commit_staging` | `test_upload_list_and_describe` |
| 按归档标识列出检查点与各完整提交、按序任选 | `store` 版本元数据、`view_list_versions` | `test_scan_reports_all_commits`、`test_upload_list_and_describe` |
| 下载无需 WAL 的完整状态（表结构/索引/行/BLOB） | `wal.build_snapshot` | `test_download_every_version_is_self_contained`（integrity_check + 索引 + BLOB） |
| 后来的提交不改变早期版本结果 | 不可变输入 + 按提交帧重建 | `test_later_commits_cannot_change_early_download`、确定性快照实验 |
| 重启后仍可列出/下载，不依赖原机在线 | 持久化 `meta.json` + 输入副本 | `test_restart_retains_archive_and_downloads`、`wal_e2e_server.py` |
| 末帧中途结束 / 末次提交后有未提交完整帧：可归档但只列完整提交 | `scan_wal` 只计完整帧与提交标记 | `test_truncated_final_frame_is_ignored`、`test_trailing_uncommitted_frames_ignored`、`test_truncated_wal_archives_only_complete_commits` |
| 坏魔数/截断 WAL 头/页大小不符 → 坏归档报错 | `wal.scan_wal`、`read_main_page_size` | `test_bad_magic_rejected`、`test_truncated_header_rejected`、`test_page_size_mismatch_rejected` |
| 任一完整帧世代标记或校验不符即报错，即使在末次合法提交之后 | 全帧盐值 + 校验和验证 | `test_salt_mismatch_rejected_even_on_first_frame`、`test_checksum_*`、`test_corruption_after_last_commit_still_fails`、`test_checksum_failure_after_last_commit_still_fails` |
| 坏归档不留可列/可下载版本、不影响已有归档、同进程可继续处理合法归档 | 暂存隔离 + 失败即清理 + 发布原子性 | `test_store_rejects_corrupt_and_keeps_prior_archive`、`test_bad_uploads_are_rejected_over_http` |
| 256 MiB 主库 + 32 小提交（WAL ≤ 4 MiB），每点可用，两路下载并发正确 | 引用计数临时快照 + 检查点直传 | `test_concurrent_checkpoint_and_commit_downloads`、`test_disk_peak_under_four_times_main_size`、`wal_disk_peak.py`（实测峰值 ≈ 2.0x < 4x） |

## 快速验证

```bash
# 单元 + 集成测试（48 项）
python -m pytest tests/test_wal_archive.py tests/test_wal_multipart.py -q

# 真实 uvicorn 服务端到端（上传、并发下载、重启持久化）
python -I scripts/wal_e2e_server.py

# 256 MiB 规模磁盘峰值实测（峰值约为主库 2 倍，远低于 4 倍预算）
python -I scripts/wal_disk_peak.py
```

最近一次本地证据：`48 passed`，lint `All checks passed!`，e2e 输出 `E2E OK`，
磁盘峰值脚本输出 `PEAK OK`（peak/main ≈ 2.001x）。
