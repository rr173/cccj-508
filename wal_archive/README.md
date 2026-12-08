# datasette-wal-archive

离线归档回看插件：向运行中的 Datasette 提交一个 **SQLite 检查点主库** 与从该检查点
开始、属于同一 WAL 世代的 **原生 WAL**，即可按提交顺序列出检查点和每个完整提交，
并下载任一时刻无需 WAL 即可独立打开的完整数据库文件。

## 适用前提

- 调用者提供匹配且未经后续检查点覆盖的主库与 WAL（同一 WAL 世代）。
- 不收集运行中数据库的文件，也不跨 WAL 世代拼接。
- WAL 可能在最后一个帧中途截断，或在末次提交后留有完整但未提交的帧；这两种情况
  仍可归档，但只列出和还原 **完整提交**。

## 安装与配置

```bash
pip install -e wal_archive
```

通过 Datasette 插件配置或环境变量指定持久化目录（重启后归档仍在）：

```yaml
# metadata / config
plugins:
  wal_archive:
    root: /var/lib/datasette/wal-archive
    max_upload_bytes: 1073741824
```

环境变量（优先级更高）：

- `WAL_ARCHIVE_ROOT`：归档数据根目录，默认 `<工作目录>/wal_archive_data`
- `WAL_ARCHIVE_MAX_UPLOAD`：单个上传文件字节上限，默认 2 GiB

启动：

```bash
datasette --metadata config.yaml
# 或仅用环境变量
WAL_ARCHIVE_ROOT=/var/lib/datasette/wal-archive datasette
```

## 磁盘布局

```
<root>/
  <archive_id>/
    main.db            # 检查点主库的不可变副本（检查点下载直接流式发送）
    wal.bin            # 原生 WAL 不可变副本
    meta.json          # 归档描述（原子写入，含全部版本元数据）
    snapshots/         # 按需构建、下载完成即释放的临时快照
  .staging/            # 上传暂存，校验失败即清理
```

每个归档在任意时刻最多保留一个数据库大小的临时快照，因此额外磁盘占用约为
「主库 + WAL + 一个快照」，在主库远大于 WAL 的事故场景下低于主库大小的 4 倍。

## HTTP API

### 创建归档

```
POST /-/wal-archive/archives
Content-Type: multipart/form-data

parts:
  main       检查点主库文件（也接受 database / main_db / db 字段名）
  wal        原生 WAL 文件（也接受 wal_file / write_ahead_log）
  archive_id 可选，调用者指定的标识（安全路径段：字母数字、_ . -）
  label      可选说明
```

- 成功 `201`，返回归档描述（含全部版本）。
- 损坏/不匹配 `400`，冲突 `409`；失败不会产生可列出或下载的内容，也不影响已有归档。

### 列出归档

```
GET /-/wal-archive/archives
```

### 查看单个归档（含版本列表）

```
GET /-/wal-archive/archives/<archive_id>
GET /-/wal-archive/archives/<archive_id>/versions
```

版本 `seq=0` 为检查点，`seq=N` 为第 N 个完整提交，按提交顺序排列。

### 下载某点的完整数据库

```
GET /-/wal-archive/archives/<archive_id>/download/<seq>
```

返回 `application/vnd.sqlite3` 附件，包含该时刻的表结构、索引、行与 BLOB，
无 WAL 侧车文件也能独立打开；后来的提交不会改变早期版本的结果。

## 校验规则（坏归档明确报错）

- 坏魔数、截断的 WAL 文件头 → 拒绝
- WAL 页大小与主库不匹配 → 拒绝
- 任一 **完整帧** 的世代盐值标记或校验和不符 → 拒绝，即使损坏位于最后一次合法提交之后
- 无任何完整提交 → 拒绝
- 末尾不完整帧、完整但未提交帧 → 忽略，仅保留完整提交

校验和同时支持 WAL 魔数声明的大端/小端字序。

## 可靠性

- 元数据 `meta.json` 采用临时文件 + 原子替换 + 目录 fsync。
- 上传进入独立暂存目录，仅在整体校验通过后原子发布；任何失败都清理暂存。
- 重启时重新加载 `meta.json`，清理崩溃遗留的暂存目录与半成品快照。
- 同一归档的并发下载共享一次快照构建（每归档锁），检查点下载直接流式发送主库副本。
