# Muteki v0.5.5 修复说明

这是一个基于 **Muteki v0.5.5 原版源码** 的私人修复发布包。`patches/` 中提供按故障主题拆分的 `git format-patch` 文件；`overlay/` 中提供修复后的最终源码文件，便于直接对照或覆盖。

本仓库不复制整个上游项目，基线为官方 `FishCodeTech/muteki` 的 `v0.5.5`。发布包与 `overlay/` 合计不到 2 MB。

仓库不包含 `.env`、API Key、登录密码、凭据、运行数据、任务附件或大体积二进制。

## 修复清单

### 1. 已结束的继续任务无法停止

- 提交：`fix(runs): allow stopping already-finished continuation runs`
- 文件：`crates/server/src/runs/container_exec.rs`
- 问题：继续做题后，任务已结束但执行 generation 已变化，停止/删除返回 `Run execution generation changed before stop`。
- 修复：持久化记录已经是 `running=false` 时，不再因 generation 不一致拒绝停止。

### 2. 费用覆盖未知导致整个任务挂起

- 提交：`fix(ctf): do not stall when cost coverage is unknown`
- 文件：`crates/server/src/runs/ctf/coordinator.rs`
- 问题：invocation 费用账本无法证明完整覆盖时，coordinator 直接 `continue`，随后调度循环不再启动模型。
- 修复：保留覆盖告警和状态记录，但不再用 `continue` 永久阻塞后续模型调用。
- 注意：这只解除费用账本不确定造成的挂起；真正的 API 余额不足 `402 Insufficient Balance` 仍是上游拒绝，需要充值或换 Key。

### 3. 打开 run 页面后 Web RSS 持续暴涨

- 提交：`fix(usage): stop run-page RSS explosion from pricing cache rebuilds`
- 文件：
  - `crates/server/src/pricing_read.rs`
  - `crates/server/src/store.rs`
  - `crates/server/src/compat.rs`
  - `crates/server/src/operations_api/workbench_dispatch.rs`
- 根因：run 页面会调用三种 `/api/usage`。后端每次调用都把约 10.6 MB 的 `pricing_live_cache` 先解析成完整 `serde_json::Value` 树，再生成价格 `BTreeMap`，即使内存缓存仍然有效也会重复解析；价格源超时时还会阻塞约 10 秒并整份重写快照。
- 修复：
  1. 有效缓存直接返回，不再在请求线程重建价格树。
  2. 过期价格在后台单任务刷新；失败时只更新时间戳和错误字段。
  3. 缓存改成紧凑的定长价格结构，并把文档直接解析到该结构，避免中间 `Value` 树。
  4. usage JSON 先序列化，再调用 `malloc_trim(0)` 归还 glibc 空闲页。
- 实测：原版打开 `run-0013` 约 10 秒涨到 1.09 GiB；修复后实际页面约 175–195 MiB 并保持稳定。冷启动 `/api/usage` 从约 10.9 秒降到约 0.25 秒。

### 4. 单题并发上限固定为 3

- 提交：`feat(ctf): raise automatic per-task concurrency cap from 3 to 4`
- 文件：
  - `crates/server/src/runs/launch_config.rs`
  - `apps/frontend/components/worker-settings/SchedulingSection.tsx`
- 问题：后端把每个 CTF run 的 `max_workers` 硬钳到 3，前端也显示同一常量，所以即使执行节点配额提高，单题仍只能跑 3 个 Worker。
- 修复：前后端统一上调到 4。是否真正启动 4 个由单独保存的执行节点上限和 Worker 配额决定。
- 生产运行值参考：节点 `4 Worker / 4 任务`，Worker `1280m`、`2 CPU`、`2048 PID`、`64m` 输出、`8g` 磁盘。

### 5. Writeup 生成卡在流式正文，或直接报缺少命令

- 提交：`fix(writeup): finish Pi writeups reliably under streaming load`
- 文件：
  - `crates/server/src/runs/followup.rs`
  - `crates/server/src/runs/followup/transport.rs`
- 代码修复：把 Pi 的文本增量合并后批量落库，并在投影事件前释放 run 删除锁，避免逐 token 反复重写整份答案及事件导致的写放大和锁阻塞。
- 容器运行时还缺三项，代码提交无法代替：
  1. `muteki-web` 内有 `/usr/local/bin/pi` 包装器。
  2. Pi 包内必须有 `jiti 2.7.0`。
  3. 默认 Skills 使用的 `file`、`strings`、`xxd`、`exiftool`、`ffmpeg`、`ffprobe`、`binwalk`、`ruby`、`zsteg` 必须安装在 Web 容器内。
- 实测：`run-0015「绡锁」`成功生成并写回 32,504 字符 AI Writeup。

## 部署层文件

- `deploy/docker/web-tools/Dockerfile`：基于官方 Web v0.5.5 增加媒体/文本 CTF 工具、Ruby、`zsteg` 和 `/usr/local/bin/pi`。
- `deploy/docker/web-tools/frontend/WebWorkerOrchestration-Dg90fjwp.js`：将自动并发显示常量从 3 改为 4。正式构建前端时应从源码重建；若只替换官方镜像产物，必须保留原文件名。
- `deploy/docker-compose.release.yml`：当前修复环境的 Compose 快照。它包含本机 Windows Docker Desktop 路径，朋友部署时需按实际路径调整。
- `deploy/scripts/install_jiti.ps1`：从官方 Worker 镜像提取 Pi 依赖 `jiti 2.7.0` 到 Pi 的 `node_modules`。
- `deploy/scripts/set_pi_writeup_timeouts.py`：在 Web 容器内运行，将 Pi 流空闲超时从 300 秒降到 30 秒，单请求 90 秒，并允许重试一次。

## 应用源码补丁

获取官方 v0.5.5 源码后，在本发布仓库之外按顺序应用：

```bash
# 在已检出的官方 v0.5.5 源码目录执行；下面的 FIXES 指向本仓库目录
git am /path/to/muteki-fixes/patches/0001-*.patch
git am /path/to/muteki-fixes/patches/0002-*.patch
git am /path/to/muteki-fixes/patches/0003-*.patch
git am /path/to/muteki-fixes/patches/0004-*.patch
git am /path/to/muteki-fixes/patches/0005-*.patch
git am /path/to/muteki-fixes/patches/0006-*.patch
```

也可以直接把 `overlay/` 下与官方 v0.5.5 同路径的 10 个最终源码文件覆盖进去；覆盖前应先比对差异，尤其确认没有把本修复应用到其他版本。

## 构建与部署要点

1. Rust 编译命令：

   ```bash
   cargo build --profile local -p muteki-server --offline
   ```

2. 当前修复版前端只改了 `CTF_AUTO_CONCURRENCY = 4`。推荐从源码重新构建前端；`deploy/` 中保留了直接覆盖官方镜像静态产物的文件和 Dockerfile。

3. 自建 Web 镜像：

   ```bash
   docker build -t muteki-web:0.5.5-tools-r4 deploy/docker/web-tools
   ```

4. 确保容器挂载的 Pi 运行时完整：

   ```powershell
   .\deploy\scripts\install_jiti.ps1
   ```

5. 部署后用以下命令给运行中的 Pi 设置更短的超时：

   ```powershell
   Get-Content .\deploy\scripts\set_pi_writeup_timeouts.py -Raw |
     docker exec -i muteki-web-1 python3 -
   ```

6. 不要把 `.env` 的密码或 API Key 提交到仓库；复制 `.env.example` 后自行填写。

## 验证摘要

- `/api/health`：`200`
- Web/Runner：`healthy`
- 运行页稳定内存：约 175–195 MiB（修复前约 10 秒涨到 1.09 GiB）
- 单题并发代码上限：4
- Worker 配额：1280m / 2 CPU / 2048 PID / 64m 输出 / 8g 磁盘
- Writeup：`run-0015` 为 `completed`，报告来源 `ai_writeup`，正文 32,504 字符
- 余额错误：`402 Insufficient Balance` 是供应商账户问题，不属于本仓库代码缺陷

## 原版许可证与声明

原始源码中的 `LICENSE`、`DISCLAIMER.md`、`SECURITY.md` 均保留。该仓库是 v0.5.5 的私人修复镜像，不是上游官方发布。
