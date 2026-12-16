# 修复后的最终源码文件

本目录中的文件路径与官方 Muteki v0.5.5 源码根目录一致，共 10 个文件：

- `crates/server/src/compat.rs`
- `crates/server/src/operations_api/workbench_dispatch.rs`
- `crates/server/src/pricing_read.rs`
- `crates/server/src/store.rs`
- `crates/server/src/runs/container_exec.rs`
- `crates/server/src/runs/ctf/coordinator.rs`
- `crates/server/src/runs/followup.rs`
- `crates/server/src/runs/followup/transport.rs`
- `crates/server/src/runs/launch_config.rs`
- `apps/frontend/components/worker-settings/SchedulingSection.tsx`

推荐使用仓库根目录的编号 `.patch` 按顺序应用，方便审阅每个修复的独立差异。只有在官方 v0.5.5 基线上手工修复时，才建议用本目录直接覆盖。

本目录只包含源码。Pi 运行时依赖、Docker 镜像配方和配置脚本在 `deploy/`。
