# 覆盖率基线与报告（WP-E3）

覆盖率通过 `cargo-llvm-cov` 在 CI 的 `coverage` 作业中采集（Ubuntu + nightly 工具链，`--all-features`；doctest 插桩需要 nightly rustdoc 的 `-Z`/`--persist-doctests` 选项，稳定版无法运行 `--doctests`）。本地等价命令：

```bash
scripts/coverage.sh
# 或直接：
cargo +nightly llvm-cov --workspace --all-features --doctests --lcov --output-path target/coverage/lcov.info
cargo +nightly llvm-cov --workspace --all-features --doctests --summary-only
```

- 报告产物：`target/coverage/lcov.info`、`target/coverage/summary.txt`；CI 通过 `actions/upload-artifact` 以 `coverage-${{ github.sha }}` 为 artifact 名称上传 `target/coverage/`（含 LCOV 与摘要）。
- 采集范围：核心 workspace（`fh_rpc`、`fh_rpc_macros`）的单元测试、集成测试（`tests/`）与 doctest（CI 与脚本均启用 `--doctests`）；`fuzz/`、`benchmarks/` 与独立扩展 crate（`fh_rpc_ext`、`fh_rpc_typed`）不纳入核心覆盖率分母（可单独运行）。
- 基线策略：`1.0.0-rc.1` 起以 CI `coverage` 作业的文本摘要作为基线记录（见下方记录表）；不设置阻塞合入的行覆盖率阈值（避免测试环境/平台差异造成假失败），但 PR 若导致关键模块（协议编解码、mux 流控/取消、IPC 通道/槽位、错误映射、宏展开）覆盖显著下降，需在评审中说明并补充测试。
- 已知无法覆盖项：`#[cfg(not(feature = "ipc"))]`/平台条件分支在单一特性组合下不执行（CI feature 矩阵覆盖多组合）；`unsafe` 相关无（核心 `#![forbid(unsafe_code)]`）；真实 SIGKILL 故障注入在 `tests/fault_injection.rs` 中以子进程运行，llvm-cov 子进程覆盖率可能不计入，核心清理路径另有 `tests/stage_e.rs` 单元/集成覆盖。

## 基线记录

| 版本 | 日期 | 命令 | Lines | Functions | Regions | 备注 |
|---|---|---|---|---|---|---|
| 1.0.0-rc.1+第七轮整改（第八轮修正列口径） | 2026-12-17 | `cargo +nightly llvm-cov --workspace --all-features --doctests --summary-only`（cargo-llvm-cov 0.9.4，nightly 1.102，macOS arm64） | 77.44%（15855/20475 行） | 77.05%（1528/1983） | 76.74%（16645/21690 区域） | 修正 Lines/Regions 列颠倒；CI `coverage` 作业使用 nightly 工具链复测并上传 lcov 与摘要 |
