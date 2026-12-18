# 发布与 API 稳定性手册（WP-E2 / WP-E3）

## 1. 版本策略（SemVer）

fh_rpc 自 `1.0.0-rc.1` 起遵循语义化版本：

- **MAJOR**：公共 API 不兼容变更、线协议不兼容变更（如改变默认 `PROTOCOL_VERSION` 语义或既有帧字段含义）、移除已弃用项、提高 MSRV。
- **MINOR**：向后兼容的新增能力（新公开类型/方法、可选 feature、新配置字段带默认值、新调用模式状态码等）。新增结构体字段可能破坏用户的结构体字面量构造；此类字段应通过 `#[non_exhaustive]` 或 builder 给出，已存在的公开字段保持兼容。
- **PATCH**：向后兼容的缺陷修复、性能与文档修复，不改变公共 API 或线格式。

可选扩展 crate（`fh_rpc_ext`、`fh_rpc_typed`、`benchmarks/tonic_compare`）独立版本化，不属于核心 crate 依赖集；核心 crate 的 feature 开关属于公共 API 面（默认 feature 只增不减）。

## 2. 公共 API 快照锁

- 快照文件：[`api/fh_rpc.api`](../api/fh_rpc.api)、[`api/fh_rpc_macros.api`](../api/fh_rpc_macros.api)。
- 生成方式：`python3 scripts/api_snapshot.py --update`（使用 `RUSTC_BOOTSTRAP=1 cargo rustdoc --output-format json`，提取公开项、re-export、字段/变体、trait 与固有方法及签名；排除文档文本与源码位置）。
- CI 门禁：`python3 scripts/api_snapshot.py` 对比差异并在失败时打印增删项；任何公共 API 变化必须在 PR 中同时更新快照并说明是否符合同主版本兼容性规则。
- 快照变化审查要点：删除/重命名公开项、方法签名、trait 超方法与泛型约束、公开字段类型、重导出路径、新增默认 feature、`#[non_exhaustive]`、顶层 `attrs` 与 `#[deprecated]` 标记（脚本一并序列化以便门禁捕获弃用/属性变化）。

## 3. 弃用策略

1. 停止使用某公共项前至少保留一个 MINOR 版本；在项上添加 `#[deprecated(since = "x.y.z", note = "使用 ... 替代")]`，同步更新 rustdoc 示例与 `CHANGELOG.md` 的 Deprecated 小节。
2. 弃用期内保持行为兼容，内部实现可以切换；扩展 crate 与示例同步迁移。
3. 下一个 MAJOR 版本方可移除；移除时在 `CHANGELOG.md` 的 Removed 小节列出迁移路径。
4. 线协议兼容：已有帧类型/字段不得删除或改变语义；新能力通过连接前导能力 flags 与可选 feature 协商，未知能力自动降级（压缩即采用此模式）；旧端不得因新端可选能力崩溃。
5. 文档、PRD/DESIGN 版本交叉引用由 `python3 scripts/check_docs.py` 检查，纳入 CI。

## 4. 发布检查清单（每次发布前）

### 4.1 代码与测试门禁

```bash
python3 scripts/check_docs.py
python3 scripts/api_snapshot.py
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps
cargo test --all-features
cargo test --no-default-features
cargo test --no-default-features --features macros
cargo test --no-default-features --features ipc
cargo test --no-default-features --features macros,ipc
cargo test --no-default-features --features serde-adapter
cargo test --no-default-features --features compression-gzip
cargo test --no-default-features --features compression-zstd
cargo +1.89.0 check --workspace --all-features --all-targets
cargo metadata --format-version 1 --manifest-path fuzz/Cargo.toml --locked
cargo deny check
cargo audit
cargo bench --no-run
python3 scripts/bench_gate.py --runs 3
cargo fmt --manifest-path fh_rpc_ext/Cargo.toml -- --check
cargo fmt --manifest-path fh_rpc_typed/Cargo.toml -- --check
cargo fmt --manifest-path benchmarks/tonic_compare/Cargo.toml -- --check
(cd fh_rpc_ext && cargo test && cargo clippy --all-targets -- -D warnings)
(cd fh_rpc_typed && cargo test && cargo clippy --all-targets -- -D warnings)
```

### 4.2 示例可运行性（Stage E 验收）

```bash
cargo run -p fh_rpc --example quickstart --all-features
cargo run -p fh_rpc --example basic --all-features
cargo run -p fh_rpc --example tracing_lb --all-features
cargo run -p fh_rpc --example metrics --all-features
cargo run -p fh_rpc --example inspect --all-features
cargo run -p fh_rpc --example cookbook_wrappers --all-features
cargo run -p fh_rpc --example retry_and_transport --all-features
cargo run -p fh_rpc --example soak --all-features -- --iterations 50
cargo run --manifest-path fh_rpc_ext/Cargo.toml --example resilient
cargo run --manifest-path fh_rpc_typed/Cargo.toml --example typed_echo
# 可选压缩示例（需启用对应 feature）
cargo run -p fh_rpc --example compression_probe --features compression-gzip,compression-zstd,macros
# 分配探针（release）
cargo run -p fh_rpc --release --example alloc_probe --all-features
```

### 4.3 打包与发布

- 版本号：同步 `Cargo.toml` 的 `[workspace.package].version`、`fh_rpc/Cargo.toml` 对 `fh_rpc_macros` 的版本约束、README 安装示例、`CHANGELOG.md` 与 tag。
- 打包检查：

```bash
# 宏 crate 无外部本地依赖，可独立打包/演练发布：
cargo package -p fh_rpc_macros --allow-dirty --no-verify
cargo publish --dry-run -p fh_rpc_macros --allow-dirty
# 生成 1.0.0-rc.2 本地源码发布包（含同级 fh_data 源副本，便于离线构建）：
scripts/package_rc.sh 1.0.0-rc.2
# fh_data 0.2.0 发布到 crates.io 后执行完整核心包校验：
cargo publish --dry-run -p fh_rpc
```

> **fh_data 依赖说明**：按用户要求 `fh_rpc` 使用 `fh_data = { path = "../../fh_data", version = "0.2.0" }` 指向本地项目库。Cargo 在 `cargo package` / `cargo publish --dry-run` 阶段即会向 registry 解析该版本约束，因此在 `fh_data 0.2.0` 尚未发布时（包括 `--no-verify`）核心 crate 无法直接生成 registry `.crate`；这是本地路径依赖约束的已知发布前置条件。`scripts/package_rc.sh` 生成包含 `fh_rpc` 与 `fh_data` 同级目录的 `dist/fh_rpc-<version>-src.tar.gz`（源码包内路径调整为 `../fh_data`）作为 1.0.0-rc.2 本地可发布包；`fh_rpc_macros` 无此外部依赖，可完整打包与 `cargo publish --dry-run`。发布到 crates.io 前须先发布 `fh_data 0.2.0`。
- 覆盖率：按 `docs/COVERAGE.md` 的 CI 命令生成并记录基线（`scripts/coverage.sh`，与 CI 一致使用 nightly + `--doctests`）。
- 打 tag 并推送：`git tag -a v<version> -m "fh_rpc v<version>"`；发布公告见 `docs/release/`。
- 发布后验证：从发布包/新目录构建 quickstart 示例，确认 `cargo doc` 与版本号一致。

## 5. CI 矩阵与平台（WP-E3）

- `test` 作业：Ubuntu + macOS，stable 1.95.0；fmt、clippy（all targets/all features, `-D warnings`）、全 feature 矩阵测试、可选扩展 crate 测试、bench 编译、`RUSTDOCFLAGS="-D warnings" cargo doc`、API 快照检查、docs 版本检查。
- `hygiene` 作业：Ubuntu + MSRV 1.89.0 全 workspace check、`cargo-deny check`、`cargo-audit`、macros crate `cargo publish --dry-run`、文档检查、API 快照检查。
- `fuzz-smoke` 作业：nightly，主分支/定时任务运行 300 秒、PR 30 秒的 5 个解码/压缩 fuzz 目标（`frame_decode`、`ipc_envelope_decode`、`mux_decode`、`doc_decode`、`compression_decode`）。
- `coverage` 作业：Ubuntu，`cargo-llvm-cov` 生成 lcov 与文本摘要并上传 artifact；基线记录见 `docs/COVERAGE.md`。
- `bench-gate` 作业：platform 基线 + 绝对性能/分配预算门禁，PR 相对回归告警、主干硬门禁。
- **Windows 评估**：当前 1.0.0-rc.2 的受支持/验证平台为 Linux 与 macOS（iceoryx2 0.10.1 构建与共享内存语义在两大平台有 CI 覆盖）。Windows 未纳入 CI；`ipc` feature 在 Windows 上是否可用取决于 iceoryx2 上游支持（受限/未验证），TCP 路径理论上可移植但未验证，使用 Windows 建议关闭默认 feature `ipc` 或显式使用 `TransportMode::Tcp`，并自行验证。后续在 iceoryx2 明确 Windows 支持后纳入矩阵。
- **FH 特性基线验证**：Linux 控制/执行节点使用 `default-features = false, features = ["macros", "ipc"]`（CI 已显式覆盖该组合）；跨平台 UI 使用 `["macros"]`（关闭 `ipc`，仅 TCP，IPC 不可用时 `Auto` 自动回退 TCP）。可选特性 `serde-adapter`、`dns-resolver`、`compression-gzip`、`compression-zstd`、`fuzz-support` 在 FH 基线中默认关闭。
- **aarch64 Linux 验证**：`fh_rpc` 仅支持小端目标；aarch64 Linux 的 iceoryx2 IPC 可用性由 FH WP0-3 环境矩阵验证（当前上游 CI 覆盖 Linux x86_64 与 macOS arm64）。若目标平台或容器不支持 `ipc`，构建时关闭 `ipc` feature（仅 TCP）或由 `TransportMode::Auto` 自动回退 TCP；`TransportMode::Ipc` 返回明确错误。

## 6. 迁移指南（0.1.0 开发态 → 1.0.0-rc.2）

- **1.0.0-rc.1 → 1.0.0-rc.2（线协议破坏性变更）**：汇总第五至第十二轮全量评审整改；公共 API 与默认 feature 保持 rc.1 兼容，但 `PROTOCOL_VERSION` 由 rc.1 的 1 升至 2（v2 引入压缩能力位协商）。协议版本校验要求两端相等，**rc.1 与 rc.2 的 TCP/IPC 端点不能互通**；升级时客户端与服务端必须同步切换到 rc.2，或旧端以 `Unimplemented` 拒绝新端握手。
- **版本号**：workspace crate 从 `0.1.0` 升至 `1.0.0-rc.1`（rc.2 为评审整改候选版）；README 安装示例更新，依赖声明建议 `fh_rpc = "1.0.0-rc.2"`（并按需启用 feature）。
- **无移除/重命名**：1.0.0-rc.1 保留开发期全部公共 API；新增项为 Stage D/E 增补（`fh_rpc::introspect`、`CallOptions.compression`、`with_compression_preference`、`Server::{services,diagnostics}`、`Client::diagnostics`、方法级宏属性、可选 crate `fh_rpc_ext`/`fh_rpc_typed`）。
- **Feature 变化**：默认 `["macros", "ipc"]` 不变；可选 `serde-adapter`/`dns-resolver`/`compression-gzip`/`compression-zstd` 不变；宏方法属性不改动既有 trait 定义（宏会剥离框架属性）。
- **fh_data 依赖**：保持本地路径+版本 `0.2.0` 约束；发布到 crates.io 前需先发布 `fh_data 0.2.0`。
- **安全边界**：未增加元数据、拦截器、TLS/鉴权/加密公共接口；跨主机仍为明文 TCP，同主机 IPC 权限隔离部署见 `docs/DEPLOYMENT.md`。
- **测试/CI**：新增 `tests/stage_e.rs`、`tests/fault_injection.rs`、`fh_rpc/tests/readme_quickstart.rs`、可选扩展 crate 测试、API 快照与覆盖率任务；MSRV 仍为 1.89，edition 2021，`#![forbid(unsafe_code)]` 保持。
