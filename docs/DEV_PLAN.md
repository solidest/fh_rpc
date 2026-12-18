# fh_rpc 对标 gRPC 升级开发计划

| 项 | 内容 |
|---|---|
| 依据 | `docs/PRD.md`（v1.32）、`docs/DESIGN.md`（v1.31）、`docs/BENCHMARKS.md`（6.23）、[`CLAUDE.md`](../CLAUDE.md) |
| 适用范围 | 核心库 `fh_rpc`、宏 crate `fh_rpc_macros`、可选的伴随扩展 crate、测试/基准/CI/文档 |
| 计划性质 | 阶段与优先级规划；周期为相对估算（按单人全职折算，可并行） |
| 明确不包含 | TLS/mTLS 与传输加密方案；浏览器端/跨语言接入与多语言 SDK；网关互操作（HTTP/JSON/gRPC-Web/gRPC 代理互通） |

> 边界约束：继续遵守 PRD 的“无元数据 API、无拦截器 API、无内置安全机制”产品边界；横切能力通过包装函数/宏/扩展 crate 交付，不改变核心线协议语义（协议扩展必须走版本化协商）。

---

## 1. 计划输入与当前基线

### 1.1 已完成基线

- 功能实现覆盖 M0–M6：无 IDL trait 契约与宏、四种调用模式、iceoryx2 IPC / TCP 自适应双传输、状态码与详情、截止时间与取消、负载均衡/健康检查、tracing、模糊测试目标、基准脚本与示例。
- 当前质量检查（阶段 A–E 完成、第十二轮评审 17 项整改及 1.0.0-rc.2 发布后）：
  - `cargo test --all-features` 及各 feature 组合（`--no-default-features`、`macros`、`ipc`、`macros,ipc`、`serde-adapter`、`compression-gzip`、`compression-zstd`）全部通过；
  - `cargo fmt --check`、`cargo clippy -D warnings`、`RUSTDOCFLAGS="-D warnings" cargo doc`、MSRV 1.89 check、`cargo deny check`、`cargo audit`、文档/API 快照检查通过；
  - 5 个 fuzz 目标（含 `compression_decode`）通过 `cargo check` 并纳入 CI smoke；
  - `examples/*`、`fh_rpc_ext`、`fh_rpc_typed` 示例均可运行；覆盖率基线记录于 `docs/COVERAGE.md`。

### 1.2 阶段 A 启动时的历史阻塞与缺口（G1–G5 均已闭环）

| 编号 | 现状 | 所属工作包 |
|---|---|---|
| G1（已解决：阶段 A/C，bench_gate 通过） | `scripts/bench_gate.py` 退出码 1：IPC 流式相对基线退化（`client_stream_8x4k/8x64k/batch/encoded`、`server_stream_8x16k` 等 10 项，吞吐降至基线 24%–49%）；绝对目标中 TCP 顺序吞吐与 TCP 服务端流逐消息为已记录偏差 | WP-A1、WP-C2 |
| G2（已解决：阶段 A `decode_alloc` 测试） | AC-03 缺少 decode 热路径分配计数的直接断言（仅端到端 `alloc_probe`） | WP-A2 |
| G3（已解决：阶段 A trybuild 反例，阶段 D/E 扩充） | AC-01 缺少宏非法签名的编译期反例测试（现有 6 个 `compile_fail` doctest 只覆盖 API 边界） | WP-A2 |
| G4（已解决：阶段 A 补齐 LICENSE 文件） | `Cargo.toml` 声明 `MIT OR Apache-2.0` 但仓库缺少 LICENSE 文件 | WP-A3 |
| G5（已解决：阶段 A–E 报告版本与表格同步） | `docs/BENCHMARKS.md` §3 标题/对比表轮次标识与报告版本不一致（已按 6.23 当前口径同步） | WP-A3 |

### 1.3 对标 gRPC 的能力差距（规划时点；阶段 B–E 已完成全部对应工作包并同步 PRD/DESIGN）

1. 状态码仅覆盖 10 个常用值，缺少 gRPC 标准码（6/7/9/10/11/15/16）。
2. 缺少调用级重试、对冲、`wait_for_ready`、幂等性声明与重试预算。
3. 负载均衡策略仅 RoundRobin/Random；缺少 PickFirst、一致性哈希、局域感知（优先同主机 IPC）、DNS Resolver、异常端点剔除（outlier ejection）。
4. 健康检查仅单一无状态探测；缺少按服务的 Serving/NotServing 语义与优雅下线联动。
5. 无压缩能力（跨主机带宽敏感场景）。
6. 无与 gRPC Rust 实现（tonic）的同机对照基准与 Linux 平台基线。
7. 可观测性仅 tracing Span/事件；缺少 OTel/指标导出示例或扩展；无只读服务/方法内省。
8. 客户端韧性能力（断路器、限流、预算）与横切逻辑官方范例不足。
9. 动态文档取值模板化（typed 层缺失）、宏方法级属性与诊断测试不足。
10. 长稳/故障注入/跨平台矩阵/自动化文档检查/语义化发布流程未成体系。

---

## 2. 工作包与任务分解

### 阶段 A：质量门禁恢复与发布底线（P0，约 1 周）

| ID | 任务 | 交付物 | 验收 |
|---|---|---|---|
| WP-A1 | 排查并修复 bench gate IPC 流式回归：对比回归引入前后的 IPC 控制/信用/槽位改动；用 3 次中位数在干净环境复测；区分真实退化与基线过期，禁止直接覆盖基线 | 回归根因说明；修复提交；必要时重存基线并更新 `BENCHMARKS.md` | `python3 scripts/bench_gate.py`（3 runs）退出码 0；CI bench-gate 通过 |
| WP-A2 | 补齐验收测试缺口：① AC-03 使用计数分配器对典型小文档 `Decode` 断言热路径分配次数；② AC-01 使用 `trybuild` 增加宏编译失败反例（缺失 `RequestStream<Req>`/`ResponseSink<Resp>` 泛型、非法返回类型、非法属性、保留路由名） | 新增测试文件/`trybuild` 依赖；CI 运行 | 新测试纳入 `cargo test --all-features` 且全绿；对应 AC-01/AC-03 证据链完整 |
| WP-A3 | 发布与文档卫生：补齐 `LICENSE-MIT`、`LICENSE-APACHE`；新增 `scripts/check_docs.py` 校验 PRD/DESIGN/README/BENCHMARKS/CLAUDE 版本交叉引用；修正 `BENCHMARKS.md` §3 轮次标题与表格；CI 增加 `cargo doc --all-features --no-deps -D warnings`、MSRV 1.89 检查、`cargo-deny`、`cargo audit` | 脚本与 CI 变更；文档修正 | CI 全绿；`cargo publish --dry-run` 通过；文档检查通过 |

**阶段 A 退出标准**：AC-09 门禁恢复、AC-01/03 验收证据补齐、发布卫生完成。

---

### 阶段 B：gRPC 能力 Tier-1 补齐（P1，约 3–4 周）

| ID | 任务 | 关键点 | 交付物/验收 |
|---|---|---|---|
| WP-B1 | 完整状态码集合 | 在 `StatusCode` 补齐 `AlreadyExists(6)`、`PermissionDenied(7)`、`FailedPrecondition(9)`、`Aborted(10)`、`OutOfRange(11)`、`DataLoss(15)`、`Unauthenticated(16)`；同步线编码、`from_u32`/`raw_code`、错误映射表、PRD/README 状态码表、`status_codes_and_details` 测试 | 全部 17 个 gRPC 标准码可构造、跨双传输传播、未知码保留原值；单测/集成通过 |
| WP-B2 | 调用级重试与 `wait_for_ready` | 设计先行：新增 `RetryPolicy`（最大尝试次数、指数退避+抖动、可重试状态码白名单、总截止时间预算）与 `CallOptions` 的幂等/等待就绪选项；策略重试仅对一元及标记幂等的方法生效；`wait_for_ready` 对一元幂等或 pre-send 错误、流式启动的 pre-send 阶段生效，已发送部分请求的流不重放；对冲（hedging）先给出语义设计与评估结论，不默认开启 | 设计章节写入 DESIGN；故障注入测试覆盖重试成功/耗尽/非幂等不重试/截止时间预算；Span 记录尝试次数与最终状态 |
| WP-B3 | 负载均衡与解析增强 | 新增 `PickFirst`、`ConsistentHash` 策略；局域感知策略（Local 端点优先 IPC，Remote 走 TCP，避免混合后端误选）；异常端点剔除（连续失败退避+冷却恢复）；提供可选 DNS Resolver 实现（独立 crate 或 feature `dns-resolver`，不引入重量级依赖）；补充多后端混合传输测试 | 策略单测（分布/确定性/故障切换）；集成测试覆盖同主机+远程混合后端、摘除与恢复；DESIGN 10 章与 PRD FR-11/12 同步 |
| WP-B4 | 健康检查细化 | 保留 `__fh_rpc/health` 方法，扩展按服务返回 `Serving/NotServing/Unknown`；优雅关闭时先将状态置 `NotServing` 再排空在途调用；负载均衡将该状态纳入候选过滤；健康探测事件保持无调用级 Span | 单测/集成：优雅下线期间新调用路由到其他后端、在途调用完成；文档同步 |
| WP-B5 | 可选压缩（协议版本化） | 先做协议设计评审：通过 `PROTOCOL_VERSION = 2` 或连接/通道前导能力协商声明压缩算法（zstd/gzip 可选 feature，默认关闭）与阈值；仅压缩消息/状态载荷，不影响控制帧与 Preamble；压缩失败/超限返回明确错误；IPC 默认不启用 | 设计写入 DESIGN；开启/关闭/协商降级/畸形压缩流测试；压缩前后基准对比（跨主机收益、CPU 代价）记录于 BENCHMARKS |

**阶段 B 退出标准**：状态码与 gRPC 对齐；retry/wait_for_ready、LB/Resolver、健康细化、可选压缩均有设计、实现、测试与文档。

---

### 阶段 C：性能对标与优化（P2，约 3–4 周，可与 B 并行）

| ID | 任务 | 目标/验收 |
|---|---|---|
| WP-C1 | 建立与 gRPC Rust（tonic）的对照基准 | 同机同负载：一元 P50/P99 延迟与吞吐（顺序/32 并发）、1 KiB/64 KiB 流式吞吐、CPU 与内存；输出对照脚本与 `BENCHMARKS.md` 章节；明确 fh_rpc IPC 与 TCP 相对 gRPC 的定位结论 |
| WP-C2 | TCP 写路径与一元热路径优化 | 实现连接级写批处理（group commit：短窗口聚合多流/多调用帧，`writev` 一次写出，`send()` 仍等待批次完成）；一元路径 profiling 后减少任务跳转/通道唤醒；验证不破坏取消安全、背压与部分写回归 | TCP 顺序一元 ≤ 20 µs / ≥ 50k/s；TCP 服务端流 32×1 KiB 逐消息 ≥ 500 MB/s（或经 PRD 评审明确将 `send_batch` 定为该口径并更新验收表）；bench gate 无回归 |
| WP-C3 | IPC 事件驱动化 | 评估 iceoryx2 `Listener`/`WaitSet` 替代 1 ms 活跃轮询（或分层退避）；保持跨进程退出检测时延（~0.3 s 映射 `Unavailable`） | IPC 空闲 CPU < 0.2%；空闲/退出检测集成测试通过 |
| WP-C4 | 内存与分配余量优化 | 优化 IPC 活跃 slot（当前 ~4.150 MB，门禁上限 4 MiB，余量约 1.2%）与空闲端点（当前 IPC ~171.6 KB，上限 256 KB）：slot 常驻复用小对象、惰性初始化、共享 inbox/发现端点评估；改善每调用总分配 | 目标：空闲 IPC ≤ 200 KB；活跃 slot ≤ 3 MB（或门禁保留 ≥20% 余量）；每调用总分配 TCP ≤ 10–11 次、IPC ≤ 8–9 次；硬预算不放宽 |
| WP-C5 | 跨平台基准基线 | 引入 Linux x86_64 专用基准 runner 与按平台区分的基线文件；PR 使用软告警、定时/主干使用硬门禁；记录环境快照模板 | 至少 Darwin arm64 与 Linux x86_64 双基线；CI 报告可按平台复现比较 |

**阶段 C 退出标准**：对照报告完成；PRD 6.1 所有指标达标或经评审确认偏差口径；bench gate 在双平台基线稳定通过。

---

### 阶段 D：可观测性、客户端韧性与开发体验（P3/P4，约 3–5 周）

| ID | 任务 | 交付物/验收 |
|---|---|---|
| WP-D1 | OTel 与指标导出扩展 | 提供 `tracing-opentelemetry` 桥接示例/可选 crate；基于 `call.end`/`call.error`/`transport.selected` 等事件实现 Prometheus/统计导出示例；不新增核心公共指标 API（保持 PRD FR-14 边界） | 示例可运行；文档说明指标口径；核心 API 无新增统计接口 |
| WP-D2 | 客户端韧性策略 | 可选 crate 或可组合客户端层：断路器（失败率/连续失败阈值、半开探测）、客户端并发/速率限制、与重试预算联动；提供配置与示例 | 单测覆盖状态转换；集成测试验证故障隔离与恢复；文档同步 |
| WP-D3 | 只读内省/调试工具 | 导出已注册服务/方法/模式的服务列表工具（类似 reflection 的 Rust 侧只读内省）与连接/端点诊断 dump；不提供元数据通道、不暴露 Preamble/TraceContext | 示例 CLI/库接口；测试验证只读且不泄漏私有字段 |
| WP-D4 | 横切逻辑范例（无拦截器 API） | 提供官方 cookbook 示例：包装生成客户端 stub 实现“调用前注入/调用后记录/鉴权断言”；包装服务端实现统一错误映射；说明与重试/取消的交互 | 示例与文档；不新增拦截器公共 API |
| WP-D5 | 类型化消息辅助层 | 可选 crate（如 `fh_rpc_typed`）：基于 fh_data 的派生/宏生成强类型请求/响应；与 `Doc`/`DocBuf` 透明互转（复用 FhBin 字节并校验，非零拷贝）；示例覆盖嵌套结构、枚举、可选字段；保持核心无 IDL 定位 | 示例可运行；往返/确定性/错误测试；不影响无类型 API 与现有性能 |
| WP-D6 | 宏增强与诊断测试 | `#[fh_rpc::service]` 方法级属性（幂等标记、默认截止时间、压缩策略）；完善宏错误信息；补齐 `trybuild` 正反例与 doctest 编译校验；`cargo doc` 警告清零 | 新属性有单元/集成测试；非法用法编译错误清晰；文档示例全部可编译 |

**阶段 D 退出标准**：可观测性与韧性扩展可用；typed 层与宏增强有完整测试和文档。

---

### 阶段 E：1.0 稳定化与可靠性加固（约 3–4 周）

| ID | 任务 | 交付物/验收 |
|---|---|---|
| WP-E1 | 长稳与故障注入矩阵 | 长时间 soak（连接/通道反复建立关闭、内存/句柄无增长）；故障注入：服务端流中被 SIGKILL、客户端崩溃、半开连接、慢消费者、槽位复用竞态、`max_inbox_publishers` 边界；状态机属性测试/随机交错（信用、slot 池） | 所有场景确定性复现并断言状态码/资源回收；无泄漏/挂起 |
| WP-E2 | API 稳定性与发布准备 | 公共 API 快照审查、semver 策略文档、弃用策略；示例覆盖四种模式/取消/负载均衡/双传输/重试/typed/观测；README 快速开始编译校验；发布检查清单 | API 快照 lock；`cargo publish --dry-run`；示例全部可运行 |
| WP-E3 | 工程与文档自动化 | CI 矩阵补齐（Linux/macOS，Windows 视 iceoryx2 支持评估；feature 组合；`cargo-deny`/`audit`/docs）；文档版本与交叉引用检查；覆盖率报告；补充 IPC 共享内存权限隔离部署说明（不含 TLS 方案） | CI 全绿；文档检查脚本纳入门禁；覆盖率基线记录 |
| WP-E4 | 1.0 发布候选 | CHANGELOG 归档整理（折叠逐轮性能记录）；版本号与 tag；发布说明与迁移指南 | 1.0.0-rc 可发布包与 发布公告草稿 |

**阶段 E 退出标准**：无已知阻塞缺陷；质量门禁、文档、发布流程齐备。

---

## 3. 优先级与依赖关系

| 工作包 | 优先级 | 估算 | 依赖 | 是否影响门禁 |
|---|---|---|---|---|
| WP-A1 修复 bench gate 回归 | P0 | 1–2 天 | 无 | 是（阻塞合入） |
| WP-A2 AC-01/03 测试缺口 | P0 | 1–2 天 | 无 | 是 |
| WP-A3 发布/文档/CI 卫生 | P0 | 1–2 天 | 无 | 是 |
| WP-B1 状态码全集 | P1 | 2–3 天 | 无 | 否（扩展现有测试） |
| WP-B2 重试/wait_for_ready | P1 | 1 周 | 设计评审先行 | 否 |
| WP-B3 LB/Resolver 增强 | P1 | 1 周 | 传输选择器（已有） | 否 |
| WP-B4 健康检查细化 | P1 | 3–4 天 | 无 | 否 |
| WP-B5 可选压缩 | P1 | 1 周 | 协议版本化设计评审 | 可能影响基准 |
| WP-C1 tonic 对照基准 | P2 | 3–4 天 | 无 | 否（报告） |
| WP-C2 TCP 写路径优化 | P2 | 1–2 周 | WP-A1（先恢复基线） | 是 |
| WP-C3 IPC 事件驱动 | P2 | 3–5 天 | 无 | 是（CPU 门禁） |
| WP-C4 内存/分配余量 | P2 | 3–5 天 | 无 | 是（硬预算） |
| WP-C5 跨平台基线 | P2 | 2–3 天 | CI runner 配置 | 是 |
| WP-D1 OTel/指标扩展 | P3 | 3–4 天 | 无 | 否 |
| WP-D2 韧性策略 | P3 | 4–5 天 | WP-B2 重试语义 | 否 |
| WP-D3 只读内省 | P3 | 2–3 天 | 无 | 否 |
| WP-D4 横切范例 | P3 | 2 天 | 无 | 否 |
| WP-D5 typed 消息层 | P4 | 1 周 | 无 | 否 |
| WP-D6 宏增强 | P4 | 4–5 天 | WP-A2 trybuild | 否 |
| WP-E1–E4 稳定化与 1.0 | 收尾 | 2–3 周 | 其余阶段基本完成 | 是 |

---

## 4. 里程碑与退出条件汇总

| 里程碑 | 包含工作包 | 建议周期 | 退出条件 |
|---|---|---|---|
| **M-A 质量门禁恢复** | WP-A1–A3 | 第 1 周 | bench_gate 通过（3 次中位数）；AC-01/03 测试补齐；LICENSE/CI/文档卫生完成 |
| **M-B 能力 Tier-1** | WP-B1–B5 | 第 2–5 周 | 完整状态码；重试/wait_for_ready；LB/Resolver 增强；健康细化；可选压缩（含协议协商与评审） |
| **M-C 性能对标** | WP-C1–C5 | 第 3–7 周（与 B 并行） | tonic 对照报告；TCP/IPC 性能目标达成或口径评审确认；双平台基线稳定通过门禁 |
| **M-D 生态与体验** | WP-D1–D6 | 第 5–10 周 | OTel/指标示例、韧性扩展、内省工具、横切范例、typed 层、宏增强完成 |
| **M-E 1.0 稳定化** | WP-E1–E4 | 第 9–12 周 | 长稳/故障注入通过；API 快照与发布流程完成；1.0.0-rc 发布 |

---

## 5. 风险与待决事项

| 风险/决策 | 影响 | 应对 |
|---|---|---|
| 协议扩展（压缩）需要版本升级 | 旧客户端兼容性 | 走 `PROTOCOL_VERSION` / 前导能力协商，默认关闭；新增协议测试矩阵 |
| 重试/对冲可能破坏非幂等语义 | 数据正确性 | 默认仅对显式 `idempotent` 方法开启；设置尝试次数与总预算上限；禁止对已发送部分流的调用重试 |
| 性能优化触碰背压/取消安全不变量 | 稳定性 | 每项优化必须附带取消/背压/部分写回归测试；bench gate 3 次中位数 + 双平台基线 |
| IPC 内存余量过紧 | 门禁抖动 | 优先做 slot 常驻复用/惰性初始化；目标留出 ≥20% 门禁余量；避免通过放宽硬预算解决 |
| 文档与版本引用高频漂移 | AC-12 一致性 | WP-A3 的文档检查脚本纳入 CI；合并前强制同步 |
| typed 层/扩展 crate 改变产品定位 | 定位漂移 | 作为独立可选 crate 交付，核心保持无 IDL、无元数据/拦截器边界不变 |
| 跨平台/TCP 目标依赖硬件噪声 | 基线与验收争议 | 分离平台基线、记录环境快照、门禁采用中位数与显式 waiver 机制 |

---

## 6. 通用完成定义（DoD）

每个工作包合入前必须满足：

1. 单元/集成测试（必要时的模糊/属性测试）通过，并覆盖新增边界与错误路径；不删减/放宽既有断言。
2. `cargo fmt --all -- --check`、`cargo clippy --all-targets --all-features -- -D warnings`、feature 组合测试矩阵（含 `--no-default-features`、`macros`、`ipc`、`serde-adapter`）全部通过。
3. `cargo test --all-features` 全绿；涉及性能的变更运行 `scripts/bench_gate.py`（3 次中位数）无回归。
4. 同步更新 `docs/PRD.md`、`docs/DESIGN.md`、`docs/BENCHMARKS.md`（如涉及性能）、`README.md`、`CHANGELOG.md` 与 `CLAUDE.md` 中受影响的版本引用与验收标准。
5. 保持 `#![forbid(unsafe_code)]`（除已评审的独立基准辅助示例外）；不新增公共元数据/拦截器/安全开关接口。
