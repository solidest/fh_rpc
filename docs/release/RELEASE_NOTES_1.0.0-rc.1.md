# fh_rpc 1.0.0-rc.1 发布说明

日期：2026-12-17

fh_rpc 是一个纯 Rust、无 IDL 的 RPC 框架：同主机使用 iceoryx2 共享内存 IPC，跨主机使用 TCP + 框架内置多路复用；以 fh_data / FhBin v2 编码，以 Rust trait 作为服务契约，原生 tracing 可观测。本版本为首个 1.0 候选版（RC），冻结公共 API 与线协议（`PROTOCOL_VERSION` 语义、帧布局与错误码表）。

## 主要能力

- **四种调用模式**：一元、服务端流、客户端流、双向流；跨传输统一协议、背压窗口、取消与截止时间传播。
- **自适应双传输**：`TransportMode::Auto` 同主机优先 iceoryx2 IPC，跨主机/不可用回退 TCP；TCP 多路复用包含连接前导能力协商、每流/连接信用窗口、重置与半开检测。
- **完整错误模型**：gRPC 1–16 全部标准状态码、应用层 fh_data 详情、未知码保留 `raw_code`。
- **调用级重试与等待就绪**：`RetryPolicy`、`CallOptions::{idempotent,wait_for_ready}`；策略重试仅一元幂等调用，`wait_for_ready` 对一元幂等或 pre-send 错误以及流式启动的 pre-send 阶段生效（不重放已发送部分请求），Span 记录 `rpc.attempts`。
- **负载均衡与解析**：RoundRobin、Random、PickFirst、ConsistentHash、LocalityAware、OutlierEjection；`dns-resolver` feature 的 `DnsResolver`。
- **健康与优雅关闭**：`__fh_rpc/health` 与按服务 `__fh_rpc/health/<service>`；关闭时先置 NotServing 再排空。
- **可选压缩**：`compression-gzip`/`compression-zstd`（默认关闭，仅 TCP MESSAGE/STATUS，连接前导协商，IPC 不压缩）。
- **可观测性与扩展**：原生 tracing Span/事件；`examples/metrics.rs` Prometheus 统计；`docs/COOKBOOK.md` OTel 桥接；独立可选 crate `fh_rpc_ext`（断路器/限流/重试预算）与 `fh_rpc_typed`（`Typed<T>` 强类型消息）。
- **只读内省与横切范例**：`Server::{services,diagnostics}`、`Client::diagnostics`、`examples/inspect.rs`；`examples/cookbook_wrappers.rs`。
- **宏增强**：方法级 `#[fh_rpc(idempotent | default_deadline_ms | compression)]`、trybuild 正反例与 doctest 编译校验。
- **稳定化**：故障注入（服务端 SIGKILL、客户端崩溃、半开连接、慢消费者、槽位复用交错、`max_inbox_publishers` 边界）、长稳示例 `examples/soak.rs`、API 快照锁 `api/*.api`、覆盖率脚本与 CI 作业。

## 兼容性与安全边界

- 不提供元数据、拦截器、TLS/证书/鉴权/加密/公共安全开关、IDL/代码生成、跨语言 SDK、浏览器调用、内置注册中心或其他传输协议栈。
- 跨主机默认明文 TCP；同主机 IPC 依赖操作系统共享内存权限隔离。部署指引见 `docs/DEPLOYMENT.md`；不要将默认端点暴露在不可信网络。
- MSRV 1.89，edition 2021，核心 crate `#![forbid(unsafe_code)]`。
- `fh_data = { path = "../../fh_data", version = "0.2.0" }` 为本地路径+版本依赖，crates.io 完整发布需先发布 `fh_data 0.2.0`。

## 已知限制

- 性能目标与偏差记录于 `docs/BENCHMARKS.md §3.6`：TCP 单连接顺序延迟/吞吐与活跃 slot/每调用分配结构性目标尚未全部达到，保留显式 waiver。
- Windows 未纳入 CI 矩阵；`ipc` feature 在 Windows 上的可用性依赖 iceoryx2 上游，建议关闭 `ipc` 仅使用 TCP 并自行验证。
- 覆盖率基线机制已建立，本地记录的 rc.1 基线数值见 `docs/COVERAGE.md`（CI `coverage` 作业按平台复测）。

完整校验步骤与打包说明见 `docs/RELEASE.md`。
