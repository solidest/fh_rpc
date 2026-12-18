# fh_rpc Cookbook（阶段 D 生态扩展）

本手册汇总不触碰核心公共 API 边界的可观测性、韧性、只读内省、横切逻辑与类型化消息范例。所有示例均随仓库提供并可运行；核心 `fh_rpc` 仍保持无 IDL、无元数据、无拦截器、无 TLS/鉴权/加密公共接口。

## 1. 可观测性：OpenTelemetry 与 Prometheus/指标导出（WP-D1）

核心不新增指标 API，也没有内置 subscriber；`tracing` 为必需依赖。框架输出：

- 每次调用创建 `fh_rpc.client` / `fh_rpc.server` Span（`span.name` 字段为 `fh_rpc.<side> Service/method`），带 `rpc.system`、`rpc.transport`（`tcp`/`ipc`）、`rpc.service`、`rpc.method`、`rpc.call_mode`、`rpc.call_id`、`rpc.status_code`、`rpc.success`、`rpc.duration_ms`、`rpc.messages_sent`、`rpc.messages_received`、`rpc.attempts`，以及 `fh.trace_id`、`fh.span_id`、`fh.parent_span_id`、`fh.sampled`。
- 事件：`call.start`、`call.end`（成功）、`call.error`（失败，字段 `status_code`/`status_name`/`reason`）、Debug 级别 `transport.selected`（字段 `transport`/`addr`）、取消 `call.cancelled`，以及 Debug 级编解码字节事件。
- `EventLevel` 控制事件级别；默认 `Info` 不产生 Debug 噪音。

### Prometheus / 统计导出示例

`fh_rpc/examples/metrics.rs` 使用 `tracing_subscriber::Layer` 统计 `call.end`、`call.error`、`transport.selected` 以及带 `rpc.transport` 的 Span，并渲染 Prometheus 文本格式：

```bash
cargo run -p fh_rpc --example metrics --all-features
```

指标口径（示例中）：

| 指标 | 来源 | 说明 |
|---|---|---|
| `fh_rpc_calls_total` | `call.end` | 成功调用事件计数（客户端与服务端各一条 Span/事件，按需在 Subscriber 中按 `rpc.system`/Span 角色过滤） |
| `fh_rpc_errors_total{code}` | `call.error` | 失败调用计数，`code` 为 `status_name`（如 `UNAVAILABLE`），未知码用原始数值 |
| `fh_rpc_call_duration_ms_sum` | `call.end.duration_ms` | 时延累计（毫秒） |
| `fh_rpc_transport_selected_total{transport}` | Debug `transport.selected` | 端点首次选中传输的次数（需配置 `EventLevel::Debug`） |
| `fh_rpc_spans_total{transport}` | Span 字段 `rpc.transport` | 调用 Span 数量 |

### OpenTelemetry 桥接

`fh_rpc` 不依赖 `tracing-opentelemetry`/OpenTelemetry SDK；需要 OTLP 时在应用层引入可选桥接 crate，把同一套 Span/事件导出即可：

```rust
// 应用侧依赖（不在 fh_rpc 核心依赖内）：
// tracing-opentelemetry = "0.31"
// opentelemetry = "0.31"
// opentelemetry_sdk = { version = "0.31", features = ["rt-tokio"] }
// opentelemetry-otlp = "0.31"
//
// 概念示意：
// let tracer = opentelemetry_otlp::SpanExporter::builder()
//     .with_tonic().build()?;
// let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
//     .with_batch_exporter(tracer)
//     .build();
// let telemetry = tracing_opentelemetry::layer().with_tracer(provider.tracer("fh_rpc"));
// tracing_subscriber::registry()
//     .with(telemetry)
//     .with(tracing_subscriber::fmt::layer())
//     .init();
```

`fh.trace_id` / `fh.span_id` / `fh.parent_span_id` 与 PREAMBLE `TRACE_CONTEXT` 自动在两端传播（`propagate_trace_context` 默认 true）；关闭传播时服务端 Span 为根 Span。`Preamble`/`TraceContext` 类型不公开导出，业务不得读取或写入该私有字段。

## 2. 客户端韧性策略（WP-D2）

可选独立 crate：[`fh_rpc_ext`](../fh_rpc_ext)（独立 `[workspace]`，不修改核心依赖与 API）。组件：

- `CircuitBreaker`：`CircuitBreakerConfig { failure_rate_threshold, minimum_calls, consecutive_failure_threshold, open_duration, window, half_open_max_probes, half_open_success_threshold }`（`minimum_calls <= 4096` 与 `consecutive_failure_threshold <= 4096`，与有界观察窗口一致）；Closed 观察滑动窗口失败率与独立于时间窗口的有界连续失败序列，任一阈值触发 Open；剪枝与冷却以最新事件时间计算，迟到旧事件不会使冷却立即过期；`open_duration` 后进入 HalfOpen 允许受限探测，**所有已启动探测均结束且成功数达到阈值后**才关闭（中性/取消释放探测槽但不计成功），任一探测失败立即重新 Open。通过 RAII `BreakerPermit` 记录结果：未记录即 drop（包括准入等待期间，以及在途调用 future 被外部取消/丢弃/超时）一律按中性处理并释放半开探测槽；只有显式 `failure()` 才计为失败。
- `ConcurrencyLimiter`：信号量限流；`acquire().await` 等待许可，`try_acquire()` 立即返回 `ResourceExhausted`；许可 drop 自动释放。
- `RateLimiter`：令牌桶；`try_acquire_at(now)` 可确定性测试（桶统一保存 `std::time::Instant` 时间线：std 时间戳原样使用、tokio 时间戳经 `into_std()` 映射，显式同一时间戳在虚拟时间推进后结果稳定）；`acquire().await` 异步等待；`ResilientClient` 对已触达服务端的调用单调消耗速率令牌（后续尝试即使 pre-send 失败也不退还）；若本次调用从未有任何已发送尝试，则在 concurrency 准入失败、准入/重试等待期间因 client close/取消/截止退出，或全部尝试均以显式 pre-send 错误结束时退还令牌。
- `RetryBudget`：全局重试令牌桶，每次重试消耗 1 token，成功调用按 `refill_per_success` 补充，防止重试风暴。
- `ResilientClient`：包装 `ClientHandle` 的一元调用入口，按 `断路器 → 速率限制 → 并发许可` 顺序准入，并在内部执行重试循环：策略重试只在 `opts.idempotent == true` 且有 `RetryPolicy` 时生效（`#[fh_rpc(idempotent)]` 仅设置核心生成 stub 的默认 `CallOptions`；`ResilientClient` 调用需由调用方显式传入 `CallOptions::default().with_idempotent(true)`）；`wait_for_ready` 仅重试传输层 `Unavailable`：一元幂等调用或发送前（pre-send）错误可重试；流式调用仅可在请求流 OPEN/PREAMBLE 尚未送出时重试启动，绝不重放已发送部分请求的流；远端已返回的 `Unavailable` 不重放。`RetryPolicy` 仅对一元幂等调用生效。调用内部 handle 时清除幂等/重试/`wait_for_ready` 标记避免双重重试；重试前检查 `RetryBudget`，遵守 `RetryPolicy.total_budget`、调用截止时间、取消令牌和指数退避，重试预算令牌在真正发起下一次尝试前才扣除，退避后因关闭/截止/取消退出不会泄漏令牌；断路器的成功/失败按整次调用结果记录（含重试）：成功记成功；传输层 `Unavailable`/`Internal`/`ResourceExhausted`/`DataLoss`/`Unknown` 及远端 `Unavailable`/`Internal`/`DataLoss` 记失败；其余应用错误（如 `NotFound`、`InvalidArgument`）、本地/准入错误与取消/超时按中性处理。

```bash
cargo test --manifest-path fh_rpc_ext/Cargo.toml
cargo run --manifest-path fh_rpc_ext/Cargo.toml --example resilient
```

集成测试覆盖：服务端故障连续失败触发断路器后调用被本地快速拒绝（不再到达服务端）、恢复后关闭断路器调用恢复；非幂等调用不进行策略重试（仅发送前 pre-send 的 `wait_for_ready` 可重试）、幂等调用使用重试预算重试成功、预算耗尽后不再重试。

## 3. 只读内省/调试工具（WP-D3）

核心提供只读快照结构（`fh_rpc::introspect`）：

- `Server::services() -> Vec<ServiceInfo>`：服务名、`ServingStatus`、已注册方法的 `{ service, name, route, mode }`。
- `Server::diagnostics() -> ServerDiagnostics`：`services`、`active_connections`、`active_calls`、`shutdown`。
- `Client::diagnostics() -> Vec<EndpointDiagnostics>`：`address`、`transport`、`scope`、`healthy`、按服务排序的 `service_status`。

这些接口只返回注册信息和端点健康摘要，不暴露连接内部状态、缓冲区、`Preamble`、`TraceContext` 或任何私有字段；不提供元数据通道或远程 reflection RPC。示例：

```bash
cargo run -p fh_rpc --example inspect --all-features
```

测试 `stage_d::read_only_introspection_lists_registration_and_endpoints` 验证四种调用模式列表、端点诊断快照只读且渲染输出不含 `trace`/`preamble`/`trace_context` 私有字段。

## 4. 横切逻辑范例（WP-D4，无拦截器 API）

核心不提供拦截器 API；横切逻辑通过普通 Rust 包装组合：

- **包装生成的客户端 stub**：`AuthedGreeter` 在调用前做鉴权断言与默认参数注入（截止时间/幂等标记），调用后记录日志并透传错误；取消令牌通过 `CallOptions::with_cancel_token` 传入。与重试的交互：只有一元幂等方法（显式 `with_idempotent(true)` 或 `#[fh_rpc(idempotent)]`）才会使用 `RetryPolicy`，策略重试对一元幂等方法生效，流式方法不进行策略/幂等重试（`wait_for_ready` 仅可在请求流尚未送出时重试启动）；包装层不能重放已发送部分流的调用。取消会在任意 `.await` 点传播并由框架发送 `STREAM_RESET`/`STOP_SENDING`。
- **包装服务端实现**：`MappedGreeter` 包装业务 trait 实现，把内部错误统一映射为对外 `RpcError`（保留 `InvalidArgument`/`NotFound`/`PermissionDenied`/`Unauthenticated` 等应用错误，其余收敛为 `Internal`）；panic 仍由框架每调用独立任务兜底映射 `Internal`。

```bash
cargo run -p fh_rpc --example cookbook_wrappers --all-features
```

## 5. 类型化消息辅助层（WP-D5）

可选独立 crate：[`fh_rpc_typed`](../fh_rpc_typed)（独立 `[workspace]`，不影响核心无类型 API/性能与依赖）。它基于 `fh_rpc` 的 `serde-adapter` 特性，把 serde 派生类型包装为 `Typed<T>`：

- `Typed<T>` 实现 `Encode`/`Decode`/`DecodeOwned` 及 `ServerMessage`，编码结果与 `fh_rpc::Serde<T>` 逐字节一致；可直接作为服务契约请求/响应类型。
- `Typed::to_bytes`、`Typed::to_docbuf`、`Typed::from_bytes`、`Typed::from_docbuf` 提供与 `DocBuf` 的透明互转（同一 FhBin v2 字节，不引入额外 IDL 或线格式（serde 适配器内部仍使用 fh_data 文档模型））；`encode_doc` 可直接写入已有缓冲。
- 重新导出 serde 的 `Serialize`/`Deserialize` derive；支持嵌套结构体、枚举（单元/元组/结构体变体）、`Option`、`Vec`。
- 错误输入（空/截断/畸形/形状不匹配）返回 `DecodeError`，无 panic。

```bash
cargo test --manifest-path fh_rpc_typed/Cargo.toml
cargo run --manifest-path fh_rpc_typed/Cargo.toml --example typed_echo
```

核心 crate 不依赖 `serde`；仅启用非默认 feature `serde-adapter` 时才引入可选 `serde`。

## 6. 服务宏方法级属性（WP-D6）

`#[fh_rpc::service]` 支持方法级 `#[fh_rpc(...)]` 属性（可组合，也可写多条属性）：

| 属性 | 语义 | 限制/错误 |
|---|---|---|
| `#[fh_rpc(idempotent)]` | 生成的客户端方法自动设置 `CallOptions::with_idempotent(true)`，使其可配合 `RetryPolicy` 重试 | 仅一元方法；用于流式方法编译错误 `fh_rpc(idempotent) is only valid on unary methods` |
| `#[fh_rpc(default_deadline_ms = N)]` | 仅当调用方未显式设置 deadline 时，生成方法设置 `Duration::from_millis(N)` | `N` 必须 ≥1，否则编译错误 `default_deadline_ms must be >= 1` |
| `#[fh_rpc(compression = "gzip" \| "zstd" \| "none")]` | 生成方法设置 `CallOptions::with_compression_preference`；`"none"` 不设置偏好。客户端在实际调用时校验连接级 `MuxConfig::compression` 必须开启且算法匹配并编译了对应 feature，否则返回 `Unimplemented` | 值只能是 `gzip`/`zstd`/`none`，否则编译错误 `unsupported compression policy ...` |

未知属性名返回 `unsupported fh_rpc method attribute; expected idempotent, default_deadline_ms or compression`。属性会被宏消费，不留在规范化 trait 方法上；非 `fh_rpc` 文档/属性保留。

编译校验：`fh_rpc/tests/ui/*.rs` 负例（未知属性、非法截止时间、非法压缩值、流式幂等）与 `fh_rpc/tests/ui_pass/method_attrs.rs` 正例由 trybuild 检查；`stage_d.rs` 集成测试验证幂等重试、默认截止时间、压缩协商与错误路径；`cargo doc` 开启 `-D warnings` 无警告。
