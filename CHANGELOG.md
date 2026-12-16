# 变更记录

本文件记录 fh_rpc 的版本演进与不兼容变更。

格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循语义化版本规则。

> 项目尚未发布正式版本；以下记录设计演进与首版实现交付。

---

## [未发布]

### 新增（0.1.0 实现交付）

- 实现 `fh_rpc` 核心库：`RpcError`/`StatusCode`、消息编解码契约与内建类型、流内帧/PREAMBLE/STATUS/连接前导/MuxFrame/IPC 信封编解码、TCP 多路复用（逻辑流、每流/连接窗口信用流控、重置/取消/迟到数据信用回收）、iceoryx2 IPC 后端（每调用 `req/resp/c2s/s2c` 通道 + inbox 发现、有界样本队列信用背压、共享内存样本零拷贝解码、对端退出与遗留通道清理）、端点并发/速率拒绝、截止时间与取消、panic 兜底、连接池/退避重连、Resolver/LoadBalancer（RoundRobin、Random）/被动+主动健康检查、原生 tracing Span/事件、`serde-adapter`。
- 实现 `fh_rpc_macros`：`#[fh_rpc::service]` 属性宏，trait RPITIT 规范化（显式生命周期）、客户端 stub、服务端分发器与注册函数；支持 `name`/`register_fn` 覆盖以及禁用宏时的手工注册分发。
- 添加测试：单元（编解码、流控/流状态机、传输选择器矩阵、配置边界、LB/Resolver、取消、错误模型、消息契约）、回环 TCP 与真实 iceoryx2 IPC 双传输集成矩阵（四种调用模式、状态码/详情、背压与信用回收、取消/超时/丢弃清理、拒绝路径、panic 隔离、重连、IPC 通道隔离/池上限/样本上限/对端退出、自动选择与回退、LB/健康恢复）、trace 关联与级别测试、协议违例测试、手工分发测试、配置/feature 降级测试、`serde-adapter` 测试。
- 添加 `fuzz/` 目标（`frame_decode`、`ipc_envelope_decode`、`mux_decode`、`doc_decode`）、`benches/rpc_bench.rs` criterion 基准与示例（`examples/basic.rs`、`examples/tracing_lb.rs`）。

### 文档

- 新增 `README.md` v1.0：产品概览、与 gRPC 差异对照、安装与最小示例、不包含项声明、性能目标、兼容性与路线图。
- 新增 `docs/PRD.md` v1.0：产品定位、六项核心目标、功能需求（FR-01～FR-14）、非功能需求、行为规格（BR-01～BR-14）、验收标准（AC-01～AC-12）、交付物与里程碑。
- 新增 `docs/DESIGN.md` v1.0：crate 结构、trait 宏展开、线协议与流帧格式、quinn 集成、状态码映射、超时取消与并发控制、负载均衡与健康检查、tracing 集成、资源与性能设计、测试与 CI 方案。
- 新增 `CHANGELOG.md`（本文件）。

### 变更

- **实现同步与基准校准（PRD v1.5、DESIGN v1.4）**
  - PRD v1.4 → v1.5：补充 6.1 节基准校准说明与 `docs/BENCHMARKS.md` 引用，记录开放问题 3 的校准结果（目标保留并记录偏差原因）。
  - DESIGN v1.3 → v1.4：同步实现细节——IPC 通道服务包含 `req/resp/c2s/s2c` 与 `<ns>/inbox` 发现、控制消息内部新增 `CREDIT`（`reserved` 携带信用数）、`RequestStream<Req>::next()` 返回 `Req`（流式请求 `Doc` 以拥有缓冲解码）、`ipc.sample_payload_limit` 按帧载荷上限校验、tracing Span 元数据静态名 `fh_rpc.client`/`fh_rpc.server` 与完整逻辑名 `span.name` 字段、健康探测不创建调用级 Span、基准报告路径。
  - 新增 `docs/BENCHMARKS.md`：环境快照、复现命令、实测结果与未达标项偏差说明。
- **传输层升级为同主机 iceoryx2 IPC / 跨主机 TCP 自适应双传输（PRD v1.4、DESIGN v1.3）**
  - PRD v1.3 → v1.4：传输层改为双传输自适应架构；重写 FR-04（同主机 iceoryx2 共享内存 IPC、跨主机 TCP + 多路复用、自动识别与选择规则、双入口服务端、IPC 有界队列背压、零拷贝、取消与进程退出感知、安全边界）；新增 BR-15（自动选择规则）与 AC-13（自适应传输选择）；同步术语、架构图、场景、FR-05/FR-09、5.8 不包含能力、性能条件、鲁棒性/兼容性/依赖、风险表与开放问题裁决第 7 项、交付物与里程碑。
  - DESIGN v1.2 → v1.3：新增统一传输抽象与传输选择器（6.10、8.4、8.5）；新增 iceoryx2 IPC 传输绑定设计（服务命名空间、每调用独立请求/响应通道、受检 `IpcEnvelope`、共享内存零拷贝解码、有界队列阻塞投递背压、控制消息取消、对端退出清理）；保留 TCP 多路复用绑定并明确公共调用协议与传输绑定分层；扩展配置（`TransportMode`、`IpcConfig`、`local_ips`、`allow_ipc_fallback_to_tcp`、平台/feature 降级）、依赖（iceoryx2、if-addrs）、错误映射、Span 字段 `rpc.transport`、资源预算、鲁棒性、测试矩阵与追溯矩阵。
  - README/CLAUDE/CHANGELOG 同步双传输描述、安全警示（明文 TCP + 共享内存权限）、features（默认 `ipc`）、安装说明、调用语义、测试要求与版本引用。
- **文档审阅修正（PRD v1.3、DESIGN v1.2）**
  - 流式方法类型参数化：`RequestStream<Req>` / `ResponseSink<Resp>`，宏据此推导流式请求/响应消息类型；客户端流式句柄 `send`/`finish`/`finish_send`/`message` 统一为 `async fn`。
  - 线协议修正：PREAMBLE `trace_context` 更正为 25 字节并给出总长上限 303 字节；连接前导改为 22 字节并增加 `reject_reason`；MuxFrame `flags`/控制帧精确 `payload_len`/`STREAM_OPEN.kind`/`WINDOW_UPDATE` 校验规则补全；`max_mux_frame_payload` 统一为发送分片配置（默认 16 KiB）+ 接收协议硬上限 64 KiB；`max_message_size` 与 STATUS 固定开销（522 字节）/ `max_status_detail_size`（默认 64 KiB）分别定义并避免 u32 溢出。
  - 未知版本/模式统一使用 `STREAM_RESET(0x07 UNIMPLEMENTED)`，明确 STATUS 与 RESET 优先级（先完整解析 STATUS 后忽略后续 RESET）。
  - 流控修正：规定重置/取消/丢弃缓冲及迟到 `STREAM_DATA` 立即以 `WINDOW_UPDATE(0)` 归还连接级信用；将“背压下互不阻塞”承诺限定为连接窗口未耗尽前提（PRD FR-04.3/BR-09/AC-06）。
  - API/模型修正：`DocBuf` 改为 `as_doc(&self) -> Doc<'_>`（移除不可实现的 `Deref`）；说明服务端分发 future 持有缓冲且借用跨 `.await` 的合法方案；`RpcError` 增加 `raw_code`、修正大小与分配口径；移除内置 `EndpointStats` 公共 API 与 `PropagatorLayer`/`tracing-subscriber` 依赖，改为框架运行时生成并写入 Span 字段关联；新增 Cargo features 表（`macros` 默认启用、`serde-adapter` 可选）。
  - 其他修正：`Random::seed(u64)` 可注入种子；健康检查字段拆分为 `passive_unhealthy_threshold`/`unhealthy_threshold`/`healthy_threshold`，`fallback_to_all_endpoints` 语义明确；截止时间使用 `checked_add` 饱和处理；大端检测改为 `#[cfg(target_endian = "big")] compile_error!`；配置上下界明确；健康探测不创建调用级 Span；清理编辑残留与里程碑 M0/M1、Stub 路径描述。
- **传输层由 QUIC 改为 TCP（PRD v1.2、DESIGN v1.1）**
  - PRD v1.1 → v1.2：将领域模型中的 quinn/QUIC 替换为「TCP（tokio）+ 框架内置轻量多路复用层」；重写 FR-04；更新术语、架构图、与 gRPC 差异对照、行为规格（BR-02/03/09/13）、风险表与 10.2 节开放问题（新增传输安全与多路复用两项裁决）。
  - DESIGN v1.0 → v1.1：新增连接前导（20 字节）与多路复用帧（14 字节头：`STREAM_OPEN/DATA/FIN/RESET`、`STOP_SENDING`、`WINDOW_UPDATE`、`PING/PONG`、`GOAWAY`），逻辑流 ID 空间与每流/连接窗口信用流控（6.2、6.9 节）；重写第 7、8 章为 TCP 连接与多路复用运行时/配置；移除 `CryptoConfig` 匿名 TLS 方案，默认改为真正明文 TCP；同步错误映射、资源预算、测试与追溯矩阵。
  - README：安全警示改为明文 TCP；特性/差异/调用模式/超时取消/不包含能力/兼容性/文档版本同步为 TCP 多路复用方案。
  - CLAUDE.md：同步传输描述、依赖、健壮性策略（多路复用帧与流控约束）及测试要求。
  - 移除依赖 `quinn`；核心运行时依赖收敛为 `tokio`、`fh_data`、`bytes`、`tracing`、`getrandom`。
  - 新增风险声明：TCP 网络层丢包导致同连接逻辑流队头阻塞（TCP 固有限制）；应用层逻辑流仍由窗口流控隔离。
- **PRD v1.0 → v1.1**
  - 明确默认传输模式的实现语义：QUIC 规范强制 TLS 1.3 握手，默认 `CryptoConfig::Anonymous` 为匿名自签证书 + 关闭证书校验（无身份认证）（FR-04.5）。
  - 新增单消息大小上限需求：`max_message_size` 默认 64 MiB，可配范围至 `u32::MAX` 字节，超限返回 `ResourceExhausted`（FR-05.6）。
  - 明确客户端/服务端 Span 关联方式：流前导帧中的框架私有 `trace_context` 字段（FR-13.2）。
  - 记录 10.2 节开放问题的裁决结论：链路上下文关联、流式帧边界（长度前缀帧 + quinn 流控）、性能数字待 M1 校准、单消息大小上限。
  - 更新风险表“不内置 TLS 带来的安全误解”的应对措施。
- **README 对齐 PRD v1.1 / DESIGN v1.0**
  - 安全警示与“不包含的能力”表补充匿名 QUIC 说明。
  - 快速开始示例改为与 DESIGN 一致的 `#[fh_rpc::service]` 属性宏写法，并补充 `Doc` → `DocBuf` 客户端类型映射、单消息大小上限、tracing 链路字段传递说明。
  - 文档地图与路线图状态更新。
- **DESIGN v1.0 对齐 PRD v1.1**
  - 更新对应需求版本与传输安全措辞澄清说明（已同步至 PRD 与 README）。

### 计划中（0.1.0）

- 核心库、宏与生成器（D1、D2）
- 测试套件：单元、集成、模糊、基准（D3）
- 示例工程（D4）
- 实现完成后按里程碑 M0～M6 逐步交付（见 `docs/PRD.md` 第 9 章与 `docs/DESIGN.md` 第 17 章）
