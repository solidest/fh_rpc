# fh_rpc

> **纯 Rust 的远程过程调用框架**：无 IDL、无 schema、同主机 iceoryx2 IPC / 跨主机 TCP 自适应传输、原生 tracing。

fh_rpc 采用**自适应双传输**：同主机进程间通信自动使用 **iceoryx2 共享内存 IPC**，跨主机通信自动使用 **TCP（基于 tokio）上的轻量多路复用层**，框架根据目标地址与可用性自动识别并选择传输方式；以 **fh_data / FhBin v2** 作为序列化与数据模型，以 **Rust trait** 作为服务定义——不写 `.proto`，不做代码生成，让远程调用写起来像本地函数调用，同时保持类型安全、可流式、可取消、可观测。

> [!WARNING]
> **fh_rpc 不内置 TLS、mTLS、鉴权、授权、加密或证书管理：跨主机使用明文 TCP，同主机 IPC 数据位于共享内存（访问隔离依赖操作系统用户权限与 iceoryx2 访问控制）。**
> 跨主机线协议帧（含方法名、调用元信息与业务载荷）在网络上以明文传输，任何能访问网络路径的一方都可读取或篡改；同主机内具有相应权限的进程可能读取共享内存段。需要安全保障时，请在部署层使用 TLS 终止代理/服务网格/VPN 提供加密与认证，或自行在应用层实现鉴权。请勿在不可信网络上直接暴露默认端点。

> [!NOTE]
> 项目已按路线图完成 M0～M6 实现（对应 PRD v1.32、DESIGN v1.31）：`fh_rpc` 核心库、`fh_rpc_macros` 过程宏、双传输（iceoryx2 IPC / TCP 多路复用）、测试套件、模糊测试目标、基准脚本与示例均已落地。API 细节以 [`docs/DESIGN.md`](docs/DESIGN.md) 与 `cargo doc` 为准；实测性能与偏差见 [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)。

---

## 目录

- [特性概览](#特性概览)
- [与 gRPC 的差异](#与-grpc-的差异)
- [安装](#安装)
- [快速开始](#快速开始)
- [调用模式](#调用模式)
- [错误处理与状态码](#错误处理与状态码)
- [超时、取消与并发控制](#超时取消与并发控制)
- [连接管理、负载均衡与发现](#连接管理负载均衡与发现)
- [可观测性](#可观测性)
- [不包含的能力](#不包含的能力)
- [性能目标](#性能目标)
- [平台与兼容性](#平台与兼容性)
- [文档](#文档)
- [路线图](#路线图)

---

## 特性概览

| 能力 | 说明 |
|---|---|
| 类型即契约 | 服务接口以 Rust trait 声明，方法名与参数类型在编译期校验，无 IDL、无 schema 文件、无代码生成流水线 |
| 自适应双传输 | 同主机自动使用 iceoryx2 共享内存 IPC（零拷贝、逻辑按调用隔离的通道 slot 池与有界队列）；跨主机自动使用 TCP + 多路复用（单连接多逻辑流、每流/连接窗口流控、重置/取消）；支持 `Auto/Tcp/Ipc` 覆盖与 IPC→TCP 回退 |
| 高效编解码 | 复用 fh_data 的 FhBin v2 二进制格式，支持零拷贝文档视图与确定性输出 |
| 四种调用模式 | 一元、服务端流式、客户端流式、双向流 |
| 超时与取消 | 调用级截止时间传播；重置逻辑流（`STREAM_RESET`/`STOP_SENDING`）即取消信号 |
| 负载均衡 | 内置轮询、随机、首端点、一致性哈希、局域感知与异常端点剔除策略；可选轻量 DNS Resolver；不健康/非 Serving 端点自动摘除并可恢复 |
| 原生 tracing | 自动为每次调用创建 Span（客户端与服务端可关联）、输出关键事件与日志，无需业务埋点 |
| 安全 Rust | 核心库为安全 Rust，畸形输入不 panic、不越界；解码入口覆盖模糊测试 |

---

## 与 gRPC 的差异

| 维度 | gRPC | fh_rpc |
|---|---|---|
| 实现语言 | 多语言 Stub 与运行时 | 纯 Rust 库，无 C 核心、无进程外工具链 |
| 传输层 | HTTP/2（基于 TCP） | 自适应双传输：同主机 iceoryx2 共享内存 IPC；跨主机 TCP（tokio）+ 多路复用：逻辑流、每流窗口流控、重置语义 |
| 接口定义 | `.proto` IDL + 代码生成 | 无 IDL：Rust trait 即契约，宏仅做方法注册与路由 |
| 序列化 | Protobuf（强 schema） | fh_data / FhBin v2（无 schema 文档树），支持零拷贝 |
| 元数据 | Header / Trailer 传递 | 不提供 |
| 拦截器 | Client / Server Interceptor 链 | 不提供 |
| 安全机制 | 内置 TLS / mTLS 与认证扩展点 | 不内置；跨主机默认明文 TCP、同主机 IPC 依赖操作系统共享内存权限，由部署层或调用方承担 |
| 可观测性 | 需额外集成 OTel 等组件 | 原生 tracing：自动 Span、事件与日志 |
| 调用模式 | 一元、服务端流、客户端流、双向流 | 相同四种模式 |
| 错误模型 | gRPC Status + 详情 | 与 gRPC 对齐的状态码，应用错误另带 fh_data 详情文档 |

fh_rpc 只面向“同一技术栈内部、以 Rust 为主、服务边界清晰”的调用场景，不承诺与 gRPC 线协议互通，也不提供跨语言 SDK。

---

## 安装

在 `Cargo.toml` 中加入依赖（crate 名：`fh_rpc`）：

```toml
[dependencies]
fh_rpc = "1.0.0-rc.2"
fh_data = "0.2.0"      # 版本以 fh_rpc 实际锁定为准
tracing = "0.1"        # 框架必需依赖；用户侧还需自行配置 subscriber（如 tracing-subscriber）
```

> 核心组件为 iceoryx2（同主机 IPC）、tokio（TCP/运行时）与 fh_data，另有 bytes、tracing、getrandom、if-addrs 等轻量基础依赖；不引入额外的中间件、代理或协议栈。
>
> Cargo 特性：默认启用 `macros`（`#[fh_rpc::service]` 属性宏；使用 `default-features = false` 可关闭，此时手工实现分发仍可用）与 `ipc`（iceoryx2 共享内存传输后端；关闭或不支持平台时自动降级为仅 TCP）；可选启用 `serde-adapter` 获得 `Serde<T>` 消息包装。

---

## 快速开始

### 1. 定义服务契约并生成 Stub

服务接口就是一个 Rust trait——客户端与服务端共享同一 trait；`#[fh_rpc::service]` 属性宏在编译期展开出规范化的 trait、客户端 stub 与服务端分发器（宏只生成样板代码，不做类型系统之外的推断；不使用宏时仍可手工实现注册与分发）：

```rust
use fh_data::Doc;
use fh_rpc::{ResponseSink, RpcError};

#[fh_rpc::service]
pub trait DeviceControl {
    // 一元：无流参数、返回消息
    async fn ping(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;

    // 服务端流：通过 tx 持续发送响应消息
    async fn status_stream(&self, req: Doc<'_>, tx: ResponseSink<Doc<'_>>)
        -> Result<(), RpcError>;
}
```

- 四种调用模式由方法签名自动判定：`&self, req` → 一元；增加 `tx: ResponseSink<Resp>` → 服务端流；入参为 `RequestStream<Req>` → 客户端流；两者兼有 → 双向流。`RequestStream<Req>`/`ResponseSink<Resp>` 的泛型参数携带流式消息类型，保证宏在编译期推导完整契约。
- 方法名、请求与响应类型在编译期由编译器检查，不存在 IDL 解析与同步步骤。
- 路由名由 trait 名与方法名唯一确定（如 `DeviceControl/ping`），重复注册在端点注册时报错。
- 请求与响应类型需满足“可编码为 FhBin”的特征约束；`i64`、`String` 等裸类型通过内建转换适配，复杂类型直接使用 fh_data 的文档类型。客户端侧 `Doc<'_>` 响应映射为拥有的 `DocBuf`。

### 2. 实现服务并启动服务端

```rust
struct MyDevice;

impl DeviceControl for MyDevice {
    // 借用请求缓冲并返回借用响应时，需要显式命名生命周期
    async fn ping<'a>(&self, req: Doc<'a>) -> Result<Doc<'a>, RpcError> {
        // 从 req 中按需读取字段，直接零拷贝访问
        Ok(req)
    }

    // req 与 tx 的 '_ 是独立生命周期，实现需分别命名
    async fn status_stream<'a, 'b>(
        &self,
        req: Doc<'a>,
        tx: ResponseSink<Doc<'b>>,
    ) -> Result<(), RpcError> {
        // 通过 tx 持续发送响应消息（背压时异步等待，不丢消息）
        tx.send(&req).await
    }
}

// 绑定端点并注册生成的服务分发器
let mut server = Server::bind(addr, ServerConfig::default()).await?;
register_device_control(&mut server, MyDevice)?;
```

> 服务端默认同时暴露 iceoryx2 IPC 与 TCP 两个入口（可关闭 IPC）。TCP 选项（`TCP_NODELAY`、缓冲区等）、多路复用参数（窗口、并发流、帧载荷上限、保活）、IPC 参数（命名空间、通道队列容量、最大并发通道数、inbox 发现发布者上限 `max_inbox_publishers`、每通道借用样本上限 `max_borrowed_samples`（默认 16）、样本上限）以及传输方式（`TransportMode::Auto/Tcp/Ipc`、IPC→TCP 回退开关）通过 `TcpConfig`/`MuxConfig`/`IpcConfig`/`TransportMode` 暴露，具体见 [`docs/DESIGN.md`](docs/DESIGN.md) 8.1 节与示例工程。

### 3. 发起调用

```rust
// 示意：解析逻辑服务名到端点地址并创建客户端
let resolver = Arc::new(StaticResolver::new());
resolver.insert("DeviceControl", vec![addr]);
let config = ClientConfig {
    resolver,
    ..ClientConfig::default() // TransportMode::Auto
};
let client = Client::new(config).await?;

// 通过生成的客户端 stub 发起一元调用
let stub = DeviceControlClient::new(client.handle()); // 等价：let stub: DeviceControlClient = client.stub();
let resp: DocBuf = stub.ping(req_doc).await?;

// 带截止时间的调用
let resp = stub.ping_with(CallOptions::deadline(Duration::from_millis(500)), req_doc).await?;
```

> 服务端 `RequestStream<Req>::next()` 返回 `Req`；其中流式请求的 `Doc<'_>` 由拥有缓冲解码以满足安全 Rust 生命周期约束，非流式请求与客户端响应侧仍保持零拷贝（`DocBuf::as_doc()` / 借用请求缓冲）。详见 DESIGN 4.1/5.1 与 `examples/basic.rs`；完整可编译的快速开始见 [`examples/quickstart.rs`](fh_rpc/examples/quickstart.rs)（CI 编译并运行 `tests/readme_quickstart.rs` 校验）。

每次调用都可设置截止时间（deadline），超时后本地立即返回 `DeadlineExceeded`，并尽力向对端传播取消。流式方法返回 `ResponseStream` / `ClientStreamCall` / `BidiCall` 句柄，详见 [`docs/DESIGN.md`](docs/DESIGN.md) 4.5 节。

---

## 调用模式

| 模式 | 语义 | 典型用途 |
|---|---|---|
| 一元 RPC | 1 次请求 → 1 次响应 | 常规函数式远程调用 |
| 服务端流式 | 1 次请求 → N 条响应消息 | 查询结果分批下发、实时推送 |
| 客户端流式 | N 条请求消息 → 1 次响应 | 日志、遥测数据持续上报 |
| 双向流 | 双向各自独立收发任意数量消息 | 会话型交互、流式会话 |

传输与流语义：

- 每条 RPC 的消息承载在**逻辑流**上：一元调用使用一条双向逻辑流；流式调用按方向各用一条单向逻辑流，双向流使用一对单向逻辑流。TCP 下逻辑流由多路复用帧承载并复用在共享连接中；IPC 下每次调用使用按 `channel_id` 隔离的请求/响应逻辑通道（物理 iceoryx2 服务由有界 slot 池复用），共享内存样本零拷贝传递。
- 流式发送端除逐条 `send` 外提供 `send_batch`（`ResponseSink`/`ClientStreamCall`/`BidiCall`/`RequestSink`）：一次 `await` 等待整批消息的信用与写完成，线上仍逐消息成帧并保持相同背压/错误语义；TCP 批量按 ≤1 MiB 线上字节分片刷新（单条超过 1 MiB 的消息帧作为单帧例外独立成批），内存有界，不会一次性物化超大/无限迭代器。
- 流式发送端还提供预编码批量接口：`encode_frame` 预先把单条消息编码为完整 MESSAGE 流内帧 `Bytes`，`send_encoded_batch` 一次发送一批预编码帧并等待整批信用与写完成；重复发送同一消息组时避免重复编码，非法帧（非 MESSAGE、flags 非 0、超长或长度不符）会被拒绝。
- **传输自动选择**：默认 `Auto`——同主机目标（回环地址/本机接口地址）且 iceoryx2 服务可用时走 IPC；跨主机目标走 TCP；同主机 IPC 不可用时按配置回退 TCP 回环或返回 `Unavailable`；可通过 `TransportMode::{Tcp, Ipc}` 显式覆盖。
- TCP 下同一对端共享一条连接，并发 RPC 各占独立逻辑流（连接级窗口未耗尽时互不阻塞）；IPC 下并发调用使用独立 slot 通道或有界逻辑通道，慢调用不影响其他 slot 上的调用。
- TCP 连接建立时双方交换连接前导（协议版本与接收窗口参数）；每条逻辑流首个流内帧声明调用模式与版本，未知版本或模式返回 `Unimplemented` 并关闭流，不做静默降级。
- **背压**：TCP 下逻辑流与连接均有接收窗口，发送方在窗口信用耗尽或底层写阻塞时异步等待；IPC 下通道队列有界，发送方在信用耗尽/队列满/无法投递样本时异步等待；两种传输均不静默丢弃消息、不无界缓冲。`send_batch` 同样等待整批信用与写完成。
- 服务端在流式调用中可提前结束并返回错误；客户端取消或丢弃流时，TCP 发送 `STREAM_RESET`/`STOP_SENDING`、IPC 发送取消控制消息并结束当前调用通道，服务端必须能感知并停止处理。

---

## 错误处理与状态码

状态码集合与 gRPC 对齐，便于日志与监控口径统一；不使用元数据承载错误详情，改为**状态码 + 可选的应用错误详情文档**（fh_data 文档形式）。

| 状态码 | 数值 | 语义 |
|---|---|---|
| OK | 0 | 成功 |
| Cancelled | 1 | 调用被任一方取消，或流提前关闭 |
| Unknown | 2 | 未归类的错误 |
| InvalidArgument | 3 | 请求参数不合法（由业务或解码校验产生） |
| DeadlineExceeded | 4 | 调用超过截止时间 |
| NotFound | 5 | 目标方法或资源不存在 |
| AlreadyExists | 6 | 目标资源已存在 |
| PermissionDenied | 7 | 权限不足 |
| ResourceExhausted | 8 | 超出配额或并发上限 |
| FailedPrecondition | 9 | 系统状态不满足操作前提 |
| Aborted | 10 | 事务/并发冲突中止 |
| OutOfRange | 11 | 参数超出允许范围 |
| Unimplemented | 12 | 方法未注册或对端不支持 |
| Internal | 13 | 服务端内部错误（业务 panic 的兜底） |
| Unavailable | 14 | 连接不可用、对端不可达或被关闭 |
| DataLoss | 15 | 数据丢失或不可恢复 |
| Unauthenticated | 16 | 未认证（由应用层校验产生） |

- 调用错误区分**调用层错误**（超时、取消、连接不可用、状态码）与**应用层错误**（状态码 + fh_data 详情文档）。
- 错误类型轻量、可克隆；常见调用层错误不产生堆分配，远端消息与应用详情以共享引用携带，克隆只增加引用计数。
- 解码失败（截断、非法标签、深度超限、重复键等）映射为明确的调用错误，不 panic、不返回部分文档。
- 所有失败路径（连接断开、流重置、解码失败、超时、取消）都会被可靠释放或向上传播。

---

## 超时、取消与并发控制

- **截止时间**：由调用方设定并随请求传播到服务端，服务端在剩余时间内执行。
- **取消**：支持取消令牌或异步取消原语（遵循 Rust 异步惯例）；取消通过多路复用层的 `STREAM_RESET`/`STOP_SENDING` 控制帧向服务端传递信号，语义以“尽力通知”为准，不阻塞客户端本地返回。
- **并发限制**：端点级可配置最大并发流数、单连接最大并发流数与每秒请求上限，超限返回 `ResourceExhausted`。
- **处理器并发度**：由服务端业务通过信号量等方式自行控制，框架只负责流级别背压与拒绝。

---

## 连接管理、负载均衡与发现

- 客户端可同时维护到多个服务端地址的连接，按需建立、失败后退避重连。
- 提供可选的主/被动健康探测，不通过的目标自动移出候选集合，恢复后回归。
- 内置 **轮询（Round-Robin）**、**随机（Random）**、**首端点（PickFirst）**、**一致性哈希（ConsistentHash）**、**局域感知（LocalityAware）** 与 **异常端点剔除（OutlierEjection）** 策略，预留策略扩展点。
- 地址解析接口：静态配置或自定义 Resolver 产出端点列表供负载均衡消费；启用 `dns-resolver` feature 提供基于 Tokio `lookup_host` 的 `DnsResolver`。
- 健康检查保留 `__fh_rpc/health` 并扩展 `__fh_rpc/health/<service>` 按服务返回 `Serving`/`NotServing`/`Unknown`；优雅关闭先置 `NotServing` 再排空在途调用。
- 可选调用级重试（`RetryPolicy` + `CallOptions::idempotent`/`wait_for_ready`：策略重试仅一元幂等调用，`wait_for_ready` 对一元幂等或 pre-send 错误以及流式启动的 pre-send 阶段生效，不重放已发送部分请求，支持总预算与 Span `rpc.attempts`）；可选 TCP gzip/zstd 载荷压缩（feature `compression-gzip`/`compression-zstd`，默认关闭，连接前导协商；解压 workspace 计入连接内存预算，zstd 需要连接窗口大于其解码 workspace）。
- 本期不提供独立注册中心或 DNS-SD 实现；负载均衡粒度为“到目标端点的连接”。

---

## 可观测性

tracing 是 fh_rpc 的核心能力，而非可选插件——只要用户侧配置好 subscriber，框架即可产出数据，不强制引入 `tracing-opentelemetry` 等桥接依赖。

- 每次调用自动创建一个 Span，名称包含服务名与方法名，携带调用模式、调用状态、是否成功、耗时等字段。
- 客户端 Span 为父，服务端 Span 沿用同一 trace 上下文建立关联：框架在流前导帧中通过私有固定字段 `trace_context`（25 字节，业务不可读写）传递客户端本次调用 Span 的 `trace_id`/`span_id`，客户端与服务端 Span 分别写入 `fh.trace_id`、`fh.span_id`、`fh.parent_span_id` 字段，任意 subscriber/exporter 可据此关联；Span 同时记录 `rpc.transport = "ipc" | "tcp"` 便于观测实际选用的传输；关闭链路传播（`propagate_trace_context = false`）时服务端 Span 保持根 Span 语义。
- 在固定节点产出结构化事件：调用开始、请求编码完成、响应解码完成、调用结束、失败原因（状态码）等。
- 事件级别可配置；默认不输出 DEBUG 以下噪音，错误必带状态码与简短原因。
- 四种调用模式全部产出可关联的 Span 与统计。
- 通过 tracing 事件可向上层报告调用次数、错误计数与耗时；不内置独立指标注册中心与导出服务。

> tracing 仅用于链路观测，不属于元数据或拦截器机制；不通过 Span 向业务传递业务参数，也不暴露可被业务篡改的请求级元数据接口。

---

## 不包含的能力

以下能力**不在 fh_rpc 范围内**，框架公共 API 中不会提供对应接口：

| 能力 | 状态 | 说明 |
|---|---|---|
| 元数据（Header / Trailer） | 不提供 | 不开放请求级自定义键值头读写 API；认证令牌、租户标识等不得通过框架传递 |
| 拦截器（Interceptor） | 不提供 | 需要横切逻辑时，由用户包装生成的客户端 stub 或服务端实现 |
| 安全机制 | 不实现 | 不内置 TLS、证书校验、mTLS、鉴权、授权与加密；跨主机默认明文 TCP、同主机 IPC 依赖操作系统共享内存权限，安全部署由调用方或基础设施负责 |
| IDL 与代码生成工具链 | 不提供 | 没有 `.proto` 类文件，也没有独立编译器进程 |
| 跨语言 SDK | 不提供 | 仅 Rust；不承诺与其他 RPC 框架线协议互通 |
| 浏览器端调用 | 不提供 | 不提供 gRPC-Web 等价物 |
| 内置注册中心 | 不提供 | 仅提供解析器扩展点，由用户或配套组件实现 |
| schema 校验与消息版本协商 | 不提供 | 消息演进由调用方结合 fh_data 的键存在性与类型查询自行兼容 |
| 其他传输 | 不提供 | 仅支持 iceoryx2 IPC（同主机）与 TCP（跨主机/回退）；不提供 QUIC/UDP、HTTP/2 等替代传输 |
| 跨主机 IPC | 不提供 | iceoryx2 共享内存仅限同主机/同 IPC 命名空间；跨主机始终使用 TCP |

**部署建议**：若调用跨越不可信网络，请在 fh_rpc 外围通过隧道、VPN、服务网格或应用层加密方案保障传输安全，并自行实现鉴权与访问控制。同主机 IPC 共享内存权限隔离、容器 `/dev/shm` 与命名空间部署细节见 [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md)。

---

## 性能目标

以下为 PRD v1.32（6.1 节）性能目标。基准脚本、`alloc_probe` 与门禁脚本 `scripts/bench_gate.py` 已建立，实测与偏差说明见 [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)（release 构建、同机同网络、多次测量取中位数）：

| 指标 | 条件 | 达标线 |
|---|---|---|
| 一元热路径端到端延迟 | 同主机（IPC 或回环 TCP）、小消息（< 1 KB） | ≤ 0.5 ms（p50） |
| 一元吞吐 | 同主机、小消息、单连接/单 IPC 通道 | ≥ 50,000 次/秒（p50） |
| 流式吞吐 | 同主机、单向流持续发送 | ≥ 500 MB/s |
| 编解码开销 | 典型小文档 FhBin 编 + 解 | 不低于 fh_data 自身基准的 80% |
| 内存开销 | 空闲端点 / 每条在途调用 | 空闲端点 < 256 KB；每条在途调用额外堆分配 ≤ 2 次 |

最新实测摘要（2026-12-17 阶段 C 复测，Apple M5 Max，门禁 3 次重复中位数）：IPC 一元延迟 ~14.7 µs（~68k 次/秒顺序调用；32 并发 ~171k 次/秒）、回环 TCP ~31.7 µs（~31.5k 次/秒顺序调用；32 并发 ~104k 次/秒）；流式：TCP 服务端流 32×1 KiB `send_batch` ~499 MiB/s（~523 MB/s 达标）、预编码批量 ~514 MiB/s（~539 MB/s）、逐消息 ~307 MiB/s（~322 MB/s，waiver），TCP 客户端流 8×4 KiB `send_batch` ~540 MiB/s、预编码批量 ~547 MiB/s、逐消息 ~555 MiB/s（~582 MB/s 达标），TCP 大消息 ~1.37–2.78 GB/s；IPC 服务端流 ~1.20–1.42 GiB/s（8×16 KiB ~4.60 GiB/s）、客户端流 ~1.26–1.94 GiB/s（8×64 KiB ~7.27 GiB/s）；空闲端点堆内存 TCP ~14.84 KB / IPC ~171.6 KB，IPC 活跃 slot ~4.150 MB（确定性 9 并发 hold 采样，紧贴 4 MiB 门禁），空闲 CPU ~0.00–0.66%；稳态每调用总堆分配 TCP ~14.65 次 / IPC ~15.09 次（`alloc_probe` 计数口径；框架调用状态口径 ≤2 次）；跨进程 IPC 强杀服务端后调用快速返回 `Unavailable`。TCP 单连接顺序吞吐偏差原因见基准报告。

---

## 平台与兼容性

- 纯 Rust 库，需要当前稳定 Rust 工具链；不支持大端目标（编译期报错）。
- 平台支持：iceoryx2 IPC 需要启用默认 `ipc` feature 且运行在 iceoryx2 支持的目标上；容器部署需共享 IPC 命名空间与共享内存目录（如 `/dev/shm`）。不支持或关闭 `ipc` 时 `Auto` 自动只使用 TCP。
- 序列化格式与 fh_data 对齐：仅支持 **FhBin version 2**，单文档上限 4 GiB，嵌套深度上限 128；版本不匹配返回明确错误而非静默兼容。
- 单消息大小上限：`max_message_size` 默认 64 MiB，可配范围至 `u32::MAX` 字节；超限返回 `ResourceExhausted`，大载荷应走流式多消息。TCP 下接收缓冲（含流内帧重组）以声明的流/连接接收窗口为硬上限，单个流内帧总长不得超过窗口；发送大于默认窗口（流 256 KiB / 连接 4 MiB）的单条消息需增大 `MuxConfig` 窗口配置，或改用流式多条消息。IPC 下 `ipc.sample_payload_limit` 至少为 522 字节（容纳最大 PREAMBLE 与 STATUS 固定开销），预编码请求帧同样受该上限约束；`()` 规范编码为 FhBin 空对象，并兼容解码旧版 `len=0` 空载荷。
- 依赖获取：按要求 `fh_data` 作为本地项目库的路径+版本依赖使用（`fh_rpc/Cargo.toml`：`path = "../../fh_data", version = "0.2.0"`），本仓库不内置 `fh_data`；构建或 CI 需在相邻目录提供 `/Users/solidest/Desktop/FastHIL/fh_data`（或等价 `../../fh_data`）源码。
- 线协议自身版本化：流起始声明协议版本与调用模式（当前协议版本 2），未知版本或模式返回 `Unimplemented` 并关闭流。
- 依赖版本（iceoryx2、tokio、fh_data）在 `Cargo.lock` 中锁定，由 CI 持续验证。

---

## 文档

| 文档 | 内容 |
|---|---|
| [`README.md`](README.md)（本文） | 产品概览、安装、最小示例与不包含项声明 |
| [`docs/PRD.md`](docs/PRD.md) | 产品需求、功能需求、行为规格与验收标准（v1.32） |
| [`docs/DESIGN.md`](docs/DESIGN.md) | 技术设计：trait 宏、调用协议与流帧格式、状态消息、iceoryx2 IPC / TCP 双传输与自动选择（v1.31） |
| [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) | 基准环境、复现命令、实测结果与偏差说明 |
| [`docs/COOKBOOK.md`](docs/COOKBOOK.md) | 生态扩展：OTel/Prometheus 指标、韧性客户端、只读内省、横切包装、typed 消息与宏属性 |
| [`docs/RELEASE.md`](docs/RELEASE.md) | 1.0 版本策略（SemVer）、弃用策略、API 快照锁与发布检查清单 |
| [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md) | 部署与安全边界：IPC 共享内存权限隔离、明文 TCP 外围防护（不含内置 TLS） |
| [`docs/COVERAGE.md`](docs/COVERAGE.md) | 覆盖率采集命令、CI 作业与基线记录 |
| [`docs/release/RELEASE_NOTES_1.0.0-rc.2.md`](docs/release/RELEASE_NOTES_1.0.0-rc.2.md) | 1.0.0-rc.2 发布说明与迁移指引 |
| [`CHANGELOG.md`](CHANGELOG.md) | 版本演进与不兼容变更记录 |

---

## 路线图

| 阶段 | 内容 | 状态 |
|---|---|---|
| M0 | 服务契约与内部协议设计，形成 DESIGN 初稿 | 已完成（[DESIGN v1.31](docs/DESIGN.md)） |
| M1 | 一元调用、编解码与双传输闭环（同主机 IPC + 跨主机/回环 TCP、自动选择与回退）；基准脚本校准性能目标 | 已完成 |
| M2 | 三种流式调用（背压、提前结束与取消语义） | 已完成 |
| M3 | 错误、超时与连接管理 | 已完成 |
| M4 | 负载均衡与地址解析 | 已完成 |
| M5 | 可观测性完善 | 已完成 |
| M6 | 性能调优与文档收尾 | 已完成（基准报告见 [BENCHMARKS](docs/BENCHMARKS.md)） |

里程碑为阶段划分，不绑定具体日期。
