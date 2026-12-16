# fh_rpc 详细设计文档（DESIGN）

| 项 | 内容 |
|---|---|
| 文档名称 | fh_rpc 详细设计文档 |
| 对应需求 | [`docs/PRD.md`](PRD.md) v1.1 |
| 文档版本 | v1.0 |
| 状态 | 草案（待评审） |
| 日期 | 2026-12-16 |
| 关联文档 | `README.md`、`docs/PRD.md`、`CHANGELOG.md` |

### 修订记录

| 版本 | 日期 | 变更说明 |
|---|---|---|
| v1.0 | 2026-12-16 | 首版设计：crate 结构、trait 宏展开、线协议与流帧格式、quinn 集成、状态码映射、超时取消、连接管理/负载均衡、tracing 集成、资源与性能策略，并裁决 PRD 10.2 节全部开放问题。 |

---

## 目录

1. [设计目标与约束](#1-设计目标与约束)
2. [总体架构与 crate 结构](#2-总体架构与-crate-结构)
3. [公共类型与错误模型](#3-公共类型与错误模型)
4. [服务定义与 trait 宏](#4-服务定义与-trait-宏)
5. [编解码与消息模型](#5-编解码与消息模型)
6. [线协议与流帧格式](#6-线协议与流帧格式)
7. [端点、连接与调用运行时](#7-端点连接与调用运行时)
8. [quinn 集成与传输配置](#8-quinn-集成与传输配置)
9. [超时、取消与并发控制](#9-超时取消与并发控制)
10. [负载均衡、地址解析与健康检查](#10-负载均衡地址解析与健康检查)
11. [可观测性设计](#11-可观测性设计)
12. [资源管理与性能设计](#12-资源管理与性能设计)
13. [鲁棒性与安全边界](#13-鲁棒性与安全边界)
14. [测试、基准与 CI](#14-测试基准与-ci)
15. [开放问题裁决](#15-开放问题裁决)
16. [需求追溯矩阵](#16-需求追溯矩阵)
17. [里程碑与模块对应](#17-里程碑与模块对应)

---

## 1. 设计目标与约束

本设计遵循 PRD 的六项目标（类型即契约、QUIC 原生、高效编解码、能力完整而克制、可观测原生、纯 Rust）以及以下硬约束：

| 约束 | 设计落点 |
|---|---|
| 不提供元数据、拦截器、安全机制 API | 线协议中除调用必需的固定字段（方法名、模式、截止时间、框架私有链路字段）外，不承载任何用户可读写键值对；公共 API 中不存在相应接口 |
| 仅依赖 quinn 与 fh_data 两个核心组件 | 运行时的必需依赖为 `quinn`、`fh_data`、`tokio`（quinn 的运行时前提）、`bytes`、`tracing`、`getrandom`；宏 crate 的 `syn`/`quote` 仅为编译期依赖 |
| 无 IDL | 服务契约由 Rust trait 声明，宏只做编译期代码生成 |
| 畸形输入不 panic | 所有解码入口返回 `Result`，长度与深度在读取前校验；帧解析使用受检切片读取 |
| 默认明文传输 | 默认使用 `CryptoConfig::Anonymous`（见 8.3 节），无身份校验、无证书管理 |
| 固定协议版本 | 协议版本 `PROTOCOL_VERSION = 1`；未知版本返回 `Unimplemented` 并关闭流 |

---

## 2. 总体架构与 crate 结构

### 2.1 分层

```mermaid
flowchart TB
    subgraph APP["应用层"]
        ST["服务 Trait 实现"]
        SC["生成的客户端 Stub"]
    end
    subgraph RPC["fh_rpc 核心"]
        SRV["Server 端点"]
        CLI["Client 端点"]
        RT["调用运行时<br/>编码/解码 · 状态码 · 截止时间 · 取消 · tracing"]
        FR["帧编解码 frame/proto"]
        LB["连接池 · Resolver · LoadBalancer · 健康检查"]
    end
    subgraph DEP["核心依赖"]
        FD["fh_data（Doc / FhBin v2）"]
        QN["quinn（QUIC 连接 / 流）"]
        TR["tracing"]
    end

    ST --> SRV
    SC --> CLI
    SRV --> RT
    CLI --> RT
    CLI --> LB
    LB --> QN
    RT --> FR
    RT --> FD
    RT --> TR
    FR --> QN
```

### 2.2 crate 划分

仓库包含两个 crate：

| crate | 类型 | 职责 |
|---|---|---|
| `fh_rpc` | 库 | 端点、调用运行时、线协议、编解码集成、tracing、负载均衡 |
| `fh_rpc_macros` | proc-macro | `#[fh_rpc::service]` / `fh_rpc::service!` 宏：trait 规范化、客户端 stub、服务端分发器生成 |

`fh_rpc` re-export 宏：`pub use fh_rpc_macros::service;`。`fh_rpc_macros` 只是编译期依赖，不进入运行时依赖图。

### 2.3 `fh_rpc` 模块布局

```
fh_rpc/src/
├── lib.rs            公共导出与 crate 文档
├── config.rs         ServerConfig / ClientConfig / EventLevel
├── error.rs          StatusCode / RpcError
├── message/
│   ├── mod.rs        Encode / Decode / DecodeOwned / ServerMessage
│   ├── builtins.rs   Doc / DocBuf / 裸类型实现
│   ├── stream.rs     RequestStream / ResponseSink
│   └── serde.rs      （feature = "serde-adapter"）serde 适配
├── proto/
│   ├── mod.rs        协议常量、版本、帧类型、错误码
│   ├── frame.rs      Frame 头与载荷的编码/解码（受检）
│   └── preamble.rs   流前导帧结构
├── cancel.rs         CancelToken / CancelHandle
├── transport/
│   ├── mod.rs        连接建立封装、CryptoConfig
│   └── pool.rs       连接池、重连与退避
├── client/
│   ├── mod.rs        Client / ClientHandle / CallOptions
│   ├── call.rs       一元与流式调用驱动
│   ├── resolver.rs   Resolver trait / StaticResolver
│   ├── lb.rs         LoadBalancer trait / RoundRobin / Random
│   └── health.rs     主动与被动健康检查
├── server/
│   ├── mod.rs        Server / ServerConfig
│   ├── registry.rs   方法注册表与冲突检测
│   ├── dispatch.rs   生成的 Service 注册入口
│   └── conn.rs       连接驱动与流接入
└── trace.rs          事件级别、Span 字段、传播 Layer
```

### 2.4 依赖清单

| 依赖 | 用途 | 必需性 |
|---|---|---|
| `quinn` | QUIC 传输 | 必需 |
| `fh_data` | 文档模型与 FhBin v2 编解码 | 必需 |
| `tokio` | 异步运行时（quinn 前提）、同步原语 | 必需 |
| `bytes` | 零拷贝缓冲共享（`Bytes`/`BytesMut`） | 必需 |
| `tracing` | 原生可观测 | 必需 |
| `getrandom` | 生成 trace_id / span_id | 必需 |
| `syn`/`quote`/`proc-macro2` | 宏实现 | 仅 `fh_rpc_macros` |
| `serde` | `serde-adapter` 特性 | 可选 |

---

## 3. 公共类型与错误模型

### 3.1 状态码

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum StatusCode {
    Ok = 0,
    Cancelled = 1,
    Unknown = 2,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    ResourceExhausted = 8,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
}
```

未知数值在解码时映射为 `Unknown`（保留原始数值于内部），保证前向兼容。数值与 gRPC 对齐（PRD FR-07）。

### 3.2 `RpcError`

```rust
#[derive(Debug, Clone)]
pub struct RpcError {
    code: StatusCode,
    /// 简短原因，远程来源时由对端 STATUS 帧携带（上限 512 字节 UTF-8）
    message: Option<Arc<str>>,
    /// 应用层错误详情，FhBin v2 文档字节；共享引用计数，克隆不复制
    detail: Option<Bytes>,
    /// 错误来源：本地传输/本地逻辑/远端应用
    origin: Origin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// 调用层：超时、取消、连接不可用、流重置等
    Transport,
    /// 调用层：解码失败、参数校验等本地产生
    Local,
    /// 应用层：对端返回的状态码（可带详情文档）
    Remote,
}
```

设计要点：

- 错误对象固定大小（记录体 < 32 字节），常见调用层错误（`DeadlineExceeded`、`Cancelled`、`Unavailable`）**不产生堆分配**；`Arc<str>` 与 `Bytes` 只在存在远端消息或应用详情时分配，克隆只增加引用计数。
- 应用层错误详情访问：
  ```rust
  impl RpcError {
      pub fn code(&self) -> StatusCode;
      pub fn message(&self) -> Option<&str>;
      pub fn is_remote(&self) -> bool;
      /// 将详情字节零拷贝解码为 fh_data 文档
      pub fn detail(&self) -> Option<Doc<'_>>;
  }
  ```
- 调用层错误（`origin ∈ {Transport, Local}`）与远端应用错误（`origin == Remote`）通过 `origin` 区分，满足 PRD FR-07.1；应用错误详情以 FhBin v2 文档字节承载于 `detail`，在 `STATUS` 帧中传输。

### 3.3 状态码产生源头映射

| 场景 | 状态码 | 来源 | 产生位置 |
|---|---|---|---|
| 正常完成 | `Ok` | — | 服务端 STATUS 帧 |
| 客户端丢弃调用 / 显式取消 | `Cancelled` | Transport | 客户端；服务端由 RESET 错误码感知 |
| 流被对端提前关闭（无 STATUS） | `Cancelled` | Transport | 接收方 |
| 截止时间到期 | `DeadlineExceeded` | Transport/Local | 两端各自计时；以先到者为准 |
| 请求解码失败 | `InvalidArgument` | Local（服务端）→ Remote（客户端） | 服务端返回错误状态 |
| 响应解码失败 | `Internal` | Local | 客户端（对端产出非法载荷） |
| 参数校验由业务返回 | 业务指定 | Remote | 服务端 |
| 方法未注册 / 未知协议版本 / 未知模式 | `Unimplemented` | Remote | 服务端 |
| 并发流数超限 / 速率超限 | `ResourceExhausted` | Remote | 服务端 |
| 单消息超限 | `ResourceExhausted` | Remote / Transport | 两端 |
| 业务处理 panic | `Internal` | Remote | 服务端（任务捕获） |
| 连接建立失败 / 连接关闭 / 对端不可达 | `Unavailable` | Transport | 客户端 |
| 业务返回的表内其他状态码 | 原样 | Remote | 服务端 |
| 其余未分类错误 | `Unknown` | 相应来源 | — |

---

## 4. 服务定义与 trait 宏

### 4.1 调用模式与用户书写签名

服务 trait 中方法的参数与返回类型决定调用模式。框架约定四种形态（`Req`/`Resp` 为任意可编码类型，如 `Doc<'_>`、`i64`、`String`）：

| 模式 | trait 方法签名（用户书写） | 说明 |
|---|---|---|
| 一元（Unary） | `async fn m(&self, req: Req) -> Result<Resp, RpcError>;` | 请求与响应各一条消息 |
| 服务端流（ServerStream） | `async fn m(&self, req: Req, tx: ResponseSink) -> Result<(), RpcError>;` | 返回 `Ok(())` 表示正常结束；`Err(e)` 以 `e.code()` 结束流 |
| 客户端流（ClientStream） | `async fn m(&self, req: RequestStream) -> Result<Resp, RpcError>;` | 从 `RequestStream` 读取直到请求方向 FIN |
| 双向流（Bidi） | `async fn m(&self, req: RequestStream, tx: ResponseSink) -> Result<(), RpcError>;` | 两个方向独立收发 |

模式判定规则（宏在编译期按第二个参数与返回类型判定，不满足任一形态时给出编译错误）：

- 返回 `Result<_, RpcError>` 且无 `ResponseSink` 与 `RequestStream` → Unary；
- 含 `tx: ResponseSink`、入参非流 → ServerStream；
- 入参为 `RequestStream`、无 `tx` → ClientStream；
- 两者都有 → Bidi。

### 4.2 宏的输入与展开

用户书写：

```rust
use fh_data::Doc;
use fh_rpc::{RpcError, ResponseSink};

#[fh_rpc::service]
pub trait DeviceControl {
    /// 一元：ping
    async fn ping(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;

    /// 服务端流：状态推送
    async fn status_stream(&self, req: Doc<'_>, tx: ResponseSink)
        -> Result<(), RpcError>;
}
```

`#[fh_rpc::service]` 展开为三部分（生成物放入与 `DeviceControl` 同名的隐藏模块 `__fh_rpc_device_control`，不污染用户命名空间）：

1. **规范化 trait 声明**（保留用户命名空间中的 `DeviceControl`）：
   将 `async fn` 规范化为显式 RPITIT，并补上 `Send` 约束与生命周期：

   ```rust
   pub trait DeviceControl: Send + Sync + 'static {
       fn ping<'a>(&'a self, req: Doc<'a>)
           -> impl Future<Output = Result<Doc<'a>, RpcError>> + Send + 'a;
       fn status_stream<'a>(&'a self, req: Doc<'a>, tx: ResponseSink)
           -> impl Future<Output = Result<(), RpcError>> + Send + 'a;
   }
   ```

   用户实现仍写 `async fn`（与 RPITIT 兼容），无需 `#[async_trait]` 宏或 `Box`。

2. **客户端 Stub**：

   ```rust
   pub mod __fh_rpc_device_control {
       pub struct DeviceControlClient { inner: fh_rpc::ClientHandle }
       impl DeviceControlClient {
           pub async fn ping(&self, req: impl Encode) -> Result<DocBuf, RpcError>;
           pub async fn ping_with(&self, opts: CallOptions, req: impl Encode)
               -> Result<DocBuf, RpcError>;
           // 流式方法返回可交互句柄，见 4.5 节
           pub async fn status_stream(&self, req: impl Encode)
               -> Result<ResponseStream<DocBuf>, RpcError>;
       }
       pub struct DeviceControlService<S>(pub S);
   }
   fn register_device_control<S: DeviceControl + 'static>(
       server: &mut fh_rpc::Server, svc: S) -> Result<(), fh_rpc::RegisterError>;
   ```

   客户端返回值类型由**类型映射**决定（见 4.4 节）。

3. **服务端分发器**：
   生成 `ServiceDescriptor`，包含 `service_name = "DeviceControl"`、方法表（方法名、调用模式、分发函数指针）。分发函数签名为：

   ```rust
   type DispatchFn = fn(
       svc: Arc<dyn Any + Send + Sync>,
       call: ServerCall,           // 帧读取、ResponseSink、取消令牌、deadline
   ) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>>;
   ```

   每个方法在分发函数内完成：按模式读取请求帧 → `Decode<'a>` 解码（零拷贝借用读缓冲）→ `Box::pin(impl Trait 的 future)` 等待业务实现 → 写响应帧/状态帧。**每次调用一次 `Box::pin`（1 次堆分配），这是每在途调用额外分配预算（PRD 6.1：≤ 2 次）的主要构成。**

宏不执行类型系统之外的推断、不解析其他文件、不做运行时反射。**禁用/不写宏时**，用户可手工实现 `ServiceDescriptor` 与 `DispatchFn`（均为公共 API），框架行为完全一致（对应 AC-01）。

### 4.3 方法路由与命名冲突

- 方法完整路由名：`"{trait 名}/{方法名}"`，例如 `"DeviceControl/ping"`。
- `service!` 支持可选属性 `#[fh_rpc(name = "...")]` 覆盖 trait 名部分；未指定时使用 trait 标识符原文。
- 服务注册在 `Server::register` 时写入 `ServiceRegistry`：
  ```rust
  struct ServiceRegistry { methods: HashMap<String, MethodEntry> }
  ```
  同一完整路由名重复注册返回 `RegisterError::AlreadyRegistered(route)`（PRD FR-01.2）。
- 以 `__fh_rpc/` 为前缀的方法名保留给框架（如健康检查），用户注册返回 `RegisterError::ReservedName`。
- 未知路由在派发时返回 `Unimplemented` 状态帧并关闭流。

### 4.4 消息类型的客户端/服务端映射

服务端一侧，请求文档可以零拷贝借用接收缓冲（`Doc<'a>`）；客户端一侧，响应数据来自网络缓冲，必须拥有其生命周期。为此定义：

```rust
/// 服务端侧可解码的请求类型：可借用输入缓冲
pub trait Decode<'de>: Sized {
    fn decode(src: &'de [u8]) -> Result<Self, DecodeError>;
}

/// 客户端侧可拥有的响应类型
pub trait DecodeOwned: Sized {
    fn decode_owned(src: Bytes) -> Result<Self, DecodeError>;
}

/// 可编码为 FhBin 的类型
pub trait Encode {
    fn encode(&self, out: &mut Vec<u8>) -> Result<(), EncodeError>;
}

/// 服务端返回类型到客户端拥有类型的映射
pub trait ServerMessage: Encode {
    type Owned: DecodeOwned;
}
```

类型映射规则（宏据此生成客户端返回值）：

| trait 中的类型 | 服务端入参 | 客户端返回值 | 说明 |
|---|---|---|---|
| `Doc<'a>` | `Doc<'a>`（零拷贝） | `DocBuf` | 拥有缓冲的文档，`Deref<Target = Doc<'_>>` |
| `i64` / `u64` / `i32` / `u32` / `f64` / `bool` | 原类型 | 原类型 | 单值根节点编码 |
| `String` / `Vec<u8>` | 原类型 | 原类型 | 解码时复制 |
| `()` | `()` | `()` | 空消息（编码为空文档） |
| `T: Encode + DecodeOwned` 自定义类型 | 原类型 | 原类型 | 见 5.4 节 |

### 4.5 流式方法在客户端侧的形态

| 模式 | 客户端 API（生成） |
|---|---|
| Unary | `async fn m(&self, req) -> Result<Owned, RpcError>` |
| ServerStream | `async fn m(&self, req) -> Result<ResponseStream<Owned>, RpcError>`<br>`ResponseStream::message(&mut self) -> Option<Result<Owned, RpcError>>` |
| ClientStream | `async fn m(&self) -> Result<ClientStreamCall<Owned>, RpcError>`<br>`send(&mut self, msg) -> Result<(), RpcError>`；`finish(self) -> Result<Owned, RpcError>` |
| Bidi | `async fn m(&self) -> Result<BidiCall, RpcError>`<br>`BidiCall::send` / `finish_send` / `message()` |

每个生成方法同时提供 `_with(CallOptions, ...)` 变体用于设置截止时间。`ResponseStream::message()` 在流正常结束（收到 `Ok` STATUS）时返回 `None`；收到非 `Ok` 状态时返回 `Some(Err(...))` 并终结流。

---

## 5. 编解码与消息模型

### 5.1 FhBin v2 默认实现

- `Doc<'_>`：`Decode<'de>` 的实现直接调用 `fh_data::decode(src)`，得到的文档视图在文本/二进制/键未发生转义时引用 `src`，零拷贝（PRD FR-05.3）。
- `DocBuf`：内部持有 `Bytes` 与偏移范围，`decode_owned(src: Bytes)` 通过所有权转移零拷贝构造；`Deref` 得到 `Doc<'_>`（通过 `fh_data` 的 API 在借用缓冲上解码）。
- `Encode`：`Doc`、`DocBuf`、`DocMut`、`DocBuilder` 与内建裸类型均实现。输出直接写入调用方提供的 `Vec<u8>`（可来自连接级缓冲池，见 12.1 节）。
- 编码确定性由 fh_data 保证（同一文档、同一版本输出逐字节一致，PRD FR-05.5）。
- 尺寸与深度限制完全遵循 fh_data（单文档 ≤ 4 GiB、深度 ≤ 128）；框架另设更严格的**消息级上限**（见 5.3 与 15 节开放问题 4）。

### 5.2 失败处理

`Decode::decode` 失败（截断、非法标签、深度超限、重复键等）返回 `DecodeError`，由调用运行时映射为状态码，绝不 panic、绝不产出部分文档：

| 方向 | 映射 |
|---|---|
| 服务端解码请求失败 | 返回 `InvalidArgument` |
| 客户端解码响应失败 | 返回 `Internal`（本地 `Origin::Local`） |

框架内部对 fh_data 的调用亦不 `unwrap`；错误类型转换全部显式。

### 5.3 单消息大小上限（裁决开放问题 4）

- 框架级配置项 `max_message_size: usize`，默认 **64 MiB**；可配置范围为 `1..=(u32::MAX as usize)`（即 < 4 GiB，FhBin 单文档上限仍为 4 GiB）。
- 取值理由：帧长度字段为 `u32`；默认值约束了对端可触发的一次性内存峰值，并满足流式场景“大载荷拆成多条消息”的推荐用法。
- 发送方在编码完成后检查长度，超限本地立即返回 `ResourceExhausted`；接收方在读取帧头后立即检查 `len`，超限不分配缓冲、返回 `ResourceExhausted` 并用流重置错误码 `0x04` 关闭流。
- 两端的 `max_message_size` 应配置一致；若发送方上限大于接收方上限，接收方按自身上限拒绝。

### 5.4 编解码扩展点（FR-06）

- 任意类型可通过实现 `Encode` / `Decode` / `DecodeOwned`（以及 `ServerMessage`）接入，运行时对载荷字节不做任何格式假设（帧层视载荷为不透明字节）。
- 默认 FhBin v2 类型（`Doc` 等）是“协议内约定”的消息类型；自定义编码器只作用于消息载荷，不影响流前导帧、STATUS 帧等框架帧的编码（框架帧始终是固定格式，见第 6 章）。
- `serde-adapter` 可选特性提供 `Serde<T>` 包装类型：`T: Serialize` → 经 serde 数据模型构建 `DocBuilder` 后按 FhBin 编码；`T: DeserializeOwned` ← 将 `Doc` 反序列化。转换逻辑纯 Rust，不改变帧格式。
- 该扩展点不构成元数据通道，运行时不对自定义编码器提供任何跨调用的上下文传递能力。

---

## 6. 线协议与流帧格式

### 6.1 设计原则

- **版本化**：每条流的第一个帧必须是 PREAMBLE，携带协议版本；未知版本返回 `Unimplemented` 并关闭流，不做降级（BR-14）。
- **显式消息边界（裁决开放问题 2）**：采用“长度前缀帧 + quinn 流字节级流控”，不实现消息级信用协议。理由：
  - quinn 的单流流控天然提供端到端字节背压，发送方 `write_all` 在额度不足时异步挂起，不在框架层缓冲队列，满足 BR-03；
  - 消息边界只需帧头的 4 字节长度即可表达，解析简单且可做上限校验；
  - 流式场景消息粒度与业务语义一致，无需再引入窗口/信用更新帧，减少状态机复杂度。
- **固定字段、无用户扩展空间**：所有帧结构固定，不存在可携带用户键值对的通用帧类型。

### 6.2 字节序与公共帧头

- 所有多字节整数为**小端序**（与 FhBin 一致；PRD 6.2 规定不支持大端目标，编译期检查 `cfg!(target_endian = "big")` 直接报错）。
- 每个流上的数据是一串帧：

```
Frame = FrameHeader(6 bytes) + payload(len bytes)

FrameHeader:
  ty      : u8     // 0x00=PREAMBLE, 0x01=MESSAGE, 0x02=STATUS
  flags   : u8     // 帧类型相关标志位；未知位必须被忽略（读取方校验置位合法性，非法则协议错误）
  len     : u32 LE // payload 字节数
```

- 校验规则：
  - `len` 超过 `max_frame_payload`（= `max_message_size + STATUS 固定开销`，默认约 64 MiB + 540 B）→ 校验失败，返回 `ResourceExhausted`；
  - 读取时使用受检切片，不会越界 panic；
  - `ty` 未知 → 协议错误（重置流，错误码 `0x03`）。

### 6.3 PREAMBLE 帧（流前导）

每条流（请求方向与响应方向各一条）的首帧必须是 PREAMBLE，且只能出现一次。载荷布局：

| 偏移 | 大小 | 字段 | 说明 |
|---|---|---|---|
| 0 | 2 | `proto_version` | 当前 `1` |
| 2 | 1 | `mode` | `0=Unary, 1=ServerStream, 2=ClientStream, 3=Bidi` |
| 3 | 1 | `flags` | 见下表 |
| 4 | 8 | `call_id` | 客户端生成的连接内唯一 u64（从 1 递增）；响应流回填同一值 |
| 12 | 8 | `deadline_remaining_ms` | 剩余毫秒；`u64::MAX` 表示无截止时间；发送时按当前剩余时间计算 |
| 20 | 变长 | `method_name` | `flags` 含 `HAS_METHOD` 时存在：`u16 len` + UTF-8 字节（长度上限 256；响应流不含此字段） |
| 变长 | 17 | `trace_context` | `flags` 含 `TRACE_CONTEXT` 时存在：`trace_id: u128` + `span_id: u64` + `trace_flags: u8` |

`flags` 位定义：

| 位 | 名称 | 含义 |
|---|---|---|
| 0x01 | `HAS_METHOD` | 请求方向流携带方法名 |
| 0x02 | `TRACE_CONTEXT` | 携带框架私有链路上下文字段 |

说明：

- `trace_context` 字段是**框架私有、业务不可写**的协议字段，用于客户端/服务端 Span 关联（裁决开放问题 1，见第 11 章与第 15 章）；它不暴露为任何用户 API，也不构成 PRD 禁止的元数据接口（BR-12）。
- 响应方向流仅在收到请求 PREAMBLE 并解析成功后由接收方打开（一元调用除外，其响应走同一双向流的反向）；响应 PREAMBLE 使用相同 `mode` 与 `call_id`，不携带 `method_name`，`deadline_remaining_ms` 填当前剩余或 `u64::MAX`。
- 版本校验：服务端/客户端读取 PREAMBLE 后首先检查 `proto_version`。不支持的版本：若为双向流（Unary），在同流反向写 STATUS(`Unimplemented`) 后关闭；若为单向流（流式），服务端尽力打开响应流写响应 PREAMBLE + STATUS(`Unimplemented`) 后以错误码 `0x03` 重置该流。未知 `mode` 同样按 `Unimplemented` 处理。

### 6.4 MESSAGE 帧

```
FrameHeader { ty: 0x01, flags: 0x00 (保留，必须为 0), len }
payload = 一条完整的编码消息字节序列（默认 FhBin v2 文档）
```

- 一条消息严格对应一个 MESSAGE 帧；流式调用中多条消息对应多个连续 MESSAGE 帧。
- 空消息（如 `()`）允许 `len = 0`；解码方将空载荷交给消息类型的 `Decode`，由类型决定是否合法（`()` 合法；`Doc` 的空载体会返回解码错误）。
- 发送方向每个流写完后通过 `SendStream::finish()` 发送 FIN，表示该方向不再有新 MESSAGE 帧。

### 6.5 STATUS 帧（状态消息）

每条响应方向流的**最后一帧**必须是 STATUS（前置可选的 MESSAGE 帧），之后写 FIN。载荷布局：

| 偏移 | 大小 | 字段 | 说明 |
|---|---|---|---|
| 0 | 4 | `code` | `StatusCode` 数值（u32 LE） |
| 4 | 2 | `message_len` | UTF-8 原因长度，上限 512 字节 |
| 6 | 变长 | `message` | UTF-8 原因文本（可为空） |
| 变长 | 4 | `detail_len` | 应用详情文档字节数（0 表示无详情） |
| 变长 | `detail_len` | `detail` | FhBin v2 编码的 fh_data 文档 |

约束：

- `code != Ok` 时，`message` 为面向人类的原因文本，`detail` 可选；
- `code == Ok` 时 `detail_len` 必须为 0；
- 同一响应流上 STATUS 帧不得出现多次（解析到 STATUS 后若还有数据则视为协议错误）；
- 响应流若在 STATUS 之前被 FIN 关闭（无状态直接结束），接收方映射为 `Cancelled`（流提前关闭，PRD FR-07：`Cancelled = 调用被任一方取消，或流提前关闭`）。

**无状态帧时的错误归类**：对端 RESET 流的 QUIC 错误码（见 6.6）映射为对应 `RpcError`；正常 FIN 但缺 STATUS → `Cancelled`；连接关闭导致读中断 → `Unavailable`。

### 6.6 流重置与取消错误码

基于 QUIC 的 `RESET_STREAM` / `STOP_SENDING` 应用错误码（`quinn::VarInt`，u32 范围内）：

| 错误码 | 名称 | 语义 |
|---|---|---|
| `0x00` | `NORMAL` | 正常关闭/正常完成 |
| `0x01` | `CANCELLED` | 调用被取消 |
| `0x02` | `DEADLINE_EXCEEDED` | 截止时间到期 |
| `0x03` | `PROTOCOL_ERROR` | 帧格式/版本/模式非法 |
| `0x04` | `MESSAGE_TOO_LARGE` | 超过 `max_message_size` |
| `0x05` | `INTERNAL` | 服务端内部错误（包含 panic） |
| `0x06` | `REFUSED` | 并发/速率限制拒绝（配合 STATUS `ResourceExhausted`） |

取消传播规则：

- 客户端取消某次调用时：对其请求方向发送流执行 `reset(0x01 或 0x02)`，对响应方向接收流执行 `stop_sending(同码)`（若是 Unary 双向流则两者作用于同一流）。
- 服务端检测到请求方向 `ReadError::Reset(code)` / `WriteError::Stopped(code)` 时立即 drop 处理 future（取消），记录 Span 结束事件，状态记为 `Cancelled`/`DeadlineExceeded`。
- 服务端提前结束（返回 Err）时：若响应流仍可写，先写 STATUS 再 `finish()`；若流已被客户端停止，直接结束。

### 6.7 四种模式的流布局与消息时序

流布局（严格遵循 PRD FR-04 与 BR-02）：

| 模式 | 请求方向 | 响应方向 |
|---|---|---|
| Unary | 双向流（客户端→服务端） | 同一双向流（服务端→客户端） |
| ServerStream | 客户端打开的**单向流** | 服务端打开的**单向流**（以 `call_id` 关联） |
| ClientStream | 客户端打开的**单向流** | 服务端打开的**单向流**（以 `call_id` 关联） |
| Bidi | 客户端打开的**单向流** | 服务端打开的**单向流**（以 `call_id` 关联） |

```mermaid
sequenceDiagram
    participant C as 客户端
    participant S as 服务端
    Note over C,S: 一元调用（双向流 #1）
    C->>S: PREAMBLE(mode=Unary, call_id=K, method)
    C->>S: MESSAGE(req) + FIN
    S->>C: MESSAGE(resp)
    S->>C: STATUS(Ok) + FIN
```

```mermaid
sequenceDiagram
    participant C as 客户端
    participant S as 服务端
    Note over C,S: 双向流调用
    C->>S: 单方向流 A: PREAMBLE(mode=Bidi, call_id=K, method)
    C->>S: A: MESSAGE(req)* (写端按需 FIN)
    S->>C: 单向流 B: PREAMBLE(mode=Bidi, call_id=K)
    par 独立方向
        C->>S: A: MESSAGE(req)...
    and
        S->>C: B: MESSAGE(resp)...
    end
    C->>S: A: FIN
    S->>C: B: STATUS(Ok) + FIN
```

关于 `call_id` 与响应流关联：

- 客户端为每个连接维护递增计数器生成 `call_id`（`AtomicU64`，从 1 开始，回绕时跳过 0）。
- 客户端在打开请求流之前，将流式调用的 `call_id` 登记到连接级挂起表 `HashMap<u64, oneshot::Sender<RecvStream>>`；连接驱动的 `accept_uni` 循环读取响应流 PREAMBLE，按 `call_id` 取出等待者并移交接收流。若无匹配项（调用已取消）则以错误码 `0x01` 重置该响应流。
- 服务端在读取请求 PREAMBLE 后，为该 `call_id` 建立调用上下文，并在处理器开始前打开响应单向流写入响应 PREAMBLE（即使随后处理器立即返回错误，也能通过响应流失效率状态帧）。
- 一元调用使用双向流，响应天然在同一流上，无需 `call_id` 路由（`call_id` 仍写入用于日志与追踪）。

### 6.8 帧解析状态机

每个方向的接收端维护统一状态机（`StreamReader`）：

```
初始 --读到 PREAMBLE(GET PREAMBLE 成功)--> ExpectMessage
ExpectMessage --MESSAGE--> ExpectMessage
ExpectMessage --STATUS--> 终止（不得再有数据）
ExpectMessage --FIN--> 结束（缺少 STATUS → Cancelled）
任意 --错误/长度超限--> 重置流并返回错误
```

- Unary 请求方向：`ExpectMessage` 后收到 FIN；解析到 **恰好一条** MESSAGE 为合法，0 条或多条 → `InvalidArgument` / 协议错误（`0x03`）。
- ClientStream / Bidi 请求方向：MESSAGE 帧 0..N 条，FIN 结束。
- 响应方向（全部模式）：可选 MESSAGE 帧 + 必选 STATUS，顺序由模式决定：
  - Unary / ClientStream：至多 1 条 MESSAGE，然后 STATUS；
  - ServerStream / Bidi：0..N 条 MESSAGE，然后 STATUS。

---

## 7. 端点、连接与调用运行时

### 7.1 服务端 `Server`

```rust
pub struct Server { /* Endpoint, ServiceRegistry, Config, Shutdown */ }

impl Server {
    pub async fn bind(addr: SocketAddr, config: ServerConfig) -> Result<Server, BindError>;
    pub fn register<S: ServiceSet>(&mut self, svc: S) -> Result<(), RegisterError>;
    // 或 register_device_control(&mut self, svc: impl DeviceControl)
    pub async fn shutdown(self);           // 停止接入，等待在途调用至多 graceful_timeout
    pub fn local_addr(&self) -> SocketAddr;
}
```

运行结构：

1. **接受循环**：`Endpoint::accept()` 得到 `quinn::Connection`，启动连接驱动后继续接受。
2. **连接驱动**（每连接一个任务）：
   - `accept_bi()` 循环：一元调用。读取请求 PREAMBLE（`mode` 必须为 `Unary`）
   - `accept_uni()` 循环：三种流式调用的请求流。读取请求 PREAMBLE（`mode` 必须为流式之一），以 `call_id` 创建调用上下文并打开响应单向流
   - 每个调用按 `tokio::spawn` 启动独立任务处理（避免一个慢调用阻塞连接上的其他流），任务持有该连接的并发许可与 `CallGuard`（RAII，drop 时释放许可、注销调用、结束 Span）。
3. **调用处理流水线**（单次调用）：

```
接入流
 → 解析 PREAMBLE（版本/模式/方法名/截止时间/trace context）
 → 端点级并发许可 + 速率令牌 + 连接级并发许可  [失败: RESOURCE_EXHAUSTED]
 → 方法路由查找                                         [失败: Unimplemented]
 → 构造服务端 Span（关联 trace context）
 → 构造 ServerCall（RequestStream / ResponseSink）
 → 生成 DispatchFn Box::pin 执行，同时 select 截止时间与取消信号
 → 捕获 Result / panic → 写 STATUS → finish → 清理
```

4. **优雅关闭**：设置停止标志使接受循环退出；对已有连接发送 GOAWAY（`Connection::close(AppCode, reason)`）或在途调用全部完成后关闭；超过 `graceful_timeout` 强制关闭。

### 7.2 客户端 `Client`

```rust
pub struct Client { /* EndpointEntry 集合、LB、Resolver、Config */ }

impl Client {
    pub async fn new(config: ClientConfig) -> Result<Client, ClientError>;
    pub fn stub<T: StubFactory>(&self) -> T; // 生成客户端结构包裹 ClientHandle
    pub async fn connect(&self, name: &str) -> Result<(), RpcError>; // 预解析并建立连接（可选）
    pub async fn close(&self);
}
```

客户端调用路径（以一元为例）：

1. 通过 Resolver 解析逻辑名 → 端点列表（带缓存与刷新策略）；
2. LB 从健康的端点中选一个；
3. 从连接池取该端点的 `Connection`（未就绪时按单飞模式建立连接，失败启用退避）；
4. 生成 `call_id`，构造 PREAMBLE（含 `deadline_remaining_ms` 与 trace context），分配缓冲写 PREAMBLE + MESSAGE + FIN；
5. 读取响应 MESSAGE + STATUS，解码为 `Owned` 类型；
6. 释放资源并记录 Span 结束事件。

调用对象的取消安全性：

- 所有调用 future 均为 **取消安全（cancel-safe）**：在任意 `.await` 点被 drop 时，通过 RAII 守卫重置/停止对应流并清理挂起表项；未编码的缓冲归还缓冲池。
- 显式取消通过 `CallOptions::cancel_token` 或生成的调用句柄上的 `cancel()` 触发。

### 7.3 并发模型

- 所有网络 I/O 在 tokio 任务中进行；用户处理器在独立任务（每调用一个）中执行。
- 流式处理器内 `RequestStream::next()` 与 `ResponseSink::send()` 均异步等待背压，不内部排队：`ResponseSink` 直接向 `quinn::SendStream::write_all` 写入帧；`RequestStream` 直接在 `RecvStream` 上读帧。
- 双向流中请求读取与响应写入互不阻塞（两条独立单向流），处理器可自行 `join!` 或顺序执行。
- 业务侧不需要 `Sync` 之外的锁；`ResponseSink::send(&self)` 内部用 `Mutex` 串行化并发写以保证帧不交错，或由用户单任务写入（`&self` 形态在 PRD 示例中已固定）。

---

## 8. quinn 集成与传输配置

### 8.1 端点配置透传

fh_rpc 不做二次封装式的硬编码默认值（PRD FR-04.4）。配置结构直接暴露 quinn 原生类型：

```rust
pub struct ServerConfig {
    /// quinn 原生传输参数：拥塞控制、空闲超时、保活、流控窗口等
    pub transport: quinn::TransportConfig,
    /// 可选：覆盖默认的端点级限制
    pub max_concurrent_calls: usize,           // 默认 1024
    pub max_concurrent_streams_per_conn: usize,// 默认 256
    pub rate_limit: Option<RateLimit>,         // 令牌桶，None = 不限
    pub max_message_size: usize,               // 默认 64 MiB
    pub crypto: CryptoConfig,                  // 默认 Anonymous
    pub event_level: EventLevel,               // 默认 Info
    pub graceful_timeout: Duration,            // 默认 5s
}

pub struct ClientConfig {
    pub transport: quinn::TransportConfig,
    pub max_message_size: usize,
    pub connect_timeout: Duration,             // 默认 5s
    pub default_deadline: Option<Duration>,    // 默认 None
    pub backoff: BackoffConfig,
    pub resolver: Arc<dyn Resolver>,
    pub load_balancer: Arc<dyn LoadBalancer>,
    pub health_check: Option<HealthCheckConfig>,
    pub crypto: CryptoConfig,                  // 需要与服务端匹配
    pub event_level: EventLevel,
}
```

服务端/客户端均支持 `with_transport(mut self, f: impl FnOnce(&mut quinn::TransportConfig))` 便捷入口，闭包内直接操作 quinn 原生字段（如 `congestion_controller_factory`、`max_idle_timeout`、`keep_alive_interval`、`max_concurrent_bidi_streams` 等）。

### 8.2 QUIC 连接复用与 0-RTT

- 连接按对端 `SocketAddr`（或解析后的端点 ID）复用；`TransportConfig` 中的 `enable_early_data` 由用户决定是否开启；fh_rpc 在连接层不额外实现会话恢复逻辑，依赖 quinn 的 0-RTT 能力。
- 连接迁移、空闲超时、保活由 quinn 承担；客户端连接池监听 `Connection::closed()`，感知到连接关闭后将其从池中移除，标记端点连接状态并按退避重连（见 10.4 节）。
- 每个连接的 QUIC 流并发上限：使用 `quinn::TransportConfig` 的值，同时在应用层用信号量施加 `max_concurrent_calls` / `max_concurrent_streams_per_conn`，超限时返回 `ResourceExhausted`（FR-09）。
- 流在进入时若已超限，服务端仍先读取 PREAMBLE（取得 `call_id` 与模式），随后写 STATUS(`ResourceExhausted`) 并关闭流；客户端接收响应后映射为 `Remote` 的 `ResourceExhausted`。

### 8.3 传输安全模式：`CryptoConfig`

**设计事实说明**：QUIC 协议规范强制使用 TLS 1.3 握手，quinn 不提供“零加密”连接接口。PRD 的“默认明文 QUIC、不内置证书校验/鉴权”在工程上落地为：

```rust
pub enum CryptoConfig {
    /// 默认：匿名握手。使用 crate 内置的固定自签证书 + 关闭对端证书校验。
    /// 提供传输层加密但**无任何身份认证**，等价于“可被中间人冒充的明文信任模型”。
    Anonymous,
    /// 由调用方提供完整的 rustls 配置（启用真正的 TLS/mTLS、证书校验等）
    RustlsServer(Arc<rustls::ServerConfig>),
    RustlsClient(Arc<rustls::ClientConfig>),
}
```

- `Anonymous` 的具体实现：quinn 的 `ServerConfig/ClientConfig` 使用内置静态自签证书（ECDSA P-256，随 crate 发布）与接受任意证书的 `ServerCertVerifier` / `ClientCertVerifier` 实现（置于 `#[doc(hidden)]` 模块并注明仅用于无认证场景）。两端默认均使用 `Anonymous` 时无需配置即可互通。
- 安全语义与此前 README 声明保持一致：不提供身份认证、不校验证书、不提供鉴权；中间人可冒充任一端的对端。需要真实安全保障时，由调用方提供 `RustlsServer/RustlsClient` 或在外围部署层加密。
- 该实现不新增 `rcgen` 等依赖（证书为静态常量）。

---

## 9. 超时、取消与并发控制

### 9.1 截止时间

- `CallOptions { deadline: Option<Duration>, cancel_token: Option<CancelToken> }`。
- 客户端：以 `Instant::now() + deadline` 计算本地上限；将该时长以 `deadline_remaining_ms` 写入请求 PREAMBLE（毫秒级，向上取整，饱和到 `u64::MAX - 1`）。
- 服务端：收到 PREAMBLE 后，`本地截止 = Instant::now() + remaining_ms`；处理任务用 `tokio::select!` 将业务 future 与 `sleep_until(本地截止)`、取消信号竞争。
- 任何一端到期：本地立即返回 `DeadlineExceeded`（客户端），服务端停止处理并重置流（错误码 `0x02`）；服务端若流仍可写且时间允许，尽力写 STATUS(`DeadlineExceeded`)。
- 服务端在发送响应前检查截止时间，已过期则不再发送 MESSAGE，直接结束为 `DeadlineExceeded`。
- 时钟语义：只传递**剩余时长**而非绝对时间戳，避免两端时钟不同步问题。

### 9.2 取消

```rust
#[derive(Clone)]
pub struct CancelToken(Arc<CancelInner>);          // AtomicBool + Notify
pub struct CancelHandle;                            // 触发方
impl CancelToken { pub fn cancelled(&self) -> impl Future<Output = ()>; pub fn is_cancelled(&self) -> bool; }
impl CancelHandle { pub fn cancel(&self); }
```

- **客户端显式取消**：触发 `CancelToken` → 调用 future 立即完成并返回 `Cancelled`；RAII 守卫重置请求流（`0x01`）并 `stop_sending` 响应流。若用户直接丢弃调用 future，等价触发（drop-cancel）。
- **服务端感知**：读/写流返回 `Reset/Stopped` 错误 → 取消令牌触发 → 业务 future 被 drop（不再 poll），资源释放，Span 以 `Cancelled` 结束。
- **尽力通知语义**：取消不等待对端确认（不阻塞客户端本地返回）；QUIC 流重置是可靠送达的帧级通知（除非连接本身已断），属于“尽力”范围。
- **服务端主动关闭流**（回应早期错误）：先写 STATUS 再关闭写端；客户端读到 STATUS 而非流重置时按远端状态码报错。

### 9.3 并发与限流

| 控制项 | 实现 | 超限行为 |
|---|---|---|
| 端点最大并发调用数 | `tokio::sync::Semaphore`（服务端，per Server） | 拒绝，STATUS `ResourceExhausted` |
| 单连接最大并发调用数 | `Semaphore`（服务端，per Connection） | 拒绝，STATUS `ResourceExhausted` |
| 每秒请求上限 | 基于 `AtomicU64` 的令牌桶（平滑补充，桶容量 = burst，默认 2×rate） | 拒绝，STATUS `ResourceExhausted` 并带 `retry-after`? 不提供元数据 —— 仅返回状态码 |
| 客户端单端点连接并发 | 连接池状态机保证同一端点仅一个连接建立中 | 等待或重连退避 |

- 许可在调用任务开始时获取、调用结束时由 `CallGuard::drop` 释放；panic 时同样释放。
- 业务处理器内部并发度（如每方法的信号量）由用户自行控制，框架不介入（PRD FR-09.2）。
- 限流拒绝路径同样创建 Span 并记录事件（用于观测限流命中率）。

### 9.4 Panic 兜底

- 每个服务端调用在独立 tokio 任务中执行；业务 panic 被任务边界捕获（`JoinError::is_panic`），映射为 `Internal`，写 STATUS（若流可写）并关闭流。
- 框架自身在 `Server`/`Client` 的关键任务中同样处理 panic 兜底并记录 error 事件；不向用户传播 `UnwindSafe` 要求。
- 禁用 `panic = "abort"` 下不可捕获的情形在文档中注明。

---

## 10. 负载均衡、地址解析与健康检查

### 10.1 地址解析（Resolver）

```rust
pub trait Resolver: Send + Sync {
    fn resolve<'a>(&'a self, name: &'a str)
        -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>, RpcError>> + Send + 'a>>;
}

pub struct StaticResolver; // 由配置表映射 name → Vec<SocketAddr>
```

- `ClientConfig::resolver` 为必填（默认 `StaticResolver` 空表）；用户可接入 DNS、Consul 等配套组件。
- 解析结果缓存于 `Client`（默认 TTL 30s，可配置）；刷新时保留已有连接，仅增量增删端点条目。
- 解析器只输出地址列表，不提供元数据传递。

### 10.2 负载均衡

```rust
pub trait LoadBalancer: Send + Sync {
    /// 从候选端点中选一个（endpoints 已按健康状态过滤）
    fn pick(&self, endpoints: &[Arc<EndpointEntry>]) -> Option<Arc<EndpointEntry>>;
    fn on_result(&self, endpoint: &EndpointEntry, result: &CallOutcome) {} // 策略可观测钩子（可选）
}

pub struct RoundRobin { cursor: AtomicUsize }
pub struct Random { /* xorshift64* 状态，种子来自 getrandom，每次调用原子推进 */ }
```

- 选择顺序：解析得到端点列表 → 过滤掉 `health == Unhealthy` 与处于 `Closed` 状态的端点 → 若结果为空且配置了 `health_check.fallback_all_healthy`（默认 true）则使用全部非 Closed 端点 → 交给 LB 策略 `pick`。
- `RoundRobin`：对过滤后列表按原子游标轮询（`fetch_add % len`）。
- `Random`：无锁 xorshift 伪随机（种子 `getrandom`），不引入 `rand` 依赖。
- 扩展点：用户可实现一致性哈希、按路由规则等策略（策略只看到端点列表与连接信息，不含请求业务内容——无元数据原则）。

### 10.3 健康检查

两种探测并存，均以端点（连接）为粒度：

1. **被动健康**（默认开启）：调用/连接失败按错误类别更新状态：
   - `Unavailable`（连接失败、连接关闭、握手超时）→ 计一次失败；
   - 请求级 `ResourceExhausted`/应用错误不计入健康失败；
   - 连续 `unhealthy_threshold`（默认 3）次失败 → 置 `Unhealthy`，从 LB 候选集中摘除；连接关闭后自动进入重连退避。
2. **主动健康**（`health_check: Some(HealthCheckConfig)` 时开启）：
   - 每 `interval`（默认 5s）对 `Ready`/`Unhealthy` 端点发送保留一元调用 `__fh_rpc/health`（方法名保留，空请求文档，空响应文档，默认 1s 超时）；
   - 连续 `unhealthy_threshold`（默认 2）次探测失败 → `Unhealthy`；`unhealthy_threshold` 次成功 → 恢复 `Healthy`（默认 1 次）；
   - 恢复后的端点重新进入 LB 候选集。
   - 该调用走正常调用运行时（有 Span 吗？为避免噪音，健康探测调用不创建调用级 Span，仅记录 debug 事件；其 Span 开关受 `EventLevel` 控制）。

### 10.4 连接池与重连

每个端点对应一个 `EndpointEntry`：

```rust
struct EndpointEntry {
    addr: SocketAddr,
    state: Mutex<ConnState>,        // Idle | Connecting(Shared) | Ready(Connection) | Backoff { attempt, until }
    health: AtomicU8,               // Healthy | Unhealthy
}
```

- 获取连接（`get_or_connect`）：状态为 `Ready` 直接返回；`Idle`/`Backoff` 到期 → 置 `Connecting` 并创建连接 future，其他并发调用等待同一个 `Shared` future（单飞，避免重复握手）；连接成功置 `Ready` 并重置退避计数；失败置 `Backoff { attempt+1, until }` 并返回 `Unavailable`。
- 退避：`base = 100ms`，`delay = min(base * 2^(attempt-1), max = 10s)`，加 ±20% 抖动。监听连接关闭：`ConnState::Ready(conn)` 的 `closed()` 完成时清除连接并进入 `Idle`/`Backoff`。
- 客户端 `Client::close` 关闭所有连接并中止重连任务。

---

## 11. 可观测性设计

### 11.1 Span 命名与字段

| 侧 | Span 名称 | 字段 |
|---|---|---|
| 客户端 | `fh_rpc.client <Service>/<method>` | `rpc.system="fh_rpc"`, `rpc.service`, `rpc.method`, `rpc.call_mode`, `rpc.call_id`, `rpc.status_code`, `rpc.success`, `rpc.duration_ms`, `fh.trace_id`, `fh.span_id`, `fh.parent_span_id` |
| 服务端 | `fh_rpc.server <Service>/<method>` | 同上（`rpc.status_code`/`success`/`duration_ms` 在结束时记录） |

- 流式调用的 `rpc.duration_ms` 为整个调用（从建立到 STATUS/取消）耗时，另记录 `rpc.messages_sent`、`rpc.messages_received` 两个计数（在调用结束时写入）。
- Span 生命周期：客户端 Span 从调用开始到解码完成/错误返回；服务端 Span 从解析 PREAMBLE 到处理结束（含错误/取消/panic 兜底路径）。

### 11.2 事件列表

| 事件 | 级别 | 何时产生 |
|---|---|---|
| `call.start` | INFO | 调用开始（客户端发出 / 服务端接入后） |
| `request.encoded` | DEBUG | 请求编码完成（记录字节数） |
| `response.decoded` | DEBUG | 响应解码完成（记录字节数） |
| `call.end` | INFO | 调用成功结束（记录状态码与耗时） |
| `call.error` | ERROR | 调用失败（无条件产出，带状态码与简短原因） |
| `call.cancelled` | DEBUG | 取消路径 |
| `health.probe_result` | DEBUG | 主动健康探测结果 |

**事件级别开关**：`EventLevel { Off, Error, Info, Debug }`，默认 `Info`（只输出 start/end 与错误，不输出 DEBUG 以下噪音，PRD FR-13.4）。事件按级别通过 `if event_level >= X` 快速跳过，不构建字段。

### 11.3 客户端与服务端 Span 关联（裁决开放问题 1）

采用**框架私有协议字段显式传播**，不依赖全局上下文，不暴露元数据 API：

1. **TraceId/SpanId 来源**：`fh_rpc::trace::PropagatorLayer`（实现 `tracing::Layer`）在用户配置 subscriber 时可选装配。该 Layer 为每个新建的 Span 生成/继承 `(trace_id: u128, span_id: u64)` 并写入 Span 的扩展数据（通过 `tracing_subscriber::registry::LookupSpan` 的 `extensions_mut`），同时在 Span 字段中暴露 `fh.trace_id` 等供任意 subscriber/exporter 读取。
2. **客户端注入**：发起调用时读取当前 Span 的 `(trace_id, span_id)`；存在则设置 PREAMBLE `TRACE_CONTEXT` 标志并写入 `trace_context` 字段（`span_id` 指向当前客户端 Span；若当前无 Span 则为本次调用新建的客户端 Span 生成新 `trace_id`）。
3. **服务端提取**：读取 PREAMBLE 的 `trace_context` 后，服务端用 `trace_id` 作为本次调用的 trace id、以载荷中的 `span_id` 作为 `parent_span_id` 创建服务端 Span；`PropagatorLayer` 识别该 Span 上的 `fh.parent_span_id` 字段并将其当作父级链路（导出层可据此关联）；同时 Span 字段 `fh.trace_id`、`fh.parent_span_id` 保证在**未装配 PropagatorLayer** 时，自定义 subscriber/exporter 仍能通过字段值完成关联。
4. **未启用链路上下文时**（双方均未配置 PropagatorLayer 或不注入该字段）：PREAMBLE 不带 `TRACE_CONTEXT`，服务端 Span 保持根 Span 语义（无父级），符合 PRD FR-13.2。
5. **边界**：这些字段只由框架运行时写入/读取，公共 API 不暴露任何“设置/读取调用级 trace 字段”的接口；它们不承载业务参数（BR-12）。

`PropagatorLayer` 是可选组件，不引入 `tracing-opentelemetry` 等外部硬依赖（PRD FR-13.6）。

### 11.4 指标（基础统计）

- 通过事件 `call.end` / `call.error` 携带 `rpc.status_code`、`rpc.duration_ms`，上层订阅即可完成计数/耗时统计（PRD FR-14）。
- 框架内部提供可选的轻量端点计数器（`EndpointStats` 结构体，原子计数：调用数、失败数、在途数），通过 `Client::stats()` / `Server::stats()` 读取，不做独立导出服务。

---

## 12. 资源管理与性能设计

### 12.1 内存与分配预算（对齐 PRD 6.1）

| 对象 | 策略 | 目标 |
|---|---|---|
| 空闲端点 | `Server`/`Client` 仅持有 quinn `Endpoint`、注册表、配置、LB/Resolver 状态；无后台大缓冲 | < 256 KB |
| 每在途调用额外堆分配 | ① 分发 future 的 `Box::pin`（1 次）；② 连接池/登记表条目（Unary 路径不进入流式挂起表）；流式路径额外 `Arc<CallState>`（1 次） | ≤ 2 次 |
| 编码缓冲 | 每个连接/任务维护 `BufferPool`（`Vec<u8>` 复用）；响应编码借用后归还 | 稳态 0 新增 |
| 解码 | `Doc`/`DocBuf` 零拷贝借用 `Bytes` 帧负载，无中间 `Vec` | 0 拷贝 |
| 帧读缓冲 | 优先直接使用 `RecvStream::read_chunk` 得到的 `Bytes` 片段；跨片段消息用 `BytesMut` 拼接一次 | 仅跨 chunk 时 1 次 |

### 12.2 热路径优化点

- 一元热路径（客户端）：`pick endpoint`（无锁读）→ 取 `Ready` 连接（无锁读/快速路径）→ 生成 `call_id`（原子）→ 编码到复用缓冲 → 写 PREAMBLE 与帧 → 读响应 → 解码 → 状态检查。避免不必要的 channel 与 spawn（客户端一元调用直接在调用方任务上驱动）。
- 服务端一元路径：任务 spawn 是必要的隔离/panic 边界；除 `Box::pin` 外不额外分配调用状态对象（把 `call_id`、deadline 等放入任务栈上局部变量）。
- 帧头固定 6 字节，使用小端手写读写（`to_le_bytes`），避免 `serde`/反射类开销。
- `Bytes`/`BytesMut` 的共享切片使响应文档无需复制即可编码；`DocBuf` 持有 `Bytes` 不复制。
- 编码与解码热路径全部在编译期内联友好；不使用 `dyn Any` 之外的动态分派（分发仅一次函数指针调用）。

### 12.3 背压与内存安全

- 写路径：`ResponseSink::send` 等待 `write_all` 完成才返回；业务必须 `await`，框架不提供无界发送队列。Bidi 场景下业务若需预取，可通过组合 `join!` 自行控制。
- 读路径：`RequestStream::next` 等待下一帧；未消费时不会预读后续消息，自然形成背压（QUIC 流控窗口限制对端发送）。
- 任何缓冲在帧头长度检查通过后才分配，杜绝“声明大长度触发大分配”的内存放大攻击。

### 12.4 基准与性能目标（对应 PRD 6.1）

- 基准脚本置于 `benches/`（M1 加入），用 criterion（dev-dependency）运行：一元延迟（本地回环、< 1 KB）、一元吞吐（单连接）、流式吞吐（单向流持续发送）、编解码开销对比 fh_data 自身基准、内存占用（分配计数用自定义 global allocator 计数或 `dhat` 仅在基准构建启用）。
- 6.1 节达标线在 M1 校准后回填 PRD（开放问题 3，见第 15 章）。

---

## 13. 鲁棒性与安全边界

### 13.1 畸形输入防护

- 所有外部输入字节解析（PREAMBLE、帧头、STATUS、FhBin 载荷）均为受检解析：长度字段与缓冲区剩余长度比较后才读取，整数运算使用 `checked_*`/`saturating_*`。
- 解析入口不得 panic：单元测试覆盖空流、截断在各偏移、长度溢出、未知帧类型、重复 PREAMBLE、STATUS 后残留数据等；`cargo-fuzz` 目标覆盖 `Frame::decode`、`Preamble::decode`、`Status::decode` 与 `Doc` 解码包装层。
- 非法状态一律返回对应 `RpcError`/重置流，不存在“部分解析成功”的中间状态。

### 13.2 安全 Rust 与 unsafe 策略

- `fh_rpc` 与 `fh_rpc_macros` 禁止使用 `unsafe`（`#![forbid(unsafe_code)]`），除非有评审记录的底层绑定需要；当前设计无任何 unsafe 需求（quinn/fh_data 自身安全性由其各自保证）。
- 压缩/依赖审计：`cargo deny` 检查依赖许可证与重复版本（CI 可选门禁）。

### 13.3 传输安全声明

- 默认 `CryptoConfig::Anonymous`：无身份认证，见 8.3 节；README 已在显眼位置警示。
- 服务端不校验来源、不做鉴权；应用层需要时自行在处理器内校验。
- 本框架不提供任何“协议字段透传给业务”的通道（PREAMBLE/STATUS 中无用户域），防止以扩展字段变相引入元数据。

### 13.4 资源耗尽防护

- 单消息大小上限（默认 64 MiB，可配）；
- 端点/连接并发调用上限与速率限制（第 9.3 节）；
- 流式消息数量无硬上限但受截止时间、并发许可、背压约束；
- `Client` 连接池端点数量受解析器结果约束，不做无限增长。

---

## 14. 测试、基准与 CI

### 14.1 测试分层

| 层 | 内容 | 对应验收 |
|---|---|---|
| 单元测试 | 帧/PREAMBLE/STATUS 编解码往返；非法输入拒绝；类型映射；错误构造轻量性；LB 策略分布 | AC-01/03/04/11 |
| 集成测试（回环 QUIC） | 四种调用模式；背压阻塞与不丢消息；提前结束；取消感知；超时传播；并发流互不阻塞；重连与退避；端到端 tracing 关联 | AC-02/05/06/07/08 |
| 模糊测试 | 解码入口 fuzz + 位翻转测试 | AC-11 |
| 基准 | 第 12.4 节基准脚本 | AC-09 |
| 文档一致性检查 | 公共 API 无元数据/拦截器/安全机制接口的编译期断言（`compile_fail` doctest 或 API 快照） | AC-10/12 |

### 14.2 集成测试基础设施

- 测试使用回环 UDP 地址与 `CryptoConfig::Anonymous`，无外部网络；每个测试分配独立端口（`127.0.0.1:0`）。
- 异步测试使用 `#[tokio::test]`；超时类测试使用虚拟时间（`tokio::time::pause`）加速。
- 流式背压测试：设置较小的 QUIC 流控窗口与 `max_message_size`，验证发送方在窗口耗尽时挂起、接收方恢复后继续，断言无消息丢失与内存不增长。

### 14.3 CI 门禁（对应 PRD 6.4）

```
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
cargo test --no-default-features           # 不启用宏特性也能构建
cargo fuzz run frame_decode -- -max_total_time=60   # 定时任务中
cargo bench --no-run && cargo bench ...（基准对比门槛）
```

- 固定 stable Rust 工具链版本（`rust-toolchain.toml`）；`Cargo.lock` 提交并锁定 `quinn`、`fh_data` 版本。

---

## 15. 开放问题裁决

PRD 10.2 节四个开放问题的设计结论：

| # | 问题 | 裁决 | 依据 |
|---|---|---|---|
| 1 | 无元数据约束下如何关联客户端/服务端 Span | 在 PREAMBLE 中增加框架私有固定字段 `trace_context`（`trace_id`/`span_id`/`trace_flags`），由框架运行时写入与读取，配合可选 `PropagatorLayer`；未启用时不注入，服务端 Span 为根 Span | 不引入任何业务可写的通用键值字段，不暴露 API；字段为固定结构，不具备携带业务参数的表达能力（满足 BR-12）；不依赖外部 OTel 桥接（FR-13.6） |
| 2 | 流式帧边界与流控：显式消息边界还是长度前缀 + 流控 | **显式消息边界（每消息一帧，帧头 4 字节长度）+ quinn 流字节级流控**；不引入消息级信用协议 | 长度前缀已提供边界与畸形输入校验；quinn 流控提供端到端背压，发送方 `write_all` 挂起即满足 BR-03；状态机简化，基准阶段若发现小消息开销显著再评估批量化（不影响线格式兼容性） |
| 3 | 性能数字校准 | 第 12.4 节基准体系在 M1 建立，6.1 节数字作为初稿目标；校准结果回填 PRD 并保留历史记录 | 与 PRD M1 里程碑一致 |
| 4 | 单消息大小上限 | 默认 **64 MiB**、可配置上限 `u32::MAX` 字节；FhBin 文档结构上限仍遵循 fh_data 的 4 GiB / 深度 128 | 帧长度字段 u32；默认值限制单次分配峰值，大载荷推荐流式多消息；与 AC-11/内存预算一致 |

**对 PRD 的 1 处措辞澄清**（已同步至 PRD v1.1 FR-04.5 与 README 的安全警示）：QUIC 规范强制 TLS 1.3 握手，quinn 无“零加密”模式；默认“明文”在实现中落地为**匿名自签证书 + 关闭证书校验（无身份认证）**，传输数据仍有 TLS 加密但可被中间人冒充。该语义与“无证书管理、无鉴权、无身份校验”的产品边界一致，且真实安全仍由调用方/部署层承担。

---

## 16. 需求追溯矩阵

| PRD 需求 | 设计章节 |
|---|---|
| FR-01 服务 Trait 定义 | 4.1、4.2、4.3、4.4 |
| FR-02 宏辅助与路由注册 | 4.2、4.3 |
| FR-03 四种调用模式 | 4.1、4.5、6.7、6.8、7.3 |
| FR-04 QUIC 传输 | 6.7、7.1、7.2、8.1、8.2、8.3 |
| FR-05 fh_data / FhBin 编解码 | 5.1、5.2、5.3 |
| FR-06 序列化扩展点 | 5.4 |
| FR-07 调用状态码 | 3.1、3.2、3.3、6.5 |
| FR-08 截止时间与取消 | 6.3、6.6、9.1、9.2 |
| FR-09 并发与流控 | 8.2、9.3 |
| FR-10 端点与多连接管理 | 10.1、10.3、10.4 |
| FR-11 负载均衡策略 | 10.2 |
| FR-12 服务发现与地址解析 | 10.1 |
| FR-13 tracing 原生集成 | 11.1、11.2、11.3 |
| FR-14 基础指标 | 11.4 |
| 5.8 明确不包含的能力 | 1、3.2、5.4、8.3、11.3、13.3 |
| NFR 性能 6.1 | 12.1、12.2、12.4 |
| NFR 安全鲁棒性 6.2 | 13.1、13.2、13.3 |
| NFR 兼容性 6.3 | 6.1、6.3、8.1、14.3 |
| NFR 工程要求 6.4 | 2.4、14.1、14.3、17 |
| BR-01～BR-14 | 全文；关键落点：BR-02→6.7，BR-03→6.1/12.3，BR-04/05→5.1/5.2，BR-06→3.2/6.5，BR-07/08→9.1/9.2/6.6，BR-09→8.2，BR-10→10.2/10.3，BR-11/12→11.3，BR-13→8.3，BR-14→6.3 |

---

## 17. 里程碑与模块对应

| 阶段 | 交付内容 | 涉及模块 |
|---|---|---|
| M0 | 帧格式、PREAMBLE/STATUS 布局定稿；trait 宏展开形态定稿；`proto/`、`message/` 骨架与单元测试 | `proto/`、`message/`、`fh_rpc_macros` |
| M1 | 一元调用闭环（手写分发 + 宏生成）、连接建立、编解码、基准脚本建立与数字校准 | `server/`、`client/call.rs`、`transport/`、`benches/` |
| M2 | 三种流式调用、响应流 `call_id` 关联、背压、提前结束与取消语义 | `message/stream.rs`、`server/conn.rs`、`client/call.rs`、`proto/` |
| M3 | 状态码完整映射、截止时间传播、拒绝路径、连接池、重连退避、panic 兜底 | `error.rs`、`cancel.rs`、`server/dispatch.rs`、`transport/pool.rs` |
| M4 | Resolver、RoundRobin/Random、被动+主动健康检查 | `client/resolver.rs`、`client/lb.rs`、`client/health.rs` |
| M5 | Span/事件完整化、`EventLevel` 控制、`PropagatorLayer` 关联、端点统计 | `trace.rs`、运行时各调用点 |
| M6 | 模糊测试、基准门禁、性能调优（分配与热路径）、README/PRD/DESIGN 一致性收尾 | 全仓库、`tests/`、`fuzz/`、`benches/` |

> 本文档与 PRD 同为需求基线的一部分：实现中发现设计偏差时，应先修订本文档与 PRD 并记录于 CHANGELOG，再修改代码。
