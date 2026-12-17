# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 项目状态

fh_rpc 是一个**纯 Rust、无 IDL 的 RPC 框架**（自适应双传输：同主机 iceoryx2 共享内存 IPC / 跨主机 TCP + 框架内置轻量多路复用 + fh_data/FhBin v2 序列化 + Rust trait 服务契约 + 原生 tracing）。仓库已包含 `fh_rpc`、`fh_rpc_macros`、测试、模糊测试目标、基准与示例，按 DESIGN 17 章完成 M0～M6；实测性能与偏差记录于 `docs/BENCHMARKS.md`。

## 权威文档与同步规则

- `docs/PRD.md`（v1.30）是需求基线：功能需求 FR-xx、行为规格 BR-xx、验收标准 AC-xx。
- `docs/DESIGN.md`（v1.29）是技术设计基线：trait 宏展开、调用协议与流帧格式、TCP 多路复用绑定与 iceoryx2 IPC 绑定（6.10）、传输自动选择算法（8.5）、状态码映射、超时取消、负载均衡、tracing、资源预算；第 15 章为开放问题与传输层裁决，第 16 章为需求追溯矩阵。
- `README.md` 面向用户（概览、示例、不包含项声明、安全警示）；`CHANGELOG.md` 记录版本与文档变更。
- **文档一致性是硬性验收项（AC-12）**：实现与文档不一致时，应先修订 PRD/DESIGN 并记入 CHANGELOG，再改代码；需求变更须同步 README 与验收标准。版本号交叉引用需保持一致（当前 PRD v1.30 ↔ DESIGN v1.29）。
- 实现新能力前先查 DESIGN 对应章节与 PRD 追溯矩阵，不要自行发明与设计冲突的 API 或线格式。

## 公共 API 边界（不可越线）

- **不提供**：元数据（Header/Trailer）、拦截器、TLS 证书校验/鉴权/授权/证书管理、IDL 与代码生成工具链、跨语言 SDK、浏览器端调用、内置注册中心、其他传输协议栈（QUIC/UDP/HTTP/2 等）。公共 API 中不得出现对应接口（AC-10）；同主机 IPC 不可用时的 IPC→TCP 回退属于自适应选择能力（AC-13），不属于被禁止的额外传输协议。
- **安全模型**：跨主机默认明文 TCP，同主机 IPC 数据位于共享内存（隔离依赖操作系统用户权限与 iceoryx2 访问控制）；不内置 TLS/证书校验/鉴权/加密，也不提供 `CryptoConfig` 之类开关；文档必须显眼声明，不得将其描述为"安全传输"。安全由部署层（TLS 终止代理/服务网格/VPN）或应用层承担。
- 协议帧中除固定字段（方法名、模式、截止时间、框架私有 `trace_context`）外无用户可读写扩展位；`trace_context` 只由框架读写，不得暴露给业务，也不得用于传递业务参数（BR-12）。
- 核心运行时依赖仅限 DESIGN 2.4 清单（iceoryx2、tokio、fh_data、bytes、tracing、getrandom、if-addrs；可选非默认 feature `dns-resolver` 不增依赖，`compression-gzip`/`compression-zstd` 分别引入可选 `flate2`/`zstd`）；不引入 HTTP/2、QUIC 等额外传输协议栈，也不引入 `tracing-subscriber`。Cargo features：默认 `["macros", "ipc"]`；`macros` 启用可选依赖 `fh_rpc_macros`；`ipc` 启用可选依赖 `iceoryx2`/`if-addrs`；`ipc.sample_payload_limit` 必须至少容纳最大 PREAMBLE 与 STATUS 固定开销（522 字节）（关闭或不支持平台时 Auto 自动仅用 TCP、`TransportMode::Ipc` 报错）；`serde-adapter` 非默认、启用可选 `serde`。

## 健壮性策略（显式要求，必须贯穿实现）

1. **零 panic 解析**：所有外部字节输入（22 字节连接前导、MuxFrame 头与载荷、流内帧头、PREAMBLE、STATUS、FhBin 载荷）使用受检切片与 `checked_*`/`saturating_*` 运算；长度字段先与剩余字节/协议上限比较再分配（MuxFrame 接收硬上限 64 KiB；MESSAGE `len ≤ max_message_size`；STATUS `len ≤ 522 + max_status_detail_size` 且 `checked_add` 不溢出；PREAMBLE 总长 ≤ 303 字节，trace_context 为 25 字节）；控制帧的 flags 必须为 0、payload_len 必须精确匹配（见 DESIGN 6.2.2），非法帧/越窗/流 ID 乱序/未知版本、重复 PREAMBLE、STATUS 后残留数据等一律返回 `Result`、发送 `STREAM_RESET` 或关闭连接，不得 `unwrap`/`expect`/索引越界/无限循环。不允许"部分解析成功"的中间状态（PRD FR-05.4、6.2、DESIGN 6.2/13.1）。
2. **`#![forbid(unsafe_code)]`**：核心库与宏 crate 禁止 unsafe；确需底层绑定时须在评审中说明边界（DESIGN 13.2）。
3. **失败路径必须清理**：连接断开、流重置、解码失败、超时、取消、panic 兜底、拒绝路径（限流/并发超限）都必须释放许可、注销调用、归还缓冲、关闭 Span；用 RAII `CallGuard`/drop 守卫保证，不得泄漏任务或悬挂等待（PRD FR-07.3、DESIGN 7.1/9.3/9.4）。
4. **取消安全性**：客户端/服务端调用 future 在任意 `.await` 点被 drop 时必须正确发送 `STREAM_RESET`/`STOP_SENDING` 控制帧、清理逻辑流状态与挂起表；取消通过流重置错误码（`0x00`–`0x07`，DESIGN 6.6）传播。
5. **背压与资源上限**：发送路径必须同时 `await` 逻辑流/连接发送信用（窗口）与 TCP 写完成，不设无界内部队列；不静默丢弃消息（BR-03）；接收缓冲以窗口为硬上限（单流默认 256 KiB、连接默认 4 MiB），对端越窗即连接协议错误；**重置/取消/丢弃未消费缓冲以及已重置流的迟到 `STREAM_DATA` 必须立即按丢弃字节数发送 `WINDOW_UPDATE(0)` 归还连接级信用**，防止连接窗口永久泄漏；强制 `max_message_size`（默认 64 MiB、上限 `u32::MAX`）、`max_status_detail_size`（默认 64 KiB、上限 `u32::MAX - 522`）、`max_mux_frame_payload`（发送分片默认 16 KiB，接收硬上限 64 KiB）、`max_incoming_streams`（默认 256）、端点/连接并发上限、速率令牌桶；配置值在构造时校验范围，超限请求统一 `ResourceExhausted`（FR-04.4、FR-05.6、FR-09、DESIGN 6.9/8.1/12.3）。
6. **协议严格性**：连接前导校验 magic/版本/窗口参数，拒绝时携带 `reject_reason`（版本不支持 → `Unimplemented`，参数非法/协议错误 → `Internal`）；流内未知协议版本或调用模式统一返回 `Unimplemented`（走 STATUS + STREAM_FIN，无法写响应流时用 `STREAM_RESET(0x07)`，不得用 `0x03`），不做静默降级（BR-14）；STATUS 与 RESET 并存的优先级按 DESIGN 6.3（已解析 STATUS 后忽略后续 RESET；先收到 RESET 则以 RESET 码为准）；响应流缺 STATUS 归为 `Cancelled`；非法帧/长度超限用对应重置码关闭流；多路复用层协议违规（越窗、流 ID 乱序、非法 OPEN、单向流反向发送、非法 flags/长度）关闭连接。
7. **panic 隔离**：每个服务端调用在独立 tokio 任务中执行并捕获 panic → 映射 `Internal`；框架关键任务同样兜底（DESIGN 9.4）。
8. **状态码映射集中且唯一**：按 DESIGN 3.3 与 6.5/6.6 的表映射，调用层错误（`Transport`/`Local`）与应用层错误（`Remote` + fh_data 详情）分离；未知线上状态码映射为 `Unknown` 并在 `RpcError::raw_code` 保留原始数值；`RpcError` 保持轻量可克隆（`size_of` 断言约束，目标 ≤ 64 字节），常见调用层错误不产生堆分配，`message`/`detail` 仅在存在时以共享引用分配。
9. **测试门禁覆盖鲁棒性**：畸形/截断/位翻转输入测试、`cargo-fuzz` 覆盖连接前导/MuxFrame/流内帧与 PREAMBLE/STATUS 解码入口、回环集成测试覆盖取消/超时/背压/重置信用回收/连接窗口边界/提前结束/重连、配置越界报错、公共 API 无禁用接口的编译期断言（AC-10/11，DESIGN 14.1–14.3）。
10. **性能与分配预算**：每在途调用额外堆分配 ≤ 2 次（框架调用状态口径）；空闲端点 < 256 KB；IPC 活跃 slot ≤ 4 MiB（`max_borrowed_samples` 默认 16）；空闲 CPU ≤ 2%；稳态每调用总堆分配 TCP ≤ 15 / IPC ≤ 20（当前实测 ~14.63 / ~16.09）；解码热路径零拷贝（`Doc<'a>`/`DocBuf` 借用 `Bytes`；IPC 下直接借用 iceoryx2 共享内存样本切片）；编码缓冲用连接/任务级池、预编码帧或 IPC loaned 样本；基准在 M1 建立并覆盖 IPC 与回环 TCP，`alloc_probe`/`bench_gate.py`（默认 3 次重复取中位数，基线 1–100 µs 指标延迟使用 25% 相对或最多 40% 的 8 µs 绝对抖动容差、吞吐使用 25% 相对容差，其余 15%）校验上述预算与回归容差，守住 6.1 节达标线（超限需书面说明）。
11. **传输选择与 IPC 鲁棒性**：`TransportMode::Auto` 下同主机判定基于 loopback + 本机地址集（`if-addrs`/`local_ips` 覆盖），不确定或远端目标保守走 TCP；`Local` 目标使用 IPC 前必须经 iceoryx2 服务发现探测，失败按 `allow_ipc_fallback_to_tcp` 回退 TCP 或返回 `Unavailable`；`Ipc` 模式对远程目标/无 feature/不支持平台返回明确错误；IPC 信封与样本长度/版本/通道 ID 全部受检，非法样本丢弃并记录错误、不得 panic；通道/样本/共享内存资源在成功、取消、超时、错误、对端进程退出时由 RAII 与空闲超时清理释放，不得泄漏；IPC 通道队列有界且阻塞投递，不丢弃最旧样本、不无界缓冲（PRD FR-04、BR-15、DESIGN 6.10/8.4–8.6）。

## 实现时需遵守的关键设计约定

- 服务 trait 经 `#[fh_rpc::service]` 属性宏规范化为 RPITIT（`impl Future + Send`）并生成客户端 stub 与服务端分发器；四种调用模式由方法签名判定，流式消息类型由 `RequestStream<Req>`/`ResponseSink<Resp>` 泛型参数携带（不得缺失；DESIGN 4.1）；同时必须支持**不用宏的手工注册与分发**（AC-01，`macros` feature 关闭路径）。
- 客户端返回值类型由服务端返回类型映射：`Doc<'a>` → `DocBuf`（通过 `as_doc(&self) -> Doc<'_>` 访问，不实现 `Deref`），裸类型不变，自定义类型需实现 `Encode`/`Decode`/`DecodeOwned`/`ServerMessage`（DESIGN 4.4、5.1、5.4）。客户端流式句柄的 `send`/`finish`/`finish_send`/`message` 均为 `async fn`。
- 流式发送端除 `send_batch` 外提供预编码批量 API：`ResponseSink`/`ClientStreamCall`/`BidiCall`/`RequestSink` 的 `encode_frame`（返回完整 MESSAGE 流内帧 `Bytes`）与 `send_encoded_batch`；发送前必须重新校验每个帧（MESSAGE、flags=0、`len ≤ max_message_size`、总长精确匹配），`ResponseSink` 对 Unary 模式拒绝预编码批量；线格式保持逐消息流内帧；TCP 批量按 ≤1 MiB 线上字节分片顺序发送（单条消息帧本身超过 1 MiB 时作为单帧例外独立成批），不得一次性物化无界迭代器；`PREAMBLE`/`TraceContext` 编解码类型不公开导出（BR-12）。TCP 直写快路径必须保持与 writer 任务的字节顺序（`pending_outbound` 仅在写完成后递减）并在 pending/部分写/失败时正确回退或关闭连接；TCP 流接收等待通过每流 `recv_waker` 在读批次末定向唤醒，不能退回连接级全局广播；单块消息帧使用 `send_encoded_frame`/`fast_write_encoded_frame`（双 `IoSlice` 零拷贝 `try_write_vectored`，仅 `WouldBlock` 才等待 `writable()`），退回通用分段路径前必须归还本地信用；`MuxConn` 关闭状态以原子 `closed_flag` 快速判断；内置标量 `Encode` 直接写 FhBin v2 标量记录并需与 `fh_data::DocBuilder` owned 编码逐字节一致；内置标量快速解码必须拒绝非规范编码（短长度必须短标签、fixint 范围必须 fixint）并回退 `fh_data` 错误；IPC 取消/超时/丢弃的调用不得将 slot 归还复用池（防止旧服务端管线消费新调用前言），服务端 `ServerCallControl` 仅在无其他 `Arc` 引用时回收复用；大载荷流内帧经 `send_bytes_parts` 以 `STREAM_DATA` 分段零拷贝发送（接收端跨段重组），小载荷保留合并帧；`fast_write_frame_refs` 的分散写上限 32 帧，部分写（含 >128 KiB 批次）必须重建并仅发送剩余字节，不得回退为整批重发。
- 流布局：Unary 用一条双向逻辑流；三种流式模式请求/响应各用一条单向逻辑流，响应流由服务端以 PREAMBLE 中 `call_id` 关联打开。传输为 TCP 上的自定义多路复用：22 字节连接前导（含窗口/流上限与 `reject_reason`）→ 14 字节头 MuxFrame（`STREAM_OPEN/DATA/FIN/RESET`、`STOP_SENDING`、`WINDOW_UPDATE`、`PING/PONG`、`GOAWAY`）→ 逻辑流内 6 字节头 StreamFrame（`PREAMBLE/MESSAGE/STATUS`）；流首帧必须为 PREAMBLE，响应方向末帧必须为 STATUS。连接窗口耗尽时会形成连接级背压，“互不阻塞”仅以连接窗口未耗尽为前提（DESIGN 6.2–6.9）。
- 双传输统一抽象：调用协议（`PREAMBLE`/`MESSAGE`/`STATUS`、状态码、取消错误码、截止时间、四种模式）与传输无关（DESIGN 6.3–6.8）；TCP 绑定 = 22 字节连接前导 + 14 字节头 MuxFrame + 逻辑流窗口流控（6.2.1–6.2.3、6.9）；iceoryx2 绑定 = 有界通道 slot 池（逻辑按调用 `channel_id` 隔离、物理 `req/resp/c2s/s2c` 复用、每调用原子信用限流与半窗口 `CREDIT` 批处理） + 受检 `IpcEnvelope`/28 字节 `Discovery`（6.10）；inbox 发现连接表受 `IpcConfig.max_inbox_publishers`（默认 32）约束，数据服务借用样本上限受 `IpcConfig.max_borrowed_samples`（默认 16，1..=4096）约束；活跃轮询短窗口后指数退避空闲睡眠以兼顾延迟与空闲 CPU。服务端默认同时暴露 IPC 与 TCP 入口，共用 `ServiceRegistry`/运行时；`Server::bind` 以实际 TCP 端口派生 IPC 命名空间 `fh_rpc/<namespace>/<port>`。传输选择器为纯逻辑组件（`LocalAddressProvider`/`IpcAvailabilityProbe` 可注入以便单测）；Span 带 `rpc.transport = "ipc" | "tcp"`。
- 截止时间只传剩余毫秒（不信赖两端时钟同步）；两端均用 `Instant::now().checked_add(deadline)` 计算且溢出时按无截止处理，绝不 panic；`u64::MAX` 约定为无截止哨兵（DESIGN 9.1–9.2，两种传输一致）。
- tracing 为必需依赖（不依赖 `tracing-subscriber`）：Span 命名/字段/事件与 `EventLevel` 过滤按 DESIGN 11.1–11.2；链路上下文由框架运行时生成 trace_id/span_id 并写入 Span 字段（`fh.trace_id`/`fh.span_id`/`fh.parent_span_id`）与 PREAMBLE `TRACE_CONTEXT`（`propagate_trace_context` 默认 true）；关闭传播时服务端 Span 为根 Span（11.3）。
- 保留方法名前缀 `__fh_rpc/`（健康检查）；用户注册保留名或重复路由必须在注册时报错（DESIGN 4.3、10.3）。

## 测试要求（强制，对应 PRD 第 8 章与 DESIGN 14 章）

### 总则

- **先测后改**：新功能必须随实现交付测试；修复 bug 必须先写一个能复现失败的回归测试，再修复使其通过。
- **每项验收有测试**：AC-01～AC-13 每一条都必须能在 `tests/` 或单元测试中找到对应断言（对照 DESIGN 14.1 与 PRD 第 8 章验收标准表；含 AC-13 自适应双传输自动选择/回退与关闭 ipc feature 降级路径）。公共 API 需有可运行的 doctest 或示例。
- **测试必须稳定可复现**：禁用真实 `sleep` 等待与宽松时间断言（超时相关使用 `tokio::time::pause` 虚拟时间或明确上限的 `tokio::time::timeout`）；随机策略使用可注入种子；单测并发运行不共享端口/全局状态；每个测试自带超时，失败时不得挂死。
- **不留残留**：测试结束必须关闭端点与任务；不得访问外网；不依赖本机环境变量。

### 单元测试（`#[cfg(test)]`，各模块内）

- **帧/PREAMBLE/STATUS 编解码**：正常往返逐字节校验；表驱动覆盖畸形输入——空载荷、各偏移截断、`len` 溢出/超限（`max-1`、`max`、`max+1` 边界）、未知帧类型、未知版本、未知模式、重复 PREAMBLE、STATUS 后残留数据、`message_len`/`detail_len` 越界、非法 flags 位、PREAMBLE 总长 303 字节上限与 trace_context 25 字节布局、STATUS 固定开销 522 字节边界、STATUS/RESET 优先级。
- **编解码契约**：`Doc`/`DocBuf`/裸类型往返等价；同一文档两次编码逐字节一致（确定性）；解码失败返回错误且不产出部分结果；`Doc` 零拷贝（校验引用区间而非复制）。
- **错误模型**：各状态码构造与映射、未知状态码保留于 `raw_code()`；调用层错误不触发堆分配（计数分配器验证）；`size_of::<RpcError>()` 约束；`detail()` 可还原 fh_data 文档。
- **运行时策略**：`RoundRobin` 分布、`Random::seed(u64)` 确定性分布、不健康端点过滤与 `fallback_to_all_endpoints` 语义；退避计算边界与抖动范围；令牌桶补充速率；截止时间剩余时长换算边界值（0、`u64::MAX` 哨兵、`checked_add` 溢出、无截止）；配置上下界越界报错；连接前导拒绝原因映射；**传输选择器纯逻辑测试矩阵**（Local/Remote × Auto/Tcp/Ipc × IPC 可用/不可用 × feature/平台开关 × 回退开关，使用注入的 `LocalAddressProvider`/`IpcAvailabilityProbe`）。
- **IPC 信封与通道**：`IpcEnvelope` 编解码往返与畸形输入（magic/版本/长度不符、超限样本、未知 frame_kind、通道 ID 不匹配）；控制消息（CANCEL/STOP_SENDING/FIN）解析；通道池上限与超时清理状态机。

### 集成测试（`tests/`，回环 TCP）

- 使用 `127.0.0.1:0` 绑定（TCP）与独立随机命名空间（IPC），无外部网络；IPC 测试使用真实 iceoryx2 服务并在结束时验证资源清理；不支持平台或关闭 `ipc` feature 时通过 `cfg` 跳过 IPC 用例并覆盖"无 IPC → 仅 TCP"路径。
- **双传输语义等价矩阵**：同一组用例分别以 `TransportMode::Tcp` 与 `TransportMode::Ipc` 运行，断言行为一致。
- 必测矩阵（TCP 与 IPC 各跑一遍）：四种调用模式（正常完成、空消息/多消息、流式 0 条与 N 条消息）；**多路复用与流控**（连接前导握手与带 `reject_reason` 的版本/参数拒收；`STREAM_OPEN/FIN/RESET/STOP_SENDING` 状态机；`WINDOW_UPDATE` 信用补充；越窗/非法 flags/非法控制帧长度/流 ID 乱序触发连接或流错误；连接窗口未耗尽时并发逻辑流互不阻塞，耗尽时形成连接级背压；重置/取消/丢弃及迟到 `STREAM_DATA` 的 `WINDOW_UPDATE(0)` 信用回收无泄漏）；**背压**（调小 `stream_recv_window`/`conn_recv_window` 与 `max_message_size`，验证发送方信用耗尽时阻塞、接收方消费并 `WINDOW_UPDATE` 后继续、无消息丢失、内存不增长）；**提前结束**（服务端流中返回错误，客户端读到对应状态码与详情）；**取消**（客户端取消/丢弃 future 后服务端处理在限定时间内停止并释放资源；服务端感知 `Cancelled`）；**超时**（客户端截止时间到期返回 `DeadlineExceeded`，服务端剩余时间前停止）；**并发**（多个并发 RPC 共享单连接，在连接窗口充足时互不阻塞）；**连接与重连**（对端不可达 → `Unavailable`；断线后按退避重连）；**负载均衡与健康检查**（多后端流量分布、不健康摘除与恢复）；**tracing**（每次调用产出 Span、客户端/服务端 Span 通过 `fh.trace_id`/`fh.parent_span_id` 字段关联、关闭传播时根 Span、`EventLevel` 开关行为、默认无 DEBUG 噪音）；**拒绝路径**（并发/速率超限 → `ResourceExhausted`）；**panic 兜底**（业务 panic → `Internal`，服务端连接不受影响）。
- 协议版本与模式校验测试：未知版本/模式必须收到 `Unimplemented` 且流/通道关闭。
- **自动选择端到端**：同主机默认选择 IPC（Span `rpc.transport="ipc"`）；显式 `TransportMode::Tcp` 走回环 TCP；`Auto` + IPC 不可用按 `allow_ipc_fallback_to_tcp` 回退 TCP 或返回 `Unavailable`；`TransportMode::Ipc` 对远程目标返回错误；配置 `local_ips` 影响作用域判定；IPC 进程退出后服务端清理通道资源。
- **IPC 专项**：慢调用背压不阻塞同服务端其他调用（通道隔离）；通道池达到 `max_concurrent_channels` 返回 `ResourceExhausted`；样本超限返回 `ResourceExhausted`；取消控制消息生效并释放共享内存样本；对端退出/通道断开映射 `Unavailable`。

### 鲁棒性与模糊测试（对应 AC-11）

- `cargo-fuzz` 目标至少覆盖 TCP 连接前导、`MuxFrame::decode`、IPC `Envelope::decode`、`Frame::decode`、`Preamble::decode`、`Status::decode` 与文档解码包装层；CI 中运行限时 smoke，本地/定期运行更长时长。
- 位翻转与随机字节测试：对合法帧的任意位翻转不得出现 panic/挂起/越界分配。
- 解码入口必须有显式的“不 panic”断言路径：对模糊语料返回 `Err`（或按协议安全忽略/关闭）是唯一合法结果，允许的错误类型按 DESIGN 3.3/6.6 映射。

### API 边界测试（对应 AC-10）

- 通过 `compile_fail` doctest 或公共 API 快照测试断言：不存在元数据、拦截器、安全机制（含 `CryptoConfig`/TLS 配置）相关公共项；跨主机默认明文 TCP；关闭 `ipc` feature 时不存在 IPC 公共后端入口（配置类型可保留并返回明确错误）。
- 手工分发路径（不用宏）必须与宏生成路径共享同一集成测试集（AC-01）。

### 性能测试与门禁（对应 AC-09、PRD 6.1）

- 基准置于 `benches/`（criterion），使用 release 构建，覆盖：一元延迟（同主机 IPC 与回环 TCP 分别测量、< 1 KB、p50）、一元吞吐（单连接/单 IPC 通道与 32 并发、p50）、流式吞吐（逐消息、`send_batch`、`send_encoded_batch` 预编码；小消息与 8×16 KiB/8×64 KiB 大消息）、编解码相对 fh_data 基准比、空闲端点内存、IPC 活跃 slot 内存、空闲 CPU 与每在途调用额外堆分配次数（用计数分配器断言阶段预算：空闲端点 < 256 KB、slot ≤4 MiB、空闲 CPU ≤2%、总分配 TCP ≤15 / IPC ≤20、框架调用状态口径 ≤2 次）。
- 基准报告需记录环境快照、依赖版本、多次测量中位数与复现命令；6.1 节数字在 M1 校准前只作评估依据，校准后作为门禁；相对基线显著退化须阻断合入或给出书面说明。
- 性能断言不得放在普通单元/集成测试中（避免 CI 波动导致假失败），除确定性的分配计数断言外。

### 提交前与 CI 必跑

```bash
python3 scripts/check_docs.py
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps
cargo test --all-features
cargo test --no-default-features          # 无 macros/ipc：仅 TCP、手写分发路径
cargo test --no-default-features --features macros  # 有宏无 IPC
cargo test --no-default-features --features ipc     # 有 IPC 无宏
cargo test <test_name>                    # 单个测试
cargo fuzz run frame_decode -- -max_total_time=60
cargo fuzz run ipc_envelope_decode -- -max_total_time=60
cargo bench --no-run
cargo +1.89.0 check --workspace --all-features --all-targets  # MSRV 1.89
cargo deny check && cargo audit
```

- 任何 `#[ignore]` 测试必须注明原因并关联待办；不得为通过测试而删除/放宽断言（除非同步修订对应文档并说明理由）。
- 测试代码同样受 `unsafe_code` 禁令约束（除非有评审记录）。

## 工具链与 CI 补充

- 上述命令已可执行（产物见 `fh_rpc/`、`fh_rpc_macros/`、`fuzz/`）；`cargo-fuzz` 目标位于 `fuzz/fuzz_targets/`。
- CI 需固定 stable 工具链版本并提交 `Cargo.lock`（锁定 iceoryx2、tokio、fh_data 版本）；基准相对基线的显著退化应阻断合入或给出书面说明。
