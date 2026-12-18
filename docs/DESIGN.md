# fh_rpc 详细设计文档（DESIGN）

| 项 | 内容 |
|---|---|
| 文档名称 | fh_rpc 详细设计文档 |
| 对应需求 | [`docs/PRD.md`](PRD.md) v1.32 |
| 文档版本 | v1.31 |
| 状态 | 已实现同步 |
| 日期 | 2026-12-18 |
| 关联文档 | `README.md`、`docs/PRD.md`、`CHANGELOG.md` |

### 修订记录

| 版本 | 日期 | 变更说明 |
|---|---|---|
| v1.0 | 2026-12-16 | 首版设计：crate 结构、trait 宏展开、线协议与流帧格式、quinn 集成、状态码映射、超时取消、连接管理/负载均衡、tracing 集成、资源与性能策略，并裁决 PRD 10.2 节全部开放问题。 |
| v1.1 | 2026-12-16 | 传输层由 QUIC（quinn）改为 TCP + 框架内置轻量多路复用层：新增连接前导、多路复用帧、逻辑流生命周期、每流/连接窗口信用流控（6.2、6.9 节）；重写第 7、8 章为 TCP 连接与运行时设计；移除 `CryptoConfig`/匿名 TLS 方案，默认明文 TCP；同步错误映射、资源预算、鲁棒性、测试与开放问题裁决。 |
| v1.2 | 2026-12-16 | 文档审阅修正：流式方法类型参数化（`RequestStream<Req>`/`ResponseSink<Resp>`）与客户端流式 async API；PREAMBLE `trace_context` 25 字节布局与总长上限；未知版本/模式统一使用 `0x07 UNIMPLEMENTED` 并定义 STATUS/RESET 优先级；修正连接窗口公平性表述与重置流信用回收规则；统一 `max_mux_frame_payload` 发送配置/接收硬上限；重写 `max_message_size`/STATUS 上限与溢出处理；`DocBuf::as_doc` 替代不可实现的 `Deref`；明确分发 future 生命周期方案；修正 `RpcError` 大小/分配与 `raw_code`；移除 `PropagatorLayer`/`tracing-subscriber` 依赖并改为框架字段关联；新增 Cargo feature 表；补全 MuxFrame flags/控制帧长度/校验规则、连接前导拒绝原因、配置边界、健康检查字段、Random 种子、截止时间饱和处理、大端编译期报错；清理编辑残留与里程碑/Stub 路径不一致。 |
| v1.3 | 2026-12-16 | 传输层升级为自适应双传输：新增统一传输抽象与传输选择器（6.10、8.4、8.5 节）；同主机使用 iceoryx2 共享内存 IPC 绑定（调用信封、每调用独立通道、零拷贝解码、有界队列背压、取消与进程退出清理）；跨主机保留 TCP 多路复用绑定；新增 `TransportMode`/`IpcConfig` 配置、平台兼容与 feature `ipc`、自动选择/回退算法、依赖与鲁棒性/测试/追溯矩阵更新；新增开放问题裁决第 7 项。 |
| v1.4 | 2026-12-16 | 实现同步与基准校准：补充 IPC 通道服务布局（`req/resp/c2s/s2c` + `<ns>/inbox` 发现）与内部 `CREDIT` 控制消息（`reserved` 携带信用数）；说明 `RequestStream<Req>::next()` 返回 `Req`（流式请求 `Doc` 以拥有缓冲解码保生命周期安全）；明确 `ipc.sample_payload_limit` 按流内帧载荷上限校验；说明 Span 元数据静态名 `fh_rpc.client`/`fh_rpc.server`（完整逻辑名见 `span.name` 字段），健康探测在客户端与服务端均不创建调用级 Span；补充基准报告 [`BENCHMARKS.md`](BENCHMARKS.md) 引用；对应 PRD v1.5。 |
| v1.5 | 2026-12-17 | 性能与池化实现同步：IPC 物理服务改为按 `(client_instance_id, slot_id)` 复用的有界通道 slot 池（逻辑 `channel_id` 仍按调用唯一，`Discovery` 扩展为 28 字节携带 `slot_id`），补充样本借用计数防复用、控制通道 pending 暂存与跨通道 FIN/数据竞态重查；TCP 增加一元请求/响应帧批量写入、缓冲读端与并发 OPEN 顺序串行化；补充 `alloc_probe` 计数分配器探针、基准报告新口径（并发吞吐/大消息流式/小消息偏差）与 CI/fuzz 工作流；对应 PRD v1.6。 |
| v1.6 | 2026-12-17 | 二轮性能与内存实现同步：新增流式批量发送 API（`ResponseSink::send_batch`、`ClientStreamCall::send_batch`、`BidiCall::send_batch`、`RequestSink::send_batch`）与 TCP 连续流帧批量编码；TCP 读端改为 `BytesMut` 零每帧分配解析、读缓冲 64 KiB，writer 小批次栈编码并合并 `STREAM_OPEN` 请求批次；服务端分发 future 在每调用流任务内以 `catch_unwind` 执行（保留 panic 隔离并去除双任务跳转）并在流回调中直接派发；IPC 增加每调用 `CreditLimiter` 原子信用与半窗口 `CREDIT` 批处理、全帧类型零拷贝样本视图、直接写入信封/帧头样本（无需中间 Vec）、借用 `PreambleRef` 与内联 `RouteString`、控制循环持续排空；新增 `IpcConfig.max_inbox_publishers`（默认 48）与 iceoryx2 `subscriber_expired_connection_buffer=4`，IPC 空闲端点堆内存降至 ~232 KB；新增 `scripts/bench_gate.py` 基准/分配门禁；对应 PRD v1.7。 |
| v1.7 | 2026-12-17 | 三轮性能与内存实现同步：新增 `encode_frame`/`send_encoded_batch` 预编码流式帧批量 API 与 TCP 精确容量拼接；TCP 直写快路径增加分散写（`try_write_vectored`）并按 `pending_outbound` 保证顺序与取消安全回退；客户端/服务端流式 `STREAM_OPEN`+PREAMBLE 合并写入，客户端流响应流等待延迟到 `finish` 实现管线化；新增 `IpcConfig.max_borrowed_samples`（默认 8，1..=4096）与 IPC 活跃 slot 内存测量（~3.38 MB <4 MiB）、控制循环自适应空闲退避（空闲 CPU ~0.66%）、活跃轮询窗口、slot 池惰性清理、控制状态全局通知与 IPC 服务端取消去 `CancelToken` 分配；`alloc_probe` 增加活跃 slot 内存与空闲 CPU 探针，`bench_gate.py` 增加 slot ≤4 MiB 与空闲 CPU ≤2% 预算；每调用总分配降至 TCP ~12.2 / IPC ~11.0；对应 PRD v1.8。 |
| v1.8 | 2026-12-17 | 第 4–6 轮优化实现同步：`encode_stream_frames_batch` 复用单 scratch 消除每消息临时分配；`MuxStream::send_bytes_parts` 对 >2 KiB 载荷按 `STREAM_DATA` 分段零拷贝发送并合并为单次写事务（避免分段 `split_to` 提升分配），小载荷保留合并帧快路径；`fast_write_frame_refs` 将 `try_write_vectored` 分散写扩展至最多 16 帧的 Batch/大 OPEN 批次；IPC `send_sample_parts` 对 ≤2048 字节多段帧栈上组装后单次 `write_from_slice`；`IpcConfig.max_borrowed_samples` 默认 16（活跃 slot ~3.44 MB <4 MiB，恢复服务端流吞吐）；新增预编码批量校验/复用与大帧流式回归测试；对应 PRD v1.9。 |
| v1.9 | 2026-12-17 | 第 7–9 轮优化实现同步：TCP `StreamState` 增加 `recv_waker`，读任务在读批次末尾按受影响流定向唤醒（替代数据/控制帧的连接级 `notify_waiters` 抖动，保留连接关闭/发送信用全局通知），32 并发一元吞吐提升至 ~105k 次/秒；IPC 每 slot 复用 `Arc<ServerCallControl>`（控制循环不再跨等待持有 Arc，`strong_count == 1` 时回池并 `reset`），取消/超时调用标记槽位不可复用修复旧管线消费新前言竞态；`bench_gate.py` 默认 3 次重复取中位数并对基线 <100 µs 指标使用 25% 噪声容差（其余 15%）；每调用总分配 IPC 降至 ~10.0；新增未知客户端流方法/丢弃取消清理回归测试；对应 PRD v1.10。 |
| v1.10 | 2026-12-17 | 单帧编码消息快路径同步：`MuxStream::send_encoded_frame` 对可装入单个 `MuxFrame` 的 6 字节流帧头+载荷优先走 `fast_write_encoded_frame`（≤2048 字节线长栈上组帧后直写；更大单块用 2 个 `IoSlice` 零拷贝 `try_write_vectored`，部分写回退后台任务保序），信用预留失败或快路径未写入时退款回退通用分段路径；服务端/客户端流式消息与 server-stream 请求改用该路径，消除每消息帧 `Vec` 分配与双重复制；新增 `transport::ipc::client::tests` 跨进程测试 独立子进程 IPC 崩溃清理测试；对应 PRD v1.11。 |
| v1.11 | 2026-12-17 | 内置字符串/字节编码优化同步：`String`/`str`/`Vec<u8>`/`[u8]` 的 `Encode` 使用 `doc::DocBuilder::with_source` 借用源与 `str_borrowed`/`bytes_borrowed` 构造文档后编码，避免 builder 辅助缓冲复制，并按载荷长度+32 预保留输出 `Vec` 容量以减少大消息编码扩容；新增借用编码与 owned 编码逐字节一致单元测试；TCP 客户端流 8×4 KiB 逐消息 ~490 MiB/s 达标，TCP 服务端流逐消息 ~294 MiB/s、`send_batch` ~509 MiB/s，IPC 流式 ~0.97–5.01 GiB/s；对应 PRD v1.12。 |
| v1.12 | 2026-12-17 | TCP 写路径减法同步：`fast_write_wire`、`fast_write_encoded_frame`、`fast_write_frame_refs` 先直接执行 `try_write`/`try_write_vectored`，仅在 `WouldBlock` 时等待 `writable()` 后重试（仍保持取消安全 guard 与部分写后台收尾）；新增小发送缓冲（4 KiB）大消息流式部分写回归测试 `tcp_small_send_buffer_partial_writes_roundtrip`；TCP 客户端流 8×4 KiB 逐消息 ~502 MiB/s 达标、服务端流逐消息 ~299 MiB/s、`send_batch` ~515 MiB/s；对应 PRD v1.13。 |
| v1.13 | 2026-12-17 | 标量直编与热路径减法同步：内置标量 `Encode`（字符串/字节/整数/布尔/f64）直接写 FhBin v2 头与标量记录，移除 `DocBuilder` 中间结构分配与复制并保留与 owned 编码逐字节一致单测；`fast_write_encoded_frame` 统一走 `try_write_vectored`（去掉小消息 2 KiB 栈缓冲零初始化与拷贝）；`MuxConn` 增加 `closed_flag` 原子位使 `is_closed`/`closed_error` 成功路径无锁；TCP 32 并发一元 ~116k 次/秒、服务端流逐消息 ~318 MiB/s、客户端流逐消息 ~524 MiB/s、IPC 流式 1.25–7.37 GiB/s；对应 PRD v1.14。 |
| v1.14 | 2026-12-17 | 内置标量快速解码同步：`decode_scalar` 快路径解析 FHB2 v2 头与文本/二进制/整数/布尔/浮点标量记录（规范 varint、UTF-8 与长度精确校验），成功直接构造内置类型，非标量或校验异常回退 `fh_data::decode` 保持原有错误分类；TCP 一元 ~31.3 µs / 32 并发 ~119k 次/秒、服务端流逐消息 ~320 MiB/s、客户端流逐消息 ~527 MiB/s，IPC 8×16 KiB 服务端流 ~6.25 GiB/s、8×64 KiB 客户端流 ~7.87 GiB/s；对应 PRD v1.15。 |
| v1.15 | 2026-12-17 | 第 10–12 轮实现同步：`open_stream_batch_split` 将关闭检查、流 ID 分配与信用扣减合并到单次状态临界区（`allocate_stream_locked`）；`MAX_SCATTER_FRAMES` 扩至 32 使更大批量流式仍走 `try_write_vectored` 分散写；IPC 客户端仅在检出闲置 >200 ms 的空闲槽位前调用 `Node::try_cleanup_dead_nodes` 并清理 inbox 发布者缓存（避免并发热路径清理阻塞），强杀服务端进程后的后续调用稳定快速映射 `Unavailable`（跨进程测试由接受 Deadline 改为断言 Unavailable）；补充畸形标量解码回退测试；TCP 32 并发 ~120k 次/秒、服务端流逐消息 ~324 MiB/s；对应 PRD v1.16。 |
| v1.16 | 2026-12-17 | 评审修复同步：标量快速解码增加规范编码校验（0x03 整数落 fixint 范围、0x05/0x06 长度 ≤15 时回退 fh_data）且 fixint 范围修正为 0x49..=0xe8；`fast_write_frame_refs` 部分写对 >128 KiB 批次完整物化并只写剩余字节，绝不返回未写回退；IPC 客户端在过期/关闭/失效槽位丢弃与检出为空时清理死节点及 inbox 缓存（空闲阈值 25 ms），跨进程崩溃测试使用确定性测试时钟并严格断言 Unavailable；门禁延迟/吞吐容差分离（1–100 µs 延迟 25% 或至多 40% 的 8 µs 抖动、吞吐 25%）；分散写上限统一文档为 32 帧；对应 PRD v1.17。 |
| v1.17 | 2026-12-17 | 全量评审修复实现同步：TCP 接收窗/重组缓冲以声明窗口为硬上限（流内帧总长超窗返回 `ResourceExhausted`），发送信用改由 `CreditGuard` 原子预留/提交/退款，写任务在关闭通知/写超时下取消并唤醒 PONG 等待，协议错误先刷新 GOAWAY 再关闭连接，移除错误流的 GOAWAY 校验；客户端 `CallState`/挂起流 RAII 清理、`Client::close`/刷新/Drop 唤醒挂起流、连接关闭竞态检查；服务端校验调用模式匹配、截止时间优先于就绪 handler、unary 错误状态丢弃缓冲响应；IPC 信用上限钳制、控制同步发送重试、发布者活性检测、首样本未知信封版本 `Unimplemented` 与响应 PREAMBLE 错误发送 `CANCEL`、拒绝并发限流；隐藏 `Preamble`/`TraceContext` 导出；内置整数与 serde 数值范围/单字符校验拒绝截断；宏支持显式方法生命周期、生成分发生命周期省略并严格校验属性与 `register_fn`；`RequestSink` 可由 `BidiCall::into_request_sink` 获取并支持 `cancel`；未知 reset 码映射 `Unknown` 保留原码；`CancelToken` 改每令牌 `Notify`；ERROR 事件在 INFO Span 关闭时仍输出；批量发送按 ≤1 MiB 线上字节分片；门禁增加绝对目标/编解码相对比/缺失损坏基线失败/PR 运行；对应 PRD v1.18。 |
| v1.18 | 2026-12-17 | 二次评审修复实现同步：TCP 重组等待时强制刷出半窗口信用消除大帧死锁；`wait_reset` 监听请求流 reset/REFUSED 唤醒流式调用；open-stream 记录 `open_sent` 避免取消时对未打开流发送 RESET 并守卫 OPEN 取消泄漏；终态 STATUS 发送按截止时间/500 ms 有界，`fail_with_goaway` 100 ms 有界；部分写任务重新检查关闭状态；重组缓冲合并小 chunk 防元数据放大，重置清空 assembler；已退休流按单调流 ID 范围判定迟到帧；GOAWAY 后新 `STREAM_OPEN` 仅拒绝该流；`local_fin` 预留在取消时回滚；IPC 预编码/STATUS 受 `sample_payload_limit` 约束（配置下限 522），错误路径标记不可复用并发送 CANCEL，peer-death 启动宽限，命名空间/slot 键包含端点地址（通配绑定回落 `any`），拒绝路径有界排队/排空，活动中流不受 slot 空闲超时影响；健康探测不产生 `call.error`；`RequestSink` 无 `ServerMessage` 约束且 `finish` 正常终结；serde map key/unit/enum 与 `()` 旧空载荷兼容；宏 `&self` 校验与 raw 标识符支持；门禁不自动覆盖基线；对应 PRD v1.19。 |
| v1.19 | 2026-12-17 | 第三轮评审修复同步：TCP 读任务在所有入站控制响应使用非阻塞/异步入队并在可能 await 前唤醒数据 waker；服务端终态发送失败由 `finish_status` 统一 abort/reset，Done Span 需 `terminal_sent`；释放服务端入站流发送 `STOP_SENDING`；客户端流式请求流 `finish` 保留 reset 可观测性；流式响应先解码再标记调用完成；IPC 信用在接收队列为空时冲刷、拒绝等待有界、控制发送重试至 slot 关闭、按端点键清理缓存、未知控制版本映射 UNIMPLEMENTED；客户端 pending 表按连接代隔离；宏 raw 方法名与 `ServerMessage::Owned`、类型路径校验；门禁损坏基线严格拒绝且不自动覆盖、CI PR 基线策略；codec 基准增加实际消息路径；宏生成 unary 响应改为 `call_unary_decoded` 在解码成功后标记调用完成；测试增加统一外层超时。对应 PRD v1.20。 |
| v1.20 | 2026-12-17 | 第四轮评审实现同步：服务端 `MuxStream::release` 仅对入站 `StreamKind::Uni` 且未收到远端 FIN 的流发送 `STOP_SENDING`；客户端 `finish`/`await_pending_response` 容忍请求流 `STOP_SENDING` 并继续读取响应流；`wait_reset` 对 `STREAM_RESET`/STOP_SENDING/本地 reset 完成并返回首个错误码，重复 `STREAM_RESET` 保留首个；TCP 响应解码在 `DecodeOwned` 成功后结束调用状态/Span；响应前导缺失/失败唤醒挂起等待者并关闭协议违规连接；客户端校验响应 PREAMBLE 的版本/模式/期望模式；GOAWAY 使用最后一次已接受入站流 ID、同锁快照且单调不增，关闭前有界等待写出；DATA-after-FIN 在归还缓冲信用前校验连接窗口；并发 `finish` 增加提交标记与通知；`open_stream_with_frames` 仅在入队 OPEN 期间持有 open 锁；小 STREAM_DATA 复制到每连接紧凑 slab（≤1 KiB 分块）限制读缓冲共享放大；控制帧溢出改有界 FIFO + 单冲刷任务；reader/writer/keepalive 任务增加 panic 兜底 close；reader 入站 channel 用 try_send；握手/连接/IPC 超时配置范围 >0 且 ≤24h 并对 `checked_add` 溢出显式报错；IPC 按对端服务静态上限 clamp 订阅并协商 `min(local, peer)` 队列容量，控制发送使用有界有序队列与可取消重试，未知控制版本最终发送 `Unimplemented` STATUS，终态 STATUS 超时仅覆盖 STATUS 发送；拒绝等待使用 `acquire_owned` + 关闭通知；服务端终态后拒绝继续发送响应消息，保留编码 `ResourceExhausted`；宏 `ServerMessage::Owned` 对自定义生命周期类型省略生命周期；门禁要求基线与当前指标键集合一致且字段完整合法；测试使用通知/条件等待替代固定 sleep 与轮询。对应 PRD v1.21。 |
| v1.21 | 2026-12-17 | 阶段 B 实现同步：`StatusCode` 补齐 gRPC 1–16 全部标准码；新增 `RetryPolicy`/`CallOptions::{idempotent,wait_for_ready}` 与一元幂等调用重试（总预算、指数退避+抖动、Span `rpc.attempts`），流式不重试，对冲仅设计评估不默认启用；新增 `PickFirst`、`ConsistentHash`（rendezvous HRW）、`LocalityAware`、`OutlierEjection`，`dns-resolver` feature 提供 `DnsResolver`；健康检查 `__fh_rpc/health/<service>` 返回 `ServingStatus::{Serving,NotServing,Unknown}`（保留 `__fh_rpc/health`），优雅关闭先置 NotServing 再排空并允许 drain 期间健康查询、LB 过滤非 Serving；可选 TCP 压缩 feature `compression-gzip`/`compression-zstd`（默认关闭，连接前导 capacity flags 协商，流内帧 COMPRESSED 标记仅用于 MESSAGE/STATUS，阈值、解压上限与畸形输入受检，IPC 默认不压缩）。对应 PRD v1.22。 |
| v1.22 | 2026-12-17 | 阶段 C 实现同步：`interruptible`/`run_dispatch`/TCP 终态发送改为就绪 future 优先的惰性 deadline timer；IPC 空闲轮询分层退避上限提升（控制 256 ms、槽位接受 128 ms、接受 32/100 ms），空闲 CPU 0.00%；`max_inbox_publishers` 默认 32（空闲 IPC ~170.9 KB，<200 KB 阶段目标）；`scripts/bench_gate.py` 支持平台标签基线解析与 `--soft` PR 相对告警，CI 按 runner 平台缓存种子基线（`benchmarks/baselines/darwin-arm64.json`、`linux-x86_64.json`）；新增 `benchmarks/tonic_compare` 独立 harness 与 `BENCHMARKS.md §4.7` 对照结论；PRD 6.1 流式验收口径经评审采用批量 API（逐消息偏差保留）。对应 PRD v1.23。 |
| v1.23 | 2026-12-17 | 阶段 D 实现同步：新增只读内省模块 `introspect`（`MethodInfo`/`ServiceInfo`/`ServerDiagnostics`/`EndpointDiagnostics` 与 `Server::{services,diagnostics}`、`Client::diagnostics`），不暴露连接内部/Preamble/TraceContext；方法级宏属性 `#[fh_rpc(idempotent | default_deadline_ms = N | compression = "gzip"\|"zstd"\|"none")]` 展开为生成客户端默认选项（`CallOptions.compression` 偏好校验连接协商 MuxConfig）；可选独立 crate `fh_rpc_ext`（断路器/并发/速率/重试预算/ResilientClient）与 `fh_rpc_typed`（`Typed<T>` 基于 serde-adapter 与 FhBin v2，支持 `DocBuf` 互转）；新增 `metrics`/`inspect`/`cookbook_wrappers` 示例与 `docs/COOKBOOK.md`。核心依赖、协议帧与公共边界不变。对应 PRD v1.24。 |
| v1.24 | 2026-12-17 | 阶段 E 稳定化同步：版本 1.0.0-rc.1；新增故障注入（SIGKILL 服务端/客户端崩溃/半开连接/慢消费者/IPC 槽位取消超时交错/`max_inbox_publishers` 边界）、长稳 `examples/soak.rs`、随机交错信用窗口与 slot 池属性测试；新增 API 快照锁与 SemVer/弃用策略、发布检查清单、覆盖率 CI、IPC 权限隔离部署说明、Windows 评估；新增 `readme_quickstart` 校验与 `quickstart`/`retry_and_transport` 示例。核心协议、公共 API 边界与依赖集不变。对应 PRD v1.25。 |
| v1.25 | 2026-12-17 | 第五轮全量评审 19 项整改同步：协议版本升至 `PROTOCOL_VERSION=2`（v2 起连接前导能力位协商压缩，v1 对端显式版本拒绝而非因未知 flags 误报协议错误）；解压移出连接全局锁并按接收窗口约束输出、zstd 窗口限制与编码器窗口绑定输入；IPC 拒绝 COMPRESSED 标志、低 `max_borrowed_samples=1/2` 支持、控制错误码全 u32 空间与未知码保留、迟到旧 `channel_id` 样本安全忽略、信封长度上溢校验；Mux 退休流 ID 下界校验、非法反向发送拒绝、STOP_SENDING 不中断接收、取消码随截止时间传播、STATUS 后迟到 RESET 忽略、连接句柄引用计数 Drop 自动关闭；客户端默认截止时间纳入重试总期限、wait_for_ready 仅重试发送前/传输可用性且受 max_attempts/预算约束、本地确定性错误不重试不记端点失败、OutlierEjection 失败码过滤与半开单探针、流式完成结果与 wait_for_ready、resolver 截止时间/取消与端点退役、诊断作用域与健康缓存修正、关闭与 active_calls 原子门控；宏保持接收者借用与显式生命周期独立；fuzz-support 隐藏入口与压缩 fuzz、API 快照字段/变体稳定化。对应 PRD v1.26。 |
| v1.26 | 2026-12-17 | 第六轮全量评审 17 项整改同步：IPC 自适应借用（按实际打开服务静态 `subscriber_max_borrowed_samples` 上限复制并释放样本，覆盖流式持有 DocBuf/Message 与配置不一致）、STATUS 尾帧检测严格、远端 FIN/信用归还/queue=1 拒绝路径不死锁；响应首帧畸形/类型错误唤醒挂起调用；解压输出纳入连接级内存预算、zstd 窗口超限映射 ResourceExhausted；OutlierEjection 探针令牌+租约+旧结果隔离、端点移除清理与本地错误释放、远端响应重置被动失败；默认截止时间校验、流式重试总预算/尝试期限、关闭感知等待、选择器本地配置错误不重试；扩展韧性层有界窗口/中性计数/半开探针/令牌预算/限流时钟；reset 映射集中、响应流必须 Uni、服务端响应流保留截止时间/重置码、STATUS 编码失败兜底、STATUS 后尾帧显式 RESET、MuxStream::finish 检查 STOP_SENDING、健康检查精确匹配保留前缀、messages_sent 成功后计数、resolver 移除清理 IPC 端点池；宏 `'_` 生命周期独立展开。对应 PRD v1.27。 |
| v1.27 | 2026-12-17 | 第七轮全量评审 22 项整改同步：IPC FIN 唤醒 `acquire_req_credit`、server-stream 发送失败继续读取排队 STATUS、拒绝等待队列与排空修正、客户端 close 取消在途调用、IPC slot 代际校验防止端点移除后回池；一元 future drop 释放 LB 探针；响应前导 RESET/未知 call_id 唤醒与取消历史隔离；解压预算合并线上字节/工作区/输入/输出容量；zstd 结构化错误码分类；reset 映射与 backoff 时长校验；扩展韧性层半开 neutral/准入 drop/record_at/窗口上限/预算令牌/就绪等待优先级；LocalityAware 令牌转发与 OutlierEjection 移除结果隔离；STOP_SENDING 生命周期语义与文档修正；宏输入生命周期计数与泛型参数顺序；API 快照纳入隐藏项、测试去竞态/墙钟断言与 CI clippy。对应 PRD v1.28。 |
| v1.28 | 2026-12-18 | 第八轮全量评审 25 项整改同步：解压计划/预算区分 workspace 与声明输出并纳入 zstd `DCtx`+流式块窗口，读任务按连接内存预算门控防止解压输出与线上窗口叠加；zstd 严格单帧遍历与结构化错误分类、gzip 严格单 member/尾随检查、16 KiB 分块几何扩容；响应流 PREAMBLE 前 RESET 仅隔离该流；IPC 关闭/代际/slot 复用与陈旧后端隔离、未知控制版本错误优先级、拒绝等待队列不丢弃、预编码批量容忍 early FIN、本地取消不清空端点池、一元响应最多一条 MESSAGE；Mux 大帧批量流式分批不预分配无界帧向量、非幂等 fast-write pre-send 标记、OutlierEjection 令牌转发与有界墓碑；流式 `wait_for_ready` 仅重试 pre-send、宏显式拒绝方法级泛型；恢复弃用 `reset_code_for_status` 兼容 API；`fh_rpc_ext` 非单调窗口清理、tokio 虚拟时钟限流、在途 future drop 中性、准入失败退还速率令牌；PREAMBLE 流内帧头 flags 归零与错误码统一；文档/覆盖率/测试去竞态与确定性改造；对应 PRD v1.29。 |
| v1.29 | 2026-12-18 | 第九轮全量评审 19 项整改同步：读预算门控按实际占用字节与单帧 Mux 头余量计算并限制单次读取，消除 64 KiB 最小窗口满窗口帧死锁与容量 head-of-line 阻塞；入站内存校验改为真实流缓冲/读缓冲/在途 inflight，不再把 pending credit 重复计为 live wire；gzip 采用零分配头解析（跳过 FEXTRA/FNAME/FCOMMENT，校验 FHCRC/CRC32/ISIZE）与 48 KiB decoder workspace，zstd 运行时 workspace 计入 DCtx sizeof + 流缓冲，64 KiB 最小窗口对 zstd 明确返回 ResourceExhausted；解压 session 动态读取当前线上占用，wire_floor 不再冻结；响应流 PREAMBLE 跨 assembler/recv_buf 分段提取 call_id、无 PREAMBLE RESET 隔离唤醒等待者、迟到/已取消 method_name 前导不再关闭共享连接；非幂等/流式 fallback 与 send 路径按未发送数据标记 pre-send；OutlierEjection 映射内外层 token 支持嵌套组合；多批次发送按批提交 CreditGuard 并回退未发送余额；初始流打开批量超阈值走 fallback/有界批次不物化巨量帧向量；IPC未知控制版本错误优先、有界拒绝队列固定 worker+去重+关闭响应、终态 STATUS 发布前退休请求读取、控制队列满唤醒信用等待者、服务端读取循环检查槽位关闭；非法 stream_id 1/低于 peer_base 拒绝；Deadline 分支去除重复 abort；ext 时钟域/精度/上界/chronological consecutive/Cancelled 零分配/pre-send 速率令牌退还；宏拒绝 impl Trait 与 trait 类型泛型；测试代理同步决策与事件等待、API 快照纳入 deprecation/attrs、文档与变更记录同步。对应 PRD v1.30。 |
| v1.30 | 2026-12-18 | 第十轮全量评审 19 项整改同步：压缩读门控为控制帧载荷预留 8 字节（总 22 字节余量）、解压预算按状态锁内 inflight+wire 原子预留且已交付解压消息不占预算；压缩配置校验要求 `conn_recv_window >= 2×stream_recv_window+workspace`；响应流前导前 reset 仅隔离最旧挂起调用并记录取消历史、请求流随关联失败 reset；pre-send 持久 sent 标志/缺失流保守判定、IPC credit/send 失败标记；压缩批量不预分配未压缩容量、大帧打开释放全局 open_lock 后再等信用/写完成；迟到/错误响应前导单次 reset、STATUS 失败按真实错误映射 reset 且跳过已 reset 流、Deadline abort 去重；IPC 客户端 early_error/early 控制暂存、控制错误优先于中断、finish_send 终态检查、服务端 early 控制错误应用且拒绝池快速探测双订阅者/接受循环非阻塞；resolver 等待可被关闭中断且关闭后不写缓存；流式传输选择失败纳入健康/LB 记账；ext 统一暂停虚拟时钟、在途 drop 不退速率令牌、pre-send 退款判定、断路器独立连续失败样本与事件时间冷却、RetryBudget epsilon 一致；宏拒绝生命周期泛型 trait；恢复 ProtoError 兼容变体；API 快照去除 span；测试去真实等待与墙钟断言。对应 PRD v1.31。
| v1.31 | 2026-12-18 | 第十一轮全量评审 13 项整改同步：压缩读门控改为按帧分类的原子数据预留（数据载荷受 conn_recv_window 约束，头/控制载荷使用固定 22 字节 slack 且不借给数据），数据准入超预算改为流级拒绝/背压而非关闭共享连接，超窗 STREAM_DATA 由头部 precheck 立即协议关闭；配置校验按运行时未知大小 zstd 流式 workspace 公式计算压缩最小连接窗口；服务端并发上限校验 Semaphore::MAX_PERMITS；IPC 控制路由锁消除 server/client early-error/pending/current 竞态、保留未来通道控制、fresh slot 不丢弃拒绝 STATUS、early 控制错误优先于 shutdown/并发/限流/路由/响应前导；响应流未归属 reset 作为连接级协议错误、静默移除记录取消历史；IPC 请求帧 per-call 提交状态判定 pre-send、本地编码/selector 标记、发送重试观察 early FIN/peer-gone；MuxStream reset/abort_response 去重、reset_request_stream 使用集中映射、流式 finish 失败 reset 请求流；stream open 在 open_lock 外预取 writer permit 避免满队列阻塞其他打开；ext RateLimiter 统一 std Instant 时间线、在途发送单调消耗速率令牌、RetryBudget 小量补充不归零且不超 max；dead-node cleanup throttle 修正 100 ms；修复配置注释/文档/测试与 CI 压缩 feature 矩阵。对应 PRD v1.32。

---

## 目录

1. [设计目标与约束](#1-设计目标与约束)
2. [总体架构与 crate 结构](#2-总体架构与-crate-结构)
3. [公共类型与错误模型](#3-公共类型与错误模型)
4. [服务定义与 trait 宏](#4-服务定义与-trait-宏)
5. [编解码与消息模型](#5-编解码与消息模型)
6. [调用协议、TCP 多路复用与 iceoryx2 IPC 绑定](#6-调用协议tcp-多路复用与-iceoryx2-ipc-绑定)
7. [端点、连接与调用运行时](#7-端点连接与调用运行时)
8. [传输集成与配置（TCP 多路复用 / iceoryx2 IPC / 自动选择）](#8-传输集成与配置tcp-多路复用--iceoryx2-ipc--自动选择)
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

本设计遵循 PRD 的六项目标（类型即契约、TCP 多路复用传输、高效编解码、能力完整而克制、可观测原生、纯 Rust）以及以下硬约束：

| 约束 | 设计落点 |
|---|---|
| 不提供元数据、拦截器、安全机制 API | 线协议中除调用必需的固定字段（方法名、模式、截止时间、框架私有链路字段）外，不承载任何用户可读写键值对；公共 API 中不存在相应接口 |
| 双传输核心组件 | 运行时的必需依赖为 `iceoryx2`（同主机 IPC，`ipc` feature，默认启用）、`tokio`（TCP、运行时与同步原语）、`fh_data`、`bytes`、`tracing`、`getrandom`、`if-addrs`（本机地址枚举，`ipc` feature）；宏 crate 的 `syn`/`quote` 仅为编译期依赖 |
| 无 IDL | 服务契约由 Rust trait 声明，宏只做编译期代码生成 |
| 畸形输入不 panic | 所有解码入口返回 `Result`，长度与深度在读取前校验；帧解析使用受检切片读取 |
| 默认无认证传输 | 跨主机为纯明文 TCP；同主机 IPC 数据位于共享内存，依赖操作系统权限；均不内置 TLS、证书校验、加密或鉴权（见 8.3 节） |
| 环境自适应传输选择 | 默认 `TransportMode::Auto`：同主机目标探测到 iceoryx2 服务后走 IPC，否则按配置回退 TCP；跨主机目标走 TCP；显式 `Tcp`/`Ipc` 配置可覆盖（见 8.5 节） |
| 固定协议版本 | 协议版本 `PROTOCOL_VERSION = 2`；连接前导与流前导均校验版本，未知版本返回 `Unimplemented` 并关闭流/连接 |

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
        FR["调用帧 + TCP 多路复用帧编解码<br/>proto/ + mux/ + ipc/"]
        LB["连接池 · Resolver · LoadBalancer · 健康检查"]
        SEL["传输选择器（Auto / Tcp / Ipc）"]
    end
    subgraph DEP["核心依赖"]
        FD["fh_data（Doc / FhBin v2）"]
        TM["TCP 后端：tokio TCP + 多路复用层（逻辑流 / 窗口流控）"]
        IX["IPC 后端：iceoryx2 共享内存（通道 slot 池 / 有界队列）"]
        TR["tracing"]
    end

    ST --> SRV
    SC --> CLI
    SRV --> RT
    CLI --> RT
    CLI --> LB
    LB --> SEL
    SEL --> TM
    SEL --> IX
    RT --> FR
    RT --> FD
    RT --> TR
    FR --> TM
    FR --> IX
```

### 2.2 crate 划分

仓库包含两个 crate：

| crate | 类型 | 职责 |
|---|---|---|
| `fh_rpc` | 库 | 端点、调用运行时、线协议、编解码集成、tracing、负载均衡 |
| `fh_rpc_macros` | proc-macro | `#[fh_rpc::service]` 属性宏：trait 规范化、客户端 stub、服务端分发器生成 |

`fh_rpc_macros` 为 `fh_rpc` 的**可选依赖**（启用了 `macros` feature 时可用），仅编译期使用，不进入运行时依赖图；启用时 `fh_rpc` re-export 宏：`pub use fh_rpc_macros::service;`（`#[fh_rpc::service]` 属性宏）。未启用时用户可手工实现分发（见 4.2）。

Cargo features：

| feature | 默认启用 | 关联依赖 | 说明 |
|---|---|---|---|
| `macros` | 是 | `fh_rpc_macros`（optional） | `#[fh_rpc::service]` 属性宏与生成代码；关闭后仍可编译与手工注册 |
| `ipc` | 是 | `iceoryx2`、`if-addrs`（optional） | 启用 iceoryx2 同主机 IPC 传输后端；关闭或目标平台不支持时 `TransportMode::Auto` 自动降级为仅 TCP，`TransportMode::Ipc` 返回明确错误 |
| `serde-adapter` | 否 | `serde`（optional） | `Serde<T>` 消息包装类型（见 5.4） |
| `dns-resolver` | 否 | 无（使用 Tokio `lookup_host`） | `DnsResolver` 轻量 DNS 解析器（10.1） |
| `compression-gzip` | 否 | `flate2`（optional，rust_backend） | TCP MESSAGE/STATUS gzip 载荷压缩（6.11） |
| `compression-zstd` | 否 | `zstd`（optional） | TCP MESSAGE/STATUS zstd 载荷压缩（6.11） |

默认 feature 集为 `default = ["macros", "ipc"]`；`cargo test --no-default-features` 验证无宏/无 IPC 的纯 TCP 手工分发构建路径（见 14.3）。

### 2.3 `fh_rpc` 模块布局

```
fh_rpc/src/
├── lib.rs            公共导出与 crate 文档
├── config.rs         ServerConfig / ClientConfig / EventLevel
├── error.rs          StatusCode / RpcError
├── cancel.rs         CancelToken / CancelHandle
├── trace.rs          Span 字段、EventLevel 与事件输出
├── message/
│   ├── mod.rs        Encode / Decode / DecodeOwned / ServerMessage / StreamMessage / 批量编码
│   ├── builtins.rs   Doc / DocBuf / 裸类型实现与标量快路径
│   ├── stream.rs     RequestStream / ResponseSink / ResponseStream / ClientStreamCall / BidiCall / RequestSink
│   ├── serde_adapter.rs （feature = "serde-adapter"）Serde<T> 适配
│   └── tests.rs      编解码单元测试
├── proto/
│   ├── mod.rs        协议常量、版本、流内帧类型、错误码
│   ├── frame.rs      流内 Frame 头与载荷的编码/解码（受检）
│   ├── preamble.rs   流前导帧编解码（crate 内部，trace_context 不公开）
│   └── status.rs     STATUS 帧编解码（受检）
├── mux/
│   ├── mod.rs        连接前导、多路复用连接导出
│   ├── conn.rs       读写任务、逻辑流、窗口流控与信用守卫（mux 连接驱动）
│   ├── frame.rs      MuxFrame / ConnectionPreface 编解码（受检）
│   ├── stream.rs     逻辑流状态机（打开/半关闭/重置）
│   └── flow.rs       接收窗口与重组缓冲状态
├── transport/
│   ├── mod.rs        Transport 抽象、TransportKind/EndpointScope
│   ├── selector.rs   通信环境识别（本机地址集）、传输选择与回退算法
│   ├── tcp/
│   │   ├── mod.rs    TcpConfig / MuxConfig 与 TCP 后端
│   │   └── handshake.rs  TCP 连接前导与参数校验
│   └── ipc/
│       ├── mod.rs    IpcConfig、服务命名、信用限流、信封/样本发送与节点辅助
│       ├── envelope.rs IPC 调用信封与控制消息编解码（受检）
│       ├── client.rs IPC 客户端运行时、slot 池、调用驱动与控制循环
│       └── server.rs IPC 服务端接受循环、slot 流水线与控制循环
├── client/
│   ├── mod.rs        Client / ClientHandle / CallOptions / 端点缓存
│   ├── call.rs       一元与流式调用驱动、挂起流与取消动作
│   ├── endpoint.rs   端点连接状态、健康标记与挂起流表
│   ├── resolver.rs   Resolver trait / StaticResolver
│   ├── lb.rs         LoadBalancer trait / RoundRobin / Random
│   └── health.rs     主动与被动健康检查
└── server/
    ├── mod.rs        Server / ServerConfig / ServiceSet
    ├── registry.rs   方法注册表与冲突检测
    ├── call.rs       ServerCall / CallShared / 状态与消息收发
    ├── conn.rs       TCP 连接驱动、流接入与调用流水线
    └── exec.rs       分发执行、截止时间与 panic 隔离
```

### 2.4 依赖清单

| 依赖 | 用途 | 必需性 |
|---|---|---|
| `iceoryx2` | 同主机共享内存 IPC 传输后端 | 必需（由默认 feature `ipc` 启用；可关闭） |
| `tokio` | 异步运行时、TCP 监听/连接（`net`）、流式 I/O、同步原语与定时器 | 必需 |
| `fh_data` | 文档模型与 FhBin v2 编解码 | 必需 |
| `flate2` | 可选 gzip 载荷压缩 | 仅 `compression-gzip` feature |
| `zstd` | 可选 zstd 载荷压缩 | 仅 `compression-zstd` feature |
| `bytes` | 零拷贝缓冲共享（`Bytes`/`BytesMut`） | 必需 |
| `tracing` | 原生可观测 | 必需 |
| `getrandom` | 生成 trace_id / span_id、`Random` 策略种子、IPC 客户端实例 ID | 必需 |
| `if-addrs` | 枚举本机网络接口地址用于同主机判定 | 由 `ipc` feature 启用 |
| `syn`/`quote`/`proc-macro2` | 宏实现 | 仅 `fh_rpc_macros`；由 `macros` feature 启用 |
| `serde` | `serde-adapter` 特性 | 可选（非默认） |

> 不依赖 `tracing-subscriber`：Span 字段关联由框架运行时直接写入 `tracing::Span` 字段完成（见 11.3）。

---

## 3. 公共类型与错误模型

### 3.1 状态码

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum StatusCode {
    Ok = 0,
    Cancelled = 1,
    Unknown = 2,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    AlreadyExists = 6,
    PermissionDenied = 7,
    ResourceExhausted = 8,
    FailedPrecondition = 9,
    Aborted = 10,
    OutOfRange = 11,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
    DataLoss = 15,
    Unauthenticated = 16,
}
```

未知数值在解码时映射为 `Unknown`，原始数值保存在 `RpcError::raw_code` 中（已知状态码的 `raw_code` 即其枚举整数值），保证前向兼容。数值与 gRPC 对齐（PRD FR-07）。

### 3.2 `RpcError`

```rust
#[derive(Debug, Clone)]
pub struct RpcError {
    code: StatusCode,
    /// 线上原始状态码数值（未知状态码时保留原值；已知状态码等于其枚举整数值）
    raw_code: u32,
    /// 简短原因，远程来源时由对端 STATUS 帧携带（上限 512 字节 UTF-8）
    message: Option<Arc<str>>,
    /// 应用层错误详情，FhBin v2 文档字节；共享引用计数，克隆不复制
    detail: Option<Bytes>,
    /// 错误来源：本地传输/本地逻辑/远端应用
    origin: Origin,
    /// 该错误是否发生在请求尚未向端点发出之前（传输层内部标记，
    /// 供 wait_for_ready 判断安全重试；公共访问器为 `is_pre_send()`）
    pre_send: bool,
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

- 错误对象为轻量记录体（`code`/`raw_code`/`origin`/`pre_send` 与两个 `Option` 指针字段；实际大小由单元测试中的 `size_of::<RpcError>()` 断言约束，目标 ≤ 64 字节），可克隆且无 `Box`/`Vec` 等独占堆分配。常见调用层错误（`DeadlineExceeded`、`Cancelled`、`Unavailable`）**不产生堆分配**；`Arc<str>` 与 `Bytes` 只在存在远端消息或应用详情时分配，克隆只增加引用计数。
- 应用层错误访问：
  ```rust
  impl RpcError {
      pub fn code(&self) -> StatusCode;
      pub fn raw_code(&self) -> u32;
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
| IPC 后端不可用且未允许回退 / IPC 服务发现失败 / IPC 共享内存权限不足 | `Unavailable` | Transport | 客户端（或服务端 bind 配置错误） |
| IPC 通道队列满且发送等待超过截止时间 | `DeadlineExceeded` | Transport | 调用方本地计时 |
| 业务返回的表内其他状态码 | 原样 | Remote | 服务端 |
| 其余未分类错误 | `Unknown` | 相应来源 | — |

---

## 4. 服务定义与 trait 宏

### 4.1 调用模式与用户书写签名

服务 trait 中方法的参数与返回类型决定调用模式。框架约定四种形态（`Req`/`Resp` 为任意可编码类型，如 `Doc<'_>`、`i64`、`String`）：

| 模式 | trait 方法签名（用户书写） | 说明 |
|---|---|---|
| 一元（Unary） | `async fn m(&self, req: Req) -> Result<Resp, RpcError>;` | 请求与响应各一条消息 |
| 服务端流（ServerStream） | `async fn m(&self, req: Req, tx: ResponseSink<Resp>) -> Result<(), RpcError>;` | 返回 `Ok(())` 表示正常结束；`Err(e)` 以 `e.code()` 结束流 |
| 客户端流（ClientStream） | `async fn m(&self, req: RequestStream<Req>) -> Result<Resp, RpcError>;` | 从 `RequestStream<Req>` 读取直到请求方向 FIN |
| 双向流（Bidi） | `async fn m(&self, req: RequestStream<Req>, tx: ResponseSink<Resp>) -> Result<(), RpcError>;` | 两个方向独立收发 |

- `RequestStream<Req>`：客户端流/双向流的服务端请求接收端，元素类型为 `Req`（服务端侧以 `Decode<'de>` 解码）；`ResponseSink<Resp>`：服务端流/双向流的响应发送端，元素类型为 `Resp`（实现 `Encode`）。泛型参数是契约的一部分：一元与客户端流的 `Resp` 来自返回值，客户端流/双向流的 `Req` 与两种流式模式的 `Resp` 由泛型参数在编译期确定，客户端 stub 与服务端分发器的消息类型均可由宏推导（PRD FR-01.4）。
- 对应的客户端侧交互句柄（见 4.5）：`RequestSink<Req>`、`ResponseStream<Resp>`、`ClientStreamCall<Resp>`、`BidiCall<Req, Resp>`。
- `PREAMBLE` 与 `TraceContext` 编解码类型为框架内部实现，不在公共 API 导出；业务不可读写 `trace_context`（BR-12）。

模式判定规则（宏在编译期按第二个参数与返回类型判定，不满足任一形态时给出编译错误）：

- 返回 `Result<_, RpcError>` 且无 `ResponseSink<..>` 与 `RequestStream<..>` → Unary；
- 含 `tx: ResponseSink<Resp>`、入参非流 → ServerStream；
- 入参为 `RequestStream<Req>`、无 `tx` → ClientStream；
- 两者都有 → Bidi。
- 所有出现的 `Req`/`Resp` 必须是具体消息类型（可带生命周期参数，如 `Doc<'a>`），且分别满足 `Decode`/`Encode`（及 `ServerMessage`/`DecodeOwned`）约束；泛型参数缺失（直接写 `ResponseSink`/`RequestStream`）为编译错误。
- 宏阴性契约：服务 trait 不允许任何泛型参数（生命周期、类型、常量泛型一律编译错误），方法不允许类型/常量泛型，输入与返回位置均不允许 `impl Trait`；对应 trybuild 反例覆盖生命周期泛型 trait、类型/常量泛型 trait、方法类型/常量泛型及 `impl Trait` 参数/返回。
- 实现说明：`RequestStream<Req>` 为流式请求接收端，`next()` 返回 `Option<Result<Req, RpcError>>`。由于安全 Rust 无法让返回的借用视图指向 `&mut self` 内部缓冲，流式请求的 `Doc<'a>` 消息由拥有缓冲（`fh_data::decode_owned`）解码为 `Doc<'static>` 并协变为请求生命周期；非流式请求及响应侧 `DocBuf` 仍保持零拷贝（持有 `Bytes` 切片或 iceoryx2 共享内存样本，经 `as_doc()` 访问）。

### 4.2 宏的输入与展开

用户书写：

```rust
use fh_data::Doc;
use fh_rpc::{RpcError, ResponseSink, RequestStream};

#[fh_rpc::service]
pub trait DeviceControl {
    /// 一元：ping
    async fn ping(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;

    /// 服务端流：状态推送
    async fn status_stream(&self, req: Doc<'_>, tx: ResponseSink<Doc<'_>>)
        -> Result<(), RpcError>;
}
```

`#[fh_rpc::service]` 展开为三部分：规范化 trait 保留在用户命名空间；生成物放入隐藏模块 `__fh_rpc_device_control`，并在同一作用域以 `pub use` 导出公开的 `DeviceControlClient` 与 `pub fn register_device_control`（函数名为 trait 名的 snake_case 前缀 `register_`，允许与用户自定义标识符冲突时通过 `#[fh_rpc(register_fn = "...")]` 覆盖）：

1. **规范化 trait 声明**（保留用户命名空间中的 `DeviceControl`）：
   将 `async fn` 规范化为显式 RPITIT，并补上 `Send` 约束与生命周期：

   ```rust
   pub trait DeviceControl: Send + Sync + 'static {
       fn ping<'__fh_rpc_a>(
           &self,
           req: Doc<'__fh_rpc_a>,
       ) -> impl Future<Output = Result<Doc<'__fh_rpc_a>, RpcError>> + Send;
       fn status_stream<'__fh_rpc_a, '__fh_rpc_a1>(
           &self,
           req: Doc<'__fh_rpc_a>,
           tx: ResponseSink<Doc<'__fh_rpc_a1>>,
       ) -> impl Future<Output = Result<(), RpcError>> + Send;
   }
   ```

   输入位置的每个 `'_` 独立展开为新的生命周期参数（合成生命周期先于类型/常量泛型插入）；输出位置 `'_` 仅在输入类型实际使用的生命周期恰好一个时复用该生命周期，否则各自新建。方法声明的但未出现在输入中的显式生命周期不影响输出 elision。接收者 `&self` 不与方法生命周期绑定，也不额外附加 `+ 'a` 约束。用户实现仍写 `async fn`（与 RPITIT 兼容），多 `'_` 输入的实现需分别命名生命周期（如 `status_stream<'a, 'b>`）。宏不接受 trait 级生命周期/类型/常量泛型、方法级类型/常量泛型和参数/返回位置 `impl Trait`（均为编译错误）。

2. **客户端 Stub**：

   ```rust
   pub mod __fh_rpc_device_control {
       pub struct DeviceControlClient { inner: fh_rpc::ClientHandle }
       impl DeviceControlClient {
           /// 构造方式：直接传入 ClientHandle，或通过 Client::stub() 构造（见 7.2 节）
           pub fn new(inner: fh_rpc::ClientHandle) -> Self;
           pub async fn ping(&self, req: impl Encode) -> Result<DocBuf, RpcError>;
           pub async fn ping_with(&self, opts: CallOptions, req: impl Encode)
               -> Result<DocBuf, RpcError>;
           // 流式方法返回可交互句柄，见 4.5 节
           pub async fn status_stream(&self, req: impl Encode)
               -> Result<ResponseStream<DocBuf>, RpcError>;
       }
       impl From<fh_rpc::ClientHandle> for DeviceControlClient { /* ... */ }
       pub struct DeviceControlService<S>(pub S);
       pub fn register_device_control<S: DeviceControl + 'static>(
           server: &mut fh_rpc::Server, svc: S) -> Result<(), fh_rpc::RegisterError>;
   }
   pub use __fh_rpc_device_control::{DeviceControlClient, register_device_control};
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

   每个方法在分发函数内以 `async move` 块完成：按模式读取请求消息——**请求载荷（`Bytes`/`Vec<u8>`）在读入后由该 `async` 块自身持有** → 在块内 `Decode::decode(&buf)` 得到零拷贝 `Doc<'a>` → 调用业务实现并 `await` → 写响应帧/状态帧。由于缓冲与借用它的 `Doc` 同处于这一个由 `Box::pin` 装箱的 future 内部，Rust 生成的状态机（编译器内部实现的自引用）允许借用跨越 `.await`，而对外类型仍满足 `'static`；**不需要自引用结构体或 `unsafe`**。分发入口不得把借用局部变量（声明在 future 外部）的 `Doc` 传入装箱 future；生成的代码由宏保证这一点，手工实现 `DispatchFn` 时须遵守同一约束。
   - `RequestStream<Req>::next()` 返回拥有解码结果 `Req`（`Doc<'_>` 由 `fh_data::decode_owned` 构造，保持安全 Rust 生命周期约束）；流式请求方向不要求多次借用同一缓冲，因而不需要自引用结构。
   - **每次调用一次 `Box::pin`（1 次堆分配），这是每在途调用额外分配预算（PRD 6.1：≤ 2 次）的主要构成。**

宏不执行类型系统之外的推断、不解析其他文件、不做运行时反射。**禁用/不写宏时**，用户可手工实现 `ServiceDescriptor` 与 `DispatchFn`（均为公共 API），框架行为完全一致（对应 AC-01）。

### 4.3 方法路由与命名冲突

- 方法完整路由名：`"{trait 名}/{方法名}"`，例如 `"DeviceControl/ping"`。
- `#[fh_rpc::service]` 支持可选属性 `#[fh_rpc(name = "...")]` 覆盖 trait 名部分（属性宏透传）；未指定时使用 trait 标识符原文。
- 服务经生成的 `register_<trait_snake_case>(&mut Server, svc)`（见 4.2）注册，写入 `ServiceRegistry`：
  ```rust
  struct ServiceRegistry { methods: HashMap<String, MethodEntry> }
  ```
  同一完整路由名重复注册返回 `RegisterError::AlreadyRegistered(route)`（PRD FR-01.2）。
- 以 `__fh_rpc/` 为前缀的方法名保留给框架（如健康检查），用户注册返回 `RegisterError::ReservedName`；`#[fh_rpc::service]` 在编译期拒绝服务名 `__fh_rpc`（保留路由前缀），并由 trybuild 反例覆盖。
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
| `Doc<'a>` | `Doc<'a>`（零拷贝） | `DocBuf` | 拥有缓冲的文档，提供 `as_doc(&self) -> Doc<'_>` 方法（不实现 `Deref`，见 5.1） |
| `i64` / `u64` / `i32` / `u32` / `f64` / `bool` | 原类型 | 原类型 | 单值根节点编码 |
| `String` / `Vec<u8>` | 原类型 | 原类型 | 解码时复制 |
| `()` | `()` | `()` | 空消息（规范化编码为 FhBin 空对象 `EMPTY_DOC`；解码兼容旧版 `len=0`） |
| `T: Encode + DecodeOwned` 自定义类型 | 原类型 | 原类型 | 见 5.4 节 |

> 客户端侧返回的 `DocBuf` 通过 `as_doc()` 访问零拷贝文档视图；服务端请求侧直接得到借用请求缓冲的 `Doc<'a>`。流式服务端的 `RequestStream<Req>` 与 `ResponseSink<Resp>` 分别按 `Req`/`Resp` 的类型映射工作。

### 4.5 流式方法在客户端侧的形态

| 模式 | 客户端 API（生成，调用侧类型均为消息映射后的 `Owned`） |
|---|---|
| Unary | `pub async fn m(&self, req: impl Encode) -> Result<Owned, RpcError>` |
| ServerStream | `pub async fn m(&self, req: impl Encode) -> Result<ResponseStream<Owned>, RpcError>`<br>`impl<T> ResponseStream<T> { pub async fn message(&mut self) -> Option<Result<T, RpcError>> }` |
| ClientStream | `pub async fn m(&self) -> Result<ClientStreamCall<Owned>, RpcError>`<br>`impl<R> ClientStreamCall<R> { pub async fn send(&mut self, msg: impl Encode) -> Result<(), RpcError>; pub async fn send_batch<M: Encode>(&mut self, msgs: impl IntoIterator<Item = M>) -> Result<(), RpcError>; pub fn encode_frame<M: Encode>(&self, msg: M) -> Result<Bytes, RpcError>; pub async fn send_encoded_batch<I, F: AsRef<[u8]>>(&mut self, frames: I) -> Result<(), RpcError>; pub async fn finish(self) -> Result<R, RpcError> }` |
| Bidi | `pub async fn m(&self) -> Result<BidiCall<ReqOwned, RespOwned>, RpcError>`<br>`pub async fn send(&mut self, msg: impl Encode) -> Result<(), RpcError>`；`pub async fn send_batch<M: Encode>(&mut self, msgs: impl IntoIterator<Item = M>) -> Result<(), RpcError>`；`pub fn encode_frame<M: Encode>(&self, msg: M) -> Result<Bytes, RpcError>`；`pub async fn send_encoded_batch<I, F: AsRef<[u8]>>(&mut self, frames: I) -> Result<(), RpcError>`；`pub async fn finish_send(&mut self) -> Result<(), RpcError>`；`pub async fn message(&mut self) -> Option<Result<RespOwned, RpcError>>` |

- 所有可能阻塞于发送信用或接收数据的操作（`send`、`send_batch`、`finish`、`finish_send`、`message`）均为 `async fn`，必须 `.await`；它们直接等待多路复用层的流控信用与 TCP 写完成（与 7.3 节一致）。
- 服务端 `ResponseSink::send_batch` 与客户端 `ClientStreamCall::send_batch`/`BidiCall::send_batch`/`RequestSink::send_batch` 一次等待整批消息（或整批编码后的连续流帧）的信用与写完成；线上仍逐消息编码为流内帧，接收端逐消息交付，不改变协议语义。批量过大或超过当前窗口时自动回退为逐帧信用等待发送。
- 预编码批量：`ResponseSink`、`ClientStreamCall`、`BidiCall`、`RequestSink` 的 `encode_frame` 将一条消息编码为完整 MESSAGE 流内帧 `Bytes`（6 字节流内帧头 + FhBin 载荷）；`send_encoded_batch` 对每个帧重新校验帧类型、flags、长度上限与总长精确匹配（非法返回 `InvalidArgument`/`ResourceExhausted`，`ResponseSink` 对 Unary 模式拒绝），TCP 精确预留容量拼接后经批量写路径发送，IPC 逐帧校验后写入 loaned 样本；线格式与逐条发送一致，支持重复发送同一组预编码帧。
- 每个生成方法同时提供 `_with(CallOptions, ...)` 变体用于设置截止时间。
- `ResponseStream::message()` / `BidiCall::message()` 在流正常结束（收到 `Ok` STATUS）时返回 `None`；收到非 `Ok` 状态时返回 `Some(Err(...))` 并终结流。
- `finish_send()` 发送请求方向 `STREAM_FIN`；`finish()` 发送 `STREAM_FIN` 后等待并返回响应。
- 所有客户端流式句柄（`ResponseStream`/`ClientStreamCall`/`BidiCall`/`RequestSink`）提供 `cancel()`；`BidiCall::into_request_sink()` 可获取请求侧 `RequestSink<Req>` 发送句柄（转换后不再接收响应消息）。
- `send_batch`/`send_encoded_batch` 在 TCP 上按 ≤1 MiB 线上字节分片顺序校验并刷新发送（避免对无界/超大迭代器一次性物化），每片均等待信用与写完成，返回前整批已全部发送；单条消息帧本身超过 1 MiB 时作为单帧例外独立成批；IPC 逐消息校验并受通道信用与有界队列约束，预编码帧同样受 `ipc.sample_payload_limit` 约束并映射本地 `ResourceExhausted`。

---

## 5. 编解码与消息模型

### 5.1 FhBin v2 默认实现

- `Doc<'_>`：`Decode<'de>` 的实现直接调用 `fh_data::decode(src)`，得到的文档视图在文本/二进制/键未发生转义时引用 `src`，零拷贝（PRD FR-05.3）。
- `DocBuf`：内部持有 `Bytes`（以及偏移/长度），`decode_owned(src: Bytes)` 通过所有权转移零拷贝构造；提供 `pub fn as_doc(&self) -> Doc<'_>`（借用 `self` 的缓冲解码）。**不实现 `Deref<Target = Doc<'_>>`**——Rust 的关联类型无法表达借用 `self` 生命周期的 `Doc<'_>`，实现它会需要自引用结构或 `unsafe`，与本项目 `#![forbid(unsafe_code)]` 冲突；显式 `as_doc()` 方法是无 `unsafe` 的唯一可行方案。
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

### 5.3 消息与状态帧大小上限（裁决开放问题 4）

- 框架级配置项 `max_message_size: usize`，默认 **64 MiB**；可配置范围为 `1..=(u32::MAX as usize)`（即 < 4 GiB，FhBin 单文档上限仍为 4 GiB）。
- 上限按流内帧类型分别定义，避免 `max_message_size` 与固定开销相加溢出 `u32`：
  - **MESSAGE 帧**：`len ≤ max_message_size`（`len` 为 `u32`，因此不会溢出）。
  - **STATUS 帧固定开销** = `code(4) + message_len(2) + message(≤512) + detail_len(4)` = **最多 522 字节**（不含 detail 内容）。
  - **STATUS 详情文档**：`detail_len ≤ max_status_detail_size`，默认 **64 KiB**，可配置上限 `u32::MAX - 522`；配置值在 `Client::new`/`Server::bind` 时校验，超界返回配置错误。STATUS 帧总长通过 `checked_add(522, detail_len)` 计算，若超过 `u32::MAX` 编码侧本地返回 `ResourceExhausted`；有效配置下最多 `u32::MAX` 字节，可被 `len: u32` 精确表达。
  - 不存在统一的 `max_frame_payload = max_message_size + 540` 计算式；接收侧校验规则为：`ty == MESSAGE` 时要求 `len ≤ max_message_size`，`ty == STATUS` 时要求 `len ≤ 522 + max_status_detail_size`（`checked_add` 计算），其余情况按第 6 章协议错误处理。
- 取值理由：流内帧长度字段为 `u32`；默认值约束了对端可触发的一次性内存峰值，并满足流式场景“大载荷拆成多条消息”的推荐用法。
- 发送方在编码完成后检查长度，超限本地立即返回 `ResourceExhausted`；接收方在读取流内帧头后立即检查 `len`，超限不分配缓冲、返回 `ResourceExhausted` 并以流重置错误码 `0x04` 关闭逻辑流。
- 两端的 `max_message_size` / `max_status_detail_size` 应配置一致；若发送方上限大于接收方上限，接收方按自身上限拒绝。

### 5.4 编解码扩展点（FR-06）

- 任意类型可通过实现 `Encode` / `Decode` / `DecodeOwned`（以及 `ServerMessage`）接入，运行时对载荷字节不做任何格式假设（帧层视载荷为不透明字节）。
- 默认 FhBin v2 类型（`Doc` 等）是“协议内约定”的消息类型；自定义编码器只作用于消息载荷，不影响流前导帧、STATUS 帧等框架帧的编码（框架帧始终是固定格式，见第 6 章）。
- `serde-adapter` 可选特性提供 `Serde<T>` 包装类型：`T: Serialize` → 经 serde 数据模型构建 `DocBuilder` 后按 FhBin 编码；`T: DeserializeOwned` ← 将 `Doc` 反序列化。转换逻辑纯 Rust，不改变帧格式。
- 该扩展点不构成元数据通道，运行时不对自定义编码器提供任何跨调用的上下文传递能力。

---

## 6. 线协议、多路复用与流帧格式

### 6.1 设计原则

本协议分为“传输绑定层”与“调用协议层”两部分。调用协议层（6.2.4、6.3–6.8）与传输无关，两种传输共享同一套 `PREAMBLE`/`MESSAGE`/`STATUS` 流内帧、状态码、取消错误码与截止时间语义：

```
TCP 绑定（6.2.1–6.2.3、6.9）：
TCP 字节流
  └─ 多路复用层：22 字节连接前导 + MuxFrame（帧定界、逻辑流控制、窗口流控、保活）
       └─ 逻辑流字节流：流内帧 StreamFrame（PREAMBLE / MESSAGE / STATUS）
            └─ 消息载荷：默认 FhBin v2 编码字节

iceoryx2 IPC 绑定（6.10）：
iceoryx2 服务/通道（逻辑按调用隔离、物理 slot 池复用）
  └─ 有界共享内存样本：IPC 调用信封（类型 + 流内帧：PREAMBLE / MESSAGE / STATUS）
       └─ 消息载荷：默认 FhBin v2 编码字节（接收侧零拷贝借用共享内存切片）
```

- **版本化**：TCP 连接建立时交换连接前导校验连接级协议版本；IPC 通过服务命名空间版本与调用信封版本校验；每条逻辑流的首个流内帧必须是 PREAMBLE，携带同一协议版本。未知版本返回 `Unimplemented` 并关闭流/连接/销毁通道，不做降级（BR-14）。
- **显式消息边界（裁决开放问题 2）**：采用“长度前缀流内帧 + 多路复用层每流窗口流控”，不实现消息级流控协议。理由：
  - TCP 不提供逻辑流级流控，多路复用层为每条逻辑流与整条连接各维护接收窗口（信用流控），窗口耗尽时发送方异步挂起，端到端背压满足 BR-03；
  - 消息边界由流内帧头的 4 字节长度表达，解析简单且可做上限校验；
  - 流式场景消息粒度与业务语义一致，不需额外的消息级信用帧；控制面仅保留连接级的 `WINDOW_UPDATE` 与流控制帧。
- **固定字段、无用户扩展空间**：所有帧结构固定，不存在可携带用户键值对的通用帧类型。
- **资源有界**：TCP 接收缓冲以声明窗口为上限，IPC 以每调用通道的有界样本队列为上限，任何帧/样本长度在分配前受检；解析状态机在非法输入下只能返回错误或关闭流/连接。

### 6.2 字节序、连接前导与多路复用帧

- 所有多字节整数为**小端序**（与 FhBin 一致；PRD 6.2 规定不支持大端目标，在 crate 根使用 `#[cfg(target_endian = "big")] compile_error!("fh_rpc only supports little-endian targets");` 使大端目标在编译期直接失败）。

#### 6.2.1 TCP 连接前导（Connection Preface）

> 本小节仅适用于 TCP 传输绑定；iceoryx2 IPC 绑定见 6.10。

TCP 连接建立后、发送任何多路复用帧之前，双方各发送一次 **22 字节**连接前导；客户端先发，服务端校验后回复：

| 偏移 | 大小 | 字段 | 说明 |
|---|---|---|---|
| 0 | 4 | `magic` | 固定字节 `b"FHRP"`（`0x46 0x48 0x52 0x50`） |
| 4 | 2 | `proto_version` | 当前 `2`（v2 引入能力位压缩协商；v1 对端收到版本 2 按 `version_unsupported` 显式拒绝） |
| 6 | 2 | `flags` | 位 `0x0001` = `REJECT`（仅服务端拒收时置位）；位 `0x0002` = gzip 能力、`0x0004` = zstd 能力（仅 v2，非 REJECT 帧可置位，见 6.11）；其余位必须为 0，REJECT 与能力位不得同时置位 |
| 8 | 2 | `reject_reason` | 仅 `REJECT` 时有效：`0x0000=None, 0x0001=version_unsupported, 0x0002=invalid_params, 0x0003=protocol_error` |
| 10 | 4 | `initial_stream_window` | 发送方声明的**单逻辑流接收窗口**字节数（对端据此初始化发送信用） |
| 14 | 4 | `initial_conn_window` | 发送方声明的**连接级接收窗口**字节数 |
| 18 | 4 | `max_incoming_streams` | 发送方允许对端同时打开的入站逻辑流上限 |

处理规则：

- 客户端校验服务端前导：`magic` 不匹配/长度不足/非法 flags → 关闭连接并返回 `Unavailable`；`flags & REJECT != 0` 时按 `reject_reason` 映射：`0x0001 → Unimplemented`（版本不支持）、`0x0002 → Internal`（参数/配置非法）、`0x0003 → Internal`（协议错误）、其他未知原因或 `None` → `Unavailable`。
- 服务端校验客户端前导：`magic` 不匹配、可解出但不支持的 `proto_version`、或窗口/流上限越界 → 回复 `flags = REJECT` 且 `reject_reason` 为对应原因值（版本不支持 `0x0001`、参数非法 `0x0002`、其他协议错误 `0x0003`）后关闭连接。版本不支持时服务端前导的 `proto_version` 填自己支持的版本。客户端前导不得携带 `REJECT` 标志（仅服务端拒收时使用），收到时按协议错误 `0x0003` 拒绝。
- 双方以对端前导声明的窗口/流上限初始化自己的发送侧信用与对端并发流限制；`initial_stream_window`/`initial_conn_window` 必须 > 0 且在配置上下界内（见 8.1），`max_incoming_streams` 必须 ≥ 1；违者按 `invalid_params` 拒绝。
- 连接前导读取受 `connect_timeout` / `accept_timeout` 约束，超时关闭连接；客户端映射为 `Unavailable`。
- 不支持的协议版本统一映射为 `Unimplemented`，与 PRD BR-14 一致。

#### 6.2.2 TCP 多路复用帧（MuxFrame）

> 本小节仅适用于 TCP 传输绑定。

连接前导之后，TCP 字节流由一系列 MuxFrame 组成，帧头固定 14 字节：

```
MuxFrame = MuxFrameHeader(14 bytes) + payload(payload_len bytes)

MuxFrameHeader:
  ty          : u8
  flags       : u8
  stream_id   : u64 LE   // 0 = 连接级控制帧；>0 = 逻辑流 ID
  payload_len : u32 LE
```

帧类型与精确载荷要求：

| `ty` | 名称 | `stream_id` | 合法 `flags` | `payload_len` | payload |
|---|---|---|---|---|---|
| `0x00` | `STREAM_OPEN` | 新流 ID | `0x00` | `1` | `kind: u8`（`0=Bidi, 1=Uni`；其他值 → 连接协议错误） |
| `0x01` | `STREAM_DATA` | 流 ID | `0x00` | `0..=min(发送分片上限, 接收硬上限 64 KiB)` | 逻辑流字节片段 |
| `0x02` | `STREAM_FIN` | 流 ID | `0x00` | `0` | 空 |
| `0x03` | `STREAM_RESET` | 流 ID | `0x00` | `4` | `error_code: u32 LE`（6.6） |
| `0x04` | `STOP_SENDING` | 流 ID | `0x00` | `4` | `error_code: u32 LE`（6.6） |
| `0x05` | `WINDOW_UPDATE` | `0`=连接级，>0=流级 | `0x00` | `4` | `increment: u32 LE` |
| `0x06` | `PING` | `0` | `0x00` | `0` | 空 |
| `0x07` | `PONG` | `0` | `0x00` | `0` | 空 |
| `0x08` | `GOAWAY` | `0` | `0x00` | `8` | `last_accepted_stream_id: u64 LE` |

- **flags**：当前协议版本所有帧类型均未定义任何标志位，`flags` 必须为 `0x00`；收到非零值 → 连接协议错误。
- **长度与分片**：`max_mux_frame_payload` 是**发送侧分片配置**（默认 16 KiB，可配范围 `1..=64 KiB`）；接收侧按**固定协议硬上限 `MAX_MUX_FRAME_PAYLOAD = 64 KiB`** 校验，不做双方协商（无需在连接前导声明）。`payload_len > 64 KiB` 或 `payload_len` 与上表精确值不符 → 不分配额外缓冲，关闭连接（`0x03`）。
- **`WINDOW_UPDATE` 校验**：`increment == 0` → 连接协议错误；接收方将 `increment` 与当前发送信用做 `checked_add`，若超过 `u32::MAX` → 饱和到 `u32::MAX`（记录 error 事件，不中断连接）。
- **`PING`/`PONG`**：`PING` 必须回复 `PONG`；单连接内未响应 `PING` 数量不超过 2（超过视为对端异常，关闭连接）。
- **`GOAWAY`**：发送方此后不得再打开 `stream_id > last_accepted_stream_id` 的新流；违反 → 连接协议错误。已打开流继续完成。

校验与连接级错误处理（违反以下规则视为连接协议错误，以错误码 `0x03` 关闭连接并唤醒所有在途流为 `Unavailable`）：

- 未知 `ty`、非零 `flags`、控制帧 `stream_id`/`payload_len` 不合法（如 `WINDOW_UPDATE` 流级指向未打开流、连接级控制帧使用非零 `stream_id`）→ 关闭连接；
- `STREAM_OPEN` 使用已存在或已关闭过的 `stream_id`、或 `stream_id` 非严格递增（同一发起方新流 ID 必须严格递增）、`kind` 非 `0/1` → 关闭连接；
- 对未打开流的 `STREAM_DATA` / `STREAM_FIN` → 关闭连接；对已重置流的迟到 `STREAM_DATA` 可安全忽略，但**必须将其字节数立即通过 `WINDOW_UPDATE(0)` 归还连接级信用**（见 6.9.2）；
- 在单向流上由非发起方发送 `STREAM_DATA` / `STREAM_FIN` → 关闭连接；
- 对已 `STREAM_FIN` 的流继续发送 `STREAM_DATA` 或再次 `STREAM_FIN` → 流协议错误（对该流发送 `STREAM_RESET(0x03)`）。

#### 6.2.3 TCP 逻辑流 ID

> 本小节仅适用于 TCP 传输绑定。

- `stream_id = 0` 保留给连接级控制帧。
- 偶数 ID（`2, 4, 6, ...`）由客户端发起；奇数 ID（`3, 5, 7, ...`）由服务端发起。发起方各自维护递增计数器（步长 2），回绕时跳过已用与 0。
- 流内 PREAMBLE 的 `call_id` 用于将响应单向流与请求调用关联（见 6.7）；逻辑流 ID 仅用于多路复用层的帧路由。
- 回包逻辑流由服务端发起（奇数），因此客户端流式调用挂起表按 `call_id` 匹配响应流的逻辑流 ID。

#### 6.2.4 流内帧（StreamFrame，调用协议公共层）

逻辑流内部的字节流由流内帧组成（可能被拆分为多个 `STREAM_DATA` 片段传输，接收方按流内帧的 `len` 重组）：

```
StreamFrame = StreamFrameHeader(6 bytes) + payload(len bytes)

StreamFrameHeader:
  ty      : u8     // 0x00=PREAMBLE, 0x01=MESSAGE, 0x02=STATUS
  flags   : u8     // 帧类型相关标志位；未知位视为协议错误
  len     : u32 LE // payload 字节数
```

- 校验规则（按帧类型分别限制，见 5.3）：
  - `ty == 0x01`（MESSAGE）：`len > max_message_size` → 校验失败，返回 `ResourceExhausted` 并以 `0x04` 重置该逻辑流；
  - `ty == 0x02`（STATUS）：`len > 522 + max_status_detail_size`（`checked_add`）→ 校验失败，返回 `ResourceExhausted` 并以 `0x04` 重置该逻辑流；
  - 读取时使用受检切片，不会越界 panic；
  - `ty` 未知 → 协议错误（重置流，错误码 `0x03`）；
  - `flags` 合法值见 6.3/6.4/6.5；未知位 → 协议错误（重置流，错误码 `0x03`）；
  - 流内帧与 `STREAM_DATA` 片段之间没有对齐要求。

### 6.3 PREAMBLE 帧（流前导）

每条逻辑流（请求方向与响应方向各一条）的首个流内帧必须是 PREAMBLE，且只能出现一次。PREAMBLE 流内帧头（6 字节）的 `flags` 保留且必须为 `0`；`HAS_METHOD`/`TRACE_CONTEXT` 位于下方载荷偏移 3 的 `flags` 字节，不得写入流内帧头。载荷布局：

| 偏移 | 大小 | 字段 | 说明 |
|---|---|---|---|
| 0 | 2 | `proto_version` | 当前 `2` |
| 2 | 1 | `mode` | `0=Unary, 1=ServerStream, 2=ClientStream, 3=Bidi` |
| 3 | 1 | `flags` | 见下表；未定义位必须为 0 |
| 4 | 8 | `call_id` | 客户端生成的连接内唯一 u64（从 1 递增）；响应流回填同一值 |
| 12 | 8 | `deadline_remaining_ms` | 剩余毫秒；`u64::MAX` 表示无截止时间；发送时按当前剩余时间计算 |
| 20 | `2 + method_len`（仅 `HAS_METHOD`） | `method_name` | `u16 method_len` + UTF-8 字节（`method_len ≤ 256`；长度前缀不计入 `method_len`；响应流不含此字段） |
| 20（无 method 时）或 `20 + 2 + method_len` | 25（仅 `TRACE_CONTEXT`） | `trace_context` | `trace_id: u128`（16）+ `span_id: u64`（8）+ `trace_flags: u8`（1）= **25 字节**，按此固定顺序紧排 |

长度推导与上限：

- 固定部分 20 字节；
- `method_name` 可选部分 = `2 + method_len ≤ 258` 字节；
- `trace_context` 可选部分固定 25 字节；
- **PREAMBLE 载荷总长上限 = 20 + 258 + 25 = 303 字节**（不含流内帧头 6 字节），解析时按 `flags` 组合计算实际长度并校验 `len` 与字段边界，`method_len > 256` 或字节不足 → 流协议错误（`0x03`）。

`flags` 位定义：

| 位 | 名称 | 含义 |
|---|---|---|
| 0x01 | `HAS_METHOD` | 请求方向流携带方法名 |
| 0x02 | `TRACE_CONTEXT` | 携带框架私有链路上下文字段 |
| 其余位 | — | 保留，必须为 0；置位 → 流协议错误（`0x03`） |

`trace_flags` 语义：位 `0x01` = `SAMPLED`（调用方采样标志，由客户端 Span 的采样状态传入，无采样器时默认置位）；其余位保留为 0。服务端创建 Span 时可将其写入 Span 字段/决定是否记录详细事件，但不影响协议处理。

说明：

- `trace_context` 字段是**框架私有、业务不可写**的协议字段，用于客户端/服务端 Span 关联（裁决开放问题 1，见第 11 章与第 15 章）；它不暴露为任何用户 API，也不构成 PRD 禁止的元数据接口（BR-12）。
- 响应方向流仅在收到请求 PREAMBLE 并解析成功后由服务端打开（一元调用除外，其响应走同一双向逻辑流的反向）；响应 PREAMBLE 使用相同 `mode` 与 `call_id`，不携带 `method_name`，`deadline_remaining_ms` 填当前剩余或 `u64::MAX`。
- 版本/模式校验：服务端/客户端读取 PREAMBLE 后首先检查 `proto_version` 与 `mode`。不支持时统一映射为 `Unimplemented`（PRD BR-14）：
  - 若为双向逻辑流（Unary）：在同流反向写 STATUS(`Unimplemented`) 并发送 `STREAM_FIN` 结束响应方向；不发送 `STREAM_RESET`。
  - 若为单向逻辑流（流式）：服务端尽力打开响应逻辑流写入响应 PREAMBLE + STATUS(`Unimplemented`) + `STREAM_FIN`；若无法打开响应流（如超过流上限），对该请求流发送 `STREAM_RESET(0x07 UNIMPLEMENTED)`。
  - 未知 `mode` 同样按 `Unimplemented` 处理。
- **STATUS 与 RESET 优先级**：框架对同一流上的同一次调用只使用一种终态信号——正常/业务错误走「STATUS + `STREAM_FIN`」，异常中止走 `STREAM_RESET`。接收方遇到两者并存（如恶意对端）时按到达顺序裁决：**已完整解析 STATUS 后到达的 `STREAM_RESET`/迟到数据一律忽略**；先收到 `STREAM_RESET` 则流立即终止，后续数据丢弃，最终状态以该 RESET 的错误码映射（6.6）为准。

### 6.4 MESSAGE 帧

```
StreamFrameHeader { ty: 0x01, flags: 0x00 | 0x01(COMPRESSED), len }
payload = 一条完整的编码消息字节序列（默认 FhBin v2 文档；未压缩或按 6.11 压缩后的载荷）
```

- 一条消息严格对应一个 MESSAGE 流内帧；流式调用中多条消息对应多个连续 MESSAGE 帧。`flags` 合法值为 `0x00` 或 `0x01`（`FRAME_FLAG_COMPRESSED`，仅在 TCP 连接按 6.11 协商成功时合法）；其他位/未协商时置位 → 流协议错误；IPC 不支持压缩，任何非零 flags 均拒绝。
- 空消息（如 `()`）规范编码为 11 字节 FhBin v2 空对象；为兼容协议版本 1 的旧实现，解码 `()` 时同时接受 `len = 0` 空载荷；其他类型的空载荷仍交给其 `Decode` 判定（`Doc` 空载荷返回解码错误）。
- 发送方向每个逻辑流写完后发送 `STREAM_FIN`（半关闭发送方向），表示该方向不再有新 MESSAGE 帧。

### 6.5 STATUS 帧（状态消息）

每条响应方向逻辑流的**最后一个流内帧**必须是 STATUS（前置可选的 MESSAGE 帧），之后发送 `STREAM_FIN`。载荷布局：

| 偏移 | 大小 | 字段 | 说明 |
|---|---|---|---|
| 0 | 4 | `code` | `StatusCode` 数值（u32 LE） |
| 4 | 2 | `message_len` | UTF-8 原因长度，上限 512 字节 |
| 6 | 变长 | `message` | UTF-8 原因文本（可为空） |
| 变长 | 4 | `detail_len` | 应用详情文档字节数（0 表示无详情） |
| 变长 | `detail_len` | `detail` | FhBin v2 编码的 fh_data 文档 |

约束：

- `flags` 合法值为 `0x00` 或 `0x01`（`FRAME_FLAG_COMPRESSED`，仅 TCP 按 6.11 协商成功时合法；IPC 任何非零 flags 均拒绝）；其他位 → 流协议错误；
- `detail_len` 上限为 `max_status_detail_size`（默认 64 KiB，见 5.3），`522 + detail_len` 不得溢出 `u32`；
- `code != Ok` 时，`message` 为面向人类的原因文本，`detail` 可选；
- `code == Ok` 时 `detail_len` 必须为 0；
- 同一响应流上 STATUS 帧不得出现多次（解析到 STATUS 后若还有数据则视为协议错误）；
- 响应流若在 STATUS 之前被 `STREAM_FIN` 关闭（无状态直接结束），接收方映射为 `Cancelled`（流提前关闭，PRD FR-07：`Cancelled = 调用被任一方取消，或流提前关闭`）。

**无状态帧时的错误归类**：对端对调用所关联流发送 `STREAM_RESET(code)`，或以 `STOP_SENDING(code)` 取消发送方向并触发调用取消时，按 6.6 错误码映射为对应 `RpcError`；`STOP_SENDING` 仅停止本端发送方向、不丢弃接收方向（响应流仍可读至 STATUS）；正常 `STREAM_FIN` 但缺 STATUS → `Cancelled`；连接关闭/重置导致读中断 → `Unavailable`。

### 6.6 流重置与取消错误码

多路复用层 `STREAM_RESET` / `STOP_SENDING` 控制帧携带的 `error_code`（u32 LE）：

| 错误码 | 名称 | 语义 | 客户端映射 |
|---|---|---|---|
| `0x00` | `NORMAL` | 正常关闭/正常完成 | 未完成流 → `Cancelled` |
| `0x01` | `CANCELLED` | 调用被取消 | `Cancelled` |
| `0x02` | `DEADLINE_EXCEEDED` | 截止时间到期 | `DeadlineExceeded` |
| `0x03` | `PROTOCOL_ERROR` | 帧格式/状态机/协议违规（非未知版本/模式） | `Internal` |
| `0x04` | `MESSAGE_TOO_LARGE` | 超过 `max_message_size` | `ResourceExhausted` |
| `0x05` | `INTERNAL` | 服务端内部错误（包含 panic） | `Internal` |
| `0x06` | `REFUSED` | 并发流数/速率超限拒绝（配合 STATUS `ResourceExhausted`） | `ResourceExhausted` |
| `0x07` | `UNIMPLEMENTED` | 未知版本/模式（流级拒绝） | `Unimplemented` |

取消传播规则：

- 客户端取消某次调用时：对其请求方向发送 `STREAM_RESET(0x01 或 0x02)`，对响应方向逻辑流发送 `STOP_SENDING(同码)`（若是 Unary 双向逻辑流则对同一流发送 `STREAM_RESET` 与 `STOP_SENDING`）。`STOP_SENDING` 表示“停止向本端发送”，接收方向仍可读取（Unary 响应流上的排队 STATUS 不得因早到 STOP_SENDING 被丢弃）。
- 服务端检测到请求方向的 `STREAM_RESET(code)` 或响应方向的 `STOP_SENDING(code)` 时取消共享调用句柄并立即 drop 处理 future，记录 Span 结束事件，状态记为 `Cancelled`/`DeadlineExceeded`；服务端早退时对请求方向发送的 `STOP_SENDING` 仅停止客户端继续发送请求，不中断响应读取。
- 服务端提前结束（返回 Err）时：若响应流仍可写，先写 STATUS 再发送 `STREAM_FIN`；若响应流已被客户端停止发送，直接结束。
- TCP 下流的重置是连接内控制帧的可靠有序送达通知（除非连接本身已断），属于“尽力通知”语义。
- IPC 下取消通过控制消息（`CANCEL`/`STOP_SENDING` 携带对应错误码）传递，客户端同时关闭本端通道并释放样本；服务端处理任务被 drop；对端进程退出/通道断开按 `Unavailable` 结束（若已收到 STATUS 则按 STATUS 结束）。语义同样为尽力通知。
- 流 open 提交前（`open_sent=false`）取消时仅清理本地流状态，不向对端发送未打开流的 `STREAM_RESET`；服务端 GOAWAY 后客户端已发出的新 `STREAM_OPEN` 仅以 `STREAM_RESET(REFUSED)` 拒绝该流而不关闭连接；请求单向流被 reset/REFUSED 时客户端通过 `wait_reset` 唤醒响应流等待者并映射重置码（如 `REFUSED` → `ResourceExhausted`）。
- 错误码 `0x07 UNIMPLEMENTED` 专用于未知版本/模式/保留方法等“对端不支持”场景；`0x03 PROTOCOL_ERROR` 仅用于帧格式/状态机违规，客户端映射为 `Internal`。两者不得混用。
- 表外未知重置错误码映射为 `StatusCode::Unknown`，并在 `RpcError::raw_code()` 保留原始数值（不得按 gRPC 状态码值误映射）。

### 6.7 四种模式的流布局与消息时序

流布局（严格遵循 PRD FR-04 与 BR-02）：

| 模式 | 请求方向 | 响应方向 |
|---|---|---|
| Unary | 双向逻辑流（客户端→服务端） | 同一双向逻辑流（服务端→客户端） |
| ServerStream | 客户端打开的**单向逻辑流** | 服务端打开的**单向逻辑流**（以 `call_id` 关联） |
| ClientStream | 客户端打开的**单向逻辑流** | 服务端打开的**单向逻辑流**（以 `call_id` 关联） |
| Bidi | 客户端打开的**单向逻辑流** | 服务端打开的**单向逻辑流**（以 `call_id` 关联） |

```mermaid
sequenceDiagram
    participant C as 客户端
    participant S as 服务端
    Note over C,S: 一元调用（双向逻辑流 #2）
    C->>S: STREAM_OPEN(bi) + PREAMBLE(mode=Unary, call_id=K, method)
    C->>S: MESSAGE(req) + STREAM_FIN
    S->>C: MESSAGE(resp)
    S->>C: STATUS(Ok) + STREAM_FIN
```

```mermaid
sequenceDiagram
    participant C as 客户端
    participant S as 服务端
    Note over C,S: 双向流调用
    C->>S: STREAM_OPEN(uni) A: PREAMBLE(mode=Bidi, call_id=K, method)
    C->>S: A: MESSAGE(req)* (写端按需 STREAM_FIN)
    S->>C: STREAM_OPEN(uni) B: PREAMBLE(mode=Bidi, call_id=K)
    par 独立方向
        C->>S: A: MESSAGE(req)...
    and
        S->>C: B: MESSAGE(resp)...
    end
    C->>S: A: STREAM_FIN
    S->>C: B: STATUS(Ok) + STREAM_FIN
```

关于 `call_id` 与响应流关联：

- 客户端为每个连接维护递增计数器生成 `call_id`（`AtomicU64`，从 1 开始，回绕时跳过 0）。
- 客户端在打开请求流之前，将流式调用的 `call_id` 登记到连接级挂起表 `HashMap<u64, oneshot::Sender<StreamHandle>>`；多路复用连接的帧分发逻辑收到服务端发起的新单向逻辑流并解析其 PREAMBLE 后，按 `call_id` 取出等待者并移交该响应流句柄。若无匹配项（调用已取消）则以错误码 `0x01` 对该响应流发送 `STREAM_RESET`。
- 服务端在读取请求 PREAMBLE 后，为该 `call_id` 建立调用上下文，并在处理器开始前打开响应单向逻辑流（`STREAM_OPEN(uni)`）写入响应 PREAMBLE（即使随后处理器立即返回错误，也能通过响应流发送失败状态帧）。
- 一元调用使用双向逻辑流，响应天然在同一流上，无需 `call_id` 路由（`call_id` 仍写入用于日志与追踪）。

### 6.8 帧解析状态机

每个方向的接收端维护统一状态机（`StreamReader`）：

```
初始 --解析 PREAMBLE 成功--> ExpectMessage
ExpectMessage --MESSAGE--> ExpectMessage
ExpectMessage --STATUS--> 终止（不得再有数据）
ExpectMessage --STREAM_FIN--> 结束（缺少 STATUS → Cancelled）
任意 --STREAM_RESET 或长度超限/格式错误--> 终止并返回对应错误
（STOP_SENDING 仅停止本端发送方向，不终止接收解析）
```

- Unary 请求方向：`ExpectMessage` 后收到 `STREAM_FIN`；解析到 **恰好一条** MESSAGE 为合法，0 条或多条 → `InvalidArgument` / 协议错误（`0x03`）。
- ClientStream / Bidi 请求方向：MESSAGE 帧 0..N 条，`STREAM_FIN` 结束。
- 响应方向（全部模式）：可选 MESSAGE 帧 + 必选 STATUS，顺序由模式决定：
  - Unary / ClientStream：至多 1 条 MESSAGE，然后 STATUS；
  - ServerStream / Bidi：0..N 条 MESSAGE，然后 STATUS。

### 6.9 TCP 逻辑流生命周期与窗口流控

> 本小节仅适用于 TCP 传输绑定；iceoryx2 IPC 的通道生命周期与队列背压见 6.10。

#### 6.9.1 逻辑流状态

```
打开(Open) ──(本端 STREAM_FIN)──▶ HalfClosedLocal
           ──(对端 STREAM_FIN)──▶ HalfClosedRemote
           ──(任一端 STREAM_RESET)──▶ Reset(终态，回收缓冲)
           ──(本端收到 STOP_SENDING)──▶ 仅停止发送方向（接收方向继续可读）
双向流两侧独立半关闭；两个方向均关闭后进入 Closed 并回收流状态。
```

- `STREAM_OPEN` 首帧必须为合法的 `STREAM_OPEN`；未打开即收到数据/控制操作按 6.2.2 处理。
- 流状态回收由 RAII 守卫触发；重置流时丢弃该流所有未消费缓冲并向等待中的读写方广播错误。服务端 `release` 对入站单向请求流与未完成的一元双向请求流（`StreamKind::Uni | StreamKind::Bidi`）且对端尚未 FIN 时发送 `STOP_SENDING`（不发送 RESET、不中断接收）；客户端流式 `finish` 与响应前导等待容忍该 `STOP_SENDING` 并继续读取响应流 STATUS；`MuxStream::finish` 在收到 `STOP_SENDING` 后返回对应重置码错误；`wait_reset` 在收到 `STREAM_RESET`、`STOP_SENDING` 或本地协议 reset 时以首个错误码完成；重复 `STREAM_RESET` 保留首个错误码。

#### 6.9.2 窗口信用流控

- 两级窗口：**每逻辑流每方向接收窗口**（默认 `stream_recv_window = 256 KiB`）与**连接级接收窗口**（默认 `conn_recv_window = 4 MiB`），通过连接前导声明初始值。
- 发送侧维护每条流与连接的两个发送信用余额（初始取自对端前导声明）：发送 n 字节 `STREAM_DATA` 必须同时具备两侧 ≥ n 的信用，随后同时扣减；任一不足时发送 future 异步挂起，等待 `WINDOW_UPDATE` 唤醒。
- 接收侧在应用层真正消费（读出）流数据时才释放额度，并在累计消费达到窗口一半（阈值）时发送 `WINDOW_UPDATE`（分别针对流与连接，`stream_id=0` 表示连接级），增量为自上次更新以来消费的字节数。
- 接收缓冲（包括流重组器与尚未解析完成的流内帧字节）计入该流与连接的窗口硬上限；流内帧总长（6 字节帧头 + 载荷）不得大于当前流/连接接收窗口，超限时接收侧返回 `ResourceExhausted` 并关闭流。小 `STREAM_DATA`（≤1 KiB）复制到连接内紧凑 slab（512 B 分块）后再入流队列，避免保留 64 KiB socket 读缓冲的共享切片放大。需要发送大于默认窗口的单条消息时应增大 `stream_recv_window`/`conn_recv_window`，或拆分为流式多条消息。当重组器需要等待下一 `STREAM_DATA` 时，接收侧先强制刷出所有低于半窗口阈值的已消费流/连接信用（`WINDOW_UPDATE`），避免发送方因剩余信用不足以补完合法大帧而永久阻塞；小 chunk 合并入 16 KiB 尾部缓冲以限制队列元数据放大。
- **重置/丢弃时的信用回收**：当逻辑流被重置（本端发送或收到 `STREAM_RESET`）、因错误拒绝而关闭，或调用完成/取消导致接收缓冲中仍有未消费字节被丢弃时（`STOP_SENDING` 仅停止本端发送方向，不丢弃接收缓冲、不归还接收信用）：对每条被丢弃字节数 `D`，本端**立即**发送 `WINDOW_UPDATE(0)`（连接级）归还 `D`；该流已终止，不再发送流级 `WINDOW_UPDATE`。对已重置流的迟到 `STREAM_DATA` 同样按到达字节数 `D` 立即归还连接级信用（`checked_add`，饱和于 `u32::MAX`）。发送侧在流重置/错误终止时同步清空该流发送信用记录，不再占用连接级信用计数。此规则保证连接级接收窗口不会因取消/重置/丢弃而永久泄漏（对应测试见 14.2）。
- 协议违规：对端发送超过接收窗口的数据 → 连接协议错误，关闭连接（错误码 `0x03`）；缓冲区分配以窗口为硬上限，绝不因对端声明而无限增长。
- 并发流上限：`STREAM_OPEN` 超过本端前导声明的 `max_incoming_streams` 时，回复 `STREAM_RESET(0x06 REFUSED)` 并回收该流状态；发送端将其映射为 `ResourceExhausted`。
- 与 TCP 的关系及公平性边界：多路复用层信用流控保证逻辑流之间缓冲隔离；TCP 自身连接级接收窗口与发送缓冲由 `TcpConfig` 配置，作为底层兜底背压。单个逻辑流未被消费会先耗尽该流窗口，随后逐步消耗连接级窗口；当连接级窗口耗尽时同连接所有逻辑流的发送都会暂停（连接级背压）。因此 PRD FR-04.3/BR-09/AC-06 的“互不阻塞”承诺以**连接窗口未耗尽**为前提；调用方可通过增大 `conn_recv_window`（默认 4 MiB，可容纳约 16 条满窗口流）或使用多连接降低该影响。TCP 网络层丢包导致的队头阻塞是 TCP 固有限制，见第 15 章。

### 6.10 iceoryx2 IPC 传输绑定

> 本小节定义同主机 iceoryx2 传输绑定；调用协议帧（PREAMBLE/MESSAGE/STATUS）、状态码、取消错误码与四种模式的消息时序（6.3–6.8）保持完全一致。

#### 6.10.1 服务命名与通道模型

- 每个 fh_rpc 服务端实例（以 TCP 监听实际地址与端口及配置的 `ipc.namespace` 标识）对应一个 IPC 实例命名空间：`fh_rpc/<namespace>/<ip-token>/<port>`；`<ip-token>` 为规范化绑定 IP 的合法字符形式（IPv4 点号等替换为 `_`），通配绑定（`0.0.0.0`/`[::]`）使用 `any`，客户端优先探测目标地址 token 再回落 `any`；客户端 slot 池与 inbox publisher 缓存以 `(endpoint_ip, port)` 为键，避免同端口不同本地地址串扰。命名空间在服务端 `bind` 成功后确定（端口 0 时取实际绑定端口），客户端通过解析后的端点地址 `ip:port` 得到同一命名空间。
- 每次调用使用一对**调用逻辑通道**（请求方向、响应方向），通道承载流内帧；调用逻辑通道由客户端生成全局唯一标识 `channel_id = (client_instance_id: u64, call_id: u64)`（`client_instance_id` 来自 `getrandom`，避免同主机多客户端冲突）：
  - 请求方向（client→server）：客户端在物理 slot 的 `req` 端点发布该调用样本，服务端按 PREAMBLE 接入；
  - 响应方向（server→client）：服务端在物理 slot 的 `resp` 端点发布响应样本，客户端按 `channel_id` 匹配当前调用；
  - 逻辑通道与物理 slot 分离：物理 slot 维护四个 iceoryx2 发布-订阅服务，调用结束后 slot 回到有界池复用于后续调用；每次调用的流控信用、控制状态与信封 `channel_id` 独立初始化，保证调用语义隔离。
- 通道容量协商：目录服务创建方声明的 `subscriber_max_buffer_size` 作为上限，对端创建订阅者时按 `min(请求值, 服务上限)` clamp；两端据对向服务静态配置协商有效队列容量 `min(local, peer)` 并用于信用限流与半窗口阈值，允许服务端与客户端配置不同 `ipc.channel_queue_capacity`。控制消息发送使用有界（256）FIFO 队列与单一冲刷任务保序并在 slot 关闭后快速退出（重试上限 500 ms）。
- 通道复用：实现维护一个有界通道 slot 池（`ipc.max_concurrent_channels`，默认 256），对已结束调用及时回收/复用 slot 资源；超过上限时拒绝新调用并返回 `ResourceExhausted`（与 TCP 并发流上限语义一致）。客户端与服务端均按 slot 持久化端口与订阅者，slot 空闲超过 `ipc.channel_idle_timeout`（默认 30s）或对端发布者消失时回收；客户端在等待响应期间持有共享内存样本（`DocBuf`）时通过借用计数阻止该 slot 被复用，并在检出时校验发布者存活。
- 数据面与控制面分离：数据面为共享内存样本（`PREAMBLE`/`MESSAGE`/`STATUS` 流内帧）；控制面为小型固定结构控制消息（调用打开/取消/停止发送/通道关闭），使用同一 slot 的独立控制端点样本，保证取消可及时送达。
- 实现说明（v1.8）：每个物理 slot 建立四个 iceoryx2 发布-订阅服务：`.../req`（客户端→服务端数据）、`.../resp`（服务端→客户端数据）、`.../c2s`（客户端→服务端控制：响应信用 `CREDIT`、请求 `FIN`、`CANCEL`/`STOP_SENDING`）与 `.../s2c`（服务端→客户端控制：请求信用 `CREDIT`、响应 `FIN`、取消）；slot 服务名为 `fh_rpc/<namespace>/<port>/c/<client_instance_id>/s<slot_id>/{req|resp|c2s|s2c}`。客户端在 `fh_rpc/<namespace>/<port>/inbox` 发送 28 字节发现消息 `Discovery { magic, client_instance_id: u64, call_id: u64, slot_id: u64 }`，服务端按 `(client_instance_id, slot_id)` 去重接入并创建/打开 slot；达到 `max_concurrent_channels` 时以 `ResourceExhausted` 状态拒绝（不建立持久 slot）。数据面与控制面通过每调用原子 `CreditLimiter` 实现异步等待背压（初始令牌数 = `channel_queue_capacity`，接收端按半窗口批量归还 `CREDIT`（队列容量为 1/2 时逐样本归还），发送端在无可用 token 时异步挂起）；跨控制/数据通道的 `FIN` 与数据样本采用到达竞态重查，服务端对 slot 切换窗口内提前到达的控制消息做有界暂存并在下一调用匹配后应用，避免丢失 `FIN`/`CREDIT`；控制任务持续排空控制通道，不因调用间切换而积压。IPC 流内帧（含 PREAMBLE/STATUS）在未达到服务有效 `subscriber_max_borrowed_samples`（取自实际打开服务静态配置）时保持共享内存样本零拷贝视图；达到借用上限时自适应复制为自有 Bytes 并立即释放样本，保证持有 DocBuf/Message 的流式接收可持续；信封与流内帧头直接写入 loaned 样本，避免中间缓冲复制。iceoryx2 节点配置 `subscriber_expired_connection_buffer=4`，inbox 服务 `subscriber_max_borrowed_samples=4` 且 `max_publishers = ipc.max_inbox_publishers`（默认 32），数据服务（`req`/`resp`）借用样本上限绑定 `ipc.max_borrowed_samples`（默认 16，1..=4096；控制服务 `c2s`/`s2c` 固定 4），使空闲 IPC 服务端框架+iceoryx2 元数据堆占用约 162.3 KB、含客户端约 171.6 KB（< 200 KB 阶段目标且 < 256 KB 预算），活跃 slot（客户端+服务端）约 4.150 MB（紧贴 4 MiB 门禁，偏差见基准报告）。每调用 `ServerCallControl` 的 `Arc` 在无其他引用时回收到 slot 池复用；取消/超时/丢弃的调用标记 slot 不可复用，避免旧服务端管线与新调用跨调用前言竞态。控制发送端与接收端均使用原子信用限流器（`CreditLimiter`，无竞争零分配）与全局控制通知（无每调用 `Notify` 分配）；服务端取消经 `IpcControlState` 状态传播（不再为 IPC 每调用分配 `CancelToken`），关闭时通过通道控制表向在途调用置 `CANCELLED`。控制/接受循环采用短活跃轮询窗口（1 ms 内 `yield_now`）后指数退避空闲睡眠（控制循环上限 256 ms、槽位接受循环上限 128 ms），在保持连续调用低延迟的同时将空闲 CPU 降至 ~0.00%–0.66%（阶段 C 复测 0.00%）；客户端 slot 池在检出时惰性移除关闭/超时/发布者失效 slot（仅对候选空闲 slot 做发布者存活检查），池满时再清理过期项，避免每次归还全表扫描带来的并发开销。

#### 6.10.2 调用信封（IPC Envelope）

每个 iceoryx2 样本携带一个受检的调用信封，载荷即一个流内帧（或控制消息）：

```
IpcEnvelope = EnvelopeHeader(fixed) + stream_frame_bytes

EnvelopeHeader:
  magic         : u16  = 0x4652 ("FR")
  envelope_ver  : u8   = 1
  frame_kind    : u8   // 0x01=STREAM_FRAME, 0x02=CONTROL
  channel_id    : u64 LE
  payload_len   : u32 LE

STREAM_FRAME 载荷：一个完整的 StreamFrame（PREAMBLE/MESSAGE/STATUS，见 6.2.4）；IPC 下按帧一消息发送，MESSAGE 一帧一样本
CONTROL 载荷：控制消息 { kind: u8 (OPEN/ACCEPT/CANCEL/STOP_SENDING/FIN/CLOSE), error_code: u32 LE, reserved: u32 }
  内部实现额外使用 kind = 0x06 (CREDIT)，reserved 携带信用令牌数量（实现细节，见 6.10.1 实现说明）。
```

- 每个样本的 `payload_len` 与 iceoryx2 样本实际长度必须一致且不超过对应 `max_message_size` / `max_status_detail_size` 限制，否则丢弃该样本并记录协议错误（不 panic）；样本超限在发送侧本地返回 `ResourceExhausted`。实现将 `ipc.sample_payload_limit` 作为单个流内帧载荷（不含 16 字节信封头与 6 字节流内帧头）的上限校验。
- IPC 下不使用 `STREAM_DATA`/`STREAM_FIN` 等多路复用帧：逻辑流由调用通道边界天然隔离，每个样本对应一个流内帧或控制消息；四种调用模式仍使用相同的 PREAMBLE/MESSAGE/STATUS 顺序与 `call_id` 字段。
- 版本校验：`envelope_ver != 1` 或 `PREAMBLE` 内 `proto_version` 不支持 → 按 `Unimplemented` 返回错误并关闭/销毁通道，不做降级；服务端在首个请求样本检测到未知信封版本时向该 `channel_id` 返回 `Unimplemented` STATUS + `FIN` 并保留 publisher 宽限期后关闭该通道；控制通道未知版本同样映射 `Unimplemented` 并终止调用。`ipc.sample_payload_limit` 配置下限为 522 字节（至少容纳最大 PREAMBLE 与 STATUS 固定开销）；STATUS 载荷超出样本上限时保留状态码/文本并剥离详情，避免客户端丢弃状态后挂起。
- 信封 `channel_id` 始终为逻辑调用标识（`channel_id_for(client_instance_id, call_id)`），与物理 `slot_id` 无关；同一 slot 上的不同调用通过 `channel_id` 区分，旧调用残留样本/控制消息因通道 ID 不匹配被安全丢弃。`Discovery` 不计入调用信封，固定 28 字节：`magic: 4`（`FHDS`）、`client_instance_id: u64 LE`、`call_id: u64 LE`、`slot_id: u64 LE`。

#### 6.10.3 零拷贝与数据路径

- **接收零拷贝**：客户端/服务端从 iceoryx2 收到共享内存样本后，直接以样本的 `&[u8]` 切片（`frame_bytes` 部分）作为 `Decode<'de>` 的输入进行 FhBin 解码；`Doc<'a>` 直接借用共享内存中的文本/二进制/对象键，无需网络层拷贝。样本生命周期由 `Doc`/调用状态持有，直到解码与业务访问结束后释放。
- **发送路径**：`Encode` 结果写入 iceoryx2 loaned 共享内存样本（`loan` → 写入信封与流内帧 → `publish/send`）；内容只需在生产者处写入一次，消费者直接读取同一共享内存。若自定义 `Encode` 仅能写入 `Vec<u8>`，允许一次拷贝回退，不改变契约。
- **背压**：每个 slot 的请求/响应方向配置有界队列（`ipc.channel_queue_capacity`，默认 64 个样本；受 `max_message_size` 与 iceoryx2 样本配置共同约束；subscriber 缓冲与 publisher 可借样本数匹配），发送前等待本调用信用 token 且要求样本实际投递（零接收者/满队列时重试，不静默丢弃）。发送方在通道无可投递空间/无可借样本时异步等待（**不丢弃最旧样本**；通过控制端点信用令牌等待），等待期间响应截止时间与取消信号；达到截止时间返回 `DeadlineExceeded`。并发调用占用不同 slot（或同 slot 串行轮换），慢调用背压只占用其 slot，不影响其他 slot 上的调用。
- **取消**：通过控制消息 `CANCEL`/`STOP_SENDING(error_code)` 通知对端，对端处理任务 drop 并释放调用与共享内存样本；客户端丢弃调用 future 时发送取消控制消息并结束本端调用状态；响应 PREAMBLE 解码/校验等本地协议错误在结束调用前向服务端发送 `CANCEL`；被拒绝通道的客户端控制发送按最佳努力处理，尽力通知语义与 TCP 一致（见 9.2）。
- **对端退出与清理**：iceoryx2 服务连接状态变化/发布者消失时，进行中的调用以 `Unavailable` 结束（或若已收到 STATUS 则按 STATUS 结束），并回收调用与样本资源；客户端检出 slot 时校验发布者存活，失败则新建 slot；服务端定期/事件驱动清理空闲 slot（`ipc.channel_idle_timeout`，默认 30s），防止崩溃客户端遗留资源。

#### 6.10.4 IPC 与 TCP 调用语义对照

| 语义 | TCP 绑定 | iceoryx2 IPC 绑定 |
|---|---|---|
| 一元调用 | 双向逻辑流（逻辑流 ID + PREAMBLE） | 单对请求/响应通道，请求/响应信封 |
| 服务端流/客户端流/双向流 | 一对单向逻辑流（`call_id` 关联） | 一对请求/响应方向（slot 复用但 `channel_id` 按调用隔离） |
| 消息边界 | 流内帧长度前缀（跨 MuxFrame 重组） | 一个样本对应一个流内帧/控制消息 |
| 流控与背压 | 每流/连接接收窗口信用 | slot 通道有界队列 + 信用令牌阻塞投递 |
| 取消 | `STREAM_RESET`/`STOP_SENDING` MuxFrame | `CONTROL` 消息 + 通道关闭 + 服务断开感知 |
| 截止时间 | PREAMBLE `deadline_remaining_ms` | PREAMBLE `deadline_remaining_ms`（相同语义） |
| 状态码与详情 | STATUS 帧 | STATUS 帧（同一编码） |
| 零拷贝 | 解码借用接收缓冲 / `Bytes` 切片 | 解码直接借用共享内存样本切片 |

---

### 6.11 可选载荷压缩（gzip / zstd，默认关闭）

- **能力声明与协商**：TCP 连接前导 flags 增加能力位 `0x0002`（gzip）与 `0x0004`（zstd），仅在对应编译 feature 启用且 `MuxConfig::compression.enabled == true` 时随本端前导发送；两端按本地算法与对端能力位取交集，命中则本连接启用，否则降级为不压缩（不因不压缩失败）；REJECT 与压缩能力位不得同时出现。IPC 通道不使用该压缩（默认不启用）。
- **帧格式**：流内帧头 `flags` 的 `0x01` 位表示 MESSAGE/STATUS 载荷已压缩；PREAMBLE、PONG、多路复用控制帧不受影响；每帧仍按压缩后线上长度计入流/连接窗口信用与 64 KiB MuxFrame 分片。
- **阈值与选择**：仅当 MESSAGE/STATUS 载荷长度 ≥ `compression.threshold`（默认 1024 字节）且压缩后严格变小时才置位压缩标记，否则发送原样载荷。
- **协议版本**：压缩能力位要求 `PROTOCOL_VERSION=2`；v1 对端收到版本 2 时按 `version_unsupported` 显式拒绝，不会把能力位误判为协议错误或静默降级。IPC 无压缩协商，收到 `FRAME_FLAG_COMPRESSED` 的 MESSAGE/STATUS 按协议错误处理。
- **错误与上限**：压缩错误返回 `Internal`；收到压缩帧但本连接未协商压缩、非载荷帧带压缩位、解压失败返回明确错误；解压采用受限读取并在连接状态锁之外执行（避免阻塞同连接其他流）。解压计划先根据帧头计算解码器 workspace 与实际/声明的输出规模，帧 pop 与压缩输入+workspace 的预留在连接状态锁内原子完成（并发消费者不会观察到已弹出但未计入预算的压缩载荷），输出继续经 `DecompressionSession` 几何增长预留（16 KiB 精确块按几何扩容避免 O(N²) 反复重分配），解压会话结束时释放解压预留，已交付解压消息与未压缩消息一样由调用方持有，不再占用连接解压预算（避免持有首条消息阻塞后续 STATUS/帧）；活跃解压仍按在途预留原子计入；预留按当前真实线上占用（流接收缓冲 + 读缓冲实际占用）动态校验并计入全部在途解压预留，入站 `STREAM_DATA` 按真实流接收缓冲 payload 与 inflight 判定，不把未到达半窗口阈值的已消费 pending credit 当作 live wire（未解析读缓冲由读门控按实际占用计入）。连接读任务按实际占用字节、单帧 Mux 头（14 字节）与最大控制帧载荷（8 字节）余量原子预留并按预算限制单次读取字节数，不把读缓冲容量计入窗口门槛，因此满窗口数据帧与带载荷控制帧（如 WINDOW_UPDATE/GOAWAY）均可读入，不会因容量余量造成死锁或 head-of-line 阻塞。输出同时受流接收窗口、`max_message_size`/`STATUS` 上限约束，超限或预算不足返回 `ResourceExhausted`。zstd 严格校验单个完整帧（拒绝尾随字节/串联帧/保留头位/保留块类型，声明内容大小时一次性解码并校验长度，未知内容大小时流式解码；workspace 计入运行时 `DCtx`（`ZSTD_sizeof_DCtx`，含内嵌 lit/熵表缓冲，>64 KiB）及流式 inBuff/outBuff 的 `window + 3×min(window,128 KiB)` 块缓冲），解码设置 `WindowLogMax`，窗口超限仅按结构化 `ZSTD_error_frameParameter_windowTooLarge` 归类 `TooLarge` → `ResourceExhausted`（其他参数错误不误归类）；编码窗口绑定输入规模（10..=27，最大 128 MiB）。压缩启用时配置校验要求 `conn_recv_window >= 2 × stream_recv_window + max_decompression_workspace(max_output)`（max_output = `stream_recv_window - 6`）：gzip 固定 48 KiB；zstd 按运行时流式 workspace 上界 `DCtx + W + 3 × min(W,128 KiB) + 256`（W = 由 max_output 推导的 `WindowLogMax` 窗口字节数，覆盖 unknown-content-size 流式帧）计算，确保满流窗口输入、解压输出与最坏合法 workspace 可同时容纳，拒绝无法解码正常帧的窗口组合；未知内容大小流式帧或同连接其他流占用预算时仍可能返回 `ResourceExhausted`。gzip 自行解析 header（零堆分配跳过 FEXTRA/FNAME/FCOMMENT、校验保留位与 FHCRC）、校验 CRC32/ISIZE 并拒绝截断/多 member/尾随垃圾，workspace 保守计 48 KiB（覆盖 flate2 rust backend >42,368 字节解码状态）。所有路径零 panic、受检长度。
- **基准结论**：`examples/compression_probe.rs` 记录可压缩载荷的压缩比、编解码 CPU 代价与跨主机收益评估（见 `BENCHMARKS.md §4.6`）；默认关闭避免回环/同主机 CPU 放大。

## 7. 端点、连接与调用运行时

### 7.1 服务端 `Server`

```rust
pub struct Server { /* TcpListener, IPC 服务端句柄, ServiceRegistry, Config, Shutdown */ }

impl Server {
    pub async fn bind(addr: SocketAddr, config: ServerConfig) -> Result<Server, BindError>;
    pub fn register<S: ServiceSet>(&mut self, svc: S) -> Result<(), RegisterError>;
    // 或 register_device_control(&mut self, svc: impl DeviceControl)
    pub async fn shutdown(self);           // 停止接入，等待在途调用至多 graceful_timeout
    pub fn local_addr(&self) -> SocketAddr; // 实际绑定的 TCP 地址（端口用于派生 IPC 命名空间）
}
```

`Server::bind` 默认同时初始化两条入口：TCP 监听器，以及（`ipc.enabled` 且 `ipc` feature 可用时）绑定到命名空间 `fh_rpc/<namespace>/<actual_port>` 的 iceoryx2 服务端入口。两条入口共享同一个 `ServiceRegistry`、调用运行时、并发/限流许可与 tracing。若 IPC 初始化失败，`ipc.require_ipc == false`（默认）时记录 error 事件并仅以 TCP 提供服务；`require_ipc == true` 时 `bind` 返回错误。

运行结构：

1. **TCP 接受循环**：`TcpListener::accept()`（tokio）得到 `TcpStream`，应用 `TcpConfig`（`TCP_NODELAY`、缓冲区大小等）后启动连接驱动，继续接受。
   - **IPC 接受循环**：iceoryx2 线程/任务发现新请求通道（按 6.10.1 命名规则与命名空间过滤），校验信封/通道归属，接入为同一处理流水线的入站逻辑流；参数非法或超限的通道以错误控制消息/状态结束并销毁。
2. **连接驱动**（每连接拆分为读任务与写任务，外加流分发状态）：
   - 连接握手：读取客户端连接前导，校验 `magic`/版本/窗口参数，回复服务端连接前导；失败则关闭连接。
   - **读任务**：循环读取 MuxFrame，按 `stream_id` 分发——`STREAM_OPEN` 建立逻辑流状态；`STREAM_DATA` 写入该流受限接收缓冲并扣减窗口；`STREAM_FIN` 标记入方向结束；`STREAM_RESET` 终止流并触发取消与错误广播，`STOP_SENDING` 仅停止本端发送方向并通知调用取消/唤醒等待者，不重置或丢弃接收缓冲；`WINDOW_UPDATE` 增加本端发送信用并唤醒发送方；`PING` 回复 `PONG`；`GOAWAY` 停止接受新流。
   - **写任务**：从各逻辑流与控制帧的写出路径获取写权（按帧序列化），向 `TcpStream` 写入 MuxFrame；写失败或对端关闭时关闭连接并唤醒所有在途逻辑流。
   - **调用接入**：当逻辑流的流内 PREAMBLE 到达（一元：双向流；流式：客户端发起的单向请求流，`mode` 为流式之一）时，创建调用上下文；流式调用以 `call_id` 打开响应单向逻辑流。
   - 每个调用按 `tokio::spawn` 启动独立任务处理（避免一个慢调用阻塞连接上的其他流），任务持有该连接的并发许可与 `CallGuard`（RAII，drop 时释放许可、注销调用、归还逻辑流缓冲、结束 Span）。
3. **调用处理流水线**（单次调用）：

```
接入逻辑流（TCP：从逻辑流字节流读取并重组流内 PREAMBLE；IPC：从请求通道样本读取 PREAMBLE）
 → 解析 PREAMBLE（版本/模式/方法名/截止时间/trace context）
 → 端点级并发许可 + 速率令牌 + 连接级并发许可  [失败: RESOURCE_EXHAUSTED]
 → 方法路由查找                                         [失败: Unimplemented]
 → 构造服务端 Span（关联 trace context）
 → 构造 ServerCall（RequestStream / ResponseSink）
 → 生成 DispatchFn Box::pin 执行，同时 select 截止时间与取消信号
 → 捕获 Result / panic → 写 STATUS → STREAM_FIN / STREAM_RESET → 清理
```

4. **优雅关闭**：设置停止标志使 TCP 接受循环退出，并对已有连接发送 `GOAWAY(last_accepted_stream_id)`；同时停止发现/接受新的 IPC 请求通道，通知进行中的 IPC 调用在超时内完成或取消。等待在途调用完成（TCP 随后发送 FIN/关闭连接；IPC 关闭通道），超过 `graceful_timeout` 强制关闭并清理资源。

### 7.2 客户端 `Client`

```rust
pub struct Client { /* EndpointEntry 集合、LB、Resolver、Config */ }

impl Client {
    pub async fn new(config: ClientConfig) -> Result<Client, ClientError>;
    /// 获取共享的调用句柄（克隆代价低）
    pub fn handle(&self) -> ClientHandle;
    /// 由生成 stub 的 `From<ClientHandle>` 实现构造客户端结构
    pub fn stub<C: From<ClientHandle>>(&self) -> C { C::from(self.handle()) }
    pub async fn connect(&self, name: &str) -> Result<(), RpcError>; // 预解析并建立连接（可选）
    pub async fn close(&self);
}
```

客户端调用路径（以一元为例）：

1. 通过 Resolver 解析逻辑名 → 端点列表（带缓存与刷新策略）；
2. LB 从健康的端点中选一个；
3. **传输选择**：传输选择器对每个端点判定 `EndpointScope`（Local/Remote）并结合配置与能力探测得到 `TransportKind`（见 8.5）；结果缓存于端点条目，并在 IPC 不可用回退/重新解析时更新；
4. 按选定传输获取调用通道：
   - `Tcp`：从连接池取该端点的 `MuxConnection`（未就绪时按单飞模式建立 TCP 连接并完成连接前导握手，失败启用退避）；
   - `Ipc`：按 6.10.1 打开 iceoryx2 请求通道并接入响应通道（失败且允许回退时重新选择 TCP）；
5. 生成 `call_id`，打开逻辑流/调用通道并构造 PREAMBLE（含 `deadline_remaining_ms` 与 trace context）：TCP 下以 MuxFrame 写入 PREAMBLE + MESSAGE + `STREAM_FIN`；IPC 下以调用信封发送 PREAMBLE/MESSAGE/控制消息；
6. 读取响应 MESSAGE + STATUS（TCP：流内帧重组；IPC：共享内存样本），解码为 `Owned` 类型（IPC 下直接借用共享内存切片）；
7. 释放资源（TCP 逻辑流/TCP 连接引用；IPC 通道与样本）并记录 Span 结束事件（`rpc.transport` 字段记录实际传输）。

调用对象的取消安全性：

- 所有调用 future 均为 **取消安全（cancel-safe）**：在任意 `.await` 点被 drop 时，通过 RAII 守卫向对应逻辑流发送 `STREAM_RESET`/`STOP_SENDING` 并清理挂起表项与流状态；未编码的缓冲归还缓冲池。
- 显式取消通过 `CallOptions::cancel_token` 或生成的调用句柄上的 `cancel()` 触发。

### 7.3 并发模型

- 所有网络 I/O 在 tokio 任务中进行；用户处理器在独立任务（每调用一个）中执行。
- 流式处理器内 `RequestStream::next()` 与 `ResponseSink::send()` 均异步等待背压，不内部排队：`ResponseSink` 将流内帧拆为 `STREAM_DATA`，在逻辑流与连接发送信用充足且取得写权后直接写入 `TcpStream`；`RequestStream` 从该逻辑流受窗口约束的接收缓冲中读取并重组流内帧。
- 双向流中请求读取与响应写入互不阻塞（请求与响应各为一条单向逻辑流），处理器可自行 `join!` 或顺序执行。
- 业务侧不需要 `Sync` 之外的锁；`ResponseSink::send(&self)` 内部用 `Mutex` 串行化并发写以保证帧不交错，或由用户单任务写入（`&self` 形态在 PRD 示例中已固定）。

---

## 8. 传输集成与配置（TCP 多路复用 / iceoryx2 IPC / 自动选择）

### 8.1 配置结构

fh_rpc 不做不可覆盖的硬编码默认值（PRD FR-04.6）。传输与多路复用参数以独立配置结构暴露：

```rust
/// TCP 层选项（直接映射 tokio TcpSocket / TcpStream 能力）
pub struct TcpConfig {
    pub no_delay: bool,                         // TCP_NODELAY，默认 true
    pub send_buffer_size: Option<usize>,        // SO_SNDBUF，None = 系统默认
    pub recv_buffer_size: Option<usize>,        // SO_RCVBUF，None = 系统默认
    pub backlog: u32,                           // 服务端 listen backlog，默认 128
}

/// 传输方式选择
pub enum TransportMode {
    /// 默认：按通信环境自动选择（Local → IPC（可用时）；Remote → TCP；IPC 不可用按配置回退）
    Auto,
    /// 强制 TCP（含同主机回环 TCP）
    Tcp,
    /// 强制 iceoryx2 IPC（仅允许同主机目标；无 ipc feature/不支持平台报错）
    Ipc,
}

/// iceoryx2 IPC 传输参数
pub struct IpcConfig {
    pub enabled: bool,                          // 是否启用 IPC 入口，默认 true（需 ipc feature）
    pub namespace: String,                      // 服务命名空间前缀，默认 "fh_rpc"
    pub max_concurrent_channels: usize,         // 最大并发 IPC 调用通道数，默认 256
    pub max_inbox_publishers: usize,            // inbox 发现服务最大客户端发布者数，默认 32，范围 1..=256
    pub max_borrowed_samples: usize,            // 每通道数据服务最大借用样本数，默认 16，范围 1..=4096
    pub channel_queue_capacity: usize,          // 每调用通道样本队列容量，默认 64
    pub channel_idle_timeout: Duration,         // 遗留通道清理超时，默认 30s
    pub sample_payload_limit: usize,            // 单样本最大字节数，默认 64 MiB（不得超过 max_message_size 对应帧上限）
    pub require_ipc: bool,                      // 服务端 bind 时 IPC 初始化失败是否报错，默认 false（仅降级 TCP）
}

/// 多路复用层参数（TCP 专用）
pub struct MuxConfig {
    pub stream_recv_window: u32,                // 单逻辑流接收窗口，默认 256 KiB
    pub conn_recv_window: u32,                  // 连接级接收窗口，默认 4 MiB
    pub max_incoming_streams: u32,              // 对端可同时打开的入站逻辑流上限，默认 256
    pub max_mux_frame_payload: u32,             // 发送侧单个 STREAM_DATA 分片上限，默认 16 KiB，范围 1..=64 KiB；接收侧按协议硬上限 64 KiB 校验
    pub keepalive_interval: Option<Duration>,   // PING 保活间隔，默认 None（关闭）
    pub keepalive_timeout: Duration,            // 保活响应超时，默认 10s
    pub write_timeout: Option<Duration>,        // 单帧写超时，默认 None
    pub compression: CompressionConfig,         // TCP 可选载荷压缩（默认关闭；见 6.11/10.6）
}

pub struct ServerConfig {
    pub tcp: TcpConfig,
    pub mux: MuxConfig,
    pub ipc: IpcConfig,
    pub max_concurrent_calls: usize,            // 端点级并发调用上限，默认 1024
    pub max_concurrent_streams_per_conn: usize, // 单连接并发调用上限，默认 256
    pub rate_limit: Option<RateLimit>,          // 令牌桶，None = 不限
    pub max_message_size: usize,                // MESSAGE 帧载荷上限，默认 64 MiB
    pub max_status_detail_size: usize,          // STATUS 详情文档上限，默认 64 KiB
    pub event_level: EventLevel,                // 默认 Info
    pub graceful_timeout: Duration,             // 默认 5s
    pub accept_timeout: Duration,               // 连接前导握手超时，默认 5s
}

pub struct ClientConfig {
    pub transport_mode: TransportMode,           // 默认 Auto
    pub allow_ipc_fallback_to_tcp: bool,         // Auto 下 Local 目标 IPC 不可用时是否回退 TCP，默认 true
    pub local_ips: Option<Vec<IpAddr>>,          // 覆盖/补充本机地址集（容器/多网卡场景），默认 None 由 if-addrs 枚举 + loopback
    pub tcp: TcpConfig,
    pub mux: MuxConfig,
    pub ipc: IpcConfig,
    pub max_message_size: usize,                // MESSAGE 帧载荷上限，默认 64 MiB
    pub max_status_detail_size: usize,          // STATUS 详情文档上限，默认 64 KiB
    pub connect_timeout: Duration,              // TCP 连接 + 连接前导总超时，默认 5s
    pub default_deadline: Option<Duration>,     // 默认 None
    pub backoff: BackoffConfig,
    pub resolver: Arc<dyn Resolver>,
    pub load_balancer: Arc<dyn LoadBalancer>,
    pub passive_unhealthy_threshold: u32,       // 被动健康连续失败阈值，默认 3
    pub health_check: Option<HealthCheckConfig>,
    pub fallback_to_all_endpoints: bool,        // 无健康端点时是否回退到全部非 Closed 端点，默认 true
    pub propagate_trace_context: bool,          // 是否在 PREAMBLE 注入 trace_context，默认 true
    pub event_level: EventLevel,
}

pub struct HealthCheckConfig {
    pub interval: Duration,                     // 主动探测间隔，默认 5s
    pub timeout: Duration,                      // 单次探测超时，默认 1s
    pub unhealthy_threshold: u32,               // 主动探测连续失败 → Unhealthy，默认 2
    pub healthy_threshold: u32,                 // 主动探测连续成功 → Healthy，默认 1
}
```

- 两端 `MuxConfig` 的窗口/流上限通过连接前导协商生效：发送方采用**对端声明**的接收窗口与并发流上限；本端配置决定本端接收缓冲上限与入站流上限。`max_mux_frame_payload` 仅控制发送侧分片大小（默认 16 KiB）；接收侧统一按协议硬上限 `MAX_MUX_FRAME_PAYLOAD = 64 KiB` 校验，不做协商（见 6.2.2），因此双方配置不同不会导致误判。
- 配置上下界（在 `Client::new` / `Server::bind` 时校验，越界返回配置错误，不做静默截断）：

| 字段 | 默认值 | 允许范围 |
|---|---|---|
| `stream_recv_window` | 256 KiB | 1 KiB ..= 1 GiB |
| `conn_recv_window` | 4 MiB | 64 KiB ..= `u32::MAX`；启用压缩时还需 `>= 2 × stream_recv_window + 最大解码 workspace`（gzip 48 KiB；zstd 按运行时流式 workspace 公式含 unknown-content-size 帧，见 6.11/10.6） |
| `max_incoming_streams` | 256 | 1 ..= 65535 |
| `max_mux_frame_payload` | 16 KiB | 1 ..= 64 KiB |
| `keepalive_timeout` | 10s | > 0 |
| `max_message_size` | 64 MiB | 1 ..= `u32::MAX` |
| `max_status_detail_size` | 64 KiB | 0 ..= `u32::MAX - 522` |
| `unhealthy_threshold` / `healthy_threshold` / `passive_unhealthy_threshold` | 2 / 1 / 3 | 1 ..= u32::MAX |
| `ipc.max_concurrent_channels` | 256 | 1 ..= 65535 |
| `ipc.max_inbox_publishers` | 32 | 1 ..= 256 |
| `ipc.max_borrowed_samples` | 16 | 1 ..= 4096 |
| `ipc.channel_queue_capacity` | 64 | 1 ..= 4096 |
| `ipc.sample_payload_limit` | 64 MiB | 522（`max(PREAMBLE 303, STATUS_FIXED_OVERHEAD 522)`）..= `max_message_size` 对应的帧上限（超界配置错误）；默认值 64 MiB 在仅调小 `max_message_size` 时仍视为有效，框架按帧载荷上限校验 |
| `ipc.channel_idle_timeout` | 30s | > 0 且 ≤ 24h |
| `connect_timeout` / `accept_timeout` / `graceful_timeout` / `mux.write_timeout` / `health_check.*` | 5s / 5s / 5s / None | > 0 且 ≤ 24h（防止 `Instant::checked_add` 溢出使超时失效） |

- 服务端/客户端均提供 `with_tcp`、`with_mux`、`with_ipc` 便捷构造闭包，可直接调整字段。
- `TransportMode::Ipc` 在未启用 `ipc` feature 或不支持的平台上于 `Client::new` 返回配置错误；`ServerConfig.ipc.enabled == false` 时服务端不创建 IPC 入口。

### 8.2 TCP 传输后端与多路复用连接生命周期

- 连接按对端 `SocketAddr`（或解析后的端点 ID）复用；同一对端的所有调用共享一条 `MuxConnection`，逻辑流在连接内复用并交错传输（默认 `no_delay = true` 降低小消息延迟）。
- **建立流程**：`TcpStream::connect(addr)`（应用 `TcpConfig`）→ 在 `connect_timeout` 内完成双向连接前导交换与参数校验 → 启动读/写任务 → 连接进入 `Ready`。服务端对称：`accept` → 应用 TCP 选项 → `accept_timeout` 内完成前导握手 → 启动连接任务。
- **连接关闭检测**：读任务遇到 EOF/错误或写任务失败时，标记连接关闭并通知所有在途逻辑流（挂起调用立即得到 `Unavailable`），连接池将其从 `Ready` 移除并按退避重连（见 10.4 节）。
- **保活**：配置 `keepalive_interval` 后，连接任务定时发送 `PING` 并在 `keepalive_timeout` 内等待 `PONG`；超时视为连接失效并按关闭处理。默认关闭，依赖 TCP keepalive 或主动健康检查。
- **并发流上限**：连接前导声明的 `max_incoming_streams` 约束对端可同时打开的逻辑流数；应用层同时以信号量施加 `max_concurrent_calls` / `max_concurrent_streams_per_conn`，超限时对相关调用返回 `ResourceExhausted`（FR-09）。多路复用层拒绝打开时发送 `STREAM_RESET(0x06 REFUSED)`，客户端映射为 `ResourceExhausted`。
- **写序列化**：所有 MuxFrame 通过连接写任务/写锁串行写出，单帧 ≤ `max_mux_frame_payload`，避免大块数据长期独占连接写路径（应用层流间不被慢流阻塞的粒度受限于单帧大小）。

> 本小节为 TCP 传输后端（8.5 选择为 `Tcp` 时使用）；同主机 IPC 后端见 8.4 与 6.10。

### 8.3 传输安全：明文 TCP 与共享内存权限边界

- **TCP 后端**：fh_rpc 传输层为**纯明文 TCP**：不内置 TLS/mTLS、证书校验、鉴权、授权、加密或密钥协商，也不提供 `CryptoConfig` 之类的开关。`TcpStream` 之上没有任何加密包装，线协议帧（含方法名、trace_context 与业务载荷）以明文传输。
- **iceoryx2 IPC 后端**：数据以共享内存样本形式存在于本机，不经过网络协议栈；其访问隔离依赖操作系统的用户/权限与 iceoryx2 的访问控制配置（同主机内同权限进程可能读取共享内存段）。框架不提供 IPC 层身份认证或加密。
- 部署安全由调用方负责，推荐方式：将服务置于受信网络内；跨主机通过 TLS 终止代理/服务网格/mTLS 网关、VPN 或隧道提供加密与认证；同主机 IPC 通过操作系统用户隔离、容器 IPC 命名空间与权限配置控制访问；或在应用层业务处理器内实现鉴权。README 与文档首页必须显眼声明该限制。
- 框架不提供任何用于启用传输层加密的内置接口；若调用方自行在 TCP 之上叠加加密传输，由调用方保证两端一致，fh_rpc 不感知也不协商。

---

### 8.4 iceoryx2 IPC 传输后端集成

- **服务端**：`Server::bind` 完成 TCP 绑定后得到实际端口，据此派生 IPC 命名空间（`ipc.namespace` + 端口）并在 `ipc.enabled` 且 `ipc` feature 可用时初始化 iceoryx2 服务端端点。IPC 接入的调用与 TCP 调用进入同一处理流水线（PREAMBLE 解析 → 许可/限流 → 路由 → Span → DispatchFn），使用相同的 `ResponseSink`/`RequestStream` 抽象：IPC 适配器将其实现为调用通道上的样本发送/接收。
- **客户端**：选定 `Ipc` 后，按 6.10.1 创建请求通道并接入响应通道；调用流程与 TCP 共享上层 `call.rs` 逻辑，仅底层 `Transport` 实现不同。连接池/端点条目为 IPC 维护通道池与空闲超时清理，不建立 TCP 连接。
- **通道资源回收**：调用结束、取消、错误、截止时间到期或对端消失时，RAII 守卫释放通道、样本与池配额；服务端后台任务周期性扫描超时通道（`channel_idle_timeout`）并销毁。
- **能力探测**：客户端在选择 `Ipc` 前通过 iceoryx2 发现机制检查目标命名空间下服务端实例是否已发布（同主机服务发现）；发现失败/超时视为 IPC 不可用，按 8.5 规则回退或报错。
- **零拷贝与兼容**：接收样本直接作为 FhBin 解码输入（`Doc<'a>` 借用共享内存）；发送使用 iceoryx2 loaned 样本，无法直接写入时允许一次拷贝回退（见 6.10.3）。

### 8.5 传输自动识别与选择算法

输入：端点列表（Resolver 产出的 `SocketAddr`）、`TransportMode`、本机地址集、`ipc` feature/平台能力、iceoryx2 服务发现结果。

**1. 作用域判定（`EndpointScope`）**

```
is_local(ip):
  ip.is_loopback()            -> true                     // 127.0.0.0/8, ::1
  ip ∈ local_ips              -> true                     // 启动时枚举本机接口地址（if-addrs）+ 配置 local_ips 覆盖
  otherwise                   -> false                    // Remote

判定不确定（无法枚举本机地址且配置未提供 local_ips）-> 按 Remote 处理（保守选择 TCP）
```

本机地址集在 `Client::new` 时枚举并缓存（可选定期刷新）；`local_ips` 配置用于容器/多网卡/地址转换场景显式修正。注意：SSH 端口转发等使远程服务暴露在回环地址时会被判为 Local，若目标不存在本地 iceoryx2 服务则按回退规则走 TCP；若同时存在同名本地 IPC 服务导致误连，用户应显式设置 `TransportMode::Tcp`。

**2. 选择决策表**

| `TransportMode` | `EndpointScope` | IPC 可用性 | 选择结果 |
|---|---|---|---|
| `Auto` | `Local` | 探测到 iceoryx2 服务（同命名空间） | `Ipc` |
| `Auto` | `Local` | 不可用/探测超时/未启用 `ipc` feature/平台不支持 | `allow_ipc_fallback_to_tcp == true` → `Tcp`（回环）；否则 `Unavailable` |
| `Auto` | `Remote` | — | `Tcp` |
| `Tcp` | 任意 | — | `Tcp` |
| `Ipc` | `Local` | 可用 | `Ipc` |
| `Ipc` | `Local` | 不可用/feature 未启用/平台不支持 | `Unavailable`（不自动回退，返回明确错误） |
| `Ipc` | `Remote` | — | 配置/解析错误（`Unavailable`，含原因"IPC 仅支持同主机目标"） |

**3. 选择时机与缓存**

- 选择在端点解析后、首次调用建连/建通道前执行，结果（含依据：`Local`/`Remote`、探测结果）存于 `EndpointEntry`；同端点后续调用复用同一 `TransportKind`。
- 端点重新解析、TCP 连接关闭/IPC 通道池耗尽、健康检查恢复时可重新评估；IPC 可用而调用期间对端进程退出（服务消失）时本次调用返回 `Unavailable`，后续调用重新探测并按决策表回退 TCP 或重新选择 IPC。
- 探测超时默认 `connect_timeout`（可配）；探测结果短时缓存（默认 1s，避免每调用重复发现）。
- 每次调用的 Span 字段 `rpc.transport` 记录最终传输方式；选择/回退事件按 `EventLevel` 记录（Debug/Info）。

**4. 可测试性**

选择器为纯逻辑组件，接收抽象接口 `LocalAddressProvider`、`IpcAvailabilityProbe` 与 `EndpointScope` 输入，便于单元测试模拟"同主机/跨主机/IPC 不可用/平台不支持"全部组合（见 14.1）。端到端集成使用真实回环 TCP 与真实 iceoryx2 服务验证自动选择、回退与显式覆盖。

### 8.6 平台支持与 feature 降级

- `ipc` feature 默认启用并在 iceoryx2 支持的目标平台上编译；不支持的目标平台（或用户以 `--no-default-features` / 关闭 `ipc` 构建）仅编译 TCP 后端：`TransportMode::Auto` 始终选择 `Tcp`，`TransportMode::Ipc` 在 `Client::new`/`Server::bind` 返回明确配置错误。
- 容器部署时，同主机 IPC 要求参与进程处于同一 IPC 命名空间且共享内存目录可访问（如共享 `/dev/shm`）；不满足时 `Auto` 按规则回退 TCP 回环。
- iceoryx2 版本在 `Cargo.lock` 中锁定；升级前以 IPC 集成测试与平台 CI 验证。

---

## 9. 超时、取消与并发控制

### 9.1 截止时间

- `CallOptions { deadline: Option<Duration>, cancel_token: Option<CancelToken> }`。
- 客户端：以 `Instant::now().checked_add(deadline)` 计算本地上限（溢出则视为无截止）；将该时长以 `deadline_remaining_ms` 写入请求 PREAMBLE（毫秒级，向上取整，饱和到 `u64::MAX - 1`；无截止写 `u64::MAX`）。
- 服务端：收到 PREAMBLE 后，若 `remaining_ms == u64::MAX` 视为无截止时间；否则计算 `Instant::now().checked_add(Duration::from_millis(remaining_ms))`，返回 `None`（远超可表示范围）时按无截止处理（或饱和到实现可表示的最大即时时刻，但绝不 panic）。处理任务用 `tokio::select!` 将业务 future 与 `sleep_until(本地截止)`、取消信号竞争。
- `deadline_remaining_ms` 为不可信线值：所有时间换算与 `Duration::from_millis`/`checked_add` 运算均使用饱和/受检处理，`remaining_ms` 的值域（0..=u64::MAX）全量安全。
- 任何一端到期：本地立即返回 `DeadlineExceeded`（客户端），服务端停止处理并以 `STREAM_RESET(0x02)` 重置逻辑流；服务端若流仍可写且时间允许，尽力写 STATUS(`DeadlineExceeded`)。
- 服务端在发送响应前检查截止时间，已过期则不再发送 MESSAGE，直接结束为 `DeadlineExceeded`。
- 时钟语义：只传递**剩余时长**而非绝对时间戳，避免两端时钟不同步问题。
- 两种传输共用同一截止时间机制：TCP 与 IPC 的 PREAMBLE 均携带 `deadline_remaining_ms`，本地/对端计时与错误映射一致。

### 9.2 取消

```rust
#[derive(Clone)]
pub struct CancelToken(Arc<CancelInner>);          // AtomicBool + Notify
pub struct CancelHandle;                            // 触发方
impl CancelToken { pub fn cancelled(&self) -> impl Future<Output = ()>; pub fn is_cancelled(&self) -> bool; }
impl CancelHandle { pub fn cancel(&self); }
```

- **客户端显式取消**：触发 `CancelToken` → 调用 future 立即完成并返回 `Cancelled`；RAII 守卫对请求逻辑流发送 `STREAM_RESET(0x01)` 并对响应逻辑流发送 `STOP_SENDING(0x01)`（一元双向流则两者作用于同一逻辑流）。若用户直接丢弃调用 future，等价触发（drop-cancel）。
- **服务端感知**：读任务收到请求流的 `STREAM_RESET` 或本端发送方向收到 `STOP_SENDING` → 取消令牌触发 → 业务 future 被 drop（不再 poll），资源释放，Span 以 `Cancelled` 结束。
- **尽力通知语义**：取消不等待对端确认（不阻塞客户端本地返回）；`STREAM_RESET`/`STOP_SENDING` 是连接内可靠有序送达的控制帧（除非连接本身已断），属于“尽力”范围。
- **服务端主动关闭流**（回应早期错误）：先写 STATUS 再关闭写端；客户端读到 STATUS 而非流重置时按远端状态码报错。

### 9.3 并发与限流

| 控制项 | 实现 | 超限行为 |
|---|---|---|
| 端点最大并发调用数 | `tokio::sync::Semaphore`（服务端，per Server） | 拒绝，STATUS `ResourceExhausted` |
| 单连接最大并发调用数 | `Semaphore`（服务端，per Connection） | 拒绝，STATUS `ResourceExhausted` |
| 每秒请求上限 | 基于 `AtomicU64` 的令牌桶（平滑补充，桶容量 = burst，默认 2×rate） | 拒绝，STATUS `ResourceExhausted`（仅返回状态码与简短原因文本，不提供 retry-after 等元数据，遵守无元数据原则） |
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

- `ClientConfig::resolver` 为必填（默认 `StaticResolver` 空表）；用户可接入 DNS、Consul 等配套组件；feature `dns-resolver` 提供 `DnsResolver { default_port }`（基于 Tokio `lookup_host`，支持 `SocketAddr`/`host:port`/裸主机名，不引入额外依赖）。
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
pub struct Random { /* xorshift64* 状态，每次调用原子推进 */ }
impl Random {
    pub fn from_entropy() -> Self;   // 种子来自 getrandom（默认）
    pub fn seed(seed: u64) -> Self;  // 显式种子：可复现，用于测试
}
```

- 选择顺序：解析得到端点列表 → 过滤掉 `health == Unhealthy` 与处于 `Closed` 状态的端点 → 若过滤结果为空且 `fallback_to_all_endpoints == true`（默认）则回退使用全部非 `Closed` 端点（**包含 `Unhealthy` 端点**，因此调用可能失败并触发重连/探测，这是有意设计的降级回退）→ 交给 LB 策略 `pick`。
- `RoundRobin`：对过滤后列表按原子游标轮询（`fetch_add % len`）。
- `Random`：无锁 xorshift64* 伪随机（默认种子 `getrandom`；`Random::seed(u64)` 供测试注入确定性种子），不引入 `rand` 依赖。
- 扩展点：用户可实现一致性哈希、按路由规则等策略（策略只看到端点列表与连接信息，不含请求业务内容——无元数据原则）。

- `PickFirst`：选择候选列表首项（健康端点已由客户端过滤）。
- `ConsistentHash`：rendezvous（HRW）一致哈希，路由键仅来自调用路由/端点地址（不含业务元数据），同一键确定性映射且端点集合变化时仅受影响键迁移。
- `LocalityAware`：包装任意 `LoadBalancer`；当候选集中存在 `EndpointScope::Local` 端点时仅将本地端点交给内层策略（配合 Auto 传输优先 IPC），否则使用远程 TCP 端点，避免混合后端误选。
- `OutlierEjection`：包装任意策略；连续失败达到阈值后按指数退避冷却剔除端点并在冷却结束后以令牌+租约半开单探针试探（旧结果/非匹配取消不干扰探针，取消/本地选择错误释放探针），成功复位；端点从 resolver 移除时清理状态且丢失的迟到结果不会重建状态；全部端点被剔除时回退全部候选以避免永久不可用。
- `LoadBalancer::pick_keyed` 默认委托 `pick`，只有键敏感策略使用路由键；`ClientInner::pick_endpoint_keyed` 按调用路由选择并过滤非 `Serving` 服务状态端点。

### 10.3 健康检查

两种探测并存，均以端点（连接）为粒度；阈值字段与默认值见 8.1 的 `ClientConfig`/`HealthCheckConfig`：

1. **被动健康**（默认开启）：调用/连接失败按错误类别更新状态：
   - `Unavailable`（连接失败、连接关闭、连接前导/建连超时）→ 计一次失败；
   - 请求级 `ResourceExhausted`/应用错误不计入健康失败；
   - 连续 `passive_unhealthy_threshold`（默认 3）次失败 → 置 `Unhealthy`，从 LB 候选集中摘除；连接关闭后自动进入重连退避。
2. **主动健康**（`health_check: Some(HealthCheckConfig)` 时开启）：
   - 每 `interval`（默认 5s）对 `Ready`/`Unhealthy` 端点发送保留一元调用 `__fh_rpc/health`（方法名保留，空请求文档，空响应文档，`timeout` 默认 1s）；
   - 连续 `unhealthy_threshold`（默认 2）次探测失败 → `Unhealthy`；连续 `healthy_threshold`（默认 1）次成功 → 恢复 `Healthy`；
   - 恢复后的端点重新进入 LB 候选集。
   - 该调用走正常调用运行时，使用端点的选定传输方式（TCP 或 IPC），但不创建调用级 Span；仅在 `EventLevel >= Debug` 时记录 `health.probe_result` debug 事件（不在默认 Info 级别产生噪音）。
   - **按服务状态（v1.21）**：保留 `__fh_rpc/health`（返回空文档兼容旧探测）；新增 `__fh_rpc/health/<service>` 返回 `ServingStatus::{Serving,NotServing,Unknown}`（FhBin 字符串 `SERVING`/`NOT_SERVING`/`UNKNOWN`）。`Server::set_service_status` / `Server::service_status` 管理状态；注册服务默认 Serving，未注册服务为 Unknown；健康探测按服务记录到端点并过滤 `NotServing`/`Unknown` 候选。
   - **优雅关闭**：`Server::shutdown` 先把全部服务置 `NotServing`、停止接受新连接/新 IPC 发现，但保留现有连接与 IPC slot 的排空期；排空期间健康路由仍返回 `NotServing`，普通新调用返回 `Unavailable`；在途调用完成后发送 GOAWAY 并关闭连接/清理 IPC。

### 10.4 连接池与重连

每个端点对应一个 `EndpointEntry`：

```rust
struct EndpointEntry {
    addr: SocketAddr,
    state: Mutex<ConnState>,        // Idle | Connecting(Shared) | Ready(TransportHandle: MuxConnection | IpcChannelPool) | Backoff { attempt, until }
    health: AtomicU8,               // Healthy | Unhealthy
    transport: TransportKind,       // 由传输选择器确定（见 8.5）
}
```

- 获取连接（`get_or_connect`）：状态为 `Ready` 直接返回；`Idle`/`Backoff` 到期 → 置 `Connecting` 并创建连接 future，其他并发调用等待同一个 `Shared` future（单飞，避免重复建连）；连接与前导握手成功置 `Ready` 并重置退避计数；失败置 `Backoff { attempt+1, until }` 并返回 `Unavailable`。
- 退避：`base = 100ms`，`delay = min(base * 2^(attempt-1), max = 10s)`，加 ±20% 抖动。监听连接关闭：`ConnState::Ready(conn)` 的通知在连接读任务结束/连接关闭时完成，清除连接并进入 `Idle`/`Backoff`。
- 客户端 `Client::close` 关闭所有连接/IPC 通道并中止重连与探测任务。

---

### 10.5 调用级重试、幂等性与 wait_for_ready

- **API**：`RetryPolicy { max_attempts, initial_backoff, max_backoff, jitter, retryable_codes, total_budget }`（`ClientConfig::retry` 与 `CallOptions::retry` 覆盖）；`CallOptions` 提供 `idempotent`、`wait_for_ready` 构造/设置方法。策略在构造与每次调用时校验范围（`max_attempts` 1..=100、backoff 合法且 `initial <= max`、jitter 0..=1、预算有限且 ≤24h）。
- **语义**：策略重试（`RetryPolicy`）仅对一元且 `idempotent == true` 的调用生效；`wait_for_ready` 仅重试传输层 `Unavailable`：一元调用在幂等或错误标记为 pre-send 时可重试，流式调用仅在发送前（error 标记为 pre-send，请求流 OPEN/PREAMBLE 尚未送出）时重试启动，**绝不重放已发送部分请求的流**；远端已返回的 `Unavailable` 不重放；客户端关闭、截止时间、取消在每次等待/下一轮尝试前检查。`retryable_codes` 默认 `[Unavailable, ResourceExhausted, Aborted]`；每次重试重新选择一个候选端点并记录结果（与健康/异常剔除联动，本地/确定性错误不记端点失败）。
- **预算与取消**：总截止时间为调用截止时间与 `total_budget` 的较小值；每次尝试使用剩余时间作为截止时间；退避等待响应取消令牌与总截止时间，耗尽返回 `DeadlineExceeded`；不做无界缓冲。
- **观测**：每次尝试的客户端 Span 记录 `rpc.attempts`（1-based）与各自终态，最后一次尝试反映最终状态。
- **对冲（hedging）评估结论（暂不默认开启）**：语义上可作为 `idempotent` 调用的可选策略（延迟触发阈值 + 最多并行尝试数 + 总预算，先完成者胜出并取消其余）；但当前版本不实现/不默认开启：对流式语义不适用，对非幂等调用会造成重复副作用，且并行尝试会放大服务端负载与连接窗口压力；待后续独立设计评审后再引入。

### 10.6 可选压缩配置

`MuxConfig::compression: CompressionConfig { enabled, algorithm(Gzip|Zstd), threshold }`，默认 `{ enabled:false, Gzip, 1024 }`；启用算法必须对应编译 feature，且 `conn_recv_window >= 2 × stream_recv_window + max_decompression_workspace(stream_recv_window - 6)`（gzip 48 KiB；zstd 运行时流式 workspace 公式含 unknown-size 窗口），否则配置校验报错。压缩仅用于 TCP 连接（IPC 默认不启用），协商、阈值、错误与上限见 6.11。

## 11. 可观测性设计

### 11.1 Span 命名与字段

| 侧 | Span 名称 | 字段 |
|---|---|---|
| 客户端 | `fh_rpc.client <Service>/<method>` | `rpc.system="fh_rpc"`, `rpc.transport="tcp"\|"ipc"`, `rpc.service`, `rpc.method`, `rpc.call_mode`, `rpc.call_id`, `rpc.status_code`, `rpc.success`, `rpc.duration_ms`, `fh.trace_id`, `fh.span_id`, `fh.parent_span_id` |
| 服务端 | `fh_rpc.server <Service>/<method>` | 同上（服务端从接入入口确定 `rpc.transport`；`rpc.status_code`/`success`/`duration_ms` 在结束时记录） |

> 实现说明（v1.4）：`tracing` 的 Span 元数据名称在 callsite 上必须为静态字符串，因此元数据名固定为 `fh_rpc.client` / `fh_rpc.server`；完整逻辑名 `fh_rpc.client <Service>/<method>`（或 server）同时写入 Span 字段 `span.name`，并配合 `rpc.service`/`rpc.method` 字段供订阅者检索。活跃健康探测（`__fh_rpc/health`）在客户端与服务端均使用 disabled Span，不产出调用级 Span/事件，仅在 Debug 级别记录 `health.probe_result`。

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
| `transport.selected` | DEBUG | 端点首次选择传输方式及回退原因（`tcp`/`ipc`/`fallback`） |

**事件级别开关**：`EventLevel { Off, Error, Info, Debug }`，默认 `Info`（只输出 start/end 与错误，不输出 DEBUG 以下噪音，PRD FR-13.4）。事件按级别通过 `if event_level >= X` 快速跳过，不构建字段。若 subscriber 关闭了 INFO 级 Span，`call.error` 等 ERROR 事件仍在 `event_level >= Error` 时直接输出（不因 Span 被禁用而吞掉错误）；其余依赖 Span 的 Info/Debug 事件随 Span 禁用跳过。

### 11.3 客户端与服务端 Span 关联（裁决开放问题 1）

采用**框架私有协议字段显式传播 + Span 字段关联**，不依赖 `tracing-subscriber` 扩展或全局上下文，也不暴露元数据 API：

1. **ID 生成**：创建每次调用的客户端 Span 时，由框架运行时生成 `(trace_id: u128, span_id: u64)`（`getrandom`；`trace_id` 若存在父级链路则继承父级 `trace_id`，否则新生成）。`trace_flags` 的 `SAMPLED` 位（bit0）由调用方采样配置决定，默认置位（见 6.3）。这两个 ID 通过 Span 字段直接写入：`fh.trace_id`、`fh.span_id`——任何 `tracing` subscriber/exporter 都能读取，无需特殊 Layer。
2. **客户端注入**：`ClientConfig::propagate_trace_context == true`（默认）时，发起调用的 PREAMBLE 设置 `TRACE_CONTEXT` 标志并写入 `trace_context` 字段；其中 `span_id` 指向**本次调用的客户端 Span**（而非调用方环境中碰巧存在的任意当前 Span 的 span_id；若调用方显式要求把外部 Span 作为父级，则由 `CallOptions` 的链路选项提供，默认使用本次调用 Span）。`propagate_trace_context == false` 时不注入该字段。
3. **服务端提取**：读取 PREAMBLE 的 `trace_context` 后，服务端创建 Span，字段为：`fh.trace_id = trace_id`（与客户端一致）、`fh.parent_span_id = 客户端 span_id`、`fh.span_id = 新生成的服务端 span_id`。框架不依赖 tracing 进程内的 parent 机制跨进程建立父子链；导出层/subscriber 依据 `fh.trace_id` 与 `fh.parent_span_id` 关联客户端与服务端 Span。若 PREAMBLE 未携带 `TRACE_CONTEXT`，服务端 Span 按根 Span 处理（不设 `fh.parent_span_id`）。
4. **采样标志**：服务端可将 `trace_flags & 0x01 (SAMPLED)` 写入 Span 字段 `fh.sampled`，决定是否记录详细 DEBUG 事件；不影响协议处理与状态码。
5. **边界**：这些字段只由框架运行时写入/读取，公共 API 不暴露任何“设置/读取调用级 trace 字段”的接口；它们不承载业务参数（BR-12）。

本方案不引入 `tracing-opentelemetry` 等外部桥接为硬依赖（PRD FR-13.6），也不引入 `tracing-subscriber` 依赖（见 2.4）。

### 11.4 指标（基础统计）

- 通过事件 `call.end` / `call.error` 携带 `rpc.status_code`、`rpc.duration_ms`，上层订阅即可完成调用次数、错误计数与耗时统计（PRD FR-14）。
- 与 PRD FR-14 一致：框架**不提供公共指标统计 API**（无 `EndpointStats`、无 `Client::stats()`/`Server::stats()`），不实现独立指标注册中心与导出服务；具体计数器实现与暴露形式留给用户侧通过 tracing subscriber/layer 完成。

---

## 12. 资源管理与性能设计

### 12.1 内存与分配预算（对齐 PRD 6.1）

| 对象 | 策略 | 目标 |
|---|---|---|
| 空闲端点 | `Server`/`Client` 仅持有 `TcpListener`/可选 iceoryx2 端点句柄、注册表、配置、LB/Resolver/选择器状态；无预分配大缓冲（IPC slot 池按需创建，受 `max_concurrent_channels` 约束；inbox 发现连接表受 `max_inbox_publishers` 约束；数据服务借用样本受 `max_borrowed_samples` 约束）；空闲控制轮询指数退避 | 空闲端点 < 256 KB（实测：TCP ~14.84 KB，IPC 服务端+客户端 ~171.6 KB，不含进程外共享内存）；空闲 CPU ≤ 2%（阶段实测 ~0.00–0.66%） |
| IPC 活跃 slot | 每个 slot 的 iceoryx2 服务/端口与样本连接表受 `max_borrowed_samples`（数据 16 / 控制 4）与 `channel_queue_capacity` 约束 | 每活跃调用 slot（客户端+服务端）≤ 4 MiB（实测 ~4.150 MB，确定性 9 并发 hold 采样；阶段 C ≤3 MB 目标未达，见基准报告） |
| 每在途调用额外堆分配 | 框架调用状态：① 分发 future 的 `Box::pin`（1 次）；② 流式路径额外 `Arc<CallState>`（1 次）；总堆分配（含分帧/读缓冲/异步原语/iceoryx2 样本 loan 元数据）由 `alloc_probe` 实测并以门禁约束 | 调用状态口径 ≤ 2 次；总堆分配阶段目标：TCP ≤ 15 次、IPC ≤ 20 次（实测 ~14.65 / ~15.09 次，保持门禁预算） |
| 编码缓冲 | 一元调用将 PREAMBLE/MESSAGE/STATUS 等帧合并为单次写入批次；后续可复用连接/任务级 `BufferPool`（`Vec<u8>`） | 稳态尽量 0 新增（当前每批次分配，偏差见基准报告） |
| 解码 | `Doc`/`DocBuf` 零拷贝借用 `Bytes` 帧负载，无中间 `Vec` | 0 拷贝 |
| 帧读缓冲 | 多路复用层读任务将 `STREAM_DATA` 载荷以 `Bytes` 片段挂入逻辑流的受窗口约束缓冲；流内帧读取直接消费片段，跨片段帧用 `BytesMut` 拼接一次 | 仅跨片段时 1 次 |

### 12.2 热路径优化点

- 一元热路径（客户端）：端点缓存返回 `Arc<Vec<EndpointEntry>>`（单端点无候选 Vec 分配）→ 取 `Ready` 连接 → 生成 `call_id`（原子）→ 单缓冲区编码 PREAMBLE+MESSAGE → 与 `STREAM_OPEN` 合并为单次写批次（含 `STREAM_FIN`）→ 读响应 → 解码 → 状态检查。避免不必要的 channel 与 spawn（客户端一元调用直接在调用方任务上驱动）；`STREAM_OPEN` 分配在串行化打开锁内按 ID 顺序入队，保证并发调用下服务端接收到的流 ID 单调递增。取消处理器内联于 `CallState`（`OnceLock`），常见路径零互斥锁分配。
- TCP 写快路径（v1.7/v1.8）：连接写半部由共享 `tokio::sync::Mutex` 持有，无排队帧（`pending_outbound == 0`）时调用任务通过 `try_lock_owned` 直接 `try_write`/`try_write_vectored` 写入；未写完时由持有 guard 的后台任务完成剩余字节并在完成后才递减 `pending_outbound`，保证直写与 writer task 的字节顺序、取消安全（等待 `writable()` 被 drop 时 guard 自动释放）与部分写回退。`IoSlice` 分散写覆盖小批次与最多 32 帧的 Batch/大 OPEN 批次（栈上编码帧头与内联控制载荷，仅部分写回退时才物化连续缓冲）；大于 2 KiB 的流内帧通过 `send_bytes_parts` 将 6 字节帧头与载荷作为独立 `STREAM_DATA` 分段零拷贝写入同一写事务，接收端 `FrameAssembler` 直接产出载荷 `Bytes` 视图（无复制），避免每消息大缓冲分配与复制；批量 `send_batch` 编码复用单个 scratch 缓冲，避免每消息临时 `Vec` 分配；批量预编码帧按总长精确预留一次拷贝；流式请求/响应方向均将 `STREAM_OPEN` 与 `PREAMBLE` 合并为一次写批次，客户端流把响应流打开等待延迟到 `finish`，使请求前言、数据与 FIN 可与服务端响应打开/读取流水化。
- IPC 分配削减与分段写入（v1.7/v1.8）：客户端每调用资源内联信用/控制状态并以 `Weak<IpcClientResources>` 注册到 slot（去掉每调用 `ClientCallControl` Arc）；服务端 IPC 调用复用 `CallShared` 内置取消语义（`IpcControlState`），去掉每调用 `CancelToken` 与配置克隆；`send_sample_parts` 对 ≤2048 字节的多段帧在栈上组装后单次 `write_from_slice` 写入共享内存，消除小帧堆分配与逐字节闭包开销；每调用 6 个 iceoryx2 loan 元数据分配（每约 104 B）与用户分发 `Box::pin`/服务端 `CallShared` 等构成剩余下限。
- 流打开锁收敛、分散写扩展与 IPC 崩溃清理（v1.15）：`open_stream_batch_split` 将流 ID 分配、窗口检查与信用扣减合并到一次状态互斥临界区，减少一元热路径加锁次数；TCP 分散写 `MAX_SCATTER_FRAMES` 从 16 扩到 32，覆盖更多批量流式帧；IPC 客户端在 `checkout_slot` 丢弃过期/关闭/失效槽位、检出为空及候选空闲槽位闲置 >25 ms 时执行 `Node::try_cleanup_dead_nodes()` 并清空缓存的 inbox 发布者（连续复用热路径不做节点清理），使对端进程被 SIGKILL 后下一调用通过节点清理发现死亡节点并快速返回 `Unavailable`（`transport::ipc::client::tests::ipc_client_survives_server_process_crash` 使用确定性测试时钟严格断言该状态）。补充畸形 FHB2 头/非规范 varint/截断与非标量文档回退错误测试。
- 内置标量快速解码（v1.14）：`String`/`Vec<u8>`/整数/`bool`/`f64` 的 `Decode`/`DecodeOwned` 先尝试解析 FHB2 v2 标量记录（校验 magic/version/flags=0、节点长度精确、规范 varint、UTF-8 与字符串/二进制长度），命中即直接构造返回值；非标量文档、合法浮点转整数或任何异常均回退 `fh_data::decode`，保证错误类型与兼容语义不变。与内置标量直编配合，TCP 服务端流逐消息提升到 ~320 MiB/s、客户端流逐消息 ~527 MiB/s，IPC 大消息流式达 6–7.8 GiB/s。
- 内置标量直接编码与热路径减法（v1.13）：`String`/`str`/`Vec<u8>`/`[u8]` 及整数/布尔/`f64` 的 `Encode` 按 FhBin v2 规范直接写入 10 字节头、标量记录与未验证短/长文本/二进制标记（短文本 <=15 用 `0x09+len`、短二进制 `0x19+len`、长字符串/二进制用 varint 长度，整数按 fixint `0x49+` 或 zigzag varint），与 `fh_data::DocBuilder` owned 编码逐字节一致并由单元测试覆盖边界长度与整数极值；不再为每条内置消息分配/复制 builder 节点。`fast_write_encoded_frame` 统一使用 2 个 `IoSlice` 的 `try_write_vectored` 写出单 MuxFrame 流帧，去掉小消息 2 KiB 栈缓冲零初始化与复制；`MuxConn` 增加原子 `closed_flag`，使 `is_closed`/`closed_error` 非关闭路径无需获取状态互斥锁。
- TCP 直写就绪探测优化（v1.12）：三个直接写快路径（`fast_write_wire`、`fast_write_encoded_frame`、`fast_write_frame_refs`）先执行非阻塞 `try_write`/`try_write_vectored`，仅在返回 `WouldBlock` 时才 `writer.writable().await` 后重试，避免连续小消息写入反复构造就绪 future；取消安全与部分写由持锁后台任务收尾的语义不变。配合内置借用编码与单帧快路径，TCP 客户端流 8×4 KiB 逐消息 ~502 MiB/s（~526 MB/s）、服务端流逐消息 ~299 MiB/s（~314 MB/s）、`send_batch` ~515 MiB/s；同时以 4 KiB 发送缓冲的大消息回归测试覆盖部分写回退与字节顺序。
- 内置消息编码快路径（v1.11）：`String`/`str`/`Vec<u8>`/`[u8]` 的 `Encode` 通过 `fh_data::DocBuilder::with_source` 绑定输入切片并使用 `str_borrowed`/`bytes_borrowed` 构造文档，编码时输入字节只复制进最终 FhBin 输出一次（消除 builder 缓冲复制），并在编码前按载荷长度+32 预保留输出容量；与 owned builder 编码逐字节一致（单元测试锁定）。TCP 客户端流 8×4 KiB 逐消息提升到 ~490 MiB/s（~514 MB/s 达标），服务端流逐消息 ~294 MiB/s、批量 ~509 MiB/s，IPC 各流式口径 0.97–5.0 GiB/s。
- 单帧消息快路径（v1.10）：`MuxStream::send_encoded_frame` 直接把 6 字节流帧头与载荷编码为单个 `STREAM_DATA` `MuxFrame`；线长 ≤2048 字节时在栈上组装后走 `fast_write_wire`，大载荷通过 2 个 `IoSlice` 的 `try_write_vectored` 零拷贝直写，部分写仍由持锁后台任务完成剩余字节并保持顺序；若快路径因待写队列/竞争未写入则退回本地信用并走通用分段路径。服务端/客户端逐消息流式与 server-stream 请求使用该路径，避免每消息帧 `Vec` 分配与复制，TCP 服务端流 32×1 KiB 逐消息 ~271 MiB/s、客户端预编码 ~640 MiB/s。
- 按流定向唤醒与 IPC 控制池（v1.9）：`StreamState` 保存接收任务 `Waker`；TCP 读任务仅在读批次末对实际收到数据/`FIN`/`RESET`/`STOP_SENDING` 的流唤醒对应任务，避免 32 并发流共享连接 `Notify::notify_waiters` 引发的惊群调度，同时保留控制链路的连接级信用唤醒与关闭广播；IPC 服务端 `ServerCallControl` 的 `Arc` 在调用结束且无其他引用（含分离任务持有的 `ServerCall`）时回收到 slot 内复用并重置字段，控制循环不再跨等待持有 `Arc` 克隆；取消/超时/丢弃的 IPC 调用在发送取消控制前将 slot 标记为不可复用，防止旧服务端管线读取并丢弃同一 slot 上新调用的前言帧，下一次调用新建 slot 以保证隔离。
- 服务端一元路径：每个连接流仍由独立 tokio 任务执行；分发 future 在该任务内通过 `catch_unwind` 轮询（保留 panic → `Internal` 映射并去除二次 task spawn 跳转），连接读任务通过回调直接派发新流。一元响应 MESSAGE 与 STATUS/`STREAM_FIN` 合并为单次写入批次；TCP 读端以 64 KiB `BytesMut` 零逐帧分配解析（头部直接拷贝不切分样本），写端小批次栈上编码并合并 `STREAM_OPEN` 与请求帧；IPC 端通过 slot 池复用 iceoryx2 服务、每调用原子信用限流与半窗口批量 `CREDIT`，并直接向共享内存样本写入信封/帧头。服务端路由使用 64 字节内联 `RouteString` 避免常见路径字符串分配。
- 帧头固定 6 字节，使用小端手写读写（`to_le_bytes`），避免 `serde`/反射类开销；IPC 信封头同样固定小端手写，共享内存样本接收路径不做中间缓冲复制。
- `Bytes`/`BytesMut` 的共享切片使响应文档无需复制即可编码；`DocBuf` 持有 `Bytes` 不复制。
- 编码与解码热路径全部在编译期内联友好；不使用 `dyn Any` 之外的动态分派（分发仅一次函数指针调用）。

### 12.3 背压与内存安全

- 写路径：`ResponseSink::send` 先等待逻辑流与连接发送信用充足，再等待 MuxFrame 写入 `TcpStream` 完成才返回；业务必须 `await`，框架不提供无界发送队列。Bidi 场景下业务若需预取，可通过组合 `join!` 自行控制。
- 读路径：`RequestStream::next` 等待下一帧；TCP 下逻辑流接收缓冲受该流窗口（默认 256 KiB）与连接窗口（默认 4 MiB）硬性约束，应用未消费时不发送 `WINDOW_UPDATE`，对端发送信用耗尽后自然挂起；IPC 下每调用通道的样本队列容量有界，应用未消费时通道无空闲空间/无法借出样本，对端发送等待。两种传输均形成端到端背压且不丢弃消息。
- 任何缓冲在帧头长度检查通过后才分配，杜绝“声明大长度触发大分配”的内存放大攻击。

### 12.4 基准与性能目标（对应 PRD 6.1）

- 基准脚本置于 `benches/rpc_bench.rs`（criterion）：一元顺序延迟、32 并发在途吞吐、单向/双向流式（逐消息、`send_batch` 与 `send_encoded_batch` 预编码 API；小消息 32×1KB 与大消息 8×16KB / 8×64KB）、编解码开销对比 fh_data 自身基准；内存/CPU 占用由 `examples/alloc_probe.rs`（基准辅助 `GlobalAlloc` 计数探针 + 尺寸分桶、活跃 IPC slot 内存差与 `ps` 空闲 CPU 探针，审查边界见报告）测量空闲端点存活字节、稳态每调用分配、活跃 slot 内存与空闲 CPU。
- 门禁脚本 `scripts/bench_gate.py` 运行基准与 `alloc_probe`：校验空闲端点 <256 KB、每调用总分配 TCP ≤15 / IPC ≤20、IPC 活跃 slot ≤4 MiB 与空闲 CPU ≤2.0%，默认重复 3 次取各项中位数并与保存的基线比较（基线 1–100 µs 延迟使用 25% 相对容差或至多 40% 的 8 µs 绝对抖动下限、吞吐使用 25% 相对容差，其余 15%；同时校验 PRD 6.1 绝对目标与编解码相对 fh_data 80% 基线、缺失指标/损坏或缺失基线显式失败，文档记录的已知偏差以显式 waiver 标注；CI 通过缓存保存基线并在 PR/push 运行），供 PR #/push 阻断回归；6.1 节达标线在 M1 校准后回填 PRD（开放问题 3，见第 15 章）；2026-12-17 第 7–9 轮优化后测量结果见 [`BENCHMARKS.md`](BENCHMARKS.md)。

---

## 13. 鲁棒性与安全边界

### 13.1 畸形输入防护

- 所有外部输入字节解析（TCP 连接前导、MuxFrame 头与载荷、IPC 信封头与共享内存样本、流内帧头、PREAMBLE、STATUS、FhBin 载荷）均为受检解析：长度字段与缓冲区/样本实际长度及协议上限比较后才读取或分配，整数运算使用 `checked_*`/`saturating_*`。
- 解析入口不得 panic：单元测试覆盖空流、截断在各偏移、长度溢出、未知帧类型/头、非法 flags、重复 PREAMBLE、STATUS 后残留数据、流控越窗、流 ID 乱序、IPC 样本长度不符/信封 magic/版本错误/通道 ID 不匹配等；`cargo-fuzz` 目标覆盖连接前导、`MuxFrame::decode`、IPC `Envelope::decode`、`Frame::decode`、`Preamble::decode`、`Status::decode` 与 `Doc` 解码包装层。
- 非法状态一律返回对应 `RpcError` / 发送 `STREAM_RESET` / 关闭连接，不存在“部分解析成功”的中间状态；重置流后的迟到数据可安全忽略而不破坏其他流。

### 13.2 安全 Rust 与 unsafe 策略

- `fh_rpc` 与 `fh_rpc_macros` 禁止使用 `unsafe`（`#![forbid(unsafe_code)]`），除非有评审记录的底层绑定需要；当前设计无任何 unsafe 需求（tokio/fh_data 自身安全性由其各自保证）。
- 评审记录（AC-03 分配计数测试）：`fh_rpc/tests/decode_alloc.rs` 为独立集成测试二进制，包含唯一 `unsafe impl GlobalAlloc for CountingAlloc`，仅将 `alloc/dealloc/alloc_zeroed/realloc` 委托给 `std::alloc::System` 并更新原子计数，不做裸指针算术、不读取/重解释内存；用于同步 `Decode`/`DecodeOwned` 热路径分配次数与零拷贝区间断言。核心库、宏 crate 与其他测试仍禁止 unsafe。
- 依赖与供应链审计：`cargo deny check` 检查依赖许可证、重复版本与 advisory（CI 必跑），`cargo audit` 复核 RustSec 公告；CI 同时运行 MSRV 1.89 检查与 `cargo doc` 警告拒绝。

### 13.3 传输安全声明

- 跨主机默认明文 TCP：无加密、无身份认证；同主机 IPC 依赖操作系统共享内存权限与 iceoryx2 访问控制，同样无框架级认证；见 8.3 节，README 已在显眼位置警示。
- 服务端不校验来源、不做鉴权；应用层需要时自行在处理器内校验。
- 本框架不提供任何“协议字段透传给业务”的通道（PREAMBLE/STATUS 中无用户域），防止以扩展字段变相引入元数据。

### 13.4 资源耗尽防护

- 单消息大小上限（MESSAGE 帧默认 64 MiB，可配）、STATUS 详情上限（默认 64 KiB，可配）与 MuxFrame 载荷限制（发送分片默认 16 KiB，接收协议硬上限 64 KiB）；
- TCP：每逻辑流接收窗口（默认 256 KiB）与连接级接收窗口（默认 4 MiB）限制对端可占用的缓冲总量；对端同时打开的入站逻辑流上限（默认 256）与连接级并发调用上限；
- IPC：每调用通道有界队列容量（默认 64 样本）与最大并发通道数（默认 256），单通道样本大小受 `sample_payload_limit` / 消息上限约束，数据服务借用样本上限 `max_borrowed_samples`（默认 16，控制服务 4）约束活跃 slot 共享内存连接表规模；通道空闲超时清理（默认 30s）；
- 传输选择：IPC 探测/初始化失败回退 TCP（可配置）；客户端 `Auto` 不对 `Remote` 端点尝试 IPC；
- 端点/连接并发调用上限与速率限制（第 9.3 节）；
- 流式消息数量无硬上限但受截止时间、并发许可、流窗口背压约束；
- `Client` 连接池端点数量受解析器结果约束，不做无限增长。

---

## 14. 测试、基准与 CI

### 14.1 测试分层

| 层 | 内容 | 对应验收 |
|---|---|---|
| 单元测试 | TCP 连接前导与 MuxFrame 编解码往返、非法输入拒绝（非法 flags/控制帧长度/kind/流 ID 乱序/越窗）；流控信用计算、窗口更新、重置/丢弃信用回收；流状态机；STATUS/RESET 优先级；流内帧/PREAMBLE/STATUS 编解码往返（含 25 字节 trace_context 与总长 303 上限）；IPC 信封编解码与样本长度/版本/通道校验；**传输选择器**（模拟 Local/Remote/IPC 可用性/feature 平台矩阵/回退与显式覆盖，纯逻辑无真实 IPC）；类型映射；`DocBuf::as_doc`；错误构造轻量性与 `raw_code`；`Random::seed` 确定性分布 | AC-01/03/04/11/13 |
| 集成测试（回环 TCP + 同主机真实 iceoryx2 IPC） | **双传输语义等价矩阵**：四种调用模式、空/多消息、背压阻塞与不丢消息、提前结束、取消感知、超时传播、状态码/详情、panic 兜底、tracing 关联在 TCP 与 IPC 下分别通过；TCP 额外覆盖连接窗口未耗尽/耗尽、重置信用回收、前导拒绝原因、重连退避；IPC 额外覆盖通道隔离（慢调用不阻塞其他调用）、通道池上限、进程/服务退出清理；**自动选择端到端**（同主机默认选 IPC、显式 Tcp 走回环 TCP、IPC 不可用回退或报错、跨主机判定走 TCP） | AC-02/05/06/07/08/13 |
| 模糊测试 | 解码入口 fuzz + 位翻转测试 | AC-11 |
| 分配计数测试 | `tests/decode_alloc.rs` 使用独立审查的计数 `GlobalAlloc` 直接断言 `Decode`/`DecodeOwned` 热路径分配次数与载荷零拷贝区间（标量 i64 0、String 1、典型小对象 `Doc` 2、`DocBuf::decode_owned` 3 次校验表分配） | AC-03 |
| 宏编译失败反例 | `tests/macro_compile_fail.rs` + `tests/ui/*.rs`（trybuild）覆盖缺失 `RequestStream`/`ResponseSink` 泛型、非法返回类型、非法属性、保留 `__fh_rpc/` 路由名、trait 生命周期/类型/常量泛型、方法类型/常量泛型及参数/返回位置 `impl Trait` | AC-01 |
| 基准 | 第 12.4 节基准脚本 | AC-09 |
| 文档一致性检查 | 公共 API 无元数据/拦截器/安全机制接口的编译期断言（`compile_fail` doctest 或 API 快照） | AC-10/12 |

### 14.2 集成测试基础设施

- 测试使用回环 TCP 地址（`127.0.0.1:0`），无外部网络；每个测试分配独立临时端口。
- IPC 集成测试使用真实 iceoryx2 服务，测试命名空间使用独立随机前缀（避免并发测试/残留服务冲突），并在测试结束验证服务与共享内存资源已清理；不支持 iceoryx2 的平台或关闭 `ipc` feature 时，IPC 相关测试通过 `cfg` 跳过，自动选择测试覆盖"无 IPC 能力 → 仅 TCP"路径。
- 异步测试使用 `#[tokio::test]`；确定性单元测试可用 `tokio::time::pause` 虚拟时间，集成/超时类测试统一使用明确上限的 `tokio::time::timeout` 或事件通知等待，禁止无上限 sleep。
- 流式背压测试：设置较小的 `stream_recv_window`、`conn_recv_window` 与 `max_message_size`，验证发送方在信用耗尽时（业务 `send().await`）挂起、接收方消费并发出 `WINDOW_UPDATE` 后继续，断言无消息丢失与内存不增长；并验证一个未被消费的逻辑流不会阻塞同连接上其他逻辑流（在连接窗口未耗尽前提下）。
- 流控回收测试：构造多条填充连接窗口的逻辑流，在接收缓冲未消费、读取中途取消、服务端提前返回错误、流被 `STREAM_RESET` 以及重置流后迟到 `STREAM_DATA` 到达等场景下，断言连接级信用通过 `WINDOW_UPDATE(0)` 归还到初始可用额度，后续新调用可正常发送（无永久泄漏/死锁）。
- 配置边界测试：窗口/流上限/`max_mux_frame_payload`/`max_message_size`/`max_status_detail_size` 的默认值与越界配置报错；前导中拒绝原因（版本不支持/参数非法/协议错误）到客户端 `RpcError` 的映射。

### 14.3 CI 门禁（对应 PRD 6.4）

```
python3 scripts/check_docs.py
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps
cargo test --all-features
cargo test --no-default-features           # 无 macros/ipc：仅 TCP、手写分发路径
cargo test --no-default-features --features macros  # 有宏无 IPC
cargo test --no-default-features --features ipc     # 有 IPC 无宏
cargo +1.89.0 check --workspace --all-features --all-targets  # MSRV 1.89
cargo deny check && cargo audit
cargo fuzz run frame_decode -- -max_total_time=60   # 定时任务中
cargo fuzz run ipc_envelope_decode -- -max_total_time=60
cargo bench --no-run && cargo bench ...（基准对比门槛）
```

- 固定 stable Rust 工具链版本（`rust-toolchain.toml`）；`Cargo.lock` 提交并锁定 `tokio`、`fh_data` 版本。

---

## 15. 开放问题裁决

PRD 10.2 节七个开放问题（含 PRD v1.2/v1.4 新增项）的设计结论，以及传输层历次变更的补充裁决：

| # | 问题 | 裁决 | 依据 |
|---|---|---|---|
| 1 | 无元数据约束下如何关联客户端/服务端 Span | 在 PREAMBLE 中增加框架私有固定字段 `trace_context`（`trace_id`/`span_id`/`trace_flags`，25 字节），由框架运行时生成并写入 Span 字段（`fh.trace_id`/`fh.span_id`/`fh.parent_span_id`）与 PREAMBLE；`propagate_trace_context=false` 时不注入，服务端 Span 为根 Span | 不引入任何业务可写的通用键值字段，不暴露 API；字段为固定结构，不具备携带业务参数的表达能力（满足 BR-12）；不依赖 `tracing-subscriber` 或外部 OTel 桥接（FR-13.6） |
| 2 | 流式帧边界与流控：显式消息边界还是长度前缀 + 流控 | 调用协议统一为**显式消息边界（流内帧长度前缀）**；TCP 绑定由多路复用层每流/连接窗口信用流控承担背压；IPC 绑定由通道 slot 池的有界样本队列与每调用信用令牌承担背压；不引入消息级流控协议 | 长度前缀提供边界与畸形输入校验（IPC 样本边界进一步天然隔离消息）；TCP 流控与 IPC 通道队列分别满足 BR-03 且状态机可测；基准阶段若发现小消息开销显著仅调整实现（不破坏线格式兼容性） |
| 3 | 性能数字校准 | 第 12.4 节基准体系在 M1 建立，6.1 节数字作为初稿目标；校准结果回填 PRD 并保留历史记录 | 与 PRD M1 里程碑一致 |
| 4 | 单消息大小上限 | MESSAGE 载荷默认 **64 MiB**、可配置上限 `u32::MAX` 字节；STATUS 固定开销最大 522 字节，详情文档默认上限 64 KiB、可配至 `u32::MAX - 522`；FhBin 文档结构上限仍遵循 fh_data 的 4 GiB / 深度 128 | 帧长度字段 u32，按帧类型分别校验避免加法溢出；默认值限制单次分配峰值，大载荷推荐流式多消息；与 AC-11/内存预算一致 |
| 5 | TCP 传输如何承载多条独立 RPC 与独立流控（PRD v1.2） | 在 TCP 之上实现**轻量多路复用层**：22 字节连接前导 + 14 字节固定头 MuxFrame + 逻辑流 ID 空间 + 每流/连接窗口信用流控（含重置/丢弃信用回收与连接级公平性边界）；四种模式流布局保持不变（一元双向逻辑流，流式一对单向逻辑流） | 保留 PRD 核心能力（单连接多并发、独立流取消、不丢消息背压、无界缓冲防护）；不引入 HTTP/2 等重量级协议栈依赖（PRD 6.4.3 依赖最小化） |
| 6 | 传输安全如何在 TCP 上落地（PRD v1.2） | 直接使用**明文 TCP**，不提供 `CryptoConfig`；TLS/加密/鉴权由调用方或部署层（TLS 终止代理、服务网格、VPN、应用层鉴权）承担；IPC 依赖操作系统共享内存权限 | 与 PRD “不内置 TLS、认证与加密”的边界一致；避免此前 QUIC 强制 TLS 1.3 握手带来的匿名模式语义歧义 |
| 7 | 同主机 IPC 与跨主机 TCP 如何统一并自动选择（PRD v1.4） | 调用协议（PREAMBLE/MESSAGE/STATUS/状态码/取消/截止时间）置于传输绑定之上共享；同主机走 iceoryx2 每调用独立通道（有界队列背压、共享内存零拷贝解码）；跨主机走 TCP + 多路复用；选择器按 `EndpointScope`（loopback/本机地址枚举）+ iceoryx2 服务探测自动选择，`TransportMode::{Auto,Tcp,Ipc}` 显式覆盖，IPC 不可用按配置回退 TCP 或报错，判定不确定保守走 TCP | 同时满足同主机低延迟零拷贝与跨主机可达性；IPC 通道隔离天然避免 TCP 连接级窗口公平性问题；纯逻辑选择器可单测全部环境矩阵；`ipc` 可选 feature 保证平台兼容（6.10、8.4–8.6） |

**传输层变更说明（PRD v1.2）**：传输层已由 QUIC（quinn）整体切换为 TCP + 框架内置轻量多路复用层。原先为适配 QUIC 强制 TLS 1.3 握手而设计的 `CryptoConfig::Anonymous` 匿名自签证书方案随之移除：TCP 无传输层加密强制要求，默认即真正的明文 TCP，安全声明更简单直接。需要明确的代价：TCP 网络层丢包会导致同一连接上的所有逻辑流在传输层发生队头阻塞（不同于 QUIC 的每流独立丢包恢复），这是 TCP 的固有限制；逻辑流层的窗口流控仍保证应用层慢流不会无界占用缓冲；连接窗口充足时慢流不阻塞其他流，连接窗口耗尽时形成连接级背压（见 6.9.2），重置/丢弃会立即归还连接信用而不泄漏。**同主机场景**默认通过 iceoryx2 共享内存 IPC 规避内核网络栈与上述连接级共享窗口问题（逻辑按调用隔离、物理 slot 池复用）；跨主机仍为 TCP。若未来需要多连接分摊队头阻塞，可在客户端连接池内按调用哈希扩展多条 TCP 连接，不影响线格式。

---

## 16. 需求追溯矩阵

| PRD 需求 | 设计章节 |
|---|---|
| FR-01 服务 Trait 定义 | 4.1、4.2、4.3、4.4 |
| FR-02 宏辅助与路由注册 | 4.2、4.3 |
| FR-03 四种调用模式 | 4.1、4.5、6.7、6.8、7.3 |
| FR-04 自适应双传输（iceoryx2 IPC / TCP） | 6.2、6.3、6.7、6.9、6.10、7.1、7.2、8.1–8.6 |
| FR-05 fh_data / FhBin 编解码 | 5.1、5.2、5.3、6.10.3 |
| FR-06 序列化扩展点 | 5.4 |
| FR-07 调用状态码 | 3.1、3.2、3.3、6.5 |
| FR-08 截止时间与取消 | 6.3、6.6、9.1、9.2 |
| FR-09 并发与流控 | 6.9、6.10.3、8.2、8.4、9.3 |
| FR-10 端点与多连接管理 | 10.1、10.3、10.4 |
| FR-11 负载均衡策略 | 10.2、10.3 |
| FR-12 服务发现与地址解析 | 10.1 |
| FR-13 tracing 原生集成 | 11.1、11.2、11.3 |
| FR-14 基础指标 | 11.4 |
| FR-15 调用级重试与等待就绪 | 10.5、9.2、11.1 |
| FR-16 可选载荷压缩（gzip/zstd） | 6.11、10.6 |
| 5.8 明确不包含的能力 | 1、3.2、5.4、8.3、8.6、11.3、13.3 |
| NFR 性能 6.1 | 12.1、12.2、12.4 |
| NFR 安全鲁棒性 6.2 | 13.1、13.2、13.3 |
| NFR 兼容性 6.3 | 6.1、6.3、8.1、8.6、14.3 |
| NFR 工程要求 6.4 | 2.4、14.1、14.3、17 |
| BR-01～BR-15 | 全文；关键落点：BR-02→6.7，BR-03→6.1/6.9/12.3，BR-04/05→5.1/5.2，BR-06→3.2/6.5，BR-07/08→9.1/9.2/6.6，BR-09→6.7/8.2/10.4，BR-10→10.2/10.3，BR-11/12→11.3，BR-13→8.3，BR-14→6.2/6.3，BR-15→8.5/11.1 |

---

## 17. 里程碑与模块对应

| 阶段 | 交付内容 | 涉及模块 |
|---|---|---|
| M0 | 服务契约与内部协议设计定稿：trait 签名与流式类型参数、连接前导/MuxFrame/流内帧布局、窗口流控与错误码；形成 DESIGN 正式版（**不含源码与测试**） | 文档与已评审的 DESIGN/PRD（已完成） |
| M1 | 工程骨架与单元测试（`proto/`、`message/`、`mux/`、`transport/ipc/envelope.rs` 信封编解码）；传输抽象与选择器（含单测矩阵）；一元调用闭环（手写分发 + 宏生成）、TCP 连接前导与多路复用基础逻辑流、iceoryx2 IPC 基础通道、自动选择/回退、编解码、基准脚本建立与数字校准 | `proto/`、`message/`、`mux/`、`transport/ipc/`、`transport/selector.rs`、`fh_rpc_macros`、`server/`、`client/call.rs`、`transport/`、`benches/` |
| M2 | 三种流式调用（TCP 与 IPC 双传输语义等价矩阵）、响应流 `call_id` 关联、TCP 每流/连接窗口流控与 `WINDOW_UPDATE`、重置/丢弃信用回收、IPC 每调用通道有界队列背压、提前结束与取消语义 | `message/stream.rs`、`mux/stream.rs`、`mux/flow.rs`、`transport/ipc/client.rs`、`transport/ipc/server.rs`、`server/conn.rs`、`server/call.rs`、`client/call.rs` |
| M3 | 状态码完整映射、截止时间传播（双传输）、拒绝路径、连接池/通道池、IPC 对端退出与遗留通道清理、重连退避、panic 兜底 | `error.rs`、`cancel.rs`、`server/exec.rs`、`client/endpoint.rs`、`client/mod.rs`、`transport/ipc/` |
| M4 | Resolver、RoundRobin/Random、被动+主动健康检查（跨传输、按端点选择结果）；多后端同主机/跨主机混合选择与回退验证 | `client/resolver.rs`、`client/lb.rs`、`client/health.rs`、`transport/selector.rs` |
| M5 | Span/事件完整化、`EventLevel` 控制、`fh.trace_id`/`fh.parent_span_id` 字段关联 | `trace.rs`、运行时各调用点 |
| M6 | 模糊测试（含 IPC 信封）、TCP/IPC 双传输基准门禁与性能调优（分配与热路径）、平台/feature 构建矩阵、README/PRD/DESIGN 一致性收尾 | 全仓库、`tests/`、`fuzz/`、`benches/`、CI 配置 |

> 实现状态（v1.4）：M1～M6 已按上表交付代码、测试、模糊测试目标、基准与示例；基准实测与偏差见 [`BENCHMARKS.md`](BENCHMARKS.md)。

> 本文档与 PRD 同为需求基线的一部分：实现中发现设计偏差时，应先修订本文档与 PRD 并记录于 CHANGELOG，再修改代码。

---

## 18. 阶段 D 生态扩展（可选，不改变核心边界）

- **只读内省**：`fh_rpc::introspect` 导出 `MethodInfo { service, name, route, mode }`、`ServiceInfo { name, status, methods }`、`ServerDiagnostics { services, active_connections, active_calls, shutdown }`、`EndpointDiagnostics { address, transport, scope, healthy, service_status }`；分别由 `Server::services`/`Server::diagnostics` 与 `Client::diagnostics` 生成快照。仅读取注册表与端点健康摘要，不包含连接/缓冲区/Preamble/TraceContext 字段，不提供元数据通道或网络 reflection RPC。
- **方法级宏属性**：`#[fh_rpc(idempotent)]`（仅一元方法）、`#[fh_rpc(default_deadline_ms = N)]`（N≥1）、`#[fh_rpc(compression = "gzip"|"zstd"|"none")]`。宏解析并剥离这些属性，在生成客户端 `_with` 方法中：未设置 deadline 时填入默认截止时间；设置 `CallOptions::with_idempotent(true)`；压缩策略设置 `CallOptions.compression` 偏好，`ClientInner::check_compression_preference` 要求连接配置 `MuxConfig::compression` 已启用、算法一致且对应 feature 已编译，否则返回 `Unimplemented`。非法属性/取值/流式幂等为编译错误；trybuild 正反例与 doctest 覆盖。
- **可选扩展 crate**：`fh_rpc_ext`（独立 workspace）实现断路器（失败率窗口/连续失败阈值、Open→HalfOpen 受限探测、RAII 结果记录）、`ConcurrencyLimiter`、`RateLimiter`、`RetryBudget` 与 `ResilientClient`（清除内部重试标记后统一执行重试循环：`RetryPolicy` 策略重试要求幂等标记与策略；`wait_for_ready` 除一元幂等外也可对无策略的非幂等 pre-send `Unavailable` 重试，联动预算/截止时间/取消）；`fh_rpc_typed`（独立 workspace）提供 `Typed<T>`（与 `Serde<T>` 编码逐字节一致，`to_docbuf`/`from_docbuf` 透明互转），核心不增加依赖。
- **可观测性范例**：`examples/metrics.rs` 通过 tracing Layer 统计 `call.end`/`call.error`/`transport.selected` 与 Span `rpc.transport` 并输出 Prometheus 文本；OTel 通过应用侧 `tracing-opentelemetry` 桥接（不进入核心依赖）；不新增核心指标 API。

---

## 19. 阶段 E 稳定化与发布（1.0.0-rc.1）

- **长稳与故障注入（WP-E1）**：`tests/stage_e.rs` 覆盖 TCP 连接反复建立/关闭资源回收、慢消费者流控背压与恢复无丢失、半开连接保活超时与部分前导超时关闭、随机交错取消/超时请求、IPC 通道槽位池取消/超时交错、`max_inbox_publishers=1` 边界返回 `Unavailable(ExceedsMaxSupportedPublishers)` 并在释放后恢复；`tests/fault_injection.rs` 通过子进程 `SIGKILL` 覆盖服务端流中断（客户端流收到 `Unavailable`、后续调用不挂起）与客户端崩溃（服务端取消调用、释放连接许可、继续服务）；`mux/flow.rs` 与 `transport/ipc/mod.rs` 增加确定性种子随机交错属性测试；`examples/soak.rs` 提供可配置长稳探测。
- **API 稳定与发布（WP-E2）**：`scripts/api_snapshot.py` 通过 rustdoc JSON 生成/校验 `api/fh_rpc.api` 与 `api/fh_rpc_macros.api`；`docs/RELEASE.md` 定义 SemVer、弃用策略、发布检查清单与迁移指南；`tests/readme_quickstart.rs` + `examples/quickstart.rs` 校验 README 快速开始；示例覆盖四种模式/取消、负载均衡、双传输自动选择、重试、typed、观测与横切包装；`scripts/package_rc.sh` 在 `fh_data` 本地路径依赖约束下生成 1.0.0-rc.1 源码发布包；`fh_rpc_macros` 可独立 `cargo publish --dry-run`。
- **工程与文档自动化（WP-E3）**：CI 矩阵含 Ubuntu/macOS、feature 组合、可选扩展 crate、API 快照、docs 版本、`cargo-deny`/`audit`、rustdoc、MSRV 1.89、fuzz smoke、bench gate 与新增 `coverage` 作业（cargo-llvm-cov，基线行 77.44%/函数 77.05%/区域 76.74%，见 `docs/COVERAGE.md`）；Windows 平台评估记录；`docs/DEPLOYMENT.md` 补充 IPC `/dev/shm`/用户与命名空间隔离、容器部署与明文 TCP 外围防护（不内置 TLS）。
- **1.0 发布候选（WP-E4）**：workspace 版本升至 `1.0.0-rc.1`，CHANGELOG 归档折叠开发期逐轮记录，新增 `docs/release/RELEASE_NOTES_1.0.0-rc.1.md` 与发布公告草稿，打 tag `v1.0.0-rc.1`。
