# fh_rpc 产品需求文档（PRD）

| 项 | 内容 |
|---|---|
| 文档名称 | fh_rpc —— 基于 iceoryx2 IPC / TCP 自适应传输与 fh_data 的无 IDL 纯 Rust RPC 框架产品需求文档 |
| 产品/库名称 | **fh_rpc**（crate 名建议：`fh_rpc`） |
| 文档版本 | v1.32 |
| 状态 | 草案（已实现同步） |
| 日期 | 2026-12-18 |
| 关联文档 | `README.md`、`docs/DESIGN.md`（v1.31）、`docs/BENCHMARKS.md`、`CHANGELOG.md` |
| 核心定位 | 纯 Rust 的远程过程调用框架：无 IDL、无 schema、同主机 iceoryx2 IPC / 跨主机 TCP 自适应传输、原生 tracing |
| 实现语言 | Rust |
| 传输层 | 同主机：iceoryx2（共享内存 IPC）；跨主机：TCP（tokio）+ 框架内置轻量多路复用层；默认自动识别并选择 |
| 序列化 | fh_data / FhBin v2 |

### 修订记录

| 版本 | 日期 | 变更说明 |
|---|---|---|
| v1.0 | 2026-12-16 | 首版 PRD：以 gRPC 核心功能为参照，定义 fh_rpc 的定位、六项核心差异、功能需求、非功能需求与验收标准。 |
| v1.1 | 2026-12-16 | 同步 DESIGN v1.0 裁决结果：明确默认传输模式的 QUIC/TLS 1.3 实现语义（FR-04.5）、新增单消息大小上限需求（FR-05.6）、补充链路关联方式（FR-13.2），并记录 10.2 节开放问题的裁决结论。 |
| v1.2 | 2026-12-16 | 传输层由 QUIC（quinn）改为 TCP + 框架内置轻量多路复用层：重写 FR-04、更新术语/架构/差异对照/行为规格/风险与开放问题裁决，同步移除 QUIC 强制 TLS 握手的匿名模式说明（默认明文 TCP）。 |
| v1.3 | 2026-12-16 | 文档审阅修正：流式方法类型参数化（`RequestStream<Req>`/`ResponseSink<Resp>`）、修正 `RpcError` 堆分配口径、明确“背压下互不阻塞”以连接窗口充足为前提、更新 tracing 链路关联与依赖表述、修正指标与状态码相关表述。 |
| v1.4 | 2026-12-16 | 传输层改为双传输自适应架构：同主机进程间通信使用 iceoryx2 共享内存 IPC，跨主机使用 TCP + 多路复用，默认自动识别通信环境并选择传输方式（支持显式配置覆盖与 IPC→TCP 回退）。重写 FR-04，新增 BR-15 与 AC-13，同步更新术语、架构、配置、依赖、风险、开放问题与里程碑。 |
| v1.5 | 2026-12-16 | M1/M6 基准校准同步：新增 `docs/BENCHMARKS.md` 记录环境、复现命令、实测与偏差；更新 6.1 节校准说明与 10.2 节开放问题 3 状态；与 DESIGN v1.4 实现细节同步（版本交叉引用一致）。 |
| v1.6 | 2026-12-17 | 性能优化与 IPC 池化同步：6.1 节校准说明更新为 v1.6 实测（一元延迟与并发吞吐达标、大消息流式达标，小消息流式/单连接顺序吞吐偏差记录于 `BENCHMARKS.md` 并新增 `alloc_probe` 内存/分配口径）；澄清 IPC 为逻辑按调用隔离、物理 channel slot 池复用（BR-02/BR-09、开放问题 2/7 措辞同步）；更新与 DESIGN v1.5 的版本交叉引用。 |
| v1.7 | 2026-12-17 | 优化二轮同步：新增流式批量发送 API（`ResponseSink::send_batch`、`ClientStreamCall::send_batch`、`BidiCall::send_batch`、`RequestSink::send_batch`）需求；新增 `IpcConfig.max_inbox_publishers`（默认 48，1..=256）以约束 IPC 发现订阅连接表内存；6.1 节更新最新口径（TCP 并发吞吐 ≥100k/s、IPC 顺序吞吐 ≥90k/s、IPC 空闲端点 232 KB、TCP/IPC 每调用总分配 13.2/19.1 次均达阶段目标；单连接顺序 TCP 吞吐与小消息批量 TCP 偏差保留说明）；与 DESIGN v1.6 交叉引用一致。 |
| v1.8 | 2026-12-17 | 优化三轮同步：新增预编码流式帧批量 API（`encode_frame`/`send_encoded_batch`）；新增 `IpcConfig.max_borrowed_samples`（默认 8，1..=4096）约束每通道借用样本与活跃 slot 内存；6.1 节更新最新口径（TCP 顺序 32 µs / 32 并发 ~100k/s，IPC 顺序 13.6 µs / ~74k/s、32 并发 ~183k/s；TCP 服务端流预编码 558 MiB/s、客户端流批量 550 MiB/s、预编码 628 MiB/s 达到 500 MB/s 线；IPC 流式 0.77–4.64 GiB/s；空闲内存 TCP ~13.8 KB / IPC ~232 KB，IPC 活跃 slot ~3.38 MB，空闲 CPU ~0.66%，每调用总分配 TCP 12.2 / IPC 11.0 次）；与 DESIGN v1.7 交叉引用一致。 |
| v1.9 | 2026-12-17 | 优化第 4–6 轮同步：TCP 大帧/响应改为零拷贝分段写入（`STREAM_DATA` 分散写与 16 帧 `try_write_vectored` 快路径，减少大载荷复制与批量分片确认）并复用批量编码 scratch；IPC 小帧分段在栈上组装（避免每帧堆分配与逐字节闭包）；`IpcConfig.max_borrowed_samples` 默认由 8 调整为 16（活跃 slot 内存 ~3.44 MB 仍 <4 MiB，IPC 服务端流吞吐恢复至 ~0.7–1.5 GiB/s）；6.1 节更新最新口径（TCP 服务端流 `send_batch` 484 MiB/s ≈508 MB/s 达标，预编码 ~556 MiB/s；TCP 8×16 KiB ~1.30 GiB/s、8×64 KiB ~2.51 GiB/s；IPC 流式 ~0.68–4.52 GiB/s；每调用总分配保持 TCP 12.2 / IPC 11.0）；与 DESIGN v1.8 交叉引用一致。 |
| v1.10 | 2026-12-17 | 优化第 7–9 轮同步：TCP 流控唤醒改为按流登记 `Waker` 并在读任务批末定向唤醒（避免连接级 `notify_waiters` 抖动），32 并发一元吞吐提升至 ~105k 次/秒；IPC 服务端每调用 `ServerCallControl` 改为按 slot 复用 Arc（取消/超时调用标记槽位不可复用以避免旧管线误消费新调用前言，修复槽位复用竞态），每调用总分配由 IPC 11.0 降至 ~10.0；`bench_gate.py` 默认 3 次重复取中位数并对 <100 µs 指标使用 25% 噪声容差（其余 15%）；6.1 节更新 3 次中位数口径；与 DESIGN v1.9 交叉引用一致。 |
| v1.11 | 2026-12-17 | 单帧编码快路径与多进程验证同步：TCP 消息发送新增单 `MuxFrame` 编码帧快路径（≤2 KiB 线长栈内组装，单块大载荷用 2 个 `IoSlice` 零拷贝 `try_write_vectored`，信用预留/失败回退退款），替代每消息帧 `Vec` 分配与双重复制；新增独立子进程 IPC 崩溃清理测试；3 次中位数门禁下 TCP 一元 ~31.7 µs / ~106k 并发，TCP 服务端流逐消息 ~271 MiB/s、`send_batch` ~491 MiB/s（~514 MB/s），客户端流预编码 ~640 MiB/s；与 DESIGN v1.10 交叉引用一致。 |
| v1.12 | 2026-12-17 | 内置字符串/字节编码快路径同步：`String`/`str`/`Vec<u8>`/`[u8]` 的 `Encode` 改用 fh_data 借用源构造（`DocBuilder::with_source` + `bytes_borrowed`/`str_borrowed`）并预保留输出缓冲容量，消除 builder 复制与多次 `Vec` 扩容；3 次中位数下 TCP 客户端流 8×4 KiB 逐消息 ~490 MiB/s（~514 MB/s，达标）、服务端流逐消息 ~294 MiB/s、`send_batch` ~509 MiB/s，IPC 服务端流 32×1 KiB ~967 MiB/s、客户端流 ~1.27–1.83 GiB/s；与 DESIGN v1.11 交叉引用一致。 |
| v1.13 | 2026-12-17 | TCP 直写就绪探测与部分写回归同步：`fast_write_wire`/`fast_write_encoded_frame`/`fast_write_frame_refs` 优先直接 `try_write`/`try_write_vectored`，仅在 `WouldBlock` 时等待 `writable()` 后重试，减少连续小消息写入的异步就绪检查开销；新增长消息 + 4 KiB 发送缓冲的 `tcp_small_send_buffer_partial_writes_roundtrip` 测试覆盖部分写回退与顺序正确性；3 次中位数下 TCP 一元 ~31.7 µs / 32 并发 ~107k 次/秒，客户端流 8×4 KiB 逐消息 ~502 MiB/s（~526 MB/s）、服务端流逐消息 ~299 MiB/s、`send_batch` ~515 MiB/s，IPC 服务端流 32×1 KiB ~1.27 GiB/s、8×16 KiB ~5.41 GiB/s、客户端流 8×64 KiB ~5.33 GiB/s；与 DESIGN v1.12 交叉引用一致。 |
| v1.14 | 2026-12-17 | 内置标量直编与热路径减法同步：`String`/`str`/`Vec<u8>`/`[u8]`/整数/布尔/`f64` 的 `Encode` 直接手写 FhBin v2 头与标量记录（无 `DocBuilder` 中间节点分配与复制），新增逐字节一致性单元测试；TCP 单帧快路径统一走 `try_write_vectored` 去掉小帧 2 KiB 栈缓冲拷贝，`MuxConn` 增加原子 `closed_flag` 免去热路径关闭检查互斥锁；3 次中位数下 TCP 32 并发一元吞吐 ~116k 次/秒（达 115–120k 目标）、服务端流逐消息 ~318 MiB/s、`send_batch` ~560 MiB/s，客户端流逐消息 ~524 MiB/s，IPC 客户端流 8×64 KiB ~7.2 GiB/s、服务端流 8×16 KiB ~5.6 GiB/s；与 DESIGN v1.13 交叉引用一致。 |
| v1.15 | 2026-12-17 | 内置标量快速解码同步：`String`/`Vec<u8>`/整数/布尔/`f64` 的 `Decode`/`DecodeOwned` 增加 FhBin v2 标量记录直接解析快路径（规范 varint/UTF-8/长度精确校验），非标量或任何异常自动回退 `fh_data` 解码以保持错误语义；3 次中位数下 TCP 一元 ~31.3 µs、32 并发 ~119k 次/秒，服务端流逐消息 ~320 MiB/s（~335 MB/s）、`send_batch` ~572 MiB/s，客户端流 8×4 KiB 逐消息 ~527 MiB/s，IPC 服务端流 8×16 KiB ~6.25 GiB/s、客户端流 8×64 KiB ~7.87 GiB/s；与 DESIGN v1.14 交叉引用一致。 |
| v1.16 | 2026-12-17 | 第 10–12 轮优化同步：TCP 流打开合并为单次状态临界区、分散写上限扩展至 32 帧；IPC 客户端仅在对空闲槽位（闲置 >200 ms）复用前执行 `Node::try_cleanup_dead_nodes` 并清理 inbox 发布者缓存（避免热路径清理开销），独立子进程 SIGKILL 后后续调用稳定在 ~0.3 s 内映射 `Unavailable`；补充畸形标量解码回退测试；3 次中位数下 TCP 一元 ~31.2 µs / 32 并发 ~120k 次/秒、服务端流逐消息 ~324 MiB/s、`send_batch` ~580 MiB/s、客户端流 8×4 KiB 逐消息 ~529 MiB/s，IPC 服务端流 ~1.2–1.4 GiB/s（8×16 KiB ~4.66 GiB/s）、客户端流 8×64 KiB ~7.20 GiB/s；与 DESIGN v1.15 交叉引用一致。 |
| v1.17 | 2026-12-17 | 评审修复同步：标量快速解码拒绝非规范 FhBin 编码（短长度必须短标签、fixint 范围必须 fixint）并修正 fixint 快速范围为 `0x49..=0xe8`；TCP 分散写部分写在 >128 KiB 批次下只发送剩余字节避免重复；IPC 客户端在丢弃过期/关闭/失效槽位及检出返回 None 时触发死节点清理与 inbox 缓存清理（空闲阈值 25 ms），跨进程崩溃测试改为确定性测试时钟并严格断言 `Unavailable`；门禁延迟/吞吐容差分离（吞吐 25% 相对容差，8 µs 抖动仅用于 1–100 µs 延迟且封顶 40%）；同步 CHANGELOG/README/CLAUDE/DESIGN 版本交叉引用与 32 帧分散写描述；与 DESIGN v1.16 交叉引用一致。 |
| v1.18 | 2026-12-17 | 全量评审修复同步：TCP 接收缓冲与流内帧重组以声明的流/连接窗口为硬上限（单个流内帧超出窗口返回 `ResourceExhausted`）；发送信用以 RAII 守卫预留/提交/退款，取消与重置控制/信用归还取消安全；修复客户端 Drop/close/resolve 挂起流清理、服务端模式不匹配校验与截止时间优先级、未知 reset 码映射 `Unknown` 并保留原始码值；IPC 增加信用上限钳制、控制同步重试、发布者活性检测、未知信封版本 `Unimplemented` 与 PREAMBLE 错误发送 `CANCEL`；隐藏 `Preamble`/`TraceContext` 公共导出；整数与 serde 数值范围校验拒绝截断；宏支持显式方法生命周期并严格校验属性与 `register_fn`；tracing ERROR 事件在 INFO Span 关闭时仍输出；批量发送按 ≤1 MiB 线上字节分片刷新避免无界物化；门禁增加 PRD 绝对目标、编解码相对 80% 基线与缺失/损坏基线判定并在 PR 运行；与 DESIGN v1.17 交叉引用一致。 |
| v1.19 | 2026-12-17 | 二次全量评审修复同步：半窗口流控在等待下一 chunk 前强制刷出已消费信用，消除合法大帧死锁；请求流 reset/REFUSED 唤醒流式等待者并映射 `ResourceExhausted`；畸形响应前导仅影响可识别的等待者/连接协议错误；TCP 终态 STATUS 发送受截止时间/500 ms 超时约束，GOAWAY 冲刷有界，部分写任务与 open-stream 取消安全（OPEN 提交标记），重置清理重组缓冲；IPC 预编码帧/STATUS 受 `sample_payload_limit` 约束，配置下限提升至 522 字节，错误路径标记 slot 不可复用并发送 CANCEL，对端消失增加启动宽限期与地址感知命名空间/slot 键，控制消息未知版本映射 Unimplemented，拒绝路径排队并有界排空，活动中流不受 slot 空闲超时影响；健康探测失败不产生 `call.error`，serde map key/unit/enum 形态与 `()` 规范空对象+旧空载荷兼容；宏接收者校验与 raw 标识符修复；门禁禁止成功后自动覆盖基线、并发延迟阈值修正、Linux CPU 采样精度改进；与 DESIGN v1.18 交叉引用一致。 |
| v1.20 | 2026-12-17 | 第三轮全量评审修复同步：TCP 读任务控制帧响应改非阻塞入队并在转交流前唤醒数据 waker，消除队列满背压死锁；服务端终态 STATUS 失败/超时后自动 reset/abort 且 Done Span 以实际 terminal_sent 判定成功；服务端早退/拒绝释放入站流发送 `STOP_SENDING`；流式 `finish` 在请求流保持 reset 可观测性并容忍对端 `STOP_SENDING`；IPC 信用/接收队列在空闲时冲刷挂起信用解决两端容量不一致死锁，请求队列拒绝等待有界且随关闭退出；客户端流式 IPC 失败收敛 slot/transport 缓存并区分远端与传输 `Unavailable`；Macro raw 方法路由与 `ServerMessage::Owned` 映射、`&self` 校验；基准门禁强化损坏 baseline、并发延迟阈值、PR 基线策略，codec 增加实际消息路径基准；宏生成 unary 调用改为传输成功后在解码完成时再结束调用状态/Span；集成/协议/宏测试统一加入 30 秒外层超时；文档与实现同步。 |
| v1.21 | 2026-12-17 | 第四轮全量评审修复同步：TCP 服务端 `release` 仅对入站单向请求流发送 `STOP_SENDING`，客户端 `finish`/响应等待容忍对端 `STOP_SENDING` 并保留远端 STATUS；`wait_reset` 覆盖 STOP_SENDING/本地 reset 且首个 reset 码生效，重复 `STREAM_RESET` 不覆盖；TCP 响应解码失败不再记录成功 Span，响应流在 PREAMBLE 前结束/失败时唤醒或按连接协议错误关闭；GOAWAY 仅统计已接受入站流、单调不增、原子快照并在立即关闭前有界刷新；DATA-after-FIN 在归还信用前校验连接窗口；并发 `finish` 以提交标记 + 通知避免 FIN 丢失；`open_stream_with_frames` 早于信用等待释放 open 锁；小 STREAM_DATA 复制到紧凑连接 slab 限制共享读缓冲放大；控制帧溢出改为有界 FIFO 队列 + 单冲刷任务；连接 reader/writer/keepalive 任务增加 panic 兜底关闭；读任务不再 await 入站流 channel；连接/握手/IPC 超时配置上限 24h 并做 `checked_add` 校验；IPC `channel_queue_capacity` 两端按服务上限协商为 min(local, peer)；服务端未知控制版本映射 `Unimplemented` 且终态 STATUS 不被 FIN 超时回滚；IPC 控制队列有界有序、拒绝等待改用异步信号量 + 关闭通知、响应前导版本/模式映射对齐 TCP、非 OK STATUS 与非终止尾部样本检查、本地错误不失效端点缓存、deadline 取消码不被覆盖；TCP 响应 PREAMBLE 校验期望调用模式；服务端终态后拒绝继续发送 MESSAGE/额外 unary 消息并保留编码 `ResourceExhausted`；宏自定义生命周期 `ServerMessage::Owned` 省略生命周期参数；门禁要求当前指标与基线键集合一致且字段合法（codec 仅时间合法），测试移除固定 sleep/轮询并新增加容错/早期响应/终态/生命周期/超时越界回归测试。 对应 DESIGN v1.20。 |
| v1.22 | 2026-12-17 | 阶段 B（gRPC 能力 Tier-1）同步：补齐 gRPC 1–16 全部标准状态码（AlreadyExists/PermissionDenied/FailedPrecondition/Aborted/OutOfRange/DataLoss/Unauthenticated）；新增调用级重试 `RetryPolicy`（最大尝试次数、指数退避+抖动、可重试状态码白名单、总预算）与 `CallOptions` 幂等/`wait_for_ready` 选项，仅一元幂等调用重试，Span 记录 `rpc.attempts` 与最终状态，对冲暂不默认启用；负载均衡新增 `PickFirst`、`ConsistentHash`、`LocalityAware` 与 `OutlierEjection`（连续失败指数冷却恢复），新增 feature `dns-resolver` 的 `DnsResolver`；健康检查新增按服务 `ServingStatus`（`__fh_rpc/health/<service>`，保留 `__fh_rpc/health`），优雅关闭先置 `NotServing` 再排空并使 LB 过滤非 Serving 端点；新增可选 TCP 载荷压缩（feature `compression-gzip`/`compression-zstd`，默认关闭，连接前导能力协商，仅压缩 MESSAGE/STATUS，失败/超限明确报错，IPC 默认不启用）。对应 DESIGN v1.21。 |
| v1.23 | 2026-12-17 | 阶段 C（性能对标与优化）同步：新增 tonic 0.12 同机对照 harness（`benchmarks/tonic_compare`，独立 workspace，不进入核心依赖/CI）与 `BENCHMARKS.md §4.7` 结论（fh_rpc TCP 顺序 ~31.7 µs vs tonic ~65.5 µs、32 并发 ~104k vs ~83k/s）；流式吞吐验收经评审明确以 `send_batch`/`send_encoded_batch` 批量口径为准（逐消息 `send` 偏差保留说明）；TCP 顺序单连接吞吐保留既有显式 waiver；TCP 客户端/服务端热路径采用惰性 deadline timer 避免就绪路径注册 Tokio timer；IPC 空闲轮询采用分层退避（控制循环上限 256 ms、接受循环上限 128/32 ms），空闲 CPU 降至 0.00%（≤0.2% 目标）；`IpcConfig.max_inbox_publishers` 默认 48→32 使空闲 IPC 端点降至 ~170.9 KB（≤200 KB 目标，<256 KB 硬预算）；活跃 slot≤3 MB 与每调用分配 TCP≤10–11/IPC≤8–9 目标尚未达成并记录于 `BENCHMARKS.md §3.6`；`bench_gate.py` 支持按平台标签基线（`benchmarks/baselines/darwin-arm64.json`、`linux-x86_64.json` 及环境快照模板）与 PR `--soft` 相对回归告警，CI 按平台缓存基线并保留绝对目标/预算硬门禁。对应 DESIGN v1.22。 |
| v1.24 | 2026-12-17 | 阶段 D（生态与体验）同步：新增可选独立 crate `fh_rpc_ext`（断路器失败率/连续失败阈值、半开探测、并发/速率限制、全局重试预算与 `ResilientClient` 重试联动；不修改核心 API）与 `fh_rpc_typed`（基于 serde/fh_data FhBin v2 的 `Typed<T>` 强类型消息，嵌套结构/枚举/Option 往返与 `DocBuf` 透明互转（复用 FhBin 字节，非零分配））；新增核心只读内省 `Server::services`/`Server::diagnostics` 与 `Client::diagnostics`（仅注册/端点摘要，不暴露 Preamble/TraceContext/私有字段、无元数据通道）；新增 OTel/Prometheus 指标导出、内省与横切包装 cookbook 示例及 `docs/COOKBOOK.md`；`#[fh_rpc::service]` 新增方法级 `idempotent`/`default_deadline_ms`/`compression` 属性并补齐 trybuild 正反例与 doctest 编译校验。核心公共边界不变（无元数据/拦截器/TLS/鉴权/IDL）。对应 DESIGN v1.23。 |
| v1.25 | 2026-12-17 | 阶段 E（1.0 稳定化与可靠性加固）同步：1.0.0-rc.1 版本与 tag；故障注入矩阵（服务端流中 SIGKILL、客户端进程崩溃、半开连接、慢消费者背压恢复、IPC 槽位复用取消/超时交错、`max_inbox_publishers` 边界、随机交错信用/slot 池属性测试）与长稳示例 `examples/soak.rs`；只读公共 API 快照锁 `api/*.api` 与 `scripts/api_snapshot.py`、SemVer/弃用策略、发布检查清单（`docs/RELEASE.md`）、覆盖率基线与 CI 作业（`docs/COVERAGE.md`，行 76.92%）及 IPC 共享内存权限隔离部署说明（`docs/DEPLOYMENT.md`，不含 TLS 方案）；Windows 评估记录；新增 `quickstart`/`retry_and_transport` 示例与 README 快速开始编译校验测试；核心公共 API 边界、线协议与依赖清单不变；`fh_data` 本地路径+版本依赖约束下提供 1.0.0-rc.1 源码发布包脚本与宏 crate 独立打包。对应 DESIGN v1.24。 |
| v1.26 | 2026-12-17 | 第五轮全量评审 19 项整改同步：修复一元大请求（>流窗口）服务端早退时的双向流死锁与 STOP_SENDING 接收中断；协议版本升至 2 显式版本化压缩能力；解压受接收窗口约束且移出全局锁、zstd 窗口限制；IPC 低借用上限、COMPRESSED 标志拒绝、控制码全空间与迟到样本忽略；重试/wait_for_ready 默认截止时间与预算/幂等/来源校验、本地错误不计端点失败；OutlierEjection 过滤应用错误并半开单探针；流式结果观测与 wait_for_ready；resolver 截止时间/取消、端点退役与连接自动关闭、诊断作用域与健康缓存修正、关闭 active_calls 门控；宏生命周期与接收者借用修复；fuzz 入口与 API 快照字段/变体锁；文档/基准/DEV_PLAN 一致性修正与覆盖率 CI 对齐。对应 DESIGN v1.25。 |
| v1.27 | 2026-12-17 | 第六轮全量评审 17 项整改同步：IPC 流式按有效 `max_borrowed_samples` 自适应复制并释放共享内存样本（含服务实际静态配置不一致场景），修正 STATUS 后尾帧检测、early reject/queue=1 信用归还与远端 FIN 感知；响应 PREAMBLE 畸形/类型错误唤醒挂起流式调用；解压输出纳入连接级接收内存预算，zstd 窗口超限归类 `ResourceExhausted`；重试/LB 探针令牌租约、旧结果隔离、端点移除清理、远端响应重置被动失败；默认截止时间校验与流式/流式重试总预算执行、关闭感知等待、选择器本地配置错误不触发重试/剔除；扩展韧性层有界窗口、中性计数、半开探针与令牌预算/限流时钟修正；协议细节集中 reset 映射、响应流 Uni 校验、STATUS 失败兜底、尾帧 RESET 与 STOP_SENDING 修正、健康检查精确跳过、messages_sent 成功计数与 resolver 端点池清理；宏 `'_` 生命周期独立展开；文档、基准、脚本与测试门禁一致性修正。对应 DESIGN v1.26。 |
| v1.28 | 2026-12-17 | 第七轮全量评审 22 项整改同步：IPC 远端 FIN 唤醒请求信用阻塞发送者、server-stream 发送失败保留已入队 STATUS、manual dispatch/queue=1 早退不死锁与拒绝等待队列有界不丢弃、客户端 close 取消在途调用与 handler、端点移除后 in-flight slot 代际校验不复写池；一元调用 drop 释放 LB 半开探针；响应前导前 RESET/未知 call_id 唤醒挂起并以取消历史避免误伤；解压按连接窗口合并线上字节/工作区/输入/实际容量预算；zstd 按结构化错误码归类窗口超限；`reset_code_for_error`/`ProtoError::reset_code`/终态 STATUS 失败映射修正与 backoff 时长校验；扩展韧性层 neutral 释放半开槽、准入前 permit 中性、`record_at` 半开语义、`minimum_calls <= 4096`、重试预算后置扣减、取消/截止优先就绪等待；`LocalityAware` 令牌转发与 `OutlierEjection` 移除端点迟到结果隔离；`STOP_SENDING` 语义文档与 `StreamLifecycle` 修正；宏输入实际生命周期计数与泛型参数顺序；API 快照纳入 doc(hidden) 项、测试端口竞态/墙钟断言/真实 sleep 清理与 CI 扩展 clippy。对应 DESIGN v1.27。 |
| v1.29 | 2026-12-18 | 第八轮全量评审 25 项整改同步：解压 workspace/声明输出与连接内存预算（含读缓冲/线上字节/in-flight）防叠加、严格 gzip/zstd 帧校验与精确窗口错误分类、块大小几何扩容与压缩 fuzz 变上限；响应流 PREAMBLE 前 RESET 隔离与严格响应前导；IPC close/generation/slot 复用竞态、控制错误优先级、拒绝等待队列、early FIN 批量容忍、本地取消保留端点池、一元单消息；Mux 有限批量发送、pre-send 标记与 LB 令牌/墓碑界限；流式 wait_for_ready 仅 pre-send、宏泛型明确拒绝、兼容 API 弃用恢复；扩展韧性层时钟/窗口/中性 drop/速率令牌退还；PREAMBLE 头 flags 归零与 reset 映射统一；文档一致性与测试确定性/去端口竞态修正。对应 DESIGN v1.28。 |
| v1.30 | 2026-12-18 | 第九轮全量评审 19 项整改同步：压缩读预算门控按实际占用/单帧 Mux 头余量计算并采用有界读，消除 64 KiB 最小连接窗口满窗口帧死锁；入站内存检查改用真实流接收缓冲忽略未归还 pending credit；gzip 自解析无分配头 + 48 KiB workspace，zstd workspace 纳入运行时 DCtx/流缓冲并以真实最小 64 KiB 窗口明确 zstd 需更大连接窗口；解压预留动态读取当前线上占用并校验在途 inflight；IPC 控制未知版本错误优先于关闭态、拒绝队列改有界 mpsc + 固定 worker + 去重 + 关闭响应、终态发布前退休请求读取、控制队列满唤醒信用等待者并检查槽位关闭、关闭中断不覆盖真实错误；响应 PREAMBLE 分段 RESET 唤醒与无 PREAMBLE reset 隔离唤醒、迟到 method_name 不误伤连接；流式/非幂等 fallback 发送与 UNARY 未发送响应错误标记 pre-send；嵌套 token-aware LB 令牌映射；多批次信用按批提交并退还未发送余额；初始打开批量改为有界 fallback 不物化巨量帧向量；非法服务端 stream_id 下界校验、去重 Deadline abort 与 ResourceExhausted 映射统一；扩展 RateLimiter 支持 std/tokio 时间戳、RetryBudget 精度/上界、零分配 Cancelled、chronological consecutive、pre-send 本地拒绝退速率令牌；宏拒绝 impl Trait/Trait 泛型；测试代理竞态与弱断言修正；API 快照纳入 deprecation/attrs；CHANGELOG/RELEASE/DESIGN/BENCHMARKS/DEV_PLAN 文档修正。对应 DESIGN v1.29。 |
| v1.31 | 2026-12-18 | 第十轮全量评审 19 项整改同步：压缩控制帧读预算按 14+8 字节余量放行、解压预算原子预留且已交付解压消息不占预算、压缩配置校验按 2×stream_recv_window+workspace（gzip 48 KiB/zstd 128 KiB）拒绝不可用窗口；IPC 早期控制错误/控制消息不丢失且服务端错误优先于取消、有界拒绝 worker 快速检测双订阅者且接受循环非阻塞入队；TCP 响应前导前失败仅隔离最旧挂起调用并记录取消历史、请求流按需 reset、pre-send 标记修正、迟到前导/终态 reset 去重、Status 重置码映射；IPC 未知版本优先级、finish_send 终态校验、resolver 关闭可中断且不重填缓存、流式传输选择健康/LB 记账；扩展 RateLimiter 统一 std/tokio 暂停时钟、在途 drop 令牌不退还、pre-send 判定、断路器独立连续失败计数与事件时间冷却、RetryBudget epsilon 一致；宏拒绝生命周期泛型 trait 并补 UI 反例；恢复 rc.1 ProtoError 变体；API 快照去除源码 span；测试去真实等待/墙钟断言并补 1 KiB 窗口/压缩边界用例。对应 DESIGN v1.30。
| v1.32 | 2026-12-18 | 第十一轮全量评审 13 项整改同步：压缩读门控分离数据预留与 22 字节控制 slack，数据准入超预算流级拒绝/背压而非关闭连接，超窗帧头部 precheck 立即协议关闭；zstd 配置校验采用运行时 unknown-size 流式 workspace 公式；服务端并发上限校验 Semaphore::MAX_PERMITS；IPC 控制路由加锁消除 early-error/pending/current 竞态、保留未来通道控制、fresh slot 保留拒绝 STATUS、early 控制错误优先于资源/路由检查；无归属 reset 改连接级协议错误、静默移除记录取消历史；IPC per-call 已提交帧 pre-send 判定、本地编码/selector 标记与发送重试观察 FIN/peer-gone；Mux reset/abort_response 去重与集中 reset 映射；stream open 在 open_lock 外预取 writer permit；ext RateLimiter std 时间线确定性、单调发送令牌、RetryBudget 舍入修正；cleanup throttle 100 ms；配置注释/文档/测试与 CI 压缩 feature 矩阵同步。对应 DESIGN v1.31。

---

## 1. 产品概述

### 1.1 背景

gRPC 是业界广泛采用的远程过程调用框架，以 Protobuf IDL、HTTP/2 传输和代码生成桩为核心。但在以 Rust 为主技术栈的项目中，直接使用 gRPC 仍有三类现实成本：

1. 需要引入 protobuf 工具链与构建期代码生成，跨多语言代码库的维护代价高；
2. 传输层仅有跨主机网络路径：同一主机内的进程间调用仍要经过内核 TCP 协议栈与多次数据拷贝，而硬件在环、设备控制、本地微服务等场景中大量调用发生在同主机进程之间，适合使用共享内存 IPC（如 iceoryx2）获得更低的延迟与零拷贝；单一传输无法同时兼顾同主机高吞吐 IPC 与跨主机可达性；
3. Protobuf 的定长字段模型与动态文档数据之间存在二次转换成本，且框架的元数据、拦截器与安全机制往往在客户端与服务端两侧重复实现。

fh_rpc 面向“同一技术栈内部、以 Rust 为主、服务边界清晰”的调用场景，以纯 Rust 库、iceoryx2 IPC / TCP 自适应双传输和无 IDL 的“类型即契约”为设计核心，把调用所需的最小能力集合做好，同时把元数据、拦截器与安全机制留给调用方所在的应用层。

### 1.2 产品定位

fh_rpc 是一个**纯 Rust 的远程过程调用框架**，采用**自适应双传输**：同主机进程间通信使用 **iceoryx2 共享内存 IPC**，跨主机通信使用 **TCP（基于 tokio）上的轻量级多路复用层**，框架默认自动识别通信环境并选择传输方式；以 **fh_data** 作为消息的序列化与数据模型，以 **Rust trait 作为服务定义**，无需编写 IDL 或维护任何 schema 文件，并原生集成 **tracing** 可观测体系。它的目标是：让远程调用写起来像本地函数调用，同时保持类型安全、可流式、可取消、可观测。

fh_rpc 对自身边界有明确声明：不提供元数据传递 API，不提供拦截器机制，不内置 TLS、鉴权等安全机制。这些能力由调用方在应用层或部署层实现，框架只保证协议解析与传输本身的正确性和鲁棒性。

### 1.3 产品目标

| 编号 | 目标 | 说明 |
|---|---|---|
| G1 | 类型即契约 | 服务接口以 Rust trait 声明，编译期完成方法名与参数类型校验，不引入 IDL 文件、代码生成步骤或 schema 版本管理。 |
| G2 | 自适应双传输 | 同主机进程间调用自动使用 iceoryx2 共享内存 IPC（零拷贝、低延迟）；跨主机调用自动使用 TCP + 框架内置轻量多路复用（单连接多逻辑流、每流流控与取消）；同主机目标在 IPC 不可用时可按配置回退 TCP 回环。 |
| G3 | 高效编解码 | 复用 fh_data 的 FhBin 二进制格式，实现零拷贝解码、紧凑载荷与确定性输出。 |
| G4 | 能力完整而克制 | 覆盖一元调用、三种流式调用、超时取消、负载均衡、重试、健康检查等核心 RPC 能力，但不内置元数据、拦截器与安全机制。 |
| G5 | 可观测性原生 | 开箱即用接入 tracing 生态，自动产出调用级 Span、关键事件与调用日志，无需用户重复埋点。 |
| G6 | 纯 Rust、安全可预测 | 库自身为 100% 安全 Rust（unsafe 代码受控并明确标注），畸形输入不 panic、不越界。 |

### 1.4 非目标

- 不提供 IDL 编译器、proto 文件解析或代码生成流程。
- 不提供元数据（Header / Trailer）传递 API 与拦截器机制。
- 不内置 TLS、鉴权、授权、加密与证书管理等安全能力。
- 不面向浏览器端提供 gRPC-Web 等价物，也不承诺与 gRPC 线协议互通。
- 不承诺跨语言 SDK；Rust 是唯一实现语言。
- 不在本期提供内置的名称发现（Service Discovery）服务端。

---

## 2. 术语定义

| 术语 | 含义 |
|---|---|
| fh_rpc | 本产品，纯 Rust 的远程过程调用框架。 |
| iceoryx2 | Rust 生态中基于共享内存的高性能进程间通信库，提供服务发现、零拷贝发布/订阅与请求响应能力；fh_rpc 在同主机通信中使用它作为 IPC 传输后端。 |
| 共享内存 IPC | 同一主机内进程间通过共享内存传递消息的通信方式；仅在 iceoryx2 服务存在且对端同主机时可用。 |
| TCP | 传输层协议，由 tokio TCP 承载；fh_rpc 在其上实现轻量多路复用层，用于跨主机通信及同主机回退。 |
| 多路复用层（Mux） | 框架在单条 TCP 连接上实现的逻辑流层：负责连接前导、帧定界、逻辑流打开/关闭/重置、每流窗口流控与保活。 |
| 传输方式（TransportKind） | `Ipc`（iceoryx2 共享内存）或 `Tcp`（TCP 多路复用）；默认由传输选择器自动决定，可通过配置覆盖。 |
| 逻辑流（Mux Stream） | 多路复用连接内的独立数据流；一个 RPC 占用一条双向逻辑流（一元）或一对单向逻辑流（流式），流的重置即取消信号。 |
| fh_data | 同项目的高性能无 schema 文档数据树库，提供 `Doc`/`DocMut`/`DocBuilder` 等类型与 FhBin 编解码。 |
| FhBin | fh_data 的紧凑二进制格式（当前 version 2），单文档上限 4 GiB，嵌套深度上限 128。 |
| 服务 Trait | 用 Rust trait 定义的服务接口，方法的入参与返回类型即调用契约。 |
| Client / Server 端点 | 分别承载调用发起与调用处理的连接对象，可包含多条到不同对端的连接。 |
| 一元调用 | 一次请求对应一次响应，请求与响应各为一条完整消息。 |
| 服务端流式 / 客户端流式 / 双向流 | 四种调用模式中的流式形态，语义与 gRPC 的名称对应。 |
| Span / Event | tracing 体系中的调用追踪单元与调用过程中的结构化事件点。 |

---

## 3. 用户与典型场景

| 场景 | 需求要点 |
|---|---|
| Rust 微服务内部调用 | 进程间高频调用，要求低延迟、可流式，且服务接口能随代码一起演进，无需维护 proto 文件。 |
| 测试测量与设备控制通信 | 连接可能跨越不稳定网络，需要断线检测、快速重连与流式数据回传（与项目名 FastHIL 所指的硬件在环场景契合）。 |
| 日志与遥测数据回传 | 客户端持续产生结构化数据，要求服务端流式接收、背压可控，并能通过调用级追踪定位慢请求。 |
| 本地/容器内进程间通信 | 服务端与客户端在同一主机或同一 IPC 命名空间内，自动使用 iceoryx2 共享内存 IPC（默认不启 TLS），追求最小握手与拷贝开销。 |
| 上层自定义网关 | 调用方希望自行实现鉴权、限流、租户隔离等逻辑，框架不得与拦截器体系强耦合。 |

---

## 4. 产品架构与核心差异

### 4.1 总体架构

fh_rpc 自上而下分为四层：应用层的服务 trait 与调用代码、框架层的端点与调用运行时（含传输选择器）、序列化层的 fh_data/FhBin、传输层的双后端（同主机 iceoryx2 共享内存 IPC；跨主机 TCP + 框架内置多路复用层）。框架的核心组件为 iceoryx2（同主机 IPC）、tokio（TCP/运行时）与 fh_data，另有 bytes、tracing、getrandom、if-addrs 等轻量基础依赖（见 DESIGN 2.4）；不引入额外中间件、代理或协议栈。

```mermaid
flowchart TB
    APP["应用层：服务 Trait、调用代码、业务逻辑"]
    CLI["客户端端点（Client）"]
    SRV["服务端端点（Server）"]
    RT["调用运行时：编解码、状态码、超时与取消、tracing"]
    SER["fh_data（值模型，FhBin v2）"]
    TR["传输选择器（Local → iceoryx2 IPC / Remote → TCP）<br/>iceoryx2 共享内存 IPC | TCP（tokio）+ 多路复用层"]

    APP --> CLI
    APP --> SRV
    CLI --> RT
    SRV --> RT
    RT --> SER
    RT --> TR
```

**图 1　fh_rpc 架构示意**：客户端与服务端对称，均经由调用运行时接入编解码与传输。

### 4.2 一次调用的生命周期

以一元调用为例，一次调用的典型过程如下：

1. 调用方通过生成的客户端 stub 发起请求；
2. 框架将入参编码为 FhBin 字节；
3. 传输选择器按目标地址选择传输方式（同主机 → iceoryx2 IPC；跨主机 → 共享 TCP 连接上的逻辑流）并写入调用帧，同时开启调用级 Span；
4. 服务端在独立的流上读取完整消息；
5. 解码为 fh_data 文档，调用业务实现；
6. 把结果编码写回同一流的另一方向，同时写入调用状态码，最后关闭流。

需要说明的是：在流式调用中，请求消息与响应消息各占一条流；在双向流中，两条流分别承载请求方向与响应方向的数据。

```mermaid
flowchart LR
    C1["1 调用方发起调用"] --> C2["2 编码 FhBin"]
    C2 --> C3["3 写入逻辑流"]
    C3 --> T1["4 TCP 传输层送达对端"]
    T1 --> S1["5 服务端解码并处理"]
    S1 --> S2["6 编码响应与状态码"]
    S2 --> C4["7 解码结果，关闭 Span"]
```

**图 2　一元调用生命周期**：请求与响应在同一条逻辑流（TCP 逻辑流或 IPC 调用逻辑通道）上往返；TCP 下逻辑流复用在共享连接中，IPC 下物理 iceoryx2 slot 池复用而逻辑通道按调用 `channel_id` 隔离。

### 4.3 与 gRPC 的差异对照

下表逐项列出 fh_rpc 相对 gRPC 的设计取舍，是本 PRD 各项需求的总纲。

| 维度 | gRPC | fh_rpc |
|---|---|---|
| 实现语言 | 多语言 Stub 与运行时 | 纯 Rust 库，无 C 核心、无进程外工具链 |
| 传输层 | HTTP/2（基于 TCP） | 自适应双传输：同主机 iceoryx2 共享内存 IPC；跨主机 TCP（tokio）+ 多路复用（逻辑流、每流窗口流控、重置语义） |
| 接口定义 | .proto IDL + 代码生成 | 无 IDL：Rust trait 即服务契约，宏仅做方法注册与路由 |
| 序列化 | Protobuf（强 schema 消息） | fh_data / FhBin（无 schema 文档树，v2 格式），支持零拷贝 |
| 元数据 | 自定义 Header / Trailer 传递 | 不支持 |
| 拦截器 | Client / Server Interceptor 链 | 不支持 |
| 安全机制 | 内置 TLS / mTLS 与认证扩展点 | 不实现；默认明文 TCP，加密由部署层或调用方自行承担 |
| 可观测性 | 需额外集成 OTel 等组件 | 原生 tracing：自动 Span、事件与日志 |
| 调用模式 | 一元、服务端流、客户端流、双向流 | 与 gRPC 相同的四种模式 |
| 错误模型 | gRPC Status + 详情 | 与 gRPC 对齐的状态码集合，应用错误另带 fh_data 详情 |

> 注：本表只列与需求相关的差异，不评价各方案的优劣；不包含项在 5.8 节以矩阵形式再次给出。

---

## 5. 功能需求

### 5.1 服务定义与代码生成（P0）

#### FR-01 服务 Trait 定义

服务接口以 Rust trait 定义，方法签名即契约：方法名、请求消息类型与响应消息类型在编译期由编译器检查，不存在接口描述文件的解析与同步步骤。

```rust
use fh_data::Doc;

pub trait DeviceControl {
    async fn ping(&self, req: Doc<'_>) -> Result<Doc<'_>, RpcError>;
    async fn status_stream(&self, req: Doc<'_>, tx: ResponseSink<Doc<'_>>)
        -> Result<(), RpcError>;
}
```

> 上方代码仅为接口形态示意，实际签名以 DESIGN 文档为准。

需求要点：

1. 客户端与服务端共享同一 trait；服务端实现该 trait，客户端通过 stub 或调用器发起调用。
2. 方法不要求 IDL 中的 package / service 路径声明，服务名与路由由 trait 名与方法名唯一确定，名称冲突在编译期或端点注册时返回明确错误。
3. 请求与响应类型必须满足“可编码为 FhBin”的特征约束；裸类型（如 `i64`、`String`）通过内建转换适配，复杂类型直接使用 fh_data 的文档类型。
4. 流式参数必须携带消息类型：客户端流与双向流的请求参数为 `RequestStream<Req>`，服务端流与双向流的发送端为 `ResponseSink<Resp>`，使宏在编译期推导两种流式消息类型，契约完整（见 DESIGN 4.1）。

#### FR-02 宏辅助与路由注册

提供声明式宏用于生成客户端 stub、服务端分发器与端点注册代码。宏只负责“编译期扫描 trait 方法并生成分发样板”，不做类型系统之外的推断、不引入运行时反射。禁用宏时，用户仍可手工实现注册与分发。

### 5.2 调用模式与传输（P0）

#### FR-03 四种调用模式

| 模式 | 语义 | 典型用途 |
|---|---|---|
| 一元 RPC | 1 次请求 → 1 次响应 | 常规函数式远程调用 |
| 服务端流式 | 1 次请求 → N 条响应消息 | 查询结果分批下发、实时推送 |
| 客户端流式 | N 条请求消息 → 1 次响应 | 日志、遥测数据持续上报 |
| 双向流 | 双向各自独立收发任意数量消息 | 会话型交互、流式会话 |

需求要点：

1. 四种模式共享同一套端点、状态码、超时取消与观测机制，用户可自由组合。
2. 流式调用的背压语义必须明确：发送方在底层流被阻塞时按异步等待阻塞，不得静默丢弃消息，也不得无界缓冲导致内存无限增长。
3. 服务端在流式调用中可以提前结束并返回错误；客户端取消或丢弃流时，服务端必须能感知并停止处理。
4. 流式发送端提供批量发送方法（`ResponseSink::send_batch`、`ClientStreamCall::send_batch`、`BidiCall::send_batch`、`RequestSink::send_batch`）：一次 `await` 等待整批消息的信用与写完成，线格式仍为逐消息流内帧；各消息语义、背压与错误映射与逐条 `send` 一致。
5. 流式发送端提供预编码帧批量方法：`ResponseSink`、`ClientStreamCall`、`BidiCall`、`RequestSink` 均提供 `encode_frame`（把单条消息编码为一个完整 MESSAGE 流内帧 `Bytes`）与 `send_encoded_batch`（一次 `await` 校验并发送一批预编码帧，等待整批信用与写完成）；非法帧（非 MESSAGE、flags 非 0、长度超限或尾随数据）返回 `InvalidArgument`/`ResourceExhausted`，缺省不改变线上格式与背压/取消语义。

#### FR-04 自适应双传输（iceoryx2 IPC / TCP）

1. **同主机 IPC 传输**：同主机进程间通信使用 iceoryx2 共享内存传输后端：基于 iceoryx2 服务（service）与共享内存样本传递消息，接收端直接以共享内存切片解码 FhBin 文档（零拷贝），发送端写入 iceoryx2 loaned 样本，避免经由内核网络协议栈的多次拷贝。
2. **跨主机 TCP 传输**：跨主机通信（以及同主机回退场景）使用 TCP（tokio）+ 框架内置轻量多路复用层：负责连接前导、多路复用帧定界、逻辑流生命周期、每流/连接窗口流控与保活，不引入 HTTP/2 等外部传输协议栈。
3. **自动识别与选择**：默认传输模式为 `Auto`——框架根据解析后的目标地址判定通信环境（目标为回环地址、本机接口地址或本地作用域 → 同主机 `Local`；否则 `Remote`）并探测 iceoryx2 服务可用性：
   - `Local` 且 iceoryx2 服务可用 → 使用 `Ipc`；
   - `Local` 且 IPC 不可用 → 按配置回退 TCP 回环（`allow_ipc_fallback_to_tcp`，默认允许），否则返回 `Unavailable`；
   - `Remote` → 始终使用 `Tcp`；
   - 判定不确定（如无法获取本机地址列表）→ 保守按 `Remote` 处理，使用 TCP；
   - 显式配置 `TransportMode::{Tcp, Ipc}` 可覆盖自动选择（`Ipc` 模式仅允许同主机目标，对远程目标返回明确错误）；SSH 端口转发、容器网络命名空间等导致地址判定与实际不符时，可通过显式配置修正。
4. **语义等价**：四种调用模式（一元、服务端流、客户端流、双向流）、`PREAMBLE`/`MESSAGE`/`STATUS` 帧语义、状态码、截止时间传播、取消、负载均衡与 tracing 在两种传输下保持一致；应用层业务代码与生成的客户端 stub 不感知传输方式。
5. **双入口服务端**：服务端默认同时暴露 iceoryx2 IPC 入口与 TCP 监听入口（可由 `ipc.enabled` 关闭 IPC），两条入口共用同一服务注册表、调用运行时、并发/限流与观测机制；endpoint 身份与路由由 TCP 地址（含端口）+ IPC 命名空间共同确定。
6. **背压与隔离**：
   - TCP：沿用逻辑流/连接两级接收窗口信用流控，发送方在信用耗尽或 TCP 写阻塞时异步等待，重置/丢弃立即归还连接信用；
   - IPC：每个调用使用独立的 iceoryx2 通道，通道队列有界，发送方在样本无法投递（队列满/无可用 loan）时异步等待，不丢弃消息、不无界缓冲；单个慢调用不影响其他调用的通道；
   - 两种传输均不得静默丢弃消息。
7. **取消与生命周期**：TCP 通过 `STREAM_RESET`/`STOP_SENDING` 传播取消；IPC 通过控制消息传播取消，并在对端进程消失/服务断开时感知并释放调用资源；语义均为尽力通知，不阻塞本地返回。
8. **传输配置暴露**：`TransportMode`、IPC 配置（启用开关、命名空间、通道队列容量、最大并发通道数、发现订阅发布者上限 `max_inbox_publishers`（默认 32，用于把空闲服务端堆内存约束在 200 KB 内）、每通道借用样本上限 `max_borrowed_samples`（默认 16，1..=4096，用于约束 IPC 活跃 slot 内存）、共享内存/样本上限等）、TCP 配置与多路复用参数以配置结构暴露并提供合理默认值；传输选择结果可通过 tracing Span 字段观测（`rpc.transport = "ipc" | "tcp"`）。
9. **安全**：fh_rpc 不内置 TLS、证书校验、鉴权、授权或加密。跨主机默认明文 TCP；同主机 IPC 数据位于共享内存，其隔离依赖操作系统用户/权限与 iceoryx2 访问控制配置，同样不提供身份认证。安全由部署层或应用层承担。

### 5.3 序列化与数据结构（P0）

#### FR-05 fh_data / FhBin 编解码

1. 消息载荷默认编码为 fh_data 的 FhBin version 2 格式；编解码直接复用 fh_data 的 `Doc`、`DocMut`、`DocBuilder` 与 `decode` / `encode` 接口，不另造中间表示。
2. 无需 schema：消息字段不做预定义结构约束，文档键的存在性与类型由业务代码按需查询；单条消息的文档上限遵循 fh_data 的 4 GiB 与嵌套深度 128 约束。
3. 服务端解码后直接得到可零拷贝访问的文档视图，文本、二进制与对象键在未发生转义/复制时引用输入缓冲；在 iceoryx2 IPC 传输下输入缓冲即共享内存样本切片，解码同样零拷贝借用；解码不得在热路径产生多余分配。
4. 解码失败（截断、非法标签、深度超限、重复键等）必须映射为明确的调用错误，不得 panic、不得返回部分文档。
5. 编码结果确定：同一文档在同一版本下的 FhBin 输出逐字节一致，为上层缓存与比对提供前提。
6. 单消息大小上限：框架提供可配置的 `max_message_size`，默认 **64 MiB**，可配上限为 `u32::MAX` 字节（仍小于 fh_data 的 4 GiB 文档上限）；发送端编码后超限本地返回 `ResourceExhausted`，接收端在读取帧头后超限即拒绝并关闭流。大载荷应拆分为流式多条消息。TCP 下接收缓冲（含流内帧重组）以声明的流/连接接收窗口为硬上限，单个流内帧总长不得超过窗口（超限返回 `ResourceExhausted`）；发送大于默认窗口（流 256 KiB / 连接 4 MiB）的单条消息需增大 `MuxConfig` 窗口配置，或改用流式多条消息。

> **边界说明**：fh_rpc 不提供 schema 校验与消息版本协商；消息结构演进由调用方通过 fh_data 的键存在性与类型查询自行兼容。FH 层失败分类与错误码全部遵循 fh_data 的 `Error` / `ErrorCode` 定义。

#### FR-06 序列化扩展点

编解码接口以特征形式对外暴露，默认实现为 FhBin；调用方可为自定义类型提供编码/解码实现，或将 `serde` 类型经适配转换为 fh_data 文档。该扩展点不被视为元数据机制，也不能用于传递调用级上下文。

### 5.4 错误处理与状态码（P0）

#### FR-07 调用状态码

状态码集合与 gRPC 对齐，便于熟悉 gRPC 的开发者迁移；不使用 gRPC 的元数据承载错误详情，改为状态码加可选的应用错误详情文档。

| 状态码 | 数值 | 语义 |
|---|---|---|
| OK | 0 | 成功 |
| Cancelled | 1 | 调用被任一方取消，或流提前关闭 |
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
| Unknown | 2 | 未归类的错误 |

> 数值沿用 gRPC 1–16 标准状态码定义，便于日志与监控口径统一；框架不内置安全机制，`Unauthenticated`/`PermissionDenied` 由应用层按需返回。

1. 调用错误类型区分“调用层错误”（超时、取消、连接不可用、状态码）与“应用层错误”（状态码 + fh_data 详情文档）；调用方可以只关心前者，也可以取得后者。
2. 错误必须是轻量、可克隆的类型；常见调用层错误（超时、取消、连接不可用等）不产生额外堆分配，远端消息与可选的应用详情文档以共享引用携带（仅在存在时分配，克隆只增加引用计数）。详情文档的二进制载荷以 fh_data 文档形式携带。
3. 所有失败路径（连接断开、流重置、解码失败、超时、取消）必须被可靠释放或向上传播，不得出现泄漏的任务或悬挂的等待。

### 5.5 超时、取消与并发控制（P0）

#### FR-08 截止时间与取消

1. 每次调用可设置截止时间（deadline）；截止时间由调用方设定并随请求一起传播到服务端，服务端在剩余时间内执行。
2. 客户端取消或在截止时间内未完成时，通过多路复用层的流重置/停止发送控制帧向服务端传递取消信号，服务端应停止处理并释放资源；取消语义以“尽力通知”为准，不阻塞客户端本地返回。
3. 支持取消令牌或异步取消原语（遵循 Rust 异步惯例），取消后本地立即返回 `Cancelled` 或 `DeadlineExceeded`。

#### FR-09 并发与流控

1. 端点级可配置最大并发流数、单连接最大并发流数（TCP）与 IPC 最大并发通道数、每秒请求上限，超限时调用返回 `ResourceExhausted`。
2. 服务端处理器的并发度由调用方自行控制（例如通过信号量），框架只负责流级别的背压与拒绝。

### 5.6 连接管理、负载均衡与发现（P1）

本节能力对标 gRPC 的 Name Resolution 与 Load Balancing，但在本期以“可插拔、轻实现”为原则提供。

#### FR-10 端点与多连接管理

1. 客户端对象可同时维护到多个服务端地址的连接，连接按需建立并在失败时进入退避重连。
2. 健康检查：提供主动/被动健康探测（可选），保留 `__fh_rpc/health` 并扩展 `__fh_rpc/health/<service>` 按服务返回 `Serving/NotServing/Unknown`；不通过或非 Serving 的目标移出候选集合，恢复后回归；优雅关闭先置 `NotServing` 再排空在途调用。

#### FR-11 负载均衡策略

1. 内置轮询（Round-Robin）、随机（Random）、首端点（PickFirst）、一致性哈希（ConsistentHash）与局域感知（LocalityAware，同主机端点优先于远程端点）策略，并提供异常端点剔除（OutlierEjection：连续失败指数退避冷却后恢复）；预留策略扩展点。
2. 负载均衡的粒度是“到目标端点的连接”，不含按 RPC 的全局调度服务。

#### FR-12 服务发现与地址解析

1. 提供地址解析接口：由静态配置或自定义解析器（Resolver）产出目标端点列表，供负载均衡策略消费；可选 feature `dns-resolver` 提供基于 Tokio `lookup_host` 的轻量 `DnsResolver`（不引入额外运行时依赖）。
2. 本期不提供独立注册中心或 DNS-SD 实现，解析器作为扩展点由用户或配套组件提供。

### 5.7 可观测性（P0，原生支持）

#### FR-13 tracing 原生集成

gRPC 的可观测性依赖额外组件接入 OpenTelemetry 等体系；fh_rpc 将 tracing 作为核心能力，而不是可选插件。

需求要点：

1. 框架依赖 `tracing` 生态，自动为每次调用创建一个 Span，Span 名称包含服务名与方法名，并携带调用级字段（如调用模式、调用状态、是否成功、耗时）。
2. Span 的父子关系按以下规则建立：客户端 Span 为父，服务端 Span 沿用同一 trace 上下文——框架在流前导帧中通过私有固定字段 `trace_context` 显式传递客户端本次调用的 `trace_id` 与 `span_id`（业务不可读写），服务端 Span 记录相同的 `trace_id` 与 `parent_span_id` 字段完成关联（详见 DESIGN 11.3 节）；若调用方关闭链路传播，服务端 Span 保持根 Span 语义。
3. 框架在固定的关键节点产出结构化事件：调用开始、请求编码完成、响应解码完成、调用结束、失败原因（状态码）等。
4. 日志与 Event 级别可配置；默认不输出 DEBUG 以下噪音，错误必须带状态码与简短原因。
5. 可观测能力与调用模式无关：四种模式的流式调用都必须产出可关联的 Span 与统计。
6. 不引入 tracing-opentelemetry 等外部桥接为硬依赖；只需用户侧配置好 subscriber，框架即可产出数据。

> **边界说明**：tracing 是链路可观测机制，不属于“元数据”或“拦截器”。框架不通过 Span 字段向业务传递业务参数，也不会为观测目的暴露可被业务篡改的请求级元数据接口。

#### FR-14 基础指标

框架可通过 tracing 事件向上层报告调用次数、错误计数与耗时等基础统计，具体暴露形式（计数器实现、导出格式）留给用户侧；本期不实现独立的指标注册中心与导出服务。

#### FR-15 调用级重试与等待就绪（可选，P1）

1. 提供 `RetryPolicy`：最大尝试次数、指数退避与抖动、可重试状态码白名单、总截止时间预算；`CallOptions` 提供 `idempotent` 与 `wait_for_ready` 选项及每调用策略覆盖。
2. 策略重试仅对一元且显式标记幂等的调用生效；`wait_for_ready` 可重试发送前（尚未向端点送出任何请求帧）的传输层 `Unavailable`（一元幂等调用，或可判定为 pre-send 的非幂等调用；流式调用仅可在请求流 OPEN/PREAMBLE 尚未送出时重试启动，已发送部分请求的流绝不重放），已收到远端响应的 `Unavailable` 不重放；非幂等调用不进行策略重试，不可重试状态（含非 pre-send 的非幂等失败）立即返回；总预算/截止时间耗尽返回 `DeadlineExceeded`。
3. `wait_for_ready` 在可重试的 `Unavailable` 时等待并重试至截止时间/预算；客户端关闭、截止时间、取消与总预算均终止等待；Span 记录尝试次数（`rpc.attempts`）与最终状态。对冲（hedging）仅给出语义设计与评估结论，不默认开启。

#### FR-16 可选载荷压缩（P1）

1. 仅在编译启用对应 feature（`compression-gzip` / `compression-zstd`）且两端配置开启并通过 TCP 连接前导能力协商后启用；默认关闭，协商失败自动降级为不压缩；IPC 默认不启用。
2. 仅压缩 MESSAGE 与 STATUS 流内帧载荷（通过流内帧 flags 标记），不压缩 PREAMBLE 与控制/多路复用帧；小于阈值的载荷保持原样；解压受连接级接收内存预算与接收窗口约束（解压期间计入 workspace、压缩输入与几何增长的输出容量；已交付的解压缓冲与未压缩消息一样由调用方持有，不再占用连接解压预算；缓冲线上字节单独计入），严格校验完整单帧/single-member（拒绝截断、尾随与串联/多 member）；压缩失败、解压失败、解压后超限返回明确错误且不 panic。
3. 配置校验拒绝启用压缩但连接窗口不足的组合：要求 `conn_recv_window >= 2 × stream_recv_window + max_decompression_workspace(stream_recv_window - 6)`（gzip 48 KiB；zstd 按运行时流式 workspace 上界 `DCtx + window + 3×min(window,128 KiB) + 256`，window 为由上限推导的 `WindowLogMax` 窗口，覆盖 unknown-content-size 帧），以保证满流窗口压缩帧的输入、最坏 workspace 与解压输出可同时计入连接内存预算；未知内容大小等运行时超预算场景返回 `ResourceExhausted`。

### 5.8 明确不包含的能力

| 能力 | 状态 | 说明 |
|---|---|---|
| 元数据（Header / Trailer） | 不提供 | 不开放请求级自定义键值头的读写 API；认证令牌、租户标识等不得通过框架传递。 |
| 拦截器（Interceptor） | 不提供 | 不提供调用链路钩子链；需要横切逻辑时由用户包装生成的客户端 stub 或服务端实现。 |
| 安全机制 | 不实现 | 不内置 TLS、mTLS、鉴权、授权、加密与证书管理；跨主机默认明文 TCP、同主机 IPC 依赖操作系统共享内存权限；安全部署由调用方或基础设施负责。 |
| IDL 与代码生成工具链 | 不提供 | 没有 .proto 类文件，也没有独立编译器进程。 |
| 跨语言 SDK | 不提供 | 仅 Rust；不承诺线协议与其他 RPC 框架互通。 |
| 浏览器端调用 | 不提供 | 不提供 gRPC-Web 等价物。 |
| 内置注册中心 | 不提供 | 仅提供解析器扩展点，由用户或配套组件实现。 |
| 其他传输 | 不提供 | 仅支持 iceoryx2 IPC（同主机）与 TCP（跨主机/回退）两种传输；不提供 QUIC/UDP、HTTP/2 等替代传输。 |
| 跨主机 IPC | 不提供 | iceoryx2 共享内存仅限同主机/同 IPC 命名空间；跨主机始终使用 TCP。 |

---

## 6. 非功能需求

### 6.1 性能需求

性能以可复现的基准脚本与固定语料验收，测试条件为：release 构建、启用常规发布优化、同一机器与同一网络环境，报告需记录环境快照、数据版本与统计口径（多次测量取中位数）。下表为本期发布的达标线，不是对外承诺的绝对数字，但必须由基准报告逐项给出实测与判定。

| 指标 | 条件 | 达标线 |
|---|---|---|
| 一元热路径端到端延迟 | 同主机（IPC 或回环 TCP）、小消息（< 1 KB） | ≤ 0.5 ms / 次（p50） |
| 一元吞吐 | 同主机、小消息、单连接/单 IPC 通道 | ≥ 50,000 次/秒（p50） |
| 流式吞吐 | 同主机、单向流持续发送（`send_batch`/`send_encoded_batch` 批量口径；逐消息 `send` 单列参考） | ≥ 500 MB/s |
| 编解码开销 | 典型小文档的 FhBin 编码 + 解码 | 不低于 fh_data 自身基准的 80% |
| 内存开销 | 空闲端点与每条在途调用 | 空闲端点 < 256 KB；每条在途调用额外堆分配不超过 2 次 |

> 评审裁决（阶段 C）：流式吞吐验收以 `send_batch`/`send_encoded_batch` 批量口径为准（逐消息 `send` 开销见 `BENCHMARKS.md §4.1` 偏差说明）；TCP 单连接顺序 RTT 吞吐保留既有显式偏差 waiver；IPC 空闲 CPU 阶段目标 < 0.2%，活跃 slot/分配/空闲内存目标见 `BENCHMARKS.md §3.6/§4.2`（空闲 IPC 已 ≤ 200 KB，其余差距记录于报告）。
>
> 注：以上数字已由基准脚本校准并记录于 [`BENCHMARKS.md`](BENCHMARKS.md)（环境快照、复现命令、实测结果与未达标项偏差原因）。2026-12-17 第 7–12 轮优化后口径（门禁 3 次重复中位数）：IPC 一元延迟 ~14.7 µs（~68k 次/秒顺序、32 并发 ~171k 次/秒）、回环 TCP 一元 ~31.7 µs（~31.5k 次/秒顺序、32 并发 ~104k 次/秒），一元延迟与双传输 32 并发吞吐、IPC 顺序吞吐达到 6.1 达标线（TCP 单连接顺序吞吐仍低于 50k/s，偏差见报告）；流式：TCP 服务端流 32×1 KiB `send_batch` ~499 MiB/s（~523 MB/s，达标）、预编码批量 ~514 MiB/s（~539 MB/s）、逐消息 ~307 MiB/s（~322 MB/s，waiver），客户端流 8×4 KiB `send_batch` ~540 MiB/s（~567 MB/s）、预编码批量 ~547 MiB/s（~574 MB/s）、逐消息 ~555 MiB/s（~582 MB/s，达标），TCP 大消息 ~1.37–2.78 GB/s，IPC 服务端流 ~1.20–1.42 GiB/s（8×16 KiB ~4.60 GiB/s）、客户端流 ~1.26–1.94 GiB/s（8×64 KiB ~7.27 GiB/s），TCP 服务端流预编码/批量与客户端流各口径、IPC 各流式口径达到 ≥500 MB/s 阶段线（TCP 服务端流逐消息 ~307 MiB/s ≈322 MB/s 仍低于 500 MB/s，已列入偏差 waiver，不宣称达标）；内存：空闲端点 TCP ~14.84 KB、IPC ~171.6 KB（均 <256 KB），IPC 活跃 slot ~4.150 MB（确定性 9 并发 hold 采样，紧贴 4 MiB 门禁），空闲 CPU ~0.00–0.66%，每调用总堆分配 TCP ~14.65 次 / IPC ~15.09 次；DESIGN 12.1 的“额外堆分配 ≤2 次”为框架调用状态口径，总量口径以阶段目标与基准门禁脚本 `scripts/bench_gate.py` 约束。目标数字保留为门禁；`scripts/bench_gate.py` 除相对基线回归外还显式校验 PRD 6.1 绝对目标、编解码相对 fh_data 的 80% 基线以及缺失/损坏基线（`BENCHMARKS.md` §4.1 记录的 TCP 顺序吞吐与服务端流逐消息偏差以显式 waiver 标注），并在 pull request 上运行。

### 6.2 安全与鲁棒性

1. 框架核心代码为安全 Rust，禁止无说明的 unsafe；确需的底层绑定须在评审中说明边界。
2. 对任意字节输入的流、畸形／截断／错误版本消息不得 panic、越界或无限循环；对 IPC 共享内存样本（长度异常、超限、重复/乱序、对端中途退出导致通道断开）同样不得 panic 或泄漏资源；模糊测试覆盖解码入口与 IPC 信封解析入口。
3. 不提供保障（authn/authz）相关安全能力；文档与 README 必须在显眼位置声明“默认明文传输”的限制与部署建议。
4. 不支持大端目标时应在编译期给出明确错误。

### 6.3 兼容性与平台

1. 以当前稳定 Rust 工具链为最低支持版本，并在 CI 中固定版本验证；依赖 iceoryx2、tokio 与 fh_data 的版本在 Cargo.lock 中锁定。
2. FhBin 协议版本与 fh_data 保持一致：仅支持 FhBin version 2，版本不匹配返回明确错误而非静默兼容。
3. fh_rpc 线协议自身版本化：在流起始处声明协议版本与调用模式，未知版本在对端返回 `Unimplemented` 并关闭流；TCP 连接前导与 IPC 调用信封同样携带并校验协议版本。
4. 平台支持：iceoryx2 IPC 仅在 iceoryx2 支持的目标与启用 `ipc` feature 时可用；不支持或关闭该 feature 时 `TransportMode::Auto` 自动降级为仅 TCP，`TransportMode::Ipc` 返回明确错误。

### 6.4 可维护性与工程要求

1. 提供完整的 API 文档与可运行示例；示例覆盖四种调用模式、取消、负载均衡与 tracing 集成。
2. CI 执行 `cargo fmt --check`、`cargo clippy -D warnings`、单元测试、集成测试与基准门禁；基准相对基线的显著退化应阻断合入或给出书面说明。
3. 依赖最小化：核心运行时的必需依赖限于 iceoryx2（同主机 IPC，`ipc` feature）、tokio（TCP/运行时）、fh_data 及其轻量基础依赖（bytes、tracing、getrandom、if-addrs），不引入 HTTP/2、QUIC 等其他传输协议栈。

---

## 7. 行为规格摘要

| 编号 | 规则 |
|---|---|
| BR-01 | 服务接口以 Rust trait 声明，方法名与参数类型在编译期校验；不存在 IDL 文件与 schema 描述。 |
| BR-02 | 一次一元调用对应一条逻辑双向流；流式调用与双向流使用一对单向逻辑流，请求与响应各占一条（TCP 下为多路复用逻辑流，IPC 下为按调用 `channel_id` 隔离的请求/响应方向，物理 slot 可复用）。 |
| BR-03 | 发送方在 TCP 逻辑流/连接窗口耗尽、底层写阻塞，或 IPC 通道队列满/无法投递样本时阻塞等待，不丢弃消息、不无界缓冲。 |
| BR-04 | 请求与响应载荷按 FhBin v2 编码；编码结果确定且唯一。 |
| BR-05 | 解码结果满足 fh_data 不变量（键唯一、深度 ≤ 128、单文档 ≤ 4 GiB）；畸形输入返回错误，不 panic。 |
| BR-06 | 状态码沿用 gRPC 数值语义；调用层错误与应用层错误分开表达，应用错误可附带 fh_data 详情。 |
| BR-07 | 截止时间由调用方设置并传播（两种传输一致）；超时后本地立即返回 `DeadlineExceeded`，同时尽力向对端传播取消。 |
| BR-08 | 服务端流被客户端关闭或取消时，服务端处理器必须能感知并停止。 |
| BR-09 | TCP 下同一对端共享连接、并发 RPC 各占独立逻辑流（连接级接收窗口未耗尽前提下单流背压不阻塞其他流）；IPC 下每个并发调用使用独立 slot 通道或有界逻辑通道、带信用背压，慢调用不阻塞其他 slot 上的调用。 |
| BR-10 | 负载均衡策略可插拔；内置策略至少包含轮询与随机，目标不健康时自动摘除。 |
| BR-11 | 每次调用自动创建一个 Span，服务端 Span 与客户端 Span 建立关联，事件级别可配置。 |
| BR-12 | tracing 仅用于观测，不构成元数据接口，也不允许通过 Span 向业务传递调用参数。 |
| BR-13 | 不提供元数据、拦截器与安全机制 API；跨主机默认明文 TCP，同主机 IPC 依赖操作系统共享内存权限，均无身份认证。 |
| BR-14 | 不支持的协议版本或调用模式必须返回明确错误并关闭流，不做静默降级。 |
| BR-15 | 传输方式自动选择：默认 `Auto`——同主机目标优先 iceoryx2 IPC（探测可用后使用），跨主机目标使用 TCP；IPC 不可用时按配置回退 TCP 或返回 `Unavailable`；显式模式配置优先于自动判定；选择结果可观测。 |

---

## 8. 验收标准

| 编号 | 验收内容 | 通过条件 |
|---|---|---|
| AC-01 | 服务契约 | 使用 trait 宏与手写分发两种方式各实现一个服务；类型错误在编译期报错（含 trybuild 宏编译失败反例：缺失 `RequestStream<Req>`/`ResponseSink<Resp>` 泛型、非法返回类型、非法属性、保留路由名、trait 生命周期/类型/常量泛型、方法类型/常量泛型及参数/返回位置 `impl Trait`）；方法注册与分发正确。 |
| AC-02 | 四种调用模式 | 一元、服务端流、客户端流、双向流示例全部可运行并通过功能测试；流式背压行为符合 BR-03。 |
| AC-03 | 编解码 | 往返等价、确定性输出、零拷贝访问通过测试；decode 热路径分配由 `tests/decode_alloc.rs` 计数分配器直接断言（标量 i64 0 次、String 仅结果 1 次、典型小对象 `Doc::decode` 2 次、预持有 `Bytes` 的 `DocBuf::decode_owned` 3 次校验表分配且载荷零拷贝），并与零拷贝引用区间断言及 `alloc_probe` 调用级总分配门禁（TCP ≤15 / IPC ≤20，当前 ~14.7 / ~15.1）共同验证。 |
| AC-04 | 错误与状态码 | gRPC 1–16 全部标准状态码可通过业务错误构造、跨双传输传播并保留未知原始码；应用错误详情可还原。 |
| AC-05 | 超时与取消 | 截止时间到期返回 `DeadlineExceeded`；客户端取消后服务端处理器在限定时间内感知并释放资源。 |
| AC-06 | 传输与连接 | TCP 下多并发 RPC 共享单连接，在连接级接收窗口充足时互不阻塞（单流背压不阻塞其他流）；IPC 下慢调用不影响其他调用；对端不可达返回 `Unavailable`；断线后按策略重连；IPC 进程退出后服务端资源释放。 |
| AC-07 | 负载均衡与发现 | 轮询/随机/首端点/一致性哈希/局域感知策略在多后端下行为符合预期；异常端点剔除冷却恢复；可选 DNS 解析；不健康/非 Serving 端点被摘除并可恢复。 |
| AC-08 | 可观测性 | 每次调用产出 Span 且客户端与服务端 Span 可关联；开关事件级别行为正确；不产生默认噪音日志。 |
| AC-09 | 性能 | 6.1 节各项指标达到达标线或说明偏差与原因；基准报告含环境快照与复现命令。 |
| AC-10 | 不包含项边界 | 公共 API 中不存在元数据、拦截器与安全机制接口；默认连接为明文，README 有明确警示。 |
| AC-11 | 鲁棒性 | 畸形／截断／错误版本输入不 panic；模糊测试与位翻转测试通过。 |
| AC-12 | 文档一致 | README、PRD、DESIGN 与实现能力一致；不支持项逐条列出。 |
| AC-13 | 自适应传输选择 | 默认 `Auto`：同主机端点选择 iceoryx2 IPC、跨主机端点选择 TCP；IPC 服务不可用时按配置回退 TCP 或返回 `Unavailable`；显式 `Tcp`/`Ipc` 模式覆盖生效（`Ipc` 对远程目标报错）；两种传输下四种调用模式、状态码、超时取消与 tracing 行为一致；关闭 `ipc` feature 时自动降级 TCP。 |

> 注：AC-04 中的状态码指 5.4 节调用状态码表；“6.1 节性能指标”指第 6 章第一张表。

---

## 9. 交付物与里程碑

### 9.1 交付物

| 编号 | 交付物 | 说明 |
|---|---|---|
| D1 | fh_rpc 核心库 | 端点、四种调用模式、编解码集成、状态码、超时取消、负载均衡、tracing 集成、iceoryx2 IPC / TCP 双传输与自动选择。 |
| D2 | 宏与生成器 | 服务 trait 到客户端 stub / 服务端分发器的编译期生成。 |
| D3 | 测试套件 | 单元、集成、模糊、性能基准；覆盖 AC-01～AC-11。 |
| D4 | 示例工程 | 四种调用模式、取消、负载均衡、tracing 接入的可运行示例。 |
| D5 | 文档 | README、PRD、DESIGN、CHANGELOG；不包含项与安全限制显眼声明。 |

### 9.2 里程碑

| 阶段 | 内容 | 完成标志 |
|---|---|---|
| M0 | 服务契约与内部协议设计 | trait 定义方式、流帧格式与版本声明定稿，形成 DESIGN 初稿。 |
| M1 | 一元调用、编解码与双传输闭环 | 同主机完成一次真实 IPC 一元调用与跨主机/回环 TCP 一元调用；自动选择与回退可验证；基准脚本可运行并校准 6.1 节数字。 |
| M2 | 三种流式调用 | 流式背压、提前结束与取消语义全部测试通过。 |
| M3 | 错误、超时与连接管理 | 状态码映射、截止时间传播、断线重连与多连接复用通过验收。 |
| M4 | 负载均衡与地址解析 | 轮询/随机策略与解析器扩展点可用，不健康端点摘除可验证。 |
| M5 | 可观测性完善 | Span 关联、事件级别控制、日志默认值符合 FR-13～FR-14。 |
| M6 | 性能调优与文档收尾 | AC-09 达标；README/PRD/DESIGN 一致并声明全部不包含项。 |

> 注：里程碑为阶段划分，不绑定具体日历日期；负责人与排期在迭代计划中另行确定。

---

## 10. 风险与开放问题

### 10.1 风险与应对

| 风险 | 可能性 | 应对 |
|---|---|---|
| 无 IDL 导致接口约定退化 | 中 | trait 与类型即契约，编译期即可发现签名漂移；文档强调服务接口属于 crate 公开 API，需遵循语义化版本规则演进。 |
| fh_data 是动态文档，业务侧取值代码模板化 | 中 | 提供轻量的取值辅助接口与示例；复杂业务可自行在文档之上封装强类型访问层。 |
| 不内置 TLS 带来的安全误解 | 高 | README 与文档首页显著声明默认明文 TCP；提供“如何在外围启用加密”的部署说明，并由调用方承担。 |
| 不提供元数据与拦截器，横切能力分散 | 中 | 明确由应用层包装 stub 与服务实现；在示例中给出一个典型的“调用前注入与调用后记录”模式（仅使用普通 Rust 函数包装）。 |
| 自研多路复用层的实现复杂度与队头阻塞 | 中 | 多路复用层严格限定为固定格式帧 + 每流窗口流控，协议状态机与边界用例均由单元/集成/模糊测试覆盖；明确声明 TCP 丢包导致的传输层队头阻塞为 TCP 固有限制（应用层逻辑流互不阻塞）；高要求场景可通过多连接缓解，后续可按需评估多连接池扩展。 |
| 同主机判定误判（SSH 端口转发、容器/网络命名空间、桥接网络、loopback 映射） | 中 | 判定不确定时保守选择 TCP；`Local` 目标使用 IPC 前必须通过 iceoryx2 服务发现探测；提供 `TransportMode::{Auto, Tcp, Ipc}` 显式覆盖，文档说明容器共享 IPC 命名空间与地址配置要求；回退 TCP 保证可用性。 |
| iceoryx2 平台/权限限制（共享内存权限、容器 IPC 命名空间、目标平台支持差异） | 中 | `ipc` 为可关闭 feature，不支持的平台自动仅用 TCP；IPC 初始化/探测失败按配置回退 TCP 并记录事件；文档声明容器需共享 IPC 命名空间与共享内存目录权限；CI 覆盖启用/禁用 `ipc` feature 两种构建。 |
| fh_data 的版本演进耦合 | 低 | 依赖版本锁定并随 CI 验证；升级前以兼容性测试覆盖。 |

### 10.2 开放问题

以下问题已在 DESIGN 第 15 章（v1.1）中裁决：

| # | 问题 | 状态 | 结论 |
|---|---|---|---|
| 1 | **链路上下文如何关联**：在“无元数据”约束下，是通过保留的协议字段（框架私有、非业务可写）在客户端与服务端 Span 之间传递 trace 标识，还是仅依赖 tracing 的全局上下文？ | 已裁决 | 采用框架私有固定字段：流前导帧的 `trace_context`（trace_id / span_id / trace_flags，共 25 字节；trace_flags bit0 为采样标志）；由框架运行时生成并写入 Span 字段（`fh.trace_id`/`fh.span_id`/`fh.parent_span_id`），不依赖 `tracing-subscriber` 扩展；调用方可关闭传播，此时服务端 Span 为根 Span（DESIGN 6.3、11.3） |
| 2 | **流式帧边界与流控**：流式帧是否需要显式消息边界与消息级流控，还是由传输层流控加长度前缀承担？ | 已裁决 | 每条消息一帧（流内帧头含长度前缀）；背压由多路复用层的逻辑流/连接接收窗口（信用流控）承担，不引入消息级流控协议（DESIGN 6.1、6.9） |
| 3 | **性能数字校准**：6.1 节性能数字为初稿目标，需在 M1 基准完成后校准并回填本 PRD。 | 已校准（M1/M6，v1.17 复测） | 基准脚本 `benches/rpc_bench.rs`、`examples/alloc_probe.rs` 与门禁脚本 `scripts/bench_gate.py` 已建立，实测与偏差原因记录于报告并在 6.1 节引用；2026-12-17 三轮、第 4–6 轮与第 7–9 轮优化新增预编码帧批量 API、TCP 直写/分散写与零拷贝分段写、流式响应等待管线化、按流定向唤醒、IPC 栈上分段组装、控制对象池复用与活跃 slot 预算，后续迭代按门禁继续调优（DESIGN 12.4） |
| 4 | **单消息大小上限**：是否沿用 fh_data 的 4 GiB，还是设置更严格的框架级上限以约束背压与内存？ | 已裁决 | 框架级可配置上限 `max_message_size`，默认 64 MiB，可配范围至 `u32::MAX` 字节；大载荷走流式多消息（FR-05.6、DESIGN 5.3） |
| 5 | **TCP 传输如何承载多条独立 RPC 与独立流控**（PRD v1.2 新增） | 已裁决 | 在 TCP 之上实现轻量多路复用层：连接前导 + 固定头 MuxFrame + 逻辑流 ID 空间 + 每流/连接窗口信用流控；四种模式的逻辑流布局保持不变（DESIGN 6.2、6.9、8.2） |
| 6 | **传输安全如何在 TCP 上落地**（PRD v1.2 新增） | 已裁决 | 直接使用明文 TCP，不提供 `CryptoConfig`；TLS/加密/鉴权由调用方或部署层承担（DESIGN 8.3） |
| 7 | **同主机 IPC 与跨主机 TCP 如何统一并自动选择**（PRD v1.4 新增） | 已裁决 | 统一调用协议（PREAMBLE/MESSAGE/STATUS/状态码/取消/截止时间）位于传输绑定之上；同主机走 iceoryx2 逻辑按调用隔离的通道（物理 slot 池复用、有界队列背压、共享内存零拷贝解码），跨主机走 TCP + 轻量多路复用；传输选择器按目标地址作用域 + iceoryx2 服务探测自动选择，支持 `Auto/Tcp/Ipc` 覆盖与 IPC→TCP 回退（DESIGN 6.10、8.4、8.5） |

---

## 附录：文档地图与变更记录

### 附录 A　文档地图

| 文档 | 职责 |
|---|---|
| `README.md` | 产品概览、安装方式、最小可运行示例与不包含项声明。 |
| `docs/PRD.md`（本文） | 产品需求、功能需求、行为规格与验收标准。 |
| `docs/DESIGN.md` | 技术设计：trait 宏、调用协议与流帧格式、状态消息、iceoryx2 IPC / TCP 双传输与自动选择算法。 |
| `CHANGELOG.md` | 版本演进与不兼容变更记录。 |

### 附录 B　变更记录

| 版本 | 日期 | 变更说明 |
|---|---|---|
| v1.0 | 2026-12-16 | 首版 PRD：以 gRPC 核心功能为参照，定义 fh_rpc 的定位、六项核心差异、功能需求、非功能需求与验收标准。 |
| v1.1 | 2026-12-16 | 同步 DESIGN v1.0 裁决结果：明确默认传输模式的 QUIC/TLS 1.3 实现语义、新增单消息大小上限需求、补充链路关联方式，并记录开放问题裁决结论。 |
| v1.2 | 2026-12-16 | 传输层由 QUIC（quinn）改为 TCP + 框架内置轻量多路复用层：重写 FR-04、更新术语/架构/差异对照/行为规格/风险与开放问题裁决，同步移除 QUIC 强制 TLS 握手的匿名模式说明（默认明文 TCP）。 |
| v1.3 | 2026-12-16 | 文档审阅修正：流式方法类型参数化（`RequestStream<Req>`/`ResponseSink<Resp>`）、修正 `RpcError` 堆分配口径、明确“背压下互不阻塞”以连接窗口充足为前提、更新 tracing 链路关联与依赖表述、修正指标与状态码相关表述。 |
| v1.4 | 2026-12-16 | 传输层改为双传输自适应架构：同主机进程间通信使用 iceoryx2 共享内存 IPC，跨主机使用 TCP + 多路复用，默认自动识别通信环境并选择传输方式（支持显式配置覆盖与 IPC→TCP 回退）。重写 FR-04，新增 BR-15 与 AC-13，同步更新术语、架构、配置、依赖、风险、开放问题与里程碑。 |
| v1.5 | 2026-12-16 | M1/M6 基准校准同步：新增 `docs/BENCHMARKS.md` 记录环境、复现命令、实测与偏差；更新 6.1 节校准说明与 10.2 节开放问题 3 状态；与 DESIGN v1.4 实现细节同步（版本交叉引用一致）。 |
| v1.6 | 2026-12-17 | 性能优化与 IPC 池化同步：6.1 节校准说明更新为 v1.6 实测（一元延迟与并发吞吐达标、大消息流式达标，小消息流式/单连接顺序吞吐偏差记录于 `BENCHMARKS.md` 并新增 `alloc_probe` 内存/分配口径）；澄清 IPC 为逻辑按调用隔离、物理 channel slot 池复用（BR-02/BR-09、开放问题 2/7 措辞同步）；更新与 DESIGN v1.5 的版本交叉引用。 |
| v1.7 | 2026-12-17 | 优化二轮同步：新增流式批量发送 API（`ResponseSink::send_batch`、`ClientStreamCall::send_batch`、`BidiCall::send_batch`、`RequestSink::send_batch`）需求；新增 `IpcConfig.max_inbox_publishers`（默认 48，1..=256）以约束 IPC 发现订阅连接表内存；6.1 节更新最新口径（TCP 并发吞吐 ≥100k/s、IPC 顺序吞吐 ≥90k/s、IPC 空闲端点 232 KB、TCP/IPC 每调用总分配 13.2/19.1 次均达阶段目标；单连接顺序 TCP 吞吐与小消息批量 TCP 偏差保留说明）；与 DESIGN v1.6 交叉引用一致。 |
| v1.8 | 2026-12-17 | 优化三轮同步：新增预编码流式帧批量 API（`encode_frame`/`send_encoded_batch`）；新增 `IpcConfig.max_borrowed_samples`（默认 8，1..=4096）约束每通道借用样本与活跃 slot 内存；6.1 节更新最新口径（TCP 顺序 32 µs / 32 并发 ~100k/s，IPC 顺序 13.6 µs / ~74k/s、32 并发 ~183k/s；TCP 服务端流预编码 558 MiB/s、客户端流批量 550 MiB/s、预编码 628 MiB/s 达到 500 MB/s 线；IPC 流式 0.77–4.64 GiB/s；空闲内存 TCP ~13.8 KB / IPC ~232 KB，IPC 活跃 slot ~3.38 MB，空闲 CPU ~0.66%，每调用总分配 TCP 12.2 / IPC 11.0 次）；与 DESIGN v1.7 交叉引用一致。 |
| v1.9 | 2026-12-17 | 优化第 4–6 轮同步：TCP 大帧/响应改为零拷贝分段写入（`STREAM_DATA` 分散写与 16 帧 `try_write_vectored` 快路径，减少大载荷复制与批量分片确认）并复用批量编码 scratch；IPC 小帧分段在栈上组装（避免每帧堆分配与逐字节闭包）；`IpcConfig.max_borrowed_samples` 默认由 8 调整为 16（活跃 slot 内存 ~3.44 MB 仍 <4 MiB，IPC 服务端流吞吐恢复至 ~0.7–1.5 GiB/s）；6.1 节更新最新口径（TCP 服务端流 `send_batch` 484 MiB/s ≈508 MB/s 达标，预编码 ~556 MiB/s；TCP 8×16 KiB ~1.30 GiB/s、8×64 KiB ~2.51 GiB/s；IPC 流式 ~0.68–4.52 GiB/s；每调用总分配保持 TCP 12.2 / IPC 11.0）；与 DESIGN v1.8 交叉引用一致。 |
| v1.10 | 2026-12-17 | 优化第 7–9 轮同步：TCP 流控唤醒改为按流登记 `Waker` 并在读任务批末定向唤醒（避免连接级 `notify_waiters` 抖动），32 并发一元吞吐提升至 ~105k 次/秒；IPC 服务端每调用 `ServerCallControl` 改为按 slot 复用 Arc（取消/超时调用标记槽位不可复用以避免旧管线误消费新调用前言，修复槽位复用竞态），每调用总分配由 IPC 11.0 降至 ~10.0；`bench_gate.py` 默认 3 次重复取中位数并对 <100 µs 指标使用 25% 噪声容差（其余 15%）；6.1 节更新 3 次中位数口径；与 DESIGN v1.9 交叉引用一致。 |
| v1.11 | 2026-12-17 | 单帧编码快路径与多进程验证同步：TCP 消息发送新增单 `MuxFrame` 编码帧快路径（≤2 KiB 线长栈内组装，单块大载荷用 2 个 `IoSlice` 零拷贝 `try_write_vectored`，信用预留/失败回退退款），替代每消息帧 `Vec` 分配与双重复制；新增独立子进程 IPC 崩溃清理测试；3 次中位数门禁下 TCP 一元 ~31.7 µs / ~106k 并发，TCP 服务端流逐消息 ~271 MiB/s、`send_batch` ~491 MiB/s（~514 MB/s），客户端流预编码 ~640 MiB/s；与 DESIGN v1.10 交叉引用一致。 |
| v1.12 | 2026-12-17 | 内置字符串/字节编码快路径同步：`String`/`str`/`Vec<u8>`/`[u8]` 的 `Encode` 改用 fh_data 借用源构造（`DocBuilder::with_source` + `bytes_borrowed`/`str_borrowed`）并预保留输出缓冲容量，消除 builder 复制与多次 `Vec` 扩容；3 次中位数下 TCP 客户端流 8×4 KiB 逐消息 ~490 MiB/s（~514 MB/s，达标）、服务端流逐消息 ~294 MiB/s、`send_batch` ~509 MiB/s，IPC 服务端流 32×1 KiB ~967 MiB/s、客户端流 ~1.27–1.83 GiB/s；与 DESIGN v1.11 交叉引用一致。 |
| v1.13 | 2026-12-17 | TCP 直写就绪探测与部分写回归同步：`fast_write_wire`/`fast_write_encoded_frame`/`fast_write_frame_refs` 优先直接 `try_write`/`try_write_vectored`，仅在 `WouldBlock` 时等待 `writable()` 后重试，减少连续小消息写入的异步就绪检查开销；新增长消息 + 4 KiB 发送缓冲的 `tcp_small_send_buffer_partial_writes_roundtrip` 测试覆盖部分写回退与顺序正确性；3 次中位数下 TCP 一元 ~31.7 µs / 32 并发 ~107k 次/秒，客户端流 8×4 KiB 逐消息 ~502 MiB/s（~526 MB/s）、服务端流逐消息 ~299 MiB/s、`send_batch` ~515 MiB/s，IPC 服务端流 32×1 KiB ~1.27 GiB/s、8×16 KiB ~5.41 GiB/s、客户端流 8×64 KiB ~5.33 GiB/s；与 DESIGN v1.12 交叉引用一致。 |
| v1.14 | 2026-12-17 | 内置标量直编与热路径减法同步：`String`/`str`/`Vec<u8>`/`[u8]`/整数/布尔/`f64` 的 `Encode` 直接手写 FhBin v2 头与标量记录（无 `DocBuilder` 中间节点分配与复制），新增逐字节一致性单元测试；TCP 单帧快路径统一走 `try_write_vectored` 去掉小帧 2 KiB 栈缓冲拷贝，`MuxConn` 增加原子 `closed_flag` 免去热路径关闭检查互斥锁；3 次中位数下 TCP 32 并发一元吞吐 ~116k 次/秒（达 115–120k 目标）、服务端流逐消息 ~318 MiB/s、`send_batch` ~560 MiB/s，客户端流逐消息 ~524 MiB/s，IPC 客户端流 8×64 KiB ~7.2 GiB/s、服务端流 8×16 KiB ~5.6 GiB/s；与 DESIGN v1.13 交叉引用一致。 |
| v1.15 | 2026-12-17 | 内置标量快速解码同步：`String`/`Vec<u8>`/整数/布尔/`f64` 的 `Decode`/`DecodeOwned` 增加 FhBin v2 标量记录直接解析快路径（规范 varint/UTF-8/长度精确校验），非标量或任何异常自动回退 `fh_data` 解码以保持错误语义；3 次中位数下 TCP 一元 ~31.3 µs、32 并发 ~119k 次/秒，服务端流逐消息 ~320 MiB/s（~335 MB/s）、`send_batch` ~572 MiB/s，客户端流 8×4 KiB 逐消息 ~527 MiB/s，IPC 服务端流 8×16 KiB ~6.25 GiB/s、客户端流 8×64 KiB ~7.87 GiB/s；与 DESIGN v1.14 交叉引用一致。 |
| v1.16 | 2026-12-17 | 第 10–12 轮优化同步：TCP 流打开合并为单次状态临界区、分散写上限扩展至 32 帧；IPC 客户端仅在对空闲槽位（闲置 >200 ms）复用前执行 `Node::try_cleanup_dead_nodes` 并清理 inbox 发布者缓存（避免热路径清理开销），独立子进程 SIGKILL 后后续调用稳定在 ~0.3 s 内映射 `Unavailable`；补充畸形标量解码回退测试；3 次中位数下 TCP 一元 ~31.2 µs / 32 并发 ~120k 次/秒、服务端流逐消息 ~324 MiB/s、`send_batch` ~580 MiB/s、客户端流 8×4 KiB 逐消息 ~529 MiB/s，IPC 服务端流 ~1.2–1.4 GiB/s（8×16 KiB ~4.66 GiB/s）、客户端流 8×64 KiB ~7.20 GiB/s；与 DESIGN v1.15 交叉引用一致。 |
| v1.17 | 2026-12-17 | 评审修复同步：标量快速解码拒绝非规范 FhBin 编码（短长度必须短标签、fixint 范围必须 fixint）并修正 fixint 快速范围为 `0x49..=0xe8`；TCP 分散写部分写在 >128 KiB 批次下只发送剩余字节避免重复；IPC 客户端在丢弃过期/关闭/失效槽位及检出返回 None 时触发死节点清理与 inbox 缓存清理（空闲阈值 25 ms），跨进程崩溃测试改为确定性测试时钟并严格断言 `Unavailable`；门禁延迟/吞吐容差分离（吞吐 25% 相对容差，8 µs 抖动仅用于 1–100 µs 延迟且封顶 40%）；同步 CHANGELOG/README/CLAUDE/DESIGN 版本交叉引用与 32 帧分散写描述；与 DESIGN v1.16 交叉引用一致。 |
| v1.18 | 2026-12-17 | 全量评审修复同步：TCP 接收缓冲与流内帧重组以声明的流/连接窗口为硬上限（单个流内帧超出窗口返回 `ResourceExhausted`）；发送信用以 RAII 守卫预留/提交/退款，取消与重置控制/信用归还取消安全；修复客户端 Drop/close/resolve 挂起流清理、服务端模式不匹配校验与截止时间优先级、未知 reset 码映射 `Unknown` 并保留原始码值；IPC 增加信用上限钳制、控制同步重试、发布者活性检测、未知信封版本 `Unimplemented` 与 PREAMBLE 错误发送 `CANCEL`；隐藏 `Preamble`/`TraceContext` 公共导出；整数与 serde 数值范围校验拒绝截断；宏支持显式方法生命周期并严格校验属性与 `register_fn`；tracing ERROR 事件在 INFO Span 关闭时仍输出；批量发送按 ≤1 MiB 线上字节分片刷新避免无界物化；门禁增加 PRD 绝对目标、编解码相对 80% 基线与缺失/损坏基线判定并在 PR 运行；与 DESIGN v1.17 交叉引用一致。 |
| v1.19 | 2026-12-17 | 二次全量评审修复同步：半窗口流控在等待下一 chunk 前强制刷出已消费信用，消除合法大帧死锁；请求流 reset/REFUSED 唤醒流式等待者并映射 `ResourceExhausted`；畸形响应前导仅影响可识别的等待者/连接协议错误；TCP 终态 STATUS 发送受截止时间/500 ms 超时约束，GOAWAY 冲刷有界，部分写任务与 open-stream 取消安全（OPEN 提交标记），重置清理重组缓冲；IPC 预编码帧/STATUS 受 `sample_payload_limit` 约束，配置下限提升至 522 字节，错误路径标记 slot 不可复用并发送 CANCEL，对端消失增加启动宽限期与地址感知命名空间/slot 键，控制消息未知版本映射 Unimplemented，拒绝路径排队并有界排空，活动中流不受 slot 空闲超时影响；健康探测失败不产生 `call.error`，serde map key/unit/enum 形态与 `()` 规范空对象+旧空载荷兼容；宏接收者校验与 raw 标识符修复；门禁禁止成功后自动覆盖基线、并发延迟阈值修正、Linux CPU 采样精度改进；与 DESIGN v1.18 交叉引用一致。 |
| v1.21 | 2026-12-17 | 第四轮全量评审修复同步：TCP 服务端 `release` 仅对入站单向请求流发送 `STOP_SENDING`，客户端 `finish`/响应等待容忍对端 `STOP_SENDING` 并保留远端 STATUS；`wait_reset` 覆盖 STOP_SENDING/本地 reset 且首个 reset 码生效，重复 `STREAM_RESET` 不覆盖；TCP 响应解码失败不再记录成功 Span，响应流在 PREAMBLE 前结束/失败时唤醒或按连接协议错误关闭；GOAWAY 仅统计已接受入站流、单调不增、原子快照并在立即关闭前有界刷新；DATA-after-FIN 在归还信用前校验连接窗口；并发 `finish` 以提交标记 + 通知避免 FIN 丢失；`open_stream_with_frames` 早于信用等待释放 open 锁；小 STREAM_DATA 复制到紧凑连接 slab 限制共享读缓冲放大；控制帧溢出改为有界 FIFO 队列 + 单冲刷任务；连接 reader/writer/keepalive 任务增加 panic 兜底关闭；读任务不再 await 入站流 channel；连接/握手/IPC 超时配置上限 24h 并做 `checked_add` 校验；IPC `channel_queue_capacity` 两端按服务上限协商为 min(local, peer)；服务端未知控制版本映射 `Unimplemented` 且终态 STATUS 不被 FIN 超时回滚；IPC 控制队列有界有序、拒绝等待改用异步信号量 + 关闭通知、响应前导版本/模式映射对齐 TCP、非 OK STATUS 与非终止尾部样本检查、本地错误不失效端点缓存、deadline 取消码不被覆盖；TCP 响应 PREAMBLE 校验期望调用模式；服务端终态后拒绝继续发送 MESSAGE/额外 unary 消息并保留编码 `ResourceExhausted`；宏自定义生命周期 `ServerMessage::Owned` 省略生命周期参数；门禁要求当前指标与基线键集合一致且字段合法（codec 仅时间合法），测试移除固定 sleep/轮询并新增加容错/早期响应/终态/生命周期/超时越界回归测试。 对应 DESIGN v1.20。 |
| v1.22 | 2026-12-17 | 阶段 B（gRPC 能力 Tier-1）同步：补齐 gRPC 1–16 全部标准状态码（AlreadyExists/PermissionDenied/FailedPrecondition/Aborted/OutOfRange/DataLoss/Unauthenticated）；新增调用级重试 `RetryPolicy`（最大尝试次数、指数退避+抖动、可重试状态码白名单、总预算）与 `CallOptions` 幂等/`wait_for_ready` 选项，仅一元幂等调用重试，Span 记录 `rpc.attempts` 与最终状态，对冲暂不默认启用；负载均衡新增 `PickFirst`、`ConsistentHash`、`LocalityAware` 与 `OutlierEjection`（连续失败指数冷却恢复），新增 feature `dns-resolver` 的 `DnsResolver`；健康检查新增按服务 `ServingStatus`（`__fh_rpc/health/<service>`，保留 `__fh_rpc/health`），优雅关闭先置 `NotServing` 再排空并使 LB 过滤非 Serving 端点；新增可选 TCP 载荷压缩（feature `compression-gzip`/`compression-zstd`，默认关闭，连接前导能力协商，仅压缩 MESSAGE/STATUS，失败/超限明确报错，IPC 默认不启用）。对应 DESIGN v1.21。 |
| v1.23 | 2026-12-17 | 阶段 C（性能对标与优化）同步：新增 tonic 0.12 同机对照 harness（`benchmarks/tonic_compare`，独立 workspace，不进入核心依赖/CI）与 `BENCHMARKS.md §4.7` 结论（fh_rpc TCP 顺序 ~31.7 µs vs tonic ~65.5 µs、32 并发 ~104k vs ~83k/s）；流式吞吐验收经评审明确以 `send_batch`/`send_encoded_batch` 批量口径为准（逐消息 `send` 偏差保留说明）；TCP 顺序单连接吞吐保留既有显式 waiver；TCP 客户端/服务端热路径采用惰性 deadline timer 避免就绪路径注册 Tokio timer；IPC 空闲轮询采用分层退避（控制循环上限 256 ms、接受循环上限 128/32 ms），空闲 CPU 降至 0.00%（≤0.2% 目标）；`IpcConfig.max_inbox_publishers` 默认 48→32 使空闲 IPC 端点降至 ~170.9 KB（≤200 KB 目标，<256 KB 硬预算）；活跃 slot≤3 MB 与每调用分配 TCP≤10–11/IPC≤8–9 目标尚未达成并记录于 `BENCHMARKS.md §3.6`；`bench_gate.py` 支持按平台标签基线（`benchmarks/baselines/darwin-arm64.json`、`linux-x86_64.json` 及环境快照模板）与 PR `--soft` 相对回归告警，CI 按平台缓存基线并保留绝对目标/预算硬门禁。对应 DESIGN v1.22。 |
| v1.24 | 2026-12-17 | 阶段 D（生态与体验）同步：新增可选独立 crate `fh_rpc_ext`（断路器失败率/连续失败阈值、半开探测、并发/速率限制、全局重试预算与 `ResilientClient` 重试联动；不修改核心 API）与 `fh_rpc_typed`（基于 serde/fh_data FhBin v2 的 `Typed<T>` 强类型消息，嵌套结构/枚举/Option 往返与 `DocBuf` 透明互转（复用 FhBin 字节，非零分配））；新增核心只读内省 `Server::services`/`Server::diagnostics` 与 `Client::diagnostics`（仅注册/端点摘要，不暴露 Preamble/TraceContext/私有字段、无元数据通道）；新增 OTel/Prometheus 指标导出、内省与横切包装 cookbook 示例及 `docs/COOKBOOK.md`；`#[fh_rpc::service]` 新增方法级 `idempotent`/`default_deadline_ms`/`compression` 属性并补齐 trybuild 正反例与 doctest 编译校验。核心公共边界不变（无元数据/拦截器/TLS/鉴权/IDL）。对应 DESIGN v1.23。 |
| v1.25 | 2026-12-17 | 阶段 E（1.0 稳定化与可靠性加固）同步：1.0.0-rc.1 版本与 tag；故障注入矩阵（服务端流中 SIGKILL、客户端进程崩溃、半开连接、慢消费者背压恢复、IPC 槽位复用取消/超时交错、`max_inbox_publishers` 边界、随机交错信用/slot 池属性测试）与长稳示例 `examples/soak.rs`；只读公共 API 快照锁 `api/*.api` 与 `scripts/api_snapshot.py`、SemVer/弃用策略、发布检查清单（`docs/RELEASE.md`）、覆盖率基线与 CI 作业（`docs/COVERAGE.md`，行 76.92%）及 IPC 共享内存权限隔离部署说明（`docs/DEPLOYMENT.md`，不含 TLS 方案）；Windows 评估记录；新增 `quickstart`/`retry_and_transport` 示例与 README 快速开始编译校验测试；核心公共 API 边界、线协议与依赖清单不变；`fh_data` 本地路径+版本依赖约束下提供 1.0.0-rc.1 源码发布包脚本与宏 crate 独立打包。对应 DESIGN v1.24。 |
| v1.26 | 2026-12-17 | 第五轮全量评审 19 项整改同步：修复一元大请求（>流窗口）服务端早退时的双向流死锁与 STOP_SENDING 接收中断；协议版本升至 2 显式版本化压缩能力；解压受接收窗口约束且移出全局锁、zstd 窗口限制；IPC 低借用上限、COMPRESSED 标志拒绝、控制码全空间与迟到样本忽略；重试/wait_for_ready 默认截止时间与预算/幂等/来源校验、本地错误不计端点失败；OutlierEjection 过滤应用错误并半开单探针；流式结果观测与 wait_for_ready；resolver 截止时间/取消、端点退役与连接自动关闭、诊断作用域与健康缓存修正、关闭 active_calls 门控；宏生命周期与接收者借用修复；fuzz 入口与 API 快照字段/变体锁；文档/基准/DEV_PLAN 一致性修正与覆盖率 CI 对齐。对应 DESIGN v1.25。 |
| v1.27 | 2026-12-17 | 第六轮全量评审 17 项整改同步：IPC 流式按有效 `max_borrowed_samples` 自适应复制并释放共享内存样本（含服务实际静态配置不一致场景），修正 STATUS 后尾帧检测、early reject/queue=1 信用归还与远端 FIN 感知；响应 PREAMBLE 畸形/类型错误唤醒挂起流式调用；解压输出纳入连接级接收内存预算，zstd 窗口超限归类 `ResourceExhausted`；重试/LB 探针令牌租约、旧结果隔离、端点移除清理、远端响应重置被动失败；默认截止时间校验与流式/流式重试总预算执行、关闭感知等待、选择器本地配置错误不触发重试/剔除；扩展韧性层有界窗口、中性计数、半开探针与令牌预算/限流时钟修正；协议细节集中 reset 映射、响应流 Uni 校验、STATUS 失败兜底、尾帧 RESET 与 STOP_SENDING 修正、健康检查精确跳过、messages_sent 成功计数与 resolver 端点池清理；宏 `'_` 生命周期独立展开；文档、基准、脚本与测试门禁一致性修正。对应 DESIGN v1.26。 |
| v1.28 | 2026-12-17 | 第七轮全量评审 22 项整改同步：IPC 远端 FIN 唤醒请求信用阻塞发送者、server-stream 发送失败保留已入队 STATUS、manual dispatch/queue=1 早退不死锁与拒绝等待队列有界不丢弃、客户端 close 取消在途调用与 handler、端点移除后 in-flight slot 代际校验不复写池；一元调用 drop 释放 LB 半开探针；响应前导前 RESET/未知 call_id 唤醒挂起并以取消历史避免误伤；解压按连接窗口合并线上字节/工作区/输入/实际容量预算；zstd 按结构化错误码归类窗口超限；`reset_code_for_error`/`ProtoError::reset_code`/终态 STATUS 失败映射修正与 backoff 时长校验；扩展韧性层 neutral 释放半开槽、准入前 permit 中性、`record_at` 半开语义、`minimum_calls <= 4096`、重试预算后置扣减、取消/截止优先就绪等待；`LocalityAware` 令牌转发与 `OutlierEjection` 移除端点迟到结果隔离；`STOP_SENDING` 语义文档与 `StreamLifecycle` 修正；宏输入实际生命周期计数与泛型参数顺序；API 快照纳入 doc(hidden) 项、测试端口竞态/墙钟断言/真实 sleep 清理与 CI 扩展 clippy。对应 DESIGN v1.27。 |
| v1.29 | 2026-12-18 | 第八轮全量评审 25 项整改同步：解压 workspace/声明输出与连接内存预算（含读缓冲/线上字节/in-flight）防叠加、严格 gzip/zstd 帧校验与精确窗口错误分类、块大小几何扩容与压缩 fuzz 变上限；响应流 PREAMBLE 前 RESET 隔离与严格响应前导；IPC close/generation/slot 复用竞态、控制错误优先级、拒绝等待队列、early FIN 批量容忍、本地取消保留端点池、一元单消息；Mux 有限批量发送、pre-send 标记与 LB 令牌/墓碑界限；流式 wait_for_ready 仅 pre-send、宏泛型明确拒绝、兼容 API 弃用恢复；扩展韧性层时钟/窗口/中性 drop/速率令牌退还；PREAMBLE 头 flags 归零与 reset 映射统一；文档一致性与测试确定性/去端口竞态修正。对应 DESIGN v1.28。 |
| v1.30 | 2026-12-18 | 第九轮全量评审 19 项整改同步：压缩读预算门控按实际占用/单帧 Mux 头余量计算并采用有界读，消除 64 KiB 最小连接窗口满窗口帧死锁；入站内存检查改用真实流接收缓冲忽略未归还 pending credit；gzip 自解析无分配头 + 48 KiB workspace，zstd workspace 纳入运行时 DCtx/流缓冲并以真实最小 64 KiB 窗口明确 zstd 需更大连接窗口；解压预留动态读取当前线上占用并校验在途 inflight；IPC 控制未知版本错误优先于关闭态、拒绝队列改有界 mpsc + 固定 worker + 去重 + 关闭响应、终态发布前退休请求读取、控制队列满唤醒信用等待者并检查槽位关闭、关闭中断不覆盖真实错误；响应 PREAMBLE 分段 RESET 唤醒与无 PREAMBLE reset 隔离唤醒、迟到 method_name 不误伤连接；流式/非幂等 fallback 发送与 UNARY 未发送响应错误标记 pre-send；嵌套 token-aware LB 令牌映射；多批次信用按批提交并退还未发送余额；初始打开批量改为有界 fallback 不物化巨量帧向量；非法服务端 stream_id 下界校验、去重 Deadline abort 与 ResourceExhausted 映射统一；扩展 RateLimiter 支持 std/tokio 时间戳、RetryBudget 精度/上界、零分配 Cancelled、chronological consecutive、pre-send 本地拒绝退速率令牌；宏拒绝 impl Trait/Trait 泛型；测试代理竞态与弱断言修正；API 快照纳入 deprecation/attrs；CHANGELOG/RELEASE/DESIGN/BENCHMARKS/DEV_PLAN 文档修正。对应 DESIGN v1.29。 |
| v1.31 | 2026-12-18 | 第十轮全量评审 19 项整改同步：压缩控制帧读预算按 14+8 字节余量放行、解压预算原子预留且已交付解压消息不占预算、压缩配置校验按 2×stream_recv_window+workspace（gzip 48 KiB/zstd 128 KiB）拒绝不可用窗口；IPC 早期控制错误/控制消息不丢失且服务端错误优先于取消、有界拒绝 worker 快速检测双订阅者且接受循环非阻塞入队；TCP 响应前导前失败仅隔离最旧挂起调用并记录取消历史、请求流按需 reset、pre-send 标记修正、迟到前导/终态 reset 去重、Status 重置码映射；IPC 未知版本优先级、finish_send 终态校验、resolver 关闭可中断且不重填缓存、流式传输选择健康/LB 记账；扩展 RateLimiter 统一 std/tokio 暂停时钟、在途 drop 令牌不退还、pre-send 判定、断路器独立连续失败计数与事件时间冷却、RetryBudget epsilon 一致；宏拒绝生命周期泛型 trait 并补 UI 反例；恢复 rc.1 ProtoError 变体；API 快照去除源码 span；测试去真实等待/墙钟断言并补 1 KiB 窗口/压缩边界用例。对应 DESIGN v1.30。
| v1.32 | 2026-12-18 | 第十一轮全量评审 13 项整改同步：压缩读门控分离数据预留与 22 字节控制 slack，数据准入超预算流级拒绝/背压而非关闭连接，超窗帧头部 precheck 立即协议关闭；zstd 配置校验采用运行时 unknown-size 流式 workspace 公式；服务端并发上限校验 Semaphore::MAX_PERMITS；IPC 控制路由加锁消除 early-error/pending/current 竞态、保留未来通道控制、fresh slot 保留拒绝 STATUS、early 控制错误优先于资源/路由检查；无归属 reset 改连接级协议错误、静默移除记录取消历史；IPC per-call 已提交帧 pre-send 判定、本地编码/selector 标记与发送重试观察 FIN/peer-gone；Mux reset/abort_response 去重与集中 reset 映射；stream open 在 open_lock 外预取 writer permit；ext RateLimiter std 时间线确定性、单调发送令牌、RetryBudget 舍入修正；cleanup throttle 100 ms；配置注释/文档/测试与 CI 压缩 feature 矩阵同步。对应 DESIGN v1.31。


本文档为需求基线。需求变更须同步更新 README 与验收标准；实现与文档不一致时，应先修订文档并说明理由。
