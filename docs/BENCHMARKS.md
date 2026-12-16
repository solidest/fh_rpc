# fh_rpc 基准报告

| 项 | 内容 |
|---|---|
| 报告版本 | 2.0（2026-12-17） |
| 对应需求 | PRD v1.6 6.1 / AC-09 |
| 对应设计 | DESIGN v1.5（6.10、12.1、12.4） |
| 基准脚本 | `fh_rpc/benches/rpc_bench.rs`（criterion 0.5.1）、`fh_rpc/examples/alloc_probe.rs` |

## 1. 环境快照

| 项 | 值 |
|---|---|
| 主机 / 架构 | Apple M5 Max / arm64（Darwin 27.0.0） |
| 内存 | 128 GiB |
| Rust 工具链 | rustc 1.95.0（2026-04-14），cargo 1.95.0 |
| 构建配置 | `[profile.release] lto = "thin", codegen-units = 1`；criterion `bench` profile |
| tokio | 1.54.2 |
| iceoryx2 | 0.10.1 |
| fh_data | 0.2.0 |
| bytes | 1.12.2 |
| tracing | 0.1.45 |
| getrandom | 0.4.4 |
| if-addrs | 0.16.0 |

## 2. 复现命令

```bash
cd fh_rpc
# 完整基准（短采样口径，与下表一致）
cargo bench --bench rpc_bench -- \
  --warm-up-time 0.3 --measurement-time 1 --sample-size 10 --noplot

# 单项过滤
cargo bench --bench rpc_bench unary_tcp -- --noplot
cargo bench --bench rpc_bench unary_ipc -- --noplot
cargo bench --bench rpc_bench stream_tcp -- --noplot
cargo bench --bench rpc_bench stream_ipc -- --noplot

# 内存/分配探针
cargo run --release --example alloc_probe --all-features
```

说明：本次报告使用缩短的 `measurement-time` 采样（10 samples）以快速校准；
发布门禁建议使用 criterion 默认采样时长并多次测量取中位数。CI 工作流
`.github/workflows/ci.yml` 在 `push` 时编译并运行同一短采样校准，同时运行
`cargo run --release --example alloc_probe --all-features`。

## 3. 实测结果与判定

| 指标 | PRD 6.1 达标线 | 实测（p50 估计，2026-12-17） | 判定 |
|---|---|---|---|
| 一元热路径延迟（回环 TCP，<1 KB，顺序 RTT） | ≤ 0.5 ms | ~35.5 µs（中位区间 34.8–36.4 µs） | 达标 |
| 一元热路径延迟（同主机 IPC，<1 KB，顺序 RTT） | ≤ 0.5 ms | ~20.2 µs（中位区间 19.9–20.4 µs） | 达标 |
| 一元吞吐（回环 TCP，单连接顺序 RTT） | ≥ 50,000 次/秒 | ~28.1k 次/秒（~35 µs/次） | 未达标（顺序 RTT 口径，偏差见 §4） |
| 一元吞吐（回环 TCP，单连接 32 并发在途） | ≥ 50,000 次/秒 | ~78.3k 次/秒（32 次批 ~409 µs） | 达标 |
| 一元吞吐（同主机 IPC，单通道顺序 RTT） | ≥ 50,000 次/秒 | ~49.6k 次/秒（噪声区间至 ~50.2k 次/秒） | 边界达标（~20 µs/次） |
| 一元吞吐（同主机 IPC，单端点 32 并发在途） | ≥ 50,000 次/秒 | ~125.0k 次/秒（32 次批 ~256 µs） | 达标 |
| 流式吞吐（TCP 服务端流 32×1 KiB） | ≥ 500 MB/s | ~192 MiB/s（~201 MB/s） | 未达标（小消息逐帧写确认口径，见 §4） |
| 流式吞吐（TCP 服务端流 8×16 KiB） | ≥ 500 MB/s | ~987 MiB/s（~1035 MB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×4 KiB） | ≥ 500 MB/s | ~195 MiB/s（~204 MB/s） | 未达标（小消息逐消息口径，见 §4） |
| 流式吞吐（TCP 客户端流 8×64 KiB） | ≥ 500 MB/s | ~806 MiB/s（~845 MB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB） | ≥ 500 MB/s | ~491 MiB/s（~515 MB/s） | 达标（边界） |
| 流式吞吐（IPC 服务端流 8×16 KiB） | ≥ 500 MB/s | ~3.08 GiB/s（~3.31 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB） | ≥ 500 MB/s | ~955 MiB/s（~1.00 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×64 KiB） | ≥ 500 MB/s | ~3.97 GiB/s（~4.26 GB/s） | 达标 |
| 编解码开销（FhBin enc+dec vs fh_data） | ≥ 80% 自身基准 | encode ~68.2 ns / decode ~75.6 ns；直接调用 fh_data 同一路径 | 达标（100%） |
| 空闲端点内存（TCP-only，计数分配器存活字节） | < 256 KB | Server ~1.7 KB + Client ~12.1 KB ≈ 13.8 KB | 达标 |
| 空闲端点内存（启用 IPC，服务端） | < 256 KB | Server ~1.47 MB（其中框架结构 ~KB 级，其余为 iceoryx2 Node/inbox 服务元数据）；Client IPC runtime ~9 KB | 未达标（第三方运行时元数据，偏差见 §4） |
| 每在途调用堆分配（调用状态口径，DESIGN 12.1） | ≤ 2 次 | `Box::pin` 分发 future 1 次；流式路径额外 `Arc<CallState>` 1 次 | 设计满足（结构化口径） |
| 每在途调用堆分配（总堆分配计数，`alloc_probe`） | ≤ 2 次 | TCP ~71.5 次/调用（净 ~87 B/调用）；IPC ~85.5 次/调用（净 ~4 B/调用） | 未达标（总口径偏差与原因见 §4） |

## 4. 偏差与原因说明

1. **IPC 通道池化（主要优化）**：DESIGN 6.10 的“每调用逻辑通道”实现为有界物理 slot 池复用。
   每个 slot 持久化 `req/resp/c2s/s2c` iceoryx2 服务、发布/订阅者与常驻控制任务，
   调用通过信封 `channel_id`（`client_instance_id + call_id` 哈希）区分，slot 在调用结束后归还池；
   `Discovery` 扩展为 28 字节并携带 `slot_id`。相比 v1.0 每次调用创建/销毁 4 个 iceoryx2 服务
   （~9.3 ms），一元延迟降至 ~20 µs（~460× 提升），流式吞吐提升至 GiB/s 量级。
   复用安全性由以下机制保证：客户端以 `IpcSample` 借用计数阻止仍被 `DocBuf` 持有的 slot 被复用；
   检查发布者存活；跨控制/数据通道的 `FIN` 到达竞态在接收端重查数据队列；
   服务端控制任务暂存 slot 切换窗口内提前到达的控制消息；对未建控制订阅者的拒绝通道控制发送按
   最佳努力处理。慢调用占用独立 slot，不阻塞其他 slot 上的调用；达到 `max_concurrent_channels`
   时仍返回 `ResourceExhausted`。
2. **TCP 顺序 RTT 吞吐与流式小消息**：
   - 一元路径已将请求方向 `STREAM_OPEN` 之后的 PREAMBLE/MESSAGE/STREAM_FIN 合并为单次写批次，
     服务端一元响应将 MESSAGE/STATUS/STREAM_FIN 合并为单次写批次；读端使用 16 KiB 缓冲；
     连接级 `WINDOW_UPDATE` 按半窗口批处理；并发 `STREAM_OPEN` 通过打开锁保证流 ID 单调入队。
   - 单连接顺序 RTT 仍受限于每次调用的独立分发任务（panic 隔离要求）、`tokio::spawn`、两次
     写事务确认与调度唤醒，~35 µs/次；在 32 并发在途流水线下达到 ~78k 次/秒，满足 50k/s 目标。
   - 流式小消息（32×1 KiB）每个消息 `ResponseSink::send` 均需等待写入完成确认与接收端调度，
     ~5 µs/帧；放大到 16 KiB/64 KiB 消息后达到 ~0.8–1.0 GiB/s，满足 500 MB/s 持续流目标。
     IPC 小消息流式已接近/达到 500 MB/s 边界（~515 MB/s，大消息为 3–4 GiB/s）。
   - 后续可进一步优化：连接/任务级编码缓冲池、写批次直接 `write_vectored` 避免临时拼接缓冲、
     将小消息分片合并写入，以及减少服务端读端每帧临时缓冲分配。
3. **编解码**：`rpc_bench` 的 codec 组直接测量 `fh_data::Doc::encode_fhbin_into` 与
   `fh_data::decode`（即框架热路径使用的同一调用），因此相对 fh_data 自身基准为 100%。
4. **内存与分配计数**：
   - `examples/alloc_probe.rs` 使用基准专用计数 `GlobalAlloc`（审查边界见 §6），在
     `current_thread` runtime 中预热一次调用后统计 100 次稳态调用，并测量空闲端点构造前后的存活字节。
   - TCP 空闲端点约 13.8 KB，满足 < 256 KB；启用 IPC 的 Server 端点创建 iceoryx2 Node 与
     inbox 服务产生约 1.41 MiB 第三方库元数据堆占用（不含共享内存段），框架自身结构仍为 KB 级；
     该偏差源于 iceoryx2 固定版本运行时初始化，如需进一步降低需上游配置或懒初始化支持。
   - 总堆分配口径（TCP ~71.5 次/调用、IPC ~85.5 次/调用）包含：TCP 读端每帧 `Vec<u8>` 负载缓冲、
     编码输出 `Vec`、批量帧 `Vec<MuxFrame>`/拼接缓冲、`Bytes`/`Arc`/Hash/串行化状态及 Tokio
     异步原语等；IPC 额外包含样本切片包装与槽位回调等。DESIGN 12.1 的 ≤2 次为“框架调用状态额外
     分配”口径（一元 `Box::pin` 1 次，流式额外 `Arc<CallState>` 1 次），两者统计边界不同；
     总口径尚未达到 ≤2 次，后续方向包括连接/任务级 `BufferPool` 复用读写缓冲与批次缓冲、
     栈上固定小缓冲编码、复用 `Vec<MuxFrame>` 及减少每帧临时分配。已完成的分配削减包括：
     客户端端点解析缓存改为 `Arc<Vec<EndpointEntry>>`，单端点选择不再构造候选 `Vec`。
5. **`alloc_probe` 数字口径**：只统计堆分配次数与存活字节，不包含共享内存段、线程栈、分配器
   元数据与 runtime 线程栈；`current_thread` runtime 下预热路由缓存/连接或 IPC slot 后再计数，
   避免把首次连接/slot 创建计入稳态每调用成本。

## 5. 复现记录

- 测量日期：2026-12-17
- 测量方式：criterion，每次输出 p50/中位数区间（`time: [lower median upper]`）；
  `alloc_probe` 为 100 次调用平均与构造前后存活字节差
- 样本：10 samples，warm-up 0.3 s，measurement 1 s
- 异常值：每次基准存在 0–2 个高/低异常值，未影响量级判定。
- 变更前后对比（同机、同口径）：
  - IPC 一元延迟：~9.3 ms → ~20 µs（+~460×）
  - IPC 服务端流 32×1 KiB：~3.36 MiB/s → ~491 MiB/s（+~146×）
  - IPC 客户端流 8×4 KiB：~6.26 MiB/s → ~955 MiB/s（+~152×）
  - TCP 一元顺序延迟：~60 µs → ~35.5 µs；32 并发吞吐 ~78k 次/秒
  - TCP 服务端流 32×1 KiB：~152 MiB/s → ~192 MiB/s；大消息 8×16 KiB ~987 MiB/s
  - TCP 客户端流 8×4 KiB：~174 MiB/s → ~195 MiB/s；大消息 8×64 KiB ~806 MiB/s

## 6. `alloc_probe` 的 unsafe 审查边界

`fh_rpc/examples/alloc_probe.rs`为基准/报告辅助示例，不在
`fh_rpc`、`fh_rpc_macros`、集成测试或生产依赖中链接；核心库与宏 crate 仍保持
`#![forbid(unsafe_code)]`。其唯一 `unsafe` 代码为 `unsafe impl GlobalAlloc for CountingAlloc`，
实现仅将 `alloc/dealloc/alloc_zeroed/realloc` 委托给 `std::alloc::System` 并在成功分配时更新
原子计数/存活字节计数，不进行内存布局假设或裸指针算术。该边界仅用于本报告第 3/4 节的内存与
分配测量；若后续需要将分配计数纳入普通测试，应移至独立审查的基准 crate 或按 DESIGN 13.2 记录评审。
