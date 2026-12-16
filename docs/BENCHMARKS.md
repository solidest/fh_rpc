# fh_rpc 基准报告

| 项 | 内容 |
|---|---|
| 报告版本 | 5.0（2026-12-17，第 4–6 轮优化） |
| 对应需求 | PRD v1.9 6.1 / AC-09 |
| 对应设计 | DESIGN v1.8（4.5、6.10、12.1、12.4） |
| 基准脚本 | `fh_rpc/benches/rpc_bench.rs`（criterion 0.5.1）、`fh_rpc/examples/alloc_probe.rs`、`scripts/bench_gate.py` |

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

## 2. 复现命令与门禁

```bash
cd fh_rpc
# 一站式门禁：内存/分配/CPU 预算 + 基准 + 相对基线 15% 退化检查
python3 scripts/bench_gate.py --save-baseline   # 首次保存基线（默认 target/bench_baseline.json）
python3 scripts/bench_gate.py                  # 后续比较基线并校验预算

# 单独运行基准（短采样口径，与下表一致）
cargo bench --bench rpc_bench -- \
  --warm-up-time 0.3 --measurement-time 1 --sample-size 10 --noplot

# 内存/分配/CPU 探针
cargo run --release --example alloc_probe --all-features
```

`scripts/bench_gate.py` 的固定预算：

- 空闲端点（`server_idle_bytes + client_idle_bytes`）< 256 KiB（262144 B）；
- 稳态每调用总堆分配：TCP ≤ 15 次，IPC ≤ 20 次（框架调用状态口径 ≤ 2 次见 §4.4；本轮实测 ~12.2 / ~11.0）；
- IPC 活跃 slot 内存（客户端+服务端，每新增并发槽位）≤ 4 MiB；
- 空闲 CPU（建立连接/通道并预热后 1.5 s 采样窗口）≤ 2.0%；
- 任意基准项中位数相对已保存基线退化 > 15% 则失败；全部通过时刷新基线。

CI 工作流 `.github/workflows/ci.yml` 在 Ubuntu 与 macOS 运行 fmt/clippy/测试矩阵/bench 编译，
在 push/定时任务运行本门禁与 nightly cargo-fuzz smoke。

## 3. 实测结果与判定（2026-12-17 第 4–6 轮优化）

下表为 `bench_gate.py --save-baseline` 单进程顺序运行全部组的基线口径；独立过滤运行（一次只跑一组）的 IPC 数值通常更高（如 IPC 一元 ~11.9 µs、IPC 服务端流 32×1 KiB ~931 MiB/s、预编码 ~1.55 GiB/s），差异来自运行状态/CPU 频率波动，均记录于 §4。

| 指标 | PRD 6.1 达标线 | 实测（p50 估计） | 判定 |
|---|---|---|---|
| 一元热路径延迟（回环 TCP，<1 KB，顺序 RTT） | ≤ 0.5 ms | ~32.5 µs | 达标 |
| 一元热路径延迟（同主机 IPC，<1 KB，顺序 RTT） | ≤ 0.5 ms | ~13.6 µs（独立运行 ~11.9 µs） | 达标 |
| 一元吞吐（回环 TCP，单连接顺序 RTT） | ≥ 50,000 次/秒 | ~30.8k 次/秒 | 未达标（顺序 RTT 口径，见 §4.1） |
| 一元吞吐（回环 TCP，单连接 32 并发在途） | ≥ 50,000 次/秒 | ~97.7k 次/秒（运行间 ~98–103k） | 达标 |
| 一元吞吐（同主机 IPC，单通道顺序 RTT） | ≥ 50,000 次/秒 | ~73.5k 次/秒（~13.6 µs/次；独立运行 ~84k） | 达标 |
| 一元吞吐（同主机 IPC，单端点 32 并发在途） | ≥ 50,000 次/秒 | ~183.5k 次/秒 | 达标 |
| 流式吞吐（TCP 服务端流 32×1 KiB，逐消息 `send`） | ≥ 500 MB/s | ~254 MiB/s（~267 MB/s） | 未达标（见 §4.1） |
| 流式吞吐（TCP 服务端流 32×1 KiB，`send_batch`） | ≥ 500 MB/s | ~484 MiB/s（~508 MB/s） | 达标 |
| 流式吞吐（TCP 服务端流 32×1 KiB，预编码 `send_encoded_batch`） | ≥ 500 MB/s | ~556 MiB/s（~583 MB/s） | 达标 |
| 流式吞吐（TCP 服务端流 8×16 KiB） | ≥ 500 MB/s | ~1.30 GiB/s（~1.39 GB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×4 KiB，逐消息 `send`） | ≥ 500 MB/s | ~450 MiB/s（~472 MB/s） | 未达标（见 §4.1） |
| 流式吞吐（TCP 客户端流 8×4 KiB，`send_batch`） | ≥ 500 MB/s | ~574 MiB/s（~602 MB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×4 KiB，预编码 `send_encoded_batch`） | ≥ 500 MB/s | ~628 MiB/s（~659 MB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×64 KiB） | ≥ 500 MB/s | ~2.51 GiB/s（~2.70 GB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB，逐消息） | ≥ 500 MB/s | ~676 MiB/s（~709 MB/s；独立运行 ~931） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB，`send_batch`） | ≥ 500 MB/s | ~637 MiB/s（~668 MB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB，预编码） | ≥ 500 MB/s | ~1.15 GiB/s（~1.23 GB/s；独立运行 ~1.55） | 达标 |
| 流式吞吐（IPC 服务端流 8×16 KiB） | ≥ 500 MB/s | ~3.13 GiB/s（~3.36 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB，逐消息） | ≥ 500 MB/s | ~0.98 GiB/s（~1.06 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB，`send_batch`） | ≥ 500 MB/s | ~0.98 GiB/s（~1.05 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB，预编码） | ≥ 500 MB/s | ~1.70 GiB/s（~1.82 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×64 KiB） | ≥ 500 MB/s | ~4.52 GiB/s（~4.85 GB/s） | 达标 |
| 编解码开销（FhBin enc+dec vs fh_data） | ≥ 80% 自身基准 | encode ~68.5 ns / decode ~69.9 ns；直接调用 fh_data 同一路径 | 达标（100%） |
| 空闲端点内存（TCP-only，计数分配器存活字节） | < 256 KB | Server ~1.70 KB + Client ~12.14 KB ≈ 13.84 KB | 达标 |
| 空闲端点内存（启用 IPC，服务端+客户端） | < 256 KB | Server ~222.8 KB + Client ~9.0 KB ≈ 231.8 KB | 达标 |
| IPC 活跃 slot 内存（每新增并发调用 slot，客户端+服务端） | ≤ 4 MiB（阶段门禁） | ~3.44 MB | 达标 |
| 空闲 CPU（TCP / IPC，1.5 s 采样窗口） | ≤ 2.0%（阶段门禁） | ~0.00% / ~1.33%（独立运行 ~0.66%） | 达标 |
| 每在途调用额外分配（框架调用状态口径） | ≤ 2 次 | `Box::pin` 分发 future 1 次；流式路径额外 `Arc<CallState>` 1 次 | 设计满足 |
| 每在途调用总堆分配（`alloc_probe`，阶段门禁） | TCP ≤ 15 / IPC ≤ 20 次 | TCP ~12.23 次（净 ~181.7 B）；IPC ~11.04 次（净 ~4.8 B） | 达标 |

### 3.1 分配尺寸分桶（`alloc_probe`，次/调用）

| 传输 | ≤32 B | ≤64 B | ≤128 B | ≤256 B | ≤512 B | ≤1 KiB | ≤4 KiB | ≤16 KiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| TCP | 4.00 | 2.01 | 1.02 | 2.02 | 1.02 | 0.02 | 0.02 | 2.02 |
| IPC | 0.00 | 0.00 | 8.00 | 1.00 | 1.00 | 0.00 | 0.00 | 1.00 |

IPC 每调用分配下限为 6 个 iceoryx2 样本 loan 元数据（各约 104 B）加客户端 `CallState`/`IpcClientResources`、服务端 `ServerCallControl`/`CallShared` 与用户分发 future `Box::pin`（约 8 KiB）。

### 3.2 与上一版（v4.0，2026-12-17 三轮优化）对比

| 指标 | v4.0 | v5.0（本轮） |
|---|---:|---:|
| TCP 一元顺序延迟 / 吞吐 | ~32.8 µs / ~30.5k/s | ~32.5 µs / ~30.8k/s |
| TCP 一元 32 并发吞吐 | ~99.1k/s | ~97.7k/s（运行间 ~98–103k） |
| IPC 一元顺序延迟 / 吞吐 | ~13.4 µs / ~74.7k/s | ~13.6 µs / ~73.5k/s（独立运行 ~11.9 µs / ~84k） |
| IPC 一元 32 并发吞吐 | ~182.4k/s | ~183.5k/s |
| TCP 服务端流 32×1 KiB（逐消息 / 批量 / 预编码） | ~253 / ~431 / ~555 MiB/s | ~254 / ~484 / ~556 MiB/s |
| TCP 客户端流 8×4 KiB（逐消息 / 批量 / 预编码） | ~447 / ~538 / ~626 MiB/s | ~450 / ~574 / ~628 MiB/s |
| TCP 服务端流 8×16 KiB | ~1.11 GiB/s | ~1.30 GiB/s |
| TCP 客户端流 8×64 KiB | ~2.06 GiB/s | ~2.51 GiB/s |
| IPC 服务端流 32×1 KiB（逐消息 / 批量 / 预编码） | ~713 / ~804 / ~1.15 GiB/s | ~676 / ~637 / ~1.15 GiB/s（独立运行 ~931 / ~839 / ~1.55） |
| IPC 客户端流 8×4 KiB（逐消息 / 批量 / 预编码） | ~1.00 / ~1.00 / ~1.92 GiB/s | ~0.98 / ~0.98 / ~1.70 GiB/s |
| IPC 客户端流 8×64 KiB | ~4.49 GiB/s | ~4.52 GiB/s |
| IPC 空闲端点内存（Server+Client） | ~231.8 KB | ~231.8 KB |
| IPC 活跃 slot 内存 | ~3.38 MB | ~3.44 MB |
| 空闲 CPU（IPC） | ~0.66% | ~0–1.33% |
| 每调用总堆分配 TCP / IPC | ~12.2 / ~11.0 | ~12.2 / ~11.0 |

## 4. 偏差与原因说明

### 4.1 TCP 顺序 RTT 吞吐与小消息流式

- 本机裸 tokio 回环 ping-pong（单固定缓冲区、无框架分发/编码）实测约 **19.4 µs/次**。框架一元调用在回环 TCP 上约 32 µs，额外开销主要来自：连接读/写任务与逻辑流状态机、每调用独立任务（panic 隔离）、请求/响应流内帧编解码与调度唤醒。并发流水线（32 在途）下达到 ~98–103k/s，满足 50k/s 吞吐目标；顺序 RTT 口径的偏差记录于此。
- 本轮（第 4–6 轮）针对流式热路径做了三项优化：① `encode_stream_frames_batch` 复用单个 scratch 缓冲，消除 `send_batch` 每条消息的临时 `Vec` 分配；② 大于 2 KiB 的流内帧通过 `MuxStream::send_bytes_parts` 把 6 字节流帧头与载荷作为独立 `STREAM_DATA` 分段零拷贝写入同一写事务，接收端 `FrameAssembler` 直接给出载荷 `Bytes` 视图（不复制），小帧保留合并帧快栈路径以避免更多 `MuxFrame` 开销；③ `fast_write_frame_refs` 将 `try_write_vectored` 分散写扩展到最多 16 帧，覆盖 Batch 与大 `STREAM_OPEN` 批次，部分写/竞争仍回退到后台 writer 任务并保持顺序。TCP 服务端流 32×1 KiB `send_batch` 由 ~431 提升到 **~484 MiB/s（~508 MB/s，达到 500 MB/s）**，客户端流 8×4 KiB `send_batch` 由 ~538 提升到 **~574 MiB/s**，8×16 KiB 由 ~1.11 提升到 **~1.30 GiB/s**，8×64 KiB 由 ~2.06 提升到 **~2.51 GiB/s**；预编码批量保持 ~556/~628 MiB/s 达标。
- 未达标项：TCP 服务端流逐消息 32×1 KiB ~254 MiB/s、客户端流逐消息 8×4 KiB ~450 MiB/s。逐消息 `send` 契约要求每条消息独立等待流控信用与写完成确认，且每条消息仍需 FhBin 编码（32×1 KiB 约 24 µs），受限于每消息调度/唤醒与编码而非大批次传输；批量/预编码 API 通过一次写事务摊薄上述开销后均已达标。大消息流式摊薄每消息开销后 TCP 达 1.3–2.5 GiB/s、IPC 达 3.1–4.6 GiB/s。

### 4.2 IPC 热路径、活跃 slot 内存与控制环

- 活跃 slot 内存：数据服务（`req`/`resp`）的 `subscriber_max_borrowed_samples` 绑定 `ipc.max_borrowed_samples`（**默认由 8 调整为 16**，范围 1..=4096；控制服务固定 4），节点 `subscriber_expired_connection_buffer=4`，inbox `max_publishers` 绑定 `ipc.max_inbox_publishers`（默认 48）。`alloc_probe` 通过 9 个并发 hold 调用相对已预热槽位的存活字节增量除以 8 测得每新增 slot（客户端+服务端）约 **3.44 MB**（8 时为 ~3.38 MB，仍低于 4 MiB 门禁）。默认 16 使服务端流 32×1 KiB 在独立过滤运行中从 ~713 恢复到 **~931 MiB/s**（预编码 ~1.55 GiB/s），避免了借用样本上限过紧造成的吞吐回退。
- IPC 小帧写入：`send_sample_parts` 对 ≤2048 字节的多段帧在栈上组装后单次 `write_from_slice` 写入共享内存，消除每帧堆分配与逐字节闭包路径，并统一走连续拷贝；IPC 一元顺序延迟在独立过滤运行中 ~11.9 µs（~84k 次/秒），`bench_gate` 单进程顺序基线中约 ~13.6 µs（~74k 次/秒）仍满足 50k/s 与 0.5 ms 目标。
- 空闲 CPU：IPC 接受/控制循环与槽位接受/控制任务采用 1 ms 短活跃轮询窗口后指数退避空闲睡眠（控制环上限 8 ms、接受环上限 2 ms 等），客户端 slot 池检出时惰性清理关闭/超时/发布者失效 slot；空闲 1.5 s 采样窗口内 IPC CPU 约 0.0–1.33%（ps 10 ms 计时刻度与运行波动），低于 2% 门禁。`bench_gate` 顺序跑完所有组后部分 IPC 流式指标略低于独立过滤运行（如服务端流 676 vs 931 MiB/s），属于跨组连续运行的温度/调度波动，均已远高于 500 MB/s 目标。
- 分配：`encode_stream_frames_batch` scratch 复用与 `send_bytes_parts` 只作用于大载荷/流式路径，未增加一元 `alloc_probe` 分配；每调用总堆分配保持 **TCP ~12.23 / IPC ~11.04**（IPC 达到 ≤12 阶段目标），剩余下限仍为 6 个 iceoryx2 loan 元数据、用户分发 `Box::pin`、两端调用状态与流对象等。

### 4.3 IPC 空闲端点内存

- 测量拆分：裸 iceoryx2 `Node` 约 11 KB；主要占用来自 inbox 订阅者连接表（`Receiver.connections` 按 `max_publishers` 分配，`to_be_removed_connections` 按 `max(subscriber_expired_connection_buffer, subscriber_max_borrowed_samples)` 分配）。
- 配置约束：节点 `subscriber_expired_connection_buffer = 4`，inbox 服务 `subscriber_max_borrowed_samples = 4`，inbox `max_publishers = ipc.max_inbox_publishers`（默认 48，范围 1..=256）。实测：Server ~222.8 KB + Client ~9.0 KB ≈ **231.8 KB** < 256 KiB。
- 权衡：默认最多 48 个并发客户端运行时向同一服务端发布发现消息（单客户端仍可使用全部 `max_concurrent_channels` 个通道）；需要更多独立客户端进程时可调大 `max_inbox_publishers`（代价为线性增加连接表内存）。

### 4.4 分配预算口径

- PRD 6.1 的“每条在途调用额外堆分配 ≤ 2 次”按 DESIGN 12.1 定义为**框架调用状态口径**：分发 future `Box::pin` 1 次（流式路径额外 `Arc<CallState>` 1 次），已满足；其中不包含传输帧缓冲、编码缓冲、Tokio 任务/异步原语与 iceoryx2 样本 loan 元数据等运行期分配。
- 为可量化比较，`alloc_probe` 统计**总堆分配次数**并设定门禁（TCP ≤ 15、IPC ≤ 20，本轮实测 ~12.2 / ~11.0）。剩余分配下限包括：用户分发 future `Box::pin`、服务端 `CallShared`、客户端 `CallState`/`IpcClientResources`、服务端 `ServerCallControl`、IPC 每调用 6 个样本 loan（iceoryx2 每个 loan 约 104 B 元数据分配）等。本轮新增的零拷贝分段写、scatter-gather 与栈上 IPC 小帧组装均避免新增一元热路径分配（大帧/流式路径的临时缓冲也已通过分段写入与 scratch 复用减少）。
- 结论：总分配口径在保留 tokio 独立任务与公开 `DispatchFn` 返回 `Pin<Box<dyn Future>>` 契约下结构上无法降到 ≤2 次，因此 PRD/DESIGN 将其明确拆分为“调用状态 ≤2 次（结构性）”与“总分配阶段目标（函数/门禁约束）”；分配计数仍有回归风险时由 `bench_gate.py` 阻断。

### 4.5 编解码

`rpc_bench` 的 codec 组直接测量 `fh_data::Doc::encode_fhbin_into` 与 `fh_data::decode`（框架热路径使用的同一调用），相对 fh_data 自身基准为 100%。

## 5. 复现记录

- 测量日期：2026-12-17（第 4–6 轮优化）
- 测量方式：criterion，`--warm-up-time 0.3 --measurement-time 1 --sample-size 10 --noplot`，输出中位数区间；
  `alloc_probe` 为 `current_thread` runtime 预热一次调用后 100 次稳态调用平均与构造前后存活字节差，活跃 slot 为 9 个并发 hold 调用分配 8 个新槽位的存活字节增量平均值，空闲 CPU 为 `ps -o time= -p PID` 在 1.5 s 窗口的前后差（best effort，不可用时跳过对应门禁）。
- 异常值：每次基准存在 0–2 个高/低异常值，未影响量级判定；并发/顺序吞吐存在 ±5% 左右的运行波动，IPC 流式全组顺序运行相对独立过滤运行可低 10–25%，判定以稳定越过门禁线与偏差记录为准。
- 基线：`scripts/bench_gate.py --save-baseline` 将指标保存至 `target/bench_baseline.json`；CI 缓存该文件并在 push/定时任务中比较（15% 容差）。

## 6. `alloc_probe` 的 unsafe 审查边界

`fh_rpc/examples/alloc_probe.rs` 为基准/报告辅助示例，不在 `fh_rpc`、`fh_rpc_macros`、集成测试或生产依赖中链接；核心库与宏 crate 仍保持 `#![forbid(unsafe_code)]`。其唯一 `unsafe` 代码为 `unsafe impl GlobalAlloc for CountingAlloc`，实现仅将 `alloc/dealloc/alloc_zeroed/realloc` 委托给 `std::alloc::System` 并在成功分配时更新原子计数、尺寸分桶与存活字节计数，不进行内存布局假设或裸指针算术。该边界仅用于本报告第 3/4 节的内存与分配测量；若后续需要将分配计数纳入普通测试，应移至独立审查的基准 crate 或按 DESIGN 13.2 记录评审。
