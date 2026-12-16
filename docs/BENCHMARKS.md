# fh_rpc 基准报告

| 项 | 内容 |
|---|---|
| 报告版本 | 4.0（2026-12-17，三轮优化） |
| 对应需求 | PRD v1.8 6.1 / AC-09 |
| 对应设计 | DESIGN v1.7（4.5、6.10、12.1、12.4） |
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
- 稳态每调用总堆分配：TCP ≤ 15 次，IPC ≤ 20 次（框架调用状态口径 ≤ 2 次见 §4.4；本轮实测 IPC 降至 ~11 次，达到 ≤12 阶段目标）；
- IPC 活跃 slot 内存（客户端+服务端，每新增并发槽位）≤ 4 MiB；
- 空闲 CPU（建立连接/通道并预热后 1.5 s 采样窗口）≤ 2.0%；
- 任意基准项中位数相对已保存基线退化 > 15% 则失败；全部通过时刷新基线。

CI 工作流 `.github/workflows/ci.yml` 在 Ubuntu 与 macOS 运行 fmt/clippy/测试矩阵/bench 编译，
在 push/定时任务运行本门禁与 nightly cargo-fuzz smoke。

## 3. 实测结果与判定（2026-12-17 三轮优化）

| 指标 | PRD 6.1 达标线 | 实测（p50 估计） | 判定 |
|---|---|---|---|
| 一元热路径延迟（回环 TCP，<1 KB，顺序 RTT） | ≤ 0.5 ms | ~32.8 µs | 达标 |
| 一元热路径延迟（同主机 IPC，<1 KB，顺序 RTT） | ≤ 0.5 ms | ~13.4 µs（运行间 ~11.8–13.8 µs） | 达标 |
| 一元吞吐（回环 TCP，单连接顺序 RTT） | ≥ 50,000 次/秒 | ~30.5k 次/秒 | 未达标（顺序 RTT 口径，见 §4.1） |
| 一元吞吐（回环 TCP，单连接 32 并发在途） | ≥ 50,000 次/秒 | ~99.1k 次/秒（运行间 ~100–108k） | 达标 |
| 一元吞吐（同主机 IPC，单通道顺序 RTT） | ≥ 50,000 次/秒 | ~74.7k 次/秒（~13.4 µs/次） | 达标 |
| 一元吞吐（同主机 IPC，单端点 32 并发在途） | ≥ 50,000 次/秒 | ~182.4k 次/秒 | 达标 |
| 流式吞吐（TCP 服务端流 32×1 KiB，逐消息 `send`） | ≥ 500 MB/s | ~253 MiB/s（~266 MB/s） | 未达标（见 §4.1） |
| 流式吞吐（TCP 服务端流 32×1 KiB，`send_batch`） | ≥ 500 MB/s | ~431 MiB/s（~452 MB/s） | 未达标（见 §4.1） |
| 流式吞吐（TCP 服务端流 32×1 KiB，预编码 `send_encoded_batch`） | ≥ 500 MB/s | ~555 MiB/s（~582 MB/s） | 达标 |
| 流式吞吐（TCP 服务端流 8×16 KiB） | ≥ 500 MB/s | ~1.11 GiB/s（~1.19 GB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×4 KiB，逐消息 `send`） | ≥ 500 MB/s | ~447 MiB/s（~469 MB/s） | 未达标（见 §4.1） |
| 流式吞吐（TCP 客户端流 8×4 KiB，`send_batch`） | ≥ 500 MB/s | ~538 MiB/s（~564 MB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×4 KiB，预编码 `send_encoded_batch`） | ≥ 500 MB/s | ~626 MiB/s（~656 MB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×64 KiB） | ≥ 500 MB/s | ~2.06 GiB/s（~2.21 GB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB，逐消息） | ≥ 500 MB/s | ~713 MiB/s（~748 MB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB，`send_batch`） | ≥ 500 MB/s | ~804 MiB/s（~844 MB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB，预编码） | ≥ 500 MB/s | ~1.15 GiB/s（~1.24 GB/s） | 达标 |
| 流式吞吐（IPC 服务端流 8×16 KiB） | ≥ 500 MB/s | ~3.21 GiB/s（~3.45 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB，逐消息） | ≥ 500 MB/s | ~1.00 GiB/s（~1.08 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB，`send_batch`） | ≥ 500 MB/s | ~1.00 GiB/s（~1.07 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB，预编码） | ≥ 500 MB/s | ~1.92 GiB/s（~2.07 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×64 KiB） | ≥ 500 MB/s | ~4.49 GiB/s（~4.82 GB/s） | 达标 |
| 编解码开销（FhBin enc+dec vs fh_data） | ≥ 80% 自身基准 | encode ~67.9 ns / decode ~69.5 ns；直接调用 fh_data 同一路径 | 达标（100%） |
| 空闲端点内存（TCP-only，计数分配器存活字节） | < 256 KB | Server ~1.70 KB + Client ~12.14 KB ≈ 13.84 KB | 达标 |
| 空闲端点内存（启用 IPC，服务端+客户端） | < 256 KB | Server ~222.8 KB + Client ~9.0 KB ≈ 231.8 KB | 达标 |
| IPC 活跃 slot 内存（每新增并发调用 slot，客户端+服务端） | ≤ 4 MiB（阶段门禁） | ~3.38 MB | 达标 |
| 空闲 CPU（TCP / IPC，1.5 s 采样窗口） | ≤ 2.0%（阶段门禁） | ~0.66% / ~0.66% | 达标 |
| 每在途调用额外分配（框架调用状态口径） | ≤ 2 次 | `Box::pin` 分发 future 1 次；流式路径额外 `Arc<CallState>` 1 次 | 设计满足 |
| 每在途调用总堆分配（`alloc_probe`，阶段门禁） | TCP ≤ 15 / IPC ≤ 20 次 | TCP ~12.23 次（净 ~181.7 B）；IPC ~11.04 次（净 ~4.8 B） | 达标 |

### 3.1 分配尺寸分桶（`alloc_probe`，次/调用）

| 传输 | ≤32 B | ≤64 B | ≤128 B | ≤256 B | ≤512 B | ≤1 KiB | ≤4 KiB | ≤16 KiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| TCP | 4.00 | 2.01 | 1.02 | 2.02 | 1.02 | 0.02 | 0.02 | 2.02 |
| IPC | 0.00 | 0.00 | 8.00 | 1.00 | 1.00 | 0.00 | 0.00 | 1.00 |

IPC 每调用分配下限为 6 个 iceoryx2 样本 loan 元数据（各约 104 B）加客户端 `CallState`/`IpcClientResources`、服务端 `ServerCallControl`/`CallShared` 与用户分发 future `Box::pin`（约 8 KiB）。

### 3.2 与上一版（v3.0，2026-12-17 二轮优化）对比

| 指标 | v3.0 | v4.0（本轮） |
|---|---:|---:|
| TCP 一元顺序延迟 / 吞吐 | ~33.3 µs / ~30.0k/s | ~32.8 µs / ~30.5k/s |
| TCP 一元 32 并发吞吐 | ~104.5k/s | ~99.1k/s（运行间 ~100–108k） |
| IPC 一元顺序延迟 / 吞吐 | ~11.0 µs / ~90.6k/s | ~13.4 µs / ~74.7k/s（运行间 ~11.8–13.8 µs） |
| IPC 一元 32 并发吞吐 | ~172.5k/s | ~182.4k/s |
| TCP 服务端流 32×1 KiB（逐消息 / 批量 / 预编码） | ~194 / ~410 / — MiB/s | ~253 / ~431 / ~555 MiB/s |
| TCP 客户端流 8×4 KiB（逐消息 / 批量 / 预编码） | ~193 / ~357 / — MiB/s | ~447 / ~538 / ~626 MiB/s |
| TCP 客户端流 8×64 KiB | ~774 MiB/s | ~2.06 GiB/s |
| IPC 服务端流 32×1 KiB（逐消息 / 预编码） | ~940 / — MiB/s | ~713 / ~1.15 GiB/s |
| IPC 客户端流 8×4 KiB（逐消息 / 预编码） | ~1.14 / — GiB/s | ~1.00 / ~1.92 GiB/s |
| IPC 客户端流 8×64 KiB | ~4.76 GiB/s | ~4.49 GiB/s |
| IPC 空闲端点内存（Server+Client） | ~231.6 KB | ~231.8 KB |
| IPC 活跃 slot 内存 | ~4.54 MB（未设门禁） | ~3.38 MB |
| 空闲 CPU（IPC） | 未测量 | ~0.66% |
| 每调用总堆分配 TCP / IPC | ~13.2 / ~19.1 | ~12.2 / ~11.0 |

## 4. 偏差与原因说明

### 4.1 TCP 顺序 RTT 吞吐与小消息流式

- 本机裸 tokio 回环 ping-pong（单固定缓冲区、无框架分发/编码）实测约 **19.4 µs/次**。框架一元调用在回环 TCP 上约 32 µs，额外开销主要来自：连接读/写任务与逻辑流状态机、每调用独立任务（panic 隔离）、请求/响应流内帧编解码与调度唤醒。并发流水线（32 在途）下达到 ~100k/s，满足 50k/s 吞吐目标；顺序 RTT 口径的偏差记录于此。
- 本轮为 TCP 增加取消安全直写快路径（`try_write`/`try_write_vectored`，`pending_outbound` 保证与 writer task 的顺序）与流式 STREAM_OPEN+PREAMBLE 合并写入、客户端流响应等待延迟到 `finish` 的管线化。TCP 客户端流 8×4 KiB 提升至 ~447 MiB/s（逐消息）、~538 MiB/s（`send_batch`）、~626 MiB/s（`send_encoded_batch`），批量与预编码口径均达到 500 MB/s；服务端流预编码 ~555 MiB/s 达标，`send_batch` ~431 MiB/s 与逐消息 ~253 MiB/s 仍低于 500 MB/s。
- 剩余小消息开销主要来自逐消息 FhBin 编解码（32×1 KiB 约 24 µs）、每消息流内帧处理与 loopback 读写/任务切换；预编码 API 省去重复编码并一次写入整批流内帧，因此在相同语料下达到最高吞吐。大消息流式（8×16 KiB / 8×64 KiB）摊薄每消息开销：TCP 达到 ~1.15–2.08 GiB/s，IPC 达到 ~3.3–4.6 GiB/s。

### 4.2 IPC 热路径、活跃 slot 内存与控制环

- 活跃 slot 内存：数据服务（`req`/`resp`）的 `subscriber_max_borrowed_samples` 绑定 `ipc.max_borrowed_samples`（默认 8，范围 1..=4096；控制服务固定 4），节点 `subscriber_expired_connection_buffer=4`，inbox `max_publishers` 绑定 `ipc.max_inbox_publishers`（默认 48）。`alloc_probe` 通过 9 个并发 hold 调用相对已预热槽位的存活字节增量除以 8 测得每新增 slot（客户端+服务端）约 **3.38 MB**（v3.0 时约 4.54 MB），低于 4 MiB 门禁。
- 空闲 CPU：IPC 接受/控制循环与槽位接受/控制任务改为短活跃轮询窗口（1 ms 内 `yield_now`，覆盖连续调用短间隔）后指数退避空闲睡眠（控制环上限 8 ms、接受环上限 2 ms 等）；空闲 1.5 s 采样窗口内 TCP/IPC 均 ~0.66%，低于 2% 门禁。控制状态改用全局 `Notify`，客户端 slot 池检出时惰性清理关闭/超时/发布者失效 slot（仅对候选空闲 slot 做发布者存活检查），消除并发场景下归还全表扫描的开销。
- 吞吐与分配：每调用控制状态与信用内联到 `IpcClientResources`（slot 通过 `Weak` 引用当前调用，去除 `ClientCallControl` Arc），服务端 IPC 取消通过 `IpcControlState` 传播（去除每调用 `CancelToken` Arc 与配置克隆），配合全局通知、零拷贝样本视图与直接写入 loaned 样本，每调用总堆分配由 v3.0 的 TCP ~13.2 / IPC ~19.1 降至 **TCP ~12.2 / IPC ~11.0**（IPC 达到 ≤12 阶段目标）。IPC 服务端流 32×1 KiB 逐消息由 v3.0 ~940 MiB/s 降至 ~713 MiB/s（约 -24%），与更紧的 `max_borrowed_samples=8` 借用样本预算及运行波动有关，仍高于 500 MB/s 目标；预编码口径约 ~1.15 GiB/s（运行间 1.15–1.50 GiB/s）。

### 4.3 IPC 空闲端点内存

- 测量拆分：裸 iceoryx2 `Node` 约 11 KB；主要占用来自 inbox 订阅者连接表（`Receiver.connections` 按 `max_publishers` 分配，`to_be_removed_connections` 按 `max(subscriber_expired_connection_buffer, subscriber_max_borrowed_samples)` 分配）。
- 配置约束：节点 `subscriber_expired_connection_buffer = 4`，inbox 服务 `subscriber_max_borrowed_samples = 4`，inbox `max_publishers = ipc.max_inbox_publishers`（默认 48，范围 1..=256）。实测：Server ~222.8 KB + Client ~9.0 KB ≈ **231.8 KB** < 256 KiB。
- 权衡：默认最多 48 个并发客户端运行时向同一服务端发布发现消息（单客户端仍可使用全部 `max_concurrent_channels` 个通道）；需要更多独立客户端进程时可调大 `max_inbox_publishers`（代价为线性增加连接表内存）。

### 4.4 分配预算口径

- PRD 6.1 的“每条在途调用额外堆分配 ≤ 2 次”按 DESIGN 12.1 定义为**框架调用状态口径**：分发 future `Box::pin` 1 次（流式路径额外 `Arc<CallState>` 1 次），已满足；其中不包含传输帧缓冲、编码缓冲、Tokio 任务/异步原语与 iceoryx2 样本 loan 元数据等运行期分配。
- 为可量化比较，`alloc_probe` 统计**总堆分配次数**并设定门禁（TCP ≤ 15、IPC ≤ 20，本轮实测 ~12.2 / ~11.0）。剩余分配下限包括：用户分发 future `Box::pin`、服务端 `CallShared`、客户端 `CallState`/`IpcClientResources`、服务端 `ServerCallControl`、IPC 每调用 6 个样本 loan（iceoryx2 每个 loan 约 104 B 元数据分配）等。TCP 读端 `BytesMut` 零逐帧分配、小批次栈上编码、`Bytes` 共享切片与 IPC 零拷贝样本视图使热路径分配保持稳定。
- 结论：总分配口径在保留 tokio 独立任务与公开 `DispatchFn` 返回 `Pin<Box<dyn Future>>` 契约下结构上无法降到 ≤2 次，因此 PRD/DESIGN 将其明确拆分为“调用状态 ≤2 次（结构性）”与“总分配阶段目标（函数/门禁约束）”；分配计数仍有回归风险时由 `bench_gate.py` 阻断。

### 4.5 编解码

`rpc_bench` 的 codec 组直接测量 `fh_data::Doc::encode_fhbin_into` 与 `fh_data::decode`（框架热路径使用的同一调用），相对 fh_data 自身基准为 100%。

## 5. 复现记录

- 测量日期：2026-12-17（三轮优化）
- 测量方式：criterion，`--warm-up-time 0.3 --measurement-time 1 --sample-size 10 --noplot`，输出中位数区间；
  `alloc_probe` 为 `current_thread` runtime 预热一次调用后 100 次稳态调用平均与构造前后存活字节差，活跃 slot 为 9 个并发 hold 调用分配 8 个新槽位的存活字节增量平均值，空闲 CPU 为 `ps -o time= -p PID` 在 1.5 s 窗口的前后差（best effort，若不可用则跳过对应门禁）。
- 异常值：每次基准存在 0–2 个高/低异常值，未影响量级判定；并发/顺序吞吐存在 ±5% 左右的运行波动，判定以稳定越过门禁线与偏差记录为准。
- 基线：`scripts/bench_gate.py --save-baseline` 将指标保存至 `target/bench_baseline.json`；CI 缓存该文件并在 push/定时任务中比较（15% 容差）。

## 6. `alloc_probe` 的 unsafe 审查边界

`fh_rpc/examples/alloc_probe.rs` 为基准/报告辅助示例，不在 `fh_rpc`、`fh_rpc_macros`、集成测试或生产依赖中链接；核心库与宏 crate 仍保持 `#![forbid(unsafe_code)]`。其唯一 `unsafe` 代码为 `unsafe impl GlobalAlloc for CountingAlloc`，实现仅将 `alloc/dealloc/alloc_zeroed/realloc` 委托给 `std::alloc::System` 并在成功分配时更新原子计数、尺寸分桶与存活字节计数，不进行内存布局假设或裸指针算术。该边界仅用于本报告第 3/4 节的内存与分配测量；若后续需要将分配计数纳入普通测试，应移至独立审查的基准 crate 或按 DESIGN 13.2 记录评审。
