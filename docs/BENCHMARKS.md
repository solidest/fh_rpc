# fh_rpc 基准报告

| 项 | 内容 |
|---|---|
| 报告版本 | 3.0（2026-12-17，二轮优化） |
| 对应需求 | PRD v1.7 6.1 / AC-09 |
| 对应设计 | DESIGN v1.6（4.5、6.10、12.1、12.4） |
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
# 一站式门禁：空闲/分配预算 + 基准 + 相对基线 15% 退化检查
python3 scripts/bench_gate.py --save-baseline   # 首次保存基线（默认 target/bench_baseline.json）
python3 scripts/bench_gate.py                  # 后续比较基线并校验预算

# 单独运行基准（短采样口径，与下表一致）
cargo bench --bench rpc_bench -- \
  --warm-up-time 0.3 --measurement-time 1 --sample-size 10 --noplot

# 内存/分配探针
cargo run --release --example alloc_probe --all-features
```

`scripts/bench_gate.py` 的固定预算：

- 空闲端点（`server_idle_bytes + client_idle_bytes`）< 256 KiB（262144 B）；
- 稳态每调用总堆分配：TCP ≤ 15 次，IPC ≤ 20 次（框架调用状态口径 ≤ 2 次见 §4.4）；
- 任意基准项中位数相对已保存基线退化 > 15% 则失败；全部通过时刷新基线。

CI 工作流 `.github/workflows/ci.yml` 在 Ubuntu 与 macOS 运行 fmt/clippy/测试矩阵/bench 编译，
在 push/定时任务运行本门禁与 nightly cargo-fuzz smoke。

## 3. 实测结果与判定（2026-12-17 二轮优化）

| 指标 | PRD 6.1 达标线 | 实测（p50 估计） | 判定 |
|---|---|---|---|
| 一元热路径延迟（回环 TCP，<1 KB，顺序 RTT） | ≤ 0.5 ms | ~33.3 µs | 达标 |
| 一元热路径延迟（同主机 IPC，<1 KB，顺序 RTT） | ≤ 0.5 ms | ~11.0 µs | 达标 |
| 一元吞吐（回环 TCP，单连接顺序 RTT） | ≥ 50,000 次/秒 | ~30.0k 次/秒 | 未达标（顺序 RTT 口径，见 §4.1） |
| 一元吞吐（回环 TCP，单连接 32 并发在途） | ≥ 50,000 次/秒 | ~104.5k 次/秒 | 达标 |
| 一元吞吐（同主机 IPC，单通道顺序 RTT） | ≥ 50,000 次/秒 | ~90.6k 次/秒（~11.0 µs/次） | 达标 |
| 一元吞吐（同主机 IPC，单端点 32 并发在途） | ≥ 50,000 次/秒 | ~172.5k 次/秒 | 达标 |
| 流式吞吐（TCP 服务端流 32×1 KiB，逐消息 `send`） | ≥ 500 MB/s | ~186 MiB/s（~195 MB/s） | 未达标（见 §4.1） |
| 流式吞吐（TCP 服务端流 32×1 KiB，`send_batch`） | ≥ 500 MB/s | ~406 MiB/s（~426 MB/s） | 未达标（见 §4.1） |
| 流式吞吐（TCP 服务端流 8×16 KiB） | ≥ 500 MB/s | ~974 MiB/s（~1021 MB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×4 KiB，逐消息 `send`） | ≥ 500 MB/s | ~194 MiB/s（~203 MB/s） | 未达标（见 §4.1） |
| 流式吞吐（TCP 客户端流 8×4 KiB，`send_batch`） | ≥ 500 MB/s | ~361 MiB/s（~379 MB/s） | 未达标（见 §4.1） |
| 流式吞吐（TCP 客户端流 8×64 KiB） | ≥ 500 MB/s | ~774 MiB/s（~811 MB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB） | ≥ 500 MB/s | ~940 MiB/s（~986 MB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB，`send_batch`） | ≥ 500 MB/s | ~958 MiB/s（~1005 MB/s） | 达标 |
| 流式吞吐（IPC 服务端流 8×16 KiB） | ≥ 500 MB/s | ~4.16 GiB/s（~4.46 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB） | ≥ 500 MB/s | ~1.14 GiB/s（~1.22 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB，`send_batch`） | ≥ 500 MB/s | ~1.11 GiB/s（~1.19 GB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×64 KiB） | ≥ 500 MB/s | ~4.76 GiB/s（~5.11 GB/s） | 达标 |
| 编解码开销（FhBin enc+dec vs fh_data） | ≥ 80% 自身基准 | encode ~67.8 ns / decode ~75.4 ns；直接调用 fh_data 同一路径 | 达标（100%） |
| 空闲端点内存（TCP-only，计数分配器存活字节） | < 256 KB | Server ~1.69 KB + Client ~12.11 KB ≈ 13.8 KB | 达标 |
| 空闲端点内存（启用 IPC，服务端+客户端） | < 256 KB | Server ~222.6 KB + Client ~9.0 KB ≈ 231.6 KB | 达标 |
| 每在途调用额外分配（框架调用状态口径） | ≤ 2 次 | `Box::pin` 分发 future 1 次；流式路径额外 `Arc<CallState>` 1 次 | 设计满足 |
| 每在途调用总堆分配（`alloc_probe`，阶段门禁） | TCP ≤ 15 / IPC ≤ 20 次 | TCP ~13.22 次（净 ~181 B）；IPC ~19.05 次（净 ~6.2 B） | 达标 |

### 3.1 分配尺寸分桶（`alloc_probe`，次/调用）

| 传输 | ≤32 B | ≤64 B | ≤128 B | ≤256 B | ≤512 B | ≤1 KiB | ≤4 KiB | ≤16 KiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| TCP | 4.00 | 2.00 | 2.02 | 2.02 | 1.02 | 0.02 | 2.02 | 0.02 |
| IPC | 4.00 | 4.00 | 6.00 | 3.01 | 1.00 | 0.00 | 1.00 | 0.00 |

### 3.2 与上一版（v2.0，2026-12-17 首轮优化）对比

| 指标 | v2.0 | v3.0（本轮） |
|---|---:|---:|
| TCP 一元顺序延迟 / 吞吐 | ~35.5 µs / ~28.1k/s | ~33.3 µs / ~30.0k/s |
| TCP 一元 32 并发吞吐 | ~78.3k/s | ~104.5k/s |
| IPC 一元顺序延迟 / 吞吐 | ~20.2 µs / ~49.6k/s | ~11.0 µs / ~90.6k/s |
| IPC 一元 32 并发吞吐 | ~125.0k/s | ~172.5k/s |
| TCP 服务端流 32×1 KiB（逐消息 / 批量） | ~192 MiB/s / — | ~194 MiB/s / ~410 MiB/s |
| TCP 客户端流 8×4 KiB（逐消息 / 批量） | ~195 MiB/s / — | ~193 MiB/s / ~357 MiB/s |
| IPC 服务端流 32×1 KiB | ~491 MiB/s | ~940 MiB/s |
| IPC 客户端流 8×64 KiB | ~3.97 GiB/s | ~4.76 GiB/s |
| IPC 空闲端点内存（Server+Client） | ~1.48 MB | ~231.6 KB |
| 每调用总堆分配 TCP / IPC | ~71.5 / ~85.3 | ~13.2 / ~19.1 |

## 4. 偏差与原因说明

### 4.1 TCP 顺序 RTT 吞吐与小消息流式

- 本机裸 tokio 回环 ping-pong（单固定缓冲区、无框架分发/编码）实测约 **19.4 µs/次**。框架一元调用在回环 TCP 上约 32 µs，额外开销主要来自：连接读/写任务与逻辑流状态机、`tokio::spawn` 每调用独立任务（panic 隔离）、请求/响应流内帧编解码与调度唤醒。并发流水线（32 在途）下达到 ~108k 次/秒，满足 50k/s 吞吐目标；顺序 RTT 口径的偏差记录于此。
- TCP 小消息（32×1 KiB / 8×4 KiB）逐消息 `send` 每帧等待信用与写完成确认，吞吐受限于每消息 syscall/调度/FhBin 编解码。`send_batch` 将整批编码为连续流内帧并切成少量 `MuxFrame` 分片一次写入，将服务端流由 ~186 提升到 ~406 MiB/s、客户端流由 ~194 提升到 ~361 MiB/s；剩余开销主要为每消息 FhBin 编码（实测 32×1 KiB 约 24 µs）与 loopback 读写/任务切换，尚未稳定达到 500 MB/s（约需 64 µs 内完成 32 KiB）。
- 大消息流式（8×16 KiB / 8×64 KiB）摊薄了每消息开销：TCP 达到 ~0.77–0.97 GiB/s，满足 500 MB/s 持续流目标；IPC 同口径达到 1.1–4.8 GiB/s，且 IPC 小消息 32×1 KiB 已达 ~940 MiB/s。

### 4.2 IPC 热路径优化

- 每调用初始信用由 `Semaphore` 改为原子 `CreditLimiter`（无竞争零分配），接收端按半窗口批量归还 `CREDIT`（`channel_queue_capacity` 为 1/2 时逐样本归还，保持小队列背压语义），减少每次一元调用 4 次控制样本 loan。
- 控制任务持续排空 `s2c`/`c2s` 控制通道（不再在调用间隙暂停），解决高速连续调用时控制消息积压与丢失风险；slot 在优雅关闭时保留发布者 200 ms，保证在途响应样本先被客户端读取再回收。
- 所有 IPC 流内帧（PREAMBLE/MESSAGE/STATUS）保持共享内存样本零拷贝视图；控制信封栈上编码、流帧信封/帧头直接写入 loaned 样本；大样本改走 `write_from_slice`/连续缓冲 memcpy，消除逐字节复制（IPC 8×64 KiB 客户端流由 ~0.37 GiB/s 恢复并提升至 ~4.89 GiB/s）。

### 4.3 IPC 空闲端点内存

- 测量拆分：裸 iceoryx2 `Node` 约 11 KB；主要占用来自 inbox 订阅者连接表（`Receiver.connections` 按 `max_publishers` 分配，`to_be_removed_connections` 按 `max(subscriber_expired_connection_buffer, subscriber_max_borrowed_samples)` 分配）。
- 配置约束：节点配置 `subscriber_expired_connection_buffer = 4`，inbox 服务 `subscriber_max_borrowed_samples = 4`，并将 inbox `max_publishers` 绑定到新增配置 `IpcConfig.max_inbox_publishers`（默认 48，范围 1..=256）。实测：node ~11 KB + inbox 服务/订阅者（48 发布者）~210 KB + 框架结构 ~2 KB = ~222.6 KB 服务端；客户端 IPC runtime ~9 KB；合计 ~231.6 KB < 256 KiB。
- 权衡：默认最多 48 个并发客户端运行时向同一服务端发布发现消息（单客户端仍可使用全部 `max_concurrent_channels` 个通道）；需要更多独立客户端进程时可调大 `max_inbox_publishers`（代价为线性增加连接表内存）。

### 4.4 分配预算口径

- PRD 6.1 的“每条在途调用额外堆分配 ≤ 2 次”按 DESIGN 12.1 定义为**框架调用状态口径**：分发 future `Box::pin` 1 次（流式路径额外 `Arc<CallState>` 1 次），已满足；其中不包含传输帧缓冲、编码缓冲、Tokio 任务/异步原语与 iceoryx2 样本 loan 元数据等运行期分配。
- 为可量化比较，`alloc_probe` 统计**总堆分配次数**并设定阶段门禁（TCP ≤ 15、IPC ≤ 20）。本轮已将总量从 TCP ~71.5 / IPC ~85.3 降至 ~13.2 / ~19.1：内联取消动作/控制状态/终态、`OnceLock` 替换空锁、取消与终态同步原语、无竞争零分配原子锁、合并帧批次、`BytesMut` 零逐帧分配解析、IPC 半窗口信用批量与栈上信封编码、内联路由等。剩余分配主要下限包括：服务端每调用独立任务分配（panic 隔离）、用户分发 future `Box::pin`、客户端 `CallState`/IPC 资源状态、TCP 两端流对象与写确认 oneshot、IPC 每调用 6 个样本 loan（iceoryx2 每个 loan 约 104 B 元数据分配）等。
- 结论：总分配口径在保留 tokio 独立任务与公开 `DispatchFn` 返回 `Pin<Box<dyn Future>>` 契约下结构上无法降到 ≤2 次，因此 PRD/DESIGN 将其明确拆分为“调用状态 ≤2 次（结构性）”与“总分配阶段目标（函数/门禁约束）”；分配计数仍有回归风险时由 `bench_gate.py` 阻断。

### 4.5 编解码

`rpc_bench` 的 codec 组直接测量 `fh_data::Doc::encode_fhbin_into` 与 `fh_data::decode`（框架热路径使用的同一调用），相对 fh_data 自身基准为 100%。

## 5. 复现记录

- 测量日期：2026-12-17（二轮优化）
- 测量方式：criterion，`--warm-up-time 0.3 --measurement-time 1 --sample-size 10 --noplot`，输出 p50/中位数区间；
  `alloc_probe` 为 `current_thread` runtime 预热一次调用后 100 次稳态调用平均与构造前后存活字节差。
- 异常值：每次基准存在 0–2 个高/低异常值，未影响量级判定。
- 基线：`scripts/bench_gate.py --save-baseline` 将指标保存至 `target/bench_baseline.json`；CI 缓存该文件并在 push/定时任务中比较（15% 容差）。

## 6. `alloc_probe` 的 unsafe 审查边界

`fh_rpc/examples/alloc_probe.rs` 为基准/报告辅助示例，不在 `fh_rpc`、`fh_rpc_macros`、集成测试或生产依赖中链接；核心库与宏 crate 仍保持 `#![forbid(unsafe_code)]`。其唯一 `unsafe` 代码为 `unsafe impl GlobalAlloc for CountingAlloc`，实现仅将 `alloc/dealloc/alloc_zeroed/realloc` 委托给 `std::alloc::System` 并在成功分配时更新原子计数、尺寸分桶与存活字节计数，不进行内存布局假设或裸指针算术。该边界仅用于本报告第 3/4 节的内存与分配测量；若后续需要将分配计数纳入普通测试，应移至独立审查的基准 crate 或按 DESIGN 13.2 记录评审。
