# fh_rpc 基准报告

| 项 | 内容 |
|---|---|
| 报告版本 | 1.0（2026-12-16） |
| 对应需求 | PRD v1.5 6.1 / AC-09 |
| 基准脚本 | `fh_rpc/benches/rpc_bench.rs`（criterion 0.5.1） |

## 1. 环境快照

| 项 | 值 |
|---|---|
| 主机 / 架构 | Apple M5 Max / arm64（Darwin 27.0.0） |
| 内存 | 128 GiB |
| Rust 工具链 | rustc 1.95.0（2026-04-14），cargo 1.95.0 |
| 构建配置 | `[profile.release] lto = "thin", codegen-units = 1`，criterion `bench` profile |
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
cargo bench --bench rpc_bench -- \
  --warm-up-time 0.3 --measurement-time 1 --sample-size 10 --noplot
```

单项过滤示例：

```bash
cargo bench --bench rpc_bench unary_tcp -- --noplot
cargo bench --bench rpc_bench unary_ipc -- --noplot
cargo bench --bench rpc_bench stream_tcp -- --noplot
```

说明：本次报告使用缩短的 `measurement-time` 采样（10 samples）以快速校准；
发布门禁建议使用 criterion 默认采样时长并多次测量取中位数。

## 3. 实测结果与判定

| 指标 | PRD 6.1 达标线 | 实测（p50 估计） | 判定 |
|---|---|---|---|
| 一元热路径延迟（回环 TCP，<1 KB） | ≤ 0.5 ms | ~60 µs（请求-响应完整等待） | 达标 |
| 一元热路径延迟（同主机 IPC，<1 KB） | ≤ 0.5 ms | ~9.3 ms | 未达标（偏差说明见 §4） |
| 一元吞吐（回环 TCP，单连接顺序调用） | ≥ 50,000 次/秒 | ~16.5k 次/秒（~60 µs/次） | 未达标（顺序 RTT 口径） |
| 一元吞吐（同主机 IPC，单通道顺序调用） | ≥ 50,000 次/秒 | ~107 次/秒 | 未达标（偏差说明见 §4） |
| 流式吞吐（TCP 服务端流 32×1 KB） | ≥ 500 MB/s | ~152 MiB/s | 未达标（偏差说明见 §4） |
| 流式吞吐（TCP 客户端流 8×4 KB） | ≥ 500 MB/s | ~174 MiB/s | 未达标（偏差说明见 §4） |
| 流式吞吐（IPC 服务端流 32×1 KB） | ≥ 500 MB/s | ~3.36 MiB/s | 未达标（偏差说明见 §4） |
| 编解码开销（FhBin enc+dec vs fh_data） | ≥ 80% 自身基准 | encode ~68 ns / decode ~69 ns；即直接调用 fh_data 的同一路径 | 达标（100%） |
| 空闲端点内存 | < 256 KB | 结构上仅持有监听器/可选 IPC 节点句柄、注册表与配置；未用计数分配器量化（见 §4） | 设计满足，未量化 |
| 每在途调用堆分配 | ≤ 2 次 | 未用计数分配器量化（见 §4） | 未量化 |

## 4. 偏差与原因说明

1. **IPC 一元延迟/吞吐**：DESIGN 6.10 要求每次调用建立独立的 iceoryx2 请求/响应通道。
   当前实现为每个调用创建 `req/resp/c2s/s2c` 若干 iceoryx2 发布-订阅服务及其端口，
   并包含 inbox 发现与订阅者连接建立；iceoryx2 服务/端口创建与共享内存段初始化开销
   占单次调用 ~9 ms，远高于 0.5 ms 目标。后续优化方向（不改变线格式与每调用通道语义）：
   复用通道池中的已建服务、在调用结束后保留并重用通道资源、使用 iceoryx2 原生
   请求-响应或延迟连接策略、减少控制服务数量。当前实现优先保证语义隔离、有界队列背压与
   资源清理。
2. **TCP 吞吐**：单连接逻辑流按 `max_mux_frame_payload` 分片并在每帧等待写完成确认，
   每逻辑流数据帧经由有界写通道与 `oneshot` 确认，存在额外调度与分配开销；当前基准为
   单连接顺序 RTT / 单流消息吞吐，未使用并发在途请求流水线。后续可在保持信用流控的前提
   下批量写帧、合并 WINDOW_UPDATE、复用编码缓冲。
3. **编解码**：`rpc_bench` 的 codec 组直接测量 `fh_data::Doc::encode_fhbin_into` 与
   `fh_data::decode`（即框架热路径使用的同一调用），因此相对 fh_data 自身基准为 100%。
4. **内存与分配计数**：项目约束 `fh_rpc` 及测试代码 `#![forbid(unsafe_code)]`，未在
   基准中引入需要 `unsafe impl GlobalAlloc` 的计数分配器；因此分配次数/空闲内存未给出
   仪器化数字。实现上：客户端一元调用直接在调用方任务上驱动；服务端每调用使用一次
   `Box::pin` 分发 future 与必要的连接/许可状态；`Doc`/`DocBuf` 解码零拷贝借用输入
   `Bytes` 或 iceoryx2 共享内存样本；空闲端点不预分配大缓冲。该指标应在后续允许
   受控 `unsafe` 基准辅助代码（或在 `benches/` 的独立审查范围内）时补充实测。

## 5. 复现记录

- 测量日期：2026-12-16
- 测量方式：criterion，每次输出 p50/中位数区间（`time: [lower median upper]`）
- 样本：10 samples，warm-up 0.3 s，measurement 1 s
- 异常值：每次基准存在 0–2 个高/低异常值，未影响量级判定。
