# fh_rpc 基准报告

| 项 | 内容 |
|---|---|
| 报告版本 | 6.23（2026-12-18，1.0.0-rc.2 发布复测；主基准沿用阶段 C 实测，内存/分配/CPU 为当前 alloc_probe 实测） |
| 对应需求 | PRD v1.32 6.1 / AC-09 |
| 对应设计 | DESIGN v1.31（4.5、6.10、6.11、12.1、12.4、18、19） |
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
# 在仓库根目录（fh_rpc/）执行；bench_gate.py 位于脚本目录 scripts/
python3 scripts/bench_gate.py --save-baseline   # 首次保存基线（默认 target/bench_baseline.json）
python3 scripts/bench_gate.py                  # 后续比较基线并校验预算

# 仅运行探针预算（不跑基准；--skip-bench 与 --runs 可组合）
python3 scripts/bench_gate.py --skip-bench

# 单独运行基准（短采样口径，与下表一致；在 fh_rpc crate 目录执行）
(cd fh_rpc && cargo bench --bench rpc_bench -- \
  --warm-up-time 0.3 --measurement-time 1 --sample-size 10 --noplot)

# 内存/分配/CPU 探针
(cd fh_rpc && cargo run --release --example alloc_probe --all-features)
```

`scripts/bench_gate.py` 的固定预算：

- 空闲端点（`server_idle_bytes + client_idle_bytes`）< 256 KiB（262144 B）；
- 稳态每调用总堆分配：TCP ≤ 15 次，IPC ≤ 20 次（框架调用状态口径 ≤ 2 次见 §4.4；当前实测 ~14.65 / ~15.09）；
- IPC 活跃 slot 内存（客户端+服务端，每新增并发槽位）≤ 4 MiB；
- 空闲 CPU（建立连接/通道并预热后 1.5 s 采样窗口）≤ 2.0%；
- 回归容差：默认重复 3 次取各项中位数；基线 1–100 µs 的微基准：延迟使用 25% 相对容差或 8 µs 绝对抖动下限（绝对部分封顶 40%），吞吐仅使用 25% 相对容差；<1 µs（codec）与 ≥100 µs 指标使用 15%；硬预算不因噪声容差放宽。
- 绝对目标与基线完整性：门禁同时校验 PRD 6.1 绝对目标（一元延迟 ≤500 µs，仅对顺序调用指标判定、并发批量整批耗时不计入单次延迟；一元吞吐 ≥50,000 次/秒、流式吞吐 ≥500 MB/s、编解码 ≥ fh_data 自身基线的 80% 且四项 codec 指标任一缺失即失败）；`BENCHMARKS.md` §4.1 已记录的 TCP 顺序吞吐与服务端流逐消息偏差以显式 waiver 标注而不是静默跳过；当前运行缺失基线指标、吞吐单位变化、基线文件缺失、非对象/非数值或损坏均判定失败（首次保存需显式 `--save-baseline`，成功后不再自动覆盖基线以防容差内渐进漂移累积）。

CI 工作流 `.github/workflows/ci.yml` 在 Ubuntu 与 macOS 运行 fmt/clippy/测试矩阵/bench 编译，
在 pull request、push 与定时任务运行本门禁与 nightly cargo-fuzz smoke。

## 3. 实测结果与判定（当前口径：1.0.0-rc.2 发布前复测；主基准沿用 2026-12-17 阶段 C 3 次中位数，分配/内存/CPU 为当前 alloc_probe 实测；历史轮次见 §3.2–§3.5）

| 指标 | PRD 6.1 达标线 | 实测（6.23 当前口径，p50/3 次中位数） | 判定 |
|---|---|---|---|
| 一元热路径延迟（回环 TCP，<1 KB，顺序 RTT） | ≤ 0.5 ms | ~31.7 µs | 达标 |
| 一元热路径延迟（同主机 IPC，<1 KB，顺序 RTT） | ≤ 0.5 ms | ~14.7 µs | 达标 |
| 一元吞吐（回环 TCP，单连接顺序 RTT） | ≥ 50,000 次/秒 | ~31.5k 次/秒 | 未达标（顺序 RTT 口径，见 §4.1） |
| 一元吞吐（回环 TCP，单连接 32 并发在途） | ≥ 50,000 次/秒 | ~104.1k 次/秒 | 达标 |
| 一元吞吐（同主机 IPC，单通道顺序 RTT） | ≥ 50,000 次/秒 | ~68.0k 次/秒（~14.7 µs/次） | 达标 |
| 一元吞吐（同主机 IPC，单端点 32 并发在途） | ≥ 50,000 次/秒 | ~171.0k 次/秒 | 达标 |
| 流式吞吐（TCP 服务端流 32×1 KiB，逐消息 `send`） | ≥ 500 MB/s | ~322 MB/s（~307 MiB/s） | 逐消息口径偏差见 §4.1（waiver） |
| 流式吞吐（TCP 服务端流 32×1 KiB，`send_batch`） | ≥ 500 MB/s | ~523 MB/s（~499 MiB/s） | 达标 |
| 流式吞吐（TCP 服务端流 32×1 KiB，预编码 `send_encoded_batch`） | ≥ 500 MB/s | ~539 MB/s（~514 MiB/s） | 达标 |
| 流式吞吐（TCP 服务端流 8×16 KiB） | ≥ 500 MB/s | ~1.37 GB/s（~1.27 GiB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×4 KiB，逐消息 `send`） | ≥ 500 MB/s | ~582 MB/s（~555 MiB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×4 KiB，`send_batch`） | ≥ 500 MB/s | ~567 MB/s（~540 MiB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×4 KiB，预编码 `send_encoded_batch`） | ≥ 500 MB/s | ~574 MB/s（~547 MiB/s） | 达标 |
| 流式吞吐（TCP 客户端流 8×64 KiB） | ≥ 500 MB/s | ~2.78 GB/s（~2.59 GiB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB，逐消息） | ≥ 500 MB/s | ~1.30 GB/s（~1.21 GiB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB，`send_batch`） | ≥ 500 MB/s | ~1.29 GB/s（~1.20 GiB/s） | 达标 |
| 流式吞吐（IPC 服务端流 32×1 KiB，预编码） | ≥ 500 MB/s | ~1.53 GB/s（~1.42 GiB/s） | 达标 |
| 流式吞吐（IPC 服务端流 8×16 KiB） | ≥ 500 MB/s | ~4.94 GB/s（~4.60 GiB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB，逐消息） | ≥ 500 MB/s | ~1.35 GB/s（~1.26 GiB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB，`send_batch`） | ≥ 500 MB/s | ~1.40 GB/s（~1.31 GiB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×4 KiB，预编码） | ≥ 500 MB/s | ~2.08 GB/s（~1.94 GiB/s） | 达标 |
| 流式吞吐（IPC 客户端流 8×64 KiB） | ≥ 500 MB/s | ~7.81 GB/s（~7.27 GiB/s） | 达标 |
| 编解码开销（FhBin enc+dec vs fh_data） | ≥ 80% 自身基准 | `codec/rpc_encode` ~102.7% / `codec/rpc_decode` ~97.4%（相对直接 fh_data 路径） | 达标 |
| 空闲端点内存（TCP-only，计数分配器存活字节） | < 256 KB | Server ~2.38 KB + Client ~12.46 KB ≈ 14.84 KB（14.50 KiB） | 达标 |
| 空闲端点内存（启用 IPC，服务端+客户端） | < 256 KB | Server ~162.3 KB + Client ~9.35 KB ≈ 171.6 KB（171,624 B；`max_inbox_publishers=32`） | 达标 |
| IPC 活跃 slot 内存（每新增并发调用 slot，客户端+服务端） | ≤ 4 MiB（阶段门禁） | ~4.150 MB（4,149,702 B ≈ 3.96 MiB；阶段 C 目标 ≤3 MB 未达，见 §3.6/§4.2） | 达标（门禁内） |
| 空闲 CPU（TCP / IPC，1.5 s 采样窗口） | ≤ 2.0%（阶段门禁） | ~0.00% / ~0.00–0.66% | 达标 |
| 每在途调用额外分配（框架调用状态口径） | ≤ 2 次 | `Box::pin` 分发 future 1 次；流式路径额外 `Arc<CallState>` 1 次 | 设计满足 |
| 每在途调用总堆分配（`alloc_probe`，阶段门禁） | TCP ≤ 15 / IPC ≤ 20 次 | TCP ~14.65 次（净 ~203.4 B）；IPC ~15.09 次（净 ~73.5 B；1.0.0-rc.2 发布前复测（TCP 热路径移除每调用 Arc 分配后；含调用状态与 IPC 借用上限自适应复制路径）） | 达标 |

### 3.1 分配尺寸分桶（`alloc_probe`，次/调用）

| 传输 | ≤32 B | ≤64 B | ≤128 B | ≤256 B | ≤512 B | ≤1 KiB | ≤4 KiB | ≤16 KiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| TCP | 3.00 | 5.23 | 1.04 | 2.04 | 1.24 | 0.04 | 0.04 | 2.02 |
| IPC | 4.00 | 0.02 | 7.02 | 2.02 | 1.02 | 0.01 | 0.00 | 1.00 |

分桶行合计与主表一致（TCP 14.65、IPC 15.09 次/调用）；IPC 每调用分配下限为 6 个 iceoryx2 样本 loan 元数据（各约 104 B）加客户端 `CallState`/`IpcClientResources`、服务端 `CallShared`、用户分发 future `Box::pin`（约 8 KiB）与借用上限触发的自适应复制缓冲；`ServerCallControl` 已按 slot 复用不再计入每调用分配。

### 3.2 历史对比（v5.0 与 6.11，非当前基线；当前数值见 §3 主表与 §3.6）

| 指标 | v5.0（历史） | v6.11（历史） |
|---|---:|---:|
| TCP 一元顺序延迟 / 吞吐 | ~32.5 µs / ~30.8k/s | ~31.7 µs / ~31.5k/s |
| TCP 一元 32 并发吞吐 | ~97.7k/s | ~104.1k/s |
| IPC 一元顺序延迟 / 吞吐 | ~13.6 µs / ~73.5k/s | ~14.7 µs / ~68.0k/s |
| IPC 一元 32 并发吞吐 | ~183.5k/s | ~171.0k/s |
| TCP 服务端流 32×1 KiB（逐消息 / 批量 / 预编码） | ~254 / ~484 / ~556 MiB/s | ~307 / ~499 / ~514 MiB/s |
| TCP 客户端流 8×4 KiB（逐消息 / 批量 / 预编码） | ~450 / ~574 / ~628 MiB/s | ~555 / ~540 / ~547 MiB/s |
| TCP 服务端流 8×16 KiB | ~1.30 GiB/s | ~1.27 GiB/s |
| TCP 客户端流 8×64 KiB | ~2.51 GiB/s | ~2.59 GiB/s |
| IPC 服务端流 32×1 KiB（逐消息 / 批量 / 预编码） | ~676 / ~637 / ~1.15 GiB/s | ~1.21 / ~1.20 / ~1.42 GiB/s |
| IPC 客户端流 8×4 KiB（逐消息 / 批量 / 预编码） | ~0.98 / ~0.98 / ~1.70 GiB/s | ~1.26 / ~1.31 / ~1.94 GiB/s |
| IPC 客户端流 8×64 KiB | ~4.52 GiB/s | ~7.27 GiB/s |
| IPC 空闲端点内存（Server+Client） | ~231.8 KB | ~231.9 KB |
| IPC 活跃 slot 内存 | ~3.44 MB | ~4.15 MB（确定性采样） |
| 每调用总堆分配 TCP / IPC | ~12.2 / ~11.0 | ~14.63 / ~12.04 |

### 3.3 6.8 评审修复后复测（历史记录，2026-12-17）

- 预算：TCP 每调用总堆分配 14.23 次（≤15）、IPC 11.04 次（≤20）；TCP 空闲端点 13.85 KB、IPC 空闲端点 231.8 KB（均 <256 KB）；IPC 活跃 slot ~4.14 MB（≤4 MiB）；空闲 CPU TCP 0.00% / IPC 1.33%（≤2%）。
- 延迟/吞吐：IPC 一元 ~13.87 µs（~72.1k 次/秒，32 并发 ~169k 次/秒）；回环 TCP ~30.50 µs（~32.8k 次/秒，32 并发 ~111k 次/秒）。TCP 服务端流 32×1 KiB 逐消息 ~333 MB/s、`send_batch` ~584 MB/s、预编码 ~604 MB/s；TCP 客户端流 8×4 KiB 逐消息 ~566 MB/s、`send_batch` ~665 MB/s、预编码 ~674 MB/s；IPC 流式 ~1.37–7.72 GB/s。
- 编解码：`codec/rpc_encode` 为 `codec/fhbin_encode` 的 ~100.4%，`codec/rpc_decode` 为 `codec/fhbin_decode` 的 ~108.8%，满足 ≥80% 要求。
- 门禁判定：PRD 6.1 绝对目标除 `BENCHMARKS.md` §4.1 已记录的两项显式 waiver（TCP 单连接顺序吞吐、TCP 服务端流逐消息）外全部达标；相对基线、缺失/损坏基线、缺失指标与编解码比例校验通过。`alloc_probe` 活跃 slot 采样不再依赖固定 25 ms sleep。

### 3.4 6.11 第四轮评审修复后复测（历史记录，2026-12-17）

- 预算：TCP 每调用总堆分配 14.63 次（≤15，小 STREAM_DATA 静默复制到 512 B 共享 slab 的摊薄增量）、IPC 12.04 次（≤20）；TCP 空闲端点 13.91 KB、IPC 231.88 KB（均 <256 KB）；IPC 活跃 slot ~4.15 MB（≤4 MiB）；空闲 CPU 0.66–1.33%（≤2%）。
- 回归根因与基线说明（WP-A1）：此前相对 6.10 旧基线的 IPC 流式退化主要来自评审修复后在服务端终态 `finish_status` 与客户端响应等待路径上无条件注册超时 timer、以及 IPC 响应读取每帧额外读取时钟/启动 publisher 宽限计时器；本轮已改为偏向就绪 future 的惰性计时器、就绪响应优先轮询并移除每帧时钟读取，相对旧基线 3 次中位数均回到容差内（IPC 客户端流 8×4 KiB 1.31× / 0.76×，服务端流 `send_batch` 1.14× / 0.88×，均在 40%/36% 时间与 25% 吞吐容差内）。同时基线键集合强制一致后，旧基线缺少后续新增的 `codec/rpc_encode`、`codec/rpc_decode` 指标，因此未直接覆盖：先以补齐键集合的旧基线完成 3 次中位数对比确认容差，再显式执行 `--save-baseline` 刷新并纳入门禁校验。编解码框架包装相对 fh_data 为 encode ~102.7%、decode ~97.4%（≥80%）。


### 3.5 6.12 阶段 B 后门禁复测（历史记录，2026-12-17）

- `python3 scripts/bench_gate.py --runs 3`：**OK**；默认关闭压缩，热路径端点选择无额外分配。
- 预算：TCP 每调用总堆分配 14.63 次（≤15）、IPC 12.04 次（≤20）；TCP 空闲端点 14.10 KB、IPC 空闲端点 232.06 KB（均 <256 KB，较 6.11 增加约 0.1 KB 来自重试/健康/压缩配置字段）；IPC 活跃 slot ~4.15 MB（≤4 MiB）；空闲 CPU TCP 0.00% / IPC 1.33%（≤2%）。
- 新增 `examples/compression_probe.rs` 对照（见 §4.6），压缩默认关闭不改变主基准数值。

### 3.6 阶段 C 复测（2026-12-17）

- **C2 TCP 热路径**：`interruptible`、服务端 `run_dispatch` 与 TCP 终态发送改为先轮询已就绪 future 的惰性 deadline timer（就绪路径不注册 Tokio timer），并保留既有单帧快写/分散写/批量写；TCP 顺序一元当前 ~31–34 µs（bare tokio 回环 ping-pong 约 19.4 µs，偏差仍记录于 §4.1，PRD 保留显式 waiver）；流式验收按评审裁决采用 `send_batch`/预编码批量口径（均 ≥500 MB/s）。
- **C3 IPC 空闲 CPU**：采用分层指数退避（控制循环上限 256 ms、槽位接受循环上限 128 ms、接受循环上限 32/100 ms）并保留短活跃窗口；`alloc_probe` 空闲 CPU 实测 **0.00%**（≤0.2% 阶段目标），IPC 现有集成测试全部通过。
- **C4 内存与分配**：`IpcConfig.max_inbox_publishers` 默认 48→32，IPC 空闲端点由 ~231.9 KB 降至 **~171.5 KB**（≤200 KB 阶段目标且 <256 KB 硬预算）；脚本只读路径避免每次选端点的 `Vec`/`Arc` 临时分配，每调用总分配保持 TCP **14.65** / IPC **15.09**（1.0.0-rc.2 发布前 alloc_probe 复测口径（2026-12-18，见 §3 主表与 §4.2）；均未放宽硬预算 TCP≤15 / IPC≤20）。活跃 slot 实测 ~4.149 MB（仍接近 4 MiB 硬预算，阶段 C ≤3 MB 目标尚未达成：slot 内存由 iceoryx2 每通道固定缓冲决定，需后续跨 crate 共享/惰性发现端点改造）；每调用分配 TCP≤10–11 / IPC≤8–9 的结构性目标亦记录为未达标，后续需重构调用状态/IPC 元数据分配。
- **C5 跨平台基线**：`scripts/bench_gate.py` 支持按平台标签解析 `target/bench_baseline.json` / `FH_BENCH_BASELINE` / 受控 `benchmarks/baselines/<platform>.json`（当前仅实测的 `darwin-arm64.json` 与 `README.md` 环境快照模板；`--save-baseline` 默认写入 `target/`，不覆盖受控基线），CI 按 runner 缓存并首次在非 PR 运行测量生成 Linux 基线，PR 运行使用 `--soft` 输出相对回归告警，主干/定时任务保持硬门禁；绝对目标/预算/编解码比例在所有运行中保持硬失败。
- **第五轮评审整改后复测（2026-12-17）**：`python3 scripts/bench_gate.py --runs 3` **OK**（相对基线全部在容差内）；`alloc_probe` TCP 每调用 14.63 次、IPC 14.04 次（硬预算 TCP≤15/IPC≤20，IPC +2 来自取消码共享状态；并发准入门控与 STOP_SENDING 修正未引入回归）；空闲端点 TCP 14.7 KB / IPC 171.5 KB（Server 162.3 + Client 9.2 KB）；活跃 slot ~4.149 MB（≤4 MiB 门禁）；空闲 CPU TCP 0.00%、IPC 0.00–0.66%。

## 4. 偏差与原因说明

### 4.1 TCP 顺序 RTT 吞吐与小消息流式

- 本机裸 tokio 回环 ping-pong（单固定缓冲区、无框架分发/编码）实测约 **19.4 µs/次**。框架一元调用在回环 TCP 上约 32 µs，额外开销主要来自：连接读/写任务与逻辑流状态机、每调用独立任务（panic 隔离）、请求/响应流内帧编解码与调度唤醒。并发流水线（32 在途）下达到 ~105k/秒，满足 50k/s 吞吐目标；顺序 RTT 口径的偏差记录于此。
- 本轮（第 7–9 轮）为 TCP 流接收等待引入每流 `recv_waker`：连接读任务只对实际收到数据/`FIN`/`RESET`/`STOP_SENDING` 的流登记唤醒，并在读批次末统一唤醒，替代连接级 `notify_waiters` 对所有流任务的广播（保留连接关闭与发送信用等待的全局通知），显著降低 32 并发流场景的惊群调度开销：TCP 32 并发一元吞吐由 ~98k 提升到 **~106k 次/秒**，同时将顺序延迟保持在 ~32 µs。新增单帧编码快路径（≤2 KiB 栈直写、更大单块双 `IoSlice` 零拷贝）、内置字符串/字节借用源编码与直写就绪探测优化（先 `try_write` 再按需 `writable().await`）后，顺序延迟 ~31.2 µs、TCP 32 并发口径实测 ~120k 次/秒、客户端流 8×4 KiB 逐消息 ~529 MiB/s（~555 MB/s，达标）、服务端流逐消息 ~324 MiB/s（~340 MB/s）、`send_batch` ~580 MiB/s；并合并流打开状态锁临界区、扩展 32 帧分散写与 IPC 空闲槽位死节点清理（强杀服务端后调用快速 `Unavailable`）；并新增内置标量直接 FhBin 编码与快速解码（无 `DocBuilder` 中间分配/复制，异常自动回退 fh_data）与 `closed_flag` 无锁关闭检查；第 4–6 轮的零拷贝分段写、分散写与批量编码 scratch 复用继续生效。
- 未达标项（6.9 口径）：TCP 服务端流逐消息 32×1 KiB ~333 MB/s（~349 MB/s）仍低于 500 MB/s，列为显式 waiver；客户端流逐消息 8×4 KiB ~566 MB/s（~594 MB/s）已达标。逐消息 `send` 契约要求每条消息独立等待流控信用与写完成确认且需 FhBin 编码；批量/预编码 API 摊薄开销后均达标（6.9 复测：服务端 `send_batch` ~584 MB/s ≈612 MB/s、预编码 ~604 MB/s ≈633 MB/s；客户端 `send_batch` ~665 MB/s、预编码 ~674 MB/s）。大消息流式摊薄开销后 TCP ~1.67–2.84 GB/s、IPC ~5.35–7.72 GB/s。

### 4.2 IPC 热路径、活跃 slot 内存与控制环

- 活跃 slot 内存：数据服务（`req`/`resp`）的 `subscriber_max_borrowed_samples` 绑定 `ipc.max_borrowed_samples`（默认 16，范围 1..=4096；控制服务固定 4），节点 `subscriber_expired_connection_buffer=4`，inbox `max_publishers` 绑定 `ipc.max_inbox_publishers`（默认 32）。`alloc_probe` 通过 9 个并发 hold 调用相对已预热槽位的存活字节增量除以 8 测量每新增 slot（客户端+服务端）；6.8 起在 9 个服务端 hold 处理器全部通过通知确认启动后再快照，测得约 **4.150 MB**（<4 MiB 门禁），修复了固定 sleep 可能提前采样导致此前 ~3.44 MB 低估的问题。
- 每调用分配与槽位复用：服务端 `ServerCallControl` 的 `Arc` 在调用完成且无其他引用（含控制循环、取消表、分离任务持有的 `ServerCall`）时回收到 slot 内池并重置，控制循环不再跨等待持有 `Arc` 克隆，当前 `alloc_probe` 复测 IPC 每调用总堆分配为 **~15.09**（1.0.0-rc.2 发布前复测，2026-12-18；历史优化轮次 ~10.0 不再作为当前口径；含规范化空对象 `()` 响应编码 1 次分配与额外调用状态/控制字段；剩余为 6 个 iceoryx2 loan 元数据、客户端 `CallState`/`IpcClientResources`、服务端 `CallShared` 与用户分发 `Box::pin`）。取消/超时/丢弃的 IPC 调用在发送取消控制前将 slot 标记为不可复用，避免旧服务端管线继续读取同一 slot 时丢弃新调用的前言帧（由双传输回归测试 `client_stream_unknown_method_and_drop_cleanup` 覆盖）；下一调用新建 slot 保证隔离。
- 流式与延迟：IPC 小帧分段在栈上组装后单次 `write_from_slice`（第 4–6 轮）与复用控制对象后，IPC 服务端流 32×1 KiB 逐消息 ~1.30 GB/s（~1.21 GiB/s）、`send_batch` ~1.29 GB/s（~1.20 GiB/s）、预编码 ~1.53 GB/s（~1.42 GiB/s），8×16 KiB ~4.94 GB/s（~4.60 GiB/s）；客户端流 8×4 KiB ~1.35–2.08 GB/s（~1.26–1.94 GiB/s）、8×64 KiB ~7.81 GB/s（~7.27 GiB/s）。IPC 一元 ~14.7 µs（~68k 次/秒）满足 50k/s 与 0.5 ms 目标（与 §3 主表口径一致）。
- 空闲 CPU：IPC 接受/控制循环与槽位接受/控制任务采用 1 ms 短活跃轮询窗口后指数退避空闲睡眠，空闲 1.5 s 采样窗口内约 0.00–0.66%（`ps` 10 ms 粒度与运行波动），低于 2% 门禁（与 §3 主表口径一致）。

### 4.3 IPC 空闲端点内存

- 测量拆分：裸 iceoryx2 `Node` 约 11 KB；主要占用来自 inbox 订阅者连接表（`Receiver.connections` 按 `max_publishers` 分配，`to_be_removed_connections` 按 `max(subscriber_expired_connection_buffer, subscriber_max_borrowed_samples)` 分配）。
- 配置约束：节点 `subscriber_expired_connection_buffer = 4`，inbox 服务 `subscriber_max_borrowed_samples = 4`，inbox `max_publishers = ipc.max_inbox_publishers`（默认 32，范围 1..=256）。实测（默认 32，当前 `alloc_probe` 复测）：Server ~162.3 KB + Client ~9.35 KB ≈ **171.6 KB**（< 200 KiB 阶段目标且 < 256 KiB 硬上限）。
- 权衡：默认最多 32 个并发客户端运行时向同一服务端发布发现消息（单客户端仍可使用全部 `max_concurrent_channels` 个通道）；需要更多独立客户端进程时可调大 `max_inbox_publishers`（代价为线性增加连接表内存）。

### 4.4 分配预算口径

- PRD 6.1 的“每条在途调用额外堆分配 ≤ 2 次”按 DESIGN 12.1 定义为**框架调用状态口径**：分发 future `Box::pin` 1 次（流式路径额外 `Arc<CallState>` 1 次），已满足；其中不包含传输帧缓冲、编码缓冲、Tokio 任务/异步原语与 iceoryx2 样本 loan 元数据等运行期分配。
- 为可量化比较，`alloc_probe` 统计**总堆分配次数**并设定门禁（TCP ≤ 15、IPC ≤ 20，当前实测 ~14.65 / ~15.09）。剩余分配下限包括：用户分发 future `Box::pin`、服务端 `CallShared`、客户端 `CallState`/`IpcClientResources`、IPC 每调用 6 个样本 loan（iceoryx2 每个 loan 约 104 B 元数据分配）等。服务端 IPC 控制对象已按 slot 池复用，不再每调用分配。
- 结论：总分配口径在保留 tokio 独立任务与公开 `DispatchFn` 返回 `Pin<Box<dyn Future>>` 契约下结构上无法降到 ≤2 次，因此 PRD/DESIGN 将其明确拆分为“调用状态 ≤2 次（结构性）”与“总分配阶段目标（函数/门禁约束）”；分配计数仍有回归风险时由 `bench_gate.py` 阻断。

### 4.5 编解码

`rpc_bench` 的 codec 组同时测量 fh_data 直接路径（`codec/fhbin_encode`、`codec/fhbin_decode`）与框架 `Encode`/`Decode` 包装（`codec/rpc_encode`、`codec/rpc_decode`）；当前复测框架包装相对 fh_data 直接路径为 encode ~102.7%、decode ~97.4%，均满足 PRD 6.1 的 ≥80% 要求（第六轮未改动 codec 热路径），并由 `bench_gate.py` 校验该比值。

### 4.6 可选载荷压缩对比（`compression_probe`，2026-12-17）

- 工具：`cargo run --release --all-features --example compression_probe`，16 KiB/64 KiB 高可压缩文本载荷，100 次平均（Apple M5 Max）。
- gzip：16 KiB → 132 B（0.81%，压缩 ~39.1 µs / 418.6 MB/s，解压 ~13.4 µs / 1.23 GB/s）；64 KiB → 274 B（0.42%，压缩 ~107.0 µs / 612.3 MB/s，解压 ~28.2 µs / 2.32 GB/s）。
- zstd：16 KiB → 65 B（0.40%，压缩 ~5.1 µs / 3.24 GB/s，解压 ~4.4 µs / 3.72 GB/s）；64 KiB → 66 B（0.10%，压缩 ~6.7 µs / 9.84 GB/s，解压 ~13.3 µs / 4.91 GB/s）。
- 结论：对可压缩大载荷，线上字节大幅减少，跨主机 TCO 收益近似与压缩比成比例；回环/同主机场景主要付出 CPU 代价，因此默认关闭、仅显式启用 feature 与配置后经连接前导协商生效，且压缩后不缩小则自动按原样发送。随机/不可压缩载荷压缩后不小于原载荷时不置位压缩标记。

### 4.7 与 gRPC Rust（tonic）同机对照（`benchmarks/tonic_compare`，2026-12-17）

- 环境：同一台 Apple M5 Max / arm64，回环 `127.0.0.1`，release 构建；fh_rpc 使用同轮 3 次中位数门禁数据（TCP 一元 ~31.7 µs / ~31.5k 次/秒顺序、32 并发 ~104.1k 次/秒；IPC 一元 ~14.7 µs / ~68k 次/秒顺序、32 并发 ~171k 次/秒）。
- tonic 0.12.3 + prost 0.13 harness（`benchmarks/tonic_compare`，独立 `[workspace]`，不进入核心依赖/CI；`cargo run --release`）：空载荷一元 `Ping` 顺序 **~65.5 µs/次（~15.3k 次/秒）**；32 并发克隆客户端 **~83.0k 次/秒**。
- 结论：同机回环下 fh_rpc 顺序一元延迟约为 tonic 的 1/2（TCP ~2.1×、IPC ~4.5×更快），32 并发吞吐 TCP ~1.25×、IPC ~2.1× 高于 tonic；fh_rpc 的 TCP 顺序吞吐仍低于 PRD 50k/s 目标（§4.1 已记录 waiver），tonic harness 未测 CPU/常驻内存，后续可由 CI runner 扩展采集。

## 5. 复现记录

- 测量日期：主基准 2026-12-17（阶段 C）；分配/内存/CPU 复测 2026-12-18（1.0.0-rc.2 发布前）
- 测量方式：criterion，`--warm-up-time 0.3 --measurement-time 1 --sample-size 10 --noplot`；`bench_gate.py` 默认重复 3 次取各项中位数（`--runs 3`）。`alloc_probe` 为 `current_thread` runtime 预热一次调用后 100 次稳态调用平均与构造前后存活字节差，活跃 slot 为 9 个并发 hold 调用分配 8 个新槽位的存活字节增量平均值，空闲 CPU 为进程 CPU 时间在 1.5 s 窗口的前后差（Linux 优先读取 `/proc/self/schedstat` 纳秒 CPU runtime，其他平台回退 `ps -o time=`；best effort，不可用时跳过对应门禁）。
- 异常值：每次基准存在 0–2 个高/低异常值，未影响量级判定；3 次中位数与延迟/吞吐分离的噪声容差（1–100 µs 延迟 25% 或至多 40% 的 8 µs 抖动、吞吐 25%）用于覆盖 IPC 流式运行波动（全组顺序运行相对独立过滤运行可低 10–25%），硬预算仍严格判定。
- 基线：`scripts/bench_gate.py --save-baseline` 将 3 次中位数指标保存至 `target/bench_baseline.json`；CI 缓存该文件并在 pull request、push 与定时任务中比较（PR 优先恢复 main 分支基线缓存，成功后不自动覆盖基线）。

## 6. `alloc_probe` 的 unsafe 审查边界

`fh_rpc/examples/alloc_probe.rs` 为基准/报告辅助示例，不在 `fh_rpc`、`fh_rpc_macros`、集成测试或生产依赖中链接；核心库与宏 crate 仍保持 `#![forbid(unsafe_code)]`。其唯一 `unsafe` 代码为 `unsafe impl GlobalAlloc for CountingAlloc`，实现仅将 `alloc/dealloc/alloc_zeroed/realloc` 委托给 `std::alloc::System` 并在成功分配时更新原子计数、尺寸分桶与存活字节计数，不进行内存布局假设或裸指针算术。该边界仅用于本报告第 3/4 节的内存与分配测量。AC-03 直接 decode 分配断言由独立测试 `fh_rpc/tests/decode_alloc.rs` 采用同一审查边界（见 DESIGN 13.2 评审记录），仅包围同步 `Decode`/`DecodeOwned` 调用计数，不链接进生产代码。
