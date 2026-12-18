# 变更记录

本文件记录 fh_rpc 的版本演进与不兼容变更。

格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循语义化版本规则。

> 项目尚未发布正式版本；以下记录设计演进与首版实现交付。

---

## [1.0.0-rc.2] - 2026-12-18

> 本候选版汇总 `v1.0.0-rc.1` 标签之后的第五至第十二轮全量评审整改；公共 API 与默认特性保持 rc.1 兼容，但线协议为破坏性变更：`PROTOCOL_VERSION` 由 rc.1 的 1 升至 2（压缩能力位协商），rc.1 与 rc.2 端点不能互通，需两端同步升级。其余为缺陷修复、压缩/IPC/TCP 并发与取消安全加固、配置校验、扩展 crate 修正及测试/文档同步。

### 第十二轮全量评审 17 项整改（PRD v1.32、DESIGN v1.31、BENCHMARKS 6.23，2026-12-18）

- **压缩解压预算原子化**：`try_read_frame` 在连接状态锁内将 pop 压缩帧与预留 `input_len + workspace` 合并为同一原子操作，随后输出增长继续经 `DecompressionSession` 预留；并发消费者不再出现 payload 脱离 wire 预算的窗口，加载失败/取消由 RAII 释放。
- **IPC 流式取消/终态**：`IpcResponseReader` 在状态已 finished（本地 cancel/deadline/finish）时立即返回并 latched terminal；IPC 请求发送/预编码发送/finish 检查 `state.is_finished()`，早期 FIN 捕获同时校验非本地取消，保证 ResponseStream/BidiCall/ClientStreamCall cancel 后 `message()`/`send()`/`finish()` 快速失败且不发布帧；TCP 请求发送同样不再在取消后继续。
- **IPC 服务端早期控制**：pending 控制暂存移入 `ServerSlotCore`，`accept_channel` 安装 current 时在 routing 锁内同步 flush early CANCEL/STOP_SENDING/FIN，已取消调用不再进入 handler。
- **IPC 控制循环自死锁**：客户端未知控制信封版本分支在 routing 锁外释放 upgrade 的 `Arc<IpcClientResources>`，避免 Drop 重入 routing mutex。
- **OutlierEjection 探针泄漏**：unary/streaming 在 pick 后 deadline/select 早退路径调用 `on_local_error` 释放 probe token，避免单端点被黑名单到租约结束。
- **Streaming cancelled 历史污染**：`mark_done` 仅当 pending 仍存在时记录 cancelled，成功完成不再写入 1024 项历史或做 O(1024) retain；仅在失败关联前保留取消历史。
- **outbound permit pre-send**：`reserve_outbound_permit` 的 closed/writer-closed 错误标记 `pre_send`，非幂等 `wait_for_ready` 可安全重试，速率令牌正确退还。
- **服务端响应流 PREAMBLE 原子化与 reset code 传播**：响应流批量打开在容量不足时先等待发送窗口并重试，避免打开无 PREAMBLE 的流；恢复可选 `drop_code` 共享句柄传递 peer `DEADLINE_EXCEEDED`/`REFUSED`/`PROTOCOL_ERROR` 等实际 reset code；客户端支持从部分 PREAMBLE 提取 call_id 进行单调用隔离（`reset_preamble_peek_spans` 同步）。
- **early FIN/取消去重**：`finish_send` 观察 remote FIN/peer-gone 并优先保留已排队 STATUS，`send_control_bytes_retry` 支持取消闭包；流式 `send`/`send_preencoded_frame` 的 remote FIN 捕获排除本地 Cancelled；TCP 已取消调用 dispatch 前跳过 handler；`cancel_direction_sync`/`cancel_sync` 依据 `newly` 去重 reset/STOP_SENDING，trailing STATUS 路径不再重复 cancel。
- **健康检查/丢弃数据**：health probe (`record_health=false`) 失败仍通过 `clear_stale_transport_on_failure` 清理缓存 IPC transport/pool；压缩读路径对 `InboundDataPrecheck::Discard` 直接流式丢弃并立即归还连接信用/WINDOW_UPDATE，不再阻塞 reader 或触发数据预算等待。
- **流打开无跳号**：`open_stream_with_frames` 先预取 writer permit 再分配 stream ID，消除首轮分配丢弃、phantom ID 与额外全局通知。
- **扩展与发布/文档/测试**：`RetryBudgetConfig` 拒绝在 `max_tokens` 处被 f64 吸收的 `refill_per_success`；rc.2 发布说明/迁移指南明确 `PROTOCOL_VERSION 1→2` 线协议破坏性变更；更新 `fuzz/Cargo.lock` 至 rc.2 并在 `package_rc.sh`/RELEASE 清单加入 `cargo metadata --locked` 校验；修正 CHANGELOG/DEV_PLAN/RELEASE/BENCHMARKS 的版本与 provenance 标签、DESIGN 8.1 `ipc.sample_payload_limit` 下限 522 与 ResilientClient pre-send 重试说明、COOKBOOK 速率令牌退款条件、PRD/DESIGN 宏阴性契约改为“方法类型/常量泛型”；移除 active-stream 测试的 wall-clock 自旋，ext 速率令牌单测恢复 20 s 外层 timeout；`check_docs.py` 纳入 CHANGELOG/DEV_PLAN/BENCHMARKS/RELEASE 校验。

### 第十一轮全量评审 13 项整改（PRD v1.32、DESIGN v1.31，2026-12-18）

- **压缩读预算与准入**：压缩读循环改为逐帧精确读取；header/控制帧使用固定 14+8 字节 slack 且不占数据窗口，STREAM_DATA 载荷在读取前由头部 precheck 校验流/连接流控并原子预留 `conn_recv_window` 数据预算，预算不足时在读取 payload 前等待背压（不关闭健康连接）；超窗/未知流 STREAM_DATA 在仅读头部后即按协议错误关闭；准入阶段的本地内存超限改为仅拒绝该流（REFUSED + 归还连接/保留信用）而非 fail_with_goaway；正常准入在状态锁内原子把读预留转为流缓冲并唤醒等待者。
- **zstd/配置校验与并发上限**：新增与运行时一致的 `max_decompression_workspace`（gzip 48 KiB；zstd `DCtx + window + 3×min(window,128 KiB)+256`，window 取 unknown-content-size 帧允许的最大 `WindowLog`），配置校验按 `2×stream_recv_window + workspace` 计算压缩最小连接窗口；服务端 `max_concurrent_calls`/`max_concurrent_streams_per_conn` 校验不超过 `Semaphore::MAX_PERMITS`；修正 config.rs 误挂到 `MAX_MUX_PAYLOAD` 的过期压缩注释与 `MIN_CONN_WINDOW` 文档。
- **IPC 控制面并发与优先级**：客户端/服务端增加 routing 锁，串行化 `current` 安装/清理、early 控制错误、pending 控制暂存与冲刷；服务端先安装 `current` 再交换 early error，客户端 setup 在 routing 锁内安装并 drain，控制循环在 routing 锁内检查/应用或暂存；服务端切换通道时只清理已进入历史通道的 pending，保留未来调用的 early FIN/CREDIT/CANCEL；fresh IPC slot 不再把 setup 前到达的拒绝 STATUS 当 stale 丢弃；服务端 early control-envelope 错误在 shutdown/并发/限流/路由查找/响应前导之前直接返回 Unimplemented。
- **响应关联/重置**：`TcpCancelAction::mark_done` 通过 `cancel` 记录取消历史，避免迟到响应前导误关连接；无完整 PREAMBLE 的响应流 reset 不再按 oldest 猜测归属，改按连接级协议错误唤醒所有 pending（可归属 call_id 时仍隔离单个调用）；`MuxStream::reset` 仅在首次 abort 且已打开时发送 STREAM_RESET；`ServerCall::abort_response` 跳过已 reset/peer reset 响应流；`reset_request_stream` 使用集中 `reset_code_for_error`；流式 `finish` 的响应关联错误补发请求流 reset。
- **IPC 请求 pre-send 语义**：`IpcClientResources` 增加 per-call `request_committed`，PREAMBLE 成功发送后即视为已提交，后续 credit/发送失败不再标记 pre-send；发送等待的取消闭包观察 early remote FIN/peer-gone/control error，FIN 到达时快速中止重试并交回调用方读取已排队 STATUS；IPC 本地 max-size、PREAMBLE 编码与 selector 本地错误补齐 pre-send 标记。
- **流打开调度**：`open_stream_with_policy`/`open_stream_with_frames`/`open_stream_batch_split_with_policy` 先通过 `reserve_outbound_permit` 在 `open_lock` 外等待 writer 队列容量，再在锁内分配单调 stream ID 并同步入队（或保留 fast path），outbound 满队列不再阻塞其他流打开。
- **扩展层**：`RateLimiter` 桶统一使用 `std::time::Instant` 时间线（std 时间戳原样、tokio 经 `into_std()`），同一显式时间戳在虚拟时间推进后映射稳定；`ResilientClient` 用单调 `any_attempt_sent` 防止已触达服务端的调用在后续 pre-send 重试失败时退还速率令牌；`RetryBudget::on_success` 只向上吸附且在 `max_tokens` 内，极小正补充不再归零。
- **发布前分配回归修复（rc.2）**：移除 TCP 热路径每调用 4 次 `Arc` 分配（`MuxStream.sent_data` 内联并在 `release` 时从流状态同步；`CallState.cancel_code` 取消独立 `Arc` 共享句柄、客户端流打开改用 `drop_deadline` 回退；服务端响应流不再额外分配 `drop_code` 共享句柄）；`alloc_probe` 实测每调用总堆分配 TCP **14.65** / IPC **15.09**（门禁 TCP≤15 / IPC≤20 通过）；`python3 scripts/bench_gate.py`（3 次中位数）通过。
- **其他**：IPC dead-node cleanup throttle 由 100 ns 修正为 100 ms（`last_cleanup_ns`）；`integration_suite` 增加 blackholed PONG 的 keepalive 超时关闭测试并用有界无 sleep 间隔覆盖 active stream 跨 idle timeout；ext 速率令牌测试改为直接检查桶的确定性单测；`config_errors` 压缩校验改为独立按各算法 feature 覆盖（含 zstd-only）并在 CI/RELEASE 增加 gzip/zstd 单独矩阵；文档同步 PRD/COOKBOOK 非幂等策略与 pre-send 重试措辞、宏阴性契约（lifetime/type/const trait、方法类型/常量泛型、impl Trait）、PRD 解压预算口径、DESIGN 配置表压缩下限与 CHANGELOG 历史 64 KiB 表述；版本同步至 PRD v1.32 / DESIGN v1.31 / BENCHMARKS 6.23。

### 第十轮全量评审 19 项整改（PRD v1.31、DESIGN v1.30，2026-12-18）

- **压缩与读预算**：连接读门控在 `conn_recv_window` 基础上预留单帧 Mux 头（14 字节）与最大控制帧载荷（8 字节），满窗口数据帧及 `WINDOW_UPDATE`/`GOAWAY` 等带载荷控制帧不再死锁；解压预留改在连接状态锁内原子计入在途 inflight 与真实线上占用，已交付解压消息与未压缩消息一样由调用方持有、不再占用连接解压预算（避免一元/流式持有首条消息阻塞后续 STATUS/帧）；启用压缩的配置校验要求 `conn_recv_window >= 2 × stream_recv_window + decoder workspace`（gzip 48 KiB；第十一轮起 zstd 按运行时 unknown-size 流式 workspace 公式计算），拒绝无法容纳正常满窗口帧的 64 KiB 等不可用组合；`compress_stream_frames` 仅在实际压缩时按需扩容，未压缩帧零拷贝直发；`open_stream_with_frames` 大帧路径在等待 payload 信用/写完成前释放全局打开锁。
- **响应关联与 pre-send**：响应流在前导前 reset 时仅失败最旧挂起调用（记录取消历史避免迟到前导误关连接）并 reset 对应请求流，不再广播影响其他并发调用；`MuxStream` 的已发送数据标志跨 `release` 持久化，缺失流不再被误标 `pre_send`（修复 fallback FIN 失败与响应读取释放后的误判），IPC `acquire_req_credit`/发送失败与本地校验/编码错误补齐 `mark_pre_send`。
- **协议与终态**：迟到/错误响应前导的 kind/version/mode 分支只发送一次 reset 并按 stale 区分 `CANCELLED`；`send_status_and_fin` 失败按 `reset_code_for_error` 映射并跳过对端已 reset 的流；`ServerCall::abort_response` 增加独立 `abort_sent` 标志消除 Deadline 路径重复 reset/STOP_SENDING+FIN。
- **IPC 生命周期/控制**：客户端在 `current` 安装前即启动的控制循环保留 sticky `early_error` 与有界 early 控制暂存并在 setup 时应用/冲刷，未知控制版本优先返回 `Unimplemented`；发送/结束路径与信用等待使用未带副作用的 raw interrupt 等待并优先处理控制错误，`finish_send` 在控制 FIN 发送成功后复查 `ctl_state.error()`；服务端控制循环记录 early unknown-version 错误并在下一调用安装后生效、已取消调用不进入业务 handler；拒绝路径移除冗余信号量、worker 数 4..16、等待客户端响应与管理双订阅者就绪（上限 750 ms）而非静默 Discovery 卡满 3 s，接受循环改用非阻塞 `try_send` 避免满队列阻塞 inbox 处理。
- **客户端健壮性**：`Client::close` 可中断阻塞中的 resolver 等待并在 resolver 返回后于缓存锁内复查关闭状态，关闭后的客户端不再重新填充 resolver 缓存；流式调用传输选择失败统一走 `record_outcome_token` 计入健康/负载均衡记账；一元/流式本地编码与超限错误补齐 pre-send 标记。
- **扩展层（`fh_rpc_ext`）**：`RateLimiter` 的 `std::time::Instant` 输入相对映射到 tokio 虚拟时钟域并吸附近实时采样，暂停时间下 0 时间漂移不再额外发令牌、虚拟推进正确补充令牌；`RateTokenGuard` 在每次尝试开始时乐观消耗、仅在显式 pre-send 错误时恢复可退，在途 future 被丢弃不再退还速率令牌，退款判定统一为 `is_pre_send()`；断路器独立于速率窗口维护有界连续失败样本（`consecutive_failure_threshold <= 4096` 校验）并按最新事件时间剪枝/启动冷却，迟到的旧失败不会立即过期冷却；`RetryBudget` epsilon 判定在预检与扣减间统一并新增边界测试。
- **宏/API/工具/文档**：宏拒绝带生命周期泛型参数的服务 trait，补生命周期泛型 trait、返回位置 `impl Trait`、常量泛型 trait UI 反例；按 rc.1 公共 API 冻结政策恢复 `ProtoError::{UnsupportedVersion, UnknownMode}`（含 Display、`UNIMPLEMENTED` 映射与测试）；API 快照脚本清除 attrs 内嵌的源码 span 并重新生成锁文件；`integration_suite` 移除 `wait_duration` 实际等待与墙钟 elapsed 断言（代理按帧计数事件驱动等待 keepalive PING/PONG，IPC 空闲测试用高精度超时/小超时覆盖，重连循环用有界 timeout），新增 1 KiB 最小流窗口与压缩窗口边界测试；`RELEASE.md`/CI 增加扩展 crate 与 `benchmarks/tonic_compare` 的 fmt 检查并格式化 `tonic_compare`；rustdoc 澄清非幂等调用仍可对 pre-send 错误执行 `wait_for_ready`；DESIGN 追溯矩阵修正为 BR-01～BR-15；修正 CHANGELOG 中 `stream_recv_window=64 KiB` 为合法下限的错误表述（实际下限 1 KiB）；版本同步至 PRD v1.31 / DESIGN v1.30 / BENCHMARKS 6.21。

### 第九轮全量评审 19 项整改（PRD v1.30、DESIGN v1.29，2026-12-18）

- **压缩读预算/工作区精确化**：读预算门控改按实际占用字节 + 单帧 Mux 头余量计算并限制单次读取（压缩读缓冲按需分配并避免 capacity 计入窗口门槛），修复最小 64 KiB 连接窗口下满窗口 MuxFrame 死锁与容量余量导致的 head-of-line 阻塞；入站 `STREAM_DATA` 内存检查改用真实流接收缓冲与在途 inflight（未解析读缓冲由读门控按实际占用计入），不再把未到半窗口阈值的 pending credit 当作 live wire 误关健康连接；zstd workspace 使用运行时 `DCtx::sizeof()` 且流式解码计入 inBuff/outBuff，64 KiB 最小窗口下 zstd 明确返回 `ResourceExhausted`；gzip 改为自实现零分配 header 解析（跳过 FEXTRA/FNAME/FCOMMENT、校验保留位与 FHCRC）+ CRC32/ISIZE 校验 + `DeflateDecoder`，workspace 计 48 KiB（覆盖 flate2 backend >42,368 字节状态）；`DecompressionSession` 取消冻结 `wire_floor`，按当前真实线上占用动态预留并校验在途 inflight。
- **IPC 生命周期/错误/队列**：未知控制版本错误在发送/结束路径优先映射 `Unimplemented`（不再被 `closed` 覆盖为 `Unavailable` 或触发 INTERNAL cancel/端点失效）；拒绝路径改有界 mpsc 队列 + 固定 worker 池、pending discovery 去重并监听 `shutdown_notify`；终态 STATUS 发布前将旧 `ServerCall` 标记 retired，防止克隆窃取下一调用请求样本；控制队列满设置 `peer_gone` 并唤醒信用等待者，服务端接收循环检查槽位关闭；关闭/中断不再以 INTERNAL 覆盖真实错误。
- **流式/发送路径**：响应流 PREAMBLE 跨 assembler/recv_buf 分段可提取 call_id；无 PREAMBLE 的 RESET 以隔离方式唤醒 pending（不关闭共享连接）；迟到/已取消调用的带 method_name 响应前导只 reset 该流不 `fail_unidentified_pending`；`send_bytes`/`send_frame_ack`/`send_small_ack`/`send_frames_ack`/fallback 与响应读取在未发送请求数据时将错误标记 `pre_send`；多批次发送的 `CreditGuard` 支持按批 commit 并在取消/丢弃时退还未发送余额；初始 `open_stream_with_frames`/`open_stream_batch_split` 与 `send_frames_and_finish` 使用有界批次/提前 fallback，不再物化无界 `Vec<MuxFrame>`；非法服务端 stream_id（如 1）低于 peer_base 拒绝；Deadline 分支移除重复 abort。
- **LB/扩展/宏**：`OutlierEjection` 通过内层 token-aware 接口建立外层→内层 token 映射，修复嵌套组合 probe 泄漏；`fh_rpc_ext` 的 `RateLimiter` 支持 `std`/`tokio` 时间戳统一虚拟时钟、`RetryBudget` 修正 f64 累加精度并拒绝极端 `max_tokens`、取消错误改零分配 `RpcError::cancelled()`、断路器 consecutive 按时间序重算、pre-send 本地拒绝退还速率令牌；宏显式拒绝 `impl Trait` 参数/返回与 trait 类型/常量泛型并补 UI 反例。
- **测试/工具/文档**：修复 `TestTcpProxy` accept 竞态（先同步决定转发/丢弃再通知 attempts）、`review_fixes` 注册后再路由、测试服务/断连事件等待与 backoff 窗口稳定性；API 快照脚本纳入顶层 `attrs`/`deprecation`，`reset_code_for_status` 弃用标记入锁；移除 `ProtoError` 中从未由解码器构造的 `UnsupportedVersion`/`UnknownMode` 死变体（该变体移除在第十轮按 rc.1 公共 API 冻结政策撤销并恢复）；修正 CHANGELOG/RELEASE_NOTES/README/DEV_PLAN/DESIGN/BENCHMARKS 的 wait_for_ready、最小窗口、宏名、追溯矩阵、复现命令与旧基线口径；版本同步至 PRD v1.30 / DESIGN v1.29 / BENCHMARKS 6.20。

### 第八轮全量评审 25 项整改（PRD v1.29、DESIGN v1.28，2026-12-18）

#### Deprecated

- `fh_rpc::proto::reset_code_for_status(StatusCode) -> u32` 已恢复并标记 `#[deprecated(since = "1.0.0-rc.1", note = "use reset_code_for_error(&RpcError) to classify the actual failure")]`；保留历史状态码映射行为以维持 rc.1 兼容性，新代码应调用 `reset_code_for_error`。


- **压缩与内存预算**：解压计划区分解码 workspace 与声明输出（zstd 已知内容大小一次解码，未知大小流式解码并计入 `DCtx`+窗口+`window + 3×min(window,128 KiB)`），早期实现中 `conn_recv_window=64 KiB`/`stream_recv_window=64 KiB` 实验配置下曾可放行 gzip 小帧（注：`stream_recv_window` 合法下限实为 `MIN_STREAM_WINDOW=1 KiB`；第十轮起配置校验要求 `conn_recv_window >= 2×stream_recv_window + workspace`，64 KiB 组合会被拒绝；zstd 因 decoder workspace 需更大连接窗口，超出返回 `ResourceExhausted`）；解压输入、workspace 与实际输出容量通过 RAII `DecompressionSession` 预占/收缩/释放，连接读任务增加预算门控，已缓冲线上字节、读缓冲实际占用与在途解压预留之和不超过连接窗口，防止输出与线上窗口叠加；`append_bounded` 对精确 16 KiB 分块几何扩容消除 O(N²) 重分配；gzip 严格拒绝截断、多 member 与尾随垃圾，zstd 严格单帧遍历拒绝尾随/串联/保留头位/保留块类型，窗口超限仅按 `ZSTD_error_frameParameter_windowTooLarge` 归类 `TooLarge`；压缩 fuzz 覆盖多档输出上限。
- **响应流与协议严格性**：响应流在 PREAMBLE 前收到 RESET 仅隔离该逻辑流并唤醒/清理对应调用，不关闭共享 TCP 连接，且保留已收前导；响应 PREAMBLE 禁止携带方法名；PREAMBLE 流内帧头 flags 统一为 0（能力位位于载荷 flags），超长 PREAMBLE 统一 `PreambleTooLarge`；`reset_code_for_status` 作为 `#[deprecated]` 兼容 API 恢复并保留历史状态码映射（`NotFound` 等返回 `PROTOCOL_ERROR`，新代码应使用 `reset_code_for_error`）；`ResourceExhausted` 统一映射 `REFUSED`，IPC 终态失败不再重复发送 `STOP_SENDING` + `FIN`，一元响应最多一条 MESSAGE。
- **IPC 生命周期与隔离**：slot 归还/清理/代际与运行时关闭在池锁内校验，setup 在 await 前捕获代际，活跃调用注册与关闭原子竞争修复；未知控制信封版本错误优先于关闭态映射 `Unimplemented`；陈旧 `ServerCall` 克隆发现调用已失活即停止读取；拒绝等待队列满时异步等待而不丢弃 discovery；预编码批量发送容忍 early FIN 并保留排队 STATUS；`Client::close` 可及时中断 IPC 建立/发送重试与 TCP 建连/握手（取消发送变体 + `try_lock` 关闭端点），不等连接锁；本地取消/超时不触发 `invalidate_endpoint` 清空池。
- **Mux/LB/重试/宏**：大载荷分片发送改为有界批次流式 flush（≤64 帧/1 MiB，不预分配无界 `Vec<MuxFrame>`）；非幂等调用的快速写路径正确标记 pre-send；`OutlierEjection` 转发真实令牌给内层并限制移除墓碑 4096；一元幂等或所有 pre-send 可 `wait_for_ready`，流式仅 pre-send 重试启动（不重放已发请求）；宏显式拒绝方法级类型/常量泛型并新增 try-pass/fail UI 用例。 
- **扩展层（`fh_rpc_ext`）**：断路器窗口用 `retain` 清理所有过期样本并按时间戳有界淘汰，修正失败标记反相；`RateLimiter` 统一 tokio 时钟支持暂停时间，对高速率等待施加 1µs 最小退避避免空转；在途 future drop 记中性并释放半开槽；并发准入失败退还已消耗速率令牌。
- **测试与文档**：`TestTcpProxy` 稳定代理替换重连/负载均衡/`wait_for_ready` 的 bind-drop 端口竞态并加入确定性连接尝试计数与退避断言；测试服务慢调用/慢流改用可控门控，移除真实 sleep；新增严格压缩、预算、协议重置、扩展虚拟时钟/乱序窗口回归测试；`COVERAGE.md` 修正 Lines/Regions 列颠倒（行 77.44%/函数 77.05%/区域 76.74%），同步 DESIGN PREAMBLE/STOP_SENDING/生命周期/预发送字段/压缩/覆盖率、PRD wait_for_ready 与压缩要求、COOKBOOK 断路器语义、DEV_PLAN 与 BENCHMARKS 4.2 口径。

### 第七轮全量评审 22 项整改（PRD v1.28、DESIGN v1.27，2026-12-17）

- **IPC 信用/拒绝/关闭**：`IpcControlState::wait_cancel_or_fin` 使远端 FIN 唤醒被请求信用阻塞的发送者；server-stream 发送失败且收到 FIN 时继续读取已排队 STATUS，client-stream/bidi 遇到 early FIN 将发送错误延迟到终态读取；拒绝等待队列有界且不丢弃 discovery、排空在客户端发布者退出后立即结束；`Client::close` 通过活跃调用表取消在途 IPC 调用、发送 CANCEL 并唤醒等待；IPC slot 携带端点代际，resolver 移除/清理后 in-flight 调用不再把 slot 写回池；STATUS 后迟到样本会退休旧 slot 而不是误报下一次调用。
- **LB/重试与挂起唤醒**：一元选端点增加 drop 守卫，future 被外部丢弃时释放半开探针；`PendingStreams` 记录有界已取消 call_id，响应前导前 RESET/未知 call_id 唤醒挂起等待者且不误伤后续调用；`LocalityAware` 转发 token 选取/结果/本地错误/端点移除；`OutlierEjection` 对已移除端点的迟到结果不重建状态。
- **解压与 zstd**：解压预算按连接窗口同时计入已缓冲线上字节、最大输出、解码 workspace 与压缩输入；输出按实际容量持有并在 drop 时归还；zstd 解码改用 `DCtx::decompress_stream` 并按原始错误码判断窗口超限（不依赖英文错误文本，thin 构建一致归类 `TooLarge`）。
- **协议/宏/配置**：`ProtoError::reset_code` 将 `PreambleTooLarge` 归为协议错误；终态 STATUS 发送失败按实际失败原因选择重置码；IPC `finish_send` 使用集中映射；backoff base/max 纳入 24h 配置校验；宏只按输入类型实际出现的生命周期决定输出 `'_` 复用，并将合成生命周期插入类型/const 泛型之前；`StreamLifecycle::on_stop_sending` 仅停止发送方向；服务端响应流打开在 select 前记录 peer reset/deadline 码供 drop 使用。
- **扩展韧性层（`fh_rpc_ext`）**：`BreakerPermit::neutral` 释放半开探测槽；准入等待阶段 permit 为未激活状态，drop 记录中性结果；`record_at` 尊重 `half_open` 参数并支持 Open 惰性半开结果；`minimum_calls` 校验 ≤4096；重试预算令牌在真正发起下一次尝试前扣除；`wait_until_ready` 优先检查关闭/取消/截止时间再 poll 准入 future。
- **工程/测试/文档**：API 快照使用 `--document-hidden-items` 纳入 `LoadBalancer` 隐藏 token 方法与 `RpcError::is_pre_send`；CI 增加扩展 crate clippy；`soak --transport both` 无 `ipc` feature 在运行前报错；测试以持端口代理/拒绝监听替代 bind-drop 端口竞态，移除墙钟断言与 stage_d 真实 sleep；COOKBOOK/DESIGN/PRD 更新 wait_for_ready pre-send、半开探针等待全部 in-flight、STOP_SENDING 语义；BENCHMARKS §4.2 与主表统一 IPC 吞吐/空闲 CPU 口径；CLAUDE 分配数值与当前实测对齐；覆盖率基线重新采集。

### 第六轮全量评审 17 项整改（PRD v1.27、DESIGN v1.26，2026-12-17）

- **IPC 流式借用与信用**：IPC 解码按实际打开服务的静态 `subscriber_max_borrowed_samples` 取有效借用上限，达到上限时自适应复制为自有 `Bytes` 并立即释放共享内存样本，流式持有 `DocBuf`/`Message` 超过 `max_borrowed_samples`（含默认 16、配置不一致）不再阻塞/失败；STATUS 后尾帧检测在借用预算耗尽时失败安全（先释放帧再校验）；客户端 `acquire_req_credit` 观察远端 FIN，一元早退/拒绝（含 `channel_queue_capacity=1` 与并发超限）不因信用等待死锁；服务端退出路径归还请求信用并发送 FIN。
- **响应前导与挂起唤醒**：响应流首帧非 PREAMBLE、解码失败、错误类型/版本/模式均唤醒或拒绝对应 pending 调用并释放/重置流，不再永久挂起；服务端响应流强制 `StreamKind::Uni`；服务端响应流 open 保留调用截止时间/取消码；STATUS 编码失败回退最小固定载荷并在发送失败时重置流；STATUS 后尾帧显式 `STREAM_RESET(PROTOCOL_ERROR)`；`MuxStream::finish` 在收到 `STOP_SENDING` 时返回重置码；reset 码映射集中到 `proto`（未知版本/模式 → UNIMPLEMENTED、ResourceExhausted → REFUSED）。
- **压缩与内存预算**：解压前按最大可能输出向连接级接收内存预算（`conn_recv_window`）预留、输出由共享所有权 `Bytes` 释放归还；解压输出纳入连接级硬上限；zstd 解码窗口超限归类 `TooLarge` → `ResourceExhausted`；新增真实客户端请求压缩 wire 断言（gzip/zstd FRAME_FLAG_COMPRESSED 与线长缩小）及真实服务端解压端到端测试；压缩 STATUS 与 bomb 回归测试保留。
- **重试、截止时间与负载均衡**：`OutlierEjection` 以探针令牌+租约隔离半开探针，任意取消只释放匹配探针，旧调用失败不推进新冷却，端点移除清理状态，本地选择错误释放探针，非后端失败码复位被动失败，远端响应重置被动失败；客户端默认截止时间校验（`Duration::MAX` 拒绝）、流式/流式重试整体期限纳入策略 `total_budget` 并在每次选端点后按剩余时间更新尝试期限；关闭感知等待（重试退避/`wait_for_ready` 监听客户端关闭且关闭后拒绝新建端点条目并返回 Local Unavailable）；`wait_for_ready` 仅重放发送前或幂等调用；selector 配置错误为 Local Unavailable，不触发重试/健康剔除；resolver 移除端点同步清理 IPC 端点池/缓存。
- **扩展韧性层（`fh_rpc_ext`）**：断路器窗口有界（4096 样本、增量失败率）、permit 中性结果、半开探针 epoch 与完成条件（A 成功 B 失败不误关闭）、`record_at` 遵守 `half_open`；RateLimiter 时钟回退不倒退补充基准；RetryBudget 等待前检查、等待成功后扣除，取消不泄漏；本地/准入/取消/超时/应用错误中性计数，仅传输或远端 Unavailable/Internal/DataLoss 计后端失败；ResilientClient 关闭快速失败并感知等待关闭、只重试幂等或发送前错误；集成测试去除端口 bind/drop 竞态与真实 sleep。
- **协议/服务端细节**：健康检查仅跳过精确 `__fh_rpc` 或 `__fh_rpc/`；服务端 `messages_sent` 仅在发送成功后递增（含批量逐条与 unary 终态成功）；修复流式早退/尾帧/响应流打开边界；resolver 端点 churn 释放 IPC 资源。
- **宏与工程/测试**：`#[fh_rpc::service]` 对每个 `'_` 输入生命周期独立生成生命周期参数（输出 `'_` 复用唯一输入或独立），新增 trybuild 诊断反例（服务端流 `idempotent`、压缩属性缺少 `=`、属性值语法）；`review_fixes` 去除墙钟断言/重命名并新增 IPC 低借用流式、配置不一致、queue=1 拒绝、畸形响应前导、压缩端到端回归；`stage_e` 随机工作调用断言返回值；`package_rc.sh` 工作区与 fh_data tar 排除 fuzz/corpus/artifacts/`__pycache__`；`bench_gate.py`/`alloc_probe` 缺失 IPC active-slot 测量硬失败；`soak --transport both` 无 `ipc` feature 显式报错；`check_docs.py` 校验 DEV_PLAN 的 BENCHMARKS 版本。
- **文档一致性**：DESIGN 补全 `StatusCode` 全集、修正 `STOP_SENDING` 不响应 RESET 与入站 `Uni|Bidi` 释放语义，补充解压内存预算与 IPC 自适应借用；BENCHMARKS 6.17 统一当前分配/内存/CPU/编解码/空闲端点数值与分桶合计；RELEASE/COVERAGE/RELEASE_NOTES/COOKBOOK/DEV_PLAN/示例按当前行为与命令修正；PRD v1.27 ↔ DESIGN v1.26。

### 第五轮全量评审 19 项整改（PRD v1.26、DESIGN v1.25，2026-12-17）

- **一元早退死锁与 STOP_SENDING**：客户端一元响应读取与请求写入并发进行，服务端提前拒绝/早退时为入站 Bidi 请求流发送 STOP_SENDING；STOP_SENDING 仅停止发送方向，不再重置或阻塞接收（Bidi 响应 STATUS 仍可读取）；新增 300 KiB 请求早退回归测试。
- **扩展韧性层**：断路器 permit 引入 epoch 与状态校验，过期 Closed/HalfOpen 结果不再误关闭/误重开；`ConcurrencyLimiter::new(usize::MAX)` 校验拒绝避免 panic；ResilienceConfig 与每调用 RetryPolicy 完整校验（max_attempts/backoff/budget/jitter）；wait_for_ready 使用正退避与抖动、零延迟让出、等待同时监听取消与截止时间、`Duration::MAX` 不 panic；重试预算统一覆盖策略与 wait_for_ready，远端 Unavailable 不重放。
- **压缩与协议版本**：`PROTOCOL_VERSION` 升至 2（压缩能力位仅在 v2 协商，v1 对端显式版本拒绝）；zstd 编码窗口绑定输入、解码 `WindowLogMax` 限制；解压移出连接状态锁且输出受接收流/连接窗口上限约束；IPC 拒绝 COMPRESSED 标志；压缩 wire 测试覆盖 gzip/zstd 的 MESSAGE 与 STATUS 压缩标志/线长及 preface 能力位；新增压缩 bomb 与压缩 fuzz 目标。
- **IPC 健壮性**：低 `max_borrowed_samples=1/2` 下 unary 正常（提前释放 PREAMBLE 样本、必要时复制首个消息负载）；`IpcControlState` 使用 u64 打包错误态支持完整 u32 码空间（`0xFFFFFFFF` 不再被当哨兵），未知 reset 码保留 `raw_code`；客户端忽略迟到旧 `channel_id` 样本；信封长度上溢校验；压缩控制 fuzz 覆盖。
- **Mux/客户端协议**：退休流 ID 判定加入发起方下界（非法 ID 1 触发协议错误关闭）；MuxStream 公开发送 API 禁止在 peer-initiated Uni 流反向发送；MuxConnection 句柄引用计数 Drop 自动关闭；取消码通过共享句柄在流打开阶段保留 DEADLINE_EXCEEDED/CANCELLED；STATUS 后迟到 RESET 被忽略；已知模式错误流布局返回 PROTOCOL_ERROR；reset 映射集中到 `proto::reset_code_for_error`（ResourceExhausted→REFUSED）；服务端 unary 响应缓冲与 finish_status 用 send_lock 串行化；流式 tracing 计数修正。
- **重试/LB 语义**：默认截止时间纳入整体重试期限；wait_for_ready 仅重试 Transport 来源 Unavailable（远端 handler Unavailable 不重放）并受幂等/最大尝试次数约束；本地确定性错误不重试且不记端点失败/剔除；OutlierEjection 过滤客户端取消/截止时间与业务应用错误，半开仅允许单探针且失败立即重开；流式调用通过 CallState 终态观察者记录成功/失败，三个流式启动路径支持 wait_for_ready。
- **客户端生命周期**：resolver 解析受调用截止时间/取消约束；解析移除的端点标记 retired 并关闭连接，旧快照不再重连，连接句柄 Drop 回收 socket/任务；diagnostics 作用域与 selector 一致；健康探测跳过保留路由缓存且保留路由不受 per-service 状态过滤；Server 调用准入与关闭通过原子门控消除 active_calls 竞态；优雅关闭期间 IPC 拒绝新 discovery（已有通道继续服务健康检查）。
- **宏与测试/工程**：宏规范化不再把 `&self` 绑定到方法生命周期，保留显式生命周期（含多生命周期）并增加包装委托编译测试；UI 反例拆分为独立用例；fuzz `frame_decode` 通过隐藏 `fuzz-support` feature 入口编译（不暴露 Preamble/TraceContext 公共 API）；API 快照脚本去除不稳定 DefId 并分别锁定字段/变体/变体字段；stage_b 统一外层超时、stage_e 取消传播严格断言、fault_injection 子进程 RAII 守卫、stage_d 去除墙钟断言、soak 真正断言清理、alloc_probe 基线覆盖注册并实际启动数归一化、typed 层文案/测试去除零拷贝误述、package_rc 纳入 fuzz/deny/toolchain 并校验版本；bench_gate 默认保存到 target 不覆盖受控基线、移除伪造 Linux 基线、CI 补 serde-adapter 与 --doctests 覆盖率、fuzz 300s 覆盖 main。
- **文档一致性**：DESIGN 修正状态码全集、前导版本/压缩 flags、MESSAGE/STATUS 压缩 flags、MuxConfig compression、默认 inbox 32 与内存/CPU/分配数值；PRD/README/BENCHMARKS/CHANGELOG 统一当前实测口径（IPC 空闲 ~171.5 KB、CPU 0.00–0.66%、分配 14.63/14.04、活跃 slot 4.05–4.15 MB）；DEV_PLAN 更新至 PRD v1.26/DESIGN v1.25/BENCHMARKS 6.16 并标记 G1–G5 已闭环，纳入 check_docs。

---

## [1.0.0-rc.1] - 2026-12-17

### 1.0.0-rc.1 稳定化与发布（PRD v1.25、DESIGN v1.24，2026-12-17）

- **E1 长稳与故障注入**：新增 `tests/stage_e.rs`（TCP 连接反复建立/关闭资源回收、慢消费者流控背压与恢复无丢失、半开连接保活/部分前导超时、取消/超时并发交错、IPC 槽位池交错、`max_inbox_publishers=1` 边界返回 `Unavailable(ExceedsMaxSupportedPublishers)` 及释放后恢复）与 `tests/fault_injection.rs`（子进程 `SIGKILL` 服务端流中断与客户端崩溃，断言 `Unavailable`/资源清理/后续调用恢复）；`mux/flow.rs` 与 `transport/ipc/mod.rs` 新增确定性种子随机交错信用窗口/slot 池属性测试；新增 `examples/soak.rs` 长稳探测。
- **E2 API 稳定与发布准备**：新增 `scripts/api_snapshot.py` 与 `api/fh_rpc.api`、`api/fh_rpc_macros.api` 公共 API 快照锁（rustdoc JSON）；`docs/RELEASE.md` 记录 SemVer、弃用策略、发布检查清单与 0.1→1.0.0-rc.1 迁移；新增 `examples/quickstart.rs`、`examples/retry_and_transport.rs` 与 `tests/readme_quickstart.rs` 校验 README 快速开始；示例覆盖四种模式/取消/负载均衡/双传输/重试/typed/观测；`scripts/package_rc.sh` 在 `fh_data` 本地路径依赖约束下生成 1.0.0-rc.1 源码发布包，`fh_rpc_macros` 支持独立打包/`cargo publish --dry-run`。
- **E3 工程与文档自动化**：CI 增加 API 快照检查与 `coverage` 作业（cargo-llvm-cov，基线行 76.92% / 函数 76.12% / 区域 76.78% 记录于 `docs/COVERAGE.md`），保持 Linux/macOS、feature 矩阵、可选扩展 crate、`cargo-deny`/`audit`、rustdoc、MSRV 1.89、fuzz smoke 与 bench gate；新增 `docs/DEPLOYMENT.md` 补充 IPC `/dev/shm` 用户/组与命名空间隔离、容器部署及明文 TCP 外围防护（不内置 TLS）；记录 Windows 平台评估。
- **E4 1.0 发布候选**：workspace 版本升至 `1.0.0-rc.1`；新增 `docs/release/RELEASE_NOTES_1.0.0-rc.1.md`、`docs/release/ANNOUNCEMENT_1.0.0-rc.1.md`；CHANGELOG 归档折叠开发期逐轮记录（性能汇总见下）；打 tag `v1.0.0-rc.1`。
- **性能汇总（沿用阶段 C 实测，阶段 E 未改核心热路径）**：TCP 一元顺序 ~31.7 µs / 32 并发 ~104k 次/秒（tonic 对照 ~65.5 µs / ~83k）；IPC 一元顺序 ~14.7 µs / 32 并发 ~171k；空闲 IPC CPU 0.00%，空闲 IPC 端点 ~171.5 KB；每调用总分配 TCP ~14.63 / IPC ~14.04；活跃 slot ~4.06–4.15 MB、TCP 顺序吞吐/流式逐消息与分配结构性目标保留显式 waiver（详见 `docs/BENCHMARKS.md §3.6/§4.7`）。
- **兼容性/安全边界**：未新增元数据、拦截器、TLS/鉴权/加密公共接口；协议帧与核心依赖清单不变；`fh_data` 保持本地路径+版本 `0.2.0` 依赖（crates.io 发布需先发布 `fh_data 0.2.0`）。

<details>
<summary>开发期逐轮记录（0.1.0 开发态，已归档折叠）</summary>

### 阶段 D：生态与体验（PRD v1.24、DESIGN v1.23，2026-12-17）

- **D1 可观测性导出**：新增 `examples/metrics.rs`（tracing Layer 统计 `call.end`/`call.error`/`transport.selected` 与 Span `rpc.transport`，渲染 Prometheus 文本）；`docs/COOKBOOK.md` 给出 OTel `tracing-opentelemetry` 应用侧桥接方式与指标口径；核心不新增指标公共 API。
- **D2 客户端韧性扩展**：新增独立可选 crate `fh_rpc_ext`（独立 workspace）：`CircuitBreaker`（失败率/连续失败阈值、Open→HalfOpen 探测恢复、RAII 结果记录）、`ConcurrencyLimiter`、`RateLimiter`、`RetryBudget`、`ResilientClient`（准入顺序、幂等+`RetryPolicy` 重试、预算/截止时间/取消联动）；含状态机单测、故障隔离/恢复与重试预算集成测试、`resilient` 示例。
- **D3 只读内省**：新增 `fh_rpc::introspect` 快照类型与 `Server::services`/`Server::diagnostics`、`Client::diagnostics`；仅暴露服务/方法/模式/状态与端点诊断摘要，不暴露私有字段/Preamble/TraceContext、无元数据通道；新增 `examples/inspect.rs` 与只读/不泄漏断言测试。
- **D4 横切逻辑范例**：新增 `examples/cookbook_wrappers.rs`（包装生成客户端 stub 鉴权断言/默认注入/调用后记录；包装服务端统一错误映射；说明重试与取消交互）与 cookbook 文档；不新增拦截器 API。
- **D5 类型化消息层**：新增独立可选 crate `fh_rpc_typed`（独立 workspace）：`Typed<T>` 包装 serde 派生类型，编码与 `Serde<T>` 逐字节一致，支持 `DocBuf` 透明互转；覆盖嵌套结构、枚举、`Option` 往返/确定性/错误测试与 `typed_echo` 示例/RPC 集成测试；核心依赖与无类型 API 不变。
- **D6 宏增强与诊断**：`#[fh_rpc::service]` 新增方法级 `idempotent`（仅一元）、`default_deadline_ms`、`compression`（gzip/zstd/none）属性并在生成客户端应用默认选项；完善非法属性/取值/流式幂等编译错误；补齐 trybuild 正例（`ui_pass`）与负例、doctest 编译校验，`cargo doc -D warnings` 无警告；新增 `tests/stage_d.rs` 集成测试。
- **文档/CI**：PRD 升至 v1.24、DESIGN 升至 v1.23（新增 §18）、BENCHMARKS 升至 6.14；新增 `docs/COOKBOOK.md`；README/CLAUDE/CHANGELOG 版本引用同步。

### 阶段 C：性能对标与优化（PRD v1.23、DESIGN v1.22，2026-12-17）

- **C1 tonic 对照基准**：新增独立 `benchmarks/tonic_compare`（tonic 0.12 + prost 0.13，独立 `[workspace]`，不进入核心依赖/CI），同机回环空载荷一元对照：tonic 顺序 ~65.5 µs（~15.3k 次/秒）、32 并发 ~83.0k 次/秒；fh_rpc 同轮 TCP 顺序 ~31.7 µs（~31.5k）/32 并发 ~104.1k，IPC 顺序 ~14.7 µs（~68k）/32 并发 ~171k，结论记录于 `BENCHMARKS.md §4.7`。
- **C2 TCP 写路径与热路径**：`interruptible`、服务端 `run_dispatch` 与 TCP 终态发送改为先轮询已就绪 future 的惰性 deadline timer（就绪路径不注册 Tokio timer），保留既有单帧直写/分散写/批量写；PRD 6.1 流式吞吐经评审明确采用 `send_batch`/`send_encoded_batch` 批量口径（逐消息偏差保留 waiver），TCP 单连接顺序吞吐保留既有显式 waiver（当前 ~31–34 µs / ~30–31k/s，低于 20 µs/50k 目标，报告记录偏差）。
- **C3 IPC 事件驱动评估与退避**：评估 iceoryx2 `Listener`/`WaitSet` 代价后采用分层指数退避（控制循环上限 256 ms、槽位接受 128 ms、接受循环 32/100 ms）保持短活跃窗口与退出检测；`alloc_probe` 空闲 IPC CPU 实测 **0.00%**（≤0.2% 目标），IPC 集成测试全部通过。
- **C4 内存与分配余量**：`IpcConfig.max_inbox_publishers` 默认 48→32，IPC 空闲端点总数 ~231.9→171.5 KB（Server ~162.3 KB + Client ~9.2 KB；≤200 KB 目标，<256 KB 硬预算）；客户端选端点热路径去除临时 Vec/Arc 分配，每调用总分配保持 TCP 14.63 / IPC 12.04（硬预算 TCP≤15/IPC≤20 未放宽）；活跃 slot ~4.06–4.15 MB（≤4 MiB 门禁）与 TCP≤10–11/IPC≤8–9 结构性目标未达成，原因与后续方向记录于 `BENCHMARKS.md §3.6`。
- **C5 跨平台基线**：`scripts/bench_gate.py` 支持 `benchmarks/baselines/<platform>.json` 解析（新增 `darwin-arm64` 基线、`linux-x86_64` 种子与环境快照模板 README）；CI 按 runner 平台缓存种子基线，PR 使用 `--soft` 对相对基线回归输出告警，主干/定时任务与绝对目标/预算/编解码比例保持硬门禁。

### 阶段 B：gRPC 能力 Tier-1（PRD v1.22、DESIGN v1.21，2026-12-17）

- **完整状态码（WP-B1）**：`StatusCode` 补齐 gRPC 标准码 `AlreadyExists(6)`、`PermissionDenied(7)`、`FailedPrecondition(9)`、`Aborted(10)`、`OutOfRange(11)`、`DataLoss(15)`、`Unauthenticated(16)`，同步 `from_u32`/`raw_code`/名称/双传输 STATUS 与 PRD/README 状态码表；单测与集成测试覆盖全部 17 个标准码及未知码保留。
- **调用级重试与 wait_for_ready（WP-B2）**：新增 `RetryPolicy`（最大尝试次数、指数退避+抖动、可重试状态码白名单、总预算）与 `ClientConfig::retry` / `CallOptions::{retry,idempotent,wait_for_ready}`；仅一元且显式幂等调用重试（流式不重试），每次重试重新选端点并在预算/截止时间内退避，支持取消；Span 新增 `rpc.attempts` 记录每次尝试与最终状态；DESIGN 10.5 写入对冲（hedging）语义与暂不默认开启的评估结论；故障注入测试覆盖成功/耗尽/非幂等不重试/预算耗尽/wait_for_ready 与 Span。
- **负载均衡与解析（WP-B3）**：新增 `PickFirst`、`ConsistentHash`（rendezvous HRW，仅路由键）、`LocalityAware`（局域端点优先）、`OutlierEjection`（连续失败指数冷却恢复、全剔除回退）；`LoadBalancer::pick_keyed` 与客户端按路由传递 key；新增非默认 feature `dns-resolver` 的轻量 `DnsResolver`（Tokio `lookup_host`）；单测与集成测试覆盖分布/确定性/故障跳过/冷却恢复。
- **健康检查细化（WP-B4）**：新增 `ServingStatus::{Serving,NotServing,Unknown}` 与 `__fh_rpc/health/<service>` 路由（保留 `__fh_rpc/health` 空文档）；`Server::set_service_status`/`service_status`；客户端健康探测按服务更新端点状态并过滤 `NotServing`/`Unknown`；优雅关闭先置全部服务 `NotServing`、排空期间继续响应健康探测但对普通新调用返回 `Unavailable`，排空后发送 GOAWAY/关闭；集成测试验证按状态摘除与优雅下线路由其他后端、在途完成。
- **可选压缩（WP-B5）**：新增 feature `compression-gzip`（flate2 rust_backend）/`compression-zstd`（zstd）与 `MuxConfig::compression`（默认关闭、阈值 1024）；TCP 连接前导 flags 增加 gzip/zstd 能力位并协商（不匹配自动降级）；流内帧 `flags 0x01` 标记压缩，仅 MESSAGE/STATUS 载荷，PREAMBLE/控制帧不压缩；压缩失败/未协商压缩帧/畸形压缩/解压超限返回明确错误（无 panic），IPC 默认不启用；`compression_probe` 基准与 `BENCHMARKS.md §4.6` 记录压缩比/CPU 成本与跨主机收益；测试覆盖开启、降级、畸形流与协议开关。
- **文档/依赖**：PRD 升至 v1.22、DESIGN 升至 v1.21、BENCHMARKS 升至 6.12；DESIGN 增补 6.11 压缩与 10.5/10.6 重试/压缩配置，更新 feature 表与依赖清单（可选 `flate2`/`zstd` 仅在显式 feature 启用）。

### 第四轮全量评审修复（PRD v1.21、DESIGN v1.20，2026-12-17）

- **TCP 流生命周期与取消**：服务端 `release` 仅对入站单向请求流发送 `STOP_SENDING`，避免销毁 Unary/双向流已发送 STATUS；客户端在 `start_server_stream_tcp`、`ClientStreamCall::finish` 与 `await_pending_response` 中容忍请求流 `STOP_SENDING` 并继续读取远端 STATUS；`wait_reset` 对 STOP_SENDING/本地 reset 完成并按首个 reset 码返回，重复 `STREAM_RESET` 不再覆盖；DATA-after-FIN 在归还信用前按原连接窗口校验；并发 `finish` 增加提交标记 + 通知避免取消时丢失 FIN；`open_stream_with_frames` 仅持有 open 锁到 OPEN 入队，信用等待不再阻塞同连接其他流。
- **TCP 健壮性与内存**：GOAWAY `last_accepted_stream_id` 仅统计已接受入站流、二次 GOAWAY 取最小值、服务端原子快照并在立即关闭前有界刷新；控制帧溢出改为有界 FIFO + 单冲刷任务保序；reader/writer/keepalive 关键任务增加 panic 兜底关闭；reader 不再 await 满的入站 stream channel；小 `STREAM_DATA` 复制到连接紧凑 slab（512 B 分块）消除 64 KiB 读缓冲共享切片放大；连接/握手/健康检查/IPC 超时配置限制 ≤24h 并对 `checked_add` 溢出显式报错。
- **客户端与编解码**：TCP 响应解码失败不再先记录成功 Span（`finish_ok` 延迟到解码完成后）；响应流在 PREAMBLE 前结束/失败时唤醒或按连接协议错误关闭；校验响应 PREAMBLE 的期望调用模式与 call_id；单等待者不再误归属畸形前导；服务端终态后拒绝继续发送 MESSAGE/额外 unary 消息，编码超限保留 `ResourceExhausted`。
- **IPC**：`channel_queue_capacity` 两端按服务静态上限 clamp 并协商 `min(local, peer)` 有效容量；未知控制版本映射 `Unimplemented` 并确保终态 STATUS 不被 FIN 超时/控制错误吞掉；终态 STATUS 超时仅覆盖 STATUS 发送；控制发送改有界有序队列与 500 ms 可取消重试，避免 FIN 超越 STOP_SENDING 与 slot 关闭后任务滞留；拒绝等待使用 `acquire_owned` + 关闭通知；响应 PREAMBLE 版本/模式映射对齐 TCP；非 OK STATUS 与延迟尾部样本检查；本地错误不失效端点缓存；deadline 取消码不再被 CANCELLED 覆盖。
- **宏/门禁/测试**：宏 `ServerMessage::Owned` 对自定义生命周期类型省略生命周期参数；`bench_gate.py` 强制当前指标与基线键集合一致、每条目字段完整合法（codec 仅允许时间项，非 codec 必须有合法 throughput/unit，拒绝 null/布尔/非有限值）；测试改用通知/条件等待移除固定 sleep 与轮询等待，config_errors 统一外层超时，keepalive 先建连，DATA-after-FIN 单批写入，补充 `()` 旧空载荷、早期流式响应 STATUS、IPC 容量协商、终态发送拒绝、TCP 解码失败 Span、宏生命周期与超时越界回归测试。由于新增 `codec/rpc_*` 指标使旧基线键集合不完整，按严格门禁要求显式刷新基线。

- **阶段 A 质量门禁与发布卫生**：完成 bench gate 根因修复与 3 次中位数复测（见 `BENCHMARKS.md §3.4`），并在严格键集合校验下显式刷新基线（新增 `codec/rpc_encode`/`codec/rpc_decode`）；新增 `tests/decode_alloc.rs` 使用独立评审的计数分配器直接断言 `Decode`/`DecodeOwned` 热路径分配（i64 0、String 1、小对象 `Doc` 2、预持有 Bytes 的 `DocBuf` 3 次校验表分配且载荷零拷贝）；新增 `trybuild` 宏编译失败反例（缺失泛型、非法返回类型、非法属性、保留 `__fh_rpc/` 路由名）并让宏编译期拒绝保留服务名；新增 `scripts/check_docs.py` 校验 PRD/DESIGN/README/BENCHMARKS/CLAUDE/CHANGELOG 版本交叉引用与许可证文件；补齐 `deny.toml`、`rust-toolchain.toml` 与 CI 的 docs/rustdoc/MSRV 1.89/cargo-deny/cargo-audit 步骤，修正 `BENCHMARKS.md §3` 标题与对比表轮次标识；`fh_rpc_macros` 通过 `cargo publish --dry-run`（`fh_rpc` 因外部本地 `fh_data` 路径依赖未发布于 crates.io 受限于发布前置条件）。

### 第三轮全量评审修复（PRD v1.20、DESIGN v1.19，2026-12-17）

- **TCP 多路复用**：读任务对入站控制帧全部使用非阻塞/异步入队并在转交流前唤醒数据 waker，消除写队列满背压死锁；`release` 对服务端入站流提前结束发送 `STOP_SENDING`；`wait_reset` 仅将 reset 视为终态并在流已释放时返回错误；`finish` 通过 `LocalFinGuard` 在取消时回滚 `local_fin`；open-stream 用 `CreditGuard::mark_opened` 精确标记 OPEN 已入队；DATA-after-FIN 清空 assembler 并强制归还挂起连接信用；Uni 流终态按方向判定，活动流计数按未 reset 计数。
- **服务端**：终态 STATUS 发送失败/超时统一触发 `abort_response` reset/STOP+FIN，Done Span 仅在 `terminal_sent` 时记录成功；`send_status_and_fin` 与早期响应前导发送有 500 ms 上界；响应前导打开有 deadline/请求 reset 竞争。
- **客户端/流式**：`RequestSink::finish` 发送 `STOP_SENDING` 并禁止 finish 后继续发送；TCP/IPC finish 后写端拒绝 MESSAGE；`ClientStreamCall::finish` 在请求流保持 reset 可观测并先解码再判定 Span；服务端 STOP_SENDING 不中断已完成的请求方向等待；健康/传输缓存失效要求 `Origin::Transport` 并按端点键清理；pending stream 表按连接代隔离。
- **IPC**：接收队列为空时冲刷挂起信用消除两端 `channel_queue_capacity` 不一致死锁；拒绝等待任务受有界信号量约束并响应关闭；控制同步发送在 slot 关闭前持续重试不丢信用；未知控制版本映射 `Unimplemented` 并输出终态；大帧多段写入直接写入 loaned 样本无中间堆复制。
- **宏/编解码/门禁/测试**：宏支持 raw 方法名规范化路由、严格 `Doc` 路径与 `ServerMessage::Owned` 映射、`&self` 校验；serde 外部标签单位变体拒绝多余值；codec 基准加入实际 `encode_message` / 解码路径；门禁拒绝空/零/负/非数值/非有限基线，并发批量指标不误判单次延迟，成功后不自动覆盖基线，CI PR 缺失基线失败并优先恢复 main 缓存，TCP accept 错误退避；新增 RequestSink、raw 方法名、流控/重置/拒绝唤醒及 serde 回归测试；宏生成一元调用在响应解码完成后再结束调用状态/Span；集成/协议/宏测试统一加入 30 秒外层超时。
- **IPC 流式热路径与门禁复测**：IPC 服务端 `finish_status` 改用偏向已完成 future 的惰性超时计时器（响应完成路径不创建/注册 timer），客户端流响应等待优先轮询已就绪响应流、保留取消/截止时间优先判定，并移除客户端每帧多余的时钟读取与提前启动的 publisher 宽限计时器；针对既有 `target/bench_baseline.json`（未覆盖基线）执行 `python3 scripts/bench_gate.py --runs 3` 全部通过：IPC 客户端流 8×4 KiB 中位数 ~18.3 µs（~1.79 GB/s，0.99× 基线）、服务端流 `send_batch` 32×1 KiB ~27.7 µs（~1.18 GB/s，0.81× 基线，在容差内），分配/内存/CPU 预算保持 TCP 14.23 / IPC 11.04 次、空闲 13.9 KB / 231.9 KB、活跃 slot ~4.14 MB、空闲 CPU 1.33%。

### 二次全量评审修复（PRD v1.19、DESIGN v1.18，2026-12-17）

- **流控与请求流生命周期**：TCP 重组器在等待下一 chunk 前强制刷出低于阈值的已消费流/连接 `WINDOW_UPDATE`，消除合法大帧死锁；请求单向流 `STREAM_RESET`/`REFUSED` 通过 `wait_reset` 唤醒流式调用并映射 `ResourceExhausted`；畸形响应 PREAMBLE 不再清空端点全部 pending（单等待者失败，多等待者按连接协议错误显式通知）；open-stream 增加 `open_sent` 提交标记与取消守卫，避免取消时对未打开流发送 RESET/泄漏流状态；重置/中止清空重组缓冲并阻止残留帧继续交付；已退休流按单调流 ID 范围判定迟到帧；GOAWAY 后新开流仅拒绝该流。
- **取消/终态/写路径安全**：终态 STATUS 发送按截止时间或 500 ms 超时约束，`fail_with_goaway` 100 ms 有界；部分写任务重新检查关闭通知；`local_fin` 预留在取消时回滚；控制帧队列满且无 runtime 时阻塞投递不丢帧；`send_ping` 取消回滚计数；`MuxFrame::WindowUpdate(0)` 编码拒绝；小 chunk 合并到 16 KiB 缓冲避免队列元数据放大；`RequestSink` 放宽泛型约束且 `finish` 正常终结，TCP/`IPC` finish 后禁止继续发送；流式响应解码失败结束调用状态。
- **IPC 数据完整性与隔离**：预编码请求帧与 STATUS 受 `sample_payload_limit` 约束、配置下限 522 字节；错误路径统一标记 slot 不可复用并发送 `CANCEL`；peer-death 检测增加 500 ms 启动宽限；控制消息未知版本映射 `Unimplemented`，拒绝响应保留 publisher 宽限；拒绝路径排队限流并在发送状态后有界排空请求；活动中流不受 slot `channel_idle_timeout` 影响；命名空间与 slot 池键纳入端点地址（通配绑定 `any` 回落）；IPC 流式失败清理 transport 缓存与 slot 池。
- **语义与 API**：健康探测禁用调用事件（不再产生 `call.error` 噪音）；被动健康失败不再重复计数/计入 backoff 与远端 `Unavailable`，被动置不健康时清空 active_successes；serde map key（数值/bool/枚举）可逆编解码且 `KeySer::serialize_u64` 遵循 i64 范围，unit/enum 形态校验；`()` 规范空对象编码并兼容旧 `len=0`；IPv4-mapped IPv6 loopback 作用域归一化；宏要求 `&self` 并支持 raw 标识符。
- **门禁/探针/文档**：`bench_gate.py` 不再成功后自动覆盖基线、并发批量延迟不计入 500 µs 单次目标、JSON 非法/非数值与 codec 指标缺失均失败；CI PR 恢复 main 基线缓存；Linux 空闲 CPU 使用 `/proc/self/schedstat`；PRD 升至 v1.19、DESIGN 升至 v1.18、BENCHMARKS 升至 6.9，修正模板/模块映射/过时偏差数值与 `--skip-bench` 说明。

### 全量评审修复（PRD v1.18、DESIGN v1.17，2026-12-17）

- **TCP 接收窗口与重组上限**：接收缓冲与流重组器计入声明的流/连接窗口硬上限；单个流内帧总长超出窗口时返回 `ResourceExhausted` 并关闭流；重置/取消/丢弃/迟到数据即时以 `WINDOW_UPDATE(0)` 归还连接信用（控制/信用归还改用非取消同步入队）。
- **发送信用与写任务取消安全**：引入 `CreditGuard` 在预留失败/取消/写入回退时退还流与连接信用，排队写入成功后提交；writer 等待大写入时响应连接关闭通知并受 `write_timeout` 约束，关闭时唤醒 PONG 等待；协议错误先刷新 `GOAWAY` 再关闭连接并修正 GOAWAY 流 ID 空间校验。
- **客户端与服务端生命周期修复**：`CallState` 与挂起流 RAII 清理、`Client::close`/端点刷新/Drop 唤醒挂起流并关闭旧连接、连接关闭竞态检查；服务端校验 PREAMBLE 模式与路由模式匹配、截止时间/取消优先于就绪 handler、`recv_message` 检查截止时间、unary 非 OK 状态不发送已缓冲响应。
- **IPC 加固**：信用限流器钳制到队列容量上限、控制发送失败异步重试、发布者活性以样本/发布者计数检测、未知信封版本首样本回应 `Unimplemented` 并关闭通道、响应 PREAMBLE 本地错误发送 `CANCEL`、拒绝路径受并发信号量约束且仅发送一次状态、slot 清理与待处理控制缓存有界。
- **公共 API 与健壮性**：`Preamble`/`TraceContext` 不再公开导出（`trace_context` 仅框架内部使用，BR-12）；`RequestSink` 可由 `BidiCall::into_request_sink()` 获取并支持 `cancel()`；内置整数与 `serde-adapter` 数值/字符校验拒绝截断与范围溢出；未知 reset 码映射 `Unknown` 并保留原始码；`CancelToken` 改为每令牌 `Notify`；ERROR 事件在 INFO Span 关闭时仍输出。
- **宏与批量发送**：`#[fh_rpc::service]` 支持显式方法生命周期声明、生成分发代码省略生命周期，并严格校验未知属性/非法 `register_fn`/服务名；`send_batch`/`send_encoded_batch` 按 ≤1 MiB 线上字节分片顺序发送，避免一次物化无界迭代器；流式 `Doc` 解码避免多余中间复制。
- **测试与门禁**：新增 PREAMBLE 编解码表驱动/位翻转、PREFACE 客户端 `REJECT` 拒绝、流内未知版本/模式与模式不匹配、接收窗口越界、大批量分片、显式生命周期宏、显式整数/serde 校验、ERROR 事件与禁用 INFO Span 等回归测试；`alloc_probe` 计数 `realloc` 分桶并以通知取代固定 25 ms 活跃 slot 采样 sleep；`bench_gate.py` 增加 PRD 绝对目标、编解码相对 fh_data 80% 基线、缺失指标/损坏或缺失基线显式失败并在 pull request 运行；`alloc_probe`/`Cargo.toml` 保持外部本地 `fh_data` 路径+版本依赖（`../../fh_data`, 0.2.0）。PRD 升至 v1.18、DESIGN 升至 v1.17、README/CLAUDE 交叉引用同步。

### 性能优化第 7–9 轮（PRD v1.17、DESIGN v1.16，2026-12-17）

- **TCP 按流定向唤醒**：`StreamState` 增加接收 `Waker`；连接读任务在批次末尾仅唤醒实际收到数据/`FIN`/`RESET`/`STOP_SENDING` 的目标流，替代连接级 `notify_waiters` 惊群广播（保留连接关闭与发送信用等待全局通知）。TCP 32 并发一元吞吐由 ~98k 提升到 **~105k 次/秒**，顺序延迟保持 ~32 µs。
- **IPC 控制对象复用与槽位复用竞态修复**：服务端 `ServerCallControl` 的 `Arc` 在无其他引用时回收到 slot 内池并重置，控制循环改为不跨等待持有 `Arc` 克隆；取消/超时/丢弃的 IPC 调用在发送取消前将 slot 标记为不可复用，避免旧服务端管线消费新调用前言，下一调用新建 slot 保持隔离。IPC 每调用总堆分配由 ~11.0 降至 **~10.0**（10.04），提升 IPC 流式稳定性（服务端流 `send_batch` ~943 MiB/s、预编码 ~1.15 GiB/s）。
- **门禁稳定性**：`scripts/bench_gate.py` 默认重复 3 次运行基准并取各项中位数（`--runs` 可调）；基线 1–100 µs 的微基准延迟采用 25% 相对容差或最多 40% 的 8 µs 绝对抖动容差、吞吐使用 25% 相对容差，其余保持 15%，硬预算仍严格执行；修复此前 IPC 预编码微基准 30% 波动导致的假回归。
- **测试与文档**：新增未知客户端流方法/丢弃取消后的 IPC 槽位复用清理双传输回归测试（`client_stream_unknown_method_and_drop_cleanup`）；PRD 升至 v1.10、DESIGN 升至 v1.9、BENCHMARKS 升至 6.0，同步 README/CLAUDE 的 3 次中位数门禁、按流唤醒、控制池与实测数据。
- **评审修复**：标量快速解码拒绝非规范 FhBin 编码（0x03 整数落在 fixint 范围或 0x05/0x06 长格式长度 ≤15 时回退 `fh_data` 报错），fixint 快速范围修正为 `0x49..=0xe8`；`fast_write_frame_refs` 部分写不再在 >128 KiB 批次时返回未写回退（直接物化剩余并发送，避免整批重发导致流数据重复）；IPC 客户端在丢弃过期/关闭/失效槽位及检出返回 None 时触发死节点清理并清理 inbox 缓存，空闲槽位清理阈值降至 25 ms，跨进程崩溃测试改为确定性测试时钟（无真实 sleep）并严格断言 `Unavailable`；门禁对延迟与吞吐分别计算容差（吞吐仅用 25% 相对容差，8 µs 绝对抖动仅用于 1–100 µs 延迟且封顶 40%）；同步 CHANGELOG/README/CLAUDE/DESIGN 版本与 32 帧分散写描述；PRD 升至 v1.17、DESIGN 升至 v1.16、BENCHMARKS 升至 6.7。
- **流打开锁收敛、分散写扩展与 IPC 崩溃清理**：`open_stream_batch_split` 合并关闭检查/流 ID 分配/信用扣减到单次状态临界区；`MAX_SCATTER_FRAMES` 扩至 32；IPC 客户端仅在对闲置 >200 ms 的空闲槽位复用前执行 `Node::try_cleanup_dead_nodes` 并清理 inbox 发布者缓存（避免 32 并发热路径清理阻塞），独立进程 SIGKILL 后下一调用稳定 ~0.3 s 返回 `Unavailable`（跨进程测试改为严格断言 `Unavailable`）；补充畸形标量解码回退测试；3 次中位数下 TCP 32 并发 ~120k 次/秒、服务端流逐消息 ~324 MiB/s、`send_batch` ~580 MiB/s、客户端流逐消息 ~529 MiB/s，IPC 流式 ~1.2–7.2 GiB/s；PRD 升至 v1.16、DESIGN 升至 v1.15、BENCHMARKS 升至 6.6。
- **内置标量快速解码**：`String`/`Vec<u8>`/整数/`bool`/`f64` 的 `Decode`/`DecodeOwned` 增加 FhBin v2 标量记录直接解析（校验头/规范 varint/UTF-8/精确长度），非标量或异常回退 `fh_data::decode` 保持错误语义；3 次中位数下 TCP 一元 ~31.3 µs、32 并发 ~119k 次/秒，服务端流逐消息 ~320 MiB/s、`send_batch` ~572 MiB/s，客户端流逐消息 ~527 MiB/s，IPC 服务端流 8×16 KiB ~6.25 GiB/s、客户端流 8×64 KiB ~7.87 GiB/s；PRD 升至 v1.15、DESIGN 升至 v1.14、BENCHMARKS 升至 6.5。
- **内置标量直接 FhBin 编码与热路径减法**：`String`/`str`/`Vec<u8>`/`[u8]` 及整数/布尔/`f64` 的 `Encode` 直接写入 FhBin v2 头与标量记录（短/长字符串与二进制、fixint/zigzag varint、dec 字节），移除 `DocBuilder` 每消息节点分配与复制，并以边界长度/整数极值单测锁定与 owned 编码逐字节一致；`fast_write_encoded_frame` 统一 `try_write_vectored` 去掉小帧 2 KiB 栈缓冲拷贝，`MuxConn` 新增原子 `closed_flag` 使关闭检查在成功路径无锁。3 次中位数下 TCP 32 并发 ~116k 次/秒（达 115–120k 目标）、服务端流逐消息 ~318 MiB/s、`send_batch` ~560 MiB/s、客户端流逐消息 ~524 MiB/s，IPC 客户端流 8×64 KiB ~7.2 GiB/s、服务端流 8×16 KiB ~5.6 GiB/s；PRD 升至 v1.14、DESIGN 升至 v1.13、BENCHMARKS 升至 6.4。
- **TCP 直写就绪探测优化与部分写测试**：`fast_write_wire`/`fast_write_encoded_frame`/`fast_write_frame_refs` 先直接 `try_write`/`try_write_vectored`，仅在 `WouldBlock` 时等待 `writable()` 后重试，减少连续小消息写入的异步就绪检查；新增 4 KiB 发送缓冲大消息流式部分写回归测试 `tcp_small_send_buffer_partial_writes_roundtrip`；3 次中位数下 TCP 一元 ~31.7 µs、32 并发 ~107k 次/秒，客户端流 8×4 KiB 逐消息 ~502 MiB/s、服务端流逐消息 ~299 MiB/s、`send_batch` ~515 MiB/s，IPC 服务端流 32×1 KiB ~1.24–1.52 GiB/s、8×16 KiB ~5.29 GiB/s、客户端流 8×64 KiB ~5.20 GiB/s；PRD 升至 v1.13、DESIGN 升至 v1.12、BENCHMARKS 升至 6.3。
- **内置字符串/字节借用源编码**：`String`/`str`/`Vec<u8>`/`[u8]` 的 `Encode` 改用 `fh_data::DocBuilder::with_source` 借用源与 `bytes_borrowed`/`str_borrowed`，并预保留输出 `Vec` 容量，消除大载荷编码的 builder 复制与多次扩容；新增借用/owned 编码逐字节一致单测。TCP 客户端流 8×4 KiB 逐消息 ~490 MiB/s（~514 MB/s，达标）、服务端流逐消息 ~294 MiB/s、`send_batch` ~509 MiB/s；IPC 服务端流 32×1 KiB ~967 MiB/s、客户端流 8×64 KiB ~5.01 GiB/s；PRD 升至 v1.12、DESIGN 升至 v1.11、BENCHMARKS 升至 6.2。
- **单帧编码消息快路径与多进程测试**：`MuxStream::send_encoded_frame` 直接构造单个 `STREAM_DATA` 帧（线长 ≤2048 字节栈上组装，更大单块用 2 个 `IoSlice` 零拷贝 `try_write_vectored`，部分写回退后台任务保序；快路径未写入时归还信用并退回通用分段路径），替换 TCP 服务端/客户端逐消息流式与 server-stream 请求的帧 `Vec` 分配/复制；TCP 一元 ~31.7 µs、32 并发 ~106k 次/秒、服务端流逐消息 ~271 MiB/s；新增 `transport::ipc::client::tests` 跨进程测试 独立子进程 IPC 调用与崩溃后不可用校验；PRD 升至 v1.11、DESIGN 升至 v1.10、BENCHMARKS 升至 6.1。

### 性能优化第 4–6 轮（PRD v1.9、DESIGN v1.8，2026-12-17）

- **TCP 零拷贝分段写与分散写**：新增 `MuxStream::send_bytes_parts`，对大于 2 KiB 的流内帧把 6 字节流帧头与载荷作为独立 `STREAM_DATA` 分段零拷贝写入同一写事务（接收端 `FrameAssembler` 跨段直接产出载荷 `Bytes` 视图），小载荷保留合并帧栈编码快路径；`fast_write_frame_refs` 将 `try_write_vectored` 分散写扩展到最多 16 帧的 Batch/大 `STREAM_OPEN` 批次，部分写或竞争仍回退 writer 任务并保序。TCP 服务端流 32×1 KiB `send_batch` 由 ~431 提升到 ~484 MiB/s（~508 MB/s，达到 500 MB/s 目标），客户端流 8×4 KiB `send_batch` ~574 MiB/s，8×16 KiB ~1.30 GiB/s，8×64 KiB ~2.51 GiB/s；预编码批量保持达标。
- **批量编码 scratch 复用**：`encode_stream_frames_batch` 复用单个 scratch 缓冲编码每条消息后追加到连续帧缓冲，消除批量发送中每条消息的临时 `Vec` 分配与拷贝。
- **IPC 小帧栈上组装与借用样本预算**：`send_sample_parts` 对 ≤2048 字节的多段帧在栈上组装后单次 `write_from_slice` 写入共享内存，消除小帧堆分配与逐字节闭包开销，IPC 一元独立运行延迟 ~11.9 µs；`IpcConfig.max_borrowed_samples` 默认由 8 调整为 16（范围仍 1..=4096），活跃 slot（客户端+服务端）内存 ~3.44 MB 仍 <4 MiB，IPC 服务端流吞吐由 ~713 恢复到 ~931 MiB/s，预编码 ~1.55 GiB/s。
- **测试与验证**：新增预编码批量帧校验（非法类型/flags/尾随数据/超长）与重复发送测试、70 KiB 服务端/客户端流式大帧与 80 KiB 预编码批量往返测试（TCP/IPC 双传输）、配置默认值断言；`alloc_probe` 保持 TCP ~12.2 / IPC ~11.0 次分配、空闲内存 TCP ~13.8 KB / IPC ~231.8 KB、空闲 CPU ~0–1.33%。
- **文档**：PRD 升至 v1.9、DESIGN 升至 v1.8、BENCHMARKS 升至 5.0，同步 README/CLAUDE 的 `max_borrowed_samples` 默认值、TCP 分段/分散写与最新实测口径。

### 性能、内存与 API 优化三轮（PRD v1.8、DESIGN v1.7，2026-12-17）

- **预编码流式批量 API**：新增 `ResponseSink`/`ClientStreamCall`/`BidiCall`/`RequestSink` 的 `encode_frame`（把单条消息编码为完整 MESSAGE 流内帧 `Bytes`）与 `send_encoded_batch`（一次校验并发送一批预编码帧，等待整批信用与写完成）；TCP 按总长精确预留一次拷贝拼接并走分散写，IPC 逐帧校验后直接写入 loaned 样本；非法帧返回 `InvalidArgument`/`ResourceExhausted`，`ResponseSink` 对 Unary 拒绝。保留原有 `send_batch`/`send`。
- **TCP 直写与流式管线化**：连接写半部改为共享锁，无排队帧时使用取消安全的 `try_write`/`try_write_vectored` 快路径（`pending_outbound` 在写完成后才递减以严格保序；部分写/失败由持有 guard 的后台任务完成或关闭连接）；大于 2 KiB 的小批次使用 `IoSlice` 分散写避免中间连续缓冲复制。客户端与服务端流式 `STREAM_OPEN`+`PREAMBLE` 合并为单次写批次；客户端流把响应流等待延迟到 `finish`，使请求前言、数据与 FIN 可与服务端响应打开/读取流水化。TCP 客户端流 8×4 KiB 预编码批量 ~628 MiB/s、`send_batch` ~550 MiB/s，服务端流预编码 ~558 MiB/s，均达到 ≥500 MB/s 目标。
- **IPC 活跃 slot 内存与分配削减**：新增 `IpcConfig.max_borrowed_samples`（默认 8，范围 1..=4096）约束数据服务（`req`/`resp`）借用样本上限（控制服务固定 4），配合节点 `subscriber_expired_connection_buffer=4`、inbox 约束使活跃 IPC slot（客户端+服务端）内存由 ~4.54 MB 降至 ~3.38 MB（<4 MiB）。控制状态改用全局 `Notify`；客户端 slot 池检出时惰性清理关闭/超时/发布者失效项、池满时清理过期项；服务端 IPC 取消通过 `IpcControlState` 传播去除每调用 `CancelToken` 与配置克隆；客户端每调用资源内联信用/控制状态并以 `Weak` 注册 slot，去掉 `ClientCallControl` Arc。每调用总堆分配由 TCP ~13.2 / IPC ~19.1 降至 ~12.2 / ~11.0（IPC 达到 ≤12 阶段目标）。
- **空闲 CPU 与延迟权衡**：IPC 接受/控制循环与槽位接受/控制任务采用短活跃轮询窗口（1 ms 内 yield，覆盖连续调用短间隔）后指数退避睡眠；空闲 CPU 采样由高占用降至 ~0.66%（<2%）。IPC 一元延迟 ~13.6 µs（~74k 次/秒顺序）、32 并发 ~183k 次/秒；回环 TCP 一元 ~32.2 µs（~31k 次/秒顺序）、32 并发 ~100k 次/秒。
- **探针、门禁与测试**：`examples/alloc_probe.rs` 新增活跃 IPC slot 内存差与 `ps` 空闲 CPU 探针（配置/门禁辅助）；`scripts/bench_gate.py` 增加 slot ≤4 MiB、空闲 CPU ≤2% 预算解析与校验；`benches/rpc_bench.rs` 新增服务端/客户端预编码批量流式用例；新增 `max_borrowed_samples` 配置边界、预编码批量流式往返等测试；修复 IPC 客户端 slot 使用 `Weak` 引用时控制循环持锁 drop 导致的死锁及并发 slot 池全表扫描回退。
- **文档**：PRD 升至 v1.8、DESIGN 升至 v1.7、BENCHMARKS 升至 4.0，同步 README/CLAUDE 的预编码 API、`max_borrowed_samples`、预算与实测口径。

### 性能与内存优化二轮（PRD v1.7、DESIGN v1.6，2026-12-17）

- **流式批量 API 与 TCP 批量帧编码**：新增 `ResponseSink::send_batch`、`ClientStreamCall::send_batch`、`BidiCall::send_batch`、`RequestSink::send_batch`；TCP 将批量消息直接编码为连续流内帧并切成少量 `MuxFrame` 分片写入（`MuxStream::send_bytes_batched`），线上仍逐消息成帧。TCP 小消息服务端流由 ~186 MiB/s 提升至批量 ~406 MiB/s，客户端流 ~194 → ~361 MiB/s；IPC 批量/逐消息流式 0.94–4.8 GiB/s。
- **TCP 热路径与分配削减**：一元请求将 PREAMBLE/MESSAGE 合并为单缓冲区并与 `STREAM_OPEN` 一次写入；读端改为 64 KiB `BytesMut` 直接解析并零拷贝切帧（消除每帧 `Vec<u8>` 分配与头部切片分配）；`FrameAssembler`/接收缓冲采用内联首个 chunk；响应 STATUS 单次分配编码；服务端分发 future 在每调用流任务内以 `catch_unwind` 执行（保留 panic 隔离、去掉二次 spawn），连接读任务以回调直接派发新流；取消处理器内联 `CallState`/`OnceLock`、`CallShared` 终态 `OnceLock`、TCP 服务端锁改为无竞争零分配原子 `AsyncFlag`、路由使用内联 `RouteString`；TCP 顺序一元 ~32 µs，32 并发 ~108k 次/秒，稳态每调用总堆分配由 ~71.5 降至 ~13.2 次。
- **IPC 热路径与分配削减**：`CreditLimiter` 原子信用替代每调用 `Semaphore` 并按半窗口批量 `CREDIT`（小队列逐样本），IPC 流式/控循环持续排空控制通道防积压；所有 IPC 流内帧保持共享内存样本零拷贝，信封/帧头直接写入 loaned 样本，借用 `PreambleRef`、内联 `RouteString` 与内联 `IpcControlState`；修复 IPC 大样本发送的逐字节拷贝（改用 `write_from_slice`/连续缓冲）。IPC 顺序一元 ~11 µs（~91k 次/秒），32 并发 ~172k 次/秒；每调用总堆分配由 ~85.3 降至 ~19.1 次。
- **IPC 空闲内存约束**：定位 iceoryx2 订阅连接表按 `max_publishers` 与 `max(expired_connection_buffer, subscriber_max_borrowed_samples)` 分配；节点配置 `subscriber_expired_connection_buffer=4`，inbox 服务 `subscriber_max_borrowed_samples=4`，新增 `IpcConfig.max_inbox_publishers`（默认 48，范围 1..=256）；IPC 空闲服务端+客户端堆内存由 ~1.48 MB 降至 ~231.6 KB（<256 KB）。新增 IPC 优雅关闭发布者宽限（200 ms）与持续控制排空修复。
- **基准/分配探针与门禁**：`examples/alloc_probe.rs` 增加按尺寸分桶统计，明确框架调用状态口径（≤2 次）与总堆分配口径（阶段目标 TCP ≤15 / IPC ≤20）；新增 `scripts/bench_gate.py` 校验内存/分配预算与 15% 基准退化容差；基准新增并发吞吐、批量流式与大消息流式用例。
- **测试与 CI**：新增 IPC `DocBuf` 持有样本不强制复用、IPC 优雅关闭排空、IPC 请求信用背压、keepalive 超时断连、批量流式往返、`max_inbox_publishers` 配置边界测试；CI 扩展为 Ubuntu+macOS 双平台矩阵、夜间/手动 300s fuzz、缓存语料与基准基线门禁。

### 性能与实现优化（PRD v1.6、DESIGN v1.5，2026-12-17）

- **IPC 通道 slot 池化**：将物理 iceoryx2 服务从“每调用创建/销毁”改为按 `(client_instance_id, slot_id)` 持久化的有界通道 slot 池；逻辑 `channel_id` 仍按调用唯一，`Discovery` 扩展为 28 字节（`FHDS` magic + client/call/slot id）。同一 slot 上每次调用独立初始化信用与控制状态；客户端借用计数阻止仍被 `DocBuf` 持有的共享内存样本所在 slot 被复用，并在检出时校验发布者存活；空闲 slot 超时回收并可在下一调用重建。修复池化切换窗口内的控制消息丢失（服务端有界 pending 暂存）、控制/数据跨通道 `FIN` 与数据帧到达竞态（接收端重查一次）、样本零接收者重试不静默丢弃，以及 `c2s` 未建订阅者时拒绝通道控制最佳努力处理。IPC 一元延迟由 ~9.3 ms 降至 ~20 µs，流式吞吐提升至 GiB/s 量级。
- **TCP 热路径优化**：一元请求 `PREAMBLE/MESSAGE/STREAM_FIN` 与服务端一元响应 `MESSAGE/STATUS/STREAM_FIN` 合并为单次写入批次（`MuxConnection::send_frames_ack` / `MuxStream::send_frames_and_finish`）；读端使用 16 KiB `BufReader`；连接级 `WINDOW_UPDATE` 按半窗口批处理；客户端端点缓存改为 `Arc<Vec<EndpointEntry>>` 且单端点选择不构造候选 `Vec`；并发 `STREAM_OPEN` 通过打开锁保证流 ID 单调入队（修复并发调用下服务端拒绝乱序流 ID 的问题）；连接关闭时优先排空已入队响应帧再上报关闭错误（修复优雅关闭/快速关闭竞态）。TCP 一元顺序延迟 ~60 µs → ~35 µs，32 并发吞吐 ~78k 次/秒，大消息流式 ~0.8–1.0 GiB/s。
- **内存/分配探针**：新增 `fh_rpc/examples/alloc_probe.rs`（基准辅助计数 `GlobalAlloc`，审查边界见 `docs/BENCHMARKS.md` §6），量化空闲端点存活字节与稳态每调用分配；TCP 空闲端点约 13.8 KB，IPC Server 端点含 iceoryx2 运行时约 1.47 MB（偏差记录于报告）。
- **测试与 CI**：新增集成测试覆盖连接窗口背压与恢复、keepalive 保活、优雅关闭排空在途调用、IPC slot 空闲超时后重绑、重复流取消后的信用健康；新增 `.github/workflows/ci.yml`（固定 Rust 1.95.0，fmt/clippy/all-features/no-default-features/macros/ipc 测试矩阵、bench 编译、nightly cargo-fuzz smoke、短采样基准与 alloc_probe 校准）。

### 文档

- 更新 `docs/PRD.md` v1.5 → v1.6：同步 6.1 节最新性能校准口径与偏差；澄清 IPC “逻辑按调用隔离、物理 slot 池复用”表述（BR-02/BR-09、开放问题 2/7）。
- 更新 `docs/DESIGN.md` v1.4 → v1.5：同步 IPC slot 池服务命名/28 字节发现消息/复用安全机制、TCP 批量化与读缓冲、资源预算与实测口径；同步 `README.md`、`CLAUDE.md` 版本与说明。
- 更新 `docs/BENCHMARKS.md` 至 2.0：新环境/命令、优化前后对比、并发与大消息流式口径、`alloc_probe` 结果与未达标项偏差。

### 新增（0.1.0 实现交付）

- 实现 `fh_rpc` 核心库：`RpcError`/`StatusCode`、消息编解码契约与内建类型、流内帧/PREAMBLE/STATUS/连接前导/MuxFrame/IPC 信封编解码、TCP 多路复用（逻辑流、每流/连接窗口信用流控、重置/取消/迟到数据信用回收）、iceoryx2 IPC 后端（每调用 `req/resp/c2s/s2c` 通道 + inbox 发现、有界样本队列信用背压、共享内存样本零拷贝解码、对端退出与遗留通道清理）、端点并发/速率拒绝、截止时间与取消、panic 兜底、连接池/退避重连、Resolver/LoadBalancer（RoundRobin、Random）/被动+主动健康检查、原生 tracing Span/事件、`serde-adapter`。
- 实现 `fh_rpc_macros`：`#[fh_rpc::service]` 属性宏，trait RPITIT 规范化（显式生命周期）、客户端 stub、服务端分发器与注册函数；支持 `name`/`register_fn` 覆盖以及禁用宏时的手工注册分发。
- 添加测试：单元（编解码、流控/流状态机、传输选择器矩阵、配置边界、LB/Resolver、取消、错误模型、消息契约）、回环 TCP 与真实 iceoryx2 IPC 双传输集成矩阵（四种调用模式、状态码/详情、背压与信用回收、取消/超时/丢弃清理、拒绝路径、panic 隔离、重连、IPC 通道隔离/池上限/样本上限/对端退出、自动选择与回退、LB/健康恢复）、trace 关联与级别测试、协议违例测试、手工分发测试、配置/feature 降级测试、`serde-adapter` 测试。
- 添加 `fuzz/` 目标（`frame_decode`、`ipc_envelope_decode`、`mux_decode`、`doc_decode`）、`benches/rpc_bench.rs` criterion 基准与示例（`examples/basic.rs`、`examples/tracing_lb.rs`）。

### 文档

- 新增 `README.md` v1.0：产品概览、与 gRPC 差异对照、安装与最小示例、不包含项声明、性能目标、兼容性与路线图。
- 新增 `docs/PRD.md` v1.0：产品定位、六项核心目标、功能需求（FR-01～FR-14）、非功能需求、行为规格（BR-01～BR-14）、验收标准（AC-01～AC-12）、交付物与里程碑。
- 新增 `docs/DESIGN.md` v1.0：crate 结构、trait 宏展开、线协议与流帧格式、quinn 集成、状态码映射、超时取消与并发控制、负载均衡与健康检查、tracing 集成、资源与性能设计、测试与 CI 方案。
- 新增 `CHANGELOG.md`（本文件）。

### 变更

- **实现同步与基准校准（PRD v1.5、DESIGN v1.4）**
  - PRD v1.4 → v1.5：补充 6.1 节基准校准说明与 `docs/BENCHMARKS.md` 引用，记录开放问题 3 的校准结果（目标保留并记录偏差原因）。
  - DESIGN v1.3 → v1.4：同步实现细节——IPC 通道服务包含 `req/resp/c2s/s2c` 与 `<ns>/inbox` 发现、控制消息内部新增 `CREDIT`（`reserved` 携带信用数）、`RequestStream<Req>::next()` 返回 `Req`（流式请求 `Doc` 以拥有缓冲解码）、`ipc.sample_payload_limit` 按帧载荷上限校验、tracing Span 元数据静态名 `fh_rpc.client`/`fh_rpc.server` 与完整逻辑名 `span.name` 字段、健康探测不创建调用级 Span、基准报告路径。
  - 新增 `docs/BENCHMARKS.md`：环境快照、复现命令、实测结果与未达标项偏差说明。
- **传输层升级为同主机 iceoryx2 IPC / 跨主机 TCP 自适应双传输（PRD v1.4、DESIGN v1.3）**
  - PRD v1.3 → v1.4：传输层改为双传输自适应架构；重写 FR-04（同主机 iceoryx2 共享内存 IPC、跨主机 TCP + 多路复用、自动识别与选择规则、双入口服务端、IPC 有界队列背压、零拷贝、取消与进程退出感知、安全边界）；新增 BR-15（自动选择规则）与 AC-13（自适应传输选择）；同步术语、架构图、场景、FR-05/FR-09、5.8 不包含能力、性能条件、鲁棒性/兼容性/依赖、风险表与开放问题裁决第 7 项、交付物与里程碑。
  - DESIGN v1.2 → v1.3：新增统一传输抽象与传输选择器（6.10、8.4、8.5）；新增 iceoryx2 IPC 传输绑定设计（服务命名空间、每调用独立请求/响应通道、受检 `IpcEnvelope`、共享内存零拷贝解码、有界队列阻塞投递背压、控制消息取消、对端退出清理）；保留 TCP 多路复用绑定并明确公共调用协议与传输绑定分层；扩展配置（`TransportMode`、`IpcConfig`、`local_ips`、`allow_ipc_fallback_to_tcp`、平台/feature 降级）、依赖（iceoryx2、if-addrs）、错误映射、Span 字段 `rpc.transport`、资源预算、鲁棒性、测试矩阵与追溯矩阵。
  - README/CLAUDE/CHANGELOG 同步双传输描述、安全警示（明文 TCP + 共享内存权限）、features（默认 `ipc`）、安装说明、调用语义、测试要求与版本引用。
- **文档审阅修正（PRD v1.3、DESIGN v1.2）**
  - 流式方法类型参数化：`RequestStream<Req>` / `ResponseSink<Resp>`，宏据此推导流式请求/响应消息类型；客户端流式句柄 `send`/`finish`/`finish_send`/`message` 统一为 `async fn`。
  - 线协议修正：PREAMBLE `trace_context` 更正为 25 字节并给出总长上限 303 字节；连接前导改为 22 字节并增加 `reject_reason`；MuxFrame `flags`/控制帧精确 `payload_len`/`STREAM_OPEN.kind`/`WINDOW_UPDATE` 校验规则补全；`max_mux_frame_payload` 统一为发送分片配置（默认 16 KiB）+ 接收协议硬上限 64 KiB；`max_message_size` 与 STATUS 固定开销（522 字节）/ `max_status_detail_size`（默认 64 KiB）分别定义并避免 u32 溢出。
  - 未知版本/模式统一使用 `STREAM_RESET(0x07 UNIMPLEMENTED)`，明确 STATUS 与 RESET 优先级（先完整解析 STATUS 后忽略后续 RESET）。
  - 流控修正：规定重置/取消/丢弃缓冲及迟到 `STREAM_DATA` 立即以 `WINDOW_UPDATE(0)` 归还连接级信用；将“背压下互不阻塞”承诺限定为连接窗口未耗尽前提（PRD FR-04.3/BR-09/AC-06）。
  - API/模型修正：`DocBuf` 改为 `as_doc(&self) -> Doc<'_>`（移除不可实现的 `Deref`）；说明服务端分发 future 持有缓冲且借用跨 `.await` 的合法方案；`RpcError` 增加 `raw_code`、修正大小与分配口径；移除内置 `EndpointStats` 公共 API 与 `PropagatorLayer`/`tracing-subscriber` 依赖，改为框架运行时生成并写入 Span 字段关联；新增 Cargo features 表（`macros` 默认启用、`serde-adapter` 可选）。
  - 其他修正：`Random::seed(u64)` 可注入种子；健康检查字段拆分为 `passive_unhealthy_threshold`/`unhealthy_threshold`/`healthy_threshold`，`fallback_to_all_endpoints` 语义明确；截止时间使用 `checked_add` 饱和处理；大端检测改为 `#[cfg(target_endian = "big")] compile_error!`；配置上下界明确；健康探测不创建调用级 Span；清理编辑残留与里程碑 M0/M1、Stub 路径描述。
- **传输层由 QUIC 改为 TCP（PRD v1.2、DESIGN v1.1）**
  - PRD v1.1 → v1.2：将领域模型中的 quinn/QUIC 替换为「TCP（tokio）+ 框架内置轻量多路复用层」；重写 FR-04；更新术语、架构图、与 gRPC 差异对照、行为规格（BR-02/03/09/13）、风险表与 10.2 节开放问题（新增传输安全与多路复用两项裁决）。
  - DESIGN v1.0 → v1.1：新增连接前导（20 字节）与多路复用帧（14 字节头：`STREAM_OPEN/DATA/FIN/RESET`、`STOP_SENDING`、`WINDOW_UPDATE`、`PING/PONG`、`GOAWAY`），逻辑流 ID 空间与每流/连接窗口信用流控（6.2、6.9 节）；重写第 7、8 章为 TCP 连接与多路复用运行时/配置；移除 `CryptoConfig` 匿名 TLS 方案，默认改为真正明文 TCP；同步错误映射、资源预算、测试与追溯矩阵。
  - README：安全警示改为明文 TCP；特性/差异/调用模式/超时取消/不包含能力/兼容性/文档版本同步为 TCP 多路复用方案。
  - CLAUDE.md：同步传输描述、依赖、健壮性策略（多路复用帧与流控约束）及测试要求。
  - 移除依赖 `quinn`；核心运行时依赖收敛为 `tokio`、`fh_data`、`bytes`、`tracing`、`getrandom`。
  - 新增风险声明：TCP 网络层丢包导致同连接逻辑流队头阻塞（TCP 固有限制）；应用层逻辑流仍由窗口流控隔离。
- **PRD v1.0 → v1.1**
  - 明确默认传输模式的实现语义：QUIC 规范强制 TLS 1.3 握手，默认 `CryptoConfig::Anonymous` 为匿名自签证书 + 关闭证书校验（无身份认证）（FR-04.5）。
  - 新增单消息大小上限需求：`max_message_size` 默认 64 MiB，可配范围至 `u32::MAX` 字节，超限返回 `ResourceExhausted`（FR-05.6）。
  - 明确客户端/服务端 Span 关联方式：流前导帧中的框架私有 `trace_context` 字段（FR-13.2）。
  - 记录 10.2 节开放问题的裁决结论：链路上下文关联、流式帧边界（长度前缀帧 + quinn 流控）、性能数字待 M1 校准、单消息大小上限。
  - 更新风险表“不内置 TLS 带来的安全误解”的应对措施。
- **README 对齐 PRD v1.1 / DESIGN v1.0**
  - 安全警示与“不包含的能力”表补充匿名 QUIC 说明。
  - 快速开始示例改为与 DESIGN 一致的 `#[fh_rpc::service]` 属性宏写法，并补充 `Doc` → `DocBuf` 客户端类型映射、单消息大小上限、tracing 链路字段传递说明。
  - 文档地图与路线图状态更新。
- **DESIGN v1.0 对齐 PRD v1.1**
  - 更新对应需求版本与传输安全措辞澄清说明（已同步至 PRD 与 README）。

### 计划中（0.1.0）

- 核心库、宏与生成器（D1、D2）
- 测试套件：单元、集成、模糊、基准（D3）
- 示例工程（D4）
- 实现完成后按里程碑 M0～M6 逐步交付（见 `docs/PRD.md` 第 9 章与 `docs/DESIGN.md` 第 17 章）

</details>
