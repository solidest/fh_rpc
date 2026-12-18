# fh_rpc 1.0.0-rc.2 发布说明

日期：2026-12-18

`1.0.0-rc.2` 是 `1.0.0-rc.1` 之后的候选版本，汇总第五至第十二轮全量评审整改。**公共 API 与特性默认值保持 rc.1 兼容，但线协议存在破坏性变更**：`PROTOCOL_VERSION` 由 `v1.0.0-rc.1` 的 1 升至 2（v2 通过连接前导能力位协商压缩）。协议版本校验要求两端一致，**rc.1 与 rc.2 的 TCP/IPC 端点不能互通**；请将客户端与服务端同步升级到 rc.2。

## 相对 1.0.0-rc.1 的主要修复与加固

- **TCP 多路复用与协议**：连接前导压缩能力协商与 v1 版本拒绝；压缩读预算按逐帧精确读取与接收窗口准入，header/控制帧保留安全余量；流控信用预留在取消/重置时安全回滚；响应流前置帧/重置关联与半开检测加固；错误状态码/重置码集中映射。
- **IPC**：控制面路由锁串行化 `current` 安装/清理与 early 控制错误暂存；per-call `request_committed` 精确区分 pre-send 与已发送请求；信用/拒绝/关闭路径与对端进程消失处理加固；slot 池清理阈值与隔离修复。
- **客户端/服务端**：重试仅限一元幂等或 pre-send 路径，`wait_for_ready` 语义与截止时间预算一致；流式 `finish_send` / 取消后行为修正；健康检查按服务状态与优雅下线联动；`Client::close` 可中断阻塞中的解析/建连。
- **宏与扩展层**：`#[fh_rpc::service]` 属性与生命周期校验增强（含 trybuild 正反例）；`fh_rpc_ext` 断路器/限流/重试预算时钟与并发语义修复（独立扩展 crate，不进入核心依赖基线）。
- **发布前分配回归修复**：TCP 热路径移除每调用 4 次 `Arc` 分配（流发送状态内联同步、取消码共享句柄去除），`alloc_probe` 实测 TCP 14.65 / IPC 15.09 次/调用，bench gate 通过。
- **测试与文档**：新增/扩展回归测试、fuzz 目标 `compression_decode`、API 快照更新、文档版本与性能/分配报告同步（PRD v1.32 / DESIGN v1.31 / BENCHMARKS 6.23）。

## 兼容性与安全边界

- 不提供元数据、拦截器、TLS/证书/鉴权/加密公共开关、IDL/代码生成、跨语言 SDK、浏览器调用、内置注册中心或其他传输协议栈。
- 跨主机默认明文 TCP；同主机 IPC 依赖操作系统共享内存权限隔离；部署指引见 `docs/DEPLOYMENT.md`，请勿将默认端点暴露在不可信网络。
- MSRV 1.89，edition 2021，核心 crate `#![forbid(unsafe_code)]`。
- `fh_data = { path = "../../fh_data", version = "0.2.0" }` 为本地路径+版本依赖；发布到 crates.io 前需先发布 `fh_data 0.2.0`。

## 已知限制

- 性能目标与偏差沿用 rc.1 记录（`docs/BENCHMARKS.md §3.6/§4`）：TCP 单连接顺序延迟/吞吐、IPC 活跃 slot 内存与每调用分配结构性目标保留显式 waiver。
- Windows 未纳入 CI 矩阵；`ipc` feature 在 Windows 上的可用性依赖 iceoryx2 上游，建议关闭 `ipc` 仅使用 TCP 并自行验证。
- aarch64 Linux 的 iceoryx2 IPC 支持由 FH WP0-3 环境矩阵验证；不支持时 `Auto` 回退 TCP。

完整校验步骤与打包说明见 `docs/RELEASE.md`。
