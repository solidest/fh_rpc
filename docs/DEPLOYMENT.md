# 部署与安全边界说明（WP-E3，不含内置 TLS 方案）

> **fh_rpc 不内置 TLS、mTLS、证书校验、鉴权、授权或加密。** 本文仅说明如何利用操作系统与部署层边界降低风险，不构成"安全传输"承诺。跨主机 TCP 为**明文**协议；同主机 IPC 数据位于共享内存，访问控制依赖操作系统用户/组权限与 iceoryx2 命名空间/节点隔离。

## 1. 同主机 iceoryx2 IPC 权限隔离

- **运行身份**：客户端与服务端必须以相同 UID 运行（或由管理员配置允许互访的用户/组）。不要以 root 运行普通业务进程；不同租户服务使用不同系统用户，使共享内存文件与目录的所有者/权限天然隔离。
- **共享内存位置与权限**：iceoryx2 在 Linux 上使用 `/dev/shm`（macOS 使用 POSIX 共享内存/临时目录映射）。节点与服务目录/文件默认仅对创建用户可读写；部署时确认挂载选项不允许其他用户读取（如不要挂载 `mode=1777` 且无保护的共享 tmpfs 给不可信租户）。
- **命名空间隔离**：通过 `IpcConfig.namespace`（服务端 `Server::bind` 以 namespace + 实际 TCP 端口派生 IPC 命名空间）为不同应用/环境分配唯一前缀，避免相同服务名/端口碰撞导致跨应用数据串扰。`TransportMode::Ipc` 在远程目标和 IPC 不可用时必须显式报错，不会静默跨主机共享内存。
- **权限边界**：`max_concurrent_channels`、`max_inbox_publishers`、`channel_queue_capacity`、`max_borrowed_samples` 与 `sample_payload_limit` 用于限制单节点共享内存占用；不可信本地用户仍可能通过 `/proc/<pid>/mem`（同 UID/ptrace_scope 配置）或共享内存段访问数据，因此**同机 IPC 不能作为跨安全域的隔离边界**。
- **容器/Kubernetes**：同主机 IPC 需要将客户端与服务端调度到同一节点并共享 `/dev/shm`（例如 hostIPC 或同一 Pod 内多容器共享 IPC namespace）；共享 IPC namespace 会使同 Pod 容器互相可见，应按信任域拆分 Pod。跨节点调用自动走 TCP，需在部署层提供加密与身份认证。
- **清理**：进程异常退出（SIGKILL/崩溃）后，iceoryx2 节点清理与 fh_rpc 空闲超时（`channel_idle_timeout`）会回收通道；残留的失效节点目录可由 iceoryx2 死节点清理或重启后回收。定期检查 `/dev/shm` 占用并设置容器 tmpfs 容量上限。
- **系统调用面**：需要允许 `shm_open`/`mmap`/signals（iceoryx2 所需）；最小化权限时不要额外开放网络能力给纯 IPC 服务。若平台不支持 iceoryx2（如 Windows 未验证环境），关闭默认 `ipc` feature，框架在 `Auto` 下仅用 TCP，`TransportMode::Ipc` 返回明确错误。

## 2. 跨主机 TCP

- 默认明文 TCP + 框架多路复用；线协议中无 TLS/鉴权/加密字段，报文可被网络路径上的任意一方读取或篡改。**不要将默认端点暴露在不可信网络**；默认建议只监听回环/内网地址并通过防火墙限制来源。
- 需要跨不可信网络时，由部署层提供传输保护与身份校验，例如：TLS 终止代理/服务网格（mTLS、授权策略）、WireGuard/IPsec VPN、SSH 隧道或应用层签名/加密载荷。fh_rpc 不提供 TLS 配置类型或证书管理 API（公共 API 边界 AC-10）。
- 同时暴露同主机 IPC 与 TCP 时（服务端默认行为），需确保 TCP 监听地址/端口不被非预期网络访问；可通过 `ServerConfig.ipc.enabled=false` 关闭 IPC，或通过绑定 `127.0.0.1:0` 限制 TCP 只服务本机。
- 连接级防护参数：`mux.keepalive_interval`/`keepalive_timeout` 检测半开连接，`max_incoming_streams`、`max_concurrent_calls`、`max_concurrent_streams_per_conn`、`max_message_size`、`max_status_detail_size`、`RateLimit` 限制资源滥用，超限返回 `ResourceExhausted`；启用 `compression-gzip`/`compression-zstd` 仅作带宽优化，不提供任何保密性。
- 日志/追踪：Span 只含方法名、状态码、耗时、传输类型等框架字段与私有 trace 上下文（Preamble `trace_context` 不公开暴露，不得承载业务参数）；不要在业务载荷之外传递凭据作为"元数据"（框架不提供元数据通道）。

## 3. 反模式（禁止）

- 将 fh_rpc 描述为"安全传输"或依赖其提供认证/加密。
- 在公共网络直接暴露默认 TCP 端口。
- 多租户共用同一 UID 与 IPC 命名空间并期望共享内存隔离。
- 通过自定义 Span 字段或 PREAMBLE `trace_context` 传递业务认证令牌。
