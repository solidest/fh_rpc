# 发布公告草稿：fh_rpc 1.0.0-rc.1

我们很高兴发布 **fh_rpc 1.0.0-rc.1** —— 首个 1.0 候选版本。

fh_rpc 是一个纯 Rust、无 IDL 的 RPC 框架：同主机调用自动选择 iceoryx2 共享内存 IPC，跨主机调用使用 TCP 上的轻量多路复用；使用 fh_data / FhBin v2 作为数据模型，以 Rust trait 直接定义服务契约，内置原生 tracing，不依赖 `.proto` 或额外代码生成工具链。

这一版本汇总了自 M0–M6 实现以来的全部能力与加固工作：

- 四种调用模式、取消/超时/背压与完整 gRPC 对齐状态码
- 自适应双传输、重试/等待就绪、六种负载均衡策略、DNS 解析与按服务健康检查
- 可选 gzip/zstd 压缩、优雅关闭与连接级流量控制
- 原生 tracing 可观测性；Prometheus/OTel 接入示例与 cookbook
- 可选 `fh_rpc_ext`（断路器/并发/速率限制/重试预算）与 `fh_rpc_typed`（强类型消息）
- 只读内省、宏方法级属性、长稳/故障注入测试、API 快照锁与发布流程

**安全边界提示**：fh_rpc 不内置 TLS、鉴权或加密。跨主机默认明文 TCP；同主机 IPC 依赖操作系统共享内存权限。请勿在不可信网络直接暴露默认端点，部署层请使用 TLS 终止代理、服务网格或 VPN 等方案。

本 RC 冻结公共 API 与线协议，欢迎在 1.0 正式版前反馈问题。发布说明与迁移指南见仓库 `docs/release/RELEASE_NOTES_1.0.0-rc.1.md` 与 `docs/RELEASE.md`。
