# expect 开发说明

遵循 [gatework Go 工程规范（go-standards/STANDARD.md）](https://github.com/gatework/go-standards/blob/v1.2.0/STANDARD.md)；提交前运行 `make check`。

expect 是网络设备自动交互的流引擎：会话、匹配、应答与脱敏。它是 net-connector 的底层依赖，取代冻结的 `../go-expect`（只作行为参考，不复制代码）。设计见 [docs/design.md](docs/design.md)，行为契约见 [docs/contracts.md](docs/contracts.md)，重写决策见 [docs/adr/0001-expect-rewrite.md](docs/adr/0001-expect-rewrite.md)，术语见 [GLOSSARY.md](GLOSSARY.md)。

成熟度：v0，未投产，不承诺兼容（GEN-1）。

## 边界

- 分层由 `architecture.yaml` 强制：`internal/scan`、`internal/redact`、`internal/vt` → 根包 → `spawn`、`expecttest`。新增包先登记。
- 只移动与匹配字节。厂商提示符、登录流程、命令成败判定属于 net-connector；本模块不导入 net-connector、netops 或 go-expect。
- 匹配状态只属于持有接收租约（`lease`）的一方；Expect、Poll、Interact、Background、Group、Relay 共用同一租约与 `waiter` 引擎，不另写接收循环。

## 不可破坏的语义

- `NewSession` 只在成功时接管传输；选项在任何 I/O 前校验。`Close` 幂等，打断读写与等待，不等待用例处理器。
- 写入一旦进入传输即不重放；之后的任何失败关闭会话并返回带 `Written` 的 `*WriteError`。
- 溢出不丢数据：超出缓冲上限返回 `ErrBufferLimit` 并保留输入，除非显式 `FullBuffer` 或 `WithStreamingFallback`。
- `Result` 保留原始字节；`Tap`、交互输出与 Relay 输出一律经脱敏过滤器。错误与事件只含元数据，不含设备输出或凭据（ERR-5）。
- 录像由应用层负责。引擎默认无输出，不读取录像环境变量，不管理文件、格式和保留策略。`WithTap` 只借用上层提供的接收器，`Close` 冲刷脱敏尾部，资源由上层关闭。
- 首包可能包含凭据时通过 `WithRedaction` 在读泵启动前配置。测试和示例不得写入开发者家目录。

## 构建与检查

```sh
make check            # 标准门禁 + cross、fuzz、bench、example
go test -race ./...
```

脚本化对端与本地 PTY 测试只证明会话逻辑，不代表真实设备兼容；Windows ConPTY 只有交叉编译证据。发布、打 tag 需明确授权（GIT-3）。
