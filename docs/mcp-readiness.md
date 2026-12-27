# MCP 服务中的流会话

## 使用边界

服务只向调用人提供经过授权的领域操作。领域模块确定设备和操作，net-connector 选择对话规则，expect 负责同一字节流上的匹配、发送和脱敏。MCP 请求不能直接指定字节、应答规则、正则表达式、子进程或本地终端，也不能获取会话句柄。

## 已支持

- 同一会话的接收租约互斥，写入串行。排队的写入可由请求上下文取消，关闭会话会打断等待和在途 I/O。
- `Exchange` 的 `Sent` 和 `Written` 描述原始命令的发送情况。应答或等待失败时保留这两个字段。写入进入传输后失败会使会话失效，调用方不能据此自动重发。
- `WithBufferLimit` 限制待匹配输入，`WithOutputLimit` 限制累计输出。原始匹配结果可能含凭据，服务只应返回领域结果和允许公开的元数据。录像默认关闭，应用持有脱敏接收器的生命周期。

## 本轮修正

启用 `WithEmptyInput` 后，发送方在首个字节进入传输前统一检查回调是否已结束、是否残留未消费内容或新输入。检查覆盖 `SendSlow`、`SendPaced`、`SendNull` 及复用旧回调上下文的 `Exchange`。等待写锁、节奏回调和安装写期限期间到达的新提示仍可阻止应答。

被拒绝的应答返回 `ErrPendingInput`，写入量为零，保留待处理输入。后续分片可能遇到同一应答的回显，因此只对首个分片做这项检查。发送中途取消仍走部分写入的错误处理。

同步观察者的 panic 由每次调用分别隔离，后续观察者仍能收到事件。观察者调用 `runtime.Goexit` 会终止当前 goroutine，后台等待仍能完成，保活会交还接收租约。发生这种情况后保活不会自动重启，应用应让观察者正常返回。

启用脱敏后，Debug 日志省略单次发送字节数，关闭汇总也省略收发总字节数。进程内 `Observer` 和 `Stats` 仍保留准确计数。服务只发布经过筛选的字段。

同一次 `Exchange` 的回显和响应分别受 `WithPendingLimit` 约束。触发 `ErrBufferLimit` 后，输入留在会话里，失败结果省略超限的 `Before`。控制层应关闭失去同步的会话，避免重发已进入传输的命令。请求的累计输出仍用 `WithOutputLimit` 限制。

默认 JSON 和 YAML 编码会跳过原始字节、捕获组和错误原因，结构化日志仅提供摘要。调用方仍可读取结果原文，必须另行控制应用日志、录制和工具响应。

## 缺口与验收

接收租约只覆盖一个进程内的一条流。跨请求的设备并发限制、总耗时和累计输出预算由上层控制。同步回调需及时返回。外部传输还须能够通过关闭或写期限中断 I/O。脚本对端和本地 PTY 无法证明真实设备的回显、分页和断线行为。

在本模块目录执行以下离线检查。

```sh
go test -race -p 1 -parallel 2 -shuffle=on -count=1 ./...
golangci-lint run -j 1 ./...
```

| 验收项 | 回归测试 |
|---|---|
| 旧回调不能借新期限发送，节奏等待期间的新输入保持可读 | `TestEmptyInputExpiresAfterHandler`、`TestEmptyInputChecksFirstPacedByte` |
| 写入失败和应答被拒时的回执 | `TestExchangeWriteEvidence`、`TestExchange_ReplyAdmissionPreservesReceipt` |
| 取消、关闭和累计输出边界 | `TestSession_SendPacedCancel`、`TestSession_CloseInterruptsPacing`、`TestWithOutputLimit` |
| 外部接收器异常及首包脱敏 | `TestTap_AbortedCallback`、`TestTap_FirstRead` |
| 观察者异常与后台租约释放 | `TestObserverPanicIsolated`、`TestObserverExitReleasesWorkers` |
| 调试日志隐藏发送长度、保留本地计数 | `TestRedactionHidesLoggedSendSizeOnly` |
| 原文和错误原因的嵌套序列化 | `TestNestedPayloadBoundaries` |
| 回显、无提示符、控制序列、读取预取 | `TestPendingLimitExchange`、`TestPendingLimitReadAhead` |
| 轮询未命中与处理器错误分开计数 | `TestWaitStats` |
