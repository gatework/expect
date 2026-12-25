# 行为契约

每条契约都有测试；括号内为测试名。

## 所有权与生命周期

- `NewSession` 校验全部选项（含 nil、typed nil 传输）后才接管传输；失败不接管（`TestNewSession_Validates`）。
- 读泵是传输的唯一读者。接收方互斥，冲突返回 `ErrBusy`（`TestSession_Busy`、`TestBackground_PauseResume`）。
- 预读队列达到 256 KiB 时暂停入队，接收方取走后继续。逐字节读取可合并，部分块不会提前复用。跨块的奇偶位、空字节与终端控制序列处理保持一致（`TestInbox_Backpressure`、`TestInbox_ReadBuffers`、`TestSession_ReadBufferBoundaries`）。
- `Close` 幂等、返回同一错误，打断进行中的等待（`ErrClosed`）与写入，汇合读泵，刷新脱敏尾部与录像（`TestSession_CloseInterruptsExpect`）。不等待用户回调。
- 测试无 goroutine 泄漏（各包 `TestMain` 中的 goleak）。
- `Done`/`Err` 报告输入结束、`Close` 或会话作废中最先发生的原因。仅输入结束时，待处理输入仍可匹配（`TestSession_DoneOnPeerClose`、`TestSession_ErrAfterCloseAndRetire`）。`Stats` 报告计数与空闲时长（`TestSession_Stats`）。
- 保活只在空闲且无接收方时发送，只丢弃对保活的应答，期间到来的接收方等待而非 `ErrBusy`（`TestKeepalive`、`TestKeepalive_ReceiverWaits`）。
- 传输在 `Close` 后 5 秒仍未打断 Read 时输出 Warn（`TestSession_CloseWarnsStuckTransport`）；会话打开、关闭各一条 Info 汇总（`TestSession_LifecycleLogs`）；后台处理器 panic 记录堆栈而非值（`TestBackground_PanicLogsStack`）。

## 匹配

- 组优先级与最早字节、声明顺序（`TestSession_Priority`）。
- 超时保留待处理输入，下一次等待可见（`TestSession_TimeoutKeepsInput`）；`Timeout` 用例获得新预算并可继续（`TestSession_TimeoutCase`）。
- `Poll` 在扫描开始时取一次已排队的输入，后续到达的字节留给下一次接收。取消后停止继续匹配，尚未消费的输入仍保留（`TestSession_PollUsesQueuedInputAtEntry`、`TestSession_PollStopsAfterCancellation`）。
- 空闲超时包含处理器执行时间。连续匹配或重复的超时处理器不会推迟空闲检查，已排队的新输入优先。已经处理过的 EOF 不会重置计时。超时后仍可接收未消费的尾部（`TestSession_IdleTimeout`、`TestReceivers_IdleTimeoutBetweenHandlers`、`TestForwardingReceivers_InputDuringHandler`）。
- 搜索窗口按字节计数，包含尚未收齐的 UTF-8 字符。`Line` 只接受真实行首，模式末尾的空格、制表符和 NUL 必须原样出现。滑动窗口会重新判断开头断言，Relay 会保留相关上下文（`TestLine_RequiredPadding`、`TestRelay_SlidingWindowAssertion`、`TestMatcher_WindowWithPartialRune`、`TestLine_SearchWindow`、`TestFind_SlidingWindow`）。
- EOF：无用例返回 `io.EOF` 并保留尾部；`EOF` 用例消费尾部（`TestSession_EOF`）。由 EOF 与其他错误合并的错误不是干净 EOF。
- 缓冲上限：`ErrBufferLimit` 不丢数据；`FullBuffer` 显式消费（`TestSession_BufferLimit`）；流式回退分块交出且总和完整（`TestWithStreamingFallback`）。
- 次数上限在消费前检查（`TestSession_CaseLimit`）；`NoConsume` 继续时按顺序预览不重叠的匹配，同一批输入中的每个匹配只观察一次，其他用例仍可消费全部输入（`TestRelay_PreviewsInOneRead`、`TestMatcher_PreviewAssertions`、`TestSession_NoConsume`、`TestSession_NoConsumeAcrossChunks`）。
- `Settle` 提示符只在最后一行匹配，静默满时长才触发，输入结束立即确认，Poll 不等待，Group 共用计时（`TestSettle_PromptInOutput`、`TestSettle_EndOfInputConfirms`、`TestSettle_Group`）。
- `WithOutput` 按序收集继续与返回的全部消费字节，`Omit` 排除匹配文本。`WithOutputLimit(n)` 最多保留 n 字节。越界时消费该匹配并跳过处理器，之后的输入仍可接收（`TestWithOutput`、`TestCase_Omit`、`TestWithOutputLimit`、`TestWithOutputLimit_EOF`）。
- `WithTerminalFilter` 剥离控制序列，退格与光标左移擦除未消费字符。任意分块结果一致，录像保留原始字节（`FuzzFilterChunks`（internal/vt）、`TestTerminalFilter_HuaweiPager`）。
- Interact、Relay 接管时转发尚未消费的原始字节。跨接收方的控制序列按原状态继续解析。缓冲上限计入控制字节，`FullBuffer` 显式消费时一并清空（`TestTerminalFilter_RawHandoff`、`TestTerminalFilter_FilteredHandoff`、`TestTerminalFilter_BufferLimitCountsRawInput`）。
- `WithCharset` 跨块解码，中文提示可匹配、可应答，录像为 UTF-8；无法编码时不发送（`FuzzCharsetChunks`、`TestCharset_GB18030`、`TestCharset_Unencodable`）。
- 解码失败时保留有效前缀，错误文本隐藏输入，调用方仍可检查底层原因。首个字符放不下时扩容重试（`TestWithCharset_DecodeFailure`、`TestSession_DecodePartialFailure`、`TestStreamDecoder_GrowBeforeFirstRune`）。
- `SetRules` 在下一次扫描生效，包括由处理器更新规则后继续扫描同一批输入（`TestSession_SetRules`、`TestForwardingReceivers_SetRulesBetweenMatches`）。
- 任意分块与一次性到达结果一致（`FuzzSessionChunks`、`FuzzFindChunks`）。

## 写入

- `WithEcho` 和 `WithEchoWait` 在写入准入时清理旧输入，排队期间取消会保留待处理输入。响应搜索窗口不限制命令回显。回显可跨块、跨行、跨 UTF-8 字符边界（`TestExchange_EchoDuringWriterQueue`、`TestExchange_EchoCanceledBeforeWrite`、`TestExchange_EchoOutsideSearchWindow`、`FuzzEchoChunks`）。
- 分字节发送部分成功后，Pacer 异常退出会退役会话并保留已写字节数（`TestSession_PacerAbortsPartialWrite`）。

- 进入传输前取消写入不会发送字节，仍打开的会话可继续使用。进入传输后的失败关闭会话并返回 `*WriteError{Written}`，已进入传输的写入不重放。必需录像失败时会话退役（`TestSession_CancellationBeforeWriteAdmission`、`TestSession_WriteErrorRetires`、`TestSession_RequiredRecordingFailureRetires`）。
- 取消写入时先尝试设置写截止时间。传输不支持或拒绝中断时关闭连接。由此唤醒的读端不会抢先覆盖写入失败原因和已写字节数（`TestSession_CanceledWriteEndCause`、`TestSession_FailedDeadlineInterrupt`、`TestSession_SendJoinsInterrupt`）。
- 因发送失败而退役时，录像和观察者先收到发送事件，再收到关闭事件（`TestSession_FailedSendEventBeforeClose`、`TestSession_RequiredSendFailureObserverOrder`）。
- `SendSlow`/`SendPaced`/`SendNull`/`SendBreak`（`TestSession_SendVariants`、`TestSession_SendBreak`、`TestSession_SendNull`、`TestSession_SendSlow`、`TestSession_SendPacedCancel`）；`Resize` 经 `Resizer` 改窗口并写 cast `r` 事件（`TestSession_Resize`）。
- `Exchange` 先取输入再发送，忙时不发送（`TestSession_ExchangeBusySendsNothing`）；`WithEcho` 丢弃发送前与回显前的陈旧输入，超时重试不被旧回显满足，无回显报 `ErrNoEcho`（`TestEcho_StaleOutput`、`TestEcho_RetryAfterTimeout`、`TestEcho_Missing`）；`WithEchoWait` 等不到回显时退化为延迟并继续匹配，仍丢弃发送前的输入（`TestEchoWait_Degrades`、`TestEchoWait_Synchronizes`）；`Drain` 静默后清空（`TestDrain`）。
- `Then` 重置计时器（Tcl `exp_continue`），`ThenKeepTimer` 不重置（`TestThen_RestartsTimer`）。

## 脱敏与录像

- I/O 错误隐藏外部错误文本，保留错误链。交互输出和 Relay 输出在交还未结束的半行时，保守遮蔽可能被后续匹配捕获的字节（`TestErrors_PrivateTransport`、`TestForwardingReceivers_PrivateOutputFailure`、`TestForwardingReceivers_IncompleteLine`、`TestFilter_PartialEnd`）。
- 文本录像合并跨块 CRLF，保留切换方向或关闭前的独立 CR（`TestTranscript_StandaloneCR`）。

- 任意分块不泄露密钥，输出与分块无关（`FuzzFilterChunks`）；行级规则只遮蔽子匹配（`TestFilter_Rule`）。
- 录像中的密码与配置密文已遮蔽，jsonl 记录用例名与关闭事件（`TestSession_TranscriptRedacted`）。
- 交互输出与 Relay 输出跟随运行中新注册的密钥（`TestSession_InteractRedactLater`、`TestRelay_RedactLater`）。错误与格式化值不含负载（`TestErrors_NoPayload`）。
- 失败的等待输出诊断，包括用例、待处理字节、静默时长、超时、录像路径。`WithMatchTrace` 对尾部片段脱敏。注册行级规则后，缺少上下文或仍在接收的行采用整段遮蔽（`TestWaitFailed_Diagnostics`、`TestMatchTrace_Scan`、`TestMatchTrace_LineRuleKeepsContext`）。
- 录像回放：cast 解析、回放复现录制时的交互，密钥位置通配（`TestReplay`、`TestReplaySteps`、`TestReadCast_Rejects`）。
- 双向脱敏按进入录像器的先后顺序输出提示和应答。跨收发片段的密钥或行规则仍生效。回放时可换用另一密码（`TestDuplex_Interleaved`、`FuzzDuplex`、`TestReplay_InterleavedRedaction`）。
- 双向待判断数据超过 128 KiB 或 256 个片段时，先遮蔽无法确定的内容再继续写入（`TestDuplex_BoundedLookahead`、`TestDuplex_TurnLimit`）。
- 文件缓冲自收到首批已脱敏数据起 1 秒内刷新，`Required` 时直写（`TestBufferedFile_FlushesLater`、`TestBufferedFile_Through`）。
- `OpenSinkContext` 为每次打开、写入和关闭设置截止时间。可选录像超时后停用失败格式，其他格式继续写入。会话关闭打断正在进行的录像写入，收尾仍有独立预算（`TestContextSinkDeadlines`、`TestOptionalContextSinkDropsOnlyFailedFormat`、`TestSession_CloseCancelsContextSinkWrite`）。
- 必需录像的开场记录失败时，`NewSession` 交还传输所有权。运行中收到必需录像错误会退役会话，发送阶段保留写入字节数（`TestNewSession_RequiredOpenEventFailureLeavesTransport`、`TestSession_RequiredRecordingFailureRetires`）。
- 注册行级规则时，达到 64 KiB 的行从行首起整行遮蔽。流式脱敏合并跨块重叠与相邻的遮蔽区间（`TestFilter_OverlongLineHasBoundedRetention`、`FuzzFilterChunks`）。
- 默认开启并写入 `~/.local/share/gatework/expect`，`EXPECT_RECORD=off` 关闭（`TestNewSession_RecordsByDefault`）；配置解析、清理、权限、`Required`（`record` 包测试）。

## 接收方

- `Background.Wait` 多次调用返回独立捕获组。处理器 panic 或 Goexit 时返回失败索引、待处理尾部以及已收集的输出（`TestBackground_Panic`、`TestBackground_WaitDetachedCaptures`）。
- Background 暂停交还输入、恢复重新获取、暂停中可停止、回调 panic 报告为 `CallbackError`（`TestBackground_*`）。
- Group 成员绑定、运行中增删成员（`TestGroup_*`）。
- 连续匹配期间，Background 在处理器之间响应暂停。Group 等待保活租约期间，取消成员变更会立即结束等待（`TestBackground_PauseBetweenContinuingMatches`、`TestGroup_CancelMembershipChangeDuringAdmission`）。
- Interact 输出脱敏、输入宏、退出键关闭输入（`TestSession_Interact`、`TestSession_InteractOutputCase`）。
- Interact 保留输入关闭失败和原有错误，隐藏输入端的错误详情。Unix 终端恢复失败可追溯，无法恢复普通模式时跳过要求该模式的回调（`TestInteract_InputCloseError`、`TestInteractTerminal_Restore`、`TestCookedCases_RestoreFailureSkipsHandler`、`TestRestoringFile_ClosePreservesBothFailures`）。
- Interact 和 Relay 不保留累计匹配输出，仍按 `WithOutputLimit` 限制远端匹配消费的字节。预览不计数，`Omit` 只计前文，越界时消费匹配并跳过处理器（`TestStreamMember_NoRetainedOutput`、`TestForwardingReceivers_OutputLimit`）。
- Relay 扣留可能匹配的字节（含会话规则）、EOF/Return 结束、源不可重复（`TestRelay*`、`TestRelay_HoldsSessionRulePrefix`）。
- Interact 与 Relay 的远端匹配遵守空闲超时和相对超时，Relay 的处理器随源会话关闭而取消（`TestForwardingReceivers_IdleTimeout`、`TestForwardingReceivers_KeepTimerExpiresBeforeNextMatch`、`TestRelay_HandlerEndsWithSource`）。
- Interact 和 Relay 在文本未匹配时分派 `FullBuffer`、`EOF` 和正常结束时的 `Default`。处理器收到剩余前文，已转发的字节不会重复输出。关闭输出转发时，即使同时到达 EOF，超限输入也要保留到显式匹配。短写返回 `io.ErrShortWrite`（`TestForwardingReceivers_InputEvents`、`TestForwardingReceivers_ShortWrite`）。
- Interact 和 Relay 会把交接时已待处理的输入交给输出脱敏器。缺少上下文的密钥片段会保守遮蔽。Interact 转发溢出后继续读取已排队的数据。关闭输出转发时，未匹配的溢出保持待处理，并返回 `ErrBufferLimit`（`TestForwardingReceivers_ShowPendingOutput`、`TestSession_InteractResumesAfterForwardingOverflow`、`TestSession_InteractKeepsUnforwardedOverflow`）。
- spawn：对话、退出码、取消挂断、窗口与回显、Console（`spawn` 包测试，Unix）。
