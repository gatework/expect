# 行为契约

每条契约都有测试；括号内为测试名。

## 所有权与生命周期

- `NewSession` 校验全部选项（含 nil、typed nil 传输）后才接管传输；失败不接管（`TestNewSession_Validates`）。
- 选项在创建时复制传入的切片。调用方随后复用切片不会改变规则、观察者、交互用例、子进程环境或脱敏设置（`TestSession_RuleSnapshots`、`TestWithObserver_Snapshot`、`TestInteract_MatchOptions`、`TestStart_OptionSnapshots`、`TestTap_FirstRead`）。
- 读泵是传输的唯一读者。接收方互斥，冲突返回 `ErrBusy`（`TestSession_Busy`、`TestBackground_PauseResume`）。
- 自定义传输的 Read、Write、设置或清除写截止时间以及 Close 发生 panic 或 Goexit 时，用 `CallbackError` 表示异常种类，丢弃异常原文。读泵退役会话并通知等待方。写入异常退役会话并保留已确认的字节，未返回的分块不计入。Goexit 仍结束执行 Write 的调用方，此时通过 `Session.Err()` 与 `Stats()` 核对。关闭结果可重复读取。传输仍须遵守 Close 唤醒阻塞读写的约定（`TestTransportFaults`、`TestTransportDeadlineFaults`）。
- 传输与操作员输入允许短暂空读。连续 100 次返回 `(0, nil)` 时报 `io.ErrNoProgress`。非法读取长度作为读失败处理，原错误可追溯（`TestSession_ReadProgress`、`TestInteract_StalledInput`）。
- 预读队列达到 256 KiB 时暂停入队，接收方取走后继续。逐字节读取可合并，部分块不会提前复用。跨块的奇偶位、空字节与终端控制序列处理保持一致（`TestInbox_Backpressure`、`TestInbox_ReadBuffers`、`TestSession_ReadBufferBoundaries`）。
- `Close` 幂等，返回同一错误，打断等待和写入，汇合读泵并刷新脱敏尾部。关闭不等待用例处理器（`TestSession_CloseInterruptsExpect`、`TestTap_Failure`）。
- 测试无 goroutine 泄漏（各包 `TestMain` 中的 goleak）。
- 单个观察者 panic 不影响同一事件的后续观察者。观察者调用 `runtime.Goexit` 仍会结束当前 goroutine，后台等待会通知完成，保活会交还接收租约（`TestObserverPanicIsolated`、`TestObserverExitReleasesWorkers`）。
- 从安装脱敏规则或凭据起，调试日志省略单次发送长度，关闭汇总也省略收发总字节数。进程内观察者和 `Stats` 仍接收准确计数（`TestRedactionHidesLoggedSendSizeOnly`）。
- `Done`/`Err` 报告输入结束、`Close` 或会话作废中最先发生的原因。仅输入结束时，待处理输入仍可匹配（`TestSession_DoneOnPeerClose`、`TestSession_ErrAfterCloseAndRetire`）。`Stats` 报告计数与空闲时长（`TestSession_Stats`）。
- 保活只在空闲且无接收方时发送。直到写入准入前已入队的通知均保留，即使它们超过缓冲上限。其后静默窗口内的新输入视为保活应答。期间到来的接收方等待租约（`TestKeepalive`、`TestKeepalive_ReceiverWaits`、`TestKeepalive_PreservesInputDuringPreparation`）。
- `WithKeepaliveReplies()` 跳过保活应答丢弃阶段。主动通知和提示符回显均保留，超过缓冲上限仍由下一次接收处理（`TestKeepalive_PreserveReplies`）。
- 传输在 `Close` 后 5 秒仍未打断 Read 时输出 Warn（`TestSession_CloseWarnsStuckTransport`）；会话打开、关闭各一条 Info 汇总（`TestSession_LifecycleLogs`）；后台处理器 panic 记录堆栈而非值（`TestBackground_PanicLogsStack`）。

## 匹配

- 重复 `Fold` 保留已有折叠结果或编译错误。借入 POSIX 正则时，预筛不会把可选的重复项视为必要字面量（`TestPattern_FoldTwice`、`TestMatcher_POSIXOptionalRepeat`）。
- 对 `Compile` 构造的正则，追加输入后按上次预览的结束位置续扫，保留词边界和捕获偏移（`TestSession_NoConsumeGreedyPreview`）。
- 借入的正则在贪婪预览后追加输入时，续扫保留行首、词边界、最长匹配和捕获偏移。覆盖普通 Go、Longest 和 POSIX 模式（`TestMatcher_BorrowedPreviewAcrossChunks`）。
- 组优先级与最早字节、声明顺序（`TestSession_Priority`）。
- 处理器返回错误时，`CaseIndex` 和 `RuleIndex` 均为 -1，`Before` 保留待处理输入，`Output` 保留已收集的内容。预览不消费输入，流式回退已经交出的分块不再返回（`TestSession_HandlerFailure`）。
- 超时保留待处理输入，下一次等待可见（`TestSession_TimeoutKeepsInput`）；`Timeout` 用例获得新预算并可继续（`TestSession_TimeoutCase`）。
- `Poll` 在扫描开始时取一次已排队的输入，后续到达的字节留给下一次接收。超时最多分派一次，`Timeout` 或 `Default` 处理器可以更新规则并继续扫描同一份输入，仍无匹配时返回 `ErrTimeout`。取消后停止继续匹配，尚未消费的输入仍保留（`TestSession_PollUsesQueuedInputAtEntry`、`TestSession_PollContinuesAfterTimeout`、`TestSession_PollStopsAfterCancellation`）。
- 空闲超时包含处理器执行时间。两个计时器同时到期且没有新输入时，空闲超时优先于超时用例和可选回显回退（`TestReceivers_SimultaneousDeadlines`）。连续匹配或重复的超时处理器不会推迟空闲检查，已排队的新输入优先。已经处理过的 EOF 不会重置计时。超时后仍可接收未消费的尾部（`TestSession_IdleTimeout`、`TestReceivers_IdleTimeoutBetweenHandlers`、`TestForwardingReceivers_InputDuringHandler`）。
- 搜索窗口按字节计数，包含尚未收齐的 UTF-8 字符。`Line` 只接受真实行首，模式末尾的空格、制表符和 NUL 必须原样出现。滑动窗口会重新判断开头断言，Relay 会保留相关上下文（`TestLine_RequiredPadding`、`TestRelay_SlidingWindowAssertion`、`TestMatcher_WindowWithPartialRune`、`TestLine_SearchWindow`、`TestFind_SlidingWindow`）。
- EOF：无用例返回 `io.EOF` 并保留尾部；`EOF` 用例消费尾部（`TestSession_EOF`）。由 EOF 与其他错误合并的错误不是干净 EOF。
- 一次等待中，每个成员只分派一次正常 EOF。由 EOF 触发的 `EOF` 或 `Default` 处理器选择继续后，Group 仍等待其他成员，已结束成员保留租约直到移除或等待结束。全部耗尽时返回 `io.EOF`。下一次等待仍可接收 EOF（`TestReceivers_ContinueAtEOF`、`TestGroup_ContinueAtEOF`）。
- 缓冲上限：`ErrBufferLimit` 不丢数据；`FullBuffer` 显式消费（`TestSession_BufferLimit`）；流式回退分块交出且总和完整（`TestWithStreamingFallback`）。
- 流式回退交出前缀时，仍在保留区内的 `NoConsume` 匹配只预览一次，后续等待仍可消费尾部。同一次连续等待中，终端改写匹配之后的字节不重复预览。匹配内容被部分或全部擦除并重写后可再次预览（`TestStreamingFallback_RetainedPreview`、`TestStreamingFallback_PreviewAfterTerminalEdit`）。
- 次数上限在消费前检查（`TestSession_CaseLimit`）；`NoConsume` 继续时按顺序预览不重叠的匹配，同一批输入中的每个匹配只观察一次，其他用例仍可消费全部输入（`TestRelay_PreviewsInOneRead`、`TestMatcher_PreviewAssertions`、`TestSession_NoConsume`、`TestSession_NoConsumeAcrossChunks`）。
- `Settle` 提示符只在最后一行匹配。单独的 CR 和 LF 都能划分新行，回车刷新后旧提示符失效（`TestSettle_CarriageReturn`）。静默满时长才触发，输入结束立即确认，Poll 不等待，Group 共用计时。若候选提示符之后还有未收齐的 UTF-8 字符，继续等待读入。原始字节匹配已覆盖最后一个字节时仍可确认（`TestSettle_SplitRuneAfterPrompt`、`TestSettle_RawLiteral`）。消费或终端改写后重新确定最后一行（`TestSettle_PromptInOutput`、`TestSettle_EndOfInputConfirms`、`TestSettle_Group`、`TestMember_SettleLastLine`）。
- `Drain` 返回规则匹配结果，`WithOutput` 按顺序收集规则消费的内容和静默或输入结束时清空的尾部。尾部超过剩余额度时仍会清空，返回 `ErrOutputLimit` 和限额内的输出，并保留同时发生的读取错误。未处理的缓冲溢出仍保留输入（`TestDrain_Output`、`TestDrain_OverflowAtEOF`）。
- `WithOutput` 按序收集继续与返回的全部消费字节，`Omit` 排除匹配文本。`WithOutputLimit(n)` 最多保留 n 字节。越界时消费该匹配并跳过处理器，之后的输入仍可接收（`TestWithOutput`、`TestCase_Omit`、`TestWithOutputLimit`、`TestWithOutputLimit_EOF`）。
- `WithTerminalFilter` 剥离控制序列，退格与光标左移擦除未消费字符。任意分块结果一致，`Tap` 保留脱敏后的控制序列（`FuzzFilterChunks`（internal/vt）、`TestTerminalFilter_HuaweiPager`）。
- Interact、Relay 接管时转发尚未消费的原始字节。跨接收方的控制序列按原状态继续解析。缓冲上限计入控制字节，`FullBuffer` 显式消费时一并清空（`TestTerminalFilter_RawHandoff`、`TestTerminalFilter_FilteredHandoff`、`TestTerminalFilter_BufferLimitCountsRawInput`）。
- `WithCharset` 跨块解码，中文提示可匹配、可应答，`Tap` 收到 UTF-8 文本；无法编码时不发送（`FuzzCharsetChunks`、`TestCharset_GB18030`、`TestCharset_Unencodable`）。
- 终端控制串可由 CAN 或 SUB 取消。CSI 被新 ESC 中断时，跨接收方交接后仍能正确显示提示符（`TestFilter`、`TestBuffer_InterruptedEscapeHandoff`）。
- 字符集工厂必须返回可用的编码器和解码器。非法计数及不完整的成功编码不能导致部分命令发出（`TestNewSession_InvalidCharset`、`TestSession_IncompleteEncoding`、`TestStreamDecoder_InvalidCounts`）。
- 解码最多保留 32 KiB 未决输入，单次转换最多输出 256 KiB。稀疏输出释放过大的底层数组（`TestStreamDecoder_Limits`、`TestStreamDecoder_CompactSparseOutput`）。
- 解码失败时保留有效前缀，错误文本隐藏输入，调用方仍可检查底层原因。首个字符放不下时扩容重试（`TestWithCharset_DecodeFailure`、`TestSession_DecodePartialFailure`、`TestStreamDecoder_GrowBeforeFirstRune`）。
- `SetRules` 同时替换 Before 和 After 规则，在下一次扫描生效。处理器可更新规则后继续扫描同一批输入。重新安装相同规则也会重置命中次数（`TestSession_SetRules`、`TestSession_SetRulesResetsLimit`、`TestSession_ConcurrentRules`、`TestForwardingReceivers_SetRulesBetweenMatches`）。
- 任意分块与一次性到达结果一致（`FuzzSessionChunks`、`FuzzFindChunks`）。增量计算的行起点和一次扫描的行起点都应与标准库查找最后一个 CR 或 LF 的结果一致（`TestLastLineStart`、`FuzzLastLineStart`）。

## 写入

- 使用 `WithEmptyInput()` 时，`Exchange` 在等待其他写入完成后、进入传输前检查待处理输入。已有输入时返回 `ErrPendingInput`，保留输入且本次写入为零字节，即使同时设置了 `WithEcho`（`TestExchange_PendingInputAtAdmission`）。
- 启用该选项后，匹配处理器以回调上下文向原会话发送字节时，会在首个分片进入传输前检查剩余数据和排队输入。处理器返回后应答权限失效，设置新超时也不能续用。拒绝应答时，已发的命令仍保留发送回执（`TestEmptyInputProtectsHandlerReplies`、`TestEmptyInputExpiresAfterHandler`、`TestEmptyInputChecksFirstPacedByte`、`TestExchange_ReplyAdmissionPreservesReceipt`）。
- `SendBreak` 遵守相同的应答有效期。拿到写锁后，调用传输前再次检查取消状态和收件队列。过期、排队时收到新输入或已取消都会保留未读输入，禁止发送中断（`TestBreakRequiresCurrentReply`）。
- `Resize` 和 `SendBreak` 在独立 goroutine 中同步调用可选传输能力。普通 I/O 错误可用 `errors.Is` 追溯。回调 panic 或调用 Goexit 时，`errors.AsType[*expect.CallbackError]` 返回稳定类别，会话退役，传输只关闭一次。调用方应检查返回值，禁止自动重试（`TestControlFaults`、`TestCloseJoinsControlFault`）。
- `Exchange` 写完后开始计时，回显与响应共用相对超时和空闲时限。可选回显未命中时只用剩余时间。若回显等待耗尽相对时限，先扫描一次已有输入，不再等待新数据（`TestExchangeOptionalEchoAtDeadline`）。空闲超时直接失败。新输入重置空闲时限，`Continue` 重置完整相对时限，`ContinueKeepTimer` 保留原截止时间（`TestExchangeEchoDeadlines`、`TestExchangeContinueAfterEcho`）。
- `WithEcho` 与 `WithEchoWait` 同时传入时，以最后一个选项为准。严格模式缺少回显时保留待匹配输入和写入回执（`TestExchangeEchoOptionOrder`）。
- `WithEchoWait` 遇到正常 EOF 时立即转入响应匹配，保留末帧并允许显式 EOF 用例运行。`OpEcho` 用 `ClassEOF` 区别于回显计时器到期的 `ClassTimeout`。底层读取失败即使包装了超时也不会触发回退（`TestExchangeOptionalEchoAtEOF`）。
- 未启用 `WithEmptyInput()` 时，`WithEcho` 和 `WithEchoWait` 在写入准入时清理旧输入，排队期间取消会保留待处理输入。响应搜索窗口不限制命令回显。回显可跨块、跨行、跨 UTF-8 字符边界（`TestExchange_EchoDuringWriterQueue`、`TestExchange_EchoCanceledBeforeWrite`、`TestExchange_EchoOutsideSearchWindow`、`FuzzEchoChunks`）。
- 分字节发送部分成功后，Pacer 异常退出会退役会话并保留已写字节数（`TestSession_PacerAbortsPartialWrite`）。
- TCP 对端关闭写方向后，仍可匹配剩余输入并回写。写入受阻时取消会退役会话，返回的字节数与统计一致（`make stress` 在本机回环地址运行 `TestTCP_HalfClose`、`TestTCP_CancelBlockedWrite`）。
- 进入传输前取消写入不会发送字节，仍打开的会话可继续使用。进入传输后的失败关闭会话并返回 `*WriteError{Written}`，已进入传输的写入不重放。`Tap` 报错时会话退役（`TestSession_CancellationBeforeWriteAdmission`、`TestSession_WriteErrorRetires`、`TestTap_Failure`）。
- 取消写入时先尝试设置写截止时间。传输不支持或拒绝中断时关闭连接。由此唤醒的读端不会抢先覆盖写入失败原因和已写字节数（`TestSession_CanceledWriteEndCause`、`TestSession_FailedDeadlineInterrupt`、`TestSession_SendJoinsInterrupt`）。
- 因发送失败而退役时，观察者先收到发送事件，再收到关闭事件（`TestSession_FailedSendEventBeforeClose`）。
- 传输报告负数或超出本次请求的写入量时，会话退役。返回的写入量和 `WriteError.Written` 只计此前已确认的分块（`TestSession_InvalidWriteCount`）。
- `SendSlow`/`SendPaced`/`SendNull`/`SendBreak`（`TestSession_SendVariants`、`TestSession_SendBreak`、`TestSession_SendNull`、`TestSession_SendSlow`、`TestSession_SendPacedCancel`）；`Resize` 经 `Resizer` 改窗口（`TestSession_Resize`）。
- `Exchange` 先取输入再发送，忙时不发送（`TestSession_ExchangeBusySendsNothing`）；`WithEcho` 丢弃发送前与回显前的陈旧输入，超时重试不被旧回显满足，无回显报 `ErrNoEcho`（`TestEcho_StaleOutput`、`TestEcho_RetryAfterTimeout`、`TestEcho_Missing`）；`WithEchoWait` 等不到回显时退化为延迟并继续匹配，仍丢弃发送前的输入（`TestEchoWait_Degrades`、`TestEchoWait_Synchronizes`）；`Drain` 静默后清空（`TestDrain`）。
- `Then` 重置计时器（Tcl `exp_continue`），`ThenKeepTimer` 不重置（`TestThen_RestartsTimer`）。

## 脱敏与应用接口

- 异常断流时，`Tap`、匹配跟踪、Relay 和 Interact 对缺少行尾的输入保守脱敏。正常 EOF 仍按完整行匹配。`Result` 保留原文。主动调用 `Close` 时 `Tap` 按完整行收尾，保留未换行的提示符（`TestSession_TruncatedLine`、`TestReplay_InterleavedRedaction`）。
- I/O 错误隐藏外部错误文本，保留错误链。交互输出和 Relay 输出在交还未结束的半行时，保守遮蔽可能被后续匹配捕获的字节（`TestErrors_PrivateTransport`、`TestForwardingReceivers_PrivateOutputFailure`、`TestForwardingReceivers_IncompleteLine`、`TestFilter_PartialEnd`）。
- 默认不录像。旧录像环境变量即使无效也不影响建连。会话不会创建录像目录或清理已有文件（`TestNewSession_IgnoresRecordingEnvironment`）。
- `WithRedaction` 在首包前安装规则。无效的规则、空密钥和空 `Tap` 在读泵启动前被拒绝（`TestTap_FirstRead`、`TestTap_Validation`）。
- 任意分块不泄露密钥，输出与分块无关（`FuzzFilterChunks`）；行级规则只遮蔽子匹配（`TestFilter_Rule`）。
- `WithTap` 接收已脱敏的解码输入和待发送文本，保留终端控制序列。交付失败时会话退役，错误可追溯，同一批数据不会重试。回调 panic 或 Goexit 不泄露原文（`TestSession_TapRedacted`、`TestTap_Failure`、`TestTap_AbortedCallback`）。
- 交互输出与 Relay 输出跟随运行中新注册的密钥（`TestSession_InteractRedactLater`、`TestRelay_RedactLater`）。错误与格式化值不含负载（`TestErrors_NoPayload`）。
- 失败的等待输出诊断，包括用例、待处理字节、静默时长和超时。`WithMatchTrace` 对尾部片段脱敏。注册行级规则后，缺少上下文或仍在接收的行采用整段遮蔽（`TestWaitFailed_Diagnostics`、`TestMatchTrace_Scan`、`TestMatchTrace_LineRuleKeepsContext`）。
- 并发会话可共享模式。每次命令的匹配次数、输出和密钥相互独立。测试以脱敏后的字节在内存中重放分页交互（`TestReplay`、`TestReplay_ConcurrentSessions`）。
- 双向脱敏按进入 `Tap` 的先后顺序输出提示和应答。跨收发片段的密钥或行规则仍生效。回放时可换用另一密码（`TestDuplex_Interleaved`、`FuzzDuplex`、`TestReplay_InterleavedRedaction`）。
- 双向待判断数据超过 128 KiB 或 256 个片段时，先遮蔽无法确定的内容再继续写入（`TestDuplex_BoundedLookahead`、`TestDuplex_TurnLimit`）。
- 注册行级规则时，达到 64 KiB 的行从行首起整行遮蔽。流式脱敏合并跨块重叠与相邻的遮蔽区间（`TestFilter_OverlongLineHasBoundedRetention`、`FuzzFilterChunks`）。

## 接收方

- 后台等待结束后，`Pause` 和 `Resume` 均返回 `ErrClosed`（`TestBackground_ControlsAfterStop`）。
- Group 中任一活动成员关闭都会取消正在运行的处理器上下文。处理器返回的错误会与 `ErrClosed` 一并保留（`TestGroup_CloseCancelsHandler`、`TestGroup_CloseSiblingDuringHandler`）。
- 主动关闭会话打断处理器时，错误链同时保留 `ErrClosed` 和处理器错误。单独调用 `Background.Stop` 仍可正常停止。应答写入失败导致的会话退役保留原始写入错误（`TestReceivers_CloseDuringHandler`、`TestReceivers_FailedReplyAfterEOF`）。
- 处理器报错后仍刷新已接收的脱敏输出，保留刷新与处理器错误，失败写入不重试。Relay 的最后一次输出也捕获 panic（`TestForwardingReceivers_FlushOnFailure`、`TestRelay_FinalOutputPanic`）。
- `Background.Wait` 多次调用返回独立捕获组。处理器 panic 或 Goexit 时返回失败索引、待处理尾部以及已收集的输出（`TestBackground_Panic`、`TestBackground_WaitDetachedCaptures`）。
- Background 暂停时交还输入，恢复时重新获取，暂停中可停止，回调 panic 报告为 `CallbackError`（`TestBackground_*`）。暂停期间冻结相对超时、空闲超时和 `Settle` 静默计时。恢复时若收到新输入，提示符须重新等待完整的静默时长（`TestBackground_PauseSettle`）。
- Group 支持成员绑定和运行中增删成员。成员关闭后，下一轮匹配在消费其他成员的输入前返回 `ErrClosed`（`TestGroup_Expect`、`TestGroup_AddRemove`、`TestGroup_ClosedMemberStopsMatching`、`TestGroup_ClosedMemberSkipsTimeoutHandler`）。
- Group 和 Relay 等待初始成员的保活结束时，关闭已取得租约的任一成员会打断等待并释放其他租约（`TestReceivers_CloseDuringAdmission`）。
- 连续匹配期间，Background 在处理器之间响应暂停。Group 等待保活租约期间，取消成员变更会立即结束等待（`TestBackground_PauseBetweenContinuingMatches`、`TestGroup_CancelMembershipChangeDuringAdmission`）。
- `FullBuffer` 仅用于远端缓冲区。在接管操作员输入前，`WithInteractInputCases` 拒绝本地 `FullBuffer`（`TestInteract_RejectsLocalFullBuffer`）。
- Interact 输出脱敏、输入宏、退出键关闭输入（`TestSession_Interact`、`TestSession_InteractOutputCase`）。
- Interact 的本地回显在提前返回时使用缓冲中的后续字节做脱敏判断。行尾仍未知时，保守遮蔽可能被捕获的部分（`TestInteract_EchoLineRulePastReturn`）。
- Unix 上，`WithInteractCookedCallbacks` 在处理器执行期间暂停终端预读，恢复借入终端原有的模式与文件标志。回调返回后可继续接收按键。回调中关闭借入终端会报告恢复失败。子进程不会继承终端副本（`TestInteractTerminal_CookedInput`、`TestInteractTerminal_CloseDuringCallback`、`TestDuplicate_CloseOnExec`）。
- Interact 处理最后一批按键后仍会报告同次读取的非正常错误。输入宏返回、退出键和处理器错误都不会掩盖该错误（`TestInteract_FinalInput`）。输入关闭时的 panic 或 Goexit 通过 `CallbackError` 返回，原有错误仍可追溯，会话可继续接收（`TestInteract_AbnormalInputClose`）。
- Interact 保留输入关闭失败和原有错误，隐藏输入端的错误详情。Unix 终端恢复失败可追溯，无法恢复普通模式时跳过要求该模式的回调（`TestInteract_InputCloseError`、`TestInteractTerminal_Restore`、`TestRestoringFile_RestoreFailureSkipsHandler`、`TestRestoringFile_ClosePreservesBothFailures`）。
- Interact 和 Relay 传给输出端的切片容量等于本次写入长度。Relay 隐藏的匹配和未转发的后续输入不会通过扩展切片暴露（`TestForwardingReceivers_OutputBoundary`）。
- Interact 和 Relay 不保留累计匹配输出，仍按 `WithOutputLimit` 限制远端匹配消费的字节。预览不计数，`Omit` 只计前文，越界时消费匹配并跳过处理器（`TestStreamMember_NoRetainedOutput`、`TestForwardingReceivers_OutputLimit`）。
- 组合匹配 `All` 使用滑动窗口时，Relay 保留可能因窗口移动而匹配的更早字节（`TestMatcher_HoldAllSlidingWindow`、`TestRelay_SlidingWindowAssertion`）。
- Relay 扣留可能匹配的字节（含会话规则）、EOF/Return 结束、源不可重复（`TestRelay*`、`TestRelay_HoldsSessionRulePrefix`）。
- Relay 处理器 panic 或调用 `runtime.Goexit` 时先取消其他路由，再冲刷已转发内容的脱敏尾部。未消费的后缀留给下一次接收。回调和输出同时出错时保留两项错误，不重试写入（`TestRelay_AbnormalHandler`、`TestRelay_AbnormalHandlerAndFlushFailure`）。
- Interact 与 Relay 的远端匹配遵守空闲超时和相对超时，Relay 的处理器随源会话关闭而取消（`TestForwardingReceivers_IdleTimeout`、`TestForwardingReceivers_KeepTimerExpiresBeforeNextMatch`、`TestRelay_HandlerEndsWithSource`）。
- Interact 和 Relay 在文本未匹配时分派 `FullBuffer`、`EOF` 和正常结束时的 `Default`。处理器收到剩余前文，已转发的字节不会重复输出。关闭输出转发时，即使同时到达 EOF，超限输入也要保留到显式匹配。短写返回 `io.ErrShortWrite`（`TestForwardingReceivers_InputEvents`、`TestForwardingReceivers_ShortWrite`）。
- Interact 和 Relay 会把交接时已待处理的输入交给输出脱敏器。缺少上下文的密钥片段会保守遮蔽。Interact 转发溢出后继续读取已排队的数据。关闭输出转发时，未匹配的溢出保持待处理，并返回 `ErrBufferLimit`（`TestForwardingReceivers_ShowPendingOutput`、`TestSession_InteractResumesAfterForwardingOverflow`、`TestSession_InteractKeepsUnforwardedOverflow`）。

## 子进程

- 会话选项校验失败或准备期间上下文取消时，`spawn.Start` 不执行目标程序（`TestStart_ValidatesSessionBeforeExec`、`TestStart_CanceledDuringSetup`）。
- Unix 的 `Console` 序列化从端交接与关闭。终端控制操作在文件描述符有效期间执行（`TestConsole_ConcurrentClose`）。
- Windows 终端随会话关闭，此后调整窗口返回 `ErrClosed`。原生验收入口为 `TestConPTY_CloseAndResize`，需要 Windows 运行环境。

## 交互预算与诊断

- `WithPendingLimit(n)` 取正数时，与会话上限取较小值，零保留会话策略。回显与响应按解码后、终端过滤前的输入分别计算。一次读取中，匹配结束后的字节留给下一次扫描。重复 `NoConsume` 预览共享的前文快照不超过有效上限，后续追加和终端改写不改变已交付的前文（`TestMember_BoundedPreview`、`TestPendingLimitPreviewSnapshots`）。超限且没有可接收的匹配时，先于 `FullBuffer`、EOF 和流式回退返回 `ErrBufferLimit`，保留输入并省略超限的 `Before`。`Relay` 与 `Interact` 也遵循此限制（`TestForwardingReceivers_PendingLimit`）。该选项不限制读泵预取或 `Interact` 已经展示的输出。累计输出仍受 `WithOutputLimit` 控制。
- `Poll` 扫描完毕没有匹配时保留 `ErrTimeout` 返回值。事件为 `PollMiss=true`、`Err=ClassNone`，计入 `Stats.Waits` 和 `PollMisses`。处理器返回的 `ErrTimeout` 计入失败和超时。接收租约冲突在等待开始前计入 `Busy`，输入、输出和命中次数越界计入 `Limits`。请求方取消计入 `Cancellations`，截止时间与空闲、相对超时计入 `Timeouts`。
- `Result.Before/Match/Output/Captures`、`Capture.Text`、带原因的错误的 `Cause` 默认不参加 JSON 和 YAML 编码。日志使用 `slog.LogValuer` 摘要，应用仍须为会话和规则选用公开标签。原始字段和 `errors.Is/As` 对进程内调用方保持可用。
