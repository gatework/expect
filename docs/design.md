# expect 设计

## 目标

把“与一台设备对话”的字节层做对：等到该等的话、答该答的问、不丢数据、不重放写入，并且每次对话都留下可回溯、已脱敏的记录。厂商知识（提示符、登录、成败判定）在 net-connector。

## 结构

```
           ┌──────────── 接收方 ────────────┐
 Expect  Poll  Background  Group  Interact  Relay
           └───────┬────────────────────────┘
                waiter（唯一匹配循环）
                   │ member × N（每成员：用例组、规则、扫描进度）
                lease（唯一接收槽，ErrBusy）
                   │
 transport ─► readLoop ─► inbox(256 KiB 预读) ─► pending（原始输入与终端文本视图）
     ▲            │
     │            └─► rxFilter ─┐
     │                           ├─► redact.Duplex ─► record.Transcript (log / cast)
 Send* ─────────────► txFilter ─┘
 事件 ─► slog.MultiHandler(注入 Logger, jsonl) + Observer
```

| 文件 | 职责 |
|---|---|
| `session.go` | 构造、Close、读泵、输入规范化、脱敏与录像 |
| `inbox.go`、`lease.go` | 读泵→接收方交接；接收槽与待处理输入 |
| `wait.go` | 等待循环、成员轮询、超时预算与静默确认 |
| `member.go` | 单个会话的用例分组、匹配进度、次数上限、事件分派与输出收集 |
| `expect.go`、`background.go`、`group.go`、`interact*.go`、`relay.go` | 各接收方 |
| `write.go` | 发送族、截止时间中断、退役 |
| `event.go`、`lifecycle.go` | 事件、错误分类、统计、保活与结束原因 |
| `charset.go`、`output.go` | 跨块字符集转换与交互输出脱敏 |
| `internal/scan` | 增量匹配：字面量与行局部正则断点续扫、Glob 翻译、All |
| `internal/redact` | 跨块密钥与行规则、隐藏匹配文本后的脱敏、双向录像顺序 |
| `internal/vt` | 待处理输入、终端序列解析、文本与原始字节的消费位置映射 |
| `record` | 录像配置（参数 > 环境 > 默认）、文件布局、三种格式、按天清理 |

## 匹配

每次扫描按组：Before → 用例 → WithRules → After。第一个有匹配的组胜出；组内取最早开始的匹配，声明顺序破平（`WithMatchOrder(Declaration)` 取首个声明）。匹配消费到其结尾后运行处理器；`Continue` 重置相对计时器，`ContinueKeepTimer` 不重置。二者对应 Tcl 的 `exp_continue` 与 `exp_continue -continue_timer`；便捷包装 `Then`/`ReplyLineThenContinue` 用前者，`ThenKeepTimer` 用后者。

`Exchange(ctx, line, cases)` 先取租约，再 `SendLine`，相对计时器从发送后开始。租约冲突返回 `ErrBusy`，发送量为零。`Exchange` 总是收集 `Result.Output`，也可在 Expect、Poll、Background、Group 中用 `WithOutput` 收集。输出按消费顺序累积，流式回退处理器单独接收其消费的字节。`Case.Omit` 保留匹配前文和 `Result.Match`，只从 `Output` 排除匹配文本。`WithOutputLimit(n)` 最多保留 n 字节，消费越界的匹配后返回 `ErrOutputLimit`，该匹配的处理器不会运行。逐接口“先初始化再配置”可用会话 Before 规则应答 `[Y/N]`，每个接口一次 `Exchange`。

增量：缓冲只追加时，字面量从上次末尾回退 `len-1` 处续扫；可证明不跨行、不锚定文本开头的正则从最后一行行首续扫；其余正则全量扫描，可用 `WithSearchWindow(n)` 限定尾部窗口。所有正则（含 Glob 与忽略大小写字面量）先做必需字面量预筛：顶层串接上每个匹配都包含的最长字面量（忽略大小写时只取折叠集全在 ASCII 内的字符，跳过 U+FFFD），增量查找；不在缓冲中则不运行正则。任何消费或规则切换都重置进度。

`NoConsume` 的游标属于单个用例。每次预览后从该匹配的末尾继续，实际消费会重置所有游标。带行首或单词边界断言的正则按原窗口查找下一处匹配，以免在预览末尾产生假的起始断言。重复预览共享只读前文，消费、裁剪和终端改写后丢弃该快照。

每个成员按组连续存放选中用例的状态，保留原始声明下标。处理器调用 `SetRules` 后，同一批剩余输入在下一次扫描时使用新规则。处理器执行时间计入空闲预算。继续匹配前先检查空闲计时器，期间已排队的输入或结束信号优先处理。

不完整的尾部 UTF-8 在更多字节或 EOF 到来前不参与正则搜索，仍占用搜索窗口的字节数。正则断言以窗口开头为文本起点。`Line` 要求匹配从待处理输入的开头、CR 或 LF 之后开始，截短窗口不能把半行变成整行。

## 设备交互管线

输入从传输进入读泵，依次应用奇偶位和 NUL 处理、跨块字符集解码，然后分别送往脱敏录像和 inbox。接收租约持有者维护待处理输入。`WithTerminalFilter` 从原始输入生成文本视图，剥离控制序列并执行退格和光标左移，擦除已扫描文本后重新扫描。文本匹配消费到最后一个匹配字符对应的源字节，留在它后面的控制序列可交给 Interact 或 Relay。两者消费原始字节时同步推进文本视图，跨租约保留控制序列的解析状态。操作员终端和 `Route.Output` 经过脱敏。

读泵每次使用一个 32 KiB 缓冲块。未启用字符集转换时，读泵把已填充的前缀交给 inbox，只向剩余空间继续读取。inbox 合并同一块里相邻的片段，避免对端逐字节发送时逐次复制和分配。启用字符集转换时，解码器为输出提供独立存储。

接收方把数据复制到待处理输入后，只回收完整的原始读取块。部分块的尾部可能仍由读泵使用。每个会话最多暂存 8 个完整块，共 256 KiB，释放接收租约时清空空闲块。读泵和接收方之间没有跨会话共享的缓冲池。

缓冲上限按原始待处理字节计数。消费前缀时推进游标，追加数据需要空间时再整理剩余字节。发送时，录像保存脱敏后的 UTF-8，传输接收设备字符集编码后的字节。

解码器只在仍有后续输入且报告源字节不足时保留尾部。遇到解码错误，读泵先交出成功解码的前缀，再报告错误。若传输同时报告独立的读取错误，调用方可用 `errors.Is` 检查两种原因。

Interact 和 Relay 对远端输入先尝试文本用例，再处理显式 `FullBuffer`，最后在正常结束时处理 `EOF` 或 `Default`。事件用例的 `Before` 是仍待处理的输入。Relay 在调用处理器之前转发这段前文，前面已经转发的部分不会重复发送。即使 EOF 处理器返回 `Continue`，本次转发仍结束。

回显同步在获得写入权、完成编码和录像、设置截止时间并检查取消之后清理旧输入。普通命令使用 KMP 前缀表增量匹配，仅允许在字符之间插入 CR、LF 和 NUL。命令本身包含这些字节、无效 UTF-8 或替换字符时，沿用正则匹配。响应的搜索窗口只在同步完成后生效。

命令同步分三道防线：`WithEcho` 在发送前丢弃陈旧输入，并以本行回显作为锚点（`WithEchoWait(d)` 最多等 d，等不到就不再依赖回显、直接继续匹配，失败退化为延迟，用于回显形态尚未在实机确认的平台）；`Case.Settle` 只在最后一行匹配提示符，静默一段时间才确认；`WithOutput`/`Omit`/`WithOutputLimit` 收集命令输出，排除分页与提示符，并限制大小。`Drain` 用于空闲时清空输入。

## 生命周期与排障

`Done` 和 `Err` 报告输入结束、主动关闭或会话作废中最先发生的原因。`Stats` 供连接池判断空闲时长。`WithKeepalive` 只在空闲且没有接收方时发送，保留原有待处理输入。接收方在保活期间按自己的 context 等待租约。Debug 记录匹配、发送以及可选的脱敏扫描轨迹（`WithMatchTrace`）。Info 记录会话打开、关闭汇总和等待失败诊断。Warn 记录写失败作废以及 Close 后 Read 迟迟未返回。后台处理器 panic 时，Error 日志记录堆栈。录像可用 `expecttest.Replay` 回放成脚本化对端，供离线回归使用。

## 录像

收发两端分别识别密钥、重叠区间与行规则。`redact.Duplex` 按进入录像器的顺序保存每段的方向和原始长度。只要较早的提示符仍在等待换行或密钥后缀，后面的应答也会暂存。识别完成后依次写入 log 和 cast，关闭时冲刷两个方向的尾部。时间戳反映写入录像器的时刻，不能用来精确测量交互延迟。

待判断数据最多保留 128 KiB 或 256 个连续同向片段。超过任一上限时，先保守遮蔽最早方向尚未确定的内容及其可能的续段。这可能额外遮蔽普通文本。即使启用了 `Required`，也要等字节完成脱敏后才同步写入存储。

`<Dir>/<YYYY-MM-DD>/<label>_<HHMMSS>_<session>.{log,cast,jsonl}` 使用 0700 目录和 0600 文件权限。新建 Recorder 时删除超过 `MaxAge` 的日期目录。单文件到 `MaxSizeMB` 写截断标记后停止。普通录像在 64 KiB 缓冲写满、首笔待写超过 1 秒或 `Close` 时刷新。单一格式写入失败时，Recorder 告警并停用该格式。`Required` 使用同步写入，构造期间遇到录像错误会退回传输所有权，运行期间遇到录像错误会退役会话。

自定义存储负责保留策略。`OpenSinkContext` 的工厂和 `ContextSink` 都应响应 context 取消。`SinkTimeout` 默认 5 秒，分别约束每个格式的单次打开、写入和关闭。写入与刷新对调用方施加回压，等待其他写入和依次处理多个格式可能累加耗时。会话 `Close` 会中断正在进行的写入，最终刷新与关闭各自使用独立的截止时间。`OpenSink` 的目标自行管理 I/O 时延。

| 变量 | 默认 |
|---|---|
| `EXPECT_RECORD` | `on` |
| `EXPECT_RECORD_DIR` | `~/.local/share/gatework/expect` |
| `EXPECT_RECORD_FORMATS` | `log,cast` |
| `EXPECT_RECORD_MAX_SIZE` | `100`（MB） |
| `EXPECT_RECORD_MAX_AGE` | `720h` |
| `EXPECT_RECORD_REQUIRED` | `off` |

## 运维用法

- 收集大输出：`Exchange` 的 `Result.Output` 已含分页前后的全部文本；或 `WithStreamingFallback` 把未匹配输出分块交出，配合 `WithSearchWindow(4<<10)` 保持提示符检测线性。
- 设备卡住：`WithIdleTimeout` 区分“慢”和“停”。
- 静默设备：`Timeout()` 用例发送回车并 `Continue`（处理器获得新预算）。
- 配置密文：`RedactPattern(regexp.MustCompile(`cipher (\S+)`))` 只遮蔽子匹配。
- 人工接管：`InteractTerminal(ctx, os.Stdin, os.Stdout)`，Control-] 退出；输入用例可做宏。
- HA 双机/多控制台：`Group.Expect` 轮询公平，`Case.Sessions` 绑定成员。
