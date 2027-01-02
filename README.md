# expect

Go 1.27+ stream engine for network devices and interactive peers.
Wait for prompts, answer questions and pass input between receivers
without losing buffered data or replaying writes.
It is the stream layer under [net-connector](https://github.com/gatework/net-connector).

```sh
go get github.com/gatework/expect
```

## Minimal use

```go
s, err := expect.NewSession(stream,
	expect.WithLineEnding("\r"),
	expect.WithLabel("10.0.0.1"),
	expect.WithRedaction([]string{password}),
)
if err != nil {
	return err
}
defer s.Close()

r, err := s.Expect(ctx, []expect.Case{
	{Name: "password", Pattern: expect.Literal("Password:"), Handler: expect.Then(expect.ReplyLine(password))},
	{Name: "prompt", Pattern: expect.MustCompile(`(?m)^(?P<host>[\w.-]+)#$`)},
}, expect.WithTimeout(30*time.Second))
```

See [example_test.go](example_test.go) (pager, background syslog watch,
interface resets, a device session) and `go run ./examples/dialogue`.

## Real device sessions

Devices print colors and cursor commands, wipe their pagers, cut output at
any byte, leave late messages behind a prompt and, on older Chinese
platforms, speak GB18030. A session for them usually combines:

```go
s, err := expect.NewSession(stream,
	expect.WithTerminalFilter(),                  // match the text a screen shows
	expect.WithCharset(simplifiedchinese.GB18030), // only for GB18030/GBK/Big5 devices
	expect.WithKeepalive(5*time.Minute),           // outlive the device's exec-timeout
)
prompt := expect.Case{Name: "prompt", Pattern: expect.Line("router#"), Omit: true,
	Settle: 100 * time.Millisecond} // a prompt-like string cut at a read is not the prompt
r, err := s.Exchange(ctx, "show version", []expect.Case{pager, prompt},
	expect.WithEchoWait(2*time.Second), // answers stay with their command
	expect.WithPendingLimit(1<<20),     // bound each pending echo or response prefix
	expect.WithOutputLimit(64<<20))     // r.Output: the command's output, pagers omitted
```

Use `WithEcho()` when the device reliably echoes commands. Echo synchronization
discards pending input at write admission, including late replies that arrived
while the command waited for another writer. `WithSearchWindow` limits response
matching only. Never pass a password as a command to be echoed.

The echo and response share the relative and idle timers. Choose a shorter
`WithEchoWait` than `WithTimeout` to leave time for the response. If the echo
wait consumes the entire relative timeout, the cases can still match a
response already in the buffer. At clean EOF, an optional echo wait hands
the remaining input to the response cases, including an explicit EOF case.
An idle timeout or an abnormal read failure ends the exchange.

If late input can invalidate a command, pass `expect.WithEmptyInput()`
to `Exchange`. At write admission, queued input takes precedence over
echo synchronization. The command stays unsent and the session keeps
the input for inspection. On `expect.ErrPendingInput`, inspect the
pending data before deciding how to proceed.

The same option protects replies in a wait such as `Expect` or `Exchange`.
Use the handler's context with `Send` or `SendLine` on the matched session.
The built-in `Reply` and `ReplyLine` helpers already do this. If a reply
is refused, check `Result.Sent` and `Result.Written` before taking action.
They still describe the original command.

When a wait fails, the logger reports the cases, pending size and time
since the last input. `WithMatchTrace(n)` adds a redacted tail.

A positive `WithPendingLimit(n)` tightens the session limit. It counts
decoded bytes before terminal filtering, including controls. It does not
change transport read-ahead. If the peer sends too much without a match,
`ErrBufferLimit` leaves the input in the session and omits the oversized
`Before` copy. Retire a session when synchronization is uncertain.
Use `WithOutputLimit` separately for cumulative output.

`Result` and `Capture` retain unredacted data in memory. Default JSON and
YAML encoding excludes that data and error causes. Log only metadata,
use non-sensitive labels, and explicitly select any exported fields.
`Poll` still returns `ErrTimeout` on a miss. Check `Event.PollMiss` or
`Stats.PollMisses` to distinguish it from a handler error.

## Application-owned recording

Sessions do not read recording settings, create files or manage retention.
`WithObserver` receives operation metadata. Applications that need a copy
of the conversation can supply `WithTap(t)` and implement two methods.

```go
type Tap interface {
	Received(p []byte) error
	Sent(p []byte) error
}
```

Install `WithRedaction(secrets, patterns...)` before the first read.
Use `Session.Redact` and `Session.RedactPattern` for additional rules.
The tap sees redacted input before terminal filtering, and outgoing text
before transport I/O. Use the send result for the actual byte count.

Tap calls run synchronously in conversation order. Copy any bytes you
need to retain, return promptly and avoid calling back into the session.
An error ends the session. Handle optional delivery failures in the tap
itself. `Session.Close` flushes the masked tail and leaves the tap open
for its owner. See the [migration notes](docs/adr/0002-application-recording.md).

## Keepalives and asynchronous input

By default keepalives are off. With `expect.WithKeepalive(interval)` the
session discards input after sending an idle line until 200 ms of quiet,
up to five seconds. A notice arriving then can look like a reply. Add
`expect.WithKeepaliveReplies()` to retain both notices and prompt echoes
for the next receiver. They count towards the usual buffer limit.

## Capabilities

| Task | API |
| --- | --- |
| Match | `Literal`, `Line`, `Compile`/`MustCompile`, `FromRegexp`, `Glob`, `All`, `Pattern.Fold`, `Case.Settle` |
| Command and answer | `Exchange`, `WithEcho`, `WithEchoWait`, `Drain`, `WithOutput`, `WithOutputLimit`, `Case.Omit`, `Then`/`ThenKeepTimer` |
| Device text | `WithTerminalFilter`, `WithCharset`, `WithRemoveNulls`, `WithStripParity` |
| Events | `EOF`, `Timeout`, `Default`, `FullBuffer` |
| Reuse rules | `WithBefore`, `WithAfter`, `WithRules`, `SetRules` |
| Bound a wait | `WithTimeout`, `WithIdleTimeout`, `Case.Limit`, `WithSearchWindow`, `WithPendingLimit` |
| Large output | `WithStreamingFallback`, `WithBufferLimit` |
| Send | `Send`, `SendLine`, `SendSlow`, `SendPaced`, `SendNull`, `SendBreak` |
| Observe | `WithLogger`, `WithObserver`, `WithMatchTrace`, `WithTap`, `WithRedaction`, `Session.Stats` |
| Lifecycle | `Session.Done`, `Session.Err`, `WithKeepalive`, `WithKeepaliveReplies`, `Session.Resize` |
| Hand over | `Interact`, `InteractTerminal` |
| Several sessions | `Group`, `Relay` |
| Asynchronous watch | `StartBackground` (`Pause`, `Resume`, `Stop`, `Wait`) |
| Local programs | `spawn.Start`, `spawn.NewConsole` |
| Tests | `expecttest.Pipe` scripted peers and `expecttest.HearMasked` for redacted inputs |

## Documentation

[design](docs/design.md) · [contracts](docs/contracts.md) · [MCP readiness](docs/mcp-readiness.md) · [quality review](docs/review.md) ·
[ADR 0001](docs/adr/0001-expect-rewrite.md) · [glossary](GLOSSARY.md) ·
[changelog](CHANGELOG.md)

## Tests

`make check` runs the shared gates plus Windows cross-compilation, FreeBSD
vet, bounded fuzzing, a benchmark smoke run and the example. `make stress`
repeats concurrency, replay and TCP tests with the race detector under
one and four logical CPUs. The TCP tests bind ephemeral ports on
`127.0.0.1` and need no external services. Set `STRESS_COUNT` to override
the default of 20 repetitions per CPU setting.

CI also defines native macOS and Windows jobs. Confirm the Windows job on
the candidate revision before relying on ConPTY. Scripted peers, local PTYs
and replay cover session behavior. See the [release checks](docs/review.md)
for the separate device acceptance criteria.
