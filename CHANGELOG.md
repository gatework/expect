# Changelog

All notable changes are recorded here, following Keep a Changelog.

## [Unreleased]

## [0.12.4] - 2027-01-02

- Treat both CR and LF as line boundaries for Settle prompts. A background pause freezes the remaining quiet period. New input restarts it on resume.
- Give an expired idle timer priority when both wait timers are due. An optional echo wait can no longer accept a buffered response after an idle timeout.
- Extend the NoConsume snapshot across reads without recopying earlier input. WithPendingLimit bounds the snapshot even when the same read includes a much larger response.
- Limit each Interact and Relay output slice to the bytes being written. A writer cannot reslice it into withheld matches or pending input.
- Preserve operator read failures delivered with the final macro or escape. Interact reports input close panics and Goexit as CallbackError while preserving earlier errors.

## [0.12.3] - 2027-01-01

- Let optional echo matching hand the last response to the caller's cases at clean EOF. Preserve terminal read failures, including unexpected EOF and wrapped timeouts.
- Preserve previews of retained matches when streaming unmatched input or editing a terminal suffix. Erasing and redrawing a match makes it eligible again.
- Deliver a clean EOF only once per member in a wait. Continuing after EOF lets a Group wait for its remaining members. A fully exhausted wait returns EOF.
- Preserve ErrClosed alongside handler errors when closing a session interrupts a callback. A failed reply keeps its own write error.
- Flush the redacted Relay tail when a handler panics or calls Goexit. Keep both callback and output errors without retrying writes.
- Share the relative and idle deadlines across command echo and response matching in Exchange. An optional echo wait now respects idle timeouts.
- Defer prompt confirmation when the trailing UTF-8 character is incomplete.
- Enforce WithPendingLimit before Relay and Interact handle input events or discard unmatched bytes. An accepted prefix can still leave later input pending.
- Reuse the filtered text buffer when a color sequence arrives after a large plain response.

## [0.12.2] - 2027-01-01

- Honor the last echo option in Exchange. A required echo after an optional one now fails with ErrNoEcho when the device only returns a prompt.
- Avoid a second buffer and offset map for plain terminal output. Preserve raw bytes and source offsets when a later chunk edits the line.

## [0.12.1] - 2026-12-27

- Adopt go-standards v1.4.0 module metadata and architecture checks. Terminal behavior and public APIs remain unchanged.

## [0.12.0] - 2026-12-26

- `WithPendingLimit` bounds the raw input prefix per wait. Echo and response
  matching enforce it independently. Oversized input stays available without
  being copied into the error result.
- Default JSON and YAML encoding omits device text, captures and wrapped
  causes. Use explicit application fields when exporting selected data.
  Structured logs use metadata summaries.
- An exhausted `Poll` still returns `ErrTimeout`. It now emits a successful
  `PollMiss` event and increments `Stats.PollMisses` instead of failures.
  Output overflow and pending input have distinct error classes.
- Recheck cancellation and reply ownership before sending a break. Handle
  transport control and close faults through the session lifecycle.
- Protect sensitive exchanges across fragmented echoes, interruption and
  recording callbacks. Review [the session contracts](docs/contracts.md).

## [0.11.0] - 2026-12-26

- Set the module baseline to Go 1.27.0 and test with the latest Go 1.27 patch release.

## [0.10.2] - 2026-12-26

- Handle panics and `runtime.Goexit` in transport reads, writes, write deadline changes and close calls. Report `CallbackError` without exposing the panic value. Repeated closes return the same result.
- Retire the session after a failed write and count only bytes confirmed by the transport. If a write calls `runtime.Goexit`, the calling goroutine still exits. Inspect `Session.Err()` and `Session.Stats()` from another goroutine.
- Omit byte totals from the closing log of sessions that used redaction.

## [0.10.1] - 2026-12-26

- Recheck pending input at the write boundary, including paced sends and expired handler contexts.
- Isolate observer failures, preserve session cleanup and keep secret write lengths out of events.

## [0.10.0] - 2026-12-25

### Added

- `WithEmptyInput()` checks pending input immediately before an `Exchange`
  writes to the transport. It returns `ErrPendingInput` and retains that
  input, including when echo synchronization is enabled.
- The option also protects handler replies sent through `Send` or
  `SendLine` on the matched session with the callback context. A refused
  reply preserves the initial command's `Result.Sent` and `Result.Written`.

## [0.9.0] - 2026-12-25

### Breaking changes

- Applications own recording. Removed `record`, `WithRecorder`,
  `WithoutRecording`, `WithWindow`, `Session.Transcript` and the cast
  replay helpers. Sessions ignore `EXPECT_RECORD*` and perform no
  transcript file I/O. See the [migration notes](docs/adr/0002-application-recording.md).

### Added

- `WithTap` delivers redacted bytes in conversation order. `WithRedaction`
  installs literal secrets and line rules before the first read.
- `WithKeepaliveReplies()` preserves all input after an idle send, including
  asynchronous notifications and prompt echoes.
- `make stress` exercises concurrent sessions, loopback TCP and in-memory replay. Native
  macOS and Windows CI jobs gate the source archive.

### Fixed

- Invalid character set implementations fail before transport I/O or
  cannot send partial commands. Sparse decoded output releases oversized
  backing arrays. Interrupted terminal sequences resume at the next escape.
- Closing a group member cancels an active handler on another member.
  Pause and Resume report ErrClosed after a background wait finishes.
- Interact and Relay finalize redacted output after handler errors without
  retrying failed writes. Final Relay writes use the route's callback guard.
- Borrowed regular expressions retain capture offsets, POSIX and Longest
  semantics across greedy previews on the supported Go versions.
- Windows children use the pseudo console even when the parent redirects
  standard streams. Console resizing checks handle lifetime during shutdown.
- Session setup now precedes child execution.
  Unix Console coordinates Start, TTY and Close, and terminal controls
  keep the descriptor alive during each operation.
- Keepalive preserves input queued during write preparation, including
  notices exceeding the pending buffer limit.
- Incomplete lines at a read failure receive conservative redaction in
  tap output, scan traces, Interact and Relay.
- Relay retains possible earlier matches of All in a sliding window.
  Go expressions compiled by expect keep assertion context across greedy
  previews. Optional POSIX repeats no longer defeat the prefilter.
  Repeated Fold calls preserve compilation errors.
- Invalid transport counts fail the operation. An impossible write count
  retires the session and preserves the count from earlier chunks.
  Repeated empty reads stop with io.ErrNoProgress. Interact rejects
  FullBuffer for operator input before taking ownership.
- Interact masks an incomplete line of operator echo when a macro or the
  peer ends the interaction before a redaction rule can see its suffix.
- Unix cooked callbacks have exclusive use of terminal input, including
  handlers installed through session rules. InteractTerminal preserves
  the borrowed file's original blocking mode and keeps the file alive.
  Child processes no longer inherit the duplicate terminal descriptor.
- When a handler returns an error, the wait reports the unconsumed input
  in `Result.Before` and retains the output already collected.
- Drain returns matched text and collected output for rules, and counts
  the tail discarded at quiet or EOF against WithOutputLimit.
- A Poll timeout handler can continue matching the original snapshot.
  Poll dispatches its timeout only once.
- Group and Relay stop waiting for a keepalive when an earlier member
  closes during admission. Group also checks for closed members before
  matching another member in the next round.
- Options copy their slice arguments at creation, so callers can reuse
  those slices without changing subsequent sessions or waits.

### Changed

- Session rules are published as a single immutable snapshot. Reusing a
  `WithRules` option no longer copies its cases on every wait.
- Settle cases share an incremental search for the last line. WithOutput
  builds the returned string without copying the collected response again.

## [0.8.0] - 2026-12-25

### Added

- Applications can use `record.Config.OpenSinkContext` to provide a
  `record.ContextSink` for cancellable transcript I/O. `Recorder.OpenContext`
  accepts a caller context. `record.Config.SinkTimeout` sets a deadline per
  operation, and session shutdown interrupts active sink writes.

### Fixed

- Echo synchronization discards stale replies at write admission and respects
  cancellation while queued. A short response search window cannot hide the echo.
- Continuing `NoConsume` cases see successive non-overlapping matches in one
  batch. Relay withholds each match and respects sliding window assertions.
  `Line` honors required trailing spaces, tabs and NULs.
- Background waits return independent captures and keep the pending tail on
  panic or Goexit. A previously observed EOF cannot reset the idle timer.
- A pacer that exits abnormally after a partial write retires the session.
- Transport and forwarding errors hide private messages while preserving
  their causes. When a receiver returns mid-line, forwarding masks text that
  could be captured once the rest of the line arrives.
- Text transcripts preserve standalone carriage returns on close and when
  switching direction.
- Interact reports failures closing operator input. On Unix,
  InteractTerminal preserves terminal restoration failures alongside
  handler errors and skips cooked callbacks if restoring the terminal fails.
- `Poll` scans one snapshot of queued input and honors cancellation between
  matches. A busy stream no longer starves background pause requests.
- Group membership changes honor cancellation while the group is waiting
  to lease its initial sessions. Interact and Relay share timeout handling
  with ordinary waits. Closing a Relay source cancels its case handler.
- Required transcript errors retire an active session, including JSONL
  event errors. A recorder failure during session opening leaves the
  caller's transport open.
- Streaming redaction masks overlapping secret prefixes at EOF and
  conservatively masks overlong lines when line rules are enabled. Match
  traces protect fragments whose line context is unavailable.
- Interact honors configured search windows and match order. Folded line
  and prefix matching account for Unicode case folds of different widths.
- Interact shows pending output on takeover and preserves unmatched
  overflow with output forwarding disabled. Interact and Relay protect
  incomplete secret fragments at the start of forwarded output.
- With terminal filtering enabled, Interact and Relay forward the original
  unconsumed bytes. Later text matches continue parsing control sequences
  split across the handoff. The pending limit counts control bytes too.
- `WithOutputLimit(n)` caps `Result.Output` at n bytes. The crossing
  match is consumed and its handler is skipped.
- Redacted transcripts keep prompts and replies in order across partial
  lines and split secrets. Bounded lookahead masks undecided bytes when
  one side stays silent. Recorded conversations can be replayed with a
  different secret.
- `WithCharset` preserves a valid decoded prefix, reports decoder errors
  and grows the output buffer even when the first character needs more room.
- Idle deadlines are checked between callbacks. Input queued during a
  callback takes priority over an idle timeout.
- Interact and Relay dispatch `FullBuffer`, `EOF` and `Default` cases for
  peer output. Relay forwards the pending tail once before the handler.
  Rule changes take effect on the next scan of the same batch.
- Write cancellation preserves the accepted byte count in `Session.Err`
  when the transport must close to interrupt the write. A failed send's
  completion event precedes the close event when it retires the session.

### Performance

- Ordinary command echoes use incremental matching across wrapped lines.
  Repeated previews share an immutable snapshot of the pending input.
- Interact and Relay enforce output limits without retaining a cumulative
  copy of all matched output during long-running sessions.
- GB18030 receive decoding avoids copying input and decoded output through
  intermediate buffers.
- Consuming a short match advances a cursor through pending input. The
  unread suffix is compacted when an append needs space.
- Each member stores its selected cases in a contiguous slice per rule
  group. Simple text matches avoid allocating submatch offsets.
- Required-literal checks resume on growing input. Line-local regular
  expressions skip earlier lines when the required text first appears.
- The read pump coalesces adjacent reads and reuses complete 32 KiB
  buffers within a single receive lease. Releasing the lease drops the
  spare buffers.

## [0.7.0] - 2026-12-03

- Applications can set `record.Config.OpenSink` to store redacted log,
  asciicast and JSONL streams in their own storage. Expect supplies the
  session ID, label, format and start time, and closes each stream.
  The application manages retention for its custom destination.

## [0.6.1] - 2026-12-02

- Concurrent background Pause and Resume calls now honor cancellation while waiting for ownership.
- Relay flushes pending redacted output when a returning case ends the routes.

## [0.6.0] - 2026-12-02

- `Exchange` returns the accepted byte count and write completion flag for the initial line, including when the device disconnects or the caller cancels the wait.

## [0.5.1] - 2026-12-02

- Receiver deadlines and cancellation now apply while waiting for a keepalive to release the receive lease.

## [0.4.2] - 2026-11-30

- Queued sends and break requests now honor cancellation while another writer owns the transport. Canceling a queued write leaves the active writer and session usable.

## [0.4.1] - 2026-11-30

### Fixed

- Interrupted and paced writes now report the full `WriteError.Written`
  count, retire the session after an admitted write fails, and join
  cancellation callbacks before another write can start. `Close` also
  interrupts pacing; `SendSlow` writes the requested chunks.
- Waits honor cancellation and relative timeouts even while input keeps
  arriving. Background matching restarts after foreground consumption,
  and line patterns respect the search window.
- Echo synchronization and keepalive exchanges bypass session rules.
  Keepalive preserves pending input and terminal state, skips active
  writers, and closes the session on write failure. Drain preserves input
  when a handler fails.
- Group callbacks are canceled when their matched session closes, leases
  are released after a callback panic, and live membership changes update
  the active wait and member list together.
- Interact redacts local echo across case boundaries and flushes pending
  redacted output on normal completion. Interact and Relay avoid forwarding
  the same bytes again after `NoConsume` matches.
- Required recording failures remain visible to subsequent operations,
  including failures from the JSONL event sink and transcript close.
- Closing a quiet Unix PTY interrupts its read. Windows processes accept
  explicit environments, including an empty environment.

### Performance

- Streaming fallback copies only the emitted prefix instead of the whole
  pending buffer. Streaming benchmarks cover multiple output sizes.

## [0.4.0] - 2026-11-24

### Added

- `WithEchoWait(d)` is `WithEcho` that waits at most d for the echo and,
  when it does not come, matches the cases without it instead of failing
  at the relative timeout. Input pending before the send is still
  discarded. A device whose echo is not recognized, such as a long command
  it redraws, then costs a delay of d rather than a failed command, so echo
  synchronization can be enabled for platforms not yet verified.

### Performance

- The classic prompt glob, `*` followed by plain text (`*#`,
  `*router>`), finds its match with `bytes.LastIndex` instead of running
  the regular expression over the whole buffer: 1.2 MB of output, 19 ms to
  0.5 ms. It is fuzzed against the regular expression.

## [0.3.0] - 2026-11-24

### Added

- `WithTerminalFilter`: waits match the text a line-oriented reader sees.
  Control sequences (colors, cursor and erase commands, titles) are
  removed, and backspace and cursor-left erase the pending characters
  before them, as pagers and long-command redraws do. Transcripts,
  Interact and Relay keep the raw bytes.
- `Case.Settle` turns a case into a prompt: it matches only the final line
  of pending input and fires once no input has arrived for the Settle
  duration, so a prompt-like string in output cut at a chunk boundary
  (`description core#`, Huawei `#` separators) no longer ends a command
  early. End of input confirms at once; Poll does not wait.
- `WithEcho` synchronizes an Exchange on the echo of its line: input
  pending before the send and input arriving before the echo (late output,
  the prompt or echo of a timed-out command) is discarded instead of being
  taken as the new command's answer. A missing echo fails with
  `ErrNoEcho`. The echo stage reports discarded bytes as an `OpEcho` event.
- `Session.Drain` discards input until the peer is quiet, bounded by the
  relative timer (`OpDrain` event).
- Session lifecycle: `Done` and `Err` report a dropped peer, Close or a
  retiring write without starting a wait; `Stats` (bytes, last activity,
  waits, failures, `Idle`) serves pools and troubleshooting;
  `WithKeepalive` keeps idle sessions past exec-timeout, discarding only
  the answer to the keepalive and making receivers wait rather than fail
  with `ErrBusy` while it runs.
- Logs for troubleshooting: Info lines when a session opens and closes
  (lifetime, cause, bytes, waits, failures, transcript paths), a Warn when
  the transport does not interrupt Read within 5 s of Close, an Error
  with the stack (not the value) when a Background handler panics, and
  `OpPoll`, `OpBackground` and `OpRelay` events.
- Failed waits log an Info line `expect: wait failed` with the cases waited
  for, the pending size, how long the peer was silent, the timeout and the
  transcript paths. `WithMatchTrace(n)` adds Tcl `exp_internal`-style
  Debug lines per scan and a tail of the last n pending bytes, redacted
  (a secret cut by the tail start stays masked) and quoted.
- Transcript replay: `record.ReadCast` parses cast transcripts and
  `expecttest.Replay` plays one as the peer, so a session recorded on a
  real device reproduces offline as a regression test. Output frames are
  said again, input frames checked, and recorded secrets (`expect.Mask`)
  match any text (`expecttest.HearMasked`); `WithReplaySpeed` plays the
  recorded pauses.
- `Session.Resize` and the optional `Resizer` transport capability (spawn
  terminals implement it) change the peer's window and record a cast `r`
  event; `InteractTerminal` forwards the operator's window size on entry
  and on every SIGWINCH.
- `WithCharset` for GB18030, GBK and Big5 devices: input is decoded to
  UTF-8 across chunk boundaries before recording, redaction and matching,
  so Chinese prompts match and transcripts are readable; sends are
  encoded, and text the charset cannot represent fails with
  `ErrUnencodable` before anything is written. Relay transcodes between
  sessions of different charsets.

### Fixed

- `Required` transcripts write through instead of buffering, so a
  recording failure fails the session at once again.

### Performance

- Case-insensitive prefilters find candidates with `bytes.IndexByte` on a
  byte that has no case, instead of comparing byte by byte: 30 folded
  rules over 1.2 MB, -83%. Session benchmarks now read from an in-memory
  transport, so they measure the engine rather than `net.Pipe`
  hand-offs.

## [0.2.0] - 2026-11-21

### Changed

- Recordings now default to `~/.local/share/gatework/expect`, the shared
  gatework data home (was `~/.local/expect`). `EXPECT_RECORD_DIR` still
  overrides it; move old recordings by hand if they are still needed.
- `Then` and `ReplyThenContinue` now continue with `Continue` and restart
  the relative timer, like Tcl's `exp_continue`; use `ThenKeepTimer` for
  the previous behavior (`exp_continue -continue_timer`).

### Added

- `Session.Exchange`: send a line and wait, taking the input first so a
  busy session sends nothing; it always collects `Result.Output`.
- `WithOutput`: `Result.Output` collects everything a wait consumed across
  continued cases (Expect, Poll, Background, Group); the returning case's
  `Before` and `Match` share its memory.
- `Case.Omit` keeps a match's text (pager, prompt) out of `Result.Output`;
  `WithOutputLimit(n)` collects like `WithOutput` and fails the wait with
  `ErrOutputLimit` once more than n bytes were collected.
- `ThenKeepTimer`, `ReplyLineThenContinue`.

### Fixed

- `NoConsume` cases now observe each candidate once as input grows.
- Relay retains partial matches for rules as well as route cases.
- Interact and Relay apply secrets registered during an active session to
  subsequent output.

### Performance

- Regular expressions, globs and case-folded literals are prefiltered by
  a literal every match must contain, searched incrementally: a glob
  prompt such as `*router#` no longer rescans the whole buffer per chunk
  (scan benchmark 2.2 s → 47 µs per 100 KB built in 2000 chunks).
- Consumed input is dropped in place instead of copying the rest; input
  chunks are appended with one growth; unfiltered input is copied with
  one `bytes.Clone`; event attributes are built only when debug logging
  is enabled.
- Transcript files are written through a 64 KiB buffer, flushed within
  one second, when full and at Close, instead of one system call per
  chunk; the log and cast writers reuse their buffers and encode JSON by
  hand (recorded large output: −27% time, −85% allocations). A crash now
  loses at most about one second of transcript.

## [0.1.0] - 2026-11-20

### Added

- First release: a reimplementation of go-expect's behavior on one receive
  lease and one matching engine ([ADR 0001](docs/adr/0001-expect-rewrite.md)).
- Session transcripts on by default (`record`): log, asciicast v2 and jsonl
  under `~/.local/expect`, configured by options or `EXPECT_RECORD_*`.
- Named cases, `RedactPattern`, `WithSearchWindow`, `ReplyLine`, `WithLabel`,
  `WithWindow`, `Session.Transcript`.
- `spawn` (Unix PTY, Windows ConPTY, `Console`) and `expecttest` scripted
  peers.
