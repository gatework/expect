# CLAUDE.md

@AGENTS.md

## Commands

```bash
make check                                   # full gate (GOWORK=off)
go test -race -shuffle=on -count=1 ./...     # tests
go test -run 'TestSession_Expect' -count=1 . # one test
go run ./examples/dialogue                   # runnable dialogue
```

The Makefile's `fuzz` target runs `FuzzEchoChunks`, `FuzzFindChunks` and `FuzzLastLineStart` (internal/scan), `FuzzFilterChunks` and `FuzzDuplex` (internal/redact), `FuzzSessionChunks` and `FuzzCharsetChunks` (root), and `FuzzFilterChunks` (internal/vt). Register new fuzz targets there.

## Map

- `session.go` owns session construction, shutdown and redaction. `tap.go` supplies the optional redacted stream to applications. `read.go` runs the read pump. `inbox.go` passes bytes to the receiver holding the single lease in `lease.go`.
- `wait.go` and `member.go` implement the matching engine (`waiter`, `member`, `entry`, `budget`). `member_result.go` collects output and builds match results. `expect.go` implements Expect/Poll. `background.go`, `group.go`, `interact*.go` and `relay.go` are receivers on top of it.
- `interact.go` coordinates peer output and operator input. `interact_input.go` reads operator input and handles local macros.
- `write.go` serialized sends, deadlines, `WriteError`; `event.go` events, slog, error classes.
- `spawn/` runs local PTY/ConPTY processes. `expecttest/` provides scripted peers. Applications own storage, formats and retention.
