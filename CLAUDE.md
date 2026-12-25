# CLAUDE.md

@AGENTS.md

## Commands

```bash
make check                                   # full gate (GOWORK=off)
go test -race -shuffle=on -count=1 ./...     # tests
go test -run 'TestSession_Expect' -count=1 . # one test
go run ./examples/dialogue                   # runnable dialogue with recording disabled
```

The Makefile's `fuzz` target runs `FuzzEchoChunks` and `FuzzFindChunks` (internal/scan), `FuzzFilterChunks` and `FuzzDuplex` (internal/redact), `FuzzSessionChunks` and `FuzzCharsetChunks` (root), and `FuzzFilterChunks` (internal/vt). Register new fuzz targets there.

## Map

- `session.go` lifecycle, read pump, redaction filters, transcript; `inbox.go` pump→receiver hand-off; `lease.go` the single receive slot.
- `wait.go` and `member.go` implement the matching engine (`waiter`, `member`, `entry`, `budget`). `expect.go` implements Expect/Poll. `background.go`, `group.go`, `interact*.go` and `relay.go` are receivers on top of it.
- `write.go` serialized sends, deadlines, `WriteError`; `event.go` events, slog, error classes.
- `record/` transcripts (log, cast, jsonl) and `EXPECT_RECORD_*` configuration; `spawn/` local PTY/ConPTY processes; `expecttest/` scripted peers.
