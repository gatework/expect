package expect_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
)

func TestSession_DoneOnPeerClose(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	if s.Err() != nil {
		t.Fatalf("live session has Err %v", s.Err())
	}
	_, _ = io.WriteString(p.conn, "bye")
	_ = p.conn.Close()
	<-s.Done() // no wait was started
	if !errors.Is(s.Err(), io.EOF) {
		t.Fatalf("Err = %v, want io.EOF", s.Err())
	}
	r, err := s.Poll(t.Context(), []expect.Case{lit("bye", "bye")})
	if err != nil || r.Match != "bye" {
		t.Fatalf("pending input lost after Done: %q, %v", r.Match, err)
	}
	for range 2 {
		if _, err := s.Poll(t.Context(), nil); !errors.Is(err, io.EOF) {
			t.Fatalf("Poll after Done: %v", err)
		}
	}
}

func TestSession_ErrAfterCloseAndRetire(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	_ = s.Close()
	if !errors.Is(s.Err(), expect.ErrClosed) {
		t.Fatalf("Err after Close = %v", s.Err())
	}
	synctest.Test(t, func(t *testing.T) {
		w, _ := pipe(t, expect.WithWriteTimeout(time.Second))
		if _, err := w.Send(t.Context(), "nobody reads this"); err == nil {
			t.Fatal("send succeeded")
		}
		if _, ok := errors.AsType[*expect.WriteError](w.Err()); !ok {
			t.Fatalf("Err after a failed write = %v, want *WriteError", w.Err())
		}
	})
}

func TestSession_Stats(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	p.say("r1#")
	if _, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "#")}); err != nil {
		t.Fatal(err)
	}
	go p.hear("x\n")
	if _, err := s.SendLine(t.Context(), "x"); err != nil {
		t.Fatal(err)
	}
	_, _ = s.Poll(t.Context(), []expect.Case{lit("none", "none")})
	st := s.Stats()
	if st.Received != 3 || st.Sent != 2 || st.Waits != 2 || st.Failures != 0 || st.PollMisses != 1 || st.LastReceived.IsZero() || st.LastSent.IsZero() {
		t.Fatalf("stats %+v", st)
	}
	if idle := st.Idle(st.LastSent); idle != 0 {
		t.Fatalf("idle %v at the last send", idle)
	}
}

// TestKeepalive checks that an idle session is kept alive, the answer is
// discarded and input the caller has not read yet is kept.
func TestKeepalive(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithKeepalive(time.Minute))
		_, _ = io.WriteString(p.conn, "unread answer\r\nr1#")
		go func() {
			p.hear("\n")
			_, _ = io.WriteString(p.conn, "\r\nr1#")
		}()
		time.Sleep(time.Minute + time.Second)
		synctest.Wait()
		r, err := s.Poll(t.Context(), nil)
		if !errors.Is(err, expect.ErrTimeout) || r.Before != "unread answer\r\nr1#" {
			t.Fatalf("pending after keepalive %q, %v", r.Before, err)
		}
		if st := s.Stats(); st.Sent != 1 {
			t.Fatalf("keepalive sent %d bytes", st.Sent)
		}
	})
}

// stuckConn is a transport whose Close does not interrupt Read for a while.
type stuckConn struct {
	release chan struct{}
}

func (c *stuckConn) Read([]byte) (int, error)    { <-c.release; return 0, io.EOF }
func (c *stuckConn) Write(p []byte) (int, error) { return len(p), nil }
func (c *stuckConn) Close() error {
	go func() { time.Sleep(6 * time.Second); close(c.release) }()
	return nil
}

func TestSession_CloseWarnsStuckTransport(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var logs logSink
		s, err := expect.NewSession(&stuckConn{release: make(chan struct{})}, expect.WithLogger(slog.New(&logs)))
		if err != nil {
			t.Fatal(err)
		}
		_ = s.Close()
		level, attrs, ok := logs.find("expect: transport read did not return after close")
		if !ok || level != slog.LevelWarn || attrs["waited"].Duration() != 5*time.Second {
			t.Fatalf("no stuck-transport warning: %v %v %v", ok, level, attrs)
		}
	})
}

func TestSession_LifecycleLogs(t *testing.T) {
	t.Parallel()
	var logs logSink
	local, remote := net.Pipe()
	t.Cleanup(func() { _ = remote.Close() })
	s, err := expect.NewSession(local, expect.WithLogger(slog.New(&logs)), expect.WithTerminalFilter())
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = io.WriteString(remote, "r1#") }()
	if _, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "#")}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if level, attrs, ok := logs.find("expect: session opened"); !ok || level != slog.LevelInfo || !attrs["terminal_filter"].Bool() {
		t.Fatalf("opened: %v %v %v", ok, level, attrs)
	}
	level, attrs, ok := logs.find("expect: session closed")
	if !ok || level != slog.LevelInfo || attrs["cause"].String() != "closed" || attrs["bytes_in"].Int64() != 3 || attrs["waits"].Int64() != 1 {
		t.Fatalf("closed: %v %v %v", ok, level, attrs)
	}
}

func TestBackground_PanicLogsStack(t *testing.T) {
	t.Parallel()
	var logs logSink
	local, remote := net.Pipe()
	t.Cleanup(func() { _ = remote.Close() })
	s, err := expect.NewSession(local, expect.WithLogger(slog.New(&logs)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	b, err := s.StartBackground(t.Context(), []expect.Case{{Pattern: expect.Literal("x"), Handler: func(context.Context, *expect.Session, expect.Result) (expect.Action, error) {
		panic("device said s3cret")
	}}})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = io.WriteString(remote, "x") }()
	if _, err := b.Wait(t.Context()); !errors.As(err, new(*expect.CallbackError)) {
		t.Fatalf("got %v", err)
	}
	level, attrs, ok := logs.find("expect: background handler panicked")
	if !ok || level != slog.LevelError || !strings.Contains(attrs["stack"].String(), "TestBackground_PanicLogsStack") || strings.Contains(attrs["stack"].String(), "s3cret") {
		t.Fatalf("panic log: %v %v", ok, level)
	}
	logs.mu.Lock()
	defer logs.mu.Unlock()
	if !slices.ContainsFunc(logs.recs, func(r slog.Record) bool {
		found := false
		r.Attrs(func(a slog.Attr) bool {
			found = found || a.Key == "op" && a.Value.String() == "background"
			return true
		})
		return found
	}) {
		t.Fatal("no background event")
	}
}

// TestKeepalive_ReceiverWaits starts an Expect while a keepalive holds the
// input: it waits instead of failing with ErrBusy.
func TestKeepalive_ReceiverWaits(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithKeepalive(time.Minute))
		heard := make(chan struct{})
		go func() {
			p.hear("\n")
			close(heard)
			time.Sleep(100 * time.Millisecond) // the answer comes slowly
			_, _ = io.WriteString(p.conn, "\r\nr1#")
			time.Sleep(time.Second)
			_, _ = io.WriteString(p.conn, "late r1#")
		}()
		time.Sleep(time.Minute)
		<-heard
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		if _, err := s.Exchange(ctx, "must not send", []expect.Case{lit("prompt", "r1#")}); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 10*time.Millisecond {
			t.Fatalf("foreground deadline: %v, elapsed %v", err, time.Since(start))
		}
		r, err := s.Expect(t.Context(), []expect.Case{lit("prompt", "late r1#")})
		if err != nil || r.Match != "late r1#" {
			t.Fatalf("got %q, %v", r.Match, err)
		}
	})
}

func TestKeepalive_WriteFailureCloses(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, _ := pipe(t, expect.WithKeepalive(time.Minute), expect.WithWriteTimeout(time.Second))
		<-s.Done()
		if _, ok := errors.AsType[*expect.WriteError](s.Err()); !ok {
			t.Fatalf("Err=%v", s.Err())
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestKeepalive_PreservesPendingRules(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithKeepalive(time.Minute), expect.WithBefore(lit("notice", "NOTICE")), expect.WithTerminalFilter())
		_, _ = io.WriteString(p.conn, "NOTICE")
		go func() { p.hear("\n"); _, _ = io.WriteString(p.conn, "\b#") }()
		time.Sleep(time.Minute + time.Second)
		r, err := s.Poll(t.Context(), nil)
		if err != nil || r.Match != "NOTICE" {
			t.Fatalf("pending rule: %v %q", err, r.Match)
		}
	})
}

func TestKeepalive_DrainsLongReply(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithBufferLimit(3), expect.WithKeepalive(time.Minute), expect.WithTerminalFilter())
		_, _ = io.WriteString(p.conn, "old")
		synctest.Wait()
		p.hear("\n")
		for _, part := range []string{"1234", "\x1b[31m", "#"} {
			_, _ = io.WriteString(p.conn, part)
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(time.Second)
		r, err := s.Poll(t.Context(), []expect.Case{lit("prompt", "#")})
		if !errors.Is(err, expect.ErrTimeout) || r.Before != "old" {
			t.Fatalf("unexpected keepalive input: %q, %v", r.Buffer(), err)
		}
	})
}

func TestKeepalive_PreservesForegroundReply(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithKeepalive(time.Minute))
		time.Sleep(time.Minute)
		p.hear("\n")
		synctest.Wait()

		// Start a foreground write while the keepalive is still draining.
		sent := make(chan error, 1)
		go func() {
			_, err := s.SendLine(t.Context(), "cmd")
			sent <- err
		}()
		p.hear("cmd\n")
		p.say("answer")
		if err := <-sent; err != nil {
			t.Fatal(err)
		}
		r, err := s.Expect(t.Context(), []expect.Case{lit("reply", "answer")}, expect.WithTimeout(time.Second))
		if err != nil || r.Match != "answer" {
			t.Fatalf("foreground reply = %q, err = %v", r.Match, err)
		}
	})
}

func TestKeepalive_SkipsActiveWriter(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithKeepalive(time.Minute))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		sending := make(chan error, 1)
		go func() { _, err := s.SendSlow(ctx, "ab", 1, time.Hour); sending <- err }()
		p.hear("a")
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		start := time.Now()
		_, err := s.Poll(t.Context(), nil)
		if !errors.Is(err, expect.ErrTimeout) || time.Since(start) != 0 {
			t.Fatalf("poll after %v: %v", time.Since(start), err)
		}
		cancel()
		if err := <-sending; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

// preparingConn pauses the keepalive after it has reserved the writer
// but before it has written anything to the transport.
type preparingConn struct {
	net.Conn
	preparing chan struct{}
	resume    chan struct{}
}

func (c *preparingConn) SetWriteDeadline(d time.Time) error {
	if !d.IsZero() {
		close(c.preparing)
		<-c.resume
	}
	return c.Conn.SetWriteDeadline(d)
}

func TestKeepalive_PreservesInputDuringPreparation(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{32, 3} {
		synctest.Test(t, func(t *testing.T) {
			local, remote := net.Pipe()
			defer remote.Close()
			c := &preparingConn{local, make(chan struct{}), make(chan struct{})}
			s, err := expect.NewSession(c, expect.WithKeepalive(time.Minute), expect.WithBufferLimit(limit))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			<-c.preparing
			p := peer{t, remote}
			p.say("notice")
			synctest.Wait()
			close(c.resume)
			p.hear("\n")
			p.say("reply")
			time.Sleep(time.Second)
			want := expect.ErrTimeout
			if limit < len("notice") {
				want = expect.ErrBufferLimit
			}
			r, err := s.Poll(t.Context(), nil)
			if !errors.Is(err, want) || r.Before != "notice" {
				t.Fatalf("limit %d: pending %q, err %v, want notice and %v", limit, r.Before, err, want)
			}
			if _, err := s.Poll(t.Context(), []expect.Case{lit("read", "notice")}); err != nil {
				t.Fatal(err)
			}
			if r, err := s.Poll(t.Context(), nil); !errors.Is(err, expect.ErrTimeout) || r.Before != "" {
				t.Fatalf("keepalive leaked %q, err %v", r.Before, err)
			}
		})
	}
}

func TestKeepalive_PreserveReplies(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t, expect.WithKeepaliveReplies(), expect.WithKeepalive(time.Minute), expect.WithBufferLimit(8))
		p.hear("\n")
		const burst = "notice\r\nrouter#"
		p.say(burst)
		synctest.Wait()
		start := time.Now()
		r, err := s.Poll(t.Context(), nil)
		if !errors.Is(err, expect.ErrBufferLimit) || r.Before != burst || !time.Now().Equal(start) {
			t.Fatalf("poll after keepalive took %v, got %q and %v", time.Since(start), r.Before, err)
		}
		r, err = s.Poll(t.Context(), []expect.Case{lit("prompt", "router#")})
		if err != nil || r.Before != "notice\r\n" || r.Match != "router#" {
			t.Fatalf("notice %q, prompt %q, err %v", r.Before, r.Match, err)
		}
	})
}
