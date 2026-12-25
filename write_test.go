package expect_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gatework/expect"
	"github.com/gatework/expect/record"
)

// breakConn is a transport that records break requests.
type breakConn struct {
	net.Conn
	breaks chan time.Duration
}

func (c *breakConn) Break(_ context.Context, d time.Duration) error {
	c.breaks <- d
	return nil
}

func TestSession_SendBreak(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	if err := s.SendBreak(t.Context(), time.Second); !errors.Is(err, expect.ErrBreakUnsupported) || !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("plain transport: %v", err)
	}
	local, remote := net.Pipe()
	t.Cleanup(func() { _ = remote.Close() })
	bc := &breakConn{Conn: local, breaks: make(chan time.Duration, 1)}
	bs, err := expect.NewSession(bc, expect.WithoutRecording())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bs.Close() })
	if err := bs.SendBreak(t.Context(), 250*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if d := <-bc.breaks; d != 250*time.Millisecond {
		t.Fatalf("break %v", d)
	}
	_ = bs.Close()
	if err := bs.SendBreak(t.Context(), time.Second); !errors.Is(err, expect.ErrClosed) {
		t.Fatalf("after close: %v", err)
	}
}

func TestQueuedSendHonorsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, peer := pipe(t)
		first := make(chan error, 1)
		go func() { _, err := s.Send(t.Context(), "first"); first <- err }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if n, err := s.Send(ctx, "second"); n != 0 || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("queued send = %d, %v", n, err)
		}
		peer.hear("first")
		if err := <-first; err != nil {
			t.Fatal(err)
		}
	})
}

func TestSession_EmptySend(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		start := time.Now()
		if n, err := s.Send(t.Context(), ""); err != nil || n != 0 || !time.Now().Equal(start) {
			t.Fatalf("empty send returned %d, %v after %v", n, err, time.Since(start))
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := s.Send(ctx, ""); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled empty send: %v", err)
		}
		go p.hear("\n")
		if n, err := s.SendLine(t.Context(), ""); err != nil || n != 1 {
			t.Fatalf("empty line returned %d, %v", n, err)
		}
	})
}

func TestSession_SendNull(t *testing.T) {
	t.Parallel()
	s, p := pipe(t)
	for _, n := range []int{0, 1025} {
		if _, err := s.SendNull(t.Context(), n); err == nil {
			t.Fatalf("count %d accepted", n)
		}
	}
	go func() { _, _ = s.SendNull(t.Context(), 3) }()
	p.hear("\x00\x00\x00")
}

func TestSession_SendSlow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		if _, err := s.SendSlow(t.Context(), "x", 0, time.Second); err == nil {
			t.Fatal("zero chunk accepted")
		}
		if _, err := s.SendPaced(t.Context(), "x", nil); err == nil {
			t.Fatal("nil pacer accepted")
		}
		done := make(chan time.Duration, 1)
		go func() {
			start := time.Now()
			_, _ = s.SendSlow(t.Context(), "abcde", 2, 100*time.Millisecond)
			done <- time.Since(start)
		}()
		p.hear("abcde")
		if d := <-done; d != 200*time.Millisecond {
			t.Fatalf("took %v, want two 100ms pauses", d)
		}
	})
}

func TestSession_SendPacedCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		ctx, cancel := context.WithCancel(t.Context())
		errc := make(chan error, 1)
		go func() {
			_, err := s.SendPaced(ctx, "ab", func(off int) time.Duration { return time.Duration(off) * time.Hour })
			errc <- err
		}()
		p.hear("a")
		synctest.Wait()
		cancel()
		var we *expect.WriteError
		if err := <-errc; !errors.As(err, &we) || we.Written != 1 || !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		if _, err := s.Send(t.Context(), "x"); !errors.Is(err, expect.ErrClosed) {
			t.Fatalf("session still open after a partial write: %v", err)
		}
	})
}

// sizeConn is a transport that records window changes.
type sizeConn struct {
	net.Conn
	sizes chan [2]int
}

func (c *sizeConn) SetSize(rows, cols int) error {
	c.sizes <- [2]int{rows, cols}
	return nil
}

func TestSession_Resize(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	if err := s.Resize(24, 80); !errors.Is(err, expect.ErrResizeUnsupported) || !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("plain transport: %v", err)
	}
	c := record.DefaultConfig()
	c.Dir = t.TempDir()
	rec, err := record.New(c)
	if err != nil {
		t.Fatal(err)
	}
	local, remote := net.Pipe()
	t.Cleanup(func() { _ = remote.Close() })
	sc := &sizeConn{Conn: local, sizes: make(chan [2]int, 1)}
	rs, err := expect.NewSession(sc, expect.WithRecorder(rec))
	if err != nil {
		t.Fatal(err)
	}
	if err := rs.Resize(0, 80); !errors.As(err, new(*expect.ConfigError)) {
		t.Fatalf("zero rows: %v", err)
	}
	if err := rs.Resize(40, 132); err != nil {
		t.Fatal(err)
	}
	if got := <-sc.sizes; got != [2]int{40, 132} {
		t.Fatalf("size %v", got)
	}
	paths := rs.Transcript()
	_ = rs.Close()
	for _, path := range paths {
		if !strings.HasSuffix(path, ".cast") {
			continue
		}
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		cast, err := record.ReadCast(f)
		_ = f.Close()
		if err != nil || len(cast.Frames) != 1 || cast.Frames[0].Kind != record.FrameResize || cast.Frames[0].Data != "132x40" {
			t.Fatalf("cast %+v, %v", cast, err)
		}
	}
}

type chunkWriter struct {
	*chunkConn
	writes []string
	failAt int
}

func (c *chunkWriter) Write(p []byte) (int, error) {
	c.writes = append(c.writes, string(p))
	if len(c.writes) == c.failAt {
		return len(p), io.ErrUnexpectedEOF
	}
	return len(p), nil
}

type cancelingDeadlineConn struct {
	*chunkWriter
	cancel context.CancelFunc
}

func (c *cancelingDeadlineConn) SetWriteDeadline(d time.Time) error {
	if !d.IsZero() && c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	return nil
}

func TestSession_CancellationBeforeWriteAdmission(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := &cancelingDeadlineConn{chunkWriter: &chunkWriter{chunkConn: newChunkConn(nil)}, cancel: cancel}
	s, err := expect.NewSession(c, expect.WithoutRecording())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if n, err := s.Send(ctx, "canceled"); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("send returned %d, %v", n, err)
	}
	if n, err := s.Send(t.Context(), "next"); n != 4 || err != nil || !slices.Equal(c.writes, []string{"next"}) {
		t.Fatalf("next send returned %d, %v after writes %v", n, err, c.writes)
	}
}

func TestSession_SendSlowChunks(t *testing.T) {
	t.Parallel()
	c := &chunkWriter{chunkConn: newChunkConn(nil)}
	s, err := expect.NewSession(c, expect.WithoutRecording())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	n, err := s.SendSlow(t.Context(), "abcdefg", 3, 0)
	if n != 7 || err != nil || !slices.Equal(c.writes, []string{"abc", "def", "g"}) {
		t.Fatalf("writes %q, n=%d, err=%v", c.writes, n, err)
	}
}

func TestSession_PacedWritten(t *testing.T) {
	t.Parallel()
	c := &chunkWriter{chunkConn: newChunkConn(nil), failAt: 2}
	s, err := expect.NewSession(c, expect.WithoutRecording())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	n, err := s.SendPaced(t.Context(), "abc", func(int) time.Duration { return 0 })
	we, ok := errors.AsType[*expect.WriteError](err)
	if !ok || we.Written != 2 || n != 2 || s.Stats().Sent != 2 || !errors.Is(s.Err(), we) || len(c.writes) != 2 {
		t.Fatalf("n=%d err=%v stats=%+v writes=%d", n, err, s.Stats(), len(c.writes))
	}
}

func TestSession_SendAndRecordingFailure(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		cancel  bool
		written int
		want    error
	}{
		{name: "before admission", cancel: true, want: context.Canceled},
		{name: "partial write", written: 1, want: io.ErrUnexpectedEOF},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			sink := &recordFailureSink{err: errors.New("recording unavailable")}
			c := &chunkWriter{chunkConn: newChunkConn(nil), failAt: 1}
			s, err := expect.NewSession(c, expect.WithRecorder(requiredRecorder(t, record.FormatJSONL, sink)))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sink.fail.Store(true)
			n, err := s.SendPaced(ctx, "ab", func(int) time.Duration {
				if tt.cancel {
					cancel()
				}
				return 0
			})
			if n != tt.written || !errors.Is(err, tt.want) || !errors.Is(err, sink.err) {
				t.Errorf("SendPaced returned %d, %v, want %d and both failures", n, err, tt.written)
			}
			write, admitted := errors.AsType[*expect.WriteError](err)
			if admitted != (tt.written > 0) || admitted && write.Written != n {
				t.Errorf("unexpected write error %v", write)
			}
			if _, err := s.Send(t.Context(), "next"); !errors.Is(err, expect.ErrClosed) {
				t.Fatalf("session still usable after failed recording: %v", err)
			}
		})
	}
}

func TestSession_CloseInterruptsPacing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, p := pipe(t)
		result := make(chan error, 1)
		go func() { _, err := s.SendSlow(t.Context(), "ab", 1, time.Hour); result <- err }()
		p.hear("a")
		synctest.Wait()
		start := time.Now()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		err := <-result
		we, ok := errors.AsType[*expect.WriteError](err)
		if !ok || we.Written != 1 || !errors.Is(err, expect.ErrClosed) || time.Since(start) != 0 {
			t.Fatalf("after %v: %v", time.Since(start), err)
		}
	})
}

// closeOnlyConn forces cancellation to close the transport. The read
// pump observes the close while the writer is still being interrupted.
type closeOnlyConn struct{ io.ReadWriteCloser }

func (c closeOnlyConn) Close() error {
	err := c.ReadWriteCloser.Close()
	time.Sleep(time.Millisecond)
	return err
}

func TestSession_CanceledWriteEndCause(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		local, remote := net.Pipe()
		defer remote.Close()
		s, err := expect.NewSession(closeOnlyConn{local}, expect.WithoutRecording())
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { _, err := s.Send(ctx, "ab"); result <- err }()
		if _, err := io.ReadFull(remote, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		cancel()
		err = <-result
		write, ok := errors.AsType[*expect.WriteError](err)
		if !ok || write.Written != 1 || !errors.Is(err, context.Canceled) || !errors.Is(s.Err(), write) {
			t.Fatalf("send = %v, session end = %v", err, s.Err())
		}
	})
}

// rejectedInterrupt accepts the initial deadline but rejects an attempt
// to bring it forward to interrupt a blocked write.
type rejectedInterrupt struct {
	net.Conn
	err error
}

func (c rejectedInterrupt) SetWriteDeadline(d time.Time) error {
	if !d.IsZero() && d.Before(time.Now()) {
		return c.err
	}
	return c.Conn.SetWriteDeadline(d)
}

func TestSession_FailedDeadlineInterrupt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		local, remote := net.Pipe()
		defer remote.Close()
		c := rejectedInterrupt{Conn: local, err: errors.New("cannot interrupt using a deadline")}
		s, err := expect.NewSession(c, expect.WithoutRecording(), expect.WithWriteTimeout(0))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			_, err := s.Send(ctx, "ab")
			result <- err
		}()
		// The first byte has reached the peer, the second is still blocked.
		if _, err := io.ReadFull(remote, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		cancel()
		synctest.Wait()
		select {
		case err := <-result:
			we, ok := errors.AsType[*expect.WriteError](err)
			if !ok || we.Written != 1 || !errors.Is(err, context.Canceled) || !errors.Is(err, c.err) {
				t.Fatalf("interrupted send: %v", err)
			}
		default:
			t.Fatal("write stayed blocked after cancellation")
		}
		if _, err := s.Send(t.Context(), "next"); !errors.Is(err, expect.ErrClosed) {
			t.Fatalf("session still usable after failed write: %v", err)
		}
	})
}

// racingWrite returns success while the cancellation callback is still in
// the transport. release models the callback acquiring the transport lock.
type racingWrite struct {
	*chunkConn
	cancel           context.CancelFunc
	entered, release chan struct{}
	fallback         bool
}

func (c *racingWrite) Write(p []byte) (int, error) {
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
		<-c.entered
	}
	return len(p), nil
}

func (c *racingWrite) SetWriteDeadline(d time.Time) error {
	if c.fallback {
		return errors.ErrUnsupported
	}
	if !d.IsZero() && d.Before(time.Now()) {
		close(c.entered)
		<-c.release
	}
	return nil
}

func (c *racingWrite) Close() error {
	if c.fallback {
		c.once.Do(func() { close(c.entered); <-c.release; close(c.closed) })
		return nil
	}
	return c.chunkConn.Close()
}

func TestSession_SendJoinsInterrupt(t *testing.T) {
	t.Parallel()
	for _, fallback := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := &racingWrite{chunkConn: newChunkConn(nil), cancel: cancel, entered: make(chan struct{}), release: make(chan struct{}), fallback: fallback}
			s, err := expect.NewSession(c, expect.WithoutRecording())
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			result := make(chan error, 1)
			go func() { _, err := s.Send(ctx, "a"); result <- err }()
			<-c.entered
			synctest.Wait()
			select {
			case <-result:
				close(c.release)
				t.Fatal("send returned while the cancellation callback still owned the transport")
			default:
			}
			close(c.release)
			err = <-result
			if fallback {
				if we, ok := errors.AsType[*expect.WriteError](err); !ok || we.Written != 1 {
					t.Fatalf("closed transport: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			} else if _, err := s.Send(t.Context(), "b"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSession_PacerAbortsPartialWrite(t *testing.T) {
	t.Parallel()
	for _, kind := range []expect.CallbackFailure{expect.CallbackPanicked, expect.CallbackExited} {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			s, p := pipe(t)
			done := make(chan any, 1)
			go func() {
				defer func() { done <- recover() }()
				_, _ = s.SendPaced(t.Context(), "abc", func(off int) time.Duration {
					if off == 0 {
						return 0
					}
					if kind == expect.CallbackExited {
						runtime.Goexit()
					}
					panic("pacer failed")
				})
			}()
			p.hear("a")
			if v := <-done; (kind == expect.CallbackPanicked) != (v == "pacer failed") {
				t.Fatalf("recovered %v", v)
			}
			write, ok := errors.AsType[*expect.WriteError](s.Err())
			if !ok || write.Written != 1 || s.Stats().Sent != 1 {
				t.Fatalf("session error=%v sent=%d", s.Err(), s.Stats().Sent)
			}
			if cause, ok := errors.AsType[*expect.CallbackError](write); !ok || cause.Kind != kind {
				t.Fatalf("cause %v", cause)
			}
			if _, err := s.Send(t.Context(), "again"); !errors.Is(err, expect.ErrClosed) {
				t.Fatalf("send after failure: %v", err)
			}
		})
	}
}
