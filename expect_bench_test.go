package expect_test

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/gatework/expect"
)

// BenchmarkSession_PollCases measures preparing and scanning a fresh set
// of cases over the same input, without timing the transport or read pump.
func BenchmarkSession_PollCases(b *testing.B) {
	for _, count := range []int{1, 32} {
		b.Run(fmt.Sprintf("cases=%d", count), func(b *testing.B) {
			conn := newChunkConn([]byte("ready#"))
			conn.eof = true
			s, err := expect.NewSession(conn)
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			<-s.Done()
			cases := make([]expect.Case, count)
			for i := range count - 1 {
				cases[i].Pattern = expect.Literal(fmt.Sprintf("question %d", i))
			}
			cases[count-1] = expect.Case{Pattern: expect.Literal("ready#"), NoConsume: true}
			b.ReportAllocs()
			for b.Loop() {
				r, err := s.Poll(b.Context(), cases)
				if err != nil || r.CaseIndex != count-1 {
					b.Fatalf("Poll returned case %d, %v", r.CaseIndex, err)
				}
			}
		})
	}
}

// BenchmarkSession_PollRules reuses a call's rule set over a queued
// prompt. Only per-wait state needs to be rebuilt for each poll.
func BenchmarkSession_PollRules(b *testing.B) {
	conn := newChunkConn([]byte("ready#"))
	conn.eof = true
	s, err := expect.NewSession(conn)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	<-s.Done()
	rules := make([]expect.Case, 32)
	for i := range rules {
		rules[i] = lit("question", fmt.Sprintf("question %d", i))
	}
	rules[len(rules)-1] = expect.Case{Pattern: expect.Literal("ready#"), NoConsume: true}
	opt := expect.WithRules(rules...)
	b.ReportAllocs()
	for b.Loop() {
		r, err := s.Poll(b.Context(), nil, opt)
		if err != nil || r.RuleIndex != len(rules)-1 {
			b.Fatalf("Poll returned rule %d, %v", r.RuleIndex, err)
		}
	}
}

// BenchmarkSession_PollOutput collects a queued 128 KiB response,
// including the cost of a new session and the returning match.
func BenchmarkSession_PollOutput(b *testing.B) {
	body := []byte(strings.Repeat("x", (128<<10)-1) + "#")
	cases := []expect.Case{lit("prompt", "#")}
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		conn := newChunkConn(body)
		conn.eof = true
		s, err := expect.NewSession(conn)
		if err != nil {
			b.Fatal(err)
		}
		<-s.Done()
		r, err := s.Poll(b.Context(), cases, expect.WithOutput())
		if closeErr := s.Close(); closeErr != nil {
			b.Fatal(closeErr)
		}
		if err != nil || len(r.Output) != len(body) || r.Match != "#" {
			b.Fatalf("collected %d bytes, err %v", len(r.Output), err)
		}
	}
}

// BenchmarkSession_ExchangeEcho measures one full command on an open
// session. Each response contains both the echo and the final prompt.
func BenchmarkSession_ExchangeEcho(b *testing.B) {
	const line = "display interface GigabitEthernet0/0/1"
	for _, tt := range []struct{ name, echo string }{
		{name: "plain", echo: line},
		{name: "wrapped", echo: "display interface Gigabit\r\nEthernet0/0/1"},
	} {
		b.Run(tt.name, func(b *testing.B) {
			s, p := pipe(b)
			reply := []byte(tt.echo + "\r\nup\r\nrouter#")
			done := make(chan struct{})
			go func() {
				defer close(done)
				buf := make([]byte, len(line)+1)
				for {
					if _, err := io.ReadFull(p.conn, buf); err != nil {
						return
					}
					if _, err := p.conn.Write(reply); err != nil {
						return
					}
				}
			}()
			defer func() { _ = s.Close(); <-done }()
			cases := []expect.Case{lit("prompt", "router#")}
			b.ReportAllocs()
			for b.Loop() {
				r, err := s.Exchange(b.Context(), line, cases, expect.WithEcho())
				if err != nil || r.Output != "\r\nup\r\nrouter#" {
					b.Fatalf("Exchange: %q, %v", r.Output, err)
				}
			}
		})
	}
}

// BenchmarkSession_PreviewPendingLimit previews a short prefix with a
// large response already queued after it.
func BenchmarkSession_PreviewPendingLimit(b *testing.B) {
	conn := newChunkConn([]byte("a!b!" + strings.Repeat("x", 128<<10)))
	conn.eof = true
	s, err := expect.NewSession(conn)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	<-s.Done()
	c := expect.Case{Pattern: expect.Literal("!"), NoConsume: true}
	c.Handler = func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
		if r.End == 4 {
			return expect.Return, nil
		}
		return expect.Continue, nil
	}
	cases := []expect.Case{c}
	limit := expect.WithPendingLimit(4)
	b.ReportAllocs()
	for b.Loop() {
		if r, err := s.Poll(b.Context(), cases, limit); err != nil || r.Before != "a!b" {
			b.Fatalf("preview: %v, %v", r, err)
		}
	}
}

// BenchmarkSession_PreviewBatch exercises many callbacks over one snapshot.
// A preview leaves the growing prefix available as Result.Before.
func BenchmarkSession_PreviewBatch(b *testing.B) {
	body := []byte(strings.Repeat("abc!", 4096))
	conn := newChunkConn(body)
	conn.eof = true
	s, err := expect.NewSession(conn)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	<-s.Done()
	var seen int
	c := expect.Case{Pattern: expect.Literal("!"), NoConsume: true}
	c.Handler = func(_ context.Context, _ *expect.Session, r expect.Result) (expect.Action, error) {
		seen++
		if r.End == len(body) {
			return expect.Return, nil
		}
		return expect.Continue, nil
	}
	cases := []expect.Case{c}
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		seen = 0
		if _, err := s.Poll(b.Context(), cases); err != nil || seen != 4096 {
			b.Fatalf("previews=%d err=%v", seen, err)
		}
	}
}
