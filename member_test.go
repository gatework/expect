package expect

import (
	"bytes"
	"log/slog"
	"testing"
	"time"

	"github.com/gatework/expect/internal/vt"
)

func TestStreamMember_NoRetainedOutput(t *testing.T) {
	t.Parallel()
	const size = 32 << 10
	block := make([]byte, size)
	for _, opt := range []MatchOption{WithOutput(), WithOutputLimit(0), WithOutputLimit(16 * size)} {
		s := &Session{}
		o, err := s.matchOptions([]MatchOption{opt})
		if err != nil {
			t.Fatal(err)
		}
		m := newStreamMember(&lease{s: s, raw: true}, nil, o, true)
		for range 16 {
			s.pending.Append(block)
			s.rx = s.pending.Bytes(true)
			if _, err := m.collectOutput(size); err != nil {
				t.Fatal("limit reached before crossing match")
			}
			m.l.consume(size)
		}
		if m.out.Cap() != 0 {
			t.Fatalf("retained %d bytes of cumulative output", m.out.Cap())
		}
	}
}

func TestMember_SettleLastLine(t *testing.T) {
	t.Parallel()
	s := &Session{pending: vt.NewBuffer(true), in: newInbox()}
	s.o.bufferLimit = 1024
	m := newMember(&lease{s: s}, []Case{
		{Pattern: Literal("r1#"), Settle: time.Second},
		{Pattern: Literal("r2#"), Settle: time.Second},
	}, matchOptions{})
	check := func(chunk string, want int) {
		t.Helper()
		s.in.put([]byte(chunk), nil)
		m.l.pull()
		got := -1
		if e, _, ok := m.scanText(matchOptions{}); ok {
			got = e.index
		}
		if got != want {
			t.Fatalf("after %q, case %d for %q, want %d", chunk, got, s.rx, want)
		}
	}
	check("r1#\n", -1)
	check("r2", -1)
	check("#", 1)
	check("\ntext", -1)
	check("\b\b\b\b", -1) // an edit shortens the scanned prefix
	check("r1#", 0)
	m.l.consume(len(s.rx))
	m.reset()
	check("r2#", 1)
	check("\r", -1)
	check("r1#", 0)
	check("\r\nr2#", 1)
}

func TestMember_BoundedPreview(t *testing.T) {
	t.Parallel()
	s := &Session{log: slog.New(slog.DiscardHandler)}
	s.o.bufferLimit = 1 << 20
	s.rules.Store(&ruleSet{})
	s.pending.Append(append([]byte("a!b!"), make([]byte, 128<<10)...))
	s.rx = s.pending.Bytes(false)
	c := Case{Pattern: Literal("!"), NoConsume: true}
	o := matchOptions{pendingLimit: 4}
	m := newMember(&lease{s: s, held: true}, []Case{c}, o)
	for _, want := range []string{"a", "a!b"} {
		e, mt, ok := m.scanText(o)
		if !ok {
			t.Fatal("missing preview")
		}
		out := m.fire(t.Context(), e, mt)
		if out.err != nil || out.r.Before != want || m.preview.Len() > o.pendingLimit {
			t.Fatalf("preview retained %d bytes for a %d-byte limit, err %v", m.preview.Len(), o.pendingLimit, out.err)
		}
	}
}

// BenchmarkMember_SettleUnterminatedLine scans a long line in small
// increments, without timing the read pump or a quiet interval.
func BenchmarkMember_SettleUnterminatedLine(b *testing.B) {
	data := bytes.Repeat([]byte("x"), 256<<10)
	s := &Session{}
	s.rules.Store(&ruleSet{})
	cases := []Case{{Pattern: Literal("r1#"), Settle: time.Second}}
	m := newMember(&lease{s: s}, cases, matchOptions{})
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		m.reset()
		for n := 256; n <= len(data); n += 256 {
			s.rx = data[:n]
			if _, _, ok := m.scanText(matchOptions{}); ok {
				b.Fatal("unexpected prompt")
			}
		}
	}
}

// BenchmarkMember_PreviewGrowth observes one more match per input chunk.
// A continued preview still needs the full preceding text.
func BenchmarkMember_PreviewGrowth(b *testing.B) {
	data := bytes.Repeat([]byte("x!"), 2048)
	s := &Session{log: slog.New(slog.DiscardHandler)}
	s.rules.Store(&ruleSet{})
	s.o.bufferLimit = 1 << 20
	c := Case{Pattern: Literal("!"), NoConsume: true}
	m := newMember(&lease{s: s, held: true}, []Case{c}, matchOptions{})
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		m.reset()
		for n := 2; n <= len(data); n += 2 {
			s.rx = data[:n]
			e, mt, ok := m.scanText(matchOptions{})
			if !ok {
				b.Fatal("missing preview")
			}
			if out := m.fire(b.Context(), e, mt); out.err != nil || len(out.r.Before) != n-1 {
				b.Fatal("unexpected preview")
			}
		}
	}
}
