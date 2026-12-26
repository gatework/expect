package expect

import (
	"bytes"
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
