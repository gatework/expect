package expect

import "testing"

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
			if err := m.limitOutput(size, size, false); err != nil {
				t.Fatal("limit reached before crossing match")
			}
			m.take(size, size, false)
		}
		if cap(m.out) != 0 {
			t.Fatalf("retained %d bytes of cumulative output", cap(m.out))
		}
	}
}
