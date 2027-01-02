package scan

import (
	"bytes"
	"testing"
)

func TestLastLineStart(t *testing.T) {
	t.Parallel()
	// Check every possible break position across multiple scan blocks,
	// including malformed UTF-8 and a CR immediately followed by LF.
	data := bytes.Repeat([]byte{0xff}, 1025)
	for _, sep := range []string{"\n", "\r", "\r\n", "\n\r"} {
		for i := range data {
			buf := data[:i]
			if got := LastLineStart(buf); got != 0 {
				t.Fatalf("found a line break in %d ordinary bytes", i)
			}
			n := copy(data[i:], sep)
			if got, want := LastLineStart(data), i+n; got != want {
				t.Fatalf("break %q at %d: got %d, want %d", sep, i, got, want)
			}
			for j := range n {
				data[i+j] = 0xff
			}
		}
	}
}

// FuzzLastLineStart checks both a single scan and the incremental
// calculation used when a settling prompt spans two reads.
func FuzzLastLineStart(f *testing.F) {
	f.Add([]byte("old#\rworking\r\nnew#"), uint16(13))
	f.Add(append([]byte("\r"), bytes.Repeat([]byte{0xff}, 512)...), uint16(257))
	f.Add([]byte("router#"), uint16(0))
	f.Fuzz(func(t *testing.T, data []byte, split uint16) {
		n := int(split) % (len(data) + 1)
		start := LastLineStart(data[:n])
		if offset := LastLineStart(data[n:]); offset > 0 {
			start = n + offset
		}
		want := bytes.LastIndexAny(data, "\r\n") + 1
		if whole := LastLineStart(data); start != want || whole != want {
			t.Fatalf("split at %d: incremental %d, whole %d, want %d", n, start, whole, want)
		}
	})
}
