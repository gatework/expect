package scan

import (
	"regexp"
	"strings"
	"testing"
)

// Compare every prefix against the original echo expression, including
// splits inside a rune, overlapping candidates and arbitrary peer bytes.
func FuzzEchoChunks(f *testing.F) {
	f.Add("show", []byte("old sh\r\now\r\n#"))
	f.Add("aaab", []byte("aaa\na\x00ab"))
	f.Add("端口", []byte("端\r\n口"))
	f.Add("端口", []byte("\xe7\r\xab\xaf口端口"))
	f.Add("a.b", []byte("axb a.\nb"))
	f.Fuzz(func(t *testing.T, line string, buf []byte) {
		if len(line) > 64 || len(buf) > 256 {
			return
		}
		m, ok := Echo(line)
		if !ok {
			return
		}
		var parts []string
		for _, r := range line {
			parts = append(parts, regexp.QuoteMeta(string(r)))
		}
		re := regexp.MustCompile(strings.Join(parts, `[\r\n\x00]*`))
		var st State
		for end := 1; end <= len(buf); end++ {
			got, found := m.Find(buf[:end], &st, Limits{})
			want := re.FindIndex(buf[:end])
			if found != (want != nil) || found && (got.Start != want[0] || got.End != want[1]) {
				t.Fatalf("end %d: got %+v, %v, want %v", end, got, found, want)
			}
			if found {
				break
			}
		}
	})
}
