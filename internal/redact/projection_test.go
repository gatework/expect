package redact

import (
	"bytes"
	"regexp"
	"testing"
)

func TestFilter_SkipKeepsVisibleTail(t *testing.T) {
	t.Parallel()
	for _, suffix := range []string{"", "xy"} {
		f := filter(t, "abc")
		got := string(f.Append([]byte("a"))) + string(f.Skip([]byte("<P>")))
		src := filter(t, "abc", "axy")
		f.Sync(src)
		got += string(f.Append([]byte(suffix))) + string(f.Finish())
		if got != Mask {
			t.Fatalf("suffix %q yielded %q", suffix, got)
		}
	}
}

func TestFilter_SkipBoundsJoinedLines(t *testing.T) {
	t.Parallel()
	f := New("")
	f.AddRule(regexp.MustCompile(`^field (\w+)$`))
	chunk := bytes.Repeat([]byte{'x'}, maxLine/4)
	var out bytes.Buffer
	for range 64 {
		out.Write(f.Append(chunk))
		out.Write(f.Skip([]byte("\n")))
		if len(f.held) >= maxLine || len(f.projection.visible.held) >= maxLine {
			t.Fatal("retained an overlong line")
		}
	}
	out.Write(f.Append([]byte("\nfield value\n")))
	out.Write(f.Finish())
	if got := out.String(); got != "******\nfield ******\n" {
		t.Fatalf("unexpected output length %d", len(got))
	}
}

func TestFilter_SkipLargeMatch(t *testing.T) {
	t.Parallel()
	f := filter(t, "abc")
	var out bytes.Buffer
	out.Write(f.Append([]byte("a")))
	out.Write(f.Skip(bytes.Repeat([]byte{'x'}, 32*maxLine)))
	if cap(f.held) > 4*maxLine {
		t.Fatalf("kept a %d-byte buffer after a withheld match", cap(f.held))
	}
	out.Write(f.Append([]byte("bc")))
	out.Write(f.Finish())
	if got := out.String(); got != Mask {
		t.Fatalf("lost joined secret, got %q", got)
	}
}
