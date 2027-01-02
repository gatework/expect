package vt

import (
	"bytes"
	"testing"
)

func TestFilter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, buf, in, want string
		rewrote             bool
	}{
		{"plain", "", "show version\r\n", "show version\r\n", false},
		{"color prompt", "", "\x1b[1;32mrouter\x1b[0m#", "router#", false},
		{"erase line", "", "abc\x1b[K\r\n", "abc\r\n", false},
		{"osc title bel", "", "\x1b]0;router: ~\x07router#", "router#", false},
		{"osc title st", "", "\x1b]2;t\x1b\\ok", "ok", false},
		{"charset select", "", "\x1b(Bok", "ok", false},
		{"keypad mode", "", "\x1b=ok\x1b>", "ok", false},
		{"cisco pager erase", "line\n --More-- ", "\b\b\b\b\b\b\b\b\b\b          \b\b\b\b\b\b\b\b\b\bnext", "line\nnext", true},
		{"huawei pager erase", "  ---- More ----", "\x1b[16D                \x1b[16Dnext", "next", true},
		{"erase stops at line feed", "ab\n", "\b\b\bc", "ab\nc", false},
		{"cursor left without count", "ab", "\x1b[Dc", "ac", true},
		{"cursor position is not erase", "ab", "\x1b[1;5Hc", "abc", false},
		{"erase multibyte rune", "你好", "\b", "你", true},
		{"esc esc", "", "\x1b\x1b[0mok", "ok", false},
		{"interrupted CSI", "a\x1b[31", "\x1b[0mb", "ab", false},
		{"interrupted charset", "a\x1b(", "\x1b[0mb", "ab", false},
		{"cancelled title", "a\x1b]title", "\x18b", "ab", false},
		{"cancelled string", "a\x1bPbody\x1b", "\x1ab", "ab", false},
		{"interrupted cursor left", "ab\x1b[2", "\x1b[D!", "a!", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b := NewBuffer(true)
			b.Append([]byte(tt.buf))
			before := len(b.Bytes(false))
			rewrote := b.Append([]byte(tt.in)) < before
			got := b.Bytes(false)
			if string(got) != tt.want || rewrote != tt.rewrote {
				t.Fatalf("got %q rewrote %v, want %q %v", got, rewrote, tt.want, tt.rewrote)
			}
		})
	}
}

func TestBuffer_InterruptedEscapeHandoff(t *testing.T) {
	t.Parallel()
	for _, prefix := range []string{"peer\x1b[", "peer\x1b("} {
		b := NewBuffer(true)
		b.Append([]byte(prefix))
		b.Consume(len(prefix), true)
		const wire = "\x1b[32mready>\x1b[0m"
		for i := range len(wire) {
			b.Append([]byte(wire[i : i+1]))
		}
		if string(b.Bytes(true)) != wire || string(b.Bytes(false)) != "ready>" {
			t.Fatalf("raw %q, text %q", b.Bytes(true), b.Bytes(false))
		}
		b.Consume(len("ready>"), false)
		if string(b.Bytes(true)) != "\x1b[0m" || len(b.Bytes(false)) != 0 {
			t.Fatalf("unexpected remainder: raw %q, text %q", b.Bytes(true), b.Bytes(false))
		}
	}
}

// FuzzFilterChunks checks that splitting the input anywhere gives the same
// text as filtering it whole, and that no control byte the filter owns
// survives.
func FuzzFilterChunks(f *testing.F) {
	f.Add([]byte("\x1b[1;32mr1\x1b[0m# --More-- \b\b\b  \b\b\x1b]0;t\x07ok\x1b[3D"), uint8(3))
	f.Add([]byte("  ---- More ----\x1b[16D                \x1b[16Dx"), uint8(1))
	f.Fuzz(func(t *testing.T, data []byte, step uint8) {
		whole := NewBuffer(true)
		whole.Append(data)
		want := whole.Bytes(false)
		split := NewBuffer(true)
		n := int(step)%7 + 1
		for at := 0; at < len(data); at += n {
			split.Append(data[at:min(at+n, len(data))])
		}
		if got := split.Bytes(false); !bytes.Equal(got, want) {
			t.Fatalf("split %d: %q, whole %q", n, got, want)
		}
		if !bytes.Equal(split.Bytes(true), data) {
			t.Fatal("raw bytes changed")
		}
		if bytes.ContainsAny(want, "\x1b\b") {
			t.Fatalf("control byte left in %q", want)
		}
		if len(want) > 0 {
			at := 1 + int(step)%len(want)
			if last := split.Consume(at, false); last != want[at-1] || !bytes.Equal(split.Bytes(false), want[at:]) {
				t.Fatal("terminal consumption lost its position in the raw stream")
			}
		}
		if split.Len() > 0 {
			split.Consume(split.Len(), true)
		}
		if len(split.Bytes(false)) != 0 || split.Len() != 0 {
			t.Fatal("complete raw consumption left input pending")
		}
	})
}

func TestBufferPlainThenRedraw(t *testing.T) {
	t.Parallel()
	b := NewBuffer(true)
	b.Append([]byte("old\nport甲"))
	b.Consume(4, false)
	if len(b.text.data) != 0 || len(b.spans.v) != 0 {
		t.Fatal("plain input duplicated")
	}
	if b.Append([]byte("\b\x1b[32m乙#")) != len("port") || string(b.Bytes(false)) != "port乙#" {
		t.Fatalf("redraw: %q", b.Bytes(false))
	}
	if b.SourceLen(len("port乙"), false) != len("port甲\b\x1b[32m乙") {
		t.Fatal("lost source offsets after redraw")
	}
	b.Consume(len("port乙"), false)
	if string(b.Bytes(true)) != "#" {
		t.Fatal("lost raw suffix")
	}
	b.Consume(1, true)
	b.Append([]byte("next"))
	if b.split || string(b.Bytes(false)) != "next" {
		t.Fatal("plain view did not resume")
	}
}

func TestBufferLateColorReusesText(t *testing.T) {
	t.Parallel()
	chunk := bytes.Repeat([]byte("a"), 4096)
	for _, tail := range [][]string{{"\x1b[1mr1#"}, {"\x1b", "[1m", "r1#"}} {
		b := NewBuffer(true)
		for range 200 {
			b.Append(chunk)
		}
		for _, p := range tail {
			b.Append([]byte(p))
		}
		if got := b.Bytes(false); len(got) != 800<<10+3 || !bytes.HasSuffix(got, []byte("r1#")) {
			t.Fatal("incorrect colored prompt")
		}
		b.Consume(len(b.Bytes(false)), false)
		if cap(b.text.data) < 800<<10 || cap(b.text.data) > shrinkCap {
			t.Errorf("text capacity after late color: %d", cap(b.text.data))
		}
	}
}

func BenchmarkBufferLateColor(b *testing.B) {
	buf := NewBuffer(true)
	chunk := bytes.Repeat([]byte("a"), 4096)
	tail := []byte("\x1b[1mr1#")
	b.ReportAllocs()
	b.SetBytes(800 << 10)
	for b.Loop() {
		for range 200 {
			buf.Append(chunk)
		}
		buf.Append(tail)
		buf.Consume(len(buf.Bytes(false)), false)
	}
}

func TestBufferLateInvisibleReset(t *testing.T) {
	t.Parallel()
	b := NewBuffer(true)
	b.Append(bytes.Repeat([]byte("a"), shrinkCap))
	b.Append([]byte("\x1b[0m"))
	b.Consume(shrinkCap, false)
	if string(b.Bytes(true)) != "\x1b[0m" || len(b.Bytes(false)) != 0 || cap(b.text.data) != shrinkCap {
		t.Fatalf("pending raw %d, visible %d, capacity %d", b.Len(), len(b.Bytes(false)), cap(b.text.data))
	}
}
