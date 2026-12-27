package redact

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"regexp"
	"strings"
	"testing"
)

func filter(tb testing.TB, secrets ...string) *Filter {
	tb.Helper()
	f := New("")
	if err := f.AddSecrets(secrets...); err != nil {
		tb.Fatal(err)
	}
	return f
}

func stream(f *Filter, chunks ...string) string {
	var out []byte
	for _, c := range chunks {
		out = append(out, f.Append([]byte(c))...)
	}
	return string(append(out, f.Finish()...))
}

func TestFilter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		secrets []string
		chunks  []string
		want    string
	}{
		{"whole", []string{"s3cret"}, []string{"pw s3cret ok"}, "pw ****** ok"},
		{"split", []string{"s3cret"}, []string{"pw s3", "cr", "et ok"}, "pw ****** ok"},
		{"overlap merged", []string{"abc", "bcd"}, []string{"xab", "cdx"}, "x******x"},
		{"straddle", []string{"abc", "bcd"}, []string{"xabc", "x"}, "x******x"},
		{"prefix at end", []string{"s3cret"}, []string{"pw s3c"}, "pw ******"},
		{"full secret overlapping final prefix", []string{"abc", "cd"}, []string{"a", "bc"}, "******"},
		{"adjacent across writes", []string{"abc"}, []string{"ab", "ca", "bca", "bc", "x"}, "******x"},
		{"no secret", nil, []string{"plain"}, "plain"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := stream(filter(t, tt.secrets...), tt.chunks...); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFilter_Rule(t *testing.T) {
	t.Parallel()
	f := New("")
	f.AddRule(regexp.MustCompile(`password cipher (\S+)`))
	got := stream(f, " local-user admin password ci", "pher %^%#abc%^%#\n undo ok\n")
	if want := " local-user admin password cipher ******\n undo ok\n"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestFilter_RuleWithLiteralAcrossLines(t *testing.T) {
	t.Parallel()
	const input = "field value\nnext!"
	for i := range len(input) + 1 {
		f := filter(t, "e\nnext")
		f.AddRule(regexp.MustCompile(`^field (\w+)$`))
		if got := stream(f, input[:i], input[i:]); got != "field ******!" {
			t.Errorf("split %d: got %q", i, got)
		}
	}
}

func TestFilter_OverlongLineHasBoundedRetention(t *testing.T) {
	t.Parallel()
	f := New("")
	f.AddRule(regexp.MustCompile(`^field (\w+)$`))
	var out []byte
	for range 128 {
		out = append(out, f.Append(bytes.Repeat([]byte{'x'}, maxLine/8))...)
		if len(f.held) >= maxLine {
			t.Fatalf("held %d bytes", len(f.held))
		}
	}
	out = append(out, f.Append([]byte("\nfield value\n"))...)
	out = append(out, f.Finish()...)
	if got := string(out); got != "******\nfield ******\n" {
		t.Fatalf("overlong line was not masked, output bytes=%d", len(got))
	}
}

func TestFilter_RejectsEmpty(t *testing.T) {
	t.Parallel()
	if err := New("").AddSecrets(""); err == nil {
		t.Fatal("empty secret accepted")
	}
}

// FuzzFilterChunks checks that no split of the stream lets a secret
// through and that the split never changes the output.
func FuzzFilterChunks(f *testing.F) {
	f.Add([]byte("user admin pass s3cret\n"), uint8(3))
	f.Add([]byte("abcbcdab"), uint8(1))
	f.Add([]byte("field value\nnext!"), uint8(5))
	rule := regexp.MustCompile(`^field (\w+)$`)
	f.Fuzz(func(t *testing.T, data []byte, step uint8) {
		secrets := []string{"s3cret", "abc", "bcd", "e\nnext"}
		one, fl := filter(t, secrets...), filter(t, secrets...)
		if step%2 != 0 {
			one.AddRule(rule)
			fl.AddRule(rule)
		}
		whole := stream(one, string(data))
		var out []byte
		n := int(step)%5 + 1
		for i := 0; i < len(data); i += n {
			out = append(out, fl.Append(data[i:min(i+n, len(data))])...)
		}
		out = append(out, fl.Finish()...)
		if string(out) != whole {
			t.Fatalf("chunked %q, whole %q", out, whole)
		}
		for _, s := range secrets {
			if bytes.Contains(out, []byte(s)) {
				t.Fatalf("secret %q leaked in %q", s, out)
			}
		}
	})
}

func TestFilter_SyncKeepsHeld(t *testing.T) {
	t.Parallel()
	f := New("")
	if err := f.AddSecrets("abc"); err != nil {
		t.Fatal(err)
	}
	got := string(f.Append([]byte("key ab")))
	src := f.Clone()
	if err := src.AddSecrets("abd"); err != nil {
		t.Fatal(err)
	}
	f.Sync(src)
	got += string(f.Append([]byte("d\n"))) + string(f.Finish())
	if got != "key ******\n" {
		t.Fatalf("got %q", got)
	}
}

func TestFilter_FirstRuleMidLine(t *testing.T) {
	t.Parallel()
	rule := regexp.MustCompile(`^field (\w+)$`)
	for _, tt := range []struct {
		name, prefix, hidden, secret, suffix, want string
	}{
		{name: "pass through", prefix: "field ", suffix: "value\n", want: "field ******\n"},
		{name: "literal filter", prefix: "field ", secret: "abc", suffix: "value\n", want: "field ******\n"},
		{name: "retained newline", prefix: "field \n", secret: "\n!", suffix: "plain\n", want: "field \nplain\n"},
		{name: "held prefix", prefix: "field ", secret: "field !", suffix: "value\n", want: "field ******\n"},
		{name: "hidden newline", prefix: "field ", hidden: "\n", suffix: "value\n", want: "field ******\n"},
		{name: "complete line", prefix: "ok\n", suffix: "plain\n", want: "ok\nplain\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := New("")
			if tt.secret != "" {
				f = filter(t, tt.secret)
			}
			got := string(f.Append([]byte(tt.prefix))) + string(f.Skip([]byte(tt.hidden)))
			f.AddRule(rule)
			got += stream(f, tt.suffix, "field next\nok")
			if got != tt.want+"field ******\nok" {
				t.Fatalf("redacted lines = %q", got)
			}
		})
	}
}

// Keep byte-identical literal vectors in expect/internal/redact and netops/secret.
// Each module tests independently, without a cross-module dependency.
//
//go:embed testdata/literal.json
var literalVectors []byte

func TestLiteralVectors(t *testing.T) {
	t.Parallel()
	var vectors []struct {
		Input    string
		Patterns []string
		Want     string
	}
	if err := json.Unmarshal(literalVectors, &vectors); err != nil {
		t.Fatal(err)
	}
	for i, v := range vectors {

		want := strings.ReplaceAll(v.Want, "{}", Mask)
		for split := range len(v.Input) + 1 {
			if got := stream(filter(t, v.Patterns...), v.Input[:split], v.Input[split:]); got != want {
				t.Fatalf("vector %d, split %d: got %q, want %q", i, split, got, want)
			}
		}
	}
}
