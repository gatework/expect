package expect_test

import (
	"math"
	"testing"
	"time"

	"github.com/gatework/expect"
)

func TestResult_Indices(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, before, match string
		pattern             expect.Pattern
	}{
		{name: "literal", before: "pre", match: "ok\x00", pattern: expect.Literal("ok\x00")},
		{name: "folded", before: "pre", match: "K#", pattern: expect.Literal("k#").Fold()},
		{name: "line", before: "pre\n", match: "ok \t", pattern: expect.Line("ok")},
		{name: "glob", match: "pre#x#", pattern: expect.Glob("*#")},
		{name: "all", before: "pre", match: "a-b", pattern: expect.All(expect.Literal("b"), expect.Literal("a"))},
		{name: "regexp", before: "pre", match: "ab", pattern: expect.MustCompile("(?P<first>a)()(x)?b")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for _, mode := range []string{"plain", "collected", "omitted"} {
				t.Run(mode, func(t *testing.T) {
					t.Parallel()
					s, p := pipe(t)
					p.say(tt.before + tt.match)
					c := expect.Case{Pattern: tt.pattern, Omit: mode == "omitted"}
					opts := []expect.MatchOption{expect.WithTimeout(time.Second)}
					if mode != "plain" {
						opts = append(opts, expect.WithOutput())
					}
					r, err := s.Expect(t.Context(), []expect.Case{c}, opts...)
					if err != nil || r.Before != tt.before || r.Match != tt.match {
						t.Fatalf("received %v, err=%v", r, err)
					}
					checkIndices(t, r, 0, len(tt.before), len(tt.before)+len(tt.match))
					checkIndices(t, r, -1, -1, -1)
					checkIndices(t, r, math.MaxInt, -1, -1)
					if tt.name == "regexp" {
						checkIndices(t, r, 1, 3, 4)
						checkIndices(t, r, 2, 4, 4)
						checkIndices(t, r, 3, -1, -1)
						if c, ok := r.Capture("first"); !ok || c.Text != "a" {
							t.Fatalf("named capture %v, matched=%t", c, ok)
						}
					} else {
						checkIndices(t, r, 1, -1, -1)
					}
				})
			}
		})
	}
}

func TestResult_NoIndicesForEvents(t *testing.T) {
	t.Parallel()
	s, _ := pipe(t)
	r, err := s.Poll(t.Context(), []expect.Case{{Pattern: expect.Timeout()}})
	if err != nil {
		t.Fatal(err)
	}
	checkIndices(t, r, 0, -1, -1)
}

func checkIndices(t *testing.T, r expect.Result, group, start, end int) {
	t.Helper()
	a, b, ok := r.Indices(group)
	if a != start || b != end || ok != (start >= 0) {
		t.Fatalf("group %d got [%d,%d) matched=%t, want [%d,%d)", group, a, b, ok, start, end)
	}
}
