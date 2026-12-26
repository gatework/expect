package expect_test

import (
	"errors"
	"regexp"
	"testing"

	"github.com/gatework/expect"
)

func TestPattern_FoldTwice(t *testing.T) {
	t.Parallel()
	// Stacked repetitions are valid in POSIX mode only. Folding
	// recompiles under Go syntax and must preserve any failure.
	p, err := expect.FromRegexp(regexp.MustCompilePOSIX("ba**"))
	if err != nil {
		t.Fatal(err)
	}
	folded := p.Fold()
	if !errors.Is(folded.Fold().ValidateText(), expect.ErrInvalidPattern) {
		t.Fatal("lost Fold error")
	}
	s, peer := pipe(t)
	peer.say("HELLO!")
	both := expect.All(expect.MustCompile("hello"), expect.Literal("!"))
	r, err := s.Expect(t.Context(), []expect.Case{{Pattern: both.Fold().Fold()}})
	if err != nil || r.Match != "HELLO!" {
		t.Fatalf("folded all: %q, %v", r.Match, err)
	}
}
