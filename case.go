package expect

import (
	"context"
	"fmt"
	"time"
)

// Action tells a wait what to do after a handler returns.
type Action uint8

// Actions.
const (
	// Return completes the wait with the handler's Result. It is the zero
	// value and the action of a case without handler.
	Return Action = iota
	// Continue keeps waiting and restarts the relative timer, like Tcl's
	// exp_continue.
	Continue
	// ContinueKeepTimer keeps waiting without restarting the timer, like
	// exp_continue -continue_timer.
	ContinueKeepTimer
)

// Unlimited is a Case.Limit without bound.
const Unlimited = -1

// Handler runs after its case matched and its bytes were consumed, on the
// receiving goroutine and outside internal locks. It may Send on the
// session, but another receive on the same session fails with ErrBusy.
// ctx ends when the wait's context ends or the session closes.
type Handler func(ctx context.Context, s *Session, r Result) (Action, error)

// Case pairs a pattern with an optional handler (nil means Return).
type Case struct {
	// Name labels the case in results, events and transcripts. Operators
	// read it when reviewing a session ("password", "more", "confirm").
	Name    string
	Pattern Pattern
	Handler Handler
	// Limit bounds how often the case may match in one wait; exceeding it
	// fails the wait with CaseLimitError before consuming anything. Zero
	// means Unlimited for foreground text cases and 1 for rules and event
	// cases.
	Limit int
	// NoConsume previews a text match without consuming it. A Continue
	// resumes this case at the end of the preview, even if more matches
	// are already buffered. Other cases still see the full input.
	// Consuming input resets the preview position.
	NoConsume bool
	// Settle makes the case a prompt: it matches only text on the final
	// line of pending input, and fires only once no input has arrived for
	// Settle, so a prompt-like string ("router#", "<HUAWEI>") in output cut
	// at a chunk boundary does not end the wait early. New input restarts
	// the quiet period; the end of input confirms at once. Poll, Interact
	// and Relay do not wait for it. Typical values are 50 to 200 ms.
	Settle time.Duration
	// Omit keeps the matched text out of Result.Output (WithOutput); the
	// text before it is kept. Use it for pagers and prompts, whose text
	// is not part of a command's output. Result.Match still holds it.
	Omit bool
	// Sessions restricts a Group case to these members; empty means all.
	Sessions []*Session
}

// String describes the case without its pattern text.
func (c Case) String() string {
	if c.Name != "" {
		return "expect.Case(" + c.Name + ")"
	}
	return "expect.Case"
}

// GoString is String.
func (c Case) GoString() string { return c.String() }

func (c Case) validate(i int, rule bool) error {
	if err := c.Pattern.validate(); err != nil {
		return fmt.Errorf("case %d: %w", i, err)
	}
	if c.Limit < Unlimited {
		return configError("case limit", "negative")
	}
	if c.NoConsume && !c.Pattern.isText() {
		return configError("case", "NoConsume on an event pattern")
	}
	if c.Settle < 0 || c.Settle > 0 && !c.Pattern.isText() {
		return configError("case", "Settle needs a text pattern and a positive duration")
	}
	if c.Omit && (c.NoConsume || !c.Pattern.isText()) {
		return configError("case", "Omit needs a consuming text pattern")
	}
	if rule && len(c.Sessions) > 0 {
		return configError("rule", "rules cannot select sessions")
	}
	return nil
}

func (c Case) limit(rule bool) int {
	switch {
	case c.Limit != 0:
		return c.Limit
	case rule || !c.Pattern.isText():
		return 1
	}
	return Unlimited
}
