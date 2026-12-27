package expect

import (
	"fmt"
	"log/slog"
)

// RuleScope tells which case group produced a result.
type RuleScope string

// Case groups, in matching priority order.
const (
	ScopeBefore RuleScope = "before" // session Before rules
	ScopeCase   RuleScope = "case"   // the wait's own cases
	ScopeCall   RuleScope = "call"   // WithRules of the wait
	ScopeAfter  RuleScope = "after"  // session After rules
	ScopeStream RuleScope = "stream" // WithStreamingFallback
)

// MatchSource tells which stream a result was matched on.
type MatchSource uint8

// Match sources.
const (
	// SourceRemote is input from the peer; it is the zero value.
	SourceRemote MatchSource = iota
	// SourceLocal is operator input during Interact.
	SourceLocal
)

// String names the source.
func (m MatchSource) String() string {
	if m == SourceLocal {
		return "local"
	}
	return "remote"
}

// Capture is one submatch. Matched tells an unmatched optional group from
// an empty one; offsets are relative to Result.Buffer and -1 when
// unmatched.
type Capture struct {
	Name       string
	Text       string `json:"-" yaml:"-"`
	Start, End int
	Matched    bool
}

// String omits the text.
func (c Capture) String() string { return "expect.Capture(" + c.Name + ")" }

// GoString is String.
func (c Capture) GoString() string { return c.String() }

// LogValue omits captured text, offsets and the pattern's group name.
func (c Capture) LogValue() slog.Value {
	return slog.GroupValue(slog.Bool("matched", c.Matched))
}

// Result is a detached snapshot of the bytes a wait consumed: Before the
// match and the Match itself. On failure, Before holds the pending input
// (unless omitted by WithPendingLimit)
// and CaseIndex is -1. Fields hold raw, unredacted bytes; formatting
// prints metadata only.
type Result struct {
	Session string
	Source  MatchSource
	// Written is the number of wire bytes accepted for Exchange's initial
	// line, including its encoded line ending. Replies from handlers are excluded.
	Written int
	// Sent means that initial write completed successfully, even if waiting
	// for the echo or response subsequently failed. On an admitted write
	// failure, WriteError may report zero bytes and Sent is false.
	Sent bool
	// Name is the matched case's name.
	Name  string
	Scope RuleScope
	// CaseIndex indexes the wait's cases, or is -1 for a rule or failure.
	CaseIndex int
	// RuleIndex indexes the rule within Scope, or is -1.
	RuleIndex int
	// Start and End delimit Match within Buffer().
	Start, End    int
	Before, Match string `json:"-" yaml:"-"`
	// Output is set with WithOutput (always by Exchange): every byte the
	// wait consumed, in order, across the cases that continued.
	Output   string    `json:"-" yaml:"-"`
	Captures []Capture `json:"-" yaml:"-"`
}

// Buffer returns Before followed by Match.
func (r Result) Buffer() string { return r.Before + r.Match }

// Capture returns the first matched group called name.
func (r Result) Capture(name string) (Capture, bool) {
	for _, c := range r.Captures {
		if c.Name == name && c.Matched {
			return c, true
		}
	}
	return Capture{}, false
}

// Indices returns the half-open offsets of a group within Buffer(); group
// 0 is the whole text match. Events and streaming chunks have no groups.
func (r Result) Indices(group int) (int, int, bool) {
	if group == 0 && r.End > r.Start && r.Scope != ScopeStream {
		return r.Start, r.End, true
	}
	if group > 0 && group <= len(r.Captures) {
		if c := r.Captures[group-1]; c.Matched {
			return c.Start, c.End, true
		}
	}
	return -1, -1, false
}

// String prints metadata only.
func (r Result) String() string {
	return fmt.Sprintf("expect.Result{scope:%s case:%d rule:%d bytes:%d}", r.Scope, r.CaseIndex, r.RuleIndex, len(r.Before)+len(r.Match))
}

// GoString is String.
func (r Result) GoString() string { return r.String() }

// LogValue reports only the operation outcome, without text or byte counts.
func (r Result) LogValue() slog.Value {
	return slog.GroupValue(slog.String("source", r.Source.String()), slog.String("scope", string(r.Scope)),
		slog.Int("case", r.CaseIndex), slog.Int("rule", r.RuleIndex), slog.Bool("sent", r.Sent))
}

// failed returns a result for a wait that ended without match.
func failed(session string, pending []byte) Result {
	return Result{Session: session, CaseIndex: -1, RuleIndex: -1, Before: string(pending)}
}
