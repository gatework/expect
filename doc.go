// Package expect automates conversations with network devices and other
// interactive peers over a byte stream: wait for prompts and questions,
// answer them and forward input.
//
// A Session owns one io.ReadWriteCloser (an SSH channel, a Telnet
// connection, a PTY). Expect waits for one of several Cases; each Case
// pairs a Pattern (Literal, Line, regular expression, Glob, All, or the
// EOF, Timeout, Default and FullBuffer events) with an optional Handler
// that may reply and Continue. Reusable rules (WithBefore, WithAfter,
// WithRules) answer pagers and banners on every wait.
//
// Sessions do not open files or read recording configuration. WithTap
// lets an application consume a redacted copy of both byte streams.
// Redact and RedactPattern also mask interactive output. Results retain
// the original bytes. Operation events contain only metadata.
//
// The package matches and moves bytes; it does not know vendors, prompts
// or what a command's output means. Callers decide whether a command
// succeeded.
package expect
