package expect

import (
	"log/slog"
	"regexp"
	"slices"
	"time"

	"golang.org/x/text/encoding"

	"github.com/gatework/expect/internal/redact"
)

const (
	defaultTimeout      = 30 * time.Second
	defaultWriteTimeout = 10 * time.Second
	defaultBufferLimit  = 8 << 20
)

// SessionOption configures a Session. Options are validated before the
// transport is touched; a later option overrides an earlier one.
// Options copy caller-supplied slices when created.
type SessionOption func(*sessionOptions) error

type sessionOptions struct {
	filter       *redact.Filter
	timeout      time.Duration
	writeTimeout time.Duration
	bufferLimit  int
	lineEnding   string
	logger       *slog.Logger
	observers    []Observer
	tap          Tap
	label        string
	before       []Case
	after        []Case
	removeNulls  bool
	stripParity  bool
	terminal     bool
	keepalive    time.Duration
	keepReplies  bool
	trace        int
	charset      encoding.Encoding
}

func defaultSessionOptions() sessionOptions {
	return sessionOptions{
		filter:  redact.New(""),
		timeout: defaultTimeout, writeTimeout: defaultWriteTimeout, bufferLimit: defaultBufferLimit,
		lineEnding: "\n", logger: slog.New(slog.DiscardHandler),
	}
}

// WithDefaultTimeout sets the relative timer of a wait without
// WithTimeout; zero (NoTimeout) disables it. The default is 30 seconds.
func WithDefaultTimeout(d time.Duration) SessionOption {
	return func(o *sessionOptions) error {
		if d < 0 {
			return configError("default timeout", "negative")
		}
		o.timeout = d
		return nil
	}
}

// WithWriteTimeout bounds one write; zero disables it. The default is 10
// seconds.
func WithWriteTimeout(d time.Duration) SessionOption {
	return func(o *sessionOptions) error {
		if d < 0 {
			return configError("write timeout", "negative")
		}
		o.writeTimeout = d
		return nil
	}
}

// WithBufferLimit bounds unmatched input before terminal filtering. The
// default is 8 MiB. A read and the 256 KiB read-ahead may add to it.
func WithBufferLimit(n int) SessionOption {
	return func(o *sessionOptions) error {
		if n <= 0 {
			return configError("buffer limit", "not positive")
		}
		o.bufferLimit = n
		return nil
	}
}

// WithLineEnding sets what SendLine appends; the default is "\n". Many
// devices expect "\r".
func WithLineEnding(s string) SessionOption {
	return func(o *sessionOptions) error {
		o.lineEnding = s
		return nil
	}
}

// WithLogger receives session events at debug level, with "session" and
// "label" attributes. Payload is never logged. The default discards.
func WithLogger(l *slog.Logger) SessionOption {
	return func(o *sessionOptions) error {
		if l == nil {
			return configError("logger", "nil")
		}
		o.logger = l
		return nil
	}
}

// WithObserver adds observers of completed operations.
func WithObserver(observers ...Observer) SessionOption {
	observers = slices.Clone(observers)
	return func(o *sessionOptions) error {
		if slices.ContainsFunc(observers, func(o Observer) bool { return o == nil }) {
			return configError("observer", "nil")
		}
		o.observers = append(o.observers, observers...)
		return nil
	}
}

// WithRedaction installs secrets and line rules before the first read.
// Repeated options add to the existing set. The rules have the same
// meaning as Session.Redact and Session.RedactPattern.
func WithRedaction(secrets []string, patterns ...*regexp.Regexp) SessionOption {
	secrets, patterns = slices.Clone(secrets), slices.Clone(patterns)
	return func(o *sessionOptions) error {
		if err := o.filter.AddSecrets(secrets...); err != nil {
			return &ConfigError{Option: "secret", Reason: "empty", Cause: err}
		}
		for _, re := range patterns {
			if re == nil {
				return configError("redact pattern", "nil")
			}
			o.filter.AddRule(re)
		}
		return nil
	}
}

// WithLabel names the peer in log attributes.
func WithLabel(label string) SessionOption {
	return func(o *sessionOptions) error {
		o.label = label
		return nil
	}
}

// WithBefore installs rules matched before every wait's own cases.
func WithBefore(cases ...Case) SessionOption {
	cases = slices.Clone(cases)
	return func(o *sessionOptions) error {
		o.before = cases
		return validateRules(cases)
	}
}

// WithAfter installs rules matched after every wait's own cases.
func WithAfter(cases ...Case) SessionOption {
	cases = slices.Clone(cases)
	return func(o *sessionOptions) error {
		o.after = cases
		return validateRules(cases)
	}
}

// WithRemoveNulls drops NUL bytes from input before matching.
func WithRemoveNulls(enabled bool) SessionOption {
	return func(o *sessionOptions) error {
		o.removeNulls = enabled
		return nil
	}
}

// WithStripParity clears the high bit of every input byte, for serial
// lines with parity.
func WithStripParity(enabled bool) SessionOption {
	return func(o *sessionOptions) error {
		o.stripParity = enabled
		return nil
	}
}

// WithTerminalFilter makes waits see the text a line-oriented reader
// would: terminal control sequences (colors, cursor and erase commands,
// window titles) are removed, and backspace and cursor-left erase the
// characters before them on the current line, as devices do to wipe a
// pager prompt or redraw a long command. Patterns, Results and Output then
// hold plain text. A Tap retains control sequences.
// Interact and Relay can still forward the original unconsumed input.
func WithTerminalFilter() SessionOption {
	return func(o *sessionOptions) error {
		o.terminal = true
		return nil
	}
}

// WithCharset declares the peer's character set, for devices that speak
// GB18030, GBK or Big5 rather than UTF-8. Input is decoded to UTF-8 before
// redaction and matching, so patterns, secrets, Results and tap output
// are UTF-8. A decoding failure ends input after the
// successfully decoded prefix. Send encodes text to enc and fails with
// ErrUnencodable, sending nothing, when enc cannot represent it. Typical
// values are simplifiedchinese.GB18030 and traditionalchinese.Big5 from
// golang.org/x/text/encoding.
func WithCharset(enc encoding.Encoding) SessionOption {
	return func(o *sessionOptions) error {
		if isNil(enc) {
			return configError("charset", "nil")
		}
		o.charset = enc
		return nil
	}
}

// WithKeepalive sends the line ending whenever the session has neither
// received nor sent for interval and no receiver holds its input, so a
// device's exec-timeout does not drop a pooled session. Zero disables
// keepalives, the default. By default, new input after write admission
// is discarded until 200 ms of quiet or 5 s in total. This can include
// unsolicited messages. WithKeepaliveReplies preserves all input.
func WithKeepalive(interval time.Duration) SessionOption {
	return func(o *sessionOptions) error {
		if interval < 0 {
			return configError("keepalive", "negative")
		}
		o.keepalive = interval
		return nil
	}
}

// WithKeepaliveReplies keeps all input received after an idle keepalive
// for the next receiver, including prompt echoes and asynchronous notices.
// It has no effect unless WithKeepalive enables periodic sends.
func WithKeepaliveReplies() SessionOption {
	return func(o *sessionOptions) error {
		o.keepReplies = true
		return nil
	}
}

func applySessionOptions(opts []SessionOption) (sessionOptions, error) {
	o := defaultSessionOptions()
	for _, opt := range opts {
		if opt == nil {
			return o, configError("session option", "nil")
		}
		if err := opt(&o); err != nil {
			return o, err
		}
	}
	return o, nil
}

func validateRules(cases []Case) error {
	for i, c := range cases {
		if err := c.validate(i, true); err != nil {
			return err
		}
	}
	return nil
}
