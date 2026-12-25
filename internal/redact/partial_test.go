package redact

import (
	"regexp"
	"testing"
)

func TestFilter_PartialEnd(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, rule, prefix, skip, tail, want string
	}{
		{name: "complete", rule: `field (\w+) ok$`, prefix: "field value ok\n", want: "field ****** ok\n"},
		{name: "missing suffix", rule: `^field (\w+) ok$`, prefix: "field value", want: "field ******"},
		{name: "joined prefix", rule: `^field (\w+) ok$`, prefix: "fi", skip: "---", tail: "eld value", want: "field ******"},
		{name: "hidden prefix", rule: `^field (\w+) ok$`, skip: "field ", tail: "value", want: "******"},
		{name: "whole match", rule: `field \w+ ok$`, prefix: "field value", want: "******"},
		{name: "folded", rule: `(?i)field (\w+) ok$`, prefix: "FiEld value", want: "******"},
		{name: "alternate", rule: `(secret)\d+|field (\w+) ok$`, prefix: "secret", want: "******"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := New("")
			f.AddRule(regexp.MustCompile(tt.rule))
			out := string(f.Append([]byte(tt.prefix)))
			out += string(f.Skip([]byte(tt.skip)))
			out += string(f.Append([]byte(tt.tail)))
			f.MaskPartialEnd()
			out += string(f.Finish())
			if out != tt.want {
				t.Fatalf("got %q want %q", out, tt.want)
			}
		})
	}
}
