// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package redact is defense in depth for the agent's own log and spans:
// it replaces what looks like a credential in text nvsnap writes itself
// (an error that names a signed URL, a flag's value).
//
// It is not what keeps a workload's or a tool's text off the node: no
// list of credential shapes is complete, so the agent's typed sinks take
// only report.Safe and a tool's output goes to the tool log on the node
// (docs/design/FAILURE-VISIBILITY.md). This package guards only logrus
// and the span exporter, which are untyped.
//
// String replaces, in one pass of each rule, every rule linear in the
// text: a private key block; an Authorization or Cookie header's value
// (its quoted value whole when the key is quoted);
// a Bearer or Basic credential; a URL's userinfo, and its query and
// fragment; the value after a key that names a secret (quoted, with
// escaped quotes in it, or bare); and tokens of known shapes.
package redact

import (
	"io"
	"regexp"
	"strings"
	"sync/atomic"
)

// Mark replaces what String removes.
const Mark = "[REDACTED]"

// headerNames are the headers whose value is a credential.
const headerNames = `(?:(?:proxy-)?authorization|set-cookie|cookie)`

// secretWords end a key that names a secret (HF_TOKEN, api-key,
// password). Not "tokens": max_tokens names no secret.
const secretWords = `(?:token|secrets?|passw(?:or)?ds?|passphrase|pwd|credentials?|auth|api[_-]?keys?|access[_-]?keys?|account[_-]?keys?|private[_-]?keys?|secret[_-]?keys?|signature)`

var (
	pemRE = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(?s:.*?)(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|\z)`)
	// qheaderRE is a header named by a quoted key (JSON, a dict): its
	// quoted value whole, or the rest of the line.
	qheaderRE = regexp.MustCompile(`(?i)(["']` + headerNames + `["']\s*[:=]\s*)("(?:[^"\\]|\\.)*"?|'(?:[^'\\]|\\.)*'?|[^\r\n]*)`)
	headerRE  = regexp.MustCompile(`(?im)\b((?:proxy-)?authorization|set-cookie|cookie)(\s*[:=]\s*)[^\r\n]*`)
	bearerRE  = regexp.MustCompile(`\b((?i:bearer)|Basic)\s+[A-Za-z0-9._~+/=-]+`)
	userRE    = regexp.MustCompile(`(?i)\b([a-z][a-z0-9+.-]*://)[^\s/@]+@`)
	queryRE   = regexp.MustCompile(`(?i)(\b[a-z][a-z0-9+.-]*://[^\s?#"'<>]*)[?#][^\s"'<>]*`)
	keyRE     = regexp.MustCompile(`(?i)([\w.-]*` + secretWords + `["']?\s*[:=]\s*)(\[REDACTED\]|"(?:[^"\\]|\\.)*"?|'(?:[^'\\]|\\.)*'?|[^\s,;&"'}\]]+)`)
	tokenRE   = regexp.MustCompile(`\b(?:hf_[A-Za-z0-9]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_\w{20,}|glpat-[\w-]{20,}|nvapi-[\w-]{20,}|sk-[\w-]{20,}|xox[abprs]-[\w-]{10,}|AKIA[0-9A-Z]{16}|eyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]{8,})`)
)

// String is s with what looks like a credential replaced by Mark.
func String(s string) string {
	if s == "" || identity.Load() {
		return s
	}
	s = pemRE.ReplaceAllString(s, Mark)
	s = qheaderRE.ReplaceAllStringFunc(s, quoted(qheaderRE))
	s = headerRE.ReplaceAllString(s, "${1}${2}"+Mark)
	s = bearerRE.ReplaceAllString(s, "${1} "+Mark)
	s = userRE.ReplaceAllString(s, "${1}"+Mark+"@")
	s = queryRE.ReplaceAllString(s, "${1}?"+Mark)
	s = keyRE.ReplaceAllStringFunc(s, quoted(keyRE))
	return tokenRE.ReplaceAllString(s, Mark)
}

// quoted replaces a match of re (a key, then its value) with the key and
// Mark, in the value's quotes.
func quoted(re *regexp.Regexp) func(string) string {
	return func(m string) string {
		sub := re.FindStringSubmatch(m)
		switch v := sub[2]; {
		case strings.HasPrefix(v, `"`):
			return sub[1] + `"` + Mark + `"`
		case strings.HasPrefix(v, "'"):
			return sub[1] + "'" + Mark + "'"
		}
		return sub[1] + Mark
	}
}

// identity, when set, makes String return its input.
var identity atomic.Bool

// SetIdentityForTesting turns the redactor off (String returns its input,
// so the logrus hook, Writer and the span exporter pass text as it is)
// until the returned func is called. Only for tests that prove what keeps
// a sink clean is not the redactor.
func SetIdentityForTesting() (restore func()) {
	prev := identity.Swap(true)
	return func() { identity.Store(prev) }
}

// Writer is w, every write redacted (a write is taken as whole lines).
func Writer(w io.Writer) io.Writer { return redactingWriter{w} }

type redactingWriter struct{ w io.Writer }

func (r redactingWriter) Write(b []byte) (int, error) {
	if _, err := io.WriteString(r.w, String(string(b))); err != nil {
		return 0, err
	}
	return len(b), nil
}
