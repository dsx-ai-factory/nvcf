// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package redact is the one redactor of text that leaves the agent: a
// failure's evidence on its group record (a ConfigMap), the agent's log,
// and the Kubernetes events it records. A workload's log, its termination
// message, its events and its probes' URLs can carry credentials; so can
// an error that names a signed URL.
//
// String is the redactor. Text is a string that has been through it, and
// the only kind the evidence record's fields hold. Install puts String on
// every entry of a logger, before any hook or formatter sees it.
//
// URLs are allowlisted, not denylisted: a URL keeps its scheme, host,
// port and path; its userinfo and its whole query and fragment are
// replaced (a signed URL's signature is in its query: Azure SAS sig=,
// AWS X-Amz-Signature=, GCS X-Goog-Signature=). In other text, what looks
// like a credential is replaced: Authorization headers, Bearer and Basic
// credentials, a key that names a secret and its value, cookies, private
// keys, and tokens by their shape (JWTs, NGC, Hugging Face, GitHub,
// GitLab, Slack, AWS access key IDs).
package redact

import (
	"encoding/json"
	"regexp"
	"strings"
)

// Mark replaces what String removes.
const Mark = "[REDACTED]"

// url matches a URL: a scheme, then everything to a space, a quote or an
// angle bracket. Its parts are split in allowURL.
var urlRE = regexp.MustCompile(`(?i)\b[a-z][a-z0-9+.-]{1,15}://[^\s"'<>\x60\\]+`)

// barePath matches a path with a query or a fragment and no scheme (an
// HTTP probe's path, a request line's target): the path is kept.
var barePathRE = regexp.MustCompile(`(^|[\s"'(=:,\[])(/[^\s?#"'<>\x60\\]*)[?#][^\s"'<>\x60\\]*`)

// secretKeys is how a key that names a secret ends.
const secretKeys = `(?:token|secret|passw(?:or)?d|passphrase|pwd|key|credentials?|authorization|auth|cookie|sig|signature|sas)`

// patterns are what String replaces after URLs, in order; each keeps its
// first group, when it has one.
var patterns = []struct {
	re   *regexp.Regexp
	with string
}{
	// A private key, to its end or the text's.
	{regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)`), Mark},
	// A PEM body line (64 base64 characters alone), as of a private key
	// whose BEGIN line a log's tail cut off; and the key's last, shorter
	// body line, before its END line.
	{regexp.MustCompile(`(?m)^[A-Za-z0-9+/]{64}\r?$`), Mark},
	{regexp.MustCompile(`(?m)^[A-Za-z0-9+/]{1,63}={0,2}(\r?\n-----END [A-Z0-9 ]*PRIVATE KEY-----)`), Mark + "${1}"},
	// An Authorization header: its whole value, whatever its scheme.
	{regexp.MustCompile(`(?im)\b((?:proxy-)?authorization\\?["']?\s*[:=]\s*)[^\r\n]+`), "${1}" + Mark},
	// An HTTP credential, however short: "Bearer <token>", "Basic <base64>".
	{regexp.MustCompile(`(?i)\b((?:bearer|basic)\s+)[A-Za-z0-9._~+/=-]+`), "${1}" + Mark},
	// A Cookie or Set-Cookie header: every cookie in it, to the line's end.
	{regexp.MustCompile(`(?im)\b((?:set-)?cookie\s*:\s*)[^\r\n]+`), "${1}" + Mark},
	// A key that names a secret, then its quoted value, whole: "…" or '…',
	// escaped characters (\" in JSON) included; and, in JSON nested in a
	// JSON string, \"…\" after a key quoted \"…\".
	// The nested value is read token by token, so that its own escaped
	// quotes (\\\") and backslashes (\\\\) do not close it.
	// A value a cut left unclosed (its closing quote cut off) is redacted
	// to its line's end, a lone backslash the cut left last included.
	{regexp.MustCompile(`(?im)([\w.-]*` + secretKeys + `\\?["']?\s*[:=]\s*)\\"(?:\\\\\\\\|\\\\\\"|\\\\[^\\"\r\n]|\\[^\\"\r\n]|[^\\"\r\n])*(?:\\"|\\?$)`), "${1}\\\"" + Mark + "\\\""},
	{regexp.MustCompile(`(?im)([\w.-]*` + secretKeys + `\\?["']?\s*[:=]\s*)"(?:[^"\\\r\n]|\\.)*(?:"|\\?$)`), "${1}\"" + Mark + "\""},
	{regexp.MustCompile(`(?im)([\w.-]*` + secretKeys + `\\?["']?\s*[:=]\s*)'(?:[^'\\\r\n]|\\.)*(?:'|\\?$)`), "${1}'" + Mark + "'"},
	// A key that names a secret, then its value: HF_TOKEN=…, "password": …,
	// sig=…, AccountKey=…; not max_tokens=…, whose key does not end in one.
	// The value ends at an escaped quote (\" closes a nested one); any other
	// backslash is part of it.
	{regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `\\?["']?\s*[:=]\s*\\?["']?)(?:[^\s"',;&}\\]|\\[^\s"'])+`), "${1}" + Mark},
	// A command-line flag that names a secret, then its value: --token …
	{regexp.MustCompile(`(?i)(\s--?[\w-]*` + secretKeys + `\s+)[^\s-]\S*`), "${1}" + Mark},
	// Tokens by their shape: NGC, Hugging Face, GitHub, GitLab, Slack, AWS
	// access key IDs, OpenAI-style, JWTs.
	{regexp.MustCompile(`\b(?:nvapi-[\w-]{20,}|hf_[A-Za-z0-9]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_\w{20,}|glpat-[\w-]{20,}|xox[abposr]-[\w-]{10,}|(?:AKIA|ASIA)[0-9A-Z]{16}|sk-[\w-]{20,}|eyJ[\w-]{10,}\.[\w-]{10,}\.[\w-]{10,})`), Mark},
}

// String is s with its URLs cut to scheme, host and path, and anything
// else that looks like a credential replaced by Mark. It is idempotent.
func String(s string) string {
	if s == "" {
		return s
	}
	s = urlRE.ReplaceAllStringFunc(s, allowURL)
	s = barePathRE.ReplaceAllString(s, "${1}${2}?"+Mark)
	for _, p := range patterns {
		s = p.re.ReplaceAllString(s, p.with)
	}
	return s
}

// allowURL is u with only its scheme, host, port and path: userinfo is
// replaced, and the query and fragment are replaced whole.
func allowURL(u string) string {
	i := strings.Index(u, "://")
	scheme, rest := u[:i+3], u[i+3:]
	end := strings.IndexAny(rest, "/?#")
	if end < 0 {
		end = len(rest)
	}
	authority, tail := rest[:end], rest[end:]
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		authority = Mark + "@" + authority[at+1:]
	}
	if q := strings.IndexAny(tail, "?#"); q >= 0 {
		tail = tail[:q] + "?" + Mark
	}
	return scheme + authority + tail
}

// URLPath is the path of a URL path-and-query (an HTTP probe's path): its
// query and fragment dropped, the rest redacted.
func URLPath(p string) string {
	if q := strings.IndexAny(p, "?#"); q >= 0 {
		p = p[:q]
	}
	return String(p)
}

// Text is a string that has been redacted: Of is the only way to make one
// from a string, so a value of this type cannot hold unredacted text.
type Text struct{ s string }

// Of is s redacted.
func Of(s string) Text { return Text{String(s)} }

// String is the redacted text.
func (t Text) String() string { return t.s }

// Empty is whether the text is "".
func (t Text) Empty() bool { return t.s == "" }

// Map is f of the text, redacted again: a cut or a join of redacted text
// stays redacted.
func (t Text) Map(f func(string) string) Text { return Of(f(t.s)) }

// MarshalJSON is the text as a JSON string.
func (t Text) MarshalJSON() ([]byte, error) { return json.Marshal(t.s) }

// UnmarshalJSON reads a JSON string, redacting it: text read back from a
// record is no more trusted than any other.
func (t *Text) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	*t = Of(s)
	return nil
}

// Texts is each of ss redacted.
func Texts(ss ...string) []Text {
	out := make([]Text, len(ss))
	for i, s := range ss {
		out[i] = Of(s)
	}
	return out
}
