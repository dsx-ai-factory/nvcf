// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package redact is the one redactor of text nvsnap writes itself that
// leaves the agent: its errors (which can name a signed URL), its tools'
// output, a failure's record (a ConfigMap), the agent's log, its spans,
// its Kubernetes events and its HTTP error replies.
//
// Tenant text (a workload's log, its termination message, the output its
// probes quote into events, its probes' paths and commands) never reaches
// it, or any sink: no list of credential shapes is complete, so the agent
// keeps only what it derives from that text (internal/agent's
// tenant_text.go). This package is defense in depth for nvsnap's own
// text, not a filter for a workload's.
//
// String is the redactor. Text is a string that has been through it.
// Install puts String on every entry of a logger, before any hook or
// formatter sees it; a field whose value is a struct, a map of them or a
// pointer is replaced whole, as its text has no key to find.
//
// URLs are allowlisted, not denylisted: a URL keeps its scheme, host,
// port and path; its userinfo (whatever its password holds, with any
// scheme or none) and its whole query and fragment are replaced. In other
// text, what looks like a credential is replaced: Authorization headers,
// Bearer and Basic credentials, cookies, a key that names a secret and its
// whole value (quoted, unquoted, URL-encoded, a YAML block, or an array or
// object however it nests; one whose close is not found within 4 KiB to
// the text's end), an environment variable with a secret word in its name,
// a flag that names one, private keys (PEM, OpenSSH, PGP) and their bare
// body lines, and tokens by their shape. Terminal escapes are removed
// first.
//
// Known limits: a key ending in "key" names a secret, so a cache key's
// value (cache_key=…) is replaced too; a bare line of 60 to 76 base64
// characters is taken for a key's body, so a 64-hex digest alone on its
// line is replaced; and a credential of no known shape (a bare password, a
// DSN's, curl -u's) is kept.
package redact

import (
	"encoding/json"
	"io"
	"regexp"
	"strings"
)

// Mark replaces what String removes.
const Mark = "[REDACTED]"

// url matches a URL: a scheme, then everything to a space, a quote or an
// angle bracket. Its parts are split in allowURL.
var urlRE = regexp.MustCompile(`(?i)\b[a-z][a-z0-9+.-]{1,15}://[^\s"'<>\x60\\]+`)

// userinfo is a URL's userinfo, with a scheme of any length or none
// (//user:pass@host): the user, then the password to the "@", whatever
// it holds but a space, a quote or a "/" (#, ? and \ included).
var userinfoRE = regexp.MustCompile(`(?i)((?:\b[a-z][a-z0-9+.-]*:)?//[^\s/?#@:"'<>\\]*:)[^\s/@"'<>]+@`)

// ansi is a terminal escape (a color): removed first, so that a colored
// key is still a key.
var ansiRE = regexp.MustCompile(`\x1b\[[0-9;?]*[ -/]*[@-~]`)

// secretEnvName is an environment name with a secret word inside it, not
// only at its end (SECRET_KEY_BASE, DB_PASSWORD_ENC), and its value.
var secretEnvNameRE = regexp.MustCompile(`\b((?:[A-Z0-9]+_)*(?:SECRETS?|PASSWORDS?|PASSWD|TOKENS?|API_?KEYS?|PRIVATE_KEYS?|CREDENTIALS?)(?:_[A-Z0-9]+)+[ \t]*[=:][ \t]*["']?)[^\s"']+`)

// secretEnvNameWhole is the same name with a value the pattern above would
// cut short: quoted ("…" or '…', to its closing quote or the line's end)
// or structured ({…} or […], to the line's end). It is replaced whole. A
// line's end may be CRLF: Go's $ is before the \n only, so the \r is
// matched and put back (${2}), here and in the quoted patterns below.
var secretEnvNameWhole = []struct {
	re   *regexp.Regexp
	with string
}{
	{regexp.MustCompile(`(?m)\b((?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*[=:][ \t]*)"(?:[^"\\\r\n]|\\.)*(?:"|\\?(\r?)$)`), "${1}\"" + Mark + "\"" + "${2}"},
	{regexp.MustCompile(`(?m)\b((?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*[=:][ \t]*)'(?:[^'\\\r\n]|\\.)*(?:'|\\?(\r?)$)`), "${1}'" + Mark + "'" + "${2}"},
	{regexp.MustCompile(`(?m)\b((?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*[=:][ \t]*)[\[{][^\r\n]*`), "${1}" + Mark},
}

// replaceWhole is s with each secretEnvNameWhole match replaced, except a
// value that is already Mark (to its end or a space): it is not read as
// an array again, so what follows it stays and String is idempotent.
func replaceWhole(re *regexp.Regexp, with, s string) string {
	return re.ReplaceAllStringFunc(s, func(m string) string {
		sub := re.FindStringSubmatchIndex(m)
		if v := m[sub[3]:]; strings.HasPrefix(v, Mark) && (len(v) == len(Mark) || v[len(Mark)] == ' ' || v[len(Mark)] == '\t') {
			return m
		}
		return re.ReplaceAllString(m, with)
	})
}

// secretEnvWords are the secret words secretEnvName finds inside a name.
const secretEnvWords = `(?:SECRETS?|PASSWORDS?|PASSWD|TOKENS?|API_?KEYS?|PRIVATE_KEYS?|CREDENTIALS?)`

// barePath matches a path with a query or a fragment and no scheme (an
// HTTP probe's path, a request line's target): the path is kept.
var barePathRE = regexp.MustCompile(`(^|[\s"'(=:,\[])(/[^\s?#"'<>\x60\\]*)[?#][^\s"'<>\x60\\]*`)

// secretKeys is how a key that names a secret ends: singular or plural
// (keys, secrets, passwords; not tokens, so max_tokens stays).
const secretKeys = `(?:token|secrets?|passw(?:or)?ds?|passphrase|pwd|keys?|credentials?|authorization|auths?|cookies?|sig|signature|sas|dockerconfigjson|dockercfg|(?:\b|_)pass)`

// sep is what separates a key from its value: = or :, or Ruby's =>.
const sep = `\s*(?:=>|[:=])\s*`

// keyPatterns are private keys and their bodies, replaced before anything
// else; each keeps its first group, when it has one.
var keyPatterns = []struct {
	re   *regexp.Regexp
	with string
}{
	// A private key (PEM, OpenSSH, PGP), to its end or the text's.
	{regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----|$)`), Mark},
	// A key's body line alone, as of a key whose BEGIN line a log's tail
	// cut off: base64 at the widths tools wrap it (60 to 76: PEM 64,
	// OpenSSH 70, MIME 76); and the key's last, shorter body line (or a
	// PGP key's checksum line) before its END line.
	{regexp.MustCompile(`(?m)^[A-Za-z0-9+/]{60,76}={0,2}\r?$`), Mark},
	{regexp.MustCompile(`(?m)^=?[A-Za-z0-9+/]{1,63}={0,2}(\r?\n-----END [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----)`), Mark + "${1}"},
}

// base64Run is two or more base64 lines of 40 characters or more in a
// row: a key's body at a narrower width. Each line is replaced.
var base64RunRE = regexp.MustCompile(`(?m)^(?:[A-Za-z0-9+/]{40,}={0,2}\r?\n)+[A-Za-z0-9+/]{40,}={0,2}\r?$`)

// blockScalar is a YAML block scalar (|, >-, ...) under a key that names
// a secret: its value is the more indented lines that follow.
var blockScalarRE = regexp.MustCompile(`(?im)^([ \t]*(?:-[ \t]+)?["']?[\w.-]*` + secretKeys + `\\?["']?[ \t]*:[ \t]*)[|>][-+0-9]*[ \t]*\r?$`)

// structured is a key that names a secret, then an array or an object:
// its whole value is replaced, however it nests or wraps.
var structuredRE = regexp.MustCompile(`(?i)[\w.-]*` + secretKeys + `\\?["']?` + sep + `([\[{])`)

// header is an Authorization or Cookie header's name: its value is
// replaced to its closing quote, " | " or its line's end (headerValue).
var headerRE = regexp.MustCompile(`(?im)\b(?:(?:proxy-)?authorization\\?["']?[ \t]*[:=][ \t]*|(?:set-)?cookie[ \t]*:[ \t]*)`)

// basic is an HTTP Basic credential; it is replaced only when it has a
// credential's shape (tokenLike), so "basic health check" stays.
var basicRE = regexp.MustCompile(`(?i)\b(basic[ \t]+)([A-Za-z0-9._~+/=-]+)`)

// patterns are what String replaces last, in order; each keeps its first
// group, when it has one.
var patterns = []struct {
	re   *regexp.Regexp
	with string
}{
	// An HTTP bearer credential, however short.
	{regexp.MustCompile(`(?i)\b(bearer[ \t]+)[A-Za-z0-9._~+/=-]+`), "${1}" + Mark},
	// A key that names a secret, then its quoted value, whole: "…" or '…',
	// escaped characters (\" in JSON) included; and, in JSON nested in a
	// JSON string, \"…\" after a key quoted \"…\".
	// The nested value is read token by token, so that its own escaped
	// quotes (\\\") and backslashes (\\\\) do not close it.
	// A value a cut left unclosed (its closing quote cut off) is redacted
	// to its line's end, a lone backslash the cut left last included.
	{regexp.MustCompile(`(?im)([\w.-]*` + secretKeys + `\\?["']?` + sep + `)\\"(?:\\\\\\\\|\\\\\\"|\\\\[^\\"\r\n]|\\[^\\"\r\n]|[^\\"\r\n])*(?:\\"|\\?(\r?)$)`), "${1}\\\"" + Mark + "\\\"" + "${2}"},
	{regexp.MustCompile(`(?im)([\w.-]*` + secretKeys + `\\?["']?` + sep + `)"(?:[^"\\\r\n]|\\.)*(?:"|\\?(\r?)$)`), "${1}\"" + Mark + "\"" + "${2}"},
	{regexp.MustCompile(`(?im)([\w.-]*` + secretKeys + `\\?["']?` + sep + `)'(?:[^'\\\r\n]|\\.)*(?:'|\\?(\r?)$)`), "${1}'" + Mark + "'" + "${2}"},
	// A key that names a secret, then its value: HF_TOKEN=…, "password": …,
	// sig=…, AccountKey=…; not max_tokens=…, whose key does not end in one.
	// The value ends at an escaped quote (\" closes a nested one); any other
	// backslash is part of it.
	{regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `\\?["']?` + sep + `\\?["']?)(?:[^\s"',;&}\\]|\\[^\s"'])+`), "${1}" + Mark},
	// The same, URL-encoded: password%3D…, %22api_key%22%3A%22…%22.
	{regexp.MustCompile(`(?i)([\w.%-]*` + secretKeys + `(?:%22|%27)?%3[ad](?:%22|%27|%20)*)(?:[^\s&"'%]|%(?:[013-9a-f][0-9a-f]|2[013-57-9a-f]))+`), "${1}" + Mark},
	// A command-line flag that names a secret, then its value: --token …
	// (a value may start with one dash); and docker login -p …. A quoted
	// value a cut left unclosed is redacted to its line's end, a lone
	// backslash the cut left last included.
	{regexp.MustCompile(`(?im)(\s--?[\w-]*` + secretKeys + `\s+)"(?:[^"\\\r\n]|\\.)*(?:"|\\?(\r?)$)`), "${1}\"" + Mark + "\"" + "${2}"},
	{regexp.MustCompile(`(?im)(\s--?[\w-]*` + secretKeys + `\s+)'(?:[^'\\\r\n]|\\.)*(?:'|\\?(\r?)$)`), "${1}'" + Mark + "'" + "${2}"},
	{regexp.MustCompile(`(?i)(\s--?[\w-]*` + secretKeys + `\s+)(?:[^\s"'-]|-[^\s-])\S*`), "${1}" + Mark},
	{regexp.MustCompile(`(?i)(\bdocker[ \t]+login\b[^\r\n]*?[ \t](?:-p|--password)(?:[ \t]+|=))\S+`), "${1}" + Mark},
	// Tokens by their shape: NGC, Hugging Face, GitHub, GitLab, Slack, AWS
	// access key IDs, OpenAI-style, Stripe, Google API keys and OAuth
	// tokens, npm, PyPI, SendGrid, Vault, DigitalOcean, JWTs.
	{regexp.MustCompile(`\b(?:nvapi-[\w-]{20,}|hf_[A-Za-z0-9]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_\w{20,}|glpat-[\w-]{20,}|xoxe\.xox\w-[\w-]{10,}|xox[abposre]-[\w-]{10,}|(?:AKIA|ASIA)[0-9A-Z]{16}|sk-[\w-]{20,}|[sr]k_(?:live|test)_[A-Za-z0-9]{16,}|AIza[\w-]{35}|ya29\.[\w-]{20,}|npm_[A-Za-z0-9]{36,}|pypi-[\w-]{40,}|SG\.[\w-]{16,}\.[\w-]{16,}|hvs\.[\w-]{20,}|dop_v1_[a-f0-9]{64}|eyJ[\w-]{10,}\.[\w-]{10,}\.[\w-]{10,})`), Mark},
}

// envSecret is a NAME_THAT_NAMES_A_SECRET and its value, separated by
// spaces or tabs (an environment dump); its value is replaced when it has
// a credential's shape (tokenLike), so prose naming the variable stays.
var envSecretRE = regexp.MustCompile(`\b([A-Z0-9]+(?:_[A-Z0-9]+)*_(?:TOKEN|SECRETS?|PASSW(?:OR)?DS?|PASSPHRASE|PWD|KEYS?|CREDENTIALS?|AUTH|SIG|SIGNATURE|SAS|PASS)[ \t]+)([^\s=:]\S*)`)

// String is s with its URLs cut to scheme, host and path, and anything
// else that looks like a credential replaced by Mark. It is idempotent.
func String(s string) string {
	if s == "" {
		return s
	}
	s = ansiRE.ReplaceAllString(s, "")
	s = userinfoRE.ReplaceAllString(s, "${1}"+Mark+"@")
	s = slashedUserinfos(s)
	for _, p := range secretEnvNameWhole {
		s = replaceWhole(p.re, p.with, s)
	}
	s = secretEnvNameRE.ReplaceAllString(s, "${1}"+Mark)
	s = urlRE.ReplaceAllStringFunc(s, allowURL)
	s = barePathRE.ReplaceAllString(s, "${1}${2}?"+Mark)
	for _, p := range keyPatterns {
		s = p.re.ReplaceAllString(s, p.with)
	}
	s = base64RunRE.ReplaceAllStringFunc(s, func(run string) string {
		lines := strings.Split(run, "\n")
		for i := range lines {
			lines[i] = Mark
		}
		return strings.Join(lines, "\n")
	})
	s = blockScalars(s)
	s = structuredValues(s)
	s = headerValues(s)
	s = basicRE.ReplaceAllStringFunc(s, func(m string) string {
		sm := basicRE.FindStringSubmatch(m)
		if !tokenLike(sm[2]) {
			return m
		}
		return sm[1] + Mark
	})
	for _, p := range patterns {
		s = p.re.ReplaceAllString(s, p.with)
	}
	return envSecretRE.ReplaceAllStringFunc(s, func(m string) string {
		sm := envSecretRE.FindStringSubmatch(m)
		if !tokenLike(sm[2]) {
			return m
		}
		return sm[1] + Mark
	})
}

// tokenLike is whether v has a credential's shape: long, or with a digit
// or a symbol, or mixed case; not a word ("health", "requires").
func tokenLike(v string) bool {
	if v == Mark {
		return true
	}
	upper, lower := false, false
	for _, c := range v {
		switch {
		case c >= 'a' && c <= 'z':
			lower = true
		case c >= 'A' && c <= 'Z':
			upper = true
		default:
			return true
		}
	}
	return len(v) >= 16 || (upper && lower && len(v) >= 8)
}

// blockScalars replaces the value of each YAML block scalar under a key
// that names a secret: the lines indented past the key's, blank lines
// among them, up to the first that is not.
func blockScalars(s string) string {
	ms := blockScalarRE.FindAllStringSubmatchIndex(s, -1)
	if ms == nil {
		return s
	}
	var b strings.Builder
	last := 0
	for _, m := range ms {
		if m[0] < last {
			continue
		}
		key := s[m[2]:m[3]]
		indent := len(key) - len(strings.TrimLeft(key, " \t"))
		b.WriteString(s[last:m[0]] + key + Mark)
		end := m[1]
		for pos := m[1]; pos < len(s) && s[pos] == '\n'; {
			next := pos + 1
			lineEnd := len(s)
			if k := strings.IndexByte(s[next:], '\n'); k >= 0 {
				lineEnd = next + k
			}
			line := s[next:lineEnd]
			if strings.TrimSpace(line) != "" {
				if len(line)-len(strings.TrimLeft(line, " \t")) <= indent {
					break
				}
				end = lineEnd
			}
			pos = lineEnd
		}
		last = end
	}
	return b.String() + s[last:]
}

// structuredValues replaces each array or object under a key that names a
// secret, to its matching close (closeOf).
func structuredValues(s string) string {
	var b strings.Builder
	for {
		m := structuredRE.FindStringSubmatchIndex(s)
		if m == nil {
			return b.String() + s
		}
		open := m[2]
		end := closeOf(s, open)
		b.WriteString(s[:open] + Mark)
		s = s[end:]
	}
}

// closeScanMax bounds how far closeOf looks for a close, so that many
// values a cut left unclosed do not make String quadratic.
const closeScanMax = 4 << 10

// closeOf is the end of the array or object that opens at s[i]: past its
// matching close, brackets in its strings ("…", '…', and \"…\" nested in
// a JSON string) not counted; unclosed within closeScanMax, the text's
// end: what follows may still be its entries, so it is redacted whole.
func closeOf(s string, i int) int {
	depth, nested := 0, false
	var quote byte
	for j := i; j < len(s) && j-i < closeScanMax; j++ {
		c := s[j]
		switch {
		case quote != 0:
			if c == '\\' {
				j++
			} else if c == quote || c == '\n' {
				quote = 0
			}
		case c == '\\':
			if strings.HasPrefix(s[j:], `\\\"`) {
				j += 3 // an escaped quote inside a nested string
			} else {
				if j+1 < len(s) && s[j+1] == '"' {
					nested = !nested
				}
				j++
			}
		case nested:
		case c == '"' || c == '\'':
			quote = c
		case c == '[' || c == '{':
			depth++
		case c == ']' || c == '}':
			if depth--; depth == 0 {
				return j + 1
			}
		}
	}
	return len(s)
}

// headerValues replaces each Authorization or Cookie header's value: a
// quoted one to its closing quote; any other to " | ", a quote that
// closes what holds the header, or its line's end (a Digest one, whose
// parameters are quoted, to " | " or its line's end).
func headerValues(s string) string {
	var b strings.Builder
	eol := -1 // the end of the current line in s, once known
	for {
		m := headerRE.FindStringIndex(s)
		if m == nil {
			return b.String() + s
		}
		b.WriteString(s[:m[1]])
		s = s[m[1]:]
		// The line's end is searched once per line, not once per header:
		// a line of many headers would make this quadratic.
		if eol -= m[1]; eol < 0 {
			eol = len(s)
			if k := strings.IndexAny(s, "\r\n"); k >= 0 {
				eol = k
			}
		}
		end, with := headerValue(s[:eol])
		b.WriteString(with)
		s = s[end:]
		eol -= end
	}
}

// headerValue is how much of line a header's value takes, and what
// replaces it.
func headerValue(line string) (int, string) {
	switch {
	case line == "":
		return 0, ""
	case strings.HasPrefix(line, `\"`):
		// Nested in a JSON string: an escaped backslash or quote inside it
		// (\\\\, \\\") does not close it.
		for j := 2; j < len(line); {
			switch {
			case strings.HasPrefix(line[j:], `\\\\`), strings.HasPrefix(line[j:], `\\\"`):
				j += 4
			case strings.HasPrefix(line[j:], `\"`):
				return j + 2, `\"` + Mark + `\"`
			default:
				j++
			}
		}
		return len(line), `\"` + Mark + `\"`
	case line[0] == '"' || line[0] == '\'':
		q := line[:1]
		for j := 1; j < len(line); j++ {
			if line[j] == '\\' {
				j++
			} else if line[j] == line[0] {
				return j + 1, q + Mark + q
			}
		}
		return len(line), q + Mark + q
	}
	end := len(line)
	if k := strings.Index(line, " | "); k >= 0 {
		end = k
	}
	if !(len(line) >= 7 && strings.EqualFold(line[:7], "digest ")) {
		if k := strings.IndexAny(line[:end], `"'`); k >= 0 {
			end = k
			if k > 0 && line[k-1] == '\\' {
				end = k - 1
			}
		}
	}
	if end == 0 {
		return 0, ""
	}
	return end, Mark
}

// allowURL is u with only its scheme, host, port and path: userinfo is
// replaced, and the query and fragment are replaced whole.
func allowURL(u string) string {
	i := strings.Index(u, "://")
	scheme, rest := u[:i+3], u[i+3:]
	if at := slashedUserinfo(rest); at >= 0 {
		rest = Mark + rest[at:]
	}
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

// slashedUserinfos is s with the userinfo of each URL whose password
// holds a "/" (slashedUserinfo) replaced; userinfoRE covers a password
// without one. Each "//" not after a word character or a "/" starts a
// URL, with a scheme or none (//user:pa/ss@host/p), even inside a span
// that held no userinfo. Its span runs to a space, a quote, an angle
// bracket or an escaped line break (\n, \r: a key on the next line of
// escaped text is not a password's); any other "\" is in it, so a
// password holding a "/" and a "\" is found. Only the userinfo is
// replaced: urlRE still ends a URL's query at a "\".
//
// It is one forward pass: each start's span end, last "@", and next ":",
// "/", "?" or "#" and "@" are found by cursors that only move forward,
// so a long run of "//" with no delimiter is not rescanned per "//".
func slashedUserinfos(s string) string {
	var b strings.Builder
	last := 0
	ends := cursor{s: s, find: spanEnd}
	colons, slashes := byteCursor(s, ":"), byteCursor(s, "/")
	queries, ats := byteCursor(s, "?#"), byteCursor(s, "@")
	spanStop, spanAt := -1, -1
	for i := 0; ; {
		j := strings.Index(s[i:], "//")
		if j < 0 {
			break
		}
		start := i + j + 2
		i = i + j + 1
		if start-2 < last || (start > 2 && (s[start-3] == '/' || isWordByte(s[start-3]))) {
			continue
		}
		if end := ends.at(start); end != spanStop {
			spanStop, spanAt = end, strings.LastIndexByte(s[start:end], '@')
			if spanAt >= 0 {
				spanAt += start
			}
		}
		at := spanAt
		if at < start {
			continue
		}
		colon, slash := colons.at(start), slashes.at(start)
		if colon >= slash || slash >= at {
			continue
		}
		if port := s[colon+1 : slash]; port != "" && strings.Trim(port, "0123456789") == "" {
			continue
		}
		// What follows the last "@" could be a query value's rest, not a
		// host (slashedUserinfo).
		if q := queries.at(start); q < at && ats.at(start) < q {
			at = spanStop
		}
		b.WriteString(s[last:start])
		b.WriteString(Mark)
		last = at
	}
	if last == 0 {
		return s
	}
	b.WriteString(s[last:])
	return b.String()
}

// cursor finds, for a from that never decreases, the first index at or
// after from that find reports (len(s) when none); a result still at or
// after the next from is reused, so all its finds scan s once.
type cursor struct {
	s       string
	find    func(s string, from int) int
	from, r int
	valid   bool
}

func (c *cursor) at(from int) int {
	if !c.valid || from > c.r {
		c.from, c.r, c.valid = from, c.find(c.s, from), true
	}
	return c.r
}

// byteCursor is a cursor to the next byte of set.
func byteCursor(s, set string) cursor {
	return cursor{s: s, find: func(s string, from int) int {
		if k := strings.IndexAny(s[from:], set); k >= 0 {
			return from + k
		}
		return len(s)
	}}
}

// spanEnd is the end of the userinfo span from from: its first space,
// quote, angle bracket, backquote or escaped line break (\n, \r).
func spanEnd(s string, from int) int {
	for k := from; k < len(s); k++ {
		switch s[k] {
		case ' ', '\t', '\n', '\f', '\r', '"', '\'', '<', '>', '`':
			return k
		case '\\':
			if k+1 < len(s) && (s[k+1] == 'n' || s[k+1] == 'r') {
				return k
			}
		}
	}
	return len(s)
}

// isWordByte is whether c is a regexp word character (\w).
func isWordByte(c byte) bool {
	return c == '_' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// slashedUserinfo is where a userinfo with an unencoded "/" in its
// password ends (user:pa/ss@host, user:a/b?c@host), or -1: at the last
// "@", after a ":" that comes before the first "/" and is not a port's.
// The "@" is looked for past a "?" or "#" too: before the userinfo ends,
// they are the password's. When an "@" comes before the first "?" or "#"
// as well, either may end the userinfo, so it ends at rest's end: more
// than the userinfo is replaced, never less.
func slashedUserinfo(rest string) int {
	at := strings.LastIndex(rest, "@")
	if at < 0 {
		return -1
	}
	pre := rest[:at]
	colon, slash := strings.IndexByte(pre, ':'), strings.IndexByte(pre, '/')
	if colon < 0 || slash < colon {
		return -1
	}
	if port := pre[colon+1 : slash]; port != "" && strings.Trim(port, "0123456789") == "" {
		return -1
	}
	// What follows the last "@" could be a query value's rest, not a host.
	if q := strings.IndexAny(rest, "?#"); q >= 0 && q < at && strings.IndexByte(rest[:q], '@') >= 0 {
		return len(rest)
	}
	return at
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

// Writer is w, with what is written through it redacted: for writers that
// are not loggers, as the flag parser's error output. Each write is
// redacted alone.
func Writer(w io.Writer) io.Writer { return redactingWriter{w} }

type redactingWriter struct{ w io.Writer }

func (r redactingWriter) Write(b []byte) (int, error) {
	if _, err := io.WriteString(r.w, String(string(b))); err != nil {
		return 0, err
	}
	return len(b), nil
}
