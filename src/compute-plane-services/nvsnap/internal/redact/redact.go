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
// What a line break would split is replaced in the whole text first: a
// quoted value after a key, to its closing quote, whatever escapes it
// holds (\n, \t, \"); a value a line break, real or escaped, or an
// escaped tab puts after its key (password:\nv); an unquoted value with
// an escape in it (sig=ab\nv, to a space); and a compound variable's
// unquoted value (DB_PASSWORD_ENC=…), to its line's end. Then the text is
// redacted a segment at a time, between its line breaks, real or escaped
// (\n, \r, \r\n; an escaped tab is a space, and \\ escapes no "n" or
// "t"). A key starts a segment or follows a boundary: a space of any kind
// (\v, NUL, U+2028 and U+2029 among them), a bracket, a parenthesis, a
// brace, a comma, a semicolon, a quote or an "="; a flag follows any
// character but a word's. A value that ran on into the next key stops at
// its secret word (abcpassword: is abc, then password:), and that key's
// value is found too.
//
// A text over 64 KiB is redacted head and tail, 32 KiB each at most, and
// the bytes between are left out, with the line each cut went through
// (capped): its time and its output are bounded.
//
// TestStringProperties holds String to this over generated texts (their
// quoted secrets holding separators): no planted secret is left, String
// is idempotent, and its time is linear. TestStringNoRegressionFromB608
// holds it to b608d2518's redactor, frozen in ref608_test.go: over four
// generators, no secret it redacts is left.
//
// Known limits: a key ending in "key" names a secret, so a cache key's
// value (cache_key=…) is replaced too; a bare line of 60 to 76 base64
// characters is taken for a key's body, so a 64-hex digest alone on its
// line is replaced, and one whose lines are escaped (\n) is not; a
// credential of no known shape (a bare password, a DSN's, curl -u's) is
// kept, and so is a token of a known shape cut by an escape; an
// environment name glued to capitals before it (abcXYZAPI_TOKEN) is part
// of them; a quoted value after a key that holds that key's own quoted
// value (pass: '--api-key 'v') ends at the inner quote; and a long text's
// middle is left out.
package redact

import (
	"encoding/json"
	"io"
	"regexp"
	"strconv"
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

// secretEnvNameWhole is an environment name with a secret word inside it,
// not only at its end (SECRET_KEY_BASE, DB_PASSWORD_ENC), and its whole
// unquoted value, to the segment's end (a value, an array or an object,
// and what follows it on its line; a quoted one is quotedRules'). Its end
// cannot be told, and taking the rest keeps String idempotent: its own
// output (NAME=[REDACTED]) is the same shape as text that holds more
// after the mark.
var secretEnvNameWholeRE = regexp.MustCompile(`(` + envLeft + `(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*[=:][ \t]*)[^"'\s].*`)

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

// bnd is the class of what may come before a key, a flag or docker login:
// a space of any kind (\v, NUL, U+0085, U+2028 and U+2029 among them), a
// bracket, a parenthesis, a brace, a comma, a semicolon, a quote or an
// "=".
const bnd = `\s\v\x00\x{85}\x{2028}\x{2029}\[\](){},;"'=`

// envLeft is what comes before an environment name: a word boundary, or
// a lower-case letter glued to it (the n of \nGITHUB_TOKEN, the x of
// xDB_PASSWORD_ENC), which is taken into the match, and kept.
const envLeft = `(?:\b|[a-z])`

// flagLeft is a flag's dash or dashes: one after anything but a letter, a
// digit or "_" (a:--token, |--token, '--token), two after one (x--token,
// \t--token). It takes no character before them, so a flag glued to the
// last one's value ('…'--api-key '…') is found in the same pass.
const flagLeft = `(?:\B-|\b--)`

// gap is any run of space, real or escaped (\n, \r, \t): what may come
// between a key, its separator and its value, as b608d2518's \s* took
// (the escapes are taken here too, as they are what a segment ends at;
// \v is not, as \s* did not take it).
const gap = `(?:\s|\\[nrt])*`

// breakGap is a gap with a line break, real or escaped, or an escaped
// tab in it: a value after one is in the next segment, so breakRules
// find it before the text is cut.
const breakGap = `[ \t\f]*(?:\r?\n|\r|\\[nrt])` + gap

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
var blockScalarRE = regexp.MustCompile(`(?im)(?:^|\r)(([ \t]*)((?:[^\r\n]*?(?:[^\w\r\n.-]|\\[nrt]))?)((?:-[ \t]+)?)["']?[\w.-]*` + secretKeys + `\\?["']?[ \t]*:[ \t]*)[|>][-+0-9]*[ \t]*(\r\n|\r|\n|$)`)

// escBlockScalar is a YAML block scalar under a key that names a secret,
// in text whose line breaks are escaped (secret: |\n  v\n  more): its
// value is the indented lines that follow, each after an escaped line
// break.
var escBlockScalarRE = regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `\\?["']?[ \t]*:[ \t]*[|>][-+0-9]*[ \t]*)(?:(?:\\r\\n|\\n|\\r)[ \t]+(?:[^\\\r\n]|\\[^nr\r\n])*)+`)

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
	// cut: the value (after group 1) is unquoted; it is redacted by
	// redactValue, so the keys it ran into stay keys.
	cut bool
}{
	// An HTTP bearer credential, however short.
	{regexp.MustCompile(`(?i)\b(bearer[ \t]+)[A-Za-z0-9._~+/=-]+`), "${1}" + Mark, false},
	// The same, URL-encoded: password%3D…, %22api_key%22%3A%22…%22.
	{regexp.MustCompile(`(?i)([\w.%-]*` + secretKeys + `(?:%22|%27)?%3[ad](?:%22|%27|%20)*)(?:[^\s&"'%]|%(?:[013-9a-f][0-9a-f]|2[013-57-9a-f]))+`), "${1}" + Mark, true},
	// A command-line flag that names a secret, then its value: --token …
	// (a value may start with one dash); and docker login -p …. A quoted
	// value is quotedRules'.
	{regexp.MustCompile(`(?i)(` + flagLeft + `-?[\w-]*` + secretKeys + `\s+)(?:[^\s"'-]|-[^\s-])\S*`), "${1}" + Mark, true},
	{regexp.MustCompile(`(?i)(docker[ \t]+login\b[^\r\n]*?(?:[\s\v\x00\x{85}\x{2028}\x{2029}]|\\t)(?:-p|--password)(?:[ \t]+|=))[^\s"']\S*`), "${1}" + Mark, true},
	// Tokens by their shape: NGC, Hugging Face, GitHub, GitLab, Slack, AWS
	// access key IDs, OpenAI-style, Stripe, Google API keys and OAuth
	// tokens, npm, PyPI, SendGrid, Vault, DigitalOcean, JWTs.
	{regexp.MustCompile(`\b(?:nvapi-[\w-]{20,}|hf_[A-Za-z0-9]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_\w{20,}|glpat-[\w-]{20,}|xoxe\.xox\w-[\w-]{10,}|xox[abposre]-[\w-]{10,}|(?:AKIA|ASIA)[0-9A-Z]{16}|sk-[\w-]{20,}|[sr]k_(?:live|test)_[A-Za-z0-9]{16,}|AIza[\w-]{35}|ya29\.[\w-]{20,}|npm_[A-Za-z0-9]{36,}|pypi-[\w-]{40,}|SG\.[\w-]{16,}\.[\w-]{16,}|hvs\.[\w-]{20,}|dop_v1_[a-f0-9]{64}|eyJ[\w-]{10,}\.[\w-]{10,}\.[\w-]{10,})`), Mark, false},
}

// The keys whose value quotedRules and breakRules find before the text
// is cut into segments: a key that names a secret and its separator, a
// compound environment name (DB_PASSWORD_ENC=), a flag that names a
// secret, and docker login's -p.
const (
	keySepGap    = `[\w.-]*` + secretKeys + `\\?["']?` + gap + `(?:=>|[:=])` + gap
	envWholeKey  = envLeft + `(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+(?:[ \t]|\\t)*[=:]` + gap
	flagKey      = flagLeft + `-?[\w-]*` + secretKeys
	dockerPassKy = `docker[ \t]+login\b[^\r\n]*?(?:[\s\v\x00\x{85}\x{2028}\x{2029}]|\\[nrt])(?:-p|--password)`
)

// The quoted values quotedRules replace: "…" and '…', each to its
// closing quote, escapes (\" \n \t \\) inside it, or to its line's end
// when it is not closed on it (a "\r" before its "\n" kept, as group
// 2); and \"…\" (JSON nested in a JSON string),
// read token by token so that its own escaped quotes (\\\") and
// backslashes (\\\\) do not close it.
const (
	dqValue = `"(?:[^"\\\r\n]|\\.)*(?:"|\\?(\r?)$)`
	sqValue = `'(?:[^'\\\r\n]|\\.)*(?:'|\\?(\r?)$)`
	ndValue = `\\"(?:\\\\\\\\|\\\\\\"|\\\\[^\\"\r\n]|\\[^\\"\r\n]|[^\\"\r\n])*(?:\\"|\\?(\r?)$)`
)

// quotedRules replace a quoted value after a key that names a secret,
// whole, before the text is cut into segments: a quoted value may hold
// what a segment ends at (an escaped line break), and what follows that
// is still the value. Each keeps its first group.
var quotedRules = func() []struct {
	re   *regexp.Regexp
	with string
} {
	var rules []struct {
		re   *regexp.Regexp
		with string
	}
	// In b608d2518's order: a compound name's first, so a key's quoted
	// value that a quote before it left open does not take it.
	for _, key := range []string{`(` + envWholeKey + `)`, `(?i)(` + keySepGap + `)`,
		`(?i)(` + flagKey + `(?:(?:\s|\\[nrt])+|=` + gap + `))`, `(?i)(` + dockerPassKy + `(?:(?:[ \t]|\\t)+|=))`} {
		rules = append(rules,
			struct {
				re   *regexp.Regexp
				with string
			}{regexp.MustCompile(`(?m)` + key + ndValue), "${1}\\\"" + Mark + "\\\"${2}"},
			struct {
				re   *regexp.Regexp
				with string
			}{regexp.MustCompile(`(?m)` + key + dqValue), "${1}\"" + Mark + "\"${2}"},
			struct {
				re   *regexp.Regexp
				with string
			}{regexp.MustCompile(`(?m)` + key + sqValue), "${1}'" + Mark + "'${2}"})
	}
	return rules
}()

// unquoted is an unquoted value: to a space, a quote, a comma, a
// semicolon, an "&", a "}" or an escape that ends a segment.
const unquoted = `(?:[^\s"',;&}\\]|\\[^\s"'nrt])+`

// breakRules find a value that a line break, real or escaped, or an
// escaped tab puts after its key (password:\nS, --token\tS,
// Authorization: Basic\nS): cut into segments, the key would end one and
// its value start the next. A value is cut at the next key (values), and
// one that keep says is no credential (prose) is kept.
var breakRules = []struct {
	re   *regexp.Regexp
	keep func(v string) bool
}{
	{regexp.MustCompile(`(?i)(` + `[\w.-]*` + secretKeys + `\\?["']?(?:[ \t]|\\t)*(?:=>|[:=])` + breakGap + `)` + unquoted), nil},
	{regexp.MustCompile(`(` + envLeft + `(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+(?:[ \t]|\\t)*[=:]` + breakGap + `)` + unquoted), nil},
	{regexp.MustCompile(`(?i)(` + flagKey + breakGap + `)(?:[^\s"'\\-]|-[^\s-])(?:[^\s"'\\]|\\[^\s"'nrt])*`), nil},
	{regexp.MustCompile(`(?i)(\bbearer` + breakGap + `)[A-Za-z0-9._~+/=-]+`), nil},
	{regexp.MustCompile(`(?i)(\bbasic` + breakGap + `)[A-Za-z0-9._~+/=-]+`), func(v string) bool { return !tokenLike(v) }},
	{regexp.MustCompile(`(` + envLeft + `[A-Z0-9]+(?:_[A-Z0-9]+)*_(?:TOKEN|SECRETS?|PASSW(?:OR)?DS?|PASSPHRASE|PWD|KEYS?|CREDENTIALS?|AUTH|SIG|SIGNATURE|SAS|PASS)` + breakGap + `)[^\s=:"'\\]+`), func(v string) bool { return !tokenLike(v) }},
}

// keyedQuotedRules is how many of quotedRules, after the 3 of compound
// names, are a key's and its separator's (keySepGap).
const keyedQuotedRules = 3

// quotedValues is s with each match of re replaced by with. When keyed,
// a quoted "value" on the line after its key's that is a key itself (a
// ":", "=" or "=>" follows it: pass:\n"credentials": "…") is kept, and
// searched again from its quote.
func quotedValues(s string, re *regexp.Regexp, with string, keyed bool) string {
	var b strings.Builder
	for pos := 0; ; {
		m := re.FindStringSubmatchIndex(s[pos:])
		if m == nil {
			if pos == 0 {
				return s
			}
			b.WriteString(s[pos:])
			return b.String()
		}
		if rest := strings.TrimLeft(s[pos+m[1]:], " \t"); keyed && rest != "" && (rest[0] == ':' || rest[0] == '=') &&
			lineBroken(s[pos+m[2]:pos+m[3]]) {
			b.WriteString(s[pos : pos+m[3]])
			pos += m[3]
			continue
		}
		b.WriteString(s[pos : pos+m[0]])
		b.Write(re.ExpandString(nil, with, s[pos:], m))
		pos += m[1]
	}
}

// lineBroken is whether s holds a line break, real or escaped.
func lineBroken(s string) bool {
	return strings.ContainsAny(s, "\r\n") || strings.Contains(s, `\n`) || strings.Contains(s, `\r`)
}

// escValue is an unquoted value with an escape in it (ab\nS): b608d2518
// took the escape and what follows it, to a space, into the value; so
// does escRules, before the text is cut at the escape. Escapes the value
// starts or ends in are no part of it (breakRules take a value after an
// escape).
const (
	escValueChar = `(?:[^\s"',;&}\\]|\\[^\s"'])`
	escValue     = `[^\s"',;&}\\]` + escValueChar + `*?(?:\\[nrt])+[^\s"',;&}\\]` + escValueChar + `*`
)

// escRules find an unquoted value with an escape in it after its key, as
// b608d2518 did: a key that names a secret and its separator, a flag,
// NAME_THAT_NAMES_A_SECRET and a space. A value is cut at the next key
// (values), and one that keep says is no credential is kept.
var escRules = []struct {
	re   *regexp.Regexp
	keep func(v string) bool
}{
	{regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `\\?["']?` + sep + `(?:\\?["'])?)` + escValue), nil},
	{regexp.MustCompile(`(?i)(` + flagKey + `\s+)(?:[^\s"'\\-]|-[^\s-])` + escValue), nil},
	{regexp.MustCompile(`(` + envLeft + `[A-Z0-9]+(?:_[A-Z0-9]+)*_(?:TOKEN|SECRETS?|PASSW(?:OR)?DS?|PASSPHRASE|PWD|KEYS?|CREDENTIALS?|AUTH|SIG|SIGNATURE|SAS|PASS)[ \t]+)[^\s=:"'\\]` + escValue), func(v string) bool { return !tokenLike(v) }},
}

// envLineRE is a compound environment name and its unquoted value, to the
// end of its line, escapes and all, as b608d2518 took it.
var envLineRE = regexp.MustCompile(`(?m)(` + envLeft + `(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*[=:][ \t]*)[^"'\s][^\r\n]*`)

// beforeSegments replaces, in the whole text, what a cut into segments
// would split: a quoted value after a key (quotedRules), a value a line
// break or an escaped tab puts after its key (breakRules), and an
// unquoted value with an escape in it (escRules, envLineRE).
func beforeSegments(s string) string {
	if !keyHintRE.MatchString(s) {
		return s
	}
	for i, r := range quotedRules {
		s = quotedValues(s, r.re, r.with, i >= 3 && i < 3+keyedQuotedRules)
		if i == 2 {
			// A compound name's unquoted value too, before any other
			// key's, as b608d2518 did.
			s = envLineRE.ReplaceAllString(s, "${1}"+Mark)
		}
	}
	for _, r := range breakRules {
		s = values(s, r.re, r.keep)
	}
	for _, r := range escRules {
		s = values(s, r.re, r.keep)
	}
	return s
}

// envSecret is a NAME_THAT_NAMES_A_SECRET and its value, separated by
// spaces or tabs (an environment dump); its value is replaced when it has
// a credential's shape (tokenLike), so prose naming the variable stays.
var envSecretRE = regexp.MustCompile(`(` + envLeft + `[A-Z0-9]+(?:_[A-Z0-9]+)*_(?:TOKEN|SECRETS?|PASSW(?:OR)?DS?|PASSPHRASE|PWD|KEYS?|CREDENTIALS?|AUTH|SIG|SIGNATURE|SAS|PASS)[ \t]+)([^\s=:]\S*)`)

// keyValue is a key that names a secret, then its value: HF_TOKEN=…,
// "password": …, sig=…, AccountKey=…; not max_tokens=…, whose key does
// not end in one. The value ends at an escaped quote (\" closes a nested
// one); any other backslash is part of it (values).
var keyValueRE = regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `\\?["']?` + sep + `(?:\\?["'])?)(?:[^\s"',;&}\\]|\\[^\s"'])+`)

// trailingKeyRE is what ends a text when a value, a header's value, a
// URL's query or a userinfo span ran on into the next key (abc/token: v,
// ?y=1;Proxy-Authorization: v): a key that names a secret and its
// separator, a flag that names one, a NAME_THAT_NAMES_A_SECRET, Bearer,
// Basic or docker (of docker login), then any spaces.
var trailingKeyRE = regexp.MustCompile(`(?i:(?:[\w.-]*` + secretKeys + `\\?["']?\s*(?:=>|[:=])|--?[\w-]*` + secretKeys + `|\b(?:bearer|basic)|docker)\s*$)` +
	`|` + envLeft + `(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*[=:]\s*$` +
	`|` + envLeft + `[A-Z0-9]+(?:_[A-Z0-9]+)*_(?:TOKEN|SECRETS?|PASSW(?:OR)?DS?|PASSPHRASE|PWD|KEYS?|CREDENTIALS?|AUTH|SIG|SIGNATURE|SAS|PASS)\s*$`)

// innerKey is one of the same keys within a value, after a boundary (a
// space, a bracket, a parenthesis, a brace, a comma, a semicolon, a quote
// or an "="), its value after it: a value that ran on into the next key
// and its value (--password=v{[docker login -p v, password%3Dv{,--api-key
// 'v'). Group 1 is the key.
// innerKey is the alternation of innerKeyRE's keys.
var innerKey = `(?i:[\w.-]*` + secretKeys + `\\?["']?\s*(?:=>|[:=]|%3[ad])|--?[\w-]*` + secretKeys + `[\s=]|(?:bearer|basic)\s|docker[ \t]+login\b)|\b(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*[=:]|\b[A-Z0-9]+(?:_[A-Z0-9]+)*_(?:TOKEN|SECRETS?|PASSW(?:OR)?DS?|PASSPHRASE|PWD|KEYS?|CREDENTIALS?|AUTH|SIG|SIGNATURE|SAS|PASS)[ \t]`

// startKeyRE is one of innerKey's keys at the start of a text.
var startKeyRE = regexp.MustCompile(`^(?:` + innerKey + `)`)

var innerKeyRE = regexp.MustCompile(`(?:[` + bnd + `]|\\[nrt])(` + innerKey + `)`)

// boundaries are the one-byte boundaries innerKeyRE takes before a key;
// backOff steps over these and an escape (\n, \r, \t).
const boundaries = " \t\v\f\x00[](){},;\"'="

// cutTrailing is where v's trailing key starts (trailingKeyRE), its
// secret word's start (keyAt); len(v) if it has none. A value that is a
// key (pass:\nGITHUB_TOKEN v) is cut to nothing: the key is left for its
// own pattern.
func cutTrailing(v string) int {
	end := len(v)
	if k := trailingKeyRE.FindStringIndex(v); k != nil {
		end = keyAt(v, k[0])
	}
	return backOff(v, end)
}

// wordKeyRE is a key that names a secret and its separator, at the start
// of the text: its secret word is group 1.
var wordKeyRE = regexp.MustCompile(`(?i)^[\w.-]*(` + secretKeys + `)\\?["']?\s*(?:=>|[:=]|%3[ad])`)

// keyAt is where a value that ran into the key at v[k] is cut: at the
// key's secret word (the "key" of x-api-key:), as the letters before it
// may be the value's own, glued to it (abcpassword: is abc, then
// password:). What is cut off is redacted with the value; the key's
// pattern still finds the rest.
func keyAt(v string, k int) int {
	if m := wordKeyRE.FindStringSubmatchIndex(v[k:]); m != nil {
		return k + m[2]
	}
	return k
}

// backOff moves end back over the boundaries before it, so the key at end
// keeps the boundary its own pattern needs; not into a Mark (its "]").
func backOff(v string, end int) int {
	for end > 0 && end < len(v) && !strings.HasSuffix(v[:end], Mark) {
		switch {
		case strings.IndexByte(boundaries, v[end-1]) >= 0:
			end--
		case strings.HasSuffix(v[:end], `\t`), strings.HasSuffix(v[:end], `\n`), strings.HasSuffix(v[:end], `\r`):
			end -= 2
		default:
			return end
		}
	}
	return end
}

// cutAtKey is how much of v is a value: all of it, or up to the first key
// it ran into, after its start (innerKeyRE), or at its end
// (trailingKeyRE). What follows is left for its own pattern; segment runs
// until nothing changes, so it is found whichever pass finds it.
func cutAtKey(v string) int {
	if k := innerKeyRE.FindStringSubmatchIndex(v); k != nil {
		v = v[:backOff(v, keyAt(v, k[2]))]
	}
	return cutTrailing(v)
}

// redactValue is value v redacted: Mark, and when v ran on into other
// keys (innerKeyRE), each of them, its boundary kept, followed by Mark
// for its own value; a key it ends in (trailingKeyRE) is kept. One pass:
// the keys are found together, so a long value is not scanned again per
// key.
func redactValue(v string) string {
	end := cutTrailing(v)
	head := v[:end]
	var b strings.Builder
	prev := 0
	for _, k := range innerKeyRE.FindAllStringSubmatchIndex(head, -1) {
		at := backOff(head, keyAt(head, k[2]))
		if at > prev {
			b.WriteString(Mark)
		}
		if at < prev {
			at = prev
		}
		b.WriteString(head[at:k[3]])
		prev = k[3]
	}
	if prev < len(head) {
		b.WriteString(Mark)
	}
	return b.String() + v[end:]
}

// values replaces the value in each match of re (from group 1's end to
// the match's end) by redactValue, unless keep says to keep it: a value
// that ran on into the next keys (password=abc/token: v, the value cut at
// a space) leaves those keys as keys of their own. A key the value ends
// in is searched again, as its value follows it; a value is not scanned
// again per key.
func values(s string, re *regexp.Regexp, keep func(v string) bool) string {
	var b strings.Builder
	for pos := 0; ; {
		m := re.FindStringSubmatchIndex(s[pos:])
		if m == nil {
			b.WriteString(s[pos:])
			return b.String()
		}
		valStart, end := pos+m[3], pos+m[1]
		if v := s[valStart:end]; startKeyRE.MatchString(v) && keyAt(v, 0) == 0 {
			// The "value" is a key (pass:\nMY_PASSWORD_FILE={…}), not
			// letters glued to one (abcpassword:): it is left for its
			// own pattern, searched again from it.
			b.WriteString(s[pos:valStart])
			pos = valStart
			continue
		}
		if keep != nil && keep(s[valStart:end]) {
			b.WriteString(s[pos:end])
			pos = end
			continue
		}
		end = valStart + cutTrailing(s[valStart:end])
		b.WriteString(s[pos:valStart])
		b.WriteString(redactValue(s[valStart:end]))
		pos = end
	}
}

// String is s with its URLs cut to scheme, host and path, and anything
// else that looks like a credential replaced by Mark. It is idempotent.
//
// What spans lines (a private key, a run of base64 lines, a YAML block
// scalar, an array or an object under a secret key) is replaced first
// (multiLine); then what a cut at a line break would split
// (beforeSegments); then the text is cut into segments at its line
// breaks, real (\n, \r\n, \r) or escaped (the two characters \n, \r,
// \r\n), each segment is redacted alone (segment), and the separators are
// put back as they were. A text over maxLen is capped.
func String(s string) string {
	if s == "" {
		return s
	}
	if len(s) > maxLen {
		return capped(s)
	}
	// Terminal escapes are removed in one pass; one that removing another
	// joined ("\x1b[\x1b[mm") is not removed, as its final byte may be a
	// key's first letter: the ESC bytes left are, so what is left is
	// stable and String idempotent.
	s = ansiRE.ReplaceAllString(s, "")
	if strings.Contains(s, "\x1b[") {
		s = strings.ReplaceAll(s, "\x1b", "")
	}
	// A pass can leave what the next takes further: a value redacted to
	// a segment's end, its terminator taken with it, may now run on past
	// an escape, as escRules read it. Passes run until one changes
	// nothing (at most redactPasses), so String is idempotent: what it
	// returns, a pass returns unchanged. It only ever redacts more.
	for i := 0; i < redactPasses; i++ {
		out := redactPass(s)
		if out == s {
			return out
		}
		s = out
	}
	return s
}

// redactPasses bounds String's passes. TestStringProperties and
// FuzzStringNoLeak hold String idempotent within it.
const redactPasses = 4

// redactPass is one pass of String over a text with no terminal escapes.
func redactPass(s string) string {
	s = bySegment(beforeSegments(multiLine(s)), segment)
	// A compound name a value ran into is kept, and its value redacted to
	// its segment's end; it is to its line's end (envLineRE), as String
	// of the result would take it.
	return envLineRE.ReplaceAllString(s, "${1}"+Mark)
}

// maxLen is the longest text String redacts whole; of a longer one it
// keeps a head and a tail of capHalf bytes each, at most, redacted, and
// says how many bytes it left out between them (capped).
const (
	maxLen  = 64 << 10
	capHalf = 32<<10 - 64
)

// capped is a text longer than maxLen, redacted: its head and its tail,
// each redacted alone, with how many bytes were left out between them.
// The head ends at its last line break (else its last space), and the
// tail starts after its first (else its first space): the line or word
// the cut went through, part of a value perhaps whose key was left out,
// is left out with it. With neither, that part is left out whole. What
// is left out is never written: a time and an output bounded whatever
// the text's length, and String of the result is the result (it is
// under maxLen).
func capped(s string) string {
	head, tail := s[:capHalf], s[len(s)-capHalf:]
	if k := strings.LastIndexAny(head, "\r\n"); k >= 0 {
		head = head[:k+1]
	} else if k := strings.LastIndexAny(head, " \t"); k >= 0 {
		head = head[:k+1]
	} else {
		head = ""
	}
	if k := strings.IndexAny(tail, "\r\n"); k >= 0 {
		tail = tail[k:]
	} else if k := strings.IndexAny(tail, " \t"); k >= 0 {
		tail = tail[k:]
	} else {
		tail = ""
	}
	omitted := len(s) - len(head) - len(tail)
	return String(head) + "[" + strconv.Itoa(omitted) + " bytes omitted]" + String(tail)
}

// keyHintRE is a word every key, flag, header and variable name String
// finds holds (case aside): a text with none of them has none of those,
// and their patterns are not run on it.
var keyHintRE = regexp.MustCompile(`(?i)token|secret|pass|pwd|key|credential|auth|cookie|sig|sas|docker|bearer|basic`)

// multiLine replaces what spans lines: private keys and their bodies, runs
// of base64 lines, YAML block scalars and arrays or objects under a key
// that names a secret.
func multiLine(s string) string {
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
	if !keyHintRE.MatchString(s) {
		return s
	}
	// A header's line break, "\r", is in its match, so a header on the
	// next line after a lone "\r" is found on a second pass.
	s = blockScalars(blockScalars(s))
	s = escBlockScalarRE.ReplaceAllString(s, "${1}"+Mark)
	return structuredValues(s)
}

// bySegment is s with f applied to each of its segments: the text between
// its separators (sepLen), which are kept byte for byte.
func bySegment(s string, f func(string) string) string {
	var b strings.Builder
	start := 0
	for i := 0; i < len(s); {
		if strings.HasPrefix(s[i:], `\\`) {
			i += 2 // an escaped backslash: what follows it is not an escape
			continue
		}
		n := sepLen(s, i)
		if n == 0 {
			i++
			continue
		}
		b.WriteString(f(s[start:i]))
		b.WriteString(s[i : i+n])
		i += n
		start = i
	}
	if start == 0 {
		return f(s)
	}
	b.WriteString(f(s[start:]))
	return b.String()
}

// sepLen is the length of the separator at s[i], or 0: a real line break
// (\n, \r\n, \r) or an escaped one (the characters \n, \r\n, \r). An
// escaped tab is a space, not a separator; an escaped backslash (\\) is
// skipped by bySegment, so \\n and C:\\tmp are not separators either.
func sepLen(s string, i int) int {
	switch s[i] {
	case '\n':
		return 1
	case '\r':
		if i+1 < len(s) && s[i+1] == '\n' {
			return 2
		}
		return 1
	case '\\':
		if i+1 >= len(s) {
			return 0
		}
		switch s[i+1] {
		case 'n':
			return 2
		case 'r':
			if strings.HasPrefix(s[i+2:], `\n`) {
				return 4
			}
			return 2
		}
	}
	return 0
}

// segment redacts one segment: a line, with no separator in it.
func segment(s string) string {
	// A value cut at the next key leaves that key to a pass that may have
	// run already: run again until nothing changes (at most
	// segmentPasses). A segment with nothing to redact takes one pass.
	for i := 0; i < segmentPasses; i++ {
		out := segmentOnce(s)
		if out == s {
			return out
		}
		s = out
	}
	return s
}

// segmentPasses bounds segment's passes: each pass cuts off at least one
// key's value, and a text with more keys than that glued value to value
// is redacted from where the last pass stopped.
const segmentPasses = 4

// segmentOnce is one pass of segment.
func segmentOnce(s string) string {
	if s == "" {
		return s
	}
	s = userinfoRE.ReplaceAllString(s, "${1}"+Mark+"@")
	s = slashedUserinfos(s)
	s = secretEnvNameWholeRE.ReplaceAllString(s, "${1}"+Mark)
	s = urlRE.ReplaceAllStringFunc(s, allowURL)
	s = barePaths(s)
	if !keyHintRE.MatchString(s) {
		// No key, flag, header or variable name to find: tokens by their
		// shape only.
		return patterns[len(patterns)-1].re.ReplaceAllString(s, Mark)
	}
	s = headerValues(s)
	s = basicRE.ReplaceAllStringFunc(s, func(m string) string {
		sm := basicRE.FindStringSubmatch(m)
		if !tokenLike(sm[2]) {
			return m
		}
		return sm[1] + Mark
	})
	for i, p := range patterns {
		if i == keyValueAt {
			s = values(s, keyValueRE, nil)
		}
		if !p.cut {
			s = p.re.ReplaceAllString(s, p.with)
			continue
		}
		s = values(s, p.re, nil)
	}
	return values(s, envSecretRE, func(v string) bool { return !tokenLike(v) })
}

// barePaths replaces the query and fragment of each barePath, to the
// next key it ran into (cutAtKey).
func barePaths(s string) string {
	return barePathRE.ReplaceAllStringFunc(s, func(m string) string {
		sm := barePathRE.FindStringSubmatchIndex(m)
		query := m[sm[5]:]
		return m[:sm[5]] + "?" + Mark + query[cutAtKey(query):]
	})
}

// keyValueAt is where in patterns the keyValues run (values): after
// Bearer, before the URL-encoded values.
const keyValueAt = 1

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
// that names a secret: the lines indented past the key's column, blank
// lines among them, up to the first that is not. Lines end in "\n",
// "\r\n" or a lone "\r". The key's column is past a sequence entry's
// "- " (- secret: |); a key within a line (text before it) has no column
// of its own, so its first line is the value's, however deep.
func blockScalars(s string) string {
	ms := blockScalarRE.FindAllStringSubmatchIndex(s, -1)
	if ms == nil {
		return s
	}
	var b strings.Builder
	last := 0
	for _, m := range ms {
		if m[2] < last { // its key is in the last value (a "\r" may start a match)
			continue
		}
		key := s[m[2]:m[3]]
		// Text before the key on its line, but a sequence entry's "- ",
		// which the key's column is past.
		prefix := s[m[6]:m[7]] + s[m[8]:m[9]]
		inLine := prefix != "" && strings.TrimRight(prefix, " \t") != "-"
		indent := (m[5] - m[4]) + len(prefix)
		b.WriteString(s[last:m[2]] + key + Mark)
		end, body := m[10], false // the value ends before its header's line break, at least
		for pos := m[10]; pos < len(s); {
			br := lineBreak(s, pos)
			if br == 0 {
				break
			}
			next := pos + br
			lineEnd := len(s)
			if k := strings.IndexAny(s[next:], "\r\n"); k >= 0 {
				lineEnd = next + k
			}
			line := s[next:lineEnd]
			if strings.TrimSpace(line) != "" {
				in := len(line) - len(strings.TrimLeft(line, " \t"))
				if !body && inLine {
					indent = min(indent, in-1)
				} else if in <= indent {
					break
				}
				body = true
				end = lineEnd
			}
			pos = lineEnd
		}
		last = end
	}
	return b.String() + s[last:]
}

// lineBreak is the length of the line break at s[i]: 2 for "\r\n", 1 for
// "\n" or a lone "\r", 0 for none.
func lineBreak(s string, i int) int {
	switch {
	case i >= len(s):
		return 0
	case s[i] == '\n':
		return 1
	case s[i] == '\r' && i+1 < len(s) && s[i+1] == '\n':
		return 2
	case s[i] == '\r':
		return 1
	}
	return 0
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
	// The next key bounds the value, and so every search below: a line of
	// many headers is not searched to its end once per header.
	end := len(line)
	if k := innerKeyRE.FindStringSubmatchIndex(line); k != nil {
		end = backOff(line, keyAt(line, k[2]))
	}
	if k := strings.Index(line[:end], " | "); k >= 0 {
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
	end = cutTrailing(line[:end])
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
		query := tail[q:]
		tail = tail[:q] + "?" + Mark + query[cutAtKey(query):]
	}
	return scheme + authority + tail
}

// slashedUserinfos is s with the userinfo of each URL whose password
// holds a "/" (slashedUserinfo) replaced; userinfoRE covers a password
// without one. Each "//" starts a URL, with a scheme or none
// (//user:pa/ss@host/p), even inside a span that held no userinfo. Its
// span runs to a space, a quote, an angle bracket or the segment's end;
// a "\" is in it, so a password holding a "/" and a "\" is found. A span
// that ends in the next key (cutTrailing) leaves that key. Only the
// userinfo is replaced: urlRE still ends a URL's query at a "\".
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
		if start-2 < last {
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
			at = start + cutTrailing(s[start:spanStop])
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
