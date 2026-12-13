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
// first. A JSON \u escape of punctuation (\u0026, \u0022, \u0027, \u003c,
// \u003e) is read both as written and decoded, at a JSON depth (a run of
// 1, 2, 4, … backslashes before it), when decoding may find more
// (decodedMayAdd), and what either reading finds is replaced (stepViews,
// unionOf): decoding only adds to what is replaced.
//
// String is two redactors, their results united (step): b608d2518's,
// frozen (b608.go), over the whole text, and extra, the one after it, over
// the same text; whatever the first replaces stays replaced, by
// construction. extra finds what an escape or a quote hid from the
// first: in the whole text, a quoted value after a key, to its closing
// quote, whatever escapes it holds (\n, \t, \"); a value a line break,
// real or escaped, or an escaped tab puts after its key (password:\nv);
// an unquoted value with an escape in it (sig=ab\nv, to a space); and a
// compound variable's unquoted value (DB_PASSWORD_ENC=…), to its line's
// end. Then the text is redacted a segment at a time, between its line
// breaks, real or escaped (\n, \r, \r\n; an escaped tab is a space, and
// \\ escapes no "n" or "t"). A key starts a segment or follows a
// boundary: a space of any kind (\v, NUL, U+2028 and U+2029 among them),
// a bracket, a parenthesis, a brace, a comma, a semicolon, a quote or an
// "="; its separator is =, :, => or a URL-encoded = or : (%3D, %3A); a
// flag follows any character but a word's. A value that ran on into the
// next key stops at its secret word (abcpassword: is abc, then
// password:), and that key's value is found too. A text with no key in
// it (extraHint) is left to b608d2518's redactor.
//
// Both run over the whole text, whatever its length, in linear time: no
// part of a text is redacted apart from the rest, as a value's key may be
// anywhere before it. Nothing is left out.
//
// TestStringProperties holds String to this over generated texts (their
// quoted secrets holding separators): no planted secret is left, String
// is idempotent, and its time is linear. TestStringNoRegressionFromB608,
// TestStringGen4 and TestStringKeepsOnlyWhatB608Keeps hold it to
// b608d2518's redactor (b608.go): over five generators, no secret it
// redacts is left, which the construction makes so.
//
// Known limits: a key ending in "key" names a secret, so a cache key's
// value (cache_key=…) is replaced too; a bare line of 60 to 76 base64
// characters is taken for a key's body, so a 64-hex digest alone on its
// line is replaced, and one whose lines are escaped (\n) is not; a
// credential of no known shape (a bare password, a DSN's, curl -u's) is
// kept, and so is a token of a known shape cut by an escape; an
// environment name glued to capitals before it (abcXYZAPI_TOKEN) is part
// of them; a quoted value after a key that holds that key's own quoted
// value (pass: '--api-key 'v') ends at the inner quote; what
// b608d2518's redactor takes past a value (a sequence entry's YAML block
// and the key after it) stays taken; a \u escape after a run of
// backslashes that is no JSON depth (3, 5, …) is not decoded, nor is a
// value whose quotes are written as an escaped "'" (\'password\':\'v\')
// read past a decoded "'" inside it. A text with a key in it costs about
// three times what it cost b608d2518's redactor alone (BenchmarkString),
// as its redactor runs again to know String is done; a text with a \u
// escape of punctuation next to a key, a flag, a token's shape or an
// escaped line break, or in a URL's path, is read decoded too, at about
// twice the cost.
package redact

import (
	"encoding/json"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// Mark replaces what String removes.
const Mark = "[REDACTED]"

// url matches a URL: a scheme, then everything to a space, a quote or an
// angle bracket. Its parts are split in allowURL.
//
// A JSON escape of "&", "<" or ">" (\u0026, at any depth: urlEscPunct) is
// part of it, as the character it stands for is: a query Go's
// encoding/json wrote is one query, read as written or decoded.
var urlRE = regexp.MustCompile(`(?i)\b[a-z][a-z0-9+.-]{1,15}://(?:[^\s"'<>\x60\\]|` + urlEscPunct + `)+`)

// urlEscPunct is a JSON escape of "&", "<" or ">" at any depth.
const urlEscPunct = `\\+[uU]00(?:26|3[cCeE])`

// userinfo is a URL's userinfo, with a scheme of any length or none
// (//user:pass@host): the user, then the password to the "@", whatever
// it holds but a space, a quote or a "/" (#, ? and \ included).
var userinfoRE = regexp.MustCompile(`(?i)((?:\b[a-z][a-z0-9+.-]*:)?//[^\s/?#@:"'<>\\]*:)[^\s/@"'<>]+@`)

// secretEnvNameWhole is an environment name with a secret word inside it,
// not only at its end (SECRET_KEY_BASE, DB_PASSWORD_ENC), and its whole
// unquoted value, to the segment's end (a value, an array or an object,
// and what follows it on its line; a quoted one is quotedRules'). Its end
// cannot be told, and taking the rest keeps String idempotent: its own
// output (NAME=[REDACTED]) is the same shape as text that holds more
// after the mark.
var secretEnvNameWholeRE = regexp.MustCompile(`(` + envLeft + `(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*` + sepChar + `[ \t]*)[^"'\s].*`)

// secretEnvWords are the secret words secretEnvName finds inside a name.
const secretEnvWords = `(?:SECRETS?|PASSWORDS?|PASSWD|TOKENS?|API_?KEYS?|PRIVATE_KEYS?|CREDENTIALS?)`

// barePath matches a path with a query or a fragment and no scheme (an
// HTTP probe's path, a request line's target): the path is kept.
var barePathRE = regexp.MustCompile(`(^|[\s"'(=:,\[])(/[^\s?#"'<>\x60\\]*)[?#](?:[^\s"'<>\x60\\]|` + urlEscPunct + `)*`)

// secretKeys is how a key that names a secret ends: singular or plural
// (keys, secrets, passwords; not tokens, so max_tokens stays).
const secretKeys = `(?:token|secrets?|passw(?:or)?ds?|passphrase|pwd|keys?|credentials?|authorization|auths?|cookies?|sig|signature|sas|dockerconfigjson|dockercfg|(?:\b|_|\\[nrt])pass)`

// sep is what separates a key from its value: = or :, or Ruby's =>.
const sep = `\s*(?:=>|` + sepChar + `)\s*`

// sepChar is a one-character separator, = or :, plain or URL-encoded
// (%3D, %3A, either case): a key's value follows either.
const sepChar = `(?:[:=]|%3[ADad])`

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
var blockScalarRE = regexp.MustCompile(`(?im)(?:^|\r)(([ \t]*)((?:[^\r\n]*?(?:[^\w\r\n.-]|\\[nrt]))?)((?:-[ \t]+)?)["']?[\w.-]*` + secretKeys + `\\*["']?[ \t]*:[ \t]*)[|>][-+0-9]*` + yamlHeaderComment + `[ \t]*(\r\n|\r|\n|$)`)

// yamlHeaderComment is a comment a YAML block scalar's header may end in
// (password: | # note): a "#", to its line's end. YAML wants a space
// before it; a "#" glued to the indicator (|#x) is taken as one too, so
// the lines after it are redacted rather than left.
const yamlHeaderComment = `(?:[ \t]*#[^\r\n]*)?`

// escBlockScalar is a YAML block scalar under a key that names a secret,
// in text whose line breaks are escaped at any depth (secret: |\n  v\n
// more, secret: |\\n  v): its value is the indented lines that follow,
// each after an escaped line break (escLineBreak).
var escBlockScalarRE = regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `\\*["']?[ \t]*:[ \t]*[|>][-+0-9]*` + escYAMLHeaderComment + `[ \t]*)` +
	`(?:` + escLineBreak + `[ \t]+(?:[^\\\r\n]|\\+[^nr\\\r\n])*)+`)

// escLineBreak is a line break escaped once or more (\n, \\n, \\r\\n:
// YAML in a JSON string, in a JSON string, …): a run of backslashes
// before n or r is one at any depth.
const escLineBreak = `(?:\\+r\\+n|\\+n|\\+r)`

// escYAMLHeaderComment is yamlHeaderComment in text whose line breaks are
// escaped: to the next escaped line break.
const escYAMLHeaderComment = `(?:[ \t]*#(?:[^\\\r\n]|\\+[^nr\\\r\n])*)?`

// structured is a key that names a secret, then an array or an object:
// its whole value is replaced, however it nests or wraps.
var structuredRE = regexp.MustCompile(`(?i)[\w.-]*` + secretKeys + `\\*["']?` + sep + `([\[{])`)

// header is an Authorization or Cookie header's name: its value is
// replaced to its closing quote, " | " or its line's end (headerValue).
var headerRE = regexp.MustCompile(`(?im)\b(?:(?:proxy-)?authorization\\*["']?[ \t]*(?:[:=]|%3[ad])[ \t]*|(?:set-)?cookie[ \t]*:[ \t]*)`)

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
	keySepGap    = `[\w.-]*` + secretKeys + `\\*["']?` + gap + `(?:=>|` + sepChar + `)` + gap
	envWholeKey  = envLeft + `(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+(?:[ \t]|\\t)*` + sepChar + gap
	flagKey      = flagLeft + `-?[\w-]*` + secretKeys
	dockerPassKy = `docker[ \t]+login\b[^\r\n]*?(?:[\s\v\x00\x{85}\x{2028}\x{2029}]|\\[nrt])(?:-p|--password)`
)

// The quoted values quotedRules replace: "…" and '…', each to its
// closing quote, escapes (\" \n \t \\) inside it, or to its line's end
// when it is not closed on it; and \"…\" (JSON nested in a JSON string),
// read token by token so that its own escaped quotes (\\\") and
// backslashes (\\\\) do not close it. The closing quote is kept (group
// 2), and so is a "\r" before the line's end (group 3), when the value has
// one: only the value is replaced, nothing written that was not there.
//
// sqValue reads a backslash and what follows it as one escape, as the
// text's own quoting does: an odd run of backslashes before a quote
// escapes it, an even run is escaped backslashes and the quote closes the
// value (token='C:\\' password='v'). In a JSON string the same value's
// backslashes are doubled, and an even run escapes the quote ("token:
// 'a\\'b'"): sqValueDeep reads any run before a quote as escaping it.
// Which one the text is cannot be told from the value, so each step
// redacts what either finds (stepView.step, deepValues).
const (
	dqValue     = `"(?:[^"\\\r\n]|\\.)*(?:(")|\\?(\r?)$)`
	sqValue     = `'(?:[^'\\\r\n]|\\.)*(?:(')|\\?(\r?)$)`
	sqValueDeep = `'(?:[^'\\\r\n]|\\+[^'\\\r\n]|\\+')*(?:(')|\\*(\r?)$)`
	ndValue     = `\\"(?:\\\\\\\\|\\\\\\"|\\\\[^\\"\r\n]|\\[^\\"\r\n]|[^\\"\r\n])*(?:(\\")|\\?(\r?)$)`
)

// mdValue is a value quoted by q whose quotes are escaped (\\\"…\\\": JSON
// in a JSON string in a JSON string, or %q of an error that quotes JSON),
// opened by a run of k backslashes and q (its rule's group 1). A quote
// escaped deeper than its own is part of it, as is the other quote
// (horse's); one escaped as deep or less closes it (group 2: its own
// string's end, or the end of one around it). A quote not escaped at all
// (none, or only escaped backslashes before it) is no quote of its string
// or of one around it: the value is unclosed, and an unclosed value runs
// to its line's end (group 4 is its \r), so a record a broken quote ran
// into goes with it. The close is group 3, named close (quotedValues).
//
// Deeper is read as JSON decodes a run of r backslashes before q: when k
// is 2^d-1 (JSON nested d deep), r = m(2k+2)+2k+1 (m escaped backslashes,
// then a quote one level deeper), and not escaped is r even; any other k,
// deeper is r > k and not escaped is r = 0. A run of backslashes is read whole: the value's other parts do
// not end in one. k < 0 is any depth: closed by any run before q.
//
// A value that is Mark already is closed by the quote after it, however
// it is escaped (group 2): String's next pass reads its own output, where
// another rule may have written the close as it reads it.
func mdValue(q string, k int) string {
	inner, close := `\\{`+strconv.Itoa(k+1)+`,}`+q, `\\{1,`+strconv.Itoa(k)+`}`+q
	switch {
	case k < 0:
		inner, close = `\\+[^`+q+`\\\r\n]`, `\\+`+q
	case k&(k+1) == 0:
		inner, close = `(?:\\{`+strconv.Itoa(2*k+2)+`})*\\{`+strconv.Itoa(2*k+1)+`}`+q, `\\(?:\\\\)*`+q
	}
	return `(?:` + regexp.QuoteMeta(Mark) + `(\\*` + q + `)|(?:[^` + q + `\\\r\n]|\\+[^` + q + `\\\r\n]|` + inner +
		`)*(?:(?P<close>` + close + `)|[^\r\n]*?(\r?)$))`
}

// escapedQuotedRule is a rule of escapedQuotedRulesAt: keyed is whether its
// key is keySepGap's (quotedValues).
type escapedQuotedRule struct {
	re    *regexp.Regexp
	keyed bool
}

// maxEscapeDepth is the deepest escape escapedQuotedRulesAt reads a value's
// depth at (JSON nested 5 times is 31 backslashes); a value opened deeper
// is closed by any escaped quote (mdValue's k < 0).
const maxEscapeDepth = 32

// escapedQuotedRulesAt are the rules that replace, before quotedRules, a
// value opened by a run of k backslashes and a quote (k < 0: any run),
// after each key of quotedRules, for each quote. The key's own closing
// quote may be escaped any number of times (keySepGap's \\*). Go's
// regexp has no backreference, so each depth has its rules, compiled
// the first time a text holds it (escapeDepths).
func escapedQuotedRulesAt(k int) []escapedQuotedRule {
	c := &escapedRuleCache[k+1]
	c.once.Do(func() {
		run := `\\+`
		if k >= 0 {
			run = `\\{` + strconv.Itoa(k) + `}`
		}
		for i, key := range []string{envWholeKey, `(?i:` + keySepGap + `)`, `(?i:` + flagKey + `(?:(?:\s|\\[nrt])+|=` + gap + `))`,
			`(?i:` + dockerPassKy + `(?:(?:[ \t]|\\t)+|=))`} {
			for _, q := range []string{`"`, `'`} {
				c.rules = append(c.rules, escapedQuotedRule{regexp.MustCompile(`(?m)(` + key + run + q + `)` + mdValue(q, k)), i == 1})
			}
		}
	})
	return c.rules
}

// escapedRuleCache holds escapedQuotedRulesAt(k) at k+1.
var escapedRuleCache [maxEscapeDepth + 2]struct {
	once  sync.Once
	rules []escapedQuotedRule
}

// escapeDepths are the lengths of the runs of backslashes before a quote
// in s, ascending, those up to maxEscapeDepth; deeper is whether s holds
// a longer one.
func escapeDepths(s string) (depths []int, deeper bool) {
	var seen [maxEscapeDepth + 1]bool
	for i := 0; i < len(s); {
		if s[i] != '\\' {
			i++
			continue
		}
		j := i
		for j < len(s) && s[j] == '\\' {
			j++
		}
		if j < len(s) && (s[j] == '"' || s[j] == '\'') {
			if n := j - i; n <= maxEscapeDepth {
				seen[n] = true
			} else {
				deeper = true
			}
		}
		i = j
	}
	for n, ok := range seen {
		if ok {
			depths = append(depths, n)
		}
	}
	return depths, deeper
}

// quotedRules replace a quoted value after a key that names a secret,
// whole, before the text is cut into segments: a quoted value may hold
// what a segment ends at (an escaped line break), and what follows that
// is still the value. Each keeps its first group.
var quotedRules = quotedRulesWith(sqValue)

// quotedRulesDeep are quotedRules with sqValueDeep for a single-quoted
// value; only those are run (deepValues).
var quotedRulesDeep = quotedRulesWith(sqValueDeep)

// quotedRule is one of quotedRules.
type quotedRule struct {
	re   *regexp.Regexp
	with string
}

// quotedRulesWith are quotedRules, a single-quoted value read by sq.
func quotedRulesWith(sq string) []quotedRule {
	var rules []quotedRule
	// In b608d2518's order: a compound name's first, so a key's quoted
	// value that a quote before it left open does not take it.
	for _, key := range []string{`(` + envWholeKey + `)`, `(?i)(` + keySepGap + `)`,
		`(?i)(` + flagKey + `(?:(?:\s|\\[nrt])+|=` + gap + `))`, `(?i)(` + dockerPassKy + `(?:(?:[ \t]|\\t)+|=))`} {
		rules = append(rules,
			quotedRule{regexp.MustCompile(`(?m)` + key + ndValue), "${1}\\\"" + Mark + "${2}${3}"},
			quotedRule{regexp.MustCompile(`(?m)` + key + dqValue), "${1}\"" + Mark + "${2}${3}"},
			quotedRule{regexp.MustCompile(`(?m)` + key + sq), "${1}'" + Mark + "${2}${3}"})
	}
	return rules
}

// backtickRules replace a value quoted with backticks (Go's raw strings,
// shell substitutions, Markdown) after a key that names a secret, to its
// closing backtick: what it holds ("}", ",", spaces) does not end it.
// Unclosed, it runs to its line's end. keyed is as in escapedQuotedRule.
var backtickRules = func() []escapedQuotedRule {
	var rules []escapedQuotedRule
	for i, key := range []string{`(` + envWholeKey + `)`, `(?i)(` + keySepGap + `)`,
		`(?i)(` + flagKey + `(?:(?:\s|\\[nrt])+|=` + gap + `))`, `(?i)(` + dockerPassKy + `(?:(?:[ \t]|\\t)+|=))`} {
		rules = append(rules, escapedQuotedRule{regexp.MustCompile("(?m)" + key + "`[^`\r\n]*(?:(`)|(\r?)$)"), i == 1})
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
	{regexp.MustCompile(`(?i)(` + `[\w.-]*` + secretKeys + `\\*["']?(?:[ \t]|\\t)*(?:=>|` + sepChar + `)` + breakGap + `)` + unquoted), nil},
	{regexp.MustCompile(`(` + envLeft + `(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+(?:[ \t]|\\t)*` + sepChar + breakGap + `)` + unquoted), nil},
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
//
// The value's close is re's group 2, or its group named close.
func quotedValues(s string, re *regexp.Regexp, with string, keyed bool) string {
	cl := 2
	if i := re.SubexpIndex("close"); i > 0 {
		cl = i
	}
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
		if rest := strings.TrimLeft(s[pos+m[1]:], " \t"); keyed && rest != "" && (rest[0] == ':' || rest[0] == '=' || urlSep(rest)) &&
			lineBroken(s[pos+m[2]:pos+m[3]]) {
			b.WriteString(s[pos : pos+m[3]])
			pos += m[3]
			continue
		}
		if m[2*cl] >= 0 && trailingKeyRE.MatchString(s[pos+m[3]:pos+m[2*cl]]) {
			// Its closing quote follows a key and its separator (token='a
			// \nsecret='v'): it is that key's value's opening quote, past a
			// record's end, not this value's close. This value is not
			// closed: it is replaced to its line's end, as one not closed
			// on its line is, so the next key's value goes with it.
			eol := len(s)
			if k := strings.IndexAny(s[pos+m[3]:], "\r\n"); k >= 0 {
				eol = pos + m[3] + k
			}
			open := s[pos+m[3] : pos+m[3]+1]
			switch {
			case strings.IndexByte(`"'`, s[pos+m[3]-1]) >= 0:
				open = "" // the rule's group 1 holds its opening quote
			case open == `\`:
				open = `\"`
			}
			b.WriteString(s[pos:pos+m[3]] + open + Mark)
			pos = eol
			continue
		}
		b.WriteString(s[pos : pos+m[0]])
		b.Write(re.ExpandString(nil, with, s[pos:], m))
		pos += m[1]
	}
}

// urlSepRE is a URL-encoded separator; urlEndRE, what ends a value after
// one: an encoded "&" or double quote.
var (
	urlSepRE = regexp.MustCompile(`%3[ADad]`)
	urlEndRE = regexp.MustCompile(`%2[26]`)
)

// urlSep is whether s starts with a URL-encoded separator (%3D, %3A).
func urlSep(s string) bool {
	return len(s) >= 3 && s[0] == '%' && s[1] == '3' && strings.IndexByte("ADad", s[2]) >= 0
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
	{regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `\\*["']?` + sep + `(?:\\*["'])?)` + escValue), nil},
	{regexp.MustCompile(`(?i)(` + flagKey + `\s+)(?:[^\s"'\\-]|-[^\s-])` + escValue), nil},
	{regexp.MustCompile(`(` + envLeft + `[A-Z0-9]+(?:_[A-Z0-9]+)*_(?:TOKEN|SECRETS?|PASSW(?:OR)?DS?|PASSPHRASE|PWD|KEYS?|CREDENTIALS?|AUTH|SIG|SIGNATURE|SAS|PASS)[ \t]+)[^\s=:"'\\]` + escValue), func(v string) bool { return !tokenLike(v) }},
}

// envLineRE is a compound environment name and its unquoted value, to the
// end of its line, escapes and all, as b608d2518 took it.
var envLineRE = regexp.MustCompile(`(?m)(` + envLeft + `(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*` + sepChar + `[ \t]*)[^"'\s][^\r\n]*`)

// beforeSegments replaces, in the whole text, what a cut into segments
// would split: a quoted value after a key (quotedRules), a value a line
// break or an escaped tab puts after its key (breakRules), and an
// unquoted value with an escape in it (escRules, envLineRE).
func beforeSegments(s string) string {
	if !keyHintRE.MatchString(s) {
		return s
	}
	// A rule is not run on a text that has none of what each of its
	// matches holds (a quote, an "_", a "-", docker, a line break or an
	// escape): what a rule writes (Mark, what it keeps) holds none of
	// them, so the text has none when the rule's turn comes either.
	low := strings.ToLower(s)
	hasQuote, underscore := strings.ContainsAny(s, `"'`), strings.Contains(s, "_")
	dash, docker := strings.Contains(s, "-"), strings.Contains(low, "docker")
	// One escape before a quote is quotedRules' (ndValue); these read
	// two or more, so they run only on text that holds a doubled one.
	if strings.Contains(s, `\\"`) || strings.Contains(s, `\\'`) {
		depths, deeper := escapeDepths(s)
		if deeper {
			depths = append(depths, -1)
		}
		for _, k := range depths {
			for _, r := range escapedQuotedRulesAt(k) {
				s = quotedValues(s, r.re, "${1}"+Mark+"${2}${3}${4}", r.keyed)
			}
		}
	}
	if strings.Contains(s, "`") {
		for _, r := range backtickRules {
			s = quotedValues(s, r.re, "${1}`"+Mark+"${2}${3}", r.keyed)
		}
	}
	for i, r := range quotedRules {
		if hasQuote && (i >= 3 || underscore) && (i < 6 || dash) && (i < 9 || docker) {
			s = quotedValues(s, r.re, r.with, i >= 3 && i < 3+keyedQuotedRules)
		}
		if i == 2 && underscore {
			// A compound name's unquoted value too, before any other
			// key's, as b608d2518 did.
			s = envLineRE.ReplaceAllString(s, "${1}"+Mark)
		}
	}
	escaped := strings.Contains(s, `\`)
	if escaped || strings.ContainsAny(s, "\r\n") {
		for _, r := range breakRules {
			s = values(s, r.re, r.keep)
		}
	}
	if escaped {
		for _, r := range escRules {
			s = values(s, r.re, r.keep)
		}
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
var keyValueRE = regexp.MustCompile(`(?i)([\w.-]*` + secretKeys + `\\*["']?` + sep + `(?:\\*["'])?)(?:[^\s"',;&}\\]|\\[^\s"'])+`)

// trailingKeyRE is what ends a text when a value, a header's value, a
// URL's query or a userinfo span ran on into the next key (abc/token: v,
// ?y=1;Proxy-Authorization: v): a key that names a secret and its
// separator, a flag that names one, a NAME_THAT_NAMES_A_SECRET, Bearer,
// Basic or docker (of docker login), then any spaces.
var trailingKeyRE = regexp.MustCompile(`(?i:(?:[\w.-]*` + secretKeys + `\\*["']?\s*(?:=>|` + sepChar + `)|--?[\w-]*` + secretKeys + `|\b(?:bearer|basic)|docker)\s*$)` +
	`|` + envLeft + `(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*` + sepChar + `\s*$` +
	`|` + envLeft + `[A-Z0-9]+(?:_[A-Z0-9]+)*_(?:TOKEN|SECRETS?|PASSW(?:OR)?DS?|PASSPHRASE|PWD|KEYS?|CREDENTIALS?|AUTH|SIG|SIGNATURE|SAS|PASS)\s*$`)

// innerKey is one of the same keys within a value, after a boundary (a
// space, a bracket, a parenthesis, a brace, a comma, a semicolon, a quote
// or an "="), its value after it: a value that ran on into the next key
// and its value (--password=v{[docker login -p v, password%3Dv{,--api-key
// 'v'). Group 1 is the key.
// innerKey is the alternation of innerKeyRE's keys.
var innerKey = `(?i:[\w.-]*` + secretKeys + `\\*["']?\s*(?:=>|[:=]|%3[ad])|--?[\w-]*` + secretKeys + `[\s=]|(?:bearer|basic)\s|docker[ \t]+login\b)|\b(?:[A-Z0-9]+_)*` + secretEnvWords + `(?:_[A-Z0-9]+)+[ \t]*` + sepChar + `|\b[A-Z0-9]+(?:_[A-Z0-9]+)*_(?:TOKEN|SECRETS?|PASSW(?:OR)?DS?|PASSPHRASE|PWD|KEYS?|CREDENTIALS?|AUTH|SIG|SIGNATURE|SAS|PASS)[ \t]`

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
var wordKeyRE = regexp.MustCompile(`(?i)^[\w.-]*(` + secretKeys + `)\\*["']?\s*(?:=>|[:=]|%3[ad])`)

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

// isKeyAt is whether v holds a key at i (startKeyRE) that is a key of its
// own, not letters glued to one (keyAt).
func isKeyAt(v string, i int) bool {
	return i < len(v) && startKeyRE.MatchString(v[i:]) && keyAt(v, i) == i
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
		if v := s[valStart:end]; isKeyAt(v, 0) {
			// The "value" is a key (pass:\nMY_PASSWORD_FILE={…}), not
			// letters glued to one (abcpassword:): it is left for its
			// own pattern, searched again from it. Keys glued key to key
			// (password=token=…) are stepped over to the last of them at
			// once: searched again from each, the value each one's match
			// runs to (the rest of the run) would be read once per key.
			off := 0
			for {
				k := startKeyRE.FindStringIndex(v[off:])
				if k == nil || k[1] == 0 || !isKeyAt(v, off+k[1]) {
					break
				}
				off += k[1]
			}
			b.WriteString(s[pos : valStart+off])
			pos = valStart + off
			continue
		}
		if keep != nil && keep(s[valStart:end]) {
			b.WriteString(s[pos:end])
			pos = end
			continue
		}
		if urlSepRE.MatchString(s[pos+m[0] : valStart]) {
			// After a URL-encoded separator the value is URL-encoded: it
			// ends at an encoded "&" or quote, as the URL-encoded
			// pattern's does.
			if k := urlEndRE.FindStringIndex(s[valStart:end]); k != nil {
				end = valStart + k[0]
			}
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
// It redacts what b608d2518's redactor, frozen (b608String, b608.go),
// redacts in the whole text, and what extra, the stage after it, finds
// (step). Whatever the first redacts stays redacted, by construction.
// Steps run until the text no longer changes (at most stagePasses), so
// String is idempotent.
//
// The text is read as it is and, when decoding may find more
// (decodedMayAdd), with each JSON \u escape of the punctuation the rules
// read decoded (\u0026 for "&", \u003e for ">", which Go's encoding/json
// writes; jsonPunct). Each reading runs its steps to its own fixpoint,
// and what either replaces is replaced (unionOf): a decoded escape can
// end a value early ("&" ends an unquoted one), so decoding only adds to
// what is replaced, never takes from it.
func String(s string) string {
	if identity.Load() {
		return s
	}
	return stringWith(s, true)
}

// identity, when set, makes String return its input: tests that prove
// a sink is kept clean without the redactor (SetIdentityForTesting).
var identity atomic.Bool

// SetIdentityForTesting turns the redactor off (String returns its input,
// so the logrus hook, Writer and the span exporter pass text as it is)
// until the returned func is called. Only for tests that prove what keeps
// a sink clean is not the redactor.
func SetIdentityForTesting() (restore func()) {
	prev := identity.Swap(true)
	return func() { identity.Store(prev) }
}

// stringWith is String; without decode, it reads no text decoded (its
// tests compare the two).
func stringWith(s string, decode bool) string {
	if s == "" {
		return s
	}
	for i := 0; i < stagePasses; i++ {
		u := b608ansiRE.ReplaceAllString(s, "")
		views := stepViews(u, decode)
		var out string
		if len(views) == 1 {
			// One view: its fixpoint is String's, unless what it wrote
			// makes another view read the text otherwise.
			out = views[0].fixpoint()
			if len(stepViews(out, decode)) == 1 {
				return out
			}
		} else {
			out = unionOf(u, views)
		}
		if out == s {
			return out
		}
		s = out
	}
	return s
}

// jsonPunctOf is the character of each \u escape jsonPunct decodes.
var jsonPunctOf = map[string]byte{"0022": '"', "0026": '&', "0027": '\'', "003c": '<', "003e": '>'}

// jsonPunct is s with each JSON \u escape of ", &, ', < or > (any case of
// hex) decoded, at the depth it is written at. After a run of k
// backslashes (k = 2^(d-1) at JSON depth d: \u0026, \\u0026, …), "&",
// "<" and ">" need no escape there and are written bare; '"' is written
// as that depth escapes it (2k-1 backslashes). "'" is written escaped the
// same way, though JSON does not escape it: decoded bare, it would close
// a single-quoted value it sits in (sqValue reads an escaped one as part
// of the value). A run of any other length (a literal backslash before an
// escape: \\\u0026) is no depth, and its escape is left as it is.
func jsonPunct(s string) string {
	d, _ := jsonPunctMap(s)
	return d
}

// punctEsc is an escape jsonPunctMap decoded: the bytes [raw, rawEnd) of
// the text it read, written as [dec, decEnd) of its output.
type punctEsc struct{ raw, rawEnd, dec, decEnd int }

// jsonPunctMap is jsonPunct(s) and where in it each escape it decoded is,
// in order: what toRaw maps a position of the output back to s with.
func jsonPunctMap(s string) (string, []punctEsc) {
	if !strings.Contains(s, "u00") && !strings.Contains(s, "U00") {
		return s, nil
	}
	var b strings.Builder
	var escs []punctEsc
	last := 0
	for i := 0; i+5 < len(s); i++ {
		if s[i] != '\\' || i > 0 && s[i-1] == '\\' {
			continue
		}
		j := i
		for j < len(s) && s[j] == '\\' {
			j++
		}
		k := j - i
		if k&(k-1) != 0 || j+5 > len(s) || s[j] != 'u' && s[j] != 'U' {
			i = j - 1
			continue
		}
		c, ok := jsonPunctOf[strings.ToLower(s[j+1:j+5])]
		if !ok {
			i = j - 1
			continue
		}
		b.WriteString(s[last:i])
		e := punctEsc{raw: i, rawEnd: j + 5, dec: b.Len()}
		if c == '"' || c == '\'' {
			b.WriteString(strings.Repeat(`\`, 2*k-1))
		}
		b.WriteByte(c)
		e.decEnd = b.Len()
		escs = append(escs, e)
		last = j + 5
		i = j + 4
	}
	if last == 0 {
		return s, nil
	}
	b.WriteString(s[last:])
	return b.String(), escs
}

// toRaw is where position p of jsonPunctMap's output is in the text it
// read. A position inside a decoded escape is that escape's start in the
// text, or its end when end is set: a span mapped back takes the whole
// escape, never part of it.
func toRaw(escs []punctEsc, p int, end bool) int {
	// The first escape that ends after p.
	i := sort.Search(len(escs), func(i int) bool { return escs[i].decEnd > p })
	if i < len(escs) && escs[i].dec < p {
		if end {
			return escs[i].rawEnd
		}
		return escs[i].raw
	}
	if i == 0 {
		return p
	}
	return escs[i-1].rawEnd + p - escs[i-1].decEnd
}

// stagePasses bounds String's steps. TestStringProperties,
// FuzzStringNoLeak, TestStringGen4 and TestStringSoupIdempotent hold
// String idempotent within it.
const stagePasses = 16

// step is s with what b608String replaces in it and what extra replaces
// in it, both, replaced by Mark: b608String is run on s, and extra on s
// with b608String's terminal escapes removed (u), so that what one takes
// as a value (b608d2518 runs a value on, through an escape, into the
// next key: password: a\ntoken: v) does not hide the next key from the
// other. Each one's output is u with spans of it replaced by Mark (its
// spans: what lies between the pieces of the output that Mark splits it
// into, found in u in order, from u's start to its end); the text
// between two spans of either is a substring of a piece of b608String's
// output, so a secret b608String's output does not hold, String's does
// not either.
//
// b608String writes two kinds of bytes u may not hold where it writes
// them: a closing quote after a Mark, when the value it replaced was not
// closed (key="half), and "?" before one, for a fragment's "#"
// (b608Spans). Both are aligned as part of the Mark beside them, so one
// of them anywhere in a text does not turn the union off for the whole
// text. Before they were, an unclosed quote or a fragment anywhere made
// step extra of b608String's output, and b608String takes a value on
// through an escaped line break into the next key (password: a\napi_key:
// v is one value to it, then v), which extra could no longer see.
//
// When b608String's output is still not u with spans replaced, step is
// extra of b608String's output: what extra does only replaces, so that
// holds too. TestB608SpansAlign holds that it is not reached.
//
// String runs step in views of u (stepViews), each to its own fixpoint,
// and unites what they replace (unionOf).
func step(s string) string { return stepWith(s, true) }

// stepWith is one round of String: the views of s (with decode, the
// decoded ones too), each to its fixpoint, united.
func stepWith(s string, decode bool) string {
	u := b608ansiRE.ReplaceAllString(s, "")
	return unionOf(u, stepViews(u, decode))
}

// unionOf is u with what each of views replaces, run to its fixpoint, all
// replaced. Each view runs on its own: a value a view finds over two of
// its steps (the second reads the first's output) is found whole, as
// another view's span cannot take its key between them. Each fixpoint is
// u (or its decoded text) with spans replaced (b608Spans aligns what
// b608String writes beside a Mark), mapped back to u (toRaw) and widened
// to whole escapes, so a view can only add to what is replaced. A view
// whose fixpoint does not align (TestB608SpansAlign holds that it is not
// reached) is run on the result instead, as text: it only replaces there
// too.
func unionOf(u string, views []stepView) string {
	if len(views) == 1 {
		return views[0].step(views[0].text)
	}
	var spans []span
	var failed []stepView
	for _, v := range views {
		more, ok := b608Spans(v.text, v.fixpoint())
		if !ok {
			failed = append(failed, v)
			continue
		}
		for _, sp := range more {
			sp.start, sp.end = toRaw(v.escs, sp.start, false), toRaw(v.escs, sp.end, true)
			sp.start, sp.end = wholeEscapes(u, sp.start, sp.end)
			spans = append(spans, sp)
		}
	}
	out := withSpans(u, spans)
	for _, v := range failed {
		if v.escs != nil {
			out = jsonPunct(out)
		}
		out = stepView{text: out}.fixpoint()
	}
	return out
}

// wholeEscapes is the span [start, end) of u widened so that it splits no
// escape: an escaped byte goes with the backslash before it. Views cut a
// text at different places (one ends a value at an escaped line break,
// another starts the next value after it); their spans united must not
// leave half an escape between two Marks, which the next step would read
// as an escape of the Mark (\[REDACTED]) and lose the key after it.
func wholeEscapes(u string, start, end int) (int, int) {
	if start > 0 && start < len(u) && oddRunBefore(u, start) {
		start--
	}
	if end > start && end < len(u) && oddRunBefore(u, end) {
		end++
	}
	return start, end
}

// oddRunBefore is whether an odd run of backslashes ends at u[i]: the
// byte at i is escaped.
func oddRunBefore(u string, i int) bool {
	n := 0
	for i-n > 0 && u[i-n-1] == '\\' {
		n++
	}
	return n%2 == 1
}

// stepView is a reading of a step's text: text is it, decoded when escs
// is set (jsonPunctMap), and quoted the rules its single-quoted values are
// read with.
type stepView struct {
	text string
	escs []punctEsc
}

// step is one step of a view on t (its text or what an earlier step made
// of it): t with what b608String and extra replace in it replaced, and,
// when sqValueDeep may read t otherwise than sqValue (deepMayAdd), what
// it finds (deepValues) too.
func (stepView) step(t string) string {
	b := b608String(t)
	t = b608ansiRE.ReplaceAllString(t, "")
	spans, ok := b608Spans(t, b)
	if !ok {
		return extra(b)
	}
	if e := extra(t); e != t {
		more, ok := spansOf(t, e)
		if !ok {
			return extra(b)
		}
		spans = append(spans, more...)
	}
	if deepMayAdd(t) {
		if e := deepValues(t); e != t {
			if more, ok := spansOf(t, e); ok {
				for _, sp := range more {
					sp.start, sp.end = wholeEscapes(t, sp.start, sp.end)
					spans = append(spans, sp)
				}
			}
		}
	}
	return withSpans(t, spans)
}

// fixpoint is v's steps from v.text until they change nothing (at most
// stagePasses).
func (v stepView) fixpoint() string {
	t := v.text
	for i := 0; i < stagePasses; i++ {
		out := v.step(t)
		if out == t {
			return out
		}
		t = out
	}
	return t
}

// deepValues is s with each single-quoted value after a key that
// sqValueDeep reads replaced (quotedRulesDeep's rules for one). It is
// what reading s with sqValueDeep adds to reading it with sqValue: the
// rest of a pass reads both alike, and what follows a value sqValueDeep
// closes later is read by the pass with sqValue, which closed it earlier
// and so reads more of the text as outside it.
func deepValues(s string) string {
	for i := 2; i < len(quotedRulesDeep); i += 3 {
		r := quotedRulesDeep[i]
		s = quotedValues(s, r.re, r.with, i >= 3 && i < 3+keyedQuotedRules)
	}
	return s
}

// stepViews are the views String reads u in: u as written; and, with
// decode, jsonPunct(u), when decoding may find what u as written does not
// (decodedMayAdd). A view that cannot add to what the first finds is not
// run: each costs about what the first does.
func stepViews(u string, decode bool) []stepView {
	views := []stepView{{text: u}}
	if !decode {
		return views
	}
	if d, escs := jsonPunctMap(u); escs != nil && decodedMayAdd(u, escs) {
		views = append(views, stepView{text: d, escs: escs})
	}
	return views
}

// deepMayAdd is whether sqValueDeep may read s otherwise than sqValue: s
// has a run of two backslashes or more before a "'" with a key before it
// (keyHintRE), on its line or an earlier one: a key's value may start on
// the line after the key (CodeRabbit on fc5b50458). One pass over s.
func deepMayAdd(s string) bool {
	i := strings.LastIndex(s, `\\'`)
	return i >= 0 && keyHintRE.MatchString(s[:i])
}

// decodedMayAdd is whether reading u decoded (jsonPunctMap) may find what
// reading it as written does not, so that the decoded view has to run.
//
// A decoded quote opens or closes a value: it may, when u holds a key;
// and it makes a boundary before a token's shape (startsAfter), as a
// decoded "&", "<" or ">" does (below).
// A value read as written runs on through an escape of "&", "<" or ">"
// (it only ever takes more), but where an escaped line break ends a
// value's first line (escValue); a URL's or a bare path's query takes its
// escape too (urlEscPunct), but not its host or path. Elsewhere, decoded,
// it adds only what a character that is not a word's makes: a boundary
// before what follows it, so a key, a flag ("-"), a path, a URL, Bearer,
// Basic, docker or a token's shape right after it (startsAfter) may start
// there; and a separator after a key's (password: > is a block scalar,
// password=> v a value). It may, when any of these is next to it.
func decodedMayAdd(u string, escs []punctEsc) bool {
	keyed := -1
	// path and query are whether the run of u before an escape, back to a
	// space or a quote, holds a "/" and a "?" or "#" (one pass over u).
	path, query, scanned := false, false, 0
	for _, e := range escs {
		switch u[e.rawEnd-2 : e.rawEnd] {
		case "22", "27":
			if keyed < 0 {
				keyed = 0
				if keyHintRE.MatchString(u) {
					keyed = 1
				}
			}
			if keyed == 1 || startsAfter(u, e) {
				return true
			}
		default:
			seg := u[scanned:e.raw]
			if i := strings.LastIndexAny(seg, " \t\r\n\v\f\"'\x60"); i >= 0 {
				path, query, seg = false, false, seg[i+1:]
			}
			path = path || strings.Contains(seg, "/")
			query = query || strings.ContainsAny(seg, "?#")
			scanned = e.rawEnd
			// In a URL's or a bare path's host or path, the escape ends
			// what is read as written (a query is read only after a "?");
			// right after an escaped line break, it ends a value
			// (escValue takes no backslash there).
			if path && !query || afterEscapedBreak(u, e.raw) || punctMayAdd(u, e) {
				return true
			}
		}
	}
	return false
}

// afterEscapedBreak is whether u[:i] ends in an escaped line break or tab
// (\n, \r, \t).
func afterEscapedBreak(u string, i int) bool {
	return i >= 2 && u[i-2] == '\\' && strings.IndexByte("nrt", u[i-1]) >= 0
}

// punctMayAdd is decodedMayAdd for the escape e of "&", "<" or ">": what
// follows it may start a match (startsAfter), or what is before it, past
// a gap of any length (trimGap), ends in a separator or a key
// (trailingKeyRE: a flag, Bearer, …).
func punctMayAdd(u string, e punctEsc) bool {
	if startsAfter(u, e) {
		return true
	}
	before := trimGap(u[:e.raw])
	before = before[max(0, len(before)-64):]
	return strings.HasSuffix(before, ":") || strings.HasSuffix(before, "=") || trailingKeyRE.MatchString(before)
}

// startsAfter is whether what follows the escape e, to a space or a quote
// (64 bytes at most), holds the start of a key, a flag, a path (a bare
// path's query, a URL's userinfo), a URL or a token (keyHintRE,
// tokenPrefixes): what the boundary a decoded e makes may let a rule
// start at.
func startsAfter(u string, e punctEsc) bool {
	after := u[e.rawEnd:min(len(u), e.rawEnd+64)]
	if i := strings.IndexAny(after, " \t\r\n\"'"); i >= 0 {
		after = after[:i]
	}
	if strings.HasPrefix(after, "-") || strings.HasPrefix(after, "/") || strings.Contains(after, "://") || keyHintRE.MatchString(after) {
		return true
	}
	for _, p := range tokenPrefixes {
		if strings.Contains(after, p) {
			return true
		}
	}
	return false
}

// trimGap is s without the gap it ends in: spaces, line breaks and
// escaped ones (\n, \\r, \t at any depth), what may stand between a key
// and its value.
func trimGap(s string) string {
	for {
		t := strings.TrimRight(s, " \t\r\n\v\f")
		if n := len(t); n >= 2 && strings.IndexByte("nrt", t[n-1]) >= 0 && t[n-2] == '\\' {
			t = strings.TrimRight(t[:n-1], `\`)
		}
		if len(t) == len(s) { // t is a prefix of s
			return s
		}
		s = t
	}
}

// span is the bytes [start, end) of a text, replaced by Mark: what one
// Mark of an output stands for. It may be empty (start == end).
type span struct {
	start, end int
	// pre and post are what is written before and after its Mark:
	// what b608String wrote beside it that u does not hold (b608Spans).
	pre, post string
}

// spansOf is where out's Marks are in u: out split at its Marks into
// pieces, the first starts u, the last ends it, and each other is found
// in u, in order, after the last, at the first place it fits; the bytes
// between two pieces are a span. ok is false when out is not u with
// spans replaced by Mark.
func spansOf(u, out string) (spans []span, ok bool) {
	pieces := strings.Split(out, Mark)
	first, last := pieces[0], pieces[len(pieces)-1]
	if len(pieces) == 1 {
		return nil, out == u
	}
	if !strings.HasPrefix(u, first) || !strings.HasSuffix(u, last) || len(first)+len(last) > len(u) {
		return nil, false
	}
	pos, limit := len(first), len(u)-len(last)
	for _, p := range pieces[1 : len(pieces)-1] {
		k := strings.Index(u[pos:limit], p)
		if k < 0 {
			return nil, false
		}
		spans = append(spans, span{start: pos, end: pos + k})
		pos += k + len(p)
	}
	return append(spans, span{start: pos, end: limit}), true
}

// b608Spans is spansOf for b608String's output: a piece of it after a
// Mark may start with a closing quote (", ' or \") that u does not have
// there, and a piece before a Mark may end in a "?" that is a "#" in u.
// Each piece is found as it is or without those bytes, whichever ends
// first in u (the one that keeps more, on a tie); the bytes left out are
// in the span beside it, and the span writes them back beside its Mark
// (pre, post), as b608String wrote them. What is kept of u is still a
// substring of a piece of out, so a secret out does not hold, the
// spans' text does not either.
func b608Spans(u, out string) (spans []span, ok bool) {
	pieces := strings.Split(out, Mark)
	if len(pieces) == 1 {
		return nil, out == u
	}
	last := len(pieces) - 1
	// The first and last pieces are tried longest first; a longer one
	// can claim a byte a middle piece needs (the opening quote of
	// token='\r\n, which b608String also wrote after the Mark), so the
	// next is tried when the middle does not align. There are at most 2
	// and 4 of them: the pass stays linear.
	for _, first := range b608Variants(pieces[0], false, true) {
		if !strings.HasPrefix(u, first.s) {
			continue
		}
		for _, end := range b608Variants(pieces[last], true, false) {
			if !strings.HasSuffix(u, end.s) || len(first.s)+len(end.s) > len(u) {
				continue
			}
			if spans, ok := b608Middle(u, pieces, first, end); ok {
				return spans, true
			}
		}
	}
	return nil, false
}

// b608Middle is b608Spans with its first and last pieces chosen.
func b608Middle(u string, pieces []string, first, end piece) ([]span, bool) {
	last := len(pieces) - 1
	spans := make([]span, last)
	spans[0].pre = first.trail
	spans[last-1].post = end.lead
	pos, limit := len(first.s), len(u)-len(end.s)
	for i := 1; i < last; i++ {
		// One forward search a piece, from where the last one ended: its
		// core (the piece without the bytes b608String may have written
		// at its ends) is found first; every variant holds the core, so
		// none ends before it does. Its lead is then kept when u holds it
		// just before the core (the longer, on a tie). A variant u does
		// not hold is never searched for to the text's end, so the pass
		// is linear in u (TestB608SpansIsLinear).
		vs := b608Variants(pieces[i], true, true)
		core := vs[len(vs)-1]
		k := strings.Index(u[pos:limit], core.s)
		if k < 0 {
			return nil, false
		}
		at := pos + k
		lead := core.lead
		if lead != "" && at-len(lead) >= pos && u[at-len(lead):at] == lead {
			at, lead = at-len(lead), ""
		}
		spans[i-1].start, spans[i-1].end = pos, at
		spans[i-1].post = lead
		spans[i].pre = core.trail
		pos = pos + k + len(core.s)
	}
	spans[last-1].start, spans[last-1].end = pos, limit
	return spans, true
}

// piece is a piece of b608String's output as it is found in u: s, after
// lead (a closing quote b608String wrote after a Mark) and before trail
// (a "?" it wrote before one), which u does not hold there.
type piece struct{ s, lead, trail string }

// b608Variants is p, then p without what b608String may have written at
// its ends that u does not hold: a closing quote at its start (after a
// Mark: lead), a "?" at its end (before one: trail). The longest is
// first.
func b608Variants(p string, lead, trail bool) []piece {
	vs := []piece{{s: p}}
	if (!lead || p == "" || p[0] != '"' && p[0] != '\'' && p[0] != '\\') && (!trail || !strings.HasSuffix(p, "?")) {
		return vs // nothing written that u may not hold: the common case
	}
	if lead {
		for _, q := range []string{`\"`, `"`, `'`} {
			if strings.HasPrefix(p, q) {
				vs = append(vs, piece{s: p[len(q):], lead: q})
				break
			}
		}
	}
	if trail {
		for _, v := range vs {
			if strings.HasSuffix(v.s, "?") {
				vs = append(vs, piece{s: v.s[:len(v.s)-1], lead: v.lead, trail: "?"})
			}
		}
	}
	sort.SliceStable(vs, func(i, j int) bool { return len(vs[i].s) > len(vs[j].s) })
	return vs
}

// withSpans is u with spans replaced by Mark, those that overlap or touch
// by one Mark.
func withSpans(u string, spans []span) string {
	sort.Slice(spans, func(i, j int) bool { return spans[i].start < spans[j].start })
	var b strings.Builder
	pos := 0
	for i := 0; i < len(spans); {
		cur := spans[i]
		for i++; i < len(spans) && spans[i].start <= cur.end; i++ {
			if spans[i].start == cur.start && cur.pre == "" {
				cur.pre = spans[i].pre
			}
			switch {
			case spans[i].end > cur.end:
				cur.end, cur.post = spans[i].end, spans[i].post
			case spans[i].end == cur.end && cur.post == "":
				cur.post = spans[i].post
			}
		}
		b.WriteString(u[pos:cur.start])
		b.WriteString(cur.pre + Mark + cur.post)
		pos = cur.end
	}
	b.WriteString(u[pos:])
	return b.String()
}

// extra is the second stage: what b608d2518 missed. What spans lines (a
// private key, a run of base64 lines, a YAML block scalar, an array or an
// object under a secret key) is replaced first (multiLine); then what a
// cut at a line break would split (beforeSegments); then the text is cut
// into segments at its line breaks, real (\n, \r\n, \r) or escaped
// (the two characters \n, \r, \r\n), each segment is redacted alone
// (segment), and the separators are put back as they were. It runs over
// the whole text, whatever its length: no part of a text is redacted
// apart from the rest (a value's key may be anywhere before it), and its
// time is linear (TestStringRedactsALongTextWhole). A text with no key in it
// (extraHint) is returned as it is.
func extra(s string) string {
	if !extraHint(s) {
		return s
	}
	// Terminal escapes are b608String's: it removes them, one pass a
	// step, so extra only replaces.
	// One pass: what it leaves that a pass would take further (a value
	// redacted to a segment's end, its terminator taken with it, may run
	// on past an escape, as escRules read it) String's next step takes.
	return redactPass(s)
}

// extraHintRE is what extra has to find something in: a key that names a
// secret, then its separator (=, :, =>, %3D, %3A), past a quote; a
// compound environment name and its separator; NAME_THAT_NAMES_A_SECRET
// and any space (a line break, \f); a flag that names a secret; docker
// login; Bearer or Basic, then a space; or an escape (\n, \r, \t),
// which may stand between a key and its separator. A text with none of them ("signal 0", "passed",
// "max_tokens=8") is returned as b608d2518 left it, at the cost of this
// one match.
var extraHintRE = regexp.MustCompile(`(?i)` + secretKeys + `\\*["']?\s*(?:%2[27])?(?:=>|` + sepChar + `)` +
	`|` + secretEnvWords + `(?:_[a-z0-9]+)+[ \t]*` + sepChar +
	`|_(?:token|secrets?|passw(?:or)?ds?|passphrase|pwd|keys?|credentials?|auth|sig|signature|sas|pass)\s` +
	`|-` + `[\w-]*` + secretKeys + `(?:[\s=]|$)` +
	`|\b(?:bearer|basic)\s|docker[ \t]+login|\\[nrt]`)

// hintWords are the words extraHintRE's matches hold one of (as a
// letter of a key may be its Unicode fold, ſ or K, a text with a byte
// over 0x7f is matched whatever it holds).
var hintWords = []string{"token", "secret", "pass", "pwd", "key", "credential", "auth", "cookie", "sig", "sas", "docker", "bearer", "basic"}

// extraHint is whether extra's pass (redactPass) may find anything in s;
// when it is false, redactPass(s) is s (TestExtraHintGuardsItsPass,
// FuzzExtraHintGuardsItsPass). It is true for a text with what one of
// the pass's rules needs that has no key: an escape, a private key's
// line (-----), a run of 40 base64 characters, a token's prefix (ghp_,
// AKIA, eyJ, ...), a URL's or a path's (://, @, ? or # after a /);
// otherwise it is extraHintRE's match, which a text of ASCII with none of
// hintWords is not matched against.
func extraHint(s string) bool {
	if strings.Contains(s, `\`) || strings.Contains(s, "-----") || strings.Contains(s, "://") || strings.Contains(s, "@") ||
		strings.Contains(s, "/") && strings.ContainsAny(s, "?#") || hasBase64Run(s, 40) {
		return true
	}
	for _, p := range tokenPrefixes {
		if strings.Contains(s, p) {
			return true
		}
	}
	ascii := true
	for i := 0; i < len(s) && ascii; i++ {
		ascii = s[i] < 0x80
	}
	if ascii {
		low := strings.ToLower(s)
		found := false
		for _, w := range hintWords {
			if strings.Contains(low, w) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return extraHintRE.MatchString(s)
}

// tokenPrefixes are the prefixes of the token shapes patterns' last
// finds: a text with none of them has none of those tokens.
var tokenPrefixes = []string{"nvapi-", "hf_", "ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_", "glpat-", "xox", "AKIA", "ASIA",
	"sk-", "sk_live_", "sk_test_", "rk_live_", "rk_test_", "AIza", "ya29.", "npm_", "pypi-", "SG.", "hvs.", "dop_v1_", "eyJ"}

// hasBase64Run is whether s holds n base64 characters in a row.
func hasBase64Run(s string, n int) bool {
	run := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '+' || c == '/' {
			if run++; run >= n {
				return true
			}
		} else {
			run = 0
		}
	}
	return false
}

// redactPass is one pass of extra over a text with no terminal escapes.
func redactPass(s string) string {
	s = bySegment(beforeSegments(multiLine(s)), segment)
	// A compound name a value ran into is kept, and its value redacted to
	// its segment's end; it is to its line's end (envLineRE), as String
	// of the result would take it.
	return envLineRE.ReplaceAllString(s, "${1}"+Mark)
}

// keyHintRE is a word every key, flag, header and variable name extra
// finds holds (case aside): a segment with none of them has none of
// those, and their patterns are not run on it.
var keyHintRE = regexp.MustCompile(`(?i)token|secret|pass|pwd|key|credential|auth|cookie|sig|sas|docker|bearer|basic`)

// multiLine replaces what spans lines: private keys and their bodies, runs
// of base64 lines, YAML block scalars and arrays or objects under a key
// that names a secret.
func multiLine(s string) string {
	// As in beforeSegments, a pattern is not run on a text that has
	// none of what each of its matches holds.
	for i, p := range keyPatterns {
		if i == 1 && len(s) >= 60 || i != 1 && strings.Contains(s, "-----END") || i == 0 && strings.Contains(s, "-----BEGIN") {
			s = p.re.ReplaceAllString(s, p.with)
		}
	}
	if len(s) >= 81 {
		s = base64RunRE.ReplaceAllStringFunc(s, func(run string) string {
			lines := strings.Split(run, "\n")
			for i := range lines {
				lines[i] = Mark
			}
			return strings.Join(lines, "\n")
		})
	}
	if !keyHintRE.MatchString(s) {
		return s
	}
	if strings.ContainsAny(s, "|>") {
		// A header's line break, "\r", is in its match, so a header on
		// the next line after a lone "\r" is found on a second pass.
		s = blockScalars(blockScalars(s))
		if strings.Contains(s, `\`) {
			s = escBlockScalarRE.ReplaceAllString(s, "${1}"+Mark)
		}
	}
	if strings.ContainsAny(s, "[{") {
		s = structuredValues(s)
	}
	return s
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

// segment redacts one segment: a line, with no separator in it. A value
// cut at the next key leaves that key to String's next step.
func segment(s string) string {
	if s == "" {
		return s
	}
	// As in beforeSegments, a pattern is not run on a segment that has
	// none of what each of its matches holds.
	if strings.Contains(s, "@") {
		s = userinfoRE.ReplaceAllString(s, "${1}"+Mark+"@")
		s = slashedUserinfos(s)
	}
	underscore := strings.Contains(s, "_")
	if underscore {
		s = secretEnvNameWholeRE.ReplaceAllString(s, "${1}"+Mark)
	}
	if strings.Contains(s, "://") {
		s = urlRE.ReplaceAllStringFunc(s, allowURL)
	}
	if strings.ContainsAny(s, "?#") {
		s = barePaths(s)
	}
	if !keyHintRE.MatchString(s) {
		// No key, flag, header or variable name to find: tokens by their
		// shape only.
		return patterns[len(patterns)-1].re.ReplaceAllString(s, Mark)
	}
	low := strings.ToLower(s)
	if strings.Contains(low, "authorization") || strings.Contains(low, "cookie") {
		s = headerValues(s)
	}
	if strings.Contains(low, "basic") {
		s = basicRE.ReplaceAllStringFunc(s, func(m string) string {
			sm := basicRE.FindStringSubmatch(m)
			if !tokenLike(sm[2]) {
				return m
			}
			return sm[1] + Mark
		})
	}
	need := [...]bool{strings.Contains(low, "bearer"), strings.Contains(s, "%3"), strings.Contains(s, "-"), strings.Contains(low, "docker"), true}
	for i, p := range patterns {
		if i == keyValueAt && strings.ContainsAny(s, ":=%") {
			s = values(s, keyValueRE, nil)
		}
		switch {
		case !need[i]:
		case !p.cut:
			s = p.re.ReplaceAllString(s, p.with)
		default:
			s = values(s, p.re, nil)
		}
	}
	if !underscore {
		return s
	}
	return values(s, envSecretRE, func(v string) bool { return !tokenLike(v) })
}

// barePaths replaces the query and fragment of each barePath, to the
// next key it ran into (cutAtKey).
func barePaths(s string) string {
	return barePathRE.ReplaceAllStringFunc(s, func(m string) string {
		sm := barePathRE.FindStringSubmatchIndex(m)
		query := m[sm[5]:]
		return m[:sm[5]] + query[:1] + Mark + query[cutAtKey(query):]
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
		return len(line), `\"` + Mark
	case line[0] == '"' || line[0] == '\'':
		q := line[:1]
		for j := 1; j < len(line); j++ {
			if line[j] == '\\' {
				j++
			} else if line[j] == line[0] {
				return j + 1, q + Mark + q
			}
		}
		return len(line), q + Mark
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
		tail = tail[:q] + query[:1] + Mark + query[cutAtKey(query):]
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
