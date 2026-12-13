// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"fmt"
	"math/rand"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"
)

// boundarySeps are the separators between a prefix and a record, and
// between a record's fields: a line break, real or escaped (the two
// characters \n, \r\n), and a record's or a field's separator.
var boundarySeps = []string{"\n", `\n`, "\r\n", `\r\n`, ";", "&", ","}

// boundaryPrefix is a prefix of what an error or a log holds before a
// record: quotes and escapes left open among them (an unclosed quote, a
// lone backslash, a quote after a key, a fragment, an unclosed header).
func boundaryPrefix(r *rand.Rand) string {
	alpha := []string{`"`, `'`, `\`, `\"`, `\\`, "`", "#", "?", "/p#x", "/p?q", "s3://b/k#f", `key="`, `token='`, `Authorization: "`,
		`Authorization: \"`, `--token '`, `--password "`, `x="a`, "x='a", "upstream", " ", "\t", "=", ":", "{", "[", "(", "abc", "502",
		`msg: "unterminated`, `\x`, "%22", "é", "\x1b[0m", "\n", `\n`, `\t`}
	var b strings.Builder
	for k, n := 0, r.Intn(8); k < n; k++ {
		b.WriteString(alpha[r.Intn(len(alpha))])
	}
	return b.String()
}

// boundaryFields are a record's credential fields, %s its opaque value.
var boundaryFields = []string{"password: %s", "password=%s", "api_key: %s", "token=%s", `"api_key": "%s"`, `"password":"%s"`,
	"secret='%s'", "client_secret=%s", "--token %s", "Authorization: Bearer %s", "GITHUB_TOKEN=%s", "sig=%s", `\"token\": \"%s\"`,
	// YAML block scalars, a comment on the header among them.
	"password: |\n  %s\n", "password: | # the db password\n  %s\n", "api_key: >-  # folded\n    %s\n", "token: |2+ #c\r\n  %s\r\n",
	`secret: | # escaped\n  %s\n`,
	// JSON escaped twice or more, and a key after an escaped break or tab;
	// each value after a space, so a value cut at one is caught.
	`{\\\"password\\\":\\\"w %s\\\"}`, `\\\"client_secret\\\": %s`, `\\\\\\\"token\\\\\\\": \\\\\\\"w %s\\\\\\\"`, `{\\\"password\\\":\\\"horse's %s\\\"}`, `{\\'password\\':\\'say "hi" %s\\'}`, `{\\\"password\\\":\\\"a \\\\\\\"q\\\\\\\" %s\\\"}`,
	`\npass: 'w %s'`, `\tpass: "w %s"`, `\rpass => "w;%s"`}

// boundaryRecord is a record of two credential fields, separated by
// sep, and their values.
func boundaryRecord(r *rand.Rand, tag string, sep string) (string, []string) {
	var fields, secrets []string
	for i := 0; i < 2; i++ {
		v := fmt.Sprintf("QzB%s%dv%08x", tag, i, r.Uint32())
		fields = append(fields, fmt.Sprintf(boundaryFields[r.Intn(len(boundaryFields))], v))
		secrets = append(secrets, v)
	}
	return strings.Join(fields, sep), secrets
}

// boundaryLeak is the first of secrets String(in) keeps, "" when none.
func boundaryLeak(in string, secrets []string) (string, string) {
	out := String(in)
	for _, x := range secrets {
		if strings.Contains(out, x) {
			return x, out
		}
	}
	return "", out
}

// TestStringNoLeakAfterAnyPrefix holds that what comes before a record,
// an unclosed quote or a lone backslash among it, does not change how
// the record is read: for any prefix P, separator s and record R of
// credential fields (separated by any of the same separators),
// String(P + s + R) holds none of R's values.
func TestStringNoLeakAfterAnyPrefix(t *testing.T) {
	r := rand.New(rand.NewSource(17))
	leaks := 0
	for i := 0; i < 30000; i++ {
		rec, secrets := boundaryRecord(r, "p", boundarySeps[r.Intn(len(boundarySeps))])
		in := boundaryPrefix(r) + boundarySeps[r.Intn(len(boundarySeps))] + rec
		if x, out := boundaryLeak(in, secrets); x != "" {
			if leaks++; leaks <= 5 {
				t.Errorf("String(%q) = %q keeps %q", in, out, x)
			}
		}
	}
	if leaks > 0 {
		t.Errorf("%d of 30000 records leaked", leaks)
	}
}

// TestStringUnclosedQuoteThenEscapedFields is the review's case (pass 17,
// P1) and its kin: an earlier unclosed quote, then two fields separated
// by a literal \n; for each form of what b608d2518's redactor writes that
// the text did not have (a closing quote, "?" for a fragment's "#").
func TestStringUnclosedQuoteThenEscapedFields(t *testing.T) {
	rec := `password: QzP17firstOpaque01\napi_key: QzP17secondOpaque02`
	for _, p := range []string{`key="half`, `token='half`, `Authorization: "half`, `Authorization: \"half`, `--token 'half`,
		"s3://b/k#frag", "see /p#x", `key="half` + "\r"} {
		for _, sep := range boundarySeps {
			in := p + sep + rec
			if out := String(in); strings.Contains(out, "QzP17") {
				t.Errorf("String(%q) = %q", in, out)
			}
		}
	}
}

func FuzzStringNoLeakAfterPrefix(f *testing.F) {
	f.Add(`key="half`, uint8(0), uint8(1), uint8(0), uint8(2))
	f.Add(`s3://b/k#f`, uint8(1), uint8(1), uint8(4), uint8(5))
	f.Add(`\`, uint8(2), uint8(3), uint8(6), uint8(12))
	f.Fuzz(func(t *testing.T, prefix string, s1, s2, k1, k2 uint8) {
		sep := boundarySeps[int(s1)%len(boundarySeps)]
		v1, v2 := "QzFz1Opaque0123", "QzFz2Opaque4567"
		rec := fmt.Sprintf(boundaryFields[int(k1)%len(boundaryFields)], v1) + boundarySeps[int(s2)%len(boundarySeps)] +
			fmt.Sprintf(boundaryFields[int(k2)%len(boundaryFields)], v2)
		in := prefix + sep + rec
		if strings.Contains(prefix, "QzFz") {
			return
		}
		if x, out := boundaryLeak(in, []string{v1, v2}); x != "" {
			t.Errorf("String(%q) = %q keeps %q", in, out, x)
		}
	})
}

func TestB608Spans(t *testing.T) {
	for _, c := range []struct{ u, out, want string }{
		{`key="half`, `key="` + Mark + `"`, `key="` + Mark + `"`},
		{"key=\"half\r\nx", `key="` + Mark + "\"\r\nx", `key="` + Mark + "\"\r\nx"},
		{`key="v"`, `key="` + Mark + `"`, `key="` + Mark + `"`},
		{`a: \"half`, `a: \"` + Mark + `\"`, `a: \"` + Mark + `\"`},
		{"s3://b/k#frag x", "s3://b/k?" + Mark + " x", "s3://b/k?" + Mark + " x"},
		{"/p?q x", "/p?" + Mark + " x", "/p?" + Mark + " x"},
		{"k=\"half\nok token: v w", `k="` + Mark + "\"\nok token: " + Mark + " w", `k="` + Mark + "\"\nok token: " + Mark + " w"},
		{"a='x' b=\"y", "a='" + Mark + "' b=\"" + Mark + "\"", "a='" + Mark + "' b=\"" + Mark + "\""},
	} {
		spans, ok := b608Spans(c.u, c.out)
		if !ok {
			t.Errorf("b608Spans(%q, %q): not aligned", c.u, c.out)
			continue
		}
		if got := withSpans(c.u, spans); got != c.want {
			t.Errorf("withSpans(%q, b608Spans(%q)) = %q; want %q", c.u, c.out, got, c.want)
		}
	}
	if _, ok := b608Spans("abc", "abd"); ok {
		t.Error("b608Spans aligned a text that is not its input with spans replaced")
	}
}

// TestB608SpansAlign holds that step's union is not turned off: over
// every generator, b608d2518's output of a text (its terminal escapes
// removed) aligns with it (b608Spans), so step never falls back to
// extra of b608d2518's output for the whole text.
func TestB608SpansAlign(t *testing.T) {
	gens := []func(*rand.Rand) oracleCase{oracleGen1, oracleGen2, oracleGen3, oracleGenQuoted, oracleGen4}
	bad := 0
	check := func(s string) {
		u := b608ansiRE.ReplaceAllString(s, "")
		if _, ok := b608Spans(u, b608String(s)); !ok {
			if bad++; bad <= 5 {
				t.Errorf("b608Spans does not align b608String(%q) = %q", s, b608String(s))
			}
		}
	}
	r := rand.New(rand.NewSource(1717))
	for _, gen := range gens {
		for i := 0; i < 4000; i++ {
			check(gen(r).in)
		}
	}
	for i := 0; i < 20000; i++ {
		rec, _ := boundaryRecord(r, "a", boundarySeps[r.Intn(len(boundarySeps))])
		check(boundaryPrefix(r) + boundarySeps[r.Intn(len(boundarySeps))] + rec)
	}
}

// withSpans keeps what b608String wrote beside a Mark (pre, post) when
// spans merge, whichever of them sorts first.
func TestWithSpansKeepsPreAndPost(t *testing.T) {
	u := "/k#frag tail"
	for _, spans := range [][]span{
		{{start: 3, end: 7}, {start: 2, end: 7, pre: "?"}},
		{{start: 2, end: 6}, {start: 2, end: 7, pre: "?"}},
		{{start: 2, end: 7, pre: "?"}, {start: 2, end: 6}},
	} {
		if got, want := withSpans(u, spans), "/k?"+Mark+" tail"; got != want {
			t.Errorf("withSpans(%q, %v) = %q; want %q", u, spans, got, want)
		}
	}
	for _, spans := range [][]span{
		{{start: 2, end: 7}, {start: 3, end: 7, post: `"`}},
		{{start: 2, end: 7, post: `"`}, {start: 4, end: 7}},
	} {
		if got, want := withSpans(u, spans), "/k"+Mark+`"`+" tail"; got != want {
			t.Errorf("withSpans(%q, %v) = %q; want %q", u, spans, got, want)
		}
	}
}

// A YAML block scalar's header may carry a comment (password: | # note):
// its indented lines are still its value (review: block scalar header
// comment).
func TestStringBlockScalarHeaderComment(t *testing.T) {
	for _, in := range []string{
		"password: | # the db password\n  QzYamlBody01\nnext: ok",
		"password: |-  # strip\n  QzYamlBody01\n  QzYamlBody02\nnext: ok",
		"  api_key: >+2 #c\r\n    QzYamlBody01\r\nnext: ok",
		"- secret: > # folded\n    QzYamlBody01\n",
		"cfg: x password: | # note\n  QzYamlBody01\n",
		`token: | # escaped\n  QzYamlBody01\n  QzYamlBody02\nnext: ok`,
		`secret: >- #c\r\n  QzYamlBody01`,
		`password: | # c\n  QzYamlBody01 QzYamlBody02\n`,
		`password: |-   # c\n    QzYamlBody01\n    QzYamlBody02`,
	} {
		out := String(in)
		if strings.Contains(out, "QzYaml") {
			t.Errorf("String(%q) = %q", in, out)
		}
		// With real line breaks the next key is kept; with escaped ones
		// the escaped form's value runs on (a known limit, as without a
		// comment).
		if strings.Contains(in, "\nnext: ok") && !strings.Contains(out, "next: ok") {
			t.Errorf("String(%q) = %q; want the next key kept", in, out)
		}
	}
	// A "#" glued to the indicator is taken as a comment too: the lines
	// after it are redacted, and the next key kept.
	if out := String("password: |#x\n  QzYamlGlued\nplain: line"); strings.Contains(out, "QzYaml") || !strings.Contains(out, "plain: line") {
		t.Errorf("String = %q", out)
	}
}

// A fragment b608d2518's redactor rewrites ("#" to "?") does not turn the
// second stage off: the review's case, and its control without the
// fragment (review: second-stage redaction and a delimiter rewrite).
func TestStringFragmentRewriteKeepsSecondStage(t *testing.T) {
	for _, in := range []string{
		`https://h.example/p#note password: abc\ntoken: QzDemoValue9`,
		`https://h.example/p password: abc\ntoken: QzDemoValue9`,
	} {
		if out := String(in); strings.Contains(out, "QzDemo") {
			t.Errorf("String(%q) = %q", in, out)
		}
	}
}

// Quotes escaped more than once (JSON in a JSON string in a JSON string,
// %q of an error that quotes JSON), and a key right after an escaped
// break or tab: each value is redacted to its closing quote (review,
// pass k: F1, F2).
func TestStringEscapedQuotesAndEscapedKeyBoundaries(t *testing.T) {
	for _, in := range []string{
		`{\\\"password\\\":\\\"QzLeakF1a\\\"}`,
		`{"a":"{\\\"token\\\":\\\"QzLeakF1b\\\"}"}`,
		`\\\"client_secret\\\": QzLeakF1c`,
		`{\\\"password\\\":\\\"QzLeakF1d with spaces QzLeakF1e\\\"}`,
		`x \\\\\\\"secret\\\\\\\": \\\\\\\"QzLeakF1f g QzLeakF1h\\\\\\\" y`,
		`\\\"api_key\\\": \\\"QzLeakF1i unclosed QzLeakF1j`,
		`config: "user: admin\npass: 'QzLeakF2a correct horse QzLeakF2b'"`,
		`\tpass: "QzLeakF2c QzLeakF2d"`,
		`\npass => "QzLeakF2e;QzLeakF2f"`,
		`\rpass: 'QzLeakF2g}QzLeakF2h'`,
	} {
		if out := String(in); strings.Contains(out, "QzLeak") {
			t.Errorf("String(%q) = %q", in, out)
		}
	}
	// A word that holds "pass" is no key: the escape is the boundary, not
	// any letter.
	for _, in := range []string{`\nbypass: fine`, `compass: north`, `\tpassed: 3 checks`} {
		if out := String(in); out != in {
			t.Errorf("String(%q) = %q; want it kept", in, out)
		}
	}
}

// bestOf is the least time of n calls of f on s.
func bestOf(n int, f func(string) string, s string) time.Duration {
	best := time.Duration(1 << 62)
	for i := 0; i < n; i++ {
		runtime.GC()
		t0 := time.Now()
		f(s)
		best = min(best, time.Since(t0))
	}
	return best
}

// rewriteFamilies are texts where b608d2518's redactor writes bytes the
// text did not have, at every line: an unclosed quote, a fragment, and
// both with a bare path's query (review, pass k: F9).
var rewriteFamilies = map[string]string{
	`token="`:      "token=\"abc\n",
	"s3-fragment":  "s3://b/k#frag\n",
	`token='x/p?q`: "token='x\n/p?q\n",
}

// TestB608SpansIsLinear holds b608Spans to one forward pass: 4 times the
// text costs about 2 to 5 times as long, and at most 8 here, for a
// loaded host (a search per piece to the text's end costs 16 times). The texts are 1 and 4 MiB, past the caches
// either way; b608d2518's output of each is its output of a block,
// repeated (which the block's own lines make so; checked at 64 KiB).
func TestB608SpansIsLinear(t *testing.T) {
	for name, unit := range rewriteFamilies {
		block := strings.Repeat(unit, 64)
		ref := b608String(block)
		if mid := strings.Repeat(block, (64<<10)/len(block)); b608String(mid) != strings.Repeat(ref, (64<<10)/len(block)) {
			t.Fatalf("%s: b608d2518's output of the block repeated is not its output of the repeat", name)
		}
		g := func(n int) (string, string) {
			k := n / len(block)
			return strings.Repeat(block, k), strings.Repeat(ref, k)
		}
		u1, b1 := g(1 << 20)
		u4, b4 := g(4 << 20)
		align := func(u, b string) func(string) string {
			return func(string) string {
				if _, ok := b608Spans(u, b); !ok {
					t.Fatalf("%s: not aligned", name)
				}
				return ""
			}
		}
		// The collector is off while it is timed: its pauses, not the
		// pass, were most of the spread between runs.
		gc := debug.SetGCPercent(-1)
		small, large := bestOf(7, align(u1, b1), ""), bestOf(7, align(u4, b4), "")
		debug.SetGCPercent(gc)
		t.Logf("%s: b608Spans %v at 1 MiB, %v at 4 MiB (%.1fx)", name, small, large, float64(large)/float64(small))
		if large > 8*small {
			t.Errorf("%s: b608Spans %v at 1 MiB, %v at 4 MiB (%.1fx)", name, small, large, float64(large)/float64(small))
		}
	}
}

// TestStringIsLinearOnRewrites holds String linear on the same texts: 4
// times the text costs about 3.5 to 4 times as long, at most 6 here, for
// a loaded host (a quadratic alignment cost 8 to 10 times).
func TestStringIsLinearOnRewrites(t *testing.T) {
	if testing.Short() {
		t.Skip("timing")
	}
	for name, unit := range rewriteFamilies {
		small := bestOf(3, String, strings.Repeat(unit, (32<<10)/len(unit)))
		large := bestOf(3, String, strings.Repeat(unit, (128<<10)/len(unit)))
		t.Logf("%s: %v at 32 KiB, %v at 128 KiB (%.1fx)", name, small, large, float64(large)/float64(small))
		if large > 6*small {
			t.Errorf("%s: String %v at 32 KiB, %v at 128 KiB (%.1fx)", name, small, large, float64(large)/float64(small))
		}
	}
}

// A value reopened after an escaped closing quote that ends in a key
// (\\\"Qz1 password=\\\") is replaced from its first byte: beforeSegments
// writes the rule's escaped opening quote once and no byte of the value,
// even where a later stage would hide that byte again.
func TestBeforeSegmentsReopensEscapedValueWhole(t *testing.T) {
	for _, s := range []string{
		`{\\\"password\\\":\\\"Qz1 password=\\\"QzSecond rest`,
		`{\\\"password\\\":\\\"Qz1 token: \\\" QzSecond rest`,
		`x=\\\"a\\\" token=\\\"Qz1 secret=\\\"QzSecond`,
	} {
		got := beforeSegments(s)
		if strings.Contains(got, "Q") || !strings.Contains(got, Mark) {
			t.Errorf("beforeSegments(%s) = %s", s, got)
		}
	}
}

// The quote that opens an unclosed value at a text's last Mark is one
// b608d2518 also writes after that Mark (token='\r\n -> token='[R]'\r\n):
// the last piece's longest form claims it, and the middle piece that
// needs it does not align unless the shorter form is tried.
func TestB608SpansEndQuoteAlsoOpens(t *testing.T) {
	for _, s := range []string{
		"Authorization: \"--password \"token='\r\n\\npass: 'w QzV0';\\npass: 'w QzV1'",
		"x=\"atoken='--token 'upstreamAuthorization: \"\n\\rpass => \"w;QzV0\"",
		"/p?qx='atoken='\r\n\\tpass: \"w QzV0\"",
	} {
		if _, ok := b608Spans(s, b608String(s)); !ok {
			t.Errorf("b608Spans does not align b608String(%q) = %q", s, b608String(s))
		}
		if strings.Contains(String(s), "QzV") {
			t.Errorf("String(%q) = %q", s, String(s))
		}
	}
}

// A value quoted with an escaped quote is closed only by that quote,
// escaped as it was opened: the other quote is part of it (horse's), and
// nothing of the value after it is kept.
func TestStringEscapedValueClosesOnItsOwnQuote(t *testing.T) {
	for _, s := range []string{
		`{\\\"password\\\":\\\"QzFirst correct horse's QzTail\\\"}`,
		`{\\'password\\':\\'QzFirst say "hi" QzTail\\'}`,
		`x --password \\\"QzFirst it's QzTail\\\" y`,
		// A quote escaped deeper than the value's own is part of it.
		`{\\\"password\\\":\\\"QzFirst \\\\\\\"quoted\\\\\\\" QzTail\\\"}`,
		`{\\'password\\':\\'QzFirst \\\\\\'in\\\\\\' QzTail\\'}`,
		// A quote escaped less than its own does not close it: to its
		// line's end.
		`{\\\"password\\\":\\\"QzFirst QzTail"} rest`,
		// Opened deeper than maxEscapeDepth: closed by any escaped quote.
		`{` + strings.Repeat(`\`, 40) + `"password` + strings.Repeat(`\`, 40) + `":` + strings.Repeat(`\`, 40) + `"QzFirst QzTail` + strings.Repeat(`\`, 40) + `"}`,
	} {
		if got := String(s); strings.Contains(got, "Qz") {
			t.Errorf("String(%s) = %s", s, got)
		}
	}
}

// escapeDepths reads each run of backslashes before a quote whole.
func TestEscapeDepths(t *testing.T) {
	d, deeper := escapeDepths(`a\"b\\\'c\\\\x\\\\\\\"` + strings.Repeat(`\`, maxEscapeDepth+1) + `"`)
	if fmt.Sprint(d) != "[1 3 7]" || !deeper {
		t.Errorf("escapeDepths = %v, %v; want [1 3 7], true", d, deeper)
	}
}

// A value is closed at its own depth: what follows it is kept.
func TestStringEscapedValueKeepsTheNextField(t *testing.T) {
	for _, s := range []string{
		`{\\\"password\\\":\\\"QzA \\\\\\\"in\\\\\\\" w\\\",\\\"user\\\":\\\"bob\\\"}`,
		`{\"msg\":\"{\\\"password\\\":\\\"QzA w\\\"}\",\"user\":\"bob\"}`,
		`{\"msg\":\"{\\\"password\\\":\\\"QzA w\\\",\\\"user\\\":\\\"bob\\\"}\"}`,
	} {
		if got := String(s); strings.Contains(got, "QzA") || strings.Contains(got, " w") || !strings.Contains(got, "bob") {
			t.Errorf("String(%s) = %s", s, got)
		}
	}
}

// A value opened at an escape depth JSON does not make (two backslashes)
// closes on a quote escaped as deep or less, and the field after it is
// kept; one escaped deeper is part of it.
func TestStringEscapedValueOddDepth(t *testing.T) {
	s := `{\\'password\\':\\'QzA \\\\'in\\\\' w\\',\\'user\\':\\'bob\\'}`
	if got := String(s); strings.Contains(got, "QzA") || strings.Contains(got, "in") || !strings.Contains(got, "bob") {
		t.Errorf("String(%s) = %s", s, got)
	}
}
