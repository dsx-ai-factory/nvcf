// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"fmt"
	"math/rand"
	"runtime"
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
	`\npass: 'w %s'`, `\tpass: "w %s"`, `\rpass => "w;%s"`,
	// Block scalars escaped twice; a header and a query JSON-escaped
	// (\u003e, \u0026); an escaped apostrophe in a single-quoted value;
	// a backtick-quoted value holding "}".
	`cfg:\\n  password: |\\n    w %s\\n  user: bob\\n`, `token: |2+\\r\\n  %s\\r\\n`, `api_key: \u003e-\n  w %s\n`,
	`https://h.example/p?a=1\u0026code=%s#f`, `token: 'w\\'%s,c'`, "refresh_token:\t`w}%s`",
	`password: 'w\u0027%s c'`}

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
	// Review pass p: texts read in more than one view.
	"json-query": `{"msg":"GET /p?a=1\u0026b=2 \u003cok\u003e"}` + "\n",
	"json-key":   `{"msg":"password=x\u0026y=1 token=\u0022a b\u0022"}` + "\n",
	"sq-deep":    `token: 'a\\'b' user=bob` + "\n",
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

// Review pass m (cb3d5f02f): a block scalar escaped twice, a header and a
// query separator JSON-escaped as \u003e and \u0026 (Go's encoding/json),
// an escaped apostrophe in a single-quoted value and a backtick-quoted
// value holding "}" keep no part of the value.
func TestStringReviewPassM(t *testing.T) {
	for _, c := range []struct{ id, in string }{
		{"M1", `{"msg":"{\"config\":\"cfg:\\n  password: |\\n    QzM1a QzM1b\\n    QzM1c\\n  user: bob\\n\"}"}`},
		{"M1-crlf", `{"msg":"{\"config\":\"token: |2+\\r\\n  QzM1d\\r\\n\"}"}`},
		{"M2", `{"config":"api_key: ` + `\` + `u003e-\n  QzM2a\n  QzM2b\n"}`},
		{"M3", `{"u":"https://h.example/p?a=1` + `\` + `u0026code=QzM3a#QzM3b"}`},
		{"M5", `"token: 'QzM5a\\'QzM5b,c\n'"`},
		{"M6", "refresh_token:\t`QzM6a}QzM6b`"},
		// A JSON-escaped apostrophe inside a single-quoted value: it
		// decodes to an escaped one, which does not close the value.
		{"u0027", `password: 'QzU1a` + `\` + `u0027QzTail'`},
		{"u0027-json", `{"m":"password: 'QzU2a` + `\` + `u0027QzU2b c'"}`},
		{"u0027-2x", `{"m":"{\"c\":\"password: 'QzU3a` + `\\` + `u0027QzU3b c'\"}"}`},
	} {
		if out := String(c.in); strings.Contains(out, "Qz") {
			t.Errorf("%s: String(%s) = %s", c.id, c.in, out)
		}
	}
	// What is decoded: each \u escape of the five, at its depth; nothing
	// else, and no run that is not a depth.
	for in, want := range map[string]string{
		`a\u0026b \u003E \u0027 \u0022`:      `a&b > \' \"`,
		`\\u0026 \\u0022`:                    `& \\\"`,
		`\\\u0026 \u0041 \u00e9 u0026 \u002`: `\\\u0026 \u0041 \u00e9 u0026 \u002`,
	} {
		if got := jsonPunct(in); got != want {
			t.Errorf("jsonPunct(%s) = %s; want %s", in, got, want)
		}
	}
}

// Review pass n (1fa6c55ad): a decoded escape ends a value where its
// escaped form did not ("&" ends an unquoted value, \" a value quoted
// with \"), so decoding before redacting kept what follows it. Decoding
// only adds to what is replaced: nothing of these values is kept.
func TestStringDecodedPunctKeepsNoPartOfAValue(t *testing.T) {
	for _, c := range []struct{ id, in string }{
		{"P2-1", `{"msg":"PGPASSWORD=Pa\u0026QzB"}`},
		{"unq-0022", `password=QzA\u0022QzB`},
		{"unq-0027", `password=QzA\u0027QzB`},
		{"unq-0026", `password=QzA\u0026QzB`},
		{"unq-003c", `password=QzA\u003cQzB`},
		{"unq-003e", `password=QzA\u003eQzB`},
		{"unq-0022-k2", `password=QzA\\u0022QzB`},
		{"unq-0026-json", `{"msg":"password=QzA\u0026QzB"}`},
		{"dq-in-nd", `password=\"QzA\u0022 QzB\"`},
		{"dq-in-nd-json", `{\"password\":\"QzA\u0022 QzB\"}`},
		{"dq-in-nd-json-nested", `{"m":"{\"password\":\"QzA\u0022 QzB\"}"}`},
		{"sur-2", `password=\"\ud83d\u0022QzA QzB\"`},
		// What decoding found before is still found.
		{"net-d1", `{\u0022password\u0022:\u0022QzA QzB\u0022}`},
		{"url", `https://h/p?a=1\u0026token=QzA\u0026b=2`},
		{"u0027", `password: 'QzU1a\u0027QzTail'`},
	} {
		out := String(c.in)
		if strings.Contains(out, "Qz") {
			t.Errorf("%s: String(%s) = %s", c.id, c.in, out)
		}
		if String(out) != out {
			t.Errorf("%s: String is not idempotent on %s", c.id, out)
		}
	}
}

// Whatever String replaces reading a text as it is, it replaces reading
// it decoded too (stringWith without decode is the first alone): over
// each value form, key quoting and escape depth of the five escapes
// jsonPunct decodes, and over random texts of escapes, quotes and
// punctuation after a key.
func TestStringDecodingOnlyAdds(t *testing.T) {
	check := func(in string, marks []string) {
		t.Helper()
		raw, both := stringWith(in, false), String(in)
		for _, m := range marks {
			if !strings.Contains(raw, m) && strings.Contains(both, m) {
				t.Errorf("decoding keeps %s:\n in   %s\n raw  %s\n both %s", m, in, raw, both)
			}
		}
	}
	forms := []func(v string) string{
		func(v string) string { return v },
		func(v string) string { return `"` + v + `"` },
		func(v string) string { return `'` + v + `'` },
		func(v string) string { return `\"` + v + `\"` },
		func(v string) string { return `\\\"` + v + `\\\"` },
		func(v string) string { return "`" + v + "`" },
	}
	wraps := []func(s string) string{
		func(s string) string { return s },
		func(s string) string { return `{"msg":"x ` + s + ` y"}` },
		func(s string) string { return "x " + s + "\n" },
	}
	for _, k := range []string{"password", "token", "api_key", "client_secret", "PGPASSWORD", "secret"} {
		for _, kq := range []string{"%s", `"%s"`, `\"%s\"`, `'%s'`} {
			for _, sp := range []string{"=", ": ", ":", " = "} {
				for _, e := range []string{"0022", "0027", "0026", "003c", "003e"} {
					for _, depth := range []int{1, 2, 4} {
						v := "QzA" + strings.Repeat(`\`, depth) + "u" + e + "QzB"
						for _, f := range forms {
							for _, w := range wraps {
								check(w(fmt.Sprintf(kq, k)+sp+f(v)), []string{"QzA", "QzB"})
							}
						}
					}
				}
			}
		}
	}
	parts := []string{`\u0022`, `\u0026`, `\u0027`, `\u003c`, `\u003e`, `\\u0022`, `\\u0026`, `\\\\u0027`, `\U0022`,
		`"`, `'`, `\"`, `\'`, `\\'`, `\\"`, `\\`, `&`, ` `, `,`, `;`, `}`, `{`, `:`, `=`, `\n`, "\n", `%3D`, "`", `#`, `?`}
	keys := []string{`password=`, `"token": `, `\"secret\":`, `'api_key': `, `PGPASSWORD=`, `--token `, `sig=`, `https://h/p?a=1\u0026token=`}
	rng := rand.New(rand.NewSource(4186))
	for n := 0; n < 4000; n++ {
		var b strings.Builder
		var marks []string
		for range 1 + rng.Intn(2) {
			b.WriteString(keys[rng.Intn(len(keys))])
			for range 2 + rng.Intn(5) {
				if rng.Intn(2) == 0 {
					m := fmt.Sprintf("Qz%d", len(marks)+10)
					marks = append(marks, m)
					b.WriteString(m)
				}
				b.WriteString(parts[rng.Intn(len(parts))])
			}
			b.WriteString(" ")
		}
		check(b.String(), marks)
	}
}

// Review pass n (1fa6c55ad): a single-quoted value read at its own depth
// ends at a quote after an even run of backslashes (escaped backslashes,
// as in C:\\), and the field after it is found; read inside a JSON string,
// where an even run escapes the quote, nothing of it is kept either.
func TestStringSingleQuotedEscapeParity(t *testing.T) {
	for _, in := range []string{
		`token='C:\\' password='QzA QzB'`,
		`token='x\\', password='QzA'`,
		`{'token': 'x\\', 'password': 'QzA'}`,
		`token='x\\' api_key='QzA'`,
		`token='x\\' client_secret: 'QzA'`,
		`token='x\\'db.password'%3AQzA`,
		`token='x\\'password'=QzA`,
		`token='x\\'password': QzA`,
		`token='x\\' 'password'=QzA`,
		`token='x\\', 'password': QzA`,
		`{"m":"{'token': 'x\\\\', 'password': 'QzA'}"}`,
		// An even run inside a JSON string escapes the quote.
		`"token: 'QzM5a\\'QzM5b,c\n'"`,
		`{"m":"password: 'QzU2a\\'QzU2b c'"}`,
		// An odd run escapes it at any depth.
		`token='QzA\'QzB' user=bob`,
		`token='QzA\\\'QzB' user=bob`,
	} {
		out := String(in)
		if strings.Contains(out, "Qz") {
			t.Errorf("String(%s) = %s", in, out)
		}
		if String(out) != out {
			t.Errorf("String is not idempotent on %s", out)
		}
	}
	// What is kept after such a value: the reading with sqValueDeep, where
	// the even run escapes the quote, takes the text to the next quote or
	// the line's end, and what either reading finds is replaced (a value
	// cannot tell which it is; 1fa6c55ad read it so alone). The field
	// after it is lost with the value, and no more than that.
	for in, want := range map[string]string{
		`token='x\\' user='bob'`:            `token='[REDACTED]'bob'`,
		`token='x\\' user=bob status=ready`: `token='[REDACTED]'`,
		`token='x\\', user='bob', id=7`:     `token='[REDACTED]'bob', id=7`,
	} {
		if out := String(in); out != want {
			t.Errorf("String(%s) = %s; want %s", in, out, want)
		}
	}
}

// Review pass p (6077073c9): a decoded escape right after a flag or a key
// and a line break starts that key's value; and a value the decoded
// reading finds over two steps keeps its key while the reading as written
// replaces the text around it. Nothing of these values is kept.
func TestStringReviewPassP(t *testing.T) {
	for _, c := range []struct{ in, secret string }{
		{"--passwordapi_key--password\n\\\\u0026QzP1a &Authorization: Bearer \tQzP1b>", "QzP1a"},
		{"u0022\\\\u0026 x--password--passwordtoken\\r\\n\\\\u0026QzP2a\"", "QzP2a"},
		{"Authorization: Bearer --password\\U0022--passwordPGPASSWORD\tPGPASSWORD&secret\\rQzP3a\"QzP3b", "QzP3a"},
		{"Authorization: Bearer --password\\U0022--passwordPGPASSWORD\tPGPASSWORD&secret\\rQzP3a\"QzP3b", "QzP3b"},
		{"\n%22x PGPASSWORD\\'--password\n\\\\u0026QzP4a<'", "QzP4a"},
		{"\\\"\"\\'>&>x--password\\n\t\\\\u0026<QzP5a\nrest", "QzP5a"},
		{"}--password\\r\\\\u0026QzP6a", "QzP6a"},
	} {
		if out := String(c.in); strings.Contains(out, c.secret) {
			t.Errorf("String(%q) = %q keeps %s", c.in, out, c.secret)
		}
	}
}

// The CodeRabbit review of fc5b50458: a key on the line before a value
// with an escaped backslash before a "'" (deepMayAdd read the value's line
// only), a quote's escape right before a token in a text with no key
// (decodedMayAdd's quote case did not look for a token), and a block
// scalar's escaped header 64 spaces after its key (punctMayAdd read 64
// bytes before the escape). Each kept its secret at fc5b50458, not at
// 1fa6c55ad; so did the last two, found by a differential.
func TestStringCodeRabbitFc5b50458(t *testing.T) {
	gap := strings.Repeat(" ", 64)
	for _, c := range []struct{ in, secret string }{
		{"password:\n'head\\\\'QzCR1a'", "QzCR1a"},
		{"password:\r\n\n  'head\\\\'QzCR1b' user=bob", "QzCR1b"},
		{`{"msg":"x~U0022ghp_QzCR2aBcdefghijklmnopqrstuvwxyz012345"}`, "QzCR2a"},
		{`{"msg":"x~U0027ghp_QzCR2bBcdefghijklmnopqrstuvwxyz012345~U0027"}`, "QzCR2b"},
		{"password:" + gap + "~U003e\n  QzCR3a\n", "QzCR3a"},
		{"password:" + gap + gap + gap + "~U003e-\n  QzCR3b\n", "QzCR3b"},
		{"--password" + gap + "~U0026QzCR3c", "QzCR3c"},
		// From a differential of the gated readings against 1fa6c55ad and
		// one that reads every text decoded: an escape right after an
		// escaped line break in a value, and one in a URL's path before
		// its query.
		{"PGPASSWORD\\\\':xoxb-\\n~U003EQzCR4a~U003c{:", "QzCR4a"},
		{"Authorization: Bearer Qz6340801x'Qz6340802x secretQz6340803xhttp://h/~U0026Qz6340804x%22/p?Qz6340805x\\\\'\\\\\\~U0026~U0026", "Qz6340805x"},
	} {
		in := strings.ReplaceAll(c.in, "~U", "\\u")
		if out := String(in); strings.Contains(out, c.secret) {
			t.Errorf("String(%q) = %q keeps %s", in, out, c.secret)
		}
	}
}

// A text is read decoded too only when decoding may find more
// (decodedMayAdd): an escape of "&", "<" or ">" in a query or between
// words costs one reading; one before a key, a flag or a token, or after
// a key's separator, and a quote's escape in a text with a key, cost two.
func TestStepViewsReadDecodedOnlyWhenItMayAdd(t *testing.T) {
	for in, want := range map[string]int{
		`{"msg":"GET /v1/models?limit=10\u0026offset=20 \u003cok\u003e"}`: 1,
		`{"msg":"retry with key=abc password=x\u0026y=1"}`:                1,
		`{"msg":"a \u0026 b"}`:                          1,
		`{"msg":"a\u0026token=v"}`:                      2,
		`{"msg":"a \u0026--password v"}`:                2,
		`{"msg":"x\u0026ghp_0123456789abcdefghij0123"}`: 2,
		`{"config":"api_key: \u003e-\n  v"}`:            2,
		"--password\n\\\\u0026v":                        2,
		`{\u0022password\u0022:\u0022v w\u0022}`:        2,
		`{\u0022msg\u0022:\u0022hello\u0022}`:           1,
		`{"msg":"x\u0022ghp_0123456789abcdefghij0123"}`: 2,
		`{"msg":"x\u0022hello"}`:                        1,
		`{"msg":"see http://h/a\u0026b/c?x=1"}`:         2,
		`{"msg":"a: b\\n\u003cc"}`:                      2,
	} {
		if got := len(stepViews(in, true)); got != want {
			t.Errorf("stepViews(%s): %d views, want %d", in, got, want)
		}
	}
}
