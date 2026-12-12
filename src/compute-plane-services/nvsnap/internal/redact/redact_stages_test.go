// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"
)

// The fourth review's cases (#3975): a secret after a URL-encoded
// separator and an escape, and long texts.

func TestStringURLEncodedSeparatorThenEscape(t *testing.T) {
	for _, c := range [][2]string{
		{`password%3Dabc\nQzR01secret`, "QzR01secret"},
		{`form: x=1&api_key%3Aabc\r\nQzR02secret&y=2`, "QzR02secret"},
		{`body="user=a&password%3Dp1\np2QzR03"`, "p2QzR03"},
		{`password%3dabc\tQzR10secret`, "QzR10secret"},
		{`token%3aabc\nQzR11secret`, "QzR11secret"},
		{`DB_PASSWORD_ENC%3Dabc\nQzR12secret`, "QzR12secret"},
		{`cookie:'abc\"QzR04secret'`, "QzR04secret"},
		{`x AccountKey": "a\r\nb, authorization": "QzR05a\nQzR05b"`, "QzR05"},
		{`--Password": "QzR06a\u000aQzR06b next`, "QzR06"},
		{`token: "QzR07a\nQzR07b`, "QzR07"},
		{"password:\n  \\\"QzR08a QzR08b\\\"", "QzR08"},
		{"secret: |\n  QzR09body\n", "QzR09body"},
		// An escaped backslash: \\n is no line break, the value runs on.
		{`private_key = a\\nQzS;`, "QzS"},
	} {
		out := String(c[0])
		if strings.Contains(out, c[1]) {
			t.Errorf("String(%q) = %q; leaks %q", c[0], out, c[1])
		}
		if again := String(out); again != out {
			t.Errorf("String(%q) = %q, then %q: not idempotent", c[0], out, again)
		}
	}
}

// capPad is n bytes, at most, of log lines with nothing to redact.
func capPad(n int) string { return strings.Repeat("INFO filler line ok\n", n/20) }

// TestStringIsNotCapped holds that String redacts a long text whole and
// leaves none of it out: a value is redacted with its key, wherever in
// the text they are (the 16th review's P1: a 502's error after 84 KiB of
// diagnostics kept its second key when only the text's tail was
// redacted).
func TestStringIsNotCapped(t *testing.T) {
	const pass, key = "QzP16hunter2", "QzP16k9Xv2LmQ8rTz"
	for _, f := range []string{
		`password=` + pass + `\napi_key=` + key,
		`password: ` + pass + `\napi_key: ` + key,
		`password=` + pass + `\nAPI_KEY ` + key,
		`"password": "` + pass + `"\n"api_key": "` + key + `"`,
	} {
		small := String(f)
		if strings.Contains(small, pass) || strings.Contains(small, key) {
			t.Fatalf("String(%q) = %q; leaks", f, small)
		}
		for _, n := range []int{10 << 10, 63 << 10, 65 << 10, 84 << 10, 130 << 10} {
			pad := capPad(n)
			for _, in := range []string{pad + f, f + "\n" + pad, pad + f + "\n" + pad} {
				out := String(in)
				if strings.Contains(out, pass) || strings.Contains(out, key) {
					t.Errorf("String of %d bytes (%q, %d bytes of lines around it) leaks", len(in), f, n)
				}
				if strings.Count(out, "INFO filler line ok\n") != strings.Count(in, "INFO filler line ok\n") || strings.Contains(out, "omitted") {
					t.Errorf("String of %d bytes left some of it out", len(in))
				}
			}
		}
	}
}

// TestStringLongMultiLineSecrets holds the fourth review's cap shapes,
// now with no cap: a multi-line secret is redacted whole however long
// the text and wherever in it the secret starts.
func TestStringLongMultiLineSecrets(t *testing.T) {
	b32 := "ABCDEFGHabcdefgh0123456789+/ABCD"
	b64 := strings.Repeat("ABCDEFGHabcdefgh0123", 4)[:64]
	cut := 32<<10 - 64
	// Opened in the left-out middle, running on into the tail.
	mk := func(structure string) string { return capPad(100<<10-40<<10) + structure + capPad(1000) }
	cases := map[string]struct{ in, secret string }{
		"pem32-tail":          {mk("-----BEGIN RSA PRIVATE KEY-----\n" + strings.Repeat(b32+"\n", 1300) + "-----END RSA PRIVATE KEY-----\n"), b32},
		"json-creds-tail":     {mk("\"credentials\": {\n" + strings.Repeat("  \"client_id\": \"QzJsonTail0\",\n", 1300) + "}\n"), "QzJsonTail0"},
		"array-tail":          {mk("secrets = [\n" + strings.Repeat("  \"QzArrTail0\",\n", 2800) + "]\n"), "QzArrTail0"},
		"yaml-block-tail":     {mk("password: |\n" + strings.Repeat("  QzYamlTail000000000\n", 2000)), "QzYamlTail"},
		"head-key-only-1line": {capPad(32<<10-30) + "password=" + strings.Repeat("QzHeadLine", 4000) + "\n" + capPad(40<<10), "QzHeadLine"},
		// Across the head's cut.
		"yaml-block-straddle":  {capPad(cut-2000) + "password: |\n" + strings.Repeat("  QzYamlBody0000000000000000\n", 400) + capPad(cut+4000), "QzYamlBody"},
		"pem32-straddle":       {capPad(cut-2000) + "-----BEGIN RSA PRIVATE KEY-----\n" + strings.Repeat(b64[:32]+"\n", 300) + "QzPemTail01\n-----END RSA PRIVATE KEY-----\n" + capPad(cut+4000), b64[:32]},
		"json-creds-straddle":  {capPad(cut-2000) + "\"credentials\": {\n" + strings.Repeat("  \"client_id\": \"QzJsonBody00\",\n", 300) + "}\n" + capPad(cut+4000), "QzJsonBody00"},
		"one-line-creds":       {`{"credentials": {` + strings.Repeat(`\"x\": \"QzOneLine0\", `, 4000) + "}}", "QzOneLine0"},
		"quoted-spaces":        {`msg="x" password="` + strings.Repeat("QzQuoted word ", 6000) + `"`, "QzQuoted"},
		"env-line-straddle":    {capPad(cut-50) + "DB_PASSWORD_ENC=" + strings.Repeat("QzEnvLong", 2000) + "\n" + capPad(cut+4000), "QzEnvLong"},
		"array-straddle":       {capPad(cut-2000) + "secrets = [\n" + strings.Repeat("  \"QzArrItem\",\n", 3000) + "]\n" + capPad(cut+4000), "QzArrItem"},
		"yaml-tail-straddle":   {capPad(cut+30000) + "token: >\n" + strings.Repeat("  QzTailYaml000000000\n", 3000) + capPad(3000), "QzTailYaml"},
		"escaped-block-tail":   {mk(`"cfg": "secret: |\n` + strings.Repeat(`  QzEscBlock0\n`, 4000) + "\"\n"), "QzEscBlock0"},
		"escaped-quoted-tail":  {mk(`password="` + strings.Repeat(`QzEscQuoted\n`, 5000) + "\"\n"), "QzEscQuoted"},
		"nested-object-tail":   {mk("{\"auth\": {\"inner\": {\n" + strings.Repeat("  \"k\": \"QzNested00\",\n", 2000) + "}}}\n"), "QzNested00"},
		"pem-no-end-tail":      {mk("-----BEGIN PRIVATE KEY-----\n" + strings.Repeat(b32+"\n", 2000)), b32},
		"yaml-block-crlf-tail": {mk("token: |\r\n" + strings.Repeat("  QzCrlfTail00\r\n", 2000)), "QzCrlfTail00"},
	}
	for name, c := range cases {
		out := String(c.in)
		if n := strings.Count(out, c.secret); n > 0 {
			t.Errorf("%s: String of %d bytes leaks %q %d times", name, len(c.in), c.secret, n)
		}
		if again := String(out); again != out {
			t.Errorf("%s: String is not idempotent on the long text", name)
		}
	}
}

// The fourth review's grammar (gen3): keys of every case and some with
// a terminal escape, a zero-width space or a Unicode fold in them, each
// separator (URL-encoded ones too), and a secret in two halves joined by
// an escape, a quote's escape or a space.
var (
	g3keys = []string{"password", "PASSWORD", "Password", "passwd", "pwd", "token", "TOKEN", "api_key", "apiKey", "secret",
		"client_secret", "credentials", "auth", "authorization", "cookie", "sig", "sas", "AccountKey", "private_key",
		"DB_PASSWORD_ENC", "SECRET_KEY_BASE", "GITHUB_TOKEN", "HF_TOKEN", "x-api-key", "toKen", "\u017fecret", "K\u2091y",
		"pass\x1b[0mword", "\x1b[31mtoken\x1b[0m", "pa\u200bssword", "TOKEN_", "my.token", "db-pass"}
	g3seps  = []string{"=", ": ", ":", " = ", "=>", "%3D", "%3A", `\":\"`, `": "`, "\t", `\t`, ": |\n  ", ":\n  ", `:\n  `, " ", "=\"", "='", `=\"`}
	g3joins = []string{`\n`, `\t`, `\r\n`, `\"`, `\\`, `\u000a`, "\v", " ", " ", "\n  ", `\\n`, "", "/", "+", "@"}
	g3pre   = []string{"", " ", "\n", `\n`, "{", "{\"", `{\"`, "--", "-", "export ", "[", "(", ",", ";", "|", ":", "x", "\x1b[1m", "\t", `\t`, "\v", " ", "\x00"}
	g3post  = []string{"", " ", "\n", `\n`, "\"", `\"`, "'", "}", `\"}`, ",", ";", "&x=1", " next", "\r\n", `\r\n`}
)

const g3alnum = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

func g3half(r *rand.Rand, tag string) string {
	var b strings.Builder
	b.WriteString("Qz" + tag)
	for i := 0; i < 6+r.Intn(10); i++ {
		b.WriteByte(g3alnum[r.Intn(len(g3alnum))])
	}
	return b.String()
}

func oracleGen4(r *rand.Rand) oracleCase {
	var b strings.Builder
	var secrets []string
	for k := 0; k < 1+r.Intn(3); k++ {
		b.WriteString(g3pre[r.Intn(len(g3pre))])
		b.WriteString(g3keys[r.Intn(len(g3keys))])
		sep := g3seps[r.Intn(len(g3seps))]
		b.WriteString(sep)
		a, c := g3half(r, fmt.Sprintf("a%d", k)), g3half(r, fmt.Sprintf("b%d", k))
		quote := [...]string{`"`, `\"`, "'", ""}[r.Intn(4)]
		if strings.HasSuffix(sep, `"`) || strings.HasSuffix(sep, "'") {
			quote = ""
		}
		b.WriteString(quote + a + g3joins[r.Intn(len(g3joins))] + c + quote)
		b.WriteString(g3post[r.Intn(len(g3post))])
		secrets = append(secrets, a, c)
	}
	return oracleCase{in: b.String(), secrets: secrets}
}

// TestStringGen4 holds String, over 80000 of gen3's texts, to: no secret
// b608d2518 redacts left, idempotent, no panic.
func TestStringGen4(t *testing.T) {
	head, ref, headOnly, examples := oracleLeaks(oracleGen4, 397503, 80000)
	t.Logf("gen3: secrets left: String %d, b608d2518 %d; String only %d", head, ref, headOnly)
	if headOnly > 0 {
		t.Errorf("String leaves %d secrets b608d2518 redacts: %s", headOnly, strings.Join(examples, "\n"))
	}
	var mu sync.Mutex
	bad := 0
	var wg sync.WaitGroup
	for shard := 0; shard < 8; shard++ {
		wg.Add(1)
		go func(shard int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(397503 + int64(shard)))
			for i := 0; i < 10000; i++ {
				c := oracleGen4(r)
				out := String(c.in)
				if again := String(out); again != out {
					mu.Lock()
					if bad++; bad <= 5 {
						t.Errorf("not idempotent: %q\n  -> %q\n  -> %q", c.in, out, again)
					}
					mu.Unlock()
				}
			}
		}(shard)
	}
	wg.Wait()
	if bad > 0 {
		t.Errorf("String is not idempotent on %d texts", bad)
	}
}

// TestStringSoupIdempotent holds String idempotent, with no panic, over
// 200000 dense runs of keys, escapes, quotes and separators.
func TestStringSoupIdempotent(t *testing.T) {
	atoms := []string{"password=", "token:", "--token ", `\n`, `\t`, `\"`, `\\`, "\"", "'", " ", "a", "Qz9", "{", "}", "[", "]", ",", ";", "&",
		"DB_PASSWORD_ENC=", "GITHUB_TOKEN ", "Authorization: ", "Bearer ", "Basic ", "\n", "\r", "%3D", "=", ":", "|", "//u:p/x@h", "https://", "?sig=", "\x1b[", "m", "\v", " "}
	var mu sync.Mutex
	bad := 0
	var wg sync.WaitGroup
	for shard := 0; shard < 8; shard++ {
		wg.Add(1)
		go func(shard int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(397504 + int64(shard)))
			for i := 0; i < 25000; i++ {
				var b strings.Builder
				for k := 0; k < 3+r.Intn(30); k++ {
					b.WriteString(atoms[r.Intn(len(atoms))])
				}
				in := b.String()
				out := String(in)
				if again := String(out); again != out {
					mu.Lock()
					if bad++; bad <= 5 {
						t.Errorf("not idempotent: %q\n  -> %q\n  -> %q", in, out, again)
					}
					mu.Unlock()
				}
			}
		}(shard)
	}
	wg.Wait()
	if bad > 0 {
		t.Errorf("String is not idempotent on %d texts", bad)
	}
}

// perfCases are the fourth review's timing texts.
var perfCases = []struct{ name, in string }{
	{"logline-nohint-150B", `gpushare: suspended the process tree of fn/engine-0 (pid 4123) in 2.31s; 8 GPUs, 640 GiB checkpointed to /var/lib/nvsnap/x`},
	{"logline-hint-300B", `CRIU restore: cannot read the token file /var/run/secrets/kubernetes.io/serviceaccount/token: open failed: permission denied; the key manager returned 403 for pod fn/engine-0 container engine`},
	{"logline-words-200B", `signal 0 sent; 12 checks passed; max_tokens=4096 keys loaded; auth ok; the sig verified; docker image pulled; health check done`},
	{"err-4KiB-mixed", strings.Repeat("dial tcp 10.0.0.1:443: i/o timeout; retry with key=abc password=x Authorization: Bearer y\n", 48)},
	{"headers-4KiB", strings.Repeat("Authorization: Basic dXNlcjpwYXNz\n", 120)},
	{"headers-64KiB", strings.Repeat("Authorization: Basic dXNlcjpwYXNz\n", 1900)},
	{"plain-64KiB", strings.Repeat("INFO filler line ok and nothing else\n", 1750)},
}

func BenchmarkString(b *testing.B) {
	for _, c := range perfCases {
		b.Run(c.name, func(b *testing.B) {
			b.SetBytes(int64(len(c.in)))
			for i := 0; i < b.N; i++ {
				String(c.in)
			}
		})
		b.Run(c.name+"/b608", func(b *testing.B) {
			b.SetBytes(int64(len(c.in)))
			for i := 0; i < b.N; i++ {
				b608String(c.in)
			}
		})
	}
}

// perCall is the least time of 5 runs of n calls of f on s, per call.
func perCall(f func(string) string, s string, n int) time.Duration {
	best := time.Duration(1 << 62)
	for run := 0; run < 5; run++ {
		start := time.Now()
		for i := 0; i < n; i++ {
			f(s)
		}
		if d := time.Since(start) / time.Duration(n); d < best {
			best = d
		}
	}
	return best
}

// TestStringCost holds String's time near b608d2518's. A text with no
// key in it costs String what it costs b608d2518 (extra skips it: one
// match, extraHint). A text with something to redact costs at least
// twice as much: String runs b608d2518's redactor again on its output to
// know it is done (b608d2518 is not idempotent: 864 of 50000
// TestStringSoupIdempotent texts), and extra once per step. The bounds
// are generous, for a loaded machine; BenchmarkString measures.
func TestStringCost(t *testing.T) {
	if testing.Short() {
		t.Skip("timing")
	}
	for _, c := range perfCases {
		noKey := strings.HasPrefix(c.name, "logline-nohint") || strings.HasPrefix(c.name, "logline-words") || strings.HasPrefix(c.name, "plain")
		if noKey && extraHint(b608String(c.in)) {
			t.Errorf("%s: extra runs on a text with no key in it", c.name)
		}
		budget := 6.0
		if noKey {
			budget = 2.0
		}
		n := max(1, 200<<10/len(c.in))
		ours, ref := perCall(String, c.in, n), perCall(b608String, c.in, n)
		ratio := float64(ours) / float64(ref)
		t.Logf("%s: String %v, b608d2518 %v (%.2fx)", c.name, ours, ref, ratio)
		if ratio > budget {
			t.Errorf("%s: String takes %v, %.1f times b608d2518's %v; budget %.1f", c.name, ours, ratio, ref, budget)
		}
	}
}

func TestExtraHint(t *testing.T) {
	for _, c := range []struct {
		in   string
		want bool
	}{
		{"signal 0 sent", false},
		{"12 checks passed", false},
		{"max_tokens=4096", false},
		{"keys loaded; auth ok", false},
		{"basic health check", true}, // Basic and a word: the pass checks its shape (tokenLike)
		{"docker image pulled", false},
		{"plain text", false},
		{"password=x", true},
		{"password%3Dx", true},
		{"api_key%3ax", true},
		{`"token": "x"`, true},
		{`token\": \"x`, true},
		{"DB_PASSWORD_ENC=x", true},
		{"GITHUB_TOKEN x", true},
		{"--token x", true},
		{"docker login -p x", true},
		{"Bearer\nx", true},
		{`a\nb`, true},
		{"ſecret=x", true},
		{"Kₑy: x", false},
	} {
		if got := extraHint(c.in); got != c.want || got != extraHintRE.MatchString(c.in) {
			t.Errorf("extraHint(%q) = %v, extraHintRE %v; want %v", c.in, got, extraHintRE.MatchString(c.in), c.want)
		}
	}
}

func TestSpansOf(t *testing.T) {
	for _, c := range []struct {
		u, out string
		ok     bool
		want   string
	}{
		{"abc", "abc", true, "abc"},
		{"a=x b=y", "a=" + Mark + " b=" + Mark, true, "a=" + Mark + " b=" + Mark},
		{"a=x", "a=" + Mark + "?", false, ""},
		{"a#q", "a?" + Mark, false, ""},
		{"k=v", Mark, true, Mark},
		{"k=v", Mark + Mark, true, Mark},
		{"ab", "a" + Mark + "b", true, "a" + Mark + "b"},
	} {
		spans, ok := spansOf(c.u, c.out)
		if ok != c.ok {
			t.Errorf("spansOf(%q, %q): ok %v; want %v", c.u, c.out, ok, c.ok)
			continue
		}
		if ok {
			if got := withSpans(c.u, spans); got != c.want {
				t.Errorf("withSpans(%q, spansOf(%q)) = %q; want %q", c.u, c.out, got, c.want)
			}
		}
	}
	// The union: what either replaces is replaced, one Mark per run.
	u := "a=1 b=2 c=3"
	s1, _ := spansOf(u, "a="+Mark+" b=2 c=3")
	s2, _ := spansOf(u, "a=1 b=2 c="+Mark)
	s3, _ := spansOf(u, "a="+Mark+"b=2 c=3")
	if got, want := withSpans(u, append(append(s1, s2...), s3...)), "a="+Mark+"b=2 c="+Mark; got != want {
		t.Errorf("union = %q; want %q", got, want)
	}
}

// TestStringKeepsOnlyWhatB608Keeps holds the construction, step by
// step: each run of a step's output between two Marks is text
// b608d2518's redactor's output of the step's input holds. A secret the
// first step's b608d2518 output does not hold, String's does not either:
// a later step keeps less of the same text (what b608d2518 writes that
// was not there, a closing quote, no secret holds).
func TestStringKeepsOnlyWhatB608Keeps(t *testing.T) {
	gens := []func(*rand.Rand) oracleCase{oracleGen1, oracleGen2, oracleGen3, oracleGenQuoted, oracleGen4}
	bad := 0
	for g, gen := range gens {
		r := rand.New(rand.NewSource(int64(4000 + g)))
		for i := 0; i < 4000; i++ {
			c := gen(r)
			s := c.in
			for k := 0; k < stagePasses; k++ {
				out, ref := step(s), b608String(s)
				for _, run := range strings.Split(out, Mark) {
					if !strings.Contains(ref, run) {
						if bad++; bad <= 5 {
							t.Errorf("step(%q) keeps %q; b608d2518's output %q does not hold it", s, run, ref)
						}
						break
					}
				}
				if out == s {
					break
				}
				s = out
			}
			ref := b608String(c.in)
			for _, x := range c.secrets {
				if !strings.Contains(ref, x) && strings.Contains(s, x) {
					if bad++; bad <= 5 {
						t.Errorf("String(%q) = %q keeps %q, which b608d2518 removes", c.in, s, x)
					}
				}
			}
		}
	}
}

// TestStringKeepsEscapedBackslashes holds that \\ escapes no "n": the
// text after it is not cut there, and its backslashes are kept.
func TestStringKeepsEscapedBackslashes(t *testing.T) {
	in := "token: QzE04a\t" + `\\nAuthorization: Bearer QzE04b\\n`
	out := String(in)
	if strings.Contains(out, "QzE04") || !strings.HasSuffix(out, `\\n`) {
		t.Errorf("String(%q) = %q; want no secret and its \\\\n kept", in, out)
	}
}

// TestExtraIsLinear holds extra's time linear in its text's length on
// runs of what its rules read: 8 times the text takes at most 24 times as
// long (best of 3; a quadratic rule takes 64 times). Keys glued key to
// key (password=password=…) took 44 times before values stepped over
// them at once.
func TestExtraIsLinear(t *testing.T) {
	if testing.Short() {
		t.Skip("timing")
	}
	units := []string{"a", "x=1&", "password=", "password%3D", "Authorization: ", "a/b:c@", "--token ", `{"k":"v",`, `\n`, "token: |\n",
		`password=a\n`, `"password": "`, "'", `\"`, "password: \"a\n", "secret: |\n  ", "{", "[", "password: {", "credentials = [",
		"-----BEGIN PRIVATE KEY-----\n", "DB_PASSWORD_ENC=", "GITHUB_TOKEN ", "Bearer ", "Basic\n", "//u:p@", "https://h/p?sig=", `\\`, `\t`,
		"password:\n  ", "api_key: 'a", "docker login -p ", `--token\n`, "abcpassword:", "x password=a token=b ", "pass:\n\"credentials\": "}
	best := func(in string) time.Duration {
		d := time.Duration(1 << 62)
		for k := 0; k < 3; k++ {
			start := time.Now()
			extra(in)
			d = min(d, time.Since(start))
		}
		return d
	}
	for _, u := range units {
		small, large := best(strings.Repeat(u, 16<<10/len(u))), best(strings.Repeat(u, 128<<10/len(u)))
		if large > 24*small && large > 20*time.Millisecond {
			t.Errorf("extra on %q: %v at 16 KiB, %v at 128 KiB (%.1fx)", u, small, large, float64(large)/float64(small))
		}
	}
}
