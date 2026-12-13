// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build redact_cost

package redact

import (
	"math/rand"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"
)

// The redactor's cost and regression tests: long texts, every corpus
// against b608d2518, and linearity. They take minutes, so they run in
// their own target (redact_cost_test, gotags redact_cost) beside the
// package's other tests (redact_test); go test -tags redact_cost runs
// them with the rest.

// A long text is redacted whole: no part of it apart from the rest, as a
// value's key may be anywhere before it, and nothing of it is left out.
// Its time is linear.
func TestStringRedactsALongTextWhole(t *testing.T) {
	line := "INFO step ok\n"
	head := "password=QzCapHead1\n" + strings.Repeat(line, 3000)
	mid := "Authorization: Bearer QzCapMiddle" + strings.Repeat("x", 100<<10) + "\n" + strings.Repeat(line, 3000)
	tail := strings.Repeat(line, 100) + `password=QzCapEsc1\napi_key=QzCapEsc2` + "\ntoken: QzCapTail1\n"
	in := head + mid + tail
	out := String(in)
	if strings.Contains(out, "Qz") || strings.Contains(out, "xxxx") {
		t.Errorf("String of a long text leaks: %q ... %q", out[:200], out[len(out)-200:])
	}
	if n := strings.Count(out, line); n != 6100 || !strings.HasPrefix(out, "password=[REDACTED]\n") ||
		!strings.HasSuffix(out, "token: [REDACTED]\n") || strings.Contains(out, "omitted") {
		t.Errorf("String of a long text lost some of it: %d of 6100 lines kept; %q ... %q", n, out[:200], out[len(out)-200:])
	}
	if again := String(out); again != out {
		t.Errorf("String is not idempotent on a long text")
	}
	// Its time is linear: both stages run over the whole text. 1 MiB
	// takes at most 8 times 256 KiB, best of 2 (or under 50 ms).
	for _, u := range []string{"a", "x=1&", "password=", "Authorization: ", "a/b:c@", "--token ", `{"k":"v",`, `\n`, "token: |\n"} {
		var took [2]time.Duration
		for i, kb := range []int{256, 1024} {
			in := strings.Repeat(u, kb<<10/len(u)) + " password=QzLongSecret9"
			var out string
			took[i] = time.Hour
			for range 2 {
				start := time.Now()
				out = String(in)
				took[i] = min(took[i], time.Since(start))
			}
			if strings.Contains(out, "QzLongSecret9") {
				t.Errorf("%q x %d KiB: leaks its last secret", u, kb)
			}
		}
		if took[1] > 8*took[0] && took[1] > 50*time.Millisecond {
			t.Errorf("%q: %s at 256 KiB, %s at 1 MiB", u, took[0], took[1])
		}
	}
}

// Authorization and Cookie headers stay linear: 8x the input takes about
// 8x as long (a probe path or an error can be megabytes of them).
func TestStringHeadersStayLinear(t *testing.T) {
	for _, unit := range []string{`authorization:"x" `, `Cookie: a | `} {
		timeOf := func(n int) time.Duration {
			in := strings.Repeat(unit, n/len(unit))
			best := time.Duration(1<<63 - 1)
			for range 3 {
				start := time.Now()
				String(in)
				best = min(best, time.Since(start))
			}
			return best
		}
		small, large := timeOf(32<<10), timeOf(256<<10)
		if ratio := float64(large) / float64(small); ratio > 24 {
			t.Errorf("%q: 8x the input took %.1fx as long (%v, %v): not linear", unit, ratio, small, large)
		}
	}
}

// TestStringNoRegressionFromB608 is the regression oracle: over each
// generator's texts, every secret b608d2518 redacts, String redacts too.
// A secret only String leaves fails it; the totals are logged.
func TestStringNoRegressionFromB608(t *testing.T) {
	for _, g := range []struct {
		name string
		gen  func(*rand.Rand) oracleCase
		seed int64
		n    int
	}{
		{"review1", oracleGen1, 3975, 200000},
		{"review2", oracleGen2, 397502, 60000},
		{"properties", oracleGen3, 39750, 100000},
		{"quoted", oracleGenQuoted, 39751, 50000},
	} {
		head, ref, headOnly, examples := oracleLeaks(g.gen, g.seed, g.n)
		t.Logf("%s: %d texts; leaks: head %d, b608 %d, head only %d", g.name, g.n, head, ref, headOnly)
		for _, e := range examples {
			t.Errorf("%s: only head leaks: %s", g.name, e)
		}
		if headOnly > 0 {
			t.Errorf("%s: %d secrets only head leaks", g.name, headOnly)
		}
	}
	var head, ref int
	for _, c := range oracleTargeted {
		out, refOut := String(c[1]), b608String(c[1])
		h, b := strings.Contains(out, c[2]), strings.Contains(refOut, c[2])
		if h {
			head++
		}
		if b {
			ref++
		}
		if h && !b {
			t.Errorf("%s: only head leaks: %q => %q (b608 %q)", c[0], c[1], out, refOut)
		}
		if again := String(out); again != out {
			t.Errorf("%s: not idempotent: %q => %q => %q", c[0], c[1], out, again)
		}
	}
	t.Logf("review2 targeted: %d cases; leaks: head %d, b608 %d", len(oracleTargeted), head, ref)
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
		ours, ref := perCallPair(String, b608String, c.in, n)
		ratio := float64(ours) / float64(ref)
		t.Logf("%s: String %v, b608d2518 %v (%.2fx)", c.name, ours, ref, ratio)
		if ratio > budget {
			t.Errorf("%s: String takes %v, %.1f times b608d2518's %v; budget %.1f", c.name, ours, ratio, ref, budget)
		}
	}
}

// TestStringCostDeepQuote holds what reading a single-quoted value with
// sqValueDeep too (deepMayAdd, deepValues) costs: String on a JSON log
// line with an escaped backslash before a "'" after a key, against the
// same line with one backslash, which sqValue and sqValueDeep read alike.
// Such a line is not timed against b608d2518 (perfCases): the escaped
// quoted rules it runs already cost 4.7 to 5.6 times b608d2518 on it at
// 1fa6c55ad, before deepValues (review pass p).
func TestStringCostDeepQuote(t *testing.T) {
	if testing.Short() {
		t.Skip("timing")
	}
	deep := strings.Repeat(`{"msg":"retry with key=abc; it\\'s \\'quoted\\' ok \u0026 done"}`+"\n", 64)
	twin := strings.ReplaceAll(deep, `\\'`, `\'`)
	if !deepMayAdd(deep) || deepMayAdd(twin) {
		t.Fatalf("deepMayAdd: %v on the line, %v on its twin; want true, false", deepMayAdd(deep), deepMayAdd(twin))
	}
	n := max(1, 200<<10/len(deep))
	ours, ref := perCallPair(String, func(string) string { return String(twin) }, deep, n)
	ratio := float64(ours) / float64(ref)
	t.Logf("String %v on the line, %v on its twin (%.2fx)", ours, ref, ratio)
	if ratio > 1.6 {
		t.Errorf("String takes %v on a line with an escaped backslash before a quote, %.2f times its %v on the twin; budget 1.6", ours, ratio, ref)
	}
}

// costRounds is how many timed rounds perCallPair and bestPair take the
// best of. A test that shares its host with others (bazel runs targets
// side by side) loses whole rounds to them; the best of several,
// interleaved so that both sides of a ratio see the same load, is what the
// code costs.
const costRounds = 9

// perCallPair is perCall of f and of g on s, their rounds interleaved: the
// best time a call of each takes.
func perCallPair(f, g func(string) string, s string, n int) (time.Duration, time.Duration) {
	bf, bg := time.Duration(1<<62), time.Duration(1<<62)
	for run := 0; run < costRounds; run++ {
		for i, fn := range []func(string) string{f, g} {
			runtime.GC()
			start := time.Now()
			for k := 0; k < n; k++ {
				fn(s)
			}
			d := time.Since(start) / time.Duration(n)
			if i == 0 {
				bf = min(bf, d)
			} else {
				bg = min(bg, d)
			}
		}
	}
	return bf, bg
}

// bestPair is the best time f takes on a and on b, their rounds
// interleaved.
func bestPair(f func(string) string, a, b string) (time.Duration, time.Duration) {
	ba, bb := time.Duration(1<<62), time.Duration(1<<62)
	for run := 0; run < costRounds; run++ {
		runtime.GC()
		start := time.Now()
		f(a)
		ba = min(ba, time.Since(start))
		runtime.GC()
		start = time.Now()
		f(b)
		bb = min(bb, time.Since(start))
	}
	return ba, bb
}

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

// TestExtraIsLinear holds extra's time linear in its text's length on
// runs of what its rules read: 8 times the text takes at most 24 times as
// long (best of costRounds, interleaved; a quadratic rule takes 64
// times). Keys glued key to key (password=password=…) took 44 times
// before values stepped over them at once.
func TestExtraIsLinear(t *testing.T) {
	if testing.Short() {
		t.Skip("timing")
	}
	units := []string{"a", "x=1&", "password=", "password%3D", "Authorization: ", "a/b:c@", "--token ", `{"k":"v",`, `\n`, "token: |\n",
		`password=a\n`, `"password": "`, "'", `\"`, "password: \"a\n", "secret: |\n  ", "{", "[", "password: {", "credentials = [",
		"-----BEGIN PRIVATE KEY-----\n", "DB_PASSWORD_ENC=", "GITHUB_TOKEN ", "Bearer ", "Basic\n", "//u:p@", "https://h/p?sig=", `\\`, `\t`,
		"password:\n  ", "api_key: 'a", "docker login -p ", `--token\n`, "abcpassword:", "x password=a token=b ", "pass:\n\"credentials\": "}
	for _, u := range units {
		small, large := bestPair(extra, strings.Repeat(u, 16<<10/len(u)), strings.Repeat(u, 128<<10/len(u)))
		if large > 24*small && large > 20*time.Millisecond {
			t.Errorf("extra on %q: %v at 16 KiB, %v at 128 KiB (%.1fx)", u, small, large, float64(large)/float64(small))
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
