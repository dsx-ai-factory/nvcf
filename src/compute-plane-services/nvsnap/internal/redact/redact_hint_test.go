// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"math/rand"
	"strings"
	"testing"
)

// hintGuards fails t when extraHint skips s but the pass it guards
// (redactPass) would change s: the prefilter may only skip what the pass
// leaves as it is.
func hintGuards(t *testing.T, s string) bool {
	t.Helper()
	if extraHint(s) {
		return false
	}
	if got := redactPass(s); got != s {
		t.Errorf("extraHint skips %q, which redactPass makes %q", s, got)
	}
	return true
}

func TestExtraHintGuardsItsPass(t *testing.T) {
	// The fourth review's P3: a name that names a secret, or Bearer or
	// Basic, then any space (\n, \r\n, \f) before its value.
	for _, s := range []string{
		"DB_PASSWORD\nhunter2-opaque-value",
		"AWS_SECRET_ACCESS_KEY\r\nQzHintValue0123456789",
		"export GITHUB_TOKEN\nQzHintValue0123456789",
		"bearer\f\nQzHintValue0123456789",
		"Basic\f\r\nQzHintValue0123456789==",
	} {
		if !extraHint(s) {
			t.Errorf("extraHint skips %q", s)
		}
		hintGuards(t, s)
	}
	// \v is no space to either (Go's \s): skipped, and the pass agrees.
	hintGuards(t, "MY_API_KEY\vQzHintValue0123456789")
	alpha := []string{"key", "Key", "KEY", "secret", "token", "pass", "pwd", "auth", "sig", "sas", "cookie",
		"bearer", "basic", "docker", "login", "=", ":", "%3D", "%3A", "%3d", "=>", " ", "\t", "\n", "\r", "\v", "\f",
		"\"", "'", "-", "--", "_", "x", "abc", "SECRET_", "PASSWORD", "api", "ghp_", "AKIA", "eyJ", "-----BEGIN ",
		"PRIVATE KEY-----", "\\", "\\n", "é", "K", "ſ", "Ｋ", "\x1b[0m", "?", "&", ",", ";", "{", "}", "[", "]",
		"Authorization", "X-Api-Key", "set-cookie", "passwd", "credentials", "signature", "0123456789abcdef"}
	r := rand.New(rand.NewSource(11))
	skipped := 0
	for i := 0; i < 200000; i++ {
		var b strings.Builder
		for k, n := 0, 1+r.Intn(12); k < n; k++ {
			b.WriteString(alpha[r.Intn(len(alpha))])
		}
		if hintGuards(t, b.String()) {
			skipped++
		}
	}
	// The independent review's alphabet (pass 14): URL and token
	// fragments, encoded separators, key-like words of no known key, and
	// Unicode folds. It kills mutants of extraHint's early returns (its
	// "/" with "?" or "#", and its token prefixes) that the alphabet above
	// does not.
	review := []string{
		"AbCdEfGh01234567", "AbCdEfGh0123456", "Zz9", "abcdefABCDEF0123456789", "0123456789abcdef0123456789abcdef",
		"/", "?", "#", ":", "//", ":/", "%3A%2F%2F", "%40", "%2F", "&", "=", "%3D", ";", ",", " ", "\t", "\n", "\r", "\f", "\v",
		"\"", "'", "-", "--", "----", "_", ".", "+", "~", "|", ">", "{", "}", "[", "]",
		"sk", "hf", "gh", "ghp", "p_", "AKI", "eyJ", "ey", "J", "xo", "x", "glpat", "npm", "SG", "hvs", "ya29", "AIz", "nvapi",
		"Signature", "X-Amz-", "Credential", "Authorization", "Proxy-", "apikey", "api_key", "access_token", "client_secret",
		"session", "sid", "jwt", "otp", "pin", "private", "BEGIN", "END", "RSA", "KEY", "cert", "connection_string",
		"postgres", "mysql", "redis", "mongodb+srv", "user", "admin", "host", "PWD", "Pass", "TOKEN", "Bearer", "Basic",
		"é", "K", "ſ", "\x1b[0m", " ", " ", "Ｋ",
	}
	rr := rand.New(rand.NewSource(14))
	for i := 0; i < 600000 && !t.Failed(); i++ {
		var b strings.Builder
		for k, n := 0, 1+rr.Intn(14); k < n; k++ {
			b.WriteString(review[rr.Intn(len(review))])
		}
		if hintGuards(t, b.String()) {
			skipped++
		}
	}
	for _, gen := range []func(*rand.Rand) oracleCase{oracleGen1, oracleGen2, oracleGen3, oracleGenQuoted, oracleGen4} {
		for i := 0; i < 5000; i++ {
			if hintGuards(t, gen(r).in) {
				skipped++
			}
		}
	}
	t.Logf("texts extraHint skipped: %d", skipped)
}

func FuzzExtraHintGuardsItsPass(f *testing.F) {
	for _, s := range []string{"max_tokens=8", "signal 0", "passed", "KEY=abc", "a\vb", "x%3Dy", "DB_PASSWORD\nv", "bearer\f\nv"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) { hintGuards(t, s) })
}
