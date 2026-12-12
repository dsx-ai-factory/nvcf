// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
)

// oracleB64 is base64 text: a secret of it may hold "+" and "/".
const oracleB64 = "MIIEowIBAAKCAQEAu1SU1LfVLPHCozMxH2Mo4lgOEePzNm0tRgeLezV6ffAt0gunVTLw7onLRnrq0"

// oracleTargeted are the second review's cases (#3975): a name, a text
// and the secret in it.
var oracleTargeted = [][3]string{
	{"json-escaped-nl-in-value", `{"password":"line1\nQzT01secret"}`, "QzT01secret"},
	{"json-escaped-tab-in-value", `{"password":"ab\tQzT02secret"}`, "QzT02secret"},
	{"json-escaped-crlf-in-value", `{"api_key":"a\r\nQzT03secret"}`, "QzT03secret"},
	{"env-quoted-escaped-nl", `DB_PASSWORD="ab\nQzT04secret"`, "QzT04secret"},
	{"compound-env-quoted-escaped-nl", `DB_PASSWORD_ENC="ab\nQzT05secret"`, "QzT05secret"},
	{"flag-quoted-escaped-nl", `run --password "ab\nQzT06secret"`, "QzT06secret"},
	{"nested-json-creds-blob", `"credentials":"{\n  \"u\": \"x\",\n  \"p\": \"QzT07secret\"\n}"`, "QzT07secret"},
	{"nested-json-secret-string", `{"secret":"{\n\"user\":\"a\",\n\"pw\":\"QzT08secret\"}"}`, "QzT08secret"},
	{"pem-escaped-full", `"key":"-----BEGIN RSA PRIVATE KEY-----\n` + oracleB64[:64] + `\nQzT09secretbody\n-----END RSA PRIVATE KEY-----\n"`, "QzT09secretbody"},
	{"pem-escaped-headless", `"tail":"` + oracleB64[:64] + `\n` + oracleB64[1:65] + `\nQzT10tail\n-----END RSA PRIVATE KEY-----\n"`, oracleB64[1:65]},
	{"pem-real-headless", oracleB64[:64] + "\n" + oracleB64[1:65] + "\nQzT11tail\n-----END RSA PRIVATE KEY-----\n", oracleB64[1:65]},
	{"auth-folded-crlf", "Authorization: Bearer\r\n QzT12foldedtoken", "QzT12foldedtoken"},
	{"auth-folded-escaped", `Authorization: Bearer\r\n QzT13foldedtoken`, "QzT13foldedtoken"},
	{"auth-basic-folded", "Authorization: Basic\n\tQzT14foldedtoken==", "QzT14foldedtoken"},
	{"token-quoted-b64-spans-escaped-nl", `token: "QzT15aaaa\nQzT15bbbbsecond"`, "QzT15bbbbsecond"},
	{"yaml-block-escaped", `secret: |\n  QzT16blockvalue\n  more`, "QzT16blockvalue"},
	{"yaml-block-after-u2028", "a\u2028secret: |\n  QzT17blockvalue\n", "QzT17blockvalue"},
	{"sep-vtab", "password: abc\vtoken: QzT18secret", "QzT18secret"},
	{"sep-ff", "password: abc\ftoken: QzT19secret", "QzT19secret"},
	{"sep-u2028", "password: abc\u2028token: QzT20secret", "QzT20secret"},
	{"sep-u2029", "password: abc\u2029token: QzT21secret", "QzT21secret"},
	{"sep-nul", "password: abc\x00token: QzT22secret", "QzT22secret"},
	{"sep-u000a", `password: abc\u000atoken: QzT23secret`, "QzT23secret"},
	{"sep-double-escaped", `password: abc\\ntoken: QzT24secret`, "QzT24secret"},
	{"backslash-token", `path C:\tmp\token=QzT25secret`, "QzT25secret"},
	{"dbl-backslash-token", `a\\token: QzT26secret`, "QzT26secret"},
	{"backslash-n-key", `x\nonce_token=QzT27secret`, "QzT27secret"},
	{"key-after-colon", "a:password=QzT28secret", "QzT28secret"},
	{"key-after-pipe", "a|password=QzT29secret", "QzT29secret"},
	{"env-after-pipe", "a|DB_PASSWORD_ENC=QzT30secret", "QzT30secret"},
	{"env-after-colon", "a:GITHUB_TOKEN QzT31secretzzzz", "QzT31secretzzzz"},
	{"flag-after-colon", "a:--token QzT32secret", "QzT32secret"},
	{"flag-after-pipe", "a|--token QzT33secret", "QzT33secret"},
	{"flag-after-at", "@--token QzT34secret", "QzT34secret"},
	{"flag-after-backslash", `\--token QzT35secret`, "QzT35secret"},
	{"glued-word-key", "xpassword=QzT36secret", "QzT36secret"},
	{"glued-word-env", "xDB_PASSWORD_ENC=QzT37secret", "QzT37secret"},
	{"glued-word-flag", "x--token QzT38secret", "QzT38secret"},
	{"json-escaped-quote-in-value", `{"password":"a\"QzT39secret"}`, "QzT39secret"},
	{"nested-json-escaped-quote", `"{\"token\":\"a\\\"QzT40secret\"}"`, "QzT40secret"},
	{"nested-json-u0022", `{"token":"a\u0022QzT41secret"}`, "QzT41secret"},
	{"docker-p-quoted", `docker login -u x -p "QzT42secret" r`, "QzT42secret"},
	{"bearer-tab-escaped", `Bearer\tQzT43secrettoken`, "QzT43secrettoken"},
	{"header-escaped-tab", `Authorization:\tBearer QzT44secret`, "QzT44secret"},
	{"key-escaped-tab-sep", `password:\tQzT45secret`, "QzT45secret"},
	{"key-escaped-tab-sep-eq", `api_key=\tQzT46secret`, "QzT46secret"},
	{"env-escaped-tab", `GITHUB_TOKEN\tQzT47secretzzzzzz`, "QzT47secretzzzzzz"},
	{"flag-escaped-tab", `--token\tQzT48secret`, "QzT48secret"},
	{"flag-escaped-nl", `--token\nQzT49secret`, "QzT49secret"},
	{"key-escaped-nl-value", `password:\nQzT50secret`, "QzT50secret"},
	{"yaml-key-nl-value", "password:\n  QzT51secret", "QzT51secret"},
	{"url-userinfo-escaped-tab", `https://u:ab\tQzT52secret@h.example/`, "QzT52secret"},
	{"url-query-escaped-nl", `https://h.example/p?a=1\nsig=QzT53secret`, "QzT53secret"},
	{"cookie-escaped-tab", `Cookie: a=1;\tsession=QzT54secret`, "QzT54secret"},
	{"basic-split", `authorization: Basic\nQzT55secretb64==`, "QzT55secretb64"},
	{"sig-amp-escaped-nl", `?x=1&sig=ab\nQzT56secret`, "QzT56secret"},
	{"ghp-token-bare", "ghp_" + "QzT57aaaaaaaaaaaaaaaaaaaaaaaaaaa", "QzT57aaaaa"},
	{"ghp-token-split-escaped", `ghp_QzT58aaaaaaaa\naaaaaaaaaaaaaaaaaa`, "QzT58aaaaaaaa"},
}

// oracleWraps and oracleSeps are what the reviews' generators put around
// a context.
var (
	oracleWraps = []string{"", " ", "\n", "\r\n", `\n`, `\r\n`, "\t", "é ", "日本 ", "'", `"`, "(", "[", "{", ",", ";", "> ", "x", "//", "@", ":", "\\", " ", "level=info msg=\""}
	oracleSeps  = []string{"\v", "\f", "\u2028", "\u2029", "\x00", `\u000a`, `\\n`, `\\r\\n`, "|", ":", " | ", "\\", `\t`, `\n`, "\r", "\n", " ", ""}
	oracleCtx2  = []string{
		`password=%s`, `token: %s`, `"api_key":"%s"`, `{\"secret\":\"%s\"}`, `--token %s`, `--password=%s`,
		`DB_PASSWORD_ENC=%s`, `GITHUB_TOKEN %s`, `Authorization: Bearer %s`, `Cookie: sid=%s`,
		`https://u:%s@h.example/p`, `//u:a/%s@h.example/`, `https://h.example/p?sig=%s`, `"password":"x\"%s"`,
		`secret: '%s'`, `docker login -p %s`, `AccountKey=%s;`, `X-Api-Key: %s`, `private_key=%s`,
	}
)

// oracleCase is a generated text and the secret markers planted in it:
// each must be gone from String's output.
type oracleCase struct {
	in      string
	secrets []string
}

// oracleGen1 is the first review's generator: 1 to 3 contexts, each
// between wraps.
func oracleGen1(r *rand.Rand) oracleCase {
	var b strings.Builder
	var c oracleCase
	for k := 1 + r.Intn(3); k > 0; k-- {
		v := leakSecret(r)
		b.WriteString(oracleWraps[r.Intn(len(oracleWraps))])
		b.WriteString(planted(leakContexts[r.Intn(61)], v))
		b.WriteString(oracleWraps[r.Intn(len(oracleWraps))])
		c.secrets = append(c.secrets, v)
	}
	c.in = b.String()
	return c
}

// oracleGen2 is the second review's generator: 1 to 4 contexts between
// separators of every class, some glued to a word or a ":" or "|", some
// secrets base64.
func oracleGen2(r *rand.Rand) oracleCase {
	var b strings.Builder
	var c oracleCase
	for k := 1 + r.Intn(4); k > 0; k-- {
		v := leakSecret(r)
		if r.Intn(6) == 0 {
			v = "Qz" + oracleB64[r.Intn(10):40+r.Intn(30)]
		}
		ctx := oracleCtx2[r.Intn(len(oracleCtx2))]
		b.WriteString(oracleSeps[r.Intn(len(oracleSeps))])
		if r.Intn(4) == 0 {
			b.WriteString([]string{"x", "level=", "msg=\"", "a:", "a|", "日本"}[r.Intn(6)])
		}
		b.WriteString(strings.ReplaceAll(ctx, "%s", v))
		b.WriteString(oracleSeps[r.Intn(len(oracleSeps))])
		c.secrets = append(c.secrets, v)
	}
	c.in = b.String()
	return c
}

// oracleGen3 is TestStringProperties' generator.
func oracleGen3(r *rand.Rand) oracleCase {
	in, secrets := leakCase(r)
	return oracleCase{in, secrets}
}

// oracleLeaks counts, over n texts of gen (fixed seeds, in 8 shards), the
// secrets String leaves, those ref608String (b608d2518) leaves, and those
// only String leaves, with up to 10 examples of the last.
func oracleLeaks(gen func(*rand.Rand) oracleCase, seed int64, n int) (head, ref, headOnly int, examples []string) {
	const shards = 8
	var mu sync.Mutex
	var wg sync.WaitGroup
	for sh := 0; sh < shards; sh++ {
		wg.Add(1)
		go func(sh int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed + int64(sh)))
			var h0, b0, o0 int
			var ex []string
			for i := 0; i < n/shards; i++ {
				c := gen(r)
				out, refOut := String(c.in), ref608String(c.in)
				for _, v := range c.secrets {
					h, b := strings.Contains(out, v), strings.Contains(refOut, v)
					if h {
						h0++
					}
					if b {
						b0++
					}
					if h && !b {
						o0++
						if len(ex) < 10 {
							ex = append(ex, fmt.Sprintf("%q\n      => %q\n b608 => %q", c.in, out, refOut))
						}
					}
				}
			}
			mu.Lock()
			defer mu.Unlock()
			head, ref, headOnly = head+h0, ref+b0, headOnly+o0
			for _, e := range ex {
				if len(examples) < 10 {
					examples = append(examples, e)
				}
			}
		}(sh)
	}
	wg.Wait()
	return head, ref, headOnly, examples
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
		out, refOut := String(c[1]), ref608String(c[1])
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

// oracleGenQuoted is 1 to 3 quoted contexts, each secret holding a
// separator (quotedPlant), between separators of every class.
func oracleGenQuoted(r *rand.Rand) oracleCase {
	var b strings.Builder
	var c oracleCase
	for k := 1 + r.Intn(3); k > 0; k-- {
		b.WriteString(oracleSeps[r.Intn(len(oracleSeps))])
		text, vs := quotedPlant(r)
		b.WriteString(text)
		c.secrets = append(c.secrets, vs...)
	}
	b.WriteString(oracleSeps[r.Intn(len(oracleSeps))])
	c.in = b.String()
	return c
}
