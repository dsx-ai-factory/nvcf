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

// leakContexts are texts String claims to cover, each with its secret at
// %s ("%%" is a "%"): URLs, JSON, YAML, environment, flags, headers and
// escaped text; then each case a review found leaking.
var leakContexts = []string{
	// URLs
	"https://user:%s@host.example/p", "http://u:%s@h:8080/x?y=1", "//user:%s@host.example/p",
	"postgres://db:%s@db.example:5432/app", "redis://:%s@cache:6379", "https://h.example/p?token=%s&a=b",
	"https://h.example/p?a=1#access_token=%s", "s3://b.example/k?X-Amz-Signature=%s",
	"https://u:ab/%s@host.example/p", `https://u:a\b/%s@host.example/p`, `//u:a/b\%s@h.example/`,
	"git clone https://oauth2:%s@gitlab.example/g/r.git", `url="https://u:%s@h.example/"`,
	"https://u:p%%2F%s@host.example/", "https://u:%s@h.example/p@q",
	"https://u:a/%s?x@host.example/p", "https://u:a/%s#x@host.example/p",
	// JSON
	`{"password":"%s"}`, `{"api_key": "%s", "x":1}`, `{"token":"a\"%s"}`, `"{\"password\":\"%s\"}"`,
	`{"secret": ["%s", "b"]}`, `{"credentials": {"u":"x","p":"%s"}}`, `{"Authorization": "Bearer %s"}`,
	`{"client_secret":"%s"}`, `{"dockerconfigjson":"%s"}`, `{"x-api-key":"%s"}`,
	// YAML
	"password: %s", "  api_key: '%s'", "secret: |\n  %s\n  more", "token: \"%s\"\r\nnext: 1",
	"- password: %s", "privateKey: %s",
	// environment
	"HF_TOKEN=%s", "DB_PASSWORD_ENC=%s", `export AWS_SECRET_ACCESS_KEY="%s"`, "SECRET_KEY_BASE='%s'",
	"NGC_API_KEY=%s", "GITHUB_TOKEN %s", `MY_PASSWORD_FILE={"a":"%s"}`, `DB_PASSWORD_ENC=["%s"]`,
	"API_TOKEN_V2: %s", "PASSWORD=%s", "password=%s;", "db_pass=%s",
	// flags
	"--token %s", "--password=%s", "--api-key '%s'", "docker login -u x -p %s reg.example", `--client-secret "%s"`,
	// headers
	"Authorization: Bearer %s", "authorization: Basic %s", "Cookie: session=%s; b=c", "Proxy-Authorization: %s",
	"Set-Cookie: sid=%s; Path=/", `"authorization":"%s"`,
	// escaped text
	`msg="err: password=%s\n next"`, `log: {\"token\":\"%s\"}`, `line1\npassword: %s\r\nline3`,
	"\x1b[31mpassword\x1b[0m=%s", "sig=%s", "AccountKey=%s;EndpointSuffix=x",
	"password%%3D%s", "%%22api_key%%22%%3A%%22%s%%22",
	// review cases (#3975)
	`password: abc\ntoken: %s`, `err: "password: abc\ntoken: %s"`, `sig=abc\nCookie: session=%s`,
	`password=abc\r\nAuthorization: Bearer %s`, `config: "a\nDB_PASSWORD_ENC=%s"`,
	`env: "X=1\nGITHUB_TOKEN %szzzzzzzzzz"`, `dial "x\n//u:pa/b\\%s@host.example/p"`,
	`dial "x\n//u:pa/%s@host.example/p"`, `x //u:pa/%s@host.example/p`, `args: "a\n--token %s"`,
	`[--password %s]`, `"--password=%s"`, `API_TOKEN_V2=[REDACTED] %s`, `DB_PASSWORD_ENC=[REDACTED],%s`,
	`password: abc,token: %s`, `password=abc&token=%s`, `password=abc;token=%s`,
	`{"password":"abc","token":"%s"}`, "password=abc\ttoken=%s", `x-password=abc/token: %s`,
	`DB_PASSWORD_ENC=abc,password: %s`, `https://u:p@h/x?a=1 \npassword: %s`,
	`//u:pa/ss@h.example/p?x=1\tpassword: %s`, `https://u:a/b?x@h/p;Proxy-Authorization: %s`,
	`Cookie: a=1 api_key: '%s'`, `http://u:p@h/x?y=1[,password: %s`, `?y=1,GITHUB_TOKEN %s`,
	`x/p?y=1;password: %s`,
}

// leakSeparators sit between contexts: real and escaped line breaks and
// tabs, spaced punctuation, or nothing when glue is there.
var leakSeparators = []string{"", "", "", "\n", "\r\n", "\r", `\n`, `\r\n`, `\r`, `\t`, "\t", " ", "; ", ", ", " | ", " é ", " 日本 "}

// leakGlue is what may touch a context on its left (a segment's start, or
// a bracket, a parenthesis, a brace, a comma, a semicolon, a quote or an
// "=") and on its right.
var (
	leakLeft  = []string{"", "", "[", "(", "{", ",", ";", `"`, "'", "="}
	leakRight = []string{"", "", "]", ")", "}", ",", ";", `"`, "'"}
)

// planted is context c with its secret v.
func planted(c, v string) string {
	return strings.ReplaceAll(strings.ReplaceAll(c, "%s", v), "%%", "%")
}

// leakSecret is a secret marker: Qz and 10 to 29 letters and digits.
func leakSecret(r *rand.Rand) string {
	const alnum = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := []byte("Qz")
	for i := 10 + r.Intn(20); i > 0; i-- {
		b = append(b, alnum[r.Intn(len(alnum))])
	}
	return string(b)
}

// leakCase is one generated text and the secrets planted in it.
func leakCase(r *rand.Rand) (string, []string) {
	var b strings.Builder
	var secrets []string
	right := ""
	for k := 1 + r.Intn(4); k > 0; k-- {
		v := leakSecret(r)
		sep, left := leakSeparators[r.Intn(len(leakSeparators))], leakLeft[r.Intn(len(leakLeft))]
		if sep == "" && right == "" && left == "" {
			sep = " " // a context glued to the last by nothing is out of spec
		}
		right = leakRight[r.Intn(len(leakRight))]
		b.WriteString(sep)
		b.WriteString(left)
		b.WriteString(planted(leakContexts[r.Intn(len(leakContexts))], v))
		b.WriteString(right)
		secrets = append(secrets, v)
	}
	b.WriteString(leakSeparators[r.Intn(len(leakSeparators))])
	return b.String(), secrets
}

// String's properties over 100,000 generated texts (a fixed seed, in 8
// shards): no planted secret is left, and String is idempotent. Then it is
// linear on long runs of the shapes its passes scan.
func TestStringProperties(t *testing.T) {
	const iterations, shards = 100000, 8
	var mu sync.Mutex
	var leaks, idem []string
	var wg sync.WaitGroup
	for sh := 0; sh < shards; sh++ {
		wg.Add(1)
		go func(sh int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(3975 + sh)))
			for i := 0; i < iterations/shards; i++ {
				in, secrets := leakCase(r)
				out := String(in)
				for _, v := range secrets {
					if strings.Contains(out, v) {
						mu.Lock()
						leaks = append(leaks, fmt.Sprintf("%q\n      => %q", in, out))
						mu.Unlock()
						break
					}
				}
				if again := String(out); again != out {
					mu.Lock()
					idem = append(idem, fmt.Sprintf("%q\n      => %q\n      => %q", in, out, again))
					mu.Unlock()
				}
			}
		}(sh)
	}
	wg.Wait()
	for i, l := range leaks {
		if i == 20 {
			break
		}
		t.Errorf("leak: %s", l)
	}
	for i, l := range idem {
		if i == 20 {
			break
		}
		t.Errorf("not idempotent: %s", l)
	}
	if len(leaks)+len(idem) > 0 {
		t.Fatalf("%d leaks, %d not idempotent in %d texts", len(leaks), len(idem), iterations)
	}

	// Linear: 16 times the text takes at most 48 times as long (or under
	// 0.2 s); quadratic would take 256 times.
	for _, u := range []string{"//", ";//u:p/x", "//a@", "@//", `//u:p/a\`, `\n//`, "x_token=", "X_TOKEN_A=[",
		`password: "`, `password=\"`, "{", "[", `\"`, "Authorization: ", "a//b", "https://", "//:", ":/@",
		"-----BEGIN RSA PRIVATE KEY-----", "token: |\n", `DB_PASSWORD_ENC="`, "--token ", "%3d", "basic ",
		"?#@", `\n`, "\r\n", "password=a/", "?y=1;password:"} {
		var prev time.Duration
		for _, size := range []int{1 << 13, 1 << 17} {
			in := strings.Repeat(u, size/len(u))
			took := time.Duration(1<<63 - 1)
			for range 2 { // the faster of 2, so a busy machine's noise is not taken for growth
				start := time.Now()
				_ = String(in)
				took = min(took, time.Since(start))
			}
			if prev > 0 && took > 48*prev && took > 200*time.Millisecond {
				t.Errorf("%q: %s at 8 KiB, %s at 128 KiB", u, prev, took)
			}
			prev = took
		}
	}
}

// FuzzStringNoLeak: a planted secret is never left, whatever text comes
// before and after its context, on lines of their own. Seeded with every
// context, the review's leaking cases among them.
func FuzzStringNoLeak(f *testing.F) {
	for i := range leakContexts {
		f.Add(uint16(i), uint8(0), uint8(0), "", "")
		f.Add(uint16(i), uint8(i), uint8(i), "password: abc", "token: def")
	}
	const v = "QzFuZz9secret"
	lineBreaks := []string{"\n", "\r\n", "\r", `\n`, `\r\n`, `\r`, `\t`}
	f.Fuzz(func(t *testing.T, ci uint16, left, right uint8, pre, post string) {
		if strings.Contains(pre+post, "QzFuZz") {
			return
		}
		in := pre + lineBreaks[int(left)%len(lineBreaks)] + leakLeft[int(left)%len(leakLeft)] +
			planted(leakContexts[int(ci)%len(leakContexts)], v) + leakRight[int(right)%len(leakRight)] +
			lineBreaks[int(right)%len(lineBreaks)] + post
		out := String(in)
		if strings.Contains(out, v) {
			t.Errorf("leak: %q => %q", in, out)
		}
		if again := String(out); again != out {
			t.Errorf("not idempotent: %q => %q => %q", in, out, again)
		}
	})
}
