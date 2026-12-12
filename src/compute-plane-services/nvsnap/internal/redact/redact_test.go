// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
)

// fake joins parts: a synthetic secret, built from parts so that secret
// scanners do not flag the test.
func fake(parts ...string) string { return strings.Join(parts, "") }

func TestString(t *testing.T) {
	for in, want := range map[string]string{
		// URLs keep scheme, host and path only.
		fake("get https://acct.blob.core.windows.net/c/b.tar?sv=2022-11-02&sp=r&sig=", "abc%2Bdef%3D", " failed"): "get https://acct.blob.core.windows.net/c/b.tar?[REDACTED] failed",
		fake("https://b.s3.amazonaws.com/k?X-Amz-Credential=AKID%2F1&X-Amz-Signature=", "deadbeef"):               "https://b.s3.amazonaws.com/k?[REDACTED]",
		fake("https://storage.googleapis.com/b/o?X-Goog-Signature=", "cafe#frag"):                                 "https://storage.googleapis.com/b/o?[REDACTED]",
		fake("https://user:", "pa55", "@host.example:8443/p"):                                                     "https://[REDACTED]@host.example:8443/p",
		fake("git clone https://", "ghtok", "@github.com/o/r.git"):                                                "git clone https://[REDACTED]@github.com/o/r.git",
		fake("s3://bucket/key#", "frag"):                                                                          "s3://bucket/key?[REDACTED]",
		"see https://docs.example.com/a/b.html.":                                                                  "see https://docs.example.com/a/b.html.",
		// A path with a query and no scheme keeps its path.
		fake("GET /v1/models?api-version=1&sig=", "zz", " 403"): "GET /v1/models?[REDACTED] 403",
		fake(`path="/health?token=`, "abc", `"`):                `path="/health?[REDACTED]"`,
		// Headers and HTTP credentials.
		fake("Authorization: Bearer ", "abc.def"):          "Authorization: [REDACTED]",
		fake("authorization=token ", "zzz extra"):          "authorization=[REDACTED]",
		fake("curl -H 'Proxy-Authorization: Basic ", "QQ"): "curl -H 'Proxy-Authorization: [REDACTED]",
		fake("sent bearer ", "xyz"):                        "sent bearer [REDACTED]",
		fake("Cookie: a=", "1; b=2"):                       "Cookie: [REDACTED]",
		// Keys that name a secret.
		fake("HF_TOKEN=", "hfsecret"):                  "HF_TOKEN=[REDACTED]",
		fake(`{"password": "`, `p\"w", "user": "u"}`):  `{"password": "[REDACTED]", "user": "u"}`,
		fake("AccountKey=", "base64==;EndpointSuffix"): "AccountKey=[REDACTED];EndpointSuffix",
		fake("client_secret: '", "a b'"):               "client_secret: '[REDACTED]'",
		fake("sig=", "abc&se=1"):                       "sig=[REDACTED]&se=1",
		fake("run --api-key ", "k123 --port 8"):        "run --api-key [REDACTED] --port 8",
		// Tokens by shape.
		fake("jwt eyJ", "hbGciOiJIUzI1NiJ9", ".eyJ", "zdWIiOiIxIn0", ".abcdefghijklmnop"):  "jwt [REDACTED]",
		fake("aws ", "AKIA", "ABCDEFGHIJKLMNOP", " key"):                                   "aws [REDACTED] key",
		fake("-----BEGIN RSA PRIVATE", " KEY-----\nMII\n-----END RSA PRIVATE KEY-----\nx"): "[REDACTED]\nx",
		// A tail that starts inside a key: its last, short body line too.
		fake("AAAAB3NzaC1yc2EAAAADAQABAAABAQC7vbqajDhA8rQpjrDDK0yWv9fVtIxhW7zZ\n", "Ym9keTI=\n-----END RSA PRIVATE KEY-----"): "[REDACTED]\n[REDACTED]\n-----END RSA PRIVATE KEY-----",
		"step 12/40 done\n-----END CERTIFICATE-----": "step 12/40 done\n-----END CERTIFICATE-----",
		// JSON nested in a JSON string: the key's quote is escaped.
		fake(`{"msg":"body {\"password\": \"`, `x y\"}"}`):    `{"msg":"body {\"password\": \"[REDACTED]\"}"}`,
		fake(`{"msg":"{\"api_key\":\"`, `k1\",\"n\":1}"}`):    `{"msg":"{\"api_key\":\"[REDACTED]\",\"n\":1}"}`,
		fake(`{"m":"{\"Authorization\": \"Bearer `, `t\"}"}`): `{"m":"{\"Authorization\": \"[REDACTED]\"}"}`,
		// Its value's own escaped quotes and backslashes stay inside it.
		fake(`{"msg":"{\"password\":\"`, `alpha\\\"bravo charlie\"}"}`): `{"msg":"{\"password\":\"[REDACTED]\"}"}`,
		fake(`{"m":"{\"token\":\"`, `al\\\\\",\"n\":1}"}`):              `{"m":"{\"token\":\"[REDACTED]\",\"n\":1}"}`,
		// A quoted value a cut left unclosed is redacted to its line's end.
		fake(`failed password="`, "alpha bravo charlie"): `failed password="[REDACTED]"`,
		fake("x token='", "alpha bravo\nnext"):           "x token='[REDACTED]'\nnext",
		fake(`{"m":"{\"secret\":\"`, "alpha bravo"):      `{"m":"{\"secret\":\"[REDACTED]\"`,
		// …and so is one the cut left ending in a lone backslash.
		fake(`password="`, `alpha bravo\`):           `password="[REDACTED]"`,
		fake("token='", `alpha bravo\`):              "token='[REDACTED]'",
		fake(`{"m":"{\"secret\":\"`, `alpha bravo\`): `{"m":"{\"secret\":\"[REDACTED]\"`,
		// An unquoted value keeps going past a backslash.
		fake("password=", `alpha\bravo next`): "password=[REDACTED] next",
		fake("token=", `a\\b`):                "token=[REDACTED]",
		// Every value under a key that names a secret: an array, an object,
		// across lines; plural keys too (not max_tokens).
		fake(`{"keys":["`, "sk-abcdefghij0123456789", `"],"n":1}`):          `{"keys":[REDACTED],"n":1}`,
		fake(`{"credentials":{"user":"u","pw":"`, `alpha"},"n":1}`):         `{"credentials":[REDACTED],"n":1}`,
		fake(`{"auth":["Bearer `, `x"]}`):                                   `{"auth":[REDACTED]}`,
		fake("\"secrets\": [\n  \"", "alpha\",\n  \"bravo\"\n],\n\"n\": 1"): "\"secrets\": [REDACTED],\n\"n\": 1",
		fake(`{"m":"{\"passwords\":[\"`, `a]b\",\"c\"],\"n\":1}"}`):         `{"m":"{\"passwords\":[REDACTED],\"n\":1}"}`,
		fake("token: [", "alpha, bravo]"):                                   "token: [REDACTED]",
		fake("password: [", "alpha bravo"):                                  "password: [REDACTED]",
		`{"max_tokens":[1,2],"tokens":{"n":3}}`:                             `{"max_tokens":[1,2],"tokens":{"n":3}}`,
		fake(`["Bearer `, `abc123def456"]`):                                 `["Bearer [REDACTED]"]`,
		// Opaque tokens by shape, with no key.
		fake(`["AIza`, "SyA0123456789abcdefghijklmnopqrstuv", `"]`):         `["[REDACTED]"]`,
		fake("ya29.", "a0AfB_byC0123456789abcdef"):                          "[REDACTED]",
		fake("sk_live_", "0123456789abcdefABCD"):                            "[REDACTED]",
		fake("rk_test_", "0123456789abcdefABCD"):                            "[REDACTED]",
		fake("npm_", "0123456789abcdefghijABCDEFGHIJ012345"):                "[REDACTED]",
		fake("pypi-", "AgEIcHlwaS5vcmcCJDAxMjM0NTY3ODlhYmNkZWZhYmNkZWY"):    "[REDACTED]",
		fake("SG.", "0123456789abcdefABCD", ".", "0123456789abcdefABCDxyz"): "[REDACTED]",
		fake("hvs.", "CAESIJ0123456789abcdefABCD"):                          "[REDACTED]",
		fake("dop_v1_", strings.Repeat("0a", 32)):                           "[REDACTED]",
		fake("xoxe.xoxp-", "1-0123456789abcdef"):                            "[REDACTED]",
		// Key bodies at the widths other tools wrap them (OpenSSH 70, MIME
		// 76), and runs of shorter base64 lines.
		fake(strings.Repeat("QUJD", 17), "Ab\nnext"):                              "[REDACTED]\nnext",
		fake(strings.Repeat("QUJD", 19), "\nnext"):                                "[REDACTED]\nnext",
		fake(strings.Repeat("QUJD", 11), "\n", strings.Repeat("RUZH", 11), "\nx"): "[REDACTED]\n[REDACTED]\nx",
		"0123456789abcdef0123456789abcdef01234567\nx":                             "0123456789abcdef0123456789abcdef01234567\nx",
		// PGP keys.
		fake("-----BEGIN PGP PRIVATE KEY", " BLOCK-----\nlQ\n-----END PGP PRIVATE KEY BLOCK-----\nx"): "[REDACTED]\nx",
		fake("QUJD\n=Ab1c\n", "-----END PGP PRIVATE KEY BLOCK-----"):                                  "QUJD\n[REDACTED]\n-----END PGP PRIVATE KEY BLOCK-----",
		// YAML block scalars.
		fake("password: |\n  alpha\n  bravo\n", "next: 1"):         "password: [REDACTED]\nnext: 1",
		fake("  token: >-\n    alpha\n\n    bravo\n", "  next: 1"): "  token: [REDACTED]\n  next: 1",
		// Space- or tab-separated environment dumps.
		fake("AWS_SECRET_ACCESS_KEY ", "wJalrXUtnFEMI"): "AWS_SECRET_ACCESS_KEY [REDACTED]",
		fake("DB_PASSWORD\t", "hunter2x\tn"):            "DB_PASSWORD\t[REDACTED]\tn",
		// pass= keys; not bypass=.
		fake("pass=", "hunter2x"):    "pass=[REDACTED]",
		fake("db_pass: ", "hunter2"): "db_pass: [REDACTED]",
		"bypass=true compass=n":      "bypass=true compass=n",
		// URL-encoded keys and values.
		fake("body=user%3Du%26password%3D", "hunter2%26x%3D1"):   "body=user%3Du%26password%3D[REDACTED]%26x%3D1",
		fake("q=%22api_key%22%3A%22", "abc123%22%2C%22n%22%3A1"): "q=%22api_key%22%3A%22[REDACTED]%22%2C%22n%22%3A1",
		// Ruby hashes.
		fake(`{"api_key"=>"`, `abc123", "n"=>1}`): `{"api_key"=>"[REDACTED]", "n"=>1}`,
		// A docker config.
		fake(".dockerconfigjson: ", "eyJhdXRocyI6e30="): ".dockerconfigjson: [REDACTED]",
		fake(`{"auths":{"r.io":{"auth":"`, `dTpw"}}}`):  `{"auths":[REDACTED]}`,
		// Flags whose value starts with a dash; docker login -p.
		fake("run --token -", "abc123 --port 8"):            "run --token [REDACTED] --port 8",
		fake("docker login -u bob -p ", "hunter2x reg.io"):  "docker login -u bob -p [REDACTED] reg.io",
		fake("docker login --password=", "hunter2x reg.io"): "docker login --password=[REDACTED] reg.io",
		// Userinfo with a slash in it.
		fake("https://u:", "pa/ss@host.example/p"): "https://[REDACTED]@host.example/p",
		"https://host.example:8443/a@b":            "https://host.example:8443/a@b",
		"https://registry.example/v2/@scope/pkg":   "https://registry.example/v2/@scope/pkg",
		// A YAML block under a quoted key; a quoted flag value, whole; a
		// nested Authorization value with an escaped quote inside it.
		fake("\"password\": |\n  alpha\n  bravo\n", "next: 1"): "\"password\": [REDACTED]\nnext: 1",
		fake("run --password '", "alpha bravo' --port 8"):      "run --password '[REDACTED]' --port 8",
		fake(`run --token "`, `alpha \" bravo" --port 8`):      `run --token "[REDACTED]" --port 8`,
		// A quoted flag value a cut left with a lone backslash last.
		fake(`run --password "`, `alpha bravo\`):                                  `run --password "[REDACTED]"`,
		fake(`run --password '`, `alpha bravo\`):                                  `run --password '[REDACTED]'`,
		fake(`{"m":"{\"Authorization\":\"Bearer `, `alpha\\\"bravo charlie\"}"}`): `{"m":"{\"Authorization\":\"[REDACTED]\"}"}`,
		// Not over-redacted: an Authorization or Cookie value ends at " | "
		// or its closing quote; Basic needs a credential's shape.
		fake("Authorization: Bearer ", "abc | next=1"):               "Authorization: [REDACTED] | next=1",
		fake(`{"Authorization": "Bearer `, `abc", "level": "info"}`): `{"Authorization": "[REDACTED]", "level": "info"}`,
		fake(`{"h":"Cookie: a=`, `1; b=2", "level": "info"}`):        `{"h":"Cookie: [REDACTED]", "level": "info"}`,
		"run basic health check":                                     "run basic health check",
		fake("basic ", "YWxhZGRpbjpvcGVuc2VzYW1l"):                   "basic [REDACTED]",
		// What an inference engine logs is left as it is.
		"max_num_batched_tokens=8192 max_tokens: 512":     "max_num_batched_tokens=8192 max_tokens: 512",
		"RuntimeError: CUDA error: out of memory":         "RuntimeError: CUDA error: out of memory",
		"INFO 12-03 10:00:00 Loading weights took 41.2 s": "INFO 12-03 10:00:00 Loading weights took 41.2 s",
		"liveness http /health:8000 period=10s":           "liveness http /health:8000 period=10s",
		"":                                                "",
	} {
		got := String(in)
		if got != want {
			t.Errorf("String(%q) = %q, want %q", in, got, want)
		}
		if again := String(got); again != got {
			t.Errorf("String is not idempotent on %q: %q", got, again)
		}
	}
}

func TestURLPath(t *testing.T) {
	for in, want := range map[string]string{
		fake("/health?token=", "x"): "/health",
		"/ready#frag":               "/ready",
		"/v1/health":                "/v1/health",
	} {
		if got := URLPath(in); got != want {
			t.Errorf("URLPath(%q) = %q, want %q", in, got, want)
		}
	}
}

// A Text holds only redacted text, however it was made or read back.
func TestText(t *testing.T) {
	secret := fake("Bearer ", "tok123")
	if s := Of(secret).String(); strings.Contains(s, "tok123") {
		t.Errorf("Of kept the secret: %q", s)
	}
	if s := Of("a").Map(func(string) string { return secret }).String(); strings.Contains(s, "tok123") {
		t.Errorf("Map kept the secret: %q", s)
	}
	var v struct{ T Text }
	if err := json.Unmarshal([]byte(`{"T":"`+secret+`"}`), &v); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "tok123") || !strings.Contains(string(b), Mark) {
		t.Errorf("JSON round trip kept the secret: %s", b)
	}
	if !Of("").Empty() || Of("x").Empty() {
		t.Error("Empty")
	}
}

// Every entry of an installed logger is redacted before hooks and the
// formatter: message, string, error, Stringer and slice fields; and the
// caller's entry keeps its own fields.
func TestInstall(t *testing.T) {
	secret := fake("https://h/p?sig=", "SIGVALUE")
	for name, f := range map[string]logrus.Formatter{"text": &logrus.TextFormatter{}, "json": &logrus.JSONFormatter{}} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			l := logrus.New()
			l.SetOutput(&buf)
			l.SetFormatter(f)
			seen := &captureHook{}
			l.AddHook(seen)
			Install(l)
			err := errors.New(secret)
			e := l.WithField("url", secret).WithError(err).WithField("list", []string{secret}).WithField("n", 3)
			e.Warn("msg " + secret)
			if !seen.ran {
				t.Fatal("the hook added before Install did not run")
			}
			if strings.Contains(buf.String(), "SIGVALUE") || strings.Contains(seen.got, "SIGVALUE") {
				t.Errorf("leaked: out %s; hook %s", buf.String(), seen.got)
			}
			for _, k := range []string{"url", logrus.ErrorKey, "list"} {
				if !strings.Contains(seen.fields[k], "https://h/p?[REDACTED]") {
					t.Errorf("the hook saw field %s as %q", k, seen.fields[k])
				}
			}
			if !strings.Contains(buf.String(), "https://h/p?[REDACTED]") || !strings.Contains(buf.String(), "3") {
				t.Errorf("out %s", buf.String())
			}
			if e.Data["url"] != secret || e.Data[logrus.ErrorKey] != err || e.Data["list"].([]string)[0] != secret {
				t.Error("logging changed the caller's entry")
			}
		})
	}
}

// captureHook keeps what a hook sees of an entry: every field as text.
type captureHook struct {
	ran    bool
	got    string
	fields map[string]string
}

func (*captureHook) Levels() []logrus.Level { return logrus.AllLevels }
func (h *captureHook) Fire(e *logrus.Entry) error {
	h.ran = true
	h.got += e.Message
	h.fields = map[string]string{}
	for k, v := range e.Data {
		s := fmt.Sprint(v)
		h.fields[k] = s
		h.got += s
	}
	return nil
}

// A Record holds only Text: a type that could hold a plain string is
// refused.
func TestJSON(t *testing.T) {
	type ok struct {
		A Text   `json:"a"`
		B []Text `json:"b"`
		N int    `json:"n"`
		p string //nolint:unused // not encoded
	}
	r, err := JSON(ok{A: Of(fake("token=", "abc")), B: Texts("x"), N: 1})
	if err != nil || strings.Contains(r.String(), "abc") || r.Empty() {
		t.Fatalf("JSON = %q, %v", r.String(), err)
	}
	type nested struct{ In []struct{ S string } }
	for _, v := range []any{
		struct{ B []byte }{},
		struct{ B [4]byte }{},
		struct{ R json.RawMessage }{},
		struct{ T *time.Time }{},
		struct{ S string }{"s"},
		struct{ S []string }{},
		struct{ S map[string]Text }{},
		struct{ S any }{},
		nested{},
		"plain",
	} {
		if _, err := JSON(v); err == nil {
			t.Errorf("JSON(%T) accepted a plain string", v)
		}
	}
}

type nilErr struct{ msg string }

func (e *nilErr) Error() string { return e.msg }

// A typed-nil error in a field does not panic the logger, whatever its
// formatter: the JSON formatter calls Error itself on an error it is given.
// An error is logged as its redacted text.
func TestValueTypedNil(t *testing.T) {
	for name, f := range map[string]logrus.Formatter{
		"text": &logrus.TextFormatter{DisableColors: true},
		"json": &logrus.JSONFormatter{},
	} {
		t.Run(name, func(t *testing.T) {
			var e *nilErr
			l := logrus.New()
			var buf bytes.Buffer
			l.SetOutput(&buf)
			l.SetFormatter(f)
			Install(l)
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("logging a typed-nil error panicked: %v", r)
					}
				}()
				l.WithField("field", e).WithError(e).Info("x")
			}()
			// JSON escapes < and >.
			if out := strings.ReplaceAll(strings.ReplaceAll(buf.String(), `\u003c`, "<"), `\u003e`, ">"); strings.Count(out, "<nil>") != 2 {
				t.Errorf("a typed-nil error is not logged as <nil>: %s", buf.String())
			}
		})
	}
	if got := Value(errors.New("open " + fake("https://h/p?sig=", "abc"))); got != "open https://h/p?[REDACTED]" {
		t.Errorf("Value(error) = %#v, want its redacted text", got)
	}
	if got := Value(errors.New("plain")); got != "plain" {
		t.Errorf("Value(error) = %#v, want its text", got)
	}
}

// A field whose key names a secret is redacted whatever its value; a
// []byte field is redacted as text; a field that only mentions a key
// (key, overlayKey, max_tokens) keeps its value.
func TestInstallSecretFieldsAndBytes(t *testing.T) {
	var buf bytes.Buffer
	l := logrus.New()
	l.SetOutput(&buf)
	l.SetFormatter(&logrus.JSONFormatter{})
	Install(l)
	l.WithFields(logrus.Fields{
		"password": "plainword", "hfToken": "plainhf", "api_key": 4242,
		"body": []byte(fake("token=", "BYTESECRET")),
		"key":  "cachekey1", "overlayKey": "ovk", "max_tokens": 512,
	}).Info("x")
	out := buf.String()
	for _, leak := range []string{"plainword", "plainhf", "4242", "BYTESECRET"} {
		if strings.Contains(out, leak) {
			t.Errorf("logged %s: %s", leak, out)
		}
	}
	for _, kept := range []string{`"body":"token=[REDACTED]"`, `"key":"cachekey1"`, `"overlayKey":"ovk"`, `"max_tokens":512`} {
		if !strings.Contains(out, kept) {
			t.Errorf("lost %s: %s", kept, out)
		}
	}
}

// Many arrays a cut left unclosed under secret keys do not make String
// quadratic: each is scanned a bounded way for its close.
func TestStringUnclosedValuesStayLinear(t *testing.T) {
	// Compared by how its time scales, not by a wall-clock limit, so a
	// loaded machine does not fail it: 8x the values takes ~8x as long
	// when linear, ~64x when quadratic. Each size's fastest of 3 runs.
	timeOf := func(n int) time.Duration {
		in := strings.Repeat(`token: [alpha "q`+"\n", n)
		best := time.Duration(1<<63 - 1)
		for range 3 {
			start := time.Now()
			out := String(in)
			best = min(best, time.Since(start))
			if strings.Contains(out, "alpha") {
				t.Fatalf("an unclosed value was kept")
			}
		}
		return best
	}
	small, large := timeOf(2<<10), timeOf(16<<10) // 32 KiB, 256 KiB
	if ratio := float64(large) / float64(small); ratio > 24 {
		t.Errorf("8x the unclosed values took %.1fx as long (%v, %v): not linear", ratio, small, large)
	}
}

// Writer redacts what is written through it (the flag parser's errors).
func TestWriter(t *testing.T) {
	var buf bytes.Buffer
	w := Writer(&buf)
	n, err := fmt.Fprintf(w, "invalid value %q for flag -qps\n", fake("https://h/p?sig=", "FLAGSIG"))
	if err != nil || n == 0 || strings.Contains(buf.String(), "FLAGSIG") || !strings.Contains(buf.String(), "invalid value") {
		t.Errorf("Writer wrote %q (%d, %v)", buf.String(), n, err)
	}
}

// Our own text (errors, probe paths) keeps none of the review's shapes
// that redact claims (#3975 round 17): a password with #, ? or \ in a
// URL's userinfo, with any scheme or none; a key colored by ANSI escapes;
// an environment name with a secret word inside it; a multi-line value
// whose close lies past the scan's bound, redacted to the text's end.
func TestStringReviewShapes(t *testing.T) {
	filler := strings.Repeat(`    "filler_entry_value_aaaaaaaaaaaaaaaaaaaaaaaa",`+"\n", 100) // ~5 KiB
	for _, c := range []struct{ name, in, secret string }{
		{"url # in password", "dial https://admin:QzHashPw#tail9@db.example/x", "QzHashPw"},
		{"url ? in password", "dial https://admin:QzQmarkPw?9@db.example/x", "QzQmarkPw"},
		{"url backslash in password", `dial https://admin:QzBslashPw\x9@db.example/x`, "QzBslashPw"},
		{"uppercase scheme", "HTTPS://u:QzUpperPw9xyz@h/", "QzUpperPw9xyz"},
		{"no-scheme //", "//u:QzNoSchemePw9@h/", "QzNoSchemePw9"},
		{"long scheme", "git+ssh+custom+scheme://u:QzLongSchemePw9@h/", "QzLongSchemePw9"},
		{"url-encoded userinfo", "s3://AKIDQZSYNTH:QzEnc%2FPW9@bucket/x", "QzEnc%2FPW9"},
		{"ansi colored key", "\x1b[36mpassword\x1b[0m=\x1b[35mQzAnsiPw9xyz\x1b[0m", "QzAnsiPw9xyz"},
		{"ansi structlog token", "event=start \x1b[36mhf_auth_token\x1b[0m=\x1b[35mQzAnsiTok9xyz\x1b[0m", "QzAnsiTok9xyz"},
		{"SECRET_KEY_BASE", "SECRET_KEY_BASE=" + strings.Repeat("qz12", 16), "qz12qz12"},
		{"MY_SECRET_VALUE", "MY_SECRET_VALUE=QzMySecret9xyz", "QzMySecret9xyz"},
		{"DB_PASSWORD_ENC", "DB_PASSWORD_ENC=QzPwEnc9xyz", "QzPwEnc9xyz"},
		{"multi-line secrets array > 4KiB", "\"secrets\": [\n" + filler + "    \"QzArrSecret0123\"\n]", "QzArrSecret0123"},
		{"multi-line credentials object > 4KiB", "credentials: {\n" + filler + "    client: \"QzObjSecret0123\"\n}", "QzObjSecret0123"},
	} {
		if out := String(c.in); strings.Contains(out, c.secret) {
			t.Errorf("%s: String(%q) = %q", c.name, c.in[:min(len(c.in), 80)], out[:min(len(out), 200)])
		}
	}
	// Plain URLs and ports stay.
	for _, keep := range []string{"https://h:8080/p/q", "//cdn.example/a.js", "HTTPS://H/x"} {
		if out := String(keep); out != keep {
			t.Errorf("String(%q) = %q, want it kept", keep, out)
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

// A logger field whose value is a struct, a map or a slice of them is
// replaced whole: its text (Go's %v of a struct) has no key a pattern can
// find. A field named auth is a secret's. Scalars, errors, times,
// durations and string slices are kept, redacted.
func TestInstallFailsClosedOnCompositeFields(t *testing.T) {
	type creds struct{ User, Password string }
	var buf bytes.Buffer
	l := NewLogger()
	l.SetOutput(&buf)
	l.SetFormatter(&logrus.JSONFormatter{})
	l.WithField("cfg", creds{"admin", "QzStructPw9xyz"}).
		WithField("cfgPtr", &creds{"admin", "QzPtrPw9xyz"}).
		WithField("env", []corev1.EnvVar{{Name: "PASSWORD", Value: "QzEnvPw9"}, {Name: "HF_TOKEN", Value: "QzEnvHf9"}}).
		WithField("m", map[string]any{"k": "QzMapVal9"}).
		WithField("auth", "QzAuthField9").
		WithField("n", 3).WithField("d", time.Second).WithField("ok", true).WithField("names", []string{"a", "b"}).
		Info("x")
	out := buf.String()
	for _, secret := range []string{"QzStructPw9xyz", "QzPtrPw9xyz", "QzEnvPw9", "QzEnvHf9", "QzMapVal9", "QzAuthField9"} {
		if strings.Contains(out, secret) {
			t.Errorf("the log holds %s: %s", secret, out)
		}
	}
	for _, keep := range []string{`"n":3`, `"ok":true`, `"names":["a","b"]`, `"d":1000000000`} {
		if !strings.Contains(out, keep) {
			t.Errorf("the log lost %s: %s", keep, out)
		}
	}
}

// A scalar map's value under a key that names a secret is replaced whole,
// spaces and delimiters included; other values stay.
func TestValueSecretKeyedMap(t *testing.T) {
	got := fmt.Sprint(Value(map[string]string{"password": fake("alpha ", "QzMapPw9 ,;&}"), "level": "info"}))
	if n := fmt.Sprint(Value(map[string]int{"token": 7, "n": 1})); n != "map[n:1 token:[REDACTED]]" {
		t.Errorf("Value(map[string]int) = %q, want the token replaced", n)
	}
	if v := Value(map[string]string{"level": "info"}); fmt.Sprintf("%T", v) != "map[string]string" {
		t.Errorf("Value(a map without a secret) = %#v, want it as it was", v)
	}
	if strings.Contains(got, "QzMapPw9") || strings.Contains(got, "alpha") || !strings.Contains(got, "level:info") {
		t.Errorf("Value(map) = %q, want the password replaced whole and level kept", got)
	}
}

// A compound secret environment name's quoted or structured value is
// replaced whole.
func TestStringCompoundEnvValue(t *testing.T) {
	for in, want := range map[string]string{
		fake(`DB_PASSWORD_ENC="alpha `, `QzEnvPw9"`):        `DB_PASSWORD_ENC="[REDACTED]"`,
		fake(`DB_PASSWORD_ENC='alpha `, `QzEnvPw9' next`):   `DB_PASSWORD_ENC='[REDACTED]' next`,
		fake(`SECRET_KEY_BASE={"a": "alpha `, `QzEnvPw9"}`): `SECRET_KEY_BASE=[REDACTED]`,
		fake(`password: "alpha `, "QzKeyPw9\r\nnext"):       "password: \"[REDACTED]\"\r\nnext",
		fake(`run --password 'alpha `, "QzFlagPw9\r\nnext"): "run --password '[REDACTED]'\r\nnext",
		fake(`DB_PASSWORD_ENC="alpha `, "QzEnvPw9\r\nnext"): "DB_PASSWORD_ENC=\"[REDACTED]\"\r\nnext",
		fake(`DB_PASSWORD_ENC='alpha `, "QzEnvPw9\r\nnext"): "DB_PASSWORD_ENC='[REDACTED]'\r\nnext",
		fake("DB_PASSWORD_ENC=", "QzEnvPw9 next"):           "DB_PASSWORD_ENC=[REDACTED]",
		fake("DB_PASSWORD_ENC=", "QzEnvPw9 next\nNEXT=1"):   "DB_PASSWORD_ENC=[REDACTED]\nNEXT=1",
	} {
		if got := String(in); got != want {
			t.Errorf("String(%q) = %q, want %q", in, got, want)
		}
	}
}

// A URL whose password holds a "/" and a "?", "#" or "\\" loses all of
// it; a numeric port and an "@" in the path or query stay as they were.
func TestStringSlashedUserinfoWithQueryChars(t *testing.T) {
	for in, want := range map[string]string{
		fake("https://u:alpha/bravo?", "QzTail9@host.example/p"): "https://[REDACTED]@host.example/p",
		fake("https://u:alpha/bravo#", "QzTail9@host.example/p"): "https://[REDACTED]@host.example/p",
		"https://host.example:8443/a@b":                          "https://host.example:8443/a@b",
		"https://registry.example/v2/@scope/pkg":                 "https://registry.example/v2/@scope/pkg",
		"https://host.example/p?u=a@b":                           "https://host.example/p?[REDACTED]",
		fake("https://u:pa/ss#", "tail9@host.example/x"):         "https://[REDACTED]@host.example/x",
		fake("dial //u:pa/", "QzSlash9@host.example/x"):          "dial //[REDACTED]@host.example/x",
		"dial //host.example:8443/a@b":                           "dial //host.example:8443/a@b",
		"see //host.example/p@x":                                 "see //host.example/p@x",
		fake(`dial //u:pa/ss\`, "QzSlash9@host.example/x"):       "dial //[REDACTED]@host.example/x",
		fake(`https://u:pa/ss\`, "QzSlash9@host.example/x"):      "https://[REDACTED]@host.example/x",
	} {
		if got := String(in); got != want {
			t.Errorf("String(%q) = %q, want %q", in, got, want)
		}
	}
}

// A URL's query ends at a "\\", so a key after an escaped line break
// (\\n) is still a key: its value is redacted, not left after the query.
func TestStringURLQueryEndsAtABackslash(t *testing.T) {
	in := fake(`log https://host.example/p?x=1\npassword: `, "QzAfterUrl9 next")
	if got := String(in); strings.Contains(got, "QzAfterUrl9") {
		t.Errorf("String(%q) = %q, leaks the password", in, got)
	}
}

// A slashed userinfo's span ends at an escaped line break (\n, \r): a
// key on the next line keeps its value redacted, and a URL there, or
// after a span that held no userinfo, is still a URL.
func TestStringSlashedUserinfoSpanBoundaries(t *testing.T) {
	for _, in := range []string{
		fake(`log https://u:pa/ss@host.example/p?x=1\npassword:alpha@`, "QzAfter9"),
		fake(`log https://u:pa/ss@host.example/p?x=1\rpassword:alpha@`, "QzAfter9"),
		fake(`https://public.example/p\nhttps://u:pa/ss\`, "QzSlash9@host.example/x"),
		fake(`see //public.example/x;https://u:pa/`, "QzSemi9@host.example/y"),
		fake(`see //public.example/x;//u:pa/`, "QzSemi9@host.example/y"),
		fake(`log https://u:pa/ss@host.example/p?x=1;password:alpha@`, "QzAfter9"),
		fake(`log https://u:pa/ss@host.example/p?k=alpha@`, "QzAfter9 next"),
		fake(`log //u:pa/ss@host.example/p#k=alpha@`, "QzAfter9 next"),
	} {
		got := String(in)
		if strings.Contains(got, "Qz") || strings.Contains(got, "pa/ss") || strings.Contains(got, "pa/Qz") {
			t.Errorf("String(%q) = %q, leaks a password", in, got)
		}
		if again := String(got); again != got {
			t.Errorf("String is not idempotent on %q: %q", got, again)
		}
	}
}

// A compound name's unquoted value is replaced to its line's end, escaped
// line breaks and all (as b608d2518 did), so String is idempotent on it,
// and a value that already holds the mark does not keep what follows it
// (API_TOKEN_V2=[REDACTED] v).
func TestStringIdempotentOnARedactedCompoundEnvValue(t *testing.T) {
	for in, want := range map[string]string{
		fake("DB_PASSWORD_ENC=", "QzEnvPw9 next"):               "DB_PASSWORD_ENC=[REDACTED]",
		fake("SECRET_KEY_BASE: ", "QzEnvPw9\tnext"):             "SECRET_KEY_BASE: [REDACTED]",
		fake("API_TOKEN_V2=[REDACTED] ", "QzEnvPw9"):            "API_TOKEN_V2=[REDACTED]",
		fake("DB_PASSWORD_ENC=[REDACTED],", "QzEnvPw9"):         "DB_PASSWORD_ENC=[REDACTED]",
		fake(`DB_PASSWORD_ENC=x\nSECRET_KEY_BASE=`, "QzEnvPw9"): `DB_PASSWORD_ENC=[REDACTED]`,
		fake(`SECRET_KEY_BASE=["a`, `QzEnvPw9"] x`):             "SECRET_KEY_BASE=[REDACTED]",
	} {
		got := String(in)
		if got != want {
			t.Errorf("String(%q) = %q, want %q", in, got, want)
		}
		if again := String(got); again != got {
			t.Errorf("String is not idempotent on %q: %q", got, again)
		}
	}
}

// A scalar map's value under a compound name with a secret word inside
// it (DB_PASSWORD_ENC, SECRET_KEY_BASE, db.password.file) is replaced
// whole; a count of tokens stays.
func TestValueCompoundSecretKeyedMap(t *testing.T) {
	got := fmt.Sprint(Value(map[string]string{
		"DB_PASSWORD_ENC":  fake("alpha ", "QzMapPw9"),
		"SECRET_KEY_BASE":  fake("bravo ", "QzMapKb9"),
		"db.password.file": fake("charlie ", "QzMapPf9"),
		"max_tokens_per_s": "512",
		"level":            "info",
	}))
	for _, leak := range []string{"QzMapPw9", "QzMapKb9", "QzMapPf9", "alpha", "bravo", "charlie"} {
		if strings.Contains(got, leak) {
			t.Errorf("Value(map) = %q, leaks %q", got, leak)
		}
	}
	if !strings.Contains(got, "max_tokens_per_s:512") || !strings.Contains(got, "level:info") {
		t.Errorf("Value(map) = %q, want the other values kept", got)
	}
}

// Finding slashed userinfo is linear in its input: a long run of "//"
// with no delimiter and no "@" between them is passed once, not once per
// "//" (a 1.2 MB input took over 10 s when each "//" rescanned the rest;
// it takes milliseconds now).
func TestStringSlashedUserinfoIsLinear(t *testing.T) {
	for _, in := range []string{
		strings.Repeat(";//public.example/x", 65536),
		strings.Repeat(";//x", 65536),
		strings.Repeat(";//u:p/x", 65536) + "@host.example",
	} {
		start := time.Now()
		got := slashedUserinfos(in)
		if took := time.Since(start); took > 10*time.Second {
			t.Errorf("slashedUserinfos(%d bytes of %q) took %s, want well under 10 s", len(in), in[:12], took)
		}
		if strings.Contains(got, "u:p/x;") {
			t.Errorf("slashedUserinfos(%d bytes) keeps a userinfo", len(in))
		}
	}
}

// A YAML block scalar whose last line ends in "\r" does not hide the next
// one: its key starts after that "\r".
func TestStringBlockScalarAfterACRLFBlock(t *testing.T) {
	in := "secret: |\n  QzBlockA1\n  more(\r\nsecret: |\n  QzBlockB2\n  more"
	if out := String(in); strings.Contains(out, "QzBlock") {
		t.Errorf("String(%q) = %q, leaks a block's value", in, out)
	}
}

// A YAML block scalar's key is on its own line: one line's text does not
// make the next line's key part of it, so a block after a block is found.
func TestStringBlockScalarKeyStaysOnItsLine(t *testing.T) {
	in := "next: 1\"\nsecret: |\n  QzBlockA1\n  more\n\"secret: |\n  QzBlockB2\n  more,"
	if out := String(in); strings.Contains(out, "QzBlock") {
		t.Errorf("String(%q) = %q, leaks a block's value", in, out)
	}
}

// A YAML block scalar's lines may end in a lone "\r": its body is still
// replaced.
func TestStringBlockScalarWithCROnlyLines(t *testing.T) {
	in := "secret: |\r  QzBlockCR1\r  QzBlockCR2\rmode: fast"
	out := String(in)
	if strings.Contains(out, "QzBlockCR") || !strings.Contains(out, "mode: fast") {
		t.Errorf("String(%q) = %q; want the block replaced and mode kept", in, out)
	}
}

// An empty block scalar ends at the next key at its indent: that key is
// kept. A compact sequence entry's block ends at its key's column, so a
// sibling key is kept too; a plain key's block, likewise.
func TestStringBlockScalarKeepsTheNextKey(t *testing.T) {
	// A sequence entry's block ("- secret: |" then "  mode: fast") is
	// b608d2518's to its end: its first stage takes the next key too.
	if out := String("- secret: |\n    QzBlockSeq1\n  mode: fast"); strings.Contains(out, "QzBlock") {
		t.Errorf("String of a sequence entry's block = %q; leaks", out)
	}
	for _, in := range []string{
		"secret: |\nmode: fast",
		"secret: |\n  QzBlockPlain1\nmode: fast",
	} {
		out := String(in)
		if strings.Contains(out, "QzBlock") || !strings.Contains(out, "mode: fast") {
			t.Errorf("String(%q) = %q; want the block replaced and mode kept", in, out)
		}
	}
}

// docker login's quoted password is replaced whole, spaces and all; what
// follows its closing quote stays.
func TestStringDockerLoginQuotedPassword(t *testing.T) {
	for _, in := range []string{
		`docker login -u x -p "Qz1 pw end" reg.example`,
		`docker login -u x --password 'Qz2 pw end' reg.example`,
		`docker login -u x --password="Qz3 pw end" reg.example`,
	} {
		out := String(in)
		if strings.Contains(out, "Qz") || strings.Contains(out, " pw ") || !strings.Contains(out, "reg.example") {
			t.Errorf("String(%q) = %q; want the quoted password replaced and the registry kept", in, out)
		}
	}
}

// noneOf fails t for each of ins whose String output holds a "Qz" marker,
// or on which String is not idempotent.
func noneOf(t *testing.T, ins []string) {
	t.Helper()
	for _, in := range ins {
		out := String(in)
		if strings.Contains(out, "Qz") {
			t.Errorf("String(%q) = %q; leaks", in, out)
		}
		if again := String(out); again != out {
			t.Errorf("String is not idempotent on %q: %q => %q", in, out, again)
		}
	}
}

// A quoted value after a key is replaced whole, before the text is cut at
// its escapes: what follows an escaped line break or tab inside it is
// still the value (#3975 review 3, P1).
func TestStringQuotedValueHoldsItsSeparators(t *testing.T) {
	noneOf(t, []string{
		`{"password":"line1\nQzT01secret"}`,
		`{"password":"ab\tQzT02secret"}`,
		`{"api_key":"a\r\nQzT03secret"}`,
		`DB_PASSWORD="ab\nQzT04secret"`,
		`DB_PASSWORD_ENC="ab\nQzT05secret"`,
		`SECRET_KEY_BASE='ab\nQzT05bsecret'`,
		`run --password "ab\nQzT06secret"`,
		`run --api-key 'ab\tQzT06bsecret'`,
		`"credentials":"{\n  \"u\": \"x\",\n  \"p\": \"QzT07secret\"\n}"`,
		`{"secret":"{\n\"user\":\"a\",\n\"pw\":\"QzT08secret\"}"}`,
		`token: "QzAAA\nQzBBBsecond"`,
		`{"password":"a\"QzT39secret"}`,
		`"{\"token\":\"a\\\"QzT40secret\"}"`,
		`log: {\"token\":\"ab\\nQzT40bsecret\"}`,
		`docker login -u x -p "ab\nQzT42secret" r`,
		`{"Authorization": "Bearer ab\r\nQzT42bsecret"}`,
		`password: "ab\nQzT42c` + "\r\nnext",
	})
}

// A value an escaped line break or tab, or a real line break, puts after
// its key is still its value; and an unquoted value holding an escape is
// redacted to a space, as b608d2518 did (#3975 review 3, P2).
func TestStringValueAfterAnEscapedBreak(t *testing.T) {
	noneOf(t, []string{
		`password:\tQzT45secret`,
		`api_key=\tQzT46secret`,
		`password:\nQzT50secret`,
		"password:\n  QzT51secret",
		`authorization: Basic\nQzT55secretb64==`,
		`Authorization:\tBearer QzT44secret`,
		`Bearer\tQzT43secrettoken`,
		`--token\tQzT48secret`,
		`--token\nQzT49secret`,
		`GITHUB_TOKEN\tQzT47secretzzzzzz`,
		`DB_PASSWORD_ENC=\nQzT47bsecret`,
		`?x=1&sig=ab\nQzT56secret`,
		`DB_PASSWORD_ENC=ab\nQzT56bsecret`,
		`Cookie: a=1;\tsession=QzT54secret`,
		`secret: |\n  QzT16blockvalue\n  more`,
	})
}

// An escaped tab is a space, not a separator, and an escaped backslash is
// not the start of an escape: a Windows path or a doubled backslash keeps
// its key with its value (#3975 review 3, P2).
func TestStringBackslashesAreNotSeparators(t *testing.T) {
	noneOf(t, []string{
		`path C:\tmp\token=QzT25secret`,
		`a\\token: QzT26secret`,
		`password: abc\\ntoken: QzT24secret`,
		`x\nonce_token=QzT27secret`,
		`password: abc\u000atoken: QzT23secret`,
		`password=abc\ttoken=QzT23bsecret`,
	})
}

// A flag, docker login and a key follow any separator: U+2028, U+2029,
// \v, \f and NUL among them, and a flag any character but a word's (#3975
// review 3, P2).
func TestStringKeysAfterAnySeparator(t *testing.T) {
	var ins []string
	for _, sep := range []string{"\u2028", "\u2029", "\v", "\f", "\x00", ":", "|", "@", `\`, `\t`, "'"} {
		ins = append(ins,
			"password: abc"+sep+"--token QzF1secret",
			"password: abc"+sep+"docker login -u x -p QzF2secret r",
			"password: abc"+sep+"token: QzF3secret",
			"a"+sep+"secret: |\n  QzF4blockvalue\n",
			"--api-key 'QzF5a'"+sep+"--api-key 'QzF5b'")
	}
	ins = append(ins, "x--token QzF6secret", `'--api-key 'QzF7a'--api-key 'QzF7b'`,
		`SECRET_KEY_BASE='QzF8a'SECRET_KEY_BASE='QzF8b'`, `\nxDB_PASSWORD_ENC=QzF9secret`)
	noneOf(t, ins)
}

// A text over maxLen is redacted head and tail: the bytes between are
// left out, and so is the line each cut went through, so a value whose
// key is left out is not written. The result is under maxLen, String is
// idempotent on it, and its time does not grow with the text's length.
func TestStringCapsALongText(t *testing.T) {
	line := "INFO step ok\n"
	head := "password=QzCapHead1\n" + strings.Repeat(line, 3000)
	mid := "Authorization: Bearer QzCapMiddle" + strings.Repeat("x", 100<<10) + "\n" + strings.Repeat(line, 3000)
	tail := strings.Repeat("y", 40<<10) + " QzCapCutValue\n" + strings.Repeat(line, 100) + "token: QzCapTail1\n"
	in := head + mid + tail
	out := String(in)
	if len(out) >= 64<<10 {
		t.Errorf("String of %d bytes is %d bytes; want under 64 KiB", len(in), len(out))
	}
	if strings.Contains(out, "Qz") || strings.Contains(out, "xxxx") || strings.Contains(out, "yyyy") {
		t.Errorf("String of a long text leaks: %q ... %q", out[:200], out[len(out)-200:])
	}
	if !strings.Contains(out, "password=[REDACTED]") || !strings.Contains(out, "token: [REDACTED]") ||
		!strings.Contains(out, " bytes omitted]") {
		t.Errorf("String of a long text lost its head, its tail or the omitted count: %q ... %q", out[:200], out[len(out)-200:])
	}
	if again := String(out); again != out {
		t.Errorf("String is not idempotent on a capped text")
	}
	// One line, no space: neither part has a line or a word to keep.
	if out := String(strings.Repeat("QzCapOneLine", 10<<10)); strings.Contains(out, "Qz") {
		t.Errorf("String of a long line with no break leaks: %q", out[:min(len(out), 200)])
	}

	// Its time is linear: b608d2518's stage runs over the whole text, as
	// it did, and extra over 64 KiB of it at most. 1 MiB takes at most 8
	// times 256 KiB (or under 50 ms).
	for _, u := range []string{"a", "x=1&", "password=", "Authorization: ", "a/b:c@", "--token ", `{"k":"v",`, `\n`, "token: |\n"} {
		var took [2]time.Duration
		for i, kb := range []int{256, 1024} {
			in := strings.Repeat(u, kb<<10/len(u)) + " password=QzLongSecret9"
			start := time.Now()
			out := String(in)
			took[i] = time.Since(start)
			if strings.Contains(out, "QzLongSecret9") {
				t.Errorf("%q x %d KiB: leaks its last secret", u, kb)
			}
		}
		if took[1] > 8*took[0] && took[1] > 50*time.Millisecond {
			t.Errorf("%q: %s at 256 KiB, %s at 1 MiB", u, took[0], took[1])
		}
	}
}
