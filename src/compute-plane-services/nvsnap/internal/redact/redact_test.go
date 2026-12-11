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
		fake(`{"m":"{\"Authorization\": \"Bearer `, `t\"}"}`): `{"m":"{\"Authorization\": [REDACTED]`,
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
