// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/redact"
)

// A peer's checkpoint error whose diagnostic fills the quote still says
// its source must be replaced: groupCheckpoint reads that from the error's
// text (sourceMustBeReplacedText), and the cut must not drop it.
func TestPostCheckpointKeepsTheReplacementSignal(t *testing.T) {
	filler := strings.Repeat("criu: Error (compel/src/lib/infect.c:1234): diagnostic line\n", 600) // ~36 KiB
	for name, tail := range map[string]string{
		"suspended": errSourceLeftSuspended.Error(),
		"locked":    errSourceLeftLocked.Error(),
		"exited":    errWorkloadExited.Error() + ": " + workloadExitedReplaced,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "capture: "+filler+tail, http.StatusInternalServerError)
		}))
		_, err := postCheckpoint(context.Background(), srv.Client(), srv.URL, CheckpointRequest{})
		srv.Close()
		if err == nil || !sourceMustBeReplacedText(err.Error()) {
			t.Errorf("%s: the replacement signal is lost from the peer's error (%d bytes)", name, len(errText(err)))
		}
		if len(errText(err)) > quotedOutputMax+redactHeadMargin+1024 {
			t.Errorf("%s: the quoted error is %d bytes", name, len(errText(err)))
		}
	}
	// The signals lead the quote, short or cut: what the body leaves open
	// before them cannot take them (TestReplacementSignalSurvivesASink).
	if got := quoteOutput([]byte("x: " + errSourceLeftLocked.Error())); !strings.HasPrefix(got, errSourceLeftLocked.Error()+": ") {
		t.Errorf("quoteOutput of a short body = %q", got)
	}
	// A body that says nothing of a replacement gains nothing.
	if got := quoteOutput([]byte(filler)); sourceMustBeReplacedText(got) || strings.Contains(got, " ... ") {
		t.Errorf("quoteOutput of a diagnostic gained a signal: %q", got[max(0, len(got)-80):])
	}
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

var replacementSignalTexts = map[string]string{
	"locked":    errSourceLeftLocked.Error(),
	"suspended": errSourceLeftSuspended.Error(),
	"exited":    errWorkloadExited.Error() + ": " + workloadExitedReplaced,
}

// The signal survives quoteOutput and then a sink's redact.String (the
// peer's HTTP error reply is redacted again), for heads that end inside
// an unclosed value or quote, cut or not (review, pass m).
func TestReplacementSignalSurvivesASink(t *testing.T) {
	fill := strings.Repeat("criu: diag line\n", 1100) // ~17.6 KiB
	for name, sig := range replacementSignalTexts {
		for pname, pre := range map[string]string{
			"plain":            fill,
			"unclosed-dq":      fill[:quotedOutputMax-40] + `token="abc ` + strings.Repeat("y", 3000) + "\n",
			"unclosed-sq":      fill[:quotedOutputMax-40] + `password: 'abc ` + strings.Repeat("y", 3000) + "\n",
			"unclosed-esc":     fill[:quotedOutputMax-40] + `{\\\"password\\\":\\\"abc ` + strings.Repeat("y", 3000) + "\n",
			"unclosed-esc-sig": fill[:quotedOutputMax-40] + `{\\\"password\\\":\\\"abc `,
			"yaml":             fill[:quotedOutputMax-40] + "password: |\n  abc\n  " + strings.Repeat("y", 3000) + "\n",
			"bearer":           fill[:quotedOutputMax-40] + "Authorization: Bearer ",
			"sig-on-key-line":  fill + "token: ",
			"short-unclosed":   `password="`,
			"short-unclosed-2": `x \\\"token\\\": \\\"`,
		} {
			s := pre + sig + "\n"
			q := quoteOutput([]byte(s))
			if !sourceMustBeReplacedText(q) {
				t.Errorf("%s/%s: quoteOutput lost the signal: ...%q", name, pname, q[max(0, len(q)-200):])
				continue
			}
			// The error text crosses a peer's HTTP reply (redacted) and
			// lands in a member's Error, read again.
			w := redact.String("capture: " + q)
			if !sourceMustBeReplacedText(w) {
				t.Errorf("%s/%s: the sink's redaction lost the appended signal: ...%q", name, pname, w[max(0, len(w)-200):])
			}
		}
	}
}

// A body with no whole signal gains none: half of one, or the exited
// text without its replacement, is no signal (quoteOutput forges none).
func TestReplacementSignalNotForged(t *testing.T) {
	half := errSourceLeftLocked.Error()[:20]
	s := strings.Repeat("z ", 9000) + half + " password=abc " + errSourceLeftLocked.Error()[20:]
	q := quoteOutput([]byte(s))
	if sourceMustBeReplacedText(q) && !sourceMustBeReplacedText(s) {
		t.Errorf("forged: %q", q[len(q)-200:])
	}
	// exited needs both texts; only one present gains nothing.
	s = strings.Repeat("z ", 9000) + errWorkloadExited.Error()
	if q := quoteOutput([]byte(s)); sourceMustBeReplacedText(q) {
		t.Errorf("exited alone made a signal")
	}
}

// redactHead keeps no secret its cut splits, at the escape depths and
// shapes the redactor reads (escaped JSON, escaped block scalars,
// escaped key boundaries), wherever the cut falls near it.
func TestRedactHeadEscapedStraddle(t *testing.T) {
	leaks := 0
	// The cut's place, not the text's size, is what is tested: a short
	// window costs the same cases a fraction of quotedOutputMax's time.
	for _, n := range []int{64, 400, 2048} {
		for _, sh := range []string{
			`{\\\"password\\\":\\\"QzHa QzHb QzHc\\\"}`,
			`\\\\\\\"token\\\\\\\": \\\\\\\"QzHa QzHb\\\\\\\"`,
			`{\\'password\\':\\'QzHa it's QzHb\\'}`,
			`\\\"client_secret\\\": QzHaQzHbQzHc`,
			"password: | # c\n  QzHa\n  QzHb\n",
			`password: | # c\n  QzHa\n  QzHb\n`,
			`\tpass: "QzHa QzHb"`,
		} {
			for k := -60; k < 60; k++ {
				start := n - k
				if start < 1 {
					continue
				}
				fill := strings.Repeat("x ", start/2+1)[:start-1] + " "
				out := redactHead(fill+sh+" tail tail", n)
				if strings.Contains(out, "QzH") {
					if leaks++; leaks <= 15 {
						t.Errorf("n=%d k=%d sh=%q: %q", n, k, sh, out[max(0, strings.Index(out, "QzH")-60):])
					}
				}
			}
		}
	}
	if leaks > 0 {
		t.Errorf("%d leaks", leaks)
	}
}
