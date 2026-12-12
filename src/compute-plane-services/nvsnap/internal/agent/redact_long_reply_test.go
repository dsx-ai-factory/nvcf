// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TestRedactErrors_LongReplyHidesItsKeys sends a 502 whose error holds a
// password field and an opaque API key separated by an escaped line
// break (\n, two characters), alone and after routine diagnostics, on
// both sides of 64 KiB: no part of the body is left unredacted, so
// neither key is in it.
func TestRedactErrors_LongReplyHidesItsKeys(t *testing.T) {
	const pass, key = "QzP16hunter2", "QzP16k9Xv2LmQ8rTz"
	diag := "cascade: peer n7 tier rack: GET /v1/checkpoints/ck-42/files: 404 Not Found; retrying in 2s\n"
	fields := []string{
		`password=` + pass + `\napi_key=` + key,
		`"password": "` + pass + `"\n"api_key": "` + key + `"`,
		`password: ` + pass + `\napi_key: ` + key,
		`password=` + pass + `\nAPI_KEY ` + key,
	}
	for _, f := range fields {
		for _, n := range []int{0, 600, 700, 900, 2000} {
			body := strings.Repeat(diag, n) + "ensure-local cascade failed: " + f
			h := redactErrors(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, body, http.StatusBadGateway)
			}))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/checkpoints/ck-42/ensure-local", nil))
			got := rec.Body.String()
			if rec.Code != http.StatusBadGateway || strings.Contains(got, pass) || strings.Contains(got, key) {
				t.Errorf("%d-byte 502 (%q after %d diagnostic lines): status %d, keys left: %v, %v",
					len(body), f, n, rec.Code, strings.Contains(got, pass), strings.Contains(got, key))
			}
		}
	}
}

// TestFirstFailedRunCutScanStaysPartial puts the first failed run's fatal
// line past the scan's byte bound: the scan is cut, so it is not the
// run's whole log. It is not logged as the run's; once the tries are
// spent, its part is logged at Warn, as a part, marked cut.
func TestFirstFailedRunCutScanStaysPartial(t *testing.T) {
	a, cs := fallbackAgent(t)
	line := strings.Repeat("y", tenantLineMax-1) + "\n"
	body := strings.Repeat(line, tenantLogBytes/len(line)+2) + oomLine + "\n"
	a.kubeClient = plantedLogs{Interface: cs, body: body, previous: body}
	var buf bytes.Buffer
	a.log = sinkLogger(&buf)
	ctx := context.Background()
	pod := withLibrary(crashing(enginePod(0), 1, 1))
	pod.OwnerReferences = []metav1.OwnerReference{ownedBy("ReplicaSet", true)}
	if _, err := cs.CoreV1().Pods("fn").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c := &criuAutoRestorer{a: a}
	c.considerFallback(ctx, pod)
	if fl := firstRunLines(buf.String()); len(fl) != 0 {
		t.Fatalf("a cut scan was logged as the first run's log after one read: %q", fl)
	}
	for i := 0; i < gpushareFirstLogTries+1; i++ {
		c.considerFallback(ctx, pod)
	}
	fl := firstRunLines(buf.String())
	if len(fl) != 1 || !strings.Contains(fl[0], "level=warning") || !strings.Contains(fl[0], "part of it") ||
		!strings.Contains(fl[0], "logCut=") {
		t.Errorf("want the cut part logged once at Warn, as a part, marked cut; got %q", fl)
	}
}
