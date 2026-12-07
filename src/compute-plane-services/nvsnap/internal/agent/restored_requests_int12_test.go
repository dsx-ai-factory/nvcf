// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
)

// serveFrom points the verify fixture's restored pods at srv: their pod
// IP is the server's, and their engine container's readiness probe is an
// HTTP GET on its port, as an OpenAI-compatible frontend's is.
func serveFrom(t *testing.T, kc *fake.Clientset, srv *httptest.Server) {
	t.Helper()
	host, port, err := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	pn, _ := strconv.Atoi(port)
	ctx := context.Background()
	for _, name := range []string{"kimi-0", "kimi-1"} {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		p.Status.PodIP = host
		for i := range p.Spec.Containers {
			if p.Spec.Containers[i].Name == "engine" {
				p.Spec.Containers[i].ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
					HTTPGet: &corev1.HTTPGetAction{Path: "/health", Port: intstr.FromInt32(int32(pn))}}}
			}
		}
		if _, err := kc.CoreV1().Pods("fn").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}

// int12: the restored workers registered where no frontend looks, so the
// frontend, Ready, lists no model. The old check (every pod Ready for six
// minutes) verified it; a check by requests must fail it.
func TestConsiderVerify_FrontendListingNoModelIsNotVerified(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			w.WriteHeader(http.StatusOK)
		case "/v1/models":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"object":"list","data":[]}`))
		default:
			http.Error(w, `{"error":"model not found"}`, http.StatusNotFound)
		}
	}))
	defer srv.Close()
	fastVerify(t)
	long := time.Now().Add(-25 * time.Minute)
	c, kc, leader := verifyFixture(t, long, long)
	serveFrom(t, kc, srv)
	c.considerVerify(context.Background(), leader, restoredRef{container: "engine", group: "k1"})
	d := groupRecord(t, kc)
	if d["state"] == criuGroupStateComplete {
		t.Fatalf("record = %v: a frontend that lists no model verified the capture", d)
	}
	if d["state"] != criuGroupStateRestoreFailed || !strings.Contains(d["reason"], "lists no model") {
		t.Errorf("record = %v, want a failed restore naming the frontend that lists no model", d)
	}
}
