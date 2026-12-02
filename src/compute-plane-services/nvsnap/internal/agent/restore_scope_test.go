// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
)

func TestSameRestoreTenant(t *testing.T) {
	ns := func(name string, labels map[string]string) *corev1.Namespace {
		return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	}
	kube := fake.NewSimpleClientset(
		ns("rs-team-a", map[string]string{"org": "acme"}),
		ns("rs-team-b", map[string]string{"org": "acme"}),
		ns("rs-other", map[string]string{"org": "globex"}),
		ns("rs-fn-1", map[string]string{"function-version-id": "fv-1"}),
		ns("rs-fn-2", map[string]string{"function-version-id": "fv-1"}),
		ns("rs-fn-3", map[string]string{"function-version-id": "fv-2"}),
		ns("rs-plain-1", nil),
		ns("rs-plain-2", nil),
	)
	a := &Agent{log: logrus.New(), kubeClient: kube, config: Config{TenantLabel: "org"}}
	a.bindTenants(kube)
	for _, tc := range []struct {
		podNS, captureNS string
		want             bool
	}{
		{"rs-plain-1", "rs-plain-1", true},
		{"rs-plain-1", "rs-plain-2", false},
		{"rs-team-a", "rs-team-b", true},
		{"rs-team-a", "rs-other", false},
		{"rs-fn-1", "rs-fn-2", true},
		{"rs-fn-1", "rs-fn-3", false},
		{"rs-fn-1", "rs-plain-1", false},
		{"rs-plain-1", "", false},
		{"", "rs-plain-1", false},
	} {
		got, err := a.sameRestoreTenant(context.Background(), tc.podNS, tc.captureNS)
		if err != nil {
			t.Fatalf("%s <- %s: %v", tc.podNS, tc.captureNS, err)
		}
		if got != tc.want {
			t.Errorf("%s <- %s: same tenant = %v, want %v", tc.podNS, tc.captureNS, got, tc.want)
		}
	}
}

// A namespace that cannot be read is not known to share a tenant.
func TestSameRestoreTenantFailsClosedOnUnreadableNamespace(t *testing.T) {
	kube := fake.NewSimpleClientset()
	a := &Agent{log: logrus.New(), kubeClient: kube}
	got, err := a.sameRestoreTenant(context.Background(), "rs-missing-1", "rs-missing-2")
	if err == nil && got {
		t.Fatal("unreadable namespaces must not be treated as one tenant")
	}
}

// scopedBackend is a capture store whose every capture was taken in
// namespace ns.
type scopedBackend struct {
	checkpointstore.Backend
	ns string
}

func (b scopedBackend) Stat(_ context.Context, hash string) (checkpointstore.Manifest, error) {
	return checkpointstore.Manifest{Hash: hash, SourcePodMeta: map[string]string{checkpointstore.SourceNamespaceMetaKey: b.ns}}, nil
}

// The overlay and prep APIs take the pod and the capture from their
// caller, and what they prepare is what that pod's restore mounts: a
// capture of another tenant is refused, as at admission.
func TestRestoreOverlayAPIsRefuseAnotherTenantsCapture(t *testing.T) {
	hash := "abc123def4567890abc123def4567890abc123def4567890abc123def4567890"
	newAgent := func() *Agent {
		log := logrus.New()
		log.SetOutput(io.Discard)
		a := &Agent{log: log, captureBackend: scopedBackend{ns: "tenant-a"}}
		a.kubeClient = fake.NewSimpleClientset(
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-a"}},
			&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-b"}},
			&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-b", Name: "p", UID: "tenant-b-uid"}},
		)
		a.config.RootfsCapture.CacheDir = t.TempDir()
		a.prepJobs = NewPrepJobManager(&fakePreparer{}, nil)
		return a
	}
	for _, tc := range []struct {
		name, path string
		body       any
		handler    func(*Agent) http.HandlerFunc
	}{
		{"overlay by UID", "/v1/restore/overlay", PrepareOverlayRequest{PodUID: "tenant-b-uid", CaptureHash: hash,
			Volume: checkpointstore.VolumeMeta{Name: "v", MountPath: "/v", Type: "emptyDir"}},
			func(a *Agent) http.HandlerFunc { return a.prepareRestoreOverlayHandler }},
		{"overlay by admission key", "/v1/restore/overlay", PrepareOverlayRequest{PodUID: "tenant-b_p", CaptureHash: hash,
			Volume: checkpointstore.VolumeMeta{Name: "v", MountPath: "/v", Type: "emptyDir"}},
			func(a *Agent) http.HandlerFunc { return a.prepareRestoreOverlayHandler }},
		{"prep", "/v1/restore/prep", PrepRequest{PodUID: "tenant-b-uid", CaptureHash: hash},
			func(a *Agent) http.HandlerFunc { return a.startRestorePrepHandler }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAgent()
			body, _ := json.Marshal(tc.body)
			rr := httptest.NewRecorder()
			tc.handler(a)(rr, httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, bytes.NewReader(body)))
			if rr.Code != http.StatusForbidden {
				t.Fatalf("status %d, want 403: %s", rr.Code, rr.Body.String())
			}
		})
	}
}
