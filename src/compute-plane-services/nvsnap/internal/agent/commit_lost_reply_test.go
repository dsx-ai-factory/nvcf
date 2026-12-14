// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

// External review of dcc8af711 (P1, a retry hides a landed write): a
// two-rank commit whose update landed but whose reply was a 503, the
// retry's read then refused once (401, or 404, or 403), was reported as
// that last, terminal error. The driver took the commit as failed,
// bypassed settling, and its undo deleted both committed ranks and their
// routes. A write that may have landed is never reported as failed: its
// outcome is unknown (errRecordWriteUnknown), the commit settles it on
// the record, and a commit that landed stands.
func TestRestorePublish_ALandedCommitIsNotUndoneByATerminalErrorOnItsRetry(t *testing.T) {
	gr := schema.GroupResource{Resource: "configmaps"}
	// A repeated PUT after a lost reply can return 409. In this case
	// the failing GET is inside RetryOnConflict, before the outer retry.
	for name, reply := range map[string]error{
		"503": apierrors.NewServiceUnavailable("reply lost"),
		"409": apierrors.NewConflict(gr, "k1", nil),
	} {
		t.Run(name, func(t *testing.T) {
			checkLostCommit(t, gr, reply)
		})
	}
}

func checkLostCommit(t *testing.T, gr schema.GroupResource, reply error) {
	t.Helper()
	for name, refusal := range map[string]error{
		"401": apierrors.NewUnauthorized("token expired"),
		"403": apierrors.NewForbidden(gr, "k1", nil),
		"404": apierrors.NewNotFound(gr, "k1"),
	} {
		t.Run(name, func(t *testing.T) {
			shortPublishRetries(t)
			f := newPublishFixture(t, nil, nil)
			uidDeleteKube(f.kc)
			logs := loggedTo(f.c.a)
			setRecord(t, f.kc, map[string]string{})
			gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
			var mu sync.Mutex
			sent, refused := false, false
			f.kc.PrependReactor("*", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
				mu.Lock()
				defer mu.Unlock()
				if !onStack("commitGroupRestore") || onStack("settleAttempt") {
					return false, nil, nil
				}
				switch {
				case a.GetVerb() == "update" && !sent:
					sent = true
					o := a.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
					if err := f.kc.Tracker().Update(gvr, o, o.Namespace); err != nil {
						t.Errorf("land the commit: %v", err)
					}
					return true, nil, reply
				case a.GetVerb() == "get" && sent && !refused:
					refused = true
					return true, nil, refusal
				}
				return false, nil, nil
			})
			saved := restoreInstance
			t.Cleanup(func() { restoreInstance = saved })
			restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
				return &GroupRestoreResult{}, nil
			}
			f.run(t)
			if !sent || !refused {
				t.Fatalf("the faults did not run: sent %v refused %v", sent, refused)
			}
			if routes := f.routesLeft(t); len(routes) != 2 || len(f.deletes) != 0 {
				t.Errorf("a commit that landed was undone: routes %v, %d rank deletes", routes, len(f.deletes))
			}
			if !observedRestored(logs.String()) {
				t.Errorf("a commit that landed and was read back was not observed restored: %s", logs.String())
			}
		})
	}
}

// An Update can send two PUTs. The real client retries a 503 with
// Retry-After internally, returning only the second response. The same
// refusal on the first PUT must still undo a genuinely failed commit.
func TestRestorePublishSweep_ClientRetryCanHideTheCommit(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		for _, landed := range []bool{false, true} {
			t.Run(strconv.Itoa(status)+"/landed="+strconv.FormatBool(landed), func(t *testing.T) {
				shortPublishRetries(t)
				f := newPublishFixture(t, nil, nil)
				uidDeleteKube(f.kc)
				logs := loggedTo(f.c.a)
				setRecord(t, f.kc, map[string]string{})
				var puts atomic.Int32
				f.kc.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if !onStack("commitGroupRestore") || onStack("settleAttempt") {
						return false, nil, nil
					}
					cm := a.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.Method != http.MethodPut {
							t.Errorf("unexpected request %s", r.Method)
						}
						if puts.Add(1) == 1 && landed {
							if err := f.kc.Tracker().Update(a.GetResource(), cm, cm.Namespace); err != nil {
								t.Errorf("commit: %v", err)
							}
							w.Header().Set("Retry-After", "0")
							w.WriteHeader(http.StatusServiceUnavailable)
							return
						}
						w.WriteHeader(status)
					}))
					defer srv.Close()
					cl, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
					if err != nil {
						t.Fatal(err)
					}
					_, err = cl.CoreV1().ConfigMaps(cm.Namespace).Update(t.Context(), cm, metav1.UpdateOptions{})
					return true, nil, err
				})
				f.run(t)
				routes := f.routesLeft(t)
				if landed {
					if puts.Load() != 2 || len(routes) != 2 || len(f.deletes) != 0 || !observedRestored(logs.String()) {
						t.Fatalf("lost a committed restore after %d PUTs: routes %v, deletes %v", puts.Load(), routes, f.deletes)
					}
				} else if puts.Load() != 1 || len(routes) != 0 || len(f.deletes) != 2 || observedRestored(logs.String()) {
					t.Fatalf("a refused commit was not undone after %d PUTs: routes %v, deletes %v", puts.Load(), routes, f.deletes)
				}
			})
		}
	}
}
