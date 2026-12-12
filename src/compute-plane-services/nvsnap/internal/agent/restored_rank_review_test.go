package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

func rev4171Restored(t *testing.T) (*criuAutoRestorer, *k8sfake.Clientset, func(string) bool) {
	c, kc, leader, _ := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	f, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
	if err != nil || f.Annotations[webhook.CRIURestoredAnnotation] == "" {
		t.Fatalf("follower not marked restored (%v)", err)
	}
	return c, kc, func(string) bool {
		f, _ := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
		_, ok, _ := c.restoredBy(ctx, f)
		return ok
	}
}

// P1 probe: a recapture of the configuration (record state restoreFailed,
// e.g. another replica's restores failed) takes over the record with fresh
// data; the earlier replica's restored ranks are no longer watched.
func TestRev4171_RecaptureTakeoverDropsWatchedRanks(t *testing.T) {
	c, kc, isWatched := rev4171Restored(t)
	if !isWatched("") {
		t.Fatal("not watched right after restore")
	}
	ctx := context.Background()
	setRecord(t, kc, map[string]string{"state": criuGroupStateRestoreFailed})
	other, _ := c.a.kubeClient.CoreV1().Pods("fn").Get(ctx, "other-0", metav1.GetOptions{})
	rec, err := c.claimGroupRecord(ctx, "k1", 0, other, 2)
	if err != nil || rec == nil {
		t.Fatalf("takeover: %v %v", rec, err)
	}
	if !isWatched("") {
		t.Errorf("after a recapture took the record over, the earlier replica's restored follower is no longer watched; watchedPods=%q", rec.Data[groupWatchedPodsKey])
	}
}

// P2 probe: watchedPods keeps the last 1024 entries with no regard to which
// pods still run: a live rank falls out after enough later restores.
func TestRev4171_WatchedCapEvictsLiveRank(t *testing.T) {
	c, _, isWatched := rev4171Restored(t)
	ctx := context.Background()
	for i := 0; i < 64; i++ {
		var pods []string
		for j := 0; j < 16; j++ {
			pods = append(pods, fmt.Sprintf("uid-%d-%d/engine", i, j))
		}
		if err := c.updateGroupRecord(ctx, "k1", func(d map[string]string) bool {
			a := recordRestored(d, "c0", "x")
			b, _ := recordWatched(d, pods, nil)
			return a || b
		}); err != nil {
			t.Fatal(err)
		}
	}
	if !isWatched("") {
		t.Errorf("after 64 restores of a 16-rank replica (1024 entries), the still-running follower is no longer watched")
	}
}

// P2 probe: the group path has no unsettled-marker gate. A leader whose
// earlier restore did not finish (marker capturing) and whose members all
// refuse as already running a GPU process (allRefusedAsRestored -> success)
// gets registrations and marks.
func TestRev4171_GroupPathIgnoresUnsettledMarker(t *testing.T) {
	c, kc, leader, dyn := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	for _, n := range []string{"kimi-0", "kimi-1"} {
		p, _ := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		writeRestoreMarker(t, c.a, "fn", n, p.UID)
	}
	if !c.a.restoreUnsettled(leader.UID) {
		t.Fatal("marker not seen as unsettled")
	}
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		return &GroupRestoreResult{}, nil // what allRefusedAsRestored returns
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	for _, n := range []string{"kimi-0", "kimi-1"} {
		if _, err := dyn.Resource(dynamoWorkerMetadata).Namespace("fn").Get(ctx, n, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("%s: registration published while its restore marker is unsettled (get err %v)", n, err)
		}
		p, _ := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		if p.Annotations[webhook.CRIURestoredAnnotation] != "" {
			t.Errorf("%s marked restored while its restore marker is unsettled", n)
		}
	}
}

// Past the cap, the entries of pods that are gone make room for the new
// ranks; a record full of running ranks takes no more, and the instance
// is ended rather than left restored and unwatched.
func TestRestoreGroup_WatchedCapPrunesGoneRanksAndRefusesWhenFull(t *testing.T) {
	for _, live := range []bool{false, true} {
		t.Run(fmt.Sprintf("live=%v", live), func(t *testing.T) {
			c, kc, leader, _ := kubeGroupRestoreFixture(t)
			ctx := context.Background()
			var entries []string
			for i := 0; i < groupWatchedPodsMax; i++ {
				uid := fmt.Sprintf("old-%d", i)
				entries = append(entries, uid+"/engine")
				if live {
					if _, err := kc.CoreV1().Pods("other").Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
						Name: uid, Namespace: "other", UID: types.UID(uid)}}, metav1.CreateOptions{}); err != nil {
						t.Fatal(err)
					}
				}
			}
			setRecord(t, kc, map[string]string{groupWatchedPodsKey: strings.Join(entries, ",")})
			saved := restoreInstance
			t.Cleanup(func() { restoreInstance = saved })
			restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
				return &GroupRestoreResult{}, nil
			}
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			c.restoreGroup(rctx, leader, "k1", 2)

			cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
			w := cm.Data[groupWatchedPodsKey]
			f, ferr := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
			marked := ferr == nil && f.Annotations[webhook.CRIURestoredAnnotation] != ""
			if live {
				if marked {
					t.Error("a rank was marked restored though the record could not watch it")
				}
				if w != strings.Join(entries, ",") {
					t.Error("a running rank's watch entry was evicted")
				}
				return
			}
			if !marked {
				t.Fatal("the gone ranks' entries did not make room: the follower was not restored")
			}
			if strings.Contains(w, "old-0/") || !strings.Contains(w, string(f.UID)+"/engine") {
				t.Errorf("watchedPods kept the gone ranks or lacks the new one: %.80q", w)
			}
			if _, ok, _ := c.restoredBy(ctx, f); !ok {
				t.Error("the restored follower is not watched")
			}
		})
	}
}

// A record that is not this capture's gets no registration written for
// the instance at all: the check comes before the write.
func TestRestoreGroup_NoRegistrationBeforeTheRecordCheck(t *testing.T) {
	c, kc, leader, dyn := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	restored := false
	writes := 0
	dyn.PrependReactor("*", dynamoWorkerMetadata.Resource, func(a k8stesting.Action) (bool, runtime.Object, error) {
		switch a.GetVerb() {
		case "create", "update", "patch":
			if restored {
				writes++
			}
		}
		return false, nil, nil
	})
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cm.Data["checkpoint.0"], cm.Data["checkpoint.1"] = "n0", "n1"
		if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		restored = true
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	if !restored {
		t.Fatal("the restore did not run")
	}
	if writes != 0 {
		t.Errorf("%d registration writes after a restore whose record is another capture's", writes)
	}
}

// A member's agent answers "unsettled", never "already running", for a
// pod whose own earlier restore did not finish; such an answer fails the
// group restore instead of counting as restored.
func TestGroupMember_UnsettledIsNotAlreadyRestored(t *testing.T) {
	a := &Agent{}
	a.config.CheckpointDir = t.TempDir()
	if err := a.refuseRunningTarget("u1", 42); !errors.Is(err, errNotPlaceholder) || errors.Is(err, errRestoreUnsettled) {
		t.Fatalf("no marker: %v, want errNotPlaceholder", err)
	}
	writeRestoreMarker(t, a, "fn", "kimi-0", "u1")
	err := a.refuseRunningTarget("u1", 42)
	if !errors.Is(err, errRestoreUnsettled) || strings.Contains(err.Error(), errNotPlaceholder.Error()) {
		t.Fatalf("unsettled marker: %v, want errRestoreUnsettled and not errNotPlaceholder", err)
	}
	members := []GroupRestoreMemberResult{{Pod: "fn/kimi-0", Error: err.Error()}, {Pod: "fn/kimi-1", Error: "criu-v2: target pod is running a GPU workload (pid 7): " + errNotPlaceholder.Error()}}
	if allRefusedAsRestored(members) {
		t.Error("an unsettled member counted as already restored")
	}
	if !membersUnsettled(members) {
		t.Error("the unsettled member was not seen")
	}
}

// The leader vouches for an unregistered follower only while its Dynamo
// container is Ready, not merely probed.
func TestRecordRegistrations_LeaderMustBeReady(t *testing.T) {
	ctx := context.Background()
	leader := gangRank("w-0", "10.0.0.5", "0")
	leader.Spec.Containers[0].ReadinessProbe = &corev1.Probe{}
	src := &Agent{dynClient: fakeDyn(workerCR("shared", "w-0", "w-0", string(leader.UID), true, workerSpec("10.0.0.5")))}
	if _, err := src.recordRegistrations(ctx, []*corev1.Pod{leader, gangRank("w-1", "10.0.0.6", "1")}); err != nil {
		t.Fatalf("a Ready leader: %v", err)
	}
	notReady := leader.DeepCopy()
	notReady.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	if _, err := src.recordRegistrations(ctx, []*corev1.Pod{notReady, gangRank("w-1", "10.0.0.6", "1")}); err == nil {
		t.Error("a probed leader that is not Ready vouched for an unregistered follower")
	}
	statusNotReady := leader.DeepCopy()
	statusNotReady.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", Ready: false}}
	if _, err := src.recordRegistrations(ctx, []*corev1.Pod{statusNotReady, gangRank("w-1", "10.0.0.6", "1")}); err == nil {
		t.Error("a leader whose Dynamo container is not Ready vouched for an unregistered follower")
	}
}

// A capture that rewrites its record whole keeps the ranks the record
// watched: the instances earlier captures restored still run.
func TestCommitCapture_KeepsWatchedRanks(t *testing.T) {
	c, kc, members := capturedInstance(t)
	ctx := context.Background()
	if err := c.updateGroupRecord(ctx, "k1", func(d map[string]string) bool {
		for k := range d {
			delete(d, k)
		}
		d["state"], d["startedAt"] = criuGroupStateCapturing, "t0"
		d[groupWatchedPodsKey], d[groupRestoredPodsKey] = "w1/engine,w2/engine", "r1/engine"
		return true
	}); err != nil {
		t.Fatal(err)
	}
	data := map[string]string{"state": criuGroupStateVerifying, "sourceNamespace": "fn", "size": "2", "captures": "1",
		"startedAt": "t0", "checkpoint.0": "c0", "checkpoint.1": "c1"}
	c.commitCapture(ctx, "k1", "t0", data, members, nil, false, func() {}, c.a.log.WithField("t", 1))
	cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := cm.Data[groupWatchedPodsKey]; got != "w1/engine,w2/engine,r1/engine" {
		t.Errorf("watchedPods after the capture's commit = %q, want the earlier ranks kept", got)
	}
}

// A group restore ended while the API server cannot list the instance's
// pods is tried again on a later event: the leader's attempt is released,
// so no instance is left with no route and no replacement.
func TestEndGroup_ListFailureReleasesTheAttempt(t *testing.T) {
	c, kc, leader, _ := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	c.attempted.Store("restore/"+string(leader.UID), time.Now())
	kc.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is unavailable")
	})
	c.failGroup(ctx, leader, "k1", false, errors.New("cannot record the restored pods"), c.a.log.WithField("t", 1))
	if _, held := c.attempted.Load("restore/" + string(leader.UID)); held {
		t.Error("the leader's attempt is still held after its cleanup could not list the pods: no later event retries it")
	}
}

// Pruning the gone ranks to make room uses a pod list taken after the
// record was read: an entry another leader commits after that list is
// not in it, and stays watched.
func TestRestoreGroup_WatchedPruneKeepsRanksCommittedAfterTheList(t *testing.T) {
	c, kc, leader, _ := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	var entries []string
	for i := 0; i < groupWatchedPodsMax; i++ {
		entries = append(entries, fmt.Sprintf("old-%d/engine", i))
	}
	setRecord(t, kc, map[string]string{groupWatchedPodsKey: strings.Join(entries, ",")})
	cmGVR := corev1.SchemeGroupVersion.WithResource("configmaps")
	lists := 0
	kc.PrependReactor("list", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() != metav1.NamespaceAll {
			return false, nil, nil
		}
		// The first list is the room check before the restore; the
		// second, the record update's after it.
		lists++
		if lists < 2 {
			return false, nil, nil
		}
		// Another leader commits its rank after this list: its pod is
		// not in it.
		o, err := kc.Tracker().Get(cmGVR, "nvsnap-system", criuGroupConfigMapName("k1"))
		if err != nil {
			t.Error(err)
			return false, nil, nil
		}
		cm := o.(*corev1.ConfigMap).DeepCopy()
		if !strings.Contains(cm.Data[groupWatchedPodsKey], "late-1/") {
			cm.Data[groupWatchedPodsKey] += ",late-1/engine"
			if err := kc.Tracker().Update(cmGVR, cm, "nvsnap-system"); err != nil {
				t.Error(err)
			}
		}
		return false, nil, nil
	})
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)

	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	w := cm.Data[groupWatchedPodsKey]
	if !strings.Contains(w, "late-1/engine") {
		t.Errorf("a rank committed after the pod list was pruned: %.80q", w)
	}
	if strings.Contains(w, "old-0/") {
		t.Errorf("the gone ranks were not pruned: %.80q", w)
	}
}

// A rank on another node whose agent reports its earlier restore
// unsettled gets no registration, no identity claim, no restore and no
// mark; nor does any rank while that agent cannot be asked, within
// peerAgentAnswerWindow (TestRestoreGroup_UnansweredPeerRefusesAfterTheWindow
// covers what follows). Asked again once the attempt is released.
func TestRestoreGroup_RemoteUnsettledRankGetsNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		ask  func(node string) (bool, error)
	}{
		{"unsettled", func(node string) (bool, error) { return node == "node-kimi-1", nil }},
		{"unreachable", func(node string) (bool, error) {
			if node == "node-kimi-1" {
				return false, errors.New("connection refused")
			}
			return false, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, kc, leader, dyn := kubeGroupRestoreFixture(t)
			ctx := context.Background()
			var asked []string
			savedAsk := remoteRestoreUnsettled
			t.Cleanup(func() { remoteRestoreUnsettled = savedAsk })
			remoteRestoreUnsettled = func(_ context.Context, _ *Agent, node, _ string) (bool, error) {
				asked = append(asked, node)
				return tc.ask(node)
			}
			ran := false
			saved := restoreInstance
			t.Cleanup(func() { restoreInstance = saved })
			restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
				ran = true
				return &GroupRestoreResult{}, nil
			}
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			c.restoreGroup(rctx, leader, "k1", 2)
			if !slices.Contains(asked, "node-kimi-1") {
				t.Fatalf("the follower's node was not asked (asked %v)", asked)
			}
			if ran {
				t.Error("the instance was restored while a remote rank's restore is unsettled")
			}
			for _, n := range []string{"kimi-0", "kimi-1"} {
				if _, err := dyn.Resource(dynamoWorkerMetadata).Namespace("fn").Get(ctx, n, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Errorf("%s: registration written (get err %v)", n, err)
				}
				p, _ := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
				if p.Annotations[webhook.CRIURestoredAnnotation] != "" {
					t.Errorf("%s marked restored", n)
				}
			}
			if _, held := c.attempted.Load("restore/" + string(leader.UID)); held {
				t.Error("the leader's attempt is held: the restore is never tried again")
			}
		})
	}
}

// The agent answers whether its node's marker leaves a pod's restore
// unsettled, and the leader's client reads the answer.
func TestRestoreUnsettledEndpoint(t *testing.T) {
	a := &Agent{log: logrus.New()}
	a.config.CheckpointDir = t.TempDir()
	writeRestoreMarker(t, a, "fn", "kimi-1", "u1")
	router := mux.NewRouter()
	router.Use(pathVarGuard)
	router.HandleFunc("/v1/restore/unsettled/{pod-uid}", a.restoreUnsettledHandler).Methods("GET")
	srv := httptest.NewServer(router)
	defer srv.Close()
	ctx := context.Background()
	for uid, want := range map[string]bool{"u1": true, "u2": false} {
		got, err := getRestoreUnsettled(ctx, srv.Client(), srv.URL, uid)
		if err != nil || got != want {
			t.Errorf("%s: unsettled=%v err=%v, want %v", uid, got, err, want)
		}
	}
	if _, err := getRestoreUnsettled(ctx, srv.Client(), srv.URL, "..%2f..%2fetc"); err == nil {
		t.Error("an invalid UID was answered")
	}
	if _, err := getRestoreUnsettled(ctx, srv.Client(), srv.URL+"/nowhere", "u1"); err == nil {
		t.Error("a missing endpoint read as settled")
	}
}

// The leader's question to a peer agent is a client span whose W3C trace
// context goes out with the request, and the peer logs every answer.
func TestRestoreUnsettledQueryIsTracedAndLogged(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	defer otel.SetTracerProvider(noop.NewTracerProvider())
	prop := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer otel.SetTextMapPropagator(prop)

	logger, hook := logtest.NewNullLogger()
	a := &Agent{log: logger}
	a.config.CheckpointDir = t.TempDir()
	a.config.NodeName = "node-b"
	writeRestoreMarker(t, a, "fn", "kimi-1", "u1")
	var traceparent string
	router := mux.NewRouter()
	router.Use(pathVarGuard)
	router.HandleFunc("/v1/restore/unsettled/{pod-uid}", func(w http.ResponseWriter, r *http.Request) {
		traceparent = r.Header.Get("traceparent")
		a.restoreUnsettledHandler(w, r)
	}).Methods("GET")
	srv := httptest.NewServer(router)
	defer srv.Close()

	if got, err := getRestoreUnsettled(context.Background(), srv.Client(), srv.URL, "u1"); err != nil || !got {
		t.Fatalf("unsettled=%v err=%v", got, err)
	}
	if traceparent == "" {
		t.Error("the peer query carried no traceparent header")
	}
	var span bool
	for _, s := range rec.Ended() {
		if s.Name() == "restore.unsettled_query" && s.SpanKind() == trace.SpanKindClient {
			span = true
		}
	}
	if !span {
		t.Error("no client span for the peer query")
	}
	e := hook.LastEntry()
	if e == nil || e.Data["podUID"] != "u1" || e.Data["node"] != "node-b" || e.Data["result"] != "unsettled" || e.Data["reason"] == nil {
		t.Errorf("handler log = %+v, want podUID, node, result=unsettled and a reason", e)
	}
	hook.Reset()
	if _, err := getRestoreUnsettled(context.Background(), srv.Client(), srv.URL, "u2"); err != nil {
		t.Fatal(err)
	}
	if e := hook.LastEntry(); e == nil || e.Data["result"] != "settled" {
		t.Errorf("handler log for a settled pod = %+v", e)
	}
}

// A replica restored from a record, running steadily for over a week with
// no new restore or capture, keeps its watch: idle retirement keeps a
// record that names a live pod.
func TestRev4171b_IdleRetirementDropsWatchedRanks(t *testing.T) {
	c, kc, isWatched := rev4171Restored(t)
	if !isWatched("") {
		t.Fatal("not watched after restore")
	}
	ctx := context.Background()
	recs, err := kc.CoreV1().ConfigMaps("nvsnap-system").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c.a.retireIdleRecords(ctx, recs.Items, time.Now().Add(idleRecordAge+time.Hour))
	if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{}); err == nil {
		t.Log("record kept")
	} else {
		t.Logf("record retired: %v", err)
	}
	if !isWatched("") {
		t.Error("idle retirement removed the record while its restored follower still runs: the follower is no longer watched")
	}
}

// A record full of running ranks: the restore runs whole, then the
// instance is ended and the failure counts as a stall against the capture.
func TestRev4171c_FullCapCountsAsStall(t *testing.T) {
	c, kc, leader, _ := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	var entries []string
	for i := 0; i < groupWatchedPodsMax; i++ {
		uid := fmt.Sprintf("old-%d", i)
		entries = append(entries, uid+"/engine")
		if _, err := kc.CoreV1().Pods("other").Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: uid, Namespace: "other", UID: types.UID(uid)}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	setRecord(t, kc, map[string]string{groupWatchedPodsKey: strings.Join(entries, ",")})
	ran := false
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		ran = true
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	t.Logf("restore ran=%v stalls=%q lastStall=%.80q", ran, cm.Data["stalls"], cm.Data["lastStall"])
	if ran {
		t.Error("the full record was found only after the restore ran: a whole GPU restore is wasted")
	}
	if cm.Data["stalls"] != "" {
		t.Errorf("a full watch list counted as a stall against the capture (stalls=%s); %d of these retire it", cm.Data["stalls"], criuGroupMaxStalls)
	}
	if !recordUsable(cm.Data) || cm.Data[groupNodeRefusalsKey] != "1" {
		t.Errorf("state=%q usable=%v nodeRefusals=%q: want the capture usable and the refusal counted as one", cm.Data["state"], recordUsable(cm.Data), cm.Data[groupNodeRefusalsKey])
	}
	if f, _ := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); f != nil && f.Annotations[webhook.CRIURestoredAnnotation] != "" {
		t.Error("a rank was marked restored")
	}
}

// Every record delete (idle, disk) goes through retireRecord: a record
// whose watched or restored ranks name a pod that still exists is kept,
// and one whose ranks are all gone is retired.
func TestRetireRecord_KeepsARecordNamingALivePod(t *testing.T) {
	kc := k8sfake.NewSimpleClientset()
	a := &Agent{kubeClient: kc, log: logrus.New()}
	ctx := context.Background()
	if _, err := kc.CoreV1().Pods("fn").Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "w", Namespace: "fn", UID: "live-1"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		key  string
		data map[string]string
		kept bool
	}{
		{"watched", map[string]string{"state": criuGroupStateComplete, groupWatchedPodsKey: "gone-1/engine,live-1/engine"}, true},
		{"restored", map[string]string{"state": criuGroupStateComplete, groupRestoredPodsKey: "live-1/engine"}, true},
		{"gone", map[string]string{"state": criuGroupStateComplete, groupWatchedPodsKey: "gone-1/engine", groupRestoredPodsKey: "gone-2/engine"}, false},
	} {
		cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
			Name: criuGroupConfigMapName(tc.key), Namespace: "nvsnap-system"}, Data: tc.data}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for _, reason := range []string{retireDisk, retireIdle} {
			if got := a.retireRecord(ctx, cm, reason, nil); got == tc.kept {
				t.Errorf("%s/%s: retired=%v, want kept=%v", tc.key, reason, got, tc.kept)
			}
			if !tc.kept {
				break // retired once
			}
		}
		_, gerr := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, cm.Name, metav1.GetOptions{})
		if tc.kept != (gerr == nil) {
			t.Errorf("%s: record present=%v, want %v", tc.key, gerr == nil, tc.kept)
		}
	}
}

// A rank's node whose agent cannot be asked (unreachable, or an older
// agent without the endpoint: 404) holds the group restore only for
// peerAgentAnswerWindow, about an agent restart. Past it the restore is
// refused: the pods go and start again, counted as a node refusal, not a
// stall, and nothing is restored, routed or marked.
func TestRestoreGroup_UnansweredPeerRefusesAfterTheWindow(t *testing.T) {
	old := httptest.NewServer(mux.NewRouter()) // an agent without the endpoint
	defer old.Close()
	for _, tc := range []struct {
		name string
		ask  func(ctx context.Context, uid string) (bool, error)
	}{
		{"unreachable", func(context.Context, string) (bool, error) { return false, errors.New("connection refused") }},
		{"404", func(ctx context.Context, uid string) (bool, error) {
			return getRestoreUnsettled(ctx, old.Client(), old.URL, uid)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, kc, leader, dyn := kubeGroupRestoreFixture(t)
			ctx := context.Background()
			savedAsk, savedWindow := remoteRestoreUnsettled, peerAgentAnswerWindow
			t.Cleanup(func() { remoteRestoreUnsettled, peerAgentAnswerWindow = savedAsk, savedWindow })
			remoteRestoreUnsettled = func(ctx context.Context, _ *Agent, node, uid string) (bool, error) {
				if node == "node-kimi-1" {
					return tc.ask(ctx, uid)
				}
				return false, nil
			}
			ran := false
			saved := restoreInstance
			t.Cleanup(func() { restoreInstance = saved })
			restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
				ran = true
				return &GroupRestoreResult{}, nil
			}
			rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()

			// Within the window: held, tried again later.
			c.restoreGroup(rctx, leader, "k1", 2)
			if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); err != nil {
				t.Fatalf("within the window the rank was ended: %v", err)
			}
			// Past it: refused.
			peerAgentAnswerWindow = 0
			c.restoreGroup(rctx, leader, "k1", 2)
			if ran {
				t.Error("the instance was restored though a rank's node never answered")
			}
			for _, n := range []string{"kimi-0", "kimi-1"} {
				if _, err := dyn.Resource(dynamoWorkerMetadata).Namespace("fn").Get(ctx, n, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
					t.Errorf("%s: registration written (get err %v)", n, err)
				}
			}
			if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Errorf("past the window the instance was not refused: the rank's placeholder is still there (%v)", err)
			}
			cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
			if cm.Data["stalls"] != "" || cm.Data[groupNodeRefusalsKey] != "1" || !recordUsable(cm.Data) {
				t.Errorf("stalls=%q nodeRefusals=%q usable=%v: want one node refusal, no stall, the capture kept", cm.Data["stalls"], cm.Data[groupNodeRefusalsKey], recordUsable(cm.Data))
			}
		})
	}
}

// One reaper pass lists the pods once, however many records it tries to
// retire; a record kept for a live rank is marked in use, so later passes
// do not list for it again until it is idle again.
func TestReaperPass_OnePodListForAllRecords(t *testing.T) {
	now := time.Now()
	old := now.Add(-30 * 24 * time.Hour).Format(time.RFC3339)
	var objs []runtime.Object
	for i := 0; i < 6; i++ {
		watched := fmt.Sprintf("gone-%d/engine", i)
		if i%2 == 0 {
			watched += ",live-1/engine"
		}
		objs = append(objs, diskTestRecord(fmt.Sprintf("k%d", i), map[string]string{"state": criuGroupStateComplete, "startedAt": old, groupWatchedPodsKey: watched}))
	}
	objs = append(objs, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "w", Namespace: "fn", UID: "live-1"}})
	kc := k8sfake.NewSimpleClientset(objs...)
	lists := 0
	kc.PrependReactor("list", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		if act.GetNamespace() == metav1.NamespaceAll && act.(k8stesting.ListAction).GetListRestrictions().Fields.Empty() {
			lists++
		}
		return false, nil, nil
	})
	a := &Agent{kubeClient: kc, log: logrus.New(), config: Config{NodeName: "n1", CheckpointDir: t.TempDir()}}
	a.reapCheckpoints(context.Background(), nil, now)
	if lists != 1 {
		t.Errorf("one pass listed the cluster's pods %d times, want once", lists)
	}
	if got := recordKeys(t, a); len(got) != 3 {
		t.Errorf("kept %v, want the three records naming the live rank", got)
	}
	lists = 0
	a.reapCheckpoints(context.Background(), nil, now.Add(time.Hour))
	if lists != 0 {
		t.Errorf("the next pass listed the pods %d times for records kept as in use", lists)
	}
}

// A rank's unfinished-restore marker that outlives recovery ends the
// instance without counting against the capture: a node refusal, never a
// stall.
func TestRestoreGroup_ExpiredUnsettledMarkerIsNotAStall(t *testing.T) {
	c, kc, leader, _ := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	f, _ := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
	writeRestoreMarker(t, c.a, "fn", "kimi-1", f.UID)
	c.attempted.Store(unsettledKey(f.UID), time.Now().Add(-recoverRetry.total-time.Minute))
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		t.Error("restored with an expired unsettled marker")
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if cm.Data["stalls"] != "" || cm.Data[groupNodeRefusalsKey] != "1" || !recordUsable(cm.Data) {
		t.Errorf("stalls=%q nodeRefusals=%q usable=%v: want a node refusal, no stall", cm.Data["stalls"], cm.Data[groupNodeRefusalsKey], recordUsable(cm.Data))
	}
}

// The retirement pass reads the records, then another leader adds a
// watched rank; the pass keeps the record and marks it in use. The mark
// must not drop the watched entry written after the read.
func TestRetireRecord_LiveAtMarkKeepsALaterWrite(t *testing.T) {
	c, kc, isWatched := rev4171Restored(t)
	ctx := context.Background()
	gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
	kc.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		obj := a.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
		cur, err := kc.Tracker().Get(gvr, obj.Namespace, obj.Name)
		if err != nil {
			return true, nil, err
		}
		have := cur.(*corev1.ConfigMap).ResourceVersion
		if obj.ResourceVersion != "" && obj.ResourceVersion != have {
			return true, nil, apierrors.NewConflict(gvr.GroupResource(), obj.Name, fmt.Errorf("rv %s != %s", obj.ResourceVersion, have))
		}
		n, _ := strconv.Atoi(have)
		obj.ResourceVersion = strconv.Itoa(n + 1)
		return true, obj, kc.Tracker().Update(gvr, obj, obj.Namespace)
	})
	if err := c.updateGroupRecord(ctx, "k1", func(d map[string]string) bool { d["rvseed"] = "1"; return true }); err != nil {
		t.Fatal(err)
	}
	recs, err := kc.CoreV1().ConfigMaps("nvsnap-system").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if uerr := c.updateGroupRecord(ctx, "k1", func(d map[string]string) bool {
		ch, _ := recordWatched(d, []string{"late-uid/engine"}, nil)
		return ch
	}); uerr != nil {
		t.Fatal(uerr)
	}
	c.a.retireIdleRecords(withLivePods(ctx), recs.Items, time.Now().Add(idleRecordAge+time.Hour))
	cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("record gone: %v", err)
	}
	if !strings.Contains(cm.Data[groupWatchedPodsKey], "late-uid/engine") {
		t.Errorf("the liveAt mark dropped a watched entry written after the pass read the record: %q", cm.Data[groupWatchedPodsKey])
	}
	if cm.Data[groupLiveAtKey] != "" {
		t.Errorf("a mark from a stale read was written (liveAt=%q)", cm.Data[groupLiveAtKey])
	}
	if !isWatched("") {
		t.Error("follower unwatched")
	}
	// Second pass with a fresh read: the mark lands, and the record is not
	// a candidate again for idleRecordAge.
	recs, _ = kc.CoreV1().ConfigMaps("nvsnap-system").List(ctx, metav1.ListOptions{})
	c.a.retireIdleRecords(withLivePods(ctx), recs.Items, time.Now().Add(idleRecordAge+time.Hour))
	cm, _ = kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if cm.Data[groupLiveAtKey] == "" || !strings.Contains(cm.Data[groupWatchedPodsKey], "late-uid/engine") {
		t.Errorf("a fresh pass did not mark the record in use, or dropped an entry: liveAt=%q watched=%q", cm.Data[groupLiveAtKey], cm.Data[groupWatchedPodsKey])
	}
}

// replaceRanks deletes the named pods of namespace fn and creates
// same-named replacements with new UIDs (prefix+name), as a rollout does:
// the replacements are placeholders not yet restored.
func replaceRanks(t *testing.T, kc *k8sfake.Clientset, prefix string, names ...string) map[string]types.UID {
	t.Helper()
	ctx := context.Background()
	uids := map[string]types.UID{}
	for _, n := range names {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := kc.CoreV1().Pods("fn").Delete(ctx, n, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		b := p.DeepCopy()
		b.UID, b.ResourceVersion = types.UID(prefix+n), ""
		delete(b.Annotations, webhook.CRIURestoredAnnotation)
		if _, err := kc.CoreV1().Pods("fn").Create(ctx, b, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		uids[n] = b.UID
	}
	return uids
}

// Review pass 15 (P1): cohort A's leader holds the restore for an
// unanswered peer. During its final peer question a rollout replaces both
// same-named ranks (cohort B). The question times out and A's restore is
// refused. A no longer owns the instance: its failure deletes only the
// pods it targeted (by UID), never B's, and B restores and is routed once
// its ranks are ready.
func TestRestoreGroup_PeerTimeoutSparesReplacedRanks(t *testing.T) {
	c, kc, leader, dyn := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	savedAsk, savedWindow := remoteRestoreUnsettled, peerAgentAnswerWindow
	t.Cleanup(func() { remoteRestoreUnsettled, peerAgentAnswerWindow = savedAsk, savedWindow })
	peerAgentAnswerWindow = 0 // the three minutes have run out
	var b map[string]types.UID
	remoteRestoreUnsettled = func(ctx context.Context, _ *Agent, node, uid string) (bool, error) {
		if node == "node-kimi-1" && b == nil {
			// The final GET: the rollout replaces both ranks meanwhile.
			b = replaceRanks(t, kc, "b-", "kimi-0", "kimi-1")
			return false, errors.New("context deadline exceeded")
		}
		return false, nil
	}
	ran := 0
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(_ *Agent, _ context.Context, req GroupRestoreRequest, _ *logrus.Entry) (*GroupRestoreResult, error) {
		ran++
		for _, m := range req.Members {
			if !strings.HasPrefix(m.PlaceholderUID, "b-") {
				t.Errorf("B's restore targets %s/%s, not a B pod", m.PlaceholderPodName, m.PlaceholderUID)
			}
		}
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	if b == nil {
		t.Fatal("A's restore never asked the peer")
	}
	if ran != 0 {
		t.Fatal("A's restore ran though its peer never answered")
	}
	for n, uid := range b {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		if err != nil || p.UID != uid {
			t.Fatalf("%s: B's pod %s was deleted by A's failure (get err %v)", n, uid, err)
		}
	}
	// B, once ready, restores and is routed.
	remoteRestoreUnsettled = func(context.Context, *Agent, string, string) (bool, error) { return false, nil }
	bLeader, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	c.restoreGroup(rctx, bLeader, "k1", 2)
	if ran != 1 {
		t.Fatalf("B's restore ran %d times, want once", ran)
	}
	for n, uid := range b {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		if err != nil || p.UID != uid || p.Annotations[webhook.CRIURestoredAnnotation] == "" {
			t.Errorf("%s: B's pod not restored and marked (err %v)", n, err)
		}
	}
	if _, err := dyn.Resource(dynamoWorkerMetadata).Namespace("fn").Get(ctx, "kimi-0", metav1.GetOptions{}); err != nil {
		t.Errorf("B's leader is not routed: %v", err)
	}
}

// uidDeleteKube rejects a pod delete whose UID precondition names another
// pod than the one under that name, as the API server does.
func uidDeleteKube(kc *k8sfake.Clientset) {
	kc.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		d := action.(k8stesting.DeleteAction)
		pc := d.GetDeleteOptions().Preconditions
		if pc == nil || pc.UID == nil {
			return false, nil, nil
		}
		o, err := kc.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), d.GetNamespace(), d.GetName())
		if err != nil {
			return false, nil, nil
		}
		if o.(*corev1.Pod).UID != *pc.UID {
			return true, nil, apierrors.NewConflict(corev1.Resource("pods"), d.GetName(), errors.New("Precondition failed: UID"))
		}
		return false, nil, nil
	})
}

// The same class before the ranks are chosen: cohort A's leader waits for
// its placeholders, and a rollout replaces both ranks meanwhile. A's wait
// runs out; its leader is gone, so the instance is B's and A's end
// deletes nothing.
func TestRestoreGroup_PlaceholderWaitSparesReplacedRanks(t *testing.T) {
	c, kc, leader, _ := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	f, _ := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
	f.Status.Phase, f.Status.ContainerStatuses = corev1.PodPending, nil // A's follower is not running yet
	if _, err := kc.CoreV1().Pods("fn").Update(ctx, f, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	savedWait, savedPoll := groupPlaceholderWait, groupPlaceholderPoll
	t.Cleanup(func() { groupPlaceholderWait, groupPlaceholderPoll = savedWait, savedPoll })
	groupPlaceholderWait, groupPlaceholderPoll = 30*time.Millisecond, 5*time.Millisecond
	gvr := corev1.SchemeGroupVersion.WithResource("pods")
	b := map[string]types.UID{}
	kc.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		if len(b) > 0 {
			return false, nil, nil
		}
		// The rollout, through the tracker (a reactor holds the client).
		for _, n := range []string{"kimi-0", "kimi-1"} {
			o, err := kc.Tracker().Get(gvr, "fn", n)
			if err != nil {
				t.Fatal(err)
			}
			p := o.(*corev1.Pod).DeepCopy()
			if err := kc.Tracker().Delete(gvr, "fn", n); err != nil {
				t.Fatal(err)
			}
			p.UID, p.ResourceVersion = types.UID("b-"+n), ""
			if err := kc.Tracker().Add(p); err != nil {
				t.Fatal(err)
			}
			b[n] = p.UID
		}
		return false, nil, nil
	})
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		t.Error("A restored an instance whose leader is gone")
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	if len(b) == 0 {
		t.Fatal("A never listed the pods")
	}
	for n, uid := range b {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		if err != nil || p.UID != uid {
			t.Errorf("%s: B's pod %s was deleted by A's failed wait (get err %v)", n, uid, err)
		}
	}
}

// A restored group's rank whose engine dies ends the ranks the group's
// restore made, and only those: a rank a rollout has replaced meanwhile
// is a new placeholder, its own restore's.
func TestFailRestored_SparesAReplacedRank(t *testing.T) {
	c, kc, _ := rev4171Restored(t)
	ctx := context.Background()
	b := replaceRanks(t, kc, "b-", "kimi-1")
	r0, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ref, ok, err := c.restoredBy(ctx, r0)
	if err != nil || !ok {
		t.Fatalf("rank 0 is not watched (%v)", err)
	}
	c.failRestored(ctx, r0, ref, errors.New("the restored engine is gone"))
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the dead rank was not ended (%v)", err)
	}
	if p, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); err != nil || p.UID != b["kimi-1"] {
		t.Errorf("the replacement rank %s was deleted with the dead instance (get err %v)", b["kimi-1"], err)
	}
}

// An address collision replaces only this restore's ranks, by UID: a
// rank a rollout replaced under the same name since is not deleted, and
// its companion slot claim is not released.
func TestReplaceColliding_SparesAReplacedRank(t *testing.T) {
	c, kc, leader := groupFixture(t)
	uidDeleteKube(kc)
	ctx := context.Background()
	fe := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "frontend-a", Namespace: "fn", UID: "u-fe", Annotations: map[string]string{
		webhook.CRIUGroupAnnotation: "k1", webhook.CRIUGroupCompanionAnnotation: "true", webhook.CRIUGroupOrdinalAnnotation: "4"}}}
	if _, err := kc.CoreV1().Pods("fn").Create(ctx, fe, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1", "frontend-a")
	b := replaceRanks(t, kc, "b-", "kimi-1", "frontend-a")
	// B's companion holds its slot.
	setRecord(t, kc, map[string]string{claimKey("fn", 4): time.Now().UTC().Format(time.RFC3339Nano)})
	c.replaceColliding(ctx, leader, "k1", ranks, &addressCollision{Pods: []string{"fn/kimi-1", "fn/frontend-a"}}, logrus.NewEntry(logrus.New()))
	for _, n := range []string{"kimi-1", "frontend-a"} {
		if p, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{}); err != nil || p.UID != b[n] {
			t.Errorf("the replacement %s was deleted for A's collision (get err %v)", b[n], err)
		}
	}
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if _, held := cm.Data[claimKey("fn", 4)]; !held {
		t.Error("the replacement companion's slot claim was released for A's collision")
	}
}

// A rolling update replaces the highest rank first: during A's final peer
// question only the follower is replaced. A's leader is still there, so
// A's failure ends it, and only it: the replacement follower is not one
// of the ranks A chose.
func TestRestoreGroup_PeerTimeoutSparesAReplacedFollower(t *testing.T) {
	c, kc, leader, _ := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	savedAsk, savedWindow := remoteRestoreUnsettled, peerAgentAnswerWindow
	t.Cleanup(func() { remoteRestoreUnsettled, peerAgentAnswerWindow = savedAsk, savedWindow })
	peerAgentAnswerWindow = 0
	var b map[string]types.UID
	remoteRestoreUnsettled = func(ctx context.Context, _ *Agent, node, uid string) (bool, error) {
		if node == "node-kimi-1" && b == nil {
			b = replaceRanks(t, kc, "b-", "kimi-1")
			return false, errors.New("context deadline exceeded")
		}
		return false, nil
	}
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		t.Error("A's restore ran though its peer never answered")
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	if b == nil {
		t.Fatal("A's restore never asked the peer")
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("A's own leader was not ended (%v)", err)
	}
	if p, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); err != nil || p.UID != b["kimi-1"] {
		t.Errorf("the replacement follower %s was deleted by A's failure (get err %v)", b["kimi-1"], err)
	}
}
