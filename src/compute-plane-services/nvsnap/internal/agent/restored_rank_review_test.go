package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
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
