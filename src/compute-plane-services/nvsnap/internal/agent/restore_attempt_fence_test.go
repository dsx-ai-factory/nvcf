package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// startAttempt records on group record k1, as the restore of leader's
// instance does when it starts, that leader (by UID) drives it: written
// straight to the record, as another node's agent would.
func startAttempt(t *testing.T, kc *k8sfake.Clientset, leader *corev1.Pod) {
	t.Helper()
	sum := sha256.Sum256([]byte(leader.Namespace + "\x00" + instanceIdentity(leader)))
	k := "attempt." + hex.EncodeToString(sum[:8])
	gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
	o, err := kc.Tracker().Get(gvr, "nvsnap-system", criuGroupConfigMapName("k1"))
	if err != nil {
		t.Fatal(err)
	}
	cm := o.(*corev1.ConfigMap).DeepCopy()
	cm.Data[k] = leader.Namespace + "/" + string(leader.UID) + "@" + time.Now().UTC().Format(time.RFC3339)
	if err := kc.Tracker().Update(gvr, cm, "nvsnap-system"); err != nil {
		t.Fatal(err)
	}
}

func groupData(t *testing.T, kc *k8sfake.Clientset) map[string]string {
	t.Helper()
	cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(context.Background(), criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return cm.Data
}

// Review probe (2dde18031): a restored engine dies while its pod is being
// deleted. Its restore is still the instance's current one: the failure is
// recorded (or its checkpoint blocked), and the restore's live rank ends.
func TestFailRestored_TerminatingDeadPodStillRecordsAndEndsTheRestore(t *testing.T) {
	c, kc, _ := rev4171Restored(t)
	ctx := context.Background()
	r0, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ref, ok, err := c.restoredBy(ctx, r0)
	if err != nil || !ok {
		t.Fatalf("not watched (%v)", err)
	}
	before := groupData(t, kc)
	now := metav1.Now()
	r0.DeletionTimestamp = &now
	if _, err := kc.CoreV1().Pods("fn").Update(ctx, r0, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.failRestored(ctx, r0, ref, errors.New("the restored engine is gone: container engine restarted after the restore"))
	after := groupData(t, kc)
	blocked := c.Blocked(ctx, after["checkpoint.0"]) || c.Blocked(ctx, after["checkpoint.1"])
	if !blocked && after[groupRestoreFailuresKey] == before[groupRestoreFailuresKey] && after["state"] == before["state"] {
		t.Error("a restored engine that died recorded nothing because its pod was terminating")
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the dead restore's live follower keeps running (%v)", err)
	}
}

// Review probe (2dde18031), as it happens: the rollout deletes the leader
// and its replacement's restore starts while this restore counts the
// collision. The superseded restore counts nothing and replaces nothing.
func TestReplaceColliding_SupersededAfterTheRead(t *testing.T) {
	c, kc, leader := groupFixture(t)
	uidDeleteKube(kc)
	ctx := context.Background()
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
	gvr := corev1.SchemeGroupVersion.WithResource("pods")
	fired := false
	kc.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if !fired && a.(k8stesting.GetAction).GetName() == criuGroupConfigMapName("k1") {
			fired = true
			_ = kc.Tracker().Delete(gvr, "fn", "kimi-0")
			b := leader.DeepCopy()
			b.UID, b.ResourceVersion = "b-kimi-0", ""
			_ = kc.Tracker().Add(b)
			startAttempt(t, kc, b)
		}
		return false, nil, nil
	})
	c.replaceColliding(ctx, leader, "k1", ranks, &addressCollision{Pods: []string{"fn/kimi-1"}}, logrus.NewEntry(logrus.New()))
	if !fired {
		t.Fatal("the record was never read")
	}
	if d := groupData(t, kc); d["replacements"] != "" {
		t.Errorf("replacements=%q: a superseded restore counted a replacement", d["replacements"])
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); err != nil {
		t.Errorf("a superseded restore replaced a rank (%v)", err)
	}
}

// Every write a restore's end makes is fenced on the instance's current
// attempt: a superseded restore writes nothing; the current one writes.
func TestEndGroup_WritesOnlyForTheCurrentAttempt(t *testing.T) {
	type check func(t *testing.T, c *criuAutoRestorer, kc *k8sfake.Clientset, wrote bool)
	for _, tc := range []struct {
		name          string
		restoreFailed bool
		cause         error
		record        map[string]string
		check         check
	}{
		{"not run: a stall", false, errors.New("registrations: boom"), nil,
			func(t *testing.T, _ *criuAutoRestorer, kc *k8sfake.Clientset, wrote bool) {
				if got := groupData(t, kc)["stalls"] != ""; got != wrote {
					t.Errorf("stall counted=%v, want %v", got, wrote)
				}
			}},
		{"failed: checkpoints blocked", true, &groupRestoreFailure{err: errors.New("criu restore: exit status 1")}, map[string]string{"state": criuGroupStateVerifying, "sourceNamespace": "fn"},
			func(t *testing.T, c *criuAutoRestorer, kc *k8sfake.Clientset, wrote bool) {
				ctx := context.Background()
				if got := c.Blocked(ctx, "c0") && c.Blocked(ctx, "c1"); got != wrote {
					t.Errorf("checkpoints blocked=%v, want %v", got, wrote)
				}
				if got := groupData(t, kc)["state"] == criuGroupStateRestoreFailed; got != wrote {
					t.Errorf("capture ended=%v, want %v", got, wrote)
				}
			}},
		{"failed on a faulty GPU: counted apart", true, &gpuFaultError{Faults: []gpuFault{{}}, cause: errors.New("init")}, nil,
			func(t *testing.T, _ *criuAutoRestorer, kc *k8sfake.Clientset, wrote bool) {
				if got := groupData(t, kc)[groupGPUFaultsKey] != ""; got != wrote {
					t.Errorf("GPU fault counted=%v, want %v", got, wrote)
				}
			}},
	} {
		for _, superseded := range []bool{true, false} {
			t.Run(tc.name+map[bool]string{true: "/superseded", false: "/current"}[superseded], func(t *testing.T) {
				c, kc, leader := groupFixture(t)
				uidDeleteKube(kc)
				ctx := context.Background()
				if tc.record != nil {
					setRecord(t, kc, tc.record)
				}
				startAttempt(t, kc, leader)
				ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
				if superseded {
					b := replaceRanks(t, kc, "kimi-0", "kimi-1")
					bl, _ := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{})
					startAttempt(t, kc, bl)
					defer func() {
						for n, uid := range b {
							if p, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{}); err != nil || p.UID != uid {
								t.Errorf("%s: the current attempt's pod was deleted (%v)", n, err)
							}
						}
					}()
				}
				c.failRanks(ctx, leader, "k1", ranks, tc.restoreFailed, tc.cause, logrus.NewEntry(logrus.New()))
				tc.check(t, c, kc, !superseded)
			})
		}
	}
}

// The restored-pod watch's end is fenced the same way: a restore of the
// instance started since (its ranks replaced) makes the dead restore's end
// write nothing and delete nothing.
func TestFailRestored_SupersededWritesNothing(t *testing.T) {
	c, kc, _ := rev4171Restored(t)
	ctx := context.Background()
	r0, _ := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{})
	ref, ok, err := c.restoredBy(ctx, r0)
	if err != nil || !ok {
		t.Fatalf("not watched (%v)", err)
	}
	before := groupData(t, kc)
	b := r0.DeepCopy()
	b.Name, b.UID, b.ResourceVersion = "kimi-0b", "b-kimi-0", ""
	if _, err := kc.CoreV1().Pods("fn").Create(ctx, b, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	startAttempt(t, kc, b)
	c.failRestored(ctx, r0, ref, errors.New("the restored engine is gone"))
	after := groupData(t, kc)
	if after[groupRestoreFailuresKey] != before[groupRestoreFailuresKey] || after["state"] != before["state"] ||
		c.Blocked(ctx, after["checkpoint.0"]) || c.Blocked(ctx, after["checkpoint.1"]) {
		t.Errorf("a superseded restore's end wrote: %v -> %v", before, after)
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); err != nil {
		t.Errorf("a superseded restore's end deleted a rank (%v)", err)
	}
}

// A collision of the current attempt is counted and replaces the rank.
func TestReplaceColliding_CurrentAttemptCounts(t *testing.T) {
	c, kc, leader := groupFixture(t)
	uidDeleteKube(kc)
	ctx := context.Background()
	startAttempt(t, kc, leader)
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
	c.replaceColliding(ctx, leader, "k1", ranks, &addressCollision{Pods: []string{"fn/kimi-1"}}, logrus.NewEntry(logrus.New()))
	if d := groupData(t, kc); d["replacements"] != "1" {
		t.Errorf("replacements=%q, want 1", d["replacements"])
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the colliding rank was not replaced (%v)", err)
	}
}

// A collision whose record cannot be read counts nothing and replaces
// nothing; the leader's next event drives the restore again.
func TestReplaceColliding_UnreadableRecordRetries(t *testing.T) {
	c, kc, leader := groupFixture(t)
	ctx := context.Background()
	saved := groupRecordRetry
	t.Cleanup(func() { groupRecordRetry = saved })
	groupRecordRetry.first, groupRecordRetry.most, groupRecordRetry.total = time.Millisecond, time.Millisecond, 50*time.Millisecond
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
	kc.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.GetAction).GetName() == criuGroupConfigMapName("k1") {
			return true, nil, apierrors.NewServiceUnavailable("etcd leader change")
		}
		return false, nil, nil
	})
	c.attempted.Store("restore/"+string(leader.UID), struct{}{})
	c.replaceColliding(ctx, leader, "k1", ranks, &addressCollision{Pods: []string{"fn/kimi-1"}}, logrus.NewEntry(logrus.New()))
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); err != nil {
		t.Errorf("a rank was replaced with the record unread (%v)", err)
	}
	if _, held := c.attempted.Load("restore/" + string(leader.UID)); held {
		t.Error("the attempt was not released for the leader's next event")
	}
}

// A new restore of an instance takes it over from a leader that is gone,
// and waits while another live leader drives it.
func TestBeginAttempt(t *testing.T) {
	c, kc, leader := groupFixture(t)
	ctx := context.Background()
	other := leader.DeepCopy()
	other.Name, other.UID, other.ResourceVersion = "kimi-0x", "x-kimi-0", ""
	if _, err := kc.CoreV1().Pods("fn").Create(ctx, other, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	startAttempt(t, kc, other)
	c.attempted.Store("restore/"+string(leader.UID), struct{}{})
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	if _, held := c.attempted.Load("restore/" + string(leader.UID)); held {
		t.Error("a restore held by another live leader did not release its attempt to retry")
	}
	if err := kc.CoreV1().Pods("fn").Delete(ctx, "kimi-0x", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if ok, err := c.beginAttempt(ctx, "k1", leader); err != nil || !ok {
		t.Errorf("beginAttempt = %v, %v over a gone leader; want taken over", ok, err)
	}
}

// The shared-companions check after the ranks are chosen ends only those
// ranks: a placeholder of the instance that is not among them (one admitted
// while the restore asked its peers) is left to its own restore.
func TestRestoreGroup_SharedRefusalAfterTheRanksEndsOnlyThem(t *testing.T) {
	c, kc, leader, _ := kubeGroupRestoreFixture(t)
	uidDeleteKube(kc)
	ctx := context.Background()
	savedAsk := remoteRestoreUnsettled
	t.Cleanup(func() { remoteRestoreUnsettled = savedAsk })
	added := false
	remoteRestoreUnsettled = func(ctx context.Context, _ *Agent, _, _ string) (bool, error) {
		if added {
			return false, nil
		}
		added = true
		// The capture had companions; a decode worker of another
		// controller now runs beside them.
		setRecord(t, kc, map[string]string{"companion.0": "true"})
		decode := dynamoWorker("decode-0", "sts-decode")
		decode.Status.Phase = corev1.PodRunning
		if _, err := kc.CoreV1().Pods("fn").Create(ctx, &decode, metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
		f, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
		if err != nil {
			t.Error(err)
			return false, nil
		}
		x := f.DeepCopy()
		x.Name, x.UID, x.ResourceVersion = "kimi-x", "x-kimi", ""
		delete(x.Annotations, webhook.CRIUGroupOrdinalAnnotation)
		if _, err := kc.CoreV1().Pods("fn").Create(ctx, x, metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
		return false, nil
	}
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		t.Error("restored beside another worker sharing the companions")
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	if !added {
		t.Fatal("the peers were never asked")
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the refused leader was not ended (%v)", err)
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-x", metav1.GetOptions{}); err != nil {
		t.Errorf("a placeholder not among the ranks was deleted (%v)", err)
	}
}

// A restore whose attempt cannot be recorded when it starts (the record
// cannot be written) does nothing and lets the leader's next event drive
// it again.
func TestRestoreGroup_UnreadableAttemptRetries(t *testing.T) {
	c, kc, leader := groupFixture(t)
	ctx := context.Background()
	saved := groupRecordRetry
	t.Cleanup(func() { groupRecordRetry = saved })
	groupRecordRetry.first, groupRecordRetry.most, groupRecordRetry.total = time.Millisecond, time.Millisecond, 50*time.Millisecond
	kc.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.UpdateAction).GetObject().(metav1.Object).GetName() == criuGroupConfigMapName("k1") {
			return true, nil, apierrors.NewServiceUnavailable("etcd leader change")
		}
		return false, nil, nil
	})
	c.attempted.Store("restore/"+string(leader.UID), struct{}{})
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	if rctx.Err() != nil {
		t.Error("the restore waited instead of returning")
	}
	if _, held := c.attempted.Load("restore/" + string(leader.UID)); held {
		t.Error("the attempt was not released for the leader's next event")
	}
	for _, n := range []string{"kimi-0", "kimi-1"} {
		if _, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{}); err != nil {
			t.Errorf("%s deleted with the record unread (%v)", n, err)
		}
	}
}

// A restore's end whose record cannot be written, or whose tenant scope
// cannot be read, does not know whether it is still the instance's
// current attempt: it records and blocks nothing and releases the attempt.
// A restore that chose its ranks still ends them, each by its UID; one
// that did not ends nothing.
func TestEndGroup_UnknownCurrencyRecordsNothing(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fail  func(kc *k8sfake.Clientset)
		ranks bool
	}{
		{"record unwritable, ranks chosen", failRecordUpdate, true},
		{"record unwritable, ranks not chosen", failRecordUpdate, false},
		{"tenant scope unreadable, ranks chosen", failNamespaceRead, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, kc, leader := groupFixture(t)
			ctx := context.Background()
			saved := groupRecordRetry
			t.Cleanup(func() { groupRecordRetry = saved })
			groupRecordRetry.first, groupRecordRetry.most, groupRecordRetry.total = time.Millisecond, time.Millisecond, 50*time.Millisecond
			setRecord(t, kc, map[string]string{"state": criuGroupStateVerifying, "sourceNamespace": "fn"})
			ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
			tc.fail(kc)
			c.attempted.Store("restore/"+string(leader.UID), struct{}{})
			cause := &groupRestoreFailure{err: errors.New("criu restore: exit status 1")}
			if tc.ranks {
				c.failRanks(ctx, leader, "k1", ranks, true, cause, logrus.NewEntry(logrus.New()))
			} else {
				c.failGroup(ctx, leader, "k1", true, cause, logrus.NewEntry(logrus.New()))
			}
			if c.Blocked(ctx, "c0") || c.Blocked(ctx, "c1") {
				t.Error("checkpoints blocked without knowing the attempt is current")
			}
			if d := groupData(t, kc); d["state"] != criuGroupStateVerifying {
				t.Errorf("state=%q: recorded without knowing the attempt is current", d["state"])
			}
			for _, n := range []string{"kimi-0", "kimi-1"} {
				_, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
				if tc.ranks && !apierrors.IsNotFound(err) {
					t.Errorf("%s: the restore's own rank was not ended (%v)", n, err)
				}
				if !tc.ranks && err != nil {
					t.Errorf("%s: deleted by a restore that had not chosen its ranks (%v)", n, err)
				}
			}
			if _, held := c.attempted.Load("restore/" + string(leader.UID)); held {
				t.Error("the attempt was not released for the leader's next event")
			}
		})
	}
}

func failRecordUpdate(kc *k8sfake.Clientset) {
	kc.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.UpdateAction).GetObject().(metav1.Object).GetName() == criuGroupConfigMapName("k1") {
			return true, nil, apierrors.NewServiceUnavailable("etcd leader change")
		}
		return false, nil, nil
	})
}

func failNamespaceRead(kc *k8sfake.Clientset) {
	criuScopeCache.Delete("fn")
	kc.PrependReactor("get", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServiceUnavailable("apiserver unavailable")
	})
}

// The replacement's restore starts between the collision's record read and
// its write: the write conflicts, and the retry reads the new attempt and
// counts and replaces nothing.
func TestReplaceColliding_SupersededBetweenReadAndWrite(t *testing.T) {
	c, kc, leader := groupFixture(t)
	uidDeleteKube(kc)
	ctx := context.Background()
	startAttempt(t, kc, leader)
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
	gvr := corev1.SchemeGroupVersion.WithResource("pods")
	fired := false
	kc.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if fired || a.(k8stesting.UpdateAction).GetObject().(metav1.Object).GetName() != criuGroupConfigMapName("k1") {
			return false, nil, nil
		}
		fired = true
		_ = kc.Tracker().Delete(gvr, "fn", "kimi-0")
		b := leader.DeepCopy()
		b.UID, b.ResourceVersion = "b-kimi-0", ""
		_ = kc.Tracker().Add(b)
		startAttempt(t, kc, b)
		return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), criuGroupConfigMapName("k1"), errors.New("the object has been modified"))
	})
	c.replaceColliding(ctx, leader, "k1", ranks, &addressCollision{Pods: []string{"fn/kimi-1"}}, logrus.NewEntry(logrus.New()))
	if !fired {
		t.Fatal("the record was never written")
	}
	if d := groupData(t, kc); d["replacements"] != "" {
		t.Errorf("replacements=%q: the retry after the conflict counted a replacement", d["replacements"])
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); err != nil {
		t.Errorf("a superseded restore replaced a rank (%v)", err)
	}
}

// A restore that another one of the instance superseded while it restored
// does not take the instance back: the newer attempt's entry stays.
func TestRestoreGroup_SupersededSuccessKeepsTheNewerAttempt(t *testing.T) {
	c, kc, leader, _ := kubeGroupRestoreFixture(t)
	ctx := context.Background()
	b := leader.DeepCopy()
	b.Name, b.UID, b.ResourceVersion = "kimi-0b", "b-kimi-0", ""
	saved := restoreInstance
	t.Cleanup(func() { restoreInstance = saved })
	restoreInstance = func(*Agent, context.Context, GroupRestoreRequest, *logrus.Entry) (*GroupRestoreResult, error) {
		if _, err := kc.CoreV1().Pods("fn").Create(ctx, b, metav1.CreateOptions{}); err != nil {
			t.Error(err)
		}
		startAttempt(t, kc, b)
		return &GroupRestoreResult{}, nil
	}
	rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	d := groupData(t, kc)
	_, driver, ranks := parseAttempt(d[groupAttemptKey(leader)])
	if driver != b.UID || ranks != nil {
		t.Errorf("attempt driver=%s ranks=%v: the superseded restore took the instance back", driver, ranks)
	}
	if d[groupRestoredPodsKey] != "" || d[groupWatchedPodsKey] != "" {
		t.Errorf("restoredPods=%q watchedPods=%q: a superseded restore published its result", d[groupRestoredPodsKey], d[groupWatchedPodsKey])
	}
	for _, n := range []string{"kimi-0", "kimi-1"} {
		if p, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{}); err != nil || p.Annotations[webhook.CRIURestoredAnnotation] != "" {
			t.Errorf("%s: marked restored by a superseded restore, or deleted (%v)", n, err)
		}
	}
}

// A restore whose tenant scope cannot be read when it starts cannot tell
// whether it may record its attempt: it does nothing and retries.
func TestRestoreGroup_UnreadableTenantScopeRetries(t *testing.T) {
	c, kc, leader := groupFixture(t)
	ctx := context.Background()
	criuScopeCache.Delete("fn")
	kc.PrependReactor("get", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServiceUnavailable("apiserver unavailable")
	})
	c.attempted.Store("restore/"+string(leader.UID), struct{}{})
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c.restoreGroup(rctx, leader, "k1", 2)
	if rctx.Err() != nil {
		t.Error("the restore went on without knowing whether it may record its attempt")
	}
	if _, held := c.attempted.Load("restore/" + string(leader.UID)); held {
		t.Error("the attempt was not released for the leader's next event")
	}
	if d := groupData(t, kc); d[groupAttemptKey(leader)] != "" {
		t.Errorf("an attempt was recorded: %q", d[groupAttemptKey(leader)])
	}
}

// A restore's end leaves a rank that is already being deleted to that
// delete, and ends the rest.
func TestEndGroup_TerminatingRankIsLeftToItsDelete(t *testing.T) {
	c, kc, leader := groupFixture(t)
	ctx := context.Background()
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
	now := metav1.Now()
	ranks[1].DeletionTimestamp = &now
	if _, err := kc.CoreV1().Pods("fn").Update(ctx, ranks[1], metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	deletes := map[string]int{}
	kc.PrependReactor("delete", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		deletes[a.(k8stesting.DeleteAction).GetName()]++
		return false, nil, nil
	})
	c.failRanks(ctx, leader, "k1", ranks, false, errors.New("registrations: boom"), logrus.NewEntry(logrus.New()))
	if deletes["kimi-1"] != 0 || deletes["kimi-0"] == 0 {
		t.Errorf("deletes=%v: want the live leader deleted and the terminating rank left", deletes)
	}
	if groupData(t, kc)["stalls"] != "1" {
		t.Error("the stall was not counted")
	}
}

// A record full of attempt entries makes room only from entries none of
// whose pods (driver or restored ranks) is there; an entry of a live
// restore is never dropped, and with no room the new restore does not
// start.
func TestBeginAttempt_FullRecordKeepsLiveFences(t *testing.T) {
	for _, live := range []bool{false, true} {
		t.Run(map[bool]string{false: "gone drivers make room", true: "live drivers refuse"}[live], func(t *testing.T) {
			c, kc, leader := groupFixture(t)
			ctx := context.Background()
			fill := map[string]string{}
			for i := 0; i < groupAttemptsMax; i++ {
				driver := "gone-" + strconv.Itoa(i)
				if live {
					driver = "uid-other-0"
				}
				fill[groupAttemptPrefix+strconv.Itoa(i)] = "fn/" + driver + "@2026-01-01T00:00:00Z"
			}
			// An old takeover of a live instance: the oldest entry.
			other, err := kc.CoreV1().Pods("fn").Get(ctx, "other-0", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			fill[groupAttemptPrefix+"live"] = "fn/" + string(other.UID) + "@2000-01-01T00:00:00Z"
			// A restored instance whose driver is gone but whose ranks run.
			fill[groupAttemptPrefix+"ranks"] = "fn/gone-driver@2000-01-01T00:00:00Z;" + string(other.UID)
			if live {
				for k := range fill {
					fill[k] = "fn/" + string(other.UID) + "@2000-01-01T00:00:00Z"
				}
			}
			setRecord(t, kc, fill)
			ok, err := c.beginAttempt(ctx, "k1", leader)
			d := groupData(t, kc)
			if d[groupAttemptPrefix+"live"] == "" || d[groupAttemptPrefix+"ranks"] == "" {
				t.Error("the entry of a live restore was dropped")
			}
			if live {
				if err == nil || ok || d[groupAttemptKey(leader)] != "" {
					t.Errorf("beginAttempt = %v, %v on a record full of live restores; want an error and no entry", ok, err)
				}
				return
			}
			if err != nil || !ok || d[groupAttemptKey(leader)] == "" {
				t.Errorf("beginAttempt = %v, %v; want registered after the gone entries made room", ok, err)
			}
		})
	}
}

// A full record's room is judged on each read: a restore whose pod and
// entry appear between beginAttempt's first read and its retry after a
// conflict keeps its entry.
func TestBeginAttempt_FullRecordRetryRelistsPods(t *testing.T) {
	c, kc, leader := groupFixture(t)
	ctx := context.Background()
	fill := map[string]string{}
	for i := 0; i < groupAttemptsMax; i++ {
		fill[groupAttemptPrefix+strconv.Itoa(i)] = "fn/gone-" + strconv.Itoa(i) + "@2026-01-01T00:00:00Z"
	}
	setRecord(t, kc, fill)
	gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
	fired := false
	kc.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if fired || a.(k8stesting.UpdateAction).GetObject().(metav1.Object).GetName() != criuGroupConfigMapName("k1") {
			return false, nil, nil
		}
		fired = true
		x := leader.DeepCopy()
		x.Name, x.UID, x.ResourceVersion, x.OwnerReferences = "late-0", "late-uid", "", nil
		_ = kc.Tracker().Add(x)
		o, _ := kc.Tracker().Get(gvr, "nvsnap-system", criuGroupConfigMapName("k1"))
		cm := o.(*corev1.ConfigMap).DeepCopy()
		cm.Data[groupAttemptPrefix+"late"] = "fn/late-uid@2026-12-12T00:00:00Z"
		_ = kc.Tracker().Update(gvr, cm, "nvsnap-system")
		return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), criuGroupConfigMapName("k1"), errors.New("the object has been modified"))
	})
	ok, err := c.beginAttempt(ctx, "k1", leader)
	if !fired {
		t.Fatal("the record was never written")
	}
	d := groupData(t, kc)
	if d[groupAttemptPrefix+"late"] == "" {
		t.Error("the entry of a restore whose pod appeared after the first list was dropped")
	}
	if err != nil || !ok {
		t.Errorf("beginAttempt = %v, %v; want registered", ok, err)
	}
}
