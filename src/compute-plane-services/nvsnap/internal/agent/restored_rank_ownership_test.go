package agent

import (
	"context"
	"errors"
	"maps"
	"strconv"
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

// supersede replaces the instance's ranks, as a rollout does, and starts
// the replacements' restore: the replaced leader's restore is no longer
// the instance's current attempt.
func supersede(t *testing.T, kc *k8sfake.Clientset, names ...string) map[string]types.UID {
	t.Helper()
	b := replaceRanks(t, kc, names...)
	l, err := kc.CoreV1().Pods("fn").Get(context.Background(), names[0], metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	startAttempt(t, kc, l)
	return b
}

// A restore that ran and failed after a rollout replaced every rank and
// the replacements' restore started has lost the instance: it blocks no
// checkpoint, ends no capture and deletes nothing. The replacements
// restore from the same capture.
func TestEndGroup_LostOwnershipBlocksNoCheckpoint(t *testing.T) {
	c, kc, leader := groupFixture(t)
	uidDeleteKube(kc)
	ctx := context.Background()
	setRecord(t, kc, map[string]string{"state": criuGroupStateVerifying, "sourceNamespace": "fn"})
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
	b := supersede(t, kc, "kimi-0", "kimi-1")
	c.failRanks(ctx, leader, "k1", ranks, true, &groupRestoreFailure{err: errors.New("criu restore: pod terminating")}, logrus.NewEntry(logrus.New()))
	for n, uid := range b {
		if p, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{}); err != nil || p.UID != uid {
			t.Errorf("%s: the replacement was deleted (%v)", n, err)
		}
	}
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if c.Blocked(ctx, "c0") || c.Blocked(ctx, "c1") || cm.Data["state"] != criuGroupStateVerifying {
		t.Errorf("blocked c0=%v c1=%v state=%q: a restore that lost the instance blocked its replacements' checkpoints or ended the capture",
			c.Blocked(ctx, "c0"), c.Blocked(ctx, "c1"), cm.Data["state"])
	}
}

// A restore that did not run and lost the instance counts no stall: the
// stall limit would retire a good capture for a rollout.
func TestEndGroup_LostOwnershipCountsNoStall(t *testing.T) {
	c, kc, leader := groupFixture(t)
	uidDeleteKube(kc)
	ctx := context.Background()
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
	supersede(t, kc, "kimi-0", "kimi-1")
	c.failRanks(ctx, leader, "k1", ranks, false, errors.New("registrations: boom"), logrus.NewEntry(logrus.New()))
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if cm.Data["stalls"] != "" || cm.Data[groupNodeRefusalsKey] != "" {
		t.Errorf("stalls=%q nodeRefusals=%q: a restore that lost the instance was counted", cm.Data["stalls"], cm.Data[groupNodeRefusalsKey])
	}
}

// A leader being deleted (a rollout's graceful termination) whose restore
// no other has superseded still records its failure; a restore that ended
// before choosing its ranks deletes none of the instance as listed, which
// may be its replacements'.
func TestEndGroup_TerminatingLeaderRecordsAndDeletesNothingListed(t *testing.T) {
	c, kc, leader := groupFixture(t)
	ctx := context.Background()
	now := metav1.Now()
	leader.DeletionTimestamp = &now
	if _, err := kc.CoreV1().Pods("fn").Update(ctx, leader, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	b := replaceRanks(t, kc, "kimi-1")
	c.failGroup(ctx, leader, "k1", false, errors.New("placeholders not running"), logrus.NewEntry(logrus.New()))
	if p, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); err != nil || p.UID != b["kimi-1"] {
		t.Errorf("the replacement follower was deleted by a terminating leader's failure (%v)", err)
	}
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if cm.Data["stalls"] != "1" {
		t.Errorf("stalls=%q: a terminating leader's failure was not counted; want 1", cm.Data["stalls"])
	}
}

// A rank replaced between endGroup's list and its delete is not deleted:
// the delete carries the listed UID.
func TestEndGroup_RankReplacedAfterTheListIsKept(t *testing.T) {
	c, kc, leader := groupFixture(t)
	uidDeleteKube(kc)
	ctx := context.Background()
	gvr := corev1.SchemeGroupVersion.WithResource("pods")
	replaced := false
	kc.PrependReactor("list", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if replaced {
			return false, nil, nil
		}
		replaced = true
		o, err := kc.Tracker().List(gvr, corev1.SchemeGroupVersion.WithKind("Pod"), a.GetNamespace())
		if err != nil {
			t.Fatal(err)
		}
		snapshot := o.(*corev1.PodList).DeepCopy()
		cur, err := kc.Tracker().Get(gvr, "fn", "kimi-1")
		if err != nil {
			t.Fatal(err)
		}
		p := cur.(*corev1.Pod).DeepCopy()
		if err := kc.Tracker().Delete(gvr, "fn", "kimi-1"); err != nil {
			t.Fatal(err)
		}
		p.UID, p.ResourceVersion = "b-kimi-1", ""
		if err := kc.Tracker().Add(p); err != nil {
			t.Fatal(err)
		}
		return true, snapshot, nil
	})
	c.endGroup(ctx, leader, "k1", false, false, nil, errors.New("placeholders not running"), logrus.NewEntry(logrus.New()))
	if !replaced {
		t.Fatal("endGroup never listed the pods")
	}
	if p, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{}); err != nil || p.UID != "b-kimi-1" {
		t.Errorf("the rank replaced after the list was deleted (%v)", err)
	}
}

// The restored-pod watch reads the record once: the ranks it ends are the
// ones that read named. A record read error after it does not shrink the
// set: the restore's other restored rank still ends with the dead one.
func TestFailRestored_EndsEveryRankOfTheRead(t *testing.T) {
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
	fail := 1
	kc.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.GetAction).GetName() == criuGroupConfigMapName("k1") && fail > 0 {
			fail--
			return true, nil, apierrors.NewServiceUnavailable("etcd leader change")
		}
		return false, nil, nil
	})
	c.failRestored(ctx, r0, ref, errors.New("the restored engine is gone"))
	for _, n := range []string{"kimi-0", "kimi-1"} {
		if _, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("%s: a rank of the dead restore was left running (%v)", n, err)
		}
	}
}

// A record that cannot be read when the watch looks: nothing is known of
// the restore's ranks, so nothing is ended; the pod's next event (the
// informer's resync) reads it again.
func TestFailRestored_UnreadableRecordEndsNothing(t *testing.T) {
	c, kc, _ := rev4171Restored(t)
	ctx := context.Background()
	r0, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	kc.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.GetAction).GetName() == criuGroupConfigMapName("k1") {
			return true, nil, apierrors.NewServiceUnavailable("etcd leader change")
		}
		return false, nil, nil
	})
	if _, ok, err := c.restoredBy(ctx, r0); err == nil || ok {
		t.Errorf("restoredBy = ok %v, err %v with an unreadable record; want an error, so the watch tries again", ok, err)
	}
	// Even handed a group ref without its ranks, nothing is ended.
	c.failRestored(ctx, r0, restoredRef{container: "engine", group: "k1"}, errors.New("the restored engine is gone"))
	for _, n := range []string{"kimi-0", "kimi-1"} {
		if _, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{}); err != nil {
			t.Errorf("%s ended with the restore's ranks unknown (%v)", n, err)
		}
	}
}

// The dead pod itself always ends, whatever ranks the ref names.
func TestFailRestored_TheDeadPodIsAlwaysOwned(t *testing.T) {
	c, kc, _ := rev4171Restored(t)
	ctx := context.Background()
	r0, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f, _ := kc.CoreV1().Pods("fn").Get(ctx, "kimi-1", metav1.GetOptions{})
	c.failRestored(ctx, r0, restoredRef{container: "engine", group: "k1", ranks: map[types.UID]bool{f.UID: true}}, errors.New("the restored engine is gone"))
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "kimi-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the dead pod was not ended (%v)", err)
	}
}

// An address collision of a restore another one of the instance
// superseded counts no replacement on the record.
func TestReplaceColliding_LostOwnershipCountsNothing(t *testing.T) {
	c, kc, leader := groupFixture(t)
	uidDeleteKube(kc)
	ctx := context.Background()
	ranks := namedPods(t, kc, "fn", "kimi-0", "kimi-1")
	supersede(t, kc, "kimi-0", "kimi-1")
	c.replaceColliding(ctx, leader, "k1", ranks, &addressCollision{Pods: []string{"fn/kimi-1"}}, logrus.NewEntry(logrus.New()))
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if cm.Data["replacements"] != "" {
		t.Errorf("replacements=%q: a restore that lost the instance counted a replacement", cm.Data["replacements"])
	}
}

// A rank whose bundle version is lost ends its group only while it is
// still the pod the event was about: a pod replaced since is its
// replacement's, which is checked on its own events.
func TestEnsurePlaceholderBundles_ReplacedRankEndsNothing(t *testing.T) {
	defer func(d time.Duration) { bundleMissConfirm = d }(bundleMissConfirm)
	bundleMissConfirm = 0
	c, kc, _ := groupFixture(t)
	ctx := context.Background()
	c.a.config.NodeName = "n1"
	c.a.config.Webhook.HostBundleRoot = t.TempDir()
	c.fetchBundle = notOnAnyPeer
	setRecord(t, kc, map[string]string{"bundle.0": "kept", "bundle.1": "lost"})
	var rank *corev1.Pod
	for i, name := range []string{"kimi-0", "kimi-1"} {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		p.Annotations[webhook.CRIUGroupOrdinalAnnotation], p.Annotations[webhook.CRIUGroupSizeAnnotation] = strconv.Itoa(i), "2"
		p.Annotations[webhook.CRIURestoreContainerAnnotation] = "engine"
		if name == "kimi-1" {
			p.Spec.NodeName = "n1"
			p.Spec.Volumes = []corev1.Volume{bundleVolume(c.a, "nvsnap-gpushare-lib", "lost")}
			p.Status.Phase = corev1.PodPending
		}
		if p, err = kc.CoreV1().Pods("fn").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		rank = p
	}
	b := replaceRanks(t, kc, "kimi-1")
	settle(t, c, rank, "lost")
	for _, n := range []string{"kimi-0", "kimi-1"} {
		p, err := kc.CoreV1().Pods("fn").Get(ctx, n, metav1.GetOptions{})
		if err != nil || (n == "kimi-1" && p.UID != b[n]) {
			t.Errorf("%s: deleted for a pod replaced since (%v)", n, err)
		}
	}
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if cm.Data["stalls"] != "" {
		t.Errorf("stalls=%q: counted for a pod replaced since", cm.Data["stalls"])
	}
	if c.Blocked(ctx, "c0") || c.Blocked(ctx, "c1") {
		t.Errorf("blocked c0=%v c1=%v: a pod replaced since blocked the capture its replacement restores from", c.Blocked(ctx, "c0"), c.Blocked(ctx, "c1"))
	}
}

// A restore none of whose pods is left to end (every pod of the instance
// already restored, so none is a placeholder) that is still the current
// attempt records its failure all the same, and deletes nothing.
func TestEndGroup_NoPodLeftStillCounts(t *testing.T) {
	c, kc, leader := groupFixture(t)
	ctx := context.Background()
	for _, p := range namedPods(t, kc, "fn", "kimi-0", "kimi-1") {
		p.Annotations[webhook.CRIURestoredAnnotation] = "2026-12-10T00:00:00Z"
		if _, err := kc.CoreV1().Pods("fn").Update(ctx, p, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	c.failGroup(ctx, leader, "k1", false, errors.New("placeholders not running"), logrus.NewEntry(logrus.New()))
	cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k1"), metav1.GetOptions{})
	if cm.Data["stalls"] != "1" {
		t.Errorf("stalls=%q: the current attempt's failure was not counted; want 1", cm.Data["stalls"])
	}
	if got := remainingPods(t, kc); len(got) != 3 {
		t.Errorf("pods left = %v, want all three", got)
	}
}

// mayRestoreShared, refusing after the ranks are chosen, ends only those
// ranks: another placeholder of the instance (a replacement) is kept.
func TestMayRestoreShared_AfterTheRanksEndsOnlyThem(t *testing.T) {
	ctx := context.Background()
	const key = "k1"
	group := map[string]string{webhook.CRIUGroupAnnotation: key, webhook.CRIURestoreAnnotation: "c0"}
	leader := dynamoWorker("prefill-0", "sts-prefill")
	leader.Annotations = maps.Clone(group)
	peer := dynamoWorker("prefill-1", "sts-prefill") // a placeholder of the instance not among the ranks
	peer.Annotations = maps.Clone(group)
	decode := dynamoWorker("decode-0", "sts-decode") // shares the namespace's companions
	decode.Status.Phase = corev1.PodRunning
	kc := k8sfake.NewSimpleClientset(&leader, &peer, &decode)
	uidDeleteKube(kc)
	c := (&Agent{kubeClient: kc, log: logrus.New(), config: Config{CheckpointDir: t.TempDir()}}).criuRestorer()
	if c.mayRestoreShared(ctx, &leader, key, []*corev1.Pod{&leader}, logrus.NewEntry(logrus.New())) {
		t.Fatal("not refused beside another worker sharing the companions")
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "prefill-1", metav1.GetOptions{}); err != nil {
		t.Errorf("a placeholder not among the ranks was deleted (%v)", err)
	}
	if _, err := kc.CoreV1().Pods("fn").Get(ctx, "prefill-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the refused rank was not ended (%v)", err)
	}
}
