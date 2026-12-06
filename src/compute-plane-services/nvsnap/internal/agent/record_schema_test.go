// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/checkpointstore"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/fnstatus"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// The schema versions every test below runs: a record with none is
// version 1; version 1 is read; version 2 (a newer agent's) and a value
// that is no version are not.
var schemaCases = []struct {
	name  string
	set   bool
	value string
	known bool
}{
	{"missing", false, "", true},
	{"v1", true, "1", true},
	{"v2", true, "2", false},
	{"garbage", true, "two", false},
	{"empty", true, "", false},
	{"zero", true, "0", false},
	{"leading zero", true, "01", false},
	{"plus", true, "+1", false},
	{"spaced", true, " 1", false},
}

func withSchema(d map[string]string, set bool, v string) map[string]string {
	if set {
		d[recordSchemaKey] = v
	}
	return d
}

func TestRecordSchema(t *testing.T) {
	for _, tc := range schemaCases {
		if _, ok := recordSchema(withSchema(map[string]string{}, tc.set, tc.value)); ok != tc.known {
			t.Errorf("%s: known = %v, want %v", tc.name, ok, tc.known)
		}
	}
}

// Admission's lookup (the webhook's view of the group records) restores
// only from a record of a schema the agent reads, directly or through an
// alias, and logs a foreign record once.
func TestLookupCRIUGroupSkipsForeignRecords(t *testing.T) {
	for _, tc := range schemaCases {
		t.Run(tc.name, func(t *testing.T) {
			complete := func() map[string]string {
				return map[string]string{"state": criuGroupStateComplete, "size": "1", "checkpoint.0": "ck-0"}
			}
			kc := fake.NewSimpleClientset(
				diskTestRecord("k", withSchema(complete(), tc.set, tc.value)),
				diskTestRecord("alias", map[string]string{"state": criuGroupStateAlias, "alias": "k"}),
				diskTestRecord("foreign-alias", withSchema(map[string]string{"state": criuGroupStateAlias, "alias": "v1"}, tc.set, tc.value)),
				diskTestRecord("v1", complete()),
			)
			var out bytes.Buffer
			log := logrus.New()
			log.SetOutput(&out)
			a := &Agent{kubeClient: kc, log: log}
			for _, key := range []string{"k", "alias", "foreign-alias"} {
				for range 2 {
					if _, ok := a.lookupCRIUGroup(context.Background(), key); ok != tc.known {
						t.Errorf("lookup %s: found = %v, want %v", key, ok, tc.known)
					}
				}
			}
			if _, ok := a.lookupCRIUGroup(context.Background(), "v1"); !ok {
				t.Error("a v1 record was not found")
			}
			n := strings.Count(out.String(), "record schema:")
			if want := map[bool]int{true: 0, false: 2}[tc.known]; n != want {
				t.Errorf("logged %d foreign records, want %d (each once): %s", n, want, out.String())
			}
		})
	}
}

// The agent's own trust check refuses a member restore under a foreign
// group record.
func TestMemberRefusalOfForeignRecord(t *testing.T) {
	for _, tc := range schemaCases {
		kc := fake.NewSimpleClientset(diskTestRecord("k", withSchema(map[string]string{
			"state": criuGroupStateComplete, "size": "1", "checkpoint.0": "ck-0"}, tc.set, tc.value)))
		c := &criuAutoRestorer{a: &Agent{kubeClient: kc, log: logrus.New()}}
		why, err := c.memberRefusal(context.Background(), "k", "ck-0")
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if (why == "") != tc.known {
			t.Errorf("%s: refusal %q, want refused=%v", tc.name, why, !tc.known)
		}
	}
}

// Retirement never deletes a newer agent's record, however idle, nor an
// alias of one; v1 records of the same age go.
func TestRetireIdleRecordsKeepsForeignRecords(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	old := now.Add(-30 * 24 * time.Hour).Format(time.RFC3339)
	for _, tc := range schemaCases {
		kc := fake.NewSimpleClientset(
			diskTestRecord("k", withSchema(map[string]string{"state": criuGroupStateComplete, "startedAt": old}, tc.set, tc.value)),
			diskTestRecord("k-failed", withSchema(map[string]string{"state": criuGroupStateFailed, "startedAt": old}, tc.set, tc.value)),
		)
		a := &Agent{kubeClient: kc, log: logrus.New(), config: Config{NodeName: "n1", CheckpointDir: t.TempDir()}}
		a.retireIdleRecords(context.Background(), listRecords(t, a), now)
		kept := len(recordKeys(t, a))
		if want := map[bool]int{true: 0, false: 2}[tc.known]; kept != want {
			t.Errorf("%s: kept %d records, want %d", tc.name, kept, want)
		}
	}
}

// A newer agent's record keeps its checkpoints from the reaper whatever
// its state (this agent cannot tell what the state means), and an alias
// of it whose target is gone is not deleted.
func TestReaperKeepsCheckpointsOfForeignRecords(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	for _, tc := range schemaCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, id := range []string{"ck-complete", "ck-other-state"} {
				md := CheckpointMetadata{ID: id, CreatedAt: now.Add(-5 * time.Hour), CatalogInfo: &CatalogInfo{InstanceCapture: true}}
				b, _ := json.Marshal(md)
				if err := os.MkdirAll(filepath.Join(dir, id), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, id, "metadata.json"), b, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			kc := fake.NewSimpleClientset(
				diskTestRecord("complete", withSchema(map[string]string{"state": criuGroupStateComplete, "size": "1", "checkpoint.0": "ck-complete"}, tc.set, tc.value)),
				diskTestRecord("other", withSchema(map[string]string{"state": "a-state-v1-does-not-know", "size": "1", "checkpoint.0": "ck-other-state"}, tc.set, tc.value)),
				diskTestRecord("orphan-alias", withSchema(map[string]string{"state": criuGroupStateAlias, "alias": "gone"}, tc.set, tc.value)),
			)
			a := &Agent{kubeClient: kc, log: logrus.New(), config: Config{NodeName: "n1", CheckpointDir: dir}}
			dead, err := a.retirableCheckpoints(context.Background(), nil, now, checkpointRetireAge)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := dead["ck-complete"]; ok {
				t.Error("the checkpoint of a complete record is retirable")
			}
			if _, ok := dead["ck-other-state"]; ok == !tc.known {
				t.Errorf("checkpoint of a record in a state v1 does not know: retirable=%v, want %v", ok, tc.known)
			}
			aliasKept := false
			for _, k := range recordKeys(t, a) {
				aliasKept = aliasKept || k == "orphan-alias"
			}
			if aliasKept == tc.known {
				t.Errorf("orphaned alias kept=%v, want %v", aliasKept, !tc.known)
			}
		})
	}
}

// The agent never writes into a newer agent's record: not to fail an
// interrupted capture, not to take over a failed one.
func TestForeignRecordsAreNotChanged(t *testing.T) {
	for _, tc := range schemaCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kc := fake.NewSimpleClientset(
				diskTestRecord("capturing", withSchema(map[string]string{"state": criuGroupStateCapturing}, tc.set, tc.value)),
				diskTestRecord("failed", withSchema(map[string]string{"state": criuGroupStateRestoreFailed, "captures": "1"}, tc.set, tc.value)),
			)
			c := &criuAutoRestorer{a: &Agent{kubeClient: kc, log: logrus.New()}}
			if err := c.updateGroupRecord(ctx, "capturing", func(d map[string]string) bool {
				d["state"] = criuGroupStateFailed
				return true
			}); err != nil {
				t.Fatal(err)
			}
			cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("capturing"), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if changed := cm.Data["state"] != criuGroupStateCapturing; changed != tc.known {
				t.Errorf("update changed the record: %v, want %v", changed, tc.known)
			}
			leader := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "p0", UID: "u0"}}
			claimed, err := c.claimGroupRecord(ctx, "failed", 0, leader, 1)
			if err != nil {
				t.Fatal(err)
			}
			if (claimed != nil) != tc.known {
				t.Errorf("claimed the failed record: %v, want %v", claimed != nil, tc.known)
			}
		})
	}
}

// A restore record of a schema the agent does not read is not the
// agent's: it watches no pod for it.
func TestRestoreRecordOfForeignSchema(t *testing.T) {
	for _, tc := range schemaCases {
		a := &Agent{kubeClient: fake.NewSimpleClientset(), log: logrus.New(), config: Config{CheckpointDir: t.TempDir()}}
		c := a.criuRestorer()
		uid := types.UID("u1")
		rec := map[string]any{"checkpoint": "ck", "container": "inference", "namespace": "ns", "pod": "p"}
		if tc.set {
			rec["schemaVersion"] = tc.value
		}
		b, _ := json.Marshal(rec)
		path := c.restoreRecordPath(uid)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, ok := c.restoredRecordOf(uid); ok != tc.known {
			t.Errorf("%s: record read = %v, want %v", tc.name, ok, tc.known)
		}
		// Gone pods' records are swept whatever their schema: only this
		// node's agent reads them, and their pod no longer needs them.
		c.sweepRestoreRecords(map[types.UID]bool{})
		if _, err := os.Stat(path); err == nil {
			t.Errorf("%s: a gone pod's restore record was kept", tc.name)
		}
	}
}

// A capture record of a schema the agent does not read vouches for no
// lone restore: the trust check finds no capture record.
func TestCaptureRecordOfForeignSchema(t *testing.T) {
	const hash = "d9a846172fb1663b4e26ea05c4425ab454386b7dd45d5c01bafbd42445439f93"
	for _, tc := range schemaCases {
		man := map[string]any{"hash": hash, "capture_method": "criu",
			"source_pod_meta": map[string]string{"engine": "criu", "checkpoint_id": "ck"}}
		if tc.set {
			man["schemaVersion"] = tc.value
		}
		b, _ := json.Marshal(man)
		kc := fake.NewSimpleClientset(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: checkpointstore.CMNameFor(hash), Namespace: "nvsnap-system"},
			Data:       map[string]string{checkpointstore.CMDataKey: string(b)}})
		local, err := checkpointstore.NewLocal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		a := &Agent{kubeClient: kc, log: logrus.New(),
			captureBackend: checkpointstore.NewConfigMapBackend(local, kc, "nvsnap-system", logrus.New())}
		_, found, err := a.criuRestorer().captureRecord(context.Background(), hash)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if found != tc.known {
			t.Errorf("%s: capture record found = %v, want %v", tc.name, found, tc.known)
		}
	}
}

// A restarted agent leaves a newer agent's capture alone: it neither
// fails the record nor deletes the instance's pods, even with a rank on
// its node.
func TestRecoverInterruptedCapturesLeavesForeignRecords(t *testing.T) {
	for _, tc := range schemaCases {
		t.Run(tc.name, func(t *testing.T) {
			kc := fake.NewSimpleClientset()
			a := &Agent{kubeClient: kc, log: logrus.New(), config: Config{NodeName: "n1"}}
			c := a.criuRestorer()
			ctx := context.Background()
			started := time.Now()
			for _, n := range []struct{ name, node string }{{"r-0", "n2"}, {"r-1", "n1"}} {
				p := stsRank(n.name, "0", "2", types.UID("sts-a"), true)
				p.Spec.NodeName = n.node
				if _, err := kc.CoreV1().Pods("fn").Create(ctx, &p, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			cm := diskTestRecord("k", withSchema(map[string]string{"state": criuGroupStateCapturing, "source": "fn/r-0",
				"startedAt": started.Add(-time.Minute).UTC().Format(time.RFC3339)}, tc.set, tc.value))
			if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Create(ctx, cm, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			c.recoverInterruptedCaptures(ctx, started)
			if left := len(remainingPods(t, kc)); (left == 2) == tc.known {
				t.Errorf("pods left %d; want the instance replaced=%v", left, tc.known)
			}
			got, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName("k"), metav1.GetOptions{})
			if failed := got.Data["state"] == criuGroupStateFailed; failed != tc.known {
				t.Errorf("record failed=%v, want %v", failed, tc.known)
			}
		})
	}
}

// The fallback path, the driver checks and anything else that reads a
// record through groupRecordData take a foreign record, or an alias to
// one, for no record.
func TestGroupRecordDataOfForeignRecord(t *testing.T) {
	for _, tc := range schemaCases {
		kc := fake.NewSimpleClientset(
			diskTestRecord("k", withSchema(map[string]string{"state": criuGroupStateFailed, "captures": "3"}, tc.set, tc.value)),
			diskTestRecord("alias", map[string]string{"state": criuGroupStateAlias, "alias": "k"}),
			diskTestRecord("foreign-alias", withSchema(map[string]string{"state": criuGroupStateAlias, "alias": "v1"}, tc.set, tc.value)),
			diskTestRecord("v1", map[string]string{"state": criuGroupStateFailed}),
		)
		a := &Agent{kubeClient: kc, log: logrus.New()}
		for _, key := range []string{"k", "alias", "foreign-alias"} {
			_, err := a.groupRecordData(context.Background(), key)
			if found := err == nil; found != tc.known {
				t.Errorf("%s: record %s found = %v (%v), want %v", tc.name, key, found, err, tc.known)
			}
			if err != nil && !apierrors.IsNotFound(err) {
				t.Errorf("%s: record %s: %v, want not found", tc.name, key, err)
			}
		}
	}
}

// A companion placeholder claims no slot of a foreign record.
func TestClaimCompanionSlotOfForeignRecord(t *testing.T) {
	for _, tc := range schemaCases {
		kc := fake.NewSimpleClientset(diskTestRecord("k", withSchema(map[string]string{
			"state": criuGroupStateComplete, "size": "2", "checkpoint.0": "c0", "checkpoint.1": "c1", "companion.1": "true"}, tc.set, tc.value)))
		a := &Agent{kubeClient: kc, log: logrus.New()}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "fn", Name: "etcd-0"}}
		slot, err := a.claimCompanionSlot(context.Background(), pod, webhook.CRIUGroup{Key: "k"}, []int{1})
		if claimed := err == nil && slot == 1; claimed != tc.known {
			t.Errorf("%s: claimed slot %d (%v), want claimed=%v", tc.name, slot, err, tc.known)
		}
	}
}

// The trust check refuses a pod acting under its own configuration's key
// when that record is foreign.
func TestGroupKeyRefusalOfForeignRecord(t *testing.T) {
	noServiceAccount(t)
	for _, tc := range schemaCases {
		a, cs := fallbackAgent(t)
		ctx := context.Background()
		key := criuGroupKeyDriver("cache://cfg", fnScope(t, a), 610)
		rec := record(criuGroupConfigMapName(key), withSchema(map[string]string{"state": "complete", "size": "1", "checkpoint.0": "c0", recordDriverKey: "610"}, tc.set, tc.value))
		if _, err := cs.CoreV1().ConfigMaps(a.criuFailedNamespace()).Create(ctx, &rec, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		a.seedDrivers(610)
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "fn", Annotations: map[string]string{cacheURIAnnotation: "cache://cfg"}}}
		why, err := (&criuAutoRestorer{a: a}).groupKeyRefusal(ctx, pod, key)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if (why == "") != tc.known {
			t.Errorf("%s: refusal %q, want refused=%v", tc.name, why, !tc.known)
		}
	}
}

// A capture never rewrites a foreign record that sits under a member's
// alias key, nor names (labels) one.
func TestAliasesAndNamesLeaveForeignRecords(t *testing.T) {
	for _, tc := range schemaCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kc := fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fn",
				Labels: map[string]string{"nvcf.nvidia.com/function-version-id": "fv1"}}})
			a := &Agent{kubeClient: kc, log: logrus.New()}
			c := a.criuRestorer()
			key := criuGroupKey("cache://a\x00cache://b", "fv")
			akey := criuGroupKeyDriver("cache://b", "fv", 0)
			foreign := withSchema(map[string]string{"state": criuGroupStateAlias, "alias": "elsewhere"}, tc.set, tc.value)
			if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Create(ctx, diskTestRecord(akey, foreign), metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			c.writeGroupAliases(ctx, key, "fv", 0, []string{"cache://a", "cache://b"}, 2, logrus.NewEntry(logrus.New()))
			a.nameRecord(ctx, criuGroupConfigMapName(akey), "fn", true)
			cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, criuGroupConfigMapName(akey), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if rewritten := cm.Data["alias"] == key; rewritten != tc.known {
				t.Errorf("alias rewritten = %v, want %v", rewritten, tc.known)
			}
			if labelled := cm.Labels[fnstatus.LabelNamespace] != ""; labelled != tc.known {
				t.Errorf("record labelled = %v, want %v", labelled, tc.known)
			}
		})
	}
}

// An abandoned verification of a foreign record is not marked.
func TestResolveAbandonedVerifiesLeavesForeignRecords(t *testing.T) {
	for _, tc := range schemaCases {
		kc := fake.NewSimpleClientset(diskTestRecord("k", withSchema(map[string]string{"state": criuGroupStateVerifying,
			"sourceNamespace": "deleted", "size": "1", "checkpoint.0": "c0", "node.0": "n0"}, tc.set, tc.value)))
		c := &criuAutoRestorer{a: &Agent{kubeClient: kc, log: logrus.New()}}
		c.resolveAbandonedVerifies(context.Background(), time.Now())
		cm, _ := kc.CoreV1().ConfigMaps("nvsnap-system").Get(context.Background(), criuGroupConfigMapName("k"), metav1.GetOptions{})
		if marked := cm.Data[groupAbandonedKey] != ""; marked != tc.known {
			t.Errorf("%s: marked abandoned = %v, want %v", tc.name, marked, tc.known)
		}
	}
}

// The reaper keeps a checkpoint a foreign record names under a key this
// agent does not know.
func TestReaperKeepsCheckpointsForeignRecordsNameElsewhere(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	for _, tc := range schemaCases {
		dir := t.TempDir()
		md := CheckpointMetadata{ID: "ck", CreatedAt: now.Add(-5 * time.Hour), CatalogInfo: &CatalogInfo{InstanceCapture: true}}
		b, _ := json.Marshal(md)
		if err := os.MkdirAll(filepath.Join(dir, "ck"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "ck", "metadata.json"), b, 0o644); err != nil {
			t.Fatal(err)
		}
		kc := fake.NewSimpleClientset(diskTestRecord("k", withSchema(map[string]string{"state": criuGroupStateComplete, "member.0.dump": "ck"}, tc.set, tc.value)))
		a := &Agent{kubeClient: kc, log: logrus.New(), config: Config{NodeName: "n1", CheckpointDir: dir}}
		dead, err := a.retirableCheckpoints(context.Background(), nil, now, checkpointRetireAge)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := dead["ck"]; ok != tc.known {
			t.Errorf("%s: retirable = %v, want %v", tc.name, ok, tc.known)
		}
	}
}

// A capture of a hash whose capture record is foreign leaves the record
// as it is.
func TestRecordCRIUCaptureLeavesForeignCaptureRecord(t *testing.T) {
	const hash = "d9a846172fb1663b4e26ea05c4425ab454386b7dd45d5c01bafbd42445439f93"
	for _, tc := range schemaCases {
		man := map[string]any{"hash": hash, "capture_method": "rootfs"}
		if tc.set {
			man["schemaVersion"] = tc.value
		}
		b, _ := json.Marshal(man)
		kc := fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns"}},
			&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "p"}}, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: checkpointstore.CMNameFor(hash), Namespace: "nvsnap-system"},
				Data:       map[string]string{checkpointstore.CMDataKey: string(b)}})
		local, err := checkpointstore.NewLocal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		a := &Agent{kubeClient: kc, log: logrus.New(), config: Config{NodeName: "n1"},
			captureBackend: checkpointstore.NewConfigMapBackend(local, kc, "nvsnap-system", logrus.New())}
		a.recordCRIUCapture(context.Background(), hash, "ck", CheckpointRequest{Namespace: "ns", PodName: "p"}, "img", false, logrus.NewEntry(logrus.New()))
		cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(context.Background(), checkpointstore.CMNameFor(hash), metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if rewritten := cm.Data[checkpointstore.CMDataKey] != string(b); rewritten != tc.known {
			t.Errorf("%s: rewritten = %v, want %v", tc.name, rewritten, tc.known)
		}
	}
}
