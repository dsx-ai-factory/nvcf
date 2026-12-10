// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// A blocked agent runs nothing, so the refusal must reach the cluster
// without it: a Warning Event on the node, recorded once at startup.
func TestRecordDataFSBlockedEventOnNode(t *testing.T) {
	kc := fake.NewSimpleClientset()
	v := DataFSVerdict{Result: DataFSOnImage, Reason: "checkpoints /var/lib/containers/x is on the image filesystem"}
	if err := RecordDataFSBlockedEvent(context.Background(), kc, "node-a", v); err != nil {
		t.Fatalf("RecordDataFSBlockedEvent: %v", err)
	}
	evs, err := kc.CoreV1().Events(metav1.NamespaceDefault).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs.Items) != 1 {
		t.Fatalf("want 1 event, got %d", len(evs.Items))
	}
	e := evs.Items[0]
	if e.Type != "Warning" || e.Reason != "NvsnapDataOnImageFS" {
		t.Errorf("event type/reason = %s/%s, want Warning/NvsnapDataOnImageFS", e.Type, e.Reason)
	}
	if e.InvolvedObject.Kind != "Node" || e.InvolvedObject.Name != "node-a" {
		t.Errorf("event involves %s/%s, want Node/node-a", e.InvolvedObject.Kind, e.InvolvedObject.Name)
	}
	if !strings.Contains(e.Message, "on_image_fs") || !strings.Contains(e.Message, v.Reason) {
		t.Errorf("event message %q lacks the result or reason", e.Message)
	}
}

func TestRecordDataFSBlockedEventNeedsNode(t *testing.T) {
	if err := RecordDataFSBlockedEvent(context.Background(), fake.NewSimpleClientset(), "", DataFSVerdict{Result: DataFSUnknown}); err == nil {
		t.Fatal("no node name: want an error, got nil")
	}
}

// Later changes (the cachedir fallback) branch on whether the agent runs
// only because of the escape hatch.
func TestDataFSVerdictAllowed(t *testing.T) {
	for r, want := range map[string]bool{
		DataFSOK: false, DataFSShared: false, DataFSOnImage: false, DataFSUnknown: false,
		DataFSOnImageAllowed: true, DataFSUnknownAllowed: true,
	} {
		if got := (DataFSVerdict{Result: r}).Allowed(); got != want {
			t.Errorf("%s: Allowed() = %v, want %v", r, got, want)
		}
	}
}
