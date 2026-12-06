// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package checkpointstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// A capture record decodes whatever schema version a newer writer put in
// it. Only none, 1 and "1" are read.
func TestManifestSchemaVersion(t *testing.T) {
	cases := []struct {
		name, field string
		known       bool
		display     string
	}{
		{"missing", ``, true, "1"},
		{"null", `,"schemaVersion":null`, true, "1"},
		{"v1", `,"schemaVersion":1`, true, "1"},
		{"v1 string", `,"schemaVersion":"1"`, true, "1"},
		{"v2", `,"schemaVersion":2`, false, "2"},
		{"v2 string", `,"schemaVersion":"2"`, false, "2"},
		{"garbage", `,"schemaVersion":"two"`, false, "two"},
		{"empty", `,"schemaVersion":""`, false, `""`},
		{"object", `,"schemaVersion":{"major":2}`, false, `{"major":2}`},
		{"zero", `,"schemaVersion":0`, false, "0"},
		{"float", `,"schemaVersion":1.0`, false, "1.0"},
		{"leading zero", `,"schemaVersion":"01"`, false, "01"},
		{"plus", `,"schemaVersion":"+1"`, false, "+1"},
		{"spaced", `,"schemaVersion":" 1"`, false, " 1"},
	}
	for _, tc := range cases {
		var m Manifest
		if err := json.Unmarshal([]byte(`{"hash":"h"`+tc.field+`}`), &m); err != nil {
			t.Fatalf("%s: decode failed: %v", tc.name, err)
		}
		if m.SchemaVersion.Known() != tc.known {
			t.Errorf("%s: known = %v, want %v", tc.name, m.SchemaVersion.Known(), tc.known)
		}
		if got := m.SchemaVersion.Display(); got != tc.display {
			t.Errorf("%s: display = %q, want %q", tc.name, got, tc.display)
		}
		// Written back as it was read.
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("%s: encode failed: %v", tc.name, err)
		}
		var back Manifest
		if err := json.Unmarshal(b, &back); err != nil || back.SchemaVersion != m.SchemaVersion {
			t.Errorf("%s: round trip gave %q (%v), want %q", tc.name, back.SchemaVersion, err, m.SchemaVersion)
		}
	}
}

// This build writes version 1 records with no schemaVersion field, as
// before.
func TestManifestSchemaVersionEncode(t *testing.T) {
	b, err := json.Marshal(Manifest{Hash: "h"})
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	if _, ok := raw["schemaVersion"]; ok {
		t.Errorf("a version 1 record carries schemaVersion: %s", b)
	}
}

func TestRecordSchemaKnown(t *testing.T) {
	for _, tc := range []struct {
		v       string
		present bool
		known   bool
	}{{"", false, true}, {"1", true, true}, {"2", true, false}, {"01", true, false}, {"", true, false}, {"two", true, false}} {
		if got := RecordSchemaKnown(tc.v, tc.present); got != tc.known {
			t.Errorf("RecordSchemaKnown(%q, %v) = %v, want %v", tc.v, tc.present, got, tc.known)
		}
	}
}

// The capture record ConfigMap of a newer agent is never replaced by this
// build's manifest, and never back-filled from a foreign manifest of the
// inner store.
func TestConfigMapBackendLeavesForeignRecords(t *testing.T) {
	const hash = "d9a846172fb1663b4e26ea05c4425ab454386b7dd45d5c01bafbd42445439f93"
	ctx := context.Background()
	foreign := `{"hash":"` + hash + `","schemaVersion":"2","capture_method":"criu"}`
	kc := fake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: CMNameFor(hash), Namespace: "nvsnap-system"},
		Data:       map[string]string{CMDataKey: foreign}})
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b := NewConfigMapBackend(local, kc, "nvsnap-system", logrus.New())
	err = b.RecordManifest(ctx, hash, Manifest{Hash: hash, CaptureMethod: "criu"})
	if !errors.Is(err, ErrForeignRecord) {
		t.Errorf("RecordManifest over a foreign record = %v, want ErrForeignRecord", err)
	}
	cm, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, CMNameFor(hash), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cm.Data[CMDataKey] != foreign {
		t.Errorf("the foreign record was rewritten: %s", cm.Data[CMDataKey])
	}
	// A v1 record is still updated in place.
	cm.Data[CMDataKey] = `{"hash":"` + hash + `","capture_method":"criu"}`
	if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := b.RecordManifest(ctx, hash, Manifest{Hash: hash, CaptureMethod: "criu", CapturedOnNodes: []string{"n1"}}); err != nil {
		t.Errorf("RecordManifest over a v1 record: %v", err)
	}

	// Back-fill: the CM is missing and the inner store holds a foreign
	// manifest.
	hash2 := "e9a846172fb1663b4e26ea05c4425ab454386b7dd45d5c01bafbd42445439f93"
	inner := &foreignInner{Backend: local, man: Manifest{Hash: hash2, SchemaVersion: "2"}}
	b2 := NewConfigMapBackend(inner, kc, "nvsnap-system", logrus.New())
	got, err := b2.Stat(ctx, hash2)
	if err != nil || got.SchemaVersion.Known() {
		t.Fatalf("Stat = %+v, %v; want the foreign manifest", got, err)
	}
	if _, err := kc.CoreV1().ConfigMaps("nvsnap-system").Get(ctx, CMNameFor(hash2), metav1.GetOptions{}); err == nil {
		t.Error("a capture record CM was back-filled from a foreign manifest")
	}
}

type foreignInner struct {
	Backend
	man Manifest
}

func (f *foreignInner) Stat(context.Context, string) (Manifest, error) { return f.man, nil }
