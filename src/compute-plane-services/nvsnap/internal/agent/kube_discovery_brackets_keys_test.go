// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// Names that resolve through the captured
// namespace's Service etcd, in forms the cross-namespace scan does not read.

import (
	"context"
	"testing"
)

func TestCrossNamespaceBracketedNameIsRefused(t *testing.T) {
	for name, v := range map[string]string{
		"bracketed name:port": "[etcd-0.etcd]:2379",
		"bracketed URL":       "http://[etcd-0.etcd]:2379/v3",
		"bracketed name":      "[etcd-0.etcd]",
	} {
		t.Run(name, func(t *testing.T) {
			rec := captureWithEtcd(t, func(s map[string]any) { s["data"].(map[string]any)["etcd_endpoint"] = v })
			if err := restoreInto(context.Background(), rec, "b"); err == nil {
				t.Errorf("%q (Go's net.Dial resolves the bracketed name etcd-0.etcd) published into namespace b", v)
			}
		})
	}
}

func TestCrossNamespaceHostInAMapKeyIsRefused(t *testing.T) {
	rec := captureWithEtcd(t, func(s map[string]any) {
		s["data"].(map[string]any)["peers"] = map[string]any{"etcd-0.etcd:2379": "leader"}
	})
	if err := restoreInto(context.Background(), rec, "b"); err == nil {
		t.Errorf("a map key etcd-0.etcd:2379 (namespace a's Service etcd) published into namespace b")
	}
}
