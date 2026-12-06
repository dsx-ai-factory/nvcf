// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestDynamicScale(t *testing.T) {
	dyn := dynfake.NewSimpleDynamicClient(runtime.NewScheme())
	var asked []string
	dyn.PrependReactor("get", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
		g := a.(k8stesting.GetAction)
		asked = append(asked, g.GetResource().Group+"/"+g.GetResource().Resource+"/"+g.GetSubresource()+"/"+g.GetName())
		if g.GetName() == "missing" {
			return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: g.GetResource().Resource}, "missing")
		}
		return true, &unstructured.Unstructured{Object: map[string]any{"apiVersion": "autoscaling/v1", "kind": "Scale",
			"spec": map[string]any{"replicas": int64(4)}}}, nil
	})
	s := DynamicScale{Client: dyn}
	n, err := s.Replicas(context.Background(), "ns", "grove.io/v1alpha1", "podcliques", "dsv-0-decode")
	if err != nil || n != 4 {
		t.Fatalf("%d %v", n, err)
	}
	if asked[0] != "grove.io/podcliques/scale/dsv-0-decode" {
		t.Fatalf("asked %v", asked)
	}
	if _, err := s.Replicas(context.Background(), "ns", "apps/v1", "statefulsets", "missing"); !apierrors.IsNotFound(err) {
		t.Fatalf("missing controller: %v", err)
	}
}
