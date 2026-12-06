// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
)

// DynamicScale reads /scale through the dynamic client: the same call for
// every controller kind that has the subresource.
type DynamicScale struct {
	Client dynamic.Interface
}

// Replicas returns the desired replicas of controller name, of resource
// in apiVersion, in namespace ns.
func (d DynamicScale) Replicas(ctx context.Context, ns, apiVersion, resource, name string) (int32, error) {
	gvr, err := ScaleResourceGVR(apiVersion, resource)
	if err != nil {
		return 0, err
	}
	u, err := d.Client.Resource(gvr).Namespace(ns).Get(ctx, name, metav1.GetOptions{}, "scale")
	if err != nil {
		return 0, err
	}
	n, found, err := unstructured.NestedInt64(u.Object, "spec", "replicas")
	if err != nil {
		return 0, fmt.Errorf("%s %s/scale: %w", resource, name, err)
	}
	if !found {
		return 0, nil // a Scale with no replicas set means none
	}
	return int32(n), nil
}
