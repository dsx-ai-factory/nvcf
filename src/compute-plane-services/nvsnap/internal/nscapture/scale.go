// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nscapture

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
)

// DynamicScale reads /scale through the dynamic client: the same call for
// every controller kind that has the subresource.
type DynamicScale struct {
	Client dynamic.Interface
	// Discovery finds the served version of a controller kind's group,
	// to list the controllers of a namespace (Controllers).
	Discovery discovery.DiscoveryInterface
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

// Controller is a controller of a namespace and its desired replicas.
type Controller struct {
	APIVersion, Kind, Name string
	UID                    types.UID
	// Owners are its owner references: a controller that runs its pods
	// through another one (a Deployment through its ReplicaSet).
	Owners   []metav1.OwnerReference
	Replicas int32
}

// ControllerLister lists a namespace's controllers of one kind, so that a
// controller that owns no pod yet is seen.
type ControllerLister interface {
	// Controllers lists the controllers of groupKind ("<group>/<Kind>")
	// in namespace, resource being its resource name; none when the kind
	// is not served.
	Controllers(ctx context.Context, namespace, groupKind, resource string) ([]Controller, error)
}

// Controllers lists the namespace's objects of resource, each with its
// /scale replicas. A group the server does not serve has none.
func (d DynamicScale) Controllers(ctx context.Context, ns, groupKind, resource string) ([]Controller, error) {
	if d.Discovery == nil {
		return nil, fmt.Errorf("no discovery client to list %s", resource)
	}
	group, kind, _ := strings.Cut(groupKind, "/")
	version := "v1"
	if group != "" {
		groups, err := d.Discovery.ServerGroups()
		if err != nil {
			return nil, err
		}
		version = ""
		for _, g := range groups.Groups {
			if g.Name == group {
				version = g.PreferredVersion.Version
			}
		}
		if version == "" {
			return nil, nil
		}
	}
	gv := schema.GroupVersion{Group: group, Version: version}
	list, err := d.Client.Resource(gv.WithResource(resource)).Namespace(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]Controller, 0, len(list.Items))
	for _, u := range list.Items {
		n, err := d.Replicas(ctx, ns, gv.String(), resource, u.GetName())
		if err != nil {
			return nil, err
		}
		out = append(out, Controller{APIVersion: gv.String(), Kind: kind, Name: u.GetName(), UID: u.GetUID(), Owners: u.GetOwnerReferences(), Replicas: n})
	}
	return out, nil
}

// unaccountedController returns a controller that wants pods while none of
// its own, nor of any controller it runs them through, is live in pods: a
// role scaled up whose pods do not exist yet.
func unaccountedController(ctrls []Controller, pods []corev1.Pod) (Controller, bool) {
	running := map[types.UID]bool{}
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || Terminal(p) {
			continue
		}
		for _, o := range p.OwnerReferences {
			running[o.UID] = true
		}
	}
	// A controller with a live pod runs; so do its owners, up the chain.
	for changed := true; changed; {
		changed = false
		for _, c := range ctrls {
			if !running[c.UID] {
				continue
			}
			for _, o := range c.Owners {
				if !running[o.UID] {
					running[o.UID], changed = true, true
				}
			}
		}
	}
	for _, c := range ctrls {
		if c.Replicas > 0 && !running[c.UID] {
			return c, true
		}
	}
	return Controller{}, false
}

// missingPods returns a controller that wants more pods than it has live:
// one that owns pods directly is short of its replicas; one that runs them
// through another listed controller (a Deployment through its ReplicaSet)
// is counted through it; one with neither wants pods none of which exists.
func missingPods(ctrls []Controller, pods []corev1.Pod) (Controller, bool) {
	live := map[types.UID]int32{}
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || Terminal(p) {
			continue
		}
		for _, o := range p.OwnerReferences {
			live[o.UID]++
		}
	}
	parent := map[types.UID]bool{}
	for _, c := range ctrls {
		for _, o := range c.Owners {
			parent[o.UID] = true
		}
	}
	for _, c := range ctrls {
		if c.Replicas == 0 {
			continue
		}
		if n, direct := live[c.UID]; direct {
			if n < c.Replicas {
				return c, true
			}
			continue
		}
		if parent[c.UID] {
			continue // its pods are its children's
		}
		return c, true
	}
	return Controller{}, false
}
