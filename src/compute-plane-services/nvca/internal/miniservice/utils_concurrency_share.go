/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package mscontroller

import (
	"context"
	"fmt"
	"sort"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// Concurrency shares: the two replicas of an HA instance together serve the instance concurrency limit C. One
// replica gets ceil(C / 2), the other floor(C / 2), so the sum equals C (5 is 3 and 2). Both replicas come from one
// template, which carries floor(C / 2) in MAX_REQUEST_CONCURRENCY. NVCA writes each replica's own share in
// UtilsConcurrencyShareAnnotation; the worker reads it from the downward API file it already reads the metering mark
// from, and applies it without a restart once the kubelet refreshes that file (its periodic sync, up to about a
// minute). The names are shared with src/libraries/go/worker/metering.
const (
	// UtilsConcurrencyShareAnnotation on a utils replica holds that replica's own concurrency limit, not the instance total.
	UtilsConcurrencyShareAnnotation = "nvca.nvcf.nvidia.io/max-request-concurrency"
	// utilsTotalConcurrencyAnnotation on the utils Deployment records the instance limit C the shares are taken from.
	utilsTotalConcurrencyAnnotation = "nvca.nvcf.nvidia.io/utils-total-concurrency"
)

// concurrencyShareOf returns the share written on p, or 0 when there is none or it is not a positive number.
func concurrencyShareOf(p *corev1.Pod) int32 {
	n, err := strconv.ParseInt(p.Annotations[UtilsConcurrencyShareAnnotation], 10, 32)
	if err != nil || n < 1 {
		return 0
	}
	return int32(n)
}

// planConcurrencyShares returns the share each live replica should carry, by pod name. A replica keeps a share it already
// has when that share is still one of the two values, so a survivor keeps its share and its replacement gets the other
// one. Only one replica may hold the larger share; a second one is moved to the smaller share. New replicas are given
// the larger share first while nobody holds it, oldest first. pods are the live replicas.
func planConcurrencyShares(total int32, pods []*corev1.Pod) map[string]int32 {
	// TODO(#4351): the split assumes two replicas (utilsHAReplicaCount); generalize it when the count is configurable.
	small := total / 2
	large := total - small
	sorted := append([]*corev1.Pod(nil), pods...)
	sort.SliceStable(sorted, func(i, j int) bool {
		ti, tj := sorted[i].CreationTimestamp, sorted[j].CreationTimestamp
		if !ti.Equal(&tj) {
			return ti.Before(&tj)
		}
		return sorted[i].Name < sorted[j].Name
	})
	plan := make(map[string]int32, len(sorted))
	largeTaken := false
	var unassigned []*corev1.Pod
	for _, p := range sorted {
		switch share := concurrencyShareOf(p); {
		case share == large && !largeTaken:
			plan[p.Name] = large
			largeTaken = true
		case share == small && small != large:
			plan[p.Name] = small
		default:
			unassigned = append(unassigned, p)
		}
	}
	for _, p := range unassigned {
		if !largeTaken {
			plan[p.Name] = large
			largeTaken = true
			continue
		}
		plan[p.Name] = small
	}
	// Two replicas must add up to the total. When the total changed and both kept the old smaller share (4 became 5,
	// both stayed at 2), nobody holds the larger share yet: the oldest replica takes it.
	if !largeTaken && large != small && len(sorted) == int(utilsHAReplicaCount) {
		plan[sorted[0].Name] = large
	}
	return plan
}

// ensureUtilsConcurrencyShares writes each live replica's share. It does nothing for a Deployment without the total
// (created before shares existed: its replicas keep the template value) or for more than two live replicas (an older
// instance with another replica count keeps the template value). Terminating and finished replicas are skipped: they no
// longer take work. The patches carry the read resource version, like the metering marks, so a stale view writes
// nothing.
func (r *Reconciler) ensureUtilsConcurrencyShares(ctx context.Context, dep *appsv1.Deployment, pods []*corev1.Pod) error {
	if dep == nil {
		return nil
	}
	total, err := strconv.ParseInt(dep.Annotations[utilsTotalConcurrencyAnnotation], 10, 32)
	if err != nil || total < 2 {
		return nil
	}
	var live []*corev1.Pod
	for _, p := range pods {
		if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		live = append(live, p)
	}
	if len(live) == 0 || len(live) > int(utilsHAReplicaCount) {
		return nil
	}
	plan := planConcurrencyShares(int32(total), live)
	for _, p := range live {
		want := plan[p.Name]
		if concurrencyShareOf(p) == want {
			continue
		}
		patch := client.MergeFromWithOptions(p.DeepCopy(), client.MergeFromWithOptimisticLock{})
		if p.Annotations == nil {
			p.Annotations = map[string]string{}
		}
		p.Annotations[UtilsConcurrencyShareAnnotation] = strconv.FormatInt(int64(want), 10)
		switch err := r.Client.Patch(ctx, p, patch); {
		case apierrors.IsConflict(err):
			logf.FromContext(ctx).V(1).Info("Utils replica changed since it was read, setting its concurrency share on the next pass",
				"pod", p.Name)
			return nil
		case apierrors.IsNotFound(err):
			continue // the replica is gone, its replacement gets a share on a later pass
		case err != nil:
			return fmt.Errorf("set the concurrency share of %s: %w", p.Name, err)
		}
		logf.FromContext(ctx).Info("Utils replica concurrency share set", "pod", p.Name, "share", want, "total", total)
	}
	return nil
}
