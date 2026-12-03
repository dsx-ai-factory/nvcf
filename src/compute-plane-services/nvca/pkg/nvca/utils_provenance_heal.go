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

package nvca

import (
	"context"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	mscontroller "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/miniservice"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/utilsprovenance/rollout"
)

// suspectReplicaHealer recreates utils replicas the inventory flagged, so a replica replaced while enforcement was not
// verified (for example during an agent restart) does not keep HA closed for the whole cluster until an operator acts.
// It only deletes a pod whose ReplicaSet and utils Deployment are trusted (not suspects themselves) and owned through
// the chain MiniService, Deployment, ReplicaSet; the ReplicaSet controller then creates a new pod from NVCA's template,
// while enforcement is verified. Flagged Deployments, ReplicaSets, bare pods and anything else stay for an operator.
// At most one pod per instance namespace is deleted per scan, and only when another replica of its ReplicaSet is ready
// or the flagged pod is not ready itself, so the instance keeps serving.
type suspectReplicaHealer struct {
	Client kubernetes.Interface
	Log    logrus.FieldLogger
}

// Heal deletes the flagged replicas it may recreate and returns their names (namespace/name).
func (h suspectReplicaHealer) Heal(ctx context.Context, suspects []rollout.Object) []string {
	flagged := map[string]bool{}
	for _, o := range suspects {
		flagged[o.Kind+"/"+o.Namespace+"/"+o.Name] = true
	}
	done := map[string]bool{}
	var deleted []string
	for _, o := range suspects {
		if o.Kind != "Pod" || done[o.Namespace] {
			continue
		}
		if !h.mayRecreate(ctx, o, flagged) {
			continue
		}
		err := h.Client.CoreV1().Pods(o.Namespace).Delete(ctx, o.Name, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			h.Log.WithError(err).WithFields(logrus.Fields{"namespace": o.Namespace, "pod": o.Name}).
				Warn("Failed to recreate a utils replica flagged by the provenance inventory")
			continue
		}
		h.Log.WithFields(logrus.Fields{"namespace": o.Namespace, "pod": o.Name}).
			Info("Recreating a utils replica flagged by the provenance inventory; its ReplicaSet creates a new one")
		done[o.Namespace] = true
		deleted = append(deleted, o.Namespace+"/"+o.Name)
	}
	return deleted
}

func (h suspectReplicaHealer) mayRecreate(ctx context.Context, o rollout.Object, flagged map[string]bool) bool {
	pod, err := h.Client.CoreV1().Pods(o.Namespace).Get(ctx, o.Name, metav1.GetOptions{})
	if err != nil {
		return false
	}
	rsRef := metav1.GetControllerOf(pod)
	if rsRef == nil || rsRef.Kind != "ReplicaSet" || flagged["ReplicaSet/"+o.Namespace+"/"+rsRef.Name] {
		return false
	}
	rs, err := h.Client.AppsV1().ReplicaSets(o.Namespace).Get(ctx, rsRef.Name, metav1.GetOptions{})
	if err != nil || rs.UID != rsRef.UID {
		return false
	}
	depRef := metav1.GetControllerOf(rs)
	if depRef == nil || depRef.Kind != "Deployment" || depRef.Name != mscontroller.UtilsDeploymentName ||
		flagged["Deployment/"+o.Namespace+"/"+depRef.Name] {
		return false
	}
	dep, err := h.Client.AppsV1().Deployments(o.Namespace).Get(ctx, depRef.Name, metav1.GetOptions{})
	if err != nil || dep.UID != depRef.UID {
		return false
	}
	if msRef := metav1.GetControllerOf(dep); msRef == nil || msRef.Kind != "MiniService" {
		return false
	}
	readyOthers := rs.Status.ReadyReplicas
	if podReady(pod) {
		readyOthers--
	}
	return readyOthers >= 1 || !podReady(pod)
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}
