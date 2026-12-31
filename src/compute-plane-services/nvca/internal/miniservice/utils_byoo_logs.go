/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package mscontroller

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// BYOO logs of the HA utils replicas. The Fluent Bit sidecar of a replica reads the workload log files of its own node.
// Each replica leaves out the logs of both utils replicas (excludeOtherReplicaLogs). When both replicas run on one
// node, NVCA marks one of them as the log reader in common.FluentbitLogReaderAnnotation; the sidecar reads the mark from
// the pod-info downward API file and exports only while its pod is marked as the reader. Replicas on different nodes
// are both readers. A standby drops the records it reads; it keeps no backlog for a later takeover.
//
// The marks and the kubelet's refresh of the file are asynchronous, so records can be dropped or exported twice while
// the reader of a node changes (for example a terminating reader still marked as the reader while its replacement
// is promoted).

// excludeOtherReplicaLogs sets the Fluent Bit sidecar's pod-template-hash from the ReplicaSet label, so each replica's
// Fluent Bit leaves out the other replica's logs when both run on one node. Outside the Deployment the variable keeps
// a value that matches no pod. A spec without the sidecar (no BYOO logs) is left as it is.
//
// Only replicas of the same ReplicaSet are left out. NVCA never changes the template of an existing utils Deployment,
// so its replicas share one ReplicaSet; a rollout started outside NVCA is not covered.
func excludeOtherReplicaLogs(spec *corev1.PodSpec) {
	hash := corev1.EnvVar{Name: common.FluentbitPodTemplateHashEnv, ValueFrom: &corev1.EnvVarSource{
		FieldRef: &corev1.ObjectFieldSelector{
			FieldPath: "metadata.labels['" + appsv1.DefaultDeploymentUniqueLabelKey + "']",
		},
	}}
	for i := range spec.Containers {
		c := &spec.Containers[i]
		if c.Name != common.FluentbitContainerName {
			continue
		}
		set := false
		for j := range c.Env {
			if c.Env[j].Name == hash.Name {
				c.Env[j], set = hash, true
			}
		}
		if !set {
			c.Env = append(c.Env, hash)
		}
	}
}

// usesFluentbit reports whether the replica template runs the Fluent Bit sidecar (BYOO log export).
func usesFluentbit(spec *corev1.PodSpec) bool {
	return slices.ContainsFunc(spec.Containers, func(c corev1.Container) bool { return c.Name == common.FluentbitContainerName })
}

// addLogReaderSupport mounts the pod-info downward API volume into the Fluent Bit sidecar, so it can read its log
// reader mark. addMeteringLeaderSupport adds the volume; a spec without the sidecar is left as it is.
func addLogReaderSupport(spec *corev1.PodSpec) {
	for i := range spec.Containers {
		c := &spec.Containers[i]
		if c.Name != common.FluentbitContainerName ||
			slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == utilsPodInfoVolume }) {
			continue
		}
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name: utilsPodInfoVolume, MountPath: utilsPodInfoMountPath, ReadOnly: true})
	}
}

// logExportWorks reports whether the replica can export logs: its Fluent Bit sidecar runs and the BYOO OTel collector
// that Fluent Bit sends to in the same pod is ready. An initializing replica, a crash-looping sidecar or a collector
// that is down or not ready does not qualify.
func logExportWorks(p *corev1.Pod) bool {
	fluentbit, collector := false, false
	for _, cs := range p.Status.ContainerStatuses {
		switch cs.Name {
		case common.FluentbitContainerName:
			fluentbit = cs.State.Running != nil
		case common.ByooOTelCollectorPodNameBase:
			collector = cs.Ready
		}
	}
	return fluentbit && collector
}

// planLogReaders returns the log reader mark each scheduled live replica should carry, by pod name: one "true" per node,
// the others on that node "false". The reader is chosen among the replicas that can export logs: the current reader
// while it qualifies, otherwise the oldest. When none qualifies, the same rule applies to all replicas on the node.
// pods are the live replicas; one without a node yet gets no mark.
func planLogReaders(pods []*corev1.Pod) map[string]string {
	byNode := map[string][]*corev1.Pod{}
	for _, p := range pods {
		if p.Spec.NodeName != "" {
			byNode[p.Spec.NodeName] = append(byNode[p.Spec.NodeName], p)
		}
	}
	plan := make(map[string]string, len(pods))
	for _, onNode := range byNode {
		sort.SliceStable(onNode, func(i, j int) bool {
			ti, tj := onNode[i].CreationTimestamp, onNode[j].CreationTimestamp
			if !ti.Equal(&tj) {
				return ti.Before(&tj)
			}
			return onNode[i].Name < onNode[j].Name
		})
		candidates := slices.DeleteFunc(slices.Clone(onNode), func(p *corev1.Pod) bool { return !logExportWorks(p) })
		if len(candidates) == 0 {
			candidates = onNode
		}
		reader := candidates[0]
		for _, p := range candidates {
			if p.Annotations[common.FluentbitLogReaderAnnotation] == common.FluentbitLogReaderTrue {
				reader = p
				break
			}
		}
		for _, p := range onNode {
			plan[p.Name] = common.FluentbitLogReaderFalse
		}
		plan[reader.Name] = common.FluentbitLogReaderTrue
	}
	return plan
}

// ensureLogReaders writes each scheduled live replica's log reader mark when the replicas run the Fluent Bit sidecar.
// Terminating and finished replicas are skipped and keep their mark: a reader that is shutting down hands over at once,
// so its node is not left without a reader, and both may export until it stops. The patches carry the read resource
// version, so a stale view writes nothing.
func (r *Reconciler) ensureLogReaders(ctx context.Context, dep *appsv1.Deployment, pods []*corev1.Pod) error {
	if dep == nil || !usesFluentbit(&dep.Spec.Template.Spec) {
		return nil
	}
	var live []*corev1.Pod
	for _, p := range pods {
		if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		live = append(live, p)
	}
	plan := planLogReaders(live)
	// Demote before promote, so two readers on one node never come from this pass.
	sort.SliceStable(live, func(i, j int) bool {
		return plan[live[i].Name] == common.FluentbitLogReaderFalse && plan[live[j].Name] != common.FluentbitLogReaderFalse
	})
	for _, p := range live {
		want, ok := plan[p.Name]
		if !ok || p.Annotations[common.FluentbitLogReaderAnnotation] == want {
			continue
		}
		patch := client.MergeFromWithOptions(p.DeepCopy(), client.MergeFromWithOptimisticLock{})
		if p.Annotations == nil {
			p.Annotations = map[string]string{}
		}
		p.Annotations[common.FluentbitLogReaderAnnotation] = want
		switch err := r.Client.Patch(ctx, p, patch); {
		case apierrors.IsConflict(err):
			logf.FromContext(ctx).V(1).Info("Utils replica changed since it was read, setting its log reader mark on the next pass",
				"pod", p.Name)
			return nil
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			return fmt.Errorf("set the log reader mark of %s: %w", p.Name, err)
		}
		logf.FromContext(ctx).Info("Utils replica log reader mark set", "pod", p.Name, "node", p.Spec.NodeName, "reader", want)
	}
	return nil
}
