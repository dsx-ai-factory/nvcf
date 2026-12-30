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
	"path"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func readerPod(name string, age time.Duration, node, mark string) *corev1.Pod {
	p := leaderTestPod(name, age, true, false)
	p.Spec.NodeName = node
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	p.Status.ContainerStatuses = append(p.Status.ContainerStatuses,
		corev1.ContainerStatus{Name: common.FluentbitContainerName, State: running},
		corev1.ContainerStatus{Name: common.ByooOTelCollectorPodNameBase, State: running, Ready: true})
	if mark != "" {
		p.Annotations = map[string]string{common.FluentbitLogReaderAnnotation: mark}
	}
	return p
}

// fluentbitDown sets the replica's Fluent Bit sidecar as not running: still initializing, or crash-looping.
func fluentbitDown(p *corev1.Pod, reason string) *corev1.Pod {
	for i := range p.Status.ContainerStatuses {
		if p.Status.ContainerStatuses[i].Name == common.FluentbitContainerName {
			p.Status.ContainerStatuses[i].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}}
		}
	}
	return p
}

// collectorDown sets the replica's BYOO OTel collector as crashed and not ready.
func collectorDown(p *corev1.Pod) *corev1.Pod {
	for i := range p.Status.ContainerStatuses {
		if p.Status.ContainerStatuses[i].Name == common.ByooOTelCollectorPodNameBase {
			p.Status.ContainerStatuses[i].Ready = false
			p.Status.ContainerStatuses[i].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
		}
	}
	return p
}

func TestLogReaderFileMatchesPodInfoMount(t *testing.T) {
	assert.Equal(t, common.FluentbitPodInfoAnnotationsFile, path.Join(utilsPodInfoMountPath, utilsPodInfoAnnotationsFile),
		"the Fluent Bit log reader filter reads the file NVCA mounts")
}

func TestPlanLogReaders(t *testing.T) {
	const yes, no = common.FluentbitLogReaderTrue, common.FluentbitLogReaderFalse
	tests := []struct {
		name string
		pods []*corev1.Pod
		want map[string]string
	}{
		{name: "replicas on different nodes are both readers",
			pods: []*corev1.Pod{readerPod("a", time.Hour, "n1", ""), readerPod("b", time.Minute, "n2", "")},
			want: map[string]string{"a": yes, "b": yes}},
		{name: "on one node the oldest replica reads",
			pods: []*corev1.Pod{readerPod("young", time.Minute, "n1", ""), readerPod("old", time.Hour, "n1", "")},
			want: map[string]string{"old": yes, "young": no}},
		{name: "a node keeps its current reader",
			pods: []*corev1.Pod{readerPod("old", time.Hour, "n1", no), readerPod("young", time.Minute, "n1", yes)},
			want: map[string]string{"old": no, "young": yes}},
		{name: "a replica moved next to a reader becomes standby",
			pods: []*corev1.Pod{readerPod("a", time.Hour, "n1", yes), readerPod("b", time.Minute, "n1", yes)},
			want: map[string]string{"a": yes, "b": no}},
		{name: "same age falls back to the name",
			pods: []*corev1.Pod{readerPod("b", time.Hour, "n1", ""), readerPod("a", time.Hour, "n1", "")},
			want: map[string]string{"a": yes, "b": no}},
		{name: "an older replica still initializing does not read",
			pods: []*corev1.Pod{fluentbitDown(readerPod("old", time.Hour, "n1", ""), "PodInitializing"),
				readerPod("young", time.Minute, "n1", "")},
			want: map[string]string{"old": no, "young": yes}},
		{name: "a reader whose Fluent Bit crash-loops hands over to the standby",
			pods: []*corev1.Pod{fluentbitDown(readerPod("old", time.Hour, "n1", yes), "CrashLoopBackOff"),
				readerPod("young", time.Minute, "n1", no)},
			want: map[string]string{"old": no, "young": yes}},
		{name: "a reader whose BYOO collector is down hands over to the standby",
			pods: []*corev1.Pod{collectorDown(readerPod("old", time.Hour, "n1", yes)), readerPod("young", time.Minute, "n1", no)},
			want: map[string]string{"old": no, "young": yes}},
		{name: "with no Fluent Bit running the current reader keeps the mark",
			pods: []*corev1.Pod{fluentbitDown(readerPod("old", time.Hour, "n1", no), "CrashLoopBackOff"),
				fluentbitDown(readerPod("young", time.Minute, "n1", yes), "CrashLoopBackOff")},
			want: map[string]string{"old": no, "young": yes}},
		{name: "a replica without a node gets no mark",
			pods: []*corev1.Pod{readerPod("a", time.Hour, "n1", ""), readerPod("pending", time.Minute, "", "")},
			want: map[string]string{"a": yes}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, planLogReaders(tt.pods))
		})
	}
}

func TestEnsureLogReaders(t *testing.T) {
	ctx := context.Background()
	dep := func(fluentbit bool) *appsv1.Deployment {
		d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS}}
		d.Spec.Template.Spec.Containers = []corev1.Container{{Name: common.UtilsContainerName}}
		if fluentbit {
			d.Spec.Template.Spec.Containers = append(d.Spec.Template.Spec.Containers,
				corev1.Container{Name: common.FluentbitContainerName})
		}
		return d
	}
	run := func(t *testing.T, d *appsv1.Deployment, pods ...*corev1.Pod) map[string]string {
		t.Helper()
		objs := []client.Object{}
		for _, p := range pods {
			objs = append(objs, p)
		}
		c, _ := newFakeClient(mgrScheme, objs...)
		var current []*corev1.Pod
		for _, p := range pods {
			got := &corev1.Pod{}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(p), got))
			current = append(current, got)
		}
		require.NoError(t, (&Reconciler{Client: c}).ensureLogReaders(ctx, d, current))
		out := map[string]string{}
		for _, p := range pods {
			got := &corev1.Pod{}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(p), got))
			out[p.Name] = got.Annotations[common.FluentbitLogReaderAnnotation]
		}
		return out
	}

	t.Run("colocated replicas get one reader", func(t *testing.T) {
		got := run(t, dep(true), readerPod("a", time.Hour, "n1", ""), readerPod("b", time.Minute, "n1", ""))
		assert.Equal(t, map[string]string{"a": "true", "b": "false"}, got)
	})
	t.Run("a terminating reader hands over to the replica on its node", func(t *testing.T) {
		gone := readerPod("gone", time.Hour, "n1", "true")
		gone.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		gone.Finalizers = []string{"test"}
		got := run(t, dep(true), gone, readerPod("standby", time.Minute, "n1", "false"))
		assert.Equal(t, map[string]string{"gone": "true", "standby": "true"}, got)
	})
	t.Run("a Deployment without the Fluent Bit sidecar is left alone", func(t *testing.T) {
		got := run(t, dep(false), readerPod("a", time.Hour, "n1", ""), readerPod("b", time.Minute, "n1", ""))
		assert.Equal(t, map[string]string{"a": "", "b": ""}, got)
	})
	t.Run("a stale view writes nothing", func(t *testing.T) {
		a := readerPod("a", time.Hour, "n1", "")
		c, _ := newFakeClient(mgrScheme, a)
		stale := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), stale))
		fresh := stale.DeepCopy()
		fresh.Labels = map[string]string{"changed": "true"}
		require.NoError(t, c.Update(ctx, fresh))
		require.NoError(t, (&Reconciler{Client: c}).ensureLogReaders(ctx, dep(true), []*corev1.Pod{stale}))
		got := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), got))
		assert.NotContains(t, got.Annotations, common.FluentbitLogReaderAnnotation)
	})
}

func TestAddLogReaderSupport(t *testing.T) {
	spec := corev1.PodSpec{Containers: []corev1.Container{{Name: common.UtilsContainerName}, {Name: common.FluentbitContainerName}}}
	addMeteringLeaderSupport(&spec)
	addLogReaderSupport(&spec)
	addLogReaderSupport(&spec)
	var mounts []corev1.VolumeMount
	for _, c := range spec.Containers {
		if c.Name == common.FluentbitContainerName {
			mounts = c.VolumeMounts
		}
	}
	assert.Equal(t, []corev1.VolumeMount{{Name: utilsPodInfoVolume, MountPath: utilsPodInfoMountPath, ReadOnly: true}}, mounts,
		"the sidecar mounts the pod-info volume once, read-only")
}
