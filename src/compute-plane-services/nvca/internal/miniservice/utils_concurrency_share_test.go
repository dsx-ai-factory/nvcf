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
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

func sharePod(name string, age time.Duration, share string) *corev1.Pod {
	p := leaderTestPod(name, age, true, false)
	if share != "" {
		p.Annotations = map[string]string{UtilsConcurrencyShareAnnotation: share}
	}
	return p
}

func TestPlanConcurrencyShares(t *testing.T) {
	tests := []struct {
		name  string
		total int32
		pods  []*corev1.Pod
		want  map[string]int32
	}{
		{name: "new instance, odd total: the older replica gets the larger share", total: 5,
			pods: []*corev1.Pod{sharePod("b", time.Minute, ""), sharePod("a", time.Hour, "")},
			want: map[string]int32{"a": 3, "b": 2}},
		{name: "new instance, even total", total: 4,
			pods: []*corev1.Pod{sharePod("a", time.Hour, ""), sharePod("b", time.Minute, "")},
			want: map[string]int32{"a": 2, "b": 2}},
		{name: "total 3", total: 3,
			pods: []*corev1.Pod{sharePod("a", time.Hour, ""), sharePod("b", time.Minute, "")},
			want: map[string]int32{"a": 2, "b": 1}},
		{name: "survivor with the smaller share: the replacement gets the larger one", total: 5,
			pods: []*corev1.Pod{sharePod("survivor", time.Hour, "2"), sharePod("new", time.Second, "")},
			want: map[string]int32{"survivor": 2, "new": 3}},
		{name: "survivor with the larger share keeps it: the replacement gets the smaller one", total: 7,
			pods: []*corev1.Pod{sharePod("survivor", time.Hour, "4"), sharePod("new", time.Second, "")},
			want: map[string]int32{"survivor": 4, "new": 3}},
		{name: "two larger shares: the younger one is moved down", total: 5,
			pods: []*corev1.Pod{sharePod("a", time.Hour, "3"), sharePod("b", time.Minute, "3")},
			want: map[string]int32{"a": 3, "b": 2}},
		{name: "a share that is not one of the two values is replaced", total: 5,
			pods: []*corev1.Pod{sharePod("a", time.Hour, "9"), sharePod("b", time.Minute, "2")},
			want: map[string]int32{"a": 3, "b": 2}},
		{name: "total raised from 4 to 5 with both at 2: the older replica takes the larger share", total: 5,
			pods: []*corev1.Pod{sharePod("a", time.Hour, "2"), sharePod("b", time.Minute, "2")},
			want: map[string]int32{"a": 3, "b": 2}},
		{name: "one live replica alone gets the larger share", total: 5,
			pods: []*corev1.Pod{sharePod("a", time.Hour, "")},
			want: map[string]int32{"a": 3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := planConcurrencyShares(tt.total, tt.pods)
			assert.Equal(t, tt.want, got)
			var sum int32
			for _, v := range got {
				sum += v
			}
			if len(tt.pods) == 2 {
				assert.Equal(t, tt.total, sum, "the shares add up to the total")
			}
		})
	}
}

func TestEnsureUtilsConcurrencyShares(t *testing.T) {
	ctx := context.Background()
	dep := func(total string) *appsv1.Deployment {
		d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: haNS}}
		if total != "" {
			d.Annotations = map[string]string{utilsTotalConcurrencyAnnotation: total}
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
		require.NoError(t, (&Reconciler{Client: c}).ensureUtilsConcurrencyShares(ctx, d, current))
		out := map[string]string{}
		for _, p := range pods {
			got := &corev1.Pod{}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(p), got))
			out[p.Name] = got.Annotations[UtilsConcurrencyShareAnnotation]
		}
		return out
	}

	t.Run("writes 3 and 2 for a total of 5", func(t *testing.T) {
		got := run(t, dep("5"), sharePod("a", time.Hour, ""), sharePod("b", time.Minute, ""))
		assert.Equal(t, map[string]string{"a": "3", "b": "2"}, got)
	})
	t.Run("a terminating replica is skipped and the replacement takes its share", func(t *testing.T) {
		gone := sharePod("gone", time.Hour, "3")
		gone.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		gone.Finalizers = []string{"test"}
		got := run(t, dep("5"), gone, sharePod("survivor", 30*time.Minute, "2"), sharePod("new", time.Second, ""))
		assert.Equal(t, map[string]string{"gone": "3", "survivor": "2", "new": "3"}, got)
	})
	t.Run("a Deployment without the total is left alone", func(t *testing.T) {
		got := run(t, dep(""), sharePod("a", time.Hour, ""), sharePod("b", time.Minute, ""))
		assert.Equal(t, map[string]string{"a": "", "b": ""}, got)
	})
	t.Run("nothing to write when the shares are already right", func(t *testing.T) {
		a, b := sharePod("a", time.Hour, "2"), sharePod("b", time.Minute, "2")
		writes := 0
		c, _ := newFakeClientWithInterceptors(mgrScheme, interceptor.Funcs{
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch,
				opts ...client.PatchOption) error {
				writes++
				return cl.Patch(ctx, obj, patch, opts...)
			},
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				writes++
				return cl.Update(ctx, obj, opts...)
			},
		}, a, b)
		var current []*corev1.Pod
		for _, p := range []*corev1.Pod{a, b} {
			got := &corev1.Pod{}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(p), got))
			current = append(current, got)
		}
		require.NoError(t, (&Reconciler{Client: c}).ensureUtilsConcurrencyShares(ctx, dep("4"), current))
		assert.Zero(t, writes)
	})
	t.Run("a replica deleted before the write is skipped and not reported as set", func(t *testing.T) {
		gone, kept := sharePod("gone", time.Hour, ""), sharePod("kept", time.Minute, "")
		c, _ := newFakeClient(mgrScheme, kept)
		current := []*corev1.Pod{gone.DeepCopy()}
		got := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(kept), got))
		current = append(current, got)
		var logged []string
		lctx := logf.IntoContext(ctx, funcr.New(func(_, args string) { logged = append(logged, args) }, funcr.Options{}))
		require.NoError(t, (&Reconciler{Client: c}).ensureUtilsConcurrencyShares(lctx, dep("5"), current))
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(kept), got))
		assert.Equal(t, "2", got.Annotations[UtilsConcurrencyShareAnnotation], "the remaining replica still gets its share")
		for _, l := range logged {
			assert.NotContains(t, l, `"pod"="gone"`, "a replica that got nothing is not reported as set")
		}
		assert.NotEmpty(t, logged, "the remaining replica's share is logged")
	})
	t.Run("a stale view writes nothing", func(t *testing.T) {
		a := sharePod("a", time.Hour, "")
		c, _ := newFakeClient(mgrScheme, a)
		stale := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), stale))
		fresh := stale.DeepCopy()
		fresh.Labels = map[string]string{"changed": "true"}
		require.NoError(t, c.Update(ctx, fresh))
		require.NoError(t, (&Reconciler{Client: c}).ensureUtilsConcurrencyShares(ctx, dep("5"), []*corev1.Pod{stale}))
		got := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(a), got))
		assert.NotContains(t, got.Annotations, UtilsConcurrencyShareAnnotation)
	})
}
