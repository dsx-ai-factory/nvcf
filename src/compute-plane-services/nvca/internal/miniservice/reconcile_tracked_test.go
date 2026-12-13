/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package mscontroller

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/function"
)

// fixedReValClient returns the same valid render on every call and counts the calls.
type fixedReValClient struct {
	out   []byte
	calls int
}

func (c *fixedReValClient) Render(context.Context, HelmReValRenderInput) (HelmReValRenderOutput, error) {
	c.calls++
	return HelmReValRenderOutput{Valid: ptr.To(true), Output: c.out}, nil
}

// trackedRenderWithUtilsDeployment is a chart render with a ConfigMap and a Deployment named like the utils Deployment.
func trackedRenderWithUtilsDeployment(t *testing.T) []byte {
	t.Helper()
	var objs []json.RawMessage
	require.NoError(t, json.Unmarshal(newUpdateRenderedData(t, "updated-workload-cm", "v2"), &objs))
	dep, err := json.Marshal(&appsv1.Deployment{
		TypeMeta:   metav1.TypeMeta{APIVersion: appsv1.SchemeGroupVersion.String(), Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName},
	})
	require.NoError(t, err)
	out, err := json.Marshal(append(objs, dep))
	require.NoError(t, err)
	return out
}

// trackedHADeployment is the infra-owned utils Deployment of ms, as NVCA applies it.
func trackedHADeployment(ms *v1alpha1.MiniService) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: UtilsDeploymentName, Namespace: ms.Spec.Namespace, UID: "utils-dep-uid",
			Annotations:     map[string]string{nvcatypes.InfraObjectAnnotationKey: "true"},
			OwnerReferences: []metav1.OwnerReference{ctrlRef("MiniService", ms.Name, ms.UID)}},
		Spec: appsv1.DeploymentSpec{Replicas: ptr.To(int32(2))},
	}
}

// TestUpdateCollidingWithTheUtilsDeploymentIsNotStoredForCleanup checks that a workload update whose render collides
// with the utils Deployment of an HA instance is rejected before the render is stored, so a later cleanup does not take
// the utils Deployment for a chart object, and that retries do not render the rejected values again.
func TestUpdateCollidingWithTheUtilsDeploymentIsNotStoredForCleanup(t *testing.T) {
	ctx := newTestContext()
	ms := newUpdateMiniService(`{"key":"value-v2"}`)
	recordUtilsHA(ms, utilsHARecord{Replicas: 2, DeploymentUID: "utils-dep-uid"})
	depKey := client.ObjectKey{Namespace: updateTestNamespace, Name: UtilsDeploymentName}

	depDeletes := 0
	c, _ := newFakeClientWithInterceptors(mgrScheme, interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok && client.ObjectKeyFromObject(obj) == depKey {
				// Deleting the utils Deployment is denied, so every attempt is visible and the Deployment stays.
				depDeletes++
				return apierrors.NewForbidden(appsv1.Resource("deployments"), depKey.Name, errors.New("denied"))
			}
			return c.Delete(ctx, obj, opts...)
		},
	}, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: updateTestNamespace}}, trackedHADeployment(ms))
	r := newUpdateTestReconciler(t, c, mgrScheme)
	reval := &fixedReValClient{out: trackedRenderWithUtilsDeployment(t)}
	r.ReValClient = reval
	r.failedWorkloadUpdateRevisionCache = map[string]error{}
	icmsReq := newUpdateICMSRequest(true)

	for range 2 {
		_, err := r.doUpdateWorkload(ctx, ms, icmsReq)
		require.ErrorIs(t, err, errUtilsDeploymentKeyReserved)
		assert.False(t, isTerminal(err), "the running instance is not failed")
		assert.Equal(t, v1alpha1.MiniServiceInstalling, ms.Status.Phase)
		assert.Nil(t, ms.Status.RenderDetails, "the rejected render is not stored")
		_, found, err := r.getRenderedData(ctx, ms)
		require.NoError(t, err)
		assert.False(t, found)
	}
	assert.Equal(t, 1, reval.calls, "the rejected values are not rendered again on retry")

	// The instance is deleted. Stopping the replicas fails, so cleanup goes on to the chart objects: the utils
	// Deployment is not one of them.
	ms.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	ms.Finalizers = []string{finalizer}
	_, err := r.doCleanup(ctx, ms)
	require.NoError(t, err)
	assert.Equal(t, 1, depDeletes, "only the utils stop step deletes the utils Deployment")
	if cc := meta.FindStatusCondition(ms.Status.Conditions, v1alpha1.MiniServiceConditionCleanupSuccessful); cc != nil {
		assert.NotContains(t, cc.Message, UtilsDeploymentName+";", "the utils Deployment is not a pending chart object")
	}
	require.NoError(t, r.Client.Get(ctx, depKey, &appsv1.Deployment{}))
}

// TestInstallCollidingWithAnExistingUtilsDeploymentIsNotStored checks that an install pass whose fresh render collides
// with the utils Deployment of the instance fails before the render is stored.
func TestInstallCollidingWithAnExistingUtilsDeploymentIsNotStored(t *testing.T) {
	ctx := newTestContext()
	ms := newUpdateMiniService(`{"key":"value-v2"}`)
	ms.Status.Revision = 0
	c, _ := newFakeClient(mgrScheme, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: updateTestNamespace}},
		trackedHADeployment(ms))
	r := newUpdateTestReconciler(t, c, mgrScheme)
	r.ReValClient = &fixedReValClient{out: trackedRenderWithUtilsDeployment(t)}
	icmsReq := trackedFunctionRequest(newUpdateICMSRequest(false))

	_, err := r.doInstall(ctx, ms, icmsReq)
	require.Error(t, err)
	assert.True(t, isTerminal(err), "got %v", err)
	assert.ErrorContains(t, err, "utils HA reserves")
	assert.Nil(t, ms.Status.RenderDetails, "the rejected render is not stored")
	_, found, err := r.getRenderedData(ctx, ms)
	require.NoError(t, err)
	assert.False(t, found)
}

// TestInstallCollisionFoundLateDropsTheStoredRender checks that a collision found only when the install pass decided on
// the utils Deployment drops the render stored earlier in the pass, for example when the cache had not delivered the
// Deployment at the first check. A bare-pod instance keeps the name available to the chart and its render.
func TestInstallCollisionFoundLateDropsTheStoredRender(t *testing.T) {
	ctx := newTestContext()
	setup := func(t *testing.T) (*Reconciler, *v1alpha1.MiniService, []client.Object) {
		t.Helper()
		ms := newUpdateMiniService(`{"key":"value-v2"}`)
		ms.Status.Revision = 0
		c, _ := newFakeClient(mgrScheme)
		r := newUpdateTestReconciler(t, c, mgrScheme)
		data := trackedRenderWithUtilsDeployment(t)
		require.NoError(t, r.saveRenderedData(ctx, ms, data))
		objs, _, _, err := decodeObjects(ctx, r.Decoder, data)
		require.NoError(t, err)
		return r, ms, objs
	}

	t.Run("HA Deployment: rejected and the render dropped", func(t *testing.T) {
		r, ms, objs := setup(t)
		err := r.rejectInstallUtilsDeploymentCollision(ctx, ms, utilsInfra{Deployment: trackedHADeployment(ms)}, objs)
		require.Error(t, err)
		assert.True(t, isTerminal(err), "got %v", err)
		assert.Nil(t, ms.Status.RenderDetails, "the rejected render is dropped")
		ms.Status.RenderDetails = &v1alpha1.RenderDetailsStatus{Hash: "stale"}
		_, found, err := r.getRenderedData(ctx, ms)
		require.NoError(t, err)
		assert.False(t, found, "the cache entry is gone too")
	})
	t.Run("bare pod: accepted and the render kept", func(t *testing.T) {
		r, ms, objs := setup(t)
		require.NoError(t, r.rejectInstallUtilsDeploymentCollision(ctx, ms, utilsInfra{Apply: &corev1.Pod{}}, objs))
		_, found, err := r.getRenderedData(ctx, ms)
		require.NoError(t, err)
		assert.True(t, found)
	})
}

// TestFailedUpdateKeepsTheUtilsReplicaHealthCurrent checks that a workload update whose preparation fails, or that is
// rejected, still refreshes the replica health of an HA instance, which stays in Installing where the status path does
// not run, in both status modes.
func TestFailedUpdateKeepsTheUtilsReplicaHealthCurrent(t *testing.T) {
	now := time.Now()
	for _, byWorker := range []bool{false, true} {
		name := "aggressive mode"
		if byWorker {
			name = "worker readiness mode"
		}
		t.Run(name+": preparation fails", func(t *testing.T) {
			ms := statusMS(byWorker, `{"replicas":2,"deploymentUID":"status-dep-uid"}`)
			ms.Status.Phase, ms.Status.Revision = v1alpha1.MiniServiceInstalling, 2
			objs := append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now), failingReplica("utils-h1-b", now))
			r, ctx, icmsReq := statusReconciler(t, ms, now, nil, objs...)

			// The ICMSRequest has no launch specification: preparation fails with a terminal error, returned as a plain
			// one.
			_, err := r.doUpdateWorkload(ctx, ms, icmsReq)
			require.Error(t, err)
			assert.False(t, isTerminal(err))
			assert.Equal(t, v1alpha1.MiniServiceInstalling, ms.Status.Phase)
			degraded := cond(ms, ConditionUtilsReplicasDegraded)
			require.NotNil(t, degraded, "the replica health is refreshed")
			assert.Equal(t, metav1.ConditionTrue, degraded.Status, "1 of 2 replicas serves")
		})
		t.Run(name+": a recovered replica clears the degraded condition; the update is rejected", func(t *testing.T) {
			ms := statusMS(byWorker, `{"replicas":2,"deploymentUID":"status-dep-uid"}`)
			ms.Status.Phase, ms.Status.Revision = v1alpha1.MiniServiceInstalling, 2
			setUtilsReplicasDegraded(ms, utilsReplicasSummary{Desired: 2, Serving: 1, Failed: 1}, "")
			require.Equal(t, metav1.ConditionTrue, cond(ms, ConditionUtilsReplicasDegraded).Status)
			objs := append(ownedUtilsDeployment(), servingReplica("utils-h1-a", now), servingReplica("utils-h1-b", now))
			r, ctx, icmsReq := statusReconciler(t, ms, now, nil, objs...)
			r.ReValClient = &fixedReValClient{out: trackedRenderWithUtilsDeployment(t)}
			r.failedWorkloadUpdateRevisionCache = map[string]error{}
			ms.Status.RenderDetails = nil
			trackedFunctionRequest(icmsReq)

			_, err := r.doUpdateWorkload(ctx, ms, icmsReq)
			require.ErrorIs(t, err, errUtilsDeploymentKeyReserved)
			assert.Equal(t, metav1.ConditionFalse, cond(ms, ConditionUtilsReplicasDegraded).Status,
				"both replicas serve")
		})
	}
}

// TestInstallingInstanceWithoutABarePodRecord checks the utils form chosen for an installing instance that has no bare
// pod record, with HA allowed. An instance from a build that did not record the form keeps a bare pod that still exists
// and gets the record after the apply, so a later loss of the pod keeps the bare form. A current-build instance whose
// apply failed before the bare pod existed has no record and no utils object, so it gets the form of a new instance.
func TestInstallingInstanceWithoutABarePodRecord(t *testing.T) {
	log := logr.Discard()
	enabled := ControllerOptions{UtilsHAMode: UtilsHAModePreferred, WorkerIdentityEnabled: true}
	barePod := func() *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: common.UtilsPodName, Namespace: haNS}}
	}
	run := func(t *testing.T, ms *v1alpha1.MiniService, objs ...client.Object) (*Reconciler, utilsInfra) {
		t.Helper()
		c, _ := newFakeClient(mgrScheme, objs...)
		r := &Reconciler{ControllerOptions: enabled, Client: c}
		ui, err := r.utilsInfraObject(context.Background(), log, ms, preparedUtilsPod("6"))
		require.NoError(t, err)
		require.False(t, ui.Requeue)
		return r, ui
	}

	t.Run("older build, bare pod present: kept and recorded", func(t *testing.T) {
		ms := haMS()
		ms.Status.Phase = v1alpha1.MiniServiceInstalling
		r, ui := run(t, ms, barePod())
		_, bare := ui.Apply.(*corev1.Pod)
		require.True(t, bare, "got %T", ui.Apply)
		assert.Nil(t, ui.Deployment)
		r.recordBareUtilsPodAfterApply(context.Background(), ms, ui, nil)
		assert.True(t, recordedBareUtilsPod(ms))

		// The pod is lost before the install completes: the record keeps the bare form.
		_, again := run(t, ms)
		_, bare = again.Apply.(*corev1.Pod)
		assert.True(t, bare, "got %T", again.Apply)
	})
	t.Run("current build, bare pod recorded and missing: bare pod again", func(t *testing.T) {
		ms := haMS()
		ms.Status.Phase = v1alpha1.MiniServiceInstalling
		recordBareUtilsPod(ms)
		_, ui := run(t, ms)
		_, bare := ui.Apply.(*corev1.Pod)
		assert.True(t, bare, "got %T", ui.Apply)
	})
	t.Run("current build, apply failed before the bare pod existed: no record, new instance form", func(t *testing.T) {
		ms := haMS()
		ms.Status.Phase = v1alpha1.MiniServiceInstalling
		r, first := run(t, ms)
		bareFirst := first
		bareFirst.Apply, bareFirst.Deployment = barePod(), nil
		r.recordBareUtilsPodAfterApply(context.Background(), ms, bareFirst, errors.New("apply failed"))
		assert.False(t, recordedBareUtilsPod(ms), "a bare pod the API server does not hold is not recorded")
		_, ok := first.Apply.(*appsv1.Deployment)
		assert.True(t, ok, "no utils object exists: the HA Deployment, got %T", first.Apply)
	})
}

// trackedFunctionRequest turns icmsReq into a function creation request whose launch specification decodes.
func trackedFunctionRequest(icmsReq *nvcav2beta1.ICMSRequest) *nvcav2beta1.ICMSRequest {
	b64 := func(v string) string { return base64.StdEncoding.EncodeToString([]byte(v)) }
	auths := `{"auths":{"registry.example.test":{"auth":"` + b64("test-user:"+"test-pass") + `"}}}`
	icmsReq.Spec.Action = common.FunctionCreationAction
	icmsReq.Spec.FunctionDetails = function.Details{FunctionID: "function-id", FunctionVersionID: "function-version-id"}
	icmsReq.Spec.CreationMsgInfo.Action = common.FunctionCreationAction
	icmsReq.Spec.CreationMsgInfo.TaskLaunchSpecification = nil
	icmsReq.Spec.CreationMsgInfo.FunctionLaunchSpecification = &function.LaunchSpecification{
		EnvironmentB64: b64(strings.Join([]string{
			common.UtilsImageEnv + "=registry.example.test/utils:latest",
			common.InitImageEnv + "=registry.example.test/init:latest",
			"INFERENCE_PORT=8000",
			"CONTAINER_REGISTRIES_CREDENTIALS=" + b64(`{"k8sSecrets":[`+auths+`]}`),
			"SIDECAR_REGISTRY_CREDENTIAL=" + b64(auths),
		}, "\n")),
		ICMSEnvironment: "test",
		CloudProvider:   "ON_PREM",
		HelmChartLaunchSpecification: &common.HelmChartLaunchSpecification{
			HelmChartURL: "https://charts.example.test/sample.tgz",
		},
	}
	return icmsReq
}

// TestRejectedRenderDoesNotBlockAnotherChartURL checks that a render rejected for one chart URL is not returned for
// another chart URL with the same Helm values: the failed render cache key covers both.
func TestRejectedRenderDoesNotBlockAnotherChartURL(t *testing.T) {
	ctx := newTestContext()
	ms := newUpdateMiniService(`{"key":"value-v2"}`)
	recordUtilsHA(ms, utilsHARecord{Replicas: 2, DeploymentUID: "utils-dep-uid"})
	c, _ := newFakeClient(mgrScheme, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: updateTestNamespace}},
		trackedHADeployment(ms))
	r := newUpdateTestReconciler(t, c, mgrScheme)
	reval := &fixedReValClient{out: trackedRenderWithUtilsDeployment(t)}
	r.ReValClient = reval
	r.failedWorkloadUpdateRevisionCache = map[string]error{}
	icmsReq := newUpdateICMSRequest(true)

	_, _, _, _, _, err := r.prepareUpdateWorkload(ctx, ms, icmsReq)
	require.ErrorIs(t, err, errUtilsDeploymentKeyReserved)
	require.Equal(t, 1, reval.calls)

	// Only the chart URL changes. The new chart does not render the utils Deployment.
	ms.Spec.HelmChartConfig.URL = "https://helm.ngc.nvidia.com/myorg/charts/foo-2.0.0.tgz"
	reval.out = newUpdateRenderedData(t, "updated-workload-cm", "v2")
	objs, _, _, _, _, err := r.prepareUpdateWorkload(ctx, ms, icmsReq)
	require.NoError(t, err, "the rejection of the first chart URL is not returned")
	assert.Equal(t, 2, reval.calls, "the new chart URL is rendered")
	assert.Len(t, objs, 1)
}

// TestReconcileFinalWriteKeepsAGrantItsViewMissed checks the status base of a pass. Reconcile reads a MiniService view
// that misses a grant an earlier pass recorded (the cache lags), and its workload update applies the workload config,
// which moves the pass's resourceVersion past that grant without refreshing the status. The final status write, which
// replaces the conditions whole, must not drop the grant: it is checked against the version the pass read, so the pass
// conflicts and runs again.
func TestReconcileFinalWriteKeepsAGrantItsViewMissed(t *testing.T) {
	ctx := newTestContext()
	const workloadObjName = "workload-cm"
	configYAML := "featureFlags:\n  " + featureflag.StatusByWorkerReadiness + ": true\n"
	r, req := setupUpdateReconcileForWorkloadConfig(t, nil,
		newUpdateRenderedDataWithWorkloadConfig(t, workloadObjName, "v2", configYAML), workloadObjName)
	r.WorkerIdentityEnabled = true // HA utils, and so grants, exist only on such an agent
	stale := &v1alpha1.MiniService{}
	require.NoError(t, r.Client.Get(ctx, req.NamespacedName, stale))
	now := time.Now().UTC()
	granted := meteringGrant{Pod: "uid-a", From: now.Add(-time.Minute), To: now.Add(time.Minute)}
	stored := stale.DeepCopy()
	setMeteringGrant(stored, granted)
	require.NoError(t, r.Client.Status().Update(ctx, stored))

	raw := r.Client.(client.WithWatch)
	r.apiReader = raw
	r.Client = interceptor.NewClient(raw, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
			opts ...client.GetOption) error {
			if ms, ok := obj.(*v1alpha1.MiniService); ok {
				stale.DeepCopyInto(ms) // the cache has not delivered the grant yet
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Patch: applyMovesVersion,
	})

	res, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.True(t, res.Requeue, "the stale pass runs again")
	got := &v1alpha1.MiniService{}
	require.NoError(t, raw.Get(ctx, req.NamespacedName, got))
	require.True(t, got.Spec.WorkloadConfig.IsFeatureFlagEnabled(featureflag.StatusByWorkerReadiness),
		"the workload config was applied")
	g, ok := meteringGrantOf(got)
	require.True(t, ok, "the grant is kept")
	assert.True(t, g.equal(granted), "got %s", g)
}
