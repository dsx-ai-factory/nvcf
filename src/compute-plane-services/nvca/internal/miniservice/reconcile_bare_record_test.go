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
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	nvresourcev1beta1 "github.com/NVIDIA/k8s-dra-driver-gpu/api/nvidia.com/resource/v1beta1"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/function"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/icms"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/metrics"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/miniservice/chartcache"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/otel"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	k8smock "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil/mock"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	nvcav2beta1 "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v2beta1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	featureflagmock "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag/mock"
	fakenodefeatures "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/nodefeatures/fake"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/nvca/enforce"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

func testReconcileBareUtilsRecord(t *testing.T, podExists bool, failCreate func(client.Object) bool) *v1alpha1.MiniService {
	helmObjs := []client.Object{
		&appsv1.Deployment{
			TypeMeta:   metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
			ObjectMeta: metav1.ObjectMeta{Name: "foo"},
			Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "test", Image: "nvcr.io/foo/bar:baz", Command: []string{"yes"}}},
			}}},
		},
	}

	ctx := newTestContext()
	testScheme := mgrScheme

	nfClient := &fakenodefeatures.Client{
		BackendGPUs: []nvcatypes.BackendGPU{{
			Name: "GB200",
			InstanceTypes: []nvcatypes.InstanceType{
				{
					Name:            "AWS.GPU.GB200",
					FullName:        "NVIDIA-GB200",
					Description:     "One Nvidia ada GPU",
					Default:         true,
					CPU:             resource.MustParse("4"),
					SystemMemory:    resource.MustParse("28Gi"),
					GPUCount:        4,
					GPUMemoryPerGPU: resource.MustParse("48Gi"),
					OS:              "linux",
					DriverVersion:   "535.135.05",
					CPUArch:         "amd64",
					Storage:         resource.MustParse("180Gi"),
					NodeCount:       3,
				},
			},
		}},
	}
	regITCache := icms.NewRegistrationInstanceTypeCache()
	regITCache.Put(nvcatypes.BackendGPUs(nfClient.BackendGPUs).ToRegistration(true, corev1.ResourceList{}))

	r := &Reconciler{
		ControllerOptions: ControllerOptions{
			SystemNamespace:      "nvca-system",
			ICMSRequestNamespace: "nvcf-backend",
			K8sVersion:           "1.34.1",
			FeatureFlagFetcher: &featureflagmock.Fetcher{
				EnabledFFs: []*featureflag.FeatureFlag{
					featureflag.HelmRBACEnforcement,
					featureflag.HelmResourceConstraints,
					featureflag.EnforceHelmFunctionResourceLimits,
					featureflag.InfraResourceOverhead,
					&featureflag.HelmSharedStorage.FeatureFlag,
					featureflag.MiniServiceRevisionHistory,
				},
				EnabledAttrs: []*featureflag.Attribute{
					featureflag.AttrNVLinkOptimized,
				},
			},
			K8sTimeConfig:  (&k8sutil.TimeConfig{}).Complete(),
			OverheadGetter: enforce.NoOpInfraOverheadGetter,
			Metrics:        metrics.NewDefaultMetrics("test-nca-id", "test-cluster", "test-group", "test-version", metrics.WithRegisterer(prometheus.NewRegistry())),
		},
		Decoder:               serializer.NewCodecFactory(testScheme).UniversalDeserializer(),
		NFClient:              nfClient,
		tracer:                otel.NewTracer(),
		eventRecorder:         record.NewFakeRecorder(256),
		chartCache:            chartcache.New(t.TempDir()),
		regITCache:            regITCache,
		now:                   time.Now,
		newPermissionsChecker: newFakePermissionsChecker,
	}
	r.statusCheckers = r.makeStatusCheckers()
	// Impersonation can't be mocked using the fake client.
	// Envtest handles this.
	r.newImpersonatingClient = func(_ string) (client.Client, error) {
		return r.Client, nil
	}

	r.cfg.Agent.SharedStorage.Server.Image = "smb:latest"
	err := k8sutil.SetConfigDefaultResources(&r.cfg)
	require.NoError(t, err)

	err = r.chartCache.Start(ctx)
	require.NoError(t, err)

	objBytes, err := json.MarshalIndent(helmObjs, "", "  ")
	require.NoError(t, err)
	wantRevalErr := new(error)
	rvClient := newFakeReValClient(t, objBytes, wantRevalErr)
	r.ReValClient = rvClient

	envs := []corev1.EnvVar{
		{Name: "BYOO_OTEL_COLLECTOR_CONTAINER", Value: "registry.example.test/nvcf-core/byoo-otel-collector:1.2.3"},
		{Name: common.ContainerRegistriesCredentialsEnv, Value: fakeRegistryAuth("registry.example.test", true)},
		{Name: "FUNCTION_NAME", Value: "my-func"},
		{Name: "HELM_CHART_INFERENCE_SERVICE_NAME", Value: "myservice"},
		{Name: common.HelmRegistriesCredentialsEnv, Value: fakeRegistryAuth("helm.ngc.nvidia.com", true)},
		{Name: "ESS_AGENT_CONTAINER", Value: "nvcr.io/nv-cf/nvcf-core/ess-agent:1.0.0"},
		{Name: "INFERENCE_CONTAINER_ENV", Value: "W3sia2V5IjoiSU5GRVJFTkNFX0VOVl9LRVkiLCJ2YWx1ZSI6ImluZmVyZW5jZV92YWx1ZSJ9XQ=="},
		{Name: "INFERENCE_HEALTH_ENDPOINT", Value: "/v2/health/ready"},
		{Name: "INFERENCE_HEALTH_EXPECTED_RESPONSE_CODE", Value: "200"},
		{Name: "INFERENCE_HEALTH_PORT", Value: "50051"},
		{Name: "INFERENCE_PORT", Value: "50051"},
		{Name: "INFERENCE_PROTOCOL", Value: "GRPC"},
		{Name: "INFERENCE_URL", Value: "/grpc"},
		{Name: "INIT_CONTAINER", Value: "registry.example.test/nvcf-core/nvcf_worker_init:0.24.10"},
		{Name: "MAX_REQUEST_CONCURRENCY", Value: "1"},
		{Name: "NVCF_FQDN", Value: "https://api.example.test"},
		{Name: "NVCF_FQDN_GRPC", Value: "https://grpc.example.test"},
		{Name: "NVCF_FQDN_NATS", Value: "tls://nats.example.test:4222"},
		{Name: "NVCF_WORKER_TOKEN", Value: "tok"},
		{Name: "OTEL_CONTAINER", Value: "registry.example.test/nvcf-core/opentelemetry-collector:0.74.0"},
		{Name: "OTEL_EXPORTER_OTLP_ENDPOINT", Value: "https://otel.example.test:8282"},
		{Name: "SECRETS_ASSERTION_TOKEN", Value: fakeAssertionToken()},
		{Name: common.SidecarRegistryCredentialEnv, Value: fakeRegistryAuth("registry.example.test", false)},
		{Name: "TRACING_ACCESS_TOKEN", Value: "trace-tok-1"},
		{Name: "UTILS_CONTAINER", Value: "registry.example.test/nvcf-core/nvcf_worker_utils:2.21.4"},
	}

	sr := &nvcav2beta1.ICMSRequest{}
	sr.Name = "sr-foo"
	sr.Namespace = r.ICMSRequestNamespace
	sr.Spec = nvcav2beta1.ICMSRequestSpec{
		FunctionDetails: function.Details{
			FunctionID:        "funcid-1",
			FunctionVersionID: "funcverid-1",
			FunctionType:      "DEFAULT",
		},
		Action:         common.FunctionCreationAction,
		NCAId:          "ncaid-1",
		RequestID:      "reqid1",
		MessageBatchID: "mbatchid1",
		CreationMsgInfo: nvcav2beta1.ICMSCreationMessageInfo{
			CreationQueueMessageMetadata: common.CreationQueueMessageMetadata{
				Action:            common.FunctionCreationAction,
				RequestID:         "reqid1",
				MessageBatchID:    "mbatchid1",
				InstanceType:      "AWS.GPU.GB200",
				InstanceTypeName:  "AWS.GPU.GB200_1x",
				InstanceTypeValue: "AWS.GPU.GB200",
				GPUType:           "GB200",
				RequestedGPUCount: 1,
				InstanceCount:     1,
				NCAID:             "ncaid-1",
			},
			FunctionLaunchSpecification: &function.LaunchSpecification{
				CloudProvider:   "AWS",
				ICMSEnvironment: "prod",
				GPUName:         "GB200",
				HelmChartLaunchSpecification: &common.HelmChartLaunchSpecification{
					HelmChartURL: "https://helm.ngc.nvidia.com/myorg/myteam/charts/image-segmentation-1.0.3.tgz",
					Values:       []byte(`{"foo":{"bar":"baz"}}`),
				},
			},
		},
	}
	cmInfo := sr.Spec.CreationMsgInfo
	launchSpec := cmInfo.FunctionLaunchSpecification

	// Set envs from ICMS request to align values.
	envs = append(envs, []corev1.EnvVar{
		{Name: "ATTACHED_GPU_COUNT", Value: fmt.Sprint(cmInfo.CreationQueueMessageMetadata.RequestedGPUCount)},
		{Name: "CLOUD_PROVIDER", Value: launchSpec.CloudProvider},
		{Name: "FUNCTION_ID", Value: sr.Spec.FunctionDetails.FunctionID},
		{Name: "FUNCTION_VERSION_ID", Value: sr.Spec.FunctionDetails.FunctionVersionID},
		{Name: "GPU_NAME", Value: launchSpec.GPUName},
		{Name: "NCA_ID", Value: cmInfo.CreationQueueMessageMetadata.NCAID},
	}...)

	launchSpec.EnvironmentB64 = encodeEnvsForLaunchSpec(envs)

	msName := "miniservice"
	internalObjLabels := map[string]string{
		nvcatypes.NCAIDKey:                  nvcatypes.MakeNCAIDLabelValue(sr.Spec.NCAId),
		nvcatypes.NCAIDUpperKey:             nvcatypes.MakeNCAIDLabelValue(sr.Spec.NCAId),
		nvcatypes.FunctionIDKey:             sr.Spec.FunctionDetails.FunctionID,
		nvcatypes.FunctionIDUpperKey:        sr.Spec.FunctionDetails.FunctionID,
		nvcatypes.FunctionVersionIDKey:      sr.Spec.FunctionDetails.FunctionVersionID,
		nvcatypes.FunctionVersionIDUpperKey: sr.Spec.FunctionDetails.FunctionVersionID,
		nvcatypes.GPUNameKey:                sr.Spec.CreationMsgInfo.GPUType,
		nvcatypes.MessageBatchIDKey:         sr.Spec.MessageBatchID,
		nvcatypes.ICMSRequestIDKey:          sr.Spec.RequestID,
		miniserviceNameLabel:                msName,
	}
	internalObjAnnotations := map[string]string{
		nvcatypes.NCAIDKey:         sr.Spec.NCAId,
		nvcatypes.InstanceCountKey: fmt.Sprint(sr.Spec.CreationMsgInfo.InstanceCount),
		nvcatypes.ClusterGroupKey:  sr.Spec.CreationMsgInfo.ClusterGroup,
		nvcatypes.ICMSRequestIDKey: sr.Spec.RequestID,
	}
	hcCfg, err := common.ExtractHelmConfiguration(launchSpec.EnvironmentB64, launchSpec.HelmChartLaunchSpecification)
	require.NoError(t, err)

	ms := &v1alpha1.MiniService{}
	ms.Name = "miniservice"
	ms.Labels = internalObjLabels
	ms.Annotations = internalObjAnnotations
	ms.Spec = v1alpha1.MiniServiceSpec{
		Namespace:       sr.Name,
		ICMSRequestName: sr.Name,
		HelmChartConfig: hcCfg,
	}

	objs := []client.Object{
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: r.ICMSRequestNamespace},
		},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{Name: r.SystemNamespace},
		},
		&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: instanceRBACConfigMapName, Namespace: r.SystemNamespace},
			Data: map[string]string{
				instanceRoleName: `
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
rules:
- apiGroups: [""]
  apiVersions: ["v1"]
  resources: ["pods", "services", "secrets"]
  verbs: ["*"]
- apiGroups: ["apps"]
  apiVersions: ["v1"]
  resources: ["deployments"]
  verbs: ["*"]
- apiGroups: ["rbac.authorization.k8s.io"]
  apiVersions: ["v1"]
  resources: ["roles", "rolebindings"]
  verbs: ["*"]
`,
			},
		},
	}

	objs = append(objs, k8smock.NewNetworkPolicyConfigMap(r.SystemNamespace))

	crClient, _ := newFakeClient(testScheme, append(objs, sr, ms)...)
	failing := false
	injected := errors.New("injected create failure")
	r.Client = interceptor.NewClient(crClient.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if failing && failCreate(obj) {
				return injected
			}
			return c.Create(ctx, obj, opts...)
		},
	})

	createNamespaceDefaultSA(t, ctx, r, ms)

	req := reconcile.Request{}
	req.Name = ms.Name
	gotRes, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.Equal(t, reconcile.Result{}, gotRes)

	err = r.Client.Get(ctx, client.ObjectKeyFromObject(ms), ms)
	require.NoError(t, err)
	assert.Equal(t, v1alpha1.MiniServiceInstalling, ms.Status.Phase)

	sharedStorageST := &nvcav2beta1.StorageRequest{}
	err = r.Client.Get(ctx, client.ObjectKey{Name: "shared-storage", Namespace: ms.Spec.Namespace}, sharedStorageST)
	require.NoError(t, err)
	sharedStorageST.Status.Phase = nvcav2beta1.StorageReady
	sharedStorageST.Status.SharedStorage = &nvcav2beta1.SharedStorageStatus{
		KNS: nvcav2beta1.SharedStorageTypeStatus{
			ReadOnlyPVCName:  "test-kns-ropvc",
			ReadWritePVCName: "test-kns-rwpvc",
		},
		Secrets: nvcav2beta1.SharedStorageTypeStatus{
			ReadOnlyPVCName:  "test-secrets-ropvc",
			ReadWritePVCName: "test-secrets-rwpvc",
		},
	}
	err = r.Client.Status().Update(ctx, sharedStorageST)
	require.NoError(t, err)

	if podExists {
		// An earlier pass created the bare utils pod, and its status was not saved (for example NVCA restarted).
		require.NoError(t, crClient.Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: common.UtilsPodName, Namespace: ms.Spec.Namespace}}))
	}
	// The install pass applies the infrastructure. The utils pod has the highest weight, so it is created last.
	failing = true
	_, err = r.Reconcile(ctx, req)
	require.ErrorIs(t, err, injected, "the install pass reaches the selected create and fails on it")
	got := &v1alpha1.MiniService{}
	require.NoError(t, r.Client.Get(ctx, client.ObjectKeyFromObject(ms), got))
	return got
}

// TestReconcile_Function_RecordsTheBareUtilsPodForm drives the install through Reconcile: the bare form is recorded
// once the bare utils pod exists, also when an apply fails while it exists, and not before the pod exists.
func TestReconcile_Function_RecordsTheBareUtilsPodForm(t *testing.T) {
	computeDomain := func(obj client.Object) bool {
		_, ok := obj.(*nvresourcev1beta1.ComputeDomain)
		return ok
	}
	t.Run("an apply fails while the bare utils pod exists", func(t *testing.T) {
		ms := testReconcileBareUtilsRecord(t, true, computeDomain)
		c := meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA)
		require.NotNil(t, c, "the saved status keeps the record")
		assert.Equal(t, metav1.ConditionFalse, c.Status)
		assert.Equal(t, bareUtilsPodReason, c.Reason)
	})
	t.Run("an apply fails before the bare utils pod is created", func(t *testing.T) {
		ms := testReconcileBareUtilsRecord(t, false, computeDomain)
		assertUtilsFormPending(t, ms, "no record without the bare pod")
	})
	t.Run("the bare utils pod create fails", func(t *testing.T) {
		ms := testReconcileBareUtilsRecord(t, false, func(obj client.Object) bool {
			p, ok := obj.(*corev1.Pod)
			return ok && p.Name == common.UtilsPodName
		})
		assertUtilsFormPending(t, ms, "no record without the bare pod")
	})
}

// fakeRegistryAuth builds a base64 registry credential document for host at run time, so this file carries no encoded
// credential literal. wrapped puts it in the k8sSecrets list the container and Helm registry env vars use.
// fakeAssertionToken builds an unsigned test assertion token at runtime, so no token literal is committed.
func fakeAssertionToken() string {
	enc := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			panic(err)
		}
		return base64.RawURLEncoding.EncodeToString(b)
	}
	claims := map[string]any{
		"sub": "test-subject",
		"assertion": map[string]any{"secretPaths": []string{
			"accounts/test-account/telemetry/test-telemetry-1",
			"accounts/test-account/telemetry/test-telemetry-2",
		}},
	}
	return enc(map[string]string{"alg": "none", "typ": "JWT"}) + "." + enc(claims) + ".test-signature"
}

func fakeRegistryAuth(host string, wrapped bool) string {
	auths := map[string]any{"auths": map[string]any{
		host: map[string]string{"auth": base64.StdEncoding.EncodeToString([]byte("test-user:test-pass"))}}}
	var doc any = auths
	if wrapped {
		doc = map[string]any{"k8sSecrets": []any{auths}}
	}
	b, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return base64.StdEncoding.EncodeToString(b)
}

// assertUtilsFormPending checks that no utils form is recorded and that the first-pass marker is still set, so a later
// pass of this build is not taken for an install an older build started.
func assertUtilsFormPending(t *testing.T, ms *v1alpha1.MiniService, msg string) {
	t.Helper()
	c := meta.FindStatusCondition(ms.Status.Conditions, ConditionUtilsHA)
	require.NotNil(t, c, msg)
	assert.Equal(t, metav1.ConditionUnknown, c.Status, msg)
	assert.Equal(t, utilsFormPendingReason, c.Reason, msg)
	assert.False(t, installStartedByOlderBuild(ms), msg)
}
