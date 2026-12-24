/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	nvcav1new "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1"
	featureflagmock "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag/mock"
)

const testWorkerCredsSecret = "nvcf-worker-creds-sr-foo"

func secretKeyEnv(name, secret, key string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{
		SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: secret},
			Key:                  key,
		},
	}}
}

func newTestWriterJob(env ...corev1.EnvVar) *batchv1.Job {
	j := &batchv1.Job{}
	j.Name = writerJobNamePrefix + "handle"
	j.Spec.Template.Spec.Containers = []corev1.Container{{Name: "init", Env: env}}
	return j
}

// newTestWorkloadCredentials is the workload's worker credentials Secret. It
// holds more credentials than the writer reads.
func newTestWorkloadCredentials() *corev1.Secret {
	s := &corev1.Secret{}
	s.Name = testWorkerCredsSecret
	s.Type = corev1.SecretTypeOpaque
	s.StringData = map[string]string{
		"NVCF_WORKER_TOKEN":       "worker-token-value",
		"TRACING_ACCESS_TOKEN":    "tracing-token-value",
		"SECRETS_ASSERTION_TOKEN": "assertion-token-value",
		"NKEY_SEED":               "nkey-seed-value",
	}
	return s
}

func TestNewWriterCredentialsSecret(t *testing.T) {
	job := newTestWriterJob(
		corev1.EnvVar{Name: "FUNCTION_ID", Value: "fn-123"},
		secretKeyEnv("NVCF_WORKER_TOKEN", testWorkerCredsSecret, "NVCF_WORKER_TOKEN"),
		secretKeyEnv("TRACING_ACCESS_TOKEN", testWorkerCredsSecret, "TRACING_ACCESS_TOKEN"),
	)
	creds, err := newWriterCredentialsSecret(job, []client.Object{newTestWorkloadCredentials()})
	require.NoError(t, err)
	require.NotNil(t, creds)

	assert.Equal(t, "writer-job-handle-worker-creds", creds.Name)
	assert.Equal(t, corev1.SecretTypeOpaque, creds.Type)
	assert.Equal(t, map[string][]byte{
		"NVCF_WORKER_TOKEN":    []byte("worker-token-value"),
		"TRACING_ACCESS_TOKEN": []byte("tracing-token-value"),
	}, creds.Data, "only the keys the writer reads are copied")

	for _, e := range job.Spec.Template.Spec.Containers[0].Env {
		if e.ValueFrom != nil {
			assert.Equal(t, creds.Name, e.ValueFrom.SecretKeyRef.Name, "%s must read the copy", e.Name)
		}
	}
	assert.Equal(t, "fn-123", job.Spec.Template.Spec.Containers[0].Env[0].Value)
}

func TestNewWriterCredentialsSecretFromData(t *testing.T) {
	src := &corev1.Secret{Data: map[string][]byte{"NVCF_WORKER_TOKEN": []byte("worker-token-value")}}
	src.Name = testWorkerCredsSecret
	job := newTestWriterJob(secretKeyEnv("NVCF_WORKER_TOKEN", testWorkerCredsSecret, "NVCF_WORKER_TOKEN"))

	creds, err := newWriterCredentialsSecret(job, []client.Object{src})
	require.NoError(t, err)
	assert.Equal(t, []byte("worker-token-value"), creds.Data["NVCF_WORKER_TOKEN"])
}

func TestNewWriterCredentialsSecretWithoutReferences(t *testing.T) {
	job := newTestWriterJob(corev1.EnvVar{Name: "FUNCTION_ID", Value: "fn-123"})
	creds, err := newWriterCredentialsSecret(job, []client.Object{newTestWorkloadCredentials()})
	require.NoError(t, err)
	assert.Nil(t, creds)
}

// TestNewWriterCredentialsSecretErrors checks that a writer Job whose
// credentials cannot all be copied fails, instead of starting without them.
func TestNewWriterCredentialsSecretErrors(t *testing.T) {
	other := newTestWorkloadCredentials()
	other.Name = "other"
	tests := []struct {
		name    string
		env     []corev1.EnvVar
		objs    []client.Object
		wantErr string
	}{
		{
			name:    "Secret not translated",
			env:     []corev1.EnvVar{secretKeyEnv("NVCF_WORKER_TOKEN", testWorkerCredsSecret, "NVCF_WORKER_TOKEN")},
			wantErr: "not translated",
		},
		{
			name: "two Secrets",
			env: []corev1.EnvVar{
				secretKeyEnv("NVCF_WORKER_TOKEN", testWorkerCredsSecret, "NVCF_WORKER_TOKEN"),
				secretKeyEnv("TRACING_ACCESS_TOKEN", "other", "TRACING_ACCESS_TOKEN"),
			},
			objs:    []client.Object{newTestWorkloadCredentials(), other},
			wantErr: "want one",
		},
		{
			name:    "key missing",
			env:     []corev1.EnvVar{secretKeyEnv("NVCT_WORKER_TOKEN", testWorkerCredsSecret, "NVCT_WORKER_TOKEN")},
			objs:    []client.Object{newTestWorkloadCredentials()},
			wantErr: "does not hold",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newWriterCredentialsSecret(newTestWriterJob(tt.env...), tt.objs)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// writerCredsTestSetup returns a StorageRequest in the first init phase and the
// objects reconcileInitModelCacheNVMesh creates for it.
func writerCredsTestSetup() (nvcav1new.StorageRequest, *corev1.PersistentVolumeClaim, *batchv1.Job, []*corev1.Secret, *corev1.Secret) {
	st := nvcav1new.StorageRequest{
		ObjectMeta: metav1.ObjectMeta{Name: nvcav1new.ModelCacheRequest.Name(), Namespace: "ns1"},
		Spec: nvcav1new.StorageRequestSpec{
			Type:       nvcav1new.ModelCacheRequest,
			ModelCache: &nvcav1new.ModelCacheSpec{CacheHandle: "handle"},
		},
		Status: nvcav1new.StorageRequestStatus{Phase: nvcav1new.StorageUnknown},
	}
	rwPVC := &corev1.PersistentVolumeClaim{}
	rwPVC.Name = "rw-pvc-handle"
	pull := &corev1.Secret{Type: corev1.SecretTypeDockerConfigJson}
	pull.Name = "sr-foo-worker"
	job := newTestWriterJob(secretKeyEnv("NVCF_WORKER_TOKEN", testWorkerCredsSecret, "NVCF_WORKER_TOKEN"))
	creds, err := newWriterCredentialsSecret(job, []client.Object{newTestWorkloadCredentials()})
	if err != nil {
		panic(err)
	}
	return st, rwPVC, job, []*corev1.Secret{pull}, creds
}

func newWriterCredsTestReconciler(c client.Client) *Reconciler {
	return &Reconciler{
		Client:        c,
		metrics:       newTestMetrics(),
		fff:           &featureflagmock.Fetcher{},
		nowFunc:       time.Now,
		k8sTimeConfig: (&k8sutil.TimeConfig{}).Complete(),
		initStatuses:  newInitStatusCache(c),
	}
}

// TestReconcileInitCreatesWriterCredentialsBeforeJob checks that the writer's
// credentials Secret is created in the cache namespace before the writer Job,
// and that the Job reads it.
func TestReconcileInitCreatesWriterCredentialsBeforeJob(t *testing.T) {
	ctx := t.Context()
	var created []string
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			created = append(created, obj.GetName())
			return cl.Create(ctx, obj, opts...)
		},
	}).Build()
	r := newWriterCredsTestReconciler(c)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()

	_, err := r.reconcileInitModelCacheNVMesh(ctx, st, st.DeepCopy(), rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.NoError(t, err)

	got := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: ModelCacheInitNamespace, Name: "writer-job-handle-worker-creds"}, got))
	assert.Equal(t, []byte("worker-token-value"), got.Data["NVCF_WORKER_TOKEN"])
	assert.Equal(t, "handle", got.Labels[modelCacheHandleLabelKey])
	assert.Less(t, indexOf(created, got.Name), indexOf(created, job.Name), "the Secret must exist before the Job")

	gotJob := &batchv1.Job{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: ModelCacheInitNamespace, Name: job.Name}, gotJob))
	assert.Equal(t, got.Name, gotJob.Spec.Template.Spec.Containers[0].Env[0].ValueFrom.SecretKeyRef.Name)
	for _, e := range gotJob.Spec.Template.Spec.Containers[0].Env {
		assert.Empty(t, e.Value, "%s must not be a literal value", e.Name)
	}
}

// TestReconcileInitReplacesStaleWriterCredentials checks that credentials left
// by a run that was not cleaned up are replaced, not reused.
func TestReconcileInitReplacesStaleWriterCredentials(t *testing.T) {
	ctx := t.Context()
	stale := &corev1.Secret{Data: map[string][]byte{"NVCF_WORKER_TOKEN": []byte("old-token")}}
	stale.Name = "writer-job-handle-worker-creds"
	stale.Namespace = ModelCacheInitNamespace
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithObjects(stale).Build()
	r := newWriterCredsTestReconciler(c)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()

	_, err := r.reconcileInitModelCacheNVMesh(ctx, st, st.DeepCopy(), rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.NoError(t, err)

	got := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(stale), got))
	assert.Equal(t, map[string][]byte{"NVCF_WORKER_TOKEN": []byte("worker-token-value")}, got.Data)
}

// TestReconcileInitWriterCredentialsCreateDenied checks that a writer Job is
// not created when its credentials Secret cannot be.
func TestReconcileInitWriterCredentialsCreateDenied(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetName() == "writer-job-handle-worker-creds" {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, obj.GetName(), nil)
			}
			return cl.Create(ctx, obj, opts...)
		},
	}).Build()
	r := newWriterCredsTestReconciler(c)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()
	stCopy := st.DeepCopy()

	_, err := r.reconcileInitModelCacheNVMesh(ctx, st, stCopy, rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.Error(t, err)
	assert.True(t, apierrors.IsForbidden(err))
	assert.Equal(t, nvcav1new.StorageUnknown, stCopy.Status.Phase, "the phase must not advance")

	err = c.Get(ctx, client.ObjectKey{Namespace: ModelCacheInitNamespace, Name: job.Name}, &batchv1.Job{})
	assert.True(t, apierrors.IsNotFound(err), "the writer Job must not be created, got %v", err)
}

// TestCleanupInitModelCacheDeletesWriterCredentials checks that cleanup deletes
// the writer's credentials Secret, also after the writer Job is gone.
func TestCleanupInitModelCacheDeletesWriterCredentials(t *testing.T) {
	ctx := t.Context()
	creds := &corev1.Secret{}
	creds.Name = "writer-job-handle-worker-creds"
	creds.Namespace = ModelCacheInitNamespace
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithObjects(creds).Build()
	r := newWriterCredsTestReconciler(c)
	st, _, _, _, _ := writerCredsTestSetup()

	errs := r.cleanupInitModelCache(ctx, &st, false)
	require.Empty(t, errs)

	err := c.Get(ctx, client.ObjectKeyFromObject(creds), &corev1.Secret{})
	assert.True(t, apierrors.IsNotFound(err), "writer credentials Secret must be deleted, got %v", err)
}

func indexOf(names []string, name string) int {
	for i, n := range names {
		if n == name {
			return i
		}
	}
	return -1
}

// TestDecodeCacheArtifactsWriterCredentialsError checks that a writer Job
// whose credentials cannot be copied fails decoding, so it is never created
// reading a Secret that is not in its namespace.
func TestDecodeCacheArtifactsWriterCredentialsError(t *testing.T) {
	pvc := &corev1.PersistentVolumeClaim{}
	pvc.Name = "rw-pvc-handle"
	pull := &corev1.Secret{Type: corev1.SecretTypeDockerConfigJson}
	pull.Name = "sr-foo-worker"
	job := newTestWriterJob(secretKeyEnv("NVCF_WORKER_TOKEN", testWorkerCredsSecret, "NVCF_WORKER_TOKEN"))

	_, _, _, _, err := decodeCacheArtifacts([]client.Object{pvc, pull, job})
	require.ErrorContains(t, err, "not translated")

	_, _, _, creds, err := decodeCacheArtifacts([]client.Object{pvc, pull, job, newTestWorkloadCredentials()})
	require.NoError(t, err)
	require.NotNil(t, creds)
}

// TestReconcileInitStaleWriterCredentialsReplaceDenied checks that the writer
// Job is not created when stale credentials cannot be replaced.
func TestReconcileInitStaleWriterCredentialsReplaceDenied(t *testing.T) {
	ctx := t.Context()
	stale := &corev1.Secret{Data: map[string][]byte{"NVCF_WORKER_TOKEN": []byte("old-token")}}
	stale.Name = "writer-job-handle-worker-creds"
	stale.Namespace = ModelCacheInitNamespace
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithObjects(stale).WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if obj.GetName() == stale.Name {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, obj.GetName(), nil)
			}
			return cl.Delete(ctx, obj, opts...)
		},
	}).Build()
	r := newWriterCredsTestReconciler(c)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()
	stCopy := st.DeepCopy()

	_, err := r.reconcileInitModelCacheNVMesh(ctx, st, stCopy, rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.Error(t, err)
	assert.Equal(t, nvcav1new.StorageUnknown, stCopy.Status.Phase, "the phase must not advance")
	err = c.Get(ctx, client.ObjectKey{Namespace: ModelCacheInitNamespace, Name: job.Name}, &batchv1.Job{})
	assert.True(t, apierrors.IsNotFound(err), "the writer Job must not be created, got %v", err)
}

// TestReconcileInitKeepsCredentialsOfExistingWriterJob checks that a writer Job
// created for another request, as after a lease takeover, keeps the
// credentials it was created with.
func TestReconcileInitKeepsCredentialsOfExistingWriterJob(t *testing.T) {
	ctx := t.Context()
	other := &corev1.Secret{Data: map[string][]byte{"NVCF_WORKER_TOKEN": []byte("token-of-request-a")}}
	other.Name = "writer-job-handle-worker-creds"
	other.Namespace = ModelCacheInitNamespace
	existingJob := newTestWriterJob(secretKeyEnv("NVCF_WORKER_TOKEN", other.Name, "NVCF_WORKER_TOKEN"))
	existingJob.Namespace = ModelCacheInitNamespace
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithObjects(other, existingJob).Build()
	r := newWriterCredsTestReconciler(c)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()

	_, err := r.reconcileInitModelCacheNVMesh(ctx, st, st.DeepCopy(), rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.NoError(t, err)

	got := &corev1.Secret{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(other), got))
	assert.Equal(t, map[string][]byte{"NVCF_WORKER_TOKEN": []byte("token-of-request-a")}, got.Data,
		"the existing Job's credentials must not be replaced")
}

// TestReconcileInitWriterJobLookupFails checks that no credentials are written
// when it cannot be told whether a writer Job already exists.
func TestReconcileInitWriterJobLookupFails(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*batchv1.Job); ok {
				return apierrors.NewForbidden(schema.GroupResource{Group: "batch", Resource: "jobs"}, key.Name, nil)
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	}).Build()
	r := newWriterCredsTestReconciler(c)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()

	_, err := r.reconcileInitModelCacheNVMesh(ctx, st, st.DeepCopy(), rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.Error(t, err)
	err = c.Get(ctx, client.ObjectKey{Namespace: ModelCacheInitNamespace, Name: "writer-job-handle-worker-creds"}, &corev1.Secret{})
	assert.True(t, apierrors.IsNotFound(err), "no credentials may be written, got %v", err)
}

// writerCompletedObjects returns a completed writer Job, its bound writer
// claim and its credentials Secret in ModelCacheInitNamespace.
func writerCompletedObjects() (*batchv1.Job, *corev1.PersistentVolumeClaim, *corev1.Secret) {
	now := metav1.Now()
	job := newTestWriterJob(secretKeyEnv("NVCF_WORKER_TOKEN", "writer-job-handle-worker-creds", "NVCF_WORKER_TOKEN"))
	job.Namespace = ModelCacheInitNamespace
	job.Status.CompletionTime = &now
	job.Status.Succeeded = 1
	pvc := &corev1.PersistentVolumeClaim{}
	pvc.Name = "rw-pvc-handle"
	pvc.Namespace = ModelCacheInitNamespace
	pvc.Spec.VolumeName = "pv-handle"
	pvc.Status.Phase = corev1.ClaimBound
	creds := &corev1.Secret{Data: map[string][]byte{"NVCF_WORKER_TOKEN": []byte("worker-token-value")}}
	creds.Name = "writer-job-handle-worker-creds"
	creds.Namespace = ModelCacheInitNamespace
	return job, pvc, creds
}

// TestReconcileInitDeletesWriterCredentialsWhenJobCompletes checks that the
// writer's credentials are deleted once it completes, and that a failed delete
// keeps the request in the init phase so the delete is retried: quietly for a
// transient error, as a reconcile error otherwise.
func TestReconcileInitDeletesWriterCredentialsWhenJobCompletes(t *testing.T) {
	tests := []struct {
		name          string
		deleteErr     error
		wantReconcErr bool
	}{
		{name: "transient", deleteErr: apierrors.NewTimeoutError("delete timed out", 1)},
		{name: "forbidden", deleteErr: apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "x", nil), wantReconcErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			job, pvc, creds := writerCompletedObjects()
			failDeletes := 1
			c := fake.NewClientBuilder().WithScheme(mgrScheme).WithObjects(job, pvc, creds).
				WithStatusSubresource(&batchv1.Job{}).
				WithInterceptorFuncs(interceptor.Funcs{
					Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						if obj.GetName() == creds.Name && failDeletes > 0 {
							failDeletes--
							return tt.deleteErr
						}
						return cl.Delete(ctx, obj, opts...)
					},
				}).Build()
			r := newWriterCredsTestReconciler(c)
			st, _, _, _, _ := writerCredsTestSetup()
			st.Status.Phase = nvcav1new.StorageInitRunning

			stCopy := st.DeepCopy()
			res, err := r.reconcileInitModelCacheNVMesh(ctx, st, stCopy, pvc.DeepCopy(), job.DeepCopy(), nil, nil, HelmCacheBackendSharedFS)
			if tt.wantReconcErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, writerCredentialsRetryInterval, res.RequeueAfter, "a transient error retries soon")
			}
			assert.Equal(t, nvcav1new.StorageInitRunning, stCopy.Status.Phase, "the phase must not advance")
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(creds), &corev1.Secret{}))

			stCopy = st.DeepCopy()
			_, err = r.reconcileInitModelCacheNVMesh(ctx, st, stCopy, pvc.DeepCopy(), job.DeepCopy(), nil, nil, HelmCacheBackendSharedFS)
			require.NoError(t, err)
			assert.Equal(t, nvcav1new.StorageCreating, stCopy.Status.Phase)
			err = c.Get(ctx, client.ObjectKeyFromObject(creds), &corev1.Secret{})
			assert.True(t, apierrors.IsNotFound(err), "writer credentials must be deleted, got %v", err)
		})
	}
}

// TestReconcileInitChecksWriterJobWithoutCache checks that the writer Job is
// looked up past the informer cache: a cache that has not seen the Job yet
// must not make NVCA replace the Job's credentials.
func TestReconcileInitChecksWriterJobWithoutCache(t *testing.T) {
	ctx := t.Context()
	other := &corev1.Secret{Data: map[string][]byte{"NVCF_WORKER_TOKEN": []byte("token-of-request-a")}}
	other.Name = "writer-job-handle-worker-creds"
	other.Namespace = ModelCacheInitNamespace
	existingJob := newTestWriterJob(secretKeyEnv("NVCF_WORKER_TOKEN", other.Name, "NVCF_WORKER_TOKEN"))
	existingJob.Namespace = ModelCacheInitNamespace
	cached := fake.NewClientBuilder().WithScheme(mgrScheme).WithObjects(other).Build()
	apiServer := fake.NewClientBuilder().WithScheme(mgrScheme).WithObjects(other.DeepCopy(), existingJob).Build()
	r := newWriterCredsTestReconciler(cached)
	WithAPIReader(apiServer)(r)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()

	_, err := r.reconcileInitModelCacheNVMesh(ctx, st, st.DeepCopy(), rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.NoError(t, err)

	got := &corev1.Secret{}
	require.NoError(t, cached.Get(ctx, client.ObjectKeyFromObject(other), got))
	assert.Equal(t, map[string][]byte{"NVCF_WORKER_TOKEN": []byte("token-of-request-a")}, got.Data,
		"a Job the cache has not seen must keep its credentials")
}

// TestReconcileInitWriterJobLookupTransient checks that a transient error
// looking up the writer Job requeues without writing credentials.
func TestReconcileInitWriterJobLookupTransient(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*batchv1.Job); ok {
				return apierrors.NewServiceUnavailable("unavailable")
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	}).Build()
	r := newWriterCredsTestReconciler(c)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()
	stCopy := st.DeepCopy()

	res, err := r.reconcileInitModelCacheNVMesh(ctx, st, stCopy, rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.NoError(t, err)
	assert.Equal(t, writerCredentialsRetryInterval, res.RequeueAfter, "a transient error retries soon")
	assert.Equal(t, nvcav1new.StorageUnknown, stCopy.Status.Phase)
	err = c.Get(ctx, client.ObjectKey{Namespace: ModelCacheInitNamespace, Name: "writer-job-handle-worker-creds"}, &corev1.Secret{})
	assert.True(t, apierrors.IsNotFound(err), "no credentials may be written, got %v", err)
}

// TestReconcileInitStaleWriterCredentialsReplaceTransient checks that a
// transient error replacing stale credentials requeues without creating the
// writer Job.
func TestReconcileInitStaleWriterCredentialsReplaceTransient(t *testing.T) {
	ctx := t.Context()
	stale := &corev1.Secret{Data: map[string][]byte{"NVCF_WORKER_TOKEN": []byte("old-token")}}
	stale.Name = "writer-job-handle-worker-creds"
	stale.Namespace = ModelCacheInitNamespace
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithObjects(stale).WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if obj.GetName() == stale.Name {
				return apierrors.NewTimeoutError("delete timed out", 1)
			}
			return cl.Delete(ctx, obj, opts...)
		},
	}).Build()
	r := newWriterCredsTestReconciler(c)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()
	stCopy := st.DeepCopy()

	res, err := r.reconcileInitModelCacheNVMesh(ctx, st, stCopy, rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.NoError(t, err)
	assert.Equal(t, writerCredentialsRetryInterval, res.RequeueAfter, "a transient error retries soon")
	assert.Equal(t, nvcav1new.StorageUnknown, stCopy.Status.Phase)
	err = c.Get(ctx, client.ObjectKey{Namespace: ModelCacheInitNamespace, Name: job.Name}, &batchv1.Job{})
	assert.True(t, apierrors.IsNotFound(err), "the writer Job must not be created, got %v", err)
}

// TestDoInitWriterCredentialsTransientRetryNotStretched checks that a
// transient error retries after writerCredentialsRetryInterval even through
// the lease wrapper, whose renewal deadline would otherwise replace a bare
// Requeue with half the lease duration.
func TestDoInitWriterCredentialsTransientRetryNotStretched(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*batchv1.Job); ok {
				return apierrors.NewServiceUnavailable("unavailable")
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	}).Build()
	r := newWriterCredsTestReconciler(c)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()

	res, err := r.doInitModelCacheNVMesh(ctx, st, st.DeepCopy(), rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.NoError(t, err)
	assert.Equal(t, writerCredentialsRetryInterval, res.RequeueAfter)
}

// TestReconcileInitWriterCredentialsCreateTransient checks that a transient
// error creating the writer's credentials retries soon without a reconcile
// error, and that the writer Job is not created.
func TestReconcileInitWriterCredentialsCreateTransient(t *testing.T) {
	ctx := t.Context()
	c := fake.NewClientBuilder().WithScheme(mgrScheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetName() == "writer-job-handle-worker-creds" {
				return apierrors.NewTooManyRequests("slow down", 1)
			}
			return cl.Create(ctx, obj, opts...)
		},
	}).Build()
	r := newWriterCredsTestReconciler(c)
	st, rwPVC, job, pull, creds := writerCredsTestSetup()
	stCopy := st.DeepCopy()

	res, err := r.reconcileInitModelCacheNVMesh(ctx, st, stCopy, rwPVC, job, pull, creds, HelmCacheBackendSharedFS)
	require.NoError(t, err)
	assert.Equal(t, writerCredentialsRetryInterval, res.RequeueAfter, "a transient error retries soon")
	assert.Equal(t, nvcav1new.StorageUnknown, stCopy.Status.Phase, "the phase must not advance")
	err = c.Get(ctx, client.ObjectKey{Namespace: ModelCacheInitNamespace, Name: job.Name}, &batchv1.Job{})
	assert.True(t, apierrors.IsNotFound(err), "the writer Job must not be created, got %v", err)
}

func writerJobWithCredentialVolume(source string, keys ...string) *batchv1.Job {
	job := newTestWriterJob(corev1.EnvVar{Name: "NVCF_WORKER_TOKEN_FILE", Value: "/var/run/nvcf/credentials/NVCF_WORKER_TOKEN"})
	items := make([]corev1.KeyToPath, len(keys))
	for i, k := range keys {
		items[i] = corev1.KeyToPath{Key: k, Path: k}
	}
	job.Spec.Template.Spec.Volumes = []corev1.Volume{
		{Name: "config-data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: "worker-creds-cache-writer", VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{SecretName: source, Items: items},
		}},
	}
	return job
}

// TestNewWriterCredentialsSecretFromVolume checks the copy for a writer Job
// that reads its credentials from files: only the keys its Secret volume lists
// are copied, and the volume is pointed at the copy.
func TestNewWriterCredentialsSecretFromVolume(t *testing.T) {
	job := writerJobWithCredentialVolume(testWorkerCredsSecret, "NVCF_WORKER_TOKEN", "TRACING_ACCESS_TOKEN")
	creds, err := newWriterCredentialsSecret(job, []client.Object{newTestWorkloadCredentials()})
	require.NoError(t, err)
	require.NotNil(t, creds)
	assert.Equal(t, map[string][]byte{
		"NVCF_WORKER_TOKEN":    []byte("worker-token-value"),
		"TRACING_ACCESS_TOKEN": []byte("tracing-token-value"),
	}, creds.Data, "only the keys the volume lists are copied")
	assert.Equal(t, creds.Name, job.Spec.Template.Spec.Volumes[1].Secret.SecretName, "the volume reads the copy")
}

func TestNewWriterCredentialsSecretFromVolumeErrors(t *testing.T) {
	noItems := writerJobWithCredentialVolume(testWorkerCredsSecret)
	_, err := newWriterCredentialsSecret(noItems, []client.Object{newTestWorkloadCredentials()})
	require.ErrorContains(t, err, "without listing its keys", "a whole-Secret mount would copy every credential")

	other := newTestWorkloadCredentials()
	other.Name = "other"
	mixed := writerJobWithCredentialVolume("other", "NVCF_WORKER_TOKEN")
	mixed.Spec.Template.Spec.Containers[0].Env = append(mixed.Spec.Template.Spec.Containers[0].Env,
		secretKeyEnv("TRACING_ACCESS_TOKEN", testWorkerCredsSecret, "TRACING_ACCESS_TOKEN"))
	_, err = newWriterCredentialsSecret(mixed, []client.Object{newTestWorkloadCredentials(), other})
	require.ErrorContains(t, err, "want one")

	missing := writerJobWithCredentialVolume(testWorkerCredsSecret, "NVCT_WORKER_TOKEN")
	_, err = newWriterCredentialsSecret(missing, []client.Object{newTestWorkloadCredentials()})
	require.ErrorContains(t, err, "does not hold")
}
