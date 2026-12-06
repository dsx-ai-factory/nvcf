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
	"net/url"
	"strings"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/util/k8sutil"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/apis/nvca/v1alpha1"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/miniservice"
	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

const (
	// miniserviceWorkerTokenVolumeName is the projected SAT volume name injected into the utils pod.
	miniserviceWorkerTokenVolumeName = "nvcf-worker-token"
	// miniserviceWorkerTokenMountPath is where the projected SAT is mounted inside the container.
	miniserviceWorkerTokenMountPath = "/var/run/secrets/tokens"
	// miniserviceWorkerTokenFilePath is the full path to the projected token file.
	miniserviceWorkerTokenFilePath = miniserviceWorkerTokenMountPath + "/token"
	// miniserviceWorkerTokenFilePathEnvKey is the env var pointing at the token file.
	miniserviceWorkerTokenFilePathEnvKey = "NVCF_TOKEN_FILE_PATH"
	// miniserviceWorkerIdentitySourceEnvKey indicates the active identity mechanism.
	miniserviceWorkerIdentitySourceEnvKey = "NVCF_IDENTITY_SOURCE"
	// miniserviceWorkerIdentitySourcePSAT is the value written when PSAT is the mechanism.
	miniserviceWorkerIdentitySourcePSAT = "psat"
)

// miniserviceWorkerTokenExpirationSeconds is the requested SAT lifetime.
var miniserviceWorkerTokenExpirationSeconds int64 = 900

// setWorkerIdentityMeta marks an identity object as NVCA infrastructure belonging to the MiniService.
func setWorkerIdentityMeta(meta *metav1.ObjectMeta, msName string) {
	if meta.Labels == nil {
		meta.Labels = map[string]string{}
	}
	if meta.Annotations == nil {
		meta.Annotations = map[string]string{}
	}
	meta.Labels[nvcatypes.MiniserviceNameLabel] = msName
	meta.Annotations[nvcatypes.InfraObjectAnnotationKey] = "true"
}

// ensureWorkerIdentity creates the worker ServiceAccount and reconciles the worker Role and
// RoleBinding in namespace. The Role is always reset to grant nothing and the RoleBinding to its
// single worker subject, so a pre-existing object of the same name cannot grant the worker SA
// permissions.
func ensureWorkerIdentity(ctx context.Context, c client.Client, namespace, msName string) error {
	name := miniservice.WorkerServiceAccountName

	automount := false
	sa := &corev1.ServiceAccount{
		ObjectMeta:                   metav1.ObjectMeta{Name: name, Namespace: namespace},
		AutomountServiceAccountToken: &automount,
	}
	setWorkerIdentityMeta(&sa.ObjectMeta, msName)
	if err := c.Create(ctx, sa); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create worker ServiceAccount %s/%s: %w", namespace, name, err)
	}

	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, c, role, func() error {
		setWorkerIdentityMeta(&role.ObjectMeta, msName)
		role.Rules = nil
		return nil
	}); err != nil {
		return fmt.Errorf("reconcile worker Role %s/%s: %w", namespace, name, err)
	}

	roleRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name}
	// roleRef is immutable, so a binding with another roleRef is deleted and created again. The UID
	// precondition keeps a stale read from deleting a newer binding.
	existing := &rbacv1.RoleBinding{}
	switch err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, existing); {
	case err == nil && existing.RoleRef != roleRef:
		uid := existing.UID
		if err := c.Delete(ctx, existing, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete worker RoleBinding %s/%s with roleRef %s/%s: %w",
				namespace, name, existing.RoleRef.Kind, existing.RoleRef.Name, err)
		}
	case err != nil && !apierrors.IsNotFound(err):
		return fmt.Errorf("get worker RoleBinding %s/%s: %w", namespace, name, err)
	}

	rb := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, c, rb, func() error {
		setWorkerIdentityMeta(&rb.ObjectMeta, msName)
		rb.RoleRef = roleRef
		rb.Subjects = []rbacv1.Subject{
			{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: namespace},
		}
		return nil
	}); err != nil {
		return fmt.Errorf("reconcile worker RoleBinding %s/%s: %w", namespace, name, err)
	}

	return nil
}

const (
	// workerGrpcEndpointEnvKey is the NVCF API gRPC endpoint the worker presents its credential to.
	workerGrpcEndpointEnvKey = "NVCF_FQDN_GRPC"
	// workerNkeySeedEnvKey is the NATS nkey seed the worker logs in to NATS with.
	workerNkeySeedEnvKey = "NKEY_SEED"
)

// workerTokenEligible reports whether the utils pod of a new instance gets the mounted worker token, and why not. The
// decision comes from the instance's own request, so it does not change for an existing instance. A worker that finds
// a mounted token must use it, and presents it only over TLS, so the token is mounted only when the worker can use
// it: the NVCF API gRPC endpoint is https, and NKEY_SEED is set, because a function worker always connects to NATS and
// without an nkey it would log in with the mounted token. Helm tasks keep the bootstrap credential: the task API does
// not accept delegated tokens yet. A pod without the token uses the bootstrap credential, as on a cluster without
// worker identity.
func workerTokenEligible(ms client.Object, env map[string]string) (bool, string) {
	if isTaskObject(ms) {
		return false, "task workers do not support delegated worker tokens yet"
	}
	endpoint, err := url.Parse(strings.TrimSpace(env[workerGrpcEndpointEnvKey]))
	if err != nil || !strings.EqualFold(endpoint.Scheme, "https") || endpoint.Hostname() == "" {
		return false, workerGrpcEndpointEnvKey + " is not an https URL"
	}
	if strings.TrimSpace(env[workerNkeySeedEnvKey]) == "" {
		return false, workerNkeySeedEnvKey + " is not set (NATS token mode)"
	}
	return true, ""
}

// podCarriesWorkerToken reports whether pod runs as the worker ServiceAccount with the projected worker token mounted,
// as injectWorkerTokenVolume prepares it.
func podCarriesWorkerToken(pod *corev1.Pod) bool {
	if pod == nil || pod.Spec.ServiceAccountName != miniservice.WorkerServiceAccountName {
		return false
	}
	for _, v := range pod.Spec.Volumes {
		if v.Name == miniserviceWorkerTokenVolumeName && v.Projected != nil {
			return true
		}
	}
	return false
}

// ensureUtilsPodWorkerIdentity provisions the worker identity objects for ms and then injects the worker token into
// utilsPod. It returns false with a nil error after a transient API error, so the caller requeues without an error.
func (r *Reconciler) ensureUtilsPodWorkerIdentity(
	ctx context.Context, ms *v1alpha1.MiniService, utilsPod *corev1.Pod,
) (bool, error) {
	if err := ensureWorkerIdentity(ctx, r.Client, ms.Spec.Namespace, ms.Name); err != nil {
		if k8sutil.IsTransientK8sError(err) {
			logf.FromContext(ctx).V(1).Info("Transient error ensuring worker identity, will retry", "error", err)
			return false, nil
		}
		return false, fmt.Errorf("ensure worker identity for MiniService %s: %w", ms.Name, err)
	}
	injectWorkerTokenVolume(utilsPod, r.ClusterID)
	return true, nil
}

// injectWorkerTokenVolume assigns the worker ServiceAccount to pod, disables the default token
// automount so only the audience-bound token is present, adds the projected SAT volume, and
// injects worker identity env vars into all non-init containers.
// The token audience is "nvcf-icms:<clusterID>" with a 900-second expiry.
// The volume is mounted read-only at /var/run/secrets/tokens in all non-init containers.
func injectWorkerTokenVolume(pod *corev1.Pod, clusterID string) {
	pod.Spec.ServiceAccountName = miniservice.WorkerServiceAccountName
	automount := false
	pod.Spec.AutomountServiceAccountToken = &automount
	audience := "nvcf-icms:" + clusterID

	volume := corev1.Volume{
		Name: miniserviceWorkerTokenVolumeName,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{
					{
						ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
							Audience:          audience,
							ExpirationSeconds: &miniserviceWorkerTokenExpirationSeconds,
							Path:              "token",
						},
					},
				},
			},
		},
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes, volume)

	mount := corev1.VolumeMount{
		Name:      miniserviceWorkerTokenVolumeName,
		MountPath: miniserviceWorkerTokenMountPath,
		ReadOnly:  true,
	}
	envVars := []corev1.EnvVar{
		{Name: miniserviceWorkerTokenFilePathEnvKey, Value: miniserviceWorkerTokenFilePath},
		{Name: miniserviceWorkerIdentitySourceEnvKey, Value: miniserviceWorkerIdentitySourcePSAT},
	}

	for i := range pod.Spec.Containers {
		pod.Spec.Containers[i].VolumeMounts = append(pod.Spec.Containers[i].VolumeMounts, mount)
		pod.Spec.Containers[i].Env = append(pod.Spec.Containers[i].Env, envVars...)
	}
}

// injectWorkerTokenIntoInit gives the worker-init container the same projected token mount and token env that
// injectWorkerTokenVolume gives the containers. It is only for utils HA: a replacement replica runs worker-init late in
// the life of an instance, after the bootstrap token has expired, so worker-init must authenticate with its own token.
// A bare utils pod runs worker-init once, with a fresh bootstrap token, and keeps the behavior of
// injectWorkerTokenVolume, so only the pod template of a new HA Deployment gets it (see utilsInfraForInstall). Call it
// on a spec that injectWorkerTokenVolume already gave the volume.
func injectWorkerTokenIntoInit(spec *corev1.PodSpec) {
	mount := corev1.VolumeMount{
		Name:      miniserviceWorkerTokenVolumeName,
		MountPath: miniserviceWorkerTokenMountPath,
		ReadOnly:  true,
	}
	envVars := []corev1.EnvVar{
		{Name: miniserviceWorkerTokenFilePathEnvKey, Value: miniserviceWorkerTokenFilePath},
		{Name: miniserviceWorkerIdentitySourceEnvKey, Value: miniserviceWorkerIdentitySourcePSAT},
	}
	for i := range spec.InitContainers {
		if spec.InitContainers[i].Name != common.InitContainerName {
			continue
		}
		spec.InitContainers[i].VolumeMounts = append(spec.InitContainers[i].VolumeMounts, mount)
		spec.InitContainers[i].Env = append(spec.InitContainers[i].Env, envVars...)
	}
}
