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

package nvcaenvtest

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/version"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// VersionEnv pins the Kubernetes minor version a test run must execute
// against, for example "1.30". CI sets it per matrix leg; when it is set, a
// server of any other minor version fails the run.
const VersionEnv = "NVCA_ENVTEST_K8S_VERSION"

// Admission plugins the policy environment enables explicitly, so a default
// change in a future kube-apiserver cannot silently disable them.
const policyAdmissionPlugins = "PodSecurity,ValidatingAdmissionPolicy"

const probeNamespace = "nvca-envtest-enforcement-probe"

// PolicyEnv is a started API server whose version and enforcement have been
// verified.
type PolicyEnv struct {
	Config  *rest.Config
	Client  kubernetes.Interface
	Version *version.Version
}

// StartPolicyEnv starts an API server with RBAC authorization and the
// PodSecurity and ValidatingAdmissionPolicy admission plugins enabled
// explicitly, then verifies the server version and both enforcement paths
// before returning. Any failure fails the test; nothing is skipped.
func StartPolicyEnv(t testing.TB) *PolicyEnv {
	t.Helper()
	dir := RequireAssets(t)
	useExisting := false
	env := &envtest.Environment{
		BinaryAssetsDirectory:   dir,
		UseExistingCluster:      &useExisting,
		ControlPlaneStopTimeout: 5 * time.Second,
	}
	args := env.ControlPlane.GetAPIServer().Configure()
	args.Set("authorization-mode", "RBAC")
	args.Set("enable-admission-plugins", policyAdmissionPlugins)

	cfg, err := startOrStop(env)
	if err != nil {
		t.Fatalf("starting envtest API server: %v", err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Logf("stopping envtest API server: %v", err)
		}
	})

	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatalf("building clientset: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	v, err := VerifyServer(ctx, cfg, client, os.Getenv(VersionEnv))
	if err != nil {
		t.Fatalf("envtest API server failed verification: %v", err)
	}
	t.Logf("envtest API server version %s (RBAC and PodSecurity enforcement verified)", v)
	return &PolicyEnv{Config: cfg, Client: client, Version: v}
}

// VerifyServer reads the running server's version from discovery, checks it
// against want (a "major.minor" string, ignored when empty), and proves that
// RBAC denies an unprivileged request and that Pod Security rejects a
// privileged pod in a namespace enforcing Baseline.
func VerifyServer(ctx context.Context, cfg *rest.Config, client kubernetes.Interface, want string) (*version.Version, error) {
	info, err := client.Discovery().ServerVersion()
	if err != nil {
		return nil, fmt.Errorf("reading server version from discovery: %w", err)
	}
	got, err := version.ParseGeneric(info.GitVersion)
	if err != nil {
		return nil, fmt.Errorf("parsing server version %q: %w", info.GitVersion, err)
	}
	if err := checkVersion(got, want); err != nil {
		return nil, err
	}
	if err := verifyRBACDenies(ctx, cfg); err != nil {
		return nil, err
	}
	if err := verifyPodSecurityRejects(ctx, client); err != nil {
		return nil, err
	}
	return got, nil
}

func checkVersion(got *version.Version, want string) error {
	if want == "" {
		return nil
	}
	w, err := version.ParseGeneric(want)
	if err != nil {
		return fmt.Errorf("%s=%q is not a version: %w", VersionEnv, want, err)
	}
	if got.Major() != w.Major() || got.Minor() != w.Minor() {
		return fmt.Errorf("server version %s does not match %s=%s", got, VersionEnv, want)
	}
	return nil
}

// verifyRBACDenies lists Secrets as a user with no bindings. RBAC must
// return Forbidden; success or any other error means authorization is not
// what the tests assume.
func verifyRBACDenies(ctx context.Context, cfg *rest.Config) error {
	anon := rest.CopyConfig(cfg)
	anon.Impersonate = rest.ImpersonationConfig{UserName: "nvca-envtest-unprivileged"}
	c, err := kubernetes.NewForConfig(anon)
	if err != nil {
		return fmt.Errorf("building unprivileged client: %w", err)
	}
	_, err = c.CoreV1().Secrets(metav1.NamespaceDefault).List(ctx, metav1.ListOptions{})
	if err == nil {
		return fmt.Errorf("RBAC not enforced: an unbound user listed Secrets")
	}
	if !apierrors.IsForbidden(err) {
		return fmt.Errorf("RBAC probe: want Forbidden, got %w", err)
	}
	return nil
}

// verifyPodSecurityRejects submits a privileged pod to a namespace enforcing
// Baseline. Only a rejection that names PodSecurity counts.
func verifyPodSecurityRejects(ctx context.Context, client kubernetes.Interface) error {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: probeNamespace,
		Labels: map[string]string{
			"pod-security.kubernetes.io/enforce":         "baseline",
			"pod-security.kubernetes.io/enforce-version": "latest",
		},
	}}
	if _, err := client.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("creating Pod Security probe namespace: %w", err)
	}
	privileged := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "privileged-probe", Namespace: probeNamespace},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:            "probe",
			Image:           "registry.invalid/probe:1",
			SecurityContext: &corev1.SecurityContext{Privileged: &privileged},
		}}},
	}
	_, err := client.CoreV1().Pods(probeNamespace).Create(ctx, pod, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
	if err == nil {
		return fmt.Errorf("Pod Security not enforced: a privileged pod was admitted to a Baseline namespace")
	}
	if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "violates PodSecurity") {
		return fmt.Errorf("Pod Security probe: want a PodSecurity rejection, got %w", err)
	}
	return nil
}

// environment is the part of envtest.Environment startOrStop uses.
type environment interface {
	Start() (*rest.Config, error)
	Stop() error
}

// startOrStop starts env and, when Start fails, stops whatever it already
// launched. Start can fail after kube-apiserver and etcd are running, for
// example while waiting for the default namespace or installing CRDs, and
// does not stop them itself. Stop is a no-op for processes that never
// started. A failure to stop is added to the start error, which it does not
// replace.
func startOrStop(env environment) (*rest.Config, error) {
	cfg, err := env.Start()
	if err == nil {
		return cfg, nil
	}
	if stopErr := env.Stop(); stopErr != nil {
		return nil, fmt.Errorf("%w (stopping the partly started environment also failed: %v)", err, stopErr)
	}
	return nil, err
}
