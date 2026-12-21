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

package rbacpolicy

import (
	"strings"
	"testing"

	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	validatorSA     = "nvca-operator-helm-nvca-operator-cluster-validator"
	cleanupSA       = "nvca-operator-helm-nvca-operator-pre-delete-cleanup"
	jobPinPolicy    = "nvca-operator-helm-nvca-operator-validator-job"
	validatorLabel  = "app.kubernetes.io/managed-by"
	validatorManage = "nvcf-cluster-validator"
)

// TestCredentialsAndValidator covers ServiceAccount token Secrets, the
// cluster validator's confinement, and the Jobs the operator may start.
func TestCredentialsAndValidator(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent, operator, validator := b.as(agentUser()), b.as(operatorUser()), b.as(saUser(operatorNS, validatorSA))
	const fn = "sr-credentials"

	_, err := agent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: fn, Labels: map[string]string{witKey: "miniservice"}}}, metav1.CreateOptions{})
	allowed(t, err)
	_, err = agent.RbacV1().RoleBindings(fn).Create(ctx, namespacedBinding(fn, agentSubject()), metav1.CreateOptions{})
	allowed(t, err)
	// An unrelated namespace of another team.
	const other = "team-other"
	_, err = b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: other}},
		metav1.CreateOptions{})
	allowed(t, err)

	t.Run("token secrets", func(t *testing.T) {
		t.Run("agent writes an ordinary Secret", func(t *testing.T) {
			waitFor(t, func() error {
				_, err := agent.CoreV1().Secrets(fn).Create(ctx, secret("registry"), dryRun())
				return err
			})
		})
		t.Run("agent may not mint an instance account token", func(t *testing.T) {
			_, err := agent.CoreV1().Secrets(fn).Create(ctx, tokenSecret("t", instanceSA), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("operator may not mint the validator's token", func(t *testing.T) {
			_, err := operator.CoreV1().Secrets(operatorNS).Create(ctx, tokenSecret("t", validatorSA), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("operator may not mint the cleanup account's token", func(t *testing.T) {
			_, err := operator.CoreV1().Secrets(operatorNS).Create(ctx, tokenSecret("t", cleanupSA), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("operator may not change an existing token Secret", func(t *testing.T) {
			existing, err := b.admin.CoreV1().Secrets(operatorNS).Create(ctx, tokenSecret("existing", validatorSA),
				metav1.CreateOptions{})
			allowed(t, err)
			existing.Annotations[corev1.ServiceAccountNameKey] = operatorSA
			_, err = operator.CoreV1().Secrets(operatorNS).Update(ctx, existing, updateDryRun)
			deniedByGuard(t, err)
		})
		t.Run("no guarded identity may request a token", func(t *testing.T) {
			for _, c := range []struct {
				who, ns, sa string
			}{{agentUser(), fn, instanceSA}, {operatorUser(), operatorNS, validatorSA}} {
				_, err := b.as(c.who).CoreV1().ServiceAccounts(c.ns).CreateToken(ctx, c.sa, &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
				denied(t, err)
			}
		})
	})

	t.Run("validator", func(t *testing.T) {
		const run = "nvcf-n2n-policy"
		t.Run("creates its run namespace", func(t *testing.T) {
			_, err := validator.CoreV1().Namespaces().Create(ctx, runNamespace(run), metav1.CreateOptions{})
			allowed(t, err)
		})
		t.Run("may not create an unlabelled namespace", func(t *testing.T) {
			ns := runNamespace("unlabelled")
			ns.Labels = nil
			_, err := validator.CoreV1().Namespaces().Create(ctx, ns, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not create a namespace NVCA owns", func(t *testing.T) {
			ns := runNamespace("claims-nvca")
			ns.Labels[witKey] = "miniservice"
			_, err := validator.CoreV1().Namespaces().Create(ctx, ns, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("runs a probe pod in its run namespace", func(t *testing.T) {
			_, err := validator.CoreV1().Pods(run).Create(ctx, probePod(), dryRun())
			allowed(t, err)
		})
		t.Run("may not run a pod elsewhere", func(t *testing.T) {
			for _, ns := range []string{"kube-system", operatorNS, fn} {
				_, err := validator.CoreV1().Pods(ns).Create(ctx, probePod(), dryRun())
				deniedByGuard(t, err)
			}
		})
		t.Run("may not write a NetworkPolicy outside its run namespace", func(t *testing.T) {
			_, err := validator.NetworkingV1().NetworkPolicies(run).Create(ctx, netpol(), dryRun())
			allowed(t, err) // control
			_, err = validator.NetworkingV1().NetworkPolicies(fn).Create(ctx, netpol(), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("writes its summary", func(t *testing.T) {
			_, err := validator.CoreV1().ConfigMaps(operatorNS).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "cluster-validator-summary"}}, dryRun())
			allowed(t, err)
			_, err = validator.CoreV1().ConfigMaps(operatorNS).Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "agent-config"}}, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("deletes its run namespace", func(t *testing.T) {
			allowed(t, validator.CoreV1().Namespaces().Delete(ctx, run, deleteDryRun))
		})
		t.Run("may not delete another namespace", func(t *testing.T) {
			deniedByGuard(t, validator.CoreV1().Namespaces().Delete(ctx, other, deleteDryRun))
			deniedByGuard(t, validator.CoreV1().Namespaces().Delete(ctx, fn, deleteDryRun))
		})
		t.Run("its label is reserved", func(t *testing.T) {
			ns := runNamespace("agent-claims-validator")
			ns.Labels[witKey] = "miniservice"
			_, err := agent.CoreV1().Namespaces().Create(ctx, ns, dryRun())
			deniedByGuard(t, err)
			deniedByGuard(t, patchLabels(b, operator, requestsNS, map[string]string{validatorLabel: validatorManage}))
		})
	})

	t.Run("operator", func(t *testing.T) {
		t.Run("deletes validator and NVCA namespaces on cleanup", func(t *testing.T) {
			_, err := b.admin.CoreV1().Namespaces().Create(ctx, runNamespace("leftover"), metav1.CreateOptions{})
			allowed(t, err)
			allowed(t, operator.CoreV1().Namespaces().Delete(ctx, "leftover", deleteDryRun))
			allowed(t, operator.CoreV1().Namespaces().Delete(ctx, fn, deleteDryRun))
		})
		t.Run("may not delete another namespace", func(t *testing.T) {
			deniedByGuard(t, operator.CoreV1().Namespaces().Delete(ctx, other, deleteDryRun))
		})

		cron, err := b.admin.BatchV1().CronJobs(operatorNS).Get(ctx, validatorSA, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("validator CronJob missing from the chart render: %v", err)
		}
		// The Job the operator builds in validatorRunJob: the CronJob's job
		// template, as stored.
		job := func() *batchv1.Job {
			return &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: validatorSA + "-run-policy", Namespace: operatorNS},
				Spec:       *cron.Spec.JobTemplate.Spec.DeepCopy(),
			}
		}
		t.Run("starts the validator Job", func(t *testing.T) {
			_, err := operator.BatchV1().Jobs(operatorNS).Create(ctx, job(), dryRun())
			allowed(t, err)
		})
		t.Run("may not change the validator Job", func(t *testing.T) {
			for name, mutate := range map[string]func(*batchv1.Job){
				"image": func(j *batchv1.Job) { j.Spec.Template.Spec.Containers[0].Image = "registry.invalid/other:1" },
				"command": func(j *batchv1.Job) {
					j.Spec.Template.Spec.Containers[0].Command = []string{"/bin/sh", "-c", "true"}
				},
				"init container": func(j *batchv1.Job) {
					j.Spec.Template.Spec.InitContainers = []corev1.Container{{Name: "x", Image: "registry.invalid/x:1"}}
				},
				"envFrom": func(j *batchv1.Job) {
					j.Spec.Template.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{
						SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "x"}}}}
				},
			} {
				j := job()
				mutate(j)
				_, err := operator.BatchV1().Jobs(operatorNS).Create(ctx, j, dryRun())
				deniedBy(t, err, jobPinPolicy, name)
			}
		})
		t.Run("may not run a Job as another account", func(t *testing.T) {
			for _, sa := range []string{operatorSA, cleanupSA, "default"} {
				j := job()
				j.Spec.Template.Spec.ServiceAccountName = sa
				_, err := operator.BatchV1().Jobs(operatorNS).Create(ctx, j, dryRun())
				// Both policies reject it; the API server reports whichever
				// it evaluates first.
				if !guardDenied(err) {
					deniedBy(t, err, jobPinPolicy, sa)
				}
			}
		})
		t.Run("the account pin holds without the Job policy", func(t *testing.T) {
			err := b.admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Delete(ctx, jobPinPolicy,
				metav1.DeleteOptions{})
			allowed(t, err)
			// Wait until the pin no longer applies: a changed image passes.
			changed := job()
			changed.Spec.Template.Spec.Containers[0].Image = "registry.invalid/other:1"
			waitFor(t, func() error {
				_, err := operator.BatchV1().Jobs(operatorNS).Create(ctx, changed, dryRun())
				return err
			})
			j := job()
			j.Spec.Template.Spec.ServiceAccountName = cleanupSA
			_, err = operator.BatchV1().Jobs(operatorNS).Create(ctx, j, dryRun())
			deniedByGuard(t, err)
		})
	})
}

// deniedBy requires the named admission policy to reject the request.
func deniedBy(t *testing.T, err error, policy, what string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: want denied by %s, but the request was allowed", what, policy)
	}
	if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), policy) {
		t.Fatalf("%s: want denied by %s, got: %v", what, policy, err)
	}
}

func tokenSecret(name, account string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{corev1.ServiceAccountNameKey: account}},
		Type:       corev1.SecretTypeServiceAccountToken,
	}
}

func runNamespace(name string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
		validatorLabel: validatorManage, "app.kubernetes.io/component": "n2n-probe"}}}
}

func probePod() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "probe"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "probe", Image: "registry.invalid/busybox:1"}}},
	}
}

func netpol() *networkingv1.NetworkPolicy {
	return &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "deny-all"}}
}
