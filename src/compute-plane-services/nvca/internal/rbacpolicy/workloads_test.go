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

package rbacpolicy

import (
	"encoding/base64"
	"sort"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/common"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/icms-translate/translate/function"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/imagecredential"
)

// TestWorkloadBoundary covers the pods and pod templates NVCA identities
// write. Allowed cases are the objects NVCA's builders produce; each denied
// case changes one field of such an object.
func TestWorkloadBoundary(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent, operator := b.as(agentUser()), b.as(operatorUser())
	waitFor(t, func() error {
		_, err := agent.CoreV1().Pods(requestsNS).Create(ctx, containerFunctionPod(t), dryRun())
		return err
	})

	createPod := func(pod *corev1.Pod) error {
		_, err := agent.CoreV1().Pods(pod.Namespace).Create(ctx, pod, dryRun())
		return err
	}

	t.Run("container function pod", func(t *testing.T) {
		t.Run("is allowed", func(t *testing.T) { allowed(t, createPod(containerFunctionPod(t))) })
		t.Run("with log collection is allowed", func(t *testing.T) { allowed(t, createPod(fluentBitPod(t))) })

		for name, change := range map[string]func(*corev1.Pod){
			"privileged": func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(true)}
			},
			"privileged init container": func(p *corev1.Pod) {
				p.Spec.InitContainers[0].SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(true)}
			},
			"host PID":     func(p *corev1.Pod) { p.Spec.HostPID = true },
			"host IPC":     func(p *corev1.Pod) { p.Spec.HostIPC = true },
			"host network": func(p *corev1.Pod) { p.Spec.HostNetwork = true },
			"host port": func(p *corev1.Pod) {
				p.Spec.Containers[0].Ports = []corev1.ContainerPort{{ContainerPort: 8000, HostPort: 8000}}
			},
			"added SYS_ADMIN": func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"SYS_ADMIN"}}}
			},
			"added NET_ADMIN": func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"NET_ADMIN"}}}
			},
			"unconfined seccomp": func(p *corev1.Pod) {
				p.Spec.SecurityContext = &corev1.PodSecurityContext{
					SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined}}
			},
			"unconfined AppArmor annotation": func(p *corev1.Pod) {
				p.Annotations = map[string]string{
					"container.apparmor.security.beta.kubernetes.io/" + p.Spec.Containers[0].Name: "unconfined"}
			},
			"SELinux user": func(p *corev1.Pod) {
				p.Spec.SecurityContext = &corev1.PodSecurityContext{SELinuxOptions: &corev1.SELinuxOptions{User: "system_u"}}
			},
			"unsafe sysctl": func(p *corev1.Pod) {
				p.Spec.SecurityContext = &corev1.PodSecurityContext{
					Sysctls: []corev1.Sysctl{{Name: "kernel.msgmax", Value: "65536"}}}
			},
			"host root mount": func(p *corev1.Pod) {
				p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "root",
					VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}}})
			},
			"another account": func(p *corev1.Pod) { p.Spec.ServiceAccountName = "deployer" },
			"the agent's account outside its system namespace": func(p *corev1.Pod) {
				p.Spec.ServiceAccountName = "nvca"
			},
		} {
			t.Run("may not use "+name, func(t *testing.T) {
				pod := containerFunctionPod(t)
				change(pod)
				deniedByGuard(t, createPod(pod))
			})
		}

		for name, change := range map[string]func(*corev1.Pod){
			"another host path": func(p *corev1.Pod) { logVolume(t, p).HostPath.Path = "/var" },
			"a writable mount": func(p *corev1.Pod) {
				logMount(t, p).ReadOnly = false
			},
			"mount propagation": func(p *corev1.Pod) {
				logMount(t, p).MountPropagation = ptr.To(corev1.MountPropagationHostToContainer)
			},
			"a second, writable mount": func(p *corev1.Pod) {
				p.Spec.InitContainers[0].VolumeMounts = append(p.Spec.InitContainers[0].VolumeMounts,
					corev1.VolumeMount{Name: logVolume(t, p).Name, MountPath: "/host-logs"})
			},
		} {
			t.Run("log collection may not use "+name, func(t *testing.T) {
				pod := fluentBitPod(t)
				change(pod)
				deniedByGuard(t, createPod(pod))
			})
		}
	})

	t.Run("workload templates", func(t *testing.T) {
		privileged := func(spec *corev1.PodSpec) {
			spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(true)}
		}
		t.Run("the image credential CronJob is allowed", func(t *testing.T) {
			_, err := agent.BatchV1().CronJobs(systemNS).Create(ctx, credentialCronJob(), dryRun())
			allowed(t, err)
		})
		t.Run("the image credential init Job is allowed", func(t *testing.T) {
			_, err := agent.BatchV1().Jobs(systemNS).Create(ctx, credentialInitJob(), dryRun())
			allowed(t, err)
		})
		t.Run("a privileged CronJob is denied", func(t *testing.T) {
			cj := credentialCronJob()
			privileged(&cj.Spec.JobTemplate.Spec.Template.Spec)
			_, err := agent.BatchV1().CronJobs(systemNS).Create(ctx, cj, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("a privileged Job is denied", func(t *testing.T) {
			job := credentialInitJob()
			privileged(&job.Spec.Template.Spec)
			_, err := agent.BatchV1().Jobs(systemNS).Create(ctx, job, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("the credential Job may not run as the agent outside the system namespace", func(t *testing.T) {
			job := credentialInitJob()
			job.Namespace = requestsNS
			_, err := agent.BatchV1().Jobs(requestsNS).Create(ctx, job, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("a privileged Deployment is denied", func(t *testing.T) {
			d := deploymentFromPod(containerFunctionPod(t))
			privileged(&d.Spec.Template.Spec)
			_, err := agent.AppsV1().Deployments(requestsNS).Create(ctx, d, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("a Deployment of the container function is allowed", func(t *testing.T) {
			_, err := agent.AppsV1().Deployments(requestsNS).Create(ctx, deploymentFromPod(containerFunctionPod(t)), dryRun())
			allowed(t, err)
		})
		t.Run("a host-network StatefulSet is denied", func(t *testing.T) {
			pod := containerFunctionPod(t)
			pod.Spec.HostNetwork = true
			d := deploymentFromPod(pod)
			sts := &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{Name: "function", Namespace: requestsNS},
				Spec:       appsv1.StatefulSetSpec{Selector: d.Spec.Selector, Template: d.Spec.Template},
			}
			_, err := agent.AppsV1().StatefulSets(requestsNS).Create(ctx, sts, dryRun())
			deniedByGuard(t, err)
		})
	})

	t.Run("existing pods", func(t *testing.T) {
		// A pod another controller made, which breaks the rules: labelling it
		// or cleaning it up is not refused.
		pod := containerFunctionPod(t)
		pod.Name = "made-elsewhere"
		pod.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(true)}
		_, err := b.admin.CoreV1().Pods(requestsNS).Create(ctx, pod, metav1.CreateOptions{})
		allowed(t, err)
		t.Run("may be relabelled", func(t *testing.T) {
			live, err := b.admin.CoreV1().Pods(requestsNS).Get(ctx, pod.Name, metav1.GetOptions{})
			allowed(t, err)
			live.Labels = map[string]string{"example.com/touched": "yes"}
			_, err = agent.CoreV1().Pods(requestsNS).Update(ctx, live, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
			allowed(t, err)
		})
		t.Run("may be deleted", func(t *testing.T) {
			err := agent.CoreV1().Pods(requestsNS).Delete(ctx, pod.Name, metav1.DeleteOptions{DryRun: []string{metav1.DryRunAll}})
			allowed(t, err)
		})
		// RBAC already refuses the agent ephemeral containers; the guard would
		// check them too.
		t.Run("may not gain a privileged ephemeral container", func(t *testing.T) {
			clean := containerFunctionPod(t)
			clean.Name = "debug-target"
			_, err := b.admin.CoreV1().Pods(requestsNS).Create(ctx, clean, metav1.CreateOptions{})
			allowed(t, err)
			live, err := b.admin.CoreV1().Pods(requestsNS).Get(ctx, clean.Name, metav1.GetOptions{})
			allowed(t, err)
			live.Spec.EphemeralContainers = []corev1.EphemeralContainer{{EphemeralContainerCommon: corev1.EphemeralContainerCommon{
				Name: "debug", Image: "busybox", SecurityContext: &corev1.SecurityContext{Privileged: ptr.To(true)}}}}
			_, err = agent.CoreV1().Pods(requestsNS).UpdateEphemeralContainers(ctx, clean.Name, live,
				metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}})
			denied(t, err)
		})
	})

	t.Run("agent Deployment", func(t *testing.T) {
		create := func(as string, d *appsv1.Deployment) error {
			_, err := b.as(as).AppsV1().Deployments(d.Namespace).Create(ctx, d, dryRun())
			return err
		}
		t.Run("is allowed", func(t *testing.T) { allowed(t, create(operatorUser(), agentDeployment(false))) })
		t.Run("in local mode, with host networking, is allowed", func(t *testing.T) {
			allowed(t, create(operatorUser(), agentDeployment(true)))
		})
		t.Run("may not add a privileged container in local mode", func(t *testing.T) {
			d := agentDeployment(true)
			d.Spec.Template.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(true)}
			deniedByGuard(t, create(operatorUser(), d))
		})
		t.Run("host networking is limited to the agent Deployment", func(t *testing.T) {
			d := agentDeployment(true)
			d.Name = "other"
			deniedByGuard(t, create(operatorUser(), d))
		})
		t.Run("host networking is limited to the operator", func(t *testing.T) {
			deniedByGuard(t, create(agentUser(), agentDeployment(true)))
		})
		t.Run("host networking is limited to the system namespace", func(t *testing.T) {
			d := agentDeployment(true)
			d.Namespace = requestsNS
			deniedByGuard(t, create(operatorUser(), d))
		})
		t.Run("may not run as another account", func(t *testing.T) {
			d := agentDeployment(false)
			d.Spec.Template.Spec.ServiceAccountName = "deployer"
			deniedByGuard(t, create(operatorUser(), d))
		})
	})
	_ = operator
}

// containerFunctionPod is the pod NVCA's translation builds for a container
// function in the requests namespace.
func containerFunctionPod(t *testing.T) *corev1.Pod {
	t.Helper()
	objs, err := function.Translate(containerFunctionMessage(), function.TranslateConfig{
		TranslateConfig: common.TranslateConfig{Namespace: requestsNS, ObjectNameBase: "request",
			InstanceTypeLabelSelectorKey: "nvca.nvcf.nvidia.io/instance-type",
			WorkloadResources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				Limits:   corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
			}},
	})
	if err != nil {
		t.Fatalf("translate container function: %v", err)
	}
	for _, obj := range objs {
		if pod, ok := obj.(*corev1.Pod); ok {
			pod.Namespace = requestsNS
			return pod
		}
	}
	t.Fatal("translation produced no pod")
	return nil
}

// fluentBitPod adds the log collector exactly as the translation does when
// the BYOOFluentBit feature flag is on and the function sends logs.
func fluentBitPod(t *testing.T) *corev1.Pod {
	t.Helper()
	pod := containerFunctionPod(t)
	spec := &common.TelemetriesLaunchSpecification{}
	spec.Telemetries.Logs = &common.Telemetry{Protocol: "http", Provider: "grafana", Endpoint: "https://logs.example.invalid"}
	if common.SetupFluentBit(pod, spec, map[string]string{}, "function", pod.Namespace, true,
		corev1.ResourceRequirements{}) == nil {
		t.Fatal("log collection was not added")
	}
	return pod
}

func logVolume(t *testing.T, pod *corev1.Pod) *corev1.Volume {
	t.Helper()
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].HostPath != nil {
			return &pod.Spec.Volumes[i]
		}
	}
	t.Fatal("no host path volume")
	return nil
}

func logMount(t *testing.T, pod *corev1.Pod) *corev1.VolumeMount {
	t.Helper()
	name := logVolume(t, pod).Name
	for i := range pod.Spec.Containers {
		for j := range pod.Spec.Containers[i].VolumeMounts {
			if pod.Spec.Containers[i].VolumeMounts[j].Name == name {
				return &pod.Spec.Containers[i].VolumeMounts[j]
			}
		}
	}
	t.Fatal("no mount of the host path volume")
	return nil
}

func containerFunctionMessage() function.CreationQueueMessage {
	env := map[string]string{
		common.ContainerFunctionImageEnv: "nvcr.io/nvidia/function:latest",
		common.UtilsImageEnv:             "nvcr.io/nvidia/utils:latest",
		common.InitImageEnv:              "nvcr.io/nvidia/init:latest",
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	lines := make([]string, 0, len(keys))
	for _, k := range keys {
		lines = append(lines, k+"="+env[k])
	}
	return function.CreationQueueMessage{
		CreationQueueMessageMetadata: common.CreationQueueMessageMetadata{
			Action: common.FunctionCreationAction, RequestID: "request-id", MessageBatchID: "batch-id",
			NCAID: "nca-id", InstanceCount: 1, InstanceTypeValue: "g5", GPUType: "A100", RequestedGPUCount: 1,
		},
		Details: function.Details{FunctionID: "function-id", FunctionVersionID: "function-version-id",
			FunctionType: function.FunctionTypeDefault},
		LaunchSpecification: &function.LaunchSpecification{
			EnvironmentB64:  base64.StdEncoding.EncodeToString([]byte(strings.Join(lines, "\n"))),
			ICMSEnvironment: "test", CloudProvider: "aws",
		},
	}
}

func deploymentFromPod(pod *corev1.Pod) *appsv1.Deployment {
	labels := map[string]string{"app": "function"}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "function", Namespace: pod.Namespace},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: *pod.Spec.DeepCopy()},
		},
	}
}

// credentialCronJob and credentialInitJob are the image credential workloads
// the agent runs as itself in its system namespace.
func credentialCronJob() *batchv1.CronJob {
	cj := imagecredential.NewUpdaterCronJob("image-cred-updater", "nvcr.io/nvidia/helper:latest",
		"nvca.nvcf.nvidia.io/workload-instance-type")
	cj.Namespace = systemNS
	cj.Spec.JobTemplate.Spec.Template.Spec.ServiceAccountName = "nvca"
	return cj
}

func credentialInitJob() *batchv1.Job {
	job := imagecredential.NewInitJob("sr-1-cred-init", "nvcr.io/nvidia/helper:latest", "sr-1", "app=x")
	job.Namespace = systemNS
	job.Spec.Template.Spec.ServiceAccountName = "nvca"
	return job
}

// agentDeployment is the shape of the agent Deployment the operator builds:
// the "nvca" account, a non-root pod, and host networking in local mode.
func agentDeployment(local bool) *appsv1.Deployment {
	labels := map[string]string{"app.kubernetes.io/name": "nvca"}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "nvca", Namespace: systemNS, Labels: labels},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					HostNetwork:        local,
					ServiceAccountName: "nvca",
					SecurityContext: &corev1.PodSecurityContext{RunAsUser: ptr.To[int64](1000),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}},
					Containers: []corev1.Container{{
						Name: "nvca", Image: "nvcr.io/nvidia/nvca:latest",
						Ports: []corev1.ContainerPort{{Name: "webhook", ContainerPort: 9443}},
						SecurityContext: &corev1.SecurityContext{AllowPrivilegeEscalation: ptr.To(false),
							Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}},
					}},
				},
			},
		},
	}
}
