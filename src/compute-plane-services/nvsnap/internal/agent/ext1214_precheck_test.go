// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// External review of 6cc251d25 (P1): a leader set HF_TOKEN_PATH into its
// compile cache through a ConfigMap (envFrom); the ordinary cachedir
// capture (the rootfs watcher's) stored the token and a follower was
// seeded with it. That capture runs the CRIU fallback's live credential
// check first (cachedirCapturePrecheck): every hostile case the fallback
// refuses, references (env from a Secret, envFrom a ConfigMap or a
// Secret, $(VAR)) and pre-wired mounts.
func TestOrdinaryCachedirCaptureRunsTheLiveCredentialCheck(t *testing.T) {
	defer func(r, p string) { cachedirPodsRoot, cachedirProcRoot = r, p }(cachedirPodsRoot, cachedirProcRoot)
	token := []string{"TORCHINDUCTOR_CACHE_DIR=/opt/nvsnap/cache/torchinductor", "HF_TOKEN_PATH=/opt/nvsnap/cache/torchinductor/token"}
	cmRef := []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "hf"}}}}
	secretRef := []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "hf"}}}}
	type tc struct {
		env     []corev1.EnvVar
		envFrom []corev1.EnvFromSource
		proc    []string
		pod     func(*corev1.Pod)
		refused bool
	}
	cases := map[string]tc{
		"HF_TOKEN_PATH from envFrom a ConfigMap, into a compile cache": {envFrom: cmRef, proc: token, refused: true},
		"HF_TOKEN_PATH from envFrom a Secret, into a compile cache":    {envFrom: secretRef, proc: token, refused: true},
		"envFrom a ConfigMap, outside the cachedir": {envFrom: cmRef,
			proc: []string{"TORCHINDUCTOR_CACHE_DIR=/opt/nvsnap/cache/torchinductor", "HF_TOKEN_PATH=/secrets/token"}},
		"a pre-wired sidecar mounting the cachedir with a credential env": {pod: func(p *corev1.Pod) {
			p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "sidecar",
				Env:          []corev1.EnvVar{{Name: "HF_TOKEN_PATH", Value: "/c/cache/torchinductor/token"}},
				VolumeMounts: []corev1.VolumeMount{{Name: webhook.CacheDirVolumeName, MountPath: "/c"}}})
		}, refused: true},
		"a pre-wired volume of another name at the cachedir": {pod: func(p *corev1.Pod) {
			p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "own-cache", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "own-cache", MountPath: "/opt/nvsnap"}}
			p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "HF_TOKEN_PATH", Value: "/opt/nvsnap/cache/torchinductor/token"}}
		}, refused: true},
	}
	for name, h := range hostileCases {
		// Those the fallback refuses by its check, not by its file walk.
		cases["fallback case: "+name] = tc{env: h.env, proc: h.proc, refused: h.refused}
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a, _ := fallbackAgent(t)
			a.config.RootfsCapture.PodCacheDir = "/opt/nvsnap"
			pod := hostilePod(t, tc.env, func(vol string) {
				plant(t, filepath.Join(vol, filepath.FromSlash("cache/torchinductor/token")), hostileToken)
			})
			pod.Spec.Containers[0].EnvFrom = tc.envFrom
			if tc.pod != nil {
				tc.pod(pod)
			}
			proc := tc.proc
			if proc == nil {
				proc = procEnv(tc.env)
			}
			fakeProcs(t, pod, proc)
			servePod(t, a, pod)
			again, err := a.cachedirCapturePrecheck(context.Background(), pod)
			if refused := err != nil && !again; refused != tc.refused {
				t.Errorf("refused=%v (again=%v err=%v), want refused=%v", refused, again, err, tc.refused)
			}
		})
	}
}

// A pod the API cannot be asked about now is neither captured nor
// refused for good: it is asked again on a later event.
func TestOrdinaryCachedirCapturePrecheckAsksAgainWhenThePodCannotBeRead(t *testing.T) {
	defer func(r, p string) { cachedirPodsRoot, cachedirProcRoot = r, p }(cachedirPodsRoot, cachedirProcRoot)
	a, cs := fallbackAgent(t)
	a.config.RootfsCapture.PodCacheDir = "/opt/nvsnap"
	pod := hostilePod(t, nil, func(string) {})
	pod.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "hf"}}}}
	fakeProcs(t, pod, []string{"TORCHINDUCTOR_CACHE_DIR=/opt/nvsnap/cache/torchinductor"})
	servePod(t, a, pod)
	cs.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(context.DeadlineExceeded)
	})
	if again, err := a.cachedirCapturePrecheck(context.Background(), pod); err == nil || !again {
		t.Errorf("again=%v err=%v, want asked again with an error", again, err)
	}
}

// The P1 fix holds only if the agent wires it: the watcher the agent
// builds in cachedir mode captures only the cachedir and judges the pod
// with the live check first. Every cachedir-mode hook of the agent's
// watcher is checked here: Capturer.CacheDir and Precheck.
func TestAgentRootfsWatcherWiresTheCachedirHooks(t *testing.T) {
	defer func(r, p string) { cachedirPodsRoot, cachedirProcRoot = r, p }(cachedirPodsRoot, cachedirProcRoot)
	a, _ := fallbackAgent(t)
	cfg := RootfsCaptureConfig{Enabled: true, PodCacheDir: "/opt/nvsnap"}
	a.config.RootfsCapture = cfg
	w := a.rootfsWatcher(nil, a.kubeClient, cfg)
	if w.Capturer == nil || w.Capturer.CacheDir != "/opt/nvsnap" {
		t.Fatalf("the capturer does not take only the cachedir: %+v", w.Capturer)
	}
	if w.Precheck == nil {
		t.Fatal("the cachedir-mode watcher runs no precheck")
	}
	// The real check: the reviewer's envFrom ConfigMap pod is refused.
	pod := hostilePod(t, nil, func(vol string) {
		plant(t, filepath.Join(vol, filepath.FromSlash("cache/torchinductor/token")), hostileToken)
	})
	pod.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "hf"}}}}
	fakeProcs(t, pod, []string{"TORCHINDUCTOR_CACHE_DIR=/opt/nvsnap/cache/torchinductor", "HF_TOKEN_PATH=/opt/nvsnap/cache/torchinductor/token"})
	servePod(t, a, pod)
	if again, err := w.Precheck(context.Background(), pod); err == nil || again {
		t.Errorf("the watcher's precheck: again=%v err=%v, want refused", again, err)
	}
	// Whole-rootfs mode (opt-in, no cachedir) has no cachedir to judge.
	if w := a.rootfsWatcher(nil, a.kubeClient, RootfsCaptureConfig{Enabled: true, AllowWholeRootfs: true}); w.Precheck != nil || w.Capturer.CacheDir != "" {
		t.Errorf("whole-rootfs mode: precheck set %v, cache dir %q", w.Precheck != nil, w.Capturer.CacheDir)
	}
}

// An exec can clear the variable after a launcher writes the token.
// The remaining process is insufficient to judge the launcher.
func TestCachedirChecksLauncherConfig(t *testing.T) {
	defer func(r, p string) { cachedirPodsRoot, cachedirProcRoot = r, p }(cachedirPodsRoot, cachedirProcRoot)
	const loginFile = "cache/torchinductor/hf_login"
	pod := hostilePod(t, nil, func(vol string) { plant(t, filepath.Join(vol, filepath.FromSlash(loginFile)), hostileToken) })
	pod.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "hf"}}}}
	fakeProcs(t, pod, []string{"TORCHINDUCTOR_CACHE_DIR=/opt/nvsnap/cache/torchinductor"})
	a, cs := fallbackAgent(t)
	cm := &corev1.ConfigMap{}
	cm.Name = "hf"
	cm.Namespace = pod.Namespace
	cm.Data = map[string]string{"HF_TOKEN_PATH": "/opt/nvsnap/" + loginFile}
	ctx := context.Background()
	if _, err := cs.CoreV1().ConfigMaps(pod.Namespace).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	servePod(t, a, pod)
	if _, err := a.cachedirCapturePrecheck(ctx, pod); err == nil {
		t.Error("lost the launcher credential after exec")
	}
}
