// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// Re-sweep of 6ad102c28 (P1-1): the rootfs watcher captures the whole
// cachedir volume, model subtree included, and a follower runs with
// HF_HOME in it. So for the watcher no env may point a credential into
// model/; only the template's own HF_HOME and NIM_CACHE_PATH may name
// model/ itself. The CRIU fallback, which never copies model/, keeps
// the old rule.
func TestWholeVolumeCaptureRefusesEnvIntoTheModelSubtree(t *testing.T) {
	defer func(r, p string) { cachedirPodsRoot, cachedirProcRoot = r, p }(cachedirPodsRoot, cachedirProcRoot)
	injected := []string{"TORCHINDUCTOR_CACHE_DIR=/opt/nvsnap/cache/torchinductor", "HF_HOME=/opt/nvsnap/model", "HF_MODULES_CACHE=/opt/nvsnap/hf_modules"}
	cm := []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "hf"}}}}
	cases := []struct {
		name     string
		envFrom  []corev1.EnvFromSource
		env      []corev1.EnvVar
		proc     []string
		watcher  bool // the whole-volume precheck refuses
		fallback bool // the CRIU fallback refuses
	}{
		{name: "envFrom HF_TOKEN_PATH into model/", envFrom: cm, proc: append(injected[:3:3], "HF_TOKEN_PATH=/opt/nvsnap/model/token"), watcher: true},
		{name: "literal HF_TOKEN_PATH into model/", env: []corev1.EnvVar{{Name: "HF_TOKEN_PATH", Value: "/opt/nvsnap/model/token"}},
			proc: append(injected[:3:3], "HF_TOKEN_PATH=/opt/nvsnap/model/token"), watcher: true},
		{name: "envFrom HF_HOME below model/", envFrom: cm, proc: []string{injected[0], "HF_HOME=/opt/nvsnap/model/x"}, watcher: true},
		{name: "the template's own env", proc: injected},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, _ := fallbackAgent(t)
			a.config.RootfsCapture.PodCacheDir = "/opt/nvsnap"
			pod := hostilePod(t, tc.env, func(vol string) { plant(t, filepath.Join(vol, "model", "token"), hostileToken) })
			pod.Spec.Containers[0].EnvFrom = tc.envFrom
			fakeProcs(t, pod, tc.proc)
			servePod(t, a, pod)
			_, err := a.cachedirCapturePrecheck(context.Background(), pod)
			if refused := err != nil; refused != tc.watcher {
				t.Errorf("watcher precheck: refused=%v, want %v (err=%v)", refused, tc.watcher, err)
			}
			denied, err := a.cachedirDenials(context.Background(), pod, false)
			if err != nil {
				t.Fatal(err)
			}
			if refused := len(denied) > 0; refused != tc.fallback {
				t.Errorf("fallback judge: refused=%v, want %v (%v)", refused, tc.fallback, denied)
			}
		})
	}
}

// The CRIU fallback copies the compile caches; a credential file a tool
// keeps in one (a .netrc a runtime login writes, say) is left out.
func TestFallbackCaptureLeavesOutCredentialFiles(t *testing.T) {
	a := bundleAgent(t)
	src := cacheTree(t)
	plant(t, filepath.Join(src, "cache", "torchinductor", ".netrc"), hostileToken)
	plant(t, filepath.Join(src, "cache", ".triton", "cache", ".git-credentials"), hostileToken)
	plant(t, filepath.Join(src, "cache", "torchinductor", "kept.py"), "code")
	id := webhook.FallbackCaptureID("k", 0)
	man, err := a.writeCachedirCapture(src, src, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	kept := false
	for _, f := range man.Files {
		switch f.Path {
		case "cache/torchinductor/.netrc", "cache/.triton/cache/.git-credentials":
			t.Errorf("captured %s", f.Path)
		case "cache/torchinductor/kept.py":
			kept = true
		}
	}
	if !kept {
		t.Error("the compile cache was not captured")
	}
	for _, p := range []string{"cache/torchinductor/.netrc", "cache/.triton/cache/.git-credentials"} {
		if _, err := os.Stat(filepath.Join(a.config.CheckpointDir, id, webhook.FallbackCaptureTree, p)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s is in the capture, or cannot be checked: %v", p, err)
		}
	}
}
