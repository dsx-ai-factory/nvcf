package webhook

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// Admission judges a capture pod's env as the kubelet will set it: after
// $(VAR) expansion, in order. A credential path that lands in the
// cachedir outside a compile cache's own place keeps the pod from being
// given the cachedir at all.
func TestHostile_AdmissionExpandsEnvBeforeJudging(t *testing.T) {
	m := &Mutator{CacheDir: "/opt/nvsnap", MainContainer: 0}
	torch := corev1.EnvVar{Name: "TORCHINDUCTOR_CACHE_DIR", Value: "/opt/nvsnap/cache/torchinductor"}
	for name, tc := range map[string]struct {
		env    []corev1.EnvVar
		dir    string
		from   []corev1.EnvFromSource
		inject bool
	}{
		"ordered $(VAR) reference into a compile cache": {env: []corev1.EnvVar{torch, {Name: "HF_TOKEN_PATH", Value: "$(TORCHINDUCTOR_CACHE_DIR)/token"}}},
		"nested references":                             {env: []corev1.EnvVar{torch, {Name: "X", Value: "$(TORCHINDUCTOR_CACHE_DIR)/x"}, {Name: "NETRC", Value: "$(X)/.netrc"}}},
		"literal path into a compile cache":             {env: []corev1.EnvVar{{Name: "HF_TOKEN_PATH", Value: "/opt/nvsnap/cache/torchinductor/token"}}},
		"one entry of a path list":                      {env: []corev1.EnvVar{{Name: "KUBECONFIG", Value: "/etc/k:/opt/nvsnap/cache/.cache/vllm/k"}}},
		"working directory in the cache":                {dir: "/opt/nvsnap/cache/torchinductor"},
		"HOME onto the cache":                           {env: []corev1.EnvVar{{Name: "HOME", Value: "/opt/nvsnap/cache"}}},
		// The kubelet leaves a reference to a name not yet defined, and an
		// escaped one, as written: a relative path, outside the cachedir.
		"reference before its definition": {env: []corev1.EnvVar{{Name: "HF_TOKEN_PATH", Value: "$(TORCHINDUCTOR_CACHE_DIR)/token"}, torch}, inject: true},
		"escaped reference":               {env: []corev1.EnvVar{torch, {Name: "HF_TOKEN_PATH", Value: "$$(TORCHINDUCTOR_CACHE_DIR)/token"}}, inject: true},
		"compile cache at its place":      {env: []corev1.EnvVar{torch}, inject: true},
		"model path":                      {env: []corev1.EnvVar{{Name: "HF_HOME", Value: "/opt/nvsnap/model"}}, inject: true},
		// A value admission cannot see is judged by the capture, from the
		// process's own env: the pod is given the cachedir.
		"HF_TOKEN_PATH from a Secret": {env: []corev1.EnvVar{torch, {Name: "HF_TOKEN_PATH", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{Key: "k"}}}}, inject: true},
		"NGC_API_KEY from a Secret":   {env: []corev1.EnvVar{{Name: "NGC_API_KEY", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{Key: "k"}}}}, inject: true},
		"value from a ConfigMap":      {env: []corev1.EnvVar{{Name: "HF_HOME", ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{Key: "k"}}}}, inject: true},
		"reference to a Secret value": {env: []corev1.EnvVar{{Name: "D", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{Key: "k"}}}, {Name: "HF_TOKEN_PATH", Value: "$(D)/token"}}, inject: true},
		"envFrom":                     {from: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{}}}, inject: true},
		"pod name":                    {env: []corev1.EnvVar{{Name: "POD", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}}, {Name: "LOGS", Value: "/logs/$(POD)"}}, inject: true},
	} {
		t.Run(name, func(t *testing.T) {
			pod := cacheDirPod()
			pod.Spec.Containers[0].Env = tc.env
			pod.Spec.Containers[0].WorkingDir = tc.dir
			pod.Spec.Containers[0].EnvFrom = tc.from
			if p := m.cacheDirCapturePatches(pod); (p != nil) != tc.inject {
				t.Errorf("cachedir injected %v, want %v", p != nil, tc.inject)
			}
		})
	}
}
