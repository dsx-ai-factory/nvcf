package webhook

import (
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// An envFrom source admission cannot read may bind a name over an earlier
// source's binding. ConfigMap "base" sets BASE=/outside; a later source
// that is not read (a ConfigMap the mutator may not get, or a Secret) may
// set BASE=/opt/nvsnap, and the kubelet gives the engine
// HF_MODULES_CACHE=$(BASE)/hf_modules from the later one: under the
// read-only cachedir. The scratch decision is not taken from BASE as the
// earlier source left it: the pod is skipped with the code of the source
// it could not read, at capture and at restore. A literal binding after
// the sources resolves it again. The code is scratch-path-unresolved for
// both: the scratch value is a $(NAME) of a name not known here.
func TestCachedirScratchUnreadSourceOverridesAnEarlierBinding(t *testing.T) {
	base := corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "base", Namespace: "ns"}, Data: map[string]string{"BASE": "/outside"}}
	from := func(name string) corev1.EnvFromSource {
		return corev1.EnvFromSource{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: name}}}
	}
	secret := corev1.EnvFromSource{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "engine-secrets"}}}
	expanded := corev1.EnvVar{Name: "HF_MODULES_CACHE", Value: "$(BASE)/hf_modules"}
	for name, later := range map[string]corev1.EnvFromSource{"unreadable ConfigMap": from("override"), "Secret": secret} {
		t.Run(name, func(t *testing.T) {
			mut := func() *Mutator {
				m := s5Mutator(base)
				m.Kube.(*fake.Clientset).PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.(k8stesting.GetAction).GetName() == "override" {
						return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "override", errors.New("denied"))
					}
					return false, nil, nil
				})
				return m
			}
			c := corev1.Container{EnvFrom: []corev1.EnvFromSource{from("base"), later}, Env: []corev1.EnvVar{expanded}}
			m, pod := mut(), s5Pod(c)
			if p := captureDecoration(m, pod); p != nil {
				t.Errorf("decorated for capture with HF_MODULES_CACHE from an unread BASE (%d patches)", len(p))
			}
			if _, err := s5Restore(t, m, pod); !errors.Is(err, errCachedirNotDecorated) || !strings.Contains(err.Error(), ScratchSkipUnresolved) {
				t.Errorf("restore: %v, want skipped with %s", err, ScratchSkipUnresolved)
			}
			// A literal after the sources decides it.
			c.Env = append(c.Env, corev1.EnvVar{Name: "HF_MODULES_CACHE", Value: s5Modules})
			m, pod = mut(), s5Pod(c)
			if captureDecoration(m, pod) == nil {
				t.Fatal("a literal scratch binding after the sources was not decorated")
			}
			patches, err := s5Restore(t, m, pod)
			if err != nil {
				t.Fatal(err)
			}
			if !writableAt(t, pod, patches, s5Modules) {
				t.Errorf("HF_MODULES_CACHE=%s is read-only at restore", s5Modules)
			}
		})
	}
}
