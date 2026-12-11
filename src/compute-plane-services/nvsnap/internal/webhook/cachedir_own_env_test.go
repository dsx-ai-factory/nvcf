package webhook

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/election"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/modelid"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/modelvolume"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/rootfsonly"
)

// The webhook never points an env var it sets at a place in the cachedir
// the capture refuses (CachedirJudge): the agent would deny every such pod
// and the configuration would start cold for good (#4151 put
// HF_MODULES_CACHE at cache/hf_modules). The pods here point nothing into
// the cachedir themselves, so any denial is the webhook's own.
func TestCachedir_WebhookOwnEnvNeverDenied(t *testing.T) {
	onLanding := func(p *corev1.Pod) *corev1.Pod {
		p.Spec.Containers[0].Env = append(p.Spec.Containers[0].Env, corev1.EnvVar{Name: "HF_HOME", Value: "/config/models"})
		return p
	}
	plainFallback := func(t *testing.T) *Mutator {
		return &Mutator{Backend: newBackend(t), CacheDir: "/opt/nvsnap", Composer: &rootfsonly.HashInputComposer{CUDADriverMajor: 610}, CRIUCapture: true,
			CheckpointHostRoot: fbCheckpoints,
			CRIUFallback: func(context.Context, string, string, int, string) (CRIUFallback, bool) {
				return CRIUFallback{Reason: "restore-failed", Capture: FallbackCaptureID("k", 0)}, true
			}}
	}
	for name, tc := range map[string]struct {
		admit   func(t *testing.T) *corev1.Pod
		modules bool // the webhook sets HF_MODULES_CACHE on this path
	}{
		"plain cachedir": {admit: func(t *testing.T) *corev1.Pod {
			return admit(t, &Mutator{Backend: newBackend(t), CacheDir: "/opt/nvsnap"}, cacheDirPod())
		}},
		"plain cachedir, CRIU fallback": {admit: func(t *testing.T) *corev1.Pod {
			return admit(t, plainFallback(t), gpuRank("engine-0", metav1.OwnerReference{Kind: "StatefulSet", Name: "engine"}))
		}},
		"model volume, HF_HOME pinned": {modules: true, admit: func(t *testing.T) *corev1.Pod {
			m, _ := mvMutatorReader(t, modelvolume.ModeBlock, modelvolume.ReaderPVC, election.RoleFollower, fake.NewSimpleClientset())
			return admit(t, m, stockVLLMPod())
		}},
		"model volume, HF_HOME on the landing": {modules: true, admit: func(t *testing.T) *corev1.Pod {
			m, _ := mvMutatorReader(t, modelvolume.ModeBlock, modelvolume.ReaderPVC, election.RoleFollower, fake.NewSimpleClientset())
			return admit(t, m, onLanding(ngcFunctionPod()))
		}},
		"model volume, HF_HOME on the landing, CRIU fallback": {modules: true, admit: func(t *testing.T) *corev1.Pod {
			m, pod, _ := fallbackModelMutator(t, CRIUFallback{Reason: FallbackGPUShareFailed, Capture: FallbackCaptureID("k", 0)}, true)
			return admit(t, m, onLanding(pod))
		}},
		// The branch alone, as the review reproduced it: the model mounted
		// where HF_HOME is pinned, so HF_HOME itself is not a hit.
		"model volume, HF_HOME pinned, CRIU fallback": {modules: true, admit: func(t *testing.T) *corev1.Pod {
			m, _ := mvMutatorReader(t, modelvolume.ModeBlock, modelvolume.ReaderPVC, election.RoleFollower, fake.NewSimpleClientset())
			m.CRIUCapture, m.CheckpointHostRoot = true, fbCheckpoints
			pod := stockVLLMPod()
			pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "model", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
			pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "model", MountPath: modelid.NVSnapHFHome})
			land := modelid.Landing{Path: modelid.NVSnapHFHome, VolumeName: "model", MountPath: modelid.NVSnapHFHome}
			ctx := withCRIUFallback(context.Background(), CRIUFallback{Reason: "restore-failed", Capture: FallbackCaptureID("k", 0)})
			return applyPatches(t, pod, m.modelCacheEnvPatches(ctx, pod, &pod.Spec.Containers[0], land, "hf://Qwen/Qwen2.5-32B-Instruct"))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			pod := tc.admit(t)
			if volumeNamed(pod, cacheDirVolumeName) == nil {
				t.Fatalf("no cachedir given: the path under test was not taken")
			}
			if got := fbEnv(pod.Spec.Containers[0])["HF_MODULES_CACHE"]; tc.modules && got == "" {
				t.Fatalf("HF_MODULES_CACHE not set: the path under test was not taken (env %v)", fbEnv(pod.Spec.Containers[0]))
			}
			if denied := CachedirEnvDenied(pod); len(denied) > 0 {
				t.Errorf("the webhook's own env is refused by the capture: %v", denied)
			}
		})
	}
}
