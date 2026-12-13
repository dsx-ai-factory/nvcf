package webhook

import (
	"context"
	"errors"
	"maps"
	"path"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Codes a cachedir pod is skipped with when the value a scratch name
// (CachedirScratchDirs) ends with cannot be read at admission.
const (
	// ScratchSkipSecret: the value comes from a Secret (a secretKeyRef).
	// The agent has no secrets RBAC, and none is added.
	ScratchSkipSecret = "scratch-path-from-secret"
	// ScratchSkipUnresolved: the value comes from a ConfigMap that cannot
	// be read, a field or resource reference, or a $(NAME) of a name not
	// known here.
	ScratchSkipUnresolved = "scratch-path-unresolved"
)

// cacheScratch is the one writable-scratch decision of a cachedir pod:
// the scratch places its engine's env points into, or why it cannot be
// known. Capture admission (cacheDirCapturePatchesFor) and restore
// admission (cacheDirRestorePatches) both read it, so a restore never
// mounts read-only a place the engine wrote at capture.
type cacheScratch struct {
	mounts []corev1.VolumeMount // one per place, Name left to the caller
	skip   string               // a ScratchSkip code; the pod is not a cachedir candidate
	name   string               // the env name skip is about
}

// envBinding is the value an env name ends with, as far as admission can
// read it.
type envBinding struct {
	value string
	known bool
	code  string // why the value is not known
}

// errNoKube: the mutator has no client to read a ConfigMap with.
var errNoKube = errors.New("no kube client")

// cacheScratchFor makes the scratch decision for main in namespace ns with
// envs (the env nvsnap sets, binding last). The environment is built as
// the kubelet builds it: envFrom in order, then main's env in order, then
// envs, a later binding winning; a literal value expanded from the
// bindings before it. A ConfigMap-sourced value (configMapKeyRef, or an
// envFrom configMapRef) is read from the cluster. A scratch name whose
// final binding cannot be read (a secretKeyRef, an unreadable ConfigMap,
// a field reference) skips the pod with a code. Any other name's unread
// value is not judged, as before: only a value known to point into a
// scratch place mounts it.
//
// An envFrom secretRef binds names admission cannot list. It is taken to
// bind no scratch name, as CachedirJudge takes it to bind nothing: a
// Secret would have to hold nvsnap's own scratch path for it to matter,
// and skipping every pod that takes its keys from a Secret would take the
// cachedir from most of them.
//
// A place main mounts itself keeps the pod's mount, as at capture
// (cacheDirSubdirMounts): a second mount there is rejected. Only a place
// the env names is mounted: a capture taken before the place was made at
// capture (cachedirSubdirs) has no mount point for it in the read-only
// rox.
func (m *Mutator) cacheScratchFor(ctx context.Context, ns string, main *corev1.Container, envs []corev1.EnvVar) cacheScratch {
	eff, defined := map[string]envBinding{}, map[string]string{}
	set := func(n string, b envBinding) {
		eff[n] = b
		if b.known {
			defined[n] = b.value
		} else {
			delete(defined, n)
		}
	}
	unknownScratch := func(prefix, code string) {
		for n := range CachedirScratchDirs {
			if strings.HasPrefix(n, prefix) {
				set(n, envBinding{code: code})
			}
		}
	}
	cms := map[string]*corev1.ConfigMap{}
	errs := map[string]error{}
	configMap := func(name string) (*corev1.ConfigMap, error) {
		if cm, ok := cms[name]; ok {
			return cm, errs[name]
		}
		var cm *corev1.ConfigMap
		err := errNoKube
		if m.Kube != nil && ns != "" {
			cm, err = m.Kube.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
		}
		cms[name], errs[name] = cm, err
		return cm, err
	}
	for _, f := range main.EnvFrom {
		switch {
		case f.ConfigMapRef != nil:
			cm, err := configMap(f.ConfigMapRef.Name)
			if err != nil {
				if apierrors.IsNotFound(err) && f.ConfigMapRef.Optional != nil && *f.ConfigMapRef.Optional {
					continue // the kubelet binds nothing from it
				}
				unknownScratch(f.Prefix, ScratchSkipUnresolved)
				continue
			}
			for _, k := range slices.Sorted(maps.Keys(cm.Data)) {
				set(f.Prefix+k, envBinding{value: cm.Data[k], known: true})
			}
		}
	}
	for _, e := range append(slices.Clone(main.Env), envs...) {
		switch v := e.ValueFrom; {
		case v == nil:
			val, missing := expandEnv(e.Value, defined)
			b := envBinding{value: val, known: true}
			if missing {
				b = envBinding{value: val, code: ScratchSkipUnresolved}
			}
			set(e.Name, b)
		case v.ConfigMapKeyRef != nil:
			optional := v.ConfigMapKeyRef.Optional != nil && *v.ConfigMapKeyRef.Optional
			cm, err := configMap(v.ConfigMapKeyRef.Name)
			switch {
			case err == nil:
				if val, ok := cm.Data[v.ConfigMapKeyRef.Key]; ok {
					set(e.Name, envBinding{value: val, known: true})
				} else if !optional {
					set(e.Name, envBinding{code: ScratchSkipUnresolved})
				}
			case apierrors.IsNotFound(err) && optional:
			default:
				set(e.Name, envBinding{code: ScratchSkipUnresolved})
			}
		case v.SecretKeyRef != nil:
			set(e.Name, envBinding{code: ScratchSkipSecret})
		default:
			set(e.Name, envBinding{code: ScratchSkipUnresolved})
		}
	}
	for _, n := range slices.Sorted(maps.Keys(CachedirScratchDirs)) {
		if b, ok := eff[n]; ok && !b.known {
			return cacheScratch{skip: b.code, name: n}
		}
	}
	var out cacheScratch
	for _, d := range slices.Sorted(maps.Values(CachedirScratchDirs)) {
		at := path.Join(path.Clean(m.CacheDir), d)
		if slices.ContainsFunc(main.VolumeMounts, func(vm corev1.VolumeMount) bool { return path.Clean(vm.MountPath) == at }) {
			continue // the pod mounts its own volume there
		}
		for _, n := range slices.Sorted(maps.Keys(eff)) {
			if b := eff[n]; b.known && pathUnder(path.Clean(b.value), at) {
				out.mounts = append(out.mounts, corev1.VolumeMount{Name: cacheScratchVolumeName, MountPath: at, SubPath: d})
				break
			}
		}
	}
	return out
}
