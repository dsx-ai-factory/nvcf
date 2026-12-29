// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package webhook

// Process configuration of a CRIU capture. A CRIU restore brings back the
// captured process with the command line and environment it was started
// with; the new pod's are never read. The configuration hash a capture is
// found by (cacheURI) leaves out what differs between the roles and ranks
// of one model's pods (rootfsonly roleEnvPrefixes, the KV-transfer flags),
// so the pods can share one model download. Two pods with the same hash
// can therefore start different processes: a rollout that changes only a
// DYN_* variable keeps the hash, and a restore would resume the old
// settings without a word (an in-place update of a Dynamo worker changed
// only DYN_NAMESPACE_WORKER_SUFFIX). The webhook records each pod's
// process configuration as admission receives it, the capture keeps the
// captured container's with each checkpoint, and a pod whose container
// differs from its checkpoint's starts cold.

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
)

const (
	// ProcessConfigAnnotation is a pod's process configuration as
	// admission received it, before the webhook's own patches (which the
	// restored process carries from its capture either way).
	ProcessConfigAnnotation = "nvsnap.io/process-config"
	// ProcessConfigMeta keeps it in a single pod's capture record.
	ProcessConfigMeta = "process_config"

	processConfigVersion = "v1"
	// processConfigNamespace stands for the pod's namespace in an env
	// value: every instance has its own, and an instance's restore runs in
	// a new one, which NamesOwnInstance and the Dynamo profile handle.
	processConfigNamespace = nscapture.NamespaceToken
	// processConfigWhole is the field of a container recorded as one
	// digest of all its fields (compactContainer).
	processConfigWhole = "*"
	// processConfigEnvOrder is the field holding the order of a
	// container's env declarations, recorded when a value references
	// another variable.
	processConfigEnvOrder = "envOrder"
	// processConfigAnnotationMax bounds the annotation (a pod's
	// annotations may total 256 KiB); past it, each container is one
	// digest.
	processConfigAnnotationMax = 32 << 10
)

// placementEnv is env a controller sets to place a pod in its instance,
// not to configure its process: replicas and ranks of one configuration
// differ in it, and restore from each other's checkpoints by design (the
// restored process keeps its capture's placement either way). The rank a
// group's pod restores is matched by its ordinal instead.
// dynWorkerSuffixEnv is the suffix a Dynamo worker appends to its
// namespace (Dynamo's get_worker_namespace).
const dynWorkerSuffixEnv = "DYN_NAMESPACE_WORKER_SUFFIX"

var (
	placementEnvPrefixes = []string{"GROVE_"}
	placementEnvExact    = map[string]bool{"NODE_RANK": true, "RANK": true, "GROUP_RANK": true, "LOCAL_RANK": true,
		"LWS_WORKER_INDEX": true, "LWS_LEADER_ADDRESS": true, "JOB_COMPLETION_INDEX": true}
)

func placementEnv(name string) bool {
	if placementEnvExact[name] {
		return true
	}
	for _, p := range placementEnvPrefixes {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

// ProcessConfig returns the process configuration of each of the pod's
// containers: its command, args, image, working directory and environment
// variables, as "<container>/<field>=<digest>" items in a stable order. A
// digest, not the value, so the annotation and the record hold no secret
// a pod passes as a literal. "" for a pod without containers.
func ProcessConfig(pod *corev1.Pod) string {
	return processConfig(pod, nil, false)
}

type admissionProcessKey struct{}

// Use the same snapshot for restore selection, fallback and the stamp.
// Never trust an incoming process-config annotation.
func admissionProcess(ctx context.Context, pod *corev1.Pod) string {
	if pc, ok := ctx.Value(admissionProcessKey{}).(string); ok {
		return pc
	}
	return ProcessConfig(pod)
}

type sourceKey struct {
	name   string
	secret bool
}

type envSource struct {
	whole string
	keys  map[string]string
	err   error
}

func inputDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Only an explicitly configured agent reads Secret values. Bind each keyed
// digest to the trusted workload scope, Secret and selector. The pod stamp
// must not provide an offline dictionary of low-entropy credential hashes.
func (m *Mutator) secretSource(ctx context.Context, pod *corev1.Pod, name, scope string) envSource {
	obj, err := m.Kube.CoreV1().Secrets(pod.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return envSource{err: err}
	}
	stamp := func(key string, value any) string {
		mac := hmac.New(sha256.New, m.SecretEnvKey)
		// JSON frames the fields, sorts map keys and preserves arbitrary bytes.
		_ = json.NewEncoder(mac).Encode([]any{"nvsnap-env-v1", scope, name, key, value})
		return hex.EncodeToString(mac.Sum(nil))
	}
	r := envSource{keys: make(map[string]string)}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		for _, from := range c.EnvFrom {
			if from.SecretRef != nil && from.SecretRef.Name == name && r.whole == "" {
				r.whole = stamp("", obj.Data)
			}
		}
		for _, e := range c.Env {
			if e.ValueFrom == nil {
				continue
			}
			if ref := e.ValueFrom.SecretKeyRef; ref != nil && ref.Name == name {
				if v, ok := obj.Data[ref.Key]; ok && r.keys[ref.Key] == "" {
					r.keys[ref.Key] = stamp(ref.Key, v)
				}
			}
		}
	}
	return r
}

func (m *Mutator) configMapSource(ctx context.Context, pod *corev1.Pod, name string) envSource {
	cm, err := m.Kube.CoreV1().ConfigMaps(pod.Namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return envSource{err: err}
	}
	// A restored process keeps the old endpoint or application setting.
	// No namespace substitution can be assumed for referenced values.
	data, _ := json.Marshal(cm.Data)
	r := envSource{whole: inputDigest(data), keys: make(map[string]string)}
	for i := range pod.Spec.Containers {
		for _, e := range pod.Spec.Containers[i].Env {
			if e.ValueFrom == nil {
				continue
			}
			if ref := e.ValueFrom.ConfigMapKeyRef; ref != nil && ref.Name == name {
				if v, ok := cm.Data[ref.Key]; ok && r.keys[ref.Key] == "" {
					r.keys[ref.Key] = inputDigest([]byte(v))
				}
			}
		}
	}
	return r
}

// One read per source per check. Capture checks again because the process
// may have started some time after admission.
func (m *Mutator) resolvedProcessConfig(ctx context.Context, pod *corev1.Pod) string {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	cache := make(map[sourceKey]envSource)
	var scope, reason string
	pc := processConfig(pod, func(k sourceKey) envSource {
		if k.secret && len(m.SecretEnvKey) == 0 {
			// Without Secret read grants, compare the reference as before.
			return envSource{whole: "reference-only"}
		}
		if r, found := cache[k]; found {
			return r
		}
		if reason != "" {
			return envSource{err: errors.New("source resolution stopped")}
		}
		if err := ctx.Err(); err != nil {
			reason = "deadline"
			return envSource{err: err}
		}
		if len(cache) >= 32 {
			reason = "source-limit"
			return envSource{err: errors.New("too many environment sources")}
		}
		var r envSource
		if k.secret {
			if scope == "" {
				var err error
				if m.CRIUScope == nil {
					reason = "scope"
					return envSource{err: errors.New("missing Secret scope lookup")}
				}
				scope, err = m.CRIUScope(ctx, pod.Namespace)
				if err != nil || scope == "" {
					reason = "scope"
					return envSource{err: errors.New("unknown Secret scope")}
				}
			}
			r = m.secretSource(ctx, pod, k.name, scope)
		} else {
			r = m.configMapSource(ctx, pod, k.name)
		}
		switch {
		case apierrors.IsForbidden(r.err):
			reason = "forbidden"
		case ctx.Err() != nil:
			reason = "deadline"
		case r.err != nil && !apierrors.IsNotFound(r.err):
			reason = "read"
		}
		cache[k] = r
		return r
	}, len(m.SecretEnvKey) != 0)
	if EnvSourcesUnresolved(pc) {
		if reason == "" {
			reason = "missing-input"
		}
		// API errors can carry credential material. Emit only the affected
		// workload and a fixed reason, never the raw error or source values.
		name := pod.Name
		if name == "" {
			name = pod.GenerateName
		}
		m.logger().WithField("pod", pod.Namespace+"/"+name).WithField("reason", reason).
			Warn("CRIU cannot verify referenced environment inputs")
	}
	return pc
}

const envSourceField = nscapture.EnvSourceField
const unknownEnvSource = "unknown"

// Kubelet uses ConfigMap Data, not BinaryData. Missing optional inputs
// differ from empty values.
func resolvedEnv(c *corev1.Container, read func(sourceKey) envSource) string {
	var inputs [][5]string
	add := func(k sourceKey, field, selector, key string, optional *bool) bool {
		r := read(k)
		if r.err != nil && !apierrors.IsNotFound(r.err) {
			return false
		}
		v, ok := r.whole, r.err == nil
		if key != "" && r.keys != nil {
			v, ok = r.keys[key]
		}
		if !ok && (optional == nil || !*optional) {
			return false
		}
		inputs = append(inputs, [5]string{field, selector, k.name, key, v})
		return true
	}
	for _, from := range c.EnvFrom {
		if ref := from.ConfigMapRef; ref != nil && !add(sourceKey{name: ref.Name}, "envFrom", from.Prefix, "", ref.Optional) {
			return unknownEnvSource
		}
		if ref := from.SecretRef; ref != nil && !add(sourceKey{name: ref.Name, secret: true}, "secretFrom", from.Prefix, "", ref.Optional) {
			return unknownEnvSource
		}
	}
	for _, e := range c.Env {
		if e.ValueFrom == nil {
			continue
		}
		if ref := e.ValueFrom.ConfigMapKeyRef; ref != nil && !add(sourceKey{name: ref.Name}, "env", e.Name, ref.Key, ref.Optional) {
			return unknownEnvSource
		}
		if ref := e.ValueFrom.SecretKeyRef; ref != nil && !add(sourceKey{name: ref.Name, secret: true}, "secret", e.Name, ref.Key, ref.Optional) {
			return unknownEnvSource
		}
	}
	// Even the empty set has a digest. An older checkpoint without a
	// digest may still use its previous comparison, but a new one must
	// catch a literal replaced by a reference or a newly added envFrom.
	data, _ := json.Marshal(inputs)
	return inputDigest(data)
}

// EnvironmentMatches rechecks an admitted member against the live
// sources before freezing or publishing it. The caller verifies the pod
// UID. Compare only references, as the spec now includes our own patches.
func (m *Mutator) EnvironmentMatches(ctx context.Context, pod *corev1.Pod, container string) bool {
	recorded := pod.Annotations[ProcessConfigAnnotation]
	if !nscapture.HasEnvSources(recorded) {
		if len(m.SecretEnvKey) != 0 {
			for i := range pod.Spec.Containers {
				c := &pod.Spec.Containers[i]
				if (container == "" || c.Name == container) && usesSecretEnv(c) {
					return false
				}
			}
		}
		return true
	}
	if m.Kube == nil || EnvSourcesUnresolved(recorded) {
		return false
	}
	return !nscapture.EnvSourceDrift(recorded, m.resolvedProcessConfig(ctx, pod), container)
}

func usesSecretEnv(c *corev1.Container) bool {
	for _, from := range c.EnvFrom {
		if from.SecretRef != nil {
			return true
		}
	}
	for _, e := range c.Env {
		if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
			return true
		}
	}
	return false
}

func processConfig(pod *corev1.Pod, read func(sourceKey) envSource, keyed bool) string {
	// A Dynamo worker that registers through Kubernetes runs under
	// "<DYN_NAMESPACE>-<DYN_NAMESPACE_WORKER_SUFFIX>", the suffix being the
	// operator's hash of its graph, which differs between instances of one
	// graph; frontends find workers by the namespace's prefix, so a worker
	// restored with another instance's suffix serves the same. It is left out
	// here, as placement is, so another instance's capture restores.
	kube := kubeDiscoveryComponent(pod)
	var ns *regexp.Regexp
	if pod.Namespace != "" {
		ns = nscapture.NamespacePattern(pod.Namespace)
	}
	byContainer := map[string][]string{}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		var items []string
		add := func(field, s string) {
			items = append(items, c.Name+"/"+field+"="+digest(s))
		}
		addJSON := func(field string, v any) {
			b, _ := json.Marshal(v)
			add(field, string(b))
		}
		addJSON("command", c.Command)
		addJSON("args", c.Args)
		add("image", c.Image)
		add("workingDir", c.WorkingDir)
		if len(c.EnvFrom) > 0 {
			addJSON("envFrom", c.EnvFrom)
		}
		var order []string
		refs := false
		for _, e := range c.Env {
			skip := placementEnv(e.Name) || (kube && e.Name == dynWorkerSuffixEnv)
			if !skip {
				order = append(order, e.Name)
				refs = refs || strings.Contains(e.Value, "$(")
			}
			switch {
			case skip:
			case e.ValueFrom != nil:
				addJSON("env/"+e.Name, e.ValueFrom)
			default:
				v := e.Value
				// The namespace is normalized in env values only, where a
				// pod names its instance (NamesOwnInstance); a command or
				// image naming a word that is also the namespace is kept.
				if ns != nil && strings.Contains(v, pod.Namespace) {
					v = ns.ReplaceAllString(v, "${1}"+processConfigNamespace+"${2}")
				}
				add("env/"+e.Name, v)
			}
		}
		// Kubernetes expands $(NAME) only from variables declared before
		// it, so with a reference the declaration order is configuration
		// too. Only then: a container without one keeps the fingerprint
		// it had.
		if refs {
			add(processConfigEnvOrder, strings.Join(order, ","))
		}
		if read != nil {
			stamp := resolvedEnv(c, read)
			if keyed && usesSecretEnv(c) {
				stamp = nscapture.KeyedEnvPrefix + stamp
			}
			items = append(items, c.Name+envSourceField+stamp)
		}
		byContainer[c.Name] = items
	}
	pc := joinProcessConfig(byContainer)
	if len(pc) > processConfigAnnotationMax {
		for name, items := range byContainer {
			byContainer[name] = compactContainer(name, items)
		}
		pc = joinProcessConfig(byContainer)
	}
	return pc
}

func digest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:6])
}

func joinProcessConfig(byContainer map[string][]string) string {
	var all []string
	for _, items := range byContainer {
		all = append(all, items...)
	}
	if len(all) == 0 {
		return ""
	}
	sort.Strings(all)
	return processConfigVersion + " " + strings.Join(all, " ")
}

// splitProcessConfig returns a configuration's version and its items by
// container.
func splitProcessConfig(pc string) (version string, byContainer map[string][]string) {
	f := nscapture.ProcessStampFields(pc)
	if len(f) == 0 {
		return "", nil
	}
	m := map[string][]string{}
	for _, it := range f[1:] {
		if ctr, _, ok := strings.Cut(it, "/"); ok {
			m[ctr] = append(m[ctr], it)
		}
	}
	return f[0], m
}

// isCompact reports whether a container's items are one digest of them all.
func isCompact(name string, items []string) bool {
	return len(items) == 1 && strings.HasPrefix(items[0], name+"/"+processConfigWhole+"=")
}

// compactContainer turns a container's items into one digest of them all,
// "<container>/*=<digest>"; items already compact stay as they are.
func compactContainer(name string, items []string) []string {
	base, stamp := splitEnvSources(name, items)
	if stamp != "" {
		return append(compactContainer(name, base), name+envSourceField+stamp)
	}
	return []string{nscapture.CompactProcessBase(name, items)}
}

func splitEnvSources(name string, items []string) (base []string, stamp string) {
	for i, item := range items {
		if value, ok := strings.CutPrefix(item, name+envSourceField); ok {
			if base == nil {
				base = append(make([]string, 0, len(items)), items[:i]...)
			}
			if stamp != "" || len(strings.TrimPrefix(value, nscapture.KeyedEnvPrefix)) != sha256.Size*2 {
				stamp = unknownEnvSource
				if strings.HasPrefix(value, nscapture.KeyedEnvPrefix) {
					stamp = nscapture.KeyedEnvPrefix + stamp
				}
			} else {
				stamp = value
			}
		} else if base != nil {
			base = append(base, item)
		}
	}
	if base == nil {
		return items, ""
	}
	return base, stamp
}

// EnvSourcesUnresolved distinguishes an admission read failure from
// evidence that the instance's configuration has actually changed.
func EnvSourcesUnresolved(pc string) bool {
	return strings.Contains(pc, envSourceField+unknownEnvSource) ||
		strings.Contains(pc, envSourceField+nscapture.KeyedEnvPrefix+unknownEnvSource)
}

func envSourcesMismatch(want, got string) bool {
	if want == "" {
		return strings.HasPrefix(got, nscapture.KeyedEnvPrefix)
	}
	return strings.TrimPrefix(want, nscapture.KeyedEnvPrefix) == unknownEnvSource || want != got
}

// ProcessConfigOf returns the part of a configuration that is about
// container: what a checkpoint of that container records. "" when the
// configuration has no such container.
func ProcessConfigOf(pc, container string) string {
	_, m := splitProcessConfig(pc)
	if len(m[container]) == 0 {
		return ""
	}
	return joinProcessConfig(map[string][]string{container: m[container]})
}

// CompactProcessConfig returns a configuration with each container as one
// digest, for a record without room for every field: a pod still matches
// or not, but a mismatch cannot say which field changed.
func CompactProcessConfig(pc string) string {
	v, m := splitProcessConfig(pc)
	if v == "" {
		return ""
	}
	for name, items := range m {
		m[name] = compactContainer(name, items)
	}
	return joinProcessConfig(m)
}

// ProcessConfigChanges names what differs between a checkpoint's recorded
// process configuration and a pod's, compared on the recorded containers
// only: the changed fields, as "<container>: env X", "<container>: args"
// and so on. None when the record holds no configuration (a capture from
// before it was recorded) or the two agree. A container recorded as one
// digest is compared as one.
func ProcessConfigChanges(recorded, current string) []string {
	if recorded == "" && strings.Contains(current, envSourceField+nscapture.KeyedEnvPrefix) {
		return []string{"missing required Secret environment check"}
	}
	if recorded == "" || (recorded == current && !EnvSourcesUnresolved(recorded)) {
		return nil
	}
	rv, r := splitProcessConfig(recorded)
	cv, c := splitProcessConfig(current)
	if rv != cv {
		return []string{"the recorded configuration's format (" + rv + ")"}
	}
	var out []string
	for name, fields := range r {
		ritems, want := splitEnvSources(name, fields)
		citems, got := splitEnvSources(name, c[name])
		if envSourcesMismatch(want, got) {
			out = append(out, name+": referenced environment")
		}
		if len(citems) == 0 {
			out = append(out, name+" (no such container)")
			continue
		}
		// One side compact (a pod past the annotation bound compacts every
		// container): compare both as one digest.
		if isCompact(name, ritems) || isCompact(name, citems) {
			if compactContainer(name, citems)[0] != compactContainer(name, ritems)[0] {
				out = append(out, name+": the process configuration (recorded as one digest)")
			}
			continue
		}
		rm, cm := itemMap(ritems), itemMap(citems)
		for k, v := range rm {
			if w, ok := cm[k]; !ok {
				out = append(out, describeField(k)+" (removed)")
			} else if w != v {
				out = append(out, describeField(k))
			}
		}
		for k := range cm {
			if _, ok := rm[k]; !ok {
				out = append(out, describeField(k)+" (added)")
			}
		}
	}
	sort.Strings(out)
	return out
}

func itemMap(items []string) map[string]string {
	m := make(map[string]string, len(items))
	for _, it := range items {
		if k, v, ok := strings.Cut(it, "="); ok {
			m[k] = v
		}
	}
	return m
}

// describeField turns "<container>/env/NAME" into "<container>: env NAME"
// and "<container>/args" into "<container>: args".
func describeField(k string) string {
	ctr, field, ok := strings.Cut(k, "/")
	if !ok {
		return k
	}
	return ctr + ": " + strings.Replace(field, "env/", "env ", 1)
}

// processConfigPatches stamps a pod with its process configuration as
// received. Every pod, not only GPU ones: a group capture takes the
// instance's companions (an etcd, a frontend) too. The webhook sees a pod
// once (no reinvocation), so a stamp the pod already has came with it (a
// template that copied another pod's annotations): it is replaced when it
// does not match the spec, so a capture never records another
// configuration than the one it runs.
func (m *Mutator) processConfigPatches(ctx context.Context, pod *corev1.Pod) []PatchOp {
	if !m.CRIUCapture {
		return nil
	}
	pc := admissionProcess(ctx, pod)
	supplied, has := pod.Annotations[ProcessConfigAnnotation]
	if has && supplied == pc {
		return nil
	}
	if pc == "" {
		if has {
			return []PatchOp{{Op: "remove", Path: "/metadata/annotations/" + jsonPointerEscape(ProcessConfigAnnotation)}}
		}
		return nil
	}
	if has {
		m.logger().WithField("pod", pod.Namespace+"/"+pod.Name).
			Warn("the pod came with a process-config stamp that does not match its spec; replacing it")
		return []PatchOp{{Op: "replace", Path: "/metadata/annotations/" + jsonPointerEscape(ProcessConfigAnnotation), Value: pc}}
	}
	return newMetaPatcher(pod).annotation(ProcessConfigAnnotation, pc)
}
