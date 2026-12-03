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

package webhook

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"strings"
	"sync"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// automountedTokenVolumePrefix is the name prefix the ServiceAccount admission
// plugin gives the projected token volume it injects.
const automountedTokenVolumePrefix = "kube-api-access-"

// defaultAPIServerAudiences are the audiences the API server accepts by
// default. The audiences of the webhook's own token are added at first use,
// which covers clusters that set --api-audiences or a cloud issuer.
var defaultAPIServerAudiences = []string{
	"https://kubernetes.default.svc.cluster.local",
	"https://kubernetes.default.svc",
}

var (
	// serviceAccountTokenPath is the webhook's own service account token,
	// whose aud claim lists the API server audiences. Tests override it.
	serviceAccountTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"

	apiServerAudiencesOnce sync.Once
	apiServerAudiences     map[string]struct{}
)

// loadAPIServerAudiences returns the default API server audiences plus the
// aud claim of the webhook's own token, when it can be read.
func loadAPIServerAudiences() map[string]struct{} {
	auds := make(map[string]struct{})
	for _, a := range defaultAPIServerAudiences {
		auds[a] = struct{}{}
	}
	raw, err := os.ReadFile(serviceAccountTokenPath)
	if err != nil {
		return auds
	}
	parts := strings.Split(strings.TrimSpace(string(raw)), ".")
	if len(parts) != 3 {
		return auds
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return auds
	}
	var claims struct {
		Aud json.RawMessage `json:"aud"`
	}
	if json.Unmarshal(payload, &claims) != nil {
		return auds
	}
	var many []string
	var one string
	switch {
	case json.Unmarshal(claims.Aud, &many) == nil:
	case json.Unmarshal(claims.Aud, &one) == nil && one != "":
		many = []string{one}
	}
	for _, a := range many {
		if a != "" {
			auds[a] = struct{}{}
		}
	}
	return auds
}

// isAPIServerAudience reports whether a projected token with this audience
// is accepted by the API server. An empty audience defaults to the API
// server's own.
func isAPIServerAudience(aud string) bool {
	if aud == "" {
		return true
	}
	apiServerAudiencesOnce.Do(func() { apiServerAudiences = loadAPIServerAudiences() })
	_, ok := apiServerAudiences[aud]
	return ok
}

// isAdmissionUpdate reports whether ctx carries an UPDATE admission request.
// The pod spec cannot change on update, so volumes are only edited on create.
func isAdmissionUpdate(ctx context.Context) bool {
	req, err := admission.RequestFromContext(ctx)
	return err == nil && req.Operation == admissionv1.Update
}

// removeAPIServerTokens removes every projected service account token source
// whose token the API server would accept, whatever the volume is called and
// whatever automountServiceAccountToken says. Tokens for other audiences are
// kept. A volume left with no sources, or the injected kube-api-access
// volume, is removed together with its container mounts. Reports whether ps
// changed.
func removeAPIServerTokens(ps *corev1.PodSpec) bool {
	removed := map[string]bool{}
	changed := false
	volumes := ps.Volumes[:0]
	for i := range ps.Volumes {
		vol := ps.Volumes[i]
		if vol.Projected != nil {
			sources := make([]corev1.VolumeProjection, 0, len(vol.Projected.Sources))
			stripped := false
			for _, src := range vol.Projected.Sources {
				if src.ServiceAccountToken != nil && isAPIServerAudience(src.ServiceAccountToken.Audience) {
					stripped = true
					continue
				}
				sources = append(sources, src)
			}
			if stripped {
				changed = true
				if len(sources) == 0 || strings.HasPrefix(vol.Name, automountedTokenVolumePrefix) {
					removed[vol.Name] = true
					continue
				}
				projected := vol.Projected.DeepCopy()
				projected.Sources = sources
				vol.Projected = projected
			}
		}
		volumes = append(volumes, vol)
	}
	ps.Volumes = volumes
	if len(removed) == 0 {
		return changed
	}
	dropMounts := func(containers []corev1.Container) {
		for i := range containers {
			mounts := containers[i].VolumeMounts[:0]
			for _, m := range containers[i].VolumeMounts {
				if !removed[m.Name] {
					mounts = append(mounts, m)
				}
			}
			containers[i].VolumeMounts = mounts
		}
	}
	dropMounts(ps.InitContainers)
	dropMounts(ps.Containers)
	return changed
}
