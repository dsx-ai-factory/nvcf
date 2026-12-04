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
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// defaultServiceAccountTokenPath is the webhook's own service account token,
// whose aud claim lists the audiences the API server accepts.
const defaultServiceAccountTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"

const (
	// audienceRefreshInterval is how long a successful discovery is reused.
	audienceRefreshInterval = 5 * time.Minute
	// audienceRetryInterval is how soon a failed discovery is retried.
	audienceRetryInterval = 30 * time.Second
)

// defaultAPIServerAudiences are the audiences the API server accepts by
// default. The audiences of the webhook's own token are added to them.
var defaultAPIServerAudiences = []string{
	"https://kubernetes.default.svc.cluster.local",
	"https://kubernetes.default.svc",
}

// tokenAudiencePolicy decides which projected service account tokens a pod
// that may not use the Kubernetes API keeps.
//
// The API server audiences are discovered from the aud claim of the
// webhook's own token, and discovery is repeated periodically so a token
// rotation or an audience change is picked up. While discovery has not
// succeeded, the policy fails closed: only audiences in the configured
// allowlist are kept. Admission is never refused because of discovery.
type tokenAudiencePolicy struct {
	tokenPath string
	allowlist map[string]struct{}
	now       func() time.Time

	mu         sync.Mutex
	discovered map[string]struct{} // nil until a discovery succeeds
	nextLoad   time.Time
}

func newTokenAudiencePolicy(tokenPath string, allowlist []string) *tokenAudiencePolicy {
	allowed := make(map[string]struct{}, len(allowlist))
	for _, a := range allowlist {
		if a = strings.TrimSpace(a); a != "" {
			allowed[a] = struct{}{}
		}
	}
	return &tokenAudiencePolicy{tokenPath: tokenPath, allowlist: allowed, now: time.Now}
}

// readTokenAudiences returns the aud claim of the token at path.
func readTokenAudiences(path string) ([]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	parts := strings.Split(strings.TrimSpace(string(raw)), ".")
	if len(parts) != 3 {
		return nil, errors.New("token is not a JWT")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("decode token claims: %w", err)
	}
	var claims struct {
		Aud json.RawMessage `json:"aud"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return nil, fmt.Errorf("parse token claims: %w", err)
	}
	var auds []string
	var one string
	switch {
	case json.Unmarshal(claims.Aud, &auds) == nil:
	case json.Unmarshal(claims.Aud, &one) == nil:
		auds = []string{one}
	}
	var out []string
	for _, a := range auds {
		if a != "" {
			out = append(out, a)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("token has no aud claim")
	}
	return out, nil
}

// apiServerAudiences returns the discovered API server audiences, refreshing
// them when due, or nil when discovery has not succeeded.
func (p *tokenAudiencePolicy) apiServerAudiences(ctx context.Context) map[string]struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if now.Before(p.nextLoad) {
		return p.discovered
	}
	auds, err := readTokenAudiences(p.tokenPath)
	if err != nil {
		p.nextLoad = now.Add(audienceRetryInterval)
		core.GetLogger(ctx).WithError(err).WithField("tokenPath", p.tokenPath).
			Warn("Could not discover API server token audiences; removing every projected service account token not in the audience allowlist")
		// Keep the last successful discovery, if any: the audiences the API
		// server accepts do not disappear because the file is briefly
		// unreadable.
		return p.discovered
	}
	discovered := make(map[string]struct{}, len(auds)+len(defaultAPIServerAudiences))
	for _, a := range defaultAPIServerAudiences {
		discovered[a] = struct{}{}
	}
	for _, a := range auds {
		discovered[a] = struct{}{}
	}
	p.discovered = discovered
	p.nextLoad = now.Add(audienceRefreshInterval)
	return p.discovered
}

// keep reports whether a projected token with this audience may stay in a
// pod that may not use the Kubernetes API.
func (p *tokenAudiencePolicy) keep(ctx context.Context, aud string) bool {
	if aud == "" {
		// An empty audience defaults to the API server's own.
		return false
	}
	for _, a := range defaultAPIServerAudiences {
		if aud == a {
			return false
		}
	}
	apiAuds := p.apiServerAudiences(ctx)
	if apiAuds == nil {
		// Discovery has not succeeded: keep only allowlisted audiences.
		_, ok := p.allowlist[aud]
		return ok
	}
	_, isAPI := apiAuds[aud]
	return !isAPI
}

// isAdmissionUpdate reports whether ctx carries an UPDATE admission request.
// The pod spec cannot change on update, so volumes are only edited on create.
func isAdmissionUpdate(ctx context.Context) bool {
	req, err := admission.RequestFromContext(ctx)
	return err == nil && req.Operation == admissionv1.Update
}

// removeAPIServerTokens removes every projected service account token source
// the policy does not keep, whatever the volume is called and whatever
// automountServiceAccountToken says. Other sources in the same volume, such
// as the CA certificate and namespace in the injected kube-api-access volume
// or a token for an external audience, are kept. A volume left with no
// sources is removed together with its container mounts. Reports whether ps
// changed.
func (p *tokenAudiencePolicy) removeAPIServerTokens(ctx context.Context, ps *corev1.PodSpec) bool {
	removed := map[string]bool{}
	changed := false
	volumes := ps.Volumes[:0]
	for i := range ps.Volumes {
		vol := ps.Volumes[i]
		if vol.Projected != nil {
			sources := make([]corev1.VolumeProjection, 0, len(vol.Projected.Sources))
			stripped := false
			for _, src := range vol.Projected.Sources {
				if src.ServiceAccountToken != nil && !p.keep(ctx, src.ServiceAccountToken.Audience) {
					stripped = true
					continue
				}
				sources = append(sources, src)
			}
			if stripped {
				changed = true
				if len(sources) == 0 {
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
