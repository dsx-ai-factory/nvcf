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

package nvca

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	nvcaauth "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/auth"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag"
	featureflagmock "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/featureflag/mock"
	nvcaconfig "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/types/nvca/config"
)

func TestWorkerIdentityEnabled(t *testing.T) {
	psat := nvcaconfig.ClusterIssuedTokenSourcePSAT
	tests := []struct {
		name   string
		flags  []*featureflag.FeatureFlag
		source nvcaconfig.ClusterIssuedTokenSource
		// noPath leaves the projected token path empty, as in self-hosted Vault mode.
		noPath bool
		want   bool
	}{
		{name: "self-hosted PSAT", flags: []*featureflag.FeatureFlag{featureflag.SelfHosted}, source: psat, want: true},
		{
			name:   "self-hosted without a projected token path (Vault mode)",
			flags:  []*featureflag.FeatureFlag{featureflag.SelfHosted},
			source: psat,
			noPath: true,
		},
		{
			name:   "self-hosted with the managed flag and no projected token path",
			flags:  []*featureflag.FeatureFlag{featureflag.SelfHosted, featureflag.ManagedWorkerIdentity},
			noPath: true,
		},
		{name: "not self-hosted", source: psat},
		{
			name:  "empty identity source defaults to PSAT",
			flags: []*featureflag.FeatureFlag{featureflag.SelfHosted},
			want:  true,
		},
		{name: "empty identity source, not self-hosted"},
		{
			name:   "identity source none",
			flags:  []*featureflag.FeatureFlag{featureflag.SelfHosted},
			source: nvcaconfig.ClusterIssuedTokenSourceNone,
		},
		{
			name:   "other identity source",
			flags:  []*featureflag.FeatureFlag{featureflag.SelfHosted},
			source: "spire",
		},
		{
			name:  "managed cluster with the managed flag",
			flags: []*featureflag.FeatureFlag{featureflag.ManagedWorkerIdentity},
			want:  true,
		},
		{
			// The managed push reads NVCA's own ServiceAccount token, so it needs no projected token path.
			name:   "managed cluster with the managed flag and no projected token path",
			flags:  []*featureflag.FeatureFlag{featureflag.ManagedWorkerIdentity},
			noPath: true,
			want:   true,
		},
		{
			name:   "managed cluster with the managed flag and identity source none",
			flags:  []*featureflag.FeatureFlag{featureflag.ManagedWorkerIdentity},
			source: nvcaconfig.ClusterIssuedTokenSourceNone,
		},
		{
			name:   "managed flag does not override the self-hosted identity source",
			flags:  []*featureflag.FeatureFlag{featureflag.SelfHosted, featureflag.ManagedWorkerIdentity},
			source: nvcaconfig.ClusterIssuedTokenSourceNone,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flags := &featureflagmock.Fetcher{}
			flags.SetFeatureFlags(tt.flags...)
			path := "/var/run/secrets/tokens/token"
			if tt.noPath {
				path = ""
			}
			assert.Equal(t, tt.want, workerIdentityEnabled(flags, tt.source, path))
		})
	}
}

type jwksUpdaterStart struct {
	tokenPath string
	fetcher   nvcaauth.TokenFetcher
}

// TestAgentStartJWKSUpdaterPerFlag pins which JWKS updater Start launches. A managed cluster with the
// ManagedWorkerIdentity flag must push with NVCA's ICMS credentials: a nil fetcher would send the projected token,
// which managed ICMS does not accept as NVCA authentication. A self-hosted cluster must not start the managed updater
// on top of its own one.
func TestAgentStartJWKSUpdaterPerFlag(t *testing.T) {
	tests := []struct {
		name       string
		flags      []*featureflag.FeatureFlag
		source     nvcaconfig.ClusterIssuedTokenSource
		noCluster  bool
		wantStart  bool
		wantErrStr string
	}{
		{name: "managed flag on", flags: []*featureflag.FeatureFlag{featureflag.ManagedWorkerIdentity}, wantStart: true},
		{
			// The worker token audience names the cluster, so an empty cluster ID must stop the agent at start,
			// before it registers or provisions any worker identity.
			name:       "managed flag on, empty cluster ID",
			flags:      []*featureflag.FeatureFlag{featureflag.ManagedWorkerIdentity},
			noCluster:  true,
			wantErrStr: "managed worker identity requires a cluster ID",
		},
		{name: "managed flag off"},
		{
			name:   "managed flag on, identity source none",
			flags:  []*featureflag.FeatureFlag{featureflag.ManagedWorkerIdentity},
			source: nvcaconfig.ClusterIssuedTokenSourceNone,
		},
		{
			// The self-hosted path fails later on the NATS client, which this test does not run. The managed block
			// runs before it, so no call by then proves the managed updater is skipped.
			name:       "self-hosted with the managed flag",
			flags:      []*featureflag.FeatureFlag{featureflag.SelfHosted, featureflag.ManagedWorkerIdentity},
			wantErrStr: "create NATS queue client",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(newTestContext())
			t.Cleanup(cancel)

			flags := &featureflagmock.Fetcher{}
			flags.SetFeatureFlags(tt.flags...)
			agentOpts := AgentOptions{
				Config: nvcaconfig.Config{
					Authz: nvcaconfig.AuthzConfig{ClusterIssuedTokenSource: tt.source},
				},
				TokenFetcherOptions: nvcaauth.TokenFetcherOptions{
					OAuthTokenScope:      "byoc_registration",
					OAuthClientID:        "foo",
					OAuthClientSecretKey: "bar",
					PSATTokenFilePath:    filepath.Join(t.TempDir(), "missing-token"),
				},
				NCAId:                          "randomNCAId123",
				ClusterName:                    "bartnvbackend",
				ClusterID:                      "clusterid-1",
				ClusterGroupName:               "group of all A30",
				K8sVersion:                     "1.27.8",
				CredRenewInterval:              DefaultCredRenewInterval,
				HeartbeatInterval:              365 * 24 * time.Hour,
				SyncQueueInterval:              365 * 24 * time.Hour,
				SyncRequestStatusInterval:      DefaultSyncRequestStatusInterval,
				PeriodicInstanceStatusInterval: DefaultPeriodicInstanceStatusInterval,
				SyncAcknowledgeRequestInterval: ackReqInterval,
				GPUCapacity:                    2,
				FeatureFlagFetcher:             flags,
				MetricsRegisterer:              prometheus.NewRegistry(),
			}
			if tt.noCluster {
				agentOpts.ClusterID = ""
			}
			ag := newMockAgentSingleGPU(t, ctx, agentOpts)
			require.NotNil(t, ag.icmsTokenFetcher)

			var starts []jwksUpdaterStart
			ag.startJWKSUpdaterFn = func(_ context.Context, tokenPath string, fetcher nvcaauth.TokenFetcher) error {
				starts = append(starts, jwksUpdaterStart{tokenPath: tokenPath, fetcher: fetcher})
				return nil
			}

			err := ag.Start(ctx)
			if tt.wantErrStr != "" {
				require.ErrorContains(t, err, tt.wantErrStr)
			} else {
				require.NoError(t, err)
			}

			if !tt.wantStart {
				assert.Empty(t, starts)
				return
			}
			require.Len(t, starts, 1)
			assert.Equal(t, k8sSATokenPath, starts[0].tokenPath)
			require.NotNil(t, starts[0].fetcher, "the managed push must use NVCA's ICMS credentials")
			assert.Same(t, ag.icmsTokenFetcher, starts[0].fetcher)
		})
	}
}
