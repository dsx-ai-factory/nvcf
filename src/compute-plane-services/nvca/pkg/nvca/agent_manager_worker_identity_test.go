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
	"testing"

	"github.com/stretchr/testify/assert"

	mscontroller "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/miniservice"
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
		mode   string
		want   bool
	}{
		{
			name:   "self-hosted PSAT without the flag stays off",
			flags:  []*featureflag.FeatureFlag{featureflag.SelfHosted},
			source: psat,
		},
		{
			name:   "all three on",
			flags:  []*featureflag.FeatureFlag{featureflag.SelfHosted, featureflag.DelegatedWorkerTokens},
			source: psat,
			want:   true,
		},
		{name: "not self-hosted", flags: []*featureflag.FeatureFlag{featureflag.DelegatedWorkerTokens}, source: psat},
		{
			name:  "empty identity source defaults to PSAT",
			flags: []*featureflag.FeatureFlag{featureflag.SelfHosted, featureflag.DelegatedWorkerTokens},
			want:  true,
		},
		{
			name:  "empty identity source without the flag stays off",
			flags: []*featureflag.FeatureFlag{featureflag.SelfHosted},
		},
		{
			name:   "identity source none",
			flags:  []*featureflag.FeatureFlag{featureflag.SelfHosted, featureflag.DelegatedWorkerTokens},
			source: nvcaconfig.ClusterIssuedTokenSourceNone,
		},
		{
			name:   "other identity source",
			flags:  []*featureflag.FeatureFlag{featureflag.SelfHosted, featureflag.DelegatedWorkerTokens},
			source: "spire",
		},
		{
			name:  "HA mode preferred turns it on without the flag",
			flags: []*featureflag.FeatureFlag{featureflag.SelfHosted}, source: psat,
			mode: mscontroller.UtilsHAModePreferred, want: true,
		},
		{
			name:  "HA mode enforced turns it on without the flag",
			flags: []*featureflag.FeatureFlag{featureflag.SelfHosted}, source: psat,
			mode: mscontroller.UtilsHAModeEnforced, want: true,
		},
		{
			name:  "HA mode none leaves it to the flag",
			flags: []*featureflag.FeatureFlag{featureflag.SelfHosted}, source: psat,
			mode: mscontroller.UtilsHAModeNone,
		},
		{name: "HA mode does not help when not self-hosted", source: psat, mode: mscontroller.UtilsHAModePreferred},
		{
			name:   "HA mode does not help without PSAT",
			flags:  []*featureflag.FeatureFlag{featureflag.SelfHosted},
			source: nvcaconfig.ClusterIssuedTokenSourceNone, mode: mscontroller.UtilsHAModePreferred,
		},
		{
			name:  "HA mode with an empty identity source defaults to PSAT",
			flags: []*featureflag.FeatureFlag{featureflag.SelfHosted},
			mode:  mscontroller.UtilsHAModePreferred, want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flags := &featureflagmock.Fetcher{}
			flags.SetFeatureFlags(tt.flags...)
			mode := tt.mode
			if mode == "" {
				mode = mscontroller.UtilsHAModeNone
			}
			assert.Equal(t, tt.want, workerIdentityEnabled(flags, tt.source, mode))
		})
	}
}
