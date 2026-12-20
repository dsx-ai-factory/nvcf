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
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// The agent may read Secrets and ConfigMaps only in the namespaces NVCA owns.
// A cached read would start a cluster-wide list and watch, so both types must
// bypass the manager cache.
func TestAgentManagerClientOptionsBypassCacheForSecretsAndConfigMaps(t *testing.T) {
	opts := agentManagerClientOptions()
	require.NotNil(t, opts.Cache)
	var secret, configMap bool
	for _, o := range opts.Cache.DisableFor {
		switch o.(type) {
		case *corev1.Secret:
			secret = true
		case *corev1.ConfigMap:
			configMap = true
		}
	}
	assert.True(t, secret, "Secrets must not be cached")
	assert.True(t, configMap, "ConfigMaps must not be cached")
}
