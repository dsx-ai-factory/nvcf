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

package nvcf

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/ca"
)

// An https endpoint uses TLS with the worker CA pool (system roots plus NVCF_PROXY_CA_FILE or NVCF_PROXY_CA_PEM);
// an http endpoint stays plaintext.
func TestWorkerTLSOptions(t *testing.T) {
	pool, err := ca.ProxyCAs()
	require.NoError(t, err)

	opts, err := workerTLSOptions(&url.URL{Scheme: "https", Host: "api.example:443"})
	require.NoError(t, err)
	assert.True(t, opts.Enabled)
	assert.Same(t, pool, opts.RootCAPool)

	opts, err = workerTLSOptions(&url.URL{Scheme: "http", Host: "api.example:9090"})
	require.NoError(t, err)
	assert.False(t, opts.Enabled)
	assert.Nil(t, opts.RootCAPool)
}
