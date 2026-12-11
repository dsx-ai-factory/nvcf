/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package reachability

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestServiceShapeAndProbeInputFailures(t *testing.T) {
	for _, raw := range []string{"", "relative", "ftp://fixture.invalid"} {
		require.NotEmpty(t, validateHTTPService("url", raw, "", "", ""))
	}
	for _, raw := range []string{"", "relative"} {
		require.NotEmpty(t, validateNATSServiceShape(raw, "", ""))
	}
	require.False(t, isGatewayAddress("", ""))
	require.True(t, isGatewayAddress("localhost", ""))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, raw := range []string{"%", "http://127.0.0.1:1"} {
		require.Error(t, probeHTTP(ctx, http.DefaultClient, raw, "", "", ""))
	}
}
