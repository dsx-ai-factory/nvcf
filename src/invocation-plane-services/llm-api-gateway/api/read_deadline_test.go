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

package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	echo "github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
)

// An inference request without a body gets no read deadline. On HTTP/1,
// net/http already reads ahead on the connection for such a request, and a
// read deadline would end that read and cancel the request when it passes.
func TestBodylessInferenceRequestOutlastsInferenceReadTimeout(t *testing.T) {
	t.Parallel()

	cfg := config.Default()
	cfg.Server.InferenceReadTimeout = 100 * time.Millisecond
	e := echo.New()
	e.Use(NewContextMiddleware(cfg))
	e.POST(chatCompletionsEndpointPath, func(c echo.Context) error {
		select {
		case <-time.After(4 * cfg.Server.InferenceReadTimeout):
			return c.String(http.StatusOK, "finished")
		case <-c.Request().Context().Done():
			return c.String(http.StatusServiceUnavailable, "request context canceled")
		}
	})
	server := httptest.NewServer(e)
	t.Cleanup(server.Close)

	req, err := http.NewRequest(http.MethodPost, server.URL+chatCompletionsEndpointPath, http.NoBody)
	require.NoError(t, err)
	resp, err := server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
}
