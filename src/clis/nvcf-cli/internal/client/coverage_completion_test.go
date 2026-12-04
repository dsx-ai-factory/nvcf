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

package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

type fixtureBrokenResponseBody struct{}

func (fixtureBrokenResponseBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (fixtureBrokenResponseBody) Close() error             { return nil }

func TestReadAndMutationClientsPropagateTransportFailures(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		run  func(*Client) error
	}{
		{"get function", func(c *Client) error { _, err := c.GetFunctionDetails(ctx, "f", "v"); return err }},
		{"list function IDs", func(c *Client) error { _, err := c.ListFunctionIDs(ctx); return err }},
		{"list cluster groups", func(c *Client) error { _, err := c.ListClusterGroups(ctx); return err }},
		{"queue position", func(c *Client) error { _, err := c.GetQueuePosition(ctx, "r"); return err }},
		{"function queue", func(c *Client) error { _, err := c.GetQueueDetails(ctx, "f"); return err }},
		{"version queue", func(c *Client) error { _, err := c.GetQueueDetailsForVersion(ctx, "f", "v"); return err }},
		{"delete deployment", func(c *Client) error { return c.DeleteDeployment(ctx, "f", "v", true) }},
		{"invoke function lookup", func(c *Client) error { _, err := c.InvokeFunction(ctx, "f", "v", nil, 1); return err }},
		{"invoke gateway", func(c *Client) error {
			_, err := c.InvokeFunctionWithOptions(ctx, "f", "v", nil, 1, &InvokeFunctionOptions{VanityHost: "fixture", Path: "/infer"})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := 0
			c := &Client{
				baseURL: "http://fixture.invalid",
				config:  &Config{Debug: true, APIKey: "fixture-key"},
				httpClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
					requests++
					return nil, io.ErrClosedPipe
				})},
			}
			require.ErrorIs(t, tc.run(c), io.ErrClosedPipe)
			require.Equal(t, 1, requests, "the failure must come from the transport, not input validation")
		})
	}

	t.Run("invalid request URL", func(t *testing.T) {
		_, err := (&Client{}).newInvokeRequest(ctx, "%", "f", false, nil, nil)
		require.ErrorContains(t, err, "failed to create request")
	})
	t.Run("request body cannot be encoded", func(t *testing.T) {
		body := map[string]interface{}{"bad": make(chan int)}
		_, err := (&Client{}).newInvokeRequest(ctx, "http://fixture.invalid", "f", false, body, nil)
		var unsupported *json.UnsupportedTypeError
		require.ErrorAs(t, err, &unsupported)
	})
	t.Run("gateway path is required", func(t *testing.T) {
		_, _, err := (&Client{}).invokeURL(ctx, "f", "v", &InvokeFunctionOptions{VanityHost: "fixture"})
		require.ErrorContains(t, err, "path (or inference-url) is required")
	})
	t.Run("gateway rejects an unencodable body", func(t *testing.T) {
		c := &Client{baseURL: "http://fixture.invalid", config: &Config{}}
		_, err := c.InvokeFunctionWithOptions(ctx, "f", "v", map[string]interface{}{"bad": make(chan int)}, 1, &InvokeFunctionOptions{VanityHost: "fixture", Path: "/infer"})
		var unsupported *json.UnsupportedTypeError
		require.ErrorAs(t, err, &unsupported)
	})
}

func TestInvocationAndICMSBodyReadFailures(t *testing.T) {
	ctx := context.Background()
	c := &Client{baseURL: "http://fixture.invalid", config: &Config{Debug: true}, httpClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: fixtureBrokenResponseBody{}, Header: make(http.Header)}, nil
	})}}
	_, err := c.RegisterCluster(ctx, "http://fixture.invalid", "a", &RegisterClusterRequest{})
	require.ErrorContains(t, err, "read response body")
	_, err = c.ListClusters(ctx, "http://fixture.invalid", "a")
	require.ErrorContains(t, err, "read response body")
	_, err = c.InvokeFunctionWithOptions(ctx, "f", "v", nil, 1, &InvokeFunctionOptions{VanityHost: "fixture", Path: "/infer"})
	require.ErrorContains(t, err, "read response body")
	c.httpClient.Transport = &collectionResponseTransport{status: 200, body: `{"function":{"id":"f"}}`}
	_, _, err = c.invokeURL(ctx, "f", "v", nil)
	require.ErrorContains(t, err, "no inferenceUrl")
	c.httpClient.Transport = &collectionResponseTransport{status: 200, body: "{"}
	_, err = c.GetFunctionDetails(ctx, "f", "v")
	require.ErrorContains(t, err, "decode")
	req, err := http.NewRequest(http.MethodPost, "http://fixture.invalid", nil)
	require.NoError(t, err)
	c.applyInvokeRouting(req, "f", false, &InvokeFunctionOptions{VanityHost: "vanity.fixture"})
	require.Equal(t, "vanity.fixture", req.Host)
	applyInvokeOptions(req, nil)
	require.Equal(t, "http://fixture.invalid", c.invokeBaseURL())
	require.Equal(t, "llm.fixture.invalid", llmInvocationHostname("fixture.invalid"))
}
