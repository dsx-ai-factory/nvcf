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
			assertSingleTransportFailure(t, tc.run)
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

func TestMutationClientsPropagateTransportFailures(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		run  func(*Client) error
	}{
		{"create function", func(c *Client) error {
			_, err := c.CreateFunction(ctx, &CreateFunctionRequest{Name: "fixture", InferenceURL: "/infer"})
			return err
		}},
		{"delete function", func(c *Client) error { return c.DeleteFunction(ctx, "f", "v") }},
		{"update GPU specification", func(c *Client) error {
			_, err := c.UpdateGpuSpecification(ctx, "deployment", "gpu-spec", &UpdateGpuSpecificationRequest{})
			return err
		}},
		{"update function metadata", func(c *Client) error {
			return c.UpdateFunctionMetadata(ctx, "f", "v", &UpdateFunctionMetadataRequest{})
		}},
		{"register cluster", func(c *Client) error {
			_, err := c.RegisterCluster(ctx, "http://fixture.invalid", "account", &RegisterClusterRequest{})
			return err
		}},
		{"update cluster keys", func(c *Client) error {
			return c.UpdateClusterJWKS(ctx, "http://fixture.invalid", "cluster", &UpdateClusterJWKSRequest{})
		}},
		{"list clusters", func(c *Client) error { _, err := c.ListClusters(ctx, "http://fixture.invalid", "account"); return err }},
		{"delete cluster", func(c *Client) error { return c.DeleteCluster(ctx, "http://fixture.invalid", "account", "cluster") }},
		{"list basic task details", func(c *Client) error { _, err := c.ListBasicTaskDetails(ctx, []string{"task"}); return err }},
		{"delete task", func(c *Client) error { return c.DeleteTask(ctx, "task") }},
		{"cancel task", func(c *Client) error { _, err := c.CancelTask(ctx, "task"); return err }},
		{"update task secrets", func(c *Client) error {
			return c.UpdateTaskSecrets(ctx, "task", []SecretDto{{Name: "fixture", Value: "value"}})
		}},
		{"task GPU usage", func(c *Client) error { _, err := c.GetTaskGpuUsage(ctx, "account"); return err }},
		{"delete registry credential", func(c *Client) error { return c.DeleteRegistryCredential(ctx, "credential") }},
		{"delete telemetry", func(c *Client) error { return c.DeleteTelemetry(ctx, "telemetry") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertSingleTransportFailure(t, tc.run)
		})
	}
}

func assertSingleTransportFailure(t *testing.T, run func(*Client) error) {
	t.Helper()
	requests := 0
	c := &Client{
		baseURL: "http://fixture.invalid",
		config:  &Config{Debug: true, APIKey: "fixture-key", Token: "fixture-token", NVCTAPIKey: "fixture-task-key", BaseNVCTURL: "http://fixture.invalid"},
		httpClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			requests++
			return nil, io.ErrClosedPipe
		})},
	}
	c.nvctHTTPClient = c.httpClient
	require.ErrorIs(t, run(c), io.ErrClosedPipe)
	require.Equal(t, 1, requests, "the failure must come from the transport, not input validation")
}
