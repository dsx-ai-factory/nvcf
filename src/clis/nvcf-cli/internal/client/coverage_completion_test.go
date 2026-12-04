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
	c := &Client{baseURL: "http://fixture.invalid", config: &Config{Debug: true}, httpClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, io.ErrClosedPipe })}}
	_, err := c.GetFunctionDetails(ctx, "f", "v")
	require.Error(t, err)
	_, err = c.ListFunctionIDs(ctx)
	require.Error(t, err)
	_, err = c.ListClusterGroups(ctx)
	require.Error(t, err)
	_, err = c.GetQueuePosition(ctx, "r")
	require.Error(t, err)
	_, err = c.GetQueueDetails(ctx, "f")
	require.Error(t, err)
	_, err = c.GetQueueDetailsForVersion(ctx, "f", "v")
	require.Error(t, err)
	require.Error(t, c.DeleteDeployment(ctx, "f", "v", true))
	_, err = c.InvokeFunction(ctx, "f", "v", map[string]interface{}{}, 1)
	require.Error(t, err)
	_, err = c.newInvokeRequest(ctx, "%", "f", false, nil, nil)
	require.Error(t, err)
	_, err = c.newInvokeRequest(ctx, "http://fixture.invalid", "f", false, map[string]interface{}{"bad": make(chan int)}, nil)
	require.Error(t, err)
	_, _, err = c.invokeURL(ctx, "f", "v", &InvokeFunctionOptions{VanityHost: "fixture"})
	require.Error(t, err)
	_, err = c.InvokeFunctionWithOptions(ctx, "f", "v", map[string]interface{}{"bad": make(chan int)}, 1, &InvokeFunctionOptions{VanityHost: "fixture", Path: "/infer"})
	require.Error(t, err)
	_, err = c.InvokeFunctionWithOptions(ctx, "f", "v", nil, 1, &InvokeFunctionOptions{VanityHost: "fixture", Path: "/infer"})
	require.Error(t, err)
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
	req, _ := http.NewRequest(http.MethodPost, "http://fixture.invalid", nil)
	c.applyInvokeRouting(req, "f", false, &InvokeFunctionOptions{VanityHost: "vanity.fixture"})
	require.Equal(t, "vanity.fixture", req.Host)
	applyInvokeOptions(req, nil)
	require.Equal(t, "http://fixture.invalid", c.invokeBaseURL())
	require.Equal(t, "llm.fixture.invalid", llmInvocationHostname("fixture.invalid"))
}
