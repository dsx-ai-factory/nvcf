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
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	nvcatypes "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/types"
)

// The webhook reads the metadata ConfigMap of one namespace with a GET. It
// must not list or watch ConfigMaps, which would need cluster-wide access,
// neither while it is built nor when it reads.
func TestMiniserviceWebhookReadsMetadataWithNamespacedGet(t *testing.T) {
	k8sClient := k8sfake.NewClientset(testConfigMap(t, testNamespace))
	handler, err := newMiniserviceMutatingWebhook(t.Context(), k8sClient)
	require.NoError(t, err)
	wh, ok := handler.(*miniserviceMutatingWebhook)
	require.True(t, ok)

	cm, err := wh.getConfigMap(t.Context(), testNamespace)
	require.NoError(t, err)
	assert.Equal(t, nvcatypes.MiniserviceMetadataConfigMapName, cm.Name)

	var gets int
	for _, a := range k8sClient.Actions() {
		if a.GetResource().Resource != "configmaps" {
			continue
		}
		assert.Equal(t, "get", a.GetVerb(), "ConfigMaps may only be read with a namespaced get, during construction too")
		assert.Equal(t, testNamespace, a.GetNamespace())
		gets++
	}
	assert.Equal(t, 1, gets, "the read must reach the API server with one get")
}

// The read follows the admission request's context: a cancelled request
// returns at once instead of waiting out configMapGetTimeout against an API
// server that does not answer.
func TestMiniserviceWebhookMetadataReadFollowsRequestContext(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	k8sClient, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	require.NoError(t, err)
	wh := &miniserviceMutatingWebhook{}
	wh.initConfigMapGetter(k8sClient)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	start := time.Now()
	_, err = wh.getConfigMap(ctx, testNamespace)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Less(t, time.Since(start), configMapGetTimeout/2, "a cancelled request must not wait for the read timeout")
}
