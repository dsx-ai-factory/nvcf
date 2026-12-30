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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// icmsRecorder is an ICMS test server that records the Authorization header
// of every request it receives.
type icmsRecorder struct {
	*httptest.Server
	mu   sync.Mutex
	auth []string
}

func newICMSRecorder(t *testing.T) *icmsRecorder {
	t.Helper()
	r := &icmsRecorder{}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.auth = append(r.auth, req.Header.Get("Authorization"))
		r.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/clusters") {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(r.Close)
	return r
}

func (r *icmsRecorder) received() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.auth...)
}

// icmsCalls are the ICMS cluster-management operations that carry the
// client's own credential.
var icmsCalls = map[string]func(*Client, string) error{
	"register": func(c *Client, u string) error {
		_, err := c.RegisterCluster(context.Background(), u, "acct", &RegisterClusterRequest{})
		return err
	},
	"update JWKS": func(c *Client, u string) error {
		return c.UpdateClusterJWKS(context.Background(), u, "cluster", &UpdateClusterJWKSRequest{})
	},
	"list": func(c *Client, u string) error {
		_, err := c.ListClusters(context.Background(), u, "acct")
		return err
	},
	"delete": func(c *Client, u string) error {
		return c.DeleteCluster(context.Background(), u, "acct", "cluster")
	},
}

func newICMSTestClient(t *testing.T, cfg *Config) *Client {
	t.Helper()
	cfg.AuthType = AuthTypeBearer
	cfg.BaseGRPCURL = "localhost:0"
	c, err := NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestICMSRequests_NeverFallBackToFunctionKey(t *testing.T) {
	for name, call := range icmsCalls {
		t.Run(name, func(t *testing.T) {
			icms := newICMSRecorder(t)
			c := newICMSTestClient(t, &Config{APIKey: "function-key", ICMSURL: icms.URL})

			err := call(c, icms.URL)

			require.ErrorIs(t, err, ErrICMSAdminTokenRequired)
			assert.Empty(t, icms.received(), "no request may reach ICMS without an admin token")
		})
	}
}

func TestICMSRequests_SavedTokenOnlyGoesToConfiguredEndpoint(t *testing.T) {
	configured := newICMSRecorder(t)
	other := newICMSRecorder(t)

	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, cfg *Config)
	}{
		{"icms_url in the config file", func(_ *testing.T, cfg *Config) { cfg.ICMSURL = configured.URL }},
		{"NVCF_ICMS_URL", func(t *testing.T, _ *Config) { t.Setenv("NVCF_ICMS_URL", configured.URL) }},
	} {
		for name, call := range icmsCalls {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				t.Setenv("NVCF_ICMS_URL", "")
				cfg := &Config{APIKey: "function-key", Token: "saved-admin-token", TokenFromState: true}
				tc.setup(t, cfg)
				c := newICMSTestClient(t, cfg)
				before := len(other.received())

				// A URL other than the configured one, as --icms-url passes it.
				err := call(c, other.URL)

				require.ErrorIs(t, err, ErrICMSTokenNotBound)
				assert.Len(t, other.received(), before, "the saved token must not reach another ICMS endpoint")
			})
		}
	}
}

func TestICMSRequests_BoundTokenStillWorks(t *testing.T) {
	for name, call := range icmsCalls {
		t.Run(name, func(t *testing.T) {
			t.Setenv("NVCF_ICMS_URL", "")
			icms := newICMSRecorder(t)
			c := newICMSTestClient(t, &Config{
				APIKey: "function-key", Token: "saved-admin-token", TokenFromState: true, ICMSURL: icms.URL,
			})

			require.NoError(t, call(c, icms.URL))

			assert.Equal(t, []string{"Bearer saved-admin-token"}, icms.received())
		})
	}
}

func TestICMSRequests_ExplicitTokenIsNotRestricted(t *testing.T) {
	t.Setenv("NVCF_ICMS_URL", "")
	configured := newICMSRecorder(t)
	other := newICMSRecorder(t)
	c := newICMSTestClient(t, &Config{Token: "env-admin-token", ICMSURL: configured.URL})

	_, err := c.ListClusters(context.Background(), other.URL, "acct")

	require.NoError(t, err)
	assert.Equal(t, []string{"Bearer env-admin-token"}, other.received())
}

func TestListClusterGroups_SavedTokenOnlyGoesToConfiguredEndpoint(t *testing.T) {
	t.Setenv("NVCF_ICMS_URL", "")
	configured := newICMSRecorder(t)
	other := newICMSRecorder(t)
	c := newICMSTestClient(t, &Config{Token: "saved-admin-token", TokenFromState: true, ICMSURL: configured.URL})

	_, err := c.ListClusterGroups(context.Background(), other.URL, "acct", "saved-admin-token")
	require.ErrorIs(t, err, ErrICMSTokenNotBound)
	assert.Empty(t, other.received())

	// An ICMS API key chosen by the caller is checked against its own binding
	// by the caller, so it is sent as given.
	_, err = c.ListClusterGroups(context.Background(), other.URL, "acct", "icms-api-key")
	require.NoError(t, err)
	assert.Equal(t, []string{"Bearer icms-api-key"}, other.received())
}
