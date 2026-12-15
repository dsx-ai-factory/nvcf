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

package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"nvcf-cli/internal/client"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// --- OIDC Config Parsing ---

func TestOIDCConfigParsing(t *testing.T) {
	t.Run("parses valid K8s OIDC config", func(t *testing.T) {
		raw := `{
			"issuer": "https://kubernetes.default.svc.cluster.local",
			"jwks_uri": "https://172.18.0.2:6443/openid/v1/jwks",
			"response_types_supported": ["id_token"],
			"subject_types_supported": ["public"],
			"id_token_signing_alg_values_supported": ["RS256"]
		}`
		var oidcResponse struct {
			Issuer  string `json:"issuer"`
			JwksURI string `json:"jwks_uri"`
		}
		err := json.Unmarshal([]byte(raw), &oidcResponse)
		require.NoError(t, err)
		assert.Equal(t, "https://kubernetes.default.svc.cluster.local", oidcResponse.Issuer)
		assert.Equal(t, "https://172.18.0.2:6443/openid/v1/jwks", oidcResponse.JwksURI)
	})

	t.Run("parses valid SPIRE OIDC config", func(t *testing.T) {
		raw := `{
			"issuer": "spiffe://ncp-local.nvidia.com",
			"jwks_uri": "http://10.43.100.50:8080/keys",
			"response_types_supported": ["id_token"],
			"id_token_signing_alg_values_supported": ["RS256", "ES256"]
		}`
		var oidcResponse struct {
			Issuer  string `json:"issuer"`
			JwksURI string `json:"jwks_uri"`
		}
		err := json.Unmarshal([]byte(raw), &oidcResponse)
		require.NoError(t, err)
		assert.Equal(t, "spiffe://ncp-local.nvidia.com", oidcResponse.Issuer)
		assert.Equal(t, "http://10.43.100.50:8080/keys", oidcResponse.JwksURI)
	})

	t.Run("handles missing issuer gracefully", func(t *testing.T) {
		raw := `{"jwks_uri": "https://example.com/jwks"}`
		var oidcResponse struct {
			Issuer  string `json:"issuer"`
			JwksURI string `json:"jwks_uri"`
		}
		err := json.Unmarshal([]byte(raw), &oidcResponse)
		require.NoError(t, err)
		assert.Empty(t, oidcResponse.Issuer)
		assert.Equal(t, "https://example.com/jwks", oidcResponse.JwksURI)
	})

	t.Run("handles missing jwks_uri gracefully", func(t *testing.T) {
		raw := `{"issuer": "https://example.com"}`
		var oidcResponse struct {
			Issuer  string `json:"issuer"`
			JwksURI string `json:"jwks_uri"`
		}
		err := json.Unmarshal([]byte(raw), &oidcResponse)
		require.NoError(t, err)
		assert.Equal(t, "https://example.com", oidcResponse.Issuer)
		assert.Empty(t, oidcResponse.JwksURI)
	})

	t.Run("rejects invalid JSON", func(t *testing.T) {
		raw := `not json at all`
		var oidcResponse struct {
			Issuer string `json:"issuer"`
		}
		err := json.Unmarshal([]byte(raw), &oidcResponse)
		assert.Error(t, err)
	})

	t.Run("handles empty JSON object", func(t *testing.T) {
		raw := `{}`
		var oidcResponse struct {
			Issuer  string `json:"issuer"`
			JwksURI string `json:"jwks_uri"`
		}
		err := json.Unmarshal([]byte(raw), &oidcResponse)
		require.NoError(t, err)
		assert.Empty(t, oidcResponse.Issuer)
		assert.Empty(t, oidcResponse.JwksURI)
	})
}

func TestFetchJWKSFromURL(t *testing.T) {
	tests := []struct {
		name          string
		discovery     string
		jwks          string
		failDiscovery bool
		failJWKS      bool
		wantIssuer    string
		wantJWKS      string
		wantError     string
	}{
		{name: "success", discovery: `{"issuer":"https://issuer.example.com","jwks_uri":"https://issuer.example.com/keys"}`, jwks: `{"keys":[{"kid":"test-key"}]}`, wantIssuer: "https://issuer.example.com", wantJWKS: `{"keys":[{"kid":"test-key"}]}`},
		{name: "discovery command failure", failDiscovery: true, wantError: "failed to fetch OIDC config"},
		{name: "invalid discovery JSON", discovery: "not json", wantError: "failed to parse OIDC config"},
		{name: "missing issuer", discovery: `{"jwks_uri":"https://issuer.example.com/keys"}`, wantError: "missing issuer or jwks_uri"},
		{name: "missing JWKS URI", discovery: `{"issuer":"https://issuer.example.com"}`, wantError: "missing issuer or jwks_uri"},
		{name: "JWKS command failure", discovery: `{"issuer":"https://issuer.example.com","jwks_uri":"https://issuer.example.com/keys"}`, failJWKS: true, wantError: "failed to fetch JWKS"},
		{name: "invalid JWKS JSON", discovery: `{"issuer":"https://issuer.example.com","jwks_uri":"https://issuer.example.com/keys"}`, jwks: "not json", wantError: "is not valid JSON"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binDir := t.TempDir()
			kubectl := filepath.Join(binDir, "kubectl")
			script := `#!/bin/sh
case "$*" in
  *nvcf-oidc-probe*)
    [ "$FAKE_DISCOVERY_FAIL" != 1 ] || exit 1
    printf '%s' "$FAKE_DISCOVERY"
    ;;
  *nvcf-jwks-probe*)
    [ "$FAKE_JWKS_FAIL" != 1 ] || exit 1
    printf '%s' "$FAKE_JWKS"
    ;;
  *) exit 2 ;;
esac
`
			require.NoError(t, os.WriteFile(kubectl, []byte(script), 0o755))
			t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("FAKE_DISCOVERY", tt.discovery)
			t.Setenv("FAKE_JWKS", tt.jwks)
			t.Setenv("FAKE_DISCOVERY_FAIL", "")
			t.Setenv("FAKE_JWKS_FAIL", "")
			if tt.failDiscovery {
				t.Setenv("FAKE_DISCOVERY_FAIL", "1")
			}
			if tt.failJWKS {
				t.Setenv("FAKE_JWKS_FAIL", "1")
			}

			issuer, jwks, err := fetchJWKSFromURL(&client.Config{}, "http://spire-oidc:8080/")
			if tt.wantError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantError)
				assert.Empty(t, issuer)
				assert.Empty(t, jwks)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantIssuer, issuer)
			assert.Equal(t, tt.wantJWKS, jwks)
		})
	}
}

func TestDiscoverSpireOIDC(t *testing.T) {
	tests := []struct {
		name            string
		labelOutput     string
		labelFailure    bool
		fallbackOutput  string
		fallbackFailure bool
		want            string
	}{
		{name: "label query success", labelOutput: "10.43.0.10:8080", fallbackOutput: "ignored svc 10.43.0.11:8080", want: "10.43.0.10:8080"},
		{name: "empty label result falls back to oidc discovery", labelOutput: ":", fallbackOutput: "oidc-discovery-provider 10.43.0.12:8080", want: "10.43.0.12:8080"},
		{name: "label failure scans for spire oidc", labelFailure: true, fallbackOutput: "malformed\nother-service 10.43.0.13:8080\nspire-oidc 10.43.0.14:8080", want: "10.43.0.14:8080"},
		{name: "no matching service", labelOutput: ":", fallbackOutput: "malformed\nother-service 10.43.0.15:8080"},
		{name: "fallback command failure", labelOutput: ":", fallbackFailure: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binDir := t.TempDir()
			kubectl := filepath.Join(binDir, "kubectl")
			script := `#!/bin/sh
case "$*" in
  *app.kubernetes.io/name=spiffe-oidc-discovery-provider*)
    [ "$FAKE_LABEL_FAIL" != 1 ] || exit 1
    printf '%s' "$FAKE_LABEL_OUTPUT"
    ;;
  *)
    [ "$FAKE_FALLBACK_FAIL" != 1 ] || exit 1
    printf '%s' "$FAKE_FALLBACK_OUTPUT"
    ;;
esac
`
			require.NoError(t, os.WriteFile(kubectl, []byte(script), 0o755))
			t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("FAKE_LABEL_OUTPUT", tt.labelOutput)
			t.Setenv("FAKE_FALLBACK_OUTPUT", tt.fallbackOutput)
			t.Setenv("FAKE_LABEL_FAIL", "")
			t.Setenv("FAKE_FALLBACK_FAIL", "")
			if tt.labelFailure {
				t.Setenv("FAKE_LABEL_FAIL", "1")
			}
			if tt.fallbackFailure {
				t.Setenv("FAKE_FALLBACK_FAIL", "1")
			}

			assert.Equal(t, tt.want, discoverSpireOIDC(&client.Config{}))
		})
	}
}

func TestFetchClusterJWKS(t *testing.T) {
	tests := []struct {
		name            string
		manualIssuer    string
		serviceOutput   string
		spireDiscovery  string
		spireJWKS       string
		spireFetchFails bool
		k8sDiscovery    string
		k8sJWKS         string
		k8sJWKSFailure  bool
		wantIssuer      string
		wantJWKS        string
		wantIdentity    string
		wantError       string
	}{
		{name: "manual custom issuer", manualIssuer: "https://issuer.example.com", spireDiscovery: `{"issuer":"https://issuer.example.com","jwks_uri":"https://issuer.example.com/keys"}`, spireJWKS: `{"keys":[{"kid":"custom-key"}]}`, wantIssuer: "https://issuer.example.com", wantJWKS: `{"keys":[{"kid":"custom-key"}]}`, wantIdentity: "custom"},
		{name: "manual SPIRE issuer", manualIssuer: "http://spire-oidc:8080", spireDiscovery: `{"issuer":"spiffe://example.org","jwks_uri":"http://spire-oidc:8080/keys"}`, spireJWKS: `{"keys":[{"kid":"spire-key"}]}`, wantIssuer: "spiffe://example.org", wantJWKS: `{"keys":[{"kid":"spire-key"}]}`, wantIdentity: "spire"},
		{name: "auto detected SPIRE", serviceOutput: "spire-oidc 10.43.0.10:8080", spireDiscovery: `{"issuer":"spiffe://example.org","jwks_uri":"http://spire-oidc/keys"}`, spireJWKS: `{"keys":[{"kid":"auto-spire-key"}]}`, wantIssuer: "spiffe://example.org", wantJWKS: `{"keys":[{"kid":"auto-spire-key"}]}`, wantIdentity: "spire"},
		{name: "no SPIRE falls back to Kubernetes", serviceOutput: "other-service 10.43.0.11:8080", k8sDiscovery: `{"issuer":"https://kubernetes.default.svc.cluster.local"}`, k8sJWKS: `{"keys":[{"kid":"psat-key"}]}`, wantIssuer: "https://kubernetes.default.svc.cluster.local", wantJWKS: `{"keys":[{"kid":"psat-key"}]}`, wantIdentity: "psat"},
		{name: "SPIRE fetch failure falls back to Kubernetes", serviceOutput: "spire-oidc 10.43.0.12:8080", spireFetchFails: true, k8sDiscovery: `{"issuer":"https://kubernetes.default.svc.cluster.local"}`, k8sJWKS: `{"keys":[{"kid":"fallback-key"}]}`, wantIssuer: "https://kubernetes.default.svc.cluster.local", wantJWKS: `{"keys":[{"kid":"fallback-key"}]}`, wantIdentity: "psat"},
		{name: "Kubernetes fallback error propagates", serviceOutput: "other-service 10.43.0.13:8080", k8sDiscovery: `{"issuer":"https://kubernetes.default.svc.cluster.local"}`, k8sJWKSFailure: true, wantError: "failed to fetch JWKS"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binDir := t.TempDir()
			kubectl := filepath.Join(binDir, "kubectl")
			script := `#!/bin/sh
case "$*" in
  *nvcf-oidc-probe*)
    printf 'oidc\n' >> "$FAKE_SPIRE_PROBES"
    [ "$FAKE_SPIRE_FETCH_FAIL" != 1 ] || exit 1
    printf '%s' "$FAKE_SPIRE_DISCOVERY"
    ;;
  *nvcf-jwks-probe*)
    printf 'jwks\n' >> "$FAKE_SPIRE_PROBES"
    [ "$FAKE_SPIRE_FETCH_FAIL" != 1 ] || exit 1
    printf '%s' "$FAKE_SPIRE_JWKS"
    ;;
  *"app.kubernetes.io/name=spiffe-oidc-discovery-provider"*) printf ':' ;;
  *"get svc -A"*) printf '%s' "$FAKE_SERVICE_OUTPUT" ;;
  *"get --raw /.well-known/openid-configuration"*) printf '%s' "$FAKE_K8S_DISCOVERY" ;;
  *"get --raw /openid/v1/jwks"*)
    [ "$FAKE_K8S_JWKS_FAIL" != 1 ] || exit 1
    printf '%s' "$FAKE_K8S_JWKS"
    ;;
  *) exit 2 ;;
esac
`
			require.NoError(t, os.WriteFile(kubectl, []byte(script), 0o755))
			t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
			probeLog := filepath.Join(binDir, "spire-probes")
			t.Setenv("FAKE_SPIRE_PROBES", probeLog)
			t.Setenv("FAKE_SERVICE_OUTPUT", tt.serviceOutput)
			t.Setenv("FAKE_SPIRE_DISCOVERY", tt.spireDiscovery)
			t.Setenv("FAKE_SPIRE_JWKS", tt.spireJWKS)
			t.Setenv("FAKE_K8S_DISCOVERY", tt.k8sDiscovery)
			t.Setenv("FAKE_K8S_JWKS", tt.k8sJWKS)
			t.Setenv("FAKE_SPIRE_FETCH_FAIL", "")
			t.Setenv("FAKE_K8S_JWKS_FAIL", "")
			if tt.spireFetchFails {
				t.Setenv("FAKE_SPIRE_FETCH_FAIL", "1")
			}
			if tt.k8sJWKSFailure {
				t.Setenv("FAKE_K8S_JWKS_FAIL", "1")
			}

			issuer, jwks, identity, err := fetchClusterJWKS(&client.Config{}, tt.manualIssuer)
			if tt.manualIssuer == "" && strings.HasPrefix(tt.serviceOutput, "other-service ") {
				_, probeErr := os.Stat(probeLog)
				require.ErrorIs(t, probeErr, os.ErrNotExist, "absent SPIRE must not launch probe pods")
			} else {
				probeCalls, probeErr := os.ReadFile(probeLog)
				require.NoError(t, probeErr)
				assert.Contains(t, string(probeCalls), "oidc\n")
				if !tt.spireFetchFails {
					assert.Contains(t, string(probeCalls), "jwks\n")
				}
			}
			if tt.wantError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantError)
				assert.Empty(t, issuer)
				assert.Empty(t, jwks)
				assert.Empty(t, identity)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantIssuer, issuer)
			assert.Equal(t, tt.wantJWKS, jwks)
			assert.Equal(t, tt.wantIdentity, identity)
		})
	}
}

func TestOIDCIssuerDirectDiscovery(t *testing.T) {
	tests := []struct {
		name   string
		issuer string
		want   bool
	}{
		{"EKS public issuer", "https://oidc.eks.eu-west-1.amazonaws.com/id/cluster-id", true},
		{"custom HTTPS issuer", "https://issuer.example.com/nvcf", true},
		{"Kubernetes service issuer", "https://kubernetes.default.svc.cluster.local", false},
		{"Kubernetes default alias", "https://kubernetes.default", false},
		{"in-cluster service host", "https://oidc.nvcf.svc.cluster.local", false},
		{"plain SPIFFE issuer", "spiffe://ncp-local.nvidia.com", false},
		{"empty issuer", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, supportsDirectOIDCDiscovery(tt.issuer))
		})
	}
}

func TestFetchDirectOIDCJWKS(t *testing.T) {
	t.Run("fetches JWKS from issuer discovery document", func(t *testing.T) {
		mux := http.NewServeMux()
		server := httptest.NewServer(mux)
		defer server.Close()

		mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, http.MethodGet, r.Method)
			_, _ = w.Write([]byte(`{"issuer":"` + server.URL + `","jwks_uri":"` + server.URL + `/keys"}`))
		})
		mux.HandleFunc("/keys", func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, http.MethodGet, r.Method)
			_, _ = w.Write([]byte(`{"keys":[{"kid":"eks-public-key"}]}`))
		})

		issuer, jwks, err := fetchDirectOIDCJWKS(context.Background(), server.URL, server.Client())
		require.NoError(t, err)
		assert.Equal(t, server.URL, issuer)
		assert.Contains(t, jwks, "eks-public-key")
	})

	t.Run("resolves relative jwks_uri against discovery document", func(t *testing.T) {
		mux := http.NewServeMux()
		server := httptest.NewServer(mux)
		defer server.Close()

		mux.HandleFunc("/oidc/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, http.MethodGet, r.Method)
			_, _ = w.Write([]byte(`{"issuer":"` + server.URL + `/oidc","jwks_uri":"/jwks"}`))
		})
		mux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, http.MethodGet, r.Method)
			_, _ = w.Write([]byte(`{"keys":[{"kid":"relative-key"}]}`))
		})

		issuer, jwks, err := fetchDirectOIDCJWKS(context.Background(), server.URL+"/oidc", server.Client())
		require.NoError(t, err)
		assert.Equal(t, server.URL+"/oidc", issuer)
		assert.Contains(t, jwks, "relative-key")
	})

	t.Run("rejects discovery issuer mismatch", func(t *testing.T) {
		mux := http.NewServeMux()
		server := httptest.NewServer(mux)
		defer server.Close()

		mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, http.MethodGet, r.Method)
			_, _ = w.Write([]byte(`{"issuer":"https://different.example.com","jwks_uri":"` + server.URL + `/keys"}`))
		})
		mux.HandleFunc("/keys", func(w http.ResponseWriter, r *http.Request) {
			t.Fatalf("JWKS endpoint should not be called when issuer mismatches")
		})

		issuer, jwks, err := fetchDirectOIDCJWKS(context.Background(), server.URL, server.Client())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "does not match requested issuer")
		assert.Empty(t, issuer)
		assert.Empty(t, jwks)
	})
}

func TestFetchDirectOIDCJWKSErrors(t *testing.T) {
	tests := []struct {
		name            string
		discoveryStatus int
		discoveryBody   string
		jwksStatus      int
		jwksBody        string
		badJWKSURI      bool
		nilClient       bool
		wantError       string
	}{
		{name: "discovery HTTP error", discoveryStatus: http.StatusBadGateway, discoveryBody: "discovery unavailable", wantError: "502 from"},
		{name: "malformed discovery JSON", discoveryBody: "not json", wantError: "failed to parse OIDC config"},
		{name: "missing issuer", discoveryBody: `{"jwks_uri":"/keys"}`, wantError: "missing issuer or jwks_uri"},
		{name: "missing JWKS URI", discoveryBody: `{"issuer":"placeholder"}`, wantError: "missing issuer or jwks_uri"},
		{name: "invalid JWKS URI", badJWKSURI: true, wantError: "failed to resolve JWKS URI"},
		{name: "JWKS HTTP error", jwksStatus: http.StatusBadGateway, jwksBody: "keys unavailable", wantError: "502 from"},
		{name: "malformed JWKS JSON", jwksBody: "not json", wantError: "is not valid JSON"},
		{name: "nil client uses default", jwksBody: `{"keys":[{"kid":"default-client-key"}]}`, nilClient: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			server := httptest.NewServer(mux)
			defer server.Close()

			mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
				status := tt.discoveryStatus
				if status == 0 {
					status = http.StatusOK
				}
				w.WriteHeader(status)
				body := tt.discoveryBody
				if body == "" {
					jwksURI := server.URL + "/keys"
					if tt.badJWKSURI {
						jwksURI = "%zz"
					}
					body = `{"issuer":"` + server.URL + `","jwks_uri":"` + jwksURI + `"}`
				} else if tt.name == "missing JWKS URI" {
					body = `{"issuer":"` + server.URL + `"}`
				} else if tt.name == "missing issuer" {
					body = `{"jwks_uri":"` + server.URL + `/keys"}`
				}
				_, _ = w.Write([]byte(body))
			})
			mux.HandleFunc("/keys", func(w http.ResponseWriter, r *http.Request) {
				status := tt.jwksStatus
				if status == 0 {
					status = http.StatusOK
				}
				w.WriteHeader(status)
				body := tt.jwksBody
				if body == "" {
					body = `{"keys":[{"kid":"test-key"}]}`
				}
				_, _ = w.Write([]byte(body))
			})

			var httpClient *http.Client = server.Client()
			if tt.nilClient {
				httpClient = nil
			}
			issuer, jwks, err := fetchDirectOIDCJWKS(context.Background(), server.URL, httpClient)
			if tt.wantError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantError)
				assert.Empty(t, issuer)
				assert.Empty(t, jwks)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, server.URL, issuer)
			assert.Contains(t, jwks, "default-client-key")
		})
	}
}

func TestFetchK8sOIDCJWKSDirectDiscovery(t *testing.T) {
	tests := []struct {
		name            string
		discoveryStatus int
		wantJWKS        string
		wantK8sJWKS     bool
	}{
		{name: "direct discovery succeeds"},
		{name: "direct discovery failure falls back", discoveryStatus: http.StatusBadGateway, wantJWKS: `{"keys":[{"kid":"kubernetes-fallback-key"}]}`, wantK8sJWKS: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var server *httptest.Server
			server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				switch r.URL.Path {
				case "/.well-known/openid-configuration":
					if tt.discoveryStatus != 0 {
						http.Error(w, "discovery unavailable", tt.discoveryStatus)
						return
					}
					_, _ = w.Write([]byte(`{"issuer":"` + server.URL + `","jwks_uri":"` + server.URL + `/keys"}`))
				case "/keys":
					_, _ = w.Write([]byte(`{"keys":[{"kid":"direct-key"}]}`))
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()

			binDir := t.TempDir()
			kubectl := filepath.Join(binDir, "kubectl")
			calls := filepath.Join(binDir, "calls")
			script := `#!/bin/sh
case "$*" in
  *"get --raw /.well-known/openid-configuration"*) printf '%s' "$FAKE_DISCOVERY" ;;
  *"get --raw /openid/v1/jwks"*) printf '%s\n' k8s-jwks >> "$FAKE_CALLS"; printf '%s' "$FAKE_K8S_JWKS" ;;
  *) exit 2 ;;
esac
`
			require.NoError(t, os.WriteFile(kubectl, []byte(script), 0o755))
			t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("FAKE_DISCOVERY", `{"issuer":"`+server.URL+`"}`)
			t.Setenv("FAKE_K8S_JWKS", tt.wantJWKS)
			t.Setenv("FAKE_CALLS", calls)

			issuer, jwks, err := fetchK8sOIDCJWKS(&client.Config{})
			require.NoError(t, err)
			assert.Equal(t, server.URL, issuer)
			if tt.wantK8sJWKS {
				assert.Equal(t, tt.wantJWKS, jwks)
				data, readErr := os.ReadFile(calls)
				require.NoError(t, readErr)
				assert.Contains(t, string(data), "k8s-jwks")
			} else {
				assert.Contains(t, jwks, "direct-key")
				_, readErr := os.Stat(calls)
				assert.True(t, os.IsNotExist(readErr), "Kubernetes JWKS command should not be called")
			}
		})
	}
}

func TestFetchK8sOIDCJWKSErrors(t *testing.T) {
	tests := []struct {
		name          string
		discovery     string
		jwks          string
		failDiscovery bool
		failJWKS      bool
		wantError     string
	}{
		{name: "discovery command failure", failDiscovery: true, wantError: "failed to fetch OIDC configuration"},
		{name: "malformed discovery JSON", discovery: "not json", wantError: "failed to parse OIDC configuration"},
		{name: "missing issuer", discovery: `{"jwks_uri":"https://example.com/keys"}`, wantError: "does not contain an issuer"},
		{name: "JWKS command failure", discovery: `{"issuer":"https://kubernetes.default.svc.cluster.local"}`, failJWKS: true, wantError: "failed to fetch JWKS"},
		{name: "malformed JWKS JSON", discovery: `{"issuer":"https://kubernetes.default.svc.cluster.local"}`, jwks: "not json", wantError: "fetched JWKS is not valid JSON"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binDir := t.TempDir()
			kubectl := filepath.Join(binDir, "kubectl")
			script := `#!/bin/sh
case "$*" in
  *"get --raw /.well-known/openid-configuration"*)
    [ "$FAKE_DISCOVERY_FAIL" != 1 ] || exit 1
    printf '%s' "$FAKE_DISCOVERY"
    ;;
  *"get --raw /openid/v1/jwks"*)
    [ "$FAKE_JWKS_FAIL" != 1 ] || exit 1
    printf '%s' "$FAKE_JWKS"
    ;;
  *) exit 2 ;;
esac
`
			require.NoError(t, os.WriteFile(kubectl, []byte(script), 0o755))
			t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("FAKE_DISCOVERY", tt.discovery)
			t.Setenv("FAKE_JWKS", tt.jwks)
			t.Setenv("FAKE_DISCOVERY_FAIL", "")
			t.Setenv("FAKE_JWKS_FAIL", "")
			if tt.failDiscovery {
				t.Setenv("FAKE_DISCOVERY_FAIL", "1")
			}
			if tt.failJWKS {
				t.Setenv("FAKE_JWKS_FAIL", "1")
			}

			issuer, jwks, err := fetchK8sOIDCJWKS(&client.Config{})
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantError)
			assert.Empty(t, issuer)
			assert.Empty(t, jwks)
		})
	}
}

// --- JWKS Validation ---

func TestJWKSValidation(t *testing.T) {
	t.Run("accepts valid JWKS with RSA key", func(t *testing.T) {
		jwks := `{"keys":[{"kty":"RSA","kid":"test-key-1","alg":"RS256","n":"0vx7agoebGcQSuuPiLJXZptN9nndrQmbXEps2aiAFbWhM78LhWx4cbbfAAtVT86zwu1RK7aPFFxuhDR1L6tSoc_BJECPebWKRXjBZCiFV4n3oknjhMstn64tZ_2W-5JsGY4Hc5n9yBXArwl93lqt7_RN5w6Cf0h4QyQ5v-65YGjQR0_FDW2QvzqY368QQMicAtaSqzs8KJZgnYb9c7d0zgdAZHzu6qMQvRL5hajrn1n91CbOpbISD08qNLyrdkt-bFTWhAI4vMQFh6WeZu0fM4lFd2NcRwr3XPksINHaQ-G_xBniIqbw0Ls1jF44-csFCur-kEgU8awapJzKnqDKgw","e":"AQAB"}]}`
		var check json.RawMessage
		err := json.Unmarshal([]byte(jwks), &check)
		assert.NoError(t, err)
	})

	t.Run("accepts valid JWKS with EC key", func(t *testing.T) {
		jwks := `{"keys":[{"kty":"EC","kid":"spire-ec-1","crv":"P-256","x":"f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU","y":"x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0"}]}`
		var check json.RawMessage
		err := json.Unmarshal([]byte(jwks), &check)
		assert.NoError(t, err)
	})

	t.Run("accepts JWKS with multiple keys", func(t *testing.T) {
		jwks := `{"keys":[{"kty":"RSA","kid":"k1","alg":"RS256","n":"abc","e":"AQAB"},{"kty":"EC","kid":"k2","crv":"P-256","x":"abc","y":"def"}]}`
		var check json.RawMessage
		err := json.Unmarshal([]byte(jwks), &check)
		assert.NoError(t, err)
	})

	t.Run("accepts empty keys array", func(t *testing.T) {
		jwks := `{"keys":[]}`
		var check json.RawMessage
		err := json.Unmarshal([]byte(jwks), &check)
		assert.NoError(t, err)
	})

	t.Run("rejects invalid JWKS JSON", func(t *testing.T) {
		jwks := `not valid json`
		var check json.RawMessage
		err := json.Unmarshal([]byte(jwks), &check)
		assert.Error(t, err)
	})

	t.Run("rejects truncated JSON", func(t *testing.T) {
		jwks := `{"keys":[{"kty":"RSA"`
		var check json.RawMessage
		err := json.Unmarshal([]byte(jwks), &check)
		assert.Error(t, err)
	})
}

// --- Identity Source Detection ---
// Tests the logic used in fetchClusterJWKS to determine identity source from URL.

func TestIdentitySourceDetection(t *testing.T) {
	tests := []struct {
		name     string
		url      string
		expected string
	}{
		{"SPIRE OIDC service URL", "http://spire-oidc.spire-system:8080", "spire"},
		{"SPIFFE scheme URL", "spiffe://ncp-local.nvidia.com", "spire"},
		{"spiffe in path", "http://10.0.0.1:8080/spiffe/keys", "spire"},
		{"SPIRE in subdomain", "http://spire-oidc-discovery.spire:8080", "spire"},
		{"K8s API server URL", "https://kubernetes.default.svc.cluster.local", "custom"},
		{"arbitrary custom URL", "http://my-custom-oidc:8080", "custom"},
		{"empty URL", "", "custom"},
		{"localhost URL", "http://localhost:8080", "custom"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Mirror the logic in fetchClusterJWKS
			identitySource := "custom"
			if strings.Contains(tt.url, "spire") || strings.Contains(tt.url, "spiffe") {
				identitySource = "spire"
			}
			assert.Equal(t, tt.expected, identitySource)
		})
	}
}

// --- SPIRE Service Discovery Parsing ---
// Tests the kubectl output parsing logic used in discoverSpireOIDC.

func TestSpireServiceDiscoveryParsing(t *testing.T) {
	// parseSpireFromKubectl mirrors the fallback scanning loop in discoverSpireOIDC
	parseSpireFromKubectl := func(output string) string {
		for _, line := range strings.Split(output, "\n") {
			parts := strings.Fields(line)
			if len(parts) == 2 && (strings.Contains(parts[0], "oidc-discovery") || strings.Contains(parts[0], "spire-oidc")) {
				return parts[1]
			}
		}
		return ""
	}

	t.Run("finds spiffe-oidc-discovery-provider service", func(t *testing.T) {
		output := "kube-dns 10.43.0.10:53\nspiffe-oidc-discovery-provider 10.43.100.50:8080\napi 10.43.225.193:8080"
		assert.Equal(t, "10.43.100.50:8080", parseSpireFromKubectl(output))
	})

	t.Run("finds spire-oidc service", func(t *testing.T) {
		output := "kube-dns 10.43.0.10:53\nspire-oidc 10.43.200.10:8080\napi 10.43.225.193:8080"
		assert.Equal(t, "10.43.200.10:8080", parseSpireFromKubectl(output))
	})

	t.Run("returns first match when multiple SPIRE services present", func(t *testing.T) {
		output := "spiffe-oidc-discovery-provider 10.43.100.50:8080\nspire-oidc 10.43.200.10:9090"
		assert.Equal(t, "10.43.100.50:8080", parseSpireFromKubectl(output))
	})

	t.Run("returns empty when no SPIRE service found", func(t *testing.T) {
		output := "kube-dns 10.43.0.10:53\napi 10.43.225.193:8080\nnats 10.43.50.100:4222"
		assert.Empty(t, parseSpireFromKubectl(output))
	})

	t.Run("handles empty output", func(t *testing.T) {
		assert.Empty(t, parseSpireFromKubectl(""))
	})

	t.Run("handles single-column output gracefully", func(t *testing.T) {
		output := "kube-dns\nspire-oidc\napi"
		// Single-column lines should not match (no IP:port)
		assert.Empty(t, parseSpireFromKubectl(output))
	})

	t.Run("handles extra whitespace", func(t *testing.T) {
		output := "  spire-oidc   10.43.200.10:8080  "
		// strings.Fields handles extra whitespace, but len check expects exactly 2
		// With leading/trailing spaces, Fields still produces 2 elements
		assert.Equal(t, "10.43.200.10:8080", parseSpireFromKubectl(output))
	})

	t.Run("ignores partial name matches without oidc-discovery or spire-oidc", func(t *testing.T) {
		output := "spire-server 10.43.10.1:8081\nspire-agent 10.43.10.2:8082"
		assert.Empty(t, parseSpireFromKubectl(output))
	})
}

// --- getICMSURL ---

func TestGetICMSURL(t *testing.T) {
	t.Run("returns icms flag value when set", func(t *testing.T) {
		cmd := &cobra.Command{}
		addClusterICMSURLFlags(cmd)
		_ = cmd.Flags().Set("icms-url", "http://custom-sis:8080")

		config := &client.Config{BaseHTTPURL: "http://default-api:8080"}
		result := getICMSURL(cmd, config)
		assert.Equal(t, "http://custom-sis:8080", result)
	})

	t.Run("returns icms env value before config", func(t *testing.T) {
		t.Setenv("NVCF_ICMS_URL", "http://icms-env:8080")
		cmd := &cobra.Command{}
		addClusterICMSURLFlags(cmd)

		config := &client.Config{BaseHTTPURL: "http://default-api:8080"}
		result := getICMSURL(cmd, config)
		assert.Equal(t, "http://icms-env:8080", result)
	})

	t.Run("falls back to config BaseHTTPURL when flag empty", func(t *testing.T) {
		cmd := &cobra.Command{}
		addClusterICMSURLFlags(cmd)

		config := &client.Config{BaseHTTPURL: "http://default-api:8080"}
		result := getICMSURL(cmd, config)
		assert.Equal(t, "http://default-api:8080", result)
	})

	t.Run("returns config ICMS URL before deriving from BaseHTTPURL", func(t *testing.T) {
		cmd := &cobra.Command{}
		addClusterICMSURLFlags(cmd)

		config := &client.Config{
			BaseHTTPURL: "http://api.localhost:8080",
			ICMSURL:     "http://configured-sis.localhost:8080",
		}
		result := getICMSURL(cmd, config)
		assert.Equal(t, "http://configured-sis.localhost:8080", result)
	})

	t.Run("returns empty when both flag and config are empty", func(t *testing.T) {
		cmd := &cobra.Command{}
		addClusterICMSURLFlags(cmd)

		config := &client.Config{}
		result := getICMSURL(cmd, config)
		assert.Empty(t, result)
	})

	t.Run("flag takes precedence over config", func(t *testing.T) {
		cmd := &cobra.Command{}
		addClusterICMSURLFlags(cmd)
		_ = cmd.Flags().Set("icms-url", "http://flag-url:9090")

		config := &client.Config{BaseHTTPURL: "http://config-url:8080"}
		result := getICMSURL(cmd, config)
		assert.Equal(t, "http://flag-url:9090", result)
	})
}

// --- Helm Values Identity Source ---
// Tests that the correct identitySource string is determined for helm output.

func TestHelmValuesIdentitySource(t *testing.T) {
	tests := []struct {
		name       string
		issuerURL  string
		wantSource string
	}{
		{"SPIRE URL produces spire", "http://spire-oidc.spire-system:8080", "spire"},
		{"spiffe URL produces spire", "spiffe://ncp-local.nvidia.com", "spire"},
		{"K8s URL produces custom", "https://kubernetes.default.svc.cluster.local", "custom"},
		{"generic URL produces custom", "http://my-custom-oidc:8080", "custom"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			identitySource := "custom"
			if strings.Contains(tt.issuerURL, "spire") || strings.Contains(tt.issuerURL, "spiffe") {
				identitySource = "spire"
			}
			assert.Equal(t, tt.wantSource, identitySource)
		})
	}
}

// --- Helm values schema ---
// Locks in the YAML key shape consumed by the nvca-operator chart's
// `## @param` schema (top-level clusterID/clusterGroupID/ncaID with the
// mixed-case "ID" suffix). The chart's self-managed-nvcfbackend-cm.yaml
// renders these into the cluster-dto.yaml that the operator's mapper
// deserializes into NVCFBackend.spec.clusterConfig. Getting the casing
// or nesting wrong leaves ClusterID empty and trips the preflight reject
// in pkg/operator/reconcile/nvcaagent_reconcile.go.

func TestHelmValuesYAMLSchema(t *testing.T) {
	vals := helmValues{
		ClusterID:      "cl-123",
		ClusterGroupID: "cg-456",
		NcaID:          "nca-789",
		SelfManaged: selfManagedValues{
			IdentitySource:  "psat",
			Region:          "us-west-1",
			ICMSServiceURL:  "http://sis.localhost:18080",
			ReValServiceURL: "http://reval.localhost:18080",
			NATSURL:         "nats://nats.localhost:4222",
		},
	}

	out, err := yaml.Marshal(vals)
	require.NoError(t, err)

	got := string(out)
	// Top-level keys with capital-ID suffix.
	assert.Contains(t, got, "clusterID: cl-123")
	assert.Contains(t, got, "clusterGroupID: cg-456")
	assert.Contains(t, got, "ncaID: nca-789")
	assert.NotContains(t, got, "\nregion: us-west-1")
	// Region is chart configuration and identitySource is CLI lifecycle
	// metadata; both stay nested under selfManaged.
	assert.Contains(t, got, "selfManaged:\n    identitySource: psat\n    region: us-west-1")
	assert.Contains(t, got, "icmsServiceURL: http://sis.localhost:18080")
	assert.Contains(t, got, "revalServiceURL: http://reval.localhost:18080")
	assert.Contains(t, got, "natsURL: nats://nats.localhost:4222")
	// Old (pre-fix) schema must not appear, these keys would silently
	// fall through to chart defaults and leave the operator with empty IDs.
	assert.NotContains(t, got, "clusterId:")
	assert.NotContains(t, got, "clusterGroupId:")
	assert.NotContains(t, got, "ncaId:")
}

// --- OIDC URL Construction ---
// Tests that the OIDC discovery URL is built correctly from the base URL.

func TestOIDCURLConstruction(t *testing.T) {
	t.Run("appends well-known path to base URL", func(t *testing.T) {
		baseURL := "http://10.43.100.50:8080"
		oidcURL := strings.TrimRight(baseURL, "/") + "/.well-known/openid-configuration"
		assert.Equal(t, "http://10.43.100.50:8080/.well-known/openid-configuration", oidcURL)
	})

	t.Run("strips trailing slash before appending", func(t *testing.T) {
		baseURL := "http://10.43.100.50:8080/"
		oidcURL := strings.TrimRight(baseURL, "/") + "/.well-known/openid-configuration"
		assert.Equal(t, "http://10.43.100.50:8080/.well-known/openid-configuration", oidcURL)
	})

	t.Run("handles multiple trailing slashes", func(t *testing.T) {
		baseURL := "http://10.43.100.50:8080///"
		oidcURL := strings.TrimRight(baseURL, "/") + "/.well-known/openid-configuration"
		assert.Equal(t, "http://10.43.100.50:8080/.well-known/openid-configuration", oidcURL)
	})

	t.Run("handles URL with path", func(t *testing.T) {
		baseURL := "http://10.43.100.50:8080/oidc"
		oidcURL := strings.TrimRight(baseURL, "/") + "/.well-known/openid-configuration"
		assert.Equal(t, "http://10.43.100.50:8080/oidc/.well-known/openid-configuration", oidcURL)
	})
}

// --- Register Response Parsing ---
// Tests extraction of cluster group ID and cluster ID from the register response.

func TestRegisterResponseParsing(t *testing.T) {
	t.Run("extracts IDs from nested response", func(t *testing.T) {
		respJSON := `{
			"clusterGroup": {
				"id": "cg-abc-123",
				"clusters": [{"id": "cl-def-456"}]
			}
		}`
		var resp client.RegisterClusterResponse
		err := json.Unmarshal([]byte(respJSON), &resp)
		require.NoError(t, err)

		clusterGroupID := resp.ClusterGroup.ID
		if clusterGroupID == "" {
			clusterGroupID = resp.ClusterGroupID
		}
		assert.Equal(t, "cg-abc-123", clusterGroupID)

		clusterID := ""
		if len(resp.ClusterGroup.Clusters) > 0 {
			clusterID = resp.ClusterGroup.Clusters[0].ID
		}
		if clusterID == "" {
			clusterID = resp.ClusterID
		}
		assert.Equal(t, "cl-def-456", clusterID)
	})

	t.Run("falls back to top-level IDs", func(t *testing.T) {
		respJSON := `{
			"clusterGroupId": "cg-top-789",
			"clusterId": "cl-top-012"
		}`
		var resp client.RegisterClusterResponse
		err := json.Unmarshal([]byte(respJSON), &resp)
		require.NoError(t, err)

		clusterGroupID := resp.ClusterGroup.ID
		if clusterGroupID == "" {
			clusterGroupID = resp.ClusterGroupID
		}
		assert.Equal(t, "cg-top-789", clusterGroupID)

		clusterID := ""
		if len(resp.ClusterGroup.Clusters) > 0 {
			clusterID = resp.ClusterGroup.Clusters[0].ID
		}
		if clusterID == "" {
			clusterID = resp.ClusterID
		}
		assert.Equal(t, "cl-top-012", clusterID)
	})

	t.Run("handles empty clusters array", func(t *testing.T) {
		respJSON := `{
			"clusterGroup": {
				"id": "cg-abc-123",
				"clusters": []
			},
			"clusterId": "cl-fallback"
		}`
		var resp client.RegisterClusterResponse
		err := json.Unmarshal([]byte(respJSON), &resp)
		require.NoError(t, err)

		clusterID := ""
		if len(resp.ClusterGroup.Clusters) > 0 {
			clusterID = resp.ClusterGroup.Clusters[0].ID
		}
		if clusterID == "" {
			clusterID = resp.ClusterID
		}
		assert.Equal(t, "cl-fallback", clusterID)
	})
}

// --- buildKubectlCommand ---

func TestBuildKubectlCommand(t *testing.T) {
	t.Run("builds basic kubectl command without kubeconfig", func(t *testing.T) {
		config := &client.Config{}
		cmd := buildKubectlCommand(config, []string{"get", "pods"})
		assert.Equal(t, "kubectl", cmd.Path[strings.LastIndex(cmd.Path, "/")+1:])
		assert.Contains(t, cmd.Args, "get")
		assert.Contains(t, cmd.Args, "pods")
	})

	t.Run("includes kubeconfig when specified", func(t *testing.T) {
		config := &client.Config{KubeconfigPath: "/home/user/.kube/config"}
		cmd := buildKubectlCommand(config, []string{"get", "svc"})
		found := false
		for i, arg := range cmd.Args {
			if arg == "--kubeconfig" && i+1 < len(cmd.Args) && cmd.Args[i+1] == "/home/user/.kube/config" {
				found = true
			}
		}
		assert.True(t, found, "kubeconfig flag not found in command args: %v", cmd.Args)
	})

	t.Run("includes kube context when specified", func(t *testing.T) {
		config := &client.Config{KubeContext: "k3d-compute"}
		cmd := buildKubectlCommand(config, []string{"get", "--raw", "/openid/v1/jwks"})
		assert.Contains(t, cmd.Args, "--context")
		assert.Contains(t, cmd.Args, "k3d-compute")
	})

	t.Run("puts both global flags before the subcommand args", func(t *testing.T) {
		config := &client.Config{KubeconfigPath: "/home/user/.kube/config", KubeContext: "k3d-compute"}
		cmd := buildKubectlCommand(config, []string{"get", "pods"})
		assert.Equal(t,
			[]string{"kubectl", "--context", "k3d-compute", "--kubeconfig", "/home/user/.kube/config", "get", "pods"},
			cmd.Args)
	})

	t.Run("preserves all arguments", func(t *testing.T) {
		config := &client.Config{}
		args := []string{"get", "svc", "-A", "-l", "app=spire-oidc", "-o", "jsonpath={.items}"}
		cmd := buildKubectlCommand(config, args)
		for _, expected := range args {
			assert.Contains(t, cmd.Args, expected)
		}
	})
}

// --- parseTokenFromOutput (from cluster_utils.go) ---

func TestParseTokenFromOutput(t *testing.T) {
	t.Run("extracts token from OpenBao output", func(t *testing.T) {
		output := "Key                Value\n---                -----\ntoken              eyJhbGciOi.test.token123\ntoken_accessor     abc123"
		token, err := parseTokenFromOutput(output)
		require.NoError(t, err)
		assert.Equal(t, "eyJhbGciOi.test.token123", token)
	})

	t.Run("returns error when no token in output", func(t *testing.T) {
		output := "Key                Value\n---                -----\ndata               some-data"
		_, err := parseTokenFromOutput(output)
		assert.Error(t, err)
	})

	t.Run("returns error for empty output", func(t *testing.T) {
		_, err := parseTokenFromOutput("")
		assert.Error(t, err)
	})
}

// --- maskSensitiveData (from cluster_utils.go) ---

func TestMaskSensitiveData(t *testing.T) {
	t.Run("masks long data preserving edges", func(t *testing.T) {
		data := "abcdefghijklmnopqrstuvwxyz0123456789"
		masked := maskSensitiveData(data)
		assert.True(t, strings.HasPrefix(masked, "abcdefghij"), "should preserve first 10 chars")
		assert.True(t, strings.HasSuffix(masked, "0123456789"), "should preserve last 10 chars (approx)")
		assert.Contains(t, masked, "***")
	})

	t.Run("masks short data completely", func(t *testing.T) {
		data := "short"
		masked := maskSensitiveData(data)
		assert.Equal(t, "*****", masked)
	})

	t.Run("masks medium data preserving first and last 4 chars", func(t *testing.T) {
		data := "abcdefghijklmnopqrst" // exactly 20 chars
		masked := maskSensitiveData(data)
		assert.True(t, strings.HasPrefix(masked, "abcd"), "should start with first 4 chars, got: %s", masked)
		assert.True(t, strings.HasSuffix(masked, "qrst"), "should end with last 4 chars, got: %s", masked)
	})
}

// --- parseJSONField (from cluster_utils.go) ---

func TestParseJSONField(t *testing.T) {
	t.Run("extracts field from JSON string", func(t *testing.T) {
		json := `{"name": "test-cluster", "id": "abc-123"}`
		val, err := parseJSONField(json, "name")
		require.NoError(t, err)
		assert.Equal(t, "test-cluster", val)
	})

	t.Run("extracts id field", func(t *testing.T) {
		json := `{"name": "test", "id": "uuid-456"}`
		val, err := parseJSONField(json, "id")
		require.NoError(t, err)
		assert.Equal(t, "uuid-456", val)
	})

	t.Run("returns error for missing field", func(t *testing.T) {
		json := `{"name": "test"}`
		_, err := parseJSONField(json, "missing")
		assert.Error(t, err)
	})
}

func TestRegisteredClusterIDs(t *testing.T) {
	tests := []struct {
		name             string
		response         client.RegisterClusterResponse
		wantClusterGroup string
		wantCluster      string
	}{
		{
			name: "nested IDs take precedence",
			response: client.RegisterClusterResponse{
				ClusterGroup: client.ClusterGroup{
					ID:       "nested-group",
					Clusters: []client.Cluster{{ID: "nested-cluster"}},
				},
				ClusterGroupID: "top-level-group",
				ClusterID:      "top-level-cluster",
			},
			wantClusterGroup: "nested-group",
			wantCluster:      "nested-cluster",
		},
		{
			name: "top-level IDs provide fallback",
			response: client.RegisterClusterResponse{
				ClusterGroupID: "top-level-group",
				ClusterID:      "top-level-cluster",
			},
			wantClusterGroup: "top-level-group",
			wantCluster:      "top-level-cluster",
		},
		{
			name: "empty cluster list uses top-level cluster ID",
			response: client.RegisterClusterResponse{
				ClusterGroup: client.ClusterGroup{ID: "nested-group"},
				ClusterID:    "top-level-cluster",
			},
			wantClusterGroup: "nested-group",
			wantCluster:      "top-level-cluster",
		},
		{
			name:     "all IDs are empty",
			response: client.RegisterClusterResponse{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			groupID, clusterID := registeredClusterIDs(&tt.response)
			assert.Equal(t, tt.wantClusterGroup, groupID)
			assert.Equal(t, tt.wantCluster, clusterID)
		})
	}
}

type getHTTPStringRoundTripper func(*http.Request) (*http.Response, error)

func (f getHTTPStringRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type getHTTPStringFailingBody struct{}

func (getHTTPStringFailingBody) Read([]byte) (int, error) { return 0, errors.New("body read failed") }
func (getHTTPStringFailingBody) Close() error             { return nil }

func TestGetHTTPString(t *testing.T) {
	transportErr := errors.New("transport failed")
	tests := []struct {
		name      string
		rawURL    string
		client    *http.Client
		want      string
		wantError string
	}{
		{name: "invalid request URL", rawURL: "://bad", client: http.DefaultClient, wantError: "missing protocol scheme"},
		{name: "transport failure", rawURL: "https://example.test", client: &http.Client{Transport: getHTTPStringRoundTripper(func(*http.Request) (*http.Response, error) { return nil, transportErr })}, wantError: "transport failed"},
		{name: "trims successful response", rawURL: "https://example.test", client: &http.Client{Transport: getHTTPStringRoundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("  body text\n"))}, nil
		})}, want: "body text"},
		{name: "non-200 response", rawURL: "https://example.test", client: &http.Client{Transport: getHTTPStringRoundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(strings.NewReader(" upstream unavailable \n"))}, nil
		})}, wantError: "502 from https://example.test: upstream unavailable"},
		{name: "response body read failure", rawURL: "https://example.test", client: &http.Client{Transport: getHTTPStringRoundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: getHTTPStringFailingBody{}}, nil
		})}, wantError: "body read failed"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := getHTTPString(context.Background(), tt.client, tt.rawURL)
			if tt.wantError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantError)
				assert.Empty(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCheckICMSURLTokenBinding(t *testing.T) {
	newCmd := func(flag string) *cobra.Command {
		cmd := &cobra.Command{}
		cmd.Flags().String(clusterFlagICMSURL, "", "")
		if flag != "" {
			require.NoError(t, cmd.Flags().Set(clusterFlagICMSURL, flag))
		}
		return cmd
	}
	t.Setenv("NVCF_ICMS_URL", "")
	cfg := &client.Config{Token: "saved", TokenFromState: true, ICMSURL: "https://icms.example"}

	assert.NoError(t, checkICMSURLTokenBinding(newCmd(""), cfg))
	assert.NoError(t, checkICMSURLTokenBinding(newCmd("https://icms.example/"), cfg))
	assert.Error(t, checkICMSURLTokenBinding(newCmd("https://icms.other.example"), cfg),
		"saved token must not be sent to an ICMS URL given only on the command line")

	explicit := *cfg
	explicit.TokenFromState = false
	assert.NoError(t, checkICMSURLTokenBinding(newCmd("https://icms.other.example"), &explicit),
		"an explicitly provided token is not restricted")
}

func TestClusterLifecycleCommandsWithLocalFixtures(t *testing.T) {
	cases := []struct {
		name, operation, input, wantErr, mode                          string
		force, ignoreExisting, ignoreMissing, kubeFailure, jwksFailure bool
	}{
		{name: "register", operation: "register"},
		{name: "register existing", operation: "register", mode: "exists", ignoreExisting: true},
		{name: "register existing missing row", operation: "register", mode: "missing-row", ignoreExisting: true, wantErr: "failed to look up IDs"},
		{name: "register existing update rejected", operation: "register", mode: "update-failed", ignoreExisting: true, wantErr: "failed to refresh JWKS"},
		{name: "register rejected", operation: "register", mode: "rejected", wantErr: "failed to register cluster"},
		{name: "register cluster unavailable", operation: "register", kubeFailure: true, wantErr: "cluster access validation failed"},
		{name: "register malformed keys", operation: "register", jwksFailure: true, wantErr: "failed to fetch cluster JWKS"},
		{name: "rotate forced", operation: "rotate", force: true},
		{name: "rotate confirmed", operation: "rotate", input: "YES\n"},
		{name: "rotate declined", operation: "rotate", input: "n\n"},
		{name: "rotate input closed", operation: "rotate", wantErr: "failed to read confirmation"},
		{name: "rotate rejected", operation: "rotate", force: true, mode: "update-failed", wantErr: "failed to update cluster JWKS"},
		{name: "rotate cluster unavailable", operation: "rotate", kubeFailure: true, wantErr: "cluster access validation failed"},
		{name: "rotate malformed keys", operation: "rotate", jwksFailure: true, wantErr: "failed to fetch cluster JWKS"},
		{name: "delete forced", operation: "delete", force: true},
		{name: "delete confirmed", operation: "delete", input: "y\n"},
		{name: "delete declined", operation: "delete", input: "n\n"},
		{name: "delete input closed", operation: "delete", wantErr: "failed to read confirmation"},
		{name: "delete missing ignored", operation: "delete", force: true, ignoreMissing: true, mode: "not-found"},
		{name: "delete missing reported", operation: "delete", force: true, mode: "not-found", wantErr: "failed to delete cluster"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			bin := filepath.Join(home, "bin")
			require.NoError(t, os.Mkdir(bin, 0700))
			script := `#!/bin/sh
case "$*" in
 *cluster-info*) [ "$CLI_UT_KUBE_FAILURE" != 1 ] ;;
 *get\ svc*) exit 0 ;;
 */.well-known/openid-configuration*) printf '%s' '{"issuer":"https://kubernetes.default.svc.cluster.local"}' ;;
 */openid/v1/jwks*)
   if [ "$CLI_UT_JWKS_FAILURE" = 1 ]; then printf 'invalid-json'; else printf '%s' '{"keys":[{"kid":"unit-key"}]}'; fi ;;
 *) printf 'unexpected kubectl command' >&2; exit 1 ;;
esac
`
			require.NoError(t, os.WriteFile(filepath.Join(bin, "kubectl"), []byte(script), 0700))
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("CLI_UT_KUBE_FAILURE", "0")
			t.Setenv("CLI_UT_JWKS_FAILURE", "0")
			if tc.kubeFailure {
				t.Setenv("CLI_UT_KUBE_FAILURE", "1")
			}
			if tc.jwksFailure {
				t.Setenv("CLI_UT_JWKS_FAILURE", "1")
			}
			var mutations []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodPatch || r.Method == http.MethodDelete {
					mutations = append(mutations, r.Method+" "+r.URL.Path)
				}
				switch r.Method {
				case http.MethodPost:
					if tc.mode == "exists" || tc.mode == "missing-row" || tc.mode == "update-failed" {
						w.WriteHeader(http.StatusBadRequest)
						_, _ = w.Write([]byte(`{"message":"already exists"}`))
						return
					}
					if tc.mode == "rejected" {
						w.WriteHeader(http.StatusForbidden)
						_, _ = w.Write([]byte(`{"message":"denied"}`))
						return
					}
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write([]byte(`{"clusterGroup":{"id":"group-1","clusters":[{"id":"cluster-1"}]}}`))
				case http.MethodGet:
					if tc.mode == "missing-row" {
						_, _ = w.Write([]byte(`[]`))
						return
					}
					_, _ = w.Write([]byte(`[{"clusterId":"cluster-1","clusterGroupId":"group-1","clusterName":"unit-cluster"}]`))
				case http.MethodPut:
					if tc.mode == "update-failed" {
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = w.Write([]byte(`{"message":"fixture unavailable"}`))
						return
					}
					_, _ = w.Write([]byte(`{}`))
				case http.MethodDelete:
					if tc.mode == "not-found" {
						w.WriteHeader(http.StatusNotFound)
						_, _ = w.Write([]byte(`{"message":"not found"}`))
						return
					}
					w.WriteHeader(http.StatusNoContent)
				default:
					t.Errorf("unexpected method %s", r.Method)
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			}))
			defer server.Close()
			isolateViperConfig(t)
			viper.Set("token", "unit-cluster-token")
			viper.Set("base_http_url", server.URL)
			command := &cobra.Command{}
			for name, value := range map[string]string{"name": "unit-cluster", "nca-id": "account-1", "region": "local", "kubeconfig": filepath.Join(home, "config"), "icms-url": server.URL, "nats-url": "nats://127.0.0.1:4222", "oidc-issuer-url": "", "cluster-id": "cluster-1"} {
				command.Flags().String(name, value, "")
			}
			command.Flags().Bool("force", tc.force, "")
			command.Flags().Bool("ignore-existing", tc.ignoreExisting, "")
			command.Flags().Bool("ignore-missing", tc.ignoreMissing, "")
			reader, writer, err := os.Pipe()
			require.NoError(t, err)
			_, err = writer.WriteString(tc.input)
			require.NoError(t, err)
			require.NoError(t, writer.Close())
			oldStdin := os.Stdin
			os.Stdin = reader
			t.Cleanup(func() { os.Stdin = oldStdin; _ = reader.Close() })
			var runErr error
			output := captureStdout(t, func() {
				switch tc.operation {
				case "register":
					runErr = runClusterRegister(command, nil)
				case "rotate":
					runErr = runClusterRotate(command, nil)
				case "delete":
					runErr = runClusterDelete(command, nil)
				}
			})
			if tc.operation != "register" {
				confirmed := strings.EqualFold(strings.TrimSpace(tc.input), "y") || strings.EqualFold(strings.TrimSpace(tc.input), "yes")
				if !tc.force && !confirmed {
					assert.Empty(t, mutations, "declined or EOF confirmation must not mutate the cluster")
				} else if !tc.kubeFailure && !tc.jwksFailure {
					request := "PUT /v1/nvca/clusters/cluster-1/jwks"
					if tc.operation == "delete" {
						request = "DELETE /v1/accounts/account-1/clusters/cluster-1"
					}
					assert.Equal(t, []string{request}, mutations)
				}
			}
			if tc.wantErr != "" {
				require.ErrorContains(t, runErr, tc.wantErr)
				return
			}
			require.NoError(t, runErr)
			if tc.operation == "register" {
				assert.Contains(t, output, "Cluster Group ID: group-1")
			}
		})
	}
}
