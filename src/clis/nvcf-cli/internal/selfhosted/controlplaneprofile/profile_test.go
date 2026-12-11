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

package controlplaneprofile

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProfileRejectsEmptyInputAndMissingSchema(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
		want  []string
	}{
		{name: "empty", want: []string{"file: required"}},
		{name: "whitespace", input: " \n\t", want: []string{"file: required"}},
		{name: "missing schema", input: "{}", want: []string{"apiVersion: required", "kind: required"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseAndValidate([]byte(tc.input), ValidateOptions{})
			require.Nil(t, got)
			var validation *ValidationError
			require.ErrorAs(t, err, &validation)
			for _, want := range tc.want {
				assert.Contains(t, validation.Problems, want)
			}
		})
	}
	assert.EqualError(t, &ValidationError{}, "invalid control-plane profile")
}

func TestProfileSummaryDistinguishesMissingEndpointScopes(t *testing.T) {
	result := ValidationResult{InClusterUsable: true}
	assert.Equal(t, "endpoint scopes:\n  in-cluster: usable\n  compute-reachable: not present", result.Summary())
	result = ValidationResult{ComputeReachableUsable: true}
	assert.Equal(t, "endpoint scopes:\n  in-cluster: not present\n  compute-reachable: usable", result.Summary())
}

func TestProfileWriteFileReportsFilesystemErrors(t *testing.T) {
	for _, mode := range []string{"parent is a file", "destination is a directory"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			path := dir
			wantPath := dir
			if mode == "parent is a file" {
				path = filepath.Join(dir, "parent")
				require.NoError(t, os.WriteFile(path, []byte("keep"), 0o600))
				wantPath = path
				path = filepath.Join(path, "profile.yaml")
			}
			err := WriteFile(path, ControlPlaneProfile{})
			var pathError *os.PathError
			require.ErrorAs(t, err, &pathError)
			assert.ErrorContains(t, err, wantPath)
		})
	}
}

func TestProfileTrustRejectsMissingBundleAndMalformedFingerprint(t *testing.T) {
	_, err := ParseAndValidate(profileWithTrust(t,
		ManagementTLS{TrustMode: TrustModeBundle}, TransportTLS{}), ValidateOptions{})
	require.ErrorContains(t, err, "managementTls.caBundlePem: required when trustMode=bundle")
	_, err = ParseAndValidate(profileWithTrust(t, ManagementTLS{TrustMode: TrustModeSystem},
		TransportTLS{TrustMode: TrustModeBundle, TrustBundlePEM: trustTestCertPEM(t), TrustBundleFingerprint: "not-a-fingerprint"}), ValidateOptions{})
	require.ErrorContains(t, err, "transportTls.trustBundleFingerprint: must match")
}

func TestCertificateValidationRejectsEmptyAndInvalidDER(t *testing.T) {
	for _, tc := range []struct{ name, pem, want string }{
		{name: "no blocks", pem: " \n\t", want: "no PEM CERTIFICATE blocks found"},
		{name: "invalid DER", pem: "-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n", want: "unparseable CERTIFICATE block"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, assertCertificatesOnly(tc.pem), tc.want)
		})
	}
}

func TestValidateAcceptsCompleteControlPlaneProfile(t *testing.T) {
	result, err := ParseAndValidate([]byte(validControlPlaneProfileYAML()), ValidateOptions{Require: RequireBoth})
	require.NoError(t, err)

	assert.True(t, result.InClusterUsable)
	assert.True(t, result.ComputeReachableUsable)
	assert.Contains(t, result.Summary(), "in-cluster: usable")
	assert.Contains(t, result.Summary(), "compute-reachable: usable")
}

func TestValidateRequireComputeReachableReportsMissingNATSURL(t *testing.T) {
	doc := strings.Replace(validControlPlaneProfileYAML(), "      natsURL: tls://nats.nvcf-cp.internal:4222\n", "", 1)

	_, err := ParseAndValidate([]byte(doc), ValidateOptions{Require: RequireComputeReachable})
	require.Error(t, err)

	assert.Contains(t, err.Error(), "controlPlane.endpoints.computeReachable.natsURL")
	assert.Contains(t, err.Error(), "required")
}

func TestValidateRequireAnyReportsMissingEndpointScopes(t *testing.T) {
	doc := strings.Replace(validControlPlaneProfileYAML(), `  endpoints:
    inCluster:
      icmsURL: http://api.sis.svc.cluster.local:8080
      revalURL: http://reval.nvcf.svc.cluster.local:8080
      natsURL: nats://nats.nats-system.svc.cluster.local:4222

    computeReachable:
      icmsURL: https://sis.nvcf-cp.internal
      revalURL: https://reval.nvcf-cp.internal
      natsURL: tls://nats.nvcf-cp.internal:4222
`, "  endpoints: {}\n", 1)

	_, err := ParseAndValidate([]byte(doc), ValidateOptions{})
	require.Error(t, err)

	assert.Contains(t, err.Error(), "controlPlane.endpoints")
	assert.Contains(t, err.Error(), "at least one endpoint scope is required")
}

func TestValidateNoDNSGatewayAddressRequiresHostHeader(t *testing.T) {
	doc := strings.Replace(validControlPlaneProfileYAML(), "      icmsURL: https://sis.nvcf-cp.internal", "      icmsURL: http://10.0.0.10", 1)
	doc = strings.Replace(doc, "    sis: sis.nvcf-cp.internal\n", "", 1)

	_, err := ParseAndValidate([]byte(doc), ValidateOptions{Require: RequireComputeReachable})
	require.Error(t, err)

	assert.Contains(t, err.Error(), "controlPlane.hosts.sis")
	assert.Contains(t, err.Error(), "Host header")
}

func TestValidateSharedGatewayHostnameRequiresServiceHostHeaders(t *testing.T) {
	doc := strings.ReplaceAll(validControlPlaneProfileYAML(), "https://sis.nvcf-cp.internal", "https://gateway.nvcf-cp.internal")
	doc = strings.ReplaceAll(doc, "https://reval.nvcf-cp.internal", "https://gateway.nvcf-cp.internal")
	doc = strings.Replace(doc, "    httpURL: https://api.nvcf-cp.internal", "    httpURL: https://gateway.nvcf-cp.internal", 1)
	doc = strings.Replace(doc, "    sis: sis.nvcf-cp.internal\n", "", 1)
	doc = strings.Replace(doc, "    reval: reval.nvcf-cp.internal\n", "", 1)

	_, err := ParseAndValidate([]byte(doc), ValidateOptions{Require: RequireComputeReachable})
	require.Error(t, err)

	assert.Contains(t, err.Error(), "controlPlane.hosts.sis")
	assert.Contains(t, err.Error(), "controlPlane.endpoints.computeReachable.icmsURL")
	assert.Contains(t, err.Error(), "controlPlane.hosts.reval")
	assert.Contains(t, err.Error(), "controlPlane.endpoints.computeReachable.revalURL")
}

func TestValidateSharedGatewayHostnameRequiresAPIAndNATSHostHeaders(t *testing.T) {
	doc := strings.Replace(validControlPlaneProfileYAML(), "    httpURL: https://api.nvcf-cp.internal", "    httpURL: https://gateway.nvcf-cp.internal", 1)
	doc = strings.Replace(doc, "      natsURL: tls://nats.nvcf-cp.internal:4222", "      natsURL: tls://gateway.nvcf-cp.internal:4222", 1)
	doc = strings.Replace(doc, "    api: api.nvcf-cp.internal\n", "", 1)
	doc = strings.Replace(doc, "    nats: nats.nvcf-cp.internal\n", "", 1)

	_, err := ParseAndValidate([]byte(doc), ValidateOptions{Require: RequireComputeReachable})
	require.Error(t, err)

	assert.Contains(t, err.Error(), "controlPlane.gateway.httpURL")
	assert.Contains(t, err.Error(), "controlPlane.hosts.api")
	assert.Contains(t, err.Error(), "controlPlane.endpoints.computeReachable.natsURL")
	assert.Contains(t, err.Error(), "controlPlane.hosts.nats")
}

func TestValidateSharedGatewayHostnameAcceptsAPIAndNATSHostHeaders(t *testing.T) {
	doc := strings.Replace(validControlPlaneProfileYAML(), "    httpURL: https://api.nvcf-cp.internal", "    httpURL: https://gateway.nvcf-cp.internal", 1)
	doc = strings.Replace(doc, "      natsURL: tls://nats.nvcf-cp.internal:4222", "      natsURL: tls://gateway.nvcf-cp.internal:4222", 1)

	_, err := ParseAndValidate([]byte(doc), ValidateOptions{Require: RequireComputeReachable})
	require.NoError(t, err)
}

func TestValidateDirectServiceHostnamesDoNotRequireHostOverrides(t *testing.T) {
	doc := strings.Replace(validControlPlaneProfileYAML(), "    sis: sis.nvcf-cp.internal\n", "", 1)
	doc = strings.Replace(doc, "    reval: reval.nvcf-cp.internal\n", "", 1)
	doc = strings.Replace(doc, "    nats: nats.nvcf-cp.internal\n", "", 1)

	_, err := ParseAndValidate([]byte(doc), ValidateOptions{Require: RequireComputeReachable})
	require.NoError(t, err)
}

func TestValidateEndpointScopeReportsUnusableWhenPresentURLInvalid(t *testing.T) {
	v := validator{}

	usable := v.validateEndpointScope("controlPlane.endpoints.computeReachable", EndpointScope{
		ICMSURL:  "ftp://sis.nvcf-cp.internal",
		ReValURL: "https://reval.nvcf-cp.internal",
		NATSURL:  "tls://nats.nvcf-cp.internal:4222",
	}, false)

	assert.False(t, usable)
	require.Len(t, v.problems, 1)
	assert.Contains(t, v.problems[0], "controlPlane.endpoints.computeReachable.icmsURL")
}

func TestValidateRejectsUnsupportedGatewayGRPCURLScheme(t *testing.T) {
	doc := strings.Replace(validControlPlaneProfileYAML(), "    grpcURL: api.nvcf-cp.internal:10081", "    grpcURL: ftp://api.nvcf-cp.internal:10081", 1)

	_, err := ParseAndValidate([]byte(doc), ValidateOptions{Require: RequireBoth})
	require.Error(t, err)

	assert.Contains(t, err.Error(), "controlPlane.gateway.grpcURL")
	assert.Contains(t, err.Error(), "scheme must be grpc, grpcs, or https")
}

func validControlPlaneProfileYAML() string {
	return `apiVersion: nvcf.nvidia.com/v1alpha1
kind: ControlPlaneProfile

controlPlane:
  clusterName: nvcf-cp-euw1
  ncaID: nvcf-default
  region: eu-west-1

  endpoints:
    inCluster:
      icmsURL: http://api.sis.svc.cluster.local:8080
      revalURL: http://reval.nvcf.svc.cluster.local:8080
      natsURL: nats://nats.nats-system.svc.cluster.local:4222

    computeReachable:
      icmsURL: https://sis.nvcf-cp.internal
      revalURL: https://reval.nvcf-cp.internal
      natsURL: tls://nats.nvcf-cp.internal:4222

  gateway:
    httpURL: https://api.nvcf-cp.internal
    grpcURL: api.nvcf-cp.internal:10081

  hosts:
    api: api.nvcf-cp.internal
    apiKeys: api-keys.nvcf-cp.internal
    sis: sis.nvcf-cp.internal
    reval: reval.nvcf-cp.internal
    nats: nats.nvcf-cp.internal
    invocation: invocation.nvcf-cp.internal

  addons:
    llm:
      requestRouterAddress: llm-request-router.nvcf-cp.internal:50071
`
}

func TestEndpointValidationRejectsUnsupportedOrIncompleteAddresses(t *testing.T) {
	for _, row := range []struct {
		name, value string
		required    bool
		validate    func(func(string, string), string, string, bool)
		invalid     bool
	}{
		{"HTTP required", "", true, validateHTTPURL, true},
		{"HTTP optional", "", false, validateHTTPURL, false},
		{"HTTP invalid", "://invalid", true, validateHTTPURL, true},
		{"HTTP scheme", "ftp://example.test", true, validateHTTPURL, true},
		{"NATS required", "", true, validateNATSURL, true},
		{"NATS optional", "", false, validateNATSURL, false},
		{"NATS invalid", "relative", true, validateNATSURL, true},
		{"NATS scheme", "http://example.test", true, validateNATSURL, true},
		{"GRPC required", "", true, validateGRPCAddress, true},
		{"GRPC optional", "", false, validateGRPCAddress, false},
		{"GRPC invalid URL", "grpc://%", true, validateGRPCAddress, true},
		{"GRPC missing host", "grpc:///relative", true, validateGRPCAddress, true},
		{"GRPC scheme", "http://example.test", true, validateGRPCAddress, true},
		{"GRPC missing port", "example.test", true, validateGRPCAddress, true},
		{"GRPC URL", "grpcs://example.test:443", true, validateGRPCAddress, false},
		{"GRPC host port", "example.test:443", true, validateGRPCAddress, false},
		{"Host required", "", true, validateHost, true},
		{"Host optional", "", false, validateHost, false},
		{"Host URL", "https://example.test", true, validateHost, true},
		{"Host whitespace", "invalid host", true, validateHost, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			var issues []string
			row.validate(func(field, issue string) { assert.Equal(t, "fixture", field); issues = append(issues, issue) }, "fixture", row.value, row.required)
			assert.Equal(t, row.invalid, len(issues) > 0, issues)
		})
	}
}

func TestTransportTrustConfigurationValidationBranches(t *testing.T) {
	for _, row := range []struct {
		name    string
		tls     TransportTLS
		invalid bool
	}{
		{"empty", TransportTLS{}, false},
		{"unknown", TransportTLS{TrustMode: "unknown"}, true},
		{"system fingerprint", TransportTLS{TrustMode: TrustModeSystem, TrustBundleFingerprint: "fixture"}, true},
		{"system PEM", TransportTLS{TrustMode: TrustModeSystem, TrustBundlePEM: "fixture"}, true},
		{"bundle empty", TransportTLS{TrustMode: TrustModeBundle}, true},
		{"bundle invalid PEM", TransportTLS{TrustMode: TrustModeBundle, TrustBundlePEM: "invalid PEM"}, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			v := &validator{doc: ControlPlaneProfile{TransportTLS: row.tls}}
			v.validateTransportTLS()
			assert.Equal(t, row.invalid, len(v.problems) > 0, v.problems)
		})
	}
	v := &validator{doc: ControlPlaneProfile{APIVersion: "unsupported", Kind: "unsupported"}}
	v.validateTopLevel()
	assert.Contains(t, strings.Join(v.problems, "\n"), "apiVersion")
	assert.Contains(t, strings.Join(v.problems, "\n"), "kind")
}

func TestGatewayHostValidationIgnoresInvalidURLsAndEmptyHost(t *testing.T) {
	require.False(t, isNoDNSGatewayHost(""))
	for _, raw := range []string{"%", "relative-path"} {
		called := false
		requireHostForGatewayURL(func(string, string) { called = true }, "url", raw, "http://gateway", "host", "")
		require.False(t, called)
	}
}
