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

package selfhosted

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Masterminds/semver/v3"
	"github.com/stretchr/testify/require"
)

func TestPreflightVersionWrappersAndInvalidVersionOutput(t *testing.T) {
	tool := filepath.Join(t.TempDir(), "version-tool")
	require.NoError(t, os.WriteFile(tool, []byte("#!/bin/sh\nprintf '%s' '{\"clientVersion\":{\"gitVersion\":\"v1.2.3\"}}'\n"), 0o700))
	for _, probe := range []func(context.Context, string) (*semver.Version, error){probeKubectlVersion, probeHelmVersion} {
		version, err := probe(context.Background(), tool)
		require.NoError(t, err)
		require.Equal(t, "1.2.3", version.String())
	}
	invalid := filepath.Join(t.TempDir(), "invalid-version")
	require.NoError(t, os.WriteFile(invalid, []byte("#!/bin/sh\nprintf '%s' 'fixture without version'\n"), 0o700))
	_, err := runVersionCmdOnce(context.Background(), invalid, nil, semverRE)
	require.ErrorContains(t, err, "no semver in output")
	missing := errors.New("fixture missing binary")
	calls := 0
	_, err = preferredDirLookPath(t.TempDir(), func(name string) (string, error) { calls++; require.Equal(t, "fixture", name); return "", missing })("fixture")
	require.ErrorIs(t, err, missing)
	require.Equal(t, 1, calls)
}

func TestPreflightEmptyInputsAndUnreachableSISErrors(t *testing.T) {
	var ledger *CleanupLedger
	ledger.started("fixture", "remove fixture")
	require.Empty(t, ledger.Outstanding())
	require.Empty(t, failedValidatorRows("no summary output", ""))
	require.Empty(t, helmContextArg(""))
	require.Equal(t, "''", shellQuoteArg(""))
	require.NoError(t, (&noopSink{}).Close())
	bad := sisReachabilityCheck("%").Run(context.Background())
	require.False(t, bad.Passed)
	require.Contains(t, bad.Message, "request build failed")
	calls := 0
	requestPath := ""
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		requestPath = r.URL.Path
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)
	bad = sisReachabilityCheck(server.URL).Run(context.Background())
	require.False(t, bad.Passed)
	require.Contains(t, bad.Message, "503")
	require.Equal(t, "/v1/health", requestPath)
	require.Equal(t, 1, calls)
}

func TestClusterReachabilityBoundsBodiesAndPreservesErrorCause(t *testing.T) {
	cause := errors.New("fixture cluster unavailable")
	err := &ClusterUnreachableError{Err: cause}
	require.ErrorIs(t, err, cause)
	require.Contains(t, err.Error(), "the current kubeconfig context")
	transport := boundedRoundTripper{next: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(strings.Repeat("x", firstCallBodyLimit+1))), Request: r}, nil
	})}
	ctx := context.WithValue(context.Background(), firstCallBound{}, time.Second)
	req, requestErr := http.NewRequestWithContext(ctx, http.MethodGet, "http://api.example.invalid/fixture", nil)
	require.NoError(t, requestErr)
	response, requestErr := transport.RoundTrip(req)
	require.Nil(t, response)
	require.ErrorContains(t, requestErr, "is larger than")
}

func TestStaleNamespaceClockTransportAndDuplicateReleaseNames(t *testing.T) {
	clock := &apiserverClock{}
	require.WithinDuration(t, time.Now(), clock.now(), time.Second)
	cause := errors.New("fixture transport failure")
	recorder := dateRecorder{clock: clock, next: roundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, cause })}
	req, err := http.NewRequest(http.MethodGet, "http://api.example.invalid/fixture", nil)
	require.NoError(t, err)
	_, err = recorder.RoundTrip(req)
	require.ErrorIs(t, err, cause)
	result := midOperationNamespace("fixture", []helmRelease{{name: "", status: "failed"}, {name: "operator", status: "pending-upgrade"}, {name: "operator", status: "pending-upgrade"}})
	require.Equal(t, []string{"operator"}, result.Releases)
	require.Equal(t, "operator pending-upgrade", result.Detail)
	releases := helmfileReleases("releases:\n  - name: fixture\n    namespace: fixture\n    condition: unsupported-expression\n")
	require.Len(t, releases, 1)
	require.True(t, releases[0].opaque)
	require.Empty(t, stackReleaseNamespaces("["))
}

func TestRegistryScopeSettlementRespectsCancellationWhileLocked(t *testing.T) {
	rc := NewRegistryCredentials(false)
	rc.cache["nvcr.io"] = credentialLookup{cred: registryCredential{user: "fixture", pass: "fixture"}, ok: true, fallback: &registryCredential{user: "$oauthtoken", pass: "fixture-key"}}
	settlement := rc.settlement("nvcr.io", "fixture/repository")
	settlement.lock <- struct{}{}
	t.Cleanup(func() { <-settlement.lock })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got := rc.settle(ctx, "nvcr.io", "fixture/repository", nil)
	require.ErrorIs(t, got.err, context.Canceled)
	require.False(t, got.ok)
}

func TestRegistryResolverDoesNotRetryTheSameCredential(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("DOCKER_CONFIG", dir)
	for _, name := range ngcAPIKeyEnvNames {
		t.Setenv(name, "")
	}
	t.Setenv("NGC_API_KEY", "fixture-key")
	auth := base64.StdEncoding.EncodeToString([]byte("$oauthtoken:fixture-key"))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"auths":{"nvcr.io":{"auth":"`+auth+`"}}}`), 0o600))
	got := NewRegistryCredentials(false).resolve(context.Background(), "nvcr.io")
	require.NoError(t, got.err)
	require.True(t, got.ok)
	require.Nil(t, got.fallback, "identical Docker and NGC credentials must not become separate attempts")
	require.Equal(t, "fixture-key", got.cred.pass)
	require.True(t, strings.HasPrefix(got.cred.source, "docker config"), got.cred.source)
}

func TestRegistryProbePreservesCancellationAndRefusedRedirect(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(fmt.Sprint(cancelled), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			original := http.DefaultTransport
			t.Cleanup(func() { http.DefaultTransport = original })
			calls := 0
			http.DefaultTransport = roundTripperFunc(func(*http.Request) (*http.Response, error) {
				calls++
				if cancelled {
					cancel()
					return nil, context.Canceled
				}
				return nil, errRefusedRedirect{msg: "fixture refused redirect"}
			})
			err := probeRegistryCredential(ctx, "registry.example.invalid", "fixture", false, false)
			if cancelled {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				var outcome registryProbeOutcome
				require.ErrorAs(t, err, &outcome)
				require.Equal(t, probeSkipped, outcome.kind)
				require.Equal(t, "fixture refused redirect", outcome.detail)
			}
			require.Equal(t, 1, calls)
		})
	}
}

func TestRegistryRequestPreservesBuilderError(t *testing.T) {
	cause := errors.New("fixture request construction failure")
	calls := 0
	response, err := doRegistryRequest(context.Background(), nil, func() (*http.Request, error) { calls++; return nil, cause })
	require.Nil(t, response)
	require.ErrorIs(t, err, cause)
	require.Equal(t, 1, calls)
}

func TestRegistryRetryStopsImmediatelyWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	calls := 0
	client := &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		cancel()
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("fixture unavailable")), Request: req}, nil
	})}
	response, err := doRegistryRequest(ctx, client, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, "https://registry.example.invalid/v2/", nil)
	})
	require.Nil(t, response)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
}

func TestRegistryRetryAfterParsesDatesAndCapsWait(t *testing.T) {
	for _, tc := range []struct {
		name, header string
		want         time.Duration
	}{
		{name: "past HTTP date", header: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).Format(http.TimeFormat)},
		{name: "future HTTP date", header: time.Now().Add(24 * time.Hour).UTC().Format(http.TimeFormat), want: registryRetryAfterCap},
		{name: "malformed date", header: "not-an-http-date"},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, retryAfter(tc.header)) })
	}
}

func TestRegistryRedirectLimitRejectsEleventhHop(t *testing.T) {
	target, err := url.Parse("https://registry.example.invalid/next")
	require.NoError(t, err)
	err = refuseInsecureRedirect(&http.Request{URL: target}, make([]*http.Request, 10))
	var refusal errRefusedRedirect
	require.ErrorAs(t, err, &refusal)
	require.ErrorContains(t, err, "stopped after 10 redirects")
}

func TestNGCBearerTokenUsesExactRepositoryScope(t *testing.T) {
	for _, repo := range []string{"", "fixture/image"} {
		t.Run(repo, func(t *testing.T) {
			calls := 0
			client := &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				if req.URL.Host != "nvcr.io" || req.URL.Path != "/proxy_auth" || req.URL.Query().Get("service") != "nvcr.io" {
					t.Errorf("unexpected token URL: %s", req.URL.Redacted())
				}
				if repo == "" && req.URL.Query().Has("scope") {
					t.Error("empty repository must omit scope")
				}
				if repo != "" && req.URL.Query().Get("scope") != "repository:"+repo+":pull" {
					t.Error("repository pull scope missing")
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"token":"fixture-token"}`)), Request: req}, nil
			})}
			got, err := exchangeNGCBearerToken(context.Background(), client, "nvcr.io", repo, &registryCredential{user: "$oauthtoken", pass: "fixture-key"})
			require.NoError(t, err)
			require.Equal(t, "fixture-token", got)
			require.Equal(t, 1, calls)
		})
	}
}

func TestValidatorTagCacheReportsBlockedCacheParent(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "cache-file")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	t.Setenv("XDG_CACHE_HOME", blocker)
	t.Setenv("HOME", blocker)
	t.Setenv("LocalAppData", blocker)
	var pathError *os.PathError
	require.ErrorAs(t, writeValidatorTagCache("registry.example.invalid/image:1.0.0", "1.0.1"), &pathError)
}

func TestPullSecretConversionRejectsMalformedAndEmptyAuths(t *testing.T) {
	for _, input := range []string{"{", `{}`} {
		t.Run(input, func(t *testing.T) {
			_, err := dockerCfgFromConfigJSON([]byte(input))
			require.Error(t, err)
			err = writeDockerConfigSecret(context.Background(), nil, "fixture", "fixture", "control", "run", []byte(input), false, runObjects{})
			require.ErrorContains(t, err, "convert docker config")
		})
	}
}

func TestRegistryHintsAndMalformedValuesRemainLocal(t *testing.T) {
	registry := "123456789012.dkr.ecr.us-west-2.amazonaws.com:443"
	require.Contains(t, loginHint(registry), "aws ecr get-login-password --region us-west-2")
	require.NotContains(t, ecrLoginHint(registry), ":443")
	cause := errors.New("fixture credential file unreadable")
	require.ErrorContains(t, noCredentialOutcome("registry.example.invalid", cause), cause.Error())
	dir := t.TempDir()
	bad, good := filepath.Join(dir, "bad.yaml"), filepath.Join(dir, "good.yaml")
	require.NoError(t, os.WriteFile(bad, []byte("["), 0o600))
	require.NoError(t, os.WriteFile(good, []byte("global:\n  domain: fixture.example.invalid\n"), 0o600))
	values, found := loadValuesFiles([]string{bad, good})
	require.True(t, found)
	require.Equal(t, "fixture.example.invalid", values["global"].(map[string]any)["domain"])
	require.Equal(t, "1.2.3", pickBestValidatorTag([]string{strings.Repeat("9", 30) + ".0.0", "1.2.3"}))
}

func TestDockerCredentialsMissingHomeMalformedEntriesAndHelperAnswers(t *testing.T) {
	t.Setenv("HOME", "")
	t.Setenv("DOCKER_CONFIG", "")
	_, err := dockerConfigPath()
	require.Error(t, err)
	_, ok, err := credsFromDockerConfig(context.Background(), "registry.fixture.invalid")
	require.NoError(t, err)
	require.False(t, ok)
	for _, entry := range []dockerConfigAuth{{}, {Auth: "!"}, {Auth: "bm9jb2xvbg=="}} {
		_, _, ok := decodeDockerConfigAuth(entry)
		require.False(t, ok)
	}
	bin := t.TempDir()
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	for _, body := range []string{"{", `{"Username":"fixture","Secret":""}`} {
		require.NoError(t, os.WriteFile(filepath.Join(bin, "docker-credential-fixture"), []byte("#!/bin/sh\nprintf '%s' '"+body+"'\n"), 0700))
		_, ok, err = credsFromHelper(context.Background(), "fixture", "registry.fixture.invalid")
		require.False(t, ok)
		if body == "{" {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
	}
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	p, err := dockerConfigPath()
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(p, 0700))
	_, _, err = credsFromDockerConfig(context.Background(), "registry.fixture.invalid")
	require.Error(t, err)
	require.NoError(t, os.Remove(p))
	require.NoError(t, os.WriteFile(p, []byte(`{"auths":{"registry.fixture.invalid":{"auth":"!"}}}`), 0600))
	_, ok, err = credsFromDockerConfig(context.Background(), "registry.fixture.invalid")
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, "docker.io", dockerHostname("index.docker.io"))
}

func TestCredentialSettlementRegistryResponses(t *testing.T) {
	login := registryCredential{user: "fixture", pass: "login", source: "fixture login"}
	key := registryCredential{user: "fixture", pass: "key", source: "fixture key"}
	for _, tc := range []struct {
		status      int
		wantDecided bool
	}{
		{status: http.StatusOK, wantDecided: true},
		{status: http.StatusForbidden, wantDecided: false},
		{status: http.StatusUnauthorized, wantDecided: true},
	} {
		// No challenge is returned: the caller must retain the login credential.
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
			}))
			t.Cleanup(srv.Close)
			old := http.DefaultTransport
			http.DefaultTransport = srv.Client().Transport
			t.Cleanup(func() { http.DefaultTransport = old })
			got, decided := settleScope(context.Background(), strings.TrimPrefix(srv.URL, "https://"), "org/repo", nil, login, key)
			require.True(t, got.ok)
			require.Equal(t, login, got.cred)
			require.Equal(t, tc.wantDecided, decided)
		})
	}
	challenge := "Basic realm=fixture"
	got, decided := settleScope(context.Background(), "registry.fixture.invalid", "repo", &challenge, login, key)
	require.True(t, decided)
	require.Equal(t, "login", got.cred.pass)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, decided = settleScope(cancelled, "registry.fixture.invalid", "repo", nil, login, key)
	require.False(t, decided)
}

func TestValidatorTagLocalRegistryErrorsAndCacheFailures(t *testing.T) {
	for _, mode := range []string{"anonymous", "forbidden", "malformed tags", "bad token", "empty token", "auth denied"} {
		t.Run(mode, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/token" {
					if mode == "bad token" {
						_, _ = w.Write([]byte("{"))
					} else if mode == "empty token" {
						_, _ = w.Write([]byte(`{}`))
					} else {
						_, _ = w.Write([]byte(`{"token":"fixture"}`))
					}
					return
				}
				switch mode {
				case "anonymous":
					_, _ = w.Write([]byte(`{"tags":["1.0.0"]}`))
				case "malformed tags":
					_, _ = w.Write([]byte("{"))
				case "forbidden":
					w.WriteHeader(403)
				default:
					if r.Header.Get("Authorization") != "" {
						w.WriteHeader(403)
					} else {
						w.Header().Set("Www-Authenticate", `Bearer realm="https://`+r.Host+`/token"`)
						w.WriteHeader(401)
					}
				}
			}))
			defer srv.Close()
			old := http.DefaultTransport
			http.DefaultTransport = srv.Client().Transport
			defer func() { http.DefaultTransport = old }()
			tags, err := fetchValidatorTags(context.Background(), strings.TrimPrefix(srv.URL, "https://"), "repo")
			if mode == "anonymous" {
				require.NoError(t, err)
				require.Equal(t, []string{"1.0.0"}, tags)
			} else {
				require.Error(t, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := fetchWithBearer(ctx, "https://registry.fixture.invalid/tags", "registry.fixture.invalid", "repo")
	require.Error(t, err)
	t.Setenv("HOME", "")
	t.Setenv("XDG_CACHE_HOME", "")
	t.Setenv("LocalAppData", "")
	_, err = validatorTagCachePath()
	require.Error(t, err)
	_, ok := readValidatorTagCache("fixture")
	require.False(t, ok)
	require.Error(t, writeValidatorTagCache("fixture", "1.0"))
	cacheHome := t.TempDir()
	t.Setenv("XDG_CACHE_HOME", cacheHome)
	t.Setenv("HOME", cacheHome)
	t.Setenv("LocalAppData", cacheHome)
	path, err := validatorTagCachePath()
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
	require.NoError(t, os.WriteFile(path, []byte("{"), 0600))
	_, ok = readValidatorTagCache("fixture")
	require.False(t, ok)
	require.NoError(t, os.WriteFile(path, []byte(`{}`), 0600))
	_, ok = readValidatorTagCache("fixture")
	require.False(t, ok)
	require.NoError(t, os.Mkdir(path+".tmp", 0700))
	require.Error(t, writeValidatorTagCache("fixture", "1.0"))
}

func TestLocalVersionProbeCancellationAndMissingCandidates(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := runVersionCmdCandidates(context.Background(), "fixture", regexp.MustCompile(`(\d+\.\d+\.\d+)`))
	require.ErrorContains(t, err, "no version probe")
	_, err = runVersionCmdCandidates(cancelled, "/bin/true", regexp.MustCompile(`(\d+\.\d+\.\d+)`), []string{"version"}, []string{"--version"})
	require.Error(t, err)
	broken := BinarySpec{Name: "fixture", LookPath: func(string) (string, error) { return "/bin/true", nil }, Version: func(context.Context, string) (*semver.Version, error) {
		return nil, errors.New("fixture version failure")
	}}
	_, _, err = probeBinarySpecVersion(cancelled, broken)
	require.Error(t, err)
	healthy := broken
	healthy.Version = func(context.Context, string) (*semver.Version, error) { return semver.NewVersion("1.0.0") }
	result := checkHelmRuntimeCompatibility(context.Background(), healthy, broken)
	require.False(t, result.Passed)
	require.Error(t, result.Err)
}

func TestRetryDefaultAndPullSecretRunNameBoundaries(t *testing.T) {
	require.Equal(t, 5, retryAfterFromError(nil))
	require.Equal(t, validatorPullSecretRoleName(clusterValidatorControlPlaneRole), validatorPullSecretRunName(clusterValidatorControlPlaneRole, ""))
}

func TestScopeSettlementPreservesTransportAndFallbackFailures(t *testing.T) {
	previousBackoff := registryRetryBackoff
	registryRetryBackoff = time.Millisecond
	t.Cleanup(func() { registryRetryBackoff = previousBackoff })
	login := registryCredential{user: "login", pass: "fixture-login", source: "docker login"}
	key := registryCredential{user: "key", pass: "fixture-key", source: "NGC key", ngcKey: true}
	challenge := `Bearer realm="https://nvcr.io/token",service="fixture"`
	for _, mode := range []string{"first transport", "fallback rejected", "fallback transport"} {
		t.Run(mode, func(t *testing.T) {
			previous := http.DefaultTransport
			t.Cleanup(func() { http.DefaultTransport = previous })
			calls := 0
			cause := errors.New("fixture registry transport failed")
			http.DefaultTransport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, "nvcr.io", req.URL.Host)
				if mode == "first transport" || (mode == "fallback transport" && calls >= 2) {
					return nil, cause
				}
				status := http.StatusForbidden
				if calls == 2 {
					status = http.StatusUnauthorized
				}
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("fixture rejected")), Request: req}, nil
			})
			got, decided := settleScope(context.Background(), "nvcr.io", "org/repo", &challenge, login, key)
			require.Equal(t, login, got.cred)
			if mode == "fallback rejected" {
				require.True(t, decided)
				require.Contains(t, got.fallbackFailure, "NGC key was tried")
			} else {
				require.False(t, decided)
			}
			expected := 2
			if mode == "first transport" {
				expected = 3
			}
			if mode == "fallback transport" {
				expected = 4
			}
			require.Equal(t, expected, calls)
		})
	}
}
func TestValidatorTagResolutionRejectsFailedAndNonVersionTagLists(t *testing.T) {
	previousBackoff := registryRetryBackoff
	registryRetryBackoff = time.Millisecond
	t.Cleanup(func() { registryRetryBackoff = previousBackoff })
	for _, body := range []string{`{"tags":[]}`, `{"tags":["not-a-version"]}`, "transport failure"} {
		t.Run(body, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_CACHE_HOME", t.TempDir())
			t.Setenv("DOCKER_CONFIG", t.TempDir())
			previous := http.DefaultTransport
			t.Cleanup(func() { http.DefaultTransport = previous })
			http.DefaultTransport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
				if body == "transport failure" {
					return nil, errors.New("fixture tag fetch failed")
				}
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
			})
			tag, ok := ResolveLatestValidatorTag(context.Background(), "registry.fixture.invalid/org/validator")
			require.False(t, ok)
			require.Empty(t, tag)
		})
	}
}
