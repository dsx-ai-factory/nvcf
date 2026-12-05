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
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/Masterminds/semver/v3"
	"github.com/stretchr/testify/require"
)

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
	_, err = validatorTagCachePath()
	require.Error(t, err)
	_, ok := readValidatorTagCache("fixture")
	require.False(t, ok)
	require.Error(t, writeValidatorTagCache("fixture", "1.0"))
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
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
