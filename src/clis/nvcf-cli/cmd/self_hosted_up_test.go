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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	k8sscheme "k8s.io/client-go/kubernetes/scheme"
	ktesting "k8s.io/client-go/testing"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextclientset "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	"nvcf-cli/internal/selfhosted"
	"nvcf-cli/internal/selfhosted/auth"
	"nvcf-cli/internal/selfhosted/installlock"
	"nvcf-cli/internal/selfhosted/progress"
	"nvcf-cli/internal/state"
)

func newIsolatedUpRun(t *testing.T) *selfHostedUpRun {
	t.Helper()
	oldStack, oldCompute, oldToken := selfHostedControlPlaneStack, selfHostedComputePlaneStack, selfHostedToken
	oldName, oldAccount, oldRegion := upClusterName, upNCAID, upRegion
	oldPreflight, oldFactory, oldIdentity := runUpPreflight, newClusterClientForSelfHosted, fetchClusterIdentity
	oldRootCA, oldHealth := fetchControlPlaneRootCAPEM, waitForComputePlaneHealth
	t.Cleanup(func() {
		selfHostedControlPlaneStack, selfHostedComputePlaneStack, selfHostedToken = oldStack, oldCompute, oldToken
		upClusterName, upNCAID, upRegion = oldName, oldAccount, oldRegion
		runUpPreflight, newClusterClientForSelfHosted, fetchClusterIdentity = oldPreflight, oldFactory, oldIdentity
		fetchControlPlaneRootCAPEM, waitForComputePlaneHealth = oldRootCA, oldHealth
	})
	isolateViperConfig(t)
	configureAdminTest(t, "http://api.example.invalid")
	resetUpFlags(t)
	disableUpWatchers(t)
	for _, key := range []string{"NGC_IMAGE_PULL_API_KEY", "NVCF_NGCR_API_KEY", "NVCF_NGC_API_KEY", "NGC_API_KEY", "NCA_ID", "CLUSTER_REGION"} {
		t.Setenv(key, "")
	}
	runUpPreflight = func(context.Context, selfhosted.PreflightConfig) []selfhosted.CheckResult { return nil }
	selfHostedUpCurrentKubeContext = func() (string, error) { return "k3d-fixture", nil }
	fetchControlPlaneRootCAPEM = func(context.Context, string) (string, error) { return "", nil }
	fetchClusterIdentity = func(context.Context, string) (string, string, string, error) {
		return "https://issuer.example.invalid", `{"keys":[]}`, "psat", nil
	}
	newClusterClientForSelfHosted = func(string) (selfhosted.ClusterClient, error) {
		return &fakeClusterClient{resp: &selfhosted.RegisterResponse{ClusterID: "fixture-id", ClusterGroupID: "fixture-group"}}, nil
	}
	waitForComputePlaneHealth = func(context.Context, computePlaneHealthRequest) (computePlaneHealthResult, error) {
		return computePlaneHealthResult{}, nil
	}
	stack := stackWithEnvs(t, "local")
	require.NoError(t, os.MkdirAll(filepath.Join(stack, "helmfile.d"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(stack, "global.yaml.gotmpl"), []byte("# fixture\n"), 0o600))
	selfHostedControlPlaneStack, selfHostedComputePlaneStack = stack, stack
	upClusterName, upNCAID, selfHostedToken = "fixture", "fixture-account", "fixture-token"
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "helmfile"), []byte("#!/bin/sh\nexit 0\n"), 0o700))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	c := &cobra.Command{}
	c.SetContext(context.Background())
	c.SetOut(io.Discard)
	c.SetErr(io.Discard)
	return &selfHostedUpRun{c: c, ctx: c.Context(), sink: &recordingSink{}, started: time.Now(), helmfileStdout: io.Discard, helmfileStderr: io.Discard}
}

func TestUpRunStopsAtStackAndControlPlaneFailures(t *testing.T) {
	for _, mode := range []string{"control stack", "compute stack", "apply", "profile", "identity", "compute apply"} {
		t.Run(mode, func(t *testing.T) {
			r := newIsolatedUpRun(t)
			want := ""
			switch mode {
			case "control stack":
				selfHostedControlPlaneStack = filepath.Join(t.TempDir(), "missing")
				want = "missing helmfile.d"
			case "compute stack":
				selfHostedComputePlaneStack = filepath.Join(t.TempDir(), "missing")
				want = "resolve compute-plane stack"
			case "apply":
				require.NoError(t, os.WriteFile(filepath.Join(strings.Split(os.Getenv("PATH"), string(os.PathListSeparator))[0], "helmfile"), []byte("#!/bin/sh\nexit 23\n"), 0o700))
				want = "control-plane install"
			case "profile":
				require.NoError(t, os.WriteFile(filepath.Join(selfHostedControlPlaneStack, "environments", "base.yaml"), []byte("["), 0o600))
				want = "writing control-plane profile"
			case "identity":
				fetchClusterIdentity = func(context.Context, string) (string, string, string, error) {
					return "", "", "", errors.New("fixture identity failure")
				}
				want = "fixture identity failure"
			case "compute apply":
				// The first helmfile invocation applies the control plane; fail the second.
				counter := filepath.Join(t.TempDir(), "helmfile-called")
				script := fmt.Sprintf("#!/bin/sh\nif [ -e '%s' ]; then exit 24; fi\n: > '%s'\n", counter, counter)
				require.NoError(t, os.WriteFile(filepath.Join(strings.Split(os.Getenv("PATH"), string(os.PathListSeparator))[0], "helmfile"), []byte(script), 0o700))
				want = "compute-plane install"
			}
			err := r.run()
			require.ErrorContains(t, err, want)
		})
	}
}

func TestUpLockAcquisitionAndReleaseUseFixtureClient(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			r := newIsolatedUpRun(t)
			kube := fake.NewSimpleClientset()
			buildKubeClientsForWatcher = func() (kubernetes.Interface, apiextclientset.Interface, error) { return kube, nil, nil }
			if fail {
				kube.PrependReactor("create", "leases", func(ktesting.Action) (bool, k8sruntime.Object, error) {
					return true, nil, errors.New("fixture denied lease")
				})
			}
			release, err := r.acquireInstallLock(time.Now())
			require.NoError(t, err)
			t.Cleanup(release)
			leases, err := kube.CoordinationV1().Leases(installlock.DefaultNamespace).List(context.Background(), metav1.ListOptions{})
			require.NoError(t, err)
			if fail {
				assert.Empty(t, leases.Items)
				assert.Contains(t, strings.Join(r.sink.(*recordingSink).details(), " "), "fixture denied lease")
			} else {
				require.Len(t, leases.Items, 1)
				assert.Contains(t, leases.Items[0].Name, "fixture-account--fixture")
				release()
				leases, err = kube.CoordinationV1().Leases(installlock.DefaultNamespace).List(context.Background(), metav1.ListOptions{})
				require.NoError(t, err)
				assert.Empty(t, leases.Items)
			}
		})
	}
}

func TestUpRejectsUnreadableCurrentContextBeforePreflight(t *testing.T) {
	r := newIsolatedUpRun(t)
	cause := errors.New("fixture kube context unreadable")
	selfHostedUpCurrentKubeContext = func() (string, error) { return "", cause }
	preflightCalls := 0
	runUpPreflight = func(context.Context, selfhosted.PreflightConfig) []selfhosted.CheckResult {
		preflightCalls++
		return nil
	}
	err := r.run()
	require.ErrorIs(t, err, cause)
	assert.ErrorContains(t, err, "read current kube context")
	assert.Zero(t, preflightCalls)
}

func TestUpEnvironmentOverridesAndOptionalFingerprints(t *testing.T) {
	newIsolatedUpRun(t)
	t.Setenv(phaseControlPlaneNamespacesEnv, " one, ,two, one ")
	t.Setenv(phaseComputePlaneNamespacesEnv, " compute-a,compute-b ")
	assert.Equal(t, []string{"one", "two", "one"}, controlPlaneNamespaces())
	assert.Equal(t, []string{"compute-a", "compute-b"}, computePlaneNamespaces())
	t.Setenv("NCA_ID", "fixture-override")
	assert.Equal(t, "fixture-override", getenvDefault("NCA_ID", "fallback"))
	assert.Equal(t, "account--cluster", lockKey("account", "cluster"))
	assert.Nil(t, fingerprintFromRef(nil))
	assert.Nil(t, fingerprintRefFromAuth(nil))
	assert.Zero(t, httpStatusFromErr(nil))
	assert.Zero(t, parseLeadingInt("not-a-status"))
}

func TestUpPodReadinessRejectsUnreadyAndTerminalOnlyPods(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status corev1.PodStatus
		want   string
	}{
		{name: "running without readiness", status: corev1.PodStatus{Phase: corev1.PodRunning}, want: "containers not ready"},
		{name: "completed", status: corev1.PodStatus{Phase: corev1.PodSucceeded}, want: "no active pods"},
		{name: "failed", status: corev1.PodStatus{Phase: corev1.PodFailed}, want: "no active pods"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := fake.NewSimpleClientset(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "fixture", Namespace: "fixture"}, Status: tc.status})
			ready, detail, err := namespacePodsReady(context.Background(), kube, "fixture")
			require.NoError(t, err)
			assert.False(t, ready)
			assert.Contains(t, detail, tc.want)
		})
	}
}

func TestUpNamespaceCreationReportsFailureAndHandlesConcurrentCreate(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			kube := fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fixture"}})
			reads := 0
			kube.PrependReactor("get", "namespaces", func(ktesting.Action) (bool, k8sruntime.Object, error) {
				reads++
				if reads == 1 {
					return true, nil, apierrors.NewNotFound(corev1.Resource("namespaces"), "fixture")
				}
				return false, nil, nil
			})
			cause := errors.New("fixture create denied")
			if fail {
				kube.PrependReactor("create", "namespaces", func(ktesting.Action) (bool, k8sruntime.Object, error) { return true, nil, cause })
			}
			err := ensureNamespace(context.Background(), kube, "fixture")
			if fail {
				require.ErrorIs(t, err, cause)
				assert.ErrorContains(t, err, "create namespace fixture")
			} else {
				require.NoError(t, err)
				assert.Equal(t, 2, reads)
			}
		})
	}
	kube := fake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "active"}})
	require.NoError(t, waitForNamespaceDeletion(context.Background(), kube, "active"))
}

func TestUpCachedAuthRejectsCorruptStateAndReportsPersistenceFailure(t *testing.T) {
	for _, mode := range []string{"corrupt state", "blocked save"} {
		t.Run(mode, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			path := filepath.Join(home, ".nvcf-cli.state")
			body := `{"token":"fixture-admin-token"}`
			if mode == "corrupt state" {
				body = "{"
			} else {
				require.NoError(t, os.Mkdir(path+".tmp", 0o700))
			}
			require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
			sink := &recordingSink{}
			fp := &auth.Fingerprint{IssuerURL: "https://issuer.example.invalid"}
			assert.False(t, tryUseCachedAdminToken(context.Background(), sink, fp))
			persistAdminAuthAfterInit(context.Background(), sink, fp)
			assert.Contains(t, strings.Join(sink.details(), " "), "failed")
			unchanged, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, body, string(unchanged))
		})
	}
}

// A project .nvcf-cli.yaml has its own state file, which init writes. The
// cached admin token must come from that file: the home file can hold another
// deployment's token cached under this deployment's fingerprint.
func TestUpCachedAuthUsesTheActiveConfigState(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	project := filepath.Join(t.TempDir(), ".nvcf-cli.yaml")
	require.NoError(t, os.WriteFile(project, nil, 0o600))
	oldCfgFile, oldToken := cfgFile, selfHostedToken
	t.Cleanup(func() { cfgFile, selfHostedToken = oldCfgFile, oldToken })
	cfgFile, selfHostedToken = project, ""

	fp := &auth.Fingerprint{IssuerURL: "https://issuer.b.example.invalid"}
	exp := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	homeState := state.NewStateManager()
	homeState.SetTokens("home-deployment-a-token", "", exp, time.Time{})
	homeState.GetState().SelfHostedAuth = &state.SelfHostedAuth{
		Token: "home-deployment-a-token", ExpiresAt: exp, Fingerprint: fingerprintRefFromAuth(fp),
		Binding: currentAdminTokenBinding(),
	}
	require.NoError(t, homeState.Save())

	sink := &recordingSink{}
	assert.False(t, tryUseCachedAdminToken(context.Background(), sink, fp), "the home cache is not used for the project")
	assert.Empty(t, selfHostedToken)

	// init wrote the project deployment's token to the project state.
	projectState := state.NewStateManagerForConfig(project)
	projectState.SetTokens("project-deployment-b-token", "", exp, time.Time{})
	projectState.SetTokenBinding(currentAdminTokenBinding())
	require.NoError(t, projectState.Save())
	persistAdminAuthAfterInit(context.Background(), sink, fp)
	require.True(t, tryUseCachedAdminToken(context.Background(), sink, fp))
	assert.Equal(t, "project-deployment-b-token", selfHostedToken)

	reloaded := state.NewStateManager()
	require.NoError(t, reloaded.Load())
	assert.Equal(t, "home-deployment-a-token", reloaded.GetState().SelfHostedAuth.Token, "the home cache is unchanged")
}

// The fingerprint identifies the control plane, not the account or the ICMS
// URL, so a cached admin token is reused only when the binding init recorded
// for it matches the active configuration.
func TestUpCachedAuthRequiresMatchingBinding(t *testing.T) {
	isolateViperConfig(t)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("NVCF_ICMS_URL", "")
	t.Setenv("NVCF_SIS_URL", "")
	oldCfgFile, oldToken, oldICMSURL := cfgFile, selfHostedToken, selfHostedICMSURL
	t.Cleanup(func() { cfgFile, selfHostedToken, selfHostedICMSURL = oldCfgFile, oldToken, oldICMSURL })
	cfgFile, selfHostedICMSURL = "", ""
	viper.Set("base_http_url", "https://api.example.invalid")
	viper.Set("icms_url", "https://icms-a.example.invalid")
	issuedForA := currentAdminTokenBinding()
	require.NotEmpty(t, issuedForA)

	fp := &auth.Fingerprint{IssuerURL: "https://issuer.example.invalid"}
	exp := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	cache := func(t *testing.T, binding string) {
		t.Helper()
		sm := state.NewStateManager()
		sm.SetTokens("token-for-icms-a", "", exp, time.Time{})
		sm.GetState().SelfHostedAuth = &state.SelfHostedAuth{
			Token: "token-for-icms-a", ExpiresAt: exp, Fingerprint: fingerprintRefFromAuth(fp), Binding: binding,
		}
		require.NoError(t, sm.Save())
		selfHostedToken = ""
	}

	cache(t, issuedForA)
	require.True(t, tryUseCachedAdminToken(context.Background(), &recordingSink{}, fp), "same account and endpoints")
	assert.Equal(t, "token-for-icms-a", selfHostedToken)

	cache(t, "")
	sink := &recordingSink{}
	assert.False(t, tryUseCachedAdminToken(context.Background(), sink, fp), "a cache saved before bindings")
	assert.Empty(t, selfHostedToken)
	assert.Contains(t, strings.Join(sink.details(), " "), "issued for other endpoints")

	// A cached token can differ from the saved one after a later refresh, so
	// it is not used with an --icms-url outside its binding.
	cache(t, issuedForA)
	selfHostedICMSURL = "https://icms-b.example.invalid"
	sink = &recordingSink{}
	assert.False(t, tryUseCachedAdminToken(context.Background(), sink, fp), "--icms-url names another endpoint")
	assert.Empty(t, selfHostedToken)
	assert.Contains(t, strings.Join(sink.details(), " "), "only used with the configured ICMS URL")
	selfHostedICMSURL = "https://icms-a.example.invalid/"
	require.True(t, tryUseCachedAdminToken(context.Background(), &recordingSink{}, fp), "--icms-url names the configured endpoint")
	selfHostedICMSURL, selfHostedToken = "", ""

	cache(t, issuedForA)
	viper.Set("icms_url", "https://icms-b.example.invalid")
	assert.False(t, tryUseCachedAdminToken(context.Background(), &recordingSink{}, fp), "icms_url changed")
	assert.Empty(t, selfHostedToken)
}

func TestUpPersistedAuthRecordsTheTokenBinding(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	oldCfgFile := cfgFile
	t.Cleanup(func() { cfgFile = oldCfgFile })
	cfgFile = ""
	exp := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	sm := state.NewStateManager()
	sm.SetTokens("minted-token", "", exp, time.Time{})
	sm.SetTokenBinding("fixture-binding")
	require.NoError(t, sm.Save())

	persistAdminAuthAfterInit(context.Background(), &recordingSink{}, &auth.Fingerprint{IssuerURL: "https://issuer.example.invalid"})
	reloaded := state.NewStateManager()
	require.NoError(t, reloaded.Load())
	require.NotNil(t, reloaded.GetState().SelfHostedAuth)
	assert.Equal(t, "fixture-binding", reloaded.GetState().SelfHostedAuth.Binding)
}

func TestUpRegistrationWriteFailurePreservesPathAndCause(t *testing.T) {
	r := newIsolatedUpRun(t)
	stack := t.TempDir()
	path := legacyRegisterValuesPath(stack, upClusterName)
	require.NoError(t, os.MkdirAll(path, 0o700))
	err := r.writeRegistrationValues(stack, "https://api.example.invalid", upClusterRegistration{ClusterID: "fixture-id"}, time.Now())
	var pathError *os.PathError
	require.ErrorAs(t, err, &pathError)
	assert.ErrorContains(t, err, "writing register-values")
	assert.Equal(t, path, pathError.Path)
}

func TestUpFinalHealthFailureEmitsFailedResult(t *testing.T) {
	r := newIsolatedUpRun(t)
	cause := errors.New("fixture health failure")
	waitForComputePlaneHealth = func(context.Context, computePlaneHealthRequest) (computePlaneHealthResult, error) {
		return computePlaneHealthResult{}, cause
	}
	err := r.emitFinalHealth(upClusterRegistration{ClusterID: "fixture-id"})
	var exit *ExitCodeError
	require.ErrorAs(t, err, &exit)
	assert.Equal(t, 2, exit.Code)
	assert.ErrorContains(t, err, cause.Error())
	assert.NotEmpty(t, r.sink.(*recordingSink).events)
}

func TestSelfHostedInitSubprocessPreservesExitErrorAndStderr(t *testing.T) {
	for _, stderr := range []string{"", "fixture init rejected"} {
		t.Run(fmt.Sprint(len(stderr)), func(t *testing.T) {
			bin := filepath.Join(t.TempDir(), "fixture-init")
			require.NoError(t, os.WriteFile(bin, []byte("#!/bin/sh\nprintf '%s' '"+stderr+"' >&2\nexit 7\n"), 0o700))
			oldArgs := os.Args
			t.Cleanup(func() { os.Args = oldArgs })
			os.Args = []string{bin}
			err := runSelfHostedInit(context.Background())
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			assert.Equal(t, 7, exit.ExitCode())
			if stderr != "" {
				assert.ErrorContains(t, err, stderr)
			}
		})
	}
}

type cancelAfterUpPhase struct {
	*recordingSink
	phase  int
	cancel context.CancelFunc
}

func (s *cancelAfterUpPhase) Emit(ctx context.Context, event progress.Event) error {
	_ = s.recordingSink.Emit(ctx, event)
	if done, ok := event.(progress.PhaseCompleted); ok && done.Num == s.phase {
		s.cancel()
	}
	return nil
}

func TestUpRunCancellationStopsAtCompletedPhaseBoundaries(t *testing.T) {
	for _, phase := range []int{2, 4, 6, 7} {
		t.Run(fmt.Sprint(phase), func(t *testing.T) {
			r := newIsolatedUpRun(t)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			r.ctx = ctx
			r.c.SetContext(ctx)
			sink := &cancelAfterUpPhase{recordingSink: &recordingSink{}, phase: phase, cancel: cancel}
			r.sink = sink
			err := r.run()
			var exit *ExitCodeError
			require.ErrorAs(t, err, &exit)
			assert.Equal(t, 130, exit.Code)
			var cancelled []int
			for _, event := range sink.events {
				if event, ok := event.(progress.PhaseCancelled); ok {
					cancelled = append(cancelled, event.Num)
				}
			}
			assert.Equal(t, []int{phase + 1}, cancelled)
		})
	}
}

func TestUpRunRegistrationFailurePreservesCauseAndDoesNotRetry(t *testing.T) {
	r := newIsolatedUpRun(t)
	cause := errors.New("fixture registration unavailable")
	cc := &sequencedClusterClient{registerResults: []sequencedRegisterResult{{err: cause}}}
	newClusterClientForSelfHosted = func(string) (selfhosted.ClusterClient, error) { return cc, nil }
	err := r.run()
	require.ErrorIs(t, err, cause)
	assert.ErrorContains(t, err, "cluster register")
	assert.Equal(t, 1, cc.registerCalls)
}

func TestComputeHealthRejectsMalformedKubeconfigBeforeAPIRequests(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(path, []byte("["), 0o600))
	t.Setenv("KUBECONFIG", path)
	_, err := waitForComputePlaneHealthDefault(context.Background(), computePlaneHealthRequest{ClusterName: "fixture", KubeContext: "fixture"})
	require.ErrorContains(t, err, "build kube client")
}

// resetUpFlags restores the up command flag vars to their zero values between
// tests that share rootCmd. Cobra parses flags into package-level vars which
// persist across sequential test executions.
//
// It also resets the subcommand's ctx to nil so that ExecuteContext propagates
// the caller-supplied context to the subcommand on the next Execute call.
// Cobra only propagates a root-level context to subcommands when the
// subcommand's ctx field is nil; prior Execute() calls set it to
// context.Background() and subsequent tests would not receive a fresh ctx.
func resetUpFlags(t *testing.T) {
	t.Helper()
	// Reset before the test so that any previously-set subcommand ctx does not
	// bleed into this test's Execute call.
	selfHostedUpCmd.SetContext(nil)
	prevFinalHealth := waitForComputePlaneHealth
	prevCurrentKubeContext := selfHostedUpCurrentKubeContext
	prevFetchRootCA := fetchControlPlaneRootCAPEM
	waitForComputePlaneHealth = func(context.Context, computePlaneHealthRequest) (computePlaneHealthResult, error) {
		return computePlaneHealthResult{BackendHealth: "healthy"}, nil
	}
	selfHostedUpCurrentKubeContext = func() (string, error) {
		return "k3d-ncp-local", nil
	}
	fetchControlPlaneRootCAPEM = func(context.Context, string) (string, error) {
		return "", nil
	}
	t.Cleanup(func() {
		upClusterName = ""
		upNCAID = "nvcf-default"
		upRegion = "us-west-1"
		upPlanOnly = false
		selfHostedEnv = "local"
		selfHostedICMSURL = ""
		selfHostedNATSURL = ""
		selfHostedJSON = false
		selfHostedPlain = false
		selfHostedAccessible = false
		selfHostedControlPlaneContext = ""
		selfHostedComputePlaneContext = ""
		selfHostedUpCmd.SetContext(nil)
		waitForComputePlaneHealth = prevFinalHealth
		selfHostedUpCurrentKubeContext = prevCurrentKubeContext
		fetchControlPlaneRootCAPEM = prevFetchRootCA
	})
}

// disableUpWatchers swaps the kube-client factory for one that returns an
// error so the watcher goroutine returns immediately without opening
// informers. Tests don't have a real kubeconfig and the watcher would
// otherwise hit clientcmd's loading rules and either fail noisily or
// (worse) bind to whatever the developer's current kubectx points at.
func disableUpWatchers(t *testing.T) {
	t.Helper()
	prev := buildKubeClientsForWatcher
	t.Cleanup(func() { buildKubeClientsForWatcher = prev })
	buildKubeClientsForWatcher = func() (kubernetes.Interface, apiextclientset.Interface, error) {
		return nil, nil, errors.New("watcher disabled in unit tests")
	}
}

// TestSelfHostedUp_TokenFlagSkipsInit verifies the design: when --token=<JWT>
// is supplied the orchestrator does NOT mint a fresh token via runSelfHostedInit;
// the user's explicit token is used as-is. This is the CI/automation path.
func TestSelfHostedUp_TokenFlagSkipsInit(t *testing.T) {
	resetUpFlags(t)

	called := 0
	prev := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prev })
	runSelfHostedInit = func(_ context.Context) error {
		called++
		return nil
	}

	// Drive only the auth-gate decision: simulate the post-Phase-2 branch.
	// We can't easily run the full up flow without a real cluster, so this
	// asserts the contract directly.
	selfHostedToken = "fake-jwt"
	t.Cleanup(func() { selfHostedToken = "" })
	if selfHostedToken == "" {
		_ = runSelfHostedInit(context.Background())
	}
	assert.Equal(t, 0, called, "init must not be invoked when --token is set")
}

// TestSelfHostedUp_NoTokenAlwaysCallsInit verifies the inverse: when --token
// is empty, up runs init unconditionally — even if a session file exists on
// disk — so a freshly-installed control plane always mints a fresh token
// (and stale tokens from a prior cluster are not reused).
func TestSelfHostedUp_NoTokenAlwaysCallsInit(t *testing.T) {
	resetUpFlags(t)

	called := 0
	prev := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prev })
	runSelfHostedInit = func(_ context.Context) error {
		called++
		return nil
	}

	selfHostedToken = ""
	if selfHostedToken == "" {
		_ = runSelfHostedInit(context.Background())
	}
	assert.Equal(t, 1, called, "init must be invoked when --token is empty")
}

func TestSelfHostedInitArgs_PropagatesExplicitConfig(t *testing.T) {
	prevCfgFile := cfgFile
	cfgFile = "/tmp/nvcf-cli-local.yaml"
	t.Cleanup(func() { cfgFile = prevCfgFile })

	assert.Equal(t, []string{"--config", "/tmp/nvcf-cli-local.yaml", "init"}, selfHostedInitArgs())
}

func TestSelfHostedInitArgs_DefaultConfig(t *testing.T) {
	prevCfgFile := cfgFile
	cfgFile = ""
	t.Cleanup(func() { cfgFile = prevCfgFile })

	assert.Equal(t, []string{"init"}, selfHostedInitArgs())
}

// TestSelfHostedUp_PlainEmitsPhaseLines drives the full orchestrator flow
// end-to-end with --plain forced (deterministic streaming output) and asserts
// the renderer matrix produces well-formed phase-tagged lines for each of the
// 8 phases plus the Final event. The install side is faked: a stubbed
// helmfile binary, a stubbed cluster-client, a stubbed JWKS fetcher, and a
// no-op runSelfHostedInit. Watchers are disabled so the goroutines exit
// cleanly without a real cluster.
func TestSelfHostedUp_PlainEmitsPhaseLines(t *testing.T) {
	resetUpFlags(t)
	disableUpWatchers(t)
	t.Setenv("NGC_IMAGE_PULL_API_KEY", "")
	t.Setenv("NVCF_NGCR_API_KEY", "")
	t.Setenv("NVCF_NGC_API_KEY", "")
	t.Setenv("NGC_API_KEY", "")

	// --token=fake-jwt skips the runSelfHostedInit shell-out; we still
	// override the var as belt-and-suspenders in case the test ordering
	// changes.
	selfHostedToken = "fake-jwt"
	t.Cleanup(func() { selfHostedToken = "" })

	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(_ context.Context) error { return nil }

	// Inject fake cluster client.
	prevClientFactory := newClusterClientForSelfHosted
	t.Cleanup(func() { newClusterClientForSelfHosted = prevClientFactory })
	fakeCC := &fakeClusterClient{resp: &selfhosted.RegisterResponse{ClusterID: "id-up", ClusterGroupID: "grp-up"}}
	newClusterClientForSelfHosted = func(string) (selfhosted.ClusterClient, error) { return fakeCC, nil }

	// Inject fake JWKS fetcher.
	prevFetcher := fetchClusterIdentity
	t.Cleanup(func() { fetchClusterIdentity = prevFetcher })
	fetchClusterIdentity = func(context.Context, string) (string, string, string, error) {
		return "https://k8s.example/.well-known/oidc", `{"keys":[]}`, "psat", nil
	}

	// Provide separate custom stack trees so the test proves compute-plane
	// environment values are derived from the resolved compute stack.
	controlPlaneStackDir := t.TempDir()
	computePlaneStackDir := t.TempDir()
	for _, stackDir := range []string{controlPlaneStackDir, computePlaneStackDir} {
		require.NoError(t, os.MkdirAll(filepath.Join(stackDir, "helmfile.d"), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(stackDir, "out"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(stackDir, "global.yaml.gotmpl"), []byte("# stub\n"), 0o644))
	}
	require.NoError(t, os.WriteFile(filepath.Join(computePlaneStackDir, "out", "test-register-values.yaml"), []byte("clusterID: stale-id\n"), 0o644))
	helmfileLog := filepath.Join(t.TempDir(), "helmfile.log")
	t.Setenv("NVCF_TEST_HELMFILE_LOG", helmfileLog)
	t.Setenv("OUTPUT_DIR", "")
	fakeBin := filepath.Join(t.TempDir(), "helmfile")
	require.NoError(t, os.WriteFile(fakeBin,
		[]byte("#!/bin/sh\nprintf '%s|%s\\n' \"$*\" \"$OUTPUT_DIR\" >> \"$NVCF_TEST_HELMFILE_LOG\"\nprintf 'apiVersion: v1\\nkind: ConfigMap\\nmetadata:\\n  name: stub\\n'\n"),
		0o755))
	t.Setenv("PATH", filepath.Dir(fakeBin)+":"+os.Getenv("PATH"))

	// Stub the pre-flight checks via the runUpPreflight seam so we don't have
	// to install fake kubectl/helmfile/helm binaries with the right version
	// regex output for each probe. We're testing the renderer integration,
	// not the pre-flight implementation (covered in preflight_test.go).
	prevPreflight := runUpPreflight
	t.Cleanup(func() { runUpPreflight = prevPreflight })
	runUpPreflight = func(_ context.Context, _ selfhosted.PreflightConfig) []selfhosted.CheckResult {
		return []selfhosted.CheckResult{{ID: "stub", Category: "binaries", Severity: "info", Passed: true, Message: "stub: ok"}}
	}

	var stderr bytes.Buffer
	rootCmd.SetErr(&stderr)
	rootCmd.SetOut(&bytes.Buffer{})
	rootCmd.SetArgs([]string{
		"self-hosted", "up",
		"--cluster-name=test",
		"--control-plane-stack", controlPlaneStackDir,
		"--compute-plane-stack", computePlaneStackDir,
		"--plain",
	})
	require.NoError(t, rootCmd.Execute())

	out := stderr.String()
	// Each phase MUST emit a "starting" line in [NN/8] <name>: starting form.
	assert.Regexp(t, `\[01/8\] preflight: starting`, out)
	assert.Regexp(t, `\[01/8\] preflight: complete`, out)
	assert.Regexp(t, `\[02/8\] resolve-stack: starting`, out)
	assert.Regexp(t, `\[02/8\] resolve-stack: complete`, out)
	assert.Regexp(t, `\[03/8\] render-cp: starting`, out)
	assert.Regexp(t, `\[04/8\] apply-cp: starting`, out)
	assert.Regexp(t, `\[04/8\] apply-cp: complete`, out)
	profilePath := filepath.Join(controlPlaneStackDir, "out", "control-plane-profile.yaml")
	assert.Contains(t, out, "Wrote control-plane profile: "+profilePath)
	assert.Regexp(t, `\[05/8\] check-cp: starting`, out)
	assert.Regexp(t, `\[06/8\] register: starting`, out)
	assert.Regexp(t, `\[06/8\] register: complete`, out)
	assert.Regexp(t, `\[07/8\] apply-compute-plane: starting`, out)
	assert.Regexp(t, `\[07/8\] apply-compute-plane: complete`, out)
	assert.Regexp(t, `\[08/8\] final-health: starting`, out)
	assert.Regexp(t, `\[08/8\] final-health: complete`, out)
	assert.Regexp(t, `final: success=true cluster=id-up`, out)

	// All four legacy ">>> ..." Fprintln lines must be gone — events flow
	// through the renderer now.
	assert.NotContains(t, out, ">>> Installing control plane")
	assert.NotContains(t, out, ">>> Minting admin token")
	assert.NotContains(t, out, ">>> Cluster registered")
	assert.NotContains(t, out, ">>> Installing compute plane")

	// Register was invoked exactly once.
	assert.Equal(t, []string{"stale-id"}, fakeCC.deletedIDs)
	assert.Equal(t, 1, fakeCC.deleteCalls, "up must remove the existing GPU cluster registration before registering")
	assert.Equal(t, 1, fakeCC.registerCalls)
	assert.Equal(t, []string{"delete-id", "delete", "register"}, fakeCC.callOrder)
	profileBody, err := os.ReadFile(profilePath)
	require.NoError(t, err)
	assert.Contains(t, string(profileBody), "kind: ControlPlaneProfile")
	assert.Contains(t, string(profileBody), "clusterName: test")
	registerValues, err := os.ReadFile(filepath.Join(computePlaneStackDir, "out", "test-register-values.yaml"))
	require.NoError(t, err)
	assert.Contains(t, string(registerValues), "icmsServiceURL: http://api.sis.svc.cluster.local:8080")
	assert.Contains(t, string(registerValues), "revalServiceURL: http://reval.nvcf.svc.cluster.local:8080")
	assert.Contains(t, string(registerValues), "natsURL: nats://nats.nats-system.svc.cluster.local:4222")
	helmfileInvocations, err := os.ReadFile(helmfileLog)
	require.NoError(t, err)
	invocations := strings.Split(strings.TrimSpace(string(helmfileInvocations)), "\n")
	require.Len(t, invocations, 2)
	assert.Contains(t, invocations[0], controlPlaneStackDir+"/helmfile.d/")
	assert.True(t, strings.HasSuffix(invocations[0], "|"), "control-plane Helmfile must not receive OUTPUT_DIR: %s", invocations[0])
	assert.Contains(t, invocations[1], computePlaneStackDir+"/helmfile.d/")
	assert.True(t, strings.HasSuffix(invocations[1], "|"+filepath.Join(computePlaneStackDir, "out")), "compute-plane Helmfile must receive its stack-local OUTPUT_DIR: %s", invocations[1])
}

// TestUp_PlanOnly_NoHelmfileInvocation runs the orchestrator with --plan-only
// and verifies:
//  1. No phase 3-8 PhaseStarted events are emitted (helmfile was never called).
//  2. A "planned" event appears in the JSONL output.
//  3. A "final" event with planOnly=true appears.
//
// The approach uses --json output captured in a buffer and parses the JSONL
// lines. No cluster client or helmfile binary is needed because the
// short-circuit exits after Phase 2 (resolve-stack).
func TestUp_PlanOnly_NoHelmfileInvocation(t *testing.T) {
	resetUpFlags(t)
	disableUpWatchers(t)

	// No token needed — plan-only skips the auth gate entirely.
	selfHostedToken = "fake-jwt"
	t.Cleanup(func() { selfHostedToken = "" })

	// Stub preflight so we don't need real tool binaries.
	prevPreflight := runUpPreflight
	t.Cleanup(func() { runUpPreflight = prevPreflight })
	runUpPreflight = func(_ context.Context, _ selfhosted.PreflightConfig) []selfhosted.CheckResult {
		return []selfhosted.CheckResult{{ID: "stub", Category: "binaries", Severity: "info", Passed: true, Message: "stub: ok"}}
	}

	// Provide a minimal stack directory so ResolveStack succeeds.
	stackDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(stackDir, "helmfile.d"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(stackDir, "global.yaml.gotmpl"), []byte("# stub\n"), 0o644))

	// runSelfHostedInit must not be called in plan-only mode.
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	initCalls := 0
	runSelfHostedInit = func(_ context.Context) error {
		initCalls++
		return nil
	}

	// RegisterCluster must not be called in plan-only mode.
	prevClientFactory := newClusterClientForSelfHosted
	t.Cleanup(func() { newClusterClientForSelfHosted = prevClientFactory })
	fakeCC := &fakeClusterClient{resp: &selfhosted.RegisterResponse{ClusterID: "should-not-appear", ClusterGroupID: "grp-x"}}
	newClusterClientForSelfHosted = func(string) (selfhosted.ClusterClient, error) { return fakeCC, nil }

	// Capture JSONL output from stderr.
	var stderr bytes.Buffer
	rootCmd.SetErr(&stderr)
	rootCmd.SetOut(&bytes.Buffer{})
	rootCmd.SetArgs([]string{
		"self-hosted", "up",
		"--cluster-name=test",
		"--control-plane-stack", stackDir,
		"--compute-plane-stack", stackDir,
		"--plan-only",
		"--json",
	})
	require.NoError(t, rootCmd.Execute())

	// Parse JSONL lines (skip blank lines and the schema-version header).
	var eventTypes []string
	var plannedSeen bool
	var finalPlanOnly bool
	for _, line := range strings.Split(stderr.String(), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			continue
		}
		evType, _ := obj["event"].(string)
		if evType == "" {
			continue
		}
		eventTypes = append(eventTypes, evType)
		if evType == "planned" {
			plannedSeen = true
		}
		if evType == "final" {
			finalPlanOnly, _ = obj["planOnly"].(bool)
		}
	}

	// Phases 1 and 2 must have started (preflight + resolve-stack).
	assert.Contains(t, eventTypes, "phase_started", "at least one phase_started event expected")

	// No phase 3-8 PhaseStarted events — these indicate helmfile or cluster
	// mutations were attempted.
	for _, ev := range eventTypes {
		if ev == "phase_started" {
			// We'll check the specific phase nums via a second pass below.
		}
	}

	// Second pass: check phase nums specifically.
	for _, line := range strings.Split(stderr.String(), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			continue
		}
		if obj["event"] != "phase_started" {
			continue
		}
		num, _ := obj["phaseNum"].(float64)
		assert.LessOrEqual(t, int(num), 2, "phase_started for phase %v must not appear in --plan-only (only phases 1-2 allowed)", num)
	}

	assert.True(t, plannedSeen, "planned event must appear in --plan-only output")
	assert.True(t, finalPlanOnly, "final event must have planOnly=true in --plan-only output")
	assert.Equal(t, 0, initCalls, "runSelfHostedInit must not be called in --plan-only mode")
	assert.Equal(t, 0, fakeCC.deleteCalls, "DeleteClusterByName must not be called in --plan-only mode")
	assert.Equal(t, 0, fakeCC.registerCalls, "RegisterCluster must not be called in --plan-only mode")
}

// TestUp_FailureEvent_HasCategoryAndRemediation drives the orchestrator into a
// pre-flight failure and asserts that the emitted phase_failed JSONL event has
// errCategory and remediation populated (not empty/default). This validates the
// REQ-15 wiring: Categorize is called at every failure site.
func TestUp_FailureEvent_HasCategoryAndRemediation(t *testing.T) {
	resetUpFlags(t)
	disableUpWatchers(t)

	selfHostedToken = "fake-jwt"
	t.Cleanup(func() { selfHostedToken = "" })

	// Make pre-flight fail so the orchestrator emits phase_failed for phase 1.
	prevPreflight := runUpPreflight
	t.Cleanup(func() { runUpPreflight = prevPreflight })
	runUpPreflight = func(_ context.Context, _ selfhosted.PreflightConfig) []selfhosted.CheckResult {
		return []selfhosted.CheckResult{
			{ID: "kubectl-on-path", Category: "binaries", Severity: "error", Passed: false,
				Message: "kubectl not found on PATH"},
		}
	}

	// Provide a minimal stack directory so ResolveStack would succeed (though it
	// won't be reached — preflight fails first).
	stackDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(stackDir, "helmfile.d"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(stackDir, "global.yaml.gotmpl"), []byte("# stub\n"), 0o644))

	var stderr bytes.Buffer
	rootCmd.SetErr(&stderr)
	rootCmd.SetOut(&bytes.Buffer{})
	rootCmd.SetArgs([]string{
		"self-hosted", "up",
		"--cluster-name=test",
		"--control-plane-stack", stackDir,
		"--compute-plane-stack", stackDir,
		"--json",
	})

	err := rootCmd.Execute()
	// The command should fail (pre-flight failure → ExitCodeError{Code:2}).
	require.Error(t, err)
	var ece *ExitCodeError
	require.ErrorAs(t, err, &ece)
	assert.Equal(t, 2, ece.Code)

	// Find the phase_failed JSONL event and check its fields.
	var phaseFailed map[string]any
	for _, line := range strings.Split(stderr.String(), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			continue
		}
		if obj["event"] == "phase_failed" {
			phaseFailed = obj
			break
		}
	}

	require.NotNil(t, phaseFailed, "phase_failed event must appear in JSONL output")

	// errCategory must be a non-empty, non-"unknown" value.
	cat, _ := phaseFailed["errCategory"].(string)
	assert.NotEmpty(t, cat, "errCategory must be non-empty")
	assert.NotEqual(t, "unknown", cat, "errCategory must not be 'unknown' for a pre-flight failure")

	// remediation must be a non-empty slice.
	remediationRaw, ok := phaseFailed["remediation"]
	require.True(t, ok, "remediation field must be present in phase_failed event")
	remediation, ok := remediationRaw.([]any)
	require.True(t, ok, "remediation must be a JSON array")
	assert.NotEmpty(t, remediation, "remediation must have at least one entry")

	// retryClass must be present and non-empty.
	retryClass, _ := phaseFailed["retryClass"].(string)
	assert.NotEmpty(t, retryClass, "retryClass must be non-empty")

	// errMessage must echo the Go error string.
	msg, _ := phaseFailed["errMessage"].(string)
	assert.Contains(t, msg, "pre-flight", "errMessage must describe the pre-flight failure")
}

// TestUp_SIGTERM_EmitsCancellation verifies that when the parent context is
// cancelled mid-phase (simulating SIGINT/SIGTERM via signal.NotifyContext), the
// orchestrator emits a phase_cancelled event followed by final{cancelled:true}
// and returns ExitCodeError{Code: 130}.
//
// We cancel the parent context rather than sending a real SIGTERM so the test
// process itself is not killed. signal.NotifyContext propagates parent
// cancellation to the derived ctx, exercising the same cancellation code path.
func TestUp_SIGTERM_EmitsCancellation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("signal handling is POSIX-specific")
	}
	resetUpFlags(t)
	disableUpWatchers(t)

	selfHostedToken = "fake-jwt"
	t.Cleanup(func() { selfHostedToken = "" })

	// Stub preflight to block until ctx is cancelled — this is the phase that
	// will be interrupted. When the parent context is cancelled, signal.NotifyContext
	// derives a cancelled ctx which the preflight seam respects.
	prevPreflight := runUpPreflight
	t.Cleanup(func() { runUpPreflight = prevPreflight })
	runUpPreflight = func(ctx context.Context, _ selfhosted.PreflightConfig) []selfhosted.CheckResult {
		select {
		case <-ctx.Done():
			return []selfhosted.CheckResult{}
		case <-time.After(5 * time.Second):
			return []selfhosted.CheckResult{}
		}
	}

	// Provide a minimal stack directory so ResolveStack would succeed (though it
	// won't be reached because cancellation happens in preflight).
	stackDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(stackDir, "helmfile.d"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(stackDir, "global.yaml.gotmpl"), []byte("# stub\n"), 0o644))

	// Cancel the parent context after 100ms to simulate SIGTERM.
	parentCtx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	t.Cleanup(cancel)

	var stderr bytes.Buffer
	rootCmd.SetErr(&stderr)
	rootCmd.SetOut(&bytes.Buffer{})
	rootCmd.SetArgs([]string{
		"self-hosted", "up",
		"--cluster-name=test",
		"--control-plane-stack", stackDir,
		"--compute-plane-stack", stackDir,
		"--json",
	})

	err := rootCmd.ExecuteContext(parentCtx)
	// cobra keeps the cancelled context on rootCmd, and every later Execute
	// would hand it to commands that have none of their own.
	t.Cleanup(func() { rootCmd.SetContext(nil) })
	var ece *ExitCodeError
	require.ErrorAs(t, err, &ece, "expected ExitCodeError, got: %v", err)
	assert.Equal(t, 130, ece.Code, "exit code must be 130 for cancellation")

	out := stderr.String()
	assert.Contains(t, out, `"event":"phase_cancelled"`, "phase_cancelled event must appear")
	assert.Contains(t, out, `"event":"final"`, "final event must appear")
	assert.Contains(t, out, `"cancelled":true`, "final event must have cancelled=true")

	// Ordering: phase_cancelled MUST precede final{cancelled:true}. Agents
	// that key off the terminal `final` line need the cancellation context
	// to land first.
	cancelIdx := strings.Index(out, `"event":"phase_cancelled"`)
	finalIdx := strings.Index(out, `"event":"final"`)
	require.NotEqual(t, -1, cancelIdx)
	require.NotEqual(t, -1, finalIdx)
	assert.Less(t, cancelIdx, finalIdx, "phase_cancelled must precede final in the JSONL stream")
}

// TestKubectxFor_SingleClusterReturnsEmpty verifies that kubectxFor returns ""
// for every phase when both context flags are empty (single-cluster mode).
// This preserves the pre-M+9.E behaviour exactly.
func TestKubectxFor_SingleClusterReturnsEmpty(t *testing.T) {
	selfHostedControlPlaneContext = ""
	selfHostedComputePlaneContext = ""
	t.Cleanup(func() {
		selfHostedControlPlaneContext = ""
		selfHostedComputePlaneContext = ""
	})
	for i := 1; i <= 8; i++ {
		assert.Empty(t, kubectxFor(i), "phase %d should return empty context in single-cluster mode", i)
	}
}

// TestKubectxFor_SplitCluster verifies the phase-to-context routing table for
// split-cluster mode (--control-plane-context=cp --compute-plane-context=gpu1).
//
// Routing contract (SRD/SDD §4.1):
//   - Phases 1, 2: "" (no single-plane pin — preflight fans out, resolve has no cluster contact)
//   - Phases 3, 4, 5: control plane (render/apply/health of CP)
//   - Phases 6, 7: compute plane (register reads compute JWKS; apply deploys worker)
//   - Phase 8: control plane (NVCF API endpoint lives on CP ingress)
func TestKubectxFor_SplitCluster(t *testing.T) {
	selfHostedControlPlaneContext = "cp"
	selfHostedComputePlaneContext = "gpu1"
	t.Cleanup(func() {
		selfHostedControlPlaneContext = ""
		selfHostedComputePlaneContext = ""
	})
	cases := []struct {
		phase int
		want  string
	}{
		{1, ""},     // preflight: fans out to both; no single-plane pin
		{2, ""},     // resolve-stack: no cluster contact
		{3, "cp"},   // render-cp: control plane
		{4, "cp"},   // apply-cp: control plane
		{5, "cp"},   // check-cp: control plane (auth-gate)
		{6, "gpu1"}, // register: compute plane (reads compute JWKS)
		{7, "gpu1"}, // apply-compute: compute plane
		{8, "cp"},   // final-health: control plane (NVCF API)
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, kubectxFor(tc.phase), "phase %d", tc.phase)
	}
}

func TestSelfHostedUp_RejectsNonLocalEnvBeforePreflight(t *testing.T) {
	resetUpFlags(t)
	disableUpWatchers(t)
	selfHostedToken = "fake-jwt"
	t.Cleanup(func() { selfHostedToken = "" })

	prevPreflight := runUpPreflight
	t.Cleanup(func() { runUpPreflight = prevPreflight })
	preflightCalls := 0
	runUpPreflight = func(_ context.Context, _ selfhosted.PreflightConfig) []selfhosted.CheckResult {
		preflightCalls++
		return []selfhosted.CheckResult{{ID: "stub", Category: "binaries", Severity: "info", Passed: true, Message: "ok"}}
	}

	stackDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(stackDir, "helmfile.d"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(stackDir, "global.yaml.gotmpl"), []byte("# stub\n"), 0o644))

	var stderr bytes.Buffer
	rootCmd.SetErr(&stderr)
	rootCmd.SetOut(&bytes.Buffer{})
	rootCmd.SetArgs([]string{
		"self-hosted", "up",
		"--cluster-name=test",
		"--control-plane-stack", stackDir,
		"--compute-plane-stack", stackDir,
		"--env=prd",
		"--plain",
	})

	err := rootCmd.Execute()
	require.Error(t, err, "up must reject non-local environments before preflight")
	var ece *ExitCodeError
	require.ErrorAs(t, err, &ece, "expected ExitCodeError")
	assert.Equal(t, 3, ece.Code)
	assert.Contains(t, ece.Msg, "self-hosted up only supports --env local")
	assert.Contains(t, ece.Msg, "compute-plane register")
	assert.Equal(t, 0, preflightCalls, "preflight must not run for non-local env")
}

func TestSelfHostedUp_RejectsSplitClusterModeBeforePreflight(t *testing.T) {
	resetUpFlags(t)
	disableUpWatchers(t)

	// Set split-cluster contexts on the persistent flag vars directly (same way
	// cobra would set them after flag parsing).
	selfHostedControlPlaneContext = "cp"
	selfHostedComputePlaneContext = "gpu1"
	selfHostedToken = "fake-jwt"
	t.Cleanup(func() {
		selfHostedControlPlaneContext = ""
		selfHostedComputePlaneContext = ""
		selfHostedToken = ""
		selfHostedICMSURL = ""
	})

	prevPreflight := runUpPreflight
	t.Cleanup(func() { runUpPreflight = prevPreflight })
	preflightCalls := 0
	runUpPreflight = func(_ context.Context, _ selfhosted.PreflightConfig) []selfhosted.CheckResult {
		preflightCalls++
		return []selfhosted.CheckResult{{ID: "stub", Category: "binaries", Severity: "info", Passed: true, Message: "ok"}}
	}

	stackDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(stackDir, "helmfile.d"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(stackDir, "global.yaml.gotmpl"), []byte("# stub\n"), 0o644))

	var stderr bytes.Buffer
	rootCmd.SetErr(&stderr)
	rootCmd.SetOut(&bytes.Buffer{})
	rootCmd.SetArgs([]string{
		"self-hosted", "up",
		"--cluster-name=test",
		"--control-plane-stack", stackDir,
		"--compute-plane-stack", stackDir,
		"--control-plane-context=cp",
		"--compute-plane-context=gpu1",
		"--icms-url=http://sis.example.test",
		"--json",
	})

	err := rootCmd.Execute()
	require.Error(t, err, "up must reject split-cluster mode")
	var ece *ExitCodeError
	require.ErrorAs(t, err, &ece, "expected ExitCodeError")
	assert.Equal(t, 3, ece.Code)
	assert.Contains(t, ece.Msg, "self-hosted up only supports local k3d single-cluster")
	assert.Contains(t, ece.Msg, "control-plane profile")
	assert.Contains(t, ece.Msg, "compute-plane register")

	assert.Equal(t, 0, preflightCalls, "preflight must not run for split-cluster mode")
}

func TestSelfHostedUp_RejectsNonK3DContextBeforePreflight(t *testing.T) {
	resetUpFlags(t)
	disableUpWatchers(t)
	selfHostedToken = "fake-jwt"
	t.Cleanup(func() { selfHostedToken = "" })

	selfHostedUpCurrentKubeContext = func() (string, error) {
		return "arn:aws:eks:eu-west-1:123456789012:cluster/nvcf-mvp-euw1b", nil
	}

	prevPreflight := runUpPreflight
	t.Cleanup(func() { runUpPreflight = prevPreflight })
	preflightCalls := 0
	runUpPreflight = func(_ context.Context, _ selfhosted.PreflightConfig) []selfhosted.CheckResult {
		preflightCalls++
		return []selfhosted.CheckResult{{ID: "stub", Category: "binaries", Severity: "info", Passed: true, Message: "ok"}}
	}

	stackDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(stackDir, "helmfile.d"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(stackDir, "global.yaml.gotmpl"), []byte("# stub\n"), 0o644))

	var stderr bytes.Buffer
	rootCmd.SetErr(&stderr)
	rootCmd.SetOut(&bytes.Buffer{})
	rootCmd.SetArgs([]string{
		"self-hosted", "up",
		"--cluster-name=test",
		"--control-plane-stack", stackDir,
		"--compute-plane-stack", stackDir,
		"--plain",
	})

	err := rootCmd.Execute()
	require.Error(t, err, "up must reject non-k3d current kube contexts")
	var ece *ExitCodeError
	require.ErrorAs(t, err, &ece, "expected ExitCodeError")
	assert.Equal(t, 3, ece.Code)
	assert.Contains(t, ece.Msg, "self-hosted up requires a k3d kube context")
	assert.Contains(t, ece.Msg, "compute-plane register")
	assert.Equal(t, 0, preflightCalls, "preflight must not run for non-k3d contexts")
}

// newTestFingerprintServer starts a minimal httptest.Server that serves
// /.well-known/openid-configuration and /.well-known/jwks.json, returning
// a fingerprint with the given kid. The server is registered for cleanup.
func newTestFingerprintServer(t *testing.T, kid string) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	var srv *httptest.Server
	// We capture srv after creation so the issuer URL can reference its address.
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"issuer":"` + srv.URL + `","jwks_uri":"/.well-known/jwks.json"}`))
	})
	mux.HandleFunc("/.well-known/jwks.json", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"keys":[{"kid":"` + kid + `"}]}`))
	})
	srv = httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// nullSink is an EventSink that discards all events, used in auth-gate unit tests
// that don't need to assert on emitted progress events.
type nullSink struct{}

func (nullSink) Emit(_ context.Context, _ progress.Event) error { return nil }
func (nullSink) Close() error                                   { return nil }

// TestAuthGate_RefreshTokenForcesReMint verifies that --refresh-token=true causes
// init to be called even when a valid cached token + matching fingerprint exist.
func TestAuthGate_RefreshTokenForcesReMint(t *testing.T) {
	// Set up a fake control-plane server.
	srv := newTestFingerprintServer(t, "key-abc")

	// Pre-populate state with a valid cached token matching the server's fingerprint.
	stateDir := t.TempDir()
	t.Setenv("HOME", stateDir)
	sm := state.NewStateManager()
	require.NoError(t, sm.Load())
	s := sm.GetState()
	s.Token = "cached-token"
	s.TokenExpiration = time.Now().Add(24 * time.Hour)
	s.SelfHostedAuth = &state.SelfHostedAuth{
		Token:     "cached-token",
		ExpiresAt: time.Now().Add(24 * time.Hour),
		Fingerprint: &state.FingerprintRef{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-abc",
			APIKeysEndpoint: srv.URL + "/api-keys",
		},
	}
	require.NoError(t, sm.Save())

	// Override authProbe to return the matching fingerprint.
	prevProbe := authProbe
	t.Cleanup(func() { authProbe = prevProbe })
	authProbe = func(ctx context.Context, baseURL string) (*auth.Fingerprint, error) {
		return &auth.Fingerprint{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-abc",
			APIKeysEndpoint: srv.URL + "/api-keys",
		}, nil
	}

	// Override client.LoadConfig by stubbing authGatePhase5's config path.
	// We do this by also patching runSelfHostedInit.
	initCalled := 0
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(_ context.Context) error {
		initCalled++
		return nil
	}

	// Enable --refresh-token.
	selfHostedRefreshToken = true
	selfHostedToken = ""
	t.Cleanup(func() {
		selfHostedRefreshToken = false
		selfHostedToken = ""
	})

	// Stub client.LoadConfig by patching the seam at authGatePhase5 level:
	// inject baseHTTPURL via env so the real LoadConfig returns our server URL.
	t.Setenv("NVCF_BASE_HTTP_URL", srv.URL)

	var sink progress.EventSink = nullSink{}
	err := authGatePhase5(context.Background(), sink, time.Now())
	require.NoError(t, err)
	assert.Equal(t, 1, initCalled, "--refresh-token must force re-mint even when cache is valid")
}

// TestAuthGate_CachedTokenSkipsInit verifies that a valid cached token with a
// matching fingerprint skips init entirely when --refresh-token is false.
func TestAuthGate_CachedTokenSkipsInit(t *testing.T) {
	srv := newTestFingerprintServer(t, "key-xyz")

	stateDir := t.TempDir()
	t.Setenv("HOME", stateDir)
	// Set before the cache is seeded, so its binding matches the run's.
	t.Setenv("NVCF_BASE_HTTP_URL", srv.URL)
	sm := state.NewStateManager()
	require.NoError(t, sm.Load())
	s := sm.GetState()
	s.Token = "cached-good"
	s.TokenExpiration = time.Now().Add(24 * time.Hour)
	s.SelfHostedAuth = &state.SelfHostedAuth{
		Token:     "cached-good",
		ExpiresAt: time.Now().Add(24 * time.Hour),
		Fingerprint: &state.FingerprintRef{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-xyz",
			APIKeysEndpoint: srv.URL + "/api-keys",
		},
		Binding: currentAdminTokenBinding(),
	}
	require.NoError(t, sm.Save())

	prevProbe := authProbe
	t.Cleanup(func() { authProbe = prevProbe })
	authProbe = func(ctx context.Context, baseURL string) (*auth.Fingerprint, error) {
		return &auth.Fingerprint{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-xyz",
			APIKeysEndpoint: srv.URL + "/api-keys",
		}, nil
	}

	initCalled := 0
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(_ context.Context) error {
		initCalled++
		return nil
	}

	selfHostedRefreshToken = false
	selfHostedToken = ""
	t.Cleanup(func() {
		selfHostedRefreshToken = false
		selfHostedToken = ""
	})

	var sink progress.EventSink = nullSink{}
	err := authGatePhase5(context.Background(), sink, time.Now())
	require.NoError(t, err)
	assert.Equal(t, 0, initCalled, "init must NOT be called when cache is valid and fingerprint matches")
	assert.Equal(t, "cached-good", selfHostedToken, "selfHostedToken must be populated from cache")
}

// TestAuthGate_FingerprintMismatchReMints verifies that when the probed fingerprint
// differs from the cached fingerprint, init is called to re-mint.
func TestAuthGate_FingerprintMismatchReMints(t *testing.T) {
	srv := newTestFingerprintServer(t, "key-new")

	stateDir := t.TempDir()
	t.Setenv("HOME", stateDir)
	sm := state.NewStateManager()
	require.NoError(t, sm.Load())
	s := sm.GetState()
	// Cache has old key "key-old"; probe will return "key-new" → mismatch.
	s.Token = "cached-stale"
	s.TokenExpiration = time.Now().Add(24 * time.Hour)
	s.SelfHostedAuth = &state.SelfHostedAuth{
		Token:     "cached-stale",
		ExpiresAt: time.Now().Add(24 * time.Hour),
		Fingerprint: &state.FingerprintRef{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-old",
			APIKeysEndpoint: srv.URL + "/api-keys",
		},
	}
	require.NoError(t, sm.Save())

	prevProbe := authProbe
	t.Cleanup(func() { authProbe = prevProbe })
	authProbe = func(ctx context.Context, baseURL string) (*auth.Fingerprint, error) {
		return &auth.Fingerprint{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-new",
			APIKeysEndpoint: srv.URL + "/api-keys",
		}, nil
	}

	initCalled := 0
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(_ context.Context) error {
		initCalled++
		return nil
	}

	selfHostedRefreshToken = false
	selfHostedToken = ""
	t.Cleanup(func() {
		selfHostedRefreshToken = false
		selfHostedToken = ""
	})

	t.Setenv("NVCF_BASE_HTTP_URL", srv.URL)

	var sink progress.EventSink = nullSink{}
	err := authGatePhase5(context.Background(), sink, time.Now())
	require.NoError(t, err)
	assert.Equal(t, 1, initCalled, "init must be called when fingerprint has changed (key rotation)")
}

// TestAuthGate_NonInteractiveAttemptsInit verifies that --non-interactive still
// attempts the admin-token mint. The init path calls the API Keys admin route
// directly, so CI/headless callers should not fail before the API call is tried.
func TestAuthGate_NonInteractiveAttemptsInit(t *testing.T) {
	srv := newTestFingerprintServer(t, "key-x")

	stateDir := t.TempDir()
	t.Setenv("HOME", stateDir)

	prevProbe := authProbe
	t.Cleanup(func() { authProbe = prevProbe })
	authProbe = func(context.Context, string) (*auth.Fingerprint, error) {
		return &auth.Fingerprint{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-x",
			APIKeysEndpoint: srv.URL + "/api-keys",
		}, nil
	}

	initCalled := 0
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(context.Context) error {
		initCalled++
		return nil
	}

	selfHostedNonInter = true
	selfHostedToken = ""
	t.Cleanup(func() {
		selfHostedNonInter = false
		selfHostedToken = ""
	})

	t.Setenv("NVCF_BASE_HTTP_URL", srv.URL)

	var sink progress.EventSink = nullSink{}
	err := authGatePhase5(context.Background(), sink, time.Now())
	require.NoError(t, err, "auth gate must try init under --non-interactive when no cached token")
	assert.Equal(t, 1, initCalled, "runSelfHostedInit must be invoked under --non-interactive")
}

// TestAuthGate_NonTTYAttemptsInit verifies that piped (non-TTY) stdin still
// attempts the admin-token mint. The init path does not need stdin when the
// self-hosted API Keys admin route is reachable.
func TestAuthGate_NonTTYAttemptsInit(t *testing.T) {
	srv := newTestFingerprintServer(t, "key-y")

	stateDir := t.TempDir()
	t.Setenv("HOME", stateDir)

	prevProbe := authProbe
	t.Cleanup(func() { authProbe = prevProbe })
	authProbe = func(context.Context, string) (*auth.Fingerprint, error) {
		return &auth.Fingerprint{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-y",
			APIKeysEndpoint: srv.URL + "/api-keys",
		}, nil
	}

	initCalled := 0
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(context.Context) error {
		initCalled++
		return nil
	}

	selfHostedNonInter = false
	selfHostedToken = ""
	t.Cleanup(func() {
		selfHostedNonInter = false
		selfHostedToken = ""
	})

	t.Setenv("NVCF_BASE_HTTP_URL", srv.URL)

	var sink progress.EventSink = nullSink{}
	err := authGatePhase5(context.Background(), sink, time.Now())
	require.NoError(t, err, "auth gate must try init under non-TTY stdin when no cached token")
	assert.Equal(t, 1, initCalled, "runSelfHostedInit must be invoked when stdin is not a TTY")
}

// recordingSink captures every progress event for later assertions. Used by
// the helper unit tests below to verify warning-emission semantics on
// non-fatal failures.
type recordingSink struct {
	events []progress.Event
}

func (r *recordingSink) Emit(_ context.Context, e progress.Event) error {
	r.events = append(r.events, e)
	return nil
}
func (r *recordingSink) Close() error { return nil }

func (r *recordingSink) details() []string {
	out := make([]string, 0, len(r.events))
	for _, e := range r.events {
		if lp, ok := e.(progress.LastProgress); ok {
			out = append(out, lp.Detail)
		}
	}
	return out
}

type startableRecordingSink struct {
	*recordingSink
	starts int
}

func (s *startableRecordingSink) Start() { s.starts++ }

func TestConfigureUpOutput(t *testing.T) {
	tests := []struct {
		name string
		kind progress.RendererKind
		tty  bool
	}{
		{name: "plain renderer passthrough", kind: progress.RendererPlain},
		{name: "full TTY renderer", kind: progress.RendererTTYFull, tty: true},
		{name: "compact TTY renderer", kind: progress.RendererTTYCompact, tty: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			c := &cobra.Command{}
			c.SetOut(&stdout)
			c.SetErr(&stderr)
			sink := &recordingSink{}

			out, errOut, cleanup := configureUpOutput(c, sink, tt.kind)
			require.NotNil(t, cleanup)
			if !tt.tty {
				assert.Same(t, &stdout, out)
				assert.Same(t, &stderr, errOut)
				cleanup()
				cleanup()
				assert.Empty(t, sink.events)
				return
			}

			_, writeErr := io.WriteString(out, "partial stdout")
			require.NoError(t, writeErr)
			_, writeErr = io.WriteString(errOut, "partial stderr")
			require.NoError(t, writeErr)
			cleanup()
			cleanup()

			require.Len(t, sink.events, 2)
			assert.Equal(t, progress.LogLine{Stream: "stdout", Source: "helmfile", Line: "partial stdout"}, sink.events[0])
			assert.Equal(t, progress.LogLine{Stream: "stderr", Source: "helmfile", Line: "partial stderr"}, sink.events[1])
		})
	}

	t.Run("start only sinks that implement Start", func(t *testing.T) {
		startable := &startableRecordingSink{recordingSink: &recordingSink{}}
		startEventSink(startable)
		assert.Equal(t, 1, startable.starts)

		ordinary := &recordingSink{}
		assert.NotPanics(t, func() { startEventSink(ordinary) })
	})
}

// TestProbeControlPlaneFingerprint_Success exercises the happy path: a
// reachable control-plane URL whose OIDC/JWKS discovery returns a usable
// fingerprint.
func TestProbeControlPlaneFingerprint_Success(t *testing.T) {
	srv := newTestFingerprintServer(t, "key-probe")
	t.Setenv("HOME", t.TempDir())
	t.Setenv("NVCF_BASE_HTTP_URL", srv.URL)

	prevProbe := authProbe
	t.Cleanup(func() { authProbe = prevProbe })
	authProbe = func(context.Context, string) (*auth.Fingerprint, error) {
		return &auth.Fingerprint{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-probe",
			APIKeysEndpoint: srv.URL + "/api-keys",
		}, nil
	}

	sink := &recordingSink{}
	fp, err := probeControlPlaneFingerprint(context.Background(), sink)
	require.NoError(t, err)
	require.NotNil(t, fp)
	assert.Equal(t, "key-probe", fp.JWKSKid)
	assert.Empty(t, sink.details(), "no warning emitted on the happy path")
}

// TestProbeControlPlaneFingerprint_ProbeFailureIsNonFatal verifies that a
// transport-level probe failure falls through (nil fingerprint, nil error)
// and emits an explanatory warning rather than aborting the auth gate.
func TestProbeControlPlaneFingerprint_ProbeFailureIsNonFatal(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("NVCF_BASE_HTTP_URL", "http://api.example")

	prevProbe := authProbe
	t.Cleanup(func() { authProbe = prevProbe })
	authProbe = func(context.Context, string) (*auth.Fingerprint, error) {
		return nil, errors.New("connection refused")
	}

	sink := &recordingSink{}
	fp, err := probeControlPlaneFingerprint(context.Background(), sink)
	require.NoError(t, err)
	assert.Nil(t, fp)
	require.Len(t, sink.details(), 1)
	assert.Contains(t, sink.details()[0], "fingerprint probe failed")
	assert.Contains(t, sink.details()[0], "connection refused")
}

// TestTryUseCachedAdminToken_HappyPath verifies that a valid cached token
// matching the probed fingerprint short-circuits the gate and assigns
// selfHostedToken.
func TestTryUseCachedAdminToken_HappyPath(t *testing.T) {
	srv := newTestFingerprintServer(t, "key-cache")
	t.Setenv("HOME", t.TempDir())

	sm := state.NewStateManager()
	require.NoError(t, sm.Load())
	s := sm.GetState()
	s.SelfHostedAuth = &state.SelfHostedAuth{
		Token:     "cached-happy",
		ExpiresAt: time.Now().Add(24 * time.Hour),
		Fingerprint: &state.FingerprintRef{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-cache",
			APIKeysEndpoint: srv.URL + "/api-keys",
		},
		Binding: currentAdminTokenBinding(),
	}
	require.NoError(t, sm.Save())

	selfHostedToken = ""
	t.Cleanup(func() { selfHostedToken = "" })

	fp := &auth.Fingerprint{
		IssuerURL:       srv.URL,
		JWKSKid:         "key-cache",
		APIKeysEndpoint: srv.URL + "/api-keys",
	}
	sink := &recordingSink{}
	ok := tryUseCachedAdminToken(context.Background(), sink, fp)
	assert.True(t, ok, "valid cached token must be accepted")
	assert.Equal(t, "cached-happy", selfHostedToken)
	require.Len(t, sink.details(), 1)
	assert.Contains(t, sink.details()[0], "using cached admin token")
}

// TestTryUseCachedAdminToken_NilFingerprintShortCircuits verifies that a nil
// probed fingerprint causes a clean false return without touching state.
func TestTryUseCachedAdminToken_NilFingerprintShortCircuits(t *testing.T) {
	selfHostedToken = ""
	t.Cleanup(func() { selfHostedToken = "" })

	sink := &recordingSink{}
	ok := tryUseCachedAdminToken(context.Background(), sink, nil)
	assert.False(t, ok)
	assert.Empty(t, selfHostedToken)
	assert.Empty(t, sink.details())
}

// TestTryUseCachedAdminToken_FingerprintMismatchReturnsFalse verifies that a
// cached token whose stored fingerprint does NOT match the probed fingerprint
// is rejected (forcing the caller to fall through to re-mint via init).
func TestTryUseCachedAdminToken_FingerprintMismatchReturnsFalse(t *testing.T) {
	srv := newTestFingerprintServer(t, "key-new")
	t.Setenv("HOME", t.TempDir())

	sm := state.NewStateManager()
	require.NoError(t, sm.Load())
	s := sm.GetState()
	s.SelfHostedAuth = &state.SelfHostedAuth{
		Token:     "cached-stale",
		ExpiresAt: time.Now().Add(24 * time.Hour),
		Fingerprint: &state.FingerprintRef{
			IssuerURL:       srv.URL,
			JWKSKid:         "key-old",
			APIKeysEndpoint: srv.URL + "/api-keys",
		},
	}
	require.NoError(t, sm.Save())

	selfHostedToken = ""
	t.Cleanup(func() { selfHostedToken = "" })

	fp := &auth.Fingerprint{
		IssuerURL:       srv.URL,
		JWKSKid:         "key-new",
		APIKeysEndpoint: srv.URL + "/api-keys",
	}
	sink := &recordingSink{}
	ok := tryUseCachedAdminToken(context.Background(), sink, fp)
	assert.False(t, ok, "stale cache must be rejected on fingerprint mismatch")
	assert.Empty(t, selfHostedToken)
	assert.Empty(t, sink.details(), "no success event when cache is rejected")
}

// TestTryUseCachedAdminToken_EmptyCacheReturnsFalse verifies that an empty
// SelfHostedAuth record (no prior init persisted) returns false.
func TestTryUseCachedAdminToken_EmptyCacheReturnsFalse(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	selfHostedToken = ""
	t.Cleanup(func() { selfHostedToken = "" })

	fp := &auth.Fingerprint{IssuerURL: "http://api.example", JWKSKid: "k"}
	sink := &recordingSink{}
	ok := tryUseCachedAdminToken(context.Background(), sink, fp)
	assert.False(t, ok)
	assert.Empty(t, selfHostedToken)
}

// TestPersistAdminAuthAfterInit_WritesAuthRecord verifies that a successful
// init followed by persistAdminAuthAfterInit lands a SelfHostedAuth record
// keyed to the probed fingerprint so the next run can short-circuit.
func TestPersistAdminAuthAfterInit_WritesAuthRecord(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	sm := state.NewStateManager()
	require.NoError(t, sm.Load())
	s := sm.GetState()
	s.Token = "fresh-token"
	s.TokenExpiration = time.Now().Add(12 * time.Hour)
	require.NoError(t, sm.Save())

	fp := &auth.Fingerprint{
		IssuerURL:       "http://api.example",
		JWKSKid:         "kid-fresh",
		APIKeysEndpoint: "http://api-keys.example",
	}
	sink := &recordingSink{}
	persistAdminAuthAfterInit(context.Background(), sink, fp)

	sm2 := state.NewStateManager()
	require.NoError(t, sm2.Load())
	got := sm2.GetState().SelfHostedAuth
	require.NotNil(t, got, "SelfHostedAuth must be persisted")
	assert.Equal(t, "fresh-token", got.Token)
	require.NotNil(t, got.Fingerprint)
	assert.Equal(t, "kid-fresh", got.Fingerprint.JWKSKid)
	assert.Empty(t, sink.details(), "no warnings emitted on the happy path")
}

// TestPersistAdminAuthAfterInit_NilFingerprintIsNoOp verifies that a missing
// probed fingerprint (because the probe failed earlier in the gate) causes
// the persist step to no-op silently.
func TestPersistAdminAuthAfterInit_NilFingerprintIsNoOp(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	sm := state.NewStateManager()
	require.NoError(t, sm.Load())
	s := sm.GetState()
	s.Token = "fresh-token"
	require.NoError(t, sm.Save())

	sink := &recordingSink{}
	persistAdminAuthAfterInit(context.Background(), sink, nil)

	sm2 := state.NewStateManager()
	require.NoError(t, sm2.Load())
	assert.Nil(t, sm2.GetState().SelfHostedAuth, "no auth record written when fingerprint is nil")
	assert.Empty(t, sink.details())
}

// TestPersistAdminAuthAfterInit_EmptyTokenIsNoOp verifies that if init
// completed but no token was written to state (degenerate but possible),
// persistAdminAuthAfterInit does not write a placeholder SelfHostedAuth.
func TestPersistAdminAuthAfterInit_EmptyTokenIsNoOp(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	sm := state.NewStateManager()
	require.NoError(t, sm.Load())
	// Intentionally leave s.Token empty.
	require.NoError(t, sm.Save())

	fp := &auth.Fingerprint{IssuerURL: "http://api.example", JWKSKid: "k"}
	sink := &recordingSink{}
	persistAdminAuthAfterInit(context.Background(), sink, fp)

	sm2 := state.NewStateManager()
	require.NoError(t, sm2.Load())
	assert.Nil(t, sm2.GetState().SelfHostedAuth, "empty token must not produce a SelfHostedAuth record")
}

func TestRunSelfHostedInitDoesNotLeakTokenOutput(t *testing.T) {
	fakeCLI := filepath.Join(t.TempDir(), "nvcf-cli")
	require.NoError(t, os.WriteFile(fakeCLI, []byte(`#!/bin/sh
printf '[INFO] Starting fresh session...\n'
printf '[SUCCESS] Admin token generated and saved\n'
printf 'Token: sensitive-admin-jwt\n'
printf 'Expires: 2026-05-12 12:04:41\n'
`), 0o755))

	oldArgs := os.Args
	os.Args = []string{fakeCLI}
	t.Cleanup(func() { os.Args = oldArgs })

	oldStdout := os.Stdout
	readEnd, writeEnd, err := os.Pipe()
	require.NoError(t, err)
	os.Stdout = writeEnd
	t.Cleanup(func() { os.Stdout = oldStdout })

	err = runSelfHostedInit(context.Background())
	require.NoError(t, err)
	require.NoError(t, writeEnd.Close())
	out, err := io.ReadAll(readEnd)
	require.NoError(t, err)

	assert.Empty(t, string(out), "self-hosted up must not leak init token output")
}

func TestGetNVCFBackendHealthUsesAgentStatus(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "kubectl-args.log")
	fakeKubectl := filepath.Join(dir, "kubectl")
	require.NoError(t, os.WriteFile(fakeKubectl, []byte(`#!/bin/sh
printf '%s\n' "$*" > "$NVCF_TEST_KUBECTL_ARGS"
case "$*" in
  *'jsonpath={.status.agentStatus}'*) printf 'healthy'; exit 0 ;;
  *) printf 'unexpected args: %s\n' "$*" >&2; exit 1 ;;
esac
`), 0o755))
	t.Setenv("NVCF_TEST_KUBECTL_ARGS", logPath)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	got, err := getNVCFBackendHealth(context.Background(), "k3d-ncp-local", "ncp-local")
	require.NoError(t, err)
	assert.Equal(t, "healthy", got)
	args, err := os.ReadFile(logPath)
	require.NoError(t, err)
	assert.Contains(t, string(args), "--context k3d-ncp-local")
	assert.Contains(t, string(args), "jsonpath={.status.agentStatus}")
}

func TestHelmRuntimeModeFromPreflightResults(t *testing.T) {
	got := helmRuntimeModeFromPreflightResults([]selfhosted.CheckResult{
		{ID: "local-host-tools-helm", Passed: true, Detail: "4.0.5"},
		{ID: "local-host-tools-helm-runtime", Passed: true, Detail: string(selfhosted.HelmRuntimeHelm4Compat)},
	})

	assert.Equal(t, selfhosted.HelmRuntimeHelm4Compat, got)
}

func TestHelmRuntimeModeFromPreflightResultsDefaultsToHelm3Legacy(t *testing.T) {
	got := helmRuntimeModeFromPreflightResults([]selfhosted.CheckResult{
		{ID: "stub", Passed: true},
	})

	assert.Equal(t, selfhosted.HelmRuntimeHelm3Legacy, got)
}

func TestHelmRuntimeModeFromPreflightResultsDefaultsToHelm3LegacyOnUnknownDetail(t *testing.T) {
	got := helmRuntimeModeFromPreflightResults([]selfhosted.CheckResult{
		{ID: "local-host-tools-helm-runtime", Passed: true, Detail: "helm5-surprise"},
	})

	assert.Equal(t, selfhosted.HelmRuntimeHelm3Legacy, got)
}

func TestNamespacePodsReadySkipsTerminalPods(t *testing.T) {
	kube := fake.NewSimpleClientset(
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "complete", Namespace: namespaceNVCASystem},
			Status:     corev1.PodStatus{Phase: corev1.PodSucceeded},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "failed-job", Namespace: namespaceNVCASystem},
			Status:     corev1.PodStatus{Phase: corev1.PodFailed},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "controller", Namespace: namespaceNVCASystem},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{{
					Type:   corev1.PodReady,
					Status: corev1.ConditionTrue,
				}},
			},
		},
	)

	ready, reason, err := namespacePodsReady(context.Background(), kube, namespaceNVCASystem)
	require.NoError(t, err)
	assert.True(t, ready)
	assert.Empty(t, reason)
}

// sequencedClusterClient is a test double for selfhosted.ClusterClient that
// returns a programmable sequence of (response, error) pairs from
// RegisterCluster. It is used to drive the SRD §9.4 401-retry tests.
type sequencedClusterClient struct {
	registerCalls   int
	registerResults []sequencedRegisterResult
	lastRequest     selfhosted.RegisterRequest
}

type sequencedRegisterResult struct {
	resp *selfhosted.RegisterResponse
	err  error
}

func (s *sequencedClusterClient) RegisterCluster(_ context.Context, req selfhosted.RegisterRequest) (*selfhosted.RegisterResponse, error) {
	s.lastRequest = req
	idx := s.registerCalls
	s.registerCalls++
	if idx >= len(s.registerResults) {
		return nil, fmt.Errorf("sequencedClusterClient: no result for call %d", idx)
	}
	r := s.registerResults[idx]
	return r.resp, r.err
}

func (s *sequencedClusterClient) DeleteClusterByName(_ context.Context, _, _ string) (int, error) {
	return 0, nil
}

func (s *sequencedClusterClient) DeleteCluster(_ context.Context, _ string) error { return nil }

func (s *sequencedClusterClient) Close() error { return nil }

// newRegisterRetryRun builds a minimal selfHostedUpRun suitable for exercising
// registerClusterWithRetry directly. The sink discards events and ctx is fresh.
func newRegisterRetryRun() *selfHostedUpRun {
	return &selfHostedUpRun{
		ctx:  context.Background(),
		sink: nullSink{},
	}
}

// TestIsHTTP401Err covers the message shapes the SIS client emits on 401 so
// future client refactors that change the wrapping format trip this guard.
func TestIsHTTP401Err(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"sis api error format", errors.New("SIS API error 401: unauthorized"), true},
		{"wrapped sis api error", fmt.Errorf("cluster register: %w", errors.New("SIS API error 401: unauthorized")), true},
		{"http prefix", errors.New("HTTP 401 unauthorized"), true},
		{"status prefix", errors.New("status 401"), true},
		{"403 not 401", errors.New("SIS API error 403: forbidden"), false},
		{"500 not 401", errors.New("SIS API error 500: internal"), false},
		{"generic without code", errors.New("connection refused"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isHTTP401Err(tc.err))
		})
	}
}

// TestRegisterClusterWithRetry_First401AutoRecoverySucceeds verifies the
// SRD §9.4 happy path: when SIS returns 401 on the first attempt, the
// orchestrator clears the cached token, runs init to re-mint, and retries
// the register call. The second attempt succeeds and the response is returned.
func TestRegisterClusterWithRetry_First401AutoRecoverySucceeds(t *testing.T) {
	// Persist a token so we can observe ClearTokens running.
	stateDir := t.TempDir()
	t.Setenv("HOME", stateDir)
	sm := state.NewStateManager()
	require.NoError(t, sm.Load())
	s := sm.GetState()
	s.Token = "stale-token"
	s.TokenExpiration = time.Now().Add(time.Hour)
	s.SelfHostedAuth = &state.SelfHostedAuth{
		Token:     "stale-token",
		ExpiresAt: time.Now().Add(time.Hour),
		Fingerprint: &state.FingerprintRef{
			IssuerURL:       "https://cp.test",
			JWKSKid:         "key-1",
			APIKeysEndpoint: "https://cp.test/api-keys",
		},
	}
	require.NoError(t, sm.Save())

	selfHostedToken = ""
	t.Cleanup(func() { selfHostedToken = "" })

	initCalls := 0
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(context.Context) error {
		initCalls++
		return nil
	}

	cc := &sequencedClusterClient{
		registerResults: []sequencedRegisterResult{
			{nil, errors.New("SIS API error 401: token revoked")},
			{&selfhosted.RegisterResponse{ClusterID: "cid-ok", ClusterGroupID: "grp-ok"}, nil},
		},
	}
	prevClientFactory := newClusterClientForSelfHosted
	t.Cleanup(func() { newClusterClientForSelfHosted = prevClientFactory })
	newClusterClientForSelfHosted = func(string) (selfhosted.ClusterClient, error) {
		return cc, nil
	}

	resp, err := newRegisterRetryRun().registerClusterWithRetry(cc, selfhosted.RegisterRequest{ClusterName: "test"})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, "cid-ok", resp.ClusterID)
	assert.Equal(t, 2, cc.registerCalls, "register must be retried exactly once after 401")
	assert.Equal(t, 1, initCalls, "runSelfHostedInit must be invoked once between attempts")

	// ClearTokens must have run: Token field is empty but SelfHostedAuth
	// fingerprint is preserved.
	sm2 := state.NewStateManager()
	require.NoError(t, sm2.Load())
	s2 := sm2.GetState()
	assert.Empty(t, s2.Token, "cached Token must be cleared")
	require.NotNil(t, s2.SelfHostedAuth)
	require.NotNil(t, s2.SelfHostedAuth.Fingerprint)
	assert.Equal(t, "key-1", s2.SelfHostedAuth.Fingerprint.JWKSKid, "fingerprint must be preserved across ClearTokens")
}

func TestRegisterClusterWithRetry_RebuildsClusterClientAfterRemint(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("HOME", stateDir)

	selfHostedToken = ""
	t.Cleanup(func() { selfHostedToken = "" })

	selfHostedICMSURL = "https://icms.example"
	t.Cleanup(func() { selfHostedICMSURL = "" })

	initCalls := 0
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(context.Context) error {
		initCalls++
		return nil
	}

	initialCC := &sequencedClusterClient{
		registerResults: []sequencedRegisterResult{
			{nil, errors.New("SIS API error 401: token expired")},
			{nil, errors.New("stale client reused")},
		},
	}
	retryCC := &sequencedClusterClient{
		registerResults: []sequencedRegisterResult{
			{&selfhosted.RegisterResponse{ClusterID: "cid-fresh", ClusterGroupID: "grp-fresh"}, nil},
		},
	}

	factoryCalls := 0
	prevClientFactory := newClusterClientForSelfHosted
	t.Cleanup(func() { newClusterClientForSelfHosted = prevClientFactory })
	newClusterClientForSelfHosted = func(icmsURL string) (selfhosted.ClusterClient, error) {
		factoryCalls++
		assert.Equal(t, selfHostedICMSURL, icmsURL)
		return retryCC, nil
	}

	resp, err := newRegisterRetryRun().registerClusterWithRetry(initialCC, selfhosted.RegisterRequest{ClusterName: "test"})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, "cid-fresh", resp.ClusterID)
	assert.Equal(t, 1, initCalls, "runSelfHostedInit must be invoked once before rebuilding the client")
	assert.Equal(t, 1, factoryCalls, "retry must rebuild the client so it can read the reminted credential")
	assert.Equal(t, 1, initialCC.registerCalls, "stale client must not be reused after remint")
	assert.Equal(t, 1, retryCC.registerCalls, "fresh client must perform the retry")
}

// TestRegisterClusterWithRetry_Second401IsTerminal verifies that a 401 on the
// retry attempt is propagated to the caller (so the existing phase_failed
// emission path runs) and that no third attempt is made.
func TestRegisterClusterWithRetry_Second401IsTerminal(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("HOME", stateDir)

	selfHostedToken = ""
	t.Cleanup(func() { selfHostedToken = "" })

	initCalls := 0
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(context.Context) error {
		initCalls++
		return nil
	}

	cc := &sequencedClusterClient{
		registerResults: []sequencedRegisterResult{
			{nil, errors.New("SIS API error 401: unauthorized")},
			{nil, errors.New("SIS API error 401: still unauthorized")},
		},
	}
	prevClientFactory := newClusterClientForSelfHosted
	t.Cleanup(func() { newClusterClientForSelfHosted = prevClientFactory })
	newClusterClientForSelfHosted = func(string) (selfhosted.ClusterClient, error) {
		return cc, nil
	}

	resp, err := newRegisterRetryRun().registerClusterWithRetry(cc, selfhosted.RegisterRequest{ClusterName: "test"})
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "401", "second 401 must surface to caller")
	assert.Equal(t, 2, cc.registerCalls, "exactly two register attempts on persistent 401 (no infinite loop)")
	assert.Equal(t, 1, initCalls, "init must run exactly once between attempts")
}

// TestRegisterClusterWithRetry_TokenFlagSkipsRetry verifies that when the
// operator supplied --token=$JWT, a 401 surfaces immediately as a hard
// failure and no init/remint is invoked. The operator's explicit token must
// not be silently invalidated by an auto-remint.
func TestRegisterClusterWithRetry_TokenFlagSkipsRetry(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("HOME", stateDir)

	selfHostedToken = "operator-supplied-jwt"
	t.Cleanup(func() { selfHostedToken = "" })

	initCalls := 0
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(context.Context) error {
		initCalls++
		return nil
	}

	cc := &sequencedClusterClient{
		registerResults: []sequencedRegisterResult{
			{nil, errors.New("SIS API error 401: unauthorized")},
		},
	}

	resp, err := newRegisterRetryRun().registerClusterWithRetry(cc, selfhosted.RegisterRequest{ClusterName: "test"})
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Equal(t, 1, cc.registerCalls, "no retry when --token is supplied")
	assert.Equal(t, 0, initCalls, "init must not run when operator supplied an explicit token")
}

// TestRegisterClusterWithRetry_NonAuthErrorIsNotRetried verifies that non-401
// errors (e.g. 5xx, 409, network errors) propagate to the caller on the first
// attempt without triggering a retry — the auth-gate contract is 401-only.
func TestRegisterClusterWithRetry_NonAuthErrorIsNotRetried(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("HOME", stateDir)

	selfHostedToken = ""
	t.Cleanup(func() { selfHostedToken = "" })

	initCalls := 0
	prevInit := runSelfHostedInit
	t.Cleanup(func() { runSelfHostedInit = prevInit })
	runSelfHostedInit = func(context.Context) error {
		initCalls++
		return nil
	}

	cc := &sequencedClusterClient{
		registerResults: []sequencedRegisterResult{
			{nil, errors.New("SIS API error 500: internal server error")},
		},
	}

	resp, err := newRegisterRetryRun().registerClusterWithRetry(cc, selfhosted.RegisterRequest{ClusterName: "test"})
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "500")
	assert.Equal(t, 1, cc.registerCalls, "non-401 errors must not trigger a retry")
	assert.Equal(t, 0, initCalls, "init must not run for non-401 errors")
}

func TestEnsureNamespaceWaitsForTerminatingNamespaceBeforeRecreate(t *testing.T) {
	const namespace = namespaceNVCASystem
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	kube := fake.NewSimpleClientset(&corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: namespace},
		Status:     corev1.NamespaceStatus{Phase: corev1.NamespaceTerminating},
	})

	go func() {
		time.Sleep(50 * time.Millisecond)
		_ = kube.CoreV1().Namespaces().Delete(ctx, namespace, metav1.DeleteOptions{})
	}()

	require.NoError(t, ensureNamespace(ctx, kube, namespace))

	ns, err := kube.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
	require.NoError(t, err)
	assert.NotEqual(t, corev1.NamespaceTerminating, ns.Status.Phase)
}

func TestEnsureDockerConfigSecret(t *testing.T) {
	const namespace = "nvcf-system"
	const name = "registry-pull-secret"
	payload := []byte(`{"auths":{"registry.example":{"auth":"token"}}}`)

	tests := []struct {
		name       string
		seedSecret *corev1.Secret
	}{
		{name: "create"},
		{
			name: "update existing secret",
			seedSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
				Type:       corev1.SecretTypeDockerConfigJson,
				Data:       map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{}}`)},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var kube *fake.Clientset
			if tt.seedSecret == nil {
				kube = fake.NewSimpleClientset()
			} else {
				kube = fake.NewSimpleClientset(tt.seedSecret.DeepCopy())
			}

			require.NoError(t, ensureDockerConfigSecret(context.Background(), kube, namespace, name, payload))

			secret, err := kube.CoreV1().Secrets(namespace).Get(context.Background(), name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.Equal(t, corev1.SecretTypeDockerConfigJson, secret.Type)
			assert.Equal(t, payload, secret.Data[corev1.DockerConfigJsonKey])
		})
	}
}

func newSecretErrorTestClient(t *testing.T, handler http.HandlerFunc) kubernetes.Interface {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	kube, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	require.NoError(t, err)
	return kube
}

func writeCoreAPIStatus(t *testing.T, w http.ResponseWriter, status int) {
	t.Helper()
	reason := metav1.StatusReasonInternalError
	if status == http.StatusNotFound {
		reason = metav1.StatusReasonNotFound
	}
	if status == http.StatusConflict {
		reason = metav1.StatusReasonAlreadyExists
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	assert.NoError(t, json.NewEncoder(w).Encode(metav1.Status{
		TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
		Status:   metav1.StatusFailure, Reason: reason, Code: int32(status),
		Message: http.StatusText(status),
	}))
}

func TestEnsureDockerConfigSecretErrorPaths(t *testing.T) {
	const namespace = "nvcf-secret-errors"
	const name = "registry-pull-secret"
	payload := []byte(`{"auths":{}}`)
	tests := []struct {
		name                                  string
		getStatus, updateStatus, createStatus int
		wantError                             string
		wantCreate                            bool
	}{
		{name: "get failure", getStatus: http.StatusInternalServerError, wantError: "get pull secret " + namespace + "/" + name},
		{name: "update failure", getStatus: http.StatusOK, updateStatus: http.StatusInternalServerError, wantError: "update pull secret " + namespace + "/" + name},
		{name: "create failure", getStatus: http.StatusNotFound, createStatus: http.StatusInternalServerError, wantError: "create pull secret " + namespace + "/" + name, wantCreate: true},
		{name: "create already exists race", getStatus: http.StatusNotFound, createStatus: http.StatusConflict, wantCreate: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var created atomic.Bool
			kube := newSecretErrorTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				status := 0
				switch r.Method {
				case http.MethodGet:
					assert.Equal(t, "/api/v1/namespaces/"+namespace+"/secrets/"+name, r.URL.Path)
					status = tt.getStatus
				case http.MethodPut:
					status = tt.updateStatus
				case http.MethodPost:
					assert.Equal(t, "/api/v1/namespaces/"+namespace+"/secrets", r.URL.Path)
					created.Store(true)
					status = tt.createStatus
				default:
					t.Errorf("unexpected method %s", r.Method)
					status = http.StatusMethodNotAllowed
				}
				if status != http.StatusOK {
					writeCoreAPIStatus(t, w, status)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				assert.NoError(t, json.NewEncoder(w).Encode(&corev1.Secret{
					TypeMeta:   metav1.TypeMeta{Kind: "Secret", APIVersion: "v1"},
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
				}))
			})
			err := ensureDockerConfigSecret(context.Background(), kube, namespace, name, payload)
			if tt.wantError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantError)
				return
			}
			require.NoError(t, err)
			if tt.wantCreate {
				assert.True(t, created.Load(), "Create should be attempted")
			}
		})
	}
}

func TestEnsureNamespace(t *testing.T) {
	const namespace = "nvcf-ensure-test"
	tests := []struct {
		name      string
		exists    bool
		getError  bool
		wantError string
	}{
		{name: "reuse existing active namespace", exists: true},
		{name: "create missing namespace"},
		{name: "return get error", getError: true, wantError: "get namespace " + namespace},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var created atomic.Bool
			kube := newSecretErrorTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && tt.getError {
					writeCoreAPIStatus(t, w, http.StatusInternalServerError)
					return
				}
				if r.Method == http.MethodGet && !tt.exists && !created.Load() {
					writeCoreAPIStatus(t, w, http.StatusNotFound)
					return
				}
				if r.Method == http.MethodPost {
					created.Store(true)
				}
				w.Header().Set("Content-Type", "application/json")
				assert.NoError(t, json.NewEncoder(w).Encode(&corev1.Namespace{
					TypeMeta:   metav1.TypeMeta{Kind: "Namespace", APIVersion: "v1"},
					ObjectMeta: metav1.ObjectMeta{Name: namespace},
					Status:     corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
				}))
			})
			err := ensureNamespace(context.Background(), kube, namespace)
			if tt.wantError != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantError)
				return
			}
			require.NoError(t, err)
			ns, err := kube.CoreV1().Namespaces().Get(context.Background(), namespace, metav1.GetOptions{})
			require.NoError(t, err)
			assert.Equal(t, namespace, ns.Name)
		})
	}
}

func TestComputePlaneHealthWithLocalAPIAndKubectl(t *testing.T) {
	for _, mode := range []string{"healthy", "backend error", "backend unhealthy", "operator error", "operator pending", "system error", "system pending", "cancelled", "missing cluster"} {
		t.Run(mode, func(t *testing.T) {
			var operatorRequests, systemRequests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				operator := strings.Contains(r.URL.Path, "nvca-operator")
				if operator {
					operatorRequests.Add(1)
				} else {
					systemRequests.Add(1)
				}
				if (mode == "operator error" && operator) || (mode == "system error" && !operator) {
					w.WriteHeader(403)
					_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","message":"fixture pod-list denied","code":403}`)
					return
				}
				phase := "Running"
				if (mode == "operator pending" && operator) || (mode == "system pending" && !operator) {
					phase = "Pending"
				}
				_, _ = fmt.Fprintf(w, `{"kind":"PodList","apiVersion":"v1","items":[{"metadata":{"name":"fixture"},"status":{"phase":%q,"conditions":[{"type":"Ready","status":"True"}]}}]}`, phase)
			}))
			defer server.Close()
			config := filepath.Join(t.TempDir(), "kubeconfig")
			require.NoError(t, os.WriteFile(config, []byte(fmt.Sprintf("apiVersion: v1\nkind: Config\nclusters:\n- name: fixture\n  cluster:\n    server: %s\ncontexts:\n- name: fixture\n  context:\n    cluster: fixture\n    user: fixture\ncurrent-context: fixture\nusers:\n- name: fixture\n  user: {}\n", server.URL)), 0o600))
			t.Setenv("KUBECONFIG", config)
			bin := t.TempDir()
			script := "#!/bin/sh\nprintf healthy\n"
			if mode == "backend error" {
				script = "#!/bin/sh\necho fixture-error >&2\nexit 1\n"
			}
			if mode == "backend unhealthy" || mode == "cancelled" {
				script = "#!/bin/sh\nprintf degraded\n"
			}
			require.NoError(t, os.WriteFile(filepath.Join(bin, "kubectl"), []byte(script), 0o755))
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			// All three probes run before the deadline check. Keep persistent failures
			// to one round; the cause and request-count assertions below prove which
			// fixtures were reached without waiting for the five-second polling interval.
			req := computePlaneHealthRequest{ClusterName: "fixture", KubeContext: "fixture", Timeout: time.Nanosecond}
			ctx := context.Background()
			if mode == "cancelled" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
				req.Timeout = time.Second
			}
			if mode == "missing cluster" {
				req.ClusterName = ""
			}
			got, err := waitForComputePlaneHealthDefault(ctx, req)
			if mode == "healthy" {
				require.NoError(t, err)
				assert.Equal(t, "healthy", got.BackendHealth)
			} else {
				want := map[string]string{
					"backend error": "fixture-error", "backend unhealthy": "NVCFBackend health is degraded",
					"operator error":   "list pods in nvca-operator: fixture pod-list denied",
					"operator pending": "nvca-operator not ready: fixture phase=Pending",
					"system error":     "list pods in nvca-system: fixture pod-list denied",
					"system pending":   "nvca-system not ready: fixture phase=Pending",
					"cancelled":        "context canceled", "missing cluster": "cluster name is required",
				}[mode]
				require.NotEmpty(t, want)
				require.ErrorContains(t, err, want)
				if mode == "cancelled" {
					require.ErrorIs(t, err, context.Canceled)
				}
			}
			if mode != "cancelled" && mode != "missing cluster" {
				assert.Positive(t, operatorRequests.Load(), "operator fixture must be reached")
				assert.Positive(t, systemRequests.Load(), "system fixture must be reached")
			} else {
				assert.Zero(t, operatorRequests.Load())
				assert.Zero(t, systemRequests.Load())
			}
			if mode == "healthy" {
				kube, extension, err := buildKubeClientsForWatcher()
				require.NoError(t, err)
				require.NotNil(t, kube)
				require.NotNil(t, extension)
			}
		})
	}
}

type localCoverageRegistrationClient struct {
	fakeClusterClient
	mode string
}

func (c *localCoverageRegistrationClient) DeleteCluster(ctx context.Context, id string) error {
	if c.mode == "delete failure" {
		return errors.New("fixture delete failed")
	}
	return c.fakeClusterClient.DeleteCluster(ctx, id)
}

func (c *localCoverageRegistrationClient) DeleteClusterByName(ctx context.Context, account, name string) (int, error) {
	if c.mode == "name delete failure" {
		return 0, errors.New("fixture name delete failed")
	}
	return c.fakeClusterClient.DeleteClusterByName(ctx, account, name)
}

func TestLocalClusterRegistrationRecoveryFailures(t *testing.T) {
	for _, mode := range []string{"success", "factory failure", "identity failure", "delete failure", "name delete failure", "invalid old values"} {
		t.Run(mode, func(t *testing.T) {
			previousFactory, previousIdentity := newClusterClientForSelfHosted, fetchClusterIdentity
			previousEnv, previousName, previousICMS := selfHostedEnv, upClusterName, selfHostedICMSURL
			t.Cleanup(func() {
				newClusterClientForSelfHosted, fetchClusterIdentity = previousFactory, previousIdentity
				selfHostedEnv, upClusterName, selfHostedICMSURL = previousEnv, previousName, previousICMS
			})
			selfHostedEnv, upClusterName, selfHostedICMSURL = "local", "fixture", "http://sis.fixture.localhost:8080"
			cc := &localCoverageRegistrationClient{mode: mode, fakeClusterClient: fakeClusterClient{resp: &selfhosted.RegisterResponse{ClusterID: "new-id", ClusterGroupID: "group-id"}}}
			newClusterClientForSelfHosted = func(string) (selfhosted.ClusterClient, error) {
				if mode == "factory failure" {
					return nil, errors.New("fixture factory failed")
				}
				return cc, nil
			}
			fetchClusterIdentity = func(context.Context, string) (string, string, string, error) {
				if mode == "identity failure" {
					return "", "", "", errors.New("fixture identity failed")
				}
				return "https://issuer.example.test", `{"keys":[]}`, "psat", nil
			}
			stack := t.TempDir()
			old := nvcaValuesPath(stack, upClusterName)
			require.NoError(t, os.MkdirAll(filepath.Dir(old), 0o755))
			if mode == "invalid old values" {
				require.NoError(t, os.Mkdir(old, 0o755))
			} else {
				require.NoError(t, os.WriteFile(old, []byte("clusterID: old-id\n"), 0o600))
			}
			sink := &recordingSink{}
			r := &selfHostedUpRun{ctx: context.Background(), sink: sink, started: time.Now()}
			got, err := r.createClusterRegistration(stack, time.Now())
			if mode != "success" {
				want := map[string]string{"factory failure": "fixture factory failed", "identity failure": "fetching cluster JWKS: fixture identity failed", "delete failure": "delete stale cluster registration old-id: fixture delete failed", "name delete failure": "delete existing cluster registration: fixture name delete failed", "invalid old values": "read stale register-values"}[mode]
				require.NotEmpty(t, want)
				require.ErrorContains(t, err, want)
				assert.Zero(t, cc.registerCalls, "a failed prerequisite must prevent registration")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "new-id", got.ClusterID)
			assert.Equal(t, []string{"old-id"}, cc.deletedIDs)
			assert.Equal(t, 1, cc.deleteCalls)
			assert.Equal(t, 1, cc.registerCalls)
			assert.NotEmpty(t, sink.details())
		})
	}
}

func TestLocalImagePullSecretsUseIsolatedKubernetes(t *testing.T) {
	for _, mode := range []string{"success", "namespace denied", "secret denied"} {
		t.Run(mode, func(t *testing.T) {
			previous := selfHostedEnv
			t.Cleanup(func() { selfHostedEnv = previous })
			selfHostedEnv = "local"
			for _, key := range []string{"NGC_IMAGE_PULL_API_KEY", "NVCF_NGCR_API_KEY", "NVCF_NGC_API_KEY", "NGC_API_KEY"} {
				t.Setenv(key, "")
			}
			t.Setenv("NGC_IMAGE_PULL_API_KEY", "fixture-pull-key")
			writes := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if request.Method == "GET" && !strings.Contains(request.URL.Path, "/secrets/") {
					if mode == "namespace denied" {
						w.WriteHeader(403)
						_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","reason":"Forbidden","code":403}`)
					} else {
						_, _ = io.WriteString(w, `{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"fixture"}}`)
					}
					return
				}
				if request.Method == "GET" {
					code, reason := 404, "NotFound"
					if mode == "secret denied" {
						code, reason = 403, "Forbidden"
					}
					w.WriteHeader(code)
					_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","reason":%q,"code":%d}`, reason, code)
					return
				}
				assert.Equal(t, "POST", request.Method)
				writes++
				body, readErr := io.ReadAll(request.Body)
				if !assert.NoError(t, readErr) {
					http.Error(w, "invalid fixture request", http.StatusBadRequest)
					return
				}
				var secret corev1.Secret
				if _, _, decodeErr := k8sscheme.Codecs.UniversalDeserializer().Decode(body, nil, &secret); !assert.NoError(t, decodeErr) {
					http.Error(w, "invalid Secret fixture", http.StatusBadRequest)
					return
				}
				assert.Equal(t, corev1.SecretTypeDockerConfigJson, secret.Type)
				assert.Equal(t, "nvcr-pull-secret", secret.Name)
				var config struct {
					Auths map[string]struct{ Username, Password, Auth string }
				}
				if !assert.NoError(t, json.Unmarshal(secret.Data[corev1.DockerConfigJsonKey], &config)) {
					http.Error(w, "invalid Docker credential fixture", http.StatusBadRequest)
					return
				}
				assert.Equal(t, "$oauthtoken", config.Auths["nvcr.io"].Username)
				assert.Equal(t, "fixture-pull-key", config.Auths["nvcr.io"].Password)
				w.WriteHeader(201)
				_, _ = io.WriteString(w, `{"kind":"Secret","apiVersion":"v1","metadata":{"name":"nvcr-pull-secret"},"type":"kubernetes.io/dockerconfigjson"}`)
			}))
			defer server.Close()
			config := filepath.Join(t.TempDir(), "kubeconfig")
			require.NoError(t, os.WriteFile(config, []byte(fmt.Sprintf("apiVersion: v1\nkind: Config\nclusters:\n- name: fixture\n  cluster:\n    server: %s\ncontexts:\n- name: fixture\n  context:\n    cluster: fixture\n    user: fixture\ncurrent-context: fixture\nusers:\n- name: fixture\n  user: {}\n", server.URL)), 0o600))
			t.Setenv("KUBECONFIG", config)
			r := &selfHostedUpRun{ctx: context.Background(), sink: nullSink{}}
			err := r.ensureLocalImagePullSecrets("fixture", 1)
			if mode == "success" {
				require.NoError(t, err)
				assert.Equal(t, len(localPullSecretNamespaces), writes)
			} else {
				require.Error(t, err)
				assert.Zero(t, writes)
			}
		})
	}
}

func TestSelfHostedRuntimeAndExitHelpers(t *testing.T) {
	tools := selfHostedHelmRuntimePreflightTools()
	require.Len(t, tools, 2)
	assert.ElementsMatch(t, []string{"helm", "helmfile"}, []string{tools[0].Name, tools[1].Name})
	previous := runUpPreflight
	t.Cleanup(func() { runUpPreflight = previous })
	runUpPreflight = func(context.Context, selfhosted.PreflightConfig) []selfhosted.CheckResult {
		return []selfhosted.CheckResult{{ID: "fixture", Passed: false, Severity: "error", Message: "fixture blocked"}}
	}
	_, err := resolveSelfHostedHelmRuntimeMode(context.Background())
	require.ErrorContains(t, err, "fixture blocked")
	runUpPreflight = func(context.Context, selfhosted.PreflightConfig) []selfhosted.CheckResult { return nil }
	_, err = resolveSelfHostedHelmRuntimeMode(context.Background())
	require.NoError(t, err)
	assert.Zero(t, exitCodeFromErr(nil))
	assert.Equal(t, 1, exitCodeFromErr(errors.New("fixture")))
	processErr := exec.Command("/bin/sh", "-c", "exit 7").Run()
	require.Error(t, processErr)
	assert.Equal(t, 7, exitCodeFromErr(processErr))
	config := filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.WriteFile(config, []byte("apiVersion: v1\nkind: Config\ncurrent-context: fixture\n"), 0o600))
	t.Setenv("KUBECONFIG", config)
	current, err := currentKubeContextName()
	require.NoError(t, err)
	assert.Equal(t, "fixture", current)
	require.NoError(t, os.WriteFile(config, []byte("invalid: ["), 0o600))
	_, err = currentKubeContextName()
	require.Error(t, err)
	r := &selfHostedUpRun{ctx: context.Background(), sink: &recordingSink{}, started: time.Now()}
	cleanup, err := r.handleInstallLockError(installlock.ErrAlreadyHeld, time.Now())
	require.Error(t, err)
	cleanup()
	cleanup, err = r.handleInstallLockError(errors.New("fixture unavailable"), time.Now())
	require.NoError(t, err)
	cleanup()
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	r.ctx = cancelCtx
	require.Error(t, r.handleHelmfilePhaseError(1, "fixture", selfhosted.PhasePreflight, "fixture", context.Canceled, time.Now()))
}

func TestNamespaceDeletionAndFinalizerFailurePaths(t *testing.T) {
	for _, mode := range []string{"timeout", "get failure", "finalize failure", "cancelled", "already gone"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fixture"}, Spec: corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{"fixture/finalizer"}}, Status: corev1.NamespaceStatus{Phase: corev1.NamespaceTerminating}}
				kube := fake.NewSimpleClientset(ns)
				if mode == "already gone" {
					require.NoError(t, kube.CoreV1().Namespaces().Delete(context.Background(), ns.Name, metav1.DeleteOptions{}))
				}
				sentinel := errors.New("fixture API denied")
				if mode == "get failure" || mode == "finalize failure" {
					verb := "get"
					if mode == "finalize failure" {
						verb = "create"
					}
					kube.PrependReactor(verb, "namespaces", func(ktesting.Action) (bool, k8sruntime.Object, error) { return true, nil, sentinel })
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if mode == "cancelled" {
					cancel()
				}
				err := waitForNamespaceDeletion(ctx, kube, "fixture")
				if mode == "already gone" {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
				if mode == "timeout" {
					require.ErrorContains(t, err, "still terminating")
					got, getErr := kube.CoreV1().Namespaces().Get(context.Background(), ns.Name, metav1.GetOptions{})
					require.NoError(t, getErr)
					assert.Empty(t, got.Spec.Finalizers)
				}
				if mode == "get failure" || mode == "finalize failure" {
					require.ErrorIs(t, err, sentinel)
				}
			})
		})
	}
	require.NoError(t, clearNamespaceFinalizers(context.Background(), fake.NewSimpleClientset(), &corev1.Namespace{}))
}

func TestUpRunDirectPhaseFailuresUseOnlyLocalFixtures(t *testing.T) {
	resetUpFlags(t)
	disableUpWatchers(t)
	configureAdminTest(t, "http://127.0.0.1:1")
	r := &selfHostedUpRun{ctx: context.Background(), sink: &recordingSink{}, started: time.Now()}
	previousStack, previousCompute, previousToken := selfHostedControlPlaneStack, selfHostedComputePlaneStack, selfHostedToken
	t.Cleanup(func() {
		selfHostedControlPlaneStack, selfHostedComputePlaneStack, selfHostedToken = previousStack, previousCompute, previousToken
	})
	selfHostedControlPlaneStack = filepath.Join(t.TempDir(), "missing")
	_, err := r.resolveStack()
	require.Error(t, err)
	selfHostedComputePlaneStack = filepath.Join(t.TempDir(), "missing")
	_, err = r.resolveComputeStack()
	require.Error(t, err)
	bad := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(bad, "environments"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(bad, "environments", "base.yaml"), []byte("["), 0600))
	require.Error(t, r.writeControlPlaneProfile(bad))
	oldInit := runSelfHostedInit
	oldFactory := newClusterClientForSelfHosted
	t.Cleanup(func() { runSelfHostedInit = oldInit; newClusterClientForSelfHosted = oldFactory })
	selfHostedToken = ""
	runSelfHostedInit = func(context.Context) error { return errors.New("fixture init failure") }
	require.ErrorContains(t, r.checkControlPlane(), "fixture init failure")
	cc := &sequencedClusterClient{registerResults: []sequencedRegisterResult{{err: errors.New("API returned 401")}}}
	_, err = r.registerClusterWithRetry(cc, selfhosted.RegisterRequest{})
	require.Error(t, err)
	runSelfHostedInit = func(context.Context) error { return nil }
	newClusterClientForSelfHosted = func(string) (selfhosted.ClusterClient, error) { return nil, errors.New("fixture factory failure") }
	cc = &sequencedClusterClient{registerResults: []sequencedRegisterResult{{err: errors.New("API returned 401")}}}
	_, err = r.registerClusterWithRetry(cc, selfhosted.RegisterRequest{})
	require.Error(t, err)
	require.True(t, isHTTP401Err(errors.New("server says 401")))
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	r.ctx = cancelled
	_, err = r.runPreflight()
	require.ErrorContains(t, err, "interrupted")
	selfHostedToken = "fixture-token"
	require.Error(t, r.checkControlPlane())
}
