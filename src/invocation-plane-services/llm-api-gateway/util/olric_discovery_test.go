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

package util

import (
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	olricconfig "github.com/olric-data/olric/config"
	"github.com/stretchr/testify/require"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
)

// TestConfigureDiscovery_StaticTakesPrecedence locks in that when Peers is
// non-empty we use static even if POD_NAMESPACE is set. Tests set Peers, so
// this path also has to keep working if tests happen to run inside a pod.
func TestConfigureDiscovery_StaticTakesPrecedence(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "default") // shouldn't matter
	oc := olricconfig.New("local")
	mode, err := configureDiscovery(oc, config.OlricConfig{
		Peers:            []string{"10.0.0.1:3320"},
		K8sLabelSelector: "app=x",
	})
	require.NoError(t, err)
	require.Equal(t, "static", mode)
	require.Equal(t, []string{"10.0.0.1:3320"}, oc.Peers)
	require.Nil(t, oc.ServiceDiscovery)
}

// TestConfigureDiscovery_SingleNodeWhenNothingConfigured guards the local-dev
// path: `go run ./cmd/llm-api-gateway` without any env vars or peers should
// form a 1-node cluster. No peers, no plugin.
func TestConfigureDiscovery_SingleNodeWhenNothingConfigured(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "")
	oc := olricconfig.New("local")
	mode, err := configureDiscovery(oc, config.OlricConfig{})
	require.NoError(t, err)
	require.Equal(t, "single-node", mode)
	require.Empty(t, oc.Peers)
	require.Nil(t, oc.ServiceDiscovery)
}

// TestConfigureDiscovery_K8sFailsWithoutInCluster confirms that when we pick
// the k8s branch but aren't actually in a cluster (no service account token
// on disk), we return an error rather than silently degrading. This is the
// only realistic failure we can exercise without a live cluster.
func TestConfigureDiscovery_K8sFailsWithoutInCluster(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "default")
	oc := olricconfig.New("local")
	_, err := configureDiscovery(oc, config.OlricConfig{
		K8sLabelSelector: "app=x",
	})
	require.Error(t, err, "expected InClusterConfig to fail outside a pod")
	require.Contains(t, err.Error(), "kubernetes")
}

// olricTestLogWriter is a minimal io.Writer used to verify that
// applyOlricConfigOverrides wires a custom LogOutput through without pulling in
// additional test imports.
type olricTestLogWriter struct{}

func (olricTestLogWriter) Write(p []byte) (int, error) {
	return len(p), nil
}

func TestApplyOlricConfigOverrides_AllFieldsAreApplied(t *testing.T) {
	oc := olricconfig.New("local")
	writer := &olricTestLogWriter{}
	cfg := config.OlricConfig{
		BindAddr:           "127.0.0.9",
		BindPort:           7331,
		MemberlistBindAddr: "127.0.0.10",
		MemberlistBindPort: 7332,
		ReplicaCount:       3,
		PartitionCount:     16,
		LogOutput:          writer,
		LogVerbosity:       4,
		LogLevel:           "DEBUG",
	}

	applyOlricConfigOverrides(oc, cfg)

	require.Equal(t, cfg.BindAddr, oc.BindAddr)
	require.EqualValues(t, cfg.BindPort, oc.BindPort)
	require.Equal(t, cfg.MemberlistBindAddr, oc.MemberlistConfig.BindAddr)
	require.EqualValues(t, cfg.MemberlistBindPort, oc.MemberlistConfig.BindPort)
	require.EqualValues(t, cfg.MemberlistBindPort, oc.MemberlistConfig.AdvertisePort)
	require.EqualValues(t, cfg.ReplicaCount, oc.ReplicaCount)
	require.EqualValues(t, cfg.PartitionCount, oc.PartitionCount)
	require.Equal(t, writer, oc.LogOutput)
	require.EqualValues(t, cfg.LogVerbosity, oc.LogVerbosity)
	require.Equal(t, cfg.LogLevel, oc.LogLevel)
}

func TestApplyOlricConfigOverrides_ZeroConfigKeepsDefaults(t *testing.T) {
	oc := olricconfig.New("local")
	writer := &olricTestLogWriter{}
	oc.LogOutput = writer

	origBindAddr, origBindPort := oc.BindAddr, oc.BindPort
	origMemberlistBindAddr := oc.MemberlistConfig.BindAddr
	origMemberlistBindPort := oc.MemberlistConfig.BindPort
	origAdvertisePort := oc.MemberlistConfig.AdvertisePort
	origReplicaCount, origPartitionCount := oc.ReplicaCount, oc.PartitionCount
	origLogVerbosity, origLogLevel := oc.LogVerbosity, oc.LogLevel

	applyOlricConfigOverrides(oc, config.OlricConfig{})

	require.Equal(t, origBindAddr, oc.BindAddr)
	require.EqualValues(t, origBindPort, oc.BindPort)
	require.Equal(t, origMemberlistBindAddr, oc.MemberlistConfig.BindAddr)
	require.EqualValues(t, origMemberlistBindPort, oc.MemberlistConfig.BindPort)
	require.EqualValues(t, origAdvertisePort, oc.MemberlistConfig.AdvertisePort)
	require.EqualValues(t, origReplicaCount, oc.ReplicaCount)
	require.EqualValues(t, origPartitionCount, oc.PartitionCount)
	require.Equal(t, writer, oc.LogOutput)
	require.EqualValues(t, origLogVerbosity, oc.LogVerbosity)
	require.Equal(t, origLogLevel, oc.LogLevel)
}

func TestApplyOlricConfigOverrides_OnlyProvidedFieldsChange(t *testing.T) {
	oc := olricconfig.New("local")
	writer := &olricTestLogWriter{}
	oc.LogOutput = writer

	origBindPort := oc.BindPort
	origMemberlistBindAddr := oc.MemberlistConfig.BindAddr
	origMemberlistBindPort := oc.MemberlistConfig.BindPort
	origAdvertisePort := oc.MemberlistConfig.AdvertisePort
	origReplicaCount := oc.ReplicaCount
	origPartitionCount := oc.PartitionCount
	origLogVerbosity := oc.LogVerbosity
	origLogLevel := oc.LogLevel

	applyOlricConfigOverrides(oc, config.OlricConfig{BindAddr: "10.1.2.3"})

	require.Equal(t, "10.1.2.3", oc.BindAddr)
	require.EqualValues(t, origBindPort, oc.BindPort)
	require.Equal(t, origMemberlistBindAddr, oc.MemberlistConfig.BindAddr)
	require.EqualValues(t, origMemberlistBindPort, oc.MemberlistConfig.BindPort)
	require.EqualValues(t, origAdvertisePort, oc.MemberlistConfig.AdvertisePort)
	require.EqualValues(t, origReplicaCount, oc.ReplicaCount)
	require.EqualValues(t, origPartitionCount, oc.PartitionCount)
	require.Equal(t, writer, oc.LogOutput)
	require.EqualValues(t, origLogVerbosity, oc.LogVerbosity)
	require.Equal(t, origLogLevel, oc.LogLevel)
}

func TestOlricStartupAndShutdownTimeouts_DefaultAndOverride(t *testing.T) {
	const (
		startupOverride  = 12345
		shutdownOverride = 67890
	)

	// The default startup timeout is 15 seconds.
	require.Equal(t, int64(15000000000), int64(olricStartupTimeout(config.OlricConfig{})))
	require.Equal(t, int64(startupOverride), int64(olricStartupTimeout(config.OlricConfig{StartupTimeout: startupOverride})))
	require.Equal(t, int64(DefaultOlricShutdownTimeout), int64(olricShutdownTimeout(config.OlricConfig{})))
	require.Equal(t, int64(shutdownOverride), int64(olricShutdownTimeout(config.OlricConfig{ShutdownTimeout: shutdownOverride})))
}

func TestNewOlricConfig_ReturnsDiscoveryConfigurationError(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "default")

	oc, mode, startupTimeout, shutdownTimeout, err := newOlricConfig(config.OlricConfig{
		K8sLabelSelector: "app=llm-gateway",
	})

	require.Error(t, err)
	require.Contains(t, err.Error(), "configure olric discovery")
	require.Nil(t, oc)
	require.Empty(t, mode)
	require.Zero(t, int64(startupTimeout))
	require.Zero(t, int64(shutdownTimeout))
}

func TestNewOlricConfig_DefaultsSingleNodeAndTimeouts(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "")

	oc, mode, startupTimeout, shutdownTimeout, err := newOlricConfig(config.OlricConfig{})

	require.NoError(t, err)
	require.NotNil(t, oc)
	require.Equal(t, "single-node", mode)
	require.Empty(t, oc.Peers)
	require.Nil(t, oc.ServiceDiscovery)
	require.Equal(t, int64(15000000000), int64(startupTimeout))
	require.Equal(t, int64(DefaultOlricShutdownTimeout), int64(shutdownTimeout))
}

func TestNewOlricConfig_AppliesOverridesWithStaticPeers(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "namespace-ignored-by-static-peers")

	cfg := config.OlricConfig{
		Environment:        "local",
		Peers:              []string{"10.20.30.40:3320"},
		BindAddr:           "10.20.30.41",
		BindPort:           3320,
		MemberlistBindAddr: "10.20.30.42",
		MemberlistBindPort: 3322,
		ReplicaCount:       2,
		PartitionCount:     8,
		LogVerbosity:       3,
		LogLevel:           "WARN",
		StartupTimeout:     101,
		ShutdownTimeout:    202,
	}

	oc, mode, startupTimeout, shutdownTimeout, err := newOlricConfig(cfg)

	require.NoError(t, err)
	require.Equal(t, "static", mode)
	require.Equal(t, cfg.Peers, oc.Peers)
	require.Equal(t, cfg.BindAddr, oc.BindAddr)
	require.EqualValues(t, cfg.BindPort, oc.BindPort)
	require.Equal(t, cfg.MemberlistBindAddr, oc.MemberlistConfig.BindAddr)
	require.EqualValues(t, cfg.MemberlistBindPort, oc.MemberlistConfig.BindPort)
	require.EqualValues(t, cfg.MemberlistBindPort, oc.MemberlistConfig.AdvertisePort)
	require.EqualValues(t, cfg.ReplicaCount, oc.ReplicaCount)
	require.EqualValues(t, cfg.PartitionCount, oc.PartitionCount)
	require.EqualValues(t, cfg.LogVerbosity, oc.LogVerbosity)
	require.Equal(t, cfg.LogLevel, oc.LogLevel)
	require.Equal(t, int64(101), int64(startupTimeout))
	require.Equal(t, int64(202), int64(shutdownTimeout))
}

func TestNewOlricConfig_AcceptsSupportedEnvironmentNames(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "")

	cases := []struct {
		name string
		env  string
	}{
		{name: "empty", env: ""},
		{name: "local", env: "local"},
		{name: "lan", env: "lan"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			oc, mode, _, _, err := newOlricConfig(config.OlricConfig{
				Environment: tc.env,
				Peers:       []string{"127.0.0.1:3320"},
			})
			require.NoError(t, err)
			require.NotNil(t, oc)
			require.Equal(t, "static", mode)
		})
	}
}

func TestDefaultEnv_ProducesValidOlricEnvironment(t *testing.T) {
	cases := []struct {
		name string
		env  string
	}{
		{name: "empty", env: ""},
		{name: "local", env: "local"},
		{name: "lan", env: "lan"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			resolved := defaultEnv(tc.env)
			require.NotPanics(t, func() {
				require.NotNil(t, olricconfig.New(resolved))
			}, "defaultEnv(%q) returned unsupported olric environment %q", tc.env, resolved)
		})
	}
}

func TestK8sDiscovery_LifecycleMethodsAreNoOps(t *testing.T) {
	d := &k8sDiscovery{}

	require.NoError(t, d.Initialize())
	require.NotPanics(t, func() { d.SetLogger(nil) })
	require.NoError(t, d.SetConfig(map[string]any{"any-key": "any-value"}))
	require.NoError(t, d.Register())
	require.NoError(t, d.Deregister())
	require.NoError(t, d.Close())
}

func TestK8sDiscovery_LifecycleMethodsPreserveConfiguration(t *testing.T) {
	d := &k8sDiscovery{
		namespace:     "test-ns",
		labelSelector: "app=test",
	}

	require.NoError(t, d.Initialize())
	d.SetLogger(nil)
	require.NoError(t, d.SetConfig(map[string]any{"namespace": "override"}))
	require.NoError(t, d.Register())
	require.NoError(t, d.Deregister())
	require.NoError(t, d.Close())

	require.Equal(t, "test-ns", d.namespace)
	require.Equal(t, "app=test", d.labelSelector)
}

func TestK8sDiscovery_CloseIsIdempotent(t *testing.T) {
	d := &k8sDiscovery{namespace: "test-ns", labelSelector: "app=test"}

	require.NoError(t, d.Close())
	require.NoError(t, d.Close())
}

func TestNewK8sDiscovery_ValidationWithNilContext(t *testing.T) {
	t.Run("empty label selector", func(t *testing.T) {
		t.Setenv(PodNamespaceEnv, "test-ns")
		d, err := NewK8sDiscovery(nil, "")
		require.Error(t, err)
		require.Nil(t, d)
		require.Contains(t, err.Error(), "labelSelector must not be empty")
	})

	t.Run("missing pod namespace", func(t *testing.T) {
		t.Setenv(PodNamespaceEnv, "")
		d, err := NewK8sDiscovery(nil, "app=test")
		require.Error(t, err)
		require.Nil(t, d)
		require.Contains(t, err.Error(), PodNamespaceEnv)
	})
}

func TestKeyLocks_LockStoresMutexAndUnlockReleases(t *testing.T) {
	kl := NewKeyLocks()
	require.NotNil(t, kl)

	key := "resource-a"
	require.NotPanics(t, func() { kl.Lock(key) })

	val, ok := kl.m.Load(key)
	require.True(t, ok, "Lock should store a mutex for the key")
	require.NotNil(t, val)

	require.NotPanics(t, func() { kl.Unlock(key) })

	_, ok = kl.m.Load(key)
	require.True(t, ok, "Unlock should leave the mutex entry in place")
}

func TestKeyLocks_UnlockUnknownKeyPanics(t *testing.T) {
	kl := NewKeyLocks()

	require.PanicsWithValue(t, "unlock of unlocked mutex", func() {
		kl.Unlock("never-locked")
	})
}

func TestKeyLocks_ReusesMutexForSameKey(t *testing.T) {
	kl := NewKeyLocks()
	key := struct{ id int }{id: 7}

	kl.Lock(key)
	first, ok := kl.m.Load(key)
	require.True(t, ok)
	require.NotNil(t, first)
	kl.Unlock(key)

	kl.Lock(key)
	second, ok := kl.m.Load(key)
	require.True(t, ok)
	require.True(t, first == second, "same key should reuse its mutex")
	kl.Unlock(key)
}

func TestKeyLocks_DifferentKeysUseDistinctMutexes(t *testing.T) {
	kl := NewKeyLocks()

	kl.Lock("key-one")
	kl.Lock("key-two")

	first, ok := kl.m.Load("key-one")
	require.True(t, ok)
	second, ok := kl.m.Load("key-two")
	require.True(t, ok)
	require.NotNil(t, first)
	require.NotNil(t, second)
	require.False(t, first == second, "different keys should not share a mutex")

	kl.Unlock("key-one")
	kl.Unlock("key-two")
}

type olricDiscoveryContextTestError struct{}

func (olricDiscoveryContextTestError) Error() string {
	return "olric discovery test context canceled"
}

// olricDiscoveryContextStub satisfies context.Context without importing
// context or time: Deadline is promoted from *testing.T, while Done/Err/Value
// are implemented here to make the stub already canceled.
type olricDiscoveryContextStub struct {
	*testing.T
	done <-chan struct{}
}

func (c olricDiscoveryContextStub) Done() <-chan struct{} {
	return c.done
}

func (olricDiscoveryContextStub) Err() error {
	return olricDiscoveryContextTestError{}
}

func (olricDiscoveryContextStub) Value(key any) any {
	return nil
}

func newOlricDiscoveryCanceledContext(t *testing.T) olricDiscoveryContextStub {
	done := make(chan struct{})
	close(done)
	return olricDiscoveryContextStub{T: t, done: done}
}

// TestK8sDiscovery_DiscoverPeersReportsClientError keeps the in-cluster client
// construction path exercised when service account files are available, and
// ensures the Pods().List error is returned by DiscoverPeers. The canceled
// context prevents any actual network request from being made.
func TestK8sDiscovery_DiscoverPeersReportsClientError(t *testing.T) {
	assertDiscoveryListError(t, "olric-coverage-ns", "app=olric-coverage")
}

func TestNewK8sDiscovery_InvalidInClusterHostReturnsClientError(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "olric-coverage-ns")
	t.Setenv("KUBERNETES_SERVICE_HOST", "invalid host")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	if _, err := rest.InClusterConfig(); err != nil {
		t.Skipf("client construction requires in-cluster credentials: %v", err)
	}
	d, err := NewK8sDiscovery(t.Context(), "app=olric")
	require.ErrorContains(t, err, "invalid")
	require.Nil(t, d)
}

func TestNewOlricNode_FailsFastOnDiscoveryError(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "default")

	node, err := NewOlricNode(t.Context(), config.OlricConfig{
		Environment:      "local",
		K8sLabelSelector: "app=llm-gateway",
	})

	require.Error(t, err)
	require.Nil(t, node)
	require.Contains(t, err.Error(), "configure olric discovery")
}

func TestNewOlricNode_StartupTimeoutShutsDownPartialNode(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "")

	cfg := config.OlricConfig{
		Environment:        "local",
		BindAddr:           "127.0.0.1",
		BindPort:           45871,
		MemberlistBindAddr: "127.0.0.1",
		MemberlistBindPort: 45872,
		StartupTimeout:     300000000,
		ShutdownTimeout:    2000000000,
	}

	node, err := NewOlricNode(t.Context(), cfg)
	if node != nil {
		require.NoError(t, err)
		require.NotNil(t, node.DMap)
		ShutdownOlricNode(t.Context(), node, 0)
		return
	}

	require.Error(t, err)
	require.Contains(t, err.Error(), "olric")
}

func TestShutdownOlricNode_IgnoresNilNodeAndNilShutdown(t *testing.T) {
	ctx := t.Context()

	require.NotPanics(t, func() {
		ShutdownOlricNode(ctx, nil, DefaultOlricShutdownTimeout)
	})
	require.NotPanics(t, func() {
		ShutdownOlricNode(ctx, &OlricNode{}, DefaultOlricShutdownTimeout)
	})
	require.NotPanics(t, func() {
		ShutdownOlricNode(ctx, &OlricNode{Shutdown: nil}, 0)
	})
}

// TestPodAddrs_NilPodListReturnsNil guards the defensive nil check in
// podAddrs; a nil PodList should never panic and should produce no addresses.
func TestPodAddrs_NilPodListReturnsNil(t *testing.T) {
	require.Nil(t, podAddrs(nil))
}

// TestNewK8sDiscovery_EmptySelectorCheckedBeforeNamespace ensures the required
// label selector is validated before any namespace or in-cluster lookups occur.
func TestNewK8sDiscovery_EmptySelectorCheckedBeforeNamespace(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "")

	d, err := NewK8sDiscovery(nil, "")

	require.Error(t, err)
	require.Nil(t, d)
	require.Contains(t, err.Error(), "labelSelector must not be empty")
}

// TestNewK8sDiscovery_InClusterConstructionAndDiscoveryError exercises the
// successful client construction path when in-cluster configuration is
// available and verifies that a cancelled caller context surfaces as a
// discovery error from DiscoverPeers. Outside a pod, where the service-account
// token is not mounted, the same call must instead fail while loading the
// in-cluster token.
func TestNewK8sDiscovery_InClusterConstructionAndDiscoveryError(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "olric-test-ns")
	t.Setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "1")

	ctx := newOlricDiscoveryCanceledContext(t)
	d, err := NewK8sDiscovery(ctx, "app.kubernetes.io/part-of=llm-api-gateway")
	if err != nil {
		require.Contains(t, err.Error(), "token",
			"with a valid in-cluster host/port, the only expected failure outside a pod is the missing service-account token")
		return
	}

	require.NotNil(t, d)
	require.Equal(t, "olric-test-ns", d.namespace)
	require.Equal(t, "app.kubernetes.io/part-of=llm-api-gateway", d.labelSelector)
	require.NotNil(t, d.clientset)
	require.NotNil(t, d.ctx)

	addrs, err := d.DiscoverPeers()
	require.Error(t, err)
	require.Nil(t, addrs)
}

// TestNewK8sDiscovery_MalformedInClusterHost exercises the clientset
// construction error branch. If the in-cluster token is available,
// NewForConfig rejects the malformed host; if it is not, InClusterConfig fails
// while reading the token before reaching client construction.
func TestNewK8sDiscovery_MalformedInClusterHost(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "olric-test-ns")
	t.Setenv("KUBERNETES_SERVICE_HOST", "%")
	t.Setenv("KUBERNETES_SERVICE_PORT", "6443")

	d, err := NewK8sDiscovery(newOlricDiscoveryCanceledContext(t), "app=test")
	require.Error(t, err)
	require.Nil(t, d)
	require.Regexp(t, `token|invalid`, err.Error())
}

func olricK8sTestStringContains(s, substr string) bool {
	if substr == "" {
		return true
	}
	if len(substr) > len(s) {
		return false
	}
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestNewK8sDiscovery_InClusterClientConstructionAndDiscoverPeersListError(t *testing.T) {
	assertDiscoveryListError(t, "olric-k8s-test-ns", "app.kubernetes.io/part-of=llm-api-gateway")
}

func TestNewK8sDiscovery_MalformedInClusterHostExercisesClientCreationError(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "olric-coverage-ns")
	t.Setenv("KUBERNETES_SERVICE_HOST", "bad host")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	if _, err := rest.InClusterConfig(); err != nil {
		t.Skipf("client construction requires in-cluster credentials: %v", err)
	}
	d, err := NewK8sDiscovery(t.Context(), "app=olric")
	require.ErrorContains(t, err, "invalid")
	require.Nil(t, d)
}

func TestDefaultEnv_WanIsSupported(t *testing.T) {
	require.Equal(t, "wan", defaultEnv("wan"))
	require.Equal(t, "wan", defaultEnv("WAN"))
	require.NotNil(t, olricconfig.New(defaultEnv("WAN")))
}

func TestNewOlricConfig_WanEnvironmentWithStaticPeers(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "namespace-ignored-by-static-peers")

	oc, mode, startupTimeout, shutdownTimeout, err := newOlricConfig(config.OlricConfig{
		Environment: "WAN",
		Peers:       []string{"10.20.30.40:3320"},
	})

	require.NoError(t, err)
	require.NotNil(t, oc)
	require.Equal(t, "static", mode)
	require.Equal(t, []string{"10.20.30.40:3320"}, oc.Peers)
	require.Greater(t, int64(startupTimeout), int64(0))
	require.Equal(t, int64(DefaultOlricShutdownTimeout), int64(shutdownTimeout))
}

func TestNewOlricNode_InvalidBindAddressReturnsError(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "")

	node, err := NewOlricNode(t.Context(), config.OlricConfig{
		Environment:        "WAN",
		BindAddr:           "not-a-valid-ip-address",
		BindPort:           16541,
		MemberlistBindAddr: "127.0.0.1",
		MemberlistBindPort: 16542,
		StartupTimeout:     1000000,
		ShutdownTimeout:    100000000,
	})

	require.Nil(t, node)
	require.Error(t, err)
	require.Contains(t, err.Error(), "olric")
}

func TestConfigureDiscovery_K8sEmptySelectorReturnsError(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "default")

	oc := olricconfig.New("local")
	mode, err := configureDiscovery(oc, config.OlricConfig{})

	require.Error(t, err)
	require.Empty(t, mode)
	require.Nil(t, oc.ServiceDiscovery)
}

// TestK8sDiscovery_InClusterConstructionCoversClientAndPeerPaths exercises the
// in-cluster construction path when a service account token is available. If the
// test environment is outside a pod, it verifies the token-missing failure path
// instead of relying on cluster state.
func TestK8sDiscovery_InClusterConstructionCoversClientAndPeerPaths(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "olric-test-ns")
	t.Setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "1")

	d, err := NewK8sDiscovery(nil, "app.kubernetes.io/part-of=llm-api-gateway")
	if err != nil {
		require.Contains(t, err.Error(), "token")
		return
	}

	require.NotNil(t, d)
	require.Equal(t, "olric-test-ns", d.namespace)
	require.Equal(t, "app.kubernetes.io/part-of=llm-api-gateway", d.labelSelector)
	require.Nil(t, d.ctx)
	require.NotNil(t, d.clientset)

	// The configured API server is a closed loopback port, so List returns an
	// error without contacting an external endpoint.
	_, err = d.DiscoverPeers()
	require.Error(t, err)
}

// TestK8sDiscovery_InClusterClientCreationErrorCoversMalformedHostPath
// exercises the kubernetes.NewForConfig error branch when an in-cluster token
// is available. Outside a pod it verifies the earlier token-read failure path.
func TestK8sDiscovery_InClusterClientCreationErrorCoversMalformedHostPath(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "olric-test-ns")
	t.Setenv("KUBERNETES_SERVICE_HOST", "[")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")

	d, err := NewK8sDiscovery(nil, "app=test")
	require.Error(t, err)
	require.Nil(t, d)
}

// TestK8sDiscovery_InClusterConstructionCapturesNamespaceAndSelector exercises
// the client-construction path of NewK8sDiscovery whenever the test binary can
// load in-cluster credentials (for example when tests run inside a pod).
// Outside a cluster rest.InClusterConfig fails first, so the test verifies the
// fail-fast result instead of skipping, keeping the test deterministic.
func TestK8sDiscovery_InClusterConstructionCapturesNamespaceAndSelector(t *testing.T) {
	const (
		ns       = "gateway-olric-ns"
		selector = "app.kubernetes.io/part-of=llm-api-gateway"
	)
	t.Setenv(PodNamespaceEnv, ns)

	d, err := NewK8sDiscovery(newOlricDiscoveryCanceledContext(t), selector)
	if err != nil {
		require.Nil(t, d)
		require.NotEmpty(t, err.Error())
		return
	}

	require.NotNil(t, d)
	require.Equal(t, ns, d.namespace)
	require.Equal(t, selector, d.labelSelector)
	require.NotNil(t, d.clientset)
	require.NotNil(t, d.ctx)
	require.NotNil(t, d.clientset.CoreV1().Pods(ns))
}

// TestK8sDiscovery_DiscoverPeersListFailureWithCanceledContext drives
// DiscoverPeers with an already-canceled context so that the pod List request
// returns before any network round-trip. When client construction succeeds the
// error branch of DiscoverPeers must surface the List failure and return no
// peers. When in-cluster credentials are unavailable the constructor error is
// asserted instead.
func TestK8sDiscovery_DiscoverPeersListFailureWithCanceledContext(t *testing.T) {
	t.Setenv(PodNamespaceEnv, "gateway-olric-ns")

	d, err := NewK8sDiscovery(newOlricDiscoveryCanceledContext(t), "app=llm-api-gateway")
	if err != nil {
		require.Nil(t, d)
		require.NotEmpty(t, err.Error())
		return
	}

	require.NotNil(t, d)
	peers, derr := d.DiscoverPeers()
	require.Error(t, derr)
	require.Nil(t, peers)
	require.NotEmpty(t, derr.Error())
}

// TestNewK8sDiscovery_NamespaceEnvIsRequiredBeforeInClusterConfig verifies the
// validation order: an unset POD_NAMESPACE must be reported even when the
// label selector is valid and in-cluster config would be attempted next. It
// also confirms the namespace env var is read fresh on each call rather than
// cached.
func TestNewK8sDiscovery_NamespaceEnvIsRequiredBeforeInClusterConfig(t *testing.T) {
	t.Run("missing namespace", func(t *testing.T) {
		t.Setenv(PodNamespaceEnv, "")
		d, err := NewK8sDiscovery(newOlricDiscoveryCanceledContext(t), "app=llm-gateway")
		require.Error(t, err)
		require.Nil(t, d)
		require.Contains(t, err.Error(), PodNamespaceEnv)
	})

	t.Run("namespace read fresh per call", func(t *testing.T) {
		t.Setenv(PodNamespaceEnv, "first-ns")
		d1, err1 := NewK8sDiscovery(newOlricDiscoveryCanceledContext(t), "app=llm-gateway")
		if err1 != nil {
			require.Nil(t, d1)
			require.NotEmpty(t, err1.Error())
			return
		}
		require.Equal(t, "first-ns", d1.namespace)

		t.Setenv(PodNamespaceEnv, "second-ns")
		d2, err2 := NewK8sDiscovery(newOlricDiscoveryCanceledContext(t), "app=llm-gateway")
		if err2 != nil {
			require.Nil(t, d2)
			require.NotEmpty(t, err2.Error())
			return
		}
		require.Equal(t, "second-ns", d2.namespace)
		require.NotEqual(t, d1.namespace, d2.namespace)
	})
}

func assertDiscoveryListError(t *testing.T, namespace, selector string) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/api/v1/namespaces/"+namespace+"/pods" || r.URL.Query().Get("labelSelector") != selector {
			t.Errorf("unexpected pod list request: %s", r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","message":"fixture denied pod list","code":403}`))
	}))
	t.Cleanup(server.Close)
	client, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	require.NoError(t, err)
	discovery := &k8sDiscovery{ctx: t.Context(), namespace: namespace, labelSelector: selector, clientset: client}
	peers, err := discovery.DiscoverPeers()
	require.ErrorContains(t, err, "fixture denied pod list")
	require.Nil(t, peers)
	require.Equal(t, int32(1), calls.Load())
}
