package olrictest

import (
	"io"
	"net"
	"slices"
	"testing"
	"time"
)

func TestNodeConfig(t *testing.T) {
	peers := []string{
		"127.0.0.1:7946",
		"127.0.0.1:7947",
	}
	wantPeers := slices.Clone(peers)

	cfg := NodeConfig(t, peers)

	for _, addr := range []struct {
		name  string
		value string
	}{
		{name: "BindAddr", value: cfg.BindAddr},
		{name: "MemberlistBindAddr", value: cfg.MemberlistBindAddr},
	} {
		ip := net.ParseIP(addr.value)
		if ip == nil || !ip.IsLoopback() {
			t.Errorf("%s = %q, want a loopback IP address", addr.name, addr.value)
		}
	}

	if cfg.BindPort <= 0 || cfg.BindPort > 65535 {
		t.Errorf("BindPort = %d, want a valid positive TCP port", cfg.BindPort)
	}
	if cfg.MemberlistBindPort <= 0 || cfg.MemberlistBindPort > 65535 {
		t.Errorf("MemberlistBindPort = %d, want a valid positive TCP port", cfg.MemberlistBindPort)
	}
	if cfg.BindPort == cfg.MemberlistBindPort {
		t.Errorf("BindPort and MemberlistBindPort are both %d, want distinct ports", cfg.BindPort)
	}

	if !slices.Equal(cfg.Peers, wantPeers) {
		t.Errorf("Peers = %v, want %v", cfg.Peers, wantPeers)
	}
	if !slices.Equal(peers, wantPeers) {
		t.Errorf("NodeConfig mutated input peers: got %v, want %v", peers, wantPeers)
	}

	if !cfg.Enabled {
		t.Error("Enabled = false, want true")
	}
	if cfg.Environment != "local" {
		t.Errorf("Environment = %q, want %q", cfg.Environment, "local")
	}
	if cfg.ReplicaCount != 1 {
		t.Errorf("ReplicaCount = %d, want 1", cfg.ReplicaCount)
	}
	if cfg.PartitionCount != 7 {
		t.Errorf("PartitionCount = %d, want 7", cfg.PartitionCount)
	}
	if cfg.DMapName != "olrictest" {
		t.Errorf("DMapName = %q, want %q", cfg.DMapName, "olrictest")
	}
	if cfg.StartupTimeout != 15*time.Second {
		t.Errorf("StartupTimeout = %s, want %s", cfg.StartupTimeout, 15*time.Second)
	}
	if cfg.ShutdownTimeout != 5*time.Second {
		t.Errorf("ShutdownTimeout = %s, want %s", cfg.ShutdownTimeout, 5*time.Second)
	}
	if cfg.LogLevel != "ERROR" {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, "ERROR")
	}
	if cfg.LogOutput != io.Discard {
		t.Errorf("LogOutput = %v, want io.Discard", cfg.LogOutput)
	}
}
