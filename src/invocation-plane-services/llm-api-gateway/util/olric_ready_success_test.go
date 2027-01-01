package util

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
)

func olricReadyTestPorts(t *testing.T) (int, int) {
	t.Helper()
	bindListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	defer bindListener.Close()
	memberlistListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve memberlist loopback port: %v", err)
	}
	defer memberlistListener.Close()
	return bindListener.Addr().(*net.TCPAddr).Port, memberlistListener.Addr().(*net.TCPAddr).Port
}

func TestNewOlricNodeSuccessfulReadiness(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	bindPort, memberlistPort := olricReadyTestPorts(t)
	node, err := NewOlricNode(ctx, config.OlricConfig{
		Environment:        "local",
		BindAddr:           "127.0.0.1",
		BindPort:           bindPort,
		MemberlistBindAddr: "127.0.0.1",
		MemberlistBindPort: memberlistPort,
		StartupTimeout:     15 * time.Second,
		ShutdownTimeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewOlricNode() error = %v", err)
	}
	if node != nil {
		t.Cleanup(func() { ShutdownOlricNode(context.Background(), node, 5*time.Second) })
	}
	if node == nil || node.DMap == nil || node.Shutdown == nil {
		t.Fatal("NewOlricNode() returned an incomplete node")
	}
}
