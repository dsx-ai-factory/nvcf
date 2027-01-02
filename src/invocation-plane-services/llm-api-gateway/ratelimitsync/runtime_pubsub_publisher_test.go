package ratelimitsync

import (
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
)

func TestNewPubSubPublisherRuntimeStartAndStop(t *testing.T) {
	t.Setenv("PUBSUB_EMULATOR_HOST", "")
	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.EmulatorHost = "127.0.0.1:1"
	cfg.RateLimitSync.PubSub.Create = false

	runtime, err := newPubSubPublisherRuntime(cfg)
	if err != nil {
		t.Fatalf("newPubSubPublisherRuntime() error = %v", err)
	}
	if runtime == nil || runtime.Synchronizer == nil {
		t.Fatal("newPubSubPublisherRuntime() returned a runtime without a synchronizer")
	}
	if err := runtime.Start(); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	runtime.Stop()
	runtime.Stop()
}
