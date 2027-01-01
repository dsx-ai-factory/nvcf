package ratelimitsync

import (
	"context"
	"net"
	"testing"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"google.golang.org/grpc"
)

type canceledWorkerSubscriber struct {
	pubsubpb.UnimplementedSubscriberServer
	cancel context.CancelFunc
}

func (canceledWorkerSubscriber) GetSubscription(
	_ context.Context,
	req *pubsubpb.GetSubscriptionRequest,
) (*pubsubpb.Subscription, error) {
	return &pubsubpb.Subscription{
		Name:  req.GetSubscription(),
		Topic: "projects/project-a/topics/topic-a",
	}, nil
}

func (s canceledWorkerSubscriber) StreamingPull(
	stream pubsubpb.Subscriber_StreamingPullServer,
) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	s.cancel()
	return nil
}

func TestRunPubSubWorkerCanceledContextSuccess(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pubsubpb.RegisterSubscriberServer(grpcServer, canceledWorkerSubscriber{cancel: cancel})
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = grpcServer.Serve(listener)
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		_ = listener.Close()
		<-serveDone
	})

	cfg := config.Default()
	cfg.RateLimitSync.ClusterName = "cluster-a"
	cfg.RateLimitSync.PubSub.ProjectID = "project-a"
	cfg.RateLimitSync.PubSub.Topic = "topic-a"
	cfg.RateLimitSync.PubSub.Subscription = "subscription-a"
	cfg.RateLimitSync.PubSub.EmulatorHost = listener.Addr().String()

	if err := runPubSubWorker(ctx, cfg, nil); err != nil {
		t.Fatalf("runPubSubWorker() error = %v, want nil after cancellation", err)
	}
}
