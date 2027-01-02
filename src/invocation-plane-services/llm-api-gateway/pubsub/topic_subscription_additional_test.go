package pubsub

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"

	gcppubsub "cloud.google.com/go/pubsub/v2"
	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	additionalTestProjectID = "test-project"
	additionalTestTopicID   = "orders"
	additionalTestSubID     = "orders-sub"
	additionalTestTopicName = "projects/test-project/topics/orders"
	additionalTestSubName   = "projects/test-project/subscriptions/orders-sub"
)

type additionalTestPubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer

	mu             sync.Mutex
	topics         map[string]*pubsubpb.Topic
	subs           map[string]*pubsubpb.Subscription
	getTopicErr    error
	createTopicErr error
	getSubErr      error
	createSubErr   error
	publishErr     error

	getTopicRequests    []*pubsubpb.GetTopicRequest
	createTopicRequests []*pubsubpb.Topic
	getSubRequests      []*pubsubpb.GetSubscriptionRequest
	createSubRequests   []*pubsubpb.Subscription
	publishRequests     []*pubsubpb.PublishRequest
}

func (s *additionalTestPubSubServer) GetTopic(
	_ context.Context,
	req *pubsubpb.GetTopicRequest,
) (*pubsubpb.Topic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.getTopicRequests = append(s.getTopicRequests, req)
	if s.getTopicErr != nil {
		return nil, s.getTopicErr
	}
	topic, ok := s.topics[req.GetTopic()]
	if !ok {
		return nil, status.Error(codes.NotFound, "topic not found")
	}
	return topic, nil
}

func (s *additionalTestPubSubServer) CreateTopic(
	_ context.Context,
	req *pubsubpb.Topic,
) (*pubsubpb.Topic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.createTopicRequests = append(s.createTopicRequests, req)
	if s.createTopicErr != nil {
		return nil, s.createTopicErr
	}
	s.topics[req.GetName()] = req
	return req, nil
}

func (s *additionalTestPubSubServer) GetSubscription(
	_ context.Context,
	req *pubsubpb.GetSubscriptionRequest,
) (*pubsubpb.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.getSubRequests = append(s.getSubRequests, req)
	if s.getSubErr != nil {
		return nil, s.getSubErr
	}
	sub, ok := s.subs[req.GetSubscription()]
	if !ok {
		return nil, status.Error(codes.NotFound, "subscription not found")
	}
	return sub, nil
}

func (s *additionalTestPubSubServer) CreateSubscription(
	_ context.Context,
	req *pubsubpb.Subscription,
) (*pubsubpb.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.createSubRequests = append(s.createSubRequests, req)
	if s.createSubErr != nil {
		return nil, s.createSubErr
	}
	s.subs[req.GetName()] = req
	return req, nil
}

func (s *additionalTestPubSubServer) Publish(
	_ context.Context,
	req *pubsubpb.PublishRequest,
) (*pubsubpb.PublishResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.publishRequests = append(
		s.publishRequests,
		proto.Clone(req).(*pubsubpb.PublishRequest),
	)
	return nil, s.publishErr
}

func (s *additionalTestPubSubServer) seedTopic(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topics[name] = &pubsubpb.Topic{Name: name}
}

func (s *additionalTestPubSubServer) seedSubscription(name, topic string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs[name] = &pubsubpb.Subscription{Name: name, Topic: topic}
}

func (s *additionalTestPubSubServer) getTopicRequestsSnapshot() []*pubsubpb.GetTopicRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*pubsubpb.GetTopicRequest(nil), s.getTopicRequests...)
}

func (s *additionalTestPubSubServer) createTopicRequestsSnapshot() []*pubsubpb.Topic {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*pubsubpb.Topic(nil), s.createTopicRequests...)
}

func (s *additionalTestPubSubServer) getSubscriptionRequestsSnapshot() []*pubsubpb.GetSubscriptionRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*pubsubpb.GetSubscriptionRequest(nil), s.getSubRequests...)
}

func (s *additionalTestPubSubServer) createSubscriptionRequestsSnapshot() []*pubsubpb.Subscription {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*pubsubpb.Subscription(nil), s.createSubRequests...)
}

func newAdditionalTestFixture(
	t *testing.T,
) (*additionalTestPubSubServer, *gcppubsub.Client) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}

	server := &additionalTestPubSubServer{
		topics: make(map[string]*pubsubpb.Topic),
		subs:   make(map[string]*pubsubpb.Subscription),
	}

	grpcServer := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(grpcServer, server)
	pubsubpb.RegisterSubscriberServer(grpcServer, server)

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

	client, err := NewClient(context.Background(), Config{
		ProjectID:    additionalTestProjectID,
		EmulatorHost: listener.Addr().String(),
	})
	if err != nil {
		t.Fatalf("create Pub/Sub client: %v", err)
	}

	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close Pub/Sub client: %v", err)
		}
	})

	return server, client
}

func assertAdditionalReceiveSettings(
	t *testing.T,
	got gcppubsub.ReceiveSettings,
	want gcppubsub.ReceiveSettings,
) {
	t.Helper()

	if got.MaxOutstandingMessages != want.MaxOutstandingMessages {
		t.Fatalf(
			"MaxOutstandingMessages = %d, want %d",
			got.MaxOutstandingMessages,
			want.MaxOutstandingMessages,
		)
	}
	if got.MaxOutstandingBytes != want.MaxOutstandingBytes {
		t.Fatalf(
			"MaxOutstandingBytes = %d, want %d",
			got.MaxOutstandingBytes,
			want.MaxOutstandingBytes,
		)
	}
	if got.NumGoroutines != want.NumGoroutines {
		t.Fatalf("NumGoroutines = %d, want %d", got.NumGoroutines, want.NumGoroutines)
	}
}

func assertAdditionalGRPCCode(t *testing.T, err error, want codes.Code) {
	t.Helper()

	if err == nil {
		t.Fatalf("error = nil, want gRPC code %s", want)
	}

	var grpcErr interface {
		GRPCStatus() *status.Status
	}
	if !errors.As(err, &grpcErr) {
		t.Fatalf("error %v does not contain a gRPC status, want code %s", err, want)
	}
	if got := grpcErr.GRPCStatus().Code(); got != want {
		t.Fatalf("gRPC code = %s, want %s: %v", got, want, err)
	}
}

func assertAdditionalDefaultRetention(t *testing.T, topic *pubsubpb.Topic) {
	t.Helper()

	retention := topic.GetMessageRetentionDuration()
	if retention == nil {
		t.Fatal("MessageRetentionDuration is nil")
	}
	if got := retention.AsDuration(); got != defaultRetentionDuration {
		t.Fatalf(
			"MessageRetentionDuration = %s, want %s",
			got,
			defaultRetentionDuration,
		)
	}
}

func TestAdditionalWithReceiveSettings(t *testing.T) {
	want := gcppubsub.ReceiveSettings{
		MaxOutstandingMessages: 17,
		MaxOutstandingBytes:    4096,
		NumGoroutines:          3,
	}

	sub := new(gcppubsub.Subscriber)
	WithReceiveSettings(want)(sub)

	assertAdditionalReceiveSettings(t, sub.ReceiveSettings, want)
}

func TestAdditionalFindOrCreateTopic(t *testing.T) {
	t.Run("create disabled skips admin calls", func(t *testing.T) {
		server, client := newAdditionalTestFixture(t)

		publisher, err := FindOrCreateTopic(
			context.Background(),
			client,
			Config{
				ProjectID: additionalTestProjectID,
				Topic:     additionalTestTopicID,
				Create:    false,
			},
		)
		if err != nil {
			t.Fatalf("FindOrCreateTopic returned error: %v", err)
		}
		if publisher == nil {
			t.Fatal("FindOrCreateTopic returned nil publisher")
		}
		if got := publisher.String(); got != additionalTestTopicName {
			t.Fatalf("publisher name = %q, want %q", got, additionalTestTopicName)
		}

		if got := len(server.getTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("GetTopic request count = %d, want 0", got)
		}
		if got := len(server.createTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateTopic request count = %d, want 0", got)
		}
	})

	t.Run("existing topic", func(t *testing.T) {
		server, client := newAdditionalTestFixture(t)
		server.seedTopic(additionalTestTopicName)

		publisher, err := FindOrCreateTopic(
			context.Background(),
			client,
			Config{
				ProjectID: additionalTestProjectID,
				Topic:     additionalTestTopicID,
				Create:    true,
			},
		)
		if err != nil {
			t.Fatalf("FindOrCreateTopic returned error: %v", err)
		}
		if publisher == nil {
			t.Fatal("FindOrCreateTopic returned nil publisher")
		}
		if got := publisher.String(); got != additionalTestTopicName {
			t.Fatalf("publisher name = %q, want %q", got, additionalTestTopicName)
		}

		getReqs := server.getTopicRequestsSnapshot()
		if len(getReqs) != 1 {
			t.Fatalf("GetTopic request count = %d, want 1", len(getReqs))
		}
		if got := getReqs[0].GetTopic(); got != additionalTestTopicName {
			t.Fatalf("GetTopic request topic = %q, want %q", got, additionalTestTopicName)
		}
		if got := len(server.createTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateTopic request count = %d, want 0", got)
		}
	})

	t.Run("not found then create", func(t *testing.T) {
		server, client := newAdditionalTestFixture(t)

		publisher, err := FindOrCreateTopic(
			context.Background(),
			client,
			Config{
				ProjectID: additionalTestProjectID,
				Topic:     additionalTestTopicID,
				Create:    true,
			},
		)
		if err != nil {
			t.Fatalf("FindOrCreateTopic returned error: %v", err)
		}
		if publisher == nil {
			t.Fatal("FindOrCreateTopic returned nil publisher")
		}
		if got := publisher.String(); got != additionalTestTopicName {
			t.Fatalf("publisher name = %q, want %q", got, additionalTestTopicName)
		}

		getReqs := server.getTopicRequestsSnapshot()
		if len(getReqs) != 1 {
			t.Fatalf("GetTopic request count = %d, want 1", len(getReqs))
		}
		if got := getReqs[0].GetTopic(); got != additionalTestTopicName {
			t.Fatalf("GetTopic request topic = %q, want %q", got, additionalTestTopicName)
		}

		createReqs := server.createTopicRequestsSnapshot()
		if len(createReqs) != 1 {
			t.Fatalf("CreateTopic request count = %d, want 1", len(createReqs))
		}
		if got := createReqs[0].GetName(); got != additionalTestTopicName {
			t.Fatalf("CreateTopic request name = %q, want %q", got, additionalTestTopicName)
		}
		assertAdditionalDefaultRetention(t, createReqs[0])
	})

	t.Run("unexpected GetTopic error", func(t *testing.T) {
		server, client := newAdditionalTestFixture(t)
		server.getTopicErr = status.Error(codes.PermissionDenied, "topic denied")

		publisher, err := FindOrCreateTopic(
			context.Background(),
			client,
			Config{
				ProjectID: additionalTestProjectID,
				Topic:     additionalTestTopicID,
				Create:    true,
			},
		)
		if publisher != nil {
			t.Fatalf("FindOrCreateTopic returned publisher %v, want nil", publisher)
		}
		assertAdditionalGRPCCode(t, err, codes.PermissionDenied)

		getReqs := server.getTopicRequestsSnapshot()
		if len(getReqs) != 1 {
			t.Fatalf("GetTopic request count = %d, want 1", len(getReqs))
		}
		if got := getReqs[0].GetTopic(); got != additionalTestTopicName {
			t.Fatalf("GetTopic request topic = %q, want %q", got, additionalTestTopicName)
		}
		if got := len(server.createTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateTopic request count = %d, want 0", got)
		}
	})

	t.Run("CreateTopic error", func(t *testing.T) {
		server, client := newAdditionalTestFixture(t)
		server.createTopicErr = status.Error(codes.Internal, "topic create failed")

		publisher, err := FindOrCreateTopic(
			context.Background(),
			client,
			Config{
				ProjectID: additionalTestProjectID,
				Topic:     additionalTestTopicID,
				Create:    true,
			},
		)
		if publisher != nil {
			t.Fatalf("FindOrCreateTopic returned publisher %v, want nil", publisher)
		}
		assertAdditionalGRPCCode(t, err, codes.Internal)

		getReqs := server.getTopicRequestsSnapshot()
		if len(getReqs) != 1 {
			t.Fatalf("GetTopic request count = %d, want 1", len(getReqs))
		}
		if got := getReqs[0].GetTopic(); got != additionalTestTopicName {
			t.Fatalf("GetTopic request topic = %q, want %q", got, additionalTestTopicName)
		}

		createReqs := server.createTopicRequestsSnapshot()
		if len(createReqs) != 1 {
			t.Fatalf("CreateTopic request count = %d, want 1", len(createReqs))
		}
		if got := createReqs[0].GetName(); got != additionalTestTopicName {
			t.Fatalf("CreateTopic request name = %q, want %q", got, additionalTestTopicName)
		}
		assertAdditionalDefaultRetention(t, createReqs[0])
	})
}

func TestAdditionalFindOrCreateSubscription(t *testing.T) {
	t.Run("existing subscription applies receive settings", func(t *testing.T) {
		server, client := newAdditionalTestFixture(t)
		server.seedSubscription(additionalTestSubName, additionalTestTopicName)

		settings := gcppubsub.ReceiveSettings{
			MaxOutstandingMessages: 23,
			MaxOutstandingBytes:    8192,
			NumGoroutines:          5,
		}

		sub, err := FindOrCreateSubscription(
			context.Background(),
			client,
			Config{
				ProjectID:    additionalTestProjectID,
				Topic:        additionalTestTopicID,
				Subscription: additionalTestSubID,
				Create:       true,
			},
			WithReceiveSettings(settings),
		)
		if err != nil {
			t.Fatalf("FindOrCreateSubscription returned error: %v", err)
		}
		if sub == nil {
			t.Fatal("FindOrCreateSubscription returned nil subscriber")
		}
		if got := sub.String(); got != additionalTestSubName {
			t.Fatalf("subscriber name = %q, want %q", got, additionalTestSubName)
		}
		assertAdditionalReceiveSettings(t, sub.ReceiveSettings, settings)

		getSubReqs := server.getSubscriptionRequestsSnapshot()
		if len(getSubReqs) != 1 {
			t.Fatalf("GetSubscription request count = %d, want 1", len(getSubReqs))
		}
		if got := getSubReqs[0].GetSubscription(); got != additionalTestSubName {
			t.Fatalf(
				"GetSubscription request name = %q, want %q",
				got,
				additionalTestSubName,
			)
		}

		if got := len(server.getTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("GetTopic request count = %d, want 0", got)
		}
		if got := len(server.createTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateTopic request count = %d, want 0", got)
		}
		if got := len(server.createSubscriptionRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateSubscription request count = %d, want 0", got)
		}
	})

	t.Run("not found without create", func(t *testing.T) {
		server, client := newAdditionalTestFixture(t)

		sub, err := FindOrCreateSubscription(
			context.Background(),
			client,
			Config{
				ProjectID:    additionalTestProjectID,
				Topic:        additionalTestTopicID,
				Subscription: additionalTestSubID,
				Create:       false,
			},
		)
		if err != nil {
			t.Fatalf("FindOrCreateSubscription returned error: %v", err)
		}
		if sub == nil {
			t.Fatal("FindOrCreateSubscription returned nil subscriber")
		}
		if got := sub.String(); got != additionalTestSubName {
			t.Fatalf("subscriber name = %q, want %q", got, additionalTestSubName)
		}

		getSubReqs := server.getSubscriptionRequestsSnapshot()
		if len(getSubReqs) != 1 {
			t.Fatalf("GetSubscription request count = %d, want 1", len(getSubReqs))
		}
		if got := getSubReqs[0].GetSubscription(); got != additionalTestSubName {
			t.Fatalf(
				"GetSubscription request name = %q, want %q",
				got,
				additionalTestSubName,
			)
		}

		if got := len(server.getTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("GetTopic request count = %d, want 0", got)
		}
		if got := len(server.createTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateTopic request count = %d, want 0", got)
		}
		if got := len(server.createSubscriptionRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateSubscription request count = %d, want 0", got)
		}
	})

	t.Run("not found then create", func(t *testing.T) {
		server, client := newAdditionalTestFixture(t)
		server.seedTopic(additionalTestTopicName)

		sub, err := FindOrCreateSubscription(
			context.Background(),
			client,
			Config{
				ProjectID:    additionalTestProjectID,
				Topic:        additionalTestTopicID,
				Subscription: additionalTestSubID,
				Create:       true,
			},
		)
		if err != nil {
			t.Fatalf("FindOrCreateSubscription returned error: %v", err)
		}
		if sub == nil {
			t.Fatal("FindOrCreateSubscription returned nil subscriber")
		}
		if got := sub.String(); got != additionalTestSubName {
			t.Fatalf("subscriber name = %q, want %q", got, additionalTestSubName)
		}

		getSubReqs := server.getSubscriptionRequestsSnapshot()
		if len(getSubReqs) != 1 {
			t.Fatalf("GetSubscription request count = %d, want 1", len(getSubReqs))
		}
		if got := getSubReqs[0].GetSubscription(); got != additionalTestSubName {
			t.Fatalf(
				"GetSubscription request name = %q, want %q",
				got,
				additionalTestSubName,
			)
		}

		getTopicReqs := server.getTopicRequestsSnapshot()
		if len(getTopicReqs) != 1 {
			t.Fatalf("GetTopic request count = %d, want 1", len(getTopicReqs))
		}
		if got := getTopicReqs[0].GetTopic(); got != additionalTestTopicName {
			t.Fatalf("GetTopic request topic = %q, want %q", got, additionalTestTopicName)
		}

		createSubReqs := server.createSubscriptionRequestsSnapshot()
		if len(createSubReqs) != 1 {
			t.Fatalf("CreateSubscription request count = %d, want 1", len(createSubReqs))
		}
		if got := createSubReqs[0].GetName(); got != additionalTestSubName {
			t.Fatalf(
				"CreateSubscription request name = %q, want %q",
				got,
				additionalTestSubName,
			)
		}
		if got := createSubReqs[0].GetTopic(); got != additionalTestTopicName {
			t.Fatalf(
				"CreateSubscription request topic = %q, want %q",
				got,
				additionalTestTopicName,
			)
		}
		if got := len(server.createTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateTopic request count = %d, want 0", got)
		}
	})

	t.Run("unexpected GetSubscription error", func(t *testing.T) {
		server, client := newAdditionalTestFixture(t)
		server.getSubErr = status.Error(codes.PermissionDenied, "subscription denied")

		sub, err := FindOrCreateSubscription(
			context.Background(),
			client,
			Config{
				ProjectID:    additionalTestProjectID,
				Topic:        additionalTestTopicID,
				Subscription: additionalTestSubID,
				Create:       true,
			},
		)
		if sub != nil {
			t.Fatalf("FindOrCreateSubscription returned subscriber %v, want nil", sub)
		}
		assertAdditionalGRPCCode(t, err, codes.PermissionDenied)

		getSubReqs := server.getSubscriptionRequestsSnapshot()
		if len(getSubReqs) != 1 {
			t.Fatalf("GetSubscription request count = %d, want 1", len(getSubReqs))
		}
		if got := getSubReqs[0].GetSubscription(); got != additionalTestSubName {
			t.Fatalf(
				"GetSubscription request name = %q, want %q",
				got,
				additionalTestSubName,
			)
		}

		if got := len(server.getTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("GetTopic request count = %d, want 0", got)
		}
		if got := len(server.createTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateTopic request count = %d, want 0", got)
		}
		if got := len(server.createSubscriptionRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateSubscription request count = %d, want 0", got)
		}
	})

	t.Run("CreateSubscription error", func(t *testing.T) {
		server, client := newAdditionalTestFixture(t)
		server.seedTopic(additionalTestTopicName)
		server.createSubErr = status.Error(codes.Internal, "subscription create failed")

		sub, err := FindOrCreateSubscription(
			context.Background(),
			client,
			Config{
				ProjectID:    additionalTestProjectID,
				Topic:        additionalTestTopicID,
				Subscription: additionalTestSubID,
				Create:       true,
			},
		)
		if sub != nil {
			t.Fatalf("FindOrCreateSubscription returned subscriber %v, want nil", sub)
		}
		assertAdditionalGRPCCode(t, err, codes.Internal)

		getSubReqs := server.getSubscriptionRequestsSnapshot()
		if len(getSubReqs) != 1 {
			t.Fatalf("GetSubscription request count = %d, want 1", len(getSubReqs))
		}
		if got := getSubReqs[0].GetSubscription(); got != additionalTestSubName {
			t.Fatalf(
				"GetSubscription request name = %q, want %q",
				got,
				additionalTestSubName,
			)
		}

		getTopicReqs := server.getTopicRequestsSnapshot()
		if len(getTopicReqs) != 1 {
			t.Fatalf("GetTopic request count = %d, want 1", len(getTopicReqs))
		}
		if got := getTopicReqs[0].GetTopic(); got != additionalTestTopicName {
			t.Fatalf("GetTopic request topic = %q, want %q", got, additionalTestTopicName)
		}

		createSubReqs := server.createSubscriptionRequestsSnapshot()
		if len(createSubReqs) != 1 {
			t.Fatalf("CreateSubscription request count = %d, want 1", len(createSubReqs))
		}
		if got := createSubReqs[0].GetName(); got != additionalTestSubName {
			t.Fatalf(
				"CreateSubscription request name = %q, want %q",
				got,
				additionalTestSubName,
			)
		}
		if got := createSubReqs[0].GetTopic(); got != additionalTestTopicName {
			t.Fatalf(
				"CreateSubscription request topic = %q, want %q",
				got,
				additionalTestTopicName,
			)
		}
		if got := len(server.createTopicRequestsSnapshot()); got != 0 {
			t.Fatalf("CreateTopic request count = %d, want 0", got)
		}
	})
}
