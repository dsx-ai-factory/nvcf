package ratelimit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	orionpubsub "github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/pubsub"
)

type pubSubSyncTestPublisher struct {
	mu               sync.Mutex
	publishJSONCalls int
	published        []*RateLimitEventWireFormat
	publishJSONErr   error
}

func (p *pubSubSyncTestPublisher) PublishJSON(_ context.Context, payload any, _ string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.publishJSONCalls++
	if event, ok := payload.(*RateLimitEventWireFormat); ok {
		p.published = append(p.published, event)
	}
	if p.publishJSONErr != nil {
		return "", p.publishJSONErr
	}
	return "message-id", nil
}

func (p *pubSubSyncTestPublisher) PublishProto(context.Context, proto.Message, string) (string, error) {
	return "", nil
}

func (p *pubSubSyncTestPublisher) Stop() {}

func (p *pubSubSyncTestPublisher) snapshot() (int, []*RateLimitEventWireFormat) {
	p.mu.Lock()
	defer p.mu.Unlock()

	published := make([]*RateLimitEventWireFormat, len(p.published))
	copy(published, p.published)
	return p.publishJSONCalls, published
}

type pubSubSyncTestCloser struct {
	closed chan struct{}
	once   sync.Once
}

func newPubSubSyncTestCloser() *pubSubSyncTestCloser {
	return &pubSubSyncTestCloser{closed: make(chan struct{})}
}

func (c *pubSubSyncTestCloser) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *pubSubSyncTestCloser) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

func TestPubSubSynchronizerSendConvertsAndStopDrains(t *testing.T) {
	const clusterName = "test-cluster"

	publisher := &pubSubSyncTestPublisher{}
	closer := newPubSubSyncTestCloser()
	syncer := NewPubSubSynchronizer(closer, publisher, clusterName)
	syncer.Start()

	before := time.Now().Unix()
	primary := &RateLimitEvent{
		Key: "primary-key",
		Result: &RateLimitResult{
			Requested: 7,
			RateLimit: RateLimit{Limit: 10, Period: time.Minute, AllowDebt: true},
		},
		RequestID:   "request-123",
		MustConsume: true,
	}
	if err := syncer.Send(context.Background(), primary); err != nil {
		syncer.Stop()
		t.Fatalf("Send(primary) error = %v", err)
	}
	for i := 0; i < 24; i++ {
		event := &RateLimitEvent{
			Key: "drain-key",
			Result: &RateLimitResult{
				Requested: 1,
				RateLimit: RateLimit{Limit: 2, Period: time.Second},
			},
		}
		if err := syncer.Send(context.Background(), event); err != nil {
			syncer.Stop()
			t.Fatalf("Send(drain) error = %v", err)
		}
	}
	after := time.Now().Unix()
	syncer.Stop()

	calls, published := publisher.snapshot()
	if calls != 25 || len(published) != 25 {
		t.Fatalf("published calls/events = %d/%d, want 25/25", calls, len(published))
	}
	var got *RateLimitEventWireFormat
	for _, event := range published {
		if event.Key == primary.Key {
			got = event
			break
		}
	}
	if got == nil {
		t.Fatalf("published events did not contain key %q", primary.Key)
	}
	if got.Units != primary.Result.Requested || got.Rate != primary.Result.RateLimit.Limit ||
		got.Period != primary.Result.RateLimit.Period || got.RequestID != primary.RequestID ||
		got.ClusterName != clusterName || got.MustConsume != primary.MustConsume ||
		got.AllowDebt != primary.Result.RateLimit.AllowDebt {
		t.Fatalf("published event = %#v, want conversion of %#v", got, primary)
	}
	if got.CreatedAt < before || got.CreatedAt > after {
		t.Errorf("CreatedAt = %d, want between %d and %d", got.CreatedAt, before, after)
	}
	if !closer.isClosed() {
		t.Error("client was not closed by Stop")
	}
}

func TestPubSubSynchronizerPublishErrorDoesNotPanic(t *testing.T) {
	publisher := &pubSubSyncTestPublisher{publishJSONErr: errors.New("publish failed")}
	closer := newPubSubSyncTestCloser()
	syncer := NewPubSubSynchronizer(closer, publisher, "test-cluster")
	syncer.Start()
	if err := syncer.Send(context.Background(), &RateLimitEvent{
		Key: "error-key",
		Result: &RateLimitResult{
			Requested: 1,
			RateLimit: RateLimit{Limit: 1, Period: time.Second},
		},
	}); err != nil {
		syncer.Stop()
		t.Fatalf("Send() error = %v", err)
	}
	syncer.Stop()

	calls, _ := publisher.snapshot()
	if calls != 1 {
		t.Fatalf("PublishJSON calls = %d, want 1", calls)
	}
	if !closer.isClosed() {
		t.Error("client was not closed by Stop")
	}
}

func TestPubSubSynchronizerDropsStaleEventBeforePublish(t *testing.T) {
	publisher := &pubSubSyncTestPublisher{}
	closer := newPubSubSyncTestCloser()
	syncer := NewPubSubSynchronizer(closer, publisher, "test-cluster")
	syncer.Start()
	concrete := syncer.(*pubSubSynchronizer)
	concrete.resultChan <- &RateLimitEventWireFormat{
		Key: "stale-key", CreatedAt: time.Now().Add(-24 * time.Hour).Unix(),
	}
	concrete.resultChan <- &RateLimitEventWireFormat{Key: "fresh-key", CreatedAt: time.Now().Unix()}
	syncer.Stop()

	calls, published := publisher.snapshot()
	if calls != 1 || len(published) != 1 || published[0].Key != "fresh-key" {
		t.Fatalf("publish calls/events = %d/%#v, want only fresh-key", calls, published)
	}
	if !closer.isClosed() {
		t.Error("client was not closed by Stop")
	}
}

var _ orionpubsub.Publisher = (*pubSubSyncTestPublisher)(nil)
