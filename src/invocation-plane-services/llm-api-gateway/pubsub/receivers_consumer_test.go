package pubsub

import (
	"context"
	"errors"
	"testing"

	gcppubsub "cloud.google.com/go/pubsub/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type jsonTestPayload struct {
	Value string `json:"value"`
}

type receiverTestMessage struct {
	ackCount  int
	nackCount int
}

func (m *receiverTestMessage) Ack() {
	m.ackCount++
}

func (m *receiverTestMessage) Nack() {
	m.nackCount++
}

func TestJSONReceiver(t *testing.T) {
	t.Run("decodes valid JSON", func(t *testing.T) {
		var got jsonTestPayload
		called := false
		receiver := JSONReceiver[jsonTestPayload, *jsonTestPayload](
			func(_ context.Context, value jsonTestPayload, _ Message) error {
				called = true
				got = value
				return nil
			},
		)
		msg := &receiverTestMessage{}

		err := receiver(context.Background(), []byte(`{"value":"hello"}`), msg)
		if err != nil {
			t.Fatalf("receiver returned error: %v", err)
		}
		if !called {
			t.Fatal("receiver callback was not called")
		}
		if got.Value != "hello" {
			t.Fatalf("decoded value = %q, want %q", got.Value, "hello")
		}
		if msg.ackCount != 0 || msg.nackCount != 0 {
			t.Fatalf("unexpected ack/nack counts: ack=%d nack=%d", msg.ackCount, msg.nackCount)
		}
	})

	t.Run("nacks malformed JSON", func(t *testing.T) {
		called := false
		receiver := JSONReceiver[jsonTestPayload, *jsonTestPayload](
			func(_ context.Context, _ jsonTestPayload, _ Message) error {
				called = true
				return nil
			},
		)
		msg := &receiverTestMessage{}

		err := receiver(context.Background(), []byte(`{"value":`), msg)
		if err == nil {
			t.Fatal("receiver returned nil error for malformed JSON")
		}
		if called {
			t.Fatal("receiver callback was called for malformed JSON")
		}
		if msg.nackCount != 1 || msg.ackCount != 0 {
			t.Fatalf("unexpected ack/nack counts: ack=%d nack=%d", msg.ackCount, msg.nackCount)
		}
	})

	t.Run("propagates receiver error", func(t *testing.T) {
		sentinel := errors.New("receiver failure")
		receiver := JSONReceiver[jsonTestPayload, *jsonTestPayload](
			func(_ context.Context, _ jsonTestPayload, _ Message) error {
				return sentinel
			},
		)
		msg := &receiverTestMessage{}

		err := receiver(context.Background(), []byte(`{"value":"hello"}`), msg)
		if !errors.Is(err, sentinel) {
			t.Fatalf("receiver error = %v, want errors.Is(_, %v)", err, sentinel)
		}
		if msg.ackCount != 0 || msg.nackCount != 0 {
			t.Fatalf("receiver must not ack or nack on callback error: ack=%d nack=%d", msg.ackCount, msg.nackCount)
		}
	})
}

func TestProtoReceiver(t *testing.T) {
	validData, err := proto.Marshal(&wrapperspb.StringValue{Value: "hello"})
	if err != nil {
		t.Fatalf("marshal valid protobuf: %v", err)
	}

	t.Run("decodes valid protobuf", func(t *testing.T) {
		var got string
		called := false
		receiver := ProtoReceiver[wrapperspb.StringValue, *wrapperspb.StringValue](
			func(_ context.Context, value *wrapperspb.StringValue, _ Message) error {
				called = true
				got = value.GetValue()
				return nil
			},
		)
		msg := &receiverTestMessage{}

		err := receiver(context.Background(), validData, msg)
		if err != nil {
			t.Fatalf("receiver returned error: %v", err)
		}
		if !called {
			t.Fatal("receiver callback was not called")
		}
		if got != "hello" {
			t.Fatalf("decoded value = %q, want %q", got, "hello")
		}
		if msg.ackCount != 0 || msg.nackCount != 0 {
			t.Fatalf("unexpected ack/nack counts: ack=%d nack=%d", msg.ackCount, msg.nackCount)
		}
	})

	t.Run("nacks malformed protobuf", func(t *testing.T) {
		called := false
		receiver := ProtoReceiver[wrapperspb.StringValue, *wrapperspb.StringValue](
			func(_ context.Context, _ *wrapperspb.StringValue, _ Message) error {
				called = true
				return nil
			},
		)
		msg := &receiverTestMessage{}

		err := receiver(context.Background(), []byte{0x0a, 0x05, 'a'}, msg)
		if err == nil {
			t.Fatal("receiver returned nil error for malformed protobuf")
		}
		if called {
			t.Fatal("receiver callback was called for malformed protobuf")
		}
		if msg.nackCount != 1 || msg.ackCount != 0 {
			t.Fatalf("unexpected ack/nack counts: ack=%d nack=%d", msg.ackCount, msg.nackCount)
		}
	})

	t.Run("propagates receiver error", func(t *testing.T) {
		sentinel := errors.New("receiver failure")
		receiver := ProtoReceiver[wrapperspb.StringValue, *wrapperspb.StringValue](
			func(_ context.Context, _ *wrapperspb.StringValue, _ Message) error {
				return sentinel
			},
		)
		msg := &receiverTestMessage{}

		err := receiver(context.Background(), validData, msg)
		if !errors.Is(err, sentinel) {
			t.Fatalf("receiver error = %v, want errors.Is(_, %v)", err, sentinel)
		}
		if msg.ackCount != 0 || msg.nackCount != 0 {
			t.Fatalf("receiver must not ack or nack on callback error: ack=%d nack=%d", msg.ackCount, msg.nackCount)
		}
	})
}

type fakeSubscription struct {
	receiveFn func(context.Context, func(context.Context, *gcppubsub.Message)) error
	calls     int
}

func (s *fakeSubscription) Receive(
	ctx context.Context,
	callback func(context.Context, *gcppubsub.Message),
) error {
	s.calls++
	if s.receiveFn == nil {
		return nil
	}
	return s.receiveFn(ctx, callback)
}

func (s *fakeSubscription) String() string {
	return "fake-subscription"
}

type consumerContextKey struct{}

// TestConsumerRun exercises Consumer through a fake Subscription. These tests
// verify callback data/context propagation and Run's return behavior only.
// Ack/Nack bookkeeping on the concrete *gcppubsub.Message cannot be observed
// without private implementation access; receiver Ack/Nack behavior is covered
// separately with receiverTestMessage above.
func TestConsumerRun(t *testing.T) {
	t.Run("delivers message data and context", func(t *testing.T) {
		const contextValue = "context-value"
		runCtx := context.WithValue(
			context.Background(),
			consumerContextKey{},
			contextValue,
		)

		msg := &gcppubsub.Message{Data: []byte("message-data")}

		var receiveCtxValue any
		var receiverCtxValue any
		var receivedData string
		subscription := &fakeSubscription{
			receiveFn: func(
				receiveCtx context.Context,
				callback func(context.Context, *gcppubsub.Message),
			) error {
				receiveCtxValue = receiveCtx.Value(consumerContextKey{})
				callback(receiveCtx, msg)
				return nil
			},
		}

		consumer := NewConsumer(
			subscription,
			func(ctx context.Context, data []byte, _ Message) error {
				receiverCtxValue = ctx.Value(consumerContextKey{})
				receivedData = string(data)
				return nil
			},
		)

		if err := consumer.Run(runCtx); err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
		if subscription.calls != 1 {
			t.Fatalf("Receive calls = %d, want 1", subscription.calls)
		}
		if receiveCtxValue != contextValue || receiverCtxValue != contextValue {
			t.Fatalf(
				"context value not propagated: receive=%v receiver=%v want=%v",
				receiveCtxValue,
				receiverCtxValue,
				contextValue,
			)
		}
		if receivedData != "message-data" {
			t.Fatalf("receiver data = %q, want %q", receivedData, "message-data")
		}
	})

	t.Run("returns after receiver failure", func(t *testing.T) {
		receiverErr := errors.New("receiver failed")
		msg := &gcppubsub.Message{Data: []byte("message-data")}

		var receivedData string
		receiverCalled := false
		subscription := &fakeSubscription{
			receiveFn: func(
				ctx context.Context,
				callback func(context.Context, *gcppubsub.Message),
			) error {
				callback(ctx, msg)
				return nil
			},
		}

		consumer := NewConsumer(
			subscription,
			func(_ context.Context, data []byte, _ Message) error {
				receiverCalled = true
				receivedData = string(data)
				return receiverErr
			},
		)

		if err := consumer.Run(context.Background()); err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
		if subscription.calls != 1 {
			t.Fatalf("Receive calls = %d, want 1", subscription.calls)
		}
		if !receiverCalled {
			t.Fatal("receiver was not called")
		}
		if receivedData != "message-data" {
			t.Fatalf("receiver data = %q, want %q", receivedData, "message-data")
		}
	})

	t.Run("propagates subscription error", func(t *testing.T) {
		sentinel := errors.New("subscription failed")
		subscription := &fakeSubscription{
			receiveFn: func(
				context.Context,
				func(context.Context, *gcppubsub.Message),
			) error {
				return sentinel
			},
		}
		receiverCalled := false
		consumer := NewConsumer(
			subscription,
			func(context.Context, []byte, Message) error {
				receiverCalled = true
				return nil
			},
		)

		err := consumer.Run(context.Background())
		if !errors.Is(err, sentinel) {
			t.Fatalf("Run error = %v, want errors.Is(_, %v)", err, sentinel)
		}
		if receiverCalled {
			t.Fatal("receiver was called after subscription failure")
		}
	})
}
