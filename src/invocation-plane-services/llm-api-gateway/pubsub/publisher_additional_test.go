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

package pubsub

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	gcppubsub "cloud.google.com/go/pubsub/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type publisherAdditionalTestTopic struct {
	publishCalls int
	stopCalls    int
}

func (f *publisherAdditionalTestTopic) Publish(
	_ context.Context,
	_ *gcppubsub.Message,
) *gcppubsub.PublishResult {
	f.publishCalls++
	return nil
}

func (f *publisherAdditionalTestTopic) Stop() {
	f.stopCalls++
}

func (f *publisherAdditionalTestTopic) ID() string {
	return "publisher-additional-test-topic"
}

func TestPublisherPublishJSONMarshalFailureAdditional(t *testing.T) {
	topic := &publisherAdditionalTestTopic{}
	publisher := NewPublisher(topic, "us-central1")

	id, err := publisher.PublishJSON(context.Background(), func() {}, "ordering-key")
	if err == nil {
		t.Fatal("PublishJSON() error = nil, want marshal error")
	}
	if id != "" {
		t.Fatalf("PublishJSON() id = %q, want empty", id)
	}

	var unsupportedTypeErr *json.UnsupportedTypeError
	if !errors.As(err, &unsupportedTypeErr) {
		t.Fatalf("PublishJSON() error = %v, want wrapped *json.UnsupportedTypeError", err)
	}
	if topic.publishCalls != 0 {
		t.Fatalf("Topic.Publish called %d times on marshal failure, want 0", topic.publishCalls)
	}
}

func TestPublisherPublishProtoMarshalFailureAdditional(t *testing.T) {
	topic := &publisherAdditionalTestTopic{}
	publisher := NewPublisher(topic, "us-central1")

	message := &wrapperspb.StringValue{Value: string([]byte{0xff})}
	id, err := publisher.PublishProto(context.Background(), message, "ordering-key")
	if err == nil {
		t.Fatal("PublishProto() error = nil, want marshal error")
	}
	if id != "" {
		t.Fatalf("PublishProto() id = %q, want empty", id)
	}
	if !strings.Contains(err.Error(), "marshal message") {
		t.Fatalf("PublishProto() error = %v, want wrapped marshal message error", err)
	}
	if topic.publishCalls != 0 {
		t.Fatalf("Topic.Publish called %d times on marshal failure, want 0", topic.publishCalls)
	}
}

func TestPublisherStopDelegatesAdditional(t *testing.T) {
	topic := &publisherAdditionalTestTopic{}
	publisher := NewPublisher(topic, "us-central1")

	publisher.Stop()

	if topic.stopCalls != 1 {
		t.Fatalf("Topic.Stop called %d times, want 1", topic.stopCalls)
	}
}

func TestPublisherPublishJSONResultErrorAdditional(t *testing.T) {
	server, client := newAdditionalTestFixture(t)

	const (
		region  = "us-central1"
		topicID = "publish-error-topic"
	)
	topicName := "projects/" + additionalTestProjectID + "/topics/" + topicID

	server.mu.Lock()
	server.publishErr = status.Error(codes.PermissionDenied, "configured publish failure")
	server.mu.Unlock()

	publisher := NewPublisher(client.Publisher(topicID), region)
	t.Cleanup(publisher.Stop)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	id, err := publisher.PublishJSON(ctx, map[string]string{"event": "created"}, "")
	if err == nil {
		t.Fatal("PublishJSON() error = nil, want publish error")
	}
	if id != "" {
		t.Fatalf("PublishJSON() id = %q, want empty", id)
	}
	if got := status.Code(err); got != codes.PermissionDenied {
		t.Fatalf("PublishJSON() status code = %v, want %v (err: %v)", got, codes.PermissionDenied, err)
	}

	server.mu.Lock()
	defer server.mu.Unlock()
	if len(server.publishRequests) != 1 {
		t.Fatalf("Publish RPC requests = %d, want 1", len(server.publishRequests))
	}
	req := server.publishRequests[0]
	if req.GetTopic() != topicName {
		t.Fatalf("Publish request topic = %q, want %q", req.GetTopic(), topicName)
	}
	if len(req.GetMessages()) != 1 {
		t.Fatalf("Publish request messages = %d, want 1", len(req.GetMessages()))
	}
	msg := req.GetMessages()[0]
	if got := string(msg.GetData()); got != `{"event":"created"}` {
		t.Fatalf("published data = %q, want %q", got, `{"event":"created"}`)
	}
	if len(msg.GetAttributes()) != 1 || msg.GetAttributes()["region"] != region {
		t.Fatalf(
			"published attributes = %#v, want map[string]string{\"region\": %q}",
			msg.GetAttributes(),
			region,
		)
	}
}
