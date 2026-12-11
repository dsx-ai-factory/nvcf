// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tracing

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// A span leaves the agent redacted: its status, its error events (an
// error's text, as span.RecordError and SetStatus(err.Error()) put it)
// and its string attributes. A signed URL in an error is cut to its path.
func TestProviderRedactsSpans(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	res := resource.NewSchemaless(attribute.String("service.name", "nvsnap-agent"), attribute.String("deploy.url", "https://h/r?sig="+strings.Join([]string{"RESSIG", "synth0123"}, "")))
	tp := newProvider(exp, res)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tp.Shutdown(ctx)
	})
	secret := "https://h/b.tar?sig=" + strings.Join([]string{"SPANSIG", "synth0123"}, "")
	_, span := tp.Tracer(TracerName).Start(context.Background(), "fetch")
	err := errors.New("fetch " + secret)
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	span.SetAttributes(attribute.String("url", secret), attribute.StringSlice("urls", []string{"ok", secret}), attribute.Int("n", 3))
	span.End()
	if err := tp.ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}
	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("%d spans exported, want 1", len(spans))
	}
	out := fmt.Sprintf("%+v %v", spans[0], spans[0].Resource.Attributes())
	if strings.Contains(out, "SPANSIG") || strings.Contains(out, "RESSIG") || !strings.Contains(out, "nvsnap-agent") {
		t.Errorf("a span left with a secret: %s", out)
	}
	if !strings.Contains(spans[0].Status.Description, "https://h/b.tar?[REDACTED]") || len(spans[0].Events) != 1 {
		t.Errorf("the span lost its status or its error: %s", out)
	}
}
