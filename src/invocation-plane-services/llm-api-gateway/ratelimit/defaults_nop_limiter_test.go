package ratelimit

import (
	"context"
	"math"
	"testing"
	"time"
)

type resetPatternLimiter interface {
	ResetPattern(context.Context, string) (uint64, error)
}

func TestDefaultRateLimiters(t *testing.T) {
	ctx := context.Background()
	requested := int64(7)
	limit := RateLimit{
		Limit:     100,
		Period:    time.Minute,
		AllowDebt: true,
	}

	tests := []struct {
		name        string
		limiter     RateLimiter
		wantCurrent int64
	}{
		{
			name:        "AllowAll",
			limiter:     AllowAll,
			wantCurrent: math.MaxInt64,
		},
		{
			name:        "RejectAll",
			limiter:     RejectAll,
			wantCurrent: 0,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := test.limiter.CheckLimit(
				ctx,
				"key",
				limit,
				requested,
				false,
				"request-id",
				false,
			)
			if err != nil {
				t.Fatalf("CheckLimit returned error: %v", err)
			}
			if result == nil {
				t.Fatal("CheckLimit returned nil result")
			}
			if result.CurrentValue != test.wantCurrent {
				t.Fatalf(
					"CurrentValue = %d, want %d",
					result.CurrentValue,
					test.wantCurrent,
				)
			}
			if result.Requested != requested {
				t.Fatalf("Requested = %d, want %d", result.Requested, requested)
			}
			if result.RateLimit != limit {
				t.Fatalf("RateLimit = %+v, want %+v", result.RateLimit, limit)
			}

			if err := test.limiter.Reset(ctx, "key-1", "key-2"); err != nil {
				t.Fatalf("Reset returned error: %v", err)
			}

			patternLimiter, ok := test.limiter.(resetPatternLimiter)
			if !ok {
				t.Fatalf("%s does not implement ResetPattern", test.name)
			}
			resetCount, err := patternLimiter.ResetPattern(ctx, "pattern")
			if err != nil {
				t.Fatalf("ResetPattern returned error: %v", err)
			}
			if resetCount != 0 {
				t.Fatalf("ResetPattern count = %d, want 0", resetCount)
			}
		})
	}
}

func TestNopLimiter(t *testing.T) {
	ctx := context.Background()
	const requested = int64(9)
	inputLimit := RateLimit{
		Limit:     10,
		Period:    time.Second,
		AllowDebt: true,
	}

	limiter := Nop()
	result, err := limiter.CheckLimit(
		ctx,
		"key",
		inputLimit,
		requested,
		true,
		"request-id",
		true,
	)
	if err != nil {
		t.Fatalf("CheckLimit returned error: %v", err)
	}
	if result == nil {
		t.Fatal("CheckLimit returned nil result")
	}
	if result.CurrentValue != math.MaxInt64 {
		t.Fatalf(
			"CurrentValue = %d, want %d",
			result.CurrentValue,
			int64(math.MaxInt64),
		)
	}
	if result.Requested != requested {
		t.Fatalf("Requested = %d, want %d", result.Requested, requested)
	}
	wantLimit := RateLimit{
		Limit:  math.MaxInt64,
		Period: time.Nanosecond,
	}
	if result.RateLimit != wantLimit {
		t.Fatalf("RateLimit = %+v, want %+v", result.RateLimit, wantLimit)
	}

	if err := limiter.Reset(ctx, "key-1", "key-2"); err != nil {
		t.Fatalf("Reset returned error: %v", err)
	}
}
