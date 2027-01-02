package api

import (
	"context"
	"errors"
	"testing"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/ratelimit"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/requestctx"
)

type emptyResourceLimitResolver struct{}

func (emptyResourceLimitResolver) ResolveLimits(context.Context, *requestctx.RequestContext, string) ([]ratelimit.ResourceLimit, error) {
	return []ratelimit.ResourceLimit{{}}, nil
}

func TestGetLimitGroupsSkipsEmptyResourceLimits(t *testing.T) {
	groups, err := getLimitGroups(
		t.Context(),
		emptyResourceLimitResolver{},
		&requestctx.RequestContext{},
		"/v1/chat/completions",
		&recordingRateLimiter{},
		"req-empty-limit",
	)
	if err != nil {
		t.Fatalf("getLimitGroups() error = %v, want nil", err)
	}
	if len(groups) != 0 {
		t.Fatalf("getLimitGroups() returned %d groups, want none", len(groups))
	}
}

type failingCheckRateLimiter struct {
	ratelimit.RateLimiter
	err error
}

func (r failingCheckRateLimiter) CheckLimit(context.Context, string, ratelimit.RateLimit, int64, bool, string, bool) (*ratelimit.RateLimitResult, error) {
	return nil, r.err
}

func TestCheckRateLimitReturnsLimiterError(t *testing.T) {
	wantErr := errors.New("rate store unavailable")
	_, err := checkRateLimit(
		t.Context(),
		failingCheckRateLimiter{err: wantErr},
		[]ratelimit.ResourceLimit{{SubjectKey: "account:test", TokensPerMinute: 100}},
		ratelimit.ResourceRequest{InputTokens: 1},
		"req-error",
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("checkRateLimit() error = %v, want %v", err, wantErr)
	}
}
