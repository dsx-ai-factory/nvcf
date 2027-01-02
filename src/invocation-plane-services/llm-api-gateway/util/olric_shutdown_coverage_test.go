package util

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestShutdownOlricNodeAppliesTimeoutAndHandlesCallbackError(t *testing.T) {
	t.Run("positive timeout", func(t *testing.T) {
		const timeout = time.Minute
		var deadline time.Time
		var hasDeadline bool
		node := &OlricNode{Shutdown: func(ctx context.Context) error {
			deadline, hasDeadline = ctx.Deadline()
			return context.Canceled
		}}

		require.NotPanics(t, func() { ShutdownOlricNode(context.Background(), node, timeout) })
		require.True(t, hasDeadline)
		require.True(t, time.Until(deadline) > 0)
		require.LessOrEqual(t, time.Until(deadline), timeout)
	})

	for _, timeout := range []time.Duration{0, -time.Second} {
		t.Run(timeout.String(), func(t *testing.T) {
			start := time.Now()
			var deadline time.Time
			var hasDeadline bool
			node := &OlricNode{Shutdown: func(ctx context.Context) error {
				deadline, hasDeadline = ctx.Deadline()
				return nil
			}}

			ShutdownOlricNode(context.Background(), node, timeout)
			require.True(t, hasDeadline)
			require.GreaterOrEqual(t, deadline.Sub(start), DefaultOlricShutdownTimeout)
			require.LessOrEqual(t, time.Until(deadline), DefaultOlricShutdownTimeout)
		})
	}
}
