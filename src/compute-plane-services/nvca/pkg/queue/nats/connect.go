/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package nats

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/otel"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/pkg/queue"
)

// LivenessCheckName is the name the NATS queue client reports to the agent liveness probe.
const LivenessCheckName = "nats-queue-connection"

// connectRetryPolicy bounds how long startup keeps retrying the first NATS connect.
type connectRetryPolicy struct {
	budget       time.Duration
	initialDelay time.Duration
	maxDelay     time.Duration
}

// defaultConnectRetryPolicy keeps retrying for about as long as the kubelet's
// longest crash-loop backoff, so an in-process retry never waits longer than a
// pod restart would. After the budget the error returns and the pod restarts.
var defaultConnectRetryPolicy = connectRetryPolicy{
	budget:       5 * time.Minute,
	initialDelay: time.Second,
	maxDelay:     30 * time.Second,
}

// newClientWithAuth connects to NATS with the given auth option and builds the
// JetStream queue client. Both nkey and auth-callout constructors use it.
func newClientWithAuth(
	ctx context.Context,
	natsURL, natsHostOverride, clusterID string,
	authOption nats.Option,
) (queue.Client, error) {
	log := core.GetLogger(ctx).WithFields(logrus.Fields{
		"component": "queue/nats",
		"clusterID": clusterID,
	})

	opts := []nats.Option{
		authOption,
		nats.Name(fmt.Sprintf("nvca-queue-client/%s", clusterID)),
	}
	opts = append(opts, natsHostOverrideOptions(natsURL, natsHostOverride)...)
	auth := &authFailureTracker{window: authFailureWindow, gap: authFailureGap}
	opts = append(opts, connectionLifecycleOptions(log, auth)...)

	var nc *nats.Conn
	err := otel.InvokeWithSpan(ctx, otel.NewTracer(), "nvca.natsConnect", func(ctx context.Context) error {
		var err error
		nc, err = connectWithRetry(ctx, log, defaultConnectRetryPolicy, natsURLOrDefault(natsURL), opts)
		return err
	}, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String("nvcf.cluster.id", clusterID)))
	if err != nil {
		return nil, fmt.Errorf("connect to NATS: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		_ = nc.Drain()
		return nil, fmt.Errorf("init jetstream: %w", err)
	}

	return &client{
		clusterID: clusterID,
		nc:        nc,
		js:        js,
		auth:      auth,
		consumers: map[string]jetstream.Consumer{},
	}, nil
}

// authFailureWindow is how long NATS can keep rejecting the client's
// credentials before the client reports itself not live. An auth-callout
// restart or a token rotation race clears up within it. Reconnects continue
// either way; the kubelet restarts the agent if the rejections persist.
var authFailureWindow = time.Minute

// authFailureGap restarts the window when no auth failure has been seen for
// this long, so rejections at either end of a long transport outage do not
// add up. It is longer than one reconnect round through the server pool.
const authFailureGap = 30 * time.Second

// connectionLifecycleOptions keeps an established connection reconnecting
// through outages of any length and logs each transition. Without
// MaxReconnects(-1), nats.go closes the connection for good after 60 failed
// reconnect rounds.
func connectionLifecycleOptions(log *logrus.Entry, tracker *authFailureTracker) []nats.Option {
	return []nats.Option{
		nats.MaxReconnects(-1),
		// By default nats.go closes the connection when one server returns the
		// same auth error twice in a row. Bound auth failures by time instead.
		nats.IgnoreAuthErrorAbort(),
		nats.ReconnectErrHandler(func(_ *nats.Conn, err error) {
			if !isAuthError(err) {
				return
			}
			failures, elapsed, newlyExceeded := tracker.record(time.Now())
			fields := logrus.Fields{"authFailures": failures, "since": elapsed.Round(time.Second).String()}
			if newlyExceeded {
				log.WithError(err).WithFields(fields).Error(
					"NATS has rejected credentials for too long; the agent liveness check now fails")
				return
			}
			log.WithError(err).WithFields(fields).Warn("NATS rejected credentials while reconnecting; retrying")
		}),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				log.WithError(err).Warn("Disconnected from NATS; reconnecting")
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			tracker.reset()
			log.WithField("server", nc.ConnectedUrlRedacted()).Info("Reconnected to NATS")
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			if err := nc.LastError(); err != nil {
				log.WithError(err).Error("NATS connection closed; the agent liveness check now fails")
				return
			}
			log.Info("NATS connection closed")
		}),
	}
}

// authFailureTracker measures how long reconnect attempts have been rejected
// for auth reasons since the last successful connect.
type authFailureTracker struct {
	window time.Duration
	gap    time.Duration

	mu       sync.Mutex
	first    time.Time
	last     time.Time
	failures int
	exceeded bool
}

// record notes one auth failure at now. It returns the failure count, the time
// since the first failure, and whether this call is the one that ran out the
// window.
func (t *authFailureTracker) record(now time.Time) (int, time.Duration, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failures > 0 && t.gap > 0 && now.Sub(t.last) > t.gap {
		t.failures, t.exceeded = 0, false
	}
	if t.failures == 0 {
		t.first = now
	}
	t.failures++
	t.last = now
	elapsed := now.Sub(t.first)
	newlyExceeded := !t.exceeded && elapsed >= t.window
	if newlyExceeded {
		t.exceeded = true
	}
	return t.failures, elapsed, newlyExceeded
}

// windowExceeded reports whether auth failures have outlasted the window and
// are still recent. Without a new auth failure for the gap, for example during
// a transport-only outage after the auth service recovers, the window counts
// as stale.
func (t *authFailureTracker) windowExceeded(now time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.exceeded && (t.gap <= 0 || now.Sub(t.last) <= t.gap)
}

func (t *authFailureTracker) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.failures, t.exceeded = 0, false
	t.first, t.last = time.Time{}, time.Time{}
}

func isAuthError(err error) bool {
	return errors.Is(err, nats.ErrAuthorization) ||
		errors.Is(err, nats.ErrAuthExpired) ||
		errors.Is(err, nats.ErrAuthRevoked) ||
		errors.Is(err, nats.ErrAccountAuthExpired)
}

// connectWithRetry calls nats.Connect until it succeeds, the context ends, the
// error cannot be fixed by retrying, or the policy budget runs out. The delay
// between attempts doubles up to maxDelay, with jitter.
func connectWithRetry(
	ctx context.Context,
	log *logrus.Entry,
	policy connectRetryPolicy,
	natsURL string,
	opts []nats.Option,
) (*nats.Conn, error) {
	deadline := time.Now().Add(policy.budget)
	delay := policy.initialDelay
	var lastErr error
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, errors.Join(err, lastErr)
		}
		nc, err := nats.Connect(natsURL, opts...)
		if err == nil {
			if err := ctx.Err(); err != nil {
				nc.Close()
				return nil, err
			}
			if attempt > 1 {
				log.WithField("attempts", attempt).Info("Connected to NATS after retrying")
			}
			return nc, nil
		}
		if isPermanentConnectError(err) {
			return nil, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, fmt.Errorf("gave up after %d attempts over %s: %w", attempt, policy.budget, err)
		}
		lastErr = err
		trace.SpanFromContext(ctx).RecordError(err)
		wait := min(withJitter(delay), remaining)
		log.WithError(err).WithFields(logrus.Fields{
			"attempt": attempt,
			"retryIn": wait.String(),
		}).Warn("NATS connect failed; retrying")

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, errors.Join(ctx.Err(), err)
		case <-timer.C:
		}
		delay = min(delay*2, policy.maxDelay)
	}
}

// withJitter returns a duration between d/2 and d.
func withJitter(d time.Duration) time.Duration {
	half := d / 2
	if half <= 0 {
		return d
	}
	return half + rand.N(half+1) //nolint:gosec // G404: retry jitter does not need a secure random source.
}

// isPermanentConnectError reports errors that a retry against the same
// configuration cannot fix: a server certificate that does not verify, or a
// TLS mismatch between the URL and the server. Auth failures are retried,
// because an auth-callout outage looks the same as a rejected credential.
func isPermanentConnectError(err error) bool {
	if errors.Is(err, nats.ErrSecureConnWanted) || errors.Is(err, nats.ErrSecureConnRequired) {
		return true
	}
	var verifyErr *tls.CertificateVerificationError
	var unknownAuthority x509.UnknownAuthorityError
	var hostnameErr x509.HostnameError
	var invalidErr x509.CertificateInvalidError
	return errors.As(err, &verifyErr) ||
		errors.As(err, &unknownAuthority) ||
		errors.As(err, &hostnameErr) ||
		errors.As(err, &invalidErr)
}

// StatusOK reports whether the NATS connection can still recover. It is false
// once nats.go has closed the connection for good, or while the client is
// disconnected after NATS has rejected its credentials for longer than the
// auth failure window. A connection that is reconnecting through an outage
// still reports true.
func (c *client) StatusOK() bool {
	if c.nc.IsClosed() {
		return false
	}
	return c.auth == nil || !c.auth.windowExceeded(time.Now()) || c.nc.IsConnected()
}

// Name identifies the NATS connection in the agent liveness probe.
func (c *client) Name() string {
	return LivenessCheckName
}
