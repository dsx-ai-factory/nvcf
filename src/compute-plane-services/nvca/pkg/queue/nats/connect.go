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
	"time"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sirupsen/logrus"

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
	opts = append(opts, connectionLifecycleOptions(log)...)

	nc, err := connectWithRetry(ctx, log, defaultConnectRetryPolicy, natsURLOrDefault(natsURL), opts)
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
		consumers: map[string]jetstream.Consumer{},
	}, nil
}

// connectionLifecycleOptions keeps an established connection reconnecting
// through outages of any length and logs each transition. Without
// MaxReconnects(-1), nats.go closes the connection for good after 60 failed
// attempts, about two minutes for a single server.
func connectionLifecycleOptions(log *logrus.Entry) []nats.Option {
	return []nats.Option{
		nats.MaxReconnects(-1),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				log.WithError(err).Warn("Disconnected from NATS; reconnecting")
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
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
	for attempt := 1; ; attempt++ {
		nc, err := nats.Connect(natsURL, opts...)
		if err == nil {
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
// only once nats.go has closed the connection for good; a connection that is
// reconnecting still reports true.
func (c *client) StatusOK() bool {
	return !c.nc.IsClosed()
}

// Name identifies the NATS connection in the agent liveness probe.
func (c *client) Name() string {
	return LivenessCheckName
}
