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

package nvcf

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"time"

	"github.com/cenkalti/backoff/v4"
	"go.uber.org/zap"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/auth"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/proto/nvcf"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/token"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/utils"
)

func (c *Client) ConnectIndefinitely(ctx context.Context) (context.Context, error) {
	ctx, cancelFunc := context.WithCancel(ctx)
	context.AfterFunc(ctx, func() {
		zap.L().Warn("connection loop exiting", zap.Error(ctx.Err()))
	})
	err := backoff.Retry(func() error {
		return c.connect(ctx)
	}, backoff.WithContext(backoff.NewExponentialBackOff(backoff.WithMaxElapsedTime(5*time.Minute)), ctx))
	if err != nil {
		cancelFunc()
		return ctx, err
	}

	// keep trying to reconnect indefinitely
	go func() {
		defer cancelFunc() // indicate to the caller that the background connection loop has exited
		for ctx.Err() == nil {
			maxElapsed := c.waitForReconnect(ctx)
			if err := c.reconnect(ctx, maxElapsed); err != nil {
				zap.L().Error("failed to reconnect to NVCF", zap.Error(err))
				return
			}
		}
	}()

	return ctx, nil
}

// sleepWithContext is replaced in tests.
var sleepWithContext = utils.SleepWithContext

// waitForReconnect sleeps until it is time to reconnect and returns how long the reconnect may
// retry (see retryBudget).
func (c *Client) waitForReconnect(ctx context.Context) time.Duration {
	token, err := c.NvcfTokenProvider.Token()
	if err == nil && token.Valid() {
		// somewhere between 20-30 minutes, but shorter if expiry is earlier
		// in practice the expiry is 3 hours
		sleepDuration := time.Duration(rand.Intn(10*60)+20*60) * time.Second
		if expiresIn := time.Until(token.Expiry); expiresIn < sleepDuration {
			sleepDuration = time.Duration(expiresIn.Seconds()*0.9) * time.Second
		}
		sleepWithContext(ctx, sleepDuration)
		// A mounted token may have rotated during the sleep: size the retry budget from the
		// credential that the reconnect will present.
		return c.reconnectBudget()
	}
	return retryBudget(token, err)
}

// reconnectBudget reads the current credential and returns its retry budget.
func (c *Client) reconnectBudget() time.Duration {
	return retryBudget(c.NvcfTokenProvider.Token())
}

// retryBudget is how long a reconnect may retry with token: until it expires, or five minutes
// when it cannot be read or has already expired.
func retryBudget(token *oauth2.Token, err error) time.Duration {
	maxElapsed := 5 * time.Minute
	if err == nil && token != nil {
		maxElapsed = time.Until(token.Expiry)
	}
	if maxElapsed <= 0 {
		maxElapsed = 5 * time.Minute
	}
	return maxElapsed
}

// reconnectPause separates two reconnect budgets, so a budget shorter than the first backoff
// interval (a token about to expire) cannot turn into a tight loop.
const reconnectPause = time.Second

// reconnect retries connect for maxElapsed. A legacy token cannot be renewed once its budget
// is spent, so the error ends the loop. The kubelet rotates a mounted token, so on the
// delegated path a budget spent on transient errors or on an unreadable local token starts a
// new one from the current token while ctx is live. NVCF rejecting a mounted token ends the
// loop at once, as an error does on the legacy path: rotation does not fix a revoked or
// misbound identity, and the restarted worker gets the initial connect window again.
func (c *Client) reconnect(ctx context.Context, maxElapsed time.Duration) error {
	for {
		rejected := false
		err := backoff.Retry(func() error {
			// Read the credential once and send exactly that token: gRPC reports a failing
			// per-RPC credential as Unauthenticated, which must not pass for a rejection by NVCF.
			tok, err := c.NvcfTokenProvider.Token()
			if err != nil {
				return fmt.Errorf("read NVCF credential: %w", err)
			}
			err = c.connectWith(ctx, oauth2.StaticTokenSource(tok))
			if c.delegatedToken && isCredentialRejection(err) && time.Now().Before(tok.Expiry) {
				// NVCF refused a mounted token that has not expired; retrying it cannot help.
				// An expired one stays retryable: the kubelet may not have rotated it yet.
				rejected = true
				return backoff.Permanent(err)
			}
			return err
		}, backoff.WithContext(backoff.NewExponentialBackOff(backoff.WithMaxElapsedTime(maxElapsed)), ctx))
		if err == nil || !c.delegatedToken || ctx.Err() != nil || rejected {
			return err
		}
		sleepWithContext(ctx, reconnectPause)
		maxElapsed = c.reconnectBudget()
		zap.L().Warn("NVCF reconnect budget spent; retrying with the current mounted token",
			zap.String("instanceId", c.instanceId), zap.String("functionId", c.functionId),
			zap.String("functionVersionId", c.functionVersionId), zap.Duration("budget", maxElapsed), zap.Error(err))
	}
}

// isCredentialRejection reports whether NVCF refused the credential itself.
func isCredentialRejection(err error) bool {
	s, ok := status.FromError(err) // also finds a status wrapped with %w
	return ok && (s.Code() == codes.Unauthenticated || s.Code() == codes.PermissionDenied)
}

func (c *Client) connect(ctx context.Context) error {
	return c.connectWith(ctx, c.NvcfTokenProvider)
}

// connectWith sends the connect request with credentials from ts.
func (c *Client) connectWith(ctx context.Context, ts oauth2.TokenSource) error {
	zap.L().Info("connecting to NVCF")
	if ctx.Err() != nil {
		// Don't bother
		return ctx.Err()
	}
	connected, err := c.Client.ConnectOnce(ctx, &pb.WorkerConnect{
		InstanceId:        c.instanceId,
		FunctionId:        c.functionId,
		FunctionVersionId: c.functionVersionId,
	}, auth.GrpcTokenFromSource(ts, c.delegatedToken))
	if err != nil {
		return fmt.Errorf("failed to send connect request to NVCF: %w", err)
	}
	if connected.ConnectedRegion == "" {
		return fmt.Errorf("nvcf did not respond with a connected region")
	}
	c.updateConnectedRegions(connected.ConnectedRegion, connected.OtherRegions)
	if c.delegatedToken {
		// The mounted token source stays the credential for the life of the process. It re-reads
		// the file on each call, so kubelet rotation is picked up; NVCF issues no replacement
		// token on this path and nothing is persisted.
		zap.L().Info("connected to NVCF", zap.String("instanceId", c.instanceId),
			zap.String("functionId", c.functionId), zap.String("functionVersionId", c.functionVersionId),
			zap.String("region", connected.ConnectedRegion), zap.Strings("secondaryRegions", connected.OtherRegions))
		return nil
	}
	oauthToken := &oauth2.Token{
		AccessToken: connected.NvcfWorkerToken,
		Expiry:      connected.Expiration.AsTime(),
	}
	if !oauthToken.Valid() {
		return errors.New("invalid worker token response from nvcf api")
	}
	go func() {
		tokenFile := filepath.Join(c.sharedConfigDir, cachedNvcfTokenFilename)
		err = token.CacheToken(tokenFile, oauthToken)
		if err != nil {
			zap.L().Error("failed to cache new NVCF token", zap.Error(err))
		}
	}()
	c.NvcfTokenProvider.SetTokenSource(oauth2.StaticTokenSource(oauthToken))
	zap.L().Info("connected to NVCF", zap.String("region", connected.ConnectedRegion), zap.Strings("secondaryRegions", connected.OtherRegions))
	return nil
}
