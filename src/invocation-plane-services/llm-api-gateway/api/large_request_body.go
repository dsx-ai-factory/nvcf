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

package api

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"sync"
	"sync/atomic"

	echo "github.com/labstack/echo/v4"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/config"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/telemetry"
)

// largeBodyRetryAfterSeconds is the Retry-After on the 503 for a full
// reservation. A large request holds its share for its upload and the answer,
// so a short wait lets a retry find a pod with room.
const largeBodyRetryAfterSeconds = 10

// errLargeBodyReservationFull refuses a body over the default limit when the
// pod has no memory reserved for it.
var errLargeBodyReservationFull = echo.NewHTTPError(http.StatusServiceUnavailable, "too many large requests are in progress; retry later")

// errLargeBodyNeedsTooMuchMemory refuses a body over the default limit that
// needs more memory than the whole reservation, for its JSON values or for the
// characters the gateway escapes when it encodes the body's strings again.
var errLargeBodyNeedsTooMuchMemory = echo.NewHTTPError(http.StatusRequestEntityTooLarge, "request body needs more memory than the gateway allows: too many JSON values or characters the gateway escapes")

// errLargeBodyUnauthorized is the internal cause of the reply to a caller that
// did not pass the check before a large read.
var errLargeBodyUnauthorized = errors.New("caller did not pass the check before a large request body")

// largeRequestBodies lets the requests of one function, the listed function,
// send inference request bodies up to a larger limit than the default. The
// function is known only after the body is read, so the gateway first checks
// that the caller may invoke the listed function, and then reads any inference
// body up to the large limit. A body over the default limit for another
// function gets 413 after the read.
type largeRequestBodies struct {
	defaultLimit int64
	largeLimit   int64
	functionID   string
	auth         InvocationAuthClient
	// reservation is the memory, in bytes, set aside for bodies over the
	// default limit. Requests take from it without waiting.
	reservation      *semaphore.Weighted
	reservationBytes int64
}

// newLargeRequestBodies returns nil, which keeps the default limit for every
// request, when no function is listed or there is no client to check callers
// with.
func newLargeRequestBodies(cfg *config.Config, auth InvocationAuthClient) *largeRequestBodies {
	if cfg == nil || cfg.Server.LargeRequestBodyFunctionID == "" || auth == nil {
		return nil
	}
	return &largeRequestBodies{
		defaultLimit:     cfg.Server.MaxRequestBodyBytes,
		largeLimit:       cfg.Server.LargeRequestBodyBytes,
		functionID:       cfg.Server.LargeRequestBodyFunctionID,
		auth:             auth,
		reservation:      semaphore.NewWeighted(cfg.Server.LargeRequestBodyReservationBytes),
		reservationBytes: cfg.Server.LargeRequestBodyReservationBytes,
	}
}

// limitFor returns the body limit for requests to routingKey. Routing keys are
// matched as the gateway routes them: a UUID key in lowercase.
func (l *largeRequestBodies) limitFor(routingKey string) int64 {
	if routingKey == l.functionID {
		return l.largeLimit
	}
	return l.defaultLimit
}

// bufferBody reads an inference request body up to the large limit. For a body
// over the default limit it first checks the caller and then takes the body's
// share of the reservation: by its declared length, or, without one, by the
// large limit once the read passes the default limit, so an admitted request
// can always finish its read. Once read, the share grows to what the body
// needs for its copies at the size its strings grow to and for its JSON
// values. It returns the share for the caller to release, or nil when none was
// taken.
func (l *largeRequestBodies) bufferBody(ctx context.Context, req *http.Request) (*bodyReservation, error) {
	if req == nil || req.Body == nil || req.Body == http.NoBody {
		return nil, nil
	}
	body, size := req.Body, req.ContentLength
	switch {
	case size > l.largeLimit:
		return nil, errBodyTooLargeUnread
	case size >= 0 && size <= l.defaultLimit:
		return nil, bufferRequestBody(req, l.defaultLimit)
	case size < 0:
		head, over, err := readUpTo(req.Body, l.defaultLimit)
		if !over {
			_ = req.Body.Close()
			if err != nil {
				return nil, requestBodyReadError(err)
			}
			setBufferedBody(req, head)
			return nil, nil
		}
		body = readerWithCloser{Reader: io.MultiReader(bytes.NewReader(head), req.Body), Closer: req.Body}
		size = l.largeLimit
	}
	if err := l.authorize(ctx, callerCredential(req)); err != nil {
		return nil, err
	}
	held := l.tryReserve(size)
	if held == nil {
		return nil, errLargeBodyReservationFull
	}
	// Set only now, so a request refused above does not keep what was read.
	req.Body = body
	if err := bufferRequestBody(req, l.largeLimit); err != nil {
		return held, err
	}
	return held, l.reserveForBody(req, held)
}

// authorize asks NVCF whether the caller may invoke the listed function. It
// runs before the gateway reads or reserves memory for a large body, and the
// auth middleware still authorizes the request for the function its body
// names. NVCF reports that a function is degraded only to callers that may
// invoke it, so that answer passes too. A caller that may not invoke it gets
// the 413 that a body for any other function gets.
func (l *largeRequestBodies) authorize(ctx context.Context, credential string) error {
	ctx, span := telemetry.Tracer().Start(ctx, "llm-api-gateway.large_body_auth")
	defer span.End()
	span.SetAttributes(attribute.String("nvcf.function.id", l.functionID))
	_, err := l.auth.AuthorizeInvocation(ctx, credential, l.functionID)
	if err != nil {
		recordAuthError(span, err)
	}
	reply := echo.ErrStatusRequestEntityTooLarge
	switch status.Code(err) {
	case codes.OK, codes.FailedPrecondition:
		return nil
	case codes.PermissionDenied, codes.NotFound:
	default:
		errors.As(nvcfAuthHTTPError(err), &reply)
	}
	return reply.WithInternal(errLargeBodyUnauthorized)
}

// reserveForBody raises the share of a body that has been read to what
// decoding it needs. Decoding a body can take far more memory than its bytes
// when it holds many small values or characters the gateway escapes. It
// returns 413 when that can never fit the reservation, and 503 when it does
// not fit now.
func (l *largeRequestBodies) reserveForBody(req *http.Request, held *bodyReservation) error {
	body, err := captureRequestBody(req)
	if err != nil {
		return err
	}
	need := requestBodyReservation(req, body)
	switch {
	case need > l.reservationBytes:
		return errLargeBodyNeedsTooMuchMemory
	case !held.grow(need):
		return errLargeBodyReservationFull
	}
	return nil
}

// requestBodyReservation is the memory the gateway reserves for a request body
// it has read: room for the copies the gateway makes of the body at its
// re-encoded size, and for its JSON values.
func requestBodyReservation(req *http.Request, body []byte) int64 {
	shape := measureRequestBody(req, body)
	size := int64(len(body))
	if shape.growth > math.MaxInt64-size {
		return math.MaxInt64
	}
	return config.RequestBodyReservationBytes(size+shape.growth, shape.values)
}

// tryReserve takes the share for a body of bodyBytes, or returns nil when the
// reservation does not have it free.
func (l *largeRequestBodies) tryReserve(bodyBytes int64) *bodyReservation {
	weight := config.RequestBodyReservationBytes(bodyBytes, 0)
	if !l.reservation.TryAcquire(weight) {
		return nil
	}
	telemetry.AddUpDownWithContext(context.Background(), telemetry.RequestBodyReservationUsedBytes(), weight)
	held := &bodyReservation{pool: l.reservation, weight: weight}
	held.refs.Store(1)
	return held
}

// bodyReservation is one request's share of the reservation. The middleware
// holds the first reference; code that keeps the body after the handler
// returns takes another. The share goes back when the last one is dropped.
type bodyReservation struct {
	pool   *semaphore.Weighted
	weight int64
	refs   atomic.Int64
}

// grow raises the share to weight without waiting, unless it already holds
// that much. It reports false when the reservation does not have the rest
// free. Only the first holder calls it, before the share is shared.
func (r *bodyReservation) grow(weight int64) bool {
	extra := weight - r.weight
	if extra <= 0 {
		return true
	}
	if !r.pool.TryAcquire(extra) {
		return false
	}
	telemetry.AddUpDownWithContext(context.Background(), telemetry.RequestBodyReservationUsedBytes(), extra)
	r.weight = weight
	return true
}

// retain adds a reference and returns the function that drops it, once.
func (r *bodyReservation) retain() func() {
	if r == nil {
		return func() {}
	}
	r.refs.Add(1)
	var once sync.Once
	return func() { once.Do(r.release) }
}

// release drops a reference.
func (r *bodyReservation) release() {
	if r == nil {
		return
	}
	if r.refs.Add(-1) == 0 {
		telemetry.AddUpDownWithContext(context.Background(), telemetry.RequestBodyReservationUsedBytes(), -r.weight)
		r.pool.Release(r.weight)
	}
}

// largeBodyOutcome names how a request with a body over the default limit
// ended, or returns "" for any other request. bodyErr is the error from the
// body checks, reserved is whether the request took a share of the
// reservation, and statusCode is the final status.
func largeBodyOutcome(bodyErr error, reserved bool, statusCode int) string {
	var httpErr *echo.HTTPError
	switch {
	case errors.Is(bodyErr, errLargeBodyUnauthorized):
		return telemetry.RequestBodyRejectedAuth
	case errors.Is(bodyErr, errLargeBodyReservationFull):
		return telemetry.RequestBodyRejectedReservation
	case errors.Is(bodyErr, errBodyTooLargeUnread):
		return telemetry.RequestBodyRejectedUnread
	case errors.As(bodyErr, &httpErr) && httpErr.Code == http.StatusRequestEntityTooLarge:
		return telemetry.RequestBodyRejectedBuffered
	case !reserved:
		return ""
	case statusCode >= http.StatusInternalServerError:
		return telemetry.RequestBodyCompleted5xx
	case statusCode >= http.StatusBadRequest:
		return telemetry.RequestBodyCompleted4xx
	default:
		return telemetry.RequestBodyCompleted2xx
	}
}

// recordLargeRequestBody counts and logs a request with a body over the
// default limit. bodyBytes is the body size, the declared length when the
// body was not read, or -1 when neither is known. A full reservation logs at
// warn, because operators may need to resize it.
func recordLargeRequestBody(ctx context.Context, outcome string, bodyBytes int64, statusCode int) {
	telemetry.RecordRequestBodyLarge(ctx, outcome, bodyBytes)
	log := telemetry.Logger(ctx).Info()
	if outcome == telemetry.RequestBodyRejectedReservation {
		log = telemetry.Logger(ctx).Warn()
	}
	if bodyBytes >= 0 {
		log = log.Int64("content_length", bodyBytes)
	}
	log.Str("outcome", outcome).
		Str("size", telemetry.RequestBodySizeBucket(bodyBytes)).
		Int("status", statusCode).
		Msg("large request body")
}

type readerWithCloser struct {
	io.Reader
	io.Closer
}
