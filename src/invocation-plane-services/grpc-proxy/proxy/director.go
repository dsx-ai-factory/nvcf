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
package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	nverrors "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/errors"
	"github.com/go-chi/cors"
	"github.com/google/uuid"
	"github.com/jellydator/ttlcache/v3"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"nvcf-grpc-proxy/proxy/consts"
	"nvcf-grpc-proxy/proxy/eventledger"
	"nvcf-grpc-proxy/proxy/invocation"
	"nvcf-grpc-proxy/proxy/metrics"
	"nvcf-grpc-proxy/proxy/middleware"
	"nvcf-grpc-proxy/proxy/worker"
)

type FunctionInvoker interface {
	InvokeStatefulFunction(ctx context.Context, conn net.Conn, clientAuth, functionId, functionVersionId string, existingRequestId *uuid.UUID, onWorkerAuthSet func(invocation.WorkerAuth)) (invocation.Result, context.CancelFunc, error)
}

type workerAuthInfo struct {
	requestId         uuid.UUID
	functionId        string
	functionVersionId string
	// callerNcaId is the caller authenticated when the session was set up or rejoined.
	callerNcaId string
	isRejoin    bool
	// setupStartedAt is when the client's request began setting up the
	// session, before authentication and dispatch.
	setupStartedAt time.Time
	// mintedAt lets a CONNECT report how old the token was when it arrived,
	// which is the headroom against the acquisition wait.
	mintedAt time.Time
	// acquisitionWait is the wait the caller asked for, when longer than
	// consts.Timeout. Zero means consts.Timeout. Reported only; acquireBy is
	// what is enforced. See requestedAcquisitionWait.
	acquisitionWait time.Duration
	// acquireBy is when this token and its pending worker connection stop
	// being valid. Both are given this one deadline so neither outlives the
	// other: a worker never holds a valid token for a slot that has gone, and
	// a caller never waits on a slot no worker can claim. It is brought
	// forward while no request is waiting; see StreamDirector's onAbandoned.
	acquireBy time.Time
	// requestedAcquireBy is the deadline the session was opened with.
	requestedAcquireBy time.Time
}

// issuedTokenInfo is diagnostic only. It outlives the auth entry so a rejected
// CONNECT can distinguish a token that expired from one this pod never issued.
// It grants nothing: authentication still reads workerAuth exclusively.
type issuedTokenInfo struct {
	mintedAt time.Time
}

// pendingWorkInfo identifies a stateful work request this pod has issued a
// worker token for but has not yet seen a CONNECT for. The token lives only in
// this pod's memory, so if the pod goes away the queued request can never
// authenticate; the entry is what lets shutdown find it and drop it.
type pendingWorkInfo struct {
	functionVersionId string
}

// pendingWorkPurger removes a queued stateful work request. Implemented by the
// function invoker and asserted optionally, so an invoker that cannot reach the
// work queue (tests, alternative implementations) simply skips the purge.
type pendingWorkPurger interface {
	PurgePendingWork(ctx context.Context, requestId uuid.UUID, functionVersionId string) error
}

// departurePurgeConcurrency bounds how many client-departure purges may be in
// flight at once.
//
// One goroutine per abandoned request is unbounded by construction, and the
// saturation this change exists to fix is exactly when abandonment is highest,
// so the remedy could itself flood the work queue. Purging is an optimisation:
// when the budget is exhausted the work is left for the shutdown purge rather
// than queued behind a semaphore, so a burst sheds load instead of amplifying
// it.
const departurePurgeConcurrency = 32

// departurePurgeTimeout is deliberately shorter than consts.Timeout. Nothing is
// waiting on this call, and holding a slot for thirty seconds against a work
// queue that is already struggling is the opposite of what it is for.
const departurePurgeTimeout = 5 * time.Second

type StreamDirector struct {
	shuttingDown *atomic.Bool
	// Bounds in-flight departure purges. See departurePurgeConcurrency.
	departurePurges chan struct{}
	workerAuth      *ttlcache.Cache[string, workerAuthInfo]  // auth -> request + function info
	issuedTokens    *ttlcache.Cache[string, issuedTokenInfo] // diagnostic only, see issuedTokenInfo
	pendingWork     *ttlcache.Cache[uuid.UUID, pendingWorkInfo]
	// Tokens whose client slot closed before a worker used them. See RegisterWorker.
	departedTokens  *ttlcache.Cache[string, struct{}]
	workers         *ttlcache.Cache[workerConnectionKey, *worker.WorkerConnection]
	functionInvoker FunctionInvoker
	cors            *cors.Cors
	eventLedger     *eventledger.Publisher
	// Request IDs of disconnected sessions being watched for their end. See
	// watchSessionEnd.
	sessionWatches sync.Map
	sessionEndPoll time.Duration
	// How long a registration may be absent, before it was ever seen, without
	// the session being treated as ended.
	sessionRegistrationGrace time.Duration
	sessionEndWatchLimit     time.Duration
	watchCtx                 context.Context
	stopWatches              context.CancelFunc
}

// How often a disconnected session is checked for whether it can still be
// rejoined, and how long it is watched at most.
const (
	defaultSessionEndPoll       = 10 * time.Second
	defaultSessionEndWatchLimit = 9 * time.Hour
	// The worker may attach before it has published the session registration.
	// An absent registration is only an ended session once it has been seen,
	// or once this long has passed without it appearing.
	defaultSessionRegistrationGrace = 2 * time.Minute
)

var errShuttingDown = errors.New("proxy is shutting down")

// workerConnectionKey
// when a worker connects back to the proxy (this service), it sends a request id and an auth token
// specific to the connection it wants to form. Since multiple connections are allowed per request
// ID we use the connection specific token to differentiate.
type workerConnectionKey struct {
	requestId       uuid.UUID
	workerAuthToken string
	// function information does not add uniqueness to the key; it is only used for logging context
	functionId        string
	functionVersionId string
}

func NewStreamDirector(functionInvoker FunctionInvoker) *StreamDirector {
	workerAuthCache := ttlcache.New(
		// no point in the auth being valid past the client timeout
		ttlcache.WithTTL[string, workerAuthInfo](consts.Timeout),
		ttlcache.WithDisableTouchOnHit[string, workerAuthInfo](),
	)
	go workerAuthCache.Start()

	// Diagnostic record of issued tokens, deliberately outliving the auth
	// entry so a 403 can distinguish expired from never-issued. Bounded in
	// size so it cannot grow without limit.
	issuedTokenCache := ttlcache.New(
		ttlcache.WithTTL[string, issuedTokenInfo](issuedTokenRetention),
		ttlcache.WithCapacity[string, issuedTokenInfo](issuedTokenCacheCapacity),
		ttlcache.WithDisableTouchOnHit[string, issuedTokenInfo](),
	)
	go issuedTokenCache.Start()

	// Sessions waiting on a worker CONNECT. Retention is deliberately much
	// longer than the token TTL: the point is to still know about a request
	// whose token has already aged out, because that request is still sitting
	// in the work queue. Bounded so it cannot grow without limit.
	pendingWorkCache := ttlcache.New(
		// Deliberately reuses the issued-token retention and capacity rather
		// than introducing its own. This tracks the same population from the
		// same call site, and the codebase does not need another timeout.
		ttlcache.WithTTL[uuid.UUID, pendingWorkInfo](issuedTokenRetention),
		ttlcache.WithCapacity[uuid.UUID, pendingWorkInfo](issuedTokenCacheCapacity),
		ttlcache.WithDisableTouchOnHit[uuid.UUID, pendingWorkInfo](),
	)
	go pendingWorkCache.Start()

	// Lives as long as the token it shadows, so a worker presenting that token
	// can always be recognised as arriving after its client left. Entries are
	// given the token's own deadline explicitly.
	departedTokenCache := ttlcache.New(
		ttlcache.WithTTL[string, struct{}](consts.Timeout),
		ttlcache.WithDisableTouchOnHit[string, struct{}](),
	)
	go departedTokenCache.Start()

	// Set immediately before DeleteAll in Close so the eviction handler can
	// report shutdown rather than attributing a drain to a client or worker.
	shuttingDown := &atomic.Bool{}

	// Assigned once the director exists. Eviction is the only place that can
	// tell queued work is genuinely abandoned: a worker-connection entry is
	// shared by every RPC on a connection with the same function routing, so
	// no single request's cancellation means nobody is waiting.
	var purgeDepartedClientWork func(uuid.UUID, string)
	// Assigned with purgeDepartedClientWork, for the same reason.
	var director *StreamDirector

	cache := ttlcache.New(
		ttlcache.WithTTL[workerConnectionKey, *worker.WorkerConnection](consts.Timeout),
		ttlcache.WithLoader(ttlcache.NewSuppressedLoader(
			ttlcache.LoaderFunc[workerConnectionKey, *worker.WorkerConnection](func(c *ttlcache.Cache[workerConnectionKey, *worker.WorkerConnection], k workerConnectionKey) *ttlcache.Item[workerConnectionKey, *worker.WorkerConnection] {
				ttlUpdateLock := sync.Mutex{}
				// hold this lock while we're inserting the new connection in case onActive or onInactive gets called before the loader func returns
				ttlUpdateLock.Lock()
				defer ttlUpdateLock.Unlock()
				// The pending connection expires with the token that may
				// claim it. Without a token it keeps the cache default;
				// callers that know the token has expired expire the slot
				// themselves. acquireBy is guarded by ttlUpdateLock once
				// the connection is shared; requestedAcquireBy never changes.
				var callerNcaId string
				var acquisitionWait time.Duration
				var acquireBy, requestedAcquireBy time.Time
				if auth := workerAuthCache.Get(k.workerAuthToken); auth != nil {
					callerNcaId = auth.Value().callerNcaId
					acquisitionWait = auth.Value().acquisitionWait
					acquireBy = auth.Value().acquireBy
					requestedAcquireBy = auth.Value().requestedAcquireBy
				}
				// The default wait, read once: it bounds what a session
				// nobody waits on any more may hold.
				defaultWait := consts.Timeout
				ttlUntilAcquireBy := func() time.Duration {
					if acquireBy.IsZero() {
						return ttlcache.DefaultTTL
					}
					return ttlUntil(acquireBy)
				}
				onActive := func() {
					// when a connection becomes active take manual control of the ttl.
					// we will be notified when the function shuts down or goes idle.
					ttlUpdateLock.Lock()
					defer ttlUpdateLock.Unlock()
					v := c.Get(k, ttlcache.WithLoader[workerConnectionKey, *worker.WorkerConnection](nil))
					if v == nil {
						zap.L().Error("tried setting connection function active but it was missing from the ttl cache", zap.Stringer("request id", k.requestId))
						return
					}
					c.Set(k, v.Value(), ttlcache.NoTTL)
				}
				// cleanup is the one timer that evicts this connection and
				// its token at a deadline that moved earlier. Guarded by
				// ttlUpdateLock.
				var cleanup *time.Timer
				// scheduleCleanup evicts expired entries just after the
				// latest of the given expiries. ttlcache does not reschedule
				// its own cleanup when an expiry moves earlier, so without
				// this the eviction, and the purge it drives, would wait for
				// the old deadline. The expiries are read back from the cache
				// because Set stamps them a little after the TTL was worked
				// out, and a timer that fired before them would evict
				// nothing. Call it holding ttlUpdateLock.
				scheduleCleanup := func(expiries ...time.Time) {
					if cleanup != nil {
						cleanup.Stop()
					}
					var due time.Time
					for _, e := range expiries {
						if e.After(due) {
							due = e
						}
					}
					cleanup = time.AfterFunc(time.Until(due)+time.Millisecond, func() {
						c.DeleteExpired()
						workerAuthCache.DeleteExpired()
					})
				}
				// limitToken keeps the token valid no longer than limit and
				// returns its expiry, or the zero time if it is already gone.
				limitToken := func(limit time.Time) time.Time {
					auth := workerAuthCache.Get(k.workerAuthToken)
					if auth == nil {
						return time.Time{}
					}
					info := auth.Value()
					info.acquireBy = limit
					return workerAuthCache.Set(k.workerAuthToken, info, ttlUntil(limit)).ExpiresAt()
				}
				onInactive := func() {
					// shut down connections that have gone idle.
					// OnEviction will close connections deleted from the cache.
					zap.L().Info("connection going inactive, removing from cache",
						zap.Stringer("request_id", k.requestId))
					ttlUpdateLock.Lock()
					defer ttlUpdateLock.Unlock()
					// The client is gone, so its token is held no longer than
					// a default token. Otherwise a worker arriving late could
					// still claim it and hold a slot for the rest of a long
					// wait. Harmless once a worker has attached: the CONNECT
					// consumed the token.
					if limit := time.Now().Add(defaultWait); !acquireBy.IsZero() && acquireBy.After(limit) {
						acquireBy = limit
						if expiresAt := limitToken(limit); !expiresAt.IsZero() {
							scheduleCleanup(expiresAt)
						}
					}
					// Marked before the delete so a worker can never see the slot gone
					// without the mark.
					departedTokenCache.Set(k.workerAuthToken, struct{}{}, ttlUntilAcquireBy())
					c.Delete(k)
				}
				// moveDeadline gives a pending connection and its token a new
				// deadline. Call it holding ttlUpdateLock.
				moveDeadline := func(to time.Time) bool {
					v := c.Get(k,
						ttlcache.WithLoader[workerConnectionKey, *worker.WorkerConnection](nil),
						ttlcache.WithDisableTouchOnHit[workerConnectionKey, *worker.WorkerConnection]())
					if v == nil || v.Value().EverConnected() || to.Equal(acquireBy) {
						return false
					}
					acquireBy = to
					slot := c.Set(k, v.Value(), ttlUntil(acquireBy))
					if slot != v {
						// Evicted between the lookup and the Set, which put
						// it back as a new entry. That eviction closes and
						// reports it, so remove it again; OnEviction ignores
						// whichever of the two evictions comes second.
						c.Delete(k)
						return false
					}
					expiries := []time.Time{slot.ExpiresAt()}
					if tokenExpiresAt := limitToken(acquireBy); !tokenExpiresAt.IsZero() {
						expiries = append(expiries, tokenExpiresAt)
					}
					scheduleCleanup(expiries...)
					return true
				}
				expirePending := func() {
					ttlUpdateLock.Lock()
					defer ttlUpdateLock.Unlock()
					moveDeadline(time.Now())
				}
				onAbandoned := func() {
					// Every RPC that was waiting has gone, but the client
					// connection may still send another, so the session is
					// not ended here. It keeps waiting no longer than a
					// default session would, which bounds what an abandoned
					// long wait holds to what any session held before.
					ttlUpdateLock.Lock()
					defer ttlUpdateLock.Unlock()
					limit := time.Now().Add(defaultWait)
					if acquireBy.IsZero() || !acquireBy.After(limit) || !moveDeadline(limit) {
						return
					}
					zap.L().Info("no request is waiting for the worker any more, shortening the acquisition wait",
						zap.Stringer("request_id", k.requestId),
						zap.String("function_id", k.functionId),
						zap.String("function_version_id", k.functionVersionId),
						zap.Duration("remaining_wait", defaultWait))
				}
				onRejoined := func() {
					// A request is waiting again, so the wait the session
					// was opened with applies again.
					ttlUpdateLock.Lock()
					defer ttlUpdateLock.Unlock()
					if acquireBy.IsZero() || !requestedAcquireBy.After(acquireBy) || !moveDeadline(requestedAcquireBy) {
						return
					}
					zap.L().Info("a request is waiting for the worker again, restoring the acquisition wait",
						zap.Stringer("request_id", k.requestId),
						zap.String("function_id", k.functionId),
						zap.String("function_version_id", k.functionVersionId),
						zap.Duration("acquisition_wait", acquisitionWaitOrDefault(acquisitionWait)))
				}
				newWorkerConnection := worker.NewWorkerConnection(k.requestId, k.functionId, k.functionVersionId, onActive, onInactive)
				newWorkerConnection.CallerNcaId = callerNcaId
				newWorkerConnection.AcquisitionWait = acquisitionWait
				newWorkerConnection.SetWaiterHooks(onAbandoned, onRejoined)
				newWorkerConnection.SetExpireHook(expirePending)
				// the new connection gets inserted here, not by the return value of the loader func.
				// this has the happy side effect that we are still holding the ttl update lock.
				conn, connAlreadyExisted := c.GetOrSet(k, newWorkerConnection,
					ttlcache.WithTTL[workerConnectionKey, *worker.WorkerConnection](ttlUntilAcquireBy()))
				if connAlreadyExisted {
					zap.L().Error("worker conn already present in cache, closing new worker conn", zap.Stringer("request id", k.requestId))
					_ = newWorkerConnection.Close()
				} else {
					// Counted here rather than at dial so the open and close
					// counts balance: eviction fires for every entry that
					// makes it into the cache.
					metrics.WorkerConnectionOpenedTotal.Inc()
					metrics.WorkerConnectionsActive.Inc()
				}
				return conn
			}), nil)),
	)
	cache.OnEviction(func(ctx context.Context, reason ttlcache.EvictionReason, i *ttlcache.Item[workerConnectionKey, *worker.WorkerConnection]) {
		wc := i.Value()
		if !wc.MarkEvicted() {
			// Put back by a deadline change that raced this connection's
			// first eviction, which already closed and reported it.
			return
		}
		reasonStr := resolveCloseReason(reason, wc, shuttingDown.Load())
		closedAt := wc.ClosedAt()
		if closedAt.IsZero() {
			// No transport-level close was stamped, so this eviction is the
			// first thing that noticed. Attribute it to now rather than
			// leaving the field empty.
			closedAt = time.Now()
		}
		// held_for is now measured to the close itself rather than to whenever
		// this callback ran. The callback can lag the close, so the old value
		// was the tunnel's lifetime plus an unknown amount of cache latency,
		// which is precisely the error that makes cross-component correlation
		// hard. Where no close was stamped the fallback above reproduces the
		// previous behaviour exactly.
		heldFor := closedAt.Sub(wc.CreatedAt)
		closeInfo := worker.ClassifyCloseError(wc.CloseError())

		metrics.WorkerConnectionClosedTotal.WithLabelValues(reasonStr).Inc()
		metrics.WorkerConnectionCloseCodeTotal.WithLabelValues(closeInfo.Code).Inc()
		metrics.WorkerConnectionsActive.Dec()
		metrics.WorkerConnectionDurationSeconds.Observe(heldFor.Seconds())

		// Promoted from debug to info: this is the only place the proxy records
		// WHY it dropped a worker tunnel, and that question is routinely asked
		// during incidents. At debug it was unavailable in production exactly
		// when it was needed. The message text is unchanged so existing log
		// searches keep working.
		logFields := []zap.Field{
			zap.Stringer("request_id", i.Key().requestId),
			zap.String("eviction_reason", reasonStr),
			zap.String("raw_eviction_reason", mapEvictionReason(reason)),
			zap.Duration("held_for", heldFor),
			// Explicit timestamps: the eviction callback can run measurably
			// after the transport went away, so the log line's own timestamp
			// cannot be used to correlate against other components.
			zap.Time("opened_at", wc.CreatedAt),
			zap.Time("closed_at", closedAt),
			// What the transport reported, as opposed to which side tore down.
			zap.String("close_code", closeInfo.Code),
			zap.String("local_timeout", localTimeoutFor(reasonStr, closeInfo.Code)),
			// The worker_cache_ttl budget, so an acquisition expiry shows how
			// long the caller was allowed to wait.
			zap.Duration("acquisition_wait", acquisitionWaitOrDefault(wc.AcquisitionWait)),
		}
		if closeInfo.Detail != "" {
			logFields = append(logFields, zap.String("close_detail", closeInfo.Detail))
		}
		if closeInfo.Remote != nil {
			// Only QUIC tells us this. Absence means unknown, not local.
			logFields = append(logFields, zap.Bool("closed_by_peer", *closeInfo.Remote))
		}
		logFields = append(logFields,
			zap.String("function_id", wc.FunctionId),
			zap.String("function_version_id", wc.FunctionVersionId))

		zap.L().Info("worker connection cache eviction triggered", logFields...)

		// The eviction context is the cache's own, not the session's, so this
		// span has no parent to attach to. It carries the request id as an
		// attribute so a dropped session can still be correlated in tracing
		// without grepping logs. Name follows the service.operation convention
		// in AGENTS.md and must stay stable so dashboards do not break.
		_, span := otel.GetTracerProvider().Tracer("proxy-tracer").Start(ctx, "grpc-proxy.worker_connection_cache_eviction",
			trace.WithAttributes(
				attribute.Stringer("request_id", i.Key().requestId),
				attribute.String("eviction_reason", reasonStr),
				attribute.Float64("held_for_seconds", heldFor.Seconds()),
				attribute.String("close_code", closeInfo.Code),
				attribute.String("close_detail", closeInfo.Detail),
				attribute.String("local_timeout", localTimeoutFor(reasonStr, closeInfo.Code)),
				attribute.Float64("acquisition_wait_seconds", acquisitionWaitOrDefault(wc.AcquisitionWait).Seconds()),
				attribute.String("closed_at", closedAt.Format(time.RFC3339Nano)),
				attribute.String("function_id", wc.FunctionId),
				attribute.String("function_version_id", wc.FunctionVersionId),
			))
		span.End()

		if event, ok := attachmentEndEvent(wc, reasonStr, closedAt, heldFor, closeInfo.Code); ok && director != nil {
			director.eventLedger.Publish(ctx, event)
			// Either side can leave first. The registration says if the
			// session is over.
			if reasonStr == metrics.CloseReasonClientClosed || reasonStr == metrics.CloseReasonWorkerClosed {
				director.watchSessionEnd(wc)
			}
		}

		// Purge here rather than when a request is cancelled. This fires once
		// for the shared entry, however many requests shared it.
		//
		// Eviction is usually not the TTL. The client connection closing runs
		// onInactive, which deletes the entry, so in practice this fires the
		// moment the client goes away, well inside the timeout. That is still
		// the right moment, since the entry is per connection and routing and
		// its client is gone, but it means the purge rate tracks client
		// disconnects rather than the slower TTL, which is what the bound
		// below exists to contain.
		//
		// Scheduled rather than run inline: ttlcache invokes eviction
		// callbacks synchronously, so doing the queue calls here would stall
		// eviction of every other entry behind this one, and with it the
		// connection closes that eviction drives.
		if !wc.EverConnected() && purgeDepartedClientWork != nil {
			purgeDepartedClientWork(i.Key().requestId, i.Key().functionVersionId)
		}

		_ = wc.Close()
	})
	go cache.Start()

	director = &StreamDirector{
		workers:         cache,
		shuttingDown:    shuttingDown,
		departurePurges: make(chan struct{}, departurePurgeConcurrency),
		issuedTokens:    issuedTokenCache,
		pendingWork:     pendingWorkCache,
		departedTokens:  departedTokenCache,
		workerAuth:      workerAuthCache,
		functionInvoker: functionInvoker,
		cors:            cors.New(middleware.DefaultCorsOptions),
	}
	director.sessionEndPoll = defaultSessionEndPoll
	director.sessionRegistrationGrace = defaultSessionRegistrationGrace
	director.sessionEndWatchLimit = defaultSessionEndWatchLimit
	director.watchCtx, director.stopWatches = context.WithCancel(context.Background())
	// Closed over by the eviction handler above, which runs before this
	// returns only if an entry is evicted during construction, which cannot
	// happen: the cache is empty until the director serves a request.
	purgeDepartedClientWork = director.purgeDepartedClientWork
	return director
}

// Timer names reported in local_timeout. Only the proxy's own timers can be
// named here.
const (
	localTimeoutNone           = ""
	localTimeoutWorkerCacheTTL = "worker_cache_ttl"
	localTimeoutTransportIdle  = "transport_idle"
	localTimeoutQUICIdle       = "quic_idle"
)

// localTimeoutFor names which of the proxy's own timers fired, where one did.
//
// Deliberately conservative. Timers owned by other components on the path
// cannot be identified from here, and guessing at them would be worse than
// saying nothing: close_code still characterises those cases. An empty result
// means "not one of ours", not "no timer".
func localTimeoutFor(evictionReason, closeCode string) string {
	if evictionReason == metrics.CloseReasonTTLExpired {
		// The pending worker connection's acquisition wait: consts.Timeout,
		// or longer when the caller sent nvcf-poll-seconds.
		return localTimeoutWorkerCacheTTL
	}
	switch closeCode {
	case worker.CloseCodeQUICIdleTimeout:
		// quic-go's MaxIdleTimeout. Either endpoint can own this, so it is
		// named but not attributed.
		return localTimeoutQUICIdle
	case worker.CloseCodeTimeout:
		// The HTTP/1 and HTTP/2 transports are configured with consts.Timeout
		// for idle, read and write. A bare net timeout on this path is one of
		// those.
		return localTimeoutTransportIdle
	}
	return localTimeoutNone
}

// resolveCloseReason turns a ttlcache eviction into something actionable.
// EvictionReasonDeleted on its own is ambiguous: it covers the client hanging
// up, the worker hanging up, and a proxy drain. Whoever initiated the teardown
// records an origin on the connection first, so prefer that.
func resolveCloseReason(reason ttlcache.EvictionReason, wc *worker.WorkerConnection, shuttingDown bool) string {
	mapped := mapEvictionReason(reason)
	if mapped != metrics.CloseReasonDeleted {
		return mapped
	}
	if shuttingDown {
		return metrics.CloseReasonShutdown
	}
	if origin := wc.CloseOrigin(); origin != "" {
		return origin
	}
	// A delete with no recorded origin means a teardown path is missing
	// instrumentation. Left distinguishable on purpose so it is visible.
	return metrics.CloseReasonDeleted
}

func mapEvictionReason(reason ttlcache.EvictionReason) string {
	switch reason {
	case ttlcache.EvictionReasonExpired:
		return metrics.CloseReasonTTLExpired
	case ttlcache.EvictionReasonDeleted:
		return metrics.CloseReasonDeleted
	case ttlcache.EvictionReasonCapacityReached:
		return metrics.CloseReasonCapacity
	default:
		return metrics.CloseReasonUnknown
	}
}

const (
	// issuedTokenRetention is how long the diagnostic record of an issued
	// token is kept. Comfortably longer than maxAcquisitionWait so an expired
	// token is still recognisable as one we issued.
	issuedTokenRetention = 15 * time.Minute
	// issuedTokenCacheCapacity bounds the diagnostic cache.
	issuedTokenCacheCapacity = 50000
)

// purgeDepartedClientWork drops the queued work for a request whose client
// stopped waiting before any worker attached.
//
// This is the trigger the evidence points at. A worker auth token is valid for
// consts.Timeout, the same budget after which the client is sent a gateway
// timeout, so the two are matched by design. Under load the work sits in the
// queue well past that: measured token age at CONNECT ran to 30-60s against a
// 30s budget. Every one of those is fetched, occupies a worker slot, attempts
// a CONNECT and is correctly rejected, for a client that has already given up.
//
// Left queued they are still delivered, and it is that delivery, not the
// rejection, that keeps a saturated function at zero goodput. Dropping them
// here removes work that provably cannot be served while leaving every live
// request untouched, since a session that reaches this point has no client.
func (s *StreamDirector) purgeDepartedClientWork(requestId uuid.UUID, functionVersionId string) {
	purger, ok := s.functionInvoker.(pendingWorkPurger)
	if !ok {
		metrics.PendingWorkPurgeSkippedTotal.WithLabelValues(metrics.PurgeSkipUnsupported).Inc()
		return
	}
	// Shutdown runs its own purge over everything still pending, so starting
	// more work here would duplicate that and race it to the same subjects.
	if s.shuttingDown.Load() {
		metrics.PendingWorkPurgeSkippedTotal.WithLabelValues(metrics.PurgeSkipShuttingDown).Inc()
		return
	}
	// Budget is taken here, on the caller's goroutine, so an exhausted budget
	// costs nothing and no goroutine is created for work that will not run.
	select {
	case s.departurePurges <- struct{}{}:
	default:
		// Leave the entry pending so the shutdown purge still knows about it,
		// and shed rather than pile more calls onto a queue that is evidently
		// already under strain.
		metrics.PendingWorkPurgeSkippedTotal.WithLabelValues(metrics.PurgeSkipBudgetExhausted).Inc()
		return
	}
	go func() {
		defer func() { <-s.departurePurges }()
		s.runDeparturePurge(purger, requestId, functionVersionId)
	}()
}

// runDeparturePurge performs the queue call. Separated from the scheduling
// above so the caller, which is the cache eviction path, never blocks on it.
func (s *StreamDirector) runDeparturePurge(purger pendingWorkPurger, requestId uuid.UUID, functionVersionId string) {
	ctx, cancel := context.WithTimeout(context.Background(), departurePurgeTimeout)
	defer cancel()

	if err := purger.PurgePendingWork(ctx, requestId, functionVersionId); err != nil {
		metrics.PendingWorkPurgedTotal.WithLabelValues(metrics.PurgeFailed, metrics.PurgeTriggerClientDeparted).Inc()
		// The entry is deliberately left in place. Deleting it here would make
		// a failed purge permanently untracked, so the shutdown purge could
		// never retry it, and the stale queued work this change exists to
		// remove would survive.
		zap.L().Warn("failed to purge work for a client that stopped waiting",
			zap.Stringer("request_id", requestId),
			zap.String("function_version_id", functionVersionId),
			zap.Error(err))
		return
	}
	// Only now that the work is gone. Dropping the entry earlier would lose
	// the record on any failure path above.
	s.pendingWork.Delete(requestId)
	metrics.PendingWorkPurgedTotal.WithLabelValues(metrics.PurgeSucceeded, metrics.PurgeTriggerClientDeparted).Inc()
	zap.L().Debug("purged queued work for a client that stopped waiting",
		zap.Stringer("request_id", requestId))
}

// purgePendingWork drops the work requests for sessions that never got a
// worker CONNECT.
//
// Best effort by design. A session records its pending work just before the
// invocation publishes the work request, so a shutdown landing precisely
// between those two steps will miss that one request. Closing that window
// needs an admission gate and a drain timeout, which is more machinery and
// another tunable than the gap justifies: a missed request is simply left as
// it is today, and today every one of them is left.
//
// Their tokens exist only in this pod's memory, so once it is
// gone every one of them is guaranteed to be rejected; leaving them queued
// means each is still pulled, still takes a concurrency slot, and still fails.
//
// Sessions with a worker already attached are deliberately not touched. Those
// can reattach through another pod, and their work request has already left the
// queue anyway.
func (s *StreamDirector) purgePendingWork() {
	purger, ok := s.functionInvoker.(pendingWorkPurger)
	if !ok {
		// Silent here would be indistinguishable from a clean shutdown that
		// had nothing queued, which is the reading that made the last stage
		// deployment of this change look like a no-op with no way to tell.
		metrics.PendingWorkPurgeSkippedTotal.WithLabelValues(metrics.PurgeSkipUnsupported).Inc()
		zap.L().Info("pending work purge skipped, invoker cannot reach the work queue")
		return
	}
	pending := s.pendingWork.Items()
	if len(pending) == 0 {
		metrics.PendingWorkPurgeSkippedTotal.WithLabelValues(metrics.PurgeSkipNothing).Inc()
		zap.L().Info("pending work purge found nothing queued")
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), consts.Timeout)
	defer cancel()

	var purged, failed int
	for requestId, item := range pending {
		if ctx.Err() != nil {
			// Out of budget. Report what is left rather than trailing off
			// silently, so a shutdown that could not finish is visible.
			failed += len(pending) - purged - failed
			break
		}
		if err := purger.PurgePendingWork(ctx, requestId, item.Value().functionVersionId); err != nil {
			failed++
			// Expected when this service has no rights on the work queue, so
			// this stays a warning: the purge is an optimisation and shutdown
			// is still correct without it.
			zap.L().Warn("failed to purge pending stateful work request on shutdown",
				zap.Stringer("request_id", requestId),
				zap.String("function_version_id", item.Value().functionVersionId),
				zap.Error(err))
			continue
		}
		purged++
	}

	metrics.PendingWorkPurgedTotal.WithLabelValues(metrics.PurgeSucceeded, metrics.PurgeTriggerShutdown).Add(float64(purged))
	metrics.PendingWorkPurgedTotal.WithLabelValues(metrics.PurgeFailed, metrics.PurgeTriggerShutdown).Add(float64(failed))
	zap.L().Info("purged pending stateful work requests on shutdown",
		zap.Int("purged", purged),
		zap.Int("failed", failed))
}

func (s *StreamDirector) Close() error {
	s.stopWatches()
	// Mark first: DeleteAll evicts every entry, and without this those
	// evictions would be misreported as client or worker initiated.
	s.shuttingDown.Store(true)
	// Drain the worker cache first. Eviction is what closes tunnels and records
	// why, and none of that should wait behind queue calls. The departure purge
	// those evictions would otherwise trigger is skipped while shutting down,
	// so the work they leave behind is picked up by the purge below.
	s.workers.DeleteAll()
	// Then drop the queued work this pod can no longer authenticate. Bounded by
	// consts.Timeout against a 240s termination grace period, so it reports
	// what it could not finish rather than running until SIGKILL.
	s.purgePendingWork()
	s.workers.Stop()
	s.workerAuth.Stop()
	s.issuedTokens.Stop()
	s.pendingWork.Stop()
	s.departedTokens.Stop()
	if s.functionInvoker != nil {
		if closer, ok := s.functionInvoker.(io.Closer); ok {
			_ = closer.Close()
		}
	}
	return nil
}

func (s *StreamDirector) RegisterWorker(ctx context.Context, workerAuthToken string, info workerAuthInfo, workerLink net.Conn) error {
	zap.L().Info("registering new worker connection", zap.Stringer("request id", info.requestId))

	key := workerConnectionKey{
		requestId:         info.requestId,
		workerAuthToken:   workerAuthToken,
		functionId:        info.functionId,
		functionVersionId: info.functionVersionId,
	}

	// The token was valid when the CONNECT was checked, but a slot created
	// now would outlive it. Read it again: its deadline may have been
	// brought forward since, when the client left.
	if !info.acquireBy.IsZero() {
		current := s.workerAuth.Get(workerAuthToken, ttlcache.WithDisableTouchOnHit[string, workerAuthInfo]())
		if current == nil || !time.Now().Before(current.Value().acquireBy) {
			return fmt.Errorf("worker token for request id %s expired before the worker registered", info.requestId)
		}
	}
	// Not a touch: a pending connection's lifetime is its acquisition
	// deadline, which a lookup must not extend.
	w := s.workers.Get(key, ttlcache.WithDisableTouchOnHit[workerConnectionKey, *worker.WorkerConnection]())
	if w == nil {
		return fmt.Errorf("worker connection not found for request id %s", info.requestId)
	}
	connectedAt := time.Now()
	if err := w.Value().SetConnection(workerLink); err != nil {
		return err
	}
	// A tunnel accepted after Close drained the cache would never be closed.
	// Deleting the entry closes it through the same eviction path as every
	// other tunnel. If Close starts after this check, its drain closes it.
	if s.shuttingDown.Load() {
		s.workers.Delete(key)
		return errShuttingDown
	}
	// The loader recreated this slot for a client that already left, so the
	// tunnel serves nobody and is not an attachment worth reporting.
	if s.departedTokens.Has(workerAuthToken) {
		zap.L().Info("worker connected after its client left", zap.Stringer("request id", info.requestId))
		return nil
	}
	// Evicted while registering: eviction already decided no close follows.
	if !w.Value().MarkEstablished() {
		return nil
	}
	s.eventLedger.Publish(ctx, newAttachmentEstablished(w.Value(), info, connectedAt))
	return nil
}

func (s *StreamDirector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	metrics.ActiveHttpRequestsTotal.Inc()
	defer metrics.ActiveHttpRequestsTotal.Dec()
	err := s.serveStatefulRequest(w, r)
	if err != nil {
		// a session is not going to become valid, so ask the client to delete their cookie before retrying
		if errors.Is(err, invocation.ErrSessionNotFound) {
			cookie := (&http.Cookie{
				Name:   consts.RequestIdCookieName,
				Value:  "",
				MaxAge: -1,
			}).String()
			w.Header().Add("Set-Cookie", cookie)
		}
		// only apply the cors handler on error since the grpc proxy is producing the response
		// without the end inference container being able to produce its own cors headers.
		s.cors.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if mediaType == "application/grpc" {
				grpcError(w, err)
				return
			}
			httpError(w, err)
		})).ServeHTTP(w, r)
	}
}

func (s *StreamDirector) serveStatefulRequest(w http.ResponseWriter, r *http.Request) error {
	// An extended acquisition wait, like the caller's deadline, runs from
	// when the request arrived.
	arrivedAt := time.Now()
	ctx := r.Context()
	conn := worker.ConnFromCtx(ctx)

	conn.InitStatefulSession(ctx)
	conn.SetSessionSpanAsParent(ctx)
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(attribute.String("content-type", r.Header.Get("Content-Type")))

	// parse the WebSocket protocol headers once for efficiency
	wsProtocolHeaders := parseWebSocketProtocol(r.Header)

	// the client's auth is checked by the NVCF API. subsequent requests to the same function on
	// this tcp connection don't need to be checked against the NVCF API. if a new function is
	// called or the worker for this function dies then the auth will be checked again.
	authHeader := getHeaderWithWebSocketProtocolFallback(r.Header, "authorization", wsProtocolHeaders)
	auth := strings.TrimPrefix(authHeader, "Bearer ")
	// if it's a browser websocket request, they can't send us "Bearer {auth}" because it has a space,
	// which is outside the allowable charset. allow this only for these clients. all other clients
	// must correctly send us the token type.
	if auth == "" || (wsProtocolHeaders == nil && !strings.HasPrefix(authHeader, "Bearer ")) {
		err := nverrors.NewNVError(fmt.Errorf("no authorization was passed in the metadata")).WithCode(grpcCodes.Unauthenticated)
		span.RecordError(err)
		return err
	}

	functionId := getHeaderWithWebSocketProtocolFallback(r.Header, "function-id", wsProtocolHeaders)
	if functionId == "" {
		err := nverrors.NewNVError(fmt.Errorf("no function-id was passed in the metadata")).WithCode(grpcCodes.InvalidArgument)
		span.RecordError(err)
		return err
	}
	functionVersionId := getHeaderWithWebSocketProtocolFallback(r.Header, "function-version-id", wsProtocolHeaders)
	span.SetAttributes(attribute.String("function_id", functionId),
		attribute.String("function_version_id", functionVersionId))

	requestId := getRequestIdFromHeaderOrCookie(r, wsProtocolHeaders)

	// add context to the logger for this request so that we don't repeat ourselves
	reqLogger := zap.L().With(zap.String("function", functionId),
		zap.String("function version", functionVersionId),
		zap.Stringer("request id", requestId),
		zap.String("path", r.URL.Path))

	acquisition, err := requestedAcquisitionWait(r.Header, wsProtocolHeaders)
	metrics.AcquisitionWaitRequestsTotal.WithLabelValues(acquisition.outcome).Inc()
	if err != nil {
		return spanError(span, err)
	}
	if acquisition.outcome == metrics.AcquisitionWaitClamped {
		reqLogger.Warn("nvcf-poll-seconds is above the maximum worker acquisition wait, clamping it",
			zap.Duration("max_acquisition_wait", maxAcquisitionWait))
	}

	workerConn, err := s.getAndInitWorkerConnection(ctx, conn, auth, functionId, functionVersionId, requestId,
		acquisitionWindow{wait: acquisition.wait, startedAt: arrivedAt})
	if err != nil {
		return spanError(span, err)
	}
	// The session's wait was fixed by the RPC that opened it, which may not be
	// this one.
	sessionWait := acquisitionWaitOrDefault(workerConn.AcquisitionWait)
	span.SetAttributes(attribute.Float64("acquisition_wait_seconds", sessionWait.Seconds()))
	reqLogger.Info("directing client to worker connection", zap.Stringer("request id", workerConn.RequestId),
		zap.Duration("acquisition_wait", sessionWait))

	workerConn.AddWaiter()
	upstreamHandler, ok := workerConn.WaitForConnection(ctx)
	workerConn.RemoveWaiter()
	if !ok {
		// maps to 504 if non-grpc
		err := nverrors.NewNVError(fmt.Errorf("failed to establish link to worker")).WithCode(grpcCodes.DeadlineExceeded)
		return spanError(span, err)
	}
	reqLogger.Info("client directed to worker connection", zap.Stringer("request id", workerConn.RequestId))

	// The transport fails a response only once its read of the request body
	// returns, and a client that is only receiving sends nothing more. Closing
	// the body when the tunnel goes away lets that client see its worker is
	// gone. Only an HTTP/2 body can be closed while a read is blocked on it.
	if r.ProtoMajor == 2 && r.Body != nil && r.Body != http.NoBody {
		stop := context.AfterFunc(workerConn.TunnelContext(), func() { _ = r.Body.Close() })
		defer stop()
	}

	if s.eventLedger != nil && workerConn.ClaimFirstRpc() {
		s.serveReportedRpc(upstreamHandler, workerConn, w, r)
		return nil
	}
	upstreamHandler.ServeHTTP(w, r)
	return nil
}

func parseWebSocketProtocol(headers http.Header) http.Header {
	protocolHeaders := headers.Values("Sec-WebSocket-Protocol")
	if len(protocolHeaders) > 0 {
		wsHeaders := make(http.Header)
		for _, h := range protocolHeaders {
			// split on comma to get the list of headers
			for _, headerValue := range strings.Split(h, ",") {
				// both "," and ", " are valid separators
				headerValue = strings.TrimPrefix(headerValue, " ")
				// we're doing dot separated kvs for the headers. thank you browsers.
				if k, v, ok := strings.Cut(headerValue, "."); ok {
					wsHeaders.Add(k, v)
				}
			}
		}
		return wsHeaders
	}
	return nil
}

func getHeaderWithWebSocketProtocolFallback(headers http.Header, headerName string, wsProtocolHeaders http.Header) string {
	header := headers.Get(headerName)
	if header == "" {
		header = wsProtocolHeaders.Get(headerName)
	}
	return header
}

func getRequestIdFromHeaderOrCookie(r *http.Request, wsProtocolHeaders http.Header) *uuid.UUID {
	requestId := getHeaderWithWebSocketProtocolFallback(r.Header, consts.RequestIdHeaderName, wsProtocolHeaders)
	if requestId == "" {
		requestIdCookie, err := r.Cookie(consts.RequestIdCookieName)
		if err == nil {
			requestId = requestIdCookie.Value
		}
	}
	parsed, err := uuid.Parse(requestId)
	if err != nil {
		return nil
	}
	return &parsed
}

func httpError(w http.ResponseWriter, err error) {
	httpStatus := http.StatusInternalServerError
	if s, ok := status.FromError(err); ok {
		httpStatus = GrpcCodeToHttpStatusCode(s.Code())
	}
	w.WriteHeader(httpStatus)
	_, _ = w.Write([]byte(err.Error()))
}

func grpcError(w http.ResponseWriter, err error) {
	code := grpcCodes.Internal
	if s, ok := status.FromError(err); ok {
		code = s.Code()
	}
	w.Header().Set("grpc-status", strconv.Itoa(int(code)))
	w.Header().Set("grpc-message", err.Error())
	w.Header().Set("Content-Type", "application/grpc")
	w.WriteHeader(http.StatusOK)
}

func spanError(span trace.Span, err error) error {
	span.RecordError(err)
	span.SetStatus(codes.Error, "")
	zap.L().Error("recording span error", zap.Error(err))
	return err
}

// window applies only when this call opens the session. Its zero value keeps
// consts.Timeout from token mint.
func (s *StreamDirector) getAndInitWorkerConnection(ctx context.Context, conn *worker.ConnectionTrackingConn, auth, functionId, functionVersionId string, requestId *uuid.UUID, window acquisitionWindow) (*worker.WorkerConnection, error) {
	return conn.InitWorkerConn(functionId, functionVersionId, func() (*worker.WorkerConnection, error) {
		setupStartedAt := time.Now()
		isRejoin := requestId != nil
		// one connection + function routing gets one work request so we don't request more than
		// one worker if multiple RPCs are sent on the connection before the first worker appears.

		// Capture API-provided function info in closure
		var apiFunctionId, apiFunctionVersionId string
		// Set by the callback, which the invoker runs right before dispatching.
		var minted invocation.WorkerAuth
		var mintedAcquireBy time.Time

		invokeResponse, cancelInvokingWorker, err := s.functionInvoker.InvokeStatefulFunction(ctx, conn, auth, functionId, functionVersionId, requestId, func(workerAuth invocation.WorkerAuth) {
			// Populate workerAuth cache BEFORE worker is notified (atomicity guarantee)
			now := time.Now()
			// An extended wait runs from when the request arrived, so the
			// caller's deadline bounds it however long setup took. The
			// default runs from now, as it always has.
			mintedAcquireBy = window.deadline(setupStartedAt)
			if mintedAcquireBy.IsZero() {
				mintedAcquireBy = now.Add(consts.Timeout)
			}
			s.workerAuth.Set(workerAuth.Token, workerAuthInfo{
				requestId:          workerAuth.RequestId,
				functionId:         workerAuth.FunctionId,
				functionVersionId:  workerAuth.FunctionVersionId,
				callerNcaId:        workerAuth.CallerNcaId,
				isRejoin:           isRejoin,
				setupStartedAt:     setupStartedAt,
				mintedAt:           now,
				acquisitionWait:    window.wait,
				acquireBy:          mintedAcquireBy,
				requestedAcquireBy: mintedAcquireBy,
			}, ttlUntil(mintedAcquireBy))
			// Diagnostic shadow record, longer lived than the auth entry, so a
			// later rejection can say "expired N seconds ago" instead of just
			// "not found". Never consulted when granting access.
			s.issuedTokens.Set(workerAuth.Token, issuedTokenInfo{mintedAt: now}, ttlcache.DefaultTTL)
			metrics.WorkerTokenIssuedTotal.Inc()
			// Capture the API response values
			apiFunctionId = workerAuth.FunctionId
			apiFunctionVersionId = workerAuth.FunctionVersionId
			minted = workerAuth
		})
		if err != nil {
			// An error after the callback is the dispatch failing. Earlier errors
			// come from unverified or rejected callers and are not published.
			fields := []zap.Field{zap.Error(err), zap.String("function id", functionId), zap.Stringer("request id", requestId)}
			if minted.Token != "" {
				// No session will hold this token, so nothing else would
				// bring a long wait back to the default.
				s.limitFailedDispatchToken(minted.Token, mintedAcquireBy)
				s.eventLedger.Publish(ctx, newDispatchFailed(minted, time.Now()))
				// A new session has no incoming request ID; the minted one
				// identifies the request that failed to dispatch.
				fields = append(fields, zap.Stringer("dispatched request id", minted.RequestId), zap.String("caller_nca_id", minted.CallerNcaId))
			}
			zap.L().Warn("failed to open stateful work request", fields...)
			return nil, fmt.Errorf("failed to open stateful work request: %w", err)
		}
		// Remembered until the worker CONNECTs back, so a shutdown can find the
		// requests whose tokens are about to be lost with this pod and drop
		// them from the work queue rather than leave them to be pulled and
		// rejected.
		//
		// Only for work that actually reached the rq stream. A streaming
		// version publishes to llsrq and a session join publishes to
		// stateful_session.reconnect, neither of which a purge can drop from,
		// and for a streaming version the rq stream may not exist at all.
		// Recording those would make every later purge look up a stream that
		// cannot hold the message: a wasted round trip, reported as a failure
		// whose metric tells the on-call it is a permissions problem.
		//
		// Set here rather than in the callback above, which has to run before
		// the worker is notified. Nothing reads this before a purge.
		if invokeResponse.QueuedToWorkStream {
			s.pendingWork.Set(invokeResponse.RequestId, pendingWorkInfo{functionVersionId: apiFunctionVersionId}, ttlcache.DefaultTTL)
		}

		slotKey := workerConnectionKey{
			requestId:         invokeResponse.RequestId,
			workerAuthToken:   invokeResponse.WorkerAuthorizationToken,
			functionId:        apiFunctionId,
			functionVersionId: apiFunctionVersionId,
		}
		workerConnection := s.workers.Get(slotKey, ttlcache.WithDisableTouchOnHit[workerConnectionKey, *worker.WorkerConnection]()).Value()
		if !mintedAcquireBy.IsZero() && !time.Now().Before(mintedAcquireBy) {
			// Dispatch outlasted the token, so no new worker can claim this
			// slot. Expire it now, which drops the queued work, rather than
			// let it wait out a fresh lifetime. A worker that attached before
			// dispatch returned keeps its slot.
			workerConnection.ExpirePending()
		}
		if invokeResponse.StreamingDispatch == nil {
			s.eventLedger.Publish(ctx, newWorkDispatched(minted, isRejoin, time.Now()))
		} else {
			// A streaming request is dispatched once a worker answers it. The
			// sender always reports, so this goroutine always ends. A worker that
			// attaches before its answer is seen stops the sender, and SetConnection
			// marks the connection before that, so an attached worker also counts.
			go func() {
				if <-invokeResponse.StreamingDispatch || workerConnection.EverConnected() {
					s.eventLedger.Publish(ctx, newWorkDispatched(minted, isRejoin, time.Now()))
				}
			}()
		}
		if cancelInvokingWorker != nil {
			go func() {
				// once a connection shows up or the context goes away we should stop looking for a worker
				// Deliberately does not purge on this context ending. It
				// belongs to one RPC, and this worker request is shared by
				// every RPC on the connection with the same function routing,
				// so one cancellation says nothing about whether anyone is
				// still waiting. The purge is driven from cache eviction.
				workerConnection.WaitForConnection(ctx)
				cancelInvokingWorker()
			}()
		}
		return workerConnection, nil
	})
}

// limitFailedDispatchToken keeps the token of a failed dispatch valid no
// longer than a default token. The dispatch may still have reached a worker,
// so it is not revoked outright.
func (s *StreamDirector) limitFailedDispatchToken(token string, acquireBy time.Time) {
	limit := time.Now().Add(consts.Timeout)
	if !acquireBy.After(limit) {
		return
	}
	auth := s.workerAuth.Get(token)
	if auth == nil {
		return
	}
	info := auth.Value()
	info.acquireBy = limit
	expiresAt := s.workerAuth.Set(token, info, ttlUntil(limit)).ExpiresAt()
	// See scheduleCleanup: ttlcache will not bring its cleanup forward
	// itself, and a timer that fired before the stored expiry would evict
	// nothing.
	time.AfterFunc(time.Until(expiresAt)+time.Millisecond, s.workerAuth.DeleteExpired)
}

func GrpcCodeToHttpStatusCode(code grpcCodes.Code) int {
	switch code {
	case grpcCodes.OK:
		return http.StatusOK
	case grpcCodes.InvalidArgument:
		return http.StatusBadRequest
	case grpcCodes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	case grpcCodes.NotFound:
		return http.StatusNotFound
	case grpcCodes.AlreadyExists:
		return http.StatusConflict
	case grpcCodes.PermissionDenied:
		return http.StatusForbidden
	case grpcCodes.Unauthenticated:
		return http.StatusUnauthorized
	case grpcCodes.ResourceExhausted:
		return http.StatusTooManyRequests
	case grpcCodes.Unimplemented:
		return http.StatusNotImplemented
	case grpcCodes.Internal:
		return http.StatusInternalServerError
	case grpcCodes.Unavailable:
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

type sessionResumer interface {
	SessionResumable(ctx context.Context, requestId uuid.UUID) (bool, error)
}

// sessionWatch lets a later departure of the same session extend a running
// watch instead of starting a second one.
type sessionWatch struct {
	renew chan struct{}
}

// watchSessionEnd reports Session.Ended once the session wc belonged to can no
// longer be rejoined. A client that left may still come back, so the proxy
// asks the session registration, which the worker removes when it stops
// waiting for the client. Only one watcher runs per request ID. A client that
// rejoins and leaves again renews that watcher's deadline.
func (s *StreamDirector) watchSessionEnd(wc *worker.WorkerConnection) {
	resumer, ok := s.functionInvoker.(sessionResumer)
	if !ok || s.eventLedger == nil {
		return
	}
	watch := &sessionWatch{renew: make(chan struct{}, 1)}
	if running, watching := s.sessionWatches.LoadOrStore(wc.RequestId, watch); watching {
		select {
		case running.(*sessionWatch).renew <- struct{}{}:
		default: // a renewal is already pending
		}
		return
	}
	go func() {
		defer s.sessionWatches.Delete(wc.RequestId)
		ctx, cancel := context.WithCancel(s.watchCtx)
		defer cancel()
		deadline := time.NewTimer(s.sessionEndWatchLimit)
		defer deadline.Stop()
		ticker := time.NewTicker(s.sessionEndPoll)
		defer ticker.Stop()
		started := time.Now()
		registrationSeen := false
		lookupFailing := false
		for {
			select {
			case <-ctx.Done():
				return
			case <-deadline.C:
				return
			case <-watch.renew:
				if !deadline.Stop() {
					select {
					case <-deadline.C:
					default:
					}
				}
				deadline.Reset(s.sessionEndWatchLimit)
				continue
			case <-ticker.C:
			}
			resumable, err := s.lookupSessionResumable(ctx, resumer, wc)
			if err != nil {
				if !lookupFailing {
					zap.L().Warn("session registration lookup failed, will keep polling",
						zap.Error(err),
						zap.Stringer("request_id", wc.RequestId),
						zap.String("function_id", wc.FunctionId),
						zap.String("function_version_id", wc.FunctionVersionId),
						zap.String("caller_nca_id", wc.CallerNcaId))
				}
				lookupFailing = true
				continue
			}
			lookupFailing = false
			if resumable {
				registrationSeen = true
				continue
			}
			if !registrationSeen && time.Since(started) < s.sessionRegistrationGrace {
				continue
			}
			s.eventLedger.Publish(ctx, newSessionEnded(wc, time.Now()))
			return
		}
	}()
}

func (s *StreamDirector) lookupSessionResumable(ctx context.Context, resumer sessionResumer, wc *worker.WorkerConnection) (bool, error) {
	ctx, span := otel.GetTracerProvider().Tracer("proxy-tracer").Start(ctx, "grpc-proxy.session_registration_lookup",
		trace.WithAttributes(
			attribute.Stringer("request_id", wc.RequestId),
			attribute.String("nvcf.function.id", wc.FunctionId),
			attribute.String("nvcf.org.id", wc.CallerNcaId),
		))
	defer span.End()

	began := time.Now()
	resumable, err := resumer.SessionResumable(ctx, wc.RequestId)
	metrics.SessionEndLookupDurationSeconds.Observe(time.Since(began).Seconds())
	switch {
	case err != nil:
		metrics.SessionEndLookupTotal.WithLabelValues(metrics.SessionLookupError).Inc()
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	case resumable:
		metrics.SessionEndLookupTotal.WithLabelValues(metrics.SessionLookupResumable).Inc()
	default:
		metrics.SessionEndLookupTotal.WithLabelValues(metrics.SessionLookupEnded).Inc()
	}
	return resumable, err
}
