/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.nvidia.ess.auth.jwk;

import io.netty.resolver.AddressResolver;
import io.netty.resolver.AddressResolverGroup;
import io.netty.resolver.InetNameResolver;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Promise;
import io.netty.util.concurrent.ScheduledFuture;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import reactor.core.Disposable;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * DNS resolution for the JWKS client that returns only addresses accepted by
 * {@link JwksUrlPolicy}. Resolving and checking in one step means the client connects to an
 * address that was checked, so a second lookup cannot rebind the name.
 *
 * <p>The lookup ({@link InetAddress#getAllByName}) blocks, so it runs on Reactor's
 * bounded-elastic scheduler instead of the Netty event loop that asked for it. Every lookup
 * has a deadline kept on the event loop, so it fails rather than hangs if the scheduler drops
 * the work, and lookups still pending when the resolver closes fail at once.
 */
final class PinnedAddressResolverGroup extends AddressResolverGroup<InetSocketAddress> {

    static final Duration RESOLVE_TIMEOUT = Duration.ofSeconds(10);

    private final JwksUrlPolicy policy;
    private final Scheduler scheduler;
    private final Duration timeout;

    PinnedAddressResolverGroup(JwksUrlPolicy policy) {
        this(policy, Schedulers.boundedElastic(), RESOLVE_TIMEOUT);
    }

    PinnedAddressResolverGroup(JwksUrlPolicy policy, Scheduler scheduler, Duration timeout) {
        this.policy = policy;
        this.scheduler = scheduler;
        this.timeout = timeout;
    }

    @Override
    protected AddressResolver<InetSocketAddress> newResolver(EventExecutor executor) {
        return new CheckedNameResolver(executor, policy, scheduler, timeout).asAddressResolver();
    }

    static final class CheckedNameResolver extends InetNameResolver {

        private final JwksUrlPolicy policy;
        private final Scheduler scheduler;
        private final Duration timeout;
        private final Set<Promise<?>> pending = ConcurrentHashMap.newKeySet();
        private volatile boolean closed;

        CheckedNameResolver(EventExecutor executor, JwksUrlPolicy policy, Scheduler scheduler,
                            Duration timeout) {
            super(executor);
            this.policy = policy;
            this.scheduler = scheduler;
            this.timeout = timeout;
        }

        @Override
        protected void doResolve(String host, Promise<InetAddress> promise) {
            resolveOffEventLoop(promise, () -> policy.resolveAllowed(host)[0]);
        }

        @Override
        protected void doResolveAll(String host, Promise<List<InetAddress>> promise) {
            resolveOffEventLoop(promise, () -> List.of(policy.resolveAllowed(host)));
        }

        private <T> void resolveOffEventLoop(Promise<T> promise, Callable<T> lookup) {
            if (closed) {
                promise.tryFailure(new IllegalStateException("JWKS resolver is closed"));
                return;
            }
            pending.add(promise);
            ScheduledFuture<?> deadline = null;
            Disposable task = null;
            try {
                deadline = executor().schedule(() -> promise.tryFailure(new UnknownHostException(
                        "JWKS host lookup timed out after " + timeout)),
                        timeout.toMillis(), TimeUnit.MILLISECONDS);
                task = scheduler.schedule(() -> {
                    if (promise.isDone()) {
                        return; // timed out, cancelled or closed while queued
                    }
                    try {
                        promise.trySuccess(lookup.call());
                    } catch (Throwable e) {
                        promise.tryFailure(e);
                    }
                });
            } catch (RejectedExecutionException e) {
                promise.tryFailure(e);
            }
            var scheduledDeadline = deadline;
            var scheduledTask = task;
            promise.addListener(result -> {
                pending.remove(promise);
                if (scheduledDeadline != null) {
                    scheduledDeadline.cancel(false);
                }
                if (scheduledTask != null && !result.isSuccess()) {
                    scheduledTask.dispose();
                }
            });
        }

        @Override
        public void close() {
            closed = true;
            for (var promise : pending) {
                promise.tryFailure(new IllegalStateException("JWKS resolver is closed"));
            }
        }
    }
}
