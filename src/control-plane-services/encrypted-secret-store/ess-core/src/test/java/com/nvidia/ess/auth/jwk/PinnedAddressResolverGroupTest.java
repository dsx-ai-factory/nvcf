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

import static org.assertj.core.api.Assertions.assertThat;

import com.nvidia.boot.exceptions.UnauthorizedException;
import io.netty.util.concurrent.DefaultEventExecutor;
import io.netty.util.concurrent.Future;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

class PinnedAddressResolverGroupTest {

    private final DefaultEventExecutor eventLoop = new DefaultEventExecutor();
    private final AtomicReference<Thread> lookupThread = new AtomicReference<>();

    @AfterEach
    void shutDown() {
        eventLoop.shutdownGracefully(0, 1, TimeUnit.SECONDS);
    }

    @Test
    void resolvesOffTheEventLoopAndReturnsTheCheckedAddress() throws Exception {
        try (var group = new PinnedAddressResolverGroup(policyResolvingTo("10.0.0.5"))) {
            var resolver = group.getResolver(eventLoop);

            InetSocketAddress resolved = await(onEventLoop(() -> resolver.resolve(
                    InetSocketAddress.createUnresolved("idp.example", 443))));

            assertThat(resolved.getAddress()).isEqualTo(InetAddress.getByName("10.0.0.5"));
            assertThat(resolved.getPort()).isEqualTo(443);
            assertThat(lookupThread.get()).isNotNull();
            assertThat(eventLoop.inEventLoop(lookupThread.get())).isFalse();
        }
    }

    @Test
    void resolvesAllOffTheEventLoop() throws Exception {
        try (var group = new PinnedAddressResolverGroup(policyResolvingTo("10.0.0.5"))) {
            var resolver = group.getResolver(eventLoop);

            List<InetSocketAddress> resolved = await(onEventLoop(() -> resolver.resolveAll(
                    InetSocketAddress.createUnresolved("idp.example", 443))));

            assertThat(resolved).extracting(InetSocketAddress::getAddress)
                    .containsExactly(InetAddress.getByName("10.0.0.5"));
            assertThat(eventLoop.inEventLoop(lookupThread.get())).isFalse();
        }
    }

    @Test
    void failsResolutionToABlockedAddress() throws Exception {
        try (var group = new PinnedAddressResolverGroup(policyResolvingTo("169.254.169.254"))) {
            var resolver = group.getResolver(eventLoop);

            Future<InetSocketAddress> result = onEventLoop(() -> resolver.resolve(
                    InetSocketAddress.createUnresolved("metadata.example", 80)));

            assertThat(result.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(result.cause()).isInstanceOf(UnauthorizedException.class);
            assertThat(eventLoop.inEventLoop(lookupThread.get())).isFalse();
        }
    }

    @Test
    void failsALookupTheSchedulerDropsAfterAcceptingIt() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        var busy = new CountDownLatch(1);
        executor.submit(() -> {
            busy.await();
            return null;
        });
        var scheduler = Schedulers.fromExecutorService(executor);
        try (var group = new PinnedAddressResolverGroup(policyResolvingTo("10.0.0.5"), scheduler,
                Duration.ofMillis(300))) {
            var resolver = group.getResolver(eventLoop);
            Future<InetSocketAddress> result = onEventLoop(() -> resolver.resolve(
                    InetSocketAddress.createUnresolved("idp.example", 443)));

            // The lookup was accepted and queued; shutting down drops it without running it.
            executor.shutdownNow();

            assertThat(result.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(result.cause()).isInstanceOf(UnknownHostException.class);
            assertThat(lookupThread.get()).isNull();
        } finally {
            scheduler.dispose();
        }
    }

    @Test
    void failsPendingLookupsWhenTheResolverCloses() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        var busy = new CountDownLatch(1);
        executor.submit(() -> {
            busy.await();
            return null;
        });
        var scheduler = Schedulers.fromExecutorService(executor);
        try {
            var group = new PinnedAddressResolverGroup(policyResolvingTo("10.0.0.5"), scheduler,
                    Duration.ofMinutes(1));
            var resolver = group.getResolver(eventLoop);
            Future<InetSocketAddress> result = onEventLoop(() -> resolver.resolve(
                    InetSocketAddress.createUnresolved("idp.example", 443)));

            group.close();

            assertThat(result.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(result.isSuccess()).isFalse();
            busy.countDown();
            executor.shutdown();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            assertThat(lookupThread.get()).isNull();
        } finally {
            busy.countDown();
            scheduler.dispose();
        }
    }

    @Test
    void failsAtOnceWhenTheSchedulerRejectsTheLookup() throws Exception {
        var scheduler = Schedulers.newSingle("jwks-test-disposed");
        scheduler.dispose();
        try (var group = new PinnedAddressResolverGroup(policyResolvingTo("10.0.0.5"), scheduler,
                Duration.ofMinutes(1))) {
            var resolver = group.getResolver(eventLoop);
            Future<InetSocketAddress> result = onEventLoop(() -> resolver.resolve(
                    InetSocketAddress.createUnresolved("idp.example", 443)));

            assertThat(result.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(result.cause()).isInstanceOf(RejectedExecutionException.class);
        }
    }

    @Test
    void aCancelledLookupDoesNotRun() throws Exception {
        var executor = Executors.newSingleThreadExecutor();
        var busy = new CountDownLatch(1);
        executor.submit(() -> {
            busy.await();
            return null;
        });
        var scheduler = Schedulers.fromExecutorService(executor);
        try {
            var resolver = new PinnedAddressResolverGroup.CheckedNameResolver(eventLoop,
                    policyResolvingTo("10.0.0.5"), scheduler, Duration.ofMinutes(1));
            Future<InetAddress> result = onEventLoop(() -> resolver.resolve("idp.example"));

            assertThat(result.cancel(false)).isTrue();
            busy.countDown();
            executor.shutdown();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();

            assertThat(lookupThread.get()).isNull();
        } finally {
            busy.countDown();
            scheduler.dispose();
        }
    }

    private JwksUrlPolicy policyResolvingTo(String address) {
        return new JwksUrlPolicy(false, host -> {
            lookupThread.set(Thread.currentThread());
            return new InetAddress[] {InetAddress.getByName(address)};
        });
    }

    // Netty calls the resolver from its event loop, so the test does the same.
    private <T> Future<T> onEventLoop(Callable<Future<T>> call) throws Exception {
        return eventLoop.submit(call).get(10, TimeUnit.SECONDS);
    }

    private static <T> T await(Future<T> future) throws Exception {
        return future.get(10, TimeUnit.SECONDS);
    }
}
