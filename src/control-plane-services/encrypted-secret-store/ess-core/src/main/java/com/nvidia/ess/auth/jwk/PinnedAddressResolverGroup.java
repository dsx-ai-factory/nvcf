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
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;

/**
 * DNS resolution for the JWKS client that returns only addresses accepted by
 * {@link JwksUrlPolicy}. Resolving and checking in one step means the client connects to an
 * address that was checked, so a second lookup cannot rebind the name.
 */
final class PinnedAddressResolverGroup extends AddressResolverGroup<InetSocketAddress> {

    private final JwksUrlPolicy policy;

    PinnedAddressResolverGroup(JwksUrlPolicy policy) {
        this.policy = policy;
    }

    @Override
    protected AddressResolver<InetSocketAddress> newResolver(EventExecutor executor) {
        return new CheckedNameResolver(executor, policy).asAddressResolver();
    }

    private static final class CheckedNameResolver extends InetNameResolver {

        private final JwksUrlPolicy policy;

        CheckedNameResolver(EventExecutor executor, JwksUrlPolicy policy) {
            super(executor);
            this.policy = policy;
        }

        @Override
        protected void doResolve(String host, Promise<InetAddress> promise) {
            try {
                promise.setSuccess(policy.resolveAllowed(host)[0]);
            } catch (Exception e) {
                promise.setFailure(e);
            }
        }

        @Override
        protected void doResolveAll(String host, Promise<List<InetAddress>> promise) {
            try {
                promise.setSuccess(List.of(policy.resolveAllowed(host)));
            } catch (Exception e) {
                promise.setFailure(e);
            }
        }
    }
}
