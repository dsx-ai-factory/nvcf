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

import com.nvidia.boot.exceptions.UnauthorizedException;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import java.net.InetSocketAddress;
import java.net.SocketAddress;

/**
 * Checks the address of every connection the JWKS client opens against {@link JwksUrlPolicy}.
 * It sees the address actually connected to, whether the client's resolver returned it or the
 * client parsed an IP literal itself, so it pins connections to allowed addresses without a
 * custom resolver. The check compares bytes and does not block the event loop.
 */
@ChannelHandler.Sharable
final class ConnectAddressGuard extends ChannelOutboundHandlerAdapter {

    private final JwksUrlPolicy policy;

    ConnectAddressGuard(JwksUrlPolicy policy) {
        this.policy = policy;
    }

    @Override
    public void connect(ChannelHandlerContext ctx, SocketAddress remoteAddress,
                        SocketAddress localAddress, ChannelPromise promise) throws Exception {
        if (remoteAddress instanceof InetSocketAddress address && !address.isUnresolved()
                && policy.allows(address.getAddress())) {
            super.connect(ctx, remoteAddress, localAddress, promise);
            return;
        }
        promise.tryFailure(new UnauthorizedException("JWKS connection to a blocked address refused"));
    }
}
