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
import com.nvidia.ess.auth.AuthProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.channel.embedded.EmbeddedChannel;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

class ConnectAddressGuardTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final JwksUrlPolicy policy =
            new JwksUrlPolicy(false, AuthProperties.DEFAULT_BLOCKED_JWKS_RANGES, registry);

    @ParameterizedTest
    @ValueSource(strings = {"127.0.0.1", "::1", "169.254.169.254", "fd00:ec2::254",
            "::ffff:169.254.169.254", "0.0.0.0"})
    void refusesConnectionsToBlockedAddresses(String address) throws Exception {
        var channel = new EmbeddedChannel(new ConnectAddressGuard(policy));

        var connect = channel.connect(new InetSocketAddress(InetAddress.getByName(address), 80));

        assertThat(connect.isDone()).isTrue();
        assertThat(connect.cause()).isInstanceOf(UnauthorizedException.class);
        assertThat(registry.find(JwksUrlPolicy.BLOCKED_IP_METRIC).counters().stream()
                .mapToDouble(Counter::count).sum()).isEqualTo(1.0);
        channel.finishAndReleaseAll();
    }

    @Test
    void refusesUnresolvedAddresses() {
        var channel = new EmbeddedChannel(new ConnectAddressGuard(policy));

        var connect = channel.connect(InetSocketAddress.createUnresolved("idp.example", 80));

        assertThat(connect.cause()).isInstanceOf(UnauthorizedException.class);
        assertThat(registry.get(JwksUrlPolicy.BLOCKED_IP_METRIC)
                .tag(JwksUrlPolicy.BLOCKED_RANGE_TAG, JwksUrlPolicy.UNRESOLVED).counter().count())
                .isEqualTo(1.0);
        channel.finishAndReleaseAll();
    }

    @Test
    void allowsOtherAddresses() throws Exception {
        var channel = new EmbeddedChannel(new ConnectAddressGuard(policy));

        var connect = channel.connect(new InetSocketAddress(InetAddress.getByName("10.0.0.5"), 80));

        assertThat(connect.isSuccess()).isTrue();
        channel.finishAndReleaseAll();
    }
}
