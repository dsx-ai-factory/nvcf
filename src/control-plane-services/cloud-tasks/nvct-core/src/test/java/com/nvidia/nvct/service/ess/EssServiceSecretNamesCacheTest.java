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
package com.nvidia.nvct.service.ess;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.nvidia.nvct.rest.task.dto.SecretDto;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;
import tools.jackson.databind.node.StringNode;

// Unit tests for the task secret names cache in EssService.
class EssServiceSecretNamesCacheTest {

    private static final String TASK_SECRET_NAMES_CACHE = "nvctTaskSecretNames";
    private static final UUID TASK_ID = UUID.fromString("22222222-0000-0000-0000-000000000001");
    private static final Set<SecretDto> SECRETS = Set.of(
            SecretDto.builder().name("NEW_SECRET").value(new StringNode("value")).build());

    private EssClient essClient;
    private SimpleMeterRegistry meterRegistry;
    private EssService essService;

    @BeforeEach
    void setUp() {
        essClient = Mockito.mock(EssClient.class);
        meterRegistry = new SimpleMeterRegistry();
        essService = new EssService(essClient, Duration.ofMinutes(5), 3072L,
                                    Duration.ofMinutes(5), 10000L, meterRegistry);
    }

    @Test
    void servesSecretNamesFromCacheAndCallsEssOnce() {
        when(essClient.getSecretNames(TASK_ID)).thenReturn(Optional.of(Set.of("A", "B")));

        var first = essService.getSecretNames(TASK_ID);
        var second = essService.getSecretNames(TASK_ID);

        assertThat(first).contains(Set.of("A", "B"));
        assertThat(second).contains(Set.of("A", "B"));
        verify(essClient, times(1)).getSecretNames(TASK_ID);
    }

    static Stream<Arguments> missingSecretNames() {
        return Stream.of(
                Arguments.of("absent", Optional.<Set<String>>empty()),
                Arguments.of("empty", Optional.of(Set.<String>of())));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("missingSecretNames")
    void doesNotCacheMissingSecretNamesSoNextReadRetriesEss(
            String name, Optional<Set<String>> missing) {
        when(essClient.getSecretNames(TASK_ID))
                .thenReturn(missing)
                .thenReturn(Optional.of(Set.of("A")));

        var first = essService.getSecretNames(TASK_ID);
        var second = essService.getSecretNames(TASK_ID);

        assertThat(first).isEmpty();
        assertThat(second).contains(Set.of("A"));
        verify(essClient, times(2)).getSecretNames(TASK_ID);
    }

    @Test
    void doesNotCacheEssFailureSoNextReadRetriesEss() {
        when(essClient.getSecretNames(TASK_ID))
                .thenThrow(new IllegalStateException("ESS 429"))
                .thenReturn(Optional.of(Set.of("A")));

        assertThatThrownBy(() -> essService.getSecretNames(TASK_ID))
                .isInstanceOf(IllegalStateException.class);
        assertThat(essService.getSecretNames(TASK_ID)).contains(Set.of("A"));
        verify(essClient, times(2)).getSecretNames(TASK_ID);
    }

    static Stream<Arguments> secretMutations() {
        return Stream.of(
                Arguments.of("saveSecrets",
                             (Consumer<EssService>) s -> s.saveSecrets(TASK_ID, SECRETS)),
                Arguments.of("deleteSecrets",
                             (Consumer<EssService>) s -> s.deleteSecrets(TASK_ID)),
                Arguments.of("deleteSecretsPath",
                             (Consumer<EssService>) s -> s.deleteSecretsPath(TASK_ID)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("secretMutations")
    void secretMutationInvalidatesCachedNames(String name, Consumer<EssService> mutation) {
        when(essClient.getSecretNames(TASK_ID))
                .thenReturn(Optional.of(Set.of("A")))
                .thenReturn(Optional.of(Set.of("NEW_SECRET")));

        assertThat(essService.getSecretNames(TASK_ID)).contains(Set.of("A"));
        mutation.accept(essService);

        assertThat(essService.getSecretNames(TASK_ID)).contains(Set.of("NEW_SECRET"));
        verify(essClient, times(2)).getSecretNames(TASK_ID);
    }

    @Test
    void failedSaveStillInvalidatesCachedNames() {
        when(essClient.getSecretNames(TASK_ID))
                .thenReturn(Optional.of(Set.of("A")))
                .thenReturn(Optional.of(Set.of("NEW_SECRET")));
        doThrow(new IllegalStateException("ESS 5xx")).when(essClient).saveSecrets(TASK_ID, SECRETS);

        essService.getSecretNames(TASK_ID);
        assertThatThrownBy(() -> essService.saveSecrets(TASK_ID, SECRETS))
                .isInstanceOf(IllegalStateException.class);

        assertThat(essService.getSecretNames(TASK_ID)).contains(Set.of("NEW_SECRET"));
        verify(essClient, times(2)).getSecretNames(TASK_ID);
    }

    @Test
    void publishesCacheMetrics() {
        when(essClient.getSecretNames(TASK_ID)).thenReturn(Optional.of(Set.of("A")));

        essService.getSecretNames(TASK_ID);

        assertThat(meterRegistry.getMeters())
                .anyMatch(meter -> TASK_SECRET_NAMES_CACHE.equals(meter.getId().getTag("cache")));
    }
}
