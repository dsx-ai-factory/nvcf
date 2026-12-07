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
package com.nvidia.nvcf.service.function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.nvidia.nvcf.configuration.notary.NotaryServiceAuthenticationToken;
import com.nvidia.nvcf.persistence.function.entity.FunctionEntity;
import com.nvidia.nvcf.rest.function.management.dto.BasicFunctionDto;
import com.nvidia.nvcf.service.token.client.NotaryService.InvocationAssertion;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

class FunctionPredicateUtilsTest {

    private static final String CALLER_NCA_ID = "nca-caller";
    private static final String OWNER_NCA_ID = "nca-owner";
    private static final UUID SHARED_FUNCTION = UUID.randomUUID();
    private static final UUID OTHER_FUNCTION = UUID.randomUUID();
    private static final UUID VERSION_1 = UUID.randomUUID();
    private static final UUID VERSION_2 = UUID.randomUUID();

    @Test
    void notaryTokenMatchesSharedFunctionItNames() {
        var token = notaryToken(entry(SHARED_FUNCTION, VERSION_1));

        assertThat(FunctionPredicateUtils.authorizedFunctionMatch(
                CALLER_NCA_ID, token, sharedFunction(SHARED_FUNCTION, VERSION_1))).isTrue();
    }

    @Test
    void notaryTokenDoesNotMatchSharedFunctionItDoesNotName() {
        var token = notaryToken(entry(OTHER_FUNCTION, null));

        assertThat(FunctionPredicateUtils.authorizedFunctionMatch(
                CALLER_NCA_ID, token, sharedFunction(SHARED_FUNCTION, VERSION_1))).isFalse();
    }

    @Test
    void notaryTokenDoesNotMatchSharedFunctionVersionItDoesNotName() {
        var token = notaryToken(entry(SHARED_FUNCTION, VERSION_1));

        assertThat(FunctionPredicateUtils.authorizedFunctionMatch(
                CALLER_NCA_ID, token, sharedFunction(SHARED_FUNCTION, VERSION_2))).isFalse();
    }

    @Test
    void jwtMatchesEverySharedFunction() {
        var token = new JwtAuthenticationToken(jwt());

        assertThat(FunctionPredicateUtils.authorizedFunctionMatch(
                CALLER_NCA_ID, token, sharedFunction(SHARED_FUNCTION, VERSION_2))).isTrue();
    }

    @Test
    void notaryAssertionCoversEveryVersionOnlyForWildcardEntries() {
        var wildcard = notaryToken(entry(SHARED_FUNCTION, null));
        var specific = notaryToken(entry(SHARED_FUNCTION, VERSION_1));

        assertThat(FunctionPredicateUtils.notaryAssertionCovers(wildcard, SHARED_FUNCTION, null))
                .isTrue();
        assertThat(FunctionPredicateUtils.notaryAssertionCovers(specific, SHARED_FUNCTION, null))
                .isFalse();
        assertThat(FunctionPredicateUtils.notaryAssertionCovers(specific, null, VERSION_1))
                .isFalse();
    }

    private static FunctionEntity sharedFunction(UUID functionId, UUID versionId) {
        var function = mock(FunctionEntity.class);
        when(function.getNcaId()).thenReturn(OWNER_NCA_ID);
        when(function.getFunctionId()).thenReturn(functionId);
        when(function.getFunctionVersionId()).thenReturn(versionId);
        when(function.getFunctionLevelAuthorizedAccounts()).thenReturn(Set.of(CALLER_NCA_ID));
        return function;
    }

    private static NotaryServiceAuthenticationToken notaryToken(BasicFunctionDto... functions) {
        var assertion = new InvocationAssertion(CALLER_NCA_ID, null, null, List.of(functions),
                                                "client");
        return new NotaryServiceAuthenticationToken(jwt(), List.of(), assertion);
    }

    private static BasicFunctionDto entry(UUID functionId, UUID versionId) {
        return BasicFunctionDto.builder().functionId(functionId).functionVersionId(versionId).build();
    }

    private static Jwt jwt() {
        return Jwt.withTokenValue("token").header("alg", "none").subject("someone").build();
    }
}
