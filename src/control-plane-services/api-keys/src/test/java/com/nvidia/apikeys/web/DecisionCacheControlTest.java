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
package com.nvidia.apikeys.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

import com.nvidia.apikeys.dto.authz.AuthzRequest;
import com.nvidia.apikeys.dto.authz.AuthzResponse;
import com.nvidia.apikeys.dto.introspection.IntrospectionRequest;
import com.nvidia.apikeys.dto.introspection.IntrospectionResponse;
import com.nvidia.apikeys.facade.AuthzFacade;
import com.nvidia.apikeys.facade.IntrospectionFacade;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;

@ExtendWith(MockitoExtension.class)
class DecisionCacheControlTest {

    @Mock
    private IntrospectionFacade introspectionFacade;

    @Mock
    private AuthzFacade authzFacade;

    @Test
    void introspectionResponseIsNotStoredBySharedCaches() {
        when(introspectionFacade.introspect(any())).thenReturn(new IntrospectionResponse());

        ResponseEntity<IntrospectionResponse> response =
                new IntrospectionController(introspectionFacade)
                        .introspectKey(new IntrospectionRequest("service", "key"));

        assertThat(response.getHeaders().getFirst(HttpHeaders.CACHE_CONTROL))
                .isEqualTo("max-age=360, private");
    }

    @Test
    void authorizationResponseIsNotStoredBySharedCaches() {
        when(authzFacade.runPolicy(eq("namespace"), eq("policy"), any()))
                .thenReturn(new AuthzResponse());

        ResponseEntity<AuthzResponse> response = new AuthzController(authzFacade)
                .runAuthz("namespace", "policy", new AuthzRequest());

        assertThat(response.getHeaders().getFirst(HttpHeaders.CACHE_CONTROL))
                .isEqualTo("max-age=60, private");
    }
}
