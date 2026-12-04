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
package com.nvidia.nvcf.rest.function.invocation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.nvidia.boot.exceptions.ForbiddenException;
import com.nvidia.boot.exceptions.NotFoundException;
import com.nvidia.nvcf.configuration.notary.NotaryServiceAuthenticationToken;
import com.nvidia.nvcf.persistence.function.entity.FunctionEntity;
import com.nvidia.nvcf.persistence.function.entity.FunctionStatus;
import com.nvidia.nvcf.rest.function.invocation.dto.InvocationTokenRequest;
import com.nvidia.nvcf.rest.function.invocation.dto.MultiFunctionsInvocationTokenRequest;
import com.nvidia.nvcf.rest.function.management.dto.BasicFunctionDto;
import com.nvidia.nvcf.service.apikeys.ApiKeyValidationResult;
import com.nvidia.nvcf.service.azp.AuthorizedPartiesService;
import com.nvidia.nvcf.service.function.FunctionLookupService;
import com.nvidia.nvcf.service.function.FunctionManagementService;
import com.nvidia.nvcf.service.function.invocation.FunctionInvocationValidationService;
import com.nvidia.nvcf.service.function.invocation.FunctionInvocationValidationService.FunctionContext;
import com.nvidia.nvcf.service.token.client.NotaryClient;
import com.nvidia.nvcf.service.token.client.NotaryService.InvocationAssertion;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;

class FunctionInvocationFacadeTest {

    private static final String NCA_ID = "nca-a";
    private static final UUID FUNCTION_A = UUID.randomUUID();
    private static final UUID FUNCTION_B = UUID.randomUUID();
    private static final UUID VERSION_1 = UUID.randomUUID();
    private static final UUID VERSION_2 = UUID.randomUUID();

    private final NotaryClient notaryClient = mock(NotaryClient.class);
    private final FunctionInvocationValidationService validationService =
            mock(FunctionInvocationValidationService.class);
    private final FunctionInvocationFacade facade = new FunctionInvocationFacade(
            notaryClient, validationService, mock(FunctionManagementService.class));

    @Test
    void resourceRestrictedApiKeyCannotMintTokenForAnotherFunction() {
        var authentication = apiKey(new ApiKeyValidationResult.Resource(
                "function", FUNCTION_A + "/*"));
        when(validationService.lookupAndValidateAccess(authentication, NCA_ID, FUNCTION_B, null))
                .thenThrow(new NotFoundException("not found"));

        assertThatThrownBy(() -> facade.issueMultiFunctionsInvocationToken(
                request(entry(FUNCTION_A, null), entry(FUNCTION_B, null)),
                NCA_ID, authentication))
                .isInstanceOf(NotFoundException.class);
        verify(notaryClient, never()).issueFunctionInvocationAssertionToken(any(), anyString());
    }

    @Test
    void resourceRestrictedApiKeyMintsTokenForItsScopedFunctionsWithoutLookup() {
        var authentication = apiKey(
                new ApiKeyValidationResult.Resource("function", FUNCTION_A + "/" + VERSION_1));
        var request = request(entry(FUNCTION_A, VERSION_1));
        when(notaryClient.issueFunctionInvocationAssertionToken(request, NCA_ID))
                .thenReturn("token");

        var response = facade.issueMultiFunctionsInvocationToken(request, NCA_ID, authentication);

        assertThat(response.accessToken()).isEqualTo("token");
        verifyNoInteractions(validationService);
    }

    @Test
    void restrictedApiKeyEntriesOutsideItsResourcesUseTheSingleTokenChecks() {
        var authentication = apiKey(
                new ApiKeyValidationResult.Resource("account-functions", "*"));
        var request = request(entry(FUNCTION_B, VERSION_2));
        var context = context(FUNCTION_B, VERSION_2);
        when(validationService.lookupAndValidateAccess(authentication, NCA_ID, FUNCTION_B,
                                                       VERSION_2))
                .thenReturn(List.of(context));
        when(notaryClient.issueFunctionInvocationAssertionToken(request, NCA_ID))
                .thenReturn("token");

        var response = facade.issueMultiFunctionsInvocationToken(request, NCA_ID, authentication);

        assertThat(response.accessToken()).isEqualTo("token");
        verify(validationService).lookupAndValidateAccess(authentication, NCA_ID, FUNCTION_B,
                                                          VERSION_2);
    }

    @Test
    void restrictedApiKeyCannotMintTokenWithoutFunctionId() {
        var authentication = apiKey(new ApiKeyValidationResult.Resource(
                "function", FUNCTION_A + "/*"));

        assertThatThrownBy(() -> facade.issueMultiFunctionsInvocationToken(
                request(entry(null, VERSION_1)), NCA_ID, authentication))
                .isInstanceOf(ForbiddenException.class);
        verifyNoInteractions(notaryClient);
    }

    @Test
    void unrestrictedApiKeyMintsTokenWithoutLookup() {
        var authentication = apiKey(
                new ApiKeyValidationResult.Resource("account-functions", "*"),
                new ApiKeyValidationResult.Resource("authorized-functions", "*"));
        var request = request(entry(FUNCTION_A, null), entry(FUNCTION_B, VERSION_2));
        when(notaryClient.issueFunctionInvocationAssertionToken(request, NCA_ID))
                .thenReturn("token");

        facade.issueMultiFunctionsInvocationToken(request, NCA_ID, authentication);

        verifyNoInteractions(validationService);
    }

    @Test
    void jwtCallerMintsTokenWithoutLookup() {
        var authentication = new JwtAuthenticationToken(jwt());
        var request = request(entry(FUNCTION_A, null), entry(FUNCTION_B, VERSION_2));
        when(notaryClient.issueFunctionInvocationAssertionToken(request, NCA_ID))
                .thenReturn("token");

        facade.issueMultiFunctionsInvocationToken(request, NCA_ID, authentication);

        verifyNoInteractions(validationService);
        verify(notaryClient).issueFunctionInvocationAssertionToken(eq(request), eq(NCA_ID));
    }

    @Test
    void notaryTokenCanMintTokenForTheFunctionsItAlreadyCovers() {
        var authentication = notaryToken(entry(FUNCTION_A, null), entry(FUNCTION_B, VERSION_1));
        var request = request(entry(FUNCTION_A, VERSION_2), entry(FUNCTION_B, VERSION_1));
        when(notaryClient.issueFunctionInvocationAssertionToken(request, NCA_ID))
                .thenReturn("token");

        var response = facade.issueMultiFunctionsInvocationToken(request, NCA_ID, authentication);

        assertThat(response.accessToken()).isEqualTo("token");
    }

    @Test
    void notaryTokenCannotMintTokenForAnotherFunction() {
        var authentication = notaryToken(entry(FUNCTION_A, null));

        assertThatThrownBy(() -> facade.issueMultiFunctionsInvocationToken(
                request(entry(FUNCTION_B, VERSION_1)), NCA_ID, authentication))
                .isInstanceOf(ForbiddenException.class);
        verifyNoInteractions(notaryClient);
    }

    @Test
    void notaryTokenForOneVersionCannotMintTokenForEveryVersion() {
        var authentication = notaryToken(entry(FUNCTION_A, VERSION_1));

        assertThatThrownBy(() -> facade.issueMultiFunctionsInvocationToken(
                request(entry(FUNCTION_A, null)), NCA_ID, authentication))
                .isInstanceOf(ForbiddenException.class);
        assertThatThrownBy(() -> facade.issueMultiFunctionsInvocationToken(
                request(entry(FUNCTION_A, VERSION_2)), NCA_ID, authentication))
                .isInstanceOf(ForbiddenException.class);
        verifyNoInteractions(notaryClient);
    }

    @Test
    void versionScopedApiKeyMintsOnlyItsVersionWhenVersionIsOmitted() {
        var facade = facadeWithRealValidator(FUNCTION_A, VERSION_1, VERSION_2);
        var authentication = apiKey(new ApiKeyValidationResult.Resource(
                "function", FUNCTION_A + "/" + VERSION_1));
        var captor = ArgumentCaptor.forClass(MultiFunctionsInvocationTokenRequest.class);
        when(notaryClient.issueFunctionInvocationAssertionToken(captor.capture(), eq(NCA_ID)))
                .thenReturn("token");

        facade.issueMultiFunctionsInvocationToken(request(entry(FUNCTION_A, null)), NCA_ID,
                                                  authentication);

        assertThat(captor.getValue().functions()).containsExactly(entry(FUNCTION_A, VERSION_1));
    }

    @Test
    void versionScopedApiKeyGetsOnlyItsVersionFromTheSingleFunctionEndpoint() {
        var facade = facadeWithRealValidator(FUNCTION_A, VERSION_1, VERSION_2);
        var authentication = apiKey(new ApiKeyValidationResult.Resource(
                "function", FUNCTION_A + "/" + VERSION_1));
        var captor = ArgumentCaptor.forClass(MultiFunctionsInvocationTokenRequest.class);
        when(notaryClient.issueFunctionInvocationAssertionToken(captor.capture(), eq(NCA_ID)))
                .thenReturn("token");

        facade.issueFunctionInvocationToken(InvocationTokenRequest.builder().clientId("c").build(),
                                            NCA_ID, FUNCTION_A, null, authentication);

        assertThat(captor.getValue().functions()).containsExactly(entry(FUNCTION_A, VERSION_1));
    }

    @Test
    void allVersionsApiKeyKeepsTheWildcardEntry() {
        var facade = facadeWithRealValidator(FUNCTION_A, VERSION_1, VERSION_2);
        var authentication = apiKey(new ApiKeyValidationResult.Resource(
                "function", FUNCTION_A + "/*"));
        var captor = ArgumentCaptor.forClass(MultiFunctionsInvocationTokenRequest.class);
        when(notaryClient.issueFunctionInvocationAssertionToken(captor.capture(), eq(NCA_ID)))
                .thenReturn("token");

        facade.issueMultiFunctionsInvocationToken(request(entry(FUNCTION_A, null)), NCA_ID,
                                                  authentication);

        assertThat(captor.getValue().functions()).containsExactly(entry(FUNCTION_A, null));
    }

    @Test
    void versionScopedNotaryTokenCannotMintEveryVersionFromTheSingleFunctionEndpoint() {
        var facade = facadeWithRealValidator(FUNCTION_A, VERSION_1, VERSION_2);
        var authentication = notaryToken(entry(FUNCTION_A, VERSION_1));

        assertThatThrownBy(() -> facade.issueFunctionInvocationToken(
                InvocationTokenRequest.builder().clientId("c").build(),
                NCA_ID, FUNCTION_A, null, authentication))
                .isInstanceOf(ForbiddenException.class);
        verifyNoInteractions(notaryClient);
    }

    private FunctionInvocationFacade facadeWithRealValidator(UUID functionId, UUID... versions) {
        var functionLookupService = mock(FunctionLookupService.class);
        when(functionLookupService.lookupUsingAccountIdAndFunctionId(NCA_ID, functionId))
                .thenAnswer(invocation -> Stream.of(versions)
                        .map(version -> ownFunction(functionId, version)));
        var validator = new FunctionInvocationValidationService(
                mock(AuthorizedPartiesService.class), functionLookupService);
        return new FunctionInvocationFacade(notaryClient, validator,
                                            mock(FunctionManagementService.class));
    }

    private static FunctionEntity ownFunction(UUID functionId, UUID versionId) {
        var function = mock(FunctionEntity.class);
        when(function.getNcaId()).thenReturn(NCA_ID);
        when(function.getFunctionId()).thenReturn(functionId);
        when(function.getFunctionVersionId()).thenReturn(versionId);
        when(function.getFunctionStatus()).thenReturn(FunctionStatus.ACTIVE);
        return function;
    }

    private static Authentication apiKey(ApiKeyValidationResult.Resource... resources) {
        var result = new ApiKeyValidationResult(
                true, NCA_ID, NCA_ID, "owner",
                new ApiKeyValidationResult.Policy(List.of(resources),
                                                  List.of("invoke_function"), "nvcf"));
        return result.toBearerTokenAuthentication("nvapi-test");
    }

    static NotaryServiceAuthenticationToken notaryToken(BasicFunctionDto... functions) {
        var assertion = new InvocationAssertion(NCA_ID, null, null, List.of(functions), "client");
        return new NotaryServiceAuthenticationToken(jwt(), List.of(), assertion);
    }

    private static Jwt jwt() {
        return Jwt.withTokenValue("token").header("alg", "none").subject("someone").build();
    }

    private static MultiFunctionsInvocationTokenRequest request(BasicFunctionDto... functions) {
        return MultiFunctionsInvocationTokenRequest.builder()
                .functions(List.of(functions))
                .clientId("client")
                .build();
    }

    private static BasicFunctionDto entry(UUID functionId, UUID versionId) {
        return BasicFunctionDto.builder().functionId(functionId).functionVersionId(versionId).build();
    }

    private static FunctionContext context(UUID functionId, UUID versionId) {
        var function = mock(FunctionEntity.class);
        when(function.getNcaId()).thenReturn(NCA_ID);
        when(function.getFunctionId()).thenReturn(functionId);
        when(function.getFunctionVersionId()).thenReturn(versionId);
        return new FunctionContext("owner", NCA_ID, function);
    }
}
