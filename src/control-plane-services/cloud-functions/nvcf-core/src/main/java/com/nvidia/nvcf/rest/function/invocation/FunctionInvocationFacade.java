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

import static com.nvidia.nvcf.configuration.notary.NotaryAuthManagerConfiguration.VALIDITY;
import static com.nvidia.nvcf.service.apikeys.ApiKeysService.isApiKeyAuth;
import static com.nvidia.nvcf.service.function.FunctionPredicateUtils.authorizedFunctionMatch;
import static com.nvidia.nvcf.service.function.FunctionPredicateUtils.notaryAssertionCovers;
import static com.nvidia.nvcf.service.function.FunctionPredicateUtils.privateFunctionMatch;
import static java.lang.String.format;

import com.nvidia.boot.exceptions.ForbiddenException;
import com.nvidia.boot.exceptions.NotFoundException;
import com.nvidia.nvcf.configuration.notary.NotaryServiceAuthenticationToken;
import com.nvidia.nvcf.rest.function.invocation.dto.InvocableFunctionDto;
import com.nvidia.nvcf.rest.function.invocation.dto.InvocationTokenRequest;
import com.nvidia.nvcf.rest.function.invocation.dto.InvocationTokenResponse;
import com.nvidia.nvcf.rest.function.invocation.dto.ListInvocableFunctionsResponse;
import com.nvidia.nvcf.rest.function.invocation.dto.MultiFunctionsInvocationTokenRequest;
import com.nvidia.nvcf.rest.function.management.dto.BasicFunctionDto;
import com.nvidia.nvcf.rest.function.management.dto.FunctionStatusEnum;
import com.nvidia.nvcf.rest.function.management.dto.VisibilityEnum;
import com.nvidia.nvcf.service.function.FunctionManagementService;
import com.nvidia.nvcf.service.function.invocation.FunctionInvocationValidationService;
import com.nvidia.nvcf.service.token.client.NotaryClient;
import jakarta.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.security.core.Authentication;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class FunctionInvocationFacade {

    private static final String MESG_VALIDATED_FUNCTION_ID_ON_RESPONSE_LOOKUP =
            "Function invocation request id '{}': Validated function id '{}' belongs to account '{}'";
    private static final String MESG_FUNCTION_NOT_IN_INVOCATION_TOKEN =
            "Function '%s' version '%s' is not covered by the invocation token";
    private static final String MESG_INVALID_REQUEST_ID =
            "Function invocation request id '%s': Invalid invocation request id specified";

    private final NotaryClient notaryClient;
    private final FunctionInvocationValidationService functionInvocationValidationService;
    private final FunctionManagementService functionManagementService;

    /**
     * Lists the function and version ids of the invocable functions for the bearer token: the
     * function versions that the function listing returns for the same bearer token, in ACTIVE
     * or DEGRADING status.
     */
    public ListInvocableFunctionsResponse listInvocableFunctions(
            String ncaId,
            Authentication authentication,
            Set<VisibilityEnum> visibilities) {
        var functions = functionManagementService
                .getFunctions(ncaId,
                              function -> privateFunctionMatch(ncaId, authentication, function),
                              function -> authorizedFunctionMatch(ncaId, authentication, function),
                              visibilities)
                .stream()
                .filter(function -> function.status() == FunctionStatusEnum.ACTIVE
                        || function.status() == FunctionStatusEnum.DEGRADING)
                .map(function -> new InvocableFunctionDto(function.id(), function.versionId()))
                .toList();
        return new ListInvocableFunctionsResponse(functions);
    }

    public InvocationTokenResponse issueFunctionInvocationToken(
            InvocationTokenRequest request,
            String ncaId,
            UUID functionId,
            @Nullable UUID versionId,
            Authentication authentication) {
        validateAccess(functionId, versionId, UUID.randomUUID(), ncaId, authentication);
        var functions = authorizeRequestedFunctions(
                List.of(BasicFunctionDto.builder()
                                .functionId(functionId)
                                .functionVersionId(versionId)
                                .build()),
                ncaId, authentication);
        var newRequest = MultiFunctionsInvocationTokenRequest.builder()
                .functions(functions)
                .clientId(request.clientId())
                .build();
        var token = notaryClient.issueFunctionInvocationAssertionToken(newRequest, ncaId);
        return new InvocationTokenResponse(token, (int) VALIDITY.toSeconds());
    }

    public InvocationTokenResponse issueMultiFunctionsInvocationToken(
            MultiFunctionsInvocationTokenRequest invocationTokenRequest,
            String ncaId,
            Authentication authentication) {
        var functions = authorizeRequestedFunctions(invocationTokenRequest.functions(), ncaId,
                                                    authentication);
        var signedRequest = functions.equals(invocationTokenRequest.functions())
                ? invocationTokenRequest
                : MultiFunctionsInvocationTokenRequest.builder()
                        .functions(functions)
                        .clientId(invocationTokenRequest.clientId())
                        .build();
        var token = notaryClient.issueFunctionInvocationAssertionToken(signedRequest, ncaId);
        return new InvocationTokenResponse(token, (int) VALIDITY.toSeconds());
    }

    /**
     * Returns the functions to sign into an invocation token.
     *
     * <p>A JWT caller has no per-function restriction, so its entries are not looked up here; the
     * invocation path checks account ownership and sharing for every function in the token.
     * An API key restricted by resources, or a Notary invocation token, must not be able to
     * widen its function set by minting a new token. An entry without a version means every
     * version, so it is kept only when the caller may invoke every version; otherwise it is
     * replaced by the versions the caller is authorized for.
     */
    private List<BasicFunctionDto> authorizeRequestedFunctions(
            List<BasicFunctionDto> functions,
            String ncaId,
            Authentication authentication) {
        if (authentication instanceof NotaryServiceAuthenticationToken notaryToken) {
            for (var function : functions) {
                if (!notaryAssertionCovers(notaryToken,
                                           function.functionId(),
                                           function.functionVersionId())) {
                    var mesg = format(MESG_FUNCTION_NOT_IN_INVOCATION_TOKEN,
                                      function.functionId(), function.functionVersionId());
                    log.error(mesg);
                    throw new ForbiddenException(mesg);
                }
            }
            return functions;
        }
        var apiKeyAccess = isApiKeyAuth(authentication);
        if (apiKeyAccess.isEmpty()) {
            return functions;
        }
        var access = apiKeyAccess.get();
        if (access.privateFunctionsAllowed() && access.azpFunctionsAllowed()) {
            return functions;
        }
        var authorized = new ArrayList<BasicFunctionDto>();
        for (var function : functions) {
            var functionId = function.functionId();
            var versionId = function.functionVersionId();
            if (functionId == null) {
                var mesg = format(MESG_FUNCTION_NOT_IN_INVOCATION_TOKEN, null, versionId);
                log.error(mesg);
                throw new ForbiddenException(mesg);
            }
            if (access.hasResourcesScopedForFunction(functionId, versionId)) {
                authorized.add(function);
                continue;
            }
            var contexts = functionInvocationValidationService.lookupAndValidateAccess(
                    authentication, ncaId, functionId, versionId);
            if (versionId != null) {
                authorized.add(function);
                continue;
            }
            contexts.stream()
                    .map(context -> context.targetFunction().getFunctionVersionId())
                    .distinct()
                    .map(version -> BasicFunctionDto.builder()
                            .functionId(functionId)
                            .functionVersionId(version)
                            .build())
                    .forEach(authorized::add);
        }
        return authorized;
    }

    public void validateAccess(
            UUID functionId, @Nullable UUID functionVersionId, UUID requestId, String ncaId,
            Authentication authentication) {
        // check for nca id match before waiting for polling and response handling
        // the wrong account owner should not be able to trigger any response
        // consumption or metrics or know if or when the function invocation completed
        var candidateFunction = functionInvocationValidationService.lookupAndValidateAccess(
                authentication, ncaId, functionId, functionVersionId).getFirst();
        if (candidateFunction == null) {
            var mesg = format(MESG_INVALID_REQUEST_ID, requestId);
            log.error(mesg);
            throw new NotFoundException(mesg);
        }
        log.debug(MESG_VALIDATED_FUNCTION_ID_ON_RESPONSE_LOOKUP, requestId,
                  candidateFunction.targetFunction().getFunctionId(),
                  candidateFunction.targetFunction().getNcaId());
    }
}
