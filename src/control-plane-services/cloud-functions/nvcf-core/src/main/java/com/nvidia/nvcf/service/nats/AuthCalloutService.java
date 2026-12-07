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
package com.nvidia.nvcf.service.nats;

import com.nvidia.boot.exceptions.ForbiddenException;
import com.nvidia.nvcf.configuration.nats.NatsConfiguration.NatsProperties;
import com.nvidia.nvcf.service.token.GrpcTokenService;
import com.nvidia.nvcf.service.token.GrpcTokenService.NvcfIssuedToken.TokenType;
import com.nvidia.nvcf.service.worker.WorkerNatsService;
import io.nats.jwt.Permission;
import io.nats.jwt.ResponsePermission;
import io.nats.jwt.UserClaim;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Slf4j
@Service
@RequiredArgsConstructor
public class AuthCalloutService {

    public static final String API_USER_ACCOUNT = "Worker";

    private final GrpcTokenService grpcTokenService;
    private final NatsProperties natsProperties;

    /**
     * Validates a webhook plugin token and returns the user claim and user ID.
     * Only supports the webhook plugin and the configured worker account, which workers are
     * told at launch. The result carries that same account back to the auth callout.
     */
    public WebhookValidationResult validateWebhookPlugin(
            String account, String pluginName, String payload) {
        if (!"webhook".equals(pluginName)) {
            throw new ForbiddenException("Only webhook plugin is supported");
        }

        var workerAccount = natsProperties.getAuthCalloutWorkerAccount();
        if (!Objects.equals(workerAccount, account)) {
            throw new ForbiddenException(
                    "Webhook plugin can only be used with the %s account".formatted(workerAccount));
        }

        // Validate as worker token and create UserClaim - reuse existing logic
        var nvcfIssuedToken = grpcTokenService.validateToken(payload, TokenType.WORKER);
        var userClaim = createWorkerUserClaim(nvcfIssuedToken);

        log.debug("Successfully validated webhook plugin for function version: {}",
                  nvcfIssuedToken.functionVersionId());

        return new WebhookValidationResult(
                "worker-" + nvcfIssuedToken.functionVersionId(),
                workerAccount,
                userClaim
        );
    }

    private UserClaim createWorkerUserClaim(GrpcTokenService.NvcfIssuedToken nvcfIssuedToken) {
        var functionVersionId = nvcfIssuedToken.functionVersionId();
        // rq.${region}.${function_version}.${request_id}
        // stateful_session.lookup.${region}.${function_version}.${request_id}
        // stateful_session.reconnect.${request_id}
        // llsrq.${region}.${function_version}.${request_id}
        // rq_polling.${request_id}
        // nvcf.cancel.${function_version} (invocation service broadcasts client
        //   disconnects/cancellations so workers can tear down in-flight inference)
        var allowedSubjects = new ArrayList<>(List.of(
                "rq.*.%s.>".formatted(functionVersionId),
                "stateful_session.lookup.*.%s.>".formatted(functionVersionId),
                "stateful_session.reconnect.>",
                "llsrq.*.%s.>".formatted(functionVersionId),
                "nvcf.cancel.%s".formatted(functionVersionId)));
        if (natsProperties.isAuthCalloutScopedWorkerPermissions()) {
            allowedSubjects.addAll(scopedJetStreamSubjects(functionVersionId));
            allowedSubjects.add("rq_polling.*");
        } else {
            allowedSubjects.addAll(List.of(
                    "$JS.API.STREAM.INFO.*",
                    "rq_polling.*",
                    // for workers to purge their registration in stateful_session.lookup
                    "$JS.API.STREAM.PURGE.*",
                    "$JS.API.CONSUMER.INFO.>",
                    "$JS.API.CONSUMER.MSG.NEXT.*.*",
                    "$JS.ACK.>"));
        }
        allowedSubjects.add("_INBOX.>");
        var permission = new Permission().allow(allowedSubjects);
        return new UserClaim().pub(permission).sub(permission)
                .resp(new ResponsePermission().max(1));
    }

    /**
     * JetStream API subjects for the request queues of one function version. Stream and consumer
     * names are single subject tokens, so they are listed per configured region.
     */
    private List<String> scopedJetStreamSubjects(UUID functionVersionId) {
        var regions = new LinkedHashSet<String>();
        regions.add(natsProperties.getRegion());
        if (natsProperties.getSecondaryRegions() != null) {
            regions.addAll(natsProperties.getSecondaryRegions());
        }
        var subjects = new ArrayList<String>();
        for (var region : regions) {
            requireSubjectToken(region);
            var stream = WorkerNatsService.getRegionalStreamName(region, functionVersionId);
            var consumer = stream + "_workers";
            var lookupStream = "stateful_session_lookup_" + region;
            subjects.add("$JS.API.STREAM.INFO." + stream);
            subjects.add("$JS.API.STREAM.INFO." + lookupStream);
            // Workers purge their own registration with a subject filter in the request body.
            // NATS permissions cannot constrain that body, so this grant still allows purging
            // the whole shared lookup stream. Narrowing it needs a protocol change, such as
            // per-subject rollup publishes on the worker's own lookup subjects.
            subjects.add("$JS.API.STREAM.PURGE." + lookupStream);
            subjects.add("$JS.API.CONSUMER.INFO." + stream + "." + consumer);
            subjects.add("$JS.API.CONSUMER.MSG.NEXT." + stream + "." + consumer);
            // Acks use $JS.ACK.<stream>.<consumer>... or, with the v2 format,
            // $JS.ACK.<domain>.<account hash>.<stream>.<consumer>...
            subjects.add("$JS.ACK." + stream + "." + consumer + ".>");
            subjects.add("$JS.ACK.*.*." + stream + "." + consumer + ".>");
        }
        return subjects;
    }

    // Regions become part of stream names and subject tokens, so they must be single tokens.
    private static void requireSubjectToken(String region) {
        if (region == null || region.isEmpty()
                || region.chars().anyMatch(c -> c == '.' || c == '*' || c == '>'
                        || Character.isWhitespace(c))) {
            throw new IllegalStateException(
                    "NATS region '%s' is not a valid subject token".formatted(region));
        }
    }

    public record WebhookValidationResult(String userId, String account, UserClaim userClaim) {

    }

    public record AuthCalloutPluginRequest(String account, String pluginName, String payload) {

        public static AuthCalloutPluginRequest fromToken(String token, JsonMapper jsonMapper)
                throws JacksonException {
            var jsonToken = Base64.getUrlDecoder().decode(token);
            var request = jsonMapper.readValue(jsonToken, AuthCalloutPluginRequest.class);
            if (!StringUtils.hasText(request.account()) || !StringUtils.hasText(
                    request.pluginName())
                    || !StringUtils.hasText(request.payload())) {
                throw new IllegalArgumentException("Invalid auth callout plugin token");
            }
            return request;
        }

        @SneakyThrows
        public char[] toToken(JsonMapper jsonMapper) {
            var bytes = jsonMapper.writeValueAsBytes(this);
            return Base64.getUrlEncoder().encodeToString(bytes).toCharArray();
        }
    }
}
