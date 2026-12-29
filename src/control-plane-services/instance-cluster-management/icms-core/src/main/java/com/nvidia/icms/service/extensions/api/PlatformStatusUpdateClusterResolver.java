/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */
package com.nvidia.icms.service.extensions.api;

import com.nvidia.icms.outbound.cassandra.byoc.entity.ClusterEntity;
import jakarta.annotation.Nullable;
import java.util.Optional;
import org.springframework.security.core.Authentication;

/** Resolves a first-party callback whose credential identifies a service rather than a cluster. */
@FunctionalInterface
public interface PlatformStatusUpdateClusterResolver {

    /**
     * Return a registered platform cluster only if the authenticated caller can represent the
     * reported zone and the platform permits the request's account to use that zone.
     */
    Optional<ClusterEntity> resolve(@Nullable Authentication caller, @Nullable String reportedZone,
            @Nullable String requestNcaId);
}
