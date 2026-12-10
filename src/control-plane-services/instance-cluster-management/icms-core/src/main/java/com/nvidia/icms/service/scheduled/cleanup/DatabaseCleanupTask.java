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
package com.nvidia.icms.service.scheduled.cleanup;

import com.google.common.base.Stopwatch;
import com.nvidia.icms.configuration.bean.IcmsConfigurationProperties;
import com.nvidia.icms.service.LockProviderService;
import com.nvidia.icms.service.telemetry.TelemetryEventClient;
import com.nvidia.icms.service.telemetry.TelemetryEventClient.EventMetaData;
import com.nvidia.icms.service.telemetry.model.Events;
import com.nvidia.icms.service.telemetry.model.GenericMetric;
import com.nvidia.icms.util.PeriodOfTime;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@AllArgsConstructor
@Service
public class DatabaseCleanupTask {

    public static final String STARTED_ALL_DAYS = "STARTED_ALL_DAYS";
    public static final String STARTED = "STARTED";
    public static final String COMPLETED_DAY = "COMPLETED_DAY";
    public static final String COMPLETED_ALL_DAYS = "COMPLETED_ALL_DAYS";

    private final IcmsConfigurationProperties icmsConfigurationProperties;

    private final TelemetryEventClient telemetryEventClient;

    private final LockProviderService lockProviderService;

    public void execute(DatabaseCleanupExecutor cleanupExecutor, String jobName) {

        if (cleanupExecutor == null) {
            log.info(" DatabaseCleanupExecutor is not provided, avoiding further processing");
            return;
        }

        if (!icmsConfigurationProperties.isDatabaseCleanupTaskEnabled()) {
            log.info("DatabaseCleanupTask is not enabled, avoiding further processing");
            return;
        }

        Stopwatch stopwatch = Stopwatch.createUnstarted();
        stopwatch.start();

        try {
            sendTelemetryEvent(STARTED_ALL_DAYS, jobName, null, null);

            log.info("Started {} task. Generating range of days for processing", jobName);

            int daysToCheck = icmsConfigurationProperties.getDatabaseCleanupLookupPeriodInDays();
            int daysToKeep = icmsConfigurationProperties.getDatabaseRecordsTtlInDays();

            log.info("Database cleanup task {}: daysToCheck {}, daysToKeep {}", jobName, daysToCheck, daysToKeep);

            Instant today = Instant.now().truncatedTo(ChronoUnit.DAYS);
            List<PeriodOfTime> periodsToCheck = PeriodOfTime.buildPeriodsForDates(
                    today.minus(daysToCheck, ChronoUnit.DAYS),
                    today,
                    1
            );

            Collections.shuffle(periodsToCheck);

            Instant retentionCutoff = today.minus(daysToKeep, ChronoUnit.DAYS);
            periodsToCheck.forEach(period -> {
                if (!period.start().isBefore(retentionCutoff)) {
                    return;
                }
                String lockName = String.format("databaseCleanup-%s-%s", jobName, period.start().toString());
                if (lockProviderService.obtainLockWithTtl(lockName,
                                                           icmsConfigurationProperties.getDatabaseCleanupLockTtlInSeconds())) {
                    executeCleanupLogic(cleanupExecutor, jobName, period.start());
                }
            });

            log.info("Completed {} job", jobName);
        } catch (Exception exception) {
            sendErrorTelemetryEvent(jobName, null, exception);
            log.error(String.format("Exception in job %s when started execution per-day, error %s",
                                    jobName,
                                    exception.getMessage()),
                      exception);
            throw exception;
        }

        sendTelemetryEvent(COMPLETED_ALL_DAYS, jobName, null, stopwatch);
    }

    private void executeCleanupLogic(DatabaseCleanupExecutor cleanupExecutor,
                                     String jobName,
                                     Instant day) {
        try {
            log.info("Processing database cleanup task {} for {} ", jobName, day.toString());
            sendTelemetryEvent(STARTED, jobName, day, null);

            cleanupExecutor.cleanupRecordsFromMainTable(day);
            sendTelemetryEvent(COMPLETED_DAY, jobName, day, null);
        } catch (Exception e) {
            String message = String.format(
                    "Database cleanup task %s for %s: Exception while running the job : %s",
                    jobName, day.toString(), e.getMessage());
            log.error(message, e);
            sendErrorTelemetryEvent(jobName, day, e);
            throw e;
        }
    }

    private void sendTelemetryEvent(String status, String jobName, Instant day, Stopwatch stopwatch) {
        telemetryEventClient.triggerEvent(List.of(new GenericMetric()
                                                           .withMetadata(getDefaultMetadata(status, jobName, day, stopwatch))
                                                           .withEventName(Events.DATABASE_CLEANUP_TASK.toString())));
    }

    private void sendErrorTelemetryEvent(String jobName, Instant day, Exception e) {
        telemetryEventClient.triggerEvent(List.of(new GenericMetric()
                                                           .withMetadata(getDefaultMetadata("FAILED", jobName, day, null))
                                                           .withError(e.getMessage())
                                                           .withEventName(Events.DATABASE_CLEANUP_TASK.toString())));
    }

    private Map<String, Object> getDefaultMetadata(String status, String jobName, Instant day, Stopwatch stopwatch) {
        Map<String, Object> metadata = new HashMap<>();
        metadata.put(EventMetaData.TASK_STATUS.getName(), status);
        metadata.put(EventMetaData.JOB_NAME.getName(), jobName);

        if (day != null) {
            metadata.put(EventMetaData.PROCESSED_DAY.getName(), day.toString());
        }

        if (stopwatch != null) {
            metadata.put(EventMetaData.EXECUTION_TIME.getName(),
                         stopwatch.elapsed(TimeUnit.SECONDS));
        }

        return metadata;
    }

}
