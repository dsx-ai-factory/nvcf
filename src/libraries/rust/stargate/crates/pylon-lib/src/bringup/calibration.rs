// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt, TryStreamExt};
use stargate_protocol::common::valid_last_mean_input_tps;
use uuid::Uuid;

use crate::generated_request_id::GeneratedRequestKind;
use crate::runtime_state::{ModelGeneration, PylonRuntimeState};
use crate::stats::StatsCollectorControl;

use super::CalibrationConfig;
use super::upstream::{BringupError, send_completion_request};

pub(super) const CALIBRATION_PROMPT_UNITS_FLOOR: usize = 256;

pub(crate) async fn run_calibration(
    http_client: &reqwest::Client,
    upstream_http_base_url: &str,
    generation: &ModelGeneration,
    config: &CalibrationConfig,
    stats_control: &StatsCollectorControl,
    runtime_state: &PylonRuntimeState,
) -> Result<(), BringupError> {
    let model_id = generation.model_id();
    if config.calibration_requests == 0 {
        return Err(BringupError::InvalidCalibrationConfig(
            "calibration_requests must be greater than zero",
        ));
    }

    let started_at = Instant::now();
    let mut last_completed = None;
    let mut completed_prompt_units = Vec::new();

    let prompt_tokens_missing = AtomicBool::new(false);
    let mut ramp = calibration_ramp(config);
    while let Some(step) = ramp.next() {
        let result = send_calibration_batch(
            http_client,
            upstream_http_base_url,
            generation,
            config.calibration_timeout,
            step,
            runtime_state,
            config
                .fallback_input_tps
                .is_some()
                .then_some(&prompt_tokens_missing),
        )
        .await;
        // With a fallback rate, a busy reply ends the ramp like a step timeout and
        // keeps the window measured so far.
        let upstream_overloaded = config.fallback_input_tps.is_some()
            && result.as_ref().is_err_and(BringupError::is_busy);
        let outcome = if upstream_overloaded {
            Ok(CalibrationStepOutcome::Saturated)
        } else {
            result
        };
        match outcome {
            Ok(CalibrationStepOutcome::Completed) => {
                if completed_prompt_units.last() != Some(&step.prompt_units) {
                    completed_prompt_units.push(step.prompt_units);
                }
                last_completed = Some(step);
            }
            Ok(CalibrationStepOutcome::Saturated) => {
                let stats = stats_control
                    .flush_and_snapshot(generation)
                    .await
                    .map_err(|_| BringupError::StatsCollectorStopped)?
                    .ok_or(BringupError::RetiredGeneration)?;
                tracing::info!(
                    model_id,
                    last_completed_prompt_units = last_completed
                        .map_or(0, |step| step.prompt_units),
                    last_completed_concurrency = last_completed
                        .map_or(0, |step| step.concurrency),
                    last_completed_request_count = last_completed
                        .map_or(0, |step| step.request_count),
                    timed_out_prompt_units = step.prompt_units,
                    timed_out_request_count = step.request_count,
                    timed_out_concurrency = step.concurrency,
                    upstream_overloaded,
                    duration_ms = started_at.elapsed().as_secs_f64() * 1_000.0,
                    current_input_tps = stats.last_mean_input_tps,
                    current_output_tps = stats.output_tps,
                    current_queue_size = stats.queue_size,
                    current_queued_input_size = stats.queued_input_size,
                    current_stats = ?stats,
                    "model calibration reached its saturation timeout"
                );
                if !valid_last_mean_input_tps(stats.last_mean_input_tps) {
                    return Err(BringupError::InsufficientCalibrationData);
                }
                return Ok(());
            }
            Err(BringupError::PromptTooLong) => {
                let Some(prompt_units) = completed_prompt_units
                    .iter()
                    .rev()
                    .copied()
                    .find(|prompt_units| *prompt_units < step.prompt_units)
                else {
                    return Err(BringupError::PromptTooLong);
                };
                ramp.clamp_prompt_units(prompt_units);
                tracing::info!(
                    model_id,
                    rejected_prompt_units = step.prompt_units,
                    calibration_prompt_units = prompt_units,
                    "calibration prompt exceeded the model context; continuing at the last completed prompt size"
                );
            }
            Err(error) => return Err(error),
        }
    }

    unreachable!("calibration ramp is unbounded and exits only on timeout or error")
}

/// Rounds of unobserved warm-up requests a model gets at most, so a batch that
/// round-robin routing sends to the same few workers does not repeat forever.
const WARMUP_MAX_ROUNDS: usize = 4;

/// Sends rounds of `calibration_max_concurrency` unobserved requests at once
/// until one round is warm, so a slow first request on each worker does not end
/// the first measured step. Only slow rounds repeat. Returns whether a round was warm.
pub(crate) async fn warm_up_for_calibration(
    http_client: &reqwest::Client,
    upstream_http_base_url: &str,
    generation: &ModelGeneration,
    config: &CalibrationConfig,
) -> bool {
    let model_id = generation.model_id();
    let count = config.calibration_max_concurrency.max(1);
    // The first step sends its requests one after another within the step limit,
    // so a round is warm only when it fits in one request's share of that limit.
    let warm_round_time = config.calibration_timeout
        / u32::try_from(config.calibration_requests.max(1)).unwrap_or(u32::MAX);
    let started_at = Instant::now();
    let deadline = started_at + config.warmup_timeout;
    let mut rounds = 0;
    let mut last_error = None;
    while rounds < WARMUP_MAX_ROUNDS {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        rounds += 1;
        let round_started_at = Instant::now();
        let requests = (0..count)
            .map(|_| calibration_request(generation, CALIBRATION_PROMPT_UNITS_FLOOR))
            .collect::<Vec<_>>();
        let mut replies = requests
            .iter()
            .map(|request| {
                send_completion_request(
                    http_client,
                    upstream_http_base_url,
                    Some(remaining),
                    request,
                    GeneratedRequestKind::Calibration,
                    generation,
                    None,
                    false,
                )
            })
            .collect::<stream::FuturesUnordered<_>>();
        let mut timeout_error = None;
        let mut reply_error = None;
        while let Some(reply) = replies.next().await {
            match reply {
                Ok(_) => {}
                Err(error) if error.is_timeout() => {
                    timeout_error.get_or_insert(error);
                }
                // Another round does not change an error reply, only a cold worker. The
                // requests still in flight get up to the first step's limit to finish, so
                // the ramp does not start on an engine still busy with them.
                Err(error) => {
                    reply_error = Some(error);
                    let drain = config
                        .calibration_timeout
                        .min(deadline.saturating_duration_since(Instant::now()));
                    // At the limit, the requests still in flight are dropped.
                    let _ = tokio::time::timeout(drain, async {
                        while replies.next().await.is_some() {}
                    })
                    .await;
                    break;
                }
            }
        }
        if reply_error.is_some() {
            last_error = reply_error;
            break;
        }
        if timeout_error.is_none() && round_started_at.elapsed() <= warm_round_time {
            tracing::info!(
                model_id,
                requests = count,
                rounds,
                duration_ms = started_at.elapsed().as_secs_f64() * 1_000.0,
                "calibration warm-up completed"
            );
            return true;
        }
        last_error = timeout_error;
    }
    tracing::warn!(
        model_id,
        requests = count,
        rounds,
        duration_ms = started_at.elapsed().as_secs_f64() * 1_000.0,
        timeout_ms = config.warmup_timeout.as_millis() as u64,
        timed_out = last_error.as_ref().is_some_and(BringupError::is_timeout),
        error = last_error.as_ref().map(tracing::field::display),
        "calibration warm-up found no warm round; starting the ramp"
    );
    false
}

fn calibration_request(generation: &ModelGeneration, prompt_units: usize) -> serde_json::Value {
    serde_json::json!({
        "model": generation.model_id(),
        "messages": [{"role": "user", "content": calibration_prompt(prompt_units)}],
        "max_tokens": 1,
        "seed": 33,
        "stream": false,
    })
}

#[derive(Clone, Copy, Debug)]
pub(super) struct CalibrationBatch {
    pub(super) prompt_units: usize,
    pub(super) request_count: usize,
    pub(super) concurrency: usize,
}

pub(super) fn calibration_ramp(config: &CalibrationConfig) -> CalibrationRamp {
    CalibrationRamp {
        max_prompt_units: config
            .calibration_prompt_units
            .max(CALIBRATION_PROMPT_UNITS_FLOOR),
        max_concurrency: config.calibration_max_concurrency.max(1),
        next: CalibrationBatch {
            prompt_units: CALIBRATION_PROMPT_UNITS_FLOOR,
            request_count: config.calibration_requests,
            concurrency: 1,
        },
    }
}

pub(super) struct CalibrationRamp {
    max_prompt_units: usize,
    max_concurrency: usize,
    next: CalibrationBatch,
}

impl Iterator for CalibrationRamp {
    type Item = CalibrationBatch;

    fn next(&mut self) -> Option<Self::Item> {
        let current = self.next;
        self.next = CalibrationBatch {
            prompt_units: current
                .prompt_units
                .saturating_mul(2)
                .min(self.max_prompt_units),
            request_count: current.request_count.saturating_mul(2),
            concurrency: current
                .concurrency
                .saturating_add(1)
                .min(self.max_concurrency),
        };
        Some(current)
    }
}

impl CalibrationRamp {
    fn clamp_prompt_units(&mut self, prompt_units: usize) {
        self.max_prompt_units = prompt_units.max(CALIBRATION_PROMPT_UNITS_FLOOR);
        self.next.prompt_units = self.next.prompt_units.min(self.max_prompt_units);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CalibrationStepOutcome {
    Completed,
    Saturated,
}

pub(super) async fn send_calibration_batch(
    http_client: &reqwest::Client,
    upstream_http_base_url: &str,
    generation: &ModelGeneration,
    timeout: Duration,
    batch: CalibrationBatch,
    runtime_state: &PylonRuntimeState,
    // `Some` counts input tokens from `usage.prompt_tokens`. The flag spans the
    // whole ramp, so a backend without that field is logged once per model.
    prompt_tokens_missing: Option<&AtomicBool>,
) -> Result<CalibrationStepOutcome, BringupError> {
    let CalibrationBatch {
        prompt_units,
        request_count,
        concurrency,
    } = batch;
    let input_tokens_from_usage = prompt_tokens_missing.is_some();
    let step = stream::iter((0..request_count).map(|_| {
        let request = calibration_request(generation, prompt_units);
        async move {
            send_completion_request(
                http_client,
                upstream_http_base_url,
                None,
                &request,
                GeneratedRequestKind::Calibration,
                generation,
                Some(runtime_state),
                input_tokens_from_usage,
            )
            .await
        }
    }))
    .buffer_unordered(concurrency.min(request_count))
    .try_for_each(|completion| {
        if let Some(missing) = prompt_tokens_missing
            && !completion.has_prompt_tokens()
            && !missing.swap(true, Ordering::Relaxed)
        {
            tracing::warn!(
                model_id = generation.model_id(),
                "calibration responses have no usage.prompt_tokens; counting prompt characters as input tokens"
            );
        }
        async { Ok(()) }
    });
    match tokio::time::timeout(timeout, step).await {
        Ok(outcome) => outcome.map(|()| CalibrationStepOutcome::Completed),
        Err(_) => Ok(CalibrationStepOutcome::Saturated),
    }
}

/// Builds a `prompt_units`-character calibration prompt that starts with a
/// random per-request prefix. Engines with prefix caching would otherwise
/// serve repeated or extended prompts from cache, so calibration would report
/// cache-hit throughput instead of uncached prefill throughput.
pub(super) fn calibration_prompt(prompt_units: usize) -> String {
    let mut prompt = format!("{} ", Uuid::new_v4().simple());
    prompt.truncate(prompt_units);
    let filler = prompt_units - prompt.len();
    prompt.extend(std::iter::repeat_n('1', filler));
    prompt
}
