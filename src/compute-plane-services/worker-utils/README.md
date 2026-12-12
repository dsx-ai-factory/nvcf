# worker-utils

NVCF worker service that runs alongside the user's inference container. It polls
NVCF for invocation requests, forwards and streams them to the user container,
streams the responses back, reports progress, and handles request cancellation
and spot-instance termination.

## Build

The binary is built with Bazel:

```bash
bazel build //src/compute-plane-services/worker-utils/cmd:cmd
```

## Test

```bash
# Run unit tests via Bazel
bazel test //src/compute-plane-services/worker-utils/...

# Or with the Go toolchain, from this directory
go test ./...
```

## Invocation hold

A platform agent (nvsnap) can keep a new worker from pulling its first request
while it captures the instance. The worker checks for a hold after the
inference container is ready and before it starts pulling work:

- If `NVSNAP_HOLD_FILE` (default `/var/run/nvsnap/hold/hold-invocations`) holds
  an RFC3339 deadline in the future, the worker waits. It re-reads the file
  every second and proceeds when the deadline passes or the file is cleared or
  removed. A missing, malformed or past deadline means no hold.
- Before it holds, the worker writes `{"held":true,"since":"<RFC3339>"}` to
  `NVSNAP_WORKER_STATE_FILE` (default `/var/run/nvsnap/worker/state`). If the
  state directory does not exist or the write fails, the worker does not hold
  and pulls as normal: the hold is an optimization. On release it writes
  `{"held":false}` before the first pull, and removes the file if that write
  fails.
- `/v1/health/ready` reads the state file on every probe and returns 503 while
  it says `held:true`, so readiness and the pull gate agree. A missing or
  malformed state file means not held.
- At start the worker removes a state file left by an earlier run. A state file
  the worker cannot overwrite or remove (at start, or on release) is ignored by
  readiness from then on, so it cannot keep readiness at 503 while the worker
  pulls. A new state file written later is honored.
- The wait is not counted against `INFERENCE_READY_TIMEOUT`. A shutdown during
  the hold exits at once.
- The hold applies only before the first pull. A hold that appears later has no
  effect.
- Metrics: `nvcf_worker_service_hold_active` (gauge) and
  `nvcf_worker_service_hold_seconds_total` (counter).

Without the hold file the worker behaves exactly as before.
