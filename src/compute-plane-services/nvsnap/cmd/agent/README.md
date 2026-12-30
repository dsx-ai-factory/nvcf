<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# cmd/agent

`nvsnap-agent`, the binary of the node DaemonSet. With no subcommand it parses
flags into an `agent.Config` and runs the agent
([`../../internal/agent/`](../../internal/agent/)), which also serves the
mutating admission webhook when `--webhook` is set.

## Used by

- The agent DaemonSet in [`deploy/helm/nvsnap`](../../deploy/helm/nvsnap/);
  the chart's values become the flags.
- Built by [`docker/agent/Dockerfile`](../../docker/agent/Dockerfile), the
  Makefile `agent` target and the root `BUILD.bazel` `nvsnap_agent_image`.
- Entry point: `main.go:main`. Subcommands the agent runs as helper
  processes (`main.go` dispatches on `os.Args[1]`):
  - `capture-write` / `capture-copy`: compatibility entry points for
    writer Jobs started by older agents; they run a capture plan from
    `NVSNAP_CAPTURE_PLAN` (`capture_write.go:runCaptureWrite`). Current
    agents copy in-process instead
    (`checkpointstore.PerCapturePVCBackend.runMountHolderCopy`).
  - `pidns-dump-exec`, `pidns-restore-exec`: run CRIU inside a pod's pid
    namespace (`pidns_exec.go`).
  - `placeholder-files`: from a restore placeholder's mount namespace, pass
    its mount tree and unix listeners to the agent (`pidns_exec.go`).

## Key files

- `main.go`: flag definitions, subcommand dispatch, `agent.New` and `Run`.
- `capture_write.go`: the `capture-write` compatibility subcommand.
- `pidns_exec.go`: the pid-namespace CRIU and placeholder helpers.

## Configuration

The chart's `agent-daemonset.yaml` template sets most flags from
[`values.yaml`](../../deploy/helm/nvsnap/values.yaml); others keep their
default or take it from an environment variable the chart sets (for example
`--node-name` from `NODE_NAME`). Run `nvsnap-agent -h` for the list. Environment variables and routes are
listed in [docs/REFERENCE.md](../../docs/REFERENCE.md).

The daemon rejects unknown `NVSNAP_*` variables at startup. Before an
upgrade, check `agent.extraEnv` for typos and move workload settings such
as `NVSNAP_GPUSHARE_DEBUG` to the workload pod. Kubernetes service links
are recognized by their matching service host and port variables.
Subcommands keep their own environment rules.

You can remove these retired settings from older manifests. The daemon
warns once per name and ignores the value.

- `NVSNAP_BLOB_STORE_URL`, `NVSNAP_CUDA_PARALLELISM`, `NVSNAP_SKIP_SHM_CLEANUP`
- `NVSNAP_COMPRESS_CHECKPOINT`, `NVSNAP_CRIU_V2_COMPRESS`, `NVSNAP_PIDNS_STDIO`

The current binaries have no readers for `NVSNAP_LAZY_PAGES`,
`NVSNAP_KEEPALIVE_SECONDS`, `NVSNAP_STRACE_ENABLED`,
`NVSNAP_DEBUG_IO_URING` or `NVSNAP_DISABLE_IO_URING_REINIT`.
Some older workload examples still pass the first two to a legacy
`restore-entrypoint`. Leave all five out of the agent environment.

The agent also warns when `NVSNAP_CUDA_LIB_DIR` is set. The CUDA checkpoint
wrapper can use that directory until the agent discovers the workload's
driver library directory and replaces the setting.

Look for `nvsnap-agent configuration` in the startup log for the active
capture, restore and authentication settings. It reports booleans, counts
and durations. Paths, credentials and workload settings stay out of that log.

When adding a daemon setting, run `python3 scripts/docs/reference.py`
from the nvsnap directory. The generator follows local Go imports from
`cmd/agent`. Use a literal or a named constant with a getter listed in
`ENV_GETTERS`, then check the new name in `startup_env_names.go`.

For authentication, set `agent.auth.enabled` and `agent.auth.mode`
(`--auth-mode`). The token stays off the command line. The development
override `agent.allowDataOnImageFs` supplies the default for
`--allow-data-on-image-fs`. Replication uses `--replication-poll-interval`
or `NVSNAP_REPLICATION_POLL_INTERVAL`. Leave polling disabled unless you
intend to import compatible captures automatically.

### Capture settings

Migrate during the one-release compatibility window for the deprecated
environment fallbacks. Upgrade the agent image before enabling new flags.
With `agent.useCaptureFlags: false` (the default), the chart still passes
`captureMethod` and `criuCaptureOptIn` through the environment for older
images. Set it to true to pass both as flags. The other rows emit flags
only when set. Clear new settings and turn off `useCaptureFlags` before
rolling back to an older image.

| Chart value | Agent flag | Default | Deprecated environment fallback |
|---|---|---|---|
| `agent.captureMethod` | `--capture-method` | `cachedir`, also accepts `criu` | `NVSNAP_DEFAULT_CAPTURE_PATH` |
| `agent.criuCaptureOptIn` | `--criu-capture-opt-in` | No label selectors | `NVSNAP_CRIU_CAPTURE_OPT_IN` (JSON) |
| `agent.criuV2` | `--criu-v2` | true | `NVSNAP_CRIU_V2=0` disables automatic selection |
| `agent.disableCuda` | `--disable-cuda` | false | `NVSNAP_DISABLE_CUDA` |
| `agent.replayMounts` | `--replay-mounts` | `/dev/shm` and `/opt/nvsnap` | `NVSNAP_REPLAY_MOUNTS` (comma-separated) |
| `agent.rootfsDiffExclude` | `--rootfs-diff-exclude` | `*/huggingface/hub` and `*/huggingface/hub/*` | `NVSNAP_ROOTFS_DIFF_EXCLUDE` (colon-separated) |

Explicit flags win over the environment, including `=false` and `=[]`.
The command line accepts JSON arrays for label selectors, mount paths and
tar exclusion patterns. A selector has a Kubernetes `label` and optional
`values`. Omitting `values` or setting `values: []` matches any pod
carrying that label. To limit capture, supply a list of strings. Quote
numeric and boolean labels and values in YAML. Both chart modes and
the agent flag reject unknown selector fields, null values and invalid
Kubernetes label syntax. If the legacy environment list is invalid,
the agent warns at startup and ignores the entire list. Explicit pod
annotations can still opt in to capture.

Mount paths must be clean absolute paths below `/`. An empty array clears
the allowlist or extra exclusions. Disk-backed emptyDir capture still
follows the size rule below. Clear the extra exclusions for workloads
that keep files in the Hugging Face hub cache mapped into memory.

On a CRIU-default agent, `--criu-v2=false` allows automatic requests
to redirect to rootfs for Riva and Triton. An explicit CRIU request still
selects the v2 engine and fails on those backends. Reserve
`--disable-cuda` for CPU diagnostics. It skips CUDA discovery and the
backend redirect check.

### Init container timing

The webhook passes configured durations to the init containers it adds
to new pods. Leave a value unset to keep the existing default. The
mount preparation credential expires one hour after admission, even
when scheduling took part of that hour.
Use integer chart values in the named units and Go durations on the
agent command line. Each initial poll interval must fit within its
deadline. The L2 maximum must be at least the initial interval.
The L2 helper adds up to 10% jitter after capping the backoff. The
helpers check deadlines between polls. Allow time for a final request
and sleep when setting the pod's startup budget.

| Chart value | Agent flag | Default | Chart range | Helper environment |
|---|---|---|---|---|
| `webhook.mountPrepDeadlineSeconds` | `--mount-prep-deadline` | 15m | 1 to 3600 | `NVSNAP_PREP_DEADLINE` |
| `webhook.mountPrepPollMillis` | `--mount-prep-poll` | 500ms | 100 to 60000 | `NVSNAP_PREP_POLL` |
| `webhook.l2WaitTimeoutSeconds` | `--l2-wait-timeout` | 15m | 1 to 86400 | `NVSNAP_WAIT_TIMEOUT` |
| `webhook.l2WaitPollMillis` | `--l2-wait-poll` | 2s | 100 to 60000 | `NVSNAP_POLL_INTERVAL` |
| `webhook.l2WaitMaxPollMillis` | `--l2-wait-max-poll` | 30s | 100 to 60000 | `NVSNAP_MAX_POLL_INTERVAL` |

### Copy and replay settings

| Chart value | Agent flag | Default | Legacy environment fallback |
|---|---|---|---|
| `agent.peerFetchConcurrency` | `--peer-fetch-concurrency` | 8 | `NVSNAP_PEER_FETCH_CONCURRENCY` |
| `agent.l2FetchWorkers` | `--l2-fetch-workers` | 32 | `NVSNAP_L2_FETCH_WORKERS` |
| `agent.treecopyWorkers` | `--treecopy-workers` | 8 capped at twice GOMAXPROCS | `NVSNAP_TREECOPY_WORKERS` |
| `agent.replayEmptyDirMaxBytes` | `--replay-emptydir-max-bytes` | 4294967296 (4 GiB) | `NVSNAP_REPLAY_EMPTYDIR_MAX_BYTES` |
| `agent.prewarm` | `--prewarm` | true | `NVSNAP_PREWARM=0` disables prewarm |
| `agent.allowWholeRootfs` | `--allow-whole-rootfs` | false | `NVSNAP_ALLOW_WHOLE_ROOTFS=1` enables whole-rootfs capture |

Explicit flags take precedence. Worker flags accept 1 to 256. Leaving
each chart value unset preserves existing deployments. Upgrade the
agent before setting new worker or replay flags on older images.
The tree copy default applies to the daemon. L2 fetches have their own
worker count. Standalone capture jobs still use their own environment.

The replay byte limit accepts integers from 0 to 9007199254740991.
The agent uses it per emptyDir for both disk estimates and capture.
A zero limit skips volumes with regular file data. Mounts on the replay
allowlist remain eligible regardless of size.

Whole-rootfs capture can include credentials. Keep it disabled when
capturing only the model cache.

### Helper inputs

The [environment inventory](../../docs/REFERENCE.md#environment-variables)
lists the readers. The chart column includes the bundle init container.
Keep workload settings on the workload. For temporary diagnostics on
selected GPU pods, `webhook.debugEnv` supplies `NVSNAP_WEBHOOK_DEBUG_ENV`
to the webhook. Leave the list empty to skip diagnostic injection.

| Input | Who sets it |
|---|---|
| `NVSNAP_BUNDLE_TOOLS_DST` | The DaemonSet stages tools under `agent.l2.hostBundleRoot` using `scripts/restore-bundle-init.sh`. |
| `NVSNAP_CUDA_LIB_DIR`, `LD_LIBRARY_PATH` | `internal/cuda/checkpoint.go` `runCudaCheckpoint` supplies the discovered driver directory. The CUDA wrapper searches inherited library paths last and clears `LD_PRELOAD`. |
| `CRTOOLS_SCRIPT_ACTION` | CRIU selects the action. The hook in `internal/agent/dump_snapshot.go` `writeDumpActionScript` runs only at post-dump. |
| `NVSNAP_IDLE_PROCS`, `NVSNAP_IDLE_SELF`, `NVSNAP_IDLE_TEARDOWN` | Test overrides for `nvsnap-idle`. Leave unset for Kubernetes cgroup discovery via `KUBERNETES_SERVICE_HOST`, `/proc/self` and `/nvsnap-restore-work`. |
| `NVSNAP_GPUSHARE_FABRIC` | The webhook detects engines spanning pods. The pod can override detection with `nvsnap.io/gpushare-fabric`. |
| `NVSNAP_GPUSHARE_CTL_ON_CUDA_USE` | With `webhook.nixlPause.enabled` and `nvsnap.io/nixl-pause: "true"`, the webhook sets this and the `NVSNAP_NIXL_PAUSE` pod marker for gpushare. |
| `NVSNAP_IBV_LIB`, `NCCL_IBVERBS_LIB` | `internal/webhook/gpushare.go` `gpusharePatches` normally supplies the former. An existing workload choice wins. The annotation `nvsnap.io/gpushare-ibv` can opt out or request the latter explicitly. |
| `NVSNAP_IBV_REAL_LIB` | Workload override for the verbs backend. `nvsnap_ibv.c` `load_real` defaults to `libibverbs.so.1`. |
| `NVSNAP_GPUSHARE_DEBUG`, `NVSNAP_IBV_DEBUG`, `NVSNAP_GPUSHARE_VERIFY` | Optional workload diagnostics. Unset the debug variables to disable them. Even `0` enables logging. Set verification to `1` to log memory hashes. |
| `NVSNAP_GPUSHARE_RESUME_DIAG` | Optional agent diagnostic forwarded to `nvsnap-gpu-suspend` by `internal/agent/gpushare.go` `resumeDiagEnv`. |
| `NVSNAP_ALLOW_EMPTY_STATE` | Standalone `nvsnap-l2-wait` callers can pass `--allow-empty-state`. The injected helper defaults to false. |
| `NVSNAP_NO_OVERLAY` | [Legacy rootfs helper](../nvsnap-rootfs-restore/README.md) only. The webhook no longer sets it. |

The resume hooks `mx_py` and `nixl_py` in
`docker/agent/gpushare/gpushare.c` write `MX_WORKER_HOST` and
`VLLM_NIXL_SIDE_CHANNEL_HOST` when updating endpoints. These are outputs.
Workload controllers also supply their own group sizes. The agent reads
`LWS_GROUP_SIZE` and `GROVE_PCSG_TEMPLATE_NUM_PODS` from the target
processes in `internal/agent/gpushare_nixl.go` `nixlSpansNodes`.
