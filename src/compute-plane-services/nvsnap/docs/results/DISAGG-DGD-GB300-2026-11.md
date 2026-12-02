<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->
# Disaggregated Dynamo + vLLM, Kubernetes discovery, GB300 (November 2026)

**Result:** an operator-deployed disaggregated graph (2 prefill replicas, 1 decode) is captured, then a second instance
of it is restored from those captures: 3 of 3 workers restored, each with its own worker identity, 12/12 answers, and
every KV transfer from prefill to decode succeeded.

| Run | Agent | Captures | Restored | Distinct worker IDs | Answers | Decode KV transfers |
|---|---|---|---|---|---|---|
| 2026-11-28 | v0.2.92-rc5 (main at cda32c392) | 3 of 3 | 3 of 3 | 3 | 12/12 | 12 ok, 0 failed |
| 2026-11-30 | v0.2.92-trt8 (a test build: main and open pull requests) | 3 of 3 | 3 of 3 | 3 | 12/12 | 12 ok, 0 failed |

"Captures" counts the workers whose capture record reached `complete` in the run log. Not recorded: the worker pods'
labels and the companions each capture recorded. `cda32c392` predates `7b009d5a0` (the guard for lone replicas'
shared companions); whether the `trt8` build includes it is not recorded.

Instance B's workers were restored 37 s to 45 s after it was applied (2026-11-30).

## Shape

- Dynamo operator `DynamoGraphDeployment` on Grove, Kubernetes discovery (container mode), TCP request plane.
- Image `nvcr.io/nvidia/ai-dynamo/vllm-runtime:1.5.1`, model Qwen2.5-0.5B-Instruct.
- One frontend, two prefill replicas and one decode worker, each worker one pod with 1 GB300 and 4 RDMA NICs.
- KV transfer: vLLM's NIXL connector over UCX on RDMA (`UCX_TLS=rc,cuda_copy,self`).
- Worker annotations: `nvsnap.io/criu-capture`, `nvsnap.io/gpushare`, `nvsnap.io/gpushare-fabric: "false"`,
  `nvsnap.io/nixl-pause`. Chart: `webhook.nixlPause.enabled`, `webhook.dynamoNamespace` (the default).
- CRI-O, node-local disk.

## Gate

1. Instance A is applied and serves; each worker's capture record is `complete` (the second prefill replica in its own
   slot of the identity pool).
2. A is deleted; its captures are kept.
3. Instance B is applied in another namespace. Pass: each worker restored from one of A's captures, worker IDs distinct,
   answers correct through B's frontend, and the decode worker's NIXL transfers all succeed.

## Not covered

- A decode engine that spans several pods or nodes: refused (`nixl-pause is not supported for an engine that spans
  nodes yet`; `capturePreflight`, `internal/agent/capture_preflight.go`).
- Workers on `hostNetwork: true`: refused at the dump (`dumpPIDNamespace`, `internal/agent/pidns_capture.go`).
- Workers in a Grove scaling group with more than one replica: neither captured nor restored as a group
  (`internal/agent/grove_replicas.go`).
