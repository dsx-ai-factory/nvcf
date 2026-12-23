<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# tests/gpushare/k8s

Manifests and scripts for trying CRIU and `nvsnap-gpu-suspend` on vLLM pods
in a cluster, run by hand. No workflow or other script calls them.

## Key files

- `vllm-tp2.yaml`: a vLLM pod with tensor parallelism 2 for running
  `nvsnap-gpu-suspend` against a real workload.
- `vllm-criu.yaml`: a vLLM pod that can be CRIU-dumped and restored into a
  new pod.
- `criu-build.yaml`: builds CRIU into the node-local checkpoint directory.
- `vllm_criu_bench.sh`: a full CRIU checkpoint and restore of a vLLM model,
  with timings, on one node by default. `RESTORE_NODE` restores on another
  node, with `CKPT_PVC` putting `/ckpt` on a claim that node can read.
- `vllm_ckpt_cycle.sh`: a checkpoint and restore cycle against a running
  vLLM pod.
- `dump_evict.py`, `vllm_query.py`: evict a dump from the page cache;
  send a fixed completion request.

Image pull secrets are described in
[docs/operate/PULL-SECRETS.md](../../../docs/operate/PULL-SECRETS.md).

## Check RDMA across a restore

Use a dedicated test instance and two GPU nodes with dedicated InfiniBand
or RoCE ports. Record the date, agent and bundle digests, driver, NIC,
engine, UCX, NCCL, model, placement and load settings. Keep credentials
and process environments out of the results.

1. Run the unmodified workload across the two nodes. For the UCX test,
   use its normal transport selection with no `UCX_TLS` setting. Check
   both the pod template and the launched configuration. A positive
   result needs the UCX worker's selected IB transport in its logs and
   traffic on the corresponding NICs. For NCCL over IB, check the NCCL
   network selection and that its processes map `libnvsnap_ibv.so`
   ([runbook](../../../docs/operate/RUNBOOK.md)). Do not set
   `NCCL_IB_DISABLE`. The explicit `UCX_TLS` lists in
   [trtllm-small](../../../deploy/k8s/workloads/trtllm-small.yaml) and
   [nim-llama-8b](../../../deploy/k8s/workloads/nim-llama-8b.yaml) are
   single-node optimizations. Neither manifest exercises this path.
2. Verify a known prompt and save its deterministic, warmed answer with
   `vllm_query.py` on the frontend. Apply a fixed stream of distinct
   requests at fixed concurrency. Require successful requests and actual
   inter-node transfers throughout the measurement. Check first that
   the selected ports are idle without this workload. Other users or
   management traffic on the same ports invalidate attribution.
3. Measure the sender and receiver separately under that load. Run the
   following from the nvsnap directory with `NS`, `POD` and `CONTAINER`
   identifying the sender. Set `UNIT` to the documented bytes per unit
   of the NIC's data counter and `PORT` to its device and port, for
   example `mlx5_0/1`. Pass every active rail as a separate argument.
   Repeat on the receiver using `rcv` and separate output files.

   ```bash
   set -eu
   measure() {
     kubectl -n "$NS" exec -i "$POD" -c "$CONTAINER" -- \
       python3 -IB - --bytes-per-unit "$UNIT" --direction xmit "$@" \
       < tests/gpushare/k8s/rdma_window.py
   }
   measure "$PORT" > before.json
   jq -e '.passed and .median_gbps > 0' before.json
   ```

4. Capture and restore the instance with the agent's CRIU path
   ([capture instructions](../../../docs/operate/DEVELOPING.md#3-capture-a-workload-the-capture-spec)).
   Require a completed capture, an actual restore from its ID on every
   rank, and no CRIU device or SysV mapping errors. Verify the expected
   engine and peer identities, repeat the warmed prompt and compare its
   text. Rule out a cold start by checking the restore logs and pod
   conditions. Recheck the selected transport and peers.
5. Apply the same load and repeat the measurement on the restored worker,
   updating the pod and equivalent port names. Use a minimum fraction of
   the baseline declared before testing, `MIN_RATIO`, from the workload's
   performance requirement. Keep the raw files for every run.

   ```bash
   floor=$(jq -er --argjson ratio "$MIN_RATIO" \
     'select($ratio > 0 and $ratio <= 1 and .passed) | .median_gbps * $ratio' before.json)
   measure --minimum-gbps "$floor" "$PORT" > after.json
   jq -e '.passed' after.json
   ```

`rdma_window.py` reads only sysfs counters and the monotonic clock. It
reports the aggregate port rate for three windows in decimal Gbit/s and
fails on any idle or decreasing counter or a median below the floor.
Port rates include all traffic on the selected ports. Report application
transfer results alongside them. A local GPU test, a TCP run, or a
separate bandwidth tool started after restore cannot demonstrate that
the restored workers use RDMA.

## Verify the vLLM RDMA handoff

Run the following cases separately with the same build and the RDMA checks
above. Keep the old address unreachable from the test peer after replacement.
Record the capture ID, pod UID change, engine identity change, container
restart counts and the peer's transfer results for each case.

| Case | Configuration | Evidence after replacement |
|---|---|---|
| `plain` | A gpushare workload with NCCL over IB and no pause requested | The restored communicator completes a collective with a checked result. Exercise a new connection after restore too. |
| `mx` | ModelExpress 0.7 or later, vLLM `--load-format mx` and an active remote weight consumer | Require `mx-pause` to release a worker and `mx-resume` to advertise the replacement address. A fresh peer must pull the weights from that worker, with source identity and contents checked. A local model load cannot satisfy this test. |
| `nixl` | One vLLM prefill pod and one decode pod on different nodes. Each uses the GPU-buffer pull-mode `NixlConnector`. Enable [NIXL pause](../../../docs/design/NIXL-PAUSE.md#opt-in) for both. | Restore prefill while decode stays up, then repeat with the roles reversed. Check a new engine ID and side-channel address before Ready. A new uncached prompt must increase the successful KV transfer count with no failures or expirations and reproduce the reference answer. |

For every completed PID namespace capture, run this read-only check on
the test host with access to the corresponding checkpoint directory.
`MODE` is the case name above. Inspect only that capture.

```bash
python3 -IB tests/gpushare/k8s/check_rdma_capture.py "$MODE" "$CHECKPOINT_DIR"
```

The check uses the marker named by `pidNSMarkerName` in
`internal/agent/pidns_capture.go` and the pause record written by
`dumpAroundSuspend` in `internal/agent/checkpoint_v2.go`. Only a paused
NIXL capture should carry `pidns-restore-nixl.json`. As a rollback test
in an isolated environment, present a copy of that capture to an agent
predating `nixl-resume`, with an ordinary capture as a control. Require
the older agent to refuse the fenced capture before CRIU and verify
the control can restore. Record both build IDs. Never rename the marker.

Repeat with active requests at capture and a leave-running source. Verify
that the source resumes serving and peers can still make new transfers.
For release qualification, run the group conformance tests including
loss of the companion lease. On a multi-node production-sized model,
run at least five in-place cycles and one restore into a new instance.
Check answers and zero container restarts after a soak on every cycle.

These procedures do not qualify SGLang or TRT-LLM. Their ModelExpress
loaders do not use the vLLM registry inspected by `mx_py` in
`docker/agent/gpushare/gpushare.c`. A multi-node engine using the vLLM
pause or a worker combining ModelExpress with NIXL KV remains outside
the [supported configurations](../../../docs/SUPPORT.md).
