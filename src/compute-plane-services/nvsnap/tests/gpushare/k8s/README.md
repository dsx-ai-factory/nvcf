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
