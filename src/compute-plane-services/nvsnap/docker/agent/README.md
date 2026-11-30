<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# docker/agent

The agent image, from one Dockerfile. Its base stages build the parts that
change rarely: CRIU from the pinned fork, the gpushare libraries, and
`nvsnap-cuda-checkpoint`. Its final stage adds the Go binaries and
`nvsnap-idle` on top of that base. Everything nvsnap places in a pod's node
bundle lands under `/criu-bundle`.

## Used by

- [`ci/build-image.sh`](../../ci/build-image.sh) (`base`: `--target base`;
  `agent`: base and Go binaries from one commit; both with the nvsnap root as
  context) and [`scripts/build-agent.sh`](../../scripts/build-agent.sh)
  (`base`, `app`).
- [`scripts/check-agent-dockerfile.sh`](../../scripts/check-agent-dockerfile.sh)
  keeps it the only agent Dockerfile, with its CRIU pin equal to
  `scripts/versions.sh`.
- [`scripts/check-gpushare-build.sh`](../../scripts/check-gpushare-build.sh)
  and the `nvsnap gpushare` GitHub workflow read the builder and CUDA header
  images from its `gpushare-builder` and `cuda-headers` stages.

## Key files

- `Dockerfile`:
  - base stages: `criu-fetch`/`criu-src`/`criu-builder` (CRIU at the pinned
    commit), [`gpushare/`](gpushare/) (`gpushare-builder`), `cuda-checkpoint`,
    ending in `base`;
  - final stage, `FROM ${BASE_IMAGE}`: builds `nvsnap-agent`,
    `nvsnap-mount-prep`, `nvsnap-rootfs-restore`, `nvsnap-helper` and
    `nvsnap-idle` into `/criu-bundle`.
  - A base given with `--build-arg BASE_IMAGE` must carry
    `/criu-bundle/BASE_BUILD_INFO` (its CRIU commit and gpushare source hash).
- `nvsnap-cuda-checkpoint.c`: a `cuda-checkpoint` replacement on the CUDA
  driver checkpoint API, with the same command line.
- `cuda-checkpoint-wrapper.sh`: installed as `/criu-bundle/cuda-checkpoint`;
  sets library paths and clears `LD_PRELOAD` before running the real binary.
- `libnvsnap_ibv.so`: NCCL's verbs library (`NCCL_IBVERBS_LIB`), with RDMA
  state destroyed before a checkpoint and created again after it.
