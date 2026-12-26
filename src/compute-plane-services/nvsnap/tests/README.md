<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# tests/

Tests that are not Go unit tests. Go tests live next to their packages
(`*_test.go`); the cluster test scripts are in [`scripts/`](../scripts/).

For a control plane and worker without a GPU, run
`kind create cluster --config test/kind-config.yaml` from the service root.
The local test configuration maps host ports 80 and 443.

## Subdirectories

- [`gpushare/`](gpushare/): tests of the gpushare libraries and
  `nvsnap-gpu-suspend` (GPU, host-only and on-cluster).
- [`criu-matrix/`](criu-matrix/): a Helm chart and one values file per case
  for deploying inference workloads in many shapes, as NVCF functions or
  with plain Helm.

## Files here

`cuda_va_preserve_test.py`, `cuda_va_preserve_stress.py` and
`cuda_va_pytorch_test.py` are standalone GPU probes of the CUDA virtual
memory API (save device memory, free it, map it again at the same address).
They call `libcuda` through `ctypes` and use no nvsnap code.
`cuda_va_pytorch_test.py` also needs PyTorch, and its multi-GPU case uses
up to four GPUs (it skips with fewer than two). Each is run with
`python3 tests/<file>` from `src/compute-plane-services/nvsnap`. No script,
workflow or build file runs them.

## Check the upstream CUDA checkpoint CLI

The agent still ships its source-built CLI. To evaluate the upstream
candidate, use a local checkout of
[NVIDIA/cuda-checkpoint](https://github.com/NVIDIA/cuda-checkpoint/tree/ffac063f7b71b9a8c7208432ef9a5ef76eef0004)
at the linked revision. From the nvsnap directory, run the offline check
with Python 3. It verifies the SHA-256 of both Linux executables and reports
their GLIBC symbol requirements without running either binary.

```bash
python3 tests/cuda_checkpoint_smoke.py /path/to/cuda-checkpoint
```

For a live check, mount that checkout read-only in a disposable copy of
each workload image with one test GPU, its driver libraries, Python 3
and an executable temporary directory. Run the first command there.
Run the second in the agent image with the same driver and the nvsnap
source tree available.

```bash
python3 tests/cuda_checkpoint_smoke.py /path/to/cuda-checkpoint --gpu
python3 tests/cuda_checkpoint_smoke.py /path/to/cuda-checkpoint --gpu --wrapper
```

The native CLI acts only on a child the test starts on CUDA device 0.
It checks lock, checkpoint, restore thread ID and device memory after
resume. If resume fails while the child is still checkpointed, the test
uses restore then unlock, as the CRIU plugin does. The wrapper check
repeats the probe with the agent's library paths and requires an image
without `/etc/ld.so.preload`.

Record the image digest, architecture, driver and result for each run.
A successful probe covers one process on one device. The CLI help check
reports whether it advertises `--device-map`. Device migration, ARM driver
support and a full manifest-based CRIU restore require separate validation
before changing the shipped CLI.
