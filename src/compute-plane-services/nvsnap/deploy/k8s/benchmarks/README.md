<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# deploy/k8s/benchmarks

Source and restore pod manifests for the benchmark workloads, grouped by
model (for example `gpt-oss-120b.yaml` and `gpt-oss-120b-restore.yaml`).

## Used by

- [`scripts/test-bench.sh`](../../../scripts/test-bench.sh), which selects a
  pair by workload name and records its results in
  [docs/results/PDF-BENCH-RESULTS.md](../../../docs/results/PDF-BENCH-RESULTS.md).

## Key files

The `case` arms in `test-bench.sh` usually select `<name>.yaml` as the
source and `<name>-restore.yaml` as the restore template. On the default
`rootfs` path, [restore_template_for_workload](../../../scripts/lib/e2e.sh)
prefers `<name>-rootfs-restore.yaml` when that file exists. Gemma uses
`gemma-4-31b-nim-rootfs-restore.yaml` for rootfs and
`gemma-4-31b-nim-restore.yaml` for CRIU. Whisper explicitly selects
`whisper-large-v3-rootfs-restore.yaml`.
