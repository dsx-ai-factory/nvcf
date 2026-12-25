<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# scripts/lib

Shell helpers sourced by the test scripts in [`scripts/`](../), with
fixture tests that need no cluster. The nvsnap e2e harness workflow runs
the tests on changes to the scripts and workload manifests. To run them
from the nvsnap directory, use

```bash
for script in scripts/lib/*-test.sh; do bash "$script" || exit 1; done
```

## Used by

- [`scripts/test-e2e.sh`](../test-e2e.sh) sources `agent-auth.sh`,
  `wait-progress.sh`, `restore-guard.sh` and `e2e.sh`.
- [`scripts/test-bench.sh`](../test-bench.sh) sources `wait-progress.sh`,
  `restore-guard.sh` and `e2e.sh`.
- [`scripts/checkpoint.sh`](../checkpoint.sh) sources `agent-auth.sh`.

## Key files

- `agent-auth.sh` gives curl the agent's bearer token as a config on stdin.
- `qa.sh` verifies the QA installation and scopes pod and checkpoint cleanup
  to one run of `test-e2e.sh --qa vllm-small`.
- `e2e.sh` selects the capture path and restore template, parses checkpoint
  IDs, fills in restore manifests and checks inference results.
- `restore-guard.sh` stops a restore test from reporting a cold start as
  a restore.
- `wait-progress.sh` waits for pod readiness while the pod shows progress.
