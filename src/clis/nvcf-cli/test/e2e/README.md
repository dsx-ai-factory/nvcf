<!--
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->
# Self-Hosted Idempotency E2E (Manual)

Spec 8.4 of the combined SRD/SDD: the T1-T7 matrix that gates each release.

## Prerequisites

- A host with k3d, helmfile, helm, and a working kubectl context.
- `CONTROL_PLANE_STACK_PATH` env var pointing at a checked-out control-plane stack (`nvcf-self-managed-stack`).
- `COMPUTE_PLANE_STACK_PATH` env var pointing at a checked-out compute-plane stack (`nvcf-compute-plane-stack`).
- `CONTROL_PLANE_STACK_PATH_NEXT` and `COMPUTE_PLANE_STACK_PATH_NEXT` env vars (optional): second stack versions for T5 (version-upgrade). T5 self-skips when unset.
- A valid admin JWT in `$NVCF_TOKEN` env var. Easiest source: `nvcf-cli init` (interactive), then extract the JWT from `~/.nvcf-cli.state`'s `token` field:

```bash
export NVCF_TOKEN=$(jq -r .token ~/.nvcf-cli.state)
```

## Cluster setup

T2/T3/T4 destroy and recreate the test cluster (`ncp-local-e2e`) via `k3d cluster delete + create`.
The recreate command defaults to:

```bash
k3d cluster create ncp-local-e2e --servers 1 --agents 5
```

Override via `E2E_CLUSTER_CREATE_CMD` if your dev VM uses a different cluster shape:

```bash
export E2E_CLUSTER_CREATE_CMD='make -C ../../ncp-local-cluster build-and-deploy-cluster'
```

## Run

```bash
# From the monorepo root
export CONTROL_PLANE_STACK_PATH=/path/to/nvcf-self-managed-stack
export COMPUTE_PLANE_STACK_PATH=/path/to/nvcf-compute-plane-stack
export NVCF_TOKEN=$(jq -r .token ~/.nvcf-cli.state)

# Build the CLI under test
bazel build //src/clis/nvcf-cli:nvcf-cli
cp "$(bazel cquery --output=files //src/clis/nvcf-cli:nvcf-cli)" /tmp/nvcf-cli

# Run the e2e suite (still go-tooling because it shells out to k3d/helm/kubectl)
cd src/clis/nvcf-cli
NVCF_E2E=1 go test -tags=e2e -v ./test/e2e/...
```

`NVCF_E2E=1` is required. The test file panics on startup if this guard is absent.

The e2e tests intentionally remain on `go test -tags=e2e` rather than `bazel
test`: they shell out to `k3d`, `helm`, `helmfile`, `cqlsh`, and `toxiproxy`
(see `make e2e-self-hosted-faults` history), which do not run inside Bazel
sandboxes. Migrating them to Bazel is a separate effort tracked outside the
build-tooling MR that introduced the rest of the Bazel wiring.

## Expected runtime

| Test | Wall time |
|---|---|
| T1 | ~10s (re-run only) |
| T2 | ~10-12 min |
| T3 | ~8 min |
| T4 | ~8 min |
| T5 | ~6 min (or skipped if `CONTROL_PLANE_STACK_PATH_NEXT` and `COMPUTE_PLANE_STACK_PATH_NEXT` are unset) |
| T6 | skipped (orchestrator lock not yet implemented; see test code) |
| T7 | ~2 min |
| Total | ~45-60 min (with T5 and T6 excluded) |

T6 is unconditionally skipped pending the orchestrator-level lock implementation
(`~/.nvcf-cli/state/<cluster>.lock`). Tracked as a post-M6 follow-up.

## Selective runs

```bash
# From src/clis/nvcf-cli (after the build step above)
NVCF_E2E=1 go test -tags=e2e -v -run TestT1 ./test/e2e/...           # Just T1
NVCF_E2E=1 go test -tags=e2e -v -run 'TestT[123]' ./test/e2e/...     # T1-T3
```

## Upgrade preflight

### Create a disposable installation

Run the following case from the repository root on a Linux host with
Docker, k3d, kubectl, Go, Make, rsync, jq, yq v4, Helm, helm-diff and Helmfile.
Use the versions in the target rules. Run once for each source (1.0.4 and
1.1.0) with the matching rules and an extracted 1.1.1 target bundle. The source bundle must contain the local control and compute
environment overrides and the control plane secrets file for the named
environment. Use overrides only. Select local storage, local Gateway API
listeners, disabled observability and three OpenBao members. Use one
Cassandra member on 1.0.4. For 1.1.0, retain the source HA mode and
its Cassandra sizing. Configure registry and chart access before running the test.

```bash
export NVCF_E2E=1
export SOURCE_VERSION=1.0.4  # Repeat with 1.1.0 and unused ports.
export PREFLIGHT_SOURCE_DIR="/secure/releases/$SOURCE_VERSION"
export PREFLIGHT_SOURCE_ENV=local
export PREFLIGHT_RELEASE_DIR=/secure/releases/1.1.1
export PREFLIGHT_RULES="$PWD/docs/overview/samples/scripts/upgrade-preflight-${SOURCE_VERSION}-to-1.1.1.yaml"
export HELM_PLUGINS="$(helm env HELM_PLUGINS)"
read-password | bash src/clis/nvcf-cli/test/e2e/upgrade-preflight-k3d.sh
```

Replace `read-password` with a command that supplies the source Cassandra
administrator password. Set `DOCKER_CONFIG_FILE` to a registry configuration
for the fixture only. The default is `$HOME/.docker/config.json`. Set
`PREFLIGHT_PRELOAD_FILE` to a file with one cached image reference per
line if the nodes cannot pull public images. The loopback ports default to
38080, 38443 and 40081. Override them with `PREFLIGHT_HTTP_PORT`,
`PREFLIGHT_HTTPS_PORT` and `PREFLIGHT_GRPC_PORT`.

The script creates one cluster and installs the source stacks. It registers
the compute plane, copies the overrides to a private target bundle and sets
HA mode to `preferred` only for 1.0.4. For 1.1.0, it selects the OpenBao
bridge after preparation. It runs `prepare` with the explicit rules, takes
backups and waits for the memory streams to drain. It stages a private
bundle with the two-path rules index. The regression suite checks automatic
selection in both phases against the known source release. It never
applies the target stacks. The script prints the cluster name and private
directory. It retains both for diagnosis. Protect the directory because it
contains credentials and backups. After review, delete the named test
cluster with `k3d cluster delete <name>` and remove its private directory.

### Check an existing installation

Use a disposable k3d installation at the supported source version. Prepare the
target bundle, take backups and drain work as described in the upgrade guide.
Export the session variables from the
[CLI reference](../../../../../docs/overview/cli.md). Set `PREFLIGHT_RELEASE_DIR`
to the extracted bundle and `PREFLIGHT_RULES` to the downloaded rules for
a release without bundled rules. To test an index, unset `PREFLIGHT_RULES`
and set `PREFLIGHT_EXPECTED_SOURCE` to the installed NVCF version.

From `src/clis/nvcf-cli`, run only the preflight test. It uses the installed
stack and checks both phases. The failure cases use empty local directories,
a missing password and an invalid password. The test reads one password from
standard input. Replace `read-password` with your secret manager command.

```bash
out=$(mktemp -d)
go build -o "$out/nvcf-cli" .
go test -tags=e2e -c -o "$out/preflight.test" ./test/e2e
read-password | NVCF_BIN="$out/nvcf-cli" NVCF_E2E=1 \
  "$out/preflight.test" -test.run '^TestUpgradePreflight$' -test.timeout 30m -test.v
```

## Release gate

Per REQ-4.6: a release is blocked if any of T1-T7 fail. Run before tagging
each `nvcf-cli` release.

## Failure debugging

- Each test logs the full stdout/stderr of every `nvcf` invocation. On failure,
  grep the log for the relevant phase (`>>> Installing control plane`,
  `>>> Cluster registered`, etc.).
- For T2/T3/T4, a partial-state cluster is left running after the interrupted
  first invocation so you can introspect manually via `kubectl`. The second
  invocation (convergence run) recreates the cluster only if `teardownCluster`
  is called again explicitly.
- T3 timing (90 s SIGINT delay) targets the post-control-plane register window.
  On slower hosts the interrupt may land mid-control-plane;
  adjust the delay or replace with a deterministic readiness poll if T3 is
  flaky on your hardware.
- T4 timing (150 s SIGINT delay) targets the post-control-plane+register window.
  Same guidance applies.

## Split-cluster tests (M+9.H - T8, T9, T10)

These tests require two or three k3d clusters and exercise the split-cluster
context routing in `up` / `status`. These tests are not run in CI.

```sh
# After bazel build //src/clis/nvcf-cli:nvcf-cli (see Run section).
cd src/clis/nvcf-cli
NVCF_E2E=1 go test -tags=e2e -v -timeout=60m -run 'TestE2E_T(8|9|10)' ./test/e2e/...
```

Prerequisites:

- `k3d` on PATH
- ~2 GB free RAM per cluster
- Network: clusters need to reach each other (default k3d setup is fine on the same host)

T8: split clean re-run (idempotent). T9: second compute plane against the same
control plane. T10: split interrupted register recovers (kill after phase 6).

The tests currently `t.Skip` with TODO markers pointing at the dev-VM run.
Full integration wires in M+9.I when the dev-VM smoke matrix runs.
