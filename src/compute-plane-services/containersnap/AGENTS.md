<!--
  SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

# Working on containersnap

Rules for anyone changing this tree, people and coding agents alike. They
exist because this directory is published as open source.

## What may be published

- **No private references.** No internal hosts, trackers, ticket or merge
  request numbers, private registries or organisation ids, cluster or node
  names, personal paths or addresses, or names of people or teams. Describe
  a deployment by what it is ("an 8-node GKE cluster"), never by where it
  ran. Cite only files that are in this tree.
- **Benchmarks** live in docs/BENCHMARKS.md, with their records under
  docs/results/. Other documents and comments state behaviour, not figures from a
  run.
- **Synthetic test data.** Addresses in tests and examples come from
  `192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24` or private ranges with
  simple host numbers; hosts from `example.com`.
- **License headers.** Every source file starts with the NVIDIA SPDX
  Apache-2.0 header (the full block, as in any `.rs` file here). Third-party
  files keep their own license header and are listed in `NOTICE`.

`scripts/check-hygiene.py` enforces these mechanically; run it before every
commit.

## Dependencies

New crates must be under a license in `deny.toml` (`cargo deny check
licenses bans sources`). After any change to `Cargo.lock`, regenerate
`NOTICE` with `scripts/gen-notice.py` (`--check` verifies it).

## Engineering rules

- containersnap must never stop a node from running pods. When peers,
  discovery or disk space fail, it falls back to the registry and the
  ordinary unpack path.
- Images are used as pushed: no requirement on how an image is built,
  compressed or tagged.
- Install and rollback must not need a container runtime restart where the
  runtime allows it (CRI-O mode), and must say so where it does not.
- Documents describe the code as it is. When code changes behaviour, the
  documents that describe it change in the same commit.

## Checks

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo deny --locked check licenses bans sources
scripts/gen-notice.py --check
scripts/check-hygiene.py
python3 -m unittest -v deploy/test_update_crio_config.py
(cd deploy && python3 -m unittest -v test_containerd_config)
bash deploy/installer/test/test_unit_args.sh
bash deploy/helm/containersnap/test/render-asserts.sh
```

containersnapd also builds with Bazel (from the repository root):

```bash
bazel test //src/compute-plane-services/containersnap/...
```

A new source file is picked up by the `glob` in `BUILD.bazel`.
crate_universe (`containersnap_crates` in the root `MODULE.bazel`) records a
hash of `Cargo.toml` and `Cargo.lock` in the root `MODULE.bazel.lock`: a
change to either needs the lock updated (a `bazel build` rewrites it) and
committed with the change. CI runs both builds: the `containersnap` row of
`.github/workflows/bazel.yml` and `.github/workflows/containersnap.yml`.
