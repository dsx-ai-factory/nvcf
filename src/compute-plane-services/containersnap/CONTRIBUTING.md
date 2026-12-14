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

# Contributing to containersnap

containersnap is Apache-2.0 licensed. Bug reports, fixes and documentation
are welcome.

containersnap is developed in the dsx-ai-factory/nvcf repository
(<https://github.com/dsx-ai-factory/nvcf>) under
`src/compute-plane-services/containersnap`. Issues and pull requests go
there.

## Reporting bugs

Open an issue in dsx-ai-factory/nvcf. Include:

- the containersnap commit,
- the runtime and its version (containerd or CRI-O), the OS and kernel
  (`uname -a`),
- the containersnapd command line (`systemctl cat containersnapd`),
- exact steps to reproduce, what you expected and what happened,
- `journalctl -u containersnapd` around the failure.

## Security issues

Do not report security issues in public issues or pull requests. Report them
as described in [SECURITY.md](SECURITY.md).

## Pull requests

1. **Fork and open a pull request** against `main` of dsx-ai-factory/nvcf.
2. **Title the pull request with a Conventional Commit** scoped to
   containersnap, for example `fix(containersnap): ...`.
3. **Sign off every commit** (`git commit -s`), certifying the
   [Developer Certificate of Origin](https://developercertificate.org/).
4. **Keep it small and focused.** One feature or one fix per pull request.
5. **Run the checks** in [AGENTS.md](AGENTS.md#checks) before pushing.
6. **Add tests** for the new behaviour, success and error paths.
7. **Update the documentation** (`docs/`, flag help; see [docs/AGENTS.md](docs/AGENTS.md)) when
   behaviour changes.
8. **Commit messages explain why**, not only what.

## Development setup

```bash
git clone https://github.com/dsx-ai-factory/nvcf.git
cd nvcf/src/compute-plane-services/containersnap
cargo build
cargo test
```

Linux only. The build needs `protoc` (`apt install protobuf-compiler`).
Running containersnapd needs root, a kernel with erofs, and `mkfs.erofs`
(erofs-utils).

## Licensing

By contributing you agree that your contribution is licensed under the
Apache License 2.0, the license of the project. See [LICENSE](LICENSE).
