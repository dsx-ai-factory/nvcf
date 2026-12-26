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

# Security Policy

## Reporting a vulnerability

Do not report security vulnerabilities through a public GitHub issue, pull
request, discussion, or other public channel.

Use one of these private reporting channels:

- Web: [NVIDIA Vulnerability Disclosure Program](https://www.nvidia.com/en-us/security/)
  (preferred)
- Email: [psirt@nvidia.com](mailto:psirt@nvidia.com). Use the
  [NVIDIA public PGP key](https://www.nvidia.com/en-us/security/pgp-key)
  for encrypted communication.
- GitHub: use the dsx-ai-factory/nvcf repository's Security tab and select
  Report a vulnerability.

Include:

- The affected containersnap commit
- The affected component and vulnerability type
- Reproduction steps and required configuration
- Proof-of-concept code, if available
- The expected and observed behavior
- An impact assessment, including the affected security boundary

NVIDIA Product Security Incident Response Team (PSIRT) will acknowledge the
report, validate the issue and severity, coordinate a fix, and publish a
security bulletin when appropriate.

## Deployment assumptions

containersnapd runs as root on every node and is meant for a private
cluster network:

- Peers serve image layers over plain HTTP on `--http-port` (default 9880)
  and, in mesh mode, gRPC on `--mesh-port` (default 9881), without
  authentication or encryption. Restrict both ports to cluster nodes
  (firewall or security group). The same applies to the BitTorrent port
  when `--bt-port` is set (off by default).
- A downloaded layer is checked against the SHA-256 that the serving peer
  advertises (`X-Containersnap-SHA256`). That detects corruption, not a
  malicious peer: every node that can reach these ports is trusted.
- In CRI-O mode the pull trigger listens on 127.0.0.1 only.
