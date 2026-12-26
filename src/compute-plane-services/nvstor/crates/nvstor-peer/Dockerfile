# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# nvstor-peer image for docker buildx, the same image as the Bazel target
# :nvstor-peer-image (BUILD.bazel beside this file): nvstor-peer at
# /usr/local/bin/nvstor-peer on the same pinned Ubuntu noble base, with
# rdma-core 50.0-2ubuntu0.2 (libibverbs and the verbs providers, libmlx5
# among them), running as the image's default user, root (a fetch applies
# source owners only with CAP_CHOWN, CAP_DAC_OVERRIDE and CAP_FOWNER). The
# base's shell, coreutils and util-linux setpriv are what nvsnap's rails
# pods and the agent's rails-tools container use around the binary.
#
# Build from the nvstor workspace root, for both architectures:
#
#   docker buildx build --platform linux/amd64,linux/arm64 \
#     -f crates/nvstor-peer/Dockerfile \
#     --build-arg NVSTOR_PEER_COMMIT=$(git rev-parse HEAD) .
#
# The binary is compiled on the build host's architecture and cross-linked
# for the target (no emulated rustc): Debian multiarch provides the target's
# libibverbs to link against.

ARG RUST_IMAGE=rust:1.97.0-bookworm@sha256:8fa55b2f3ddf97471ab6a767bfa3f37e6bad0986ba823e75fea57e2a2a5c3073
# Same digest as ubuntu_noble in the root MODULE.bazel.
ARG RUNTIME_IMAGE=public.ecr.aws/ubuntu/ubuntu@sha256:ef59d9e82939bbce08973bdffb8761b025f75369fb7d2882cdc4938b5a9e992e

# ---------------------------------------------------------------------
# Builder: the build host's architecture, cross-compiling for TARGETARCH.
# ---------------------------------------------------------------------
FROM --platform=$BUILDPLATFORM ${RUST_IMAGE} AS builder
ARG BUILDARCH
ARG TARGETARCH

# The toolchain of rust-toolchain.toml, without the clippy and rustfmt
# components it also lists (not needed to build).
ENV RUSTUP_TOOLCHAIN=1.97.0

# Writes /target.env: the target triple, and for a cross build the target's
# linker and strip.
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) triple=x86_64-unknown-linux-gnu;  gnu=x86_64-linux-gnu ;; \
      arm64) triple=aarch64-unknown-linux-gnu; gnu=aarch64-linux-gnu ;; \
      *) echo "unsupported TARGETARCH $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    if [ "$TARGETARCH" = "$BUILDARCH" ]; then \
      pkgs="libibverbs-dev"; linker=; strip=strip; \
    else \
      dpkg --add-architecture "$TARGETARCH"; \
      pkgs="libibverbs-dev:$TARGETARCH gcc-$(echo "$gnu" | tr _ -) libc6-dev-$TARGETARCH-cross"; \
      linker="$gnu-gcc"; strip="$gnu-strip"; \
    fi; \
    apt-get update; \
    apt-get install -y --no-install-recommends $pkgs; \
    rm -rf /var/lib/apt/lists/*; \
    rustup toolchain install "$RUSTUP_TOOLCHAIN" --profile minimal --target "$triple"; \
    printf 'triple=%s\nlinker=%s\nstrip=%s\n' "$triple" "$linker" "$strip" > /target.env

WORKDIR /build
COPY . .

# The commit `nvstor-peer --version` and `fetch --json` report (the build
# context has no .git to ask).
ARG NVSTOR_PEER_COMMIT=
ENV NVSTOR_PEER_COMMIT=${NVSTOR_PEER_COMMIT}

RUN set -eu; \
    . /target.env; \
    if [ -n "$linker" ]; then \
      export "CARGO_TARGET_$(echo "$triple" | tr a-z- A-Z_)_LINKER=$linker"; \
    fi; \
    cargo build --release --locked -p nvstor-peer --bin nvstor-peer --target "$triple"; \
    cp "target/$triple/release/nvstor-peer" /nvstor-peer; \
    "$strip" /nvstor-peer

# ---------------------------------------------------------------------
# Runtime
# ---------------------------------------------------------------------
FROM ${RUNTIME_IMAGE} AS runtime

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      libibverbs1=50.0-2ubuntu0.2 \
      ibverbs-providers=50.0-2ubuntu0.2 \
 && rm -rf /var/lib/apt/lists/*

COPY --from=builder /nvstor-peer /usr/local/bin/nvstor-peer

# The NVIDIA container runtime mounts libcuda for `--gpu` when the pod
# requests a GPU.
ENV NVIDIA_DRIVER_CAPABILITIES=compute,utility

ENTRYPOINT ["/usr/local/bin/nvstor-peer"]
