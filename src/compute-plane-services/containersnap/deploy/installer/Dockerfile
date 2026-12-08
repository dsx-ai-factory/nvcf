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

# Installer image for containersnap. Runs as a privileged DaemonSet on every
# node. The initContainer's job is one-shot: copy the containersnapd binary
# to /usr/local/bin on the host, write the systemd unit, edit
# containerd's config, and install the containerd.service hook that
# finishes the switch when containerd next starts. It never restarts
# containerd.
#
# The actual containersnapd process then runs as a host systemd service
# (clean lifecycle, survives DaemonSet pod restarts, doesn't have the
# chicken-and-egg of "containersnapd-as-pod needs containerd-needs-containersnapd").

# --- erofs-utils build stage -----------------------------------------
# Build mkfs.erofs as a static musl binary so it runs on any host
# distro (alpine, ubuntu, debian, rhel, ...) without dynamic library
# dependencies. containersnapd shells out to mkfs.erofs to pack snapshots
# into the on-wire erofs container format used for P2P transfer; the
# host therefore needs the binary in PATH. Bundling+installing it
# here removes a per-distro `apt install erofs-utils`-style step and
# the failure modes that come with offline / locked-down nodes.
FROM alpine:3.20 AS erofs-build
RUN apk add --no-cache \
        build-base autoconf automake libtool pkgconf linux-headers \
        lz4-dev lz4-static zlib-dev zlib-static \
        util-linux-dev util-linux-static \
        curl tar
# erofs-utils upstream is on git.kernel.org; we pull from the
# github mirror (erofs/erofs-utils) because it's reliably reachable
# from common CI networks. The mirror tracks upstream tags directly.
ARG EROFS_UTILS_VERSION=1.8.7
RUN mkdir -p /erofs-utils && \
    curl -fsSL "https://codeload.github.com/erofs/erofs-utils/tar.gz/refs/tags/v${EROFS_UTILS_VERSION}" \
        | tar -xz --strip-components=1 -C /erofs-utils
WORKDIR /erofs-utils
RUN ./autogen.sh && \
    CFLAGS="-O2" \
        ./configure --enable-static --disable-shared --enable-lz4 --without-libdeflate && \
    # libtool's -all-static is what actually forces a fully static
    # final binary (plain -static only affects libtool-built deps).
    make -j$(nproc) LDFLAGS="-all-static"
# Sanity-check: the produced binary must have NO dynamic deps. If
# autotools silently fell back to a dynamic link this fails the build
# instead of shipping a binary that breaks at runtime on the host.
RUN ! readelf -d mkfs/mkfs.erofs | grep -q 'NEEDED' || \
    (echo "ERROR: mkfs.erofs has dynamic dependencies:"; \
     readelf -d mkfs/mkfs.erofs | grep NEEDED; exit 1)

# --- containersnapd build stage --------------------------------------------
# Compile a static musl containersnapd for the build's own architecture
# (amd64 or arm64): on Alpine the host target is *-unknown-linux-musl, which
# links statically by default. The same binary is shipped from CI
# in the published image; building inside Docker lets contributors
# `docker build` without needing a host musl toolchain.
# Pinned to a Rust new enough for edition 2024 (>=1.85) AND for the
# transitive `icu_*@2.2.0` dependencies (>=1.86). Latest stable alpine
# tag tracks above both at the time of this commit.
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev protobuf-dev pkgconfig openssl-dev openssl-libs-static binutils
WORKDIR /src
COPY . ./containersnap/
WORKDIR /src/containersnap
RUN cargo build --release --locked && \
    ! readelf -d target/release/containersnapd | grep -q 'NEEDED'

# --- Runtime stage ----------------------------------------------------
# Tiny image: just the binaries, the install scripts, and Python+toml
# for the containerd config editor. No curl, no shell utilities beyond
# alpine's busybox.
FROM alpine:3.20
RUN apk add --no-cache \
        bash \
        python3 \
        py3-toml \
        util-linux       # for nsenter

# containersnapd binary (static musl — runs on any glibc/musl host).
COPY --from=build /src/containersnap/target/release/containersnapd \
     /opt/containersnap/bin/containersnapd

# mkfs.erofs binary (static musl — same portability story as containersnapd).
# containersnapd invokes this from PATH on the host to build erofs images.
COPY --from=erofs-build /erofs-utils/mkfs/mkfs.erofs \
     /opt/containersnap/bin/mkfs.erofs

# The install scripts the DaemonSet runs against the host filesystem.
COPY deploy/install.sh                       /opt/containersnap/install.sh
COPY deploy/update_containerd_config.py      /opt/containersnap/update_containerd_config.py
COPY deploy/installer/install-on-host.sh     /opt/containersnap/install-on-host.sh
COPY deploy/installer/uninstall-on-host.sh   /opt/containersnap/uninstall-on-host.sh
COPY deploy/installer/containersnap-activate.sh /opt/containersnap/containersnap-activate.sh
COPY deploy/installer/entrypoint.sh          /opt/containersnap/entrypoint.sh
# CRI-O mode install kit (run by hand on a CRI-O node; see docs/operate/crio.md).
# crio-install.sh finds containersnapd and mkfs.erofs in ../bin.
COPY deploy/crio-install.sh                  /opt/containersnap/crio/crio-install.sh
COPY deploy/crio-rollback.sh                 /opt/containersnap/crio/crio-rollback.sh
COPY deploy/update_crio_config.py            /opt/containersnap/crio/update_crio_config.py
RUN chmod +x /opt/containersnap/install.sh \
             /opt/containersnap/install-on-host.sh \
             /opt/containersnap/uninstall-on-host.sh \
             /opt/containersnap/entrypoint.sh

# Dispatcher entrypoint — selects install or revert based on
# $CONTAINERSNAP_MODE (default install). Lets the chart template a single
# initContainer whose behavior is controlled by a Helm value.
ENTRYPOINT ["/opt/containersnap/entrypoint.sh"]
