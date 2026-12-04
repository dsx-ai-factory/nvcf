#!/bin/sh
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -eu

script_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(CDPATH='' cd -- "$script_dir/.." && pwd)

# The plugin source lives in this repository, at ../plugins. It used to be
# cloned from a fork hosted elsewhere at a pinned revision, which meant a
# public build could not reproduce the image without access to that fork.
plugin_src=${PLUGIN_SRC:-"$repo_root/plugins/vault-plugin-secrets-jwt"}
output_dir=${OUTPUT_DIR:-"$repo_root/files/plugins"}
GOTOOLCHAIN=${GO_TOOLCHAIN:-go1.27.3}
export GOTOOLCHAIN

# Only a work dir this script created is ours to remove. Deleting a
# caller-supplied WORK_DIR would destroy a directory the caller still owns.
if [ -n "${WORK_DIR:-}" ]; then
  work_dir=$WORK_DIR
  work_dir_is_ours=0
else
  work_dir=$(mktemp -d "${TMPDIR:-/tmp}/nvcf-openbao-jwt-plugin.XXXXXX")
  work_dir_is_ours=1
fi
src_dir="$work_dir/source"
build_dir="$work_dir/build"

cleanup() {
  if [ -z "${KEEP_WORK_DIR:-}" ] && [ "$work_dir_is_ours" = "1" ]; then
    rm -rf "$work_dir"
  else
    echo "Keeping work dir: $work_dir"
  fi
}
trap cleanup EXIT INT TERM

mkdir -p "$build_dir" "$output_dir"

# Build from a copy of the committed module graph, as the image build does.
# Dependency versions come only from go.mod and go.sum; -mod=readonly fails
# the build instead of rewriting them. verify-jwt-plugin.sh then checks the
# security floors against the built binaries.
mkdir -p "$src_dir"
cp -R "$plugin_src/." "$src_dir/"

(
  cd "$src_dir"
  GOFLAGS=-mod=readonly
  export GOFLAGS
  go mod verify
  go test ./...

  for arch in amd64 arm64; do
    binary="vault-plugin-secrets-jwt-linux-${arch}"
    GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -trimpath \
      -o "$build_dir/$binary" \
      ./cmd/vault-plugin-secrets-jwt
    chmod 775 "$build_dir/$binary"
  done
)

for arch in amd64 arm64; do
  install -m 775 "$build_dir/vault-plugin-secrets-jwt-linux-${arch}" "$output_dir/"
done

PLUGIN_DIR="$output_dir" "$script_dir/verify-jwt-plugin.sh"
