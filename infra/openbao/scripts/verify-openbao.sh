#!/bin/sh
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -eu

script_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(CDPATH='' cd -- "$script_dir/.." && pwd)
# shellcheck source=infra/openbao/scripts/semver.sh
. "$script_dir/semver.sh"

go_bin=${GO:-go}
bao_dir=${BAO_DIR:-"$repo_root/files/openbao"}
arches=${ARCHES:-"amd64 arm64"}
required_go_version=${REQUIRED_GO_VERSION:-v1.27.3}
required_x_crypto_version=${REQUIRED_X_CRYPTO_VERSION:-v0.58.0}
required_x_net_version=${REQUIRED_X_NET_VERSION:-v0.61.0}
required_x_text_version=${REQUIRED_X_TEXT_VERSION:-v0.44.0}
required_grpc_version=${REQUIRED_GRPC_VERSION:-v1.85.0}
required_go_archive_version=${REQUIRED_GO_ARCHIVE_VERSION:-v0.3.3}
required_go_jose_version=${REQUIRED_GO_JOSE_VERSION:-v4.1.9}
required_klauspost_compress_version=${REQUIRED_KLAUSPOST_COMPRESS_VERSION:-v1.20.5}

metadata_files=
cleanup_metadata_files() {
  # shellcheck disable=SC2086
  rm -f $metadata_files
}
trap cleanup_metadata_files EXIT

dep_version() {
  module=$1
  metadata=$2
  awk -v module="$module" '$1 == "dep" && $2 == module { print $3 }' "$metadata"
}

require_dep() {
  dep_binary=$1
  dep_metadata=$2
  dep_label=$3
  dep_module=$4
  dep_required=$5
  dep_found=$(dep_version "$dep_module" "$dep_metadata")
  if ! semver_ge "$dep_found" "$dep_required"; then
    echo "$dep_binary embeds $dep_module ${dep_found:-<none>}; need $dep_required or newer" >&2
    exit 1
  fi
  dep_summary="${dep_summary}  $dep_label: $dep_found
"
}

build_value() {
  key=$1
  metadata=$2
  awk -v key="$key" '$1 == "build" && $2 ~ ("^" key "=") { sub("^" key "=", "", $2); print $2 }' "$metadata"
}

verify_binary() {
  arch=$1
  binary="$bao_dir/bao-linux-${arch}"
  metadata=$(mktemp)
  metadata_files="$metadata_files $metadata"

  if [ ! -x "$binary" ]; then
    echo "missing executable OpenBao binary: $binary" >&2
    exit 1
  fi

  "$go_bin" version -m "$binary" > "$metadata"

  toolchain=$(sed -n '1p' "$metadata" | awk -F': ' '{ print $2 }')
  toolchain_version="v${toolchain#go}"
  if ! semver_ge "$toolchain_version" "$required_go_version"; then
    echo "$binary was built with $toolchain; need Go ${required_go_version#v} or newer" >&2
    exit 1
  fi

  path=$(awk '$1 == "path" { print $2 }' "$metadata")
  if [ "$path" != "github.com/openbao/openbao" ]; then
    echo "$binary has unexpected module path: $path" >&2
    exit 1
  fi

  goos=$(build_value GOOS "$metadata")
  goarch=$(build_value GOARCH "$metadata")
  cgo_enabled=$(build_value CGO_ENABLED "$metadata")
  if [ "$goos" != "linux" ] || [ "$goarch" != "$arch" ] || [ "$cgo_enabled" != "0" ]; then
    echo "$binary has unexpected target metadata: GOOS=$goos GOARCH=$goarch CGO_ENABLED=$cgo_enabled" >&2
    exit 1
  fi

  dep_summary=
  require_dep "$binary" "$metadata" x/crypto golang.org/x/crypto "$required_x_crypto_version"
  require_dep "$binary" "$metadata" x/net golang.org/x/net "$required_x_net_version"
  require_dep "$binary" "$metadata" x/text golang.org/x/text "$required_x_text_version"
  require_dep "$binary" "$metadata" grpc google.golang.org/grpc "$required_grpc_version"
  require_dep "$binary" "$metadata" go-archive github.com/moby/go-archive "$required_go_archive_version"
  require_dep "$binary" "$metadata" go-jose github.com/go-jose/go-jose/v4 "$required_go_jose_version"
  require_dep "$binary" "$metadata" compress github.com/klauspost/compress "$required_klauspost_compress_version"

  echo "verified $binary"
  echo "  go: $toolchain"
  printf '%s' "$dep_summary"

  rm -f "$metadata"
}

for arch in $arches; do
  verify_binary "$arch"
done
