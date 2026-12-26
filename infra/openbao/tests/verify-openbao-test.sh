#!/bin/sh
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Checks that the OpenBao server build pins every module floor the verifier
# enforces, and that the verifier rejects a binary below any floor. A fake `go`
# serves the build metadata, so no OpenBao binary is built.

set -eu

script_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
builder="$script_dir/../scripts/build-openbao.sh"
verifier="$script_dir/../scripts/verify-openbao.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT INT TERM

# module|build variable|verifier variable
floors='golang.org/x/crypto|X_CRYPTO_VERSION|REQUIRED_X_CRYPTO_VERSION
golang.org/x/net|X_NET_VERSION|REQUIRED_X_NET_VERSION
golang.org/x/text|X_TEXT_VERSION|REQUIRED_X_TEXT_VERSION
google.golang.org/grpc|GRPC_VERSION|REQUIRED_GRPC_VERSION
github.com/moby/go-archive|GO_ARCHIVE_VERSION|REQUIRED_GO_ARCHIVE_VERSION
github.com/go-jose/go-jose/v4|GO_JOSE_VERSION|REQUIRED_GO_JOSE_VERSION
github.com/klauspost/compress|KLAUSPOST_COMPRESS_VERSION|REQUIRED_KLAUSPOST_COMPRESS_VERSION'

default_of() {
  sed -n "s/^[a-z_]*=\${$1:-\(v[^}]*\)}\$/\1/p" "$2"
}

fail() {
  echo "$1" >&2
  exit 1
}

go_floor=$(default_of REQUIRED_GO_VERSION "$verifier")
[ -n "$go_floor" ] || fail "verifier has no Go toolchain floor"

printf '%s\n' "$floors" > "$work/floors"
while IFS='|' read -r module build_var verify_var; do
  pinned=$(default_of "$build_var" "$builder")
  required=$(default_of "$verify_var" "$verifier")
  [ -n "$pinned" ] || fail "build-openbao.sh does not pin $module with $build_var"
  [ -n "$required" ] || fail "verify-openbao.sh has no $verify_var floor for $module"
  [ "$pinned" = "$required" ] ||
    fail "$module: build pins $pinned but the verifier requires $required"
  grep -q "\"$module@\${" "$builder" ||
    fail "build-openbao.sh does not pass $module to go get"
done < "$work/floors"

cat > "$work/go" <<'MOCK'
#!/bin/sh
cat "$FAKE_METADATA"
MOCK
chmod +x "$work/go"
mkdir -p "$work/bin"
printf '#!/bin/sh\n' > "$work/bin/bao-linux-arm64"
chmod 0555 "$work/bin/bao-linux-arm64"

# Writes build metadata at the verifier floors. $1 names a module to report at
# a pre-release of its floor, which sorts below it. "none:<module>" omits it.
# $2 overrides GOARCH.
write_metadata() {
  below=${1:-}
  goarch=${2:-arm64}
  {
    printf 'bao-linux-arm64: go%s\n' "${go_floor#v}"
    printf '\tpath\tgithub.com/openbao/openbao\n'
    while IFS='|' read -r meta_module _ meta_var; do
      meta_version=$(default_of "$meta_var" "$verifier")
      if [ "$meta_module" = "$below" ]; then
        meta_version="$meta_version-rc.1"
      elif [ "$below" = "none:$meta_module" ]; then
        continue
      fi
      printf '\tdep\t%s\t%s\th1:fake=\n' "$meta_module" "$meta_version"
    done < "$work/floors"
    printf '\tbuild\tCGO_ENABLED=0\n'
    printf '\tbuild\tGOARCH=%s\n' "$goarch"
    printf '\tbuild\tGOOS=linux\n'
  } > "$work/metadata"
}

verify() {
  GO="$work/go" FAKE_METADATA="$work/metadata" BAO_DIR="$work/bin" ARCHES=arm64 \
    sh "$verifier"
}

reject() {
  if verify >/dev/null 2>&1; then
    fail "verifier accepted $1"
  fi
}

write_metadata
verify >/dev/null || fail "verifier rejected a binary at every floor"

while IFS='|' read -r module _ _; do
  write_metadata "$module"
  reject "$module below its floor"
  write_metadata "none:$module"
  reject "a binary without $module"
done < "$work/floors"

write_metadata '' amd64
reject 'a binary for the wrong architecture'

echo "verify-openbao floors: ok"
