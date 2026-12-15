#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# One-shot Bazelisk installer. After this, `bazel <cmd>` works and Bazelisk
# auto-downloads the version pinned in .bazelversion on first build.
set -euo pipefail

BAZELISK_VERSION="1.25.0"
INSTALL_DIR="${INSTALL_DIR:-$HOME/.local/bin}"

info()  { echo "[setup] $*"; }
error() { echo "[setup] ERROR: $*" >&2; }

check_command() { command -v "$1" >/dev/null 2>&1; }

sha256_of() {
  if check_command sha256sum; then
    sha256sum "$1" | cut -d' ' -f1
  elif check_command shasum; then
    shasum -a 256 "$1" | cut -d' ' -f1
  else
    error "Neither sha256sum nor shasum found; cannot verify the download"
    return 1
  fi
}

install_bazelisk() {
  if check_command bazel; then
    local current
    current="$(bazel --version 2>/dev/null || true)"
    if echo "$current" | grep -qi bazelisk; then
      info "Bazelisk already installed: $current"
      return 0
    fi
  fi

  info "Installing Bazelisk ${BAZELISK_VERSION} to ${INSTALL_DIR}..."
  mkdir -p "$INSTALL_DIR"

  local os arch url expected actual tmp
  os="$(uname -s | tr '[:upper:]' '[:lower:]')"
  arch="$(uname -m)"
  case "$arch" in
    x86_64)  arch="amd64" ;;
    aarch64|arm64) arch="arm64" ;;
    *) error "Unsupported architecture: $arch"; exit 1 ;;
  esac
  # SHA-256 of each Bazelisk release binary. Update these together with
  # BAZELISK_VERSION, from the binaries on the GitHub release page.
  case "${os}-${arch}" in
    linux-amd64)  expected="fd8fdff418a1758887520fa42da7e6ae39aefc788cf5e7f7bb8db6934d279fc4" ;;
    linux-arm64)  expected="4c8d966e40ac2c4efcc7f1a5a5cceef2c0a2f16b957e791fa7a867cce31e8fcb" ;;
    darwin-amd64) expected="0af019eeb642fa70744419d02aa32df55e6e7a084105d49fb26801a660aa56d3" ;;
    darwin-arm64) expected="b13dd89c6ecd90944ca3539f5a2c715a18f69b7458878c471a902a8e482ceb4b" ;;
    *) error "Unsupported platform: ${os}-${arch}"; exit 1 ;;
  esac

  url="https://github.com/bazelbuild/bazelisk/releases/download/v${BAZELISK_VERSION}/bazelisk-${os}-${arch}"
  info "Downloading from ${url}"

  # Download beside the destination and move it into place only after the
  # checksum matches, so an unverified binary is never installed or run.
  tmp="$(mktemp "${INSTALL_DIR}/.bazel.XXXXXX")"
  trap 'rm -f "$tmp"' EXIT
  if check_command curl; then
    curl -fSL -o "$tmp" "$url"
  elif check_command wget; then
    wget -q -O "$tmp" "$url"
  else
    error "Neither curl nor wget found"; exit 1
  fi

  actual="$(sha256_of "$tmp")"
  if [ "$actual" != "$expected" ]; then
    error "Checksum mismatch for ${url}"
    error "  expected sha256 ${expected}"
    error "  got      sha256 ${actual}"
    exit 1
  fi

  chmod 0755 "$tmp"
  mv -f "$tmp" "${INSTALL_DIR}/bazel"
  trap - EXIT
  info "Installed bazelisk as ${INSTALL_DIR}/bazel (sha256 verified)"
}

rc_file_for_shell() {
  local shell_name
  shell_name="$(basename "${SHELL:-}")"
  case "$shell_name" in
    zsh)  echo "$HOME/.zshrc" ;;
    bash)
      if [[ "$(uname -s)" == "Darwin" ]]; then
        echo "$HOME/.bash_profile"
      else
        echo "$HOME/.bashrc"
      fi
      ;;
    *) echo "" ;;
  esac
}

verify_path() {
  export PATH="${INSTALL_DIR}:$PATH"

  local marker="# added by nvcf setup.sh (Bazelisk PATH)"
  local line="export PATH=\"${INSTALL_DIR}:\$PATH\"  ${marker}"
  local rc_file
  rc_file="$(rc_file_for_shell)"

  if [[ -z "$rc_file" ]]; then
    info ""
    info "Could not detect your shell. Add this line to your shell profile:"
    info "  export PATH=\"${INSTALL_DIR}:\$PATH\""
    info ""
    return 0
  fi

  if [[ -f "$rc_file" ]] && grep -qF "$marker" "$rc_file"; then
    info "PATH entry already present in $rc_file"
    return 0
  fi

  printf '\n%s\n' "$line" >> "$rc_file"
  info "Appended PATH entry to $rc_file"
  info "Open a new terminal or run: source $rc_file"
}

verify_install() {
  info "Verifying installation..."
  if ! check_command bazel; then
    error "bazel not found in PATH after install"
    exit 1
  fi
  bazel --version
  info ""
  info "Bazel will auto-download version $(cat "$(dirname "$0")/.bazelversion") on first build."
}

info "=== NVCF monorepo Bazel setup ==="
install_bazelisk
verify_path
verify_install
info ""
info "Ready! Try:"
info "  bazel build //src/clis/nvcf-cli/..."
info "  bazel build //src/libraries/go/lib/..."
