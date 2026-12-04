#!/usr/bin/env bash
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
#
#
# Cases for check_dockerfile_credentials.
#
# Usage:
#   ./scripts/check_dockerfile_credentials_test.sh

set -euo pipefail

check="$(cd "$(dirname "$0")" && pwd)/check_dockerfile_credentials"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

failures=0
expect() { # want(pass|fail) name dockerfile-text
  local want=$1 name=$2 got=pass
  printf '%s\n' "$3" > "$work/Dockerfile"
  "$check" "$work/Dockerfile" >/dev/null 2>&1 || got=fail
  if [ "$got" = "$want" ]; then
    echo "ok   $name"
  else
    echo "FAIL $name: expected $want, got $got" >&2
    failures=$((failures + 1))
  fi
}

expect pass "plain build" 'RUN go build ./...'
expect fail "user and password in a URL" 'RUN git clone https://user:secret@github.com/org/repo'
expect fail "token without a password separator" \
  'ADD https://ghp_example@github.com/org/repo/archive/main.tar.gz /tmp/source.tar.gz'
expect pass "at sign in a query string" \
  "RUN curl 'https://example.org?contact=alice:x@example.net'"
expect pass "at sign in a fragment" "RUN curl 'https://example.org/#a:b@c'"
expect fail "global git config on one line" 'RUN git config --global user.name ci'
expect fail "global git config across a continuation" 'RUN git config \
    --global http.https://github.com/.extraheader "Authorization: Basic ${TOKEN}"'
expect fail "credential helper" 'RUN git config credential.helper store'
expect fail "extra spaces between git and config" 'RUN git  config --global user.name ci'
expect fail "tab between git and config" "$(printf 'RUN git\tconfig --system user.name ci')"
expect fail "continuation between git and an indented config" 'RUN git \
    config --global user.name ci'
expect pass "git config without global or system" 'RUN git config user.name ci'
expect fail "continuation inside the word config" 'RUN git con\
fig --global user.name ci'
expect fail "continuation inside the --global flag" 'RUN git config --glo\
bal user.name ci'
expect fail "CRLF continuation" "$(printf 'RUN git \\\r\n    config --global user.name ci\r')"
expect fail "comment line inside a continuation" 'RUN git \
# a comment
    config --global user.name ci'
expect fail "empty line inside a continuation" 'RUN git \

    config --global user.name ci'
expect fail "backslash continuation with trailing spaces" "$(printf 'RUN git \\  \t\n    config --global user.name ci')"
expect fail "backtick escape directive" '# escape=`
RUN git `
    config --global user.name ci'
expect fail "backtick escape directive splitting a word" '# escape=`
RUN git con`
fig --global user.name ci'
expect pass "backslash is literal under a backtick escape" '# escape=`
RUN echo git \
RUN echo config --global'
expect fail "ENV GIT_CONFIG_KEY_n with http.extraHeader" 'ENV GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=http.extraHeader GIT_CONFIG_VALUE_0="Authorization: Basic x"'
expect fail "ARG GIT_CONFIG_KEY_n with a URL extraheader" 'ARG GIT_CONFIG_KEY_1=http.https://github.com/.extraheader'
expect fail "ENV GIT_CONFIG_KEY_n in the space form" 'ENV GIT_CONFIG_KEY_0 http.extraheader'
expect fail "ENV GIT_CONFIG_PARAMETERS" "ENV GIT_CONFIG_PARAMETERS=\"'http.extraheader=Authorization: Basic x'\""
expect pass "ENV GIT_CONFIG_KEY_n for another key" 'ENV GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=core.autocrlf GIT_CONFIG_VALUE_0=false'
expect pass "comment that mentions git config --global" '# never run git config --global here
RUN go build ./...'

if "$check" "$work/missing" >/dev/null 2>&1; then
  echo "FAIL missing file: expected fail, got pass" >&2
  failures=$((failures + 1))
else
  echo "ok   missing file"
fi

[ "$failures" -eq 0 ] || exit 1
echo "PASS: check_dockerfile_credentials cases"
