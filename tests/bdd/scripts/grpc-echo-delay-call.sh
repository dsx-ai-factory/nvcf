#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Sends one Echo/EchoMessage call to the load tester sample with its delay
# field set, so the call keeps its worker busy for that many seconds. The
# nvcf-cli JSON request body cannot set that field, so this uses grpcurl.
#
# The function API key is read from the nvcf-cli state file and handed to
# grpcurl through its environment with -expand-headers, so the key never
# appears in argv, command logs, or output.
#
# Prints the Echo reply, then "holder-finished delay=<s> elapsed=<s>" once the
# call returns successfully.
#
# Usage:
#   grpc-echo-delay-call.sh <cli-state-file> <grpc-addr> <function-id> \
#     <function-version-id> <delay-seconds> <message>

set -euo pipefail

if [[ $# -ne 6 ]]; then
  echo "usage: $0 <cli-state-file> <grpc-addr> <function-id> <function-version-id> <delay-seconds> <message>" >&2
  exit 2
fi
state_file=$1
grpc_addr=$2
function_id=$3
function_version_id=$4
delay=$5
message=$6

if ! [[ "${delay}" =~ ^[0-9]+$ ]]; then
  echo "delay must be a whole number of seconds" >&2
  exit 2
fi
if ! [[ "${message}" =~ ^[A-Za-z0-9._-]+$ ]]; then
  echo "message must contain only letters, digits, '.', '_' or '-'" >&2
  exit 2
fi

NVCF_BDD_GRPC_API_KEY="$(python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1])).get("apiKey", ""))' "${state_file}")"
if [[ -z "${NVCF_BDD_GRPC_API_KEY}" ]]; then
  echo "nvcf-cli state has no function API key; run nvcf-cli api-key generate first" >&2
  exit 1
fi
export NVCF_BDD_GRPC_API_KEY

start=$(date +%s)
# The single quotes are deliberate: grpcurl expands the variable itself.
# shellcheck disable=SC2016
grpcurl -plaintext -max-time "$((delay + 60))" -expand-headers \
  -H 'authorization: Bearer ${NVCF_BDD_GRPC_API_KEY}' \
  -H "function-id: ${function_id}" \
  -H "function-version-id: ${function_version_id}" \
  -import-path examples/function-samples/load-tester-supreme/grpc-server \
  -proto echo.proto \
  -d "{\"message\":\"${message}\",\"delay\":${delay}}" \
  "${grpc_addr}" Echo/EchoMessage
echo "holder-finished delay=${delay} elapsed=$(( $(date +%s) - start ))"
