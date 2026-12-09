#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Create the nvcr.io pull secret in each NVCF namespace.
#
# Reads the NGC API key from NGC_API_KEY. When it is unset and the script runs
# in a terminal, it prompts for the key without echoing it. The key is never
# passed as a command-line argument, and child processes do not inherit it.
set -euo pipefail

namespaces=(cassandra-system nats-system nvcf api-keys ess sis vault-system
            nvca-operator nvca-system nvcf-backend)

ngc_api_key="${NGC_API_KEY:-}"
unset NGC_API_KEY
if [[ -z "$ngc_api_key" && -t 0 ]]; then
  read -r -s -p "NGC API key: " ngc_api_key
  echo >&2
fi
if [[ -z "$ngc_api_key" ]]; then
  echo "Set NGC_API_KEY, or run this script in a terminal to enter the key." >&2
  exit 1
fi

# printf is a shell builtin: the key reaches base64 on stdin, not in argv.
# shellcheck disable=SC2016 # $oauthtoken is the literal NGC user name.
auth="$(printf '%s:%s' '$oauthtoken' "$ngc_api_key" | base64 | tr -d '\n')"
docker_config="$(printf '{"auths":{"nvcr.io":{"auth":"%s"}}}' "$auth" | base64 | tr -d '\n')"

for ns in "${namespaces[@]}"; do
  kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f -
done

for ns in "${namespaces[@]}"; do
  printf '%s\n' \
    'apiVersion: v1' \
    'kind: Secret' \
    'metadata:' \
    '  name: nvcr-pull-secret' \
    "  namespace: $ns" \
    'type: kubernetes.io/dockerconfigjson' \
    'data:' \
    "  .dockerconfigjson: $docker_config" | kubectl apply -f -
done
