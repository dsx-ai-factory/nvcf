#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Create the nvcr-pull-secret image pull secret in every NVCF namespace.
#
# The NGC API key comes from the NGC_API_KEY environment variable, or from a
# hidden prompt when it is unset. Do not write the key into this file. The key
# is passed to kubectl on standard input, never as a command-line argument.

set -euo pipefail

NAMESPACES="cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend"

if [ -z "${NGC_API_KEY:-}" ]; then
  if [ ! -t 0 ]; then
    echo "Set NGC_API_KEY, or run this script in a terminal to be prompted for it." >&2
    exit 1
  fi
  read -r -s -p "NGC API key: " NGC_API_KEY
  echo >&2
fi
if [ -z "${NGC_API_KEY}" ]; then
  echo "The NGC API key is empty." >&2
  exit 1
fi

# The docker config JSON, built with shell builtins so the key does not appear
# in any process's arguments. JSON-escape backslashes and quotes.
key="${NGC_API_KEY//\\/\\\\}"
key="${key//\"/\\\"}"
auth="$(printf '%s' "\$oauthtoken:${NGC_API_KEY}" | base64 | tr -d '\n')"
# shellcheck disable=SC2016 # $oauthtoken is the literal NGC username
dockerconfig="$(printf '{"auths":{"nvcr.io":{"username":"$oauthtoken","password":"%s","auth":"%s"}}}' "${key}" "${auth}" | base64 | tr -d '\n')"
unset NGC_API_KEY key auth

for ns in ${NAMESPACES}; do
  kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f -
done

for ns in ${NAMESPACES}; do
  printf '%s\n' \
    "apiVersion: v1" \
    "kind: Secret" \
    "metadata:" \
    "  name: nvcr-pull-secret" \
    "  namespace: ${ns}" \
    "type: kubernetes.io/dockerconfigjson" \
    "data:" \
    "  .dockerconfigjson: ${dockerconfig}" \
    | kubectl apply -f -
done
