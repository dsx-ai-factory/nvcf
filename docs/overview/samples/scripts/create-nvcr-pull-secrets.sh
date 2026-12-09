#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

if [ -z "${NGC_API_KEY:-}" ] || [ "${NGC_API_KEY:-}" = "<your-ngc-api-key>" ]; then
  read -rs -p "Enter NGC API Key: " NGC_API_KEY
  echo
fi

if [ -z "${NGC_API_KEY:-}" ] || [ "$NGC_API_KEY" = "<your-ngc-api-key>" ]; then
  echo "Error: NGC_API_KEY is not set or still set to the placeholder" >&2
  exit 1
fi

AUTH=$(echo -n "\$oauthtoken:${NGC_API_KEY}" | base64 -w0)
DOCKER_CONFIG="{\"auths\":{\"nvcr.io\":{\"username\":\"\\\$oauthtoken\",\"password\":\"${NGC_API_KEY}\",\"auth\":\"${AUTH}\"}}}"

for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
  kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f -
done

for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
  echo "$DOCKER_CONFIG" | kubectl create secret generic nvcr-pull-secret \
    --type=kubernetes.io/dockerconfigjson \
    --from-file=.dockerconfigjson=/dev/stdin \
    --namespace="$ns" \
    --dry-run=client -o yaml | kubectl apply -f -
done
