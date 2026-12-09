#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

if [ -z "${NGC_API_KEY:-}" ] || [ "$NGC_API_KEY" = "<your-ngc-api-key>" ]; then
  echo -n "Enter NGC API Key: "
  read -r -s NGC_API_KEY
  echo
fi

if [ -z "$NGC_API_KEY" ]; then
  echo "Error: NGC_API_KEY must be provided."
  exit 1
fi

B64_AUTH=$(echo -n "\$oauthtoken:${NGC_API_KEY}" | base64 | tr -d '\n')
DOCKER_CONFIG_JSON="{\"auths\":{\"nvcr.io\":{\"username\":\"\$oauthtoken\",\"password\":\"${NGC_API_KEY}\",\"auth\":\"${B64_AUTH}\"}}}"
B64_CONFIG=$(echo -n "${DOCKER_CONFIG_JSON}" | base64 | tr -d '\n')

for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
  kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f -
done

for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
  kubectl apply -f - <<YAML
apiVersion: v1
kind: Secret
metadata:
  name: nvcr-pull-secret
  namespace: "$ns"
type: kubernetes.io/dockerconfigjson
data:
  .dockerconfigjson: ${B64_CONFIG}
YAML
done
