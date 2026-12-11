#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

if [ -z "${NGC_API_KEY:-}" ] || [ "$NGC_API_KEY" = "<your-ngc-api-key>" ]; then
    echo -n "Enter NGC_API_KEY: "
    read -rs NGC_API_KEY
    echo
fi

if [ -z "$NGC_API_KEY" ]; then
    echo "Error: NGC_API_KEY cannot be empty." >&2
    exit 1
fi

AUTH_B64=$(echo -n "\$oauthtoken:${NGC_API_KEY}" | base64 | tr -d '\n')
DOCKER_CFG=$(cat <<EOF_JSON
{
  "auths": {
    "nvcr.io": {
      "username": "\$oauthtoken",
      "password": "${NGC_API_KEY}",
      "auth": "${AUTH_B64}"
    }
  }
}
EOF_JSON
)

for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
  kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f -
done

for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
  cat <<EOF_YAML | kubectl apply -f -
apiVersion: v1
kind: Secret
metadata:
  name: nvcr-pull-secret
  namespace: $ns
type: kubernetes.io/dockerconfigjson
data:
  .dockerconfigjson: $(echo -n "$DOCKER_CFG" | base64 | tr -d '\n')
EOF_YAML
done
