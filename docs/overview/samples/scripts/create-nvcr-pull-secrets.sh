#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

if [ -z "${NGC_API_KEY:-}" ]; then
  read -s -p "Enter NGC API Key: " NGC_API_KEY
  echo
fi

if [ -z "$NGC_API_KEY" ]; then
  echo "Error: NGC_API_KEY is required." >&2
  exit 1
fi

AUTH=$(echo -n "\$oauthtoken:${NGC_API_KEY}" | base64 -w 0)
DOCKER_CFG=$(echo -n "{\"auths\":{\"nvcr.io\":{\"username\":\"\$oauthtoken\",\"password\":\"${NGC_API_KEY}\",\"auth\":\"${AUTH}\"}}}" | base64 -w 0)

for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
  kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f -
done

for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
  cat <<YAML | kubectl apply -f -
apiVersion: v1
kind: Secret
metadata:
  name: nvcr-pull-secret
  namespace: ${ns}
type: kubernetes.io/dockerconfigjson
data:
  .dockerconfigjson: ${DOCKER_CFG}
YAML
done
