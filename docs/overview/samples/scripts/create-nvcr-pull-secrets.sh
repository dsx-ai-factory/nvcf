#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

if [ -z "${NGC_API_KEY:-}" ]; then
  read -rsp "Enter NGC API Key: " NGC_API_KEY
  echo
fi

for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
  kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f -
done

AUTH=$(echo -n "\$oauthtoken:${NGC_API_KEY}" | base64 -w0)
CONFIG_JSON="{\"auths\":{\"nvcr.io\":{\"auth\":\"${AUTH}\"}}}"
B64_CONFIG=$(echo -n "${CONFIG_JSON}" | base64 -w0)

for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
  cat <<YAML | kubectl apply -f -
apiVersion: v1
kind: Secret
metadata:
  name: nvcr-pull-secret
  namespace: $ns
type: kubernetes.io/dockerconfigjson
data:
  .dockerconfigjson: ${B64_CONFIG}
YAML
done
