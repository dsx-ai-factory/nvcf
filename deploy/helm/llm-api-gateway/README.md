# NVCF LLM API Gateway Helm Chart

This repository contains the Helm chart for deploying the NVCF LLM API Gateway on Kubernetes.

## Overview

The chart packages the LLM API Gateway deployment, which fronts the LLM Request Router and provides hot-path rate limiting backed by embedded Olric.

The default chart values do not set the required image registry and repository. They must be supplied through an additional values file at install time, and access to those images must be arranged separately.

Example:

```yaml
llmApiGateway:
  image:
    registry: <your-registry>
    repository: <your-org>/llm-api-gateway
    tag: <appVersion>
```

## Prerequisites

- Kubernetes cluster
- Helm 3.x
- `kubectl`
- A reachable LLM Request Router HTTP endpoint

## Getting Started

Install the chart with the default values plus your own overrides:

```bash
helm install llm-api-gateway llm-api-gateway \
  --namespace llm-api-gateway \
  --create-namespace \
  --values llm-api-gateway/values.yaml \
  --values path/to/values.yaml \
  --wait \
  --timeout 10m
```

Upgrade an existing release:

```bash
helm upgrade llm-api-gateway llm-api-gateway \
  --namespace llm-api-gateway \
  --values llm-api-gateway/values.yaml \
  --values path/to/values.yaml \
  --wait \
  --timeout 10m
```

Uninstall the release:

```bash
helm uninstall llm-api-gateway --namespace llm-api-gateway
```

## Configuration

The default chart configuration lives in `llm-api-gateway/values.yaml`.

Important settings to review before deployment:

- `llmApiGateway.image.*` for the gateway container image
- `llmApiGateway.imagePullSecrets` for private registry access
- `llmApiGateway.replicaCount`, resource requests, and limits for your environment
- `llmApiGateway.config.requestRouterUrl` and timeout values for the LLM Request Router HTTP endpoint
- `llmApiGateway.config.nvcfGrpc*` for optional NVCF gRPC auth integration
- `llmApiGateway.metrics.enabled` to expose a metrics port on the Service and Deployment (default: `false`)
- `llmApiGateway.metrics.serviceMonitor.enabled` to create a Prometheus `ServiceMonitor` (requires `metrics.enabled`)
- `llmApiGateway.config.lastCluster.*` for session last-cluster hints sent to the LLM Request Router (default: disabled)
- `llmApiGateway.config.decisionImageTokens` for the flat input token estimate of each image on `/v1/decisions` and `/v1/systemone` (default: `1024`)
- `llmApiGateway.config.maxRequestBodyBytes` to reject larger request bodies with 413 (default: `52428800`, 50 MiB; `0` disables the limit)
- `llmApiGateway.config.largeRequestBodyFunctionIds` to let one function's inference requests send bodies up to `largeRequestBodyBytes`, as a list of at most one lowercase UUID (default: empty, which turns large bodies off). When a body is over `maxRequestBodyBytes`, the gateway asks NVCF whether the caller may invoke that function before it reads the rest. With a function listed, `nvcfGrpcAddr` must be set, `nvcfGrpcTimeout` and `maxRequestBodyBytes` must be above `0`, and `largeRequestBodyReservationBytes` must fit one body of `largeRequestBodyBytes`, or the gateway does not start
- `llmApiGateway.config.largeRequestBodyBytes` for the body limit of the listed function (default: `268435456`, 256 MiB). The LLM Request Router and the `pylon` worker sidecar accept bodies up to 64 MiB by default, so a larger body passes the gateway and fails at those hops
- `llmApiGateway.config.largeRequestBodyReservationBytes` for the memory each pod sets aside for request bodies above `maxRequestBodyBytes` (default: `0`). Each such request first reserves 8 times its declared length plus 1 MiB, or that much for `largeRequestBodyBytes` when the length is not declared. Once the body is read, the share grows, if that is more, to `8 * (body size + string growth) + 1 MiB + 256 * JSON values`, where string growth is what escaping adds to its strings. A request gets 503 with `Retry-After: 10` when the reservation is full. One 256 MiB body of plain text needs `2148532224` plus its values; allow `2149580800` a request. Keep the reservation and other traffic under the gateway's Go soft memory limit, by default 90% of the container memory limit
- `llmApiGateway.config.exposeRouterErrorCodes` to return the LLM Request Router rejection reason in `error.code` of OpenAI-format error responses (default: `false`)
- `llmApiGateway.olric.*` for embedded rate-limit and last-cluster state and peer discovery. The Olric node starts whenever `olric.enabled` is `true`, even with rate limiting off
- `llmApiGateway.vault.*` for JWT authentication path, role, and audience values used by the Vault Agent injector

The default values include development-oriented placeholders. Override them before using the chart in any shared or production environment.

## Notes

- If you publish or mirror the required images into another registry, set the image registry, repository, tag, and pull secret values explicitly in your override file.
