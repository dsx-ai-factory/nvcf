# Function Creation

This page describes how to create functions within Cloud Functions.

Functions can be created in one of two ways:

1. Custom Container
   - Enables any container-based workload as long as the container exposes an inference endpoint and a health check.
   - Option to leverage any server, ex. [PyTriton](https://triton-inference-server.github.io/pytriton/), [FastAPI](https://fastapi.tiangolo.com/), [Triton](https://developer.nvidia.com/triton-inference-server).
   - See [Container-Based Function Creation](./container-functions.md).

2. Helm Chart
   - Enables orchestration across multiple containers. For complex use cases where a single container isn't flexible enough.
   - Requires one "mini-service" container defined as the inference entry point for the function.
   - Does not support partial response reporting, gRPC or HTTP streaming-based invocation.
   - See [Helm-Based Function Creation](./helm-functions.md).

Additionally, Cloud Functions supports [Low Latency Streaming (LLS) functions](./streaming-functions.md) for video, audio, and data streaming via WebRTC.

For LLM functions, see [LLM Gateway](./llm-gateway.md#function-configuration) for OpenAI-compatible model route configuration.

To inspect function deployment state and the control-plane and Kubernetes
events associated with each instance, see [Event Ledger](./event-ledger.md).

## What Happens During Creation and Deployment

Creating a function records it and checks that the artifacts it references
(container image, Helm chart, models, resources) exist, unless artifact
validation is disabled for that registry. By default, a validation error
rejects creation. In log-only mode, handled exceptions (not found,
unauthorized, forbidden, bad request, or rate limited) stop validation, skip
the remaining checks, and allow creation to continue. Exceptions from the
preliminary registry-credential check, and `IllegalStateException` or
`IllegalArgumentException` from an individual artifact check, are wrapped as
bad-request errors before this handling. Only exceptions still outside the
handled types after wrapping propagate. Creation does not start any instances.

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as Envoy Gateway
    participant API as NVCF API
    participant ESS as ESS
    participant OB as OpenBao
    participant DB as Cassandra
    participant REG as Registry

    C->>GW: POST /v2/nvcf/functions (Host: api.{domain})
    GW->>API: HTTPRoute nvcf-api
    opt registry credential not in the 5-minute cache
        API->>ESS: get registry credential (NVCF API service token)
        opt JWKS not cached
            ESS->>OB: get JWKS
        end
        ESS->>ESS: validate NVCF API service token
        ESS->>DB: read encrypted secret
        ESS->>ESS: decrypt with cached encryption key
        ESS-->>API: registry credential
    end
    opt artifact validation enabled for the registry
        API->>REG: check each referenced artifact (container image, Helm chart, models, resources)
        REG-->>API: artifacts found
    end
    Note over API,REG: validation errors reject creation unless handled in log-only mode, which logs the error, skips remaining credential and artifact checks, and continues creation
    API->>DB: store function and version (INACTIVE)
    API-->>C: {"function": {"id": "...", "versionId": "...", "status": "INACTIVE"}}
```

When a deployment requests instances, NVCF API asks SIS for them. SIS
publishes a creation message to the registered GPU cluster, and the NVIDIA
Cluster Agent (NVCA) starts the function pod. If every deployment
specification has `minInstances` set to 0, no instances are requested initially.
An available Function Autoscaler can add instances when needed. The `compute`
and `disabled` self-managed observability profiles do not install it, so a
zero-minimum deployment can remain ACTIVE without instances. See
[Function Autoscaler setup](../self-managed/autoscaling/index.md#self-hosted-deployment).

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as Envoy Gateway
    participant API as NVCF API
    participant REG as Registry
    participant DB as Cassandra
    participant SIS as SIS
    participant NATS as NATS JetStream
    participant NVCA as NVCA
    participant K8S as Kubernetes

    C->>GW: POST /v2/nvcf/deployments/functions/{functionId}/versions/{versionId}
    GW->>API: HTTPRoute nvcf-api
    Note over API: with Reval enabled for the account, Helm validation can reject before artifact checks regardless of log-only mode or zero minimums, including missing credentials when validation is enabled for that registry
    opt artifact validation enabled for the registry
        API->>REG: check each referenced artifact
    end
    Note over API,REG: artifact checks use creation's log-only rule, but instance requests still reject missing registry credentials when validation is enabled for that registry
    alt every deployment specification has minInstances 0
        API->>DB: store deployment (ACTIVE)
        Note over API: an available Function Autoscaler can deploy instances when needed
    else at least one specification has minInstances greater than 0
        API->>SIS: POST /v1/si?Action=RequestInstances
        SIS->>DB: read cluster info
        SIS->>NATS: publish Create.NVCA message for the cluster
        SIS->>DB: store instance request
        SIS-->>API: request recorded
        API->>DB: store deployment (DEPLOYING)
    end
    API-->>C: deployment status
    Note over NATS,K8S: when instances are requested
    NATS->>NVCA: Create.NVCA message
    NVCA->>K8S: create ICMSRequest, then Pod or Helm release
    NVCA->>GW: PUT /v1/sirs/{requestId} (Host: sis.{domain})
    GW->>SIS: acknowledge the instance request
    NVCA->>GW: POST /v1/sirs/{requestId}/{instanceId}
    GW->>SIS: instance status
    loop while DEPLOYING, scheduled reconciliation (default every minute)
        API->>SIS: get instances for the deployment
        alt instance lookup fails
            SIS-->>API: error
            API->>DB: save error health info, then attempt DEPLOYING to ERROR
        else lookup succeeds
            SIS-->>API: instance states
            alt every specification has at least its minimum number of running instances
                API->>DB: DEPLOYING to ACTIVE
            else instance count reaches the sum of minInstances, every instance has health info recorded, and a specification has fewer running instances than its minimum
                API->>DB: DEPLOYING to ERROR
            else otherwise
                Note over API: stays DEPLOYING (instances still starting or not yet reported), may request more instances
            end
        end
        Note over API: a health-info save failure can prevent the ERROR transition, leaving DEPLOYING or an already persisted ACTIVE status unchanged
    end
```

## Invocation Types

- [Generic HTTP function invocation](./generic-http-function-invocation.md):
  Invoke HTTP functions through the standard invocation route.
- [gRPC function invocation](./grpc-function-invocation.md): Invoke gRPC
  functions through the Gateway TCP listener.
- [LLM invocation](./llm-gateway.md#endpoint-behavior): Invoke
  OpenAI-compatible LLM functions through `llm.invocation.<domain>`.
- [LLS/WebRTC client connection](./streaming-functions.md#connecting-to-a-streaming-function-with-a-client):
  Connect browser or proxy clients to streaming functions.

## Best Practices

### Container Versioning

- Ensure that any resources that you tag for deployment into production environments are not simply using "latest" and are following a standard version control convention.
  - During autoscaling, a function scaling any additional instances will pull the same specified container image and version. If version is set to "latest", and the "latest" container image is updated between instance scaling, this can lead to undefined behavior.

- Function versions created are immutable, this means that the container image and version cannot be updated for a function without creating a new version of the function.

### Security

- Do not run containers as root user: Running containers as root is not supported in Cloud Functions. Always specify a non-root user in your Dockerfile using the `USER` instruction.
- Use Kubernetes Secrets: For sensitive information like API keys, credentials, or tokens, use Kubernetes Secrets instead of environment variables. This provides better security and follows Kubernetes best practices for secret management.

#### Available Container Variables

The following is a reference of available variables via the headers of the invocation message (auto-populated by Cloud Functions), accessible within the container.

For examples of how to extract and use some of these variables, see [NVCF Container Helper Functions](https://github.com/NVIDIA/nvcf/tree/main/src/libraries/python/nv-cloud-function-helpers).

| Name                         | Description                                             |
| ---------------------------- | ------------------------------------------------------- |
| NVCF-REQID                   | Request ID for this request.                            |
| NVCF-SUB                     | Message subject.                                        |
| NVCF-NCAID                   | Function's organization's NCA ID.                       |
| NVCF-FUNCTION-NAME           | Function name.                                          |
| NVCF-FUNCTION-ID             | Function ID.                                            |
| NVCF-FUNCTION-VERSION-ID     | Function version ID.                                    |
| NVCF-LARGE-OUTPUT-DIR        | Large output directory path.                            |
| NVCF-MAX-RESPONSE-SIZE-BYTES | Max response size in bytes for the function.            |
| NVCF-NSPECTID                | NVIDIA reserved variable.                               |
| NVCF-BACKEND                 | Backend or "Cluster Group" the function is deployed on. |
| NVCF-INSTANCETYPE            | Instance type the function is deployed on.              |
| NVCF-REGION                  | Region or zone the function is deployed in.             |
| NVCF-INVOCATION-REGION       | Region of the invocation service that accepted the request. Client values are replaced. |
| NVCF-ENV                     | Spot environment if deployed on spot instances.         |

#### Environment Variables

The following environment variables are automatically injected into your function containers when they are deployed and can be accessed using standard environment variable access methods in your application code:

| Name                     | Description                                             |
| ------------------------ | ------------------------------------------------------- |
| NVCF_BACKEND             | Backend or "Cluster Group" the function is deployed on. |
| NVCF_ENV                 | Spot environment if deployed on spot instances.         |
| NVCF_FUNCTION_ID         | Function ID.                                            |
| NVCF_FUNCTION_NAME       | Function name.                                          |
| NVCF_FUNCTION_VERSION_ID | Function version ID.                                    |
| NVCF_INSTANCETYPE        | Instance type the function is deployed on.              |
| NVCF_NCA_ID              | Function's organization's NCA ID.                       |
| NVCF_REGION              | Region or zone the function is deployed in.             |

<Note>
All environment variables with the `NVCF_*` prefix are reserved and should not be overridden in your application code or function configuration.

</Note>
