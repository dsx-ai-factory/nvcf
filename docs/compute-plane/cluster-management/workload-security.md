# Workload Security Policies

NVCF runs function and task workloads in namespaces on your GPU cluster.
Container functions and tasks run in the `nvcf-backend` namespace. Each Helm
function or task instance runs in its own namespace. This guide shows how to
enforce the Kubernetes
[Pod Security Standards](https://kubernetes.io/docs/concepts/security/pod-security-standards/)
on those namespaces with [Kyverno](https://kyverno.io/), a policy engine that
runs as an admission controller.

<Warning>
NVCF does not enforce Pod security on GPU clusters by default. The default
NVCA validation policy, `Unrestricted`, turns off Pod security checks in
ReVal Helm chart validation. See
[Helm Validation Policy](./configuration.md#helm-validation-policy). Without
an admission policy engine, nothing stops a workload from requesting privileged
containers, host namespaces, or host path mounts. Install Kyverno with the
policies in this guide on every GPU cluster that runs workloads you do not
fully trust.
</Warning>

## Why use admission policy

ReVal validates a Helm chart's rendered objects before NVCA installs them.
Static validation cannot see every object that reaches the cluster:

- Kubernetes operators create objects at runtime. For example, the Dynamo
  operator creates Pods from a `DynamoGraphDeployment`. The Pod spec does not
  exist when ReVal renders the chart.
- Container functions and tasks do not use ReVal object validation.

An admission controller evaluates each object when it is created, whatever
created it. The Kyverno Pod Security Standards policies check the Pod Security
Standards controls that ReVal `Default` also checks, on every Pod in the
namespace. ReVal `Default` also requires `readOnlyRootFilesystem: true` and
rejects `automountServiceAccountToken: true`; the Pod Security Standards do not
require either. ReVal still renders
charts for NVCA, checks the Helm chart registry, and limits the object types a
chart can create. Keep it deployed.

The upstream Kyverno guide states:

> Kyverno supports policies for all controls defined in the Kubernetes Pod Security Standards.

Source: [Kyverno Pod Security guide](https://kyverno.io/docs/guides/pod-security/).

This guide targets the Restricted profile, which Kubernetes describes this way:

> The Restricted policy is aimed at enforcing current Pod hardening best practices, at the expense of some compatibility.

Source: [Pod Security Standards, Restricted](https://kubernetes.io/docs/concepts/security/pod-security-standards/#restricted).

## Operational responsibilities

| Component | Responsibility |
| --- | --- |
| Cluster operator | Install, configure, upgrade, and monitor Kyverno and its policies. Decide when to move from Audit to Enforce. |
| Function owner | Build Helm charts whose Pods conform to the enforced policies. |
| NVCA | Create workload objects. Report admission denials as instance failures. NVCA does not install or manage Kyverno. |

## Prerequisites

- Kyverno 1.17 or later. The `kyverno-policies` chart renders its Pod Security
  Standards policies as `ValidatingPolicy` resources, which need Kyverno 1.17
  or later. This guide was tested with Kyverno 1.20 and `kyverno-policies`
  chart 3.10.0.
- `helm` and `kubectl` with `cluster-admin` access to the GPU cluster.
- Optional: Prometheus, to read the Kyverno metrics used in
  [Find affected workloads](#find-affected-workloads).

## Install Kyverno

Follow the upstream
[Helm installation guide](https://kyverno.io/docs/installation/installation/).
Upstream recommends Helm for production:

> The Helm chart is the recommended method of installing Kyverno in a production-grade, highly-available fashion as it provides all the necessary Kubernetes resources and configuration options to meet most production needs including platform-specific controls.

Use the
[high availability installation](https://kyverno.io/docs/installation/installation/#high-availability-installation).
Kyverno validates every Pod admitted to the cluster, so its admission
controller is on the critical path for NVCF deployments. Upstream notes:

> For a highly-available installation, at least 2 or more replicas are required.

For example, with the chart version from the upstream guide:

```bash
helm repo add kyverno https://kyverno.github.io/kyverno/
helm repo update
helm install kyverno kyverno/kyverno \
  --version <KYVERNO_CHART_VERSION> \
  -n kyverno --create-namespace \
  --set admissionController.replicas=3 \
  --set backgroundController.replicas=2 \
  --set cleanupController.replicas=2 \
  --set reportsController.replicas=2
```

If you run the Prometheus Operator, also set
`admissionController.serviceMonitor.enabled=true` and
`reportsController.serviceMonitor.enabled=true` to collect
[Kyverno metrics](https://kyverno.io/docs/guides/monitoring/).

## Add Restricted defaults to NVCF workloads

NVCA does not set every field the Restricted profile requires on the Pods it
creates:

- The `utils` and telemetry collector containers, and the `inference`
  container of container functions, do not set `runAsNonRoot` or
  `allowPrivilegeEscalation: false`.
- Some NVCA containers drop only `NET_RAW` instead of all capabilities.
- No NVCA Pod sets a seccomp profile.
- The `ess` and `ess-init` containers, which deliver function secrets, add the
  `CHOWN` capability.

Most Helm charts also leave these fields unset. Validation alone would deny
every NVCF workload. Install a Kyverno
[`MutatingPolicy`](https://kyverno.io/docs/policy-types/mutating-policy/) that
sets these fields when a workload leaves them unset. Install it before the
validating policies so Audit results reflect the mutated Pods.

The policy below:

- Matches Pods, and the Pod templates of Deployments, ReplicaSets,
  StatefulSets, DaemonSets, Jobs, and CronJobs, in namespaces that carry the
  NVCA label `nvca.nvcf.nvidia.io/workload-instance-type`. NVCA sets this label
  on `nvcf-backend` and on each Helm function and task namespace.
- Sets the Pod-level `runAsNonRoot: true` and `seccompProfile: RuntimeDefault`
  when they are unset.
- Sets `allowPrivilegeEscalation: false` on every container that leaves it
  unset, and adds `ALL` to each container's `capabilities.drop`.
- Sets uid and gid 1000 on the containers NVCF adds, whose images run as that
  user, unless the container or the Pod already sets them. In `nvcf-backend`,
  NVCA names every container. In Helm namespaces, only `model-cache-init` and
  `nvcf-trust-bundle-install` get these defaults. NVCA injects both into chart
  Pods; do not use these names for chart containers. The policy does not set a
  user on your containers: their images must run as a non-root user.
- Never replaces an explicit setting. A workload that sets a field to a
  non-conforming value still fails validation, with a message that names the
  field.
- Skips NVCF infrastructure Pods. See
  [NVCF infrastructure Pods](#nvcf-infrastructure-pods).
- Uses `reinvocationPolicy: IfNeeded`, so Kyverno applies it again when a later
  admission webhook, such as the NVCA webhook that injects the
  `model-cache-init` container into Helm chart Pods, changes the Pod.

<Warning>
The mutating policy changes new Pods in NVCF workload namespaces as soon as you
install it, whatever the validation mode of the other policies. A container
whose image runs as root, or as a non-numeric user, does not start: the kubelet
rejects it because of `runAsNonRoot: true`, and the Pod stays in
`CreateContainerConfigError`. Audit mode does not prevent this. Install the
policy on a test cluster with representative functions first, then on
production clusters.
</Warning>

To find Pods that the kubelet rejected for this reason:

```bash
kubectl get pods -A -o json | jq -r '.items[] |
  select([.status.initContainerStatuses[]?, .status.containerStatuses[]?] |
    any(.state.waiting.message // "" | test("runAsNonRoot"))) |
  "\(.metadata.namespace)/\(.metadata.name)"'
```

Save the policy as `nvcf-restricted-defaults.yaml` and apply it with
`kubectl apply -f nvcf-restricted-defaults.yaml`:

```yaml
apiVersion: policies.kyverno.io/v1
kind: MutatingPolicy
metadata:
  name: nvcf-restricted-defaults
  annotations:
    policies.kyverno.io/title: NVCF Restricted Pod security defaults
    policies.kyverno.io/description: >-
      Sets the Pod Security Standards Restricted fields that NVCF workload Pods
      and Pod templates leave unset. Explicit settings are never relaxed or
      replaced, so an explicit violation still fails validation.
spec:
  reinvocationPolicy: IfNeeded
  matchConstraints:
    namespaceSelector:
      matchExpressions:
        - key: nvca.nvcf.nvidia.io/workload-instance-type
          operator: Exists
    resourceRules:
      - apiGroups: [""]
        apiVersions: [v1]
        operations: [CREATE]
        resources: [pods]
      - apiGroups: [apps]
        apiVersions: [v1]
        operations: [CREATE, UPDATE]
        resources: [deployments, replicasets, statefulsets, daemonsets]
      - apiGroups: [batch]
        apiVersions: [v1]
        operations: [CREATE, UPDATE]
        resources: [jobs, cronjobs]
  matchConditions:
    - name: not-nvcf-infra
      expression: >-
        !(request.namespace == 'nvca-modelcache-init' ||
          (object.kind == 'Pod' && request.namespace != 'nvcf-backend' &&
            object.metadata.name in ['utils', 'nvcf-smb-server'] &&
            (request.operation == 'CREATE' ?
              request.userInfo.username == 'system:serviceaccount:nvca-system:nvca' :
              !request.userInfo.username.startsWith('system:serviceaccount:' + request.namespace + ':'))) ||
          (object.kind == 'Job' &&
            request.userInfo.username == 'system:serviceaccount:nvca-system:nvca' &&
            (object.metadata.name == request.namespace + '-cred-init' ||
              (request.namespace == 'nvcf-backend' &&
                (object.metadata.name.startsWith('writer-job-') || object.metadata.name.endsWith('-cred-init'))))) ||
          (object.kind == 'Pod' &&
            request.userInfo.username in ['system:serviceaccount:kube-system:job-controller',
              'system:kube-controller-manager'] &&
            object.metadata.?ownerReferences.orValue([]).exists(o, o.kind == 'Job' &&
              (o.name == request.namespace + '-cred-init' ||
                (request.namespace == 'nvcf-backend' &&
                  (o.name.startsWith('writer-job-') || o.name.endsWith('-cred-init')))))))
  variables:
    - name: base
      expression: >-
        object.kind == 'Pod' ? '/spec' :
        object.kind == 'CronJob' ? '/spec/jobTemplate/spec/template/spec' :
        '/spec/template/spec'
    - name: podSpec
      expression: >-
        object.kind == 'Pod' ? object.spec :
        object.kind == 'CronJob' ? object.spec.jobTemplate.spec.template.spec :
        object.spec.template.spec
    # Containers NVCF adds to workload Pods. Their images run as uid 1000.
    # NVCA names every container in nvcf-backend. In Helm namespaces the chart
    # names its containers, so list only the containers NVCA injects there.
    - name: nvcfContainers
      expression: >-
        request.namespace == 'nvcf-backend' ?
          ['init', 'utils', 'ess-init', 'ess', 'byoo-otel-collector', 'llm-worker',
           'llm-credential-manager', 'nvcf-trust-bundle-install', 'model-cache-init'] :
          ['nvcf-trust-bundle-install', 'model-cache-init']
  mutations:
    - patchType: JSONPatch
      jsonPatch:
        expression: >-
          (!variables.podSpec.?securityContext.hasValue() ?
            [JSONPatch{op: 'add', path: variables.base + '/securityContext',
              value: {'runAsNonRoot': dyn(true), 'seccompProfile': dyn({'type': 'RuntimeDefault'})}}] :
            (variables.podSpec.securityContext.?runAsNonRoot.hasValue() ? [] :
              [JSONPatch{op: 'add', path: variables.base + '/securityContext/runAsNonRoot', value: true}]) +
            (variables.podSpec.securityContext.?seccompProfile.hasValue() ? [] :
              [JSONPatch{op: 'add', path: variables.base + '/securityContext/seccompProfile',
                value: {'type': 'RuntimeDefault'}}])) +
          ['initContainers', 'containers'].map(kind,
            variables.podSpec[?kind].orValue([]).map(c,
              [variables.base + '/' + kind + '/' + string(variables.podSpec[kind].indexOf(c)) + '/securityContext']
              .map(sc,
                (!c.?securityContext.hasValue() ?
                  [JSONPatch{op: 'add', path: sc,
                    value: {'allowPrivilegeEscalation': dyn(false), 'capabilities': dyn({'drop': ['ALL']})}}] :
                  (c.securityContext.?allowPrivilegeEscalation.hasValue() ? [] :
                    [JSONPatch{op: 'add', path: sc + '/allowPrivilegeEscalation', value: false}]) +
                  (!c.securityContext.?capabilities.hasValue() ?
                    [JSONPatch{op: 'add', path: sc + '/capabilities', value: {'drop': ['ALL']}}] :
                   !c.securityContext.capabilities.?drop.hasValue() ?
                    [JSONPatch{op: 'add', path: sc + '/capabilities/drop', value: ['ALL']}] :
                   c.securityContext.capabilities.drop.exists(d, d == 'ALL') ? [] :
                    [JSONPatch{op: 'add', path: sc + '/capabilities/drop/-', value: 'ALL'}])) +
                (c.name in variables.nvcfContainers &&
                  !c.?securityContext.?runAsUser.hasValue() &&
                  !variables.podSpec.?securityContext.?runAsUser.hasValue() ?
                  [JSONPatch{op: 'add', path: sc + '/runAsUser', value: 1000}] : []) +
                (c.name in variables.nvcfContainers &&
                  !c.?securityContext.?runAsGroup.hasValue() &&
                  !variables.podSpec.?securityContext.?runAsGroup.hasValue() ?
                  [JSONPatch{op: 'add', path: sc + '/runAsGroup', value: 1000}] : [])
              )[0]
            ).flatten()
          ).flatten()
```

## NVCF infrastructure Pods

NVCA creates some Pods that run only NVCF code, never workload code. Some of
them need settings the Restricted profile denies: the shared storage server
runs Samba as root, and some model cache writer Jobs run as root. Both
policies in this guide skip these Pods:

| Pod | Namespace | How it is identified |
| --- | --- | --- |
| Helm `utils` Pod and `nvcf-smb-server` shared storage Pod | Helm function or task namespace | Created by the NVCA service account with that name. Later updates are skipped unless they come from a service account in the same namespace. |
| Image credential Job `<namespace>-cred-init` and its Pods | Helm function or task namespace | Job created by the NVCA service account. Pods that the Kubernetes Job controller creates for that Job. |
| Model cache writer Jobs `writer-job-*` and credential Jobs `*-cred-init`, and their Pods | `nvcf-backend` | Job created by the NVCA service account. Pods that the Kubernetes Job controller creates for those Jobs. |
| Samba model cache and writer Jobs | `nvca-modelcache-init` | The whole namespace |

These checks rely on these facts:

- Workload objects cannot use these identities. With the `HelmRBACEnforcement`
  feature gate, which is on by default, NVCA applies Helm chart objects as the
  namespace's `miniservice-instance-permissions` service account, not as the NVCA
  service account. Only NVCA creates objects in `nvcf-backend`.
- The NVCA agent runs as `system:serviceaccount:nvca-system:nvca`. If you
  install NVCA in another namespace, change the service account name in both
  policies.
- Job Pods are skipped only when the Kubernetes Job controller creates them,
  as `system:serviceaccount:kube-system:job-controller`, or as
  `system:kube-controller-manager` when the controller manager does not use
  per-controller service accounts. A Pod that another user creates with the
  same owner reference is still checked. A Job with one of these names is
  skipped only when NVCA creates it. A chart Job that reuses the name is
  checked at the Job level, including its Pod template.

<Warning>
Do not disable `HelmRBACEnforcement` on a cluster that uses these policies.
Without it, a Helm chart could create a Pod that matches an infrastructure
Pod and skip the policies.
</Warning>

Containers that NVCF adds to workload Pods, such as `utils`, `ess`, and the
telemetry collector in container function Pods, are not infrastructure Pods.
They share the Pod with workload code, so the policies apply to them.

## Install Pod Security Standards policies in Audit mode

Install the upstream
[`kyverno-policies` chart](https://github.com/kyverno/kyverno/tree/main/charts/kyverno-policies)
with the Restricted profile in Audit mode. In Audit mode Kyverno records
violations but admits the object. The upstream
[policy reports guide](https://kyverno.io/docs/guides/reports/#admission-and-background-results)
says a policy in Audit mode:

> allows a non-compliant resource to be created and records the failure in a report.

The values below:

- Exclude infrastructure namespaces with `vpolExclude.excludeNamespaces`, and
  NVCF infrastructure Pods with a match condition. The chart adds both to
  every policy.
- Replace `disallow-capabilities-strict` in `nvcf-backend` with
  `nvcf-disallow-capabilities-strict`. The replacement enforces the same rule,
  except that the NVCF `ess` and `ess-init` containers may add `CHOWN`. Their
  names are trustworthy in `nvcf-backend` because only NVCA creates Pods
  there. Helm function namespaces keep the upstream policy; their ESS
  containers run in the `utils` infrastructure Pod.

Add the namespaces of other infrastructure on your cluster to both namespace
lists, such as the CNI, monitoring agents, and operators like Dynamo or Grove.

<Warning>
Do not exclude `nvcf-backend` or any NVCF function or task namespace from the
policies. Those namespaces run workload code and are the reason to install
these policies.
</Warning>

Create `pss-values.yaml`:

```yaml
podSecurityStandard: restricted
validationFailureAction: Audit
vpolExclude:
  excludeNamespaces:
    # Cluster and policy infrastructure.
    - kube-system
    - kyverno
    # NVCF compute plane infrastructure.
    - nvca-operator
    - nvca-system
    - nvca-modelcache-init
    # GPU and scheduling operators.
    - gpu-operator
    - network-operator
    - kai-scheduler
  matchConditions:
    - &notNVCFInfra
      name: not-nvcf-infra
      expression: >-
        !(request.namespace == 'nvca-modelcache-init' ||
          (object.kind == 'Pod' && request.namespace != 'nvcf-backend' &&
            object.metadata.name in ['utils', 'nvcf-smb-server'] &&
            (request.operation == 'CREATE' ?
              request.userInfo.username == 'system:serviceaccount:nvca-system:nvca' :
              !request.userInfo.username.startsWith('system:serviceaccount:' + request.namespace + ':'))) ||
          (object.kind == 'Job' &&
            request.userInfo.username == 'system:serviceaccount:nvca-system:nvca' &&
            (object.metadata.name == request.namespace + '-cred-init' ||
              (request.namespace == 'nvcf-backend' &&
                (object.metadata.name.startsWith('writer-job-') || object.metadata.name.endsWith('-cred-init'))))) ||
          (object.kind == 'Pod' &&
            request.userInfo.username in ['system:serviceaccount:kube-system:job-controller',
              'system:kube-controller-manager'] &&
            object.metadata.?ownerReferences.orValue([]).exists(o, o.kind == 'Job' &&
              (o.name == request.namespace + '-cred-init' ||
                (request.namespace == 'nvcf-backend' &&
                  (o.name.startsWith('writer-job-') || o.name.endsWith('-cred-init')))))))
vpolExcludeByPolicy:
  # nvcf-disallow-capabilities-strict replaces this policy in nvcf-backend.
  disallow-capabilities-strict:
    excludeNamespaces:
      - nvcf-backend
      - kube-system
      - kyverno
      - nvca-operator
      - nvca-system
      - nvca-modelcache-init
      - gpu-operator
      - network-operator
      - kai-scheduler
    matchConditions:
      - *notNVCFInfra
customPolicies:
  - apiVersion: policies.kyverno.io/v1
    kind: ValidatingPolicy
    metadata:
      name: nvcf-disallow-capabilities-strict
      annotations:
        policies.kyverno.io/title: Disallow Capabilities (Strict) for NVCF container workloads
        policies.kyverno.io/category: Pod Security Standards (Restricted)
        policies.kyverno.io/description: >-
          disallow-capabilities-strict for the nvcf-backend namespace, except
          that the NVCF ess and ess-init containers may add CHOWN.
    spec:
      validationActions: [Audit]
      matchConstraints:
        resourceRules:
          - apiGroups: [""]
            apiVersions: [v1]
            operations: [CREATE, UPDATE]
            resources: [pods]
      matchConditions:
        - name: nvcf-backend
          expression: "request.namespace == 'nvcf-backend'"
        - *notNVCFInfra
      validations:
        - expression: >-
            [object.spec.?initContainers.orValue([]), object.spec.containers,
             object.spec.?ephemeralContainers.orValue([])].all(cs, cs.all(c,
              c.?securityContext.?capabilities.?drop.orValue([]).exists(d, d == 'ALL') &&
              c.?securityContext.?capabilities.?add.orValue([]).all(a,
                a == 'NET_BIND_SERVICE' || (a == 'CHOWN' && c.name in ['ess', 'ess-init']))))
          message: >-
            Containers must drop ALL capabilities and may only add NET_BIND_SERVICE.
            The NVCF ess and ess-init containers may also add CHOWN.
```

Install the chart:

```bash
helm install kyverno-policies kyverno/kyverno-policies \
  --version <KYVERNO_CHART_VERSION> \
  -n kyverno \
  -f pss-values.yaml
```

The chart installs the Baseline policies plus the Restricted policies. See the
chart README for the list and for other values such as `podSecurityVersion`.

## Find affected workloads

Leave the policies in Audit mode long enough to cover your normal function
deployments. Then find which workloads would be denied in Enforce mode.

### Policy reports

Kyverno writes results to `PolicyReport` resources in each namespace. See the
upstream [policy reports guide](https://kyverno.io/docs/guides/reports/).

List results for container functions and tasks:

```bash
kubectl get policyreport -n nvcf-backend -o wide
```

List results for Helm function and task namespaces. NVCA labels these
namespaces with `nvca.nvcf.nvidia.io/workload-instance-type=miniservice`:

```bash
for ns in $(kubectl get namespaces \
  -l nvca.nvcf.nvidia.io/workload-instance-type=miniservice \
  -o jsonpath='{.items[*].metadata.name}'); do
  kubectl get policyreport -n "$ns" -o wide
done
```

Map a namespace to its function. Container function Pods and the `utils` Pod
in each Helm namespace carry `function-id` and `function-version-id` labels:

```bash
kubectl get pods -n <NAMESPACE> -L function-id,function-version-id
```

Reports describe objects that exist now. Upstream notes:

> Reports describe resources that exist in the cluster; use metrics and Kubernetes Events to investigate blocked requests.

Pods created before you installed the mutating policy do not have the
defaults. Their report results fail until the function is redeployed.

### Metrics

The
[`kyverno_validating_policy_results_total`](https://kyverno.io/docs/reference/metrics/#validating-policy-results)
metric counts results by policy and by resource namespace. This query lists
Audit failures at admission over the last day:

```promql
sum by (resource_namespace, policy_name) (
  increase(kyverno_validating_policy_results_total{
    result="fail",
    policy_validation_mode="Audit",
    execution_cause="admission_request"
  }[24h])
)
```

After you enforce a policy, the
[`kyverno_admission_requests_total`](https://kyverno.io/docs/reference/metrics/#admission-requests-count)
metric with `request_allowed="false"` counts denied requests by namespace.

### Check a Helm chart before deploying

Function owners can test a chart without a cluster by using the
[Kyverno CLI `apply` command](https://kyverno.io/docs/kyverno-cli/reference/kyverno_apply/).
The mutating policy matches namespaces by label, so pass a values file that
gives the chart's namespace the NVCA label. Save it as `ns-values.yaml`:

```yaml
apiVersion: cli.kyverno.io/v1alpha1
kind: Value
metadata:
  name: values
namespaceSelector:
  - name: default
    labels:
      nvca.nvcf.nvidia.io/workload-instance-type: miniservice
```

Then render the chart and the policies, and apply both:

```bash
helm template kyverno-policies kyverno/kyverno-policies \
  --version <KYVERNO_CHART_VERSION> \
  -f pss-values.yaml > pss-policies.yaml
helm template my-function ./my-chart -f my-values.yaml > rendered.yaml
kyverno apply nvcf-restricted-defaults.yaml pss-policies.yaml \
  --resource rendered.yaml -f ns-values.yaml
```

`helm template` leaves the namespace unset, so the objects are in `default`.
This check covers only the objects in the chart. It does not cover Pods that
an operator creates at runtime.

## Enforce the policies

Set `validationFailureAction: Enforce` in `pss-values.yaml`. Also change
`validationActions` of `nvcf-disallow-capabilities-strict` to `[Deny]`; the
chart does not apply `validationFailureAction` to custom policies. To roll
out gradually, keep `Audit` and set individual policies to `Enforce` in
`validationFailureActionByPolicy`.

Upgrade the release:

```bash
helm upgrade kyverno-policies kyverno/kyverno-policies \
  --version <KYVERNO_CHART_VERSION> \
  -n kyverno \
  -f pss-values.yaml
```

Redeploy functions whose Pods were created before you installed the mutating
policy.

### NVCA features to keep off

These NVCA features add content to workload Pods that cannot conform to the
Restricted profile. Keep them off on clusters that enforce these policies:

| Feature | Pod content | Denied by |
| --- | --- | --- |
| `BYOOFluentBit` feature gate | A `fluentbit-logs` sidecar in container function and task Pods that mounts host `/var/log` | `disallow-host-path`, `restrict-volume-types` |
| `NvSnapCheckpointRestore` feature gate | Restored workload Pods that run as root with added capabilities and host mounts | Several Baseline and Restricted policies |
| Nsight profiling (`agent.gpuProfiling.functionIds`) | Profiler settings that the Nsight Operator injects into workload Pods | Test in Audit mode before you enable it |

In Helm function namespaces the Fluent Bit sidecar runs in the `utils`
infrastructure Pod, which the policies skip. See [BYOO](../../self-managed/byoo.md)
and [Nsight Profiling](./nsight-profiling.md).

### What function owners see

When Kyverno denies a Pod or a Pod controller, the Kubernetes controller
records a `FailedCreate` or similar warning event. NVCA treats the event as a
terminal error and fails the instance. The instance failure details include
the admission denial message, which names the policy and the failing field.
See [Instance health](../../overview/helm-functions.md#instance-health).

In Audit mode, Kyverno admission never fails an instance. NVCA ignores the
`PolicyViolation` events that Kyverno emits in Audit mode. The mutating policy
still applies in Audit mode, so a container whose image runs as root fails to
start. See [Add Restricted defaults to NVCF workloads](#add-restricted-defaults-to-nvcf-workloads).

## Make Helm charts conform

The mutating policy sets missing defaults, but function owners should set
these fields on every Pod template in their charts, so the chart behaves the
same on clusters without the policy:

```yaml
spec:
  securityContext:
    runAsNonRoot: true
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: my-container
      securityContext:
        allowPrivilegeEscalation: false
        capabilities:
          drop: ["ALL"]
```

The image must run as a non-root user. Use only the volume types the
Restricted profile allows. If the cluster also uses the ReVal `Default`
validation policy, set `readOnlyRootFilesystem: true` on every container.
See the
[Restricted controls](https://kubernetes.io/docs/concepts/security/pod-security-standards/#restricted)
for the full list, and
[Helm function security constraints](../../overview/helm-functions.md#3-security-constraints)
for the NVCF rules.

## Related

- [Network Configuration](./configuration.md#network-configuration): NetworkPolicies that NVCA creates in workload namespaces.
- [Multi-Tenancy](../../overview/multi-tenancy.md): isolation options at each layer.
- [Kyverno documentation](https://kyverno.io/docs/introduction/)
