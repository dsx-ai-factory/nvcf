#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Exercise either supported upgrade to 1.1.1 on an isolated, single k3d cluster.
# Only the fixture setup mutates the cluster. Never apply the target release.
set -euo pipefail
umask 077
: "${PREFLIGHT_SOURCE_DIR:?extracted source bundle with local overrides}"
: "${PREFLIGHT_SOURCE_ENV:?name of source environment}"
: "${PREFLIGHT_RELEASE_DIR:?extracted target bundle}"
: "${PREFLIGHT_RULES:?target rules file}"
: "${NVCF_E2E:?set NVCF_E2E=1 to create a disposable cluster}"
[[ $NVCF_E2E == 1 && $PREFLIGHT_SOURCE_ENV =~ ^[a-zA-Z0-9_-]+$ ]] || exit 1
for tool in k3d docker kubectl helm helmfile jq yq go make rsync; do
    command -v "$tool" >/dev/null
done
cli=$(cd "$(dirname "$0")/../.." && pwd)
repo=$(cd "$cli/../../.." && pwd)
docker_config=${DOCKER_CONFIG_FILE:-$HOME/.docker/config.json}
test -s "$docker_config"
source_version=$(jq -er .version "$PREFLIGHT_SOURCE_DIR/manifest.json")
case "$source_version" in
    1.0.4|1.1.0) ;;
    *) echo "Unsupported source $source_version" >&2; exit 1 ;;
esac
test "$(yq -r '.sources[0].umbrella' "$PREFLIGHT_RULES")" = "$source_version"
test "$(jq -r .version "$PREFLIGHT_RELEASE_DIR/manifest.json")" = "1.1.1"
test "$(yq -r .target "$PREFLIGHT_RULES")" = "1.1.1"
if [[ -t 0 ]]; then
    echo "Pipe one administrator password to the test on standard input." >&2
    exit 1
fi
unset password
password=
IFS= read -r password || [[ -n $password ]]
[[ -n $password ]] || exit 1
run=$(mktemp -d "${TMPDIR:-/tmp}/preflight.XXXXXXXX")
cluster="pf-$(basename "$run" | cut -d. -f2 | tr '[:upper:]' '[:lower:]')"
export KUBECONFIG="$run/kubeconfig" HELMFILE_ENV="$cluster" CLUSTER_NAME="$cluster-gpu"
export CONTROL_KUBECONFIG="$KUBECONFIG" COMPUTE_KUBECONFIG="$KUBECONFIG"
export NVCF_BIN="$run/nvcf-cli" BACKUP_DIR="$run/backups"
export HELM_CACHE_HOME="$run/helm/cache" HELM_CONFIG_HOME="$run/helm/config" HELM_DATA_HOME="$run/helm/data"
export HELM_PLUGINS="${HELM_PLUGINS:?set HELM_PLUGINS to the installed helm-diff plugin directory}"
printf 'Cluster %s, private artifacts %s\n' "$cluster" "$run"
exec 3>&1 >"$run/setup.log" 2>&1
trap 'echo "Setup failed on line $LINENO. Inspect the private log in $run." >&3' ERR

for release in "$PREFLIGHT_SOURCE_DIR" "$PREFLIGHT_RELEASE_DIR"; do
    version=$(jq -r .version "$release/manifest.json")
    rsync -a --exclude=out/ --exclude=registration/ --exclude='.helmfile*' \
        "$release/" "$run/$version/"
done
export PREFLIGHT_RELEASE_DIR="$run/1.1.1"
export OLD_CONTROL_STACK="$run/$source_version/deploy/stacks/self-managed"
compute="$run/$source_version/deploy/stacks/nvcf-compute-plane"
# The source Makefile copies registration values into its output directory.
export REGISTRATION_VALUES_DIR="$run/registrations"
mkdir "$REGISTRATION_VALUES_DIR"
for stack in "$OLD_CONTROL_STACK" "$compute"; do
    install -m 600 "$stack/environments/$PREFLIGHT_SOURCE_ENV.yaml" "$stack/environments/$cluster.yaml"
done
install -m 600 "$OLD_CONTROL_STACK/secrets/$PREFLIGHT_SOURCE_ENV-secrets.yaml" \
    "$OLD_CONTROL_STACK/secrets/$cluster-secrets.yaml"

echo "Building CLI and cluster tools" >&3
go -C "$cli" build -o "$NVCF_BIN" .
go -C "$cli" test -tags=e2e -c -o "$run/preflight.test" ./test/e2e
tools="$run/cluster"
rsync -a --exclude=secrets/ --exclude=bin/ "$repo/tools/ncp-local-cluster/" "$tools/"
install -Dm600 "$docker_config" "$tools/secrets/docker-config.json"
http=${PREFLIGHT_HTTP_PORT:-38080}
https=${PREFLIGHT_HTTPS_PORT:-38443}
grpc=${PREFLIGHT_GRPC_PORT:-40081}
for port in "$http" "$https" "$grpc"; do
    [[ $port =~ ^[0-9]+$ ]] && ((port > 1023 && port < 65536)) || exit 1
done
sed -e "s/name: ncp-local$/name: $cluster/" \
    -e "s/port: 8080:80 /port: 127.0.0.1:$http:80 /" \
    -e "s/port: 8443:443 /port: 127.0.0.1:$https:443 /" \
    -e "s/port: 10081:10081 /port: 127.0.0.1:$grpc:10081 /" \
    "$tools/k3d-config.yaml" > "$tools/fixture.yaml"
test "$(grep -c 'port: 127.0.0.1:' "$tools/fixture.yaml")" = 3
cluster_make() {
    make -C "$tools" CLUSTER_NAME="$cluster" K3D_CONFIG_FILE=fixture.yaml GATEWAY_HTTP_PORT="$http" "$@"
}
echo "Creating $cluster" >&3
cluster_make build
(cd "$tools" && k3d cluster create "$cluster" --config fixture.yaml \
    --kubeconfig-update-default=false --kubeconfig-switch-context=false)
k3d kubeconfig get "$cluster" > "$KUBECONFIG"
context="k3d-$cluster"
test "$(kubectl config current-context)" = "$context"

# Import host-cached images when nodes cannot reach a public registry.
if [[ -n ${PREFLIGHT_PRELOAD_FILE:-} ]]; then
    while IFS= read -r ref; do
        [[ -n $ref ]] || continue
        docker save --platform linux/amd64 "$ref" -o "$run/image.tar"
        while read -r node; do
            docker exec -i "$node" ctr -n k8s.io images import --platform linux/amd64 - < "$run/image.tar"
        done < <(docker ps --filter "label=k3d.cluster=$cluster" \
            --format '{{.Names}} {{.Label "k3d.role"}}' | awk '$2 == "agent" || $2 == "server" {print $1}')
    done < "$PREFLIGHT_PRELOAD_FILE"
fi
cluster_make deploy-csi-smb wait-for-csi-smb deploy-fake-gpu-operator wait-for-fake-gpu-operator \
    setup-gateway-api check-gateway-api validate-gateway

echo "Installing source control plane" >&3
for ns in cassandra-system nats-system nvcf api-keys ess sis vault-system nvca-operator nvca-system nvcf-backend; do
    kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f -
    kubectl -n "$ns" create secret generic nvcr-pull-secret --type=kubernetes.io/dockerconfigjson \
        --from-file=".dockerconfigjson=$docker_config"
done
make -C "$OLD_CONTROL_STACK" install KUBECONFIG_FILE="$KUBECONFIG"
echo "Registering and installing source compute plane" >&3
config="$run/cli.yaml"
sed -e "s/:8080/:$http/g" -e "s/:10081/:$grpc/g" \
    "$repo/tests/bdd/fixtures/nvcf-cli-local.yaml" > "$config"
"$NVCF_BIN" --config "$config" self-hosted --control-plane-stack "$OLD_CONTROL_STACK" \
    --env "$cluster" control-plane profile export --cluster-name "$CLUSTER_NAME"
"$NVCF_BIN" --config "$config" init
make -C "$compute" register-cluster CONTROL_PLANE_PROFILE="$OLD_CONTROL_STACK/out/control-plane-profile.yaml" \
    COMPUTE_KUBE_CONTEXT="$context" NVCF_CLI="$NVCF_BIN" NVCF_CLI_CONFIG="$config"
make -C "$compute" install COMPUTE_KUBE_CONTEXT="$context" KUBECONFIG_FILE="$KUBECONFIG"

echo "Preparing target stacks" >&3
target="$PREFLIGHT_RELEASE_DIR/deploy/stacks"
env_file="environments/$cluster.yaml"
if [[ $source_version == 1.0.4 ]]; then
    yq '.highAvailability.mode = "preferred"' "$OLD_CONTROL_STACK/$env_file" > "$target/self-managed/$env_file"
else
    cp "$OLD_CONTROL_STACK/$env_file" "$target/self-managed/$env_file"
fi
cp "$OLD_CONTROL_STACK/secrets/$cluster-secrets.yaml" "$target/self-managed/secrets/"
cp "$compute/environments/$cluster.yaml" "$target/nvcf-compute-plane/environments/"
kubectl -n nvca-operator wait --for=jsonpath='{.status.agentStatus}'=healthy \
    nvcfbackends --all --timeout=300s

echo "Running prepare" >&3
printf '%s\n' "$password" | "$NVCF_BIN" self-hosted upgrade preflight \
    --release-dir "$PREFLIGHT_RELEASE_DIR" --rules "$PREFLIGHT_RULES" \
    --cassandra-password-stdin --non-interactive --report "$run/prepare.json"
mkdir "$BACKUP_DIR"
jq -er '.results[] | select(.id=="migration-ledger-clean" and .status=="satisfied") |
    .observations[]' "$run/prepare.json" > "$BACKUP_DIR/schema-migrations-ledger.txt"

echo "Backing up the source installation" >&3
tag=$(yq -r .backup.cassandra_snapshot_tag "$PREFLIGHT_RULES")
members=$(kubectl -n cassandra-system get statefulset cassandra -o jsonpath='{.spec.replicas}')
for ((i=0; i<members; i++)); do
    kubectl -n cassandra-system exec "cassandra-$i" -c cassandra -- nodetool flush
    kubectl -n cassandra-system exec "cassandra-$i" -c cassandra -- nodetool snapshot -t "$tag"
done
vault() { kubectl -n vault-system "$@"; }
active=
for pod in $(vault get pods -l app.kubernetes.io/name=openbao,component=server -o name); do
    if vault exec "$pod" -c openbao -- env BAO_ADDR=http://127.0.0.1:8200 bao status -format=json |
        jq -e '.is_self == true' >/dev/null; then
        active=$pod
        break
    fi
done
test -n "$active"
vault get secret openbao-server-root-token -o jsonpath='{.data.root_token}' | base64 -d |
    vault exec -i "$active" -c openbao -- sh -ec '
        umask 077
        BAO_TOKEN=$(cat)
        export BAO_TOKEN BAO_ADDR=http://127.0.0.1:8200
        dir=$(mktemp -d)
        trap '\''rm -f "$dir/raft.snap"; rmdir "$dir"'\'' EXIT
        bao operator raft snapshot save "$dir/raft.snap" >/dev/null
        cat "$dir/raft.snap"' > "$BACKUP_DIR/openbao-$tag.snap"
if [[ $source_version == 1.0.4 ]]; then
  for secret in openbao-server-unseal openbao-server-root-token; do
      vault get secret "$secret" -o yaml > "$BACKUP_DIR/$secret.yaml"
  done
fi

# The fixture has no callers. Wait for NATS to drain without deleting messages.
echo "Waiting for empty memory streams" >&3
drained() {
    local pod
    for pod in $(kubectl -n nats-system get pods -o name | grep -E '^pod/nats-[0-9]+$'); do
        kubectl get --raw "/api/v1/namespaces/nats-system/pods/${pod#pod/}:8222/proxy/jsz?accounts=true&streams=true&config=true" |
            jq -e '[.account_details[].stream_detail[]? | select(.config.storage=="memory")] |
                length > 0 and all(.state.messages == 0)' >/dev/null || return 1
    done
    [[ -n $pod ]]
}
for ((attempt=0; attempt<60; attempt++)); do
    if drained; then break; fi
    sleep 5
done
test "$attempt" -lt 60
if [[ $source_version == 1.1.0 ]]; then
    yq -i '.openbao.jwtPluginLifecycle.mode = "bridge"' "$target/self-managed/$env_file"
fi
# The published archive predates indexes. Exercise default selection on a
# private copy after testing the operator's explicit download above.
samples="$repo/docs/overview/samples/scripts"
original="$PREFLIGHT_RELEASE_DIR"
export PREFLIGHT_RELEASE_DIR="$run/indexed"
mkdir "$PREFLIGHT_RELEASE_DIR"
cp "$original/manifest.json" "$PREFLIGHT_RELEASE_DIR/"
ln -s "$original/deploy" "$original/inventories" "$PREFLIGHT_RELEASE_DIR/"
mkdir "$PREFLIGHT_RELEASE_DIR/upgrade-preflight"
cp "$samples/upgrade-preflight-index-1.1.1.yaml" "$PREFLIGHT_RELEASE_DIR/upgrade-preflight.yaml"
for source in 1.0.4 1.1.0; do
    cp "$samples/upgrade-preflight-$source-to-1.1.1.yaml" "$PREFLIGHT_RELEASE_DIR/upgrade-preflight/from-$source.yaml"
done
export PREFLIGHT_EXPECTED_SOURCE="$source_version"
unset PREFLIGHT_RULES
echo "Running window and regression cases" >&3
printf '%s\n' "$password" | "$run/preflight.test" -test.run '^TestUpgradePreflight$' -test.timeout 30m -test.v
echo "Passed both phases on $cluster" >&3
