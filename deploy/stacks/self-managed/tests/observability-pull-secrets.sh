#!/usr/bin/env bash
# Verify that the observability releases inherit the control plane's
# global.imagePullSecrets only while observability.imagePullSecrets is unset,
# take observability.imagePullSecrets once it is set, even when empty, and
# that each release lands in its own namespace.
set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT

# Print a test-specific error and exit.
fail() {
  echo "observability-pull-secrets: $*" >&2
  exit 1
}

command -v helmfile >/dev/null 2>&1 || fail "helmfile is required"
command -v yq >/dev/null 2>&1 || fail "yq is required"
command -v helm >/dev/null 2>&1 || fail "helm is required"
command -v jq >/dev/null 2>&1 || fail "jq is required"

parent_file="$stack_dir/helmfile.d/00-observability-infrastructure.yaml.gotmpl"
releases="opentelemetry-operator otel-collector victoria-metrics"

# Write the values of every release in a helmfile to <out_dir>/<release>.yaml.
write_values() {
  local helmfile_file="$1" out_dir="$2"
  shift 2
  mkdir -p "$out_dir"
  HELMFILE_ENV=base HELMFILE_CACHE_HOME="$work_dir/helmfile-cache" helmfile \
    --file "$helmfile_file" --environment default "$@" \
    write-values --output-file-template "$out_dir/{{.Release.Name}}.yaml" \
    >"$work_dir/write-values.log" 2>&1 ||
    { cat "$work_dir/write-values.log" >&2; fail "could not render $helmfile_file"; }
  for release in $releases; do
    test -f "$out_dir/$release.yaml" ||
      fail "$release was not rendered from $helmfile_file"
  done
}

# Where each release carries its pull secrets, as a yq path.
secret_path() {
  case "$1" in
    opentelemetry-operator | otel-collector) echo ".imagePullSecrets" ;;
    victoria-metrics) echo ".global.imagePullSecrets" ;;
    *) fail "no pull secret path for $1" ;;
  esac
}

# Echo the secret names a release carries at its exact path, comma-joined.
secret_names() {
  local out_dir="$1" release="$2"
  yq -r "$(secret_path "$release") // [] | map(.name) | join(\",\")" "$out_dir/$release.yaml"
}

# Assert every observability release carries exactly the expected secrets, and
# none carries imagePullSecrets anywhere else in its values.
expect_secrets() {
  local label="$1" out_dir="$2" expected="$3" names count
  for release in $releases; do
    names="$(secret_names "$out_dir" "$release")"
    [[ "$names" == "$expected" ]] ||
      fail "$label: $release carries '$names', want '$expected'"
    count="$(grep -c 'imagePullSecrets' "$out_dir/$release.yaml" || true)"
    if [[ -z "$expected" ]]; then
      [[ "$count" == 0 ]] || fail "$label: $release renders imagePullSecrets"
    else
      [[ "$count" == 1 ]] || fail "$label: $release has $count imagePullSecrets keys"
    fi
  done
}

# Echo a release's namespace.
release_namespace() {
  local state_file="$1" release="$2"
  HELMFILE_ENV=base HELMFILE_CACHE_HOME="$work_dir/helmfile-cache" helmfile \
    --file "$parent_file" --environment default --state-values-file "$state_file" \
    list --output json 2>"$work_dir/list.log" |
    jq -r --arg r "$release" '.[] | select(.name == $r) | .namespace'
}

# Render a state-values document and check the pull secrets it produces.
run_case() {
  local label="$1" expected="$2"
  cat >"$work_dir/$label.yaml"
  write_values "$parent_file" "$work_dir/$label" --state-values-file "$work_dir/$label.yaml"
  expect_secrets "$label" "$work_dir/$label" "$expected"
}

# Public images, no secrets anywhere.
run_case public "" <<'YAML'
observability:
  profile: control
YAML

# Only the control plane's secret and no observability setting: inherited, as
# in releases that predate observability.imagePullSecrets.
run_case control-only "control-plane-secret" <<'YAML'
global:
  imagePullSecrets:
    - name: control-plane-secret
YAML

# Only the observability secret.
run_case observability-only "monitoring-secret" <<'YAML'
observability:
  imagePullSecrets:
    - name: monitoring-secret
YAML

# Both set to different secrets: only the observability one reaches the releases.
run_case both "monitoring-secret" <<'YAML'
global:
  imagePullSecrets:
    - name: control-plane-secret
observability:
  imagePullSecrets:
    - name: monitoring-secret
YAML

# An empty observability list wins over a global secret.
run_case empty-observability "" <<'YAML'
global:
  imagePullSecrets:
    - name: control-plane-secret
observability:
  imagePullSecrets: []
YAML

# An explicit null also replaces the inherited list.
run_case null-observability "" <<'YAML'
global:
  imagePullSecrets:
    - name: control-plane-secret
observability:
  imagePullSecrets: null
YAML

# Several observability secrets keep their order.
run_case multiple "first-secret,second-secret" <<'YAML'
global:
  imagePullSecrets:
    - name: control-plane-secret
observability:
  imagePullSecrets:
    - name: first-secret
    - name: second-secret
YAML

# Every profile that installs releases applies the same rule.
for profile in control compute all; do
  run_case "profile-$profile" "monitoring-secret" <<YAML
global:
  imagePullSecrets:
    - name: control-plane-secret
observability:
  profile: $profile
  imagePullSecrets:
    - name: monitoring-secret
YAML
done

# The disabled profile installs no observability release.
cat >"$work_dir/disabled.yaml" <<'YAML'
global:
  imagePullSecrets:
    - name: control-plane-secret
observability:
  profile: disabled
YAML
disabled_rc=0
disabled_out="$(HELMFILE_ENV=base HELMFILE_CACHE_HOME="$work_dir/helmfile-cache" helmfile \
  --file "$parent_file" --environment default --state-values-file "$work_dir/disabled.yaml" \
  list --output json 2>&1)" || disabled_rc=$?
# Helmfile exits non-zero with this message when no release is selected. Any
# other failure, or a rendered release, is a defect.
[[ "$disabled_rc" != 0 && "$disabled_out" == *"no releases found"* ]] ||
  fail "disabled profile did not select zero releases (exit $disabled_rc): $disabled_out"

# Namespace overrides: each release keeps its own namespace and the same secrets.
cat >"$work_dir/namespaces.yaml" <<'YAML'
global:
  imagePullSecrets:
    - name: control-plane-secret
observability:
  namespace: obs
  imagePullSecrets:
    - name: monitoring-secret
opentelemetryOperator:
  namespace: ns-operator
collector:
  namespace: ns-collector
victoriaMetrics:
  namespace: ns-vm
YAML
write_values "$parent_file" "$work_dir/namespaces" --state-values-file "$work_dir/namespaces.yaml"
expect_secrets namespaces "$work_dir/namespaces" "monitoring-secret"
[[ "$(release_namespace "$work_dir/namespaces.yaml" opentelemetry-operator)" == ns-operator ]] ||
  fail "opentelemetry-operator namespace override not applied"
[[ "$(release_namespace "$work_dir/namespaces.yaml" otel-collector)" == ns-collector ]] ||
  fail "otel-collector namespace override not applied"
[[ "$(release_namespace "$work_dir/namespaces.yaml" victoria-metrics)" == ns-vm ]] ||
  fail "victoria-metrics namespace override not applied"

# Without overrides all three share observability.namespace.
for release in $releases; do
  [[ "$(release_namespace "$work_dir/both.yaml" "$release")" == monitoring ]] ||
    fail "$release is not in the default monitoring namespace"
done

# The standalone observability stack still reads its own global.imagePullSecrets.
cat >"$work_dir/standalone.yaml" <<'YAML'
observability:
  profile: control
global:
  imagePullSecrets:
    - name: standalone-secret
YAML
write_values "$stack_dir/../observability/helmfile.d/01-observability.yaml.gotmpl" \
  "$work_dir/standalone" --state-values-file "$work_dir/standalone.yaml"
expect_secrets standalone "$work_dir/standalone" "standalone-secret"

# The rendered collector chart puts the secret on both ServiceAccounts: the
# collector and the Target Allocator.
render_service_accounts() {
  helm template collector "$stack_dir/../observability/charts/nvcf-otel-collector" \
    --namespace ns-collector -f "$1/otel-collector.yaml" 2>"$work_dir/helm.log" |
    yq -r 'select(.kind == "ServiceAccount") | .metadata.name + "=" + ((.imagePullSecrets // []) | map(.name) | join(","))' ||
    { cat "$work_dir/helm.log" >&2; fail "could not render the collector chart"; }
}
sa_with="$(render_service_accounts "$work_dir/both")"
[[ "$(grep -c '=monitoring-secret$' <<<"$sa_with")" == 2 ]] ||
  fail "collector and Target Allocator ServiceAccounts do not both carry monitoring-secret: $sa_with"
sa_without="$(render_service_accounts "$work_dir/empty-observability")"
[[ "$(grep -c '=$' <<<"$sa_without")" == 2 ]] ||
  fail "ServiceAccounts carry a pull secret without observability.imagePullSecrets: $sa_without"

# Unrelated global settings still reach the observability stack: its
# validation of global.helm.sources.url rejects a non-https URL.
cat >"$work_dir/global-kept.yaml" <<'YAML'
global:
  helm:
    sources:
      url: http://example.invalid/charts
  imagePullSecrets:
    - name: control-plane-secret
YAML
if HELMFILE_ENV=base HELMFILE_CACHE_HOME="$work_dir/helmfile-cache" helmfile \
  --file "$parent_file" --environment default --state-values-file "$work_dir/global-kept.yaml" \
  list >"$work_dir/global-kept.log" 2>&1; then
  fail "global.helm.sources.url was not forwarded to the observability stack"
fi
grep -q 'global.helm.sources.url must use https' "$work_dir/global-kept.log" ||
  { cat "$work_dir/global-kept.log" >&2; fail "unexpected failure for the unrelated global setting"; }

echo "observability-pull-secrets: all checks passed"
