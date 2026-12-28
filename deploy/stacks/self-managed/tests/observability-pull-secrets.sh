#!/usr/bin/env bash
# Verify that the observability releases do not inherit the control plane's
# global.imagePullSecrets, and take observability.imagePullSecrets instead.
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

# Echo the secret names a release's values carry, sorted and comma-joined.
secret_names() {
  local values_file="$1"
  grep -E '^ *- name: ' "$values_file" | sed -E 's/^ *- name: //' | sort | paste -sd, - || true
}

# The control plane's secret is set, the observability setting is not.
cat >"$work_dir/control-only.yaml" <<'YAML'
global:
  imagePullSecrets:
    - name: control-plane-secret
YAML
write_values "$parent_file" "$work_dir/control-only" --state-values-file "$work_dir/control-only.yaml"
for release in $releases; do
  grep -q 'imagePullSecrets' "$work_dir/control-only/$release.yaml" &&
    fail "$release inherited global.imagePullSecrets"
done

# Both are set: the observability releases take only the observability secret.
cat >"$work_dir/both.yaml" <<'YAML'
global:
  imagePullSecrets:
    - name: control-plane-secret
observability:
  imagePullSecrets:
    - name: monitoring-secret
YAML
write_values "$parent_file" "$work_dir/both" --state-values-file "$work_dir/both.yaml"
for release in $releases; do
  names="$(secret_names "$work_dir/both/$release.yaml")"
  [[ "$names" == "monitoring-secret" ]] ||
    fail "$release pull secrets with both settings: '$names'"
done

echo "observability-pull-secrets: all checks passed"
