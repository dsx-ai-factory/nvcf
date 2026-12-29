#!/usr/bin/env bash
set -euo pipefail

stack_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo_dir="$(cd "$stack_dir/../../.." && pwd)"
golden_file="$stack_dir/tests/golden/profile-matrix.txt"
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT

update_golden=false
case "${1:-}" in
  "") ;;
  --update-golden) update_golden=true ;;
  *)
    echo "usage: $0 [--update-golden]" >&2
    exit 2
    ;;
esac

fail() {
  echo "profile-defaults: $*" >&2
  exit 1
}

for command in helm helmfile yq; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done

helmfile_args=(
  --file "$stack_dir/helmfile.d/01-observability.yaml.gotmpl"
  --environment default
  --allow-no-matching-release
)

profile_release_json() {
  local profile="$1"
  shift
  local output_file="$work_dir/list-$profile.json"
  local log_file="$work_dir/list-$profile.log"

  if ! HELMFILE_ENV=local helmfile \
    "${helmfile_args[@]}" \
    --state-values-set "observability.profile=$profile" \
    "$@" \
    list --output json --skip-charts >"$output_file" 2>"$log_file"; then
    cat "$log_file" >&2
    fail "helmfile list failed for $profile"
  fi
  cat "$output_file"
}

profile_build() {
  local profile="$1"
  shift

  HELMFILE_ENV=local helmfile \
    "${helmfile_args[@]}" \
    --state-values-set "observability.profile=$profile" \
    "$@" \
    build
}

profile_releases_csv() {
  local profile="$1"
  shift

  profile_release_json "$profile" "$@" |
    yq -p=json -o=yaml -r '.[].name' |
    sort |
    paste -sd, -
}

# render_monitors renders default monitor manifests for an observability profile.
render_monitors() {
  local profile="$1"
  local output_name="$2"
  shift 2
  local output_dir="$work_dir/$output_name"

  mkdir -p "$output_dir"
  HELMFILE_ENV=local helmfile \
    "${helmfile_args[@]}" \
    --state-values-set "observability.profile=$profile" \
    "$@" \
    --selector name=default-monitors \
    template --output-dir "$output_dir" >/dev/null
}

monitor_targets_csv() {
  local output_dir="$1"
  local file

  {
    while IFS= read -r file; do
      yq -N -r \
        'select(.kind == "ServiceMonitor" or .kind == "PodMonitor") | .kind + "/" + .metadata.name' \
        "$file"
    done < <(find "$output_dir" -type f -name '*.yaml' -print | sort)
  } | sort | paste -sd, -
}

write_release_values() {
  local profile="$1"
  local release="$2"
  local output_file="$3"
  shift 3

  HELMFILE_ENV=local HELMFILE_CACHE_HOME="$work_dir/helmfile-cache" helmfile \
    "${helmfile_args[@]}" \
    --state-values-set "observability.profile=$profile" \
    "$@" \
    --selector "name=$release" \
    write-values --output-file-template "$output_file" >/dev/null
}

release_needs_csv() {
  local profile="$1"
  local release="$2"
  shift 2
  local output_file="$work_dir/needs-$profile-$release.yaml"
  local log_file="$work_dir/needs-$profile-$release.log"

  if ! HELMFILE_ENV=local helmfile \
    "${helmfile_args[@]}" \
    --state-values-set "observability.profile=$profile" \
    "$@" \
    --selector "name=$release" \
    --chart "$stack_dir/charts/nvcf-otel-collector" \
    build >"$output_file" 2>"$log_file"; then
    cat "$log_file" >&2
    fail "helmfile build failed for $profile $release"
  fi
  yq -r '.releases[]? | select(.name == "'"$release"'") | .needs[]?' \
    "$output_file" |
    sort -u |
    paste -sd, -
}

# assert_equal fails the test when actual and expected values differ.
assert_equal() {
  local actual="$1"
  local expected="$2"
  local description="$3"

  [[ "$actual" == "$expected" ]] ||
    fail "$description: expected '$expected', got '$actual'"
}

# assert_yaml_value verifies that a yq expression resolves to the expected value.
assert_yaml_value() {
  local file="$1"
  local expression="$2"
  local expected="$3"
  local description="$4"
  local actual

  actual="$(yq -r "$expression" "$file")"
  assert_equal "$actual" "$expected" "$description"
}

assert_release_chart() {
  local releases_file="$1"
  local release="$2"
  local expected_chart="$3"
  local expected_version="$4"
  local actual

  actual="$(NVCF_RELEASE_NAME="$release" yq -p=json -r \
    '.[] | select(.name == strenv(NVCF_RELEASE_NAME)) | .chart + "|" + .version' \
    "$releases_file")"
  assert_equal "$actual" "$expected_chart|$expected_version" \
    "$release upstream chart"
}

assert_repository_source() {
  local state_file="$1"
  local repository="$2"
  local expected_url="$3"
  local expected_oci="$4"
  local actual

  actual="$(NVCF_REPOSITORY_NAME="$repository" yq -r \
    '.repositories[] | select(.name == strenv(NVCF_REPOSITORY_NAME)) | .url + "|" + ((.oci // false) | tostring)' \
    "$state_file")"
  assert_equal "$actual" "$expected_url|$expected_oci" \
    "$repository chart repository"
}

assert_release_needs() {
  local case_name="$1"
  local profile="$2"
  local release="$3"
  local expected="$4"
  shift 4

  if [[ "$expected" == "absent" ]]; then
    return
  fi
  if [[ "$expected" == "none" ]]; then
    expected=""
  fi

  local actual
  actual="$(release_needs_csv "$profile" "$release" "$@")"
  assert_equal "$actual" "$expected" "$case_name $release dependencies"
}

generate_profile_matrix() {
  local output_file="$1"
  local profile releases monitors

  {
    echo "# Generated by \`make generate-test-golden\`. Review changes before committing."
    echo '# profile|sorted release names|sorted rendered monitor resources'
    for profile in disabled control compute all; do
      releases="$(profile_releases_csv "$profile")"
      monitors=""
      if [[ "$profile" != "disabled" ]]; then
        render_monitors "$profile" "matrix-$profile"
        monitors="$(monitor_targets_csv "$work_dir/matrix-$profile")"
      fi
      printf '%s|%s|%s\n' "$profile" "$releases" "$monitors"
    done
  } >"$output_file"
}

actual_matrix="$work_dir/profile-matrix.txt"
generate_profile_matrix "$actual_matrix"

if [[ "$update_golden" == "true" ]]; then
  mkdir -p "$(dirname "$golden_file")"
  cp "$actual_matrix" "$golden_file"
  echo "profile-defaults: updated $golden_file"
  exit 0
fi

[[ -f "$golden_file" ]] || fail "missing golden fixture: $golden_file"
if ! diff -u "$golden_file" "$actual_matrix"; then
  fail "profile release or monitor matrix differs from the golden fixture"
fi

fixture_profiles="$(awk -F'|' '!/^#/ {print $1}' "$golden_file" | paste -sd, -)"
assert_equal "$fixture_profiles" "disabled,control,compute,all" \
  "golden profile rows"

upstream_releases="$work_dir/upstream-releases.json"
profile_release_json all >"$upstream_releases"
assert_release_chart "$upstream_releases" prometheus-operator-crds \
  prometheus-community/prometheus-operator-crds 31.0.1
assert_release_chart "$upstream_releases" opentelemetry-operator \
  open-telemetry/opentelemetry-operator 0.122.0
assert_release_chart "$upstream_releases" victoria-metrics \
  victoria-metrics/victoria-metrics-single 0.45.0

upstream_state="$work_dir/upstream-state.yaml"
profile_build all --chart "$stack_dir/charts/nvcf-otel-collector" \
  >"$upstream_state"
assert_repository_source "$upstream_state" open-telemetry \
  https://open-telemetry.github.io/opentelemetry-helm-charts false
assert_repository_source "$upstream_state" prometheus-community \
  https://prometheus-community.github.io/helm-charts false
assert_repository_source "$upstream_state" victoria-metrics \
  https://victoriametrics.github.io/helm-charts false

mirror_state="$work_dir/mirror-state.yaml"
profile_build all \
  --state-values-set-string=opentelemetryOperator.chartRepository.url=nvcr.io/example/observability \
  --state-values-set=opentelemetryOperator.chartRepository.oci=true \
  --state-values-set-string=prometheusOperatorCrds.chartRepository.url=nvcr.io/example/observability \
  --state-values-set=prometheusOperatorCrds.chartRepository.oci=true \
  --state-values-set-string=victoriaMetrics.chartRepository.url=nvcr.io/example/observability \
  --state-values-set=victoriaMetrics.chartRepository.oci=true \
  --chart "$stack_dir/charts/nvcf-otel-collector" \
  >"$mirror_state"
assert_repository_source "$mirror_state" open-telemetry \
  nvcr.io/example/observability true
assert_repository_source "$mirror_state" prometheus-community \
  nvcr.io/example/observability true
assert_repository_source "$mirror_state" victoria-metrics \
  nvcr.io/example/observability true

service_monitor_template_count="$(
  find "$stack_dir/charts/nvcf-default-monitors/templates" \
    -maxdepth 1 -type f -name '*servicemonitor*.yaml' |
    wc -l |
    tr -d ' '
)"
assert_equal "$service_monitor_template_count" "1" \
  "default monitors chart ServiceMonitor template count"

pod_monitor_template_count="$(
  find "$stack_dir/charts/nvcf-default-monitors/templates" \
    -maxdepth 1 -type f -name '*podmonitor*.yaml' |
    wc -l |
    tr -d ' '
)"
assert_equal "$pod_monitor_template_count" "1" \
  "default monitors chart PodMonitor template count"

# Assert profile-derived release values with write-values. The disabled profile
# is covered by the empty release set in the golden matrix.
for profile in control compute all; do
  collector_values="$work_dir/$profile-collector-values.yaml"
  monitor_values="$work_dir/$profile-monitor-values.yaml"
  write_release_values "$profile" otel-collector "$collector_values"
  write_release_values "$profile" default-monitors "$monitor_values"

  assert_yaml_value "$collector_values" '.targetAllocator.enabled' true \
    "$profile targetAllocator.enabled"
  assert_yaml_value "$collector_values" '.targetAllocatorRbac.create' true \
    "$profile targetAllocatorRbac.create"
  assert_yaml_value "$collector_values" '.replicas' 1 \
    "$profile collector replicas default"
  assert_yaml_value "$collector_values" \
    '.config.exporters.prometheusremotewrite.endpoint' \
    'http://vmsingle.monitoring.svc.cluster.local:8428/api/v1/write' \
    "$profile bundled remote-write endpoint"

  case "$profile" in
    control)
      expected_control=true
      expected_compute=false
      ;;
    compute)
      expected_control=false
      expected_compute=true
      ;;
    all)
      expected_control=true
      expected_compute=true
      ;;
  esac
  assert_yaml_value "$monitor_values" '.controlPlane.enabled' \
    "$expected_control" "$profile control monitor group"
  assert_yaml_value "$monitor_values" '.computePlane.enabled' \
    "$expected_compute" "$profile compute monitor group"
done

# Each row exercises a valid install, existing, or disabled ownership shape.
# Dependency expectations are sorted namespace/release pairs. "absent" means
# the release is not owned by this stack, and "none" means it has no needs.
mode_cases=(
  'default-install|control|default-monitors,opentelemetry-operator,otel-collector,prometheus-operator-crds,victoria-metrics|monitoring/opentelemetry-operator,monitoring/prometheus-operator-crds,monitoring/victoria-metrics|monitoring/prometheus-operator-crds|monitoring/prometheus-operator-crds|-|true|true'
  'crds-existing|control|default-monitors,opentelemetry-operator,otel-collector,victoria-metrics|monitoring/opentelemetry-operator,monitoring/victoria-metrics|none|none|--state-values-set=observability.components.prometheusOperatorCrds.mode=existing|true|true'
  'operator-existing|control|default-monitors,otel-collector,prometheus-operator-crds,victoria-metrics|monitoring/prometheus-operator-crds,monitoring/victoria-metrics|absent|monitoring/prometheus-operator-crds|--state-values-set=observability.components.otelOperator.mode=existing|true|true'
  'collector-existing|control|default-monitors,opentelemetry-operator,prometheus-operator-crds,victoria-metrics|absent|monitoring/prometheus-operator-crds|monitoring/prometheus-operator-crds|--state-values-set=observability.components.collector.mode=existing --state-values-set=observability.components.targetAllocator.mode=existing --state-values-set=observability.components.discoveryRbac.mode=existing|absent|absent'
  'collector-disabled|control|default-monitors,opentelemetry-operator,prometheus-operator-crds,victoria-metrics|absent|monitoring/prometheus-operator-crds|monitoring/prometheus-operator-crds|--state-values-set=observability.components.collector.mode=disabled --state-values-set=observability.components.targetAllocator.mode=disabled --state-values-set=observability.components.discoveryRbac.mode=disabled|absent|absent'
  'target-and-rbac-disabled|control|default-monitors,opentelemetry-operator,otel-collector,prometheus-operator-crds,victoria-metrics|monitoring/opentelemetry-operator,monitoring/prometheus-operator-crds,monitoring/victoria-metrics|monitoring/prometheus-operator-crds|monitoring/prometheus-operator-crds|--state-values-set=observability.components.targetAllocator.mode=disabled --state-values-set=observability.components.discoveryRbac.mode=disabled|false|false'
  'rbac-existing|control|default-monitors,opentelemetry-operator,otel-collector,prometheus-operator-crds,victoria-metrics|monitoring/opentelemetry-operator,monitoring/prometheus-operator-crds,monitoring/victoria-metrics|monitoring/prometheus-operator-crds|monitoring/prometheus-operator-crds|--state-values-set=observability.components.discoveryRbac.mode=existing|true|false'
  'backend-existing|control|default-monitors,opentelemetry-operator,otel-collector,prometheus-operator-crds|monitoring/opentelemetry-operator,monitoring/prometheus-operator-crds|monitoring/prometheus-operator-crds|monitoring/prometheus-operator-crds|--state-values-set=metricsBackend.mode=existing --state-values-set=metricsBackend.type=external --state-values-set-string=metricsBackend.remoteWriteEndpoint=https://metrics.example.com/write --state-values-set-string=metricsBackend.promqlEndpoint=https://metrics.example.com|true|true'
  'backend-disabled|compute|default-monitors,opentelemetry-operator,prometheus-operator-crds|absent|monitoring/prometheus-operator-crds|monitoring/prometheus-operator-crds|--state-values-set=observability.components.collector.mode=disabled --state-values-set=observability.components.targetAllocator.mode=disabled --state-values-set=observability.components.discoveryRbac.mode=disabled --state-values-set=metricsBackend.mode=disabled|absent|absent'
  'operator-disabled|control|default-monitors,prometheus-operator-crds,victoria-metrics|absent|absent|monitoring/prometheus-operator-crds|--state-values-set=observability.components.otelOperator.mode=disabled --state-values-set=observability.components.collector.mode=disabled --state-values-set=observability.components.targetAllocator.mode=disabled --state-values-set=observability.components.discoveryRbac.mode=disabled|absent|absent'
)

for row in "${mode_cases[@]}"; do
  IFS='|' read -r case_name profile expected_releases collector_needs \
    operator_needs monitor_needs arg_string target_allocator_enabled \
    target_allocator_rbac_create <<<"$row"

  case_args=()
  if [[ "$arg_string" != "-" ]]; then
    read -r -a case_args <<<"$arg_string"
  fi

  actual_releases="$(profile_releases_csv "$profile" "${case_args[@]}")"
  assert_equal "$actual_releases" "$expected_releases" \
    "$case_name release set"
  assert_release_needs "$case_name" "$profile" otel-collector \
    "$collector_needs" "${case_args[@]}"
  assert_release_needs "$case_name" "$profile" opentelemetry-operator \
    "$operator_needs" "${case_args[@]}"
  assert_release_needs "$case_name" "$profile" default-monitors \
    "$monitor_needs" "${case_args[@]}"

  if [[ "$target_allocator_enabled" != "absent" ]]; then
    values_file="$work_dir/$case_name-collector-values.yaml"
    write_release_values "$profile" otel-collector "$values_file" \
      "${case_args[@]}"
    assert_yaml_value "$values_file" '.targetAllocator.enabled' \
      "$target_allocator_enabled" "$case_name targetAllocator.enabled"
    assert_yaml_value "$values_file" '.targetAllocatorRbac.create' \
      "$target_allocator_rbac_create" \
      "$case_name targetAllocatorRbac.create"
  fi
done

# VictoriaMetrics must wait only for CRDs owned by this stack.
assert_release_needs crds-installed control victoria-metrics \
  'monitoring/prometheus-operator-crds'
assert_release_needs crds-existing control victoria-metrics none \
  --state-values-set=observability.components.prometheusOperatorCrds.mode=existing

control_monitors="$(awk -F'|' '$1 == "control" {print $3}' "$golden_file")"
compute_monitors="$(awk -F'|' '$1 == "compute" {print $3}' "$golden_file")"
compute_without_worker="${compute_monitors/,PodMonitor\/nvcf-default-monitors-worker/}"

monitor_override_cases=(
  "control-groups-swapped|control|$compute_monitors|--state-values-set=defaultMonitors.controlPlane.enabled=false --state-values-set=defaultMonitors.computePlane.enabled=true"
  "compute-groups-swapped|compute|$control_monitors|--state-values-set=defaultMonitors.controlPlane.enabled=true --state-values-set=defaultMonitors.computePlane.enabled=false"
  "compute-worker-disabled|compute|$compute_without_worker|--state-values-set=defaultMonitors.computePlane.worker.enabled=false"
)

for row in "${monitor_override_cases[@]}"; do
  IFS='|' read -r case_name profile expected_monitors arg_string <<<"$row"
  read -r -a case_args <<<"$arg_string"
  render_monitors "$profile" "$case_name" "${case_args[@]}"
  actual_monitors="$(monitor_targets_csv "$work_dir/$case_name")"
  assert_equal "$actual_monitors" "$expected_monitors" \
    "$case_name rendered monitors"
done

# Keep the packaged chart defaults aligned with the stack-owned values.
mkdir -p "$work_dir/chart-control" "$work_dir/chart-compute"
helm template default-monitors "$stack_dir/charts/nvcf-default-monitors" \
  --set controlPlane.enabled=true \
  >"$work_dir/chart-control/manifests.yaml"
helm template default-monitors "$stack_dir/charts/nvcf-default-monitors" \
  --set computePlane.enabled=true \
  >"$work_dir/chart-compute/manifests.yaml"
assert_equal "$(monitor_targets_csv "$work_dir/chart-control")" \
  "$control_monitors" "chart control monitor defaults"
assert_equal "$(monitor_targets_csv "$work_dir/chart-compute")" \
  "$compute_monitors" "chart compute monitor defaults"

worker_monitor_manifest="$work_dir/worker-podmonitor.yaml"
yq 'select(.kind == "PodMonitor" and .metadata.name == "nvcf-default-monitors-worker")' \
  "$work_dir/chart-compute/manifests.yaml" >"$worker_monitor_manifest"
assert_yaml_value "$worker_monitor_manifest" \
  '.spec.namespaceSelector.any' true 'worker all-namespaces selector'
assert_yaml_value "$worker_monitor_manifest" \
  '.spec.selector.matchExpressions[0].key' icms-request-id \
  'worker NVCA-managed pod label expression'
assert_yaml_value "$worker_monitor_manifest" \
  '.spec.selector.matchExpressions[0].operator' Exists \
  'worker pod label expression operator'
assert_yaml_value "$worker_monitor_manifest" \
  '.spec.podMetricsEndpoints[0].port' worker-metrics \
  'worker metrics port'
assert_yaml_value "$work_dir/compute-monitor-values.yaml" \
  '.computePlane.worker.port' worker-metrics \
  'compute worker metrics Helmfile value'

# Autoscaler queries require these Pod labels on the scraped worker series.
# PodMonitor converts the hyphens in their names to underscores.
worker_identity_labels='function-id,function-version-id,nca-id'
assert_yaml_value "$worker_monitor_manifest" \
  '.spec.podTargetLabels | sort | join(",")' "$worker_identity_labels" \
  'worker metric identity labels in chart defaults'
for profile in compute all; do
  assert_yaml_value "$work_dir/$profile-monitor-values.yaml" \
    '.computePlane.worker.podTargetLabels | sort | join(",")' \
    "$worker_identity_labels" "$profile worker identity labels in Helmfile values"
done
yq -e 'select(.kind == "PodMonitor" and .metadata.name == "nvcf-default-monitors-dcgm") |
  .spec | has("podTargetLabels") == false' \
  "$work_dir/chart-compute/manifests.yaml" >/dev/null ||
  fail 'worker identity labels must not change DCGM metrics'

# Explicit label overrides, including an empty list, must remain authoritative.
helm template default-monitors "$stack_dir/charts/nvcf-default-monitors" \
  --set computePlane.enabled=true \
  --set 'computePlane.worker.podTargetLabels={function-id}' \
  >"$work_dir/worker-label-override.yaml"
assert_yaml_value "$work_dir/worker-label-override.yaml" \
  'select(.kind == "PodMonitor" and .metadata.name == "nvcf-default-monitors-worker") |
   .spec.podTargetLabels | join(",")' function-id 'worker identity label override'
helm template default-monitors "$stack_dir/charts/nvcf-default-monitors" \
  --set computePlane.enabled=true \
  --set-json 'computePlane.worker.podTargetLabels=[]' \
  >"$work_dir/worker-labels-disabled.yaml"
yq -e 'select(.kind == "PodMonitor" and .metadata.name == "nvcf-default-monitors-worker") |
  .spec | has("podTargetLabels") == false' \
  "$work_dir/worker-labels-disabled.yaml" >/dev/null ||
  fail 'empty worker identity labels must omit podTargetLabels'

# BYOO platform metrics federation selects worker and DCGM series by job name.
# A PodMonitor defaults the job to namespace/name, so the chart sets it with an
# endpoint relabeling. Keep the names aligned with the collector templates.
byoo_templates_dir="$repo_dir/src/compute-plane-services/byoo-otel-collector/internal/otelconfig/source_templates"
find "$work_dir/matrix-compute" -type f -name '*.yaml' -exec cat {} + \
  >"$work_dir/stack-compute-monitors.yaml"
[[ -s "$work_dir/stack-compute-monitors.yaml" ]] ||
  fail 'stack compute monitor manifests were not rendered'
monitor_job_expression='select(.kind == "PodMonitor" and .metadata.name == strenv(NVCF_MONITOR_NAME)) |
  .spec.podMetricsEndpoints[0].relabelings[] | select(.targetLabel == "job") |
  .action + "|" + ((.sourceLabels // []) | join(",")) + "|" + .replacement'
for row in 'worker|nvcf-worker' 'dcgm|nvidia-dcgm-exporter'; do
  IFS='|' read -r monitor expected_job <<<"$row"
  for manifest in "$work_dir/chart-compute/manifests.yaml" \
    "$work_dir/stack-compute-monitors.yaml"; do
    assert_equal \
      "$(NVCF_MONITOR_NAME="nvcf-default-monitors-$monitor" yq -r "$monitor_job_expression" "$manifest")" \
      "replace||$expected_job" "$monitor job relabeling in $(basename "$manifest")"
  done
  for profile in compute all; do
    assert_yaml_value "$work_dir/$profile-monitor-values.yaml" \
      ".computePlane.$monitor.jobName" "$expected_job" \
      "$profile $monitor job name in Helmfile values"
  done
  for template in "$byoo_templates_dir"/src-config-k8s-*.yaml.tmpl; do
    grep -Fq "{job=~\"$expected_job\"," "$template" ||
      fail "$(basename "$template") no longer selects job $expected_job"
  done
done

# An empty job name keeps the PodMonitor default job.
helm template default-monitors "$stack_dir/charts/nvcf-default-monitors" \
  --set computePlane.enabled=true \
  --set-string computePlane.worker.jobName= \
  >"$work_dir/worker-job-default.yaml"
yq -e 'select(.kind == "PodMonitor" and .metadata.name == "nvcf-default-monitors-worker") |
  .spec.podMetricsEndpoints[0] | has("relabelings") == false' \
  "$work_dir/worker-job-default.yaml" >/dev/null ||
  fail 'an empty worker job name must omit the job relabeling'

# The application chart owns its Service labels. Compare them with the shared
# ServiceMonitor selector so an application label change cannot silently break
# discovery.
helm template function-autoscaler "$repo_dir/deploy/helm/function-autoscaler" \
  --namespace nvcf \
  --set functionautoscaler.image.registry=nvcr.io \
  --set functionautoscaler.image.repository=test/nvcf-function-autoscaler \
  >"$work_dir/function-autoscaler-manifests.yaml"
autoscaler_service_name_label="$(
  yq -r \
    'select(.kind == "Service" and .metadata.name == "function-autoscaler") | .metadata.labels."app.kubernetes.io/name"' \
    "$work_dir/function-autoscaler-manifests.yaml"
)"
autoscaler_service_instance_label="$(
  yq -r \
    'select(.kind == "Service" and .metadata.name == "function-autoscaler") | .metadata.labels."app.kubernetes.io/instance"' \
    "$work_dir/function-autoscaler-manifests.yaml"
)"
autoscaler_monitor_name_label="$(
  yq -r \
    'select(.kind == "ServiceMonitor" and .metadata.name == "nvcf-default-monitors-function-autoscaler") | .spec.selector.matchLabels."app.kubernetes.io/name"' \
    "$work_dir/chart-control/manifests.yaml"
)"
autoscaler_monitor_instance_label="$(
  yq -r \
    'select(.kind == "ServiceMonitor" and .metadata.name == "nvcf-default-monitors-function-autoscaler") | .spec.selector.matchLabels."app.kubernetes.io/instance"' \
    "$work_dir/chart-control/manifests.yaml"
)"
for label_value in "$autoscaler_service_name_label" \
  "$autoscaler_service_instance_label" \
  "$autoscaler_monitor_name_label" \
  "$autoscaler_monitor_instance_label"; do
  [[ -n "$label_value" && "$label_value" != "null" ]] ||
    fail 'function autoscaler Service or ServiceMonitor selector labels are missing'
done
assert_equal "$autoscaler_monitor_name_label" \
  "$autoscaler_service_name_label" \
  'function autoscaler ServiceMonitor application name selector'
assert_equal "$autoscaler_monitor_instance_label" \
  "$autoscaler_service_instance_label" \
  'function autoscaler ServiceMonitor application instance selector'

autoscaler_monitor_manifest="$work_dir/function-autoscaler-servicemonitor.yaml"
yq 'select(.kind == "ServiceMonitor" and .metadata.name == "nvcf-default-monitors-function-autoscaler")' \
  "$work_dir/chart-control/manifests.yaml" >"$autoscaler_monitor_manifest"
assert_yaml_value "$autoscaler_monitor_manifest" \
  '.metadata.labels."nvcf.nvidia.com/observability-target"' true \
  'function autoscaler Target Allocator discovery label'
assert_yaml_value "$autoscaler_monitor_manifest" \
  '.spec.namespaceSelector.matchNames | join(",")' nvcf \
  'function autoscaler discovery namespace'
assert_yaml_value "$autoscaler_monitor_manifest" \
  '.spec.endpoints[0].port' metrics 'function autoscaler metrics port'
assert_yaml_value "$autoscaler_monitor_manifest" \
  '.spec.endpoints[0].path' /metrics 'function autoscaler metrics path'
assert_yaml_value "$autoscaler_monitor_manifest" \
  '.spec.endpoints[0].interval' 30s 'function autoscaler scrape interval'

# The collector chart has no image defaults, so render it with the values the
# stack passes.
collector_values="$work_dir/control-collector-values.yaml"
write_release_values control otel-collector "$collector_values"
# A non-default namespace catches a hardcoded one in the Target Allocator Role.
collector_namespace=telemetry
helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" \
  --values "$collector_values" \
  >"$work_dir/collector-manifests.yaml"

# The operator --collector-image default follows collector.image, so the two
# cannot drift. The operator chart renders the collector and Target Allocator
# image arguments only when both repository and tag are set.
operator_values="$work_dir/control-operator-values.yaml"
write_release_values control opentelemetry-operator "$operator_values"
assert_equal \
  "$(yq -r '.manager.collectorImage.repository + ":" + .manager.collectorImage.tag' "$operator_values")" \
  "$(yq -r '.image.registry + "/" + .image.repository + ":" + .image.tag' "$collector_values")" \
  'operator default collector image follows collector.image'
yq -e '(.manager.targetAllocatorImage.repository // "") != "" and (.manager.targetAllocatorImage.tag // "") != ""' \
  "$operator_values" >/dev/null ||
  fail "operator values must set the Target Allocator image repository and tag"
collector_name="$(yq -r '.collectorName' "$stack_dir/charts/nvcf-otel-collector/values.yaml")"
NVCF_TARGET_ALLOCATOR_ROLE="$collector_name-otel" yq -e '
  select(.kind == "ClusterRole" and .metadata.name == strenv(NVCF_TARGET_ALLOCATOR_ROLE)) |
  .rules[] | select(.apiGroups[] == "") | .resources[] | select(. == "secrets")
' "$work_dir/collector-manifests.yaml" >/dev/null ||
  fail "Target Allocator RBAC must allow referenced Secret discovery"
assert_yaml_value "$work_dir/collector-manifests.yaml" \
  'select(.kind == "OpenTelemetryCollector") | .spec.replicas' 1 \
  'collector CR replicas default'

# collector.replicas reaches the OpenTelemetryCollector resource.
replicas_values="$work_dir/collector-replicas-values.yaml"
write_release_values control otel-collector "$replicas_values" \
  --state-values-set collector.replicas=2
assert_yaml_value "$replicas_values" '.replicas' 2 'collector.replicas override'
helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --values "$replicas_values" >"$work_dir/collector-replicas-manifests.yaml"
assert_yaml_value "$work_dir/collector-replicas-manifests.yaml" \
  'select(.kind == "OpenTelemetryCollector") | .spec.replicas' 2 \
  'collector CR replicas override'

# Without a stack-owned collector, collector.replicas is not checked.
assert_equal "$(profile_releases_csv control \
  --state-values-set=observability.components.collector.mode=disabled \
  --state-values-set=observability.components.targetAllocator.mode=disabled \
  --state-values-set=observability.components.discoveryRbac.mode=disabled \
  --state-values-set=collector.replicas=0)" \
  'default-monitors,opentelemetry-operator,prometheus-operator-crds,victoria-metrics' \
  'collector.replicas ignored without a stack-owned collector'

collector_manifests="$work_dir/collector-manifests.yaml"
target_allocator_role="$collector_name-otel"
target_allocator_account="$collector_name-targetallocator"
target_allocator_secrets_role="$collector_name-otel-secrets"
target_allocator_secrets_binding="$target_allocator_secrets_role-targetallocator"

# The default keeps the Secret access earlier releases granted: get, list and
# watch on Secrets through the ClusterRole, and no namespaced Secret Role.
assert_equal "$(NVCF_ROLE="$target_allocator_role" yq -N -r '
  select(.kind == "ClusterRole" and .metadata.name == strenv(NVCF_ROLE)) |
  .metadata.name
' "$collector_manifests")" "$target_allocator_role" \
  "Target Allocator ClusterRole"
assert_equal "$(yq -N -r '
  select(.kind == "ClusterRole") | .rules[] |
  select((.resources // []) | any_c(. == "secrets")) |
  (.apiGroups | join(",")) + ":" + (.resources | join(",")) + ":" +
  (.verbs | join(","))
' "$collector_manifests")" ":secrets:get,list,watch" \
  "default Target Allocator ClusterRole Secret rules"
assert_equal "$(yq -N -r '
  select(.kind == "Role" or .kind == "RoleBinding") | .kind
' "$collector_manifests")" "" \
  "default Target Allocator Secret Role and RoleBinding"
assert_equal "$(yq -r '.targetAllocatorRbac.secretAccess' \
  "$stack_dir/charts/nvcf-otel-collector/values.yaml")" "cluster" \
  "chart default targetAllocatorRbac.secretAccess"

# secretAccess=namespace is the opt-in. The Target Allocator watches Secrets in
# its own namespace by default and the bundled monitors reference none, so
# Secret access comes from a Role in the release namespace, never from the
# ClusterRole.
namespace_manifests="$work_dir/collector-manifests-namespace.yaml"
helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" \
  --values "$collector_values" \
  --set targetAllocatorRbac.secretAccess=namespace \
  >"$namespace_manifests"
assert_equal "$(NVCF_ROLE="$target_allocator_role" yq -N -r '
  select(.kind == "ClusterRole" and .metadata.name == strenv(NVCF_ROLE)) |
  .metadata.name
' "$namespace_manifests")" "$target_allocator_role" \
  "namespace Target Allocator ClusterRole"
assert_equal "$(yq -N -r '
  select(.kind == "ClusterRole") | .rules[] |
  select((.resources // []) | any_c(. == "secrets")) |
  (.apiGroups | join(",")) + ":" + (.resources | join(","))
' "$namespace_manifests")" "" \
  "namespace Target Allocator ClusterRole Secret rules"
assert_equal "$(NVCF_ROLE="$target_allocator_secrets_role" yq -N -r '
  select(.kind == "Role" and .metadata.name == strenv(NVCF_ROLE)) |
  .metadata.namespace + "|" +
  ([.rules[] | (.apiGroups | join(",")) + ":" + (.resources | join(",")) +
    ":" + (.verbs | join(","))] | join(";"))
' "$namespace_manifests")" "$collector_namespace|:secrets:get,list,watch" \
  "namespace Target Allocator Secret Role"
assert_equal "$(NVCF_BINDING="$target_allocator_secrets_binding" yq -N -r '
  select(.kind == "RoleBinding" and .metadata.name == strenv(NVCF_BINDING)) |
  .metadata.namespace + "|" + .roleRef.kind + "/" + .roleRef.name + "|" +
  ([.subjects[] | .kind + "/" + .namespace + "/" + .name] | join(","))
' "$namespace_manifests")" \
  "$collector_namespace|Role/$target_allocator_secrets_role|ServiceAccount/$collector_namespace/$target_allocator_account" \
  "namespace Target Allocator Secret RoleBinding"

# An unknown value fails the render with a message naming the field, and only
# when the chart creates the RBAC.
if helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" \
  --values "$collector_values" \
  --set targetAllocatorRbac.secretAccess=bogus \
  >"$work_dir/collector-manifests-invalid.yaml" \
  2>"$work_dir/collector-invalid-secret-access.err"; then
  fail "secretAccess=bogus was accepted"
fi
grep -q 'targetAllocatorRbac.secretAccess must be the string "cluster" or "namespace"' \
  "$work_dir/collector-invalid-secret-access.err" ||
  fail "secretAccess=bogus did not fail with the field message"
helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" \
  --values "$collector_values" \
  --set targetAllocatorRbac.secretAccess=bogus \
  --set targetAllocatorRbac.create=false \
  >/dev/null || fail "secretAccess=bogus must be ignored with create=false"

# The value is checked before any fallback: a supplied value that is empty, mis-cased or of
# the wrong type fails the render and can never fall through to the cluster-wide Secret rule.
# Typed values go through --set-json, literal strings through --set-string.
secret_rules='
  select(.kind == "ClusterRole") | .rules[] |
  select((.resources // []) | any_c(. == "secrets")) |
  (.apiGroups | join(",")) + ":" + (.resources | join(",")) + ":" + (.verbs | join(","))
'
secret_role_kinds='select(.kind == "Role" or .kind == "RoleBinding") | .kind'
render_secret_access() {
  local output_file="$1"
  shift
  helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
    --namespace "$collector_namespace" \
    --values "$collector_values" \
    "$@" >"$output_file" 2>"$output_file.err"
}
expect_secret_access_rejected() {
  local label="$1"
  shift
  if render_secret_access "$work_dir/secret-access-rejected.yaml" "$@"; then
    fail "secretAccess $label was accepted: $(yq -N -r "$secret_rules" "$work_dir/secret-access-rejected.yaml")"
  fi
  grep -q 'targetAllocatorRbac.secretAccess must be the string "cluster" or "namespace"' \
    "$work_dir/secret-access-rejected.yaml.err" ||
    fail "secretAccess $label did not fail with the field message: $(tail -n 2 "$work_dir/secret-access-rejected.yaml.err")"
}
for json_value in '""' '" "' '"Namespace"' '"CLUSTER"' '"bogus"' '"cluster "' \
  'false' 'true' '0' '1' '1.5' '[]' '["namespace"]' '{}' '{"a":"namespace"}'; do
  expect_secret_access_rejected "json $json_value" \
    --set-json "targetAllocatorRbac.secretAccess=$json_value"
done
for string_value in '' 'false' 'true' '0' 'Namespace' 'bogus'; do
  expect_secret_access_rejected "string '$string_value'" \
    --set-string "targetAllocatorRbac.secretAccess=$string_value"
done
# Absent, null and an explicit cluster keep the cluster-wide Secret rule and no Secret Role.
# values-without-key.yaml is a values file from before the setting existed.
yq 'del(.targetAllocatorRbac.secretAccess)' "$collector_values" >"$work_dir/values-without-key.yaml"
for kept in 'null-json' 'null-set' 'cluster' 'old-values'; do
  case "$kept" in
    null-json) set -- --values "$collector_values" --set-json 'targetAllocatorRbac.secretAccess=null' ;;
    null-set) set -- --values "$collector_values" --set 'targetAllocatorRbac.secretAccess=null' ;;
    cluster) set -- --values "$collector_values" --set-string 'targetAllocatorRbac.secretAccess=cluster' ;;
    old-values) set -- --values "$work_dir/values-without-key.yaml" ;;
  esac
  helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
    --namespace "$collector_namespace" "$@" \
    >"$work_dir/secret-access-kept.yaml" 2>"$work_dir/secret-access-kept.yaml.err" ||
    fail "secretAccess $kept failed to render: $(tail -n 2 "$work_dir/secret-access-kept.yaml.err")"
  assert_equal "$(yq -N -r "$secret_rules" "$work_dir/secret-access-kept.yaml")" \
    ":secrets:get,list,watch" "secretAccess $kept keeps the ClusterRole Secret rule"
  assert_equal "$(yq -N -r "$secret_role_kinds" "$work_dir/secret-access-kept.yaml")" "" \
    "secretAccess $kept renders no Secret Role or RoleBinding"
done
# Dormant invalid input stays ignored, with no allocator RBAC at all, when the chart does not
# create the RBAC or the Target Allocator is off.
for dormant in 'targetAllocatorRbac.create=false' 'targetAllocator.enabled=false'; do
  for json_value in '""' 'false' '[]' '"bogus"'; do
    render_secret_access "$work_dir/secret-access-dormant.yaml" \
      --set "$dormant" --set-json "targetAllocatorRbac.secretAccess=$json_value" ||
      fail "secretAccess json $json_value must be ignored with $dormant"
    assert_equal "$(yq -N -r '
      select(.kind == "ClusterRole" or .kind == "ClusterRoleBinding" or
        .kind == "Role" or .kind == "RoleBinding") | .kind
    ' "$work_dir/secret-access-dormant.yaml")" "" \
      "secretAccess json $json_value with $dormant renders no allocator RBAC"
  done
done

helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" \
  --values "$collector_values" \
  --set targetAllocatorRbac.create=false \
  >"$work_dir/collector-manifests-without-rbac.yaml"
assert_equal "$(yq -N -r '
  select(.kind == "ClusterRole" or .kind == "ClusterRoleBinding" or
    .kind == "Role" or .kind == "RoleBinding") | .kind
' "$work_dir/collector-manifests-without-rbac.yaml")" "" \
  "Target Allocator RBAC with targetAllocatorRbac.create=false"

# The allocator reads a ConfigMap only through a direct get when a monitor
# references one. It starts no ConfigMap informer, so list and watch are not
# granted. The discovery verbs the other informers need stay.
assert_equal "$(yq -N -r '
  select(.kind == "ClusterRole") | .rules[] |
  select((.resources // []) | any_c(. == "configmaps")) |
  (.resources | join(",")) + ":" + (.verbs | join(","))
' "$collector_manifests")" "configmaps:get" "Target Allocator ClusterRole ConfigMap rules"
assert_equal "$(yq -N -r '
  select(.kind == "ClusterRole") | .rules[] |
  select((.resources // []) | any_c(. == "configmaps")) |
  (.resources | join(",")) + ":" + (.verbs | join(","))
' "$namespace_manifests")" "configmaps:get" \
  "namespace Target Allocator ClusterRole ConfigMap rules"
# /metrics/cadvisor exists only on the kubelet, which authorizes it as get on
# nodes/metrics and never as a non-resource path, so it is not granted. /metrics
# stays for the API server. nodes/metrics keeps get, list and watch because the
# operator admission check asks for all three and warns when one is missing.
cluster_role_rules='
  select(.kind == "ClusterRole") | .rules[] |
  (.apiGroups // [] | join(",")) + "|" + (.resources // [] | join(",")) + "|" +
  (.nonResourceURLs // [] | join(",")) + "|" + (.verbs | join(","))'
namespace_cluster_role_rules="$(printf '%s\n' \
  'monitoring.coreos.com|servicemonitors,podmonitors,probes,scrapeconfigs||get,list,watch' \
  '|nodes,nodes/metrics,services,endpoints,pods,namespaces||get,list,watch' \
  '|configmaps||get' \
  'discovery.k8s.io|endpointslices||get,list,watch' \
  'networking.k8s.io|ingresses||get,list,watch' \
  '||/metrics|get')"
assert_equal "$(yq -N -r "$cluster_role_rules" "$namespace_manifests")" \
  "$namespace_cluster_role_rules" "namespace Target Allocator ClusterRole rules"
# The default differs from the namespace mode by the one Secret rule.
assert_equal "$(yq -N -r "$cluster_role_rules" "$collector_manifests")" \
  "$(printf '%s\n' \
    'monitoring.coreos.com|servicemonitors,podmonitors,probes,scrapeconfigs||get,list,watch' \
    '|nodes,nodes/metrics,services,endpoints,pods,namespaces||get,list,watch' \
    '|configmaps||get' \
    '|secrets||get,list,watch' \
    'discovery.k8s.io|endpointslices||get,list,watch' \
    'networking.k8s.io|ingresses||get,list,watch' \
    '||/metrics|get')" \
  "default Target Allocator ClusterRole rules"
assert_equal "$(NVCF_ROLE="$target_allocator_role" yq -N -r '
  select(.kind == "ClusterRoleBinding") |
  .roleRef.kind + "/" + .roleRef.name + "|" +
  ([.subjects[] | .kind + "/" + .namespace + "/" + .name] | join(","))
' "$collector_manifests")" \
  "ClusterRole/$target_allocator_role|ServiceAccount/$collector_namespace/$target_allocator_account" \
  "Target Allocator ClusterRoleBinding"
# Nothing but the allocator ClusterRole and its binding may carry RBAC by
# default. The namespace mode adds the release namespace Role and RoleBinding.
rbac_objects='
  select(.kind == "ClusterRole" or .kind == "ClusterRoleBinding" or
    .kind == "Role" or .kind == "RoleBinding") |
  .kind + "/" + (.metadata.namespace // "-") + "/" + .metadata.name'
default_rbac_objects="$(printf '%s\n' \
  "ClusterRole/-/$target_allocator_role" \
  "ClusterRoleBinding/-/$target_allocator_role-targetallocator")"
assert_equal "$(yq -N -r "$rbac_objects" "$collector_manifests")" \
  "$default_rbac_objects" "default Target Allocator RBAC objects"
assert_equal "$(yq -N -r "$rbac_objects" "$namespace_manifests")" \
  "$(printf '%s\n' "$default_rbac_objects" \
    "Role/$collector_namespace/$target_allocator_secrets_role" \
    "RoleBinding/$collector_namespace/$target_allocator_secrets_binding")" \
  "namespace Target Allocator RBAC objects"

# secretNamespaces reaches the OpenTelemetryCollector resource unchanged, and
# in namespace mode the chart grants Secret access in the release namespace only. A namespace the
# user lists must get its own Role and RoleBinding from the user.
secret_role_scopes='
  select(.kind == "Role" or .kind == "RoleBinding" or .kind == "ClusterRole") |
  .kind + "/" + (.metadata.namespace // "-") + "/" + .metadata.name +
  ([(.rules // [])[] | select((.resources // []) | any_c(. == "secrets")) |
    ":" + (.verbs | join(","))] | join(""))'
default_secret_scopes="$(yq -N -r "$secret_role_scopes" "$namespace_manifests")"
helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" \
  --values "$collector_values" \
  --set targetAllocatorRbac.secretAccess=namespace \
  --set-json 'targetAllocator.prometheusCR.secretNamespaces=["tenant-a","tenant-b"]' \
  >"$work_dir/collector-manifests-secret-namespaces.yaml"
assert_equal "$(yq -N -r '
  select(.kind == "OpenTelemetryCollector") |
  .spec.targetAllocator.prometheusCR.secretNamespaces | join(",")
' "$work_dir/collector-manifests-secret-namespaces.yaml")" "tenant-a,tenant-b" \
  "explicit secretNamespaces reaches the collector resource"
assert_equal \
  "$(yq -N -r "$secret_role_scopes" "$work_dir/collector-manifests-secret-namespaces.yaml")" \
  "$default_secret_scopes" \
  "explicit secretNamespaces grants no Secret access outside the release namespace"
# The stack passes collector.targetAllocator through to the chart unchanged.
secret_namespaces_values="$work_dir/collector-secret-namespaces-values.yaml"
write_release_values control otel-collector "$secret_namespaces_values" \
  --state-values-set 'collector.targetAllocator.prometheusCR.secretNamespaces[0]=tenant-a' \
  --state-values-set 'collector.targetAllocator.prometheusCR.secretNamespaces[1]=tenant-b'
assert_equal "$(yq -r '
  .targetAllocator.prometheusCR.secretNamespaces | join(",")
' "$secret_namespaces_values")" "tenant-a,tenant-b" \
  "stack collector.targetAllocator secretNamespaces reaches the chart values"
helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" \
  --values "$secret_namespaces_values" \
  >"$work_dir/collector-manifests-stack-secret-namespaces.yaml"
assert_equal "$(yq -N -r '
  select(.kind == "OpenTelemetryCollector") |
  .spec.targetAllocator.prometheusCR.secretNamespaces | join(",")
' "$work_dir/collector-manifests-stack-secret-namespaces.yaml")" "tenant-a,tenant-b" \
  "stack secretNamespaces reaches the collector resource"
# The stack forwards targetAllocatorRbac.secretAccess and defaults it to
# cluster, so an existing install keeps its Secret access on upgrade.
assert_equal "$(yq -r '.targetAllocatorRbac.secretAccess' "$collector_values")" \
  "cluster" "stack default targetAllocatorRbac.secretAccess"
secret_access_values="$work_dir/collector-secret-access-values.yaml"
write_release_values control otel-collector "$secret_access_values" \
  --state-values-set 'collector.targetAllocatorRbac.secretAccess=namespace'
assert_equal "$(yq -r '.targetAllocatorRbac.secretAccess' "$secret_access_values")" \
  "namespace" "stack collector.targetAllocatorRbac.secretAccess reaches the chart values"
helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" \
  --values "$secret_access_values" \
  >"$work_dir/collector-manifests-stack-secret-access.yaml"
assert_equal "$(yq -N -r "$rbac_objects" "$work_dir/collector-manifests-stack-secret-access.yaml")" \
  "$(yq -N -r "$rbac_objects" "$namespace_manifests")" \
  "stack secretAccess=namespace renders the namespace Role"
# A malformed stack value reaches the chart and is rejected there: the values render
# first, then the chart render fails with the field message. Non-finite numbers are
# included because a forwarding that drops them would fall back to the default.
stack_secret_access_case=0
for yaml_value in '""' '" "' 'Namespace' 'bogus' 'false' 'true' '0' '1.5' '.nan' '.inf' '[]' '[namespace]' '{}' '{a: namespace}'; do
  stack_secret_access_case=$((stack_secret_access_case + 1))
  state_file="$work_dir/stack-secret-access-$stack_secret_access_case.yaml"
  printf 'collector:\n  targetAllocatorRbac:\n    secretAccess: %s\n' "$yaml_value" >"$state_file"
  write_release_values control otel-collector "$state_file.values" --state-values-file "$state_file" ||
    fail "stack secretAccess $yaml_value: the collector values did not render"
  if helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
    --namespace "$collector_namespace" --values "$state_file.values" \
    >"$state_file.manifests" 2>"$state_file.err"; then
    fail "stack secretAccess $yaml_value was accepted: $(yq -N -r "$secret_rules" "$state_file.manifests")"
  fi
  grep -q 'targetAllocatorRbac.secretAccess must be the string "cluster" or "namespace"' "$state_file.err" ||
    fail "stack secretAccess $yaml_value did not fail with the field message: $(tail -n 2 "$state_file.err")"
done
# A targetAllocatorRbac that is not a map fails the stack render. It must never be read as
# an absent setting, which would grant cluster-wide access to someone who wrote namespace.
for yaml_value in 'namespace' '[]' 'false' '0'; do
  stack_secret_access_case=$((stack_secret_access_case + 1))
  state_file="$work_dir/stack-secret-access-$stack_secret_access_case.yaml"
  printf 'collector:\n  targetAllocatorRbac: %s\n' "$yaml_value" >"$state_file"
  if write_release_values control otel-collector "$state_file.values" --state-values-file "$state_file" 2>"$state_file.err"; then
    fail "stack collector.targetAllocatorRbac $yaml_value was accepted"
  fi
done
# Absent and null stack values keep the default.
for yaml_block in 'collector: {}' 'collector:\n  targetAllocatorRbac: {}' \
  'collector:\n  targetAllocatorRbac:\n    secretAccess: null' \
  'collector:\n  targetAllocatorRbac:\n    secretAccess:' \
  'collector:\n  targetAllocatorRbac:\n    secretAccess: cluster'; do
  stack_secret_access_case=$((stack_secret_access_case + 1))
  state_file="$work_dir/stack-secret-access-$stack_secret_access_case.yaml"
  printf "$yaml_block\n" >"$state_file"
  write_release_values control otel-collector "$state_file.values" --state-values-file "$state_file" ||
    fail "stack values '$yaml_block' did not render"
  helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
    --namespace "$collector_namespace" --values "$state_file.values" >"$state_file.manifests"
  assert_equal "$(yq -N -r "$secret_rules" "$state_file.manifests")" ":secrets:get,list,watch" \
    "stack values '$yaml_block' keep the ClusterRole Secret rule"
done
# With the discovery RBAC owned elsewhere, a malformed value stays dormant and the chart
# renders no allocator RBAC.
printf 'collector:\n  targetAllocatorRbac:\n    secretAccess: false\n' >"$work_dir/stack-secret-access-existing.yaml"
write_release_values control otel-collector "$work_dir/stack-secret-access-existing.values" \
  --state-values-file "$work_dir/stack-secret-access-existing.yaml" \
  --state-values-set observability.components.discoveryRbac.mode=existing
helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" --values "$work_dir/stack-secret-access-existing.values" \
  >"$work_dir/stack-secret-access-existing.manifests"
assert_equal "$(yq -N -r '
  select(.kind == "ClusterRole" or .kind == "ClusterRoleBinding" or
    .kind == "Role" or .kind == "RoleBinding") | .kind
' "$work_dir/stack-secret-access-existing.manifests")" "" \
  "existing discovery RBAC with a malformed secretAccess renders no allocator RBAC"
helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" \
  --values "$collector_values" \
  --set targetAllocatorRbac.secretAccess=namespace \
  --set-json 'targetAllocator.prometheusCR.secretNamespaces=[]' \
  >"$work_dir/collector-manifests-empty-secret-namespaces.yaml"
assert_equal \
  "$(yq -N -r "$secret_role_scopes" "$work_dir/collector-manifests-empty-secret-namespaces.yaml")" \
  "$default_secret_scopes" \
  "empty secretNamespaces keeps the release namespace Secret Role"
helm template otel-collector "$stack_dir/charts/nvcf-otel-collector" \
  --namespace "$collector_namespace" \
  --values "$collector_values" \
  --set targetAllocator.enabled=false \
  >"$work_dir/collector-manifests-no-allocator.yaml"
assert_equal "$(yq -N -r '
  select(.kind == "ClusterRole" or .kind == "ClusterRoleBinding" or
    .kind == "Role" or .kind == "RoleBinding") | .kind
' "$work_dir/collector-manifests-no-allocator.yaml")" "" \
  "Target Allocator RBAC with targetAllocator.enabled=false"

# Every supported external authentication mode must pass validation and retain
# the external collector endpoint. Autoscaler-specific auth values are covered
# by the self-managed observability test.
external_backend_args=(
  --state-values-set=metricsBackend.mode=existing
  --state-values-set=metricsBackend.type=external
  --state-values-set-string=metricsBackend.remoteWriteEndpoint=https://metrics.example.com/write
  --state-values-set-string=metricsBackend.promqlEndpoint=https://metrics.example.com
)
auth_cases=(
  'none|-'
  'token|--state-values-set-string=metricsBackend.authentication.authnEndpoint=https://auth.example.com'
  'mtls|--state-values-set-string=metricsBackend.authentication.clientCertificatePath=/tls/client.crt --state-values-set-string=metricsBackend.authentication.clientPrivateKeyPath=/tls/client.key'
)

for row in "${auth_cases[@]}"; do
  IFS='|' read -r auth_mode arg_string <<<"$row"
  auth_args=()
  if [[ "$arg_string" != "-" ]]; then
    read -r -a auth_args <<<"$arg_string"
  fi
  case_args=(
    "${external_backend_args[@]}"
    --state-values-set="metricsBackend.authentication.mode=$auth_mode"
    "${auth_args[@]}"
  )

  expected_releases='default-monitors,opentelemetry-operator,otel-collector,prometheus-operator-crds'
  assert_equal "$(profile_releases_csv control "${case_args[@]}")" \
    "$expected_releases" "external $auth_mode release set"
  values_file="$work_dir/external-$auth_mode-collector-values.yaml"
  write_release_values control otel-collector "$values_file" \
    "${case_args[@]}"
  assert_yaml_value "$values_file" \
    '.config.exporters.prometheusremotewrite.endpoint' \
    'https://metrics.example.com/write' \
    "external $auth_mode remote-write endpoint"
done

# The observability namespace is also the default VictoriaMetrics namespace.
# Verify that the shared default propagates to every release, dependency edge,
# and bundled backend endpoint.
observability_namespace_args=(
  --state-values-set=observability.namespace=telemetry
)
observability_namespace_releases="$work_dir/observability-namespace-releases.json"
profile_release_json all "${observability_namespace_args[@]}" \
  >"$observability_namespace_releases"
actual_namespaces="$(
  yq -p=json -o=yaml -r '.[].namespace' \
    "$observability_namespace_releases" |
    sort -u |
    paste -sd, -
)"
assert_equal "$actual_namespaces" telemetry \
  'custom observability namespace release propagation'
assert_release_needs observability-namespace all otel-collector \
  'telemetry/opentelemetry-operator,telemetry/prometheus-operator-crds,telemetry/victoria-metrics' \
  "${observability_namespace_args[@]}"
assert_release_needs observability-namespace all opentelemetry-operator \
  'telemetry/prometheus-operator-crds' \
  "${observability_namespace_args[@]}"
assert_release_needs observability-namespace all victoria-metrics \
  'telemetry/prometheus-operator-crds' \
  "${observability_namespace_args[@]}"
assert_release_needs observability-namespace all default-monitors \
  'telemetry/prometheus-operator-crds' \
  "${observability_namespace_args[@]}"

observability_namespace_values="$work_dir/observability-namespace-collector-values.yaml"
write_release_values all otel-collector "$observability_namespace_values" \
  "${observability_namespace_args[@]}"
assert_yaml_value "$observability_namespace_values" \
  '.config.exporters.prometheusremotewrite.endpoint' \
  'http://vmsingle.telemetry.svc.cluster.local:8428/api/v1/write' \
  'custom observability namespace remote-write endpoint'

# An explicit VictoriaMetrics namespace must override the shared namespace for
# its release, collector dependency, and derived endpoints.
namespace_args=(
  --state-values-set=observability.namespace=telemetry
  --state-values-set=victoriaMetrics.namespace=metrics-store
)
namespace_releases="$work_dir/custom-namespace-releases.json"
profile_release_json all "${namespace_args[@]}" >"$namespace_releases"
namespace_expectations=(
  'default-monitors|telemetry'
  'opentelemetry-operator|telemetry'
  'otel-collector|telemetry'
  'prometheus-operator-crds|telemetry'
  'victoria-metrics|metrics-store'
)
for row in "${namespace_expectations[@]}"; do
  IFS='|' read -r release expected_namespace <<<"$row"
  actual_namespace="$(
    yq -p=json -o=yaml -r \
      '.[] | select(.name == "'"$release"'") | .namespace' \
      "$namespace_releases"
  )"
  assert_equal "$actual_namespace" "$expected_namespace" \
    "custom namespace for $release"
done

assert_release_needs custom-namespaces all otel-collector \
  'metrics-store/victoria-metrics,telemetry/opentelemetry-operator,telemetry/prometheus-operator-crds' \
  "${namespace_args[@]}"
assert_release_needs custom-namespaces all opentelemetry-operator \
  'telemetry/prometheus-operator-crds' "${namespace_args[@]}"
assert_release_needs custom-namespaces all victoria-metrics \
  'telemetry/prometheus-operator-crds' "${namespace_args[@]}"
assert_release_needs custom-namespaces all default-monitors \
  'telemetry/prometheus-operator-crds' "${namespace_args[@]}"

custom_namespace_values="$work_dir/custom-namespace-collector-values.yaml"
write_release_values all otel-collector "$custom_namespace_values" \
  "${namespace_args[@]}"
assert_yaml_value "$custom_namespace_values" \
  '.config.exporters.prometheusremotewrite.endpoint' \
  'http://vmsingle.metrics-store.svc.cluster.local:8428/api/v1/write' \
  'custom VictoriaMetrics namespace remote-write endpoint'

# Layered values cannot clear a key with an empty string, so these files set
# image fields to null to reach the image guards.
printf 'collector:\n  image:\n    tag: null\n' >"$work_dir/collector-tag-null.yaml"
printf 'opentelemetryOperator:\n  manager:\n    image:\n      registry: null\n' \
  >"$work_dir/operator-registry-null.yaml"
printf 'opentelemetryOperator:\n  manager:\n    targetAllocatorImage:\n      repository: null\n' \
  >"$work_dir/target-allocator-repository-null.yaml"
printf 'opentelemetryOperator:\n  manager:\n    targetAllocatorImage:\n      tag: null\n' \
  >"$work_dir/target-allocator-tag-null.yaml"
printf 'collector:\n  image: null\n' >"$work_dir/collector-image-null.yaml"

# Validation fail branches in 01-observability.yaml.gotmpl that mode_cases and
# auth_cases do not exercise. The chart repository URL checks have no case. Each
# argument is a single Cobra flag so URLs and paths remain shell-safe.
validation_cases=(
  "collector-tag-null|collector.image.tag is required|--state-values-set=observability.profile=compute --state-values-file=$work_dir/collector-tag-null.yaml"
  "operator-registry-null|opentelemetryOperator.manager.image.registry is required|--state-values-set=observability.profile=compute --state-values-file=$work_dir/operator-registry-null.yaml"
  "target-allocator-repository-null|opentelemetryOperator.manager.targetAllocatorImage.repository is required|--state-values-set=observability.profile=compute --state-values-file=$work_dir/target-allocator-repository-null.yaml"
  "target-allocator-tag-null|opentelemetryOperator.manager.targetAllocatorImage.tag is required|--state-values-set=observability.profile=compute --state-values-file=$work_dir/target-allocator-tag-null.yaml"
  "collector-image-null|collector.image.registry is required|--state-values-set=observability.profile=compute --state-values-file=$work_dir/collector-image-null.yaml"
  'collector-image-string|collector.image must be a map|--state-values-set=observability.profile=compute --state-values-set-string=collector.image=ghcr.io/example/collector:1'
  'operator-collector-image|opentelemetryOperator.manager.collectorImage is no longer read|--state-values-set=observability.profile=compute --state-values-set-string=opentelemetryOperator.manager.collectorImage.repository=ghcr.io/example/collector'
  'invalid-profile|observability.profile must be disabled, control, compute, or all|--state-values-set=observability.profile=invalid'
  'invalid-crd-mode|observability.components.prometheusOperatorCrds.mode must be install, existing, or disabled|--state-values-set=observability.profile=control --state-values-set=observability.components.prometheusOperatorCrds.mode=invalid'
  'invalid-operator-mode|observability.components.otelOperator.mode must be install, existing, or disabled|--state-values-set=observability.profile=control --state-values-set=observability.components.otelOperator.mode=invalid'
  'invalid-collector-mode|observability.components.collector.mode must be install, existing, or disabled|--state-values-set=observability.profile=control --state-values-set=observability.components.collector.mode=invalid'
  'invalid-target-mode|observability.components.targetAllocator.mode must be install, existing, or disabled|--state-values-set=observability.profile=control --state-values-set=observability.components.targetAllocator.mode=invalid'
  'invalid-rbac-mode|observability.components.discoveryRbac.mode must be install, existing, or disabled|--state-values-set=observability.profile=control --state-values-set=observability.components.discoveryRbac.mode=invalid'
  'invalid-backend-mode|metricsBackend.mode must be install, existing, or disabled|--state-values-set=observability.profile=control --state-values-set=metricsBackend.mode=invalid'
  'disabled-crd-owner|observability.components.prometheusOperatorCrds.mode cannot be "existing" when observability.profile=disabled|--state-values-set=observability.profile=disabled --state-values-set=observability.components.prometheusOperatorCrds.mode=existing'
  'disabled-operator-owner|observability.components.otelOperator.mode cannot be "install" when observability.profile=disabled|--state-values-set=observability.profile=disabled --state-values-set=observability.components.otelOperator.mode=install'
  'disabled-collector-owner|observability.components.collector.mode cannot be "existing" when observability.profile=disabled|--state-values-set=observability.profile=disabled --state-values-set=observability.components.collector.mode=existing'
  'disabled-target-owner|observability.components.targetAllocator.mode cannot be "install" when observability.profile=disabled|--state-values-set=observability.profile=disabled --state-values-set=observability.components.targetAllocator.mode=install'
  'disabled-rbac-owner|observability.components.discoveryRbac.mode cannot be "existing" when observability.profile=disabled|--state-values-set=observability.profile=disabled --state-values-set=observability.components.discoveryRbac.mode=existing'
  'disabled-backend-owner|metricsBackend.mode cannot be "install" when observability.profile=disabled|--state-values-set=observability.profile=disabled --state-values-set=metricsBackend.mode=install'
  'collector-without-operator|observability.components.otelOperator.mode cannot be disabled when the collector is installed|--state-values-set=observability.profile=compute --state-values-set=observability.components.otelOperator.mode=disabled'
  'collector-target-without-crds|observability.components.prometheusOperatorCrds.mode cannot be disabled when the collector installs the Target Allocator|--state-values-set=observability.profile=compute --state-values-set=observability.components.prometheusOperatorCrds.mode=disabled'
  'monitors-without-crds|observability.components.prometheusOperatorCrds.mode cannot be disabled for an enabled profile|--state-values-set=observability.profile=compute --state-values-set=observability.components.prometheusOperatorCrds.mode=disabled --state-values-set=observability.components.collector.mode=disabled --state-values-set=observability.components.targetAllocator.mode=disabled --state-values-set=observability.components.discoveryRbac.mode=disabled'
  'collector-without-backend|metricsBackend.mode cannot be disabled when the collector is installed|--state-values-set=observability.profile=compute --state-values-set=metricsBackend.mode=disabled'
  'control-without-backend|metricsBackend.mode cannot be disabled for control or all|--state-values-set=observability.profile=control --state-values-set=observability.components.collector.mode=disabled --state-values-set=observability.components.targetAllocator.mode=disabled --state-values-set=observability.components.discoveryRbac.mode=disabled --state-values-set=metricsBackend.mode=disabled'
  'installed-collector-existing-target|observability.components.targetAllocator.mode=existing requires observability.components.collector.mode=existing|--state-values-set=observability.profile=compute --state-values-set=observability.components.targetAllocator.mode=existing'
  'existing-collector-installed-target|observability.components.targetAllocator.mode=install requires observability.components.collector.mode=install|--state-values-set=observability.profile=compute --state-values-set=observability.components.collector.mode=existing --state-values-set=observability.components.targetAllocator.mode=install'
  'existing-collector-installed-rbac|observability.components.discoveryRbac.mode=install requires observability.components.collector.mode=install|--state-values-set=observability.profile=compute --state-values-set=observability.components.collector.mode=existing --state-values-set=observability.components.targetAllocator.mode=existing --state-values-set=observability.components.discoveryRbac.mode=install'
  'target-without-rbac|observability.components.discoveryRbac.mode cannot be disabled when the Target Allocator is installed|--state-values-set=observability.profile=compute --state-values-set=observability.components.discoveryRbac.mode=disabled'
  'zero-collector-replicas|collector.replicas must be an integer of at least 1|--state-values-set=observability.profile=control --state-values-set=collector.replicas=0'
  'non-numeric-collector-replicas|collector.replicas must be an integer of at least 1|--state-values-set=observability.profile=control --state-values-set-string=collector.replicas=abc'
  'boolean-collector-replicas|collector.replicas must be an integer of at least 1|--state-values-set=observability.profile=control --state-values-set=collector.replicas=true'
  'invalid-auth-mode|metricsBackend.authentication.mode must be none, token, or mtls|--state-values-set=observability.profile=compute --state-values-set=metricsBackend.authentication.mode=invalid'
  'bundled-external-type|metricsBackend.type must be victoriaMetrics when metricsBackend.mode=install|--state-values-set=observability.profile=compute --state-values-set=metricsBackend.type=external'
  'bundled-auth|metricsBackend.authentication.mode must be none when metricsBackend.mode=install|--state-values-set=observability.profile=compute --state-values-set=metricsBackend.authentication.mode=token'
  'external-victoria-type|metricsBackend.type must be external when metricsBackend.mode=existing|--state-values-set=observability.profile=compute --state-values-set=metricsBackend.mode=existing'
  'external-missing-remote-write|metricsBackend.remoteWriteEndpoint is required when metricsBackend.mode=existing|--state-values-set=observability.profile=compute --state-values-set=metricsBackend.mode=existing --state-values-set=metricsBackend.type=external'
  'control-external-missing-promql|metricsBackend.promqlEndpoint is required for control and all profiles|--state-values-set=observability.profile=control --state-values-set=metricsBackend.mode=existing --state-values-set=metricsBackend.type=external --state-values-set-string=metricsBackend.remoteWriteEndpoint=https://metrics.example.com/write'
  'token-missing-authn|metricsBackend.authentication.authnEndpoint is required for token authentication|--state-values-set=observability.profile=control --state-values-set=metricsBackend.mode=existing --state-values-set=metricsBackend.type=external --state-values-set-string=metricsBackend.remoteWriteEndpoint=https://metrics.example.com/write --state-values-set-string=metricsBackend.promqlEndpoint=https://metrics.example.com --state-values-set=metricsBackend.authentication.mode=token'
  'mtls-missing-client-files|metricsBackend.authentication.clientCertificatePath and clientPrivateKeyPath are required for mtls authentication|--state-values-set=observability.profile=control --state-values-set=metricsBackend.mode=existing --state-values-set=metricsBackend.type=external --state-values-set-string=metricsBackend.remoteWriteEndpoint=https://metrics.example.com/write --state-values-set-string=metricsBackend.promqlEndpoint=https://metrics.example.com --state-values-set=metricsBackend.authentication.mode=mtls'
)

for row in "${validation_cases[@]}"; do
  IFS='|' read -r case_name expected_error arg_string <<<"$row"
  read -r -a case_args <<<"$arg_string"
  log_file="$work_dir/$case_name.log"

  if HELMFILE_ENV=local helmfile \
    "${helmfile_args[@]}" \
    "${case_args[@]}" \
    list --skip-charts >"$log_file" 2>&1; then
    fail "$case_name was accepted"
  fi
  grep -Fq "$expected_error" "$log_file" || {
    cat "$log_file" >&2
    fail "$case_name did not return the expected error: $expected_error"
  }
done

echo "profile-defaults: all checks passed"
