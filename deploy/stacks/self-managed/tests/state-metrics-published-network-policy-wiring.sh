#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

test_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT
fail() { echo "state-metrics-published-network-policy-wiring: $*" >&2; exit 1; }

mkdir -p "$work_dir/stack/tests" "$work_dir/stack/helmfile.d" "$work_dir/bin"
cp "$test_dir/state-metrics-published-network-policy.sh" "$work_dir/stack/tests/"
export TEST_OUTPUT="$work_dir/output"
export NVCF_PUBLISHED_CHART_REGISTRY=registry.example.test/
export NVCF_PUBLISHED_CHART_REPOSITORY=/charts/test/
export PATH="$work_dir/bin:$PATH"
cat >"$work_dir/bin/helm" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
if [[ "$1" == pull ]]; then
  printf '%s\n' "$@" >"$TEST_OUTPUT/pull-args"
  [[ "${TEST_PULL_FAIL:-false}" == false ]] || exit 12
  shift 2
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --version) version="$2"; shift 2 ;;
      --destination) destination="$2"; shift 2 ;;
      *) exit 99 ;;
    esac
  done
  printf '%s\n' "$version" >"$TEST_OUTPUT/version"
  [[ "${TEST_MISSING_ARCHIVE:-false}" == false ]] || exit 0
  touch "$destination/helm-nvcf-state-metrics-$version.tgz"
elif [[ "$1 $2" == 'show chart' ]]; then
  printf 'name: %s\nversion: %s\n' "${TEST_CHART_NAME:-helm-nvcf-state-metrics}" \
    "${TEST_CHART_VERSION:-$(cat "$TEST_OUTPUT/version")}"
else
  exit 99
fi
SH
cat >"$work_dir/stack/tests/state-metrics-network-policy.sh" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
test -f "$NVCF_STATE_METRICS_CHART"
printf '%s\n' "$NVCF_STATE_METRICS_CHART" >"$TEST_OUTPUT/rendered-chart"
[[ "${TEST_RENDER_FAIL:-false}" == false ]]
SH
chmod +x "$work_dir/bin/helm" "$work_dir/stack/tests/"*.sh

set_pin() {
  printf 'releases:\n  - name: state-metrics\n    version: %s\n' "$1" \
    >"$work_dir/stack/helmfile.d/03-observability.yaml.gotmpl"
}
reset_output() { rm -rf "$TEST_OUTPUT"; mkdir -p "$TEST_OUTPUT"; }
check_published() { "$work_dir/stack/tests/state-metrics-published-network-policy.sh"; }
expect_failure() {
  if check_published >"$work_dir/failure.log" 2>&1; then
    fail "invalid artifact passed"
  fi
}

for version in 9.8.7 9.8.8; do
  reset_output
  set_pin "$version"
  check_published
  grep -Fx 'oci://registry.example.test/charts/test/helm-nvcf-state-metrics' "$TEST_OUTPUT/pull-args" >/dev/null
  test "$(cat "$TEST_OUTPUT/version")" = "$version" || fail "download ignored the Helmfile pin"
  [[ "$(cat "$TEST_OUTPUT/rendered-chart")" == */helm-nvcf-state-metrics-"$version".tgz ]] ||
    fail "render did not receive the downloaded chart"
done

for failure in TEST_PULL_FAIL TEST_MISSING_ARCHIVE; do
  reset_output
  export "$failure=true"
  expect_failure
  unset "$failure"
  test ! -e "$TEST_OUTPUT/rendered-chart" || fail "failed download reached the render test"
done

reset_output
export TEST_CHART_VERSION=0.0.0
expect_failure
unset TEST_CHART_VERSION
test ! -e "$TEST_OUTPUT/rendered-chart" || fail "wrong version reached the render test"

reset_output
export TEST_CHART_NAME=another-chart
expect_failure
unset TEST_CHART_NAME
test ! -e "$TEST_OUTPUT/rendered-chart" || fail "wrong chart reached the render test"

reset_output
set_pin ''
expect_failure
test ! -e "$TEST_OUTPUT/pull-args" || fail "missing pin reached the registry"

reset_output
set_pin 9.8.8
export TEST_RENDER_FAIL=true
expect_failure
test -f "$TEST_OUTPUT/rendered-chart" || fail "render failure case did not reach the render test"
unset TEST_RENDER_FAIL
echo "state-metrics-published-network-policy-wiring: all checks passed"
