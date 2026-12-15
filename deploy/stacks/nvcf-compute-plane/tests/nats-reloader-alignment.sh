#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
compute_stack_dir="$(cd "$script_dir/.." && pwd)"
repo_root="$(cd "$compute_stack_dir/../../.." && pwd)"
base_values="$compute_stack_dir/environments/base.yaml"
nats_chart_values="$repo_root/deploy/helm/nats/values.yaml"
golden_state="$compute_stack_dir/testdata/golden/local/01-dependencies.yaml-dynamo-operator/dynamo-platform/charts/nats/templates/stateful-set.yaml"

extract_tag_after() {
  local file="$1"
  local marker="$2"

  awk -v marker="$marker" '
    index($0, marker) { found = 1 }
    found && $1 == "tag:" {
      value = $0
      sub(/^[[:space:]]*tag:[[:space:]]*/, "", value)
      gsub(/"/, "", value)
      sub(/[[:space:]]*$/, "", value)
      print value
      exit
    }
  ' "$file"
}

chart_tag="$(extract_tag_after "$nats_chart_values" 'repository: natsio/nats-server-config-reloader')"
compute_tag="$(yq -r '.addons.dynamoOperator.nats.reloaderImage.tag // ""' "$base_values")"

if [[ -z "$chart_tag" || -z "$compute_tag" ]]; then
  printf 'ERROR: could not resolve NATS reloader pins from the chart and compute stack.\n' >&2
  exit 1
fi

if [[ "$compute_tag" != "$chart_tag" ]]; then
  printf 'ERROR: compute-plane NATS reloader %s does not match chart default %s.\n' \
    "$compute_tag" "$chart_tag" >&2
  exit 1
fi

if ! grep -Fq "image: docker.io/natsio/nats-server-config-reloader:$compute_tag" "$golden_state"; then
  printf 'ERROR: compute-plane golden render does not use NATS reloader %s.\n' \
    "$compute_tag" >&2
  exit 1
fi

printf 'nats-reloader-alignment: OK (%s)\n' "$compute_tag"
