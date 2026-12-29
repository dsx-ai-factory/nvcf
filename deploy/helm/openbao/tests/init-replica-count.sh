#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Unit test for the replica-dependent loops in helm/scripts/deploy.sh. It mocks
# kubectl and checks that the init hook waits for, joins and unseals exactly the
# pods the StatefulSet has (1, 2, 3 and 5 replicas, both seal modes), and fails
# closed on an unreadable or non-positive replica count. No cluster is required.
#
# Run: bash deploy/helm/openbao/tests/init-replica-count.sh

set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_SH="${DEPLOY_SH:-${SCRIPT_DIR}/../helm/scripts/deploy.sh}"

workdir="$(mktemp -d)"
trap 'rm -rf "${workdir}"' EXIT
export CALLS="${workdir}/calls"

# Fake kubectl. Pods with an ordinal below MOCK_REPLICAS exist and answer; any
# other pod does not exist, so reads of it are empty and execs on it fail.
cat >"${workdir}/kubectl" <<'MOCK'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${CALLS}"
args="$*"
pod_exists() { [ "${1##*-}" -lt "${MOCK_REPLICAS_REAL:-3}" ]; }
case "${args}" in
    "get statefulset "*"{.spec.replicas}"*)
        if [ -n "${MOCK_STS_ERR:-}" ]; then printf '%s\n' "${MOCK_STS_ERR}" >&2; exit 1; fi
        if [ -n "${MOCK_STS_WARN:-}" ]; then printf '%s\n' "${MOCK_STS_WARN}" >&2; fi
        printf '%s' "${MOCK_REPLICAS_OUT}"
        exit 0 ;;
    "get pod "*)
        pod="$(echo "${args}" | awk '{print $3}')"
        if pod_exists "${pod}"; then printf 'true'; exit 0; fi
        exit 1 ;;
    "get secret "*) printf '%s' "a2V5" ; exit 0 ;;
    "exec "*"bao status"*)
        pod="$(echo "${args}" | awk '{print $2}')"
        pod_exists "${pod}" || exit 1
        printf '{"sealed":false,"recovery_seal":%s}' "${MOCK_RECOVERY_SEAL}"
        exit 0 ;;
    "exec "*"bao operator init"*)
        printf '{"unseal_keys_b64":["k"],"recovery_keys_b64":["r"],"root_token":"t"}'
        exit 0 ;;
    "exec "*)
        pod="$(echo "${args}" | awk '{print $2}')"
        pod_exists "${pod}" || exit 1
        exit 0 ;;
esac
exit 0
MOCK
chmod +x "${workdir}/kubectl"
export PATH="${workdir}:${PATH}"

LOGGED=""
log_error() { LOGGED="${LOGGED} $*"; }
log_info() { :; }
log_warn() { :; }
log_section() { :; }
log_success() { :; }
# A readiness or unseal wait on a pod that never appears must hit its deadline
# quickly, not sleep for real.
sleep() { SECONDS=$((SECONDS + 60)); }

for fn in resolve_seal_mode resolve_replica_count require_replica_count get_unseal_key initialize_cluster unseal_cluster; do
    body="$(awk -v f="${fn}" '$0 ~ "^"f"\\(\\) \\{" {p=1} p {print} p && /^}$/ {exit}' "${DEPLOY_SH}")"
    if [ -z "${body}" ]; then
        echo "FAIL: function ${fn} not found in ${DEPLOY_SH}"
        exit 1
    fi
    eval "${body}"
done
RESOLVED_SEAL_MODE=""
REPLICAS=""

pass=0
fail=0
ok() { echo "PASS: $1"; pass=$((pass + 1)); }
bad() { echo "FAIL: $1"; fail=$((fail + 1)); }

# Ordinals a call pattern touched, as one sorted line, for example "0 1 2".
ordinals() { # grep pattern on the call log, then the ordinal after openbao-server-
    grep -E "$1" "${CALLS}" | sed -E 's/.*(get pod|exec) openbao-server-([0-9]+).*/\2/' | sort -un | tr '\n' ' ' | sed 's/ $//'
}

# Calls per ordinal as "ordinal:count" pairs on one line, for a call pattern.
counts() {
    grep -E "$1" "${CALLS}" | sed -E 's/.*(get pod|exec) openbao-server-([0-9]+).*/\2/' | sort -n | uniq -c | awk '{printf "%s%s:%s", sep, $2, $1; sep=" "}'
}

expect() { # description got want
    if [ "$2" = "$3" ]; then ok "$1"; else bad "$1 (got '$2', want '$3')"; fi
}

run_case() { # replicas auto(true|false)
    local n="$1" auto="$2"
    : >"${CALLS}"
    export MOCK_REPLICAS_REAL="${n}" MOCK_REPLICAS_OUT="${n}" AUTO_UNSEAL="${auto}" MOCK_RECOVERY_SEAL="${auto}"
    RESOLVED_SEAL_MODE=""
    REPLICAS=""
    local want_all want_join="" want_counts
    want_all="$(seq 0 $((n - 1)) | tr '\n' ' ' | sed 's/ $//')"
    [ "${n}" -gt 1 ] && want_join="$(seq 1 $((n - 1)) | tr '\n' ' ' | sed 's/ $//')"
    local label="replicas=${n} autoUnseal=${auto}"

    if ! resolve_replica_count ns openbao-server; then bad "${label}: resolve_replica_count failed"; return; fi
    expect "${label}: REPLICAS" "${REPLICAS}" "${n}"

    if initialize_cluster ns openbao-server; then ok "${label}: initialize_cluster rc 0"; else bad "${label}: initialize_cluster failed"; fi
    expect "${label}: readiness waits on exactly the existing pods" "$(ordinals 'get pod ')" "${want_all}"

    : >"${CALLS}"
    if unseal_cluster ns openbao-server; then ok "${label}: unseal_cluster rc 0"; else bad "${label}: unseal_cluster failed"; fi
    if [ "${auto}" = "true" ]; then
        expect "${label}: auto-unseal verified on every pod" "$(ordinals 'bao status')" "${want_all}"
        # Pod 0 is also read once by the seal-mode check, so it has 2 calls and every
        # other pod has 1. A verification loop that skips pod 0 leaves it at 1.
        want_counts="0:2"
        for ((k = 1; k < n; k++)); do want_counts="${want_counts} ${k}:1"; done
        expect "${label}: status calls per pod" "$(counts 'bao status')" "${want_counts}"
        expect "${label}: no manual join" "$(ordinals 'raft join')" ""
    else
        expect "${label}: manual join of every non-zero pod" "$(ordinals 'raft join')" "${want_join}"
        expect "${label}: manual unseal of every pod" "$(ordinals 'bao operator unseal')" "${want_all}"
    fi
}

for n in 1 2 3 5; do
    for auto in false true; do
        run_case "${n}" "${auto}"
    done
done

invalid_case() { # description replicas-output
    : >"${CALLS}"
    export MOCK_REPLICAS_OUT="$2"
    REPLICAS=""
    if resolve_replica_count ns openbao-server; then bad "$1: accepted '$2'"; else ok "$1: rejected '$2'"; fi
}
invalid_case "unreadable count" ""
invalid_case "zero" "0"
invalid_case "negative" "-1"
invalid_case "non-numeric" "abc"
invalid_case "fractional" "1.5"

# The main flow must resolve the count before it initializes the cluster.
resolve_line="$(grep -n '^if ! resolve_replica_count ' "${DEPLOY_SH}" | head -n 1 | cut -d: -f1)"
init_line="$(grep -n '^if ! initialize_cluster ' "${DEPLOY_SH}" | head -n 1 | cut -d: -f1)"
if [ -n "${resolve_line}" ] && [ -n "${init_line}" ] && [ "${resolve_line}" -lt "${init_line}" ]; then
    ok "main flow resolves the replica count before initialize_cluster"
else
    bad "main flow does not call resolve_replica_count before initialize_cluster"
fi

# The loops must not run when the count was never resolved.
for fn in initialize_cluster unseal_cluster; do
    : >"${CALLS}"
    export MOCK_REPLICAS_REAL=3 AUTO_UNSEAL=false MOCK_RECOVERY_SEAL=false
    REPLICAS=""
    if "${fn}" ns openbao-server; then bad "${fn}: succeeded without a resolved replica count"; else ok "${fn}: fails closed without a resolved replica count"; fi
done

# A kubectl failure must surface its message.
: >"${CALLS}"
LOGGED=""
export MOCK_STS_ERR="forbidden: cannot get statefulsets"
REPLICAS=""
if resolve_replica_count ns openbao-server; then bad "kubectl error: resolve succeeded"; else ok "kubectl error: resolve failed"; fi
case "${LOGGED}" in
    *"forbidden: cannot get statefulsets"*) ok "kubectl error: stderr is in the error log" ;;
    *) bad "kubectl error: stderr not surfaced (${LOGGED})" ;;
esac
unset MOCK_STS_ERR

# A warning on stderr with a successful read must not corrupt the count.
: >"${CALLS}"
export MOCK_STS_WARN="Warning: example kubectl warning" MOCK_REPLICAS_OUT=3
REPLICAS=""
if resolve_replica_count ns openbao-server && [ "${REPLICAS}" = "3" ]; then ok "kubectl warning on stderr does not change the count"; else bad "kubectl warning on stderr broke the count (REPLICAS='${REPLICAS}')"; fi
unset MOCK_STS_WARN

echo "passed=${pass} failed=${fail}"
[ "${fail}" -eq 0 ]
