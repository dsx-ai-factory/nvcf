# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Shared bearer-token helper for scripts that call the agent HTTP API.
#
# Once the agent runs with --auth-mode=required it gates every route except
# /health and /metrics (nvsnap#486). A caller that omits the header gets back a
# bare "unauthorized" with no indication of which credential is missing, so
# every script that talks to the API has to send the token (nvsnap#734).
#
# An absent Secret is the normal case, not an error: the chart only creates it
# when agent.auth.enabled is set, and these scripts must keep working against a
# cluster installed without auth. Callers therefore get an empty header list
# rather than a failure, and the same command works in both configurations.
#
# Sourced, not executed — no shebang, no set -e (that would leak into callers).
#
# The token never goes on a command line, where any local user can read it
# from the process list. curl reads it from a config on stdin instead:
#
#     source "$(dirname "${BASH_SOURCE[0]}")/lib/agent-auth.sh"
#     nvsnap_agent_curl_config | curl -s -K - "$url"
#
# For curl run inside a pod, use nvsnap_agent_exec_curl, which passes the
# config to kubectl exec -i on stdin:
#
#     nvsnap_agent_exec_curl "$ns" "$pod" agent -s "$url"

# The helpers that hold the token run in a subshell with tracing off, so a
# caller's set -x does not print it; the caller's own setting is untouched.

# Print the agent API token, or nothing when auth is not configured.
# Namespace: explicit argument, else $NAMESPACE, else nvsnap-system.
nvsnap_agent_token() (
    { set +x; } 2>/dev/null
    ns="${1:-${NAMESPACE:-nvsnap-system}}"
    kubectl get secret nvsnap-agent-token -n "$ns" \
        -o jsonpath='{.data.token}' 2>/dev/null | base64 -d 2>/dev/null || true
)

# Print a curl config (for curl -K -) that sends the token, or nothing when
# there is no token to send. Backslashes and double quotes are escaped as the
# config's quoted strings require.
nvsnap_agent_curl_config() (
    { set +x; } 2>/dev/null
    token=$(nvsnap_agent_token "$@")
    if [ -n "$token" ]; then
        token=${token//\\/\\\\}
        token=${token//\"/\\\"}
        printf 'header = "Authorization: Bearer %s"\n' "$token"
    fi
)

# Run curl in a container of a pod, with the config from
# nvsnap_agent_curl_config on its stdin. Arguments: namespace, pod,
# container, then curl's own arguments.
nvsnap_agent_exec_curl() {
    local ns="$1" pod="$2" container="$3"
    shift 3
    nvsnap_agent_curl_config "$ns" |
        kubectl exec -i -n "$ns" "$pod" -c "$container" -- curl -K - "$@"
}
