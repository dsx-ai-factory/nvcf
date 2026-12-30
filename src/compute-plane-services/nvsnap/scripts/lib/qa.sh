# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# shellcheck shell=bash
# A cancellation reaches the step process first. GNU timeout forwards it
# to the test process group. Ubuntu 26.04 ships this as gnutimeout and
# defaults to uutils timeout, which can exit without forwarding SIGINT.
qa_exec_timeout() {
    local tool
    for tool in gnutimeout timeout gtimeout; do
        if [[ $(LC_ALL=C "$tool" --version 2>/dev/null) == *"(GNU coreutils)"* ]]; then
            exec "$tool" "$@"
        fi
    done
    printf '%s\n' 'QA requires GNU timeout to forward cancellation' >&3
    return 1
}

# Descriptor 3 is the only output the scheduled job publishes. Pass only
# fixed stages, the generated run ID and allowlisted status fields.
qa_report() {
    # A closed log pipe during cancellation must not interrupt cleanup.
    (printf 'QA nvsnap-qa-%s %s\n' "$QA_RUN" "$1" >&3) || :
}

qa_failure_status() {
    local status
    # No pod names, messages, event text, logs or free-form error bodies.
    status=$(timeout --kill-after=1s 4s kubectl get pods -n "$NAMESPACE" \
        -l "nvsnap.io/qa-run=$QA_RUN" --request-timeout=3s \
        -o jsonpath='{.items[0].status.phase}{" "}{.items[0].status.containerStatuses[0].state.waiting.reason}{.items[0].status.containerStatuses[0].state.terminated.reason}' \
        2>/dev/null) || status=""
    if [[ $status =~ ^(Pending|Running|Succeeded|Failed|Unknown)\ (ImagePullBackOff|ErrImagePull|CrashLoopBackOff|CreateContainerConfigError|ContainerCreating|Completed|Error|OOMKilled)?$ ]]; then
        qa_report "pod ${status% }"
    else
        qa_report 'pod status unavailable'
    fi
}

# Shell helpers for the isolated vllm-small run. Refuse to run on a different
# installation even if the runner's default kubectl context changes.
qa_check_target() {
    local uid timeout
    local -a timeouts=(15s)
    : "${NVSNAP_QA_NODE:?set the reserved QA node}" "${NVSNAP_QA_NAMESPACE_UID:?pin the nvsnap-system UID}"
    # Give an interrupted run a second chance after a failed GET. An
    # unexpected UID is definitive, even if a later read would match.
    if [[ ${1:-} == interrupted ]]; then timeouts=(3s 5s); fi
    for timeout in "${timeouts[@]}"; do
        uid=$(kubectl get namespace nvsnap-system -o jsonpath='{.metadata.uid}' --request-timeout="$timeout") || continue
        if [[ $uid == "$NVSNAP_QA_NAMESPACE_UID" ]]; then return 0; fi
        echo 'Refusing to run on an unrecognized nvsnap-system namespace' >&2
        return 1
    done
    return 1
}

qa_node_agent() {
    local agent
    agent=$(kubectl get pods -n "$NAMESPACE" -l app=nvsnap-agent \
        --field-selector "spec.nodeName=$SELECTED_NODE,status.phase=Running" \
        --request-timeout=15s -o jsonpath='{.items[0].metadata.name}') || return 1
    [[ -n $agent ]] || return 1
    printf '%s\n' "$agent"
}

# A rollout can replace the agent while the workload starts. Pass this
# exact pod name to exec so a later lookup cannot select a different build.
qa_checked_agent() {
    local agent image
    qa_check_target || return 1
    agent=$(qa_node_agent) || return 1
    image=$(kubectl get pod "$agent" -n "$NAMESPACE" --request-timeout=15s \
        -o jsonpath='{.spec.containers[?(@.name=="agent")].image}') || return 1
    if [[ $image != "$EXPECTED" ]]; then
        echo "The agent on the reserved node does not match the staged QA build" >&2
        return 1
    fi
    printf '%s\n' "$agent"
}

# Pin both pods to the same version staged by the agent on the QA node.
qa_bundle() {
    local agent root version
    agent=$(qa_checked_agent) || return 1
    root=$(kubectl get pod "$agent" -n "$NAMESPACE" \
        -o jsonpath='{.spec.volumes[?(@.name=="host-bundle")].hostPath.path}') || return 1
    [[ $root == /* && $root != / && $root != *..* ]] || return 1
    version=$(kubectl exec -n "$NAMESPACE" "$agent" -c agent -- cat "$root/current-bundle") || return 1
    [[ $version =~ ^[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,127}$ ]] || return 1
    printf '%s/versions/%s\n' "$root" "$version"
}

qa_create_pod() {
    # A container holding CAP_SYS_ADMIN cannot pass bundleToolsOf. Keep
    # the image's default UID and drop privileged mode in the QA copies.
    # No apply and no shared demo selector. The name and label are unique
    # even if two jobs run on different runners.
    # The server cascades deletion to every row with the same hash.
    # extractModelID reads the first MODEL_NAME. The vLLM command still
    # names TinyLlama explicitly with --model.
    NAME="$1" RUN_ID="$QA_RUN" SOURCE="$POD_NAME" BUNDLE="$QA_BUNDLE" yq -i '
        .metadata.name = strenv(NAME) |
        .metadata.annotations."nvsnap.io/gpushare" = "false" |
        .spec.containers[0].securityContext.privileged = false |
        del(.spec.volumes[] | select(.name == "checkpoints")) |
        del(.spec.containers[0].volumeMounts[] | select(.name == "checkpoints")) |
        .spec.volumes += [
          {"name": "nvsnap-criu-bundle", "hostPath": {"path": strenv(BUNDLE), "type": "Directory"}},
          {"name": "nvsnap-restore-work", "emptyDir": {}}
        ] |
        .spec.containers[0].volumeMounts += [
          {"name": "nvsnap-criu-bundle", "mountPath": "/criu-bundle", "readOnly": true},
          {"name": "nvsnap-restore-work", "mountPath": "/nvsnap-restore-work"}
        ] |
        .spec.containers[0].env = [{"name": "MODEL_NAME", "value": strenv(SOURCE)}] + (.spec.containers[0].env // []) |
        .metadata.labels.app = strenv(NAME) |
        .metadata.labels."nvsnap.io/qa-run" = strenv(RUN_ID) |
        del(.metadata.labels."nvsnap.io/demo") |
        .spec.activeDeadlineSeconds = 7200
    ' "$2"
    kubectl create -f "$2" -n "$NAMESPACE"
}

qa_delete_run_pods() {
    # A terminating restore can still read its checkpoint. Confirm pod
    # removal even if an earlier delete was sent but its wait was killed.
    kubectl delete pod -n "$NAMESPACE" -l "nvsnap.io/qa-run=$QA_RUN" \
        --ignore-not-found=true --wait=true --timeout=90s
}

qa_cleanup() {
    local endpoint agent rc=$1 stage=$2 status remaining
    if (( rc == 130 || rc == 143 )); then
        # A second signal can precede a hard kill by only seconds.
        qa_report "$stage interrupted"
        qa_check_target interrupted || return 1
    else
        if (( rc != 0 )); then qa_report "$stage failed"; fi
        qa_check_target || return 1
        if (( rc != 0 )); then qa_failure_status; fi
    fi
    qa_delete_run_pods || {
        status=$?
        # The runner can forward TERM to kubectl even while the EXIT
        # handler ignores it. Retry only this idempotent operation once.
        (( (rc == 130 || rc == 143) && (status == 130 || status == 143) )) || return 1
        qa_check_target || return 1
        qa_delete_run_pods || return 1
    }
    if [[ $stage == checkpoint && -z $QA_CAPTURE ]]; then
        qa_report 'no verified ID, check the catalog for this run'
        return 1
    fi
    if [[ -n ${QA_CAPTURE:-} ]]; then
        # Reporting may have lost its lookup or the agent may have restarted.
        qa_check_target || return 1
        # kubectl can return success if its deletion wait was forbidden.
        # Require an independent empty list before removing storage.
        remaining=$(kubectl get pods -n "$NAMESPACE" -l "nvsnap.io/qa-run=$QA_RUN" \
            --request-timeout=15s -o name) || return 1
        [[ -z $remaining ]] || return 1
        agent=$(qa_node_agent) || return 1
        endpoint="http://nvsnap-server.$NAMESPACE.svc.cluster.local:8080/api/v1/checkpoints/$QA_CAPTURE"
        # The catalog may have changed since the checkpoint response. Never
        # clean up by namespace, node, hash prefix or an unverified ID.
        if ! kubectl exec -n "$NAMESPACE" "$agent" -c agent -- curl -fsS --max-time 20 "$endpoint" |
            python3 -c '
import json, re, sys
c = json.load(sys.stdin)
info = c.get("catalogInfo") or {}
h = c.get("hash")
ok = (c.get("source") == "agent" and info.get("modelID") == sys.argv[2]
      and isinstance(h, str) and re.fullmatch("[0-9a-f]{64}", h) and info.get("hash") == h
      and sys.argv[1].startswith(h[:32] + "__")
      and [c.get(k) for k in ("id", "podName", "podNamespace")] == sys.argv[1:])
sys.exit(not ok)
' "$QA_CAPTURE" "$POD_NAME" "$NAMESPACE"; then
            echo 'Could not verify QA checkpoint ownership, skipping deletion' >&2
            return 1
        fi
        kubectl exec -n "$NAMESPACE" "$agent" -c agent -- curl -fsS --max-time 90 -X DELETE "$endpoint" >/dev/null || return 1
    fi
}
