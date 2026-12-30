#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Exercise the real capture/restore scripts without inherited cluster access.
set -euo pipefail
cd "$(dirname "$0")/../.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/scripts" "$tmp/deploy/k8s/workloads"
cp scripts/{test-e2e,checkpoint,versions}.sh "$tmp/scripts/"
cp -r scripts/lib "$tmp/scripts/"
cp deploy/k8s/workloads/vllm-small{,-restore}.yaml "$tmp/deploy/k8s/workloads/"
cd "$tmp"
export PATH="$tmp:$PATH" KUBECONFIG=/dev/null NVSNAP_QA_NODE=gpu1 NVSNAP_QA_NAMESPACE_UID=approved
export NVSNAP_REGISTRY=registry.invalid NVSNAP_APP_VERSION=test
cat > kubectl <<'SH'
#!/usr/bin/env bash
set -eu
echo "$*" >> calls
case "$*" in
    "get namespace nvsnap-system "*)
        if [[ -f cancelled ]]; then
            if [[ -f slow-target && ! -f target-retried ]]; then
                touch target-retried
                exit 1
            fi
            if [[ -f slow-target && $* == *"--request-timeout=3s"* ]]; then exit 1; fi
            if [[ -f changed-target && -f signalled ]]; then echo different; exit 0; fi
            if [[ -f replaced-after-delete && -f pods-gone ]]; then echo different; exit 0; fi
            if [[ -f unavailable ]]; then exit 1; fi
        fi
        echo approved ;;
    "get ds "*) echo registry.invalid/nvsnap-agent:test ;;
    "get nodes --no-headers"*) ;;
    "get nodes -o json") echo '{"items":[{"metadata":{"name":"gpu1"},"spec":{},"status":{"allocatable":{"nvidia.com/gpu":"1"}}},{"metadata":{"name":"gpu2"},"spec":{},"status":{"allocatable":{"nvidia.com/gpu":"8"}}}]}' ;;
    "get pods -A "*) echo '{"items":[]}' ;;
    "get pods "*"nvsnap.io/qa-run="*)
        if [[ $* == *"-o name" ]]; then
            [[ $* == *"--request-timeout=15s"* ]] || exit 1
            if [[ -f list-error ]]; then exit 1; fi
            if [[ -f terminating ]]; then echo 'pod/still-terminating'; fi
            exit 0
        fi
        [[ $* == *"--request-timeout=3s"* ]] || exit 1
        echo 'private-canary' >&2
        if [[ -f untrusted-status ]]; then echo 'Running ::error::private-canary'; exit 0; fi
        printf 'Pending ImagePullBackOff\n' ;;
    "get pods "*"app=nvsnap-agent"*)
        if [[ -f lookup-outage ]]; then mv lookup-outage retry; exit 1; fi
        if [[ -f retry ]]; then
            [[ $* == *"spec.nodeName=gpu1,status.phase=Running"* ]] || exit 1
            echo replacement
        else echo agent; fi ;;
    "get pod agent "*"host-bundle"*) echo /mnt/bundles ;;
    "get pod agent "*"containers"*"image"*)
        if [[ -f stale ]] || { [[ -f rollout-capture ]] && grep -q '^create ' calls; } ||
            { [[ -f rollout-restore ]] && grep -q 'v1/checkpoint ' calls; }; then
            echo registry.invalid/nvsnap-agent:old
        else echo registry.invalid/nvsnap-agent:test; fi ;;
    "exec "*"cat /mnt/bundles/current-bundle"*) echo release-id ;;
    "get pod "*"spec.nodeName"*) echo gpu1 ;;
    "get pod "*" -o json "*) echo '{"status":{"conditions":[{"type":"Ready","status":"True"}]}}' ;;
    "get secret "*) ;;
    "create -f "*) cp "$3" "manifest-$(grep -c '^create ' calls)" ;;
    "delete pod "*)
        [[ $* != *"--wait=false"* ]] || exit 1
        if [[ -f cancelled && -f second-signal && ! -f signalled ]]; then
            touch signalled
            # Like kubectl, handle TERM even when its parent ignores it.
            # Signal the actual timeout process during cleanup.
            exec python3 -c '
import os, signal, sys, time
signal.signal(signal.SIGTERM, signal.SIG_DFL)
os.kill(int(os.environ["QA_TEST_PID"]), signal.SIGTERM)
time.sleep(2)
sys.exit(88)'
        fi
        if [[ -f cancelled && -f delete-failed ]]; then exit 1; fi
        if [[ -f cancelled ]]; then touch pods-gone; fi ;;
    "wait "*|"logs "*) ;;
    "exec -i "*"v1/checkpoint "*)
        cat >/dev/null
        if [[ -f fail-after-capture ]]; then touch lookup-outage; fi
        if [[ -f incomplete-capture ]]; then
            echo '{"checkpointId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa__20261224-000000"'
            echo 'Checkpoint ID: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa__20261224-000000' >&2
            exit 2
        fi
        echo '{"checkpointId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa__20261224-000000"}'
        if [[ -f failed-capture-exec ]]; then exit 2; fi ;;
    "exec -i "*"v1/restore "*) cat >/dev/null
        if [[ -f interrupt ]]; then
            # Signal the workflow's timeout during the restore exec. It
            # must forward the cancellation to the script and its children.
            touch cancelled
            kill -s "$(cat interrupt)" "$QA_TEST_PID"
            # Keep the mock in flight until the forwarded signal arrives.
            # PATH contains a no-op sleep for the other fixtures.
            exec /bin/sleep 2
        fi
        if [[ -f http-error ]]; then
            [[ $* == *"--fail-with-body"* ]] && echo '{"error":"private-canary restore detail"}'
            exit 22
        fi
        if [[ -f bad-response ]]; then echo '{"newContainerId":""}'; exit 0; fi
        echo '{"newContainerId":"restored"}'
        if [[ -f bad-transport ]]; then exit 2; fi ;;
    "exec "*"v1/models"*) echo '{"data":[{"id":"TinyLlama/TinyLlama-1.1B-Chat-v1.0"}]}' ;;
    "exec "*"v1/completions"*)
        if [[ $* == *-restored* && -f bad-inference ]]; then echo '{"choices":[]}'
        else echo '{"choices":[{"text":"ok"}]}'; fi ;;
    "exec "*" -X DELETE "*)
        if [[ -f cancelled && ! -f pods-gone ]]; then exit 1; fi ;;
    "exec "*"api/v1/checkpoints/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa__"*)
        pod=$(awk '/^  name:/{print $2;exit}' manifest-1)
        if [[ -f foreign ]]; then pod=unrelated; fi
        model="$pod"
        if [[ -f shared ]]; then model=ordinary; fi
        hash=$(printf '%064d' 0 | tr 0 a)
        echo "{\"id\":\"${hash:0:32}__20261224-000000\",\"podName\":\"$pod\",\"podNamespace\":\"nvsnap-system\",\"source\":\"agent\",\"hash\":\"$hash\",\"catalogInfo\":{\"hash\":\"$hash\",\"modelID\":\"$model\"}}" ;;
    "exec "*"du -sh "*) echo '1G' ;;
    *) exit 2 ;;
esac
SH
printf '#!/bin/bash\nexit 0\n' > docker
cp docker sleep
cat > ./date <<'SH'
#!/usr/bin/env bash
# Force the second loop of a failed inference poll past the deadline.
if [[ $1 == +%s ]]; then
    i=$(cat clock 2>/dev/null || echo 0)
    echo "$((i+46))" | tee clock
else
    /bin/date "$@"
fi
SH
chmod +x kubectl date docker sleep
run() {
    : > calls
    rm -f cancelled pods-gone signalled target-retried
    GITHUB_ACTIONS=true bash -c '
        export QA_TEST_PID=$$
        source scripts/lib/qa.sh
        qa_exec_timeout --kill-after=3s 12s bash scripts/test-e2e.sh --qa vllm-small
    ' 3>report >output 2>&1
}
if NVSNAP_QA_NAMESPACE_UID=wrong run; then exit 1; fi
if grep -Eq '^(create|apply|delete|exec) ' calls; then exit 1; fi
touch stale
if run || grep -q '^create ' calls; then echo 'accepted a stale agent'; exit 1; fi
rm stale
touch rollout-capture
if run || grep -q 'v1/checkpoint ' calls; then echo 'captured using a replacement with the wrong image'; exit 1; fi
grep -q '^create ' calls
rm rollout-capture
touch rollout-restore
if run || grep -q 'v1/restore ' calls; then echo 'restored using a replacement with the wrong image'; exit 1; fi
grep -q ' -X DELETE ' calls
rm rollout-restore
run || { tail -8 output; exit 1; }
grep -q 'TEST PASSED' output
run_name=$(yq -r '.metadata.name' manifest-1)
grep -Fxq "QA $run_name preflight" report
grep -Fxq "QA $run_name cleanup complete" report
if grep -Eq 'registry|gpu1|agent|private-canary' report; then exit 1; fi
test "$(grep -c '^create ' calls)" = 2
grep -q '^  nodeName: gpu1' manifest-1
grep -q '^  name: nvsnap-qa-.*-restored' manifest-2
grep -q ' -X DELETE .*api/v1/checkpoints/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa__20261224-000000' calls
grep -q '^delete pod .*nvsnap.io/qa-run=' calls
if grep -Eq '^apply |^delete pod .*demo=|^debug |checkpoints\?limit|port-forward|^delete pod vllm' calls; then exit 1; fi
touch fail-after-capture
if run; then echo 'lost the reporting failure'; exit 1; fi
grep -q ' replacement -c agent .*api/v1/checkpoints/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa__' calls
test "$(grep -c ' replacement -c agent .* -X DELETE .*api/v1/checkpoints/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa__20261224-000000' calls)" = 1
rm retry
touch foreign
if run || grep -q ' -X DELETE ' calls; then exit 1; fi
grep -q 'Could not verify QA checkpoint ownership' output
rm retry foreign fail-after-capture
touch failed-capture-exec
if run || grep -q 'v1/restore ' calls; then echo 'restored after failed checkpoint exec'; exit 1; fi
grep -q ' -X DELETE .*api/v1/checkpoints/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa__20261224-000000' calls
touch foreign
if run || grep -q ' -X DELETE ' calls; then exit 1; fi
grep -q 'Could not verify QA checkpoint ownership' output
rm failed-capture-exec foreign
touch incomplete-capture
if run || grep -Eq 'api/v1/checkpoints/|v1/restore ' calls; then echo 'trusted a truncated response'; exit 1; fi
grep -q 'checkpoint failed' report
grep -q 'no verified ID' report
rm incomplete-capture
for signal in INT TERM; do
    echo "$signal" > interrupt
    if run; then exit 1; fi
    grep -q 'restore interrupted' report
    if grep -q '^get pods .*nvsnap.io/qa-run=.*-o jsonpath=' calls; then exit 1; fi
    test "$(grep -c '^delete pod .*nvsnap.io/qa-run=' calls)" = 2
    test "$(grep -c ' -X DELETE ' calls)" = 1
done
echo INT > interrupt
touch second-signal
if run; then exit 1; fi
test -f signalled
grep -q 'restore interrupted' report
grep -q 'cleanup complete' report
test "$(grep -c '^delete pod .*nvsnap.io/qa-run=' calls)" = 3
test "$(grep -c ' -X DELETE ' calls)" = 1
for fault in changed-target delete-failed; do
    touch "$fault"
    if run; then exit 1; fi
    test -f signalled
    grep -q 'cleanup incomplete' report
    if grep -q ' -X DELETE ' calls; then exit 1; fi
    if [[ $fault == changed-target ]]; then
        test "$(grep -c '^delete pod .*nvsnap.io/qa-run=' calls)" = 2
    fi
    rm "$fault"
done
rm second-signal
touch slow-target
if run; then exit 1; fi
test -f target-retried
grep -q 'cleanup complete' report
test "$(grep -c ' -X DELETE ' calls)" = 1
rm slow-target
touch unavailable
if run; then exit 1; fi
grep -q 'cleanup incomplete' report
test "$(grep -c '^delete pod .*nvsnap.io/qa-run=' calls)" = 1
if grep -q ' -X DELETE ' calls; then exit 1; fi
rm unavailable
for fault in terminating list-error replaced-after-delete; do
    touch "$fault"
    if run; then exit 1; fi
    test -f pods-gone
    grep -q 'cleanup incomplete' report
    if grep -q ' -X DELETE ' calls; then exit 1; fi
    rm "$fault"
done
rm interrupt
touch http-error
if run; then exit 1; fi
grep -q 'private-canary.*restore.*detail' output
grep -q 'restore failed' report
grep -q 'Pending ImagePullBackOff' report
if grep -Eq 'private-canary|registry|gpu1|agent|::error::' report; then exit 1; fi
# A failed run must collect bounded metadata before deleting its pod.
awk '/^get pods .*nvsnap.io\/qa-run=.*-o jsonpath=/ {e=NR} /^delete pod / {d=NR} END {exit !(e && d>e)}' calls
touch untrusted-status
if run || grep -Eq 'private-canary|::error::' report; then exit 1; fi
grep -q ' -X DELETE ' calls
rm http-error untrusted-status
touch bad-inference
if run; then exit 1; fi
grep -q 'TEST FAILED' output
grep -q 'restore-inference failed' report
grep -q ' -X DELETE ' calls
rm bad-inference
for problem in shared foreign bad-response bad-transport; do
    touch "$problem"
    if run; then echo "missed $problem"; exit 1; fi
    if [[ $problem == shared || $problem == foreign ]]; then
        if grep -q ' -X DELETE ' calls; then exit 1; fi
        grep -q 'cleanup incomplete' report
    else
        grep -q 'FAILED at: criu-v2 agent restore' output
    fi
    rm "$problem"
done
test "$(yq -r '.metadata.name' manifest-1)" = "$(yq -r '.spec.containers[0].env[0] | select(.name == "MODEL_NAME") | .value' manifest-1)"
for m in manifest-1 manifest-2; do
    yq -e '
      (.spec.containers[0].securityContext.privileged == false) and
      (.metadata.annotations."nvsnap.io/gpushare" == "false") and
      (.spec.volumes[] | select(.name == "nvsnap-criu-bundle") | .hostPath.path == "/mnt/bundles/versions/release-id") and
      (.spec.containers[0].volumeMounts[] | select(.mountPath == "/criu-bundle") | .readOnly == true) and
      (.spec.containers[0].volumeMounts[] | select(.name == "nvsnap-restore-work") | .mountPath == "/nvsnap-restore-work")
    ' "$m" >/dev/null
    if grep -q '/checkpoints' "$m"; then exit 1; fi
done
echo 'PASS: isolated GPU smoke test and inference failure propagation'
