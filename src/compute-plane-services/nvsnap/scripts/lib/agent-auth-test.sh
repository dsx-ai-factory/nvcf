#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Fixture tests for agent-auth.sh: the token reaches curl, and never on a
# command line, where any local user can read it from the process list.
#
# Run: scripts/lib/agent-auth-test.sh

set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=/dev/null
. "$HERE/agent-auth.sh"

PASS=0
FAIL=0
ok()  { PASS=$((PASS+1)); printf '  ok   %s\n' "$1"; }
bad() { FAIL=$((FAIL+1)); printf '  FAIL %s\n' "$1"; }

TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin"
TOKEN='s3cr3t-"token"\x'

# kubectl stand-in: the Secret's data, base64 as the API returns it.
cat > "$TMP/bin/kubectl" <<SH
#!/usr/bin/env bash
printf '%s' '$(printf '%s' "$TOKEN" | base64 -w0)'
SH
# curl stand-in: records its arguments and the config it reads on stdin.
cat > "$TMP/bin/curl" <<SH
#!/usr/bin/env bash
printf '%s\n' "\$@" > "$TMP/argv"
for a in "\$@"; do [ "\$a" = "-" ] && cat > "$TMP/config"; done
exit 0
SH
chmod +x "$TMP/bin/kubectl" "$TMP/bin/curl"
PATH="$TMP/bin:$PATH"

echo "nvsnap_agent_curl_config"

nvsnap_agent_curl_config ns | curl -s -K - http://localhost:8081/v1/checkpoints
if grep -qF 's3cr3t' "$TMP/argv"; then
    bad "keeps the token off curl's command line"
else
    ok "keeps the token off curl's command line"
fi
want='header = "Authorization: Bearer s3cr3t-\"token\"\\x"'
if [ "$(cat "$TMP/config" 2>/dev/null)" = "$want" ]; then
    ok "gives curl the header in its config, quoted"
else
    bad "gives curl the header in its config, quoted (got: $(cat "$TMP/config" 2>/dev/null))"
fi

echo "nvsnap_agent_exec_curl"

# kubectl stand-in for exec as well: records its arguments, then runs the
# command after "--" as the pod would, with stdin only under -i.
cat > "$TMP/bin/kubectl" <<SH
#!/usr/bin/env bash
if [ "\$1" != exec ]; then
    printf '%s' '$(printf '%s' "$TOKEN" | base64 -w0)'
    exit 0
fi
printf '%s\n' "\$@" > "$TMP/kubectl-argv"
stdin=0
while [ \$# -gt 0 ] && [ "\$1" != -- ]; do
    [ "\$1" = -i ] && stdin=1
    shift
done
shift
if [ \$stdin = 1 ]; then "\$@"; else "\$@" </dev/null; fi
SH
rm -f "$TMP/argv" "$TMP/config"
nvsnap_agent_exec_curl ns agent-pod agent -s -X POST http://localhost:8081/v1/restore
if [ ! -s "$TMP/kubectl-argv" ] || [ ! -s "$TMP/argv" ] ||
    grep -qF 's3cr3t' "$TMP/kubectl-argv" "$TMP/argv"; then
    bad "keeps the token off the kubectl and curl command lines"
else
    ok "keeps the token off the kubectl and curl command lines"
fi
if [ "$(cat "$TMP/config" 2>/dev/null)" = "$want" ]; then
    ok "gives curl in the pod the header on stdin"
else
    bad "gives curl in the pod the header on stdin (got: $(cat "$TMP/config" 2>/dev/null))"
fi
# The restore in test-e2e.sh is the production call site: it must go
# through the helper, not pipe the config to a kubectl exec of its own.
# shellcheck disable=SC2016 # the pattern matches the literal $NAMESPACE
if grep -q 'nvsnap_agent_exec_curl "\$NAMESPACE" "\$AGENT_POD" agent' "$HERE/../test-e2e.sh" &&
    ! grep -q 'nvsnap_agent_curl_config' "$HERE/../test-e2e.sh"; then
    ok "test-e2e.sh runs its agent curl through nvsnap_agent_exec_curl"
else
    bad "test-e2e.sh runs its agent curl through nvsnap_agent_exec_curl"
fi

echo "under set -x"

# A caller may trace with set -x. The helpers hold the token in variables
# and print it to curl; none of that may reach the trace on stderr.
rm -f "$TMP/config"
(
    set -x
    nvsnap_agent_token ns >/dev/null
    nvsnap_agent_curl_config ns >/dev/null
    nvsnap_agent_exec_curl ns agent-pod agent -s http://localhost:8081/v1/restore
    case $- in *x*) echo "still tracing" >&2 ;; esac
) 2> "$TMP/trace"
if grep -qF 's3cr3t' "$TMP/trace"; then
    bad "keeps the token out of the set -x trace"
else
    ok "keeps the token out of the set -x trace"
fi
if grep -qF 'still tracing' "$TMP/trace" && [ "$(cat "$TMP/config" 2>/dev/null)" = "$want" ]; then
    ok "leaves the caller tracing, and still gives curl the header"
else
    bad "leaves the caller tracing, and still gives curl the header"
fi
# checkpoint.sh's agent call handles the config too; it must not keep the
# token in a variable of its own, where its assignment is traced.
# shellcheck disable=SC2016 # the pattern matches the literal $auth_config
if grep -qE 'auth_config=|"\$auth_config"' "$HERE/../checkpoint.sh"; then
    bad "checkpoint.sh keeps the token in no variable of its own"
else
    ok "checkpoint.sh keeps the token in no variable of its own"
fi

printf '#!/usr/bin/env bash\nexit 1\n' > "$TMP/bin/kubectl"
if [ -z "$(nvsnap_agent_curl_config ns)" ]; then
    ok "prints nothing when the cluster has no token"
else
    bad "prints nothing when the cluster has no token"
fi

for script in "$HERE/../checkpoint.sh" "$HERE/../test-e2e.sh"; do
    if grep -nE 'Authorization: Bearer|NVSNAP_AUTH_ARGS' "$script" >/dev/null; then
        bad "$(basename "$script") passes the token as an argument"
    else
        ok "$(basename "$script") passes no token as an argument"
    fi
done

printf '\n%d passed, %d failed\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ]
