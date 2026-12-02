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
