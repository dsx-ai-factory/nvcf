# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""create-nvcr-pull-secrets.sh keeps the NGC API key out of files and argv."""

import base64
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).parent.resolve() / "create-nvcr-pull-secrets.sh"
SYNTHETIC_KEY = 'synthetic-key-"with\\quotes'
KUBECTL = r'''#!/usr/bin/env python3
import json, os, sys
with open(os.environ['CALLS'], 'a') as f:
    f.write(json.dumps({'argv': sys.argv[1:], 'stdin': sys.stdin.read()}) + '\n')
'''


class PullSecretScriptTest(unittest.TestCase):
    def run_script(self, env_key, stdin=subprocess.DEVNULL):
        with tempfile.TemporaryDirectory() as tmp:
            kubectl = Path(tmp) / "kubectl"
            kubectl.write_text(KUBECTL)
            kubectl.chmod(0o755)
            calls = Path(tmp) / "calls"
            env = {"PATH": f"{tmp}:{os.environ['PATH']}", "CALLS": str(calls)}
            if env_key is not None:
                env["NGC_API_KEY"] = env_key
            proc = subprocess.run(["bash", str(SCRIPT)], env=env, stdin=stdin,
                                  capture_output=True, text=True)
            lines = calls.read_text().splitlines() if calls.exists() else []
            return proc, [json.loads(line) for line in lines]

    def test_script_holds_no_key(self):
        self.assertNotRegex(SCRIPT.read_text(), r"(?m)^\s*(export\s+)?NGC_API_KEY=")

    def test_key_from_environment_reaches_secret_by_stdin_only(self):
        proc, calls = self.run_script(SYNTHETIC_KEY)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        secrets = [c for c in calls if "kubernetes.io/dockerconfigjson" in c["stdin"]]
        self.assertEqual(len(secrets), 10)
        for call in calls:
            self.assertNotIn("synthetic-key", " ".join(call["argv"]))
        data = secrets[0]["stdin"].split(".dockerconfigjson: ")[1].strip()
        auth = json.loads(base64.b64decode(data))["auths"]["nvcr.io"]
        self.assertEqual(auth["password"], SYNTHETIC_KEY)
        self.assertEqual(base64.b64decode(auth["auth"]).decode(), "$oauthtoken:" + SYNTHETIC_KEY)

    def test_missing_key_without_terminal_fails_before_kubectl(self):
        proc, calls = self.run_script(None)
        self.assertNotEqual(proc.returncode, 0)
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
