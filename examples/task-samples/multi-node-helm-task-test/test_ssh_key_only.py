# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# The pods of this sample reach each other over SSH as root. Login must take
# the per-release key the chart generates, never an empty password.
# Run with: python3 -m unittest test_ssh_key_only.py

import base64
import hashlib
import re
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CHART = ROOT / "multi-node-task-test"


class SshKeyOnlyTest(unittest.TestCase):
    def test_image_allows_no_password_login(self):
        dockerfile = (ROOT / "container" / "Dockerfile").read_text()
        self.assertNotIn("PermitEmptyPasswords yes", dockerfile)
        self.assertNotIn("PermitRootLogin yes", dockerfile)
        self.assertNotIn("passwd -d", dockerfile)
        self.assertIn("PasswordAuthentication no", dockerfile)

    def test_entrypoint_installs_the_mounted_key(self):
        run = (ROOT / "container" / "run.sh").read_text()
        self.assertIn("/etc/ssh-key/ssh-privatekey", run)
        self.assertIn('ssh-keygen -y -f "$HOME/.ssh/id_ecdsa" > "$HOME/.ssh/authorized_keys"', run)
        self.assertLess(run.index("authorized_keys"), run.index("/usr/sbin/sshd"))

    def test_readme_says_where_the_key_lives(self):
        readme = (ROOT / "README.md").read_text()
        self.assertIn("## SSH between pods", readme)
        self.assertIn("-ssh-key` Kubernetes Secret", readme)
        self.assertIn("generates an ECDSA private key on every render", readme)

    @unittest.skipUnless(shutil.which("helm"), "helm not installed")
    def test_chart_mounts_a_generated_key(self):
        out = subprocess.run(["helm", "template", "r", str(CHART)], check=True,
                             capture_output=True, text=True).stdout
        key = base64.b64decode(re.search(r"ssh-privatekey: (\S+)", out).group(1))
        self.assertTrue(key.startswith(b"-----BEGIN EC PRIVATE KEY-----"))
        checksum = re.search(r"checksum/ssh-key: (\S+)", out).group(1)
        self.assertEqual(checksum, hashlib.sha256(key).hexdigest())
        self.assertIn("mountPath: /etc/ssh-key", out)
        self.assertIn("defaultMode: 0400", out)


if __name__ == "__main__":
    unittest.main()
