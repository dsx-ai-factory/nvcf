# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tests for containerd_config.py. Run: python3 -m unittest -v test_containerd_config"""

import shutil
import subprocess
import sys
import unittest
from pathlib import Path

import containerd_config as cc

V17 = """
root = "/var/lib/containerd"
version = 2
[plugins."io.containerd.grpc.v1.cri".containerd]
  snapshotter = "overlayfs"
[plugins."io.containerd.grpc.v1.cri".registry]
  config_path = "/etc/containerd/certs.d"
"""

V2 = """
root = "/data/containerd"
version = 3
[plugins."io.containerd.cri.v1.images"]
  snapshotter = "overlayfs"
[plugins."io.containerd.cri.v1.images".registry]
  config_path = "/etc/containerd/certs.d:/etc/docker/certs.d"
"""


class ReadTest(unittest.TestCase):
    def test_containerd_1_7(self):
        self.assertEqual(
            cc.read(V17),
            {
                "root": "/var/lib/containerd",
                "config_path": "/etc/containerd/certs.d",
                "snapshotter": "overlayfs",
            },
        )

    def test_containerd_2(self):
        got = cc.read(V2)
        self.assertEqual(got["root"], "/data/containerd")
        self.assertEqual(got["config_path"], "/etc/containerd/certs.d:/etc/docker/certs.d")

    def test_no_config_path(self):
        dump = V17.replace('config_path = "/etc/containerd/certs.d"', "")
        dump += '[plugins."io.containerd.grpc.v1.cri".registry.mirrors."docker.io"]\n'
        dump += '  endpoint = ["https://m"]\n'
        with self.assertRaisesRegex(cc.Unsupported, "mirrors"):
            cc.read(dump)

    def test_other_snapshotter(self):
        with self.assertRaisesRegex(cc.Unsupported, "needs overlayfs"):
            cc.read(V17.replace('"overlayfs"', '"zfs"'))

    def test_earlier_proxy_snapshotter(self):
        with self.assertRaises(cc.Legacy):
            cc.read(V17.replace('"overlayfs"', '"containersnap"'))
        proxy = V17 + '[proxy_plugins.containersnap]\n  type = "snapshot"\n  address = "/run/x.sock"\n'
        with self.assertRaises(cc.Legacy):
            cc.read(proxy)

    def test_no_cri(self):
        with self.assertRaises(cc.Unsupported):
            cc.read('version = 2\n[plugins."io.containerd.gc.v1.scheduler"]\n')


class CliTest(unittest.TestCase):
    def run_cli(self, dump):
        return subprocess.run(
            [sys.executable, str(Path(__file__).with_name("containerd_config.py"))],
            input=dump, capture_output=True, text=True, check=False,
        )

    def test_exit_codes_and_output(self):
        ok = self.run_cli(V17)
        self.assertEqual(ok.returncode, 0)
        self.assertEqual(ok.stdout.splitlines(),
                         ["/var/lib/containerd", "/etc/containerd/certs.d", "overlayfs"])
        self.assertEqual(self.run_cli(V17.replace('"overlayfs"', '"zfs"')).returncode, 1)
        self.assertEqual(self.run_cli(V17.replace('"overlayfs"', '"containersnap"')).returncode, 3)
        self.assertEqual(self.run_cli("not toml [").returncode, 1)

    @unittest.skipUnless(shutil.which("containerd"), "containerd not installed")
    def test_containerd_default_dump(self):
        # containerd's own default configuration: overlayfs; config_path is
        # unset in 1.7 defaults and set in 2.x, so only the snapshotter and
        # the absence of a crash are checked.
        dump = subprocess.run(["containerd", "config", "default"],
                              capture_output=True, text=True, check=True).stdout
        try:
            self.assertEqual(cc.read(dump)["snapshotter"], "overlayfs")
        except cc.Unsupported as e:
            self.assertIn("config_path", str(e))


if __name__ == "__main__":
    unittest.main()
