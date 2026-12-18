#!/usr/bin/env python3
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

"""Tests for update_crio_config.py. Run: python3 -m unittest test_update_crio_config"""

import os
import sys
import tempfile
import tomllib
import unittest
from unittest import mock

import update_crio_config as u

# Shape of the storage.conf on an Ubuntu CRI-O 1.34 node (trimmed).
UBUNTU = """\
# This file is the configuration file for all tools
[storage]
driver = "overlay"
runroot = "/run/containers/storage"
graphroot = "/var/lib/containers/storage"

[storage.options]
# Paths to additional container image stores.
additionalimagestores = [
]

pull_options = {enable_partial_images = "true", use_hard_links = "false"}

[storage.options.overlay]
mountopt = "nodev"
"""

# registries.conf files as found on a CRI-O node: root's user
# file (so /etc is ignored) and another tool's mirrors.
USER_MAIN = "unqualified-search-registries = ['container-registry.oracle.com', 'quay.io', 'docker.io']\n"
CACHE = """\
[[registry]]
location = "registry.example.com"
prefix = "registry.example.com"

[[registry.mirror]]
location = "192.0.2.10:30346"
insecure = true
pull-from-mirror = "all"

[[registry]]
location = "nvcr.io"
prefix = "nvcr.io"

[[registry.mirror]]
location = "192.0.2.10:30347"
insecure = true
pull-from-mirror = "all"
"""
ETC_MAIN = '[[registry]]\nlocation = "192.0.2.10:30346"\nprefix = "192.0.2.10:30346"\ninsecure = true\n'


class GraphrootTest(unittest.TestCase):
    def test_reads_graphroot_and_defaults(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "storage.conf")
            for text, want in [(UBUNTU, "/var/lib/containers/storage"),
                               ('[storage]\ngraphroot = "/data/c"\n', "/data/c"),
                               ("", u.DEFAULT_GRAPHROOT)]:
                with open(p, "w") as f:
                    f.write(text)
                with mock.patch.object(sys, "argv", ["x", "graphroot", "--conf", p]), \
                        mock.patch("builtins.print") as out:
                    self.assertEqual(u.main(), 0)
                out.assert_called_once_with(want)

    def test_write_atomic_keeps_mode(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "f.conf")
            with open(p, "w") as f:
                f.write("a")
            os.chmod(p, 0o640)
            u.write_atomic(p, "b")
            self.assertEqual(os.stat(p).st_mode & 0o777, 0o640)
            self.assertFalse(os.path.exists(p + ".containersnap-tmp"))


class RegistriesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = os.path.join(self.tmp.name, "root")
        self.etc = os.path.join(self.tmp.name, "etc")
        self.udir = os.path.join(self.home, ".config/containers/registries.conf.d")
        os.makedirs(self.udir)
        os.makedirs(os.path.join(self.etc, "registries.conf.d"))
        self.write(os.path.join(self.etc, "registries.conf"), ETC_MAIN)
        self.write(os.path.join(self.udir, "mirror-cache.conf"), CACHE)

    def tearDown(self):
        self.tmp.cleanup()

    def write(self, p, text):
        with open(p, "w") as f:
            f.write(text)

    def run_cmd(self, *extra):
        argv = ["x", "registries", "--home", self.home, "--etc", self.etc, *extra]
        with mock.patch.object(sys, "argv", argv), mock.patch("builtins.print"):
            return u.main()

    def dropin(self):
        with open(os.path.join(self.udir, u.DROPIN), "rb") as f:
            return {r["prefix"]: r for r in tomllib.load(f)["registry"]}

    def test_user_main_file_hides_etc(self):
        self.write(os.path.join(self.home, ".config/containers/registries.conf"), USER_MAIN)
        files = u.config_files(self.home, self.etc)
        self.assertEqual([os.path.basename(f) for f in files], ["registries.conf", "mirror-cache.conf"])
        self.assertTrue(files[0].startswith(self.home))

    def test_without_user_main_file_etc_then_user_dir(self):
        files = u.config_files(self.home, self.etc)
        self.assertEqual(files[0], os.path.join(self.etc, "registries.conf"))
        self.assertEqual(os.path.basename(files[-1]), "mirror-cache.conf")

    def test_dropin_puts_trigger_first_and_keeps_other_mirrors(self):
        self.run_cmd()
        regs = self.dropin()
        self.assertEqual(sorted(regs), ["docker.io", "nvcr.io", "registry.example.com"])
        nvcr = regs["nvcr.io"]
        self.assertEqual([m["location"] for m in nvcr["mirror"]], ["127.0.0.1:19890/nvcr.io", "192.0.2.10:30347"])
        self.assertTrue(nvcr["mirror"][0]["insecure"])
        self.assertEqual(nvcr["mirror"][1]["pull-from-mirror"], "all")
        self.assertEqual(nvcr["location"], "nvcr.io")
        self.assertEqual([m["location"] for m in regs["docker.io"]["mirror"]], ["127.0.0.1:19890/docker.io"])
        # Registries without mirrors (here the cache's own endpoint) are not covered.
        self.assertNotIn("192.0.2.10:30346", regs)

    def test_rerun_is_stable_and_reports_change(self):
        self.assertEqual(self.run_cmd("--changed-exit-code", "3"), 3)
        self.assertEqual(self.run_cmd("--changed-exit-code", "3"), 0)
        # Another tool changes its mirrors: we follow.
        self.write(os.path.join(self.udir, "mirror-cache.conf"), CACHE.replace("30347", "40000"))
        self.assertEqual(self.run_cmd("--changed-exit-code", "3"), 3)
        self.assertEqual(self.dropin()["nvcr.io"]["mirror"][1]["location"], "192.0.2.10:40000")

    def test_extra_registry_and_port(self):
        self.run_cmd("--registry", "ghcr.io", "--port", "20000")
        regs = self.dropin()
        self.assertEqual(regs["ghcr.io"]["mirror"][0]["location"], "127.0.0.1:20000/ghcr.io")

    def test_remove(self):
        self.run_cmd()
        self.run_cmd("--remove")
        self.assertFalse(os.path.exists(os.path.join(self.udir, u.DROPIN)))
        self.assertEqual(self.run_cmd("--remove"), 0)


if __name__ == "__main__":
    unittest.main()
