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
from update_crio_config import edit

S = "/var/lib/containersnap/crio/store"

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


def opts(text):
    return tomllib.loads(text)["storage"]["options"]


class EditTest(unittest.TestCase):
    def test_add_handles_multiline_empty_list_and_keeps_comments(self):
        new = edit(UBUNTU, S, add=True)
        self.assertEqual(opts(new)["additionalimagestores"], [S])
        self.assertIn("# Paths to additional container image stores.", new)
        self.assertEqual(tomllib.loads(new)["storage"]["options"]["overlay"], {"mountopt": "nodev"})

    def test_add_then_remove_restores_the_file_exactly(self):
        self.assertEqual(edit(edit(UBUNTU, S, add=True), S, add=False), UBUNTU)

    def test_add_is_idempotent(self):
        once = edit(UBUNTU, S, add=True)
        self.assertIsNone(edit(once, S, add=True))
        self.assertIsNone(edit(UBUNTU, S, add=False))

    def test_add_keeps_other_stores_and_remove_restores(self):
        text = UBUNTU.replace("additionalimagestores = [\n]", 'additionalimagestores = [\n  "/other",\n]')
        new = edit(text, S, add=True)
        self.assertEqual(opts(new)["additionalimagestores"], [S, "/other"])
        self.assertEqual(edit(new, S, add=False), text)

    def test_reformatted_list_is_rewritten_on_remove(self):
        text = UBUNTU.replace("additionalimagestores = [\n]", f'additionalimagestores = ["/other", "{S}"]')
        new = edit(text, S, add=False)
        self.assertEqual(opts(new)["additionalimagestores"], ["/other"])

    def test_missing_key_is_inserted(self):
        text = UBUNTU.replace("additionalimagestores = [\n]\n", "")
        new = edit(text, S, add=True)
        self.assertEqual(opts(new)["additionalimagestores"], [S])
        self.assertEqual(opts(edit(new, S, add=False))["additionalimagestores"], [])

    def test_missing_options_table_is_created(self):
        text = '[storage]\ndriver = "overlay"\n'
        new = edit(text, S, add=True)
        self.assertEqual(opts(new)["additionalimagestores"], [S])
        self.assertEqual(tomllib.loads(new)["storage"]["driver"], "overlay")

    def test_write_keeps_mode(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "storage.conf")
            with open(p, "w") as f:
                f.write(UBUNTU)
            os.chmod(p, 0o640)
            u.write_atomic(p, edit(UBUNTU, S, add=True))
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


class OnStoreTest(unittest.TestCase):
    def test_finds_images_and_containers_on_our_layers(self):
        import json

        with tempfile.TemporaryDirectory() as d:
            g, st = os.path.join(d, "g"), os.path.join(d, "s")
            for p, v in {
                f"{st}/overlay-layers/layers.json": [{"id": "r1"}, {"id": "r2", "parent": "r1"}],
                f"{g}/overlay-layers/layers.json": [
                    {"id": "m1"},
                    {"id": "m2", "parent": "r2"},  # pulled on top of ours
                    {"id": "c1", "parent": "m2"},  # container layer
                    {"id": "c2", "parent": "m1"},
                ],
                f"{g}/overlay-images/images.json": [
                    {"id": "on", "layer": "r2"},
                    {"id": "mixed", "layer": "m2"},
                    {"id": "off", "layer": "m1"},
                ],
                f"{g}/overlay-containers/containers.json": [
                    {"id": "k1", "layer": "c1"},
                    {"id": "k2", "layer": "c2"},
                ],
            }.items():
                os.makedirs(os.path.dirname(p), exist_ok=True)
                with open(p, "w") as f:
                    json.dump(v, f)
            self.assertEqual(u.on_store(g, st), (["on", "mixed"], ["k1"]))

    def test_empty_stores(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(u.on_store(os.path.join(d, "g"), os.path.join(d, "s")), ([], []))


if __name__ == "__main__":
    unittest.main()
