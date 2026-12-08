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

"""Tests for update_containerd_config.py. Needs the toml module.

    cd deploy && python3 -m unittest -v test_update_containerd_config

With a `containerd` binary on PATH, the merge tests also check the result
with `containerd config dump`; without one they are skipped.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import unittest

import toml

HERE = os.path.dirname(os.path.abspath(__file__))
EDITOR = os.path.join(HERE, "update_containerd_config.py")
CRI = "io.containerd.grpc.v1.cri"
IMAGES = "io.containerd.cri.v1.images"

# A GPU operator drop-in, in the shape the NVIDIA Container Toolkit writes:
# the whole CRI section, taken from `containerd config dump`, with its
# runtimes added.
NVIDIA_DROP_IN = """version = 2

[plugins]
  [plugins."io.containerd.grpc.v1.cri"]
    sandbox_image = "registry.k8s.io/pause:3.10"
    [plugins."io.containerd.grpc.v1.cri".containerd]
      default_runtime_name = "nvidia"
      disable_snapshot_annotations = true
      snapshotter = "overlayfs"
      [plugins."io.containerd.grpc.v1.cri".containerd.runtimes]
        [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runc]
          runtime_type = "io.containerd.runc.v2"
        [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.nvidia]
          runtime_type = "io.containerd.runc.v2"
          [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.nvidia.options]
            BinaryName = "/usr/local/nvidia/toolkit/nvidia-container-runtime"
"""


def run(*args, check=True):
    p = subprocess.run([sys.executable, EDITOR, *args], capture_output=True, text=True)
    if check and p.returncode != 0:
        raise AssertionError(f"editor {args} failed:\n{p.stdout}{p.stderr}")
    return p


class Node:
    """An /etc/containerd tree under a temporary directory."""

    def __init__(self, test, imports=None):
        self.dir = tempfile.mkdtemp()
        test.addCleanup(shutil.rmtree, self.dir)
        self.etc = os.path.join(self.dir, "etc/containerd")
        os.makedirs(os.path.join(self.etc, "conf.d"))
        self.config = os.path.join(self.etc, "config.toml")
        lines = ["version = 2",
                 f'root = "{self.dir}/root"',
                 f'state = "{self.dir}/state"']
        if imports is not None:
            lines.insert(0, f"imports = {toml.dumps({'i': imports}).split('=', 1)[1].strip()}")
        lines += ['[plugins."io.containerd.grpc.v1.cri".containerd]', 'snapshotter = "overlayfs"']
        self.write("config.toml", "\n".join(lines) + "\n")

    def path(self, name):
        return os.path.join(self.etc, name)

    def write(self, name, text):
        with open(self.path(name), "w") as f:
            f.write(text)

    def load(self, name):
        return toml.load(self.path(name))

    def snapshot(self):
        out = {}
        for d, _, files in os.walk(self.etc):
            for f in files:
                p = os.path.join(d, f)
                with open(p) as fh:
                    out[os.path.relpath(p, self.etc)] = fh.read()
        return out


class Editor(unittest.TestCase):
    def test_plain_config_edit_is_idempotent_and_reverts(self):
        node = Node(self)
        before = node.load("config.toml")
        run(node.config, "--platforms", "linux/amd64,linux/arm64")
        c = node.load("config.toml")
        self.assertEqual(c["proxy_plugins"]["containersnap"]["type"], "snapshot")
        self.assertEqual(c["plugins"][CRI]["containerd"]["snapshotter"], "containersnap")
        # containerd 1.7 reads the switch from the containerd table, not the plugin.
        self.assertIs(c["plugins"][CRI]["containerd"]["disable_snapshot_annotations"], False)
        self.assertNotIn("disable_snapshot_annotations", c["plugins"][CRI])
        self.assertEqual(c["plugins"][IMAGES]["snapshotter"], "containersnap")
        self.assertIs(c["plugins"][IMAGES]["disable_snapshot_annotations"], False)
        unpack = c["plugins"]["io.containerd.transfer.v1.local"]["unpack_config"]
        self.assertEqual({e["platform"] for e in unpack}, {"linux/amd64", "linux/arm64"})
        self.assertTrue(os.path.exists(node.path("containersnap-edits.json")))

        files = node.snapshot()
        run(node.config, "--platforms", "linux/amd64,linux/arm64")
        self.assertEqual(node.snapshot(), files, "a second run changed files")

        run(node.config, "--revert")
        self.assertEqual(node.load("config.toml"), before)
        self.assertEqual(sorted(os.listdir(node.etc)), ["conf.d", "config.toml"])

    def test_cri_keys_go_to_the_drop_in_that_replaces_the_section(self):
        node = Node(self, imports=["/etc/containerd/conf.d/*.toml"])
        node.write("conf.d/99-nvidia.toml", NVIDIA_DROP_IN)
        before = {n: node.load(n) for n in ("config.toml", "conf.d/99-nvidia.toml")}

        run(node.config.replace(node.dir, ""), "--root", node.dir)
        nv = node.load("conf.d/99-nvidia.toml")["plugins"][CRI]["containerd"]
        self.assertEqual(nv["snapshotter"], "containersnap")
        self.assertIs(nv["disable_snapshot_annotations"], False)
        self.assertEqual(set(nv["runtimes"]), {"runc", "nvidia"})
        self.assertEqual(nv["default_runtime_name"], "nvidia")
        c = node.load("config.toml")
        self.assertIn("containersnap", c["proxy_plugins"])
        # Also in config.toml: the toolkit rebuilds its drop-in from it.
        self.assertEqual(c["plugins"][CRI]["containerd"]["snapshotter"], "containersnap")
        self.assertIs(c["plugins"][CRI]["containerd"]["disable_snapshot_annotations"], False)
        self.assertFalse([f for f in os.listdir(node.path("conf.d")) if "tmp" in f])

        run(node.config.replace(node.dir, ""), "--root", node.dir, "--revert")
        for name, doc in before.items():
            self.assertEqual(node.load(name), doc, name)

    def test_revert_leaves_a_value_changed_since_install(self):
        node = Node(self, imports=["/etc/containerd/conf.d/*.toml"])
        node.write("conf.d/99-nvidia.toml", NVIDIA_DROP_IN)
        run("/etc/containerd/config.toml", "--root", node.dir)
        nv = node.load("conf.d/99-nvidia.toml")
        nv["plugins"][CRI]["containerd"]["snapshotter"] = "stargz"
        node.write("conf.d/99-nvidia.toml", toml.dumps(nv))

        p = run("/etc/containerd/config.toml", "--root", node.dir, "--revert")
        self.assertIn("changed since install", p.stderr)
        self.assertEqual(node.load("config.toml")["plugins"][CRI]["containerd"]["snapshotter"],
                         "overlayfs")
        nv = node.load("conf.d/99-nvidia.toml")["plugins"][CRI]["containerd"]
        self.assertEqual(nv["snapshotter"], "stargz")
        self.assertIs(nv["disable_snapshot_annotations"], True)
        self.assertNotIn("proxy_plugins", node.load("config.toml"))

    def test_a_backup_made_by_another_tool_is_never_used(self):
        # GPU nodes can carry a config.toml.bak from provisioning; it says
        # nothing about containersnap and must survive install and revert.
        node = Node(self)
        node.write("config.toml.bak", "version = 2\n# made by another tool\n")
        run(node.config)
        run(node.config, "--revert")
        self.assertEqual(node.snapshot()["config.toml.bak"], "version = 2\n# made by another tool\n")

        # Without a record of edits, revert never restores that file.
        run(node.config, "--revert")
        self.assertIn("config.toml.bak", node.snapshot())

    def test_revert_without_a_record_refuses_when_containersnap_is_configured(self):
        node = Node(self)
        node.write("config.toml.bak", "version = 2\n")
        text = node.snapshot()["config.toml"] + '[proxy_plugins.containersnap]\ntype = "snapshot"\n'
        node.write("config.toml", text)
        p = run(node.config, "--revert", check=False)
        self.assertNotEqual(p.returncode, 0)
        self.assertEqual(node.snapshot()["config.toml"], text)

    def test_nested_imports_are_refused(self):
        node = Node(self, imports=["/etc/containerd/conf.d/*.toml"])
        node.write("conf.d/10-a.toml", 'version = 2\nimports = ["/etc/x.toml"]\n')
        files = node.snapshot()
        p = run("/etc/containerd/config.toml", "--root", node.dir, check=False)
        self.assertNotEqual(p.returncode, 0)
        self.assertEqual(node.snapshot(), files)

    def test_check_dump(self):
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d)
        cases = [
            ('version = 2\n[proxy_plugins.containersnap]\naddress = "s"\n'
             '[plugins."io.containerd.grpc.v1.cri".containerd]\nsnapshotter = "containersnap"\n'
             'disable_snapshot_annotations = false\n', True),
            ('version = 2\n[proxy_plugins.containersnap]\naddress = "s"\n'
             '[plugins."io.containerd.grpc.v1.cri".containerd]\nsnapshotter = "containersnap"\n'
             'disable_snapshot_annotations = true\n', False),
            ('version = 3\n[proxy_plugins.containersnap]\naddress = "s"\n'
             '[plugins."io.containerd.cri.v1.images"]\nsnapshotter = "containersnap"\n'
             'disable_snapshot_annotations = false\n', True),
            ('version = 3\n[plugins."io.containerd.cri.v1.images"]\nsnapshotter = "overlayfs"\n', False),
        ]
        for i, (text, ok) in enumerate(cases):
            path = os.path.join(d, f"{i}.toml")
            with open(path, "w") as f:
                f.write(text)
            self.assertEqual(run("--check-dump", path, check=False).returncode == 0, ok, text)
            self.assertEqual(run("--check-dump", path, "--want", "absent",
                                 check=False).returncode == 0, "overlayfs" in text, text)


@unittest.skipUnless(shutil.which("containerd"), "no containerd binary")
class MergedByContainerd(unittest.TestCase):
    """The same edits, checked against containerd's own merge."""

    def dump(self, node):
        out = subprocess.run(["containerd", "--config", node.config, "config", "dump"],
                             capture_output=True, text=True, check=True).stdout
        path = os.path.join(node.dir, "dump.toml")
        with open(path, "w") as f:
            f.write(out)
        return path, toml.loads(out)

    def test_gpu_operator_drop_in(self):
        node = Node(self)
        conf_d = os.path.join(node.etc, "conf.d/*.toml")
        text = node.snapshot()["config.toml"]
        node.write("config.toml", f'imports = ["{conf_d}"]\n' + text)
        node.write("conf.d/99-nvidia.toml", NVIDIA_DROP_IN)

        path, _ = self.dump(node)
        run("--check-dump", path, "--want", "absent")
        self.assertNotEqual(run("--check-dump", path, check=False).returncode, 0)

        run(node.config)
        path, dump = self.dump(node)
        run("--check-dump", path)
        self.assertIn("nvidia", toml.dumps(dump), "the NVIDIA runtime is still configured")

        run(node.config, "--revert")
        path, _ = self.dump(node)
        run("--check-dump", path, "--want", "absent")


if __name__ == "__main__":
    unittest.main()
