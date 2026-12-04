# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

SCRIPTS = Path(__file__).parent.resolve()
SCRIPT = SCRIPTS / "check-upgrade-image-moves.py"
GUIDE = SCRIPTS.parents[1] / "release-notes/1.0.1-to-1.1.0-upgrade.md"


def deployment(namespace, name, *images):
    return {"metadata": {"namespace": namespace, "name": name},
            "spec": {"template": {"spec": {"containers": [
                {"name": f"c{index}", "image": image} for index, image in enumerate(images)]}}}}


class ImageMoveChecks(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.render = self.root / "render"
        self.render.mkdir()
        self.before = self.root / "images-before.tsv"

    def run_script(self, *args, env=None):
        return subprocess.run(["python3", str(SCRIPT), *args], text=True,
                              capture_output=True, env=env or os.environ)

    def write_before(self, *pairs):
        self.before.write_text("".join(f"ns/{name}/c\t{image}\n" for name, image in pairs))

    def write_render(self, *images):
        body = "".join(f"        - name: c{i}\n          image: {image}\n"
                       for i, image in enumerate(images))
        (self.render / "all.yaml").write_text(f"spec:\n  containers:\n{body}")

    def test_newer_or_equal_images_pass(self):
        self.write_before(("nats", "docker.io/synadia/nats-server:2.14.6-alpine3.22"),
                          ("api", "nvcr.io/nvidia/nvcf/nvcf-service-oss:1.18.0"))
        self.write_render("docker.io/synadia/nats-server:2.14.6-alpine3.22",
                          "nvcr.io/nvidia/nvcf/nvcf-service-oss:1.28.4")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("No image moves to an older version (2 compared)", result.stdout)

    def test_a_backward_move_stops(self):
        self.write_before(("nats", "docker.io/synadia/nats-server:2.14.9-alpine3.22"))
        self.write_render("docker.io/synadia/nats-server:2.14.6-alpine3.22")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 1)
        self.assertIn("BACKWARD nats-server: running 2.14.9-alpine3.22, the render pulls "
                      "2.14.6-alpine3.22", result.stdout)

    def test_flavoured_tags_compare_by_every_number(self):
        self.write_before(("openbao", "nvcr.io/nvidia/nvcf/nvcf-openbao:2.6.3-nv-1.3.9"))
        self.write_render("nvcr.io/nvidia/nvcf/nvcf-openbao:2.6.3-nv-1.3.7")
        self.assertEqual(self.run_script("compare", str(self.before), str(self.render)).returncode, 1)

    def test_the_newest_rendered_version_is_the_one_compared(self):
        # Two migrations images render; the older one belongs to an optional add-on.
        self.write_before(("migrations", "nvcr.io/nvidia/nvcf/nvcf-openbao-migrations:0.19.10"))
        self.write_render("nvcr.io/nvidia/nvcf/nvcf-openbao-migrations:0.19.10",
                          "nvcr.io/nvidia/nvcf/nvcf-openbao-migrations:0.23.1")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_digest_pinned_and_untagged_images_are_skipped(self):
        self.write_before(("a", "registry.example/a@sha256:" + "0" * 64), ("b", "registry.example/b:latest"))
        self.write_render("registry.example/a:1.0.0", "registry.example/b:0.0.1")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("(0 compared)", result.stdout)

    def test_a_mirror_registry_does_not_hide_a_backward_move(self):
        self.write_before(("api", "mirror.example/team/nvcf-service-oss:1.28.4"))
        self.write_render("nvcr.io/nvidia/nvcf/nvcf-service-oss:1.28.2")
        self.assertEqual(self.run_script("compare", str(self.before), str(self.render)).returncode, 1)

    def test_a_running_repository_the_render_does_not_pull_stops_the_check(self):
        # b.example/foo:9 has no rendered counterpart while the render pulls
        # foo from c.example as well: it may be moving there, so stop.
        self.before.write_text("ns/a/c\ta.example/foo:1\nns/b/c\tb.example/foo:9\n")
        self.write_render("a.example/foo:1", "c.example/foo:1")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("AMBIGUOUS foo", result.stdout)
        self.assertIn("ns/a/c, ns/b/c", result.stdout)

    def test_an_unrelated_workload_with_the_same_image_name_is_named(self):
        # Another repository with the same image name stops the check with the
        # workload named, rather than being compared or silently dropped.
        self.before.write_text(
            "nats-system/nats/c\tdocker.io/synadia/nats-server:2.14.6-alpine3.22\n"
            "team-a/other/c\tregistry.example/other/nats-server:99.0.0\n")
        self.write_render("docker.io/synadia/nats-server:2.14.6-alpine3.22")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("AMBIGUOUS nats-server", result.stdout)
        self.assertIn("team-a/other/c", result.stdout)

    def test_a_rendered_repository_the_cluster_does_not_run_stops_the_check(self):
        # The render keeps nvcr.io/a/svc:1.2.0 but adds the mirror at 1.0.0.
        # The running workload may be moving to the mirror, so stop.
        self.write_before(("svc", "nvcr.io/a/svc:1.2.0"))
        self.write_render("nvcr.io/a/svc:1.2.0", "mirror.example.com/a/svc:1.0.0")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertNotIn("No image moves to an older version", result.stdout)
        self.assertIn("AMBIGUOUS svc", result.stdout)
        self.assertIn("ns/svc/c", result.stdout)

    def test_docker_hub_spellings_are_one_repository(self):
        self.write_before(("alpine", "docker.io/alpine:3.20"),
                          ("team", "registry.example/team/alpine:1.0"))
        self.write_render("docker.io/library/alpine:3.21", "registry.example/team/alpine:1.1")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("(2 compared)", result.stdout)

    def test_a_colliding_name_does_not_hide_a_backward_move(self):
        # The newest tag across two repositories (b/api:99.0.0) must not mask
        # a/api moving from 2.0.0 to 1.0.0.
        self.write_before(("api", "registry.example/a/api:2.0.0"),
                          ("other", "registry.example/b/api:99.0.0"))
        self.write_render("registry.example/a/api:1.0.0", "registry.example/b/api:99.0.0")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("BACKWARD api: running 2.0.0, the render pulls 1.0.0 (running in ns/api/c)",
                      result.stdout)

    def test_names_that_cannot_be_paired_stop_the_check(self):
        # Two running repositories and a rendered one matching neither: no
        # safe pairing, so stop and name the workloads.
        self.before.write_text(
            "nvcf/api/c\tmirror.example/team/nvcf-service-oss:1.28.4\n"
            "team-a/x/c\tregistry.example/x/nvcf-service-oss:99.0.0\n")
        self.write_render("nvcr.io/nvidia/nvcf/nvcf-service-oss:1.28.6")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("AMBIGUOUS nvcf-service-oss", result.stdout)
        self.assertIn("nvcf/api/c, team-a/x/c", result.stdout)

    def test_empty_or_missing_inputs_stop_the_check(self):
        self.before.write_text("")
        self.write_render("nvcr.io/a/svc:1.0.0")
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 1)
        self.assertNotIn("No image moves", result.stdout)

        self.write_before(("svc", "nvcr.io/a/svc:1.0.0"))
        (self.render / "all.yaml").unlink()
        result = self.run_script("compare", str(self.before), str(self.render))
        self.assertEqual(result.returncode, 1)
        self.assertNotIn("No image moves", result.stdout)

        result = self.run_script("compare", str(self.before), str(self.root / "missing"))
        self.assertEqual(result.returncode, 1)
        self.assertNotIn("No image moves", result.stdout)

    def test_before_records_every_container_including_init(self):
        items = {"items": [deployment("nvcf", "api", "nvcr.io/x/api:1.0.0")]}
        items["items"][0]["spec"]["template"]["spec"]["initContainers"] = [
            {"name": "init", "image": "nvcr.io/x/init:2.0.0"}]
        stub = self.root / "kubectl"
        stub.write_text(f"#!/bin/sh\ncat <<'JSON'\n{json.dumps(items)}\nJSON\n")
        stub.chmod(0o700)
        env = {**os.environ, "PATH": f"{self.root}{os.pathsep}{os.environ['PATH']}"}
        result = self.run_script("before", "synthetic-config", str(self.before), env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.before.read_text().splitlines(),
                         ["nvcf/api/c0\tnvcr.io/x/api:1.0.0", "nvcf/api/init\tnvcr.io/x/init:2.0.0"])

    def test_usage_errors_exit_nonzero(self):
        self.assertEqual(self.run_script().returncode, 2)
        self.assertEqual(self.run_script("compare", str(self.before)).returncode, 2)

    def test_the_guide_runs_the_documented_commands(self):
        # Run the guide's own check commands. The surrounding blocks also use a live cluster.
        text = GUIDE.read_text(encoding="utf-8")
        found = {mode: re.search(r'^python3 "\$UPGRADE_SCRIPTS/check-upgrade-image-moves\.py" '
                                 + mode + r'(?: \\\n[^\n]*|[^\n]*)$', text, re.MULTILINE)
                 for mode in ("before", "compare")}
        self.assertTrue(all(found.values()), found)
        record, compare = found["before"][0], found["compare"][0]
        self.assertIn("images-before.tsv", record)
        stub = self.root / "kubectl"
        items = {"items": [deployment("nvcf", "nats", "docker.io/synadia/nats-server:2.14.9-alpine3.22")]}
        stub.write_text(f"#!/bin/sh\ncat <<'JSON'\n{json.dumps(items)}\nJSON\n")
        stub.chmod(0o700)
        render = self.root / "control-render"
        render.mkdir()
        (render / "nats.yaml").write_text("image: docker.io/synadia/nats-server:2.14.6-alpine3.22\n")
        env = {**os.environ, "UPGRADE_SCRIPTS": str(SCRIPTS), "WORKDIR": str(self.root),
               "CONTROL_KUBECONFIG": "synthetic-config",
               "PATH": f"{self.root}{os.pathsep}{os.environ['PATH']}"}
        ran = subprocess.run(["bash", "-c", "set -euo pipefail\n" + record],
                             env=env, text=True, capture_output=True)
        self.assertEqual(ran.returncode, 0, ran.stderr)
        self.assertTrue((self.root / "images-before.tsv").exists())
        stopped = subprocess.run(["bash", "-c", "set -euo pipefail\n" + compare],
                                 env=env, text=True, capture_output=True)
        self.assertEqual(stopped.returncode, 1)
        self.assertIn("BACKWARD nats-server", stopped.stdout)


if __name__ == "__main__":
    unittest.main()
