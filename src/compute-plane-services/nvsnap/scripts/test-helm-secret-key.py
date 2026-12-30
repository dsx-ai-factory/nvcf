# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Render the actual chart against an isolated read-only Kubernetes API fixture."""

import base64
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Thread
from urllib.parse import urlsplit


class API(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        path = urlsplit(self.path).path
        resource = self.server.objects.get(path)
        if resource is None:
            self.send_response(404)
            self.end_headers()
            return
        encoded = json.dumps(resource).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def verify(server, root):
    chart = Path(__file__).resolve().parents[1] / "deploy/helm/nvsnap"
    address = f"http://127.0.0.1:{server.server_port}"
    config = root / "config"
    config.write_text(json.dumps({
        "apiVersion": "v1", "kind": "Config",
        "clusters": [{"name": "fixture", "cluster": {"server": address}}],
        "contexts": [{"name": "local", "context": {"cluster": "fixture", "user": "fixture"}}],
        "current-context": "local", "users": [{"name": "fixture", "user": {}}],
    }))
    config.chmod(0o600)
    canary = b"test-env-key" + bytes(range(20))
    path = "/api/v1/namespaces/example/secrets/digest-key"
    for label, key in [("valid", canary), ("newline", canary + b"\n"), ("short", canary[:-1]),
                       ("missing entry", b""), ("missing Secret", None)]:
        if key is None:
            server.objects.pop(path, None)
        else:
            server.objects[path] = {
                "kind": "Secret", "apiVersion": "v1",
                "metadata": {"name": "digest-key", "namespace": "example"},
                "data": {"key": base64.b64encode(key).decode()} if key else {},
            }
        result = subprocess.run([
            "helm", "template", "test", str(chart), "--namespace", "example",
            "--kubeconfig", str(config), "--dry-run=server",
            "--set", "agent.dataRoot=/var/lib/kubelet/nvsnap",
            "--set", "agent.secretEnvKeySecret=digest-key",
        ], env={"PATH": os.environ["PATH"], "HOME": str(root)}, capture_output=True, timeout=30)
        output = result.stdout + result.stderr
        if b"test-env-key" in output or base64.b64encode(canary[:12]) in output:
            raise SystemExit(f"{label}: printed key material")
        if label == "valid":
            if result.returncode or b"--secret-env-key-file=" not in result.stdout:
                raise SystemExit(f"{label}: valid secret could not be rendered ({result.returncode})")
        elif not result.returncode or b"agent.secretEnvKeySecret" not in result.stderr:
            raise SystemExit(f"{label}: chart did not reject invalid Secret")


if __name__ == "__main__":
    with HTTPServer(("127.0.0.1", 0), API) as server, tempfile.TemporaryDirectory() as root:
        server.objects = {
            "/version": {"major": "1", "minor": "32", "gitVersion": "v1.32.0"},
            "/api": {"kind": "APIVersions", "versions": ["v1"]},
            "/apis": {"kind": "APIGroupList", "groups": []},
            "/api/v1": {"kind": "APIResourceList", "groupVersion": "v1", "resources": [
                {"name": "namespaces", "kind": "Namespace", "namespaced": False},
                {"name": "secrets", "kind": "Secret", "namespaced": True},
            ]},
            "/api/v1/namespaces/kube-system": {
                "apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "kube-system"},
            },
        }
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            verify(server, Path(root))
        finally:
            server.shutdown()
    print("PASS: Helm checks the named Secret and the decoded key before rollout")
