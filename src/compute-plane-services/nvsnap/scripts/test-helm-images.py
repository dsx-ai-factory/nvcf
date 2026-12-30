#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Exercise the standalone chart's native image keys and dependency hooks."""

from collections import Counter
from pathlib import Path
import subprocess
import tarfile
import tempfile

import yaml


CHART = Path(__file__).resolve().parents[1] / "deploy/helm/nvsnap"
VALUES = yaml.safe_load((CHART / "values.yaml").read_text(encoding="utf-8"))
GPU = "gpu-operator."
NFD = GPU + "node-feature-discovery.image"
SMOKE = "postInstallSmoke.image"
# Number of rendered users, including hook Jobs, indirect flags and env.
BUNDLED = {
    SMOKE: 1,
    "cert-manager.image": 1,
    "cert-manager.webhook.image": 1,
    "cert-manager.cainjector.image": 1,
    "cert-manager.acmesolver.image": 1,
    "cert-manager.startupapicheck.image": 1,
    GPU + "operator": 2,
    GPU + "driver.manager": 1,
    NFD: 4,
}
SHOWCASE = {
    "jaeger.allInOne.image": 1,
    "prometheus.server.image": 1,
    "prometheus.configmapReload.prometheus.image": 1,
    "grafana.image": 1,
    "grafana.sidecar.image": 1,
    "grafana.testFramework.image": 1,
}
# Grafana uses these init containers when persistence or a remote
# dashboard is requested. Helm only renders the URL, it never fetches it.
INIT = {"grafana.initChownData.image": 1, "grafana.downloadDashboardsImage": 1}
EXTRA = {
    "grafana": {
        "persistence": {"enabled": True},
        "dashboards": {"default": {"test": {"url": "https://example.invalid/test.json"}}},
    },
    "gpu-operator": {"gds": {"enabled": True}},
}
# The pre-delete hook runs the operator image a third time. With a
# separate driver CR, both resources carry driver image settings.
RENDERER = "grafana.imageRenderer.image"
OPTIONAL = {
    "grafana": {"imageRenderer": {"enabled": True}},
    "gpu-operator": {
        "operator": {"cleanupCRD": True},
        "driver": {"nvidiaDriverCRD": {"enabled": True}},
    },
}
DRIVER_IMAGES = {
    "NVIDIADriver": "driver",
    "NVIDIADriver.manager": "driver.manager",
    "NVIDIADriver.gdrcopy": "gdrcopy",
    "NVIDIADriver.gds": "gds",
}
# The operator receives these settings on ClusterPolicy, including
# disabled components. It selects the final driver variant on each node.
POLICY = {
    "operator.initContainer",
    "validator",
    "driver",
    "driver.manager",
    "vgpuManager",
    "vgpuManager.driverManager",
    "kataManager",
    "vfioManager",
    "vfioManager.driverManager",
    "vgpuDeviceManager",
    "ccManager",
    "toolkit",
    "devicePlugin",
    "dcgm",
    "dcgmExporter",
    "gfd",
    "migManager",
    "nodeStatusExporter",
    "gdrcopy",
    "sandboxDevicePlugin",
}
DEMO = {name: {"enabled": True} for name in ("jaeger", "prometheus", "grafana")}


def lookup(mapping, path):
    for key in path.split("."):
        if key not in mapping:
            raise SystemExit(f"missing prefilled image value at {path}")
        mapping = mapping[key]
    return mapping


def app_versions():
    versions = {}
    for dep in yaml.safe_load((CHART / "Chart.yaml").read_text())["dependencies"]:
        name = dep["name"]
        package = CHART / "charts" / f"{name}-{dep['version']}.tgz"
        with tarfile.open(package) as archive:
            versions[name] = yaml.safe_load(archive.extractfile(name + "/Chart.yaml"))["appVersion"]
            if name == "gpu-operator":
                nfd = archive.extractfile(name + "/charts/node-feature-discovery/Chart.yaml")
                versions[NFD] = yaml.safe_load(nfd)["appVersion"]
    return versions


VERSIONS = app_versions()


def coordinates(path, value):
    dep = path.split(".")[0]
    if path.startswith(GPU) and path != NFD:
        return value["repository"], value["image"], value["version"] or VERSIONS[dep]
    repo = value["repository"]
    if value.get("registry"):
        repo = value["registry"] + "/" + repo
    if value.get("digest"):
        return repo + "@" + value["digest"]
    version = value["tag"] or VERSIONS[NFD if path == NFD else dep]
    return repo + ":" + str(version) + ("@sha256:" + value["sha"] if value.get("sha") else "")


def inventory(profile, files):
    cmd = [
        "helm",
        "template",
        "nvsnap",
        str(CHART),
        "--namespace",
        "nvsnap-system",
        "--set",
        "agent.dataRoot=/var/lib/kubelet/nvsnap",
    ]
    with tempfile.TemporaryDirectory() as directory:
        for i, layer in enumerate(files):
            f = Path(directory) / f"{i}.yaml"
            f.write_text(yaml.safe_dump(layer), encoding="utf-8")
            cmd.extend(["-f", str(f)])
        rendered = subprocess.check_output(cmd)
    deps, owned, policy = Counter(), Counter(), {}

    def visit(obj, path):
        if not isinstance(obj, dict):
            return
        if "image" in obj:
            if path in policy:
                raise SystemExit(f"{profile} duplicate GPU operator image setting {path}")
            policy[path] = (obj.get("repository", ""), obj["image"], obj.get("version", ""))
        for key, value in obj.items():
            visit(value, path + "." + key if path else key)

    for doc in yaml.load_all(rendered, Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader)):
        if not doc:
            continue
        if doc["kind"] == "ClusterPolicy":
            visit(doc["spec"], "")
        elif doc["kind"] == "NVIDIADriver":
            visit(doc["spec"], "NVIDIADriver")
        elif doc["kind"] == "Job" and doc["metadata"]["name"] == "gpu-operator-cleanup-crd":
            if doc["metadata"].get("annotations", {}).get("helm.sh/hook") != "pre-delete":
                raise SystemExit(f"{profile} GPU operator cleanup must only run on deletion")
        pod = doc.get("spec", {}).get("template", doc).get("spec", {})
        for c in pod.get("initContainers", []) + pod.get("containers", []):
            target = owned if doc["metadata"]["name"] in ("nvsnap-agent", "nvsnap-server") else deps
            target[c["image"]] += 1
            for arg in c.get("args") or []:
                if arg.startswith("--acme-http01-solver-image="):
                    deps[arg.split("=", 1)[1]] += 1
            for env in c.get("env") or []:
                if env["name"] == "DRIVER_MANAGER_IMAGE":
                    deps[env["value"]] += 1
    print(
        f"{profile} checked {sum(deps.values())} dependency image uses and {len(policy)} operator settings"
    )
    return deps, owned, policy


def check(profile, direct, slots, layers, overrides=None):
    deps, owned, policy = inventory(profile, layers)
    expected = Counter()
    source = overrides if overrides is not None else VALUES
    for path, count in direct.items():
        ref = coordinates(path, lookup(source, path))
        if isinstance(ref, tuple):
            ref = f"{ref[0]}/{ref[1]}:{ref[2]}"
        expected[ref] += count
    if deps != expected:
        raise SystemExit(f"{profile} unexpected {deps - expected}, missing {expected - deps}")
    if set(policy) != slots:
        raise SystemExit(f"{profile} changed GPU operator inventory {set(policy) ^ slots}")
    for path, got in policy.items():
        key = GPU + DRIVER_IMAGES.get(path, path)
        want = coordinates(key, lookup(source, key))
        if path == "vgpuManager" and overrides is None:
            want = ("", "vgpu-manager", "")  # User-supplied licensed image when enabled.
        if got != want:
            raise SystemExit(f"{profile} wrong image for {path}, got {got}, expected {want}")
    return owned


def mirrors(host, by_digest=False):
    layer = {}
    paths = set(BUNDLED) | set(SHOWCASE) | set(INIT) | {RENDERER}
    paths.update(GPU + key for key in POLICY | {"gds"})
    for i, path in enumerate(sorted(paths)):
        node = layer
        for key in path.split("."):
            node = node.setdefault(key, {})
        original = lookup(VALUES, path)
        if path.startswith(GPU) and path != NFD:
            node.update(repository=f"{host}/team", image=f"renamed-{i}", version=f"v9.{i}")
            continue
        repo = f"team/renamed-{i}"
        if path != NFD and not path.startswith("prometheus."):
            lookup(original, "registry")
            node.update(registry=host, repository=repo)
        else:
            node.update(repository=f"{host}/{repo}")
        node["tag"] = f"v9.{i}"
        if by_digest:
            if path.startswith("grafana.") and path != "grafana.testFramework.image":
                lookup(original, "sha")
                node["sha"] = "b" * 64
            elif path != NFD and not path.startswith("grafana."):
                lookup(original, "digest")
                node["digest"] = "sha256:" + "b" * 64
    return layer


def main():
    owned = check("default", BUNDLED, POLICY, [])
    all_images = {**BUNDLED, **SHOWCASE}
    demo = check("showcase", all_images, POLICY, [DEMO])
    external = {
        name: {"enabled": False} for name in ("gpu-operator", "cert-manager", "postInstallSmoke")
    }
    off = check("external", {}, set(), [external])
    if not owned or owned != demo or owned != off:
        raise SystemExit("enabling dependencies changed nvsnap-owned images")
    for name in ("cert-manager", "gpu-operator"):
        remaining = {p: count for p, count in BUNDLED.items() if not p.startswith(name + ".")}
        slots = set() if name == "gpu-operator" else POLICY
        check(f"external {name}", remaining, slots, [{name: {"enabled": False}}])
    all_images.update(INIT)
    check("optional init", all_images, POLICY | {"gds"}, [DEMO, EXTRA])
    all_images[RENDERER] = 1
    all_images[GPU + "operator"] += 1
    slots = POLICY | {"gds"} | set(DRIVER_IMAGES)
    check("renderer, cleanup hook and driver", all_images, slots, [DEMO, EXTRA, OPTIONAL])
    for digest in (False, True):
        mirrored = mirrors("last.example", digest)
        layers = [DEMO, EXTRA, OPTIONAL, mirrors("first.example"), mirrored]
        if check("digest" if digest else "renamed", all_images, slots, layers, mirrored) != owned:
            raise SystemExit("dependency overrides changed nvsnap-owned images")
    smoke = [external, {"postInstallSmoke": {"enabled": True}}]
    legacy = {"postInstallSmoke": {"image": {"repository": "legacy.example/tool", "tag": 42}}}
    check("legacy smoke override", {SMOKE: 1}, set(), [*smoke, legacy], legacy)
    registry = {"postInstallSmoke": {"image": {"registry": "local.example:5000"}}}
    image = lookup(VALUES, SMOKE)
    repo = image["repository"].split("/", 1)[1]
    expected = {
        "postInstallSmoke": {"image": {**image, **lookup(registry, SMOKE), "repository": repo}}
    }
    check("smoke registry override", {SMOKE: 1}, set(), [*smoke, registry], expected)


if __name__ == "__main__":
    main()
