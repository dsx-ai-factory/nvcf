#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""Write or check docs/REFERENCE.md and the agent environment names.

The reference lists what a user, operator or another component can see of
nvsnap without reading its code:

- every ``nvsnap.io/*`` annotation and label key in non-test Go code, with
  the constant that names it and that constant's doc comment;
- every environment variable an nvsnap binary reads, and whether the chart
  sets it on the agent;
- every route of the agent's HTTP API, with the comment above it.

Descriptions are the code's own comments, so the page changes when the code
does. Usage: ``scripts/docs/reference.py [--check]``; ``--check`` exits 1
when either file differs from what the sources generate.
"""
from __future__ import annotations

import importlib.util
import pathlib
import re
import subprocess
import sys
import textwrap

HERE = pathlib.Path(__file__).resolve().parent
NVSNAP = HERE.parents[1]
_spec = importlib.util.spec_from_file_location("docs_toc", HERE / "docs-toc.py")
assert _spec and _spec.loader
_toc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_toc)
OUT = NVSNAP / "docs" / "REFERENCE.md"
AGENT_NAMES = NVSNAP / "cmd" / "agent" / "startup_env_names.go"
AGENT_ROUTES = NVSNAP / "internal" / "agent" / "agent.go"
CHART_DAEMONSET = NVSNAP / "deploy" / "helm" / "nvsnap" / "templates" / "agent-daemonset.yaml"

KEY = re.compile(r'"(nvsnap\.io/[A-Za-z0-9._/-]+)"')
DECL = re.compile(r'^\s*(?:const\s+|var\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*(?:[A-Za-z_.]+\s*)?=\s*"([^"]+)"\s*(?://\s*(.*))?$')
ENV_GETTERS = r"(?:Getenv|LookupEnv|getenv|mustEnv|envOr|envDurationOr|envBoolOr|isTruthyEnv|parseDurationEnv|envInt|envIntOr)"
ENV_LITERAL = re.compile(ENV_GETTERS + r'\(\s*"([A-Z][A-Z0-9_]+)"')
ENV_IDENT = re.compile(ENV_GETTERS + r"\(\s*([A-Za-z_][A-Za-z0-9_.]*)\s*[,)]")
ROUTE = re.compile(r'router\.(?:HandleFunc|Handle)\("([^"]+)",\s*(.+?)\)(?:\.Methods\(([^)]*)\))?\s*$')


def go_files() -> list[pathlib.Path]:
    out = subprocess.run(["git", "-C", str(NVSNAP), "ls-files", "--", "*.go"],
                         check=True, capture_output=True, text=True).stdout
    return sorted(NVSNAP / p for p in out.splitlines()
                  if not p.endswith("_test.go") and "node_modules/" not in p
                  and (p.startswith(("internal/", "cmd/", "pkg/"))))


def comment_above(lines: list[str], i: int) -> str:
    """The // comment block directly above line i, joined into one paragraph."""
    block: list[str] = []
    j = i - 1
    while j >= 0 and lines[j].strip().startswith("//"):
        block.insert(0, lines[j].strip()[2:].strip())
        j -= 1
    return " ".join(b for b in block if b)


def first_sentence(text: str, name: str = "") -> str:
    text = re.sub(r"\s+", " ", text).strip()
    if name and text.startswith(name + " "):
        text = text[len(name) + 1:]
    m = re.search(r"(?<=[a-z0-9)`\"'])\.(?:\s|$)", text)
    if m:
        text = text[:m.start() + 1]
    if len(text) > 240:
        text = text[:237].rsplit(" ", 1)[0] + "…"
    if text[:1].islower():
        text = text[0].upper() + text[1:]
    return text.replace("|", "\\|")


def rel(p: pathlib.Path) -> str:
    return str(p.relative_to(NVSNAP))


def collect_keys(files: list[pathlib.Path]) -> dict[str, dict]:
    keys: dict[str, dict] = {}
    consts: dict[str, str] = {}
    for f in files:
        lines = f.read_text(encoding="utf-8").splitlines()
        for i, line in enumerate(lines):
            m = DECL.match(line)
            if m and m.group(2).startswith("nvsnap.io/"):
                name, key, trailing = m.group(1), m.group(2), m.group(3) or ""
                desc = comment_above(lines, i) or trailing
                e = keys.setdefault(key, {"consts": [], "desc": "", "files": set()})
                e["consts"].append(f"`{name}` ({rel(f)})")
                if not e["desc"] and desc:
                    e["desc"] = first_sentence(desc, name)
                consts[name] = key
                continue
            for key in KEY.findall(line):
                keys.setdefault(key, {"consts": [], "desc": "", "files": set()})["files"].add(rel(f))
    return keys


def collect_env(files: list[pathlib.Path]) -> dict[str, set[str]]:
    consts: dict[str, str] = {}
    for f in files:
        for line in f.read_text(encoding="utf-8").splitlines():
            m = DECL.match(line)
            if m and re.fullmatch(r"[A-Z][A-Z0-9_]+", m.group(2)):
                consts[m.group(1)] = m.group(2)
    env: dict[str, set[str]] = {}
    for f in files:
        text = f.read_text(encoding="utf-8")
        names = set(ENV_LITERAL.findall(text))
        for ident in ENV_IDENT.findall(text):
            name = consts.get(ident.split(".")[-1])
            if name:
                names.add(name)
        for n in names:
            env.setdefault(n, set()).add(rel(f))
    return env


def native_inputs(text: str) -> set[str]:
    """C helpers and their embedded Python. Never silently skip a computed name."""
    names = set()
    text = text.replace(r'\"', '"')
    literal = re.compile(r"""(['"])([A-Za-z_][A-Za-z0-9_]*)\1\s*([),\]])""")
    for getter in re.finditer(r"\b(?:(?:secure_)?getenv\s*\(|os\.environ(?:\.get\s*\(|\[))\s*", text):
        name = literal.match(text, getter.end())
        if not name:
            line = text.count("\n", 0, getter.start()) + 1
            raise ValueError(f"classify dynamic environment access at line {line}")
        if name[3] == "]" and re.match(r"\s*=(?!=)", text[name.end():]):
            continue  # the resume hooks set endpoint addresses
        names.add(name[2])
    return names


def shell_inputs(text: str) -> set[str]:
    """Uppercase inputs to the shipped scripts, before any local assignment."""
    assigned, names = set(), set()
    for line in text.splitlines():
        if line.lstrip().startswith("#"):
            continue
        if "${!" in line:
            raise ValueError("classify dynamic shell environment access")
        names.update(set(re.findall(r"\$\{?([A-Z][A-Z0-9_]*)", line)) - assigned)
        if local := re.search(r"(?:^|\s|`)([A-Z][A-Z0-9_]*)=", line):
            assigned.add(local[1])
    return names


def runtime_env(files: list[pathlib.Path]) -> dict[str, set[str]]:
    # Keep the daemon allowlist Go-only. Native and init inputs belong to
    # the consuming process, even when they have an NVSNAP_ prefix.
    env = collect_env(files)
    native = subprocess.run(["git", "-C", str(NVSNAP), "ls-files", "--", "*.c", "*.h"],
                            check=True, capture_output=True, text=True).stdout
    for path in native.splitlines():
        if path.startswith(("cmd/", "internal/", "pkg/", "docker/agent/")) and "/testdata/" not in path:
            for name in native_inputs((NVSNAP / path).read_text(encoding="utf-8")):
                env.setdefault(name, set()).add(path)
    for path in ("docker/agent/cuda-checkpoint-wrapper.sh", "scripts/restore-bundle-init.sh",
                 "internal/agent/dump_snapshot.go"):  # writeDumpActionScript embeds the CRIU hook
        for name in shell_inputs((NVSNAP / path).read_text(encoding="utf-8")):
            env.setdefault(name, set()).add(path)
    return env


# Group by who owns the setting. Helper inputs belong in the pod that
# consumes them, even when the daemon constructed that pod.
ENV_ROLES = {
    "Process and pod wiring": """
        HOST_IP KUBERNETES_SERVICE_HOST NODE_NAME POD_IP POD_NAME POD_NAMESPACE POD_UID
        OTEL_TRACE_PARENT OTEL_TRACE_STATE NVSNAP_AGENT_TOKEN NVSNAP_AGENT_URL
        NVSNAP_CAPTURED_DIR NVSNAP_CAPTURE_NODE NVSNAP_CAPTURE_PLAN NVSNAP_CHECKPOINT_HASH
        NVSNAP_CHECKPOINT_HOST_PATH NVSNAP_ORIG_COMMAND NVSNAP_ORIG_CWD
        NVSNAP_PIDNS_FDS NVSNAP_PIDNS_UNIX_LISTENERS NVSNAP_POD_UID NVSNAP_PREP_MOUNTS
        NVSNAP_PREP_NAME NVSNAP_PREP_TOKEN NVSNAP_PREP_UID NVSNAP_PREWARM_DIR
        NVSNAP_RESTORE_HASH NVSNAP_ROOTFS_VOLUMES NVSNAP_RUNTIME_DIRS NVSNAP_SCRATCH_DIR
        NVSNAP_SERVER_URL NVSNAP_VERSION
    """,
    "Deployment settings": """
        CONTAINERD_RUN_ROOT OTEL_EXPORTER_OTLP_ENDPOINT NVSNAP_CACHEDIR_ENV_FILE
        NVSNAP_CATALOG_URL NVSNAP_FSSTORE_PATH NVSNAP_IMAGE_STORAGE_DIR NVSNAP_KUBELET_ROOT_DIR
        NVSNAP_L2_NAMESPACE NVSNAP_L2_SNAPSHOT_CLASS NVSNAP_L2_STORAGE_CLASS
        NVSNAP_L2_WRITER_IMAGE NVSNAP_L2_WRITER_PULL_SECRET NVSNAP_POD_CACHE_DIR
        NVSNAP_PREVIOUS_CHECKPOINT_DIRS NVSNAP_RAILS_IMAGE NVSNAP_RAILS_NAMESPACE
        NVSNAP_RECORD_DIR NVSNAP_REPLICATION_HOME_BUCKET NVSNAP_REPLICATION_PEER_BUCKETS
        NVSNAP_REPLICATION_PROVIDER NVSNAP_WEBHOOK_AGENT_BASE_URL NVSNAP_WORKLOADS_DIR
    """,
    "Agent behavior": """
        NVSNAP_AGENT_AUTH_MODE NVSNAP_ALLOW_DATA_ON_IMAGE_FS NVSNAP_ALLOW_WHOLE_ROOTFS
        NVSNAP_CRIU_CAPTURE_OPT_IN NVSNAP_CRIU_V2 NVSNAP_DEFAULT_CAPTURE_PATH NVSNAP_DISABLE_CUDA
        NVSNAP_PREWARM NVSNAP_REPLAY_MOUNTS NVSNAP_ROOTFS_DIFF_EXCLUDE
    """,
    "Transfer and storage tuning": """
        NVSNAP_L2_FETCH_WORKERS NVSNAP_PEER_FETCH_CONCURRENCY NVSNAP_REPLAY_EMPTYDIR_MAX_BYTES
        NVSNAP_REPLICATION_POLL_INTERVAL NVSNAP_TREECOPY_WORKERS
    """,
    "Helper behavior and timeouts": """
        NVSNAP_ALLOW_EMPTY_STATE NVSNAP_MAX_POLL_INTERVAL NVSNAP_NO_OVERLAY NVSNAP_POLL_INTERVAL
        NVSNAP_PREP_DEADLINE NVSNAP_PREP_POLL NVSNAP_WAIT_TIMEOUT
    """,
    "Native and bundle wiring": """
        CRTOOLS_SCRIPT_ACTION LD_LIBRARY_PATH NCCL_IBVERBS_LIB NVSNAP_BUNDLE_TOOLS_DST
        NVSNAP_CUDA_LIB_DIR NVSNAP_GPUSHARE_CTL_ON_CUDA_USE NVSNAP_GPUSHARE_FABRIC
        NVSNAP_IBV_LIB NVSNAP_IBV_REAL_LIB
    """,
    "Idle helper overrides": "NVSNAP_IDLE_PROCS NVSNAP_IDLE_SELF NVSNAP_IDLE_TEARDOWN",
    "Diagnostics": """
        NVSNAP_GPUSHARE_DEBUG NVSNAP_GPUSHARE_RESUME_DIAG NVSNAP_GPUSHARE_VERIFY
        NVSNAP_IBV_DEBUG NVSNAP_WEBHOOK_DEBUG_ENV
    """,
}


def agent_go_files(files: list[pathlib.Path]) -> list[pathlib.Path]:
    """Follow local imports in gofmt source without installing Go for the docs job."""
    module = next(line.split()[1] for line in (NVSNAP / "go.mod").read_text(encoding="utf-8").splitlines()
                  if line.startswith("module "))
    packages: dict[str, list[pathlib.Path]] = {}
    for f in files:
        packages.setdefault(module + "/" + rel(f.parent), []).append(f)
    # Include files for all build targets. Both single and grouped imports
    # can have aliases, including blank imports for package initialization.
    imports = re.compile(r"^import[ \t]+(\(.*?^\)|[^\n]+)", re.MULTILINE | re.DOTALL)
    path = re.compile(r'^[ \t]*(?:[\w.]+[ \t]+)?["`]([^"`\s]+)["`]', re.MULTILINE)
    pending = [module + "/cmd/agent"]
    readers = []
    while pending:
        for f in packages.pop(pending.pop(), []):
            readers.append(f)
            for block in imports.findall(f.read_text(encoding="utf-8")):
                pending.extend(path.findall(block))
    return sorted(readers)


def agent_env_source() -> str:
    """Keep daemon validation in sync with the same reads listed in the reference."""
    names = sorted(name for name in collect_env(agent_go_files(go_files())) if name.startswith("NVSNAP_"))
    return "\n".join([
        "// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.",
        "// SPDX-License-Identifier: Apache-2.0",
        "",
        "// Code generated by scripts/docs/reference.py. DO NOT EDIT.",
        "",
        "package main",
        "",
        "var agentEnvNames = []string{",
        *(f'\t"{name}",' for name in names),
        "}", "",
    ])


def chart_env() -> set[str]:
    if not CHART_DAEMONSET.exists():
        return set()
    return set(re.findall(r"-\s*name:\s*([A-Z][A-Z0-9_]+)", CHART_DAEMONSET.read_text(encoding="utf-8")))


def collect_routes() -> list[tuple[str, str, str]]:
    lines = AGENT_ROUTES.read_text(encoding="utf-8").splitlines()
    routes = []
    for i, line in enumerate(lines):
        m = ROUTE.search(line)
        if not m:
            continue
        methods = ", ".join(x.strip().strip('"') for x in (m.group(3) or "").split(",") if x.strip()) or "any"
        handler = m.group(2).strip().removeprefix("a.")
        desc = comment_above(lines, i)
        if len(desc.split()) < 3:
            desc = ""  # a group heading ("API routes"), not a description
        routes.append((m.group(1), methods, f"`{handler}`" + (f": {first_sentence(desc)}" if desc else "")))
    return routes


def render() -> str:
    files = go_files()
    keys = collect_keys(files)
    env = runtime_env(files)
    in_chart = chart_env()
    routes = collect_routes()
    out = [
        "<!--",
        "SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.",
        "SPDX-License-Identifier: Apache-2.0",
        "-->",
        "# nvsnap reference",
        "",
        "Generated by `scripts/docs/reference.py` from the runtime sources. Do not edit.",
        "`make check-docs` fails when this page and the code disagree. Each",
        "description is the first sentence of the code's own comment; follow the",
        "constant or handler to read the rest. Words are defined in the",
        "[glossary](GLOSSARY.md).",
        "",
        "## Annotations and labels",
        "",
        "Every `nvsnap.io/*` key in non-test Go code. Keys a user or the platform",
        "sets and keys nvsnap writes for its own bookkeeping are listed together;",
        "the description says which. A key with no constant is written inline",
        "where the files column says.",
        "",
        "| Key | Constant | Description |",
        "|---|---|---|",
    ]
    for key in sorted(keys):
        e = keys[key]
        where = "<br>".join(sorted(set(e["consts"]))) or "inline: " + ", ".join(sorted(e["files"]))
        out.append(f"| `{key}` | {where} | {e['desc']} |")
    out += [
        "",
        "## Environment variables",
        "",
        "These groups cover Go and native programs and their bundled scripts.",
        "The chart column marks names set in the agent DaemonSet template.",
        "See [agent settings](../cmd/agent/README.md#configuration) for flag",
        "precedence, retired names and the CUDA wrapper's `NVSNAP_CUDA_LIB_DIR`",
        "fallback. See [helper inputs](../cmd/agent/README.md#helper-inputs)",
        "for the source of workload, init container and native library settings.",
        "The daemon rejects unknown `NVSNAP_*` names in its own environment.",
        "",
    ]
    for role, names in ENV_ROLES.items():
        variables = ", ".join(f"`{name}`" for name in sorted(names.split()))
        out.append(textwrap.fill(f"- **{role}** includes {variables}.", width=88,
                                 subsequent_indent="  ", break_long_words=False))
    out += ["", "| Variable | Chart | Read in |", "|---|---|---|"]
    for name in sorted(env):
        out.append(f"| `{name}` | {'yes' if name in in_chart else ''} | {', '.join(sorted(env[name]))} |")
    out += [
        "",
        "## Agent HTTP API",
        "",
        "The routes of the node agent (`internal/agent/agent.go`). The server's",
        "API is specified in [openapi.yaml](../internal/server/openapi.yaml).",
        "",
        "| Route | Methods | Handler |",
        "|---|---|---|",
    ]
    for path, methods, desc in routes:
        out.append(f"| `{path}` | {methods} | {desc} |")
    return _toc.render("\n".join(out) + "\n")


def main(argv: list[str]) -> int:
    for path, text in ((OUT, render()), (AGENT_NAMES, agent_env_source())):
        if "--check" in argv:
            current = path.read_text(encoding="utf-8") if path.exists() else ""
            if current != text:
                print(f"{rel(path)} is stale (run scripts/docs/reference.py)", file=sys.stderr)
                return 1
        else:
            path.write_text(text, encoding="utf-8")
            print(f"wrote {rel(path)}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
