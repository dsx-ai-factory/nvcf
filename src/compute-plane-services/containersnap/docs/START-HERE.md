<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->
# Start here

containersnap shares unpacked container image layers between the nodes of a
cluster. One node downloads and unpacks a layer; containersnapd on that node
packs it into a compressed erofs image and serves it. Every other node that
needs the layer downloads that image from the peer, checks it and mounts it,
instead of downloading and unpacking the layer from the registry. Images are
used exactly as they were pushed. It works with containerd and with CRI-O.

![containersnap with containerd](figures/containersnap-containerd.svg)

## Read next

| You want to | Read |
|---|---|
| Know whether it fits your nodes | [SUPPORT.md](SUPPORT.md) |
| Install it on containerd nodes | [operate/containerd.md](operate/containerd.md) |
| Install it on CRI-O nodes | [operate/crio.md](operate/crio.md) |
| See it working, or not | [operate/observe.md](operate/observe.md), [operate/troubleshoot.md](operate/troubleshoot.md) |
| Understand how it works | [ARCHITECTURE.md](ARCHITECTURE.md) |
| See what it measured | [BENCHMARKS.md](BENCHMARKS.md) |
| Look up a word | [GLOSSARY.md](GLOSSARY.md) |
| Find any document | [README.md](README.md) |
