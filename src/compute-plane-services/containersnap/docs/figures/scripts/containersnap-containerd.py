#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""docs/figures/containersnap-containerd.svg: containerd mode on two nodes, the
first to pull an image and a later one that adopts its layers from a peer.

Sources: src/snapshotter.rs (Prepare, wait-or-pull, P2P adoption, the
AlreadyExists answer, the loop-device mount), src/overlay.rs (the overlayfs
delegate), src/main.rs (the 30 s background pass: chain-index rebuild, erofs
builds, register_chains), src/erofs.rs (mkfs.erofs), src/integrity.rs (SHA-256
sidecars), src/peerfetch.rs and src/transfer.rs (8-way parallel HTTP range
download, optional BitTorrent pieces), src/discovery.rs and src/mesh/
(discovery backends).
"""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from figlib import Fig  # noqa: E402

f = Fig(
    "containersnap-containerd", 1300, 900,
    "containersnap with containerd",
    "containersnapd runs on every node as a containerd proxy snapshotter. On the first node to pull an image, "
    "containerd downloads and unpacks it into overlayfs as usual; containersnapd then builds an erofs image of each "
    "committed layer and advertises it. On a later node, containersnapd finds that peer through discovery, downloads "
    "the erofs image, checks its SHA-256 and mounts it, so containerd skips the download and the unpack.",
    "One containersnapd per node, a host systemd service.",
)

# The registry.
f.card("card-registry", 40, 140, 190, 118, "icon-third", "Image registry", "pulled once per image")

# Node A: the first to pull.
f.group(270, 90, 450, 400, "Node A", "the first node to pull the image")
f.card("card-ctr-a", 290, 140, 190, 118, "icon-third", "containerd", "CRI pull and unpack")
f.card("card-snap-a", 520, 140, 180, 118, "icon-service", "containersnapd", "proxy snapshotter", nv=True)
f.card("card-disk-a", 520, 340, 140, 118, "icon-data", "Layers on disk", "overlayfs dirs,", "erofs images")
f.path("M290 199 L230 199")
f.callout(1, 260, 199)
f.path("M480 199 L520 199")
f.callout(2, 500, 199)
f.path("M590 258 L590 340")
f.callout(3, 590, 299)

# Node B: a later node.
f.group(780, 90, 480, 400, "Node B", "any later node", anchor="start")
f.card("card-snap-b", 800, 140, 180, 118, "icon-service", "containersnapd", "proxy snapshotter", nv=True)
f.card("card-ctr-b", 1060, 140, 180, 118, "icon-third", "containerd", "skips download, unpack")
f.card("card-mount-b", 820, 340, 140, 118, "icon-hardware", "erofs mount", "loop device,", "read-only")
f.path("M700 199 L800 199")
f.plabel(750, 180, "HTTP :9880")
f.callout(6, 750, 199)
f.path("M1060 199 L980 199")
f.callout(8, 1020, 199)
f.path("M890 258 L890 340")
f.callout(7, 890, 299)

# Discovery.
f.card("card-disc", 740, 540, 200, 112, "icon-third", "Discovery", "mesh gossip or etcd")
f.path("M680 258 L680 596 L740 596")
f.callout(4, 680, 515)
f.path("M965 258 L965 596 L940 596")
f.callout(5, 965, 515)

y = f.legend(40, 700, [
    (1, "No peer has the layer: containersnapd delegates to overlayfs, and containerd downloads and unpacks it."),
    (2, "containerd calls containersnapd's Snapshots API (Prepare, Commit, Mounts) on /run/containersnap/snapshotter.sock. "
        "3 After a Commit, and every 30 s, containersnapd builds an erofs image of each committed layer with mkfs.erofs "
        "and records its SHA-256."),
    (4, "containersnapd advertises the layer chains it can serve. 5 On node B, Prepare of the same chain asks "
        "discovery which peers have it."),
    (6, "Node B downloads the erofs image from node A in 8 parallel range requests (or in BitTorrent pieces from "
        "every holder, when --bt-port is set) and checks its SHA-256. 7 It mounts the image through a read-only "
        "loop device. 8 Prepare answers AlreadyExists, so containerd neither downloads nor unpacks the layer."),
])
f.write(y + 14)
