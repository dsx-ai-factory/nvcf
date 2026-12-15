#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""docs/figures/containersnap-crio.svg: CRI-O mode on two nodes, the first to
pull an image and a later one whose pull reuses layers from a peer.

Sources: src/crio/mod.rs (the 30 s pass, the trigger's handling of a manifest
request), src/crio/trigger.rs (the mirror on 127.0.0.1:19890, always 404),
src/crio/build.rs (erofs builds of pulled images' layers, image documents),
src/crio/rostore.rs and src/crio/storage.rs (the read-only containers/storage
store), src/crio/mounts.rs (erofs mounts), src/peerfetch.rs (download and
SHA-256 check), deploy/update_crio_config.py (storage.conf
additionalimagestores and the registries.conf drop-in).
"""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from figlib import Fig  # noqa: E402

f = Fig(
    "containersnap-crio", 1300, 900,
    "containersnap with CRI-O",
    "containersnapd keeps a read-only containers/storage store that CRI-O lists as an additional image store, and a "
    "registry mirror on 127.0.0.1 that CRI-O asks first for each covered registry. On the first node to pull an image, "
    "containersnapd builds an erofs image of each layer CRI-O unpacked and advertises it. On a later node, the "
    "mirror request makes containersnapd fetch those erofs images from the peer and publish them in its store; it "
    "answers 404, and CRI-O reuses the published layers instead of downloading them.",
    "One containersnapd per node, a host systemd service. Images are used as pushed.",
)

f.card("card-registry", 40, 140, 190, 118, "icon-third", "Image registry", "layers pulled once")

# Node A: the first to pull.
f.group(270, 90, 450, 400, "Node A", "the first node to pull the image")
f.card("card-crio-a", 290, 140, 190, 118, "icon-third", "CRI-O", "pull and unpack")
f.card("card-snap-a", 520, 140, 180, 118, "icon-service", "containersnapd", "builds, serves, advertises", nv=True)
f.card("card-store-a", 300, 340, 170, 118, "icon-data", "containers/storage", "CRI-O's layers")
f.card("card-erofs-a", 530, 340, 130, 118, "icon-data", "erofs images", "and image", "documents")
f.path("M290 199 L230 199")
f.callout(1, 260, 199)
f.path("M385 258 L385 340")
f.callout(2, 385, 299)
f.path("M470 399 L530 399")
f.callout(3, 500, 399)

# Node B: a later node.
f.group(780, 90, 480, 400, "Node B", "any later node")
f.card("card-snap-b", 800, 140, 180, 118, "icon-service", "containersnapd", "pull trigger :19890", nv=True)
f.card("card-crio-b", 1060, 140, 180, 118, "icon-third", "CRI-O", "reuses published layers")
f.card("card-ro-b", 830, 340, 120, 118, "icon-hardware", "Read-only store", "erofs mounts")
f.path("M700 199 L800 199")
f.plabel(750, 180, "HTTP :9880")
f.callout(6, 750, 199)
f.path("M1060 199 L980 199")
f.callout(5, 1020, 199)
f.path("M890 258 L890 340")
f.callout(7, 890, 299)
f.path("M1150 258 L1150 399 L950 399")
f.callout(8, 1150, 330)

# Discovery.
f.card("card-disc", 715, 540, 200, 112, "icon-third", "Discovery", "mesh gossip or etcd")
f.path("M680 258 L680 596 L715 596")
f.callout(4, 680, 515)
f.path("M815 258 L815 540")

y = f.legend(40, 700, [
    (1, "CRI-O pulls the image from the registry; the mirror on 127.0.0.1:19890 is asked first, finds no peer and "
        "answers 404. 2 CRI-O unpacks the layers into its own store."),
    (3, "Every 30 s containersnapd builds an erofs image of each layer of the images pulled while it ran, and an "
        "image document listing the image's layers. 4 It advertises them under the layer chain IDs and an image key."),
    (5, "On node B, CRI-O asks the mirror for the manifest first; containersnapd uses the request only as a signal. "
        "It asks discovery which peer has the image, then 6 downloads the image document and each missing erofs "
        "image from that peer and checks its SHA-256."),
    (7, "containersnapd mounts the erofs images and publishes them as layers of its read-only store, then answers "
        "404. 8 CRI-O gets the manifest from the next mirror or the registry and reuses every published layer; it "
        "downloads only the rest."),
])
f.write(y + 14)
