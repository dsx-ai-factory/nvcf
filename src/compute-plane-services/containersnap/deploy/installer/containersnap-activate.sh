#!/bin/sh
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

# containersnap-activate: finishes a snapshotter switch once containerd runs
# with the new configuration. Installed on the host as
# /usr/local/bin/containersnap-activate and run:
#   - by containerd.service's ExecStartPost (drop-in
#     containerd.service.d/50-containersnap.conf), each time containerd
#     starts, before units ordered after it (the kubelet) start;
#   - by the installer at the end of each install or revert run.
#
# containersnap never restarts containerd: containerd has no configuration
# reload, so a changed snapshotter takes effect only when containerd next
# starts on its own (node reboot, upgrade). This script does the work that
# must happen at that moment, keyed on two markers in /etc/containerd:
#
#   containersnap-drop-pending    the configuration names containersnap.
#       Once the running containerd has the plugin, drop every cached image
#       in the k8s.io namespace: images unpacked under overlayfs cannot be
#       unpacked again under containersnap when their layer blobs were
#       discarded, and the kubelet would not pull them again on its own.
#   containersnap-revert-pending  the configuration no longer names
#       containersnap. Once the running containerd does not have the
#       plugin, drop the cached images (unpacked under containersnap), stop
#       containersnapd and remove its files. A marker whose content is
#       "keep-images" (containerd never ran with containersnap) keeps them. /var/lib/containersnap is kept
#       (docs/operate/containerd.md#remove-with-helm).
#
# Until containerd starts again, the running containerd keeps the snapshotter
# it started with and containersnapd keeps serving it.
#
# POSIX sh: it runs on the host. Never fails containerd's start: every
# outcome exits 0. ROOT prefixes the host paths (tests use a scratch tree).
# Tested by test/test_activate.sh.

ROOT=${ROOT:-}
etc=$ROOT/etc/containerd
drop_marker=$etc/containersnap-drop-pending
revert_marker=$etc/containersnap-revert-pending
PATH=$PATH:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

log() { echo "containersnap-activate: $*"; }

[ -e "$drop_marker" ] || [ -e "$revert_marker" ] || exit 0

# containerd answers shortly after its process starts; ExecStartPost runs
# as soon as it is forked.
i=0
until ctr version >/dev/null 2>&1; do
    i=$((i + 1))
    if [ "$i" -ge "${CONTAINERSNAP_ACTIVATE_WAIT:-60}" ]; then
        log "containerd did not answer; leaving the markers for its next start"
        exit 0
    fi
    sleep 1
done

# The running containerd's plugins. The whole list is read before matching
# (a pipe into grep -q can fail under SIGPIPE).
if ! plugins=$(ctr plugins ls 2>/dev/null); then
    log "ctr plugins ls failed; leaving the markers for containerd's next start"
    exit 0
fi
loaded=false
if printf '%s\n' "$plugins" | grep -E '[[:space:]]containersnap[[:space:]].*[[:space:]]ok([[:space:]]|$)' >/dev/null; then
    loaded=true
fi

drop_images() {
    images=$(ctr -n k8s.io images ls -q 2>/dev/null) || {
        log "could not list images; none dropped"
        return 0
    }
    dropped=0
    failed=0
    for img in $images; do
        if ctr -n k8s.io images rm "$img" >/dev/null 2>&1; then
            dropped=$((dropped + 1))
        else
            failed=$((failed + 1))
        fi
    done
    log "dropped $dropped cached image(s), $failed could not be removed; running containers keep their snapshots"
}

if [ -e "$drop_marker" ]; then
    if $loaded; then
        log "containerd runs with containersnap: dropping images cached under the previous snapshotter"
        drop_images
        rm -f "$drop_marker"
    else
        log "containersnap is configured; it takes effect when containerd next starts"
    fi
fi

if [ -e "$revert_marker" ]; then
    if $loaded; then
        log "revert pending; containerd still runs with containersnap until it next starts, and containersnapd keeps serving it"
    else
        log "containerd runs without containersnap: finishing the revert"
        if grep -qx keep-images "$revert_marker" 2>/dev/null; then
            log "containerd never ran with containersnap; cached images kept"
        else
            drop_images
        fi
        # --no-block: this may run inside containerd's start job, and
        # containersnapd is ordered after containerd.
        systemctl stop --no-block containersnapd.service >/dev/null 2>&1 || true
        systemctl disable --no-reload containersnapd.service >/dev/null 2>&1 || true
        rm -f "$ROOT/usr/local/bin/containersnapd" "$ROOT/usr/local/bin/mkfs.erofs" \
              "$ROOT/etc/systemd/system/containersnapd.service" \
              "$ROOT/etc/systemd/system/multi-user.target.wants/containersnapd.service" \
              "$ROOT/etc/systemd/system/containerd.service.d/50-containersnap.conf" \
              "$ROOT/usr/local/bin/containersnap-activate"
        rmdir "$ROOT/etc/systemd/system/containerd.service.d" 2>/dev/null || true
        rm -f "$revert_marker"
        log "revert complete; /var/lib/containersnap is kept"
    fi
fi
exit 0
