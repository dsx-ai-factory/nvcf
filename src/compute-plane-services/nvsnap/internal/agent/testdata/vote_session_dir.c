// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

/* Drives the tool's multi-node vote in a session directory: argv[1] is the
 * directory. Exits with node_vote's result plus 10 (11 for "go"). */
#define main nvsnap_gpu_suspend_main
#include "nvsnap-gpu-suspend.c"
#undef main

int main(int argc, char **argv)
{
    if (argc != 2) return 2;
    fabric_dir = argv[1];
    return 10 + node_vote(1, 1, now_ms() + 2000);
}
