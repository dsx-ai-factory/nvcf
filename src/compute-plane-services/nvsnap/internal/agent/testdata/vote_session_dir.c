// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

/* Drives the tool's multi-node vote in a session directory: argv[1] is the
 * directory. Exits with node_vote's result plus 10 (11 for "go"). With
 * VOTE_SWAP set, another file replaces the vote's temporary file just
 * before it is renamed into place, as the session's owner could. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int vote_test_renameat(int olddirfd, const char *oldpath, int newdirfd, const char *newpath)
{
    if (getenv("VOTE_SWAP") && strcmp(oldpath, "q.tmp") == 0) {
        unlinkat(olddirfd, "q.tmp", 0);
        int fd = openat(olddirfd, "q.tmp", O_WRONLY | O_CREAT | O_EXCL, 0644);
        if (fd >= 0) {
            ssize_t __attribute__((unused)) w = write(fd, "1 ok\n", 5);
            close(fd);
        }
    }
    return renameat(olddirfd, oldpath, newdirfd, newpath);
}

#define renameat vote_test_renameat
#define main nvsnap_gpu_suspend_main
#include "nvsnap-gpu-suspend.c"
#undef main

int main(int argc, char **argv)
{
    if (argc != 2) return 2;
    fabric_dir = argv[1];
    return 10 + node_vote(1, 1, now_ms() + 2000);
}
