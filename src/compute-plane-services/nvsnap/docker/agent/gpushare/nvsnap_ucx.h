/* SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 *
 * UCX's RDMA state, released and made again (nvsnap_ucx.c), as gpushare's
 * control verbs drive it. */
#ifndef NVSNAP_UCX_H
#define NVSNAP_UCX_H
#include <stddef.h>

#define NVSNAP_UCX_HIDDEN __attribute__((visibility("hidden")))

/* UCX contexts the app holds (made through this library). */
NVSNAP_UCX_HIDDEN int nvsnap_ucx_in_use(void);
/* 1 from a release until its rebuild. */
NVSNAP_UCX_HIDDEN int nvsnap_ucx_released(void);
/* Rebuilds so far: handles from before the first are mapped from then on. */
NVSNAP_UCX_HIDDEN unsigned nvsnap_ucx_generation(void);
/* Hold new UCX work, drain within ms, destroy every UCX object. 0 with
 * "ok ..." in reply (or nothing to do, reply untouched); -1 with "err ..."
 * and nothing destroyed. */
NVSNAP_UCX_HIDDEN int nvsnap_ucx_release(char *reply, size_t n, int ms);
/* Make UCX again after a release (no-op otherwise): 0 or -1, as above. On
 * -1 new UCX work keeps waiting. */
NVSNAP_UCX_HIDDEN int nvsnap_ucx_rebuild(char *reply, size_t n);
#endif
