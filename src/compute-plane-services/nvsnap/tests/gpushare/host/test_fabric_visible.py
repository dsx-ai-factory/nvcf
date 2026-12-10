#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
"""libnvsnap_gpushare never hides fabric handle support from the workload;
what it cannot checkpoint is refused instead, with the reason.

No GPU: a probe program includes gpushare.c and calls its wrappers and
"quiesce" directly, against a stub driver that reports fabric handle
support, hands out allocations backed by host memory and counts the calls
that would change them. The test checks that

  * the workload reads CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED as
    the driver reports it, with or without NVSNAP_GPUSHARE_FABRIC, and a
    fabric-capable cuMemCreate or cuMulticastCreate reaches the driver;
  * a process that creates fabric-capable memory or a fabric multicast
    object on its own node quiesces as before, with or without
    NVSNAP_GPUSHARE_FABRIC (one pod's fabric use is restored by "load");
  * without NVSNAP_GPUSHARE_FABRIC=1, "quiesce" refuses a fabric import whose
    exporter is not on this node (another node's memory, which only the
    fabric session re-imports), with a reply that names that cause and is
    not "busy" (the tool does not retry it); the gates open again and the
    process's memory is neither unmapped, released nor changed. On the
    fabric path the same import quiesces;
  * "quiesce" refuses memory exported as a fabric handle that "load" could
    not export again: an allocation mapped at more than one address, which
    replace_alloc does not replace (NOT_SUPPORTED), or host memory no GPU
    maps, which "release" does not save either, or device memory no GPU
    has access to, which "release" cannot copy. The reply names that cause
    and is not "busy"; the gates open again and the memory is neither
    unmapped, released nor changed. "release" checks again before it
    changes anything: an alias the app maps after "quiesce" is refused
    there, and the rollback's "load" exports the memory as it is. With two
    exports on a GPU with no free memory, the rollback after a "release"
    that dropped nothing allocates nothing, and after a "release" that saved
    one and then failed it re-creates only that one. Memory exported as a
    fabric handle and mapped once quiesces;
  * an export is tracked by its allocation, not its address: when the app
    moves the exporter's mapping to another address, its own import of
    that export is mapped again by "remap" (not taken as freed), and an
    exported allocation the app unmaps but still holds is refused at
    "quiesce";
  * a process with no fabric use quiesces as before.

Run: python3 -I tests/gpushare/host/test_fabric_visible.py
(CUDA_INC names the directory with cuda.h; default /usr/local/cuda/include.)
"""

import os
import shutil
import subprocess
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.normpath(os.path.join(HERE, "../../../docker/agent/gpushare"))
CUDA_INC = os.environ.get("CUDA_INC", "/usr/local/cuda/include")

STUB = r"""
#include <stdlib.h>
#include <string.h>
#include <cuda.h>
/* Each allocation is host memory; the probe reads it back. */
#define NH 16
unsigned char *stub_mem[NH + 1];
CUmemAllocationProp stub_prop[NH + 1];
CUdeviceptr stub_va[NH + 1];
CUdeviceptr stub_va2[NH + 1];  /* a second address (the app moved its mapping) */
int stub_creates, stub_unmaps, stub_releases, stub_retains, stub_mc_creates;
unsigned stub_last_types;
/* The newest allocation mapped at va (0: none). */
static int stub_at(CUdeviceptr va)
{
    for (int i = NH; i >= 1; i--)
        if ((stub_va[i] && stub_va[i] == va) || (stub_va2[i] && stub_va2[i] == va)) return i;
    return 0;
}
CUresult cuInit(unsigned f) { (void)f; return 0; }
CUresult cuGetErrorName(CUresult r, const char **s) { (void)r; *s = "stub"; return 0; }
/* STUB_NDEV GPUs (default 1). */
CUresult cuDeviceGetCount(int *n) { *n = getenv("STUB_NDEV") ? atoi(getenv("STUB_NDEV")) : 1; return 0; }
CUresult cuDevicePrimaryCtxGetState(CUdevice d, unsigned *f, int *a) { (void)d; *f = 0; *a = 1; return 0; }
CUresult cuDevicePrimaryCtxRetain(CUcontext *c, CUdevice d) { (void)d; *c = (CUcontext)1; return 0; }
CUresult cuDevicePrimaryCtxRelease(CUdevice d) { (void)d; return 0; }
CUresult cuCtxPushCurrent(CUcontext c) { (void)c; return 0; }
CUresult cuCtxPopCurrent(CUcontext *c) { *c = (CUcontext)1; return 0; }
CUresult cuCtxSynchronize(void) { return 0; }
CUresult cuDeviceGetAttribute(int *v, CUdevice_attribute a, CUdevice d)
{
    (void)d;
    *v = a == CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED;
    return 0;
}
CUresult cuMemCreate(CUmemGenericAllocationHandle *h, size_t size, const CUmemAllocationProp *p,
                     unsigned long long f)
{
    (void)f;
    /* STUB_MAX_CREATES: the GPU's memory holds that many allocations. */
    const char *cap = getenv("STUB_MAX_CREATES");
    if (stub_creates >= NH || (cap && stub_creates >= atoi(cap))) return CUDA_ERROR_OUT_OF_MEMORY;
    stub_last_types = p->requestedHandleTypes;
    stub_mem[++stub_creates] = calloc(1, size);
    stub_prop[stub_creates] = *p;
    *h = (CUmemGenericAllocationHandle)stub_creates;
    return 0;
}
CUresult cuMulticastCreate(CUmemGenericAllocationHandle *h, const CUmulticastObjectProp *p)
{
    stub_last_types = p->handleTypes;
    *h = (CUmemGenericAllocationHandle)(100 + ++stub_mc_creates);
    return 0;
}
/* A fabric handle names the allocation it was exported from (its bytes:
 * 0x40 + handle): importing it gives 200 + that handle, and a mapping of
 * the import reads that allocation (stub_imp_read). Other imports: 200. */
CUresult cuMemImportFromShareableHandle(CUmemGenericAllocationHandle *h, void *os, CUmemAllocationHandleType t)
{
    int k = t == CU_MEM_HANDLE_TYPE_FABRIC ? ((unsigned char *)os)[0] - 0x40 : 0;
    *h = 200 + (k >= 1 && k <= NH ? k : 0);
    return 0;
}
/* Mappings of imports, newest last; an unmap drops those at its address. */
static CUdeviceptr stub_imp_va[64];
static int stub_imp_k[64], stub_nimp;
/* The first byte the import mapped at va reads, -1 when none is mapped. */
int stub_imp_read(CUdeviceptr va)
{
    for (int i = stub_nimp - 1; i >= 0; i--)
        if (stub_imp_va[i] == va) return stub_imp_k[i] ? stub_mem[stub_imp_k[i]][0] : -1;
    return -1;
}
CUresult cuMemExportToShareableHandle(void *sh, CUmemGenericAllocationHandle h, CUmemAllocationHandleType t,
                                      unsigned long long f)
{
    (void)t; (void)f;
    memset(sh, 0x40 + (int)h, sizeof(CUmemFabricHandle));
    return 0;
}
CUresult cuMemGetAllocationPropertiesFromHandle(CUmemAllocationProp *p, CUmemGenericAllocationHandle h)
{
    if (h < 1 || h > NH) return CUDA_ERROR_INVALID_VALUE;
    *p = stub_prop[h];
    return 0;
}
CUresult cuMemRetainAllocationHandle(CUmemGenericAllocationHandle *h, void *va)
{
    int i = stub_at((CUdeviceptr)va);
    if (!i) return CUDA_ERROR_INVALID_VALUE;
    *h = i;
    stub_retains++;
    return 0;
}
/* GPUs have read-write access to every mapping, unless STUB_NOACCESS is
 * set, or STUB_ACCESS_ONLY names the one GPU that has; host locations
 * never do. */
CUresult cuMemGetAccess(unsigned long long *f, const CUmemLocation *l, CUdeviceptr va)
{
    (void)va;
    const char *only = getenv("STUB_ACCESS_ONLY");
    *f = l->type == CU_MEM_LOCATION_TYPE_DEVICE && !getenv("STUB_NOACCESS") && (!only || atoi(only) == l->id)
         ? CU_MEM_ACCESS_FLAGS_PROT_READWRITE : CU_MEM_ACCESS_FLAGS_PROT_NONE;
    return 0;
}
CUresult cuMemMap(CUdeviceptr va, size_t s, size_t o, CUmemGenericAllocationHandle h, unsigned long long f)
{
    (void)s; (void)o; (void)f;
    if (h >= 200 && h <= 200 + NH && stub_nimp < 64) stub_imp_va[stub_nimp] = va, stub_imp_k[stub_nimp++] = h - 200;
    if (h >= 1 && h <= NH && !stub_va[h]) stub_va[h] = va;
    else if (h >= 1 && h <= NH && stub_va[h] != va && !stub_va2[h]) stub_va2[h] = va;
    return 0;
}
CUresult cuMemUnmap(CUdeviceptr va, size_t s)
{
    (void)s;
    for (int i = 0; i < stub_nimp; i++)
        if (stub_imp_va[i] == va) stub_imp_va[i] = 0;
    stub_unmaps++;
    return 0;
}
CUresult cuMemRelease(CUmemGenericAllocationHandle h) { (void)h; stub_releases++; return 0; }
CUresult cuMemSetAccess(CUdeviceptr va, size_t s, const CUmemAccessDesc *d, size_t n)
{
    (void)va; (void)s; (void)d; (void)n;
    return 0;
}
CUresult cuMemAddressReserve(CUdeviceptr *va, size_t s, size_t a, CUdeviceptr f, unsigned long long g)
{
    (void)s; (void)a; (void)f; (void)g;
    *va = 0x70000000;
    return 0;
}
CUresult cuMemAddressFree(CUdeviceptr va, size_t s) { (void)va; (void)s; return 0; }
/* STUB_DTOH_FAIL: the copy out of the allocation mapped at that address
 * (hex) fails, as a GPU fault would. */
CUresult cuMemcpyDtoH_v2(void *dst, CUdeviceptr va, size_t n)
{
    const char *bad = getenv("STUB_DTOH_FAIL");
    int i = stub_at(va);
    if (!i || (bad && strtoull(bad, NULL, 16) == va)) return CUDA_ERROR_LAUNCH_FAILED;
    memcpy(dst, stub_mem[i], n);
    return 0;
}
CUresult cuMemcpyHtoD_v2(CUdeviceptr va, const void *src, size_t n)
{
    int i = stub_at(va);
    if (!i) return CUDA_ERROR_INVALID_VALUE;
    memcpy(stub_mem[i], src, n);
    return 0;
}
CUresult cuMemcpyDtoD_v2(CUdeviceptr d, CUdeviceptr s, size_t n)
{
    int a = stub_at(d), b = stub_at(s);
    if (!a || !b) return CUDA_ERROR_INVALID_VALUE;
    memcpy(stub_mem[a], stub_mem[b], n);
    return 0;
}
"""

PROBE = r"""
#define _GNU_SOURCE
#include "gpushare.c"
#include <sys/wait.h>

extern unsigned char *stub_mem[];
int stub_imp_read(CUdeviceptr va);
extern int stub_creates, stub_unmaps, stub_releases, stub_retains;
extern unsigned stub_last_types;

#define SZ (2u << 20)

static void quiesce(void)
{
    char rep[512];
    do_quiesce(rep, sizeof(rep));
    printf("quiesce=%s\n", rep[0] ? rep : "ok");
    printf("gates_closed=%d\n", lgate.closed | mgate.closed);
}

/* An allocation of the given handle types, mapped and filled. */
static CUmemGenericAllocationHandle alloc_at(CUmemAllocationHandleType types, CUdeviceptr va, CUmemLocationType loc)
{
    CUmemAllocationProp p = { .type = CU_MEM_ALLOCATION_TYPE_PINNED, .requestedHandleTypes = types,
                              .location = { .type = loc, .id = 0 } };
    CUmemGenericAllocationHandle h = 0;
    CUresult r = w_mem_create(&h, SZ, &p, 0);
    printf("create=%d types=%#x\n", (int)r, stub_last_types);
    if (r != CUDA_SUCCESS) exit(0);
    if (w_map(va, SZ, 0, h, 0) != CUDA_SUCCESS) exit(3);
    memset(stub_mem[stub_creates], 0x5a, SZ);
    return h;
}

static CUmemGenericAllocationHandle alloc(CUmemAllocationHandleType types, CUdeviceptr va)
{
    return alloc_at(types, va, CU_MEM_LOCATION_TYPE_DEVICE);
}

static void untouched(int k)
{
    size_t same = 0;
    for (size_t i = 0; i < SZ; i++) same += stub_mem[k][i] == 0x5a;
    /* A reference retained and released again changes nothing. */
    printf("untouched=%d unmaps=%d releases=%d creates=%d\n", same == SZ, stub_unmaps, stub_releases - stub_retains,
           stub_creates);
}

int main(int argc, char **argv)
{
    const char *c = argc > 1 ? argv[1] : "";
    if (!strcmp(c, "attr")) {
        int v = -1;
        /* As the app calls it: through whatever the library exports. */
        CUresult r = cuDeviceGetAttribute(&v, CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED, 0);
        printf("attr=%d r=%d\n", v, (int)r);
        return 0;
    }
    if (!strcmp(c, "fabric") || !strcmp(c, "plain")) {
        int fab = !strcmp(c, "fabric");
        alloc(fab ? CU_MEM_HANDLE_TYPE_FABRIC : CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR, 0x10000000);
        quiesce();
        untouched(1);
        return 0;
    }
    if (!strcmp(c, "mc")) {
        CUmulticastObjectProp p = { .numDevices = 1, .size = SZ, .handleTypes = CU_MEM_HANDLE_TYPE_FABRIC };
        CUmemGenericAllocationHandle h = 0;
        CUresult r = w_mc_create(&h, &p);
        printf("create=%d types=%#x\n", (int)r, stub_last_types);
        if (r != CUDA_SUCCESS) return 0;
        quiesce();
        return 0;
    }
    if (!strcmp(c, "export") || !strcmp(c, "alias") || !strcmp(c, "hostnuma")) {
        /* Memory exported as a fabric handle; "alias": also mapped at a
         * second address; "hostnuma": host memory no GPU maps. */
        CUmemGenericAllocationHandle h = alloc_at(CU_MEM_HANDLE_TYPE_FABRIC, 0x10000000,
            strcmp(c, "hostnuma") ? CU_MEM_LOCATION_TYPE_DEVICE : CU_MEM_LOCATION_TYPE_HOST_NUMA);
        if (!strcmp(c, "alias") && w_map(0x20000000, SZ, 0, h, 0) != CUDA_SUCCESS) exit(3);
        CUmemFabricHandle fh;
        CUresult r = w_export(&fh, h, CU_MEM_HANDLE_TYPE_FABRIC, 0);
        printf("export=%d\n", (int)r);
        quiesce();
        untouched(1);
        if (strcmp(c, "export")) {
            /* What "load" would do with it (see do_load). */
            int k = -1;
            for (int l = 0; k < 0 && l < n_lmaps; l++)
                if (lmaps[l].va == 0x10000000) k = l;
            printf("replace=%d\n", k < 0 ? -1 : (int)replace_alloc(k));
        }
        return 0;
    }
    if (!strcmp(c, "late_alias")) {
        /* Mapped a second time after "quiesce", before "release"; the
         * tool then rolls back with "load". */
        CUmemGenericAllocationHandle h = alloc(CU_MEM_HANDLE_TYPE_FABRIC, 0x10000000);
        CUmemFabricHandle fh;
        printf("export=%d\n", (int)w_export(&fh, h, CU_MEM_HANDLE_TYPE_FABRIC, 0));
        quiesce();
        if (w_map(0x20000000, SZ, 0, h, 0) != CUDA_SUCCESS) exit(3);
        char rep[512];
        do_release(rep, sizeof(rep), NULL);
        printf("release=%s\n", rep[0] ? rep : "ok");
        untouched(1);
        do_load(rep, sizeof(rep), NULL);
        printf("load=%s\n", rep);
        return 0;
    }
    if (!strcmp(c, "two_late_alias") || !strcmp(c, "two_partial")) {
        /* Two allocations exported as fabric handles, on a GPU with room
         * for no more (STUB_MAX_CREATES), then a "release" that fails and
         * the tool's rollback "load". "two_late_alias": the first is mapped
         * again after "quiesce", so "release" refuses before it drops
         * anything. "two_partial": "release" saves and frees the first,
         * then fails to copy the second (STUB_DTOH_FAIL). */
        CUmemGenericAllocationHandle h1 = alloc(CU_MEM_HANDLE_TYPE_FABRIC, 0x10000000);
        CUmemGenericAllocationHandle h2 = alloc(CU_MEM_HANDLE_TYPE_FABRIC, 0x30000000);
        memset(stub_mem[2], 0x5a, SZ);
        CUmemFabricHandle fh;
        printf("export=%d", (int)w_export(&fh, h1, CU_MEM_HANDLE_TYPE_FABRIC, 0));
        printf(" export2=%d\n", (int)w_export(&fh, h2, CU_MEM_HANDLE_TYPE_FABRIC, 0));
        quiesce();
        if (!strcmp(c, "two_late_alias") && w_map(0x20000000, SZ, 0, h1, 0) != CUDA_SUCCESS) exit(3);
        char rep[512];
        do_release(rep, sizeof(rep), NULL);
        printf("release=%s\n", rep[0] ? rep : "ok");
        size_t same = 0;
        for (size_t i = 0; i < SZ; i++) same += stub_mem[2][i] == 0x5a;
        printf("second_untouched=%d\n", same == SZ);
        do_load(rep, sizeof(rep), NULL);
        printf("load=%s\n", rep);
        /* Both addresses map the app's memory, with its contents. */
        int k1 = -1, k2 = -1;
        for (int l = 0; l < n_lmaps; l++) {
            if (lmaps[l].va == 0x10000000) k1 = l;
            if (lmaps[l].va == 0x30000000) k2 = l;
        }
        size_t s1 = 0, s2 = 0;
        for (size_t i = 0; k1 >= 0 && k2 >= 0 && i < SZ; i++) {
            s1 += stub_mem[lmaps[k1].h][i] == 0x5a;
            s2 += stub_mem[lmaps[k2].h][i] == 0x5a;
        }
        printf("after_load creates=%d h1=%d h2=%d contents=%d\n", stub_creates, k1 < 0 ? -1 : (int)lmaps[k1].h,
               k2 < 0 ? -1 : (int)lmaps[k2].h, s1 == SZ && s2 == SZ);
        return 0;
    }
    if (!strcmp(c, "lease_refused")) {
        /* The tool (a child here) holds the launches, quiesces, and
         * sends "release" over the control socket; the app maps an alias
         * of its fabric export in between, so release refuses before it
         * changes anything. The tool then exits without a rollback: its
         * lease must still reopen the gates. */
        CUmemGenericAllocationHandle h = alloc(CU_MEM_HANDLE_TYPE_FABRIC, 0x10000000);
        CUmemFabricHandle fh;
        printf("export=%d\n", (int)w_export(&fh, h, CU_MEM_HANDLE_TYPE_FABRIC, 0));
        fflush(stdout);
        start_ctl();
        int up[2], down[2];
        if (pipe(up) || pipe(down)) return 3;
        pid_t k = fork();
        if (!k) {
            char b, rep[512] = "", r2[512] = "";
            int ok = request(getppid(), "hold", -1, rep, sizeof(rep), NULL) == 0 && !strcmp(rep, "ok held") &&
                     request(getppid(), "quiesce", -1, r2, sizeof(r2), NULL) == 0 && !strcmp(r2, "ok quiesced");
            if (write(up[1], ok ? "1" : "0", 1) != 1 || read(down[0], &b, 1) != 1) _exit(1);
            request(getppid(), "release", -1, rep, sizeof(rep), NULL);
            if (write(up[1], strstr(rep, "mapped at 2 addresses") ? "r" : "x", 1) != 1) _exit(1);
            _exit(0);
        }
        char b = 0, rel = 0;
        if (read(up[0], &b, 1) != 1) return 4;
        if (w_map(0x20000000, SZ, 0, h, 0) != CUDA_SUCCESS) return 3;
        if (write(down[1], "x", 1) != 1 || read(up[0], &rel, 1) != 1) return 5;
        waitpid(k, NULL, 0);
        for (int i = 0; i < 300 && (lgate.closed | mgate.closed); i++) usleep(10000);
        printf("quiesced=%c release_refused=%d closed_after_exit=%d\n", b, rel == 'r', lgate.closed | mgate.closed);
        return 0;
    }
    if (!strcmp(c, "moved") || !strcmp(c, "moved_mapfirst") || !strcmp(c, "unmapped") || !strcmp(c, "tempref") ||
        !strcmp(c, "relretain")) {
        /* Hostile app: exports an allocation as a fabric handle, imports
         * its own export and maps it, then moves the exporter's mapping
         * to another address: unmaps it and maps it again there
         * ("moved"), or maps it there first ("moved_mapfirst"), or only
         * unmaps it, still holding the handle ("unmapped"). Or it moves
         * it with a temporary reference: retains one, unmaps, releases
         * the temporary one and maps its own handle again ("tempref");
         * or, having released its own handle while mapped, retains one,
         * unmaps and maps the retained one there ("relretain"). Then a
         * checkpoint: quiesce, release, load, remap. */
        CUmemGenericAllocationHandle h = alloc(CU_MEM_HANDLE_TYPE_FABRIC, 0x10000000), ih = 0;
        CUmemFabricHandle fh;
        printf("export=%d\n", (int)w_export(&fh, h, CU_MEM_HANDLE_TYPE_FABRIC, 0));
        printf("import=%d\n", (int)w_import(&ih, &fh, CU_MEM_HANDLE_TYPE_FABRIC));
        if (w_map(0x50000000, SZ, 0, ih, 0) != CUDA_SUCCESS) exit(3);
        if (!strcmp(c, "moved_mapfirst") && w_map(0x30000000, SZ, 0, h, 0) != CUDA_SUCCESS) exit(3);
        if (!strcmp(c, "tempref") || !strcmp(c, "relretain")) {
            CUmemGenericAllocationHandle t = 0;
            if (c[0] == 'r' && w_release(h) != CUDA_SUCCESS) exit(3);
            if (w_retain(&t, (void *)0x10000000) != CUDA_SUCCESS) exit(3);
            if (w_unmap(0x10000000, SZ) != CUDA_SUCCESS) exit(3);
            if (c[0] == 't' && w_release(t) != CUDA_SUCCESS) exit(3);
            if (w_map(0x30000000, SZ, 0, c[0] == 't' ? h : t, 0) != CUDA_SUCCESS) exit(3);
        } else if (w_unmap(0x10000000, SZ) != CUDA_SUCCESS) exit(3);
        if (!strcmp(c, "moved") && w_map(0x30000000, SZ, 0, h, 0) != CUDA_SUCCESS) exit(3);
        quiesce();
        if (!strcmp(c, "unmapped")) return 0;
        char rep[512];
        do_release(rep, sizeof(rep), NULL);
        printf("release=%s\n", rep[0] ? rep : "ok");
        do_load(rep, sizeof(rep), NULL);
        printf("load=%s\n", rep);
        do_remap(rep, sizeof(rep), NULL);
        printf("remap=%s\n", rep);
        int gone = 0, down = 0;
        for (int j = 0; j < n_maps; j++) gone += maps[j].gone, down += maps[j].down;
        printf("import_maps=%d gone=%d down=%d sentinel=%d\n", n_maps, gone, down, stub_imp_read(0x50000000) == 0x5a);
        return 0;
    }
    if (!strcmp(c, "import")) {
        CUmemFabricHandle fh;
        memset(&fh, 0x7e, sizeof(fh));
        CUmemGenericAllocationHandle h = 0;
        alloc(CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR, 0x10000000);
        CUresult r = w_import(&h, &fh, CU_MEM_HANDLE_TYPE_FABRIC);
        printf("import=%d\n", (int)r);
        quiesce();
        untouched(1);
        return 0;
    }
    return 2;
}
"""


class FabricVisible(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not shutil.which("gcc") or not os.path.exists(os.path.join(CUDA_INC, "cuda.h")):
            raise unittest.SkipTest("needs gcc and cuda.h (CUDA_INC)")
        cls.tmp = tempfile.mkdtemp()
        for name, text in (("stub.c", STUB), ("probe.c", PROBE)):
            with open(os.path.join(cls.tmp, name), "w") as f:
                f.write(text)
        subprocess.run(["gcc", "-shared", "-fPIC", "-I", CUDA_INC, "-o", os.path.join(cls.tmp, "libcuda.so.1"),
                        os.path.join(cls.tmp, "stub.c")], check=True)
        subprocess.run(["gcc", "-O2", "-I", SRC, "-I", CUDA_INC, "-o", os.path.join(cls.tmp, "probe"),
                        os.path.join(cls.tmp, "probe.c"), os.path.join(cls.tmp, "libcuda.so.1"),
                        "-Wl,-rpath," + cls.tmp, "-ldl", "-lpthread"], check=True)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def probe(self, case, fabric=None, noaccess=False, stub_env=None):
        env = {k: v for k, v in os.environ.items() if k not in ("NVSNAP_GPUSHARE_FABRIC", "STUB_NOACCESS")
               and not k.startswith("STUB_")}
        if fabric is not None:
            env["NVSNAP_GPUSHARE_FABRIC"] = fabric
        if noaccess:
            env["STUB_NOACCESS"] = "1"
        env.update(stub_env or {})
        p = subprocess.run([os.path.join(self.tmp, "probe"), case], capture_output=True, text=True, timeout=60,
                           env=env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        out = {}
        for line in p.stdout.splitlines():
            key = line.split("=", 1)[0]
            if key in ("quiesce", "release", "load"):
                out[key] = line[len(key) + 1:]
                continue
            out.update(kv.split("=", 1) for kv in line.split() if "=" in kv)
        out["log"] = p.stderr
        return out

    def test_attribute_reads_as_the_driver_reports(self):
        for fabric in (None, "0", "1"):
            out = self.probe("attr", fabric)
            self.assertEqual((out["attr"], out["r"]), ("1", "0"), "NVSNAP_GPUSHARE_FABRIC=%s: %s" % (fabric, out))
        self.assertNotIn("hiding fabric", out["log"])

    def test_fabric_allocation_reaches_the_driver_and_quiesces(self):
        for fabric in (None, "1"):
            out = self.probe("fabric", fabric)
            self.assertEqual(out["create"], "0", "the fabric cuMemCreate must reach the driver: %s" % out)
            self.assertTrue(int(out["types"], 16) & 0x8, out)  # CU_MEM_HANDLE_TYPE_FABRIC
            self.assertEqual(out["quiesce"], "ok quiesced", out)
            self.assertEqual((out["untouched"], out["unmaps"], out["releases"]), ("1", "0", "0"), out)

    def test_fabric_multicast_reaches_the_driver_and_quiesces(self):
        for fabric in (None, "1"):
            out = self.probe("mc", fabric)
            self.assertEqual(out["create"], "0", out)
            self.assertTrue(int(out["types"], 16) & 0x8, out)
            self.assertEqual(out["quiesce"], "ok quiesced", out)

    def test_remote_fabric_import_refused_off_the_fabric_path(self):
        out = self.probe("import")
        q = out["quiesce"]
        self.assertEqual(out["import"], "0", out)
        self.assertTrue(q.startswith("err fabric handle import of handle "), out)
        self.assertIn("no exporter on this node", q)
        self.assertIn("NVSNAP_GPUSHARE_FABRIC=1", q)
        self.assertEqual(out["gates_closed"], "0", "a refused quiesce must let the app run on")
        self.assertEqual((out["untouched"], out["unmaps"], out["releases"], out["creates"]), ("1", "0", "0", "1"), out)

    def test_remote_fabric_import_quiesces_on_the_fabric_path(self):
        self.assertEqual(self.probe("import", "1")["quiesce"], "ok quiesced")

    def test_aliased_fabric_export_refused_at_quiesce(self):
        for fabric in (None, "1"):
            out = self.probe("alias", fabric)
            q = out["quiesce"]
            self.assertEqual(out["export"], "0", out)
            self.assertEqual(out["replace"], "801", "load cannot replace it (NOT_SUPPORTED): %s" % out)
            self.assertTrue(q.startswith("err fabric handle export of allocation "), out)
            self.assertIn("mapped at 2 addresses", q)
            self.assertNotIn("busy", q)
            self.assertEqual(out["gates_closed"], "0", "a refused quiesce must let the app run on")
            self.assertEqual((out["untouched"], out["unmaps"], out["releases"], out["creates"]),
                             ("1", "0", "0", "1"), out)

    def test_unsaved_host_fabric_export_refused_at_quiesce(self):
        for fabric in (None, "1"):
            out = self.probe("hostnuma", fabric, noaccess=True)
            q = out["quiesce"]
            self.assertEqual(out["export"], "0", out)
            self.assertEqual(out["replace"], "801", "load cannot replace it (NOT_SUPPORTED): %s" % out)
            self.assertTrue(q.startswith("err fabric handle export of allocation "), out)
            self.assertIn("not device memory", q)
            self.assertEqual(out["gates_closed"], "0", "a refused quiesce must let the app run on")
            self.assertEqual((out["untouched"], out["unmaps"], out["releases"], out["creates"]),
                             ("1", "0", "0", "1"), out)

    def test_fabric_export_no_gpu_can_access_refused_at_quiesce(self):
        for fabric in (None, "1"):
            out = self.probe("export", fabric, noaccess=True)
            q = out["quiesce"]
            self.assertTrue(q.startswith("err fabric handle export of allocation "), out)
            self.assertIn("no GPU has access to it", q)
            self.assertEqual(out["gates_closed"], "0", "a refused quiesce must let the app run on")
            self.assertEqual((out["untouched"], out["unmaps"], out["releases"]), ("1", "0", "0"), out)

    def test_alias_mapped_after_quiesce_refused_at_release_and_rolls_back(self):
        out = self.probe("late_alias")
        self.assertEqual(out["quiesce"], "ok quiesced", out)
        r = out["release"]
        self.assertTrue(r.startswith("err fabric handle export of allocation "), out)
        self.assertIn("mapped at 2 addresses", r)
        self.assertEqual((out["untouched"], out["unmaps"], out["releases"]), ("1", "0", "0"),
                         "a refused release must change nothing: %s" % out)
        self.assertTrue(out["load"].startswith("ok loaded"), "the rollback's load must succeed: %s" % out)

    def test_two_exports_late_alias_rollback_allocates_nothing(self):
        # The GPU has room for the app's two allocations and no more: a
        # rollback after a release that dropped nothing must not allocate.
        out = self.probe("two_late_alias", stub_env={"STUB_MAX_CREATES": "2"})
        self.assertEqual((out["export"], out["export2"], out["quiesce"]), ("0", "0", "ok quiesced"), out)
        r = out["release"]
        self.assertTrue(r.startswith("err fabric handle export of allocation 0x10000000 "), out)
        self.assertIn("mapped at 2 addresses", r)
        self.assertEqual(out["second_untouched"], "1", out)
        self.assertTrue(out["load"].startswith("ok loaded 0 allocation(s)"),
                        "the rollback's load must not replace what release never dropped: %s" % out)
        self.assertEqual((out["creates"], out["h1"], out["h2"], out["contents"]), ("2", "1", "2", "1"), out)

    def test_partial_release_rollback_replaces_only_what_was_dropped(self):
        # Release saves and frees the first export, then fails on the
        # second: the rollback re-creates the first (one allocation, room
        # for which the free left) and leaves the second as it is.
        out = self.probe("two_partial", stub_env={"STUB_MAX_CREATES": "3", "STUB_DTOH_FAIL": "30000000"})
        self.assertEqual((out["export"], out["export2"], out["quiesce"]), ("0", "0", "ok quiesced"), out)
        self.assertTrue(out["release"].startswith("err release: save app allocation: "), out)
        self.assertEqual(out["second_untouched"], "1", out)
        self.assertTrue(out["load"].startswith("ok loaded 1 allocation(s)"),
                        "the rollback's load must re-create only the dropped allocation: %s" % out)
        self.assertEqual((out["creates"], out["h1"], out["h2"], out["contents"]), ("3", "3", "2", "1"), out)

    def test_exporter_mapping_moved_keeps_the_import(self):
        # Hostile app: it imports its own fabric export, then moves the
        # exporter's mapping to another address. The allocation is live;
        # before, its id went with the old address, and remap took the
        # import's memory as freed: it reported success with the import
        # left unmapped ("gone"). Invariant 9: an id names the allocation.
        # "tempref": a retain before the unmap and its release after it.
        # After the restore the import must read the exporter's original
        # contents (0x5a), not only be mapped.
        for case in ("moved", "moved_mapfirst", "tempref"):
            out = self.probe(case)
            self.assertEqual((out["export"], out["import"], out["quiesce"]), ("0", "0", "ok quiesced"), out)
            self.assertTrue(out["release"].startswith("ok released"), out)
            self.assertTrue(out["load"].startswith("ok loaded"), out)
            self.assertTrue(out["remap"].startswith("ok"), out)
            self.assertEqual((out["import_maps"], out["gone"], out["down"]), ("1", "0", "0"),
                             "%s: the import's memory was taken as freed: %s" % (case, out))
            self.assertEqual(out["sentinel"], "1", "%s: the import does not read the exporter's memory: %s" % (case, out))

    def test_exporter_mapping_moved_with_a_temporary_reference_keeps_the_import(self):
        # Hostile app: it moves the exporter's mapping holding a temporary
        # reference (retain, unmap, release it, map again), or after
        # releasing its own handle, through a retained one. The allocation
        # stays live throughout: before, the temporary release (or the
        # earlier one) dropped its id, and remap took the import's memory
        # as freed ("gone"). Liveness is the app's reference count, not the
        # last handle call (invariants 9, 10).
        for case in ("tempref", "relretain"):
            out = self.probe(case)
            self.assertEqual((out["export"], out["import"], out["quiesce"]), ("0", "0", "ok quiesced"), out)
            self.assertTrue(out["release"].startswith("ok released"), out)
            self.assertTrue(out["remap"].startswith("ok"), out)
            self.assertEqual((out["import_maps"], out["gone"], out["down"]), ("1", "0", "0"),
                             "%s: the import's memory was taken as freed: %s" % (case, out))

    def test_exporter_unmapped_but_held_refuses(self):
        # The app unmaps its exported allocation and keeps the handle:
        # release cannot save it and a re-import would find nothing.
        # Quiesce refuses (invariant 5) and changes nothing.
        out = self.probe("unmapped")
        self.assertTrue(out["quiesce"].startswith("err shared allocation (id 1) is unmapped and not released"), out)
        self.assertEqual(out["gates_closed"], "0", out)

    def test_export_its_own_gpu_cannot_access_is_refused(self):
        # Two GPUs; only GPU 1 has access to GPU 0's exported allocation.
        # Release copies it in GPU 0's context: before, quiesce took GPU 1's
        # access as enough and the copy failed at release.
        out = self.probe("export", stub_env={"STUB_NDEV": "2", "STUB_ACCESS_ONLY": "1"})
        self.assertTrue(out["quiesce"].startswith("err fabric handle export of allocation 0x10000000 "), out)
        self.assertIn("its GPU 0 has no access to it", out["quiesce"])
        self.assertEqual(out["gates_closed"], "0", out)

    def test_release_refused_untouched_keeps_the_lease(self):
        # Before, any release reply but two fixed ones ended the lease, so
        # a fabric refusal (nothing changed) left the gates closed after
        # the tool exited without a rollback (invariant 7).
        out = self.probe("lease_refused")
        self.assertEqual((out["quiesced"], out["release_refused"]), ("1", "1"), out)
        self.assertEqual(out["closed_after_exit"], "0", "the gates stayed closed after the tool exited: %s" % out)

    def test_singly_mapped_fabric_export_quiesces(self):
        for fabric in (None, "1"):
            out = self.probe("export", fabric)
            self.assertEqual(out["export"], "0", out)
            self.assertEqual(out["quiesce"], "ok quiesced", out)
            self.assertEqual((out["untouched"], out["unmaps"], out["releases"]), ("1", "0", "0"), out)

    def test_no_fabric_use_quiesces_as_before(self):
        out = self.probe("plain")
        self.assertEqual(out["quiesce"], "ok quiesced", out)
        self.assertEqual((out["untouched"], out["unmaps"], out["releases"]), ("1", "0", "0"), out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
