/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
*/
/*
 * Who opens RDMA devices outside libnvsnap_ibv (one translation unit with
 * gpushare.c, included at its end).
 *
 * NCCL's own verbs go through libnvsnap_ibv (NCCL_IBVERBS_LIB), which
 * closes its devices at "release" and opens them again at "load". Anything
 * else that links libibverbs (an NCCL net plugin such as Spectrum-X's, UCX,
 * NIXL) gets the system's verbs from ld.so: its devices stay open, and
 * "quiesce" refuses the capture. The refusal names the objects that opened
 * them.
 *
 * The library defines ibv_open_device and ibv_close_device at IBVERBS_1.1
 * (gpushare.map; a caller bound to another version reaches libibverbs
 * directly), ahead of libibverbs for every object that links it. Each call
 * goes on to libibverbs's function, looked up once, and records only the
 * caller's return address and the context's two files (number, device and
 * inode): nothing in the caller's path takes the loader's lock after the
 * first call, and nothing the caller gets back changes. A refused
 * "quiesce" resolves the addresses to the objects that hold the files left
 * outside libnvsnap_ibv. A lookup of these two in libibverbs by dlsym on a
 * handle gets them too (verbs_sym). A context opened through another
 * pointer (dlvsym, or another copy of the library) is not seen, and is
 * counted as an opener's this library did not see; a record whose file was
 * closed that way is not matched to a later file with the same number
 * (device and inode differ).
 */
#include <infiniband/verbs.h>

#define USERS_PATH 256

/* Takes no other lock, and is never held across a call into the loader
 * or the verbs. */
static pthread_mutex_t users_mu = PTHREAD_MUTEX_INITIALIZER;

/* A context opened through ibv_open_device below: its files (number,
 * device and inode) and the address its opener called from. */
struct opener {
    struct ibv_context *ctx;
    int fd[2];
    dev_t dev[2];
    ino_t ino[2];
    const void *caller;
};
static struct opener *openers;
static int n_openers, cap_openers;

/* libibverbs's function name at IBVERBS_1.1 (not self), looked up once
 * (*cache): from the objects after this one, else the loaded libibverbs. */
static void *verbs_real(const char *name, void **cache, const void *self)
{
    void *f = __atomic_load_n(cache, __ATOMIC_ACQUIRE);
    if (f) return f;
    f = dlvsym(RTLD_NEXT, name, "IBVERBS_1.1");
    if (!f || f == self) {
        void *h = dlopen("libibverbs.so.1", RTLD_LAZY | RTLD_NOLOAD);
        f = h ? dlvsym(h, name, "IBVERBS_1.1") : NULL;
        if (h) dlclose(h);
    }
    if (f == self) f = NULL;
    if (f) __atomic_store_n(cache, f, __ATOMIC_RELEASE);
    return f;
}

typedef struct ibv_context *(*ibv_open_fn)(struct ibv_device *);
typedef int (*ibv_close_fn)(struct ibv_context *);
static void *real_open_fn, *real_close_fn;

__attribute__((visibility("default"))) struct ibv_context *ibv_open_device(struct ibv_device *dev)
{
    const void *caller = __builtin_return_address(0);
    ibv_open_fn o = (ibv_open_fn)verbs_real("ibv_open_device", &real_open_fn, (const void *)ibv_open_device);
    if (!o) {
        errno = ENOSYS;
        return NULL;
    }
    struct ibv_context *ctx = o(dev);
    if (!ctx) return NULL;
    int e = errno;
    struct opener r = { .ctx = ctx, .fd = { ctx->cmd_fd, ctx->async_fd }, .caller = caller };
    for (int j = 0; j < 2; j++) {
        struct stat st;
        if (r.fd[j] >= 0 && !fstat(r.fd[j], &st)) r.dev[j] = st.st_dev, r.ino[j] = st.st_ino;
        else r.fd[j] = -1;
    }
    pthread_mutex_lock(&users_mu);
    if (n_openers == cap_openers) {
        int nc = cap_openers ? 2 * cap_openers : 16;
        void *q = realloc(openers, nc * sizeof(*openers));
        if (q) openers = q, cap_openers = nc;
    }
    if (n_openers < cap_openers) openers[n_openers++] = r;
    pthread_mutex_unlock(&users_mu);
    errno = e;
    return ctx;
}

__attribute__((visibility("default"))) int ibv_close_device(struct ibv_context *ctx)
{
    pthread_mutex_lock(&users_mu);
    for (int i = 0; i < n_openers; i++)
        if (openers[i].ctx == ctx) {
            openers[i] = openers[--n_openers];
            break;
        }
    pthread_mutex_unlock(&users_mu);
    ibv_close_fn c = (ibv_close_fn)verbs_real("ibv_close_device", &real_close_fn, (const void *)ibv_close_device);
    if (!c) return ENOSYS;
    return c(ctx);
}

/* Whether r's context is still open: its command file (a device file, its
 * own inode) is still at its number. An event file is an anonymous inode
 * every context shares, so a record a close this library did not see left
 * behind would match any later one at the same number. users_mu held. */
static int opener_live(const struct opener *r)
{
    struct stat st;
    return r->fd[0] >= 0 && !fstat(r->fd[0], &st) && st.st_dev == r->dev[0] && st.st_ino == r->ino[0];
}

/* "N opened by OBJECT; ..." for the RDMA files open outside libnvsnap_ibv
 * (NCCL's, own). Empty when there is nothing to name. */
static void rdma_owners(char *out, size_t n)
{
    enum { GROUPS = 8 };
    static const size_t dl = sizeof(GPUSHARE_RDMA_DIR) - 1;
    struct { char path[USERS_PATH]; int k; } g[GROUPS];
    int ng = 0, unseen = 0, other = 0;
    int *own = NULL, n_own = nccl_rdma_fds(&own);
    char p[300], l[256];
    size_t off = 0;
    out[0] = 0;
    DIR *d = opendir(GPUSHARE_PROC_SELF "/fd");
    for (struct dirent *e; d && (e = readdir(d));) {
        if (e->d_name[0] == '.') continue;
        snprintf(p, sizeof(p), GPUSHARE_PROC_SELF "/fd/%s", e->d_name);
        ssize_t k = readlink(p, l, sizeof(l) - 1);
        if (k <= 0) continue;
        l[k] = 0;
        if (strncmp(l, GPUSHARE_RDMA_DIR, dl) && strcmp(l, GPUSHARE_RDMA_EVENT)) continue;
        int fd = atoi(e->d_name), mine = 0;
        for (int i = 0; !mine && i < n_own; i++) mine = own[i] == fd;
        if (mine) continue;
        char who[USERS_PATH] = "";
        struct stat st;
        const void *caller = NULL;
        if (!fstat(fd, &st)) {
            pthread_mutex_lock(&users_mu);
            for (int i = 0; !caller && i < n_openers; i++)
                for (int j = 0; j < 2; j++)
                    if (openers[i].fd[j] == fd && openers[i].dev[j] == st.st_dev && openers[i].ino[j] == st.st_ino &&
                        opener_live(&openers[i]))
                        caller = openers[i].caller;
            pthread_mutex_unlock(&users_mu);
        }
        Dl_info di;
        if (caller && dladdr(caller, &di) && di.dli_fname)
            snprintf(who, sizeof(who), "%s", *di.dli_fname ? di.dli_fname : "the program");
        if (!who[0]) { unseen++; continue; }
        int j = 0;
        while (j < ng && strcmp(g[j].path, who)) j++;
        if (j == ng && ng == GROUPS) { other++; continue; }
        if (j == ng) { snprintf(g[ng].path, USERS_PATH, "%s", who); g[ng++].k = 0; }
        g[j].k++;
    }
    if (d) closedir(d);
    free(own);
#define OUT(...) do { if (off < n) { int w_ = snprintf(out + off, n - off, __VA_ARGS__); off += w_ > 0 ? (size_t)w_ : 0; } } while (0)
    for (int j = 0; j < ng; j++) OUT("%s%d opened by %s", off ? "; " : "", g[j].k, g[j].path);
    if (other) OUT("%s%d by other objects", off ? "; " : "", other);
    if (unseen) OUT("%s%d by an opener this library did not see", off ? "; " : "", unseen);
#undef OUT
}

/* The RDMA files (command and event) still open of the contexts opened from
 * object path. */
static int rdma_opened_by(const char *path)
{
    int k = 0;
    pthread_mutex_lock(&users_mu);
    int n = n_openers;
    struct opener *c = n ? malloc(n * sizeof(*c)) : NULL;
    if (c) memcpy(c, openers, n * sizeof(*c));
    else n = 0;
    pthread_mutex_unlock(&users_mu);
    for (int i = 0; i < n; i++) {
        Dl_info di;
        if (!opener_live(&c[i]) || !dladdr(c[i].caller, &di) || !di.dli_fname || strcmp(di.dli_fname, path)) continue;
        k++;
        struct stat st;
        k += c[i].fd[1] >= 0 && !fstat(c[i].fd[1], &st) && st.st_dev == c[i].dev[1] && st.st_ino == c[i].ino[1];
    }
    free(c);
    return k;
}

/* A plugin that looks the verbs up in libibverbs (dlsym on its handle, as
 * NCCL's own IB transport does) gets the functions above, so its contexts
 * are named too: only when libibverbs's are the ones those call, never
 * another copy of the library. */
static void *verbs_sym(const char *name, void *real)
{
    if (!strcmp(name, "ibv_open_device"))
        return verbs_real(name, &real_open_fn, (const void *)ibv_open_device) == real ? (void *)ibv_open_device : real;
    return verbs_real(name, &real_close_fn, (const void *)ibv_close_device) == real ? (void *)ibv_close_device : real;
}
