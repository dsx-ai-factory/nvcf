/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
*/
/*
 * Who opens RDMA devices outside libnvsnap_ibv, and NCCL net plugins on
 * libnvsnap_ibv (one translation unit with gpushare.c, included at its end).
 *
 * NCCL's own verbs go through libnvsnap_ibv (NCCL_IBVERBS_LIB), which
 * closes its devices at "release" and opens them again at "load". An NCCL
 * net plugin (an object exporting ncclNetPlugin_v*, ncclCollNetPlugin_v* or
 * ncclGinPlugin_v*, which NCCL dlopens and looks up with dlsym) that links
 * libibverbs gets the system's verbs from ld.so instead: its devices stay
 * open, and "quiesce" refuses the capture.
 *
 * Plugins. When NCCL looks up such a symbol (dlsym below), the object that
 * defines it is adopted: every slot its relocations fill with a libibverbs
 * function (GOT entries for calls, and data words holding the function's
 * address) is pointed at libnvsnap_ibv's function of the same name and
 * version. NCCL looks the symbol up before it calls the plugin's init, so
 * the plugin opens its devices through libnvsnap_ibv, as NCCL does, and
 * "release" and "load" handle them with NCCL's. All or nothing: a plugin is
 * left as it is, and the refusal names it, when
 *   - NCCL_IBVERBS_LIB does not name libnvsnap_ibv.so (NCCL's own devices
 *     are outside it too);
 *   - it imports a libibverbs function libnvsnap_ibv does not provide
 *     (nvsnap_ibv.map), at the version it imports;
 *   - it imports anything from another library that links libibverbs (a
 *     provider's direct verbs, mlx5dv_*, or librdmacm): their objects are
 *     not libnvsnap_ibv's. Device-initiated GIN (GDAKI) creates its queues
 *     through provider-direct calls, so a plugin using it is left too;
 *   - the slots cannot be made writable, or the architecture's relocation
 *     types are not handled here (x86_64 and aarch64 are).
 * Only what the import table shows is checked: verbs.h inlines that call
 * through a context's extended ops find libnvsnap_ibv's context without
 * them, and fail as on a provider without the feature.
 *
 * Openers. The library defines ibv_open_device and ibv_close_device, ahead
 * of libibverbs for every object that links it, and records which object
 * opened each context and its two files (command and async event). The
 * call goes on to the libibverbs that caller's own dependencies find. A
 * refused "quiesce" names the objects holding the files left outside
 * libnvsnap_ibv. A context opened through a function pointer from dlsym
 * (not by its link) is not seen: its files are counted as an opener's this
 * library did not see.
 */
#include <elf.h>
#include <infiniband/verbs.h>

#if defined(__x86_64__)
#define USERS_R_JUMP R_X86_64_JUMP_SLOT
#define USERS_R_GLOB R_X86_64_GLOB_DAT
#define USERS_R_ABS R_X86_64_64
#elif defined(__aarch64__)
#define USERS_R_JUMP R_AARCH64_JUMP_SLOT
#define USERS_R_GLOB R_AARCH64_GLOB_DAT
#define USERS_R_ABS R_AARCH64_ABS64
#endif

#define USERS_PATH 256

/* Takes no other lock, and is never held across a call into the loader
 * or the verbs. */
static pthread_mutex_t users_mu = PTHREAD_MUTEX_INITIALIZER;

/* A plugin NCCL looked up: adopted, or why not (done: decided). */
struct netplug { const struct link_map *lm; char path[USERS_PATH]; int done, adopted; char why[200]; };
static struct netplug *plugs;
static int n_plugs;

/* A context opened through ibv_open_device below. */
struct opener {
    struct ibv_context *ctx;
    int fd[2];
    int (*close)(struct ibv_context *);
    char path[USERS_PATH];
};
static struct opener *openers;
static int n_openers, cap_openers;

/* glibc's dlsym: the one place this file reaches gpushare.c's handle on it. */
static void *users_dlsym(void *h, const char *name)
{
    if (!real_dlsym) init_real_dlsym();
    return real_dlsym(h, name);
}

static int verbs_file(const char *f)
{
    const char *b = strrchr(f, '/');
    return !strncmp(b ? b + 1 : f, "libibverbs.so", 13);
}

/* A pointer from a dynamic entry: glibc relocates most in place, not all
 * (and not on every architecture). */
static const void *dyn_ptr(const struct link_map *lm, ElfW(Addr) p)
{
    return (const void *)(p < lm->l_addr ? lm->l_addr + p : p);
}

struct dynv {
    const ElfW(Sym) *sym;
    const char *str;
    const ElfW(Rela) *rel[2];
    size_t relsz[2];
    const ElfW(Half) *versym;
    const ElfW(Verneed) *verneed;
    size_t verneednum;
    int pltrel;
};

static void dyn_read(const struct link_map *lm, struct dynv *d)
{
    memset(d, 0, sizeof(*d));
    d->pltrel = DT_RELA;
    for (const ElfW(Dyn) *e = lm->l_ld; e && e->d_tag != DT_NULL; e++) {
        switch (e->d_tag) {
        case DT_SYMTAB: d->sym = dyn_ptr(lm, e->d_un.d_ptr); break;
        case DT_STRTAB: d->str = dyn_ptr(lm, e->d_un.d_ptr); break;
        case DT_RELA: d->rel[0] = dyn_ptr(lm, e->d_un.d_ptr); break;
        case DT_RELASZ: d->relsz[0] = e->d_un.d_val; break;
        case DT_JMPREL: d->rel[1] = dyn_ptr(lm, e->d_un.d_ptr); break;
        case DT_PLTRELSZ: d->relsz[1] = e->d_un.d_val; break;
        case DT_PLTREL: d->pltrel = e->d_un.d_val; break;
        case DT_VERSYM: d->versym = dyn_ptr(lm, e->d_un.d_ptr); break;
        case DT_VERNEED: d->verneed = dyn_ptr(lm, e->d_un.d_ptr); break;
        case DT_VERNEEDNUM: d->verneednum = e->d_un.d_val; break;
        }
    }
}

/* The version symbol si is imported at, and the library it names (NULL,
 * NULL: unversioned). */
static void sym_version(const struct dynv *d, size_t si, const char **ver, const char **file)
{
    *ver = *file = NULL;
    if (!d->versym || !d->verneed) return;
    unsigned ndx = d->versym[si] & 0x7fff;
    if (ndx < 2) return;
    const ElfW(Verneed) *vn = d->verneed;
    for (size_t i = 0; i < d->verneednum; i++) {
        const ElfW(Vernaux) *a = (const void *)((const char *)vn + vn->vn_aux);
        for (unsigned j = 0; j < vn->vn_cnt; j++) {
            if (a->vna_other == ndx) {
                *ver = d->str + a->vna_name;
                *file = d->str + vn->vn_file;
                return;
            }
            a = (const void *)((const char *)a + a->vna_next);
        }
        if (!vn->vn_next) break;
        vn = (const void *)((const char *)vn + vn->vn_next);
    }
}

/* Whether the loaded library file (a soname) links libibverbs. */
static int links_verbs(const char *file)
{
    void *h = dlopen(file, RTLD_LAZY | RTLD_NOLOAD);
    struct link_map *lm = NULL;
    int r = 0;
    if (!h) return 0;
    if (!dlinfo(h, RTLD_DI_LINKMAP, &lm) && lm) {
        struct dynv d;
        dyn_read(lm, &d);
        for (const ElfW(Dyn) *e = lm->l_ld; d.str && e && e->d_tag != DT_NULL; e++)
            if (e->d_tag == DT_NEEDED && verbs_file(d.str + e->d_un.d_val)) r = 1;
    }
    dlclose(h);
    return r;
}

struct relro { uintptr_t lo, hi; const struct link_map *lm; };

static int relro_cb(struct dl_phdr_info *info, size_t size, void *arg)
{
    struct relro *r = arg;
    (void)size;
    if (info->dlpi_addr != r->lm->l_addr || strcmp(info->dlpi_name ? info->dlpi_name : "", r->lm->l_name ? r->lm->l_name : ""))
        return 0;
    for (int i = 0; i < info->dlpi_phnum; i++)
        if (info->dlpi_phdr[i].p_type == PT_GNU_RELRO) {
            long pg = sysconf(_SC_PAGESIZE);
            uintptr_t lo = info->dlpi_addr + info->dlpi_phdr[i].p_vaddr;
            r->hi = lo + info->dlpi_phdr[i].p_memsz;
            r->lo = lo & ~(uintptr_t)(pg - 1);
            r->hi = (r->hi + pg - 1) & ~(uintptr_t)(pg - 1);
        }
    return 1;
}

/* Point lm's libibverbs slots at libnvsnap_ibv's functions: 1 (adopted),
 * or 0 with why set and nothing changed. */
static int adopt(const struct link_map *lm, char *why, size_t wn)
{
#ifndef USERS_R_JUMP
    (void)lm;
    snprintf(why, wn, "this architecture's relocations are not handled");
    return 0;
#else
    const char *lib = getenv("NCCL_IBVERBS_LIB"), *b = lib ? strrchr(lib, '/') : NULL;
    if (!lib || strcmp(b ? b + 1 : lib, "libnvsnap_ibv.so")) {
        snprintf(why, wn, "NCCL_IBVERBS_LIB does not name libnvsnap_ibv.so");
        return 0;
    }
    struct dynv d;
    dyn_read(lm, &d);
    if (!d.sym || !d.str || d.pltrel != DT_RELA) {
        snprintf(why, wn, "its relocations cannot be read");
        return 0;
    }
    void *ibvh = dlopen(lib, RTLD_NOW | RTLD_LOCAL);
    if (!ibvh) {
        snprintf(why, wn, "cannot load %s: %s", lib, dlerror());
        return 0;
    }
    Dl_info ii;
    void *ibv_base = dladdr(users_dlsym(ibvh, "nvsnap_ibv_count"), &ii) ? ii.dli_fbase : NULL;
    struct { void **slot; void *val; } *p = NULL;
    int np = 0, cap = 0, ok = ibv_base != NULL;
    if (!ok) snprintf(why, wn, "%s is not libnvsnap_ibv", lib);
    for (int t = 0; ok && t < 2; t++) {
        for (size_t i = 0; ok && d.rel[t] && i < d.relsz[t] / sizeof(ElfW(Rela)); i++) {
            const ElfW(Rela) *r = &d.rel[t][i];
            size_t si = ELF64_R_SYM(r->r_info);
            unsigned type = ELF64_R_TYPE(r->r_info);
            if (!si || (type != USERS_R_JUMP && type != USERS_R_GLOB && type != USERS_R_ABS)) continue;
            const ElfW(Sym) *s = &d.sym[si];
            if (s->st_shndx != SHN_UNDEF || !s->st_name) continue;
            const char *name = d.str + s->st_name, *ver, *file;
            sym_version(&d, si, &ver, &file);
            if (file ? !verbs_file(file) : strncmp(name, "ibv_", 4)) {
                if (file && links_verbs(file)) {
                    snprintf(why, wn, "it imports %s from %s, which is not libnvsnap_ibv's", name, file);
                    ok = 0;
                }
                continue;
            }
            void *f = ver ? dlvsym(ibvh, name, ver) : users_dlsym(ibvh, name);
            if (!f || !dladdr(f, &ii) || ii.dli_fbase != ibv_base) {
                snprintf(why, wn, "it imports %s%s%s, which libnvsnap_ibv does not provide", name, ver ? "@" : "",
                         ver ? ver : "");
                ok = 0;
                continue;
            }
            if (np == cap) {
                void *q = realloc(p, (cap = cap ? 2 * cap : 32) * sizeof(*p));
                if (!q) { snprintf(why, wn, "out of memory"); ok = 0; continue; }
                p = q;
            }
            p[np].slot = (void **)(lm->l_addr + r->r_offset);
            p[np++].val = (char *)f + r->r_addend;
        }
    }
    struct relro rr = { 0, 0, lm };
    if (ok && np) {
        dl_iterate_phdr(relro_cb, &rr);
        if (rr.hi > rr.lo && mprotect((void *)rr.lo, rr.hi - rr.lo, PROT_READ | PROT_WRITE) < 0) {
            snprintf(why, wn, "cannot write its relocated data: %s", strerror(errno));
            ok = 0;
        }
    }
    if (ok) {
        for (int i = 0; i < np; i++) __atomic_store_n(p[i].slot, p[i].val, __ATOMIC_RELEASE);
        if (np && rr.hi > rr.lo) mprotect((void *)rr.lo, rr.hi - rr.lo, PROT_READ);
        snprintf(why, wn, "%d verbs slot(s) through libnvsnap_ibv", np);
    }
    free(p);
    /* Kept loaded once its functions are in the plugin. */
    if (!ok || !np) dlclose(ibvh);
    return ok;
#endif
}

static int net_plugin_name(const char *s)
{
    static const char *const pre[] = { "ncclNetPlugin_v", "ncclCollNetPlugin_v", "ncclGinPlugin_v" };
    for (size_t i = 0; i < sizeof(pre) / sizeof(pre[0]); i++) {
        size_t l = strlen(pre[i]);
        if (!strncmp(s, pre[i], l) && s[l] >= '0' && s[l] <= '9') return 1;
    }
    return 0;
}

/* NCCL found a net plugin's entry at sym: adopt the object defining it,
 * once. */
static void net_plugin_seen(const void *sym)
{
    Dl_info di;
    struct link_map *lm = NULL;
    if (!dladdr1(sym, &di, (void **)&lm, RTLD_DL_LINKMAP) || !lm) return;
    pthread_mutex_lock(&users_mu);
    for (int i = 0; i < n_plugs; i++)
        if (plugs[i].lm == lm) {
            pthread_mutex_unlock(&users_mu);
            return;
        }
    void *q = realloc(plugs, (n_plugs + 1) * sizeof(*plugs));
    if (!q) {
        pthread_mutex_unlock(&users_mu);
        return;
    }
    plugs = q;
    int k = n_plugs++;
    memset(&plugs[k], 0, sizeof(plugs[k]));
    plugs[k].lm = lm;
    snprintf(plugs[k].path, USERS_PATH, "%s", lm->l_name && *lm->l_name ? lm->l_name : "the program");
    pthread_mutex_unlock(&users_mu);
    /* Not under users_mu: adopt calls the loader, whose lock a constructor
     * opening a device (ibv_open_device below) holds while it waits for
     * users_mu. */
    char why[200];
    int ok = adopt(lm, why, sizeof(why));
    pthread_mutex_lock(&users_mu);
    plugs[k].adopted = ok;
    plugs[k].done = 1;
    snprintf(plugs[k].why, sizeof(plugs[k].why), "%s", why);
    char path[USERS_PATH];
    snprintf(path, sizeof(path), "%s", plugs[k].path);
    pthread_mutex_unlock(&users_mu);
    if (ok) logf_("NCCL net plugin %s: %s", path, why);
    else logf_("NCCL net plugin %s left on the system's verbs: %s", path, why);
}

/* The libibverbs function name a caller at caller would have reached
 * without this library (not self): from the caller's own dependencies,
 * then the objects after this one, then the loaded libibverbs. */
static void *verbs_next(const void *caller, const char *name, const void *self)
{
    Dl_info di;
    void *h, *f = NULL;
    if (dladdr(caller, &di) && di.dli_fname && *di.dli_fname &&
        (h = dlopen(di.dli_fname, RTLD_LAZY | RTLD_NOLOAD))) {
        f = dlvsym(h, name, "IBVERBS_1.1");
        if (!f) f = users_dlsym(h, name);
        dlclose(h);
    }
    if (!f || f == self) {
        f = dlvsym(RTLD_NEXT, name, "IBVERBS_1.1");
        if (!f) f = users_dlsym(RTLD_NEXT, name);
    }
    if ((!f || f == self) && (h = dlopen("libibverbs.so.1", RTLD_LAZY | RTLD_NOLOAD))) {
        f = dlvsym(h, name, "IBVERBS_1.1");
        dlclose(h);
    }
    return f == self ? NULL : f;
}

typedef struct ibv_context *(*ibv_open_fn)(struct ibv_device *);
typedef int (*ibv_close_fn)(struct ibv_context *);

__attribute__((visibility("default"))) struct ibv_context *ibv_open_device(struct ibv_device *dev)
{
    const void *caller = __builtin_return_address(0);
    ibv_open_fn o = (ibv_open_fn)verbs_next(caller, "ibv_open_device", (const void *)ibv_open_device);
    ibv_close_fn c = (ibv_close_fn)verbs_next(caller, "ibv_close_device", (const void *)ibv_close_device);
    if (!o) {
        errno = ENOSYS;
        return NULL;
    }
    struct ibv_context *ctx = o(dev);
    if (!ctx) return NULL;
    int e = errno;
    Dl_info di;
    const char *who = dladdr(caller, &di) && di.dli_fname && *di.dli_fname ? di.dli_fname : "the program";
    pthread_mutex_lock(&users_mu);
    if (n_openers == cap_openers) {
        int nc = cap_openers ? 2 * cap_openers : 16;
        void *q = realloc(openers, nc * sizeof(*openers));
        if (q) openers = q, cap_openers = nc;
    }
    if (n_openers < cap_openers) {
        struct opener *r = &openers[n_openers++];
        r->ctx = ctx;
        r->fd[0] = ctx->cmd_fd;
        r->fd[1] = ctx->async_fd;
        r->close = c;
        snprintf(r->path, USERS_PATH, "%s", who);
    }
    pthread_mutex_unlock(&users_mu);
    errno = e;
    return ctx;
}

__attribute__((visibility("default"))) int ibv_close_device(struct ibv_context *ctx)
{
    ibv_close_fn c = NULL;
    pthread_mutex_lock(&users_mu);
    for (int i = 0; i < n_openers; i++)
        if (openers[i].ctx == ctx) {
            c = openers[i].close;
            openers[i] = openers[--n_openers];
            break;
        }
    pthread_mutex_unlock(&users_mu);
    if (!c) c = (ibv_close_fn)verbs_next(__builtin_return_address(0), "ibv_close_device", (const void *)ibv_close_device);
    if (!c) return ENOSYS;
    return c(ctx);
}

/* "N opened by OBJECT; ..." for the RDMA files open outside libnvsnap_ibv
 * (NCCL's, own), with why a net plugin among them was left; then every
 * other plugin left on the system's verbs. Empty when there is nothing
 * to name. */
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
        pthread_mutex_lock(&users_mu);
        for (int i = 0; !who[0] && i < n_openers; i++)
            if (openers[i].fd[0] == fd || openers[i].fd[1] == fd) snprintf(who, sizeof(who), "%s", openers[i].path);
        pthread_mutex_unlock(&users_mu);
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
    pthread_mutex_lock(&users_mu);
    for (int j = 0; j < ng; j++) {
        OUT("%s%d opened by %s", off ? "; " : "", g[j].k, g[j].path);
        for (int i = 0; i < n_plugs; i++)
            if (plugs[i].done && !plugs[i].adopted && !strcmp(plugs[i].path, g[j].path))
                OUT(", an NCCL net plugin left on the system's verbs: %s", plugs[i].why);
    }
    if (other) OUT("%s%d by other objects", off ? "; " : "", other);
    if (unseen) OUT("%s%d by an opener this library did not see", off ? "; " : "", unseen);
    for (int i = 0; i < n_plugs; i++) {
        int named = 0;
        for (int j = 0; !named && j < ng; j++) named = !strcmp(plugs[i].path, g[j].path);
        if (plugs[i].done && !plugs[i].adopted && !named)
            OUT("%sNCCL net plugin %s left on the system's verbs: %s", off ? "; " : "", plugs[i].path, plugs[i].why);
    }
    pthread_mutex_unlock(&users_mu);
#undef OUT
}
