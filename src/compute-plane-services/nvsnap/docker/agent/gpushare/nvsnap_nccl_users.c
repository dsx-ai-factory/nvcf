/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
*/
/*
 * NCCL's GIN and net plugins (one translation unit with gpushare.c, included
 * at its end, after nvsnap_ibv_users.c).
 *
 * What NCCL's GIN (device-initiated networking) and an external net plugin
 * hold cannot be released yet: GPU kernels hold GIN's NIC queues and
 * doorbells, and a plugin's verbs and DEVX channels are not libnvsnap_ibv's.
 * "quiesce" refuses them by name before any gate closes, and the workload
 * runs on unchanged (docs/design/GPUSHARE.md, "NCCL GIN and net plugins").
 *
 * - GIN plugin contexts. A lookup of ncclGinPlugin_v13 or v14 gets a copy of
 *   the plugin's table whose createContext and destroyContext count live
 *   contexts around the plugin's own; every other entry is the plugin's. A
 *   GIN table of another version, or more tables than there are slots, is
 *   handed out as it is and refuses every capture (its contexts cannot be
 *   counted).
 * - GIN in NCCL's own backends. ncclDevCommCreate and ncclDevCommDestroy
 *   (exported here, and handed out by the dlsym interposer) count device
 *   communicators with GIN connections, read in the layout of the struct's
 *   version (NCCL 2.29 to 2.31). One of a layout not known here counts as
 *   GIN.
 * - Net plugins. A lookup of ncclNetPlugin_v* or ncclCollNetPlugin_v*
 *   records the plugin's name and object; the RDMA files it holds are those
 *   its ibv_open_device calls opened (nvsnap_ibv_users.c).
 *
 * Nothing here changes what NCCL or the plugin get back, and nothing takes
 * a lock across a call into either.
 */

#define NCCL_SLOTS 4
#define NCCL_NAME 64
#define GIN_MAX_PTRS 21 /* ncclGin_v13_t; ncclGin_v14_t has 17 */
#define NCCL_INTERNAL_ERROR 3

typedef int (*gin_create_fn)(void *, void *, void **, void **);
typedef int (*gin_destroy_fn)(void *);

/* Taken only around these tables' own fields. */
static pthread_mutex_t nccl_mu = PTHREAD_MUTEX_INITIALIZER;

static struct gin_table {
    const void *orig;          /* the plugin's table */
    void *copy[GIN_MAX_PTRS];  /* what NCCL gets */
    void *create, *destroy;    /* the plugin's */
    char name[NCCL_NAME];
    long live;                 /* contexts created and not destroyed */
    int type;                  /* netDeviceType of the last one, -1 none */
} gins[NCCL_SLOTS];
static int n_gins;
/* A GIN table whose contexts are not counted: "NAME (SYMBOL)". */
static char gin_uncounted[NCCL_NAME + 32];

static struct net_plugin {
    const void *orig;
    char name[NCCL_NAME], path[USERS_PATH];
} nets[NCCL_SLOTS];
static int n_nets;

/* Device communicators with GIN connections (or of a layout not known). */
#define DEVCOMM_KEY 96
static struct devcomm {
    const void *at;
    unsigned char key[DEVCOMM_KEY];
    int keylen, gin, type;  /* gin: 0 layout not known, 1 GIN */
} *devcomms;
static int n_devcomms, cap_devcomms;

static void table_name(const void *table, char *out)
{
    const char *s = *(const char *const *)table;  /* every NCCL plugin table starts with its name */
    snprintf(out, NCCL_NAME, "%s", s && *s ? s : "(unnamed)");
}

static int gin_create(int i, void *coll, void *cfg, void **ctx, void **dh)
{
    int r = ((gin_create_fn)gins[i].create)(coll, cfg, ctx, dh);
    if (r == 0) {
        int t = dh && *dh ? *(const int *)*dh : -1;  /* ncclNetDeviceHandle_v11_t.netDeviceType */
        pthread_mutex_lock(&nccl_mu);
        gins[i].live++;
        gins[i].type = t;
        pthread_mutex_unlock(&nccl_mu);
    }
    return r;
}

static int gin_destroy(int i, void *ctx)
{
    int r = ((gin_destroy_fn)gins[i].destroy)(ctx);
    if (r == 0) {
        pthread_mutex_lock(&nccl_mu);
        if (gins[i].live > 0) gins[i].live--;
        pthread_mutex_unlock(&nccl_mu);
    }
    return r;
}

#define GIN_WRAP(i)                                                                                   \
    static int gin_create_##i(void *c, void *g, void **x, void **h) { return gin_create(i, c, g, x, h); } \
    static int gin_destroy_##i(void *x) { return gin_destroy(i, x); }
GIN_WRAP(0)
GIN_WRAP(1)
GIN_WRAP(2)
GIN_WRAP(3)
static void *const gin_creates[NCCL_SLOTS] = { gin_create_0, gin_create_1, gin_create_2, gin_create_3 };
static void *const gin_destroys[NCCL_SLOTS] = { gin_destroy_0, gin_destroy_1, gin_destroy_2, gin_destroy_3 };

/* ncclGinPlugin_vN: the table NCCL is to use. */
static void *gin_sym(const char *name, void *real)
{
    int ver = atoi(name + sizeof("ncclGinPlugin_v") - 1);
    /* Pointers in the table (index of createContext, of destroyContext). */
    int np = ver == 14 ? 17 : ver == 13 ? 21 : 0, ci = ver == 14 ? 7 : 6, di = ver == 14 ? 11 : 10;
    void *out = real;
    pthread_mutex_lock(&nccl_mu);
    int i = 0;
    while (i < n_gins && gins[i].orig != real) i++;
    if (i < n_gins) out = gins[i].copy;
    else if (np && n_gins < NCCL_SLOTS) {
        struct gin_table *g = &gins[n_gins];
        memcpy(g->copy, real, np * sizeof(void *));
        g->create = g->copy[ci];
        g->destroy = g->copy[di];
        g->copy[ci] = gin_creates[n_gins];
        g->copy[di] = gin_destroys[n_gins];
        table_name(real, g->name);
        g->type = -1;
        g->orig = real;
        out = g->copy;
        n_gins++;
    } else if (!gin_uncounted[0]) {
        char nm[NCCL_NAME];
        table_name(real, nm);
        snprintf(gin_uncounted, sizeof(gin_uncounted), "%s (%s)", nm, name);
    }
    pthread_mutex_unlock(&nccl_mu);
    return out;
}

static void net_note(void *real)
{
    Dl_info di;
    char path[USERS_PATH] = "";
    if (dladdr(real, &di) && di.dli_fname) snprintf(path, sizeof(path), "%s", di.dli_fname);
    pthread_mutex_lock(&nccl_mu);
    int i = 0;
    while (i < n_nets && nets[i].orig != real) i++;
    if (i == n_nets && n_nets < NCCL_SLOTS) {
        nets[i].orig = real;
        table_name(real, nets[i].name);
        snprintf(nets[i].path, sizeof(nets[i].path), "%s", path);
        n_nets++;
    }
    pthread_mutex_unlock(&nccl_mu);
}

/* ── ncclDevCommCreate / ncclDevCommDestroy ───────────────────────────── */

static void *real_dc_create, *real_dc_destroy, *real_get_version;

/* NCCL's function (not ours): from the lookup NCCL's caller made, else the
 * objects after this one, else the loaded libnccl. */
static void *nccl_real(const char *name, void **cache, const void *self)
{
    void *f = __atomic_load_n(cache, __ATOMIC_ACQUIRE);
    if (f) return f;
    static pthread_once_t once = PTHREAD_ONCE_INIT;
    pthread_once(&once, init_real_dlsym);
    f = real_dlsym(RTLD_NEXT, name);
    if (!f || f == self) {
        void *h = dlopen("libnccl.so.2", RTLD_LAZY | RTLD_NOLOAD);
        f = h ? real_dlsym(h, name) : NULL;
        if (h) dlclose(h);
    }
    if (f == self) f = NULL;
    if (f) __atomic_store_n(cache, f, __ATOMIC_RELEASE);
    return f;
}

/* Where a device communicator keeps its GIN connection count and the
 * device type of its first connection, by the layout of its version
 * (NCCL src/devcomm/devcomm_v*.cc); a key of the bytes before them. 0, or
 * -1 for a layout not known here. */
static int devcomm_layout(const void *d, int *count, int *type)
{
    unsigned magic, ver;
    memcpy(&magic, d, 4);
    memcpy(&ver, (const char *)d + 4, 4);
    if (magic == 0xcafebeefu) {  /* NCCL_API_MAGIC, then the device code's version */
        if (ver >= 23100 && ver < 23200) { *count = 96; *type = 98; return 0; }   /* 2.31 */
        if (ver >= 23000 && ver < 23100) { *count = 144; *type = 145; return 0; } /* 2.30 */
        return -1;
    }
    /* Unversioned: 2.29 (both layouts, v22902 and v22907, keep these
     * here); NCCL before 2.29.2 laid it out otherwise. */
    static int nccl_ver;
    if (!__atomic_load_n(&nccl_ver, __ATOMIC_RELAXED)) {
        int (*gv)(int *) = (int (*)(int *))nccl_real("ncclGetVersion", &real_get_version, NULL);
        int v = 0;
        if (!gv || gv(&v)) v = -1;
        __atomic_store_n(&nccl_ver, v, __ATOMIC_RELAXED);
    }
    if (__atomic_load_n(&nccl_ver, __ATOMIC_RELAXED) < 22902) return -1;
    *count = 136;
    *type = 137;
    return 0;
}

static void devcomm_note(const void *d)
{
    int co = 0, to = 0, known = devcomm_layout(d, &co, &to) == 0;
    const unsigned char *b = d;
    if (known && !b[co]) return;  /* no GIN connections */
    struct devcomm r = { .at = d, .gin = known, .type = known ? b[to] : -1 };
    r.keylen = known ? (co < DEVCOMM_KEY ? co : DEVCOMM_KEY) : 16;
    memcpy(r.key, d, r.keylen);
    pthread_mutex_lock(&nccl_mu);
    if (n_devcomms == cap_devcomms) {
        int nc = cap_devcomms ? 2 * cap_devcomms : 8;
        void *q = realloc(devcomms, nc * sizeof(*devcomms));
        if (q) devcomms = q, cap_devcomms = nc;
    }
    /* No room: not counted. Nothing the workload sees changes; a capture
     * may then be refused later, by what the dump cannot save. */
    if (n_devcomms < cap_devcomms) devcomms[n_devcomms++] = r;
    pthread_mutex_unlock(&nccl_mu);
}

/* The record of the communicator d (a copy of it, possibly elsewhere). */
static void devcomm_forget(const void *d)
{
    pthread_mutex_lock(&nccl_mu);
    int i = 0;
    while (i < n_devcomms && devcomms[i].at != d) i++;
    if (i == n_devcomms)
        for (i = 0; i < n_devcomms && memcmp(devcomms[i].key, d, devcomms[i].keylen); i++) {}
    if (i < n_devcomms) devcomms[i] = devcomms[--n_devcomms];
    pthread_mutex_unlock(&nccl_mu);
}

__attribute__((visibility("default"))) int ncclDevCommCreate(void *comm, const void *reqs, void *out)
{
    int (*f)(void *, const void *, void *) =
        (int (*)(void *, const void *, void *))nccl_real("ncclDevCommCreate", &real_dc_create, (const void *)ncclDevCommCreate);
    if (!f) return NCCL_INTERNAL_ERROR;
    int r = f(comm, reqs, out);
    if (r == 0 && out) {
        int e = errno;
        devcomm_note(out);
        errno = e;
    }
    return r;
}

__attribute__((visibility("default"))) int ncclDevCommDestroy(void *comm, const void *dc)
{
    int (*f)(void *, const void *) =
        (int (*)(void *, const void *))nccl_real("ncclDevCommDestroy", &real_dc_destroy, (const void *)ncclDevCommDestroy);
    if (!f) return NCCL_INTERNAL_ERROR;
    int r = f(comm, dc);
    if (r == 0 && dc) devcomm_forget(dc);
    return r;
}

/* The dlsym interposer's lookups on a handle of the names NCCL and its
 * plugins look up: real is what the handle has. */
static void *nccl_sym(const char *name, void *real)
{
    if (name[0] == 'i') return verbs_sym(name, real);
    if (!strncmp(name, "ncclGinPlugin_v", 15)) return gin_sym(name, real);
    if (!strncmp(name, "ncclNetPlugin_v", 15) || !strncmp(name, "ncclCollNetPlugin_v", 19)) net_note(real);
    else if (!strcmp(name, "ncclDevCommCreate")) {
        void *z = NULL;
        __atomic_compare_exchange_n(&real_dc_create, &z, real, 0, __ATOMIC_RELEASE, __ATOMIC_RELAXED);
        return __atomic_load_n(&real_dc_create, __ATOMIC_ACQUIRE) == real ? (void *)ncclDevCommCreate : real;
    } else if (!strcmp(name, "ncclDevCommDestroy")) {
        void *z = NULL;
        __atomic_compare_exchange_n(&real_dc_destroy, &z, real, 0, __ATOMIC_RELEASE, __ATOMIC_RELAXED);
        return __atomic_load_n(&real_dc_destroy, __ATOMIC_ACQUIRE) == real ? (void *)ncclDevCommDestroy : real;
    }
    return real;
}

static const char *gin_type(int t)
{
    static const char *const names[] = { "HOST", "UNPACK", "PROXY", "GDAKI", "GPI", "EFA_GDA" };
    return t >= 0 && t < (int)(sizeof(names) / sizeof(names[0])) ? names[t] : "unknown";
}

#define GIN_TAIL "GPU kernels hold NIC queues and doorbells that no release can take back"

static int nccl_refuse(char *reply, size_t n)
{
    long live = 0;
    int type = -1, dc_gin = 0, dc_unknown = 0, dc_type = -1, nn;
    char gin[NCCL_NAME] = "", unc[sizeof(gin_uncounted)];
    struct net_plugin np[NCCL_SLOTS];
    pthread_mutex_lock(&nccl_mu);
    for (int i = 0; i < n_gins; i++)
        if (gins[i].live > 0) {
            if (!gin[0]) memcpy(gin, gins[i].name, sizeof(gin)), type = gins[i].type;
            live += gins[i].live;
        }
    for (int i = 0; i < n_devcomms; i++) {
        if (!devcomms[i].gin) { dc_unknown++; continue; }
        if (!dc_gin++) dc_type = devcomms[i].type;
    }
    memcpy(unc, gin_uncounted, sizeof(unc));
    nn = n_nets;
    memcpy(np, nets, sizeof(np));
    pthread_mutex_unlock(&nccl_mu);
    if (live) {
        snprintf(reply, n, "err NCCL GIN is in use (%ld device context(s), plugin %s, type %s): " GIN_TAIL, live, gin,
                 gin_type(type));
        return 1;
    }
    if (dc_gin) {
        snprintf(reply, n, "err NCCL GIN is in use (%d device context(s), plugin NCCL built-in, type %s): " GIN_TAIL,
                 dc_gin, gin_type(dc_type));
        return 1;
    }
    if (unc[0]) {
        snprintf(reply, n, "err NCCL GIN plugin %s is loaded and its contexts are not counted: GIN use cannot be "
                 "ruled out", unc);
        return 1;
    }
    if (dc_unknown) {
        snprintf(reply, n, "err NCCL GIN cannot be ruled out (%d device communicator(s) of a layout this library "
                 "does not know)", dc_unknown);
        return 1;
    }
    for (int i = 0; i < nn; i++) {
        int k = np[i].path[0] ? rdma_opened_by(np[i].path) : 0, o, m, dx = 0;
        if (!k) continue;
        /* DEVX channels belong to no one context: all of the process's. */
        if (rdma_files(&o, &m, &dx, 1) < 0) dx = 0;
        snprintf(reply, n, "err NCCL net plugin %s holds RDMA (%d device file(s), %d DEVX event file(s)): not "
                 "releasable yet", np[i].name, k, dx);
        return 1;
    }
    return 0;
}
