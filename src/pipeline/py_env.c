/* py_env.c — see py_env.h. */
#include "pipeline/py_env.h"

#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/hash_table.h"
#include "foundation/log.h"
#include "foundation/mem.h"
#include "foundation/platform.h"
#include "foundation/slab_alloc.h"
#include "helpers.h"
#include "lsp/py_lsp.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/worker_pool.h"

#include <ctype.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum {
    PY_ENV_MAX_ENVS = 32,
    PY_ENV_MAX_HOPS = 32,  /* re-exports followed for one name */
    PY_ENV_LOOKAHEAD = 16, /* bytes the parser may read past the end */
    PY_ENV_PATH = 4096,
};
#define PY_ENV_MAX_FILE ((int64_t)1024 * 1024)
#define PY_ENV_MAX_TOTAL ((int64_t)64 * 1024 * 1024)

/* A module of the environment the project may need. */
typedef struct {
    const char *name; /* as imported: "sqlalchemy.orm" */
    const char *path; /* its file */
    const char *rel;  /* its file in the import tree: "sqlalchemy/orm/__init__.py" */
    int64_t size;
    bool is_package;
    bool requested;
    bool ready;            /* read, or given up on (result NULL) */
    CBMFileResult *result; /* owned */
    CBMHashTable *own;     /* top-level name -> index of its first definition + 1 */
    CBMHashTable *imports; /* local name -> dotted path */
    const char **stars;    /* modules `from m import *` names */
    int star_count;
    unsigned visit; /* the last name search that came by */
} py_lib_t;

typedef struct {
    const cbm_pipeline_ctx_t *ctx;
    CBMArena arena; /* everything but the definitions handed over */
    const char *sites[PY_ENV_MAX_ENVS];
    int site_count;
    py_lib_t **libs;
    int lib_count;
    int lib_cap;
    CBMHashTable *by_name; /* module name -> index + 1, or PY_LIB_ABSENT */
    const char **queue;    /* wanted, not found yet */
    int queue_count;
    int queue_cap;
    CBMHashTable *wanted; /* dotted paths */
    CBMHashTable *grown;  /* definition QNs */
    unsigned visit;
    int64_t bytes;
    bool capped;
    bool failed;
    CBMHashTable *words; /* every name in the text of the files that are read */
} py_env_t;

#define PY_LIB_ABSENT ((void *)(uintptr_t)UINTPTR_MAX)

/* ── The environments of the project ──────────────────────────────── */

static bool py_env_is_dir(const char *path) {
    cbm_path_info_t info;
    return cbm_path_info_utf8(path, &info) == CBM_PATH_INFO_OK && info.is_directory;
}

static bool py_env_is_file(const char *path, int64_t *size) {
    cbm_path_info_t info;
    if (cbm_path_info_utf8(path, &info) != CBM_PATH_INFO_OK || !info.is_regular) {
        return false;
    }
    *size = info.size;
    return true;
}

/* The sorted names of `dir`'s entries, in the arena. */
static int py_env_cmp_name(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

static const char **py_env_list(py_env_t *e, const char *dir, int *count) {
    *count = 0;
    cbm_dir_t *d = cbm_opendir(dir);
    if (!d) {
        return NULL;
    }
    const char **names = NULL;
    int cap = 0;
    for (cbm_dirent_t *ent = cbm_readdir(d); ent; ent = cbm_readdir(d)) {
        if (*count == cap) {
            int grown = cap ? cap * 2 : 32;
            const char **more = cbm_arena_alloc(&e->arena, (size_t)grown * sizeof(*more));
            if (!more) {
                break;
            }
            if (cap) {
                memcpy(more, names, (size_t)cap * sizeof(*more));
            }
            names = more;
            cap = grown;
        }
        const char *name = cbm_arena_strdup(&e->arena, ent->name);
        if (name) {
            names[(*count)++] = name;
        }
    }
    cbm_closedir(d);
    if (*count > 1) {
        qsort(names, (size_t)*count, sizeof(*names), py_env_cmp_name);
    }
    return names;
}

static void py_env_add_site(py_env_t *e, const char *site) {
    char real[PY_ENV_PATH];
    if (e->site_count == PY_ENV_MAX_ENVS || !py_env_is_dir(site) ||
        !cbm_canonical_path(site, real, sizeof(real))) {
        return;
    }
    const char *owned = cbm_arena_strdup(&e->arena, real);
    for (int i = 0; i < e->site_count; i++) {
        if (!owned || strcmp(e->sites[i], owned) == 0) {
            return;
        }
    }
    if (owned) {
        e->sites[e->site_count++] = owned;
    }
}

/* "python3.13" from the version line of a pyvenv.cfg ("version = 3.13.1", or uv's
 * "version_info"), or NULL. An upgraded environment keeps the old version's
 * directory. */
static const char *py_env_version_dir(py_env_t *e, const char *cfg, int64_t size) {
    char text[CBM_SZ_4K];
    FILE *f = size > 0 ? cbm_fopen(cfg, "rb") : NULL;
    size_t n = f ? fread(text, 1, sizeof(text) - 1, f) : 0;
    if (f) {
        (void)fclose(f);
    }
    text[n] = '\0';
    for (const char *line = text; *line;) {
        int major = 0;
        int minor = 0;
        if (sscanf(line, "version = %d.%d", &major, &minor) == 2 ||
            sscanf(line, "version_info = %d.%d", &major, &minor) == 2) {
            return cbm_arena_sprintf(&e->arena, "python%d.%d", major, minor);
        }
        line += strcspn(line, "\n");
        line += *line == '\n';
    }
    return NULL;
}

/* The environments right inside `dir`: its directories with a pyvenv.cfg,
 * whatever their name. A link is not followed (cbm_path_info_utf8). */
static void py_env_find_in(py_env_t *e, const char *dir) {
    int count = 0;
    const char **names = py_env_list(e, dir, &count);
    for (int i = 0; i < count; i++) {
        const char *env = cbm_arena_sprintf(&e->arena, "%s/%s", dir, names[i]);
        const char *cfg = env ? cbm_arena_sprintf(&e->arena, "%s/pyvenv.cfg", env) : NULL;
        int64_t size = 0;
        if (!cfg || !py_env_is_file(cfg, &size) || !py_env_is_dir(env)) {
            continue;
        }
        const char *windows = cbm_arena_sprintf(&e->arena, "%s/Lib/site-packages", env);
        const char *lib = cbm_arena_sprintf(&e->arena, "%s/lib", env);
        if (!windows || !lib) {
            continue;
        }
        int versions = 0;
        const char **python = py_env_is_dir(lib) ? py_env_list(e, lib, &versions) : NULL;
        int before = e->site_count;
        const char *own = py_env_version_dir(e, cfg, size);
        for (int round = own ? 0 : 1; round < 2 && e->site_count == before; round++) {
            for (int v = 0; v < versions; v++) {
                const char *site =
                    (round ? strncmp(python[v], "python", strlen("python"))
                           : strcmp(python[v], own)) == 0
                        ? cbm_arena_sprintf(&e->arena, "%s/%s/site-packages", lib, python[v])
                        : NULL;
                if (site) {
                    py_env_add_site(e, site);
                }
            }
        }
        if (e->site_count == before) {
            py_env_add_site(e, windows);
        }
    }
}

/* The environments of the run: beside the root, then beside each inner
 * pyproject.toml, in path order. Where two hold one library, the first is read. */
static void py_env_find(py_env_t *e, const char *repo_path, const cbm_file_info_t *files,
                        int file_count) {
    static const char project[] = "pyproject.toml";
    py_env_find_in(e, repo_path);
    const char **dirs = cbm_arena_alloc(&e->arena, (size_t)file_count * sizeof(*dirs));
    int count = 0;
    for (int i = 0; dirs && i < file_count; i++) {
        const char *rel = files[i].rel_path;
        size_t len = rel ? strlen(rel) : 0;
        size_t tail = sizeof(project) - 1;
        if (len <= tail + 1 || rel[len - tail - 1] != '/' ||
            strcmp(rel + len - tail, project) != 0) {
            continue;
        }
        const char *dir =
            cbm_arena_sprintf(&e->arena, "%s/%.*s", repo_path, (int)(len - tail - 1), rel);
        if (dir) {
            dirs[count++] = dir;
        }
    }
    if (count > 1) {
        qsort(dirs, (size_t)count, sizeof(*dirs), py_env_cmp_name);
    }
    for (int i = 0; i < count; i++) {
        py_env_find_in(e, dirs[i]);
    }
}

/* The file's text, hashed after its name. */
static void py_env_hash_file(cbm_sha256_ctx *sha, const char *name, const char *path) {
    cbm_sha256_update(sha, name, strlen(name) + 1);
    FILE *f = cbm_fopen(path, "rb");
    char block[CBM_SZ_4K];
    for (size_t n = f ? fread(block, 1, sizeof(block), f) : 0; n > 0;
         n = fread(block, 1, sizeof(block), f)) {
        cbm_sha256_update(sha, block, n);
    }
    if (f) {
        (void)fclose(f);
    }
}

/* Add an environment to the line a reader gets: ".venv, Python 3.13, 24 packages".
 * `rel`: its site-packages below the root, "/.venv/lib/python3.13/site-packages". */
static void py_env_describe(char *text, size_t size, const char *rel, int packages) {
    static const char unix_lib[] = "/lib/python";
    size_t len = strlen(text);
    const char *lib = strstr(rel, unix_lib);
    const char *version = lib ? lib + sizeof(unix_lib) - 1 : "";
    const char *env_end = lib ? lib : strstr(rel, "/Lib/");
    rel += *rel == '/';
    snprintf(text + len, size - len, "%s%.*s%s%.*s, %d package%s", len ? "; " : "",
             env_end ? (int)(env_end - rel) : (int)strlen(rel), rel, lib ? ", Python " : "",
             (int)strcspn(version, "/"), version, packages, packages == 1 ? "" : "s");
}

bool cbm_py_env_digest(const char *repo_path, const cbm_file_info_t *files, int file_count,
                       char out[CBM_SHA256_HEX_LEN + 1], char *text, size_t text_size) {
    static const char domain[] = "cbm-python-environment-v1";
    bool python = false;
    for (int i = 0; i < file_count && !python; i++) {
        python = files[i].language == CBM_LANG_PYTHON;
    }
    if (text) {
        text[0] = '\0';
    }
    char root[PY_ENV_PATH];
    if (!python || !repo_path || !cbm_canonical_path(repo_path, root, sizeof(root))) {
        return false;
    }
    py_env_t e = {0};
    cbm_arena_init(&e.arena);
    py_env_find(&e, repo_path, files, file_count);
    cbm_sha256_ctx sha;
    cbm_sha256_init(&sha);
    cbm_sha256_update(&sha, domain, sizeof(domain));
    for (int i = 0; i < e.site_count; i++) {
        /* (py_env_add_site took its canonical path) */
        size_t own = strlen(root);
        const char *rel = strncmp(e.sites[i], root, own) == 0 ? e.sites[i] + own : "";
        cbm_sha256_update(&sha, rel, strlen(rel) + 1);
        int count = 0;
        int packages = 0;
        const char **names = py_env_list(&e, e.sites[i], &count);
        for (int k = 0; k < count; k++) {
            if (strcmp(names[k], "__pycache__") == 0) {
                continue;
            }
            cbm_sha256_update(&sha, names[k], strlen(names[k]) + 1);
            size_t len = strlen(names[k]);
            size_t tail = strlen(".dist-info");
            if (len <= tail || strcmp(names[k] + len - tail, ".dist-info") != 0) {
                continue;
            }
            packages++;
            int64_t size = 0;
            const char *dir = cbm_arena_sprintf(&e.arena, "%s/%s", e.sites[i], names[k]);
            const char *origin = dir ? cbm_arena_sprintf(&e.arena, "%s/direct_url.json", dir) : "";
            const char *record = dir ? cbm_arena_sprintf(&e.arena, "%s/RECORD", dir) : NULL;
            if (record && py_env_is_file(origin, &size)) {
                py_env_hash_file(&sha, "RECORD", record);
            }
        }
        if (text) {
            py_env_describe(text, text_size, rel, packages);
        }
    }
    uint8_t digest[CBM_SHA256_DIGEST_LEN];
    cbm_sha256_final(&sha, digest);
    for (int i = 0; i < CBM_SHA256_DIGEST_LEN; i++) {
        snprintf(out + (size_t)i * 2, 3, "%02x", digest[i]);
    }
    bool found = e.site_count > 0;
    cbm_arena_destroy(&e.arena);
    return found;
}

/* ── Modules ──────────────────────────────────────────────────────── */

/* Whether `path` leads, links followed, to a place inside `site`. */
static bool py_env_inside(const char *path, const char *site) {
    char real[PY_ENV_PATH];
    size_t len = strlen(site);
    return cbm_canonical_path(path, real, sizeof(real)) && strncmp(real, site, len) == 0 &&
           (real[len] == '/' || real[len] == '\\');
}

/* The file of module `slashed` ("sqlalchemy/orm") in a site: the stubs package
 * first, then the stub beside the source, then the source (PEP 561). */
static const char *py_env_module_file(py_env_t *e, const char *site, const char *slashed,
                                      bool *is_package, int64_t *size) {
    size_t top = strcspn(slashed, "/");
    static const char *const forms[] = {"%s/%.*s-stubs%s/__init__.pyi", "%s/%.*s-stubs%s.pyi",
                                        "%s/%.*s%s/__init__.pyi",       "%s/%.*s%s.pyi",
                                        "%s/%.*s%s/__init__.py",        "%s/%.*s%s.py"};
    for (size_t i = 0; i < sizeof(forms) / sizeof(forms[0]); i++) {
        if (i == 1 && !slashed[top]) {
            continue; /* a stubs package is a directory */
        }
        char path[PY_ENV_PATH];
        int n = snprintf(path, sizeof(path), forms[i], site, (int)top, slashed, slashed + top);
        if (n > 0 && (size_t)n < sizeof(path) && py_env_is_file(path, size) &&
            py_env_inside(path, site)) {
            *is_package = i % 2 == 0;
            return cbm_arena_strdup(&e->arena, path);
        }
    }
    return NULL;
}

static bool py_env_grow(void **items, int count, int *cap, size_t size) {
    if (count < *cap) {
        return true;
    }
    int grown = *cap ? *cap * 2 : CBM_SZ_64;
    void *more = cbm_realloc(CBM_MEM_CLASS_RESOLVE, *items, (size_t)grown * size);
    if (!more) {
        return false;
    }
    *items = more;
    *cap = grown;
    return true;
}

/* The environment's module of exactly this name, or NULL. */
static py_lib_t *py_env_module(py_env_t *e, const char *name, size_t len) {
    char key[CBM_SZ_512];
    if (len == 0 || len >= sizeof(key)) {
        return NULL;
    }
    memcpy(key, name, len);
    key[len] = '\0';
    /* typing's backport: the engine knows its names as typing's own */
    if (strcmp(key, "typing_extensions") == 0) {
        return NULL;
    }
    void *known = cbm_ht_get(e->by_name, key);
    if (known) {
        return known == PY_LIB_ABSENT ? NULL : e->libs[(uintptr_t)known - 1];
    }
    const char *owned = cbm_arena_strdup(&e->arena, key);
    if (!owned) {
        return NULL;
    }
    /* a module of an absent package is absent: no file is looked for */
    const char *dot = strrchr(key, '.');
    char *slashed = cbm_arena_strdup(&e->arena, key);
    for (char *c = slashed; c && *c; c++) {
        *c = *c == '.' ? '/' : *c;
    }
    const char *path = NULL;
    bool is_package = false;
    int64_t size = 0;
    char dir[PY_ENV_PATH];
    for (int i = 0; slashed && !path && i < e->site_count; i++) {
        if (dot) {
            /* the parent's directory, under either name, has to be there */
            size_t top = strcspn(slashed, "/");
            size_t parent = (size_t)(dot - key);
            snprintf(dir, sizeof(dir), "%s/%.*s", e->sites[i], (int)parent, slashed);
            bool held = py_env_is_dir(dir);
            snprintf(dir, sizeof(dir), "%s/%.*s-stubs%.*s", e->sites[i], (int)top, slashed,
                     (int)(parent - top), slashed + top);
            if (!held && !py_env_is_dir(dir)) {
                continue;
            }
        }
        path = py_env_module_file(e, e->sites[i], slashed, &is_package, &size);
    }
    /* A module of the project has the name already: its definitions stay. */
    const char *qn = path ? cbm_arena_sprintf(&e->arena, "%s.%s", e->ctx->project_name, key) : NULL;
    const cbm_gbuf_node_t *node = qn ? cbm_gbuf_find_by_qn(e->ctx->gbuf, qn) : NULL;
    py_lib_t *lib = NULL;
    if (path && !(node && node->label && strcmp(node->label, "Module") == 0) &&
        py_env_grow((void **)&e->libs, e->lib_count, &e->lib_cap, sizeof(*e->libs))) {
        lib = cbm_arena_alloc(&e->arena, sizeof(*lib));
    }
    if (!lib) {
        cbm_ht_set(e->by_name, owned, PY_LIB_ABSENT);
        return NULL;
    }
    *lib = (py_lib_t){.name = owned, .path = path, .size = size, .is_package = is_package};
    lib->rel = cbm_arena_sprintf(&e->arena, is_package ? "%s/__init__.py" : "%s.py", slashed);
    e->libs[e->lib_count++] = lib;
    cbm_ht_set(e->by_name, owned, (void *)(uintptr_t)e->lib_count);
    return lib;
}

/* The dotted path an import row of the module `name` means: a relative one is
 * joined to the package it is written in. NULL: above the top package. */
static const char *py_env_absolute(CBMArena *a, const char *name, bool is_package,
                                   const char *path) {
    size_t level = strspn(path, ".");
    if (level == 0) {
        return path;
    }
    size_t len = strlen(name);
    for (size_t up = is_package ? 1 : 0; up < level; up++) {
        while (len > 0 && name[len - 1] != '.') {
            len--;
        }
        if (len == 0) {
            return NULL;
        }
        len--; /* the dot */
    }
    return path[level] ? cbm_arena_sprintf(a, "%.*s.%s", (int)len, name, path + level)
                       : cbm_arena_strndup(a, name, len);
}

/* What the local name of an import row stands for: `import a.b` binds a. */
static const char *py_env_bound_path(CBMArena *a, const CBMImport *imp, const char *path) {
    const char *leaf = strrchr(path, '.');
    leaf = leaf ? leaf + 1 : path;
    size_t len = strlen(imp->local_name);
    if (strcmp(leaf, imp->local_name) != 0 && strncmp(path, imp->local_name, len) == 0 &&
        path[len] == '.') {
        return cbm_arena_strndup(a, path, len);
    }
    return path;
}

/* Index what the module binds: its definitions, its imports, its stars. */
static void py_env_index(py_env_t *e, py_lib_t *lib) {
    const CBMFileResult *fr = lib->result;
    lib->own = cbm_ht_create(CBM_SZ_64);
    lib->imports = cbm_ht_create(CBM_SZ_64);
    lib->stars =
        cbm_arena_alloc(&e->arena, (size_t)(fr->py_namespace.count + 1) * sizeof(*lib->stars));
    const char *scope = cbm_arena_sprintf(&e->arena, "%s.%s", e->ctx->project_name, lib->name);
    if (!lib->own || !lib->imports || !lib->stars || !scope) {
        e->failed = true;
        return;
    }
    size_t scope_len = strlen(scope);
    for (int i = 0; i < fr->defs.count; i++) {
        const CBMDefinition *d = &fr->defs.items[i];
        if (!d->qualified_name || !d->name || strncmp(d->qualified_name, scope, scope_len) != 0 ||
            d->qualified_name[scope_len] != '.' ||
            strcmp(d->qualified_name + scope_len + 1, d->name) != 0 ||
            cbm_ht_has(lib->own, d->name)) {
            continue;
        }
        cbm_ht_set(lib->own, d->name, (void *)(uintptr_t)(i + 1));
    }
    for (int i = 0; i < fr->imports.count; i++) {
        const CBMImport *imp = &fr->imports.items[i];
        if (imp->function_scope || !imp->local_name || !imp->module_path) {
            continue;
        }
        const char *path = py_env_absolute(&e->arena, lib->name, lib->is_package, imp->module_path);
        if (path) {
            cbm_ht_set(lib->imports, imp->local_name,
                       (void *)py_env_bound_path(&e->arena, imp, path));
        }
    }
    for (int i = 0; i < fr->py_namespace.count; i++) {
        const CBMPyNamespaceFact *f = &fr->py_namespace.items[i];
        if (f->kind != CBM_PY_NS_IMPORT_STAR || f->relative_level >= CBM_SZ_64) {
            continue;
        }
        char dots[CBM_SZ_64];
        memset(dots, '.', f->relative_level);
        dots[f->relative_level] = '\0';
        const char *raw =
            cbm_arena_sprintf(&e->arena, "%s%s", dots, f->module_name ? f->module_name : "");
        const char *path = raw ? py_env_absolute(&e->arena, lib->name, lib->is_package, raw) : NULL;
        if (path) {
            lib->stars[lib->star_count++] = path;
        }
    }
}

/* ── Reading ──────────────────────────────────────────────────────── */

typedef struct {
    py_env_t *env;
    py_lib_t **libs;
    int count;
    atomic_int next;
    bool pooled; /* workers of their own threads, which hold parser memory */
} py_env_read_t;

static void py_env_read_one(const py_env_t *e, py_lib_t *lib) {
    FILE *f = cbm_fopen(lib->path, "rb");
    if (!f) {
        return;
    }
    char *source = cbm_alloc(CBM_MEM_CLASS_EXTRACT, (size_t)lib->size + PY_ENV_LOOKAHEAD);
    size_t n = source ? fread(source, 1, (size_t)lib->size, f) : 0;
    (void)fclose(f);
    if (n > 0) {
        memset(source + n, 0, (size_t)lib->size - n + PY_ENV_LOOKAHEAD);
        lib->result = cbm_extract_declarations(source, (int)n, CBM_LANG_PYTHON,
                                               e->ctx->project_name, lib->rel, CBM_EXTRACT_BUDGET);
        if (lib->result) {
            cbm_free_tree(lib->result);
            cbm_result_compact(lib->result);
        }
    }
    cbm_free(CBM_MEM_CLASS_EXTRACT, source);
}

static void py_env_read_worker(int worker, void *ud) {
    (void)worker;
    py_env_read_t *r = ud;
    for (int i = atomic_fetch_add(&r->next, 1); i < r->count; i = atomic_fetch_add(&r->next, 1)) {
        py_env_read_one(r->env, r->libs[i]);
        if (r->pooled) { /* as extract_worker (pass_parallel.c) */
            cbm_destroy_thread_parser();
            cbm_slab_reclaim();
        }
    }
    if (r->pooled) {
        cbm_work_arena_release();
        cbm_slab_destroy_thread();
        cbm_kind_in_set_free_cache();
    }
}

/* Read the modules asked for since the last call. False when there is none. */
static bool py_env_read(py_env_t *e, int worker_count) {
    py_lib_t **batch =
        cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)(e->lib_count + 1) * sizeof(*batch));
    int count = 0;
    bool any = false;
    for (int i = 0; batch && i < e->lib_count; i++) {
        py_lib_t *lib = e->libs[i];
        if (!lib->requested || lib->ready) {
            continue;
        }
        lib->ready = true;
        any = true;
        if (lib->size <= 0 || lib->size > PY_ENV_MAX_FILE) {
            continue;
        }
        if (e->bytes + lib->size > PY_ENV_MAX_TOTAL) {
            e->capped = true;
            continue;
        }
        e->bytes += lib->size;
        batch[count++] = lib;
    }
    if (count > 0) {
        py_env_read_t r = {.env = e, .libs = batch, .count = count, .pooled = worker_count > 1};
        atomic_init(&r.next, 0);
        cbm_parallel_for(worker_count, py_env_read_worker, &r,
                         (cbm_parallel_for_opts_t){.max_workers = worker_count});
    }
    for (int i = 0; i < count; i++) {
        if (batch[i]->result) {
            py_env_index(e, batch[i]);
        }
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, batch);
    return any;
}

/* ── Names ────────────────────────────────────────────────────────── */

typedef struct {
    py_lib_t *lib;
    const char *name; /* the module's own name; NULL: the module itself */
    const char *rest; /* what the path names inside it ("" for nothing) */
} py_ref_t;

/* Whether the module's content can be asked; asks for it when it was not read. */
static bool py_env_ready(py_lib_t *lib, bool *pending) {
    if (!lib->ready) {
        lib->requested = true;
        *pending = true;
    }
    return lib->ready && lib->result;
}

/* `name` in the module's namespace: its own (*owner) or an import's (*path). */
static bool py_env_bound(py_env_t *e, py_lib_t *lib, const char *name, int depth, py_lib_t **owner,
                         const char **path, bool *pending) {
    if (!py_env_ready(lib, pending) || lib->visit == e->visit || depth > PY_ENV_MAX_HOPS) {
        return false;
    }
    lib->visit = e->visit;
    if (cbm_ht_has(lib->own, name)) {
        *owner = lib;
        return true;
    }
    *path = cbm_ht_get(lib->imports, name);
    if (*path) {
        return true;
    }
    for (int i = 0; name[0] != '_' && i < lib->star_count; i++) {
        py_lib_t *star = py_env_module(e, lib->stars[i], strlen(lib->stars[i]));
        if (star && py_env_bound(e, star, name, depth + 1, owner, path, pending)) {
            return true;
        }
    }
    return false;
}

/* The declaration a dotted path names, through every re-export. *pending: a
 * module on the way has to be read first. */
static bool py_env_resolve(py_env_t *e, const char *path, py_ref_t *out, bool *pending) {
    *pending = false;
    for (int hop = 0; hop < PY_ENV_MAX_HOPS; hop++) {
        /* the longest module before the last name; a lone name is a module */
        size_t len = strlen(path);
        py_lib_t *lib = strchr(path, '.') ? NULL : py_env_module(e, path, len);
        if (lib) {
            *out = (py_ref_t){.lib = lib, .rest = ""};
            return true;
        }
        while (!lib && len > 0) {
            while (len > 0 && path[len - 1] != '.') {
                len--;
            }
            if (len == 0) {
                return false;
            }
            len--; /* the dot */
            lib = py_env_module(e, path, len);
        }
        if (!lib) {
            return false;
        }
        const char *first = path + len + 1;
        size_t first_len = strcspn(first, ".");
        const char *name = cbm_arena_strndup(&e->arena, first, first_len);
        const char *rest = first[first_len] ? first + first_len + 1 : "";
        py_lib_t *owner = NULL;
        const char *target = NULL;
        e->visit++;
        bool bound = name && py_env_bound(e, lib, name, 0, &owner, &target, pending);
        if (owner) {
            *out = (py_ref_t){.lib = owner, .name = name, .rest = rest};
            return true;
        }
        if (*pending) {
            return false;
        }
        if (!bound || strcmp(target, path) == 0) { /* `from pkg import module` */
            lib = rest[0] ? NULL : py_env_module(e, path, strlen(path));
            *out = (py_ref_t){.lib = lib, .rest = ""};
            return lib != NULL;
        }
        path = rest[0] ? cbm_arena_sprintf(&e->arena, "%s.%s", target, rest) : target;
        if (!path) {
            return false;
        }
    }
    return false;
}

/* ── What the project needs ───────────────────────────────────────── */

static void py_env_want(py_env_t *e, const char *path) {
    if (!path || cbm_ht_has(e->wanted, path)) {
        return;
    }
    cbm_ht_set(e->wanted, path, (void *)path);
    if (!py_env_grow((void **)&e->queue, e->queue_count, &e->queue_cap, sizeof(*e->queue))) {
        e->failed = true;
        return;
    }
    e->queue[e->queue_count++] = path;
}

typedef void (*py_env_name_fn)(void *ud, const char *name, size_t len);

/* Every (dotted) name of a type text, quoted ones too. */
static void py_env_names(const char *text, py_env_name_fn fn, void *ud) {
    static const char word[] = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_0123456789.";
    for (const char *p = text ? text : ""; *p;) {
        size_t n = strspn(p, word);
        if (n == 0) {
            p++;
            continue;
        }
        if (p[0] != '.' && !(p[0] >= '0' && p[0] <= '9') && p[n - 1] != '.') {
            fn(ud, p, n);
        }
        p += n;
    }
}

typedef struct {
    py_env_t *env;
    const py_lib_t *lib;
} py_grow_t;

// cppcheck-suppress constParameterCallback
static void py_env_want_name(void *ud, const char *name, size_t len) {
    const py_grow_t *g = ud;
    /* a builtin is bound by no module */
    size_t head = 0;
    while (head < len && name[head] != '.') {
        head++;
    }
    char key[CBM_SZ_256];
    if (head >= sizeof(key)) {
        return;
    }
    memcpy(key, name, head);
    key[head] = '\0';
    if (g->lib->star_count == 0 && !cbm_ht_has(g->lib->own, key) &&
        !cbm_ht_has(g->lib->imports, key)) {
        return;
    }
    py_env_want(g->env, cbm_arena_sprintf(&g->env->arena, "%s.%.*s", g->lib->name, (int)len, name));
}

/* Add the names in the text of a file to e->words. */
static void py_env_add_words(py_env_t *e, const char *text) {
    size_t len = 0;
    for (const char *p = text ? text : ""; *p; p += len + (p[len] != '\0')) {
        for (len = 0; isalnum((unsigned char)p[len]) || p[len] == '_' || (p[len] & 0x80);) {
            len++;
        }
        char key[CBM_SZ_256];
        if (len == 0 || len >= sizeof(key)) {
            continue;
        }
        memcpy(key, p, len);
        key[len] = '\0';
        const char *own = cbm_ht_has(e->words, key) ? NULL : cbm_arena_strdup(&e->arena, key);
        if (own) {
            cbm_ht_set(e->words, own, (void *)own);
        }
    }
}

/* Whether a member's name stands in the text that is read, so that its type can
 * matter. Python itself calls the `__names__`. */
static bool py_env_written(const py_env_t *e, const char *name, size_t len) {
    char key[CBM_SZ_256];
    if (len >= sizeof(key) || (len > 2 && name[0] == '_' && name[1] == '_')) {
        return true;
    }
    memcpy(key, name, len);
    key[len] = '\0';
    return cbm_ht_has(e->words, key);
}

/* Want what a declaration's types name: of a class its bases and the types of the
 * members that are written, else the type of the function or variable. */
static void py_env_grow_def(py_env_t *e, const py_ref_t *ref) {
    const CBMFileResult *fr = ref->lib->result;
    py_grow_t grow = {e, ref->lib};
    int first = (int)(uintptr_t)cbm_ht_get(ref->lib->own, ref->name) - 1;
    const char *qn = fr->defs.items[first].qualified_name;
    if (cbm_ht_has(e->grown, qn)) {
        return;
    }
    cbm_ht_set(e->grown, qn, (void *)qn);
    for (int i = first; i < fr->defs.count; i++) {
        const CBMDefinition *d = &fr->defs.items[i];
        bool self = d->qualified_name && strcmp(d->qualified_name, qn) == 0;
        if (!self && !(d->parent_class && strcmp(d->parent_class, qn) == 0)) {
            continue;
        }
        for (int b = 0; self && d->base_classes && d->base_classes[b]; b++) {
            py_env_names(d->base_classes[b], py_env_want_name, &grow);
        }
        if (self || (d->name && py_env_written(e, d->name, strlen(d->name)))) {
            py_env_names(d->return_type, py_env_want_name, &grow);
            py_env_names(d->type_facts ? d->type_facts->value_type : NULL, py_env_want_name, &grow);
        }
    }
    for (int i = 0; i < fr->field_types.count; i++) {
        const CBMFieldType *f = &fr->field_types.items[i];
        if (f->class_qn && strcmp(f->class_qn, qn) == 0 && f->field_name &&
            py_env_written(e, f->field_name, strlen(f->field_name))) {
            py_env_names(f->type_text, py_env_want_name, &grow);
        }
    }
}

/* Read until nothing wanted leads to an unread module. */
static void py_env_close(py_env_t *e, int worker_count) {
    for (;;) {
        int waiting = 0;
        for (int i = 0; i < e->queue_count && !e->failed; i++) { /* the queue grows */
            const char *path = e->queue[i];
            py_ref_t ref;
            bool pending = false;
            if (py_env_resolve(e, path, &ref, &pending)) {
                if (ref.name) {
                    py_env_grow_def(e, &ref);
                }
            } else if (pending) {
                e->queue[waiting++] = path;
            }
        }
        e->queue_count = waiting;
        if (e->failed || waiting == 0 || !py_env_read(e, worker_count)) {
            return;
        }
    }
}

/* ── The project's side ───────────────────────────────────────────── */

/* A project file's imports from the environment: local name -> dotted path. */
typedef struct {
    py_env_t *env;
    CBMHashTable *imports;
} py_file_t;

/* Whether the project itself holds the top-level module `top` for a file: its
 * package (cbm_pipeline_python_import_qn), or a module in a directory above the
 * file. Python takes the library only where there is none. */
static bool py_env_own_module(const cbm_pipeline_ctx_t *ctx, const char *rel, const char *top) {
    char *package =
        cbm_pipeline_python_import_qn(ctx->python_packages, ctx->project_name, rel, top);
    if (package) {
        safe_free(package);
        return true;
    }
    char path[CBM_SZ_1K];
    for (size_t len = strlen(rel);;) {
        while (len > 0 && rel[len - 1] != '/') {
            len--;
        }
        int n = snprintf(path, sizeof(path), "%.*s%s.py", (int)len, rel, top);
        if (n > 0 && (size_t)n < sizeof(path) && ctx->indexed_files &&
            cbm_ht_has(ctx->indexed_files, path)) {
            return true;
        }
        if (len == 0) {
            return false;
        }
        len--; /* the slash */
    }
}

static bool py_env_file_begin(py_env_t *e, const CBMFileResult *fr, const char *rel,
                              py_file_t *out) {
    *out = (py_file_t){.env = e};
    for (int i = 0; i < fr->imports.count; i++) {
        const CBMImport *imp = &fr->imports.items[i];
        if (!imp->local_name || !imp->module_path || imp->module_path[0] == '.') {
            continue;
        }
        char top[CBM_SZ_256];
        size_t len = strcspn(imp->module_path, ".");
        if (len == 0 || len >= sizeof(top)) {
            continue;
        }
        memcpy(top, imp->module_path, len);
        top[len] = '\0';
        const char *path = imp->module_path;
        py_lib_t *lib = NULL;
        for (size_t end = strlen(path); !lib && end > 0;) {
            lib = py_env_module(e, path, end);
            while (end > 0 && path[end - 1] != '.') {
                end--;
            }
            end = end > 0 ? end - 1 : 0;
        }
        if (!lib || py_env_own_module(e->ctx, rel, top)) {
            continue;
        }
        if (!out->imports) {
            out->imports = cbm_ht_create(CBM_SZ_16);
        }
        const char *bound = cbm_arena_strdup(&e->arena, path);
        bound = bound ? py_env_bound_path(&e->arena, imp, bound) : NULL;
        const char *local = cbm_arena_strdup(&e->arena, imp->local_name);
        if (!out->imports || !bound || !local) {
            break;
        }
        cbm_ht_set(out->imports, local, (void *)bound);
    }
    return out->imports != NULL;
}

/* The library path a name of the file's text means, or NULL. */
static const char *py_env_file_path(const py_file_t *f, const char *name, size_t len) {
    char head[CBM_SZ_256];
    size_t n = 0;
    while (n < len && name[n] != '.') {
        n++;
    }
    if (n >= sizeof(head)) {
        return NULL;
    }
    memcpy(head, name, n);
    head[n] = '\0';
    const char *bound = cbm_ht_get(f->imports, head);
    return bound ? cbm_arena_sprintf(&f->env->arena, "%s%.*s", bound, (int)(len - n), name + n)
                 : NULL;
}

// cppcheck-suppress constParameterCallback
static void py_env_want_file_name(void *ud, const char *name, size_t len) {
    const py_file_t *f = ud;
    py_env_want(f->env, py_env_file_path(f, name, len));
}

/* Want every library name in the text of a project file: what it imports, and
 * what it takes from an imported module. */
static void py_env_want_file(const py_file_t *f, const CBMFileResult *fr, const char *text) {
    for (int i = 0; i < fr->imports.count; i++) { /* source order */
        const char *local = fr->imports.items[i].local_name;
        void *path = local ? cbm_ht_get(f->imports, local) : NULL;
        if (path) {
            py_env_want(f->env, path);
        }
    }
    py_env_names(text, py_env_want_file_name, (void *)f);
}

/* The text of a file, or NULL; to be freed. */
static char *py_env_text(const char *path) {
    int64_t size = 0;
    FILE *f = py_env_is_file(path, &size) && size > 0 ? cbm_fopen(path, "rb") : NULL;
    char *text = f ? cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)size + 1) : NULL;
    if (text) {
        text[fread(text, 1, (size_t)size, f)] = '\0';
    }
    if (f) {
        (void)fclose(f);
    }
    return text;
}

/* ── What an update can meet ──────────────────────────────────────── */

/* The definitions of the files an update does not read, by name. What the read
 * files write leads to some of them, those to others by the names their types
 * have, and all of them to the libraries. A name stands for every definition that
 * has it: too much is read at times, nothing is missed. */
typedef struct {
    py_env_t *env;
    const CBMLSPDef *defs;
    int count;
    CBMHashTable *by_key; /* a name, or the class QN for a member -> index + 1 */
    int *next;            /* the next one of the key, + 1 */
    CBMHashTable *met;    /* names */
    const char **queue;
    int queue_count;
    int queue_cap;
    const CBMLSPDef *from; /* whose types are being read */
} py_reach_t;

/* Every definition of the name in the files the update does not read. */
static void py_env_meet_name(py_reach_t *r, const char *name) {
    if ((int)(uintptr_t)cbm_ht_get(r->by_key, name) == 0 || cbm_ht_has(r->met, name)) {
        return;
    }
    const char *own = cbm_arena_strdup(&r->env->arena, name);
    if (!own ||
        !py_env_grow((void **)&r->queue, r->queue_count, &r->queue_cap, sizeof(*r->queue))) {
        r->env->failed = true;
        return;
    }
    cbm_ht_set(r->met, own, (void *)own);
    r->queue[r->queue_count++] = own;
}

static void py_env_meet_word(const char *name, void *value, void *ud) {
    (void)value;
    py_env_meet_name(ud, name);
}

/* A (dotted) name in a type of the definition r->from. */
static void py_env_meet(void *ud, const char *name, size_t len) {
    py_reach_t *r = ud;
    py_env_t *e = r->env;
    size_t last = len;
    while (last > 0 && name[last - 1] != '.') {
        last--;
    }
    const char *leaf = cbm_arena_strndup(&e->arena, name + last, len - last);
    if (!leaf) {
        e->failed = true;
        return;
    }
    /* what the module of `from` imports by the name, which may be another */
    for (int i = (int)(uintptr_t)cbm_ht_get(r->by_key, leaf); i > 0; i = r->next[i - 1]) {
        const CBMLSPDef *d = &r->defs[i - 1];
        if (strcmp(d->label, "PyReexport") != 0 || !d->method_names_str || !d->receiver_type ||
            strcmp(d->def_module_qn, r->from->def_module_qn) != 0) {
            continue;
        }
        if (d->receiver_type[0] != '.') {
            py_env_want(
                e, cbm_arena_sprintf(&e->arena, "%s.%s", d->receiver_type, d->method_names_str));
        }
        py_env_meet_name(r, d->method_names_str);
    }
    py_env_meet_name(r, leaf);
}

/* Meet the names of a stored type. A QN in it begins with the project's name, which
 * is no name of Python's ("home-me-app"); one of a library has to be read. */
static void py_env_meet_text(py_reach_t *r, const char *text) {
    py_env_t *e = r->env;
    const char *project = e->ctx->project_name;
    size_t len = strlen(project);
    for (const char *p = text; p && *p;) {
        const char *qn = strstr(p, project);
        while (qn && qn[len] != '.') {
            qn = strstr(qn + 1, project);
        }
        if (qn != p) {
            py_env_names(qn ? cbm_arena_strndup(&e->arena, p, (size_t)(qn - p)) : p, py_env_meet,
                         r);
        }
        if (!qn) {
            return;
        }
        const char *path = qn + len + 1;
        size_t n = 0;
        while (isalnum((unsigned char)path[n]) || path[n] == '_' || path[n] == '.' ||
               (path[n] & 0x80)) {
            n++;
        }
        py_env_want(e, cbm_arena_strndup(&e->arena, path, n));
        py_env_meet(r, path, n);
        p = path + n;
    }
}

/* Meet what the types of a definition name; of a class's fields, those that the
 * read files write. */
static void py_env_meet_def(py_reach_t *r, const CBMLSPDef *d) {
    r->from = d;
    py_env_meet_text(r, d->embedded_types);
    py_env_meet_text(r, d->base_args);
    py_env_meet_text(r, d->return_types);
    for (const char *p = d->field_defs; p && *p;) {
        size_t len = strcspn(p, "|");
        const char *colon = memchr(p, ':', len);
        if (colon && py_env_written(r->env, p, (size_t)(colon - p))) {
            py_env_meet_text(
                r, cbm_arena_strndup(&r->env->arena, colon + 1, (size_t)(p + len - colon - 1)));
        }
        p += len + (p[len] == '|');
    }
    for (const char *p = d->return_types ? d->type_scope : NULL; p && *p;) {
        size_t len = strcspn(p, "|");
        const char *is = memchr(p, '=', len);
        const char *name = is ? cbm_arena_strndup(&r->env->arena, p, (size_t)(is - p)) : NULL;
        if (name && strstr(d->return_types, name)) { /* not a parameter's */
            py_env_meet_text(r,
                             cbm_arena_strndup(&r->env->arena, is + 1, (size_t)(p + len - is - 1)));
        }
        p += len + (p[len] == '|');
    }
}

/* Want the libraries behind the definitions that the read files can meet. */
static void py_env_reach(py_env_t *e, const cbm_py_env_rest_t *rest) {
    py_reach_t r = {.env = e, .defs = rest->defs, .count = rest->def_count};
    r.by_key = cbm_ht_create(CBM_SZ_1K);
    r.met = cbm_ht_create(CBM_SZ_1K);
    r.next = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (size_t)(r.count + 1) * sizeof(*r.next));
    e->failed = e->failed || !r.by_key || !r.met || !r.next;
    for (int i = 0; !e->failed && i < r.count; i++) {
        const CBMLSPDef *d = &r.defs[i];
        bool record = d->label && strncmp(d->label, "Py", 2) == 0;
        const char *key = d->receiver_type && !record ? d->receiver_type : d->short_name;
        if (d->lang == CBM_LANG_PYTHON && d->label && d->def_module_qn && key) {
            r.next[i] = (int)(uintptr_t)cbm_ht_get(r.by_key, key);
            cbm_ht_set(r.by_key, key, (void *)(uintptr_t)(i + 1));
        }
    }
    if (!e->failed) {
        cbm_ht_foreach(e->words, py_env_meet_word, &r);
    }
    for (int i = 0; !e->failed && i < r.queue_count; i++) { /* the queue grows */
        for (int d = (int)(uintptr_t)cbm_ht_get(r.by_key, r.queue[i]); d > 0; d = r.next[d - 1]) {
            const CBMLSPDef *def = &r.defs[d - 1];
            if (strncmp(def->label, "Py", 2) == 0) {
                continue;
            }
            py_env_meet_def(&r, def);
            int member = cbm_label_is_type_like(def->label)
                             ? (int)(uintptr_t)cbm_ht_get(r.by_key, def->qualified_name)
                             : 0;
            for (; member > 0; member = r.next[member - 1]) {
                const char *name = r.defs[member - 1].short_name;
                if (name && py_env_written(e, name, strlen(name))) {
                    py_env_meet_def(&r, &r.defs[member - 1]);
                }
            }
        }
    }
    cbm_ht_free(r.by_key);
    cbm_ht_free(r.met);
    cbm_free(CBM_MEM_CLASS_RESOLVE, r.next);
    cbm_free(CBM_MEM_CLASS_RESOLVE, r.queue);
}

/* ── The types the definitions name ───────────────────────────────── */

/* One file's definitions while their library types are written. */
typedef struct {
    py_env_t *env;
    CBMArena *arena;              /* the definitions' own */
    const py_lib_t *lib;          /* a library module's file, or */
    const py_file_t *file;        /* a project file */
    const CBMPyBaseIndex *typing; /* the library module's bindings of typing's names */
    const char *scope;            /* type_scope being built */
} py_attach_t;

/* The QN of the library declaration a name of the file's text means. */
static const char *py_env_type_qn(const py_attach_t *a, const char *name, size_t len) {
    const char *path =
        a->lib ? cbm_arena_sprintf(&a->env->arena, "%s.%.*s", a->lib->name, (int)len, name)
               : py_env_file_path(a->file, name, len);
    py_ref_t ref;
    bool pending = false;
    if (!path || !py_env_resolve(a->env, path, &ref, &pending) || !ref.name || ref.rest[0]) {
        return NULL;
    }
    int at = (int)(uintptr_t)cbm_ht_get(ref.lib->own, ref.name) - 1;
    const CBMDefinition *d = &ref.lib->result->defs.items[at];
    return cbm_label_is_type_like(d->label) ? cbm_arena_strdup(a->arena, d->qualified_name) : NULL;
}

static void py_env_scope_name(void *ud, const char *name, size_t len) {
    py_attach_t *a = ud;
    const char *qn = py_env_type_qn(a, name, len);
    if (!qn) {
        return;
    }
    const char *row = cbm_arena_sprintf(&a->env->arena, "%.*s=%s", (int)len, name, qn);
    a->scope = a->scope && row ? cbm_arena_sprintf(&a->env->arena, "%s|%s", a->scope, row) : row;
}

/* A base of a library class that no library declares, as the engine spells it:
 * typing's Generic and Protocol, a name of the standard library. */
static const char *py_env_known_base(const py_attach_t *a, const char *base) {
    const char *typing = a->lib ? cbm_py_typing_spelling_ix(a->typing, base) : NULL;
    const char *bound = a->lib ? cbm_ht_get(a->lib->imports, base) : NULL;
    return typing ? typing : bound ? cbm_arena_strdup(a->arena, bound) : base;
}

/* The bases of a class, each library one by its QN. */
static const char *py_env_bases(const py_attach_t *a, const char *bases) {
    const char *out = NULL;
    for (const char *p = bases; p && *p;) {
        size_t len = strcspn(p, "|");
        const char *qn = py_env_type_qn(a, p, len);
        const char *one = qn ? qn : cbm_arena_strndup(a->arena, p, len);
        if (!qn && one) {
            one = py_env_known_base(a, one);
        }
        out = out && one ? cbm_arena_sprintf(a->arena, "%s|%s", out, one) : one;
        p += len + (p[len] == '|');
    }
    return out;
}

/* ── Results that depend on the arguments ─────────────────────────── */

/* One piece of a list text: up to a `stop` outside brackets and quotes. */
static size_t py_env_piece(const char *p, const char *end, char stop) {
    int depth = 0;
    char quote = '\0';
    const char *at = p;
    for (; at < end; at++) {
        if (quote) {
            quote = *at == quote ? '\0' : quote;
        } else if (*at == '"' || *at == '\'') {
            quote = *at;
        } else if (strchr("([{", *at)) {
            depth++;
        } else if (strchr(")]}", *at)) {
            depth--;
        } else if (*at == stop && depth == 0) {
            break;
        }
    }
    return (size_t)(at - p);
}

/* [*p, *p + *len) without the blanks and the quotes around it. */
static void py_env_trim(const char **p, size_t *len) {
    while (*len > 0 && strchr(" \t\r\n\"'", **p)) {
        (*p)++;
        (*len)--;
    }
    while (*len > 0 && strchr(" \t\r\n\"'", (*p)[*len - 1])) {
        (*len)--;
    }
}

/* Whether the name is a type variable: in the function's own list, or what the
 * module, or the one it is imported from, makes with TypeVar(). */
static bool py_env_is_typevar(const py_attach_t *a, const CBMDefinition *d, const char *name,
                              size_t len) {
    const char *own = d->type_facts ? d->type_facts->type_params : NULL;
    for (const char *p = own; p && *p;) {
        size_t n = strcspn(p, "|");
        if (n == len && strncmp(p, name, len) == 0) {
            return true;
        }
        p += n + (p[n] == '|');
    }
    for (size_t i = 0; i < len; i++) {
        if (!isalnum((unsigned char)name[i]) && name[i] != '_') {
            return false;
        }
    }
    const char *path =
        len > 0 ? cbm_arena_sprintf(&a->env->arena, "%s.%.*s", a->lib->name, (int)len, name) : NULL;
    py_ref_t ref;
    bool pending = false;
    if (!path || !py_env_resolve(a->env, path, &ref, &pending) || !ref.name || ref.rest[0]) {
        return false;
    }
    const CBMDefinition *var =
        &ref.lib->result->defs.items[(int)(uintptr_t)cbm_ht_get(ref.lib->own, ref.name) - 1];
    const char *value = var->type_facts ? var->type_facts->value_type : NULL;
    const char *dot = value ? strrchr(value, '.') : NULL;
    return value && strcmp(dot ? dot + 1 : value, "TypeVar()") == 0;
}

static bool py_env_is_module_typevar(const void *ud, const char *name, size_t len) {
    static const CBMDefinition none = {0};
    return py_env_is_typevar(ud, &none, name, len);
}

/* What an annotation accepts (CBMLSPDef.call_forms), T being [t, t + t_len). */
static void py_env_kinds(const char *ann, size_t len, const char *t, size_t t_len, char *out,
                         size_t cap) {
    size_t n = 0;
    py_env_trim(&ann, &len);
    const char *end = ann + len;
    for (const char *p = ann; p < end && n + 1 < cap;) {
        size_t piece = py_env_piece(p, end, '|');
        const char *one = p;
        size_t one_len = piece;
        py_env_trim(&one, &one_len);
        static const char *const classes[] = {"type[", "Type[", "typing.Type[", NULL};
        static const char *const values[] = {"int", "float", "bool", "bytes", "None", NULL};
        char kind = one_len == 3 && strncmp(one, "str", 3) == 0 ? 's' : '?';
        for (int i = 0; values[i]; i++) {
            if (strlen(values[i]) == one_len && strncmp(one, values[i], one_len) == 0) {
                kind = 'n';
            }
        }
        for (int i = 0; classes[i]; i++) {
            size_t head = strlen(classes[i]);
            if (one_len > head && strncmp(one, classes[i], head) == 0 && one[one_len - 1] == ']') {
                const char *of = one + head;
                size_t of_len = one_len - head - 1;
                py_env_trim(&of, &of_len);
                kind = t_len > 0 && of_len == t_len && strncmp(of, t, t_len) == 0 ? 'c' : 'k';
            }
        }
        out[n++] = kind;
        p += piece + 1;
    }
    if (n == 0) {
        out[n++] = '?';
    }
    out[n] = '\0';
}

/* One line of call_forms, or NULL for a signature that cannot be told apart. */
static const char *py_env_form(const py_attach_t *a, const CBMDefinition *d, bool *by_class) {
    const char *sig = d->signature;
    const char *close = sig ? strrchr(sig, ')') : NULL;
    if (!close || sig[0] != '(' || strchr(sig, '#')) {
        return NULL;
    }
    CBMArena *arena = &a->env->arena;
    const char *ret = d->return_type ? d->return_type : "";
    size_t ret_len = strlen(ret);
    py_env_trim(&ret, &ret_len);
    bool variable = ret_len > 0 && py_env_is_typevar(a, d, ret, ret_len);
    const char *qn = variable || ret_len == 0 ? NULL : py_env_type_qn(a, ret, ret_len);
    const char *out = variable ? "T;" : qn ? cbm_arena_sprintf(arena, "=%s;", qn) : "?;";
    bool is_static = false;
    for (int i = 0; d->decorators && d->decorators[i]; i++) {
        is_static = is_static || strstr(d->decorators[i], "staticmethod") != NULL;
    }
    bool skip = strcmp(d->label, "Method") == 0 && !is_static;
    bool first = true;
    for (const char *p = sig + 1; out && p < close;) {
        size_t piece = py_env_piece(p, close, ',');
        const char *one = p;
        size_t len = piece;
        py_env_trim(&one, &len);
        p += piece + 1;
        if (len == 0 || *one == '/') {
            continue;
        }
        if (skip) { /* self */
            skip = false;
            continue;
        }
        const char *text = "*";
        if (len == 1 && *one == '*') {
            text = "/";
        } else if (*one != '*') {
            size_t before = py_env_piece(one, one + len, '=');
            size_t name = py_env_piece(one, one + before, ':');
            const char *ann = name < before ? one + name + 1 : "";
            char kinds[CBM_SZ_16];
            py_env_kinds(ann, name < before ? before - name - 1 : 0, ret, variable ? ret_len : 0,
                         kinds, sizeof(kinds));
            *by_class = *by_class || strchr(kinds, 'c');
            while (name > 0 && isspace((unsigned char)one[name - 1])) {
                name--;
            }
            text = cbm_arena_sprintf(arena, "%.*s%s:%s", (int)name, one, before < len ? "=" : "",
                                     kinds);
        }
        out = text ? cbm_arena_sprintf(arena, "%s%s%s", out, first ? "" : ",", text) : NULL;
        first = false;
    }
    return out;
}

/* Give each overloaded function, and each that returns an instance of the class
 * it is given, its call forms. */
static void py_env_attach_forms(const py_attach_t *a, const CBMFileResult *fr, CBMLSPDef *defs,
                                int from, int to) {
    CBMHashTable *forms = cbm_ht_create(CBM_SZ_64);
    for (int i = 0; forms && i < fr->defs.count; i++) {
        const CBMDefinition *d = &fr->defs.items[i];
        if (!d->label || !d->qualified_name ||
            (strcmp(d->label, "Function") != 0 && strcmp(d->label, "Method") != 0)) {
            continue;
        }
        bool overload = false;
        for (int k = 0; d->decorators && d->decorators[k]; k++) {
            overload = overload || strstr(d->decorators[k], "overload") != NULL;
        }
        const char *known = cbm_ht_get(forms, d->qualified_name);
        if (known && !overload) {
            continue; /* the implementation: callers do not see it */
        }
        bool by_class = false;
        const char *form = py_env_form(a, d, &by_class);
        if (!overload && !by_class) {
            continue;
        }
        form = form ? form : "?;*";
        cbm_ht_set(
            forms, d->qualified_name,
            (void *)(known ? cbm_arena_sprintf(&a->env->arena, "%s\n%s", known, form) : form));
    }
    for (int i = from; forms && i < to; i++) {
        const char *form = defs[i].label && strncmp(defs[i].label, "Py", 2) != 0
                               ? cbm_ht_get(forms, defs[i].qualified_name)
                               : NULL;
        if (form) {
            defs[i].call_forms = cbm_arena_strdup(a->arena, form);
            cbm_ht_delete(forms, defs[i].qualified_name); /* once for all overloads */
        }
    }
    cbm_ht_free(forms);
}

static void py_env_attach_file(py_attach_t *a, const CBMFileResult *fr, CBMLSPDef *defs, int from,
                               int to) {
    CBMHashTable *classes = cbm_ht_create(CBM_SZ_64);
    for (int i = from; i < to; i++) {
        CBMLSPDef *d = &defs[i];
        if (!d->label || strncmp(d->label, "Py", 2) == 0) {
            continue; /* a namespace record */
        }
        if (cbm_label_is_type_like(d->label)) {
            cbm_ht_set(classes, d->qualified_name, d);
        }
        if (d->embedded_types && d->embedded_types[0]) {
            d->embedded_types = py_env_bases(a, d->embedded_types);
        }
        a->scope = NULL;
        py_env_names(d->return_types, py_env_scope_name, a);
        for (int p = 0; d->signature_param_types && p < d->signature_param_count; p++) {
            py_env_names(d->signature_param_types[p], py_env_scope_name, a);
        }
        if (a->scope) {
            d->type_scope = d->type_scope && d->type_scope[0]
                                ? cbm_arena_sprintf(a->arena, "%s|%s", d->type_scope, a->scope)
                                : cbm_arena_strdup(a->arena, a->scope);
        }
    }
    for (int i = 0; i < fr->field_types.count; i++) {
        const CBMFieldType *f = &fr->field_types.items[i];
        CBMLSPDef *d = f->class_qn ? cbm_ht_get(classes, f->class_qn) : NULL;
        const char *name = d ? cbm_pxc_py_annotation_type_name(&a->env->arena, f->type_text) : NULL;
        const char *qn = name ? py_env_type_qn(a, name, strlen(name)) : NULL;
        /* (a project's field with brackets: py_ns_link_fields) */
        if (!d || !f->field_name || (!a->lib && (!qn || strchr(f->type_text, '[')))) {
            continue;
        }
        d->field_defs = d->field_defs && d->field_defs[0]
                            ? cbm_arena_sprintf(a->arena, "%s|%s:%s", d->field_defs, f->field_name,
                                                qn ? qn : "")
                            : cbm_arena_sprintf(a->arena, "%s:%s", f->field_name, qn ? qn : "");
    }
    for (int i = 0; a->lib && i < fr->defs.count; i++) {
        /* (a library imports its type variables from another module) */
        const CBMDefinition *src = &fr->defs.items[i];
        CBMLSPDef *d = src->qualified_name && src->label && cbm_label_is_type_like(src->label)
                           ? cbm_ht_get(classes, src->qualified_name)
                           : NULL;
        if (d && !d->type_params) {
            d->type_params =
                cbm_pxc_py_class_params(a->arena, fr, src, py_env_is_module_typevar, a);
        }
    }
    cbm_ht_free(classes);
    if (a->lib) {
        py_env_attach_forms(a, fr, defs, from, to);
    }
}

/* ── The step ─────────────────────────────────────────────────────── */

static bool py_env_wants_python(const CBMFileResult *header) {
    return header->imports.count > 0;
}

/* The definitions of every module read, appended to *defs. */
static void py_env_collect(py_env_t *e, CBMArena *arena, CBMLSPDef **defs, int *def_count) {
    size_t n = (size_t)e->lib_count;
    CBMFileResult **results = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (n + 1) * sizeof(*results));
    cbm_file_info_t *infos = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (n + 1) * sizeof(*infos));
    char **modules = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (n + 1) * sizeof(*modules));
    int *starts = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (n + 1) * sizeof(*starts));
    CBMLSPDef *own = NULL;
    int count = 0;
    bool ok = results && infos && modules && starts;
    for (size_t i = 0; ok && i < n; i++) {
        const py_lib_t *lib = e->libs[i];
        results[i] = lib->result;
        infos[i].path = (char *)lib->path;
        infos[i].rel_path = (char *)lib->rel;
        infos[i].language = CBM_LANG_PYTHON;
        /* borrowed by the definitions: in their arena, not the collector's heap */
        char *qn = cbm_pipeline_fqn_module_dir(e->ctx->project_name, lib->rel, false);
        modules[i] = qn ? cbm_arena_strdup(arena, qn) : NULL;
        safe_free(qn);
        ok = modules[i] != NULL;
    }
    if (ok) {
        own = cbm_pxc_collect_all_defs(NULL, arena, results, infos, (int)n, e->ctx->project_name,
                                       modules, &count, starts);
    }
    int kept = 0;
    for (size_t i = 0; own && i < n; i++) {
        int from = kept;
        const char *module = cbm_arena_strdup(arena, e->libs[i]->name);
        for (int d = starts[i]; d < starts[i + 1]; d++) {
            bool record = own[d].label && strncmp(own[d].label, "Py", 2) == 0;
            /* a definition of the project under the same name stays the only one */
            if (!record && cbm_gbuf_find_by_qn(e->ctx->gbuf, own[d].qualified_name)) {
                continue;
            }
            own[kept] = own[d];
            own[kept++].external_module = module;
        }
        if (e->libs[i]->result) {
            CBMPyBaseIndex *typing = cbm_py_base_index_new(e->libs[i]->result, modules[i], NULL);
            py_attach_t a = {.env = e, .arena = arena, .lib = e->libs[i], .typing = typing};
            py_env_attach_file(&a, e->libs[i]->result, own, from, kept);
            cbm_py_base_index_free(typing);
        }
    }
    (void)cbm_pxc_append_defs(defs, def_count, own, kept); /* without them: as with no libraries */
    safe_free(own);
    cbm_free(CBM_MEM_CLASS_RESOLVE, results);
    cbm_free(CBM_MEM_CLASS_RESOLVE, infos);
    cbm_free(CBM_MEM_CLASS_RESOLVE, modules);
    cbm_free(CBM_MEM_CLASS_RESOLVE, starts);
}

static void py_env_free(py_env_t *e) {
    for (int i = 0; i < e->lib_count; i++) {
        cbm_free_result(e->libs[i]->result);
        cbm_ht_free(e->libs[i]->own);
        cbm_ht_free(e->libs[i]->imports);
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, e->libs);
    cbm_free(CBM_MEM_CLASS_RESOLVE, e->queue);
    cbm_ht_free(e->by_name);
    cbm_ht_free(e->wanted);
    cbm_ht_free(e->grown);
    cbm_ht_free(e->words);
    cbm_arena_destroy(&e->arena);
}

void cbm_py_env_add_defs(const cbm_pipeline_ctx_t *ctx, CBMArena *arena, CBMFileResult **cache,
                         const cbm_file_info_t *files, int file_count, int worker_count,
                         const int *def_starts, const cbm_py_env_rest_t *rest, CBMLSPDef **defs,
                         int *def_count) {
    bool python = false;
    for (int i = 0; i < file_count && !python; i++) {
        python = files[i].language == CBM_LANG_PYTHON;
    }
    if (!python || !ctx->repo_path || !*defs || !def_starts) {
        return;
    }
    struct timespec start;
    cbm_clock_gettime(CLOCK_MONOTONIC, &start);
    py_env_t e = {.ctx = ctx};
    cbm_arena_init(&e.arena);
    py_env_find(&e, ctx->repo_path, rest ? rest->files : files,
                rest ? rest->file_count : file_count);
    py_file_t *project = NULL;
    if (e.site_count > 0) {
        e.by_name = cbm_ht_create(CBM_SZ_1K);
        e.wanted = cbm_ht_create(CBM_SZ_1K);
        e.grown = cbm_ht_create(CBM_SZ_1K);
        e.words = cbm_ht_create(CBM_SZ_1K);
        project = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (size_t)file_count * sizeof(*project));
    }
    if (!project || !e.by_name || !e.wanted || !e.grown || !e.words) {
        cbm_free(CBM_MEM_CLASS_RESOLVE, project);
        py_env_free(&e);
        return;
    }
    for (int i = 0; i < file_count; i++) {
        if (files[i].language != CBM_LANG_PYTHON) {
            continue;
        }
        char *text = py_env_text(files[i].path);
        py_env_add_words(&e, text);
        bool loaded = false;
        CBMFileResult *fr =
            cbm_pipeline_result_acquire(ctx, cache, i, py_env_wants_python, &loaded);
        if (fr && py_env_file_begin(&e, fr, files[i].rel_path, &project[i])) {
            py_env_want_file(&project[i], fr, text);
        }
        cbm_pipeline_result_release(fr, loaded);
        cbm_free(CBM_MEM_CLASS_RESOLVE, text);
    }
    if (rest) {
        py_env_reach(&e, rest);
    }
    py_env_close(&e, worker_count);
    int before = *def_count;
    if (!e.failed) {
        for (int i = 0; i < file_count; i++) {
            bool loaded = false;
            CBMFileResult *fr = project[i].imports
                                    ? cbm_pipeline_result_acquire(ctx, cache, i, NULL, &loaded)
                                    : NULL;
            if (fr) {
                py_attach_t a = {.env = &e, .arena = arena, .file = &project[i]};
                py_env_attach_file(&a, fr, *defs, def_starts[i], def_starts[i + 1]);
            }
            cbm_pipeline_result_release(fr, loaded);
        }
        py_env_collect(&e, arena, defs, def_count);
    }
    int read = 0;
    for (int i = 0; i < e.lib_count; i++) {
        read += e.libs[i]->result != NULL;
    }
    struct timespec end;
    cbm_clock_gettime(CLOCK_MONOTONIC, &end);
    char nums[5][CBM_SZ_32];
    snprintf(nums[0], sizeof(nums[0]), "%d", e.site_count);
    snprintf(nums[1], sizeof(nums[1]), "%d", read);
    snprintf(nums[2], sizeof(nums[2]), "%lld", (long long)(e.bytes / CBM_SZ_1K));
    snprintf(nums[3], sizeof(nums[3]), "%d", *def_count - before);
    snprintf(
        nums[4], sizeof(nums[4]), "%lld",
        (long long)((end.tv_sec - start.tv_sec) * 1000 + (end.tv_nsec - start.tv_nsec) / 1000000));
    cbm_log_info("py_env.read", "envs", nums[0], "files", nums[1], "kb", nums[2], "defs", nums[3],
                 "elapsed_ms", nums[4]);
    if (e.capped) {
        cbm_log_warn("py_env.capped", "kb", nums[2]);
    }
    for (int i = 0; i < file_count; i++) {
        cbm_ht_free(project[i].imports);
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, project);
    py_env_free(&e);
}
