/* py_env.c — see py_env.h. */
#include "pipeline/py_env.h"

#include "cbm.h"
#include "discover/discover.h"
#include "foundation/arena.h"
#include "foundation/compat_fs.h"
#include "foundation/compat_thread.h"
#include "foundation/constants.h"
#include "foundation/hash_table.h"
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "foundation/platform.h"
#include "foundation/sha256.h"
#include "foundation/slab_alloc.h"
#include "helpers.h"
#include "lsp/py_lsp.h"
#include "pipeline/pass_lsp_cross.h"
#include "pipeline/pipeline.h"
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
    PY_ENV_BEYOND_ASCII = 0x80, /* bytes from here on are part of a UTF-8 letter */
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
    CBMHashTable *own;     /* top-level name -> its first CBMDefinition */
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
    CBMHashTable *by_name; /* module name -> py_lib_t, or &py_lib_absent */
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

static py_lib_t py_lib_absent;

/* A namespace record of the collector (PyReexport, ...), no definition. */
static bool py_env_is_record(const char *label) {
    return strncmp(label, "Py", strlen("Py")) == 0;
}

/* A byte of a Python name. */
static bool py_env_is_word(char c) {
    unsigned char byte = (unsigned char)c;
    return isalnum(byte) || byte == '_' || byte >= PY_ENV_BEYOND_ASCII;
}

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
            int grown = cap ? cap * PAIR_LEN : CBM_SZ_32;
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
    if (*count > SKIP_ONE) {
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
    size_t n = f ? fread(text, SKIP_ONE, sizeof(text) - SKIP_ONE, f) : 0;
    if (f) {
        (void)fclose(f);
    }
    text[n] = '\0';
    static const char *const keys[] = {"version", "version_info"};
    static const char digits[] = "0123456789";
    for (const char *line = text; *line;) {
        for (size_t k = 0; k < sizeof(keys) / sizeof(keys[0]); k++) {
            const char *major = line + strlen(keys[k]);
            if (strncmp(line, keys[k], strlen(keys[k])) != 0) {
                continue;
            }
            major += strspn(major, " \t");
            if (*major != '=') {
                continue;
            }
            major += SKIP_ONE;
            major += strspn(major, " \t");
            size_t len = strspn(major, digits);
            size_t minor = major[len] == '.' ? strspn(major + len + SKIP_ONE, digits) : 0;
            if (len > 0 && minor > 0) {
                return cbm_arena_sprintf(&e->arena, "python%.*s", (int)(len + SKIP_ONE + minor),
                                         major);
            }
        }
        line += strcspn(line, "\n");
        line += *line == '\n';
    }
    return NULL;
}

/* Add the site-packages below `lib` of one Python, "python3.13"; NULL: of every one. */
static void py_env_add_lib(py_env_t *e, const char *lib, const char *own) {
    int count = 0;
    const char **names = py_env_is_dir(lib) ? py_env_list(e, lib, &count) : NULL;
    for (int i = 0; i < count; i++) {
        bool wanted =
            own ? strcmp(names[i], own) == 0 : strncmp(names[i], "python", strlen("python")) == 0;
        const char *site =
            wanted ? cbm_arena_sprintf(&e->arena, "%s/%s/site-packages", lib, names[i]) : NULL;
        if (site) {
            py_env_add_site(e, site);
        }
    }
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
        int before = e->site_count;
        const char *own = py_env_version_dir(e, cfg, size);
        if (own) {
            py_env_add_lib(e, lib, own);
        }
        if (e->site_count == before) {
            py_env_add_lib(e, lib, NULL);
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
        size_t tail = sizeof(project) - SKIP_ONE;
        if (len <= tail + SKIP_ONE || rel[len - tail - SKIP_ONE] != '/' ||
            strcmp(rel + len - tail, project) != 0) {
            continue;
        }
        const char *dir =
            cbm_arena_sprintf(&e->arena, "%s/%.*s", repo_path, (int)(len - tail - SKIP_ONE), rel);
        if (dir) {
            dirs[count++] = dir;
        }
    }
    if (count > SKIP_ONE) {
        qsort(dirs, (size_t)count, sizeof(*dirs), py_env_cmp_name);
    }
    for (int i = 0; i < count; i++) {
        py_env_find_in(e, dirs[i]);
    }
}

/* The file's text, hashed after its name. */
static void py_env_hash_file(cbm_sha256_ctx *sha, const char *name, const char *path) {
    cbm_sha256_update(sha, name, strlen(name) + SKIP_ONE);
    FILE *f = cbm_fopen(path, "rb");
    char block[CBM_SZ_4K];
    for (size_t n = f ? fread(block, SKIP_ONE, sizeof(block), f) : 0; n > 0;
         n = fread(block, SKIP_ONE, sizeof(block), f)) {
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
    const char *version = lib ? lib + sizeof(unix_lib) - SKIP_ONE : "";
    const char *env_end = lib ? lib : strstr(rel, "/Lib/");
    rel += *rel == '/';
    (void)snprintf(text + len, size - len, "%s%.*s%s%.*s, %d package%s", len ? "; " : "",
                   env_end ? (int)(env_end - rel) : (int)strlen(rel), rel, lib ? ", Python " : "",
                   (int)strcspn(version, "/"), version, packages, packages == SKIP_ONE ? "" : "s");
}

/* Hash the names in a site-packages and the file lists that count; the number of
 * distributions. */
static int py_env_hash_site(py_env_t *e, cbm_sha256_ctx *sha, const char *site) {
    static const char info[] = ".dist-info";
    const size_t tail = strlen(info);
    int packages = 0;
    int count = 0;
    const char **names = py_env_list(e, site, &count);
    for (int i = 0; i < count; i++) {
        size_t len = strlen(names[i]);
        if (strcmp(names[i], "__pycache__") == 0) {
            continue;
        }
        cbm_sha256_update(sha, names[i], len + SKIP_ONE);
        if (len <= tail || strcmp(names[i] + len - tail, info) != 0) {
            continue;
        }
        packages++;
        int64_t size = 0;
        const char *origin = cbm_arena_sprintf(&e->arena, "%s/%s/direct_url.json", site, names[i]);
        const char *record = cbm_arena_sprintf(&e->arena, "%s/%s/RECORD", site, names[i]);
        if (origin && record && py_env_is_file(origin, &size)) {
            py_env_hash_file(sha, "RECORD", record);
        }
    }
    return packages;
}

static bool py_env_has_python(const cbm_file_info_t *files, int file_count) {
    for (int i = 0; i < file_count; i++) {
        if (files[i].language == CBM_LANG_PYTHON) {
            return true;
        }
    }
    return false;
}

bool cbm_py_env_digest(const char *repo_path, const cbm_file_info_t *files, int file_count,
                       char out[CBM_SHA256_HEX_LEN + SKIP_ONE], char *text, size_t text_size) {
    static const char domain[] = "cbm-python-environment-v1";
    if (text) {
        text[0] = '\0';
    }
    char root[PY_ENV_PATH];
    if (!py_env_has_python(files, file_count) || !repo_path ||
        !cbm_canonical_path(repo_path, root, sizeof(root))) {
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
        cbm_sha256_update(&sha, rel, strlen(rel) + SKIP_ONE);
        int packages = py_env_hash_site(&e, &sha, e.sites[i]);
        if (text) {
            py_env_describe(text, text_size, rel, packages);
        }
    }
    static const char hex[] = "0123456789abcdef";
    uint8_t digest[CBM_SHA256_DIGEST_LEN];
    cbm_sha256_final(&sha, digest);
    char *at = out;
    for (int i = 0; i < CBM_SHA256_DIGEST_LEN; i++) {
        *at++ = hex[digest[i] / CBM_SZ_16];
        *at++ = hex[digest[i] % CBM_SZ_16];
    }
    *at = '\0';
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
    static const char *const forms[] = {
        "%s/%.*s-stubs%s/__init__.pyi", "%s/%.*s-stubs%s.pyi",
        "%s/%.*s%s/__init__.pyi",       "%s/%.*s%s.pyi",
        "%s/%.*s%s/__init__.py",        "%s/%.*s%s.py",
    };
    for (size_t i = 0; i < sizeof(forms) / sizeof(forms[0]); i++) {
        if (i == SKIP_ONE && !slashed[top]) {
            continue; /* a stubs package is a directory */
        }
        char path[PY_ENV_PATH];
        int n = snprintf(path, sizeof(path), forms[i], site, (int)top, slashed, slashed + top);
        if (n > 0 && (size_t)n < sizeof(path) && py_env_is_file(path, size) &&
            py_env_inside(path, site)) {
            *is_package = i % PAIR_LEN == 0;
            return cbm_arena_strdup(&e->arena, path);
        }
    }
    return NULL;
}

static bool py_env_grow(void **items, int count, int *cap, size_t size) {
    if (count < *cap) {
        return true;
    }
    int grown = *cap ? *cap * PAIR_LEN : CBM_SZ_64;
    void *more = cbm_realloc(CBM_MEM_CLASS_RESOLVE, *items, (size_t)grown * size);
    if (!more) {
        return false;
    }
    *items = more;
    *cap = grown;
    return true;
}

/* Whether a site holds the directory of the package that `slashed` is in, under
 * either of its names; `parent`: how much of `slashed` names it. */
static bool py_env_has_parent(const char *site, const char *slashed, size_t parent) {
    char dir[PY_ENV_PATH];
    size_t top = strcspn(slashed, "/");
    (void)snprintf(dir, sizeof(dir), "%s/%.*s", site, (int)parent, slashed);
    if (py_env_is_dir(dir)) {
        return true;
    }
    (void)snprintf(dir, sizeof(dir), "%s/%.*s-stubs%.*s", site, (int)top, slashed,
                   (int)(parent - top), slashed + top);
    return py_env_is_dir(dir);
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
    py_lib_t *known = cbm_ht_get(e->by_name, key);
    if (known) {
        return known == &py_lib_absent ? NULL : known;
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
    for (int i = 0; slashed && !path && i < e->site_count; i++) {
        if (!dot || py_env_has_parent(e->sites[i], slashed, (size_t)(dot - key))) {
            path = py_env_module_file(e, e->sites[i], slashed, &is_package, &size);
        }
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
        cbm_ht_set(e->by_name, owned, &py_lib_absent);
        return NULL;
    }
    *lib = (py_lib_t){.name = owned, .path = path, .size = size, .is_package = is_package};
    lib->rel = cbm_arena_sprintf(&e->arena, is_package ? "%s/__init__.py" : "%s.py", slashed);
    e->libs[e->lib_count++] = lib;
    cbm_ht_set(e->by_name, owned, lib);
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
    for (size_t up = is_package ? SKIP_ONE : 0; up < level; up++) {
        while (len > 0 && name[len - SKIP_ONE] != '.') {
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
    leaf = leaf ? leaf + SKIP_ONE : path;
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
    lib->stars = cbm_arena_alloc(&e->arena,
                                 (size_t)(fr->py_namespace.count + SKIP_ONE) * sizeof(*lib->stars));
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
            strcmp(d->qualified_name + scope_len + SKIP_ONE, d->name) != 0 ||
            cbm_ht_has(lib->own, d->name)) {
            continue;
        }
        cbm_ht_set(lib->own, d->name, (void *)d);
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
    size_t n = source ? fread(source, SKIP_ONE, (size_t)lib->size, f) : 0;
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
        cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)(e->lib_count + SKIP_ONE) * sizeof(*batch));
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
        py_env_read_t r = {
            .env = e,
            .libs = batch,
            .count = count,
            .pooled = worker_count > SKIP_ONE,
        };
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
static bool py_env_bound( // NOLINT(misc-no-recursion)
    py_env_t *e, py_lib_t *lib, const char *name, int depth, py_lib_t **owner, const char **path,
    bool *pending) {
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
        if (star && py_env_bound(e, star, name, depth + SKIP_ONE, owner, path, pending)) {
            return true;
        }
    }
    return false;
}

/* The longest module that the path names before its last name; *len: its part. */
static py_lib_t *py_env_longest_module(py_env_t *e, const char *path, size_t *len) {
    py_lib_t *lib = NULL;
    size_t n = strlen(path);
    while (!lib && n > 0) {
        while (n > 0 && path[n - SKIP_ONE] != '.') {
            n--;
        }
        if (n == 0) {
            return NULL;
        }
        n--; /* the dot */
        lib = py_env_module(e, path, n);
    }
    *len = n;
    return lib;
}

/* The module that the whole path names (`from pkg import module`). */
static bool py_env_resolve_module(py_env_t *e, const char *path, py_ref_t *out) {
    *out = (py_ref_t){.lib = py_env_module(e, path, strlen(path)), .rest = ""};
    return out->lib != NULL;
}

/* The declaration a dotted path names, through every re-export. *pending: a
 * module on the way has to be read first. */
static bool py_env_resolve(py_env_t *e, const char *path, py_ref_t *out, bool *pending) {
    *pending = false;
    for (int hop = 0; hop < PY_ENV_MAX_HOPS; hop++) {
        if (!strchr(path, '.')) {
            return py_env_resolve_module(e, path, out);
        }
        size_t len = 0;
        py_lib_t *lib = py_env_longest_module(e, path, &len);
        if (!lib) {
            return false;
        }
        const char *first = path + len + SKIP_ONE;
        size_t first_len = strcspn(first, ".");
        const char *name = cbm_arena_strndup(&e->arena, first, first_len);
        const char *rest = first[first_len] ? first + first_len + SKIP_ONE : "";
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
        if (!bound || strcmp(target, path) == 0) {
            return !rest[0] && py_env_resolve_module(e, path, out);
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
        if (p[0] != '.' && !(p[0] >= '0' && p[0] <= '9') && p[n - SKIP_ONE] != '.') {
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
        len = 0;
        while (py_env_is_word(p[len])) {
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
    if (len >= sizeof(key) || (len > strlen("__") && strncmp(name, "__", strlen("__")) == 0)) {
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
    const CBMDefinition *first = cbm_ht_get(ref->lib->own, ref->name);
    const char *qn = first->qualified_name;
    if (cbm_ht_has(e->grown, qn)) {
        return;
    }
    cbm_ht_set(e->grown, qn, (void *)qn);
    for (const CBMDefinition *d = first; d < fr->defs.items + fr->defs.count; d++) {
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
        while (len > 0 && rel[len - SKIP_ONE] != '/') {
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

/* Whether the environment has the module an import names, or a package it is in, and
 * the project does not. */
static bool py_env_import_is_library(py_env_t *e, const char *path, const char *rel) {
    char top[CBM_SZ_256];
    size_t len = strcspn(path, ".");
    if (len == 0 || len >= sizeof(top)) {
        return false;
    }
    memcpy(top, path, len);
    top[len] = '\0';
    size_t end = 0;
    return (py_env_module(e, path, strlen(path)) || py_env_longest_module(e, path, &end)) &&
           !py_env_own_module(e->ctx, rel, top);
}

static bool py_env_file_begin(py_env_t *e, const CBMFileResult *fr, const char *rel,
                              py_file_t *out) {
    *out = (py_file_t){.env = e};
    for (int i = 0; i < fr->imports.count; i++) {
        const CBMImport *imp = &fr->imports.items[i];
        const char *path = imp->module_path;
        if (!imp->local_name || !path || path[0] == '.' ||
            !py_env_import_is_library(e, path, rel)) {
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
    char *text = f ? cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)size + SKIP_ONE) : NULL;
    if (text) {
        text[fread(text, SKIP_ONE, (size_t)size, f)] = '\0';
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
    CBMHashTable *by_key;   /* a name, or the class QN for a member -> CBMLSPDef */
    const CBMLSPDef **next; /* by index: the next one of the key */
    CBMHashTable *met;      /* names */
    const char **queue;
    int queue_count;
    int queue_cap;
    const CBMLSPDef *from; /* whose types are being read */
} py_reach_t;

/* Every definition of the name in the files the update does not read. */
static void py_env_meet_name(py_reach_t *r, const char *name) {
    if (!cbm_ht_has(r->by_key, name) || cbm_ht_has(r->met, name)) {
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
    while (last > 0 && name[last - SKIP_ONE] != '.') {
        last--;
    }
    const char *leaf = cbm_arena_strndup(&e->arena, name + last, len - last);
    if (!leaf) {
        e->failed = true;
        return;
    }
    /* what the module of `from` imports by the name, which may be another */
    for (const CBMLSPDef *d = cbm_ht_get(r->by_key, leaf); d; d = r->next[d - r->defs]) {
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
        const char *path = qn + len + SKIP_ONE;
        size_t n = 0;
        while (py_env_is_word(path[n]) || path[n] == '.') {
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
            py_env_meet_text(r, cbm_arena_strndup(&r->env->arena, colon + SKIP_ONE,
                                                  (size_t)(p + len - colon - SKIP_ONE)));
        }
        p += len + (p[len] == '|');
    }
    for (const char *p = d->return_types ? d->type_scope : NULL; p && *p;) {
        size_t len = strcspn(p, "|");
        const char *is = memchr(p, '=', len);
        const char *name = is ? cbm_arena_strndup(&r->env->arena, p, (size_t)(is - p)) : NULL;
        if (name && strstr(d->return_types, name)) { /* not a parameter's */
            py_env_meet_text(r, cbm_arena_strndup(&r->env->arena, is + SKIP_ONE,
                                                  (size_t)(p + len - is - SKIP_ONE)));
        }
        p += len + (p[len] == '|');
    }
}

/* Chain the definitions of each key, the last one first. */
static void py_env_reach_index(py_reach_t *r) {
    for (int i = 0; i < r->count; i++) {
        const CBMLSPDef *d = &r->defs[i];
        bool member = d->receiver_type && d->label && !py_env_is_record(d->label);
        const char *key = member ? d->receiver_type : d->short_name;
        if (d->lang == CBM_LANG_PYTHON && d->label && d->def_module_qn && key) {
            r->next[i] = cbm_ht_get(r->by_key, key);
            cbm_ht_set(r->by_key, key, (void *)d);
        }
    }
}

/* Meet a definition and, of a class, the members that the read files write. */
static void py_env_meet_whole(py_reach_t *r, const CBMLSPDef *def) {
    py_env_meet_def(r, def);
    if (!cbm_label_is_type_like(def->label)) {
        return;
    }
    for (const CBMLSPDef *d = cbm_ht_get(r->by_key, def->qualified_name); d;
         d = r->next[d - r->defs]) {
        if (d->short_name && py_env_written(r->env, d->short_name, strlen(d->short_name))) {
            py_env_meet_def(r, d);
        }
    }
}

/* Want the libraries behind the definitions that the read files can meet. */
static void py_env_reach(py_env_t *e, const cbm_py_env_rest_t *rest) {
    py_reach_t r = {.env = e, .defs = rest->defs, .count = rest->def_count};
    r.by_key = cbm_ht_create(CBM_SZ_1K);
    r.met = cbm_ht_create(CBM_SZ_1K);
    r.next = cbm_calloc(CBM_MEM_CLASS_RESOLVE, ((size_t)r.count + SKIP_ONE) * sizeof(*r.next));
    e->failed = e->failed || !r.by_key || !r.met || !r.next;
    if (!e->failed) {
        py_env_reach_index(&r);
        cbm_ht_foreach(e->words, py_env_meet_word, &r);
    }
    for (int i = 0; !e->failed && i < r.queue_count; i++) { /* the queue grows */
        for (const CBMLSPDef *d = cbm_ht_get(r.by_key, r.queue[i]); d; d = r.next[d - r.defs]) {
            if (!py_env_is_record(d->label)) {
                py_env_meet_whole(&r, d);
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
    const CBMDefinition *d = cbm_ht_get(ref.lib->own, ref.name);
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
    if (typing) {
        return typing;
    }
    const char *bound = a->lib ? cbm_ht_get(a->lib->imports, base) : NULL;
    return bound ? cbm_arena_strdup(a->arena, bound) : base;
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
    const CBMDefinition *var = cbm_ht_get(ref.lib->own, ref.name);
    const char *value = var->type_facts ? var->type_facts->value_type : NULL;
    const char *dot = value ? strrchr(value, '.') : NULL;
    return value && strcmp(dot ? dot + SKIP_ONE : value, "TypeVar()") == 0;
}

static bool py_env_is_module_typevar(const void *ud, const char *name, size_t len) {
    static const CBMDefinition none = {0};
    return py_env_is_typevar(ud, &none, name, len);
}

static bool py_env_text_is(const char *p, size_t len, const char *text) {
    return len == strlen(text) && strncmp(p, text, len) == 0;
}

/* The kind of one alternative of an annotation (CBMLSPDef.call_forms). */
static char py_env_kind(const char *one, size_t len, const char *t, size_t t_len) {
    static const char *const classes[] = {"type[", "Type[", "typing.Type[", NULL};
    static const char *const values[] = {"int", "float", "bool", "bytes", "None", NULL};
    if (py_env_text_is(one, len, "str")) {
        return 's';
    }
    for (int i = 0; values[i]; i++) {
        if (py_env_text_is(one, len, values[i])) {
            return 'n';
        }
    }
    for (int i = 0; classes[i]; i++) {
        size_t head = strlen(classes[i]);
        if (len > head && strncmp(one, classes[i], head) == 0 && one[len - SKIP_ONE] == ']') {
            const char *of = one + head;
            size_t of_len = len - head - SKIP_ONE;
            py_env_trim(&of, &of_len);
            return t_len > 0 && of_len == t_len && strncmp(of, t, t_len) == 0 ? 'c' : 'k';
        }
    }
    return '?';
}

/* What an annotation accepts (CBMLSPDef.call_forms), T being [t, t + t_len). */
static void py_env_kinds(const char *ann, size_t len, const char *t, size_t t_len, char *out,
                         size_t cap) {
    size_t n = 0;
    py_env_trim(&ann, &len);
    const char *end = ann + len;
    for (const char *p = ann; p < end && n + SKIP_ONE < cap;) {
        size_t piece = py_env_piece(p, end, '|');
        const char *one = p;
        size_t one_len = piece;
        py_env_trim(&one, &one_len);
        out[n++] = py_env_kind(one, one_len, t, t_len);
        p += piece + SKIP_ONE;
    }
    if (n == 0) {
        out[n++] = '?';
    }
    out[n] = '\0';
}

static bool py_env_decorated(const CBMDefinition *d, const char *name) {
    for (int i = 0; d->decorators && d->decorators[i]; i++) {
        if (strstr(d->decorators[i], name)) {
            return true;
        }
    }
    return false;
}

/* One parameter of a call form; *by_class: it takes the class T. */
static const char *py_env_form_param(CBMArena *arena, const char *one, size_t len, const char *t,
                                     size_t t_len, bool *by_class) {
    if (*one == '*') {
        return len == SKIP_ONE ? "/" : "*";
    }
    size_t before = py_env_piece(one, one + len, '=');
    size_t name = py_env_piece(one, one + before, ':');
    bool typed = name < before;
    char kinds[CBM_SZ_16];
    py_env_kinds(typed ? one + name + SKIP_ONE : "", typed ? before - name - SKIP_ONE : 0, t, t_len,
                 kinds, sizeof(kinds));
    *by_class = *by_class || strchr(kinds, 'c');
    while (name > 0 && isspace((unsigned char)one[name - SKIP_ONE])) {
        name--;
    }
    return cbm_arena_sprintf(arena, "%.*s%s:%s", (int)name, one, before < len ? "=" : "", kinds);
}

/* The result of a call form, an instance of T's class or of a library's. */
static const char *py_env_form_result(const py_attach_t *a, bool variable, const char *ret,
                                      size_t ret_len) {
    if (variable) {
        return "T;";
    }
    const char *qn = ret_len > 0 ? py_env_type_qn(a, ret, ret_len) : NULL;
    return qn ? cbm_arena_sprintf(&a->env->arena, "=%s;", qn) : "?;";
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
    const char *out = py_env_form_result(a, variable, ret, ret_len);
    bool skip = strcmp(d->label, "Method") == 0 && !py_env_decorated(d, "staticmethod");
    bool first = true;
    for (const char *p = sig + SKIP_ONE; out && p < close;) {
        size_t piece = py_env_piece(p, close, ',');
        const char *one = p;
        size_t len = piece;
        py_env_trim(&one, &len);
        p += piece + SKIP_ONE;
        if (len == 0 || *one == '/') {
            continue;
        }
        if (skip) { /* self */
            skip = false;
            continue;
        }
        const char *text =
            py_env_form_param(arena, one, len, ret, variable ? ret_len : 0, by_class);
        out = text ? cbm_arena_sprintf(arena, "%s%s%s", out, first ? "" : ",", text) : NULL;
        first = false;
    }
    return out;
}

/* Put the call forms of a library's file by function: of each overloaded one, and of
 * each that returns an instance of the class it is given. */
static void py_env_find_forms(const py_attach_t *a, const CBMFileResult *fr, CBMHashTable *forms) {
    for (int i = 0; i < fr->defs.count; i++) {
        const CBMDefinition *d = &fr->defs.items[i];
        if (!d->label || !d->qualified_name ||
            (strcmp(d->label, "Function") != 0 && strcmp(d->label, "Method") != 0)) {
            continue;
        }
        bool overload = py_env_decorated(d, "overload");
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
        form = known ? cbm_arena_sprintf(&a->env->arena, "%s\n%s", known, form) : form;
        cbm_ht_set(forms, d->qualified_name, (void *)form);
    }
}

static void py_env_attach_forms(const py_attach_t *a, const CBMFileResult *fr, CBMLSPDef *defs,
                                int from, int to) {
    CBMHashTable *forms = cbm_ht_create(CBM_SZ_64);
    if (!forms) {
        return;
    }
    py_env_find_forms(a, fr, forms);
    for (int i = from; i < to; i++) {
        const char *form = defs[i].label && !py_env_is_record(defs[i].label)
                               ? cbm_ht_get(forms, defs[i].qualified_name)
                               : NULL;
        if (form) {
            defs[i].call_forms = cbm_arena_strdup(a->arena, form);
            cbm_ht_delete(forms, defs[i].qualified_name); /* once for all overloads */
        }
    }
    cbm_ht_free(forms);
}

/* Append a row to a '|'-joined list. */
static const char *py_env_join(CBMArena *arena, const char *list, const char *row) {
    return list && list[0] ? cbm_arena_sprintf(arena, "%s|%s", list, row)
                           : cbm_arena_strdup(arena, row);
}

/* The library types a definition names itself: bases, result and parameters. */
static void py_env_attach_def(py_attach_t *a, CBMLSPDef *d) {
    if (d->embedded_types && d->embedded_types[0]) {
        d->embedded_types = py_env_bases(a, d->embedded_types);
    }
    a->scope = NULL;
    py_env_names(d->return_types, py_env_scope_name, a);
    for (int p = 0; d->signature_param_types && p < d->signature_param_count; p++) {
        py_env_names(d->signature_param_types[p], py_env_scope_name, a);
    }
    if (a->scope) {
        d->type_scope = py_env_join(a->arena, d->type_scope, a->scope);
    }
}

/* The library type of a field. */
static void py_env_attach_field(const py_attach_t *a, const CBMFieldType *f, CBMLSPDef *d) {
    const char *name = cbm_pxc_py_annotation_type_name(&a->env->arena, f->type_text);
    const char *qn = name ? py_env_type_qn(a, name, strlen(name)) : NULL;
    /* (a project's field with brackets: py_ns_link_fields) */
    if (!f->field_name || (!a->lib && (!qn || strchr(f->type_text, '[')))) {
        return;
    }
    const char *row = cbm_arena_sprintf(&a->env->arena, "%s:%s", f->field_name, qn ? qn : "");
    if (row) {
        d->field_defs = py_env_join(a->arena, d->field_defs, row);
    }
}

static void py_env_attach_file(py_attach_t *a, const CBMFileResult *fr, CBMLSPDef *defs, int from,
                               int to) {
    CBMHashTable *classes = cbm_ht_create(CBM_SZ_64);
    for (int i = from; i < to; i++) {
        CBMLSPDef *d = &defs[i];
        if (!d->label || py_env_is_record(d->label)) {
            continue;
        }
        if (cbm_label_is_type_like(d->label)) {
            cbm_ht_set(classes, d->qualified_name, d);
        }
        py_env_attach_def(a, d);
    }
    for (int i = 0; i < fr->field_types.count; i++) {
        const CBMFieldType *f = &fr->field_types.items[i];
        CBMLSPDef *d = f->class_qn ? cbm_ht_get(classes, f->class_qn) : NULL;
        if (d) {
            py_env_attach_field(a, f, d);
        }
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
    CBMFileResult **results = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (n + SKIP_ONE) * sizeof(*results));
    cbm_file_info_t *infos = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (n + SKIP_ONE) * sizeof(*infos));
    char **modules = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (n + SKIP_ONE) * sizeof(*modules));
    int *starts = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (n + SKIP_ONE) * sizeof(*starts));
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
        for (int d = starts[i]; d < starts[i + SKIP_ONE]; d++) {
            bool record = own[d].label && py_env_is_record(own[d].label);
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

/* The input of a run: the files whose calls are resolved. */
typedef struct {
    CBMFileResult **cache;
    const cbm_file_info_t *files;
    int count;
    py_file_t *project; /* by file: its imports from the environment */
} py_input_t;

/* Want what the files write. */
static void py_env_want_files(py_env_t *e, const py_input_t *in) {
    for (int i = 0; i < in->count; i++) {
        if (in->files[i].language != CBM_LANG_PYTHON) {
            continue;
        }
        char *text = py_env_text(in->files[i].path);
        py_env_add_words(e, text);
        bool loaded = false;
        CBMFileResult *fr =
            cbm_pipeline_result_acquire(e->ctx, in->cache, i, py_env_wants_python, &loaded);
        if (fr && py_env_file_begin(e, fr, in->files[i].rel_path, &in->project[i])) {
            py_env_want_file(&in->project[i], fr, text);
        }
        cbm_pipeline_result_release(fr, loaded);
        cbm_free(CBM_MEM_CLASS_RESOLVE, text);
    }
}

/* Give the definitions of the files the library types they name. */
static void py_env_attach_files(py_env_t *e, const py_input_t *in, CBMArena *arena, CBMLSPDef *defs,
                                const int *def_starts) {
    for (int i = 0; i < in->count; i++) {
        bool loaded = false;
        CBMFileResult *fr = in->project[i].imports
                                ? cbm_pipeline_result_acquire(e->ctx, in->cache, i, NULL, &loaded)
                                : NULL;
        if (fr) {
            py_attach_t a = {.env = e, .arena = arena, .file = &in->project[i]};
            py_env_attach_file(&a, fr, defs, def_starts[i], def_starts[i + SKIP_ONE]);
        }
        cbm_pipeline_result_release(fr, loaded);
    }
}

static void py_env_log(const py_env_t *e, int defs, uint64_t start_ms) {
    int read = 0;
    for (int i = 0; i < e->lib_count; i++) {
        read += e->libs[i]->result != NULL;
    }
    char envs[CBM_SZ_32];
    char files[CBM_SZ_32];
    char kb[CBM_SZ_32];
    char count[CBM_SZ_32];
    char elapsed[CBM_SZ_32];
    (void)snprintf(envs, sizeof(envs), "%d", e->site_count);
    (void)snprintf(files, sizeof(files), "%d", read);
    (void)snprintf(kb, sizeof(kb), "%lld", (long long)(e->bytes / CBM_SZ_1K));
    (void)snprintf(count, sizeof(count), "%d", defs);
    (void)snprintf(elapsed, sizeof(elapsed), "%llu", (unsigned long long)(cbm_now_ms() - start_ms));
    cbm_log_info("py_env.read", "envs", envs, "files", files, "kb", kb, "defs", count, "elapsed_ms",
                 elapsed);
    if (e->capped) {
        cbm_log_warn("py_env.capped", "kb", kb);
    }
}

void cbm_py_env_add_defs(const cbm_pipeline_ctx_t *ctx, CBMArena *arena, CBMFileResult **cache,
                         const cbm_file_info_t *files, int file_count, int worker_count,
                         const int *def_starts, const cbm_py_env_rest_t *rest, CBMLSPDef **defs,
                         int *def_count) {
    if (!py_env_has_python(files, file_count) || !ctx->repo_path || !*defs || !def_starts) {
        return;
    }
    uint64_t start_ms = cbm_now_ms();
    py_env_t e = {.ctx = ctx};
    cbm_arena_init(&e.arena);
    py_env_find(&e, ctx->repo_path, rest ? rest->files : files,
                rest ? rest->file_count : file_count);
    py_input_t in = {.cache = cache, .files = files, .count = file_count};
    if (e.site_count > 0) {
        e.by_name = cbm_ht_create(CBM_SZ_1K);
        e.wanted = cbm_ht_create(CBM_SZ_1K);
        e.grown = cbm_ht_create(CBM_SZ_1K);
        e.words = cbm_ht_create(CBM_SZ_1K);
        in.project = cbm_calloc(CBM_MEM_CLASS_RESOLVE, (size_t)file_count * sizeof(*in.project));
    }
    if (in.project && e.by_name && e.wanted && e.grown && e.words) {
        py_env_want_files(&e, &in);
        if (rest) {
            py_env_reach(&e, rest);
        }
        py_env_close(&e, worker_count);
        int before = *def_count;
        if (!e.failed) {
            py_env_attach_files(&e, &in, arena, *defs, def_starts);
            py_env_collect(&e, arena, defs, def_count);
        }
        py_env_log(&e, *def_count - before, start_ms);
    }
    for (int i = 0; in.project && i < file_count; i++) {
        cbm_ht_free(in.project[i].imports);
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, in.project);
    py_env_free(&e);
}
