/*
 * path_alias.c — Resolve build-tool path aliases.
 *
 * Builds a directory-scoped collection of alias maps from per-language
 * config files (currently tsconfig.json / jsconfig.json) so the import
 * resolver can turn "@/lib/auth"-style imports into repo-relative paths.
 *
 * Design notes:
 *   - Public types and functions are language-agnostic. Adding a Vite /
 *     Webpack / Python loader means writing a new load_*_file() helper
 *     and registering it in find_alias_files. The resolver, the
 *     collection, and the pipeline integration do not change.
 *   - Sorting uses qsort (n log n). The bubble-sorts that the original
 *     Layer 1b draft used were O(n^2); with up to 256 alias entries
 *     and 256 scoped maps per repo, qsort is the right ceiling.
 *   - The repo walk caps recursion depth and total file count and emits
 *     a warning when either cap fires, so silent truncation on
 *     pathological monorepos shows up in the index log.
 */

#include "pipeline/path_alias.h"

#include "pipeline/pipeline_internal.h"

#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/constants.h"
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "foundation/platform.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <yyjson/yyjson.h>

/* Resource ceilings. Chosen to comfortably cover real-world monorepos
 * (Next.js Skyline, large nx workspaces) while bounding worst-case
 * memory and walk time. Cap hits are logged. */
enum {
    CBM_PATH_ALIAS_MAX_ENTRIES = 256, /* per single config file       */
    CBM_PATH_ALIAS_MAX_FILES = 256,   /* config files per repo walk   */
    CBM_PATH_ALIAS_MAX_FILE_BYTES = 64 * 1024,
    CBM_PATH_ALIAS_MAX_DEPTH = 32, /* directory recursion depth    */
};

/* Everything a collection owns comes from the memory core in this class and
 * goes back through cbm_path_alias_collection_free. */
#define ALIAS_MEM CBM_MEM_CLASS_OTHER

/* ── Helpers ───────────────────────────────────────────────────── */

/* Copy the first length bytes of text, which holds no NUL before them. */
static char *alias_strndup(const char *text, size_t length) {
    char *copy = cbm_alloc(ALIAS_MEM, length + 1);
    if (copy) {
        memcpy(copy, text, length);
        copy[length] = '\0';
    }
    return copy;
}

/* Strip .ts/.tsx/.js/.jsx in place. Returns its argument. */
static char *strip_resolved_ext(char *path) {
    if (!path) {
        return path;
    }
    size_t len = strlen(path);
    if (len > 3 && path[len - 3] == '.' && (path[len - 2] == 't' || path[len - 2] == 'j') &&
        path[len - 1] == 's') {
        path[len - 3] = '\0';
        return path;
    }
    if (len > 4 && path[len - 4] == '.' && (path[len - 3] == 't' || path[len - 3] == 'j') &&
        path[len - 2] == 's' && path[len - 1] == 'x') {
        path[len - 4] = '\0';
    }
    return path;
}

/* Join dir_prefix with target, collapsing "." and ".." segments so aliases
 * that climb out of their tsconfig's directory (the common monorepo
 * pattern: a tsconfig at apps/web/tsconfig.json pointing an alias at a
 * wildcard target like "../../packages/shared/src/" + wildcard) resolve
 * to a real repo-relative path. Naive concatenation left literal ".."
 * components in the target, which never match a module's FQN since
 * cbm_pipeline_fqn_module tokenizes on '/' without collapsing them
 * (#730). A trailing '/' on target (the usual case right before a
 * wildcard) is preserved so the caller's later wildcard-substring
 * concat still lines up. Returns heap-allocated
 * repo-relative target. */
static char *resolve_target_relative(const char *dir_prefix, const char *target) {
    if (!target) {
        return NULL;
    }
    size_t dp_len = (dir_prefix && dir_prefix[0] != '\0') ? strlen(dir_prefix) : 0;
    size_t t_len = strlen(target);
    char *buf = cbm_alloc(ALIAS_MEM, dp_len + t_len + 2);
    if (!buf) {
        return NULL;
    }
    buf[0] = '\0';
    if (dp_len > 0) {
        memcpy(buf, dir_prefix, dp_len);
        buf[dp_len] = '\0';
    }

    bool trailing_slash = t_len > 0 && target[t_len - 1] == '/';

    const char *p = target;
    while (*p) {
        while (*p == '/') {
            p++;
        }
        if (!*p) {
            break;
        }
        const char *seg_start = p;
        while (*p && *p != '/') {
            p++;
        }
        size_t seg_len = (size_t)(p - seg_start);
        if (seg_len == 1 && seg_start[0] == '.') {
            continue;
        }
        if (seg_len == 2 && seg_start[0] == '.' && seg_start[1] == '.') {
            char *last = strrchr(buf, '/');
            if (last) {
                *last = '\0';
            } else {
                buf[0] = '\0';
            }
            continue;
        }
        size_t cur = strlen(buf);
        if (cur > 0) {
            buf[cur++] = '/';
        }
        memcpy(buf + cur, seg_start, seg_len);
        buf[cur + seg_len] = '\0';
    }

    if (trailing_slash) {
        size_t cur = strlen(buf);
        buf[cur] = '/';
        buf[cur + 1] = '\0';
    }
    return buf;
}

/* qsort comparator: alias entries by alias_prefix length, descending. */
static int cmp_alias_entry_by_specificity(const void *a, const void *b) {
    const cbm_path_alias_t *ea = a;
    const cbm_path_alias_t *eb = b;
    size_t la = strlen(ea->alias_prefix);
    size_t lb = strlen(eb->alias_prefix);
    if (lb > la) {
        return 1;
    }
    if (lb < la) {
        return -1;
    }
    return 0;
}

/* qsort comparator: scopes by dir_prefix length, descending. */
static int cmp_scope_by_specificity(const void *a, const void *b) {
    const cbm_path_alias_scope_t *sa = a;
    const cbm_path_alias_scope_t *sb = b;
    size_t la = strlen(sa->dir_prefix);
    size_t lb = strlen(sb->dir_prefix);
    if (lb > la) {
        return 1;
    }
    if (lb < la) {
        return -1;
    }
    return 0;
}

/* ── tsconfig.json / jsconfig.json loader ──────────────────────── */

/* Read a tsconfig/jsconfig (JSONC: comments, trailing commas) into a
 * document the caller frees, or NULL when it is missing, empty, too large or
 * malformed. */
static yyjson_doc *read_config_doc(const char *abs_path) {
    FILE *f = cbm_fopen(abs_path, "r");
    if (!f) {
        return NULL;
    }
    fseek(f, 0, SEEK_END);
    long len = ftell(f);
    fseek(f, 0, SEEK_SET);
    if (len <= 0 || len > CBM_PATH_ALIAS_MAX_FILE_BYTES) {
        fclose(f);
        return NULL;
    }
    char *buf = cbm_alloc(ALIAS_MEM, (size_t)len + 1);
    if (!buf) {
        fclose(f);
        return NULL;
    }
    size_t nread = fread(buf, 1, (size_t)len, f);
    fclose(f);
    buf[nread] = '\0';

    yyjson_read_flag flg = YYJSON_READ_ALLOW_COMMENTS | YYJSON_READ_ALLOW_TRAILING_COMMAS;
    yyjson_doc *doc = yyjson_read(buf, nread, flg);
    cbm_free(ALIAS_MEM, buf);
    return doc;
}

/* Fill one alias entry from a "paths" key and its first target. */
static void fill_alias_entry(cbm_path_alias_t *entry, const char *alias_pattern,
                             const char *target_pattern, const char *dir_prefix) {
    const char *star = strchr(alias_pattern, '*');
    if (star) {
        entry->has_wildcard = true;
        entry->alias_prefix = alias_strndup(alias_pattern, (size_t)(star - alias_pattern));
        entry->alias_suffix = cbm_mem_strdup(ALIAS_MEM, star + SKIP_ONE);
    } else {
        entry->has_wildcard = false;
        entry->alias_prefix = cbm_mem_strdup(ALIAS_MEM, alias_pattern);
        entry->alias_suffix = cbm_mem_strdup(ALIAS_MEM, "");
    }
    const char *tstar = strchr(target_pattern, '*');
    if (tstar) {
        char *pre = alias_strndup(target_pattern, (size_t)(tstar - target_pattern));
        entry->target_prefix = resolve_target_relative(dir_prefix, pre);
        cbm_free(ALIAS_MEM, pre);
        entry->target_suffix = cbm_mem_strdup(ALIAS_MEM, tstar + SKIP_ONE);
    } else {
        entry->target_prefix = resolve_target_relative(dir_prefix, target_pattern);
        entry->target_suffix = cbm_mem_strdup(ALIAS_MEM, "");
    }
}

/* Populate map->entries from a compilerOptions.paths object. False only on
 * allocation failure; the caller then frees the map. */
static bool fill_alias_entries(cbm_path_alias_map_t *map, yyjson_val *paths_obj,
                               const char *abs_path, const char *dir_prefix) {
    if (!paths_obj || !yyjson_is_obj(paths_obj)) {
        return true;
    }
    size_t obj_size = yyjson_obj_size(paths_obj);
    bool capped = obj_size > CBM_PATH_ALIAS_MAX_ENTRIES;
    int capacity = (int)(capped ? (size_t)CBM_PATH_ALIAS_MAX_ENTRIES : obj_size);
    if (capacity <= 0) {
        return true;
    }
    map->entries = cbm_calloc(ALIAS_MEM, (size_t)capacity * sizeof(cbm_path_alias_t));
    if (!map->entries) {
        return false;
    }
    yyjson_val *key;
    yyjson_obj_iter iter = yyjson_obj_iter_with(paths_obj);
    while ((key = yyjson_obj_iter_next(&iter)) != NULL && map->count < capacity) {
        yyjson_val *val = yyjson_obj_iter_get_val(key);
        const char *alias_pattern = yyjson_get_str(key);
        if (!alias_pattern || !yyjson_is_arr(val) || yyjson_arr_size(val) == 0) {
            continue;
        }
        const char *target_pattern = yyjson_get_str(yyjson_arr_get_first(val));
        if (!target_pattern) {
            continue;
        }
        fill_alias_entry(&map->entries[map->count], alias_pattern, target_pattern, dir_prefix);
        map->count++;
    }
    if (capped) {
        cbm_log_warn("path_alias.entries.cap_hit", "config", abs_path, "kept",
                     /* itoa via thread-local buffer would be tidier; keep simple */
                     "256_of_more");
    }
    qsort(map->entries, (size_t)map->count, sizeof(cbm_path_alias_t),
          cmp_alias_entry_by_specificity);
    return true;
}

/* Parse compilerOptions.paths and compilerOptions.baseUrl of an already read
 * config into an alias map. dir_prefix is the directory of the config file
 * relative to the repo root (e.g. "apps/manager", or "" for repo root).
 * Returns NULL if the config has neither a usable paths block nor a baseUrl.
 * The caller keeps ownership of doc. */
static cbm_path_alias_map_t *load_tsconfig_doc(yyjson_doc *doc, const char *abs_path,
                                               const char *dir_prefix) {
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *compiler_opts = yyjson_obj_get(root, "compilerOptions");
    if (!compiler_opts) {
        return NULL;
    }
    yyjson_val *base_url_val = yyjson_obj_get(compiler_opts, "baseUrl");
    const char *base_url_str = base_url_val ? yyjson_get_str(base_url_val) : NULL;
    yyjson_val *paths_obj = yyjson_obj_get(compiler_opts, "paths");
    if (!paths_obj && !base_url_str) {
        return NULL;
    }

    cbm_path_alias_map_t *map = cbm_calloc(ALIAS_MEM, sizeof(*map));
    if (!map) {
        return NULL;
    }

    if (base_url_str && base_url_str[0] != '\0' && strcmp(base_url_str, ".") != 0) {
        map->base_url = resolve_target_relative(dir_prefix, base_url_str);
    } else if (base_url_str && strcmp(base_url_str, ".") == 0 && dir_prefix &&
               dir_prefix[0] != '\0') {
        map->base_url = cbm_mem_strdup(ALIAS_MEM, dir_prefix);
    }

    if (!fill_alias_entries(map, paths_obj, abs_path, dir_prefix)) {
        cbm_free(ALIAS_MEM, map->base_url);
        cbm_free(ALIAS_MEM, map);
        return NULL;
    }
    return map;
}

/* Load one config file's alias map, or NULL when it is missing, malformed or
 * has no usable map. */
static cbm_path_alias_map_t *load_tsconfig_file(const char *abs_path, const char *dir_prefix) {
    yyjson_doc *doc = read_config_doc(abs_path);
    if (!doc) {
        return NULL;
    }
    cbm_path_alias_map_t *map = load_tsconfig_doc(doc, abs_path, dir_prefix);
    yyjson_doc_free(doc);
    return map;
}

/* ── Public API ────────────────────────────────────────────────── */

static void free_alias_map(cbm_path_alias_map_t *map) {
    if (!map) {
        return;
    }
    for (int j = 0; j < map->count; j++) {
        cbm_free(ALIAS_MEM, map->entries[j].alias_prefix);
        cbm_free(ALIAS_MEM, map->entries[j].alias_suffix);
        cbm_free(ALIAS_MEM, map->entries[j].target_prefix);
        cbm_free(ALIAS_MEM, map->entries[j].target_suffix);
    }
    cbm_free(ALIAS_MEM, map->entries);
    cbm_free(ALIAS_MEM, map->base_url);
    cbm_free(ALIAS_MEM, map);
}

static cbm_path_alias_map_t *clone_alias_map(const cbm_path_alias_map_t *src) {
    if (!src) {
        return NULL;
    }
    cbm_path_alias_map_t *dst = cbm_calloc(ALIAS_MEM, sizeof(*dst));
    if (!dst) {
        return NULL;
    }
    if (src->base_url) {
        dst->base_url = cbm_mem_strdup(ALIAS_MEM, src->base_url);
        if (!dst->base_url) {
            free_alias_map(dst);
            return NULL;
        }
    }
    if (src->count > 0) {
        dst->entries = cbm_calloc(ALIAS_MEM, (size_t)src->count * sizeof(cbm_path_alias_t));
        if (!dst->entries) {
            free_alias_map(dst);
            return NULL;
        }
        for (int i = 0; i < src->count; i++) {
            const cbm_path_alias_t *se = &src->entries[i];
            cbm_path_alias_t *de = &dst->entries[i];
            de->has_wildcard = se->has_wildcard;
            de->alias_prefix =
                se->alias_prefix ? cbm_mem_strdup(ALIAS_MEM, se->alias_prefix) : NULL;
            de->alias_suffix =
                se->alias_suffix ? cbm_mem_strdup(ALIAS_MEM, se->alias_suffix) : NULL;
            de->target_prefix =
                se->target_prefix ? cbm_mem_strdup(ALIAS_MEM, se->target_prefix) : NULL;
            de->target_suffix =
                se->target_suffix ? cbm_mem_strdup(ALIAS_MEM, se->target_suffix) : NULL;
            dst->count++;
            if ((se->alias_prefix && !de->alias_prefix) ||
                (se->alias_suffix && !de->alias_suffix) ||
                (se->target_prefix && !de->target_prefix) ||
                (se->target_suffix && !de->target_suffix)) {
                free_alias_map(dst);
                return NULL;
            }
        }
    }
    return dst;
}

void cbm_path_alias_collection_free(cbm_path_alias_collection_t *coll) {
    if (!coll) {
        return;
    }
    for (int i = 0; i < coll->count; i++) {
        cbm_free(ALIAS_MEM, coll->scopes[i].dir_prefix);
        cbm_free(ALIAS_MEM, coll->scopes[i].source_rel_path);
        free_alias_map(coll->scopes[i].map);
    }
    cbm_free(ALIAS_MEM, coll->scopes);
    for (int i = 0; i < coll->solution_ref_count; i++) {
        cbm_free(ALIAS_MEM, coll->solution_refs[i]);
    }
    cbm_free(ALIAS_MEM, coll->solution_refs);
    cbm_free(ALIAS_MEM, coll);
}

bool cbm_path_alias_resolve_into(const cbm_path_alias_map_t *map, const char *module_path,
                                 char *out, size_t cap) {
    if (!map || !module_path || !out || cap == 0) {
        return false;
    }
    size_t mod_len = strlen(module_path);
    int n = CBM_NOT_FOUND;

    for (int i = 0; i < map->count; i++) {
        const cbm_path_alias_t *e = &map->entries[i];

        if (e->has_wildcard) {
            size_t prefix_len = strlen(e->alias_prefix);
            size_t suffix_len = strlen(e->alias_suffix);
            if (mod_len < prefix_len + suffix_len) {
                continue;
            }
            if (strncmp(module_path, e->alias_prefix, prefix_len) != 0) {
                continue;
            }
            if (suffix_len > 0 &&
                strcmp(module_path + mod_len - suffix_len, e->alias_suffix) != 0) {
                continue;
            }
            int wild_len = (int)(mod_len - prefix_len - suffix_len);
            n = snprintf(out, cap, "%s%.*s%s", e->target_prefix, wild_len, module_path + prefix_len,
                         e->target_suffix);
            break;
        }

        if (strcmp(module_path, e->alias_prefix) == 0) {
            n = snprintf(out, cap, "%s", e->target_prefix);
            break;
        }
    }

    /* baseUrl fallback. Apply only to non-relative imports that look
     * sub-path-ish (contain '/' but don't start with '.' or '@'); skips
     * obvious package names like "react" or "lodash". */
    if (n < 0 && map->base_url && module_path[0] != '.' && module_path[0] != '@' &&
        strchr(module_path, '/') != NULL) {
        n = snprintf(out, cap, "%s/%s", map->base_url, module_path);
    }
    if (n < 0 || (size_t)n >= cap) {
        return false;
    }
    strip_resolved_ext(out);
    return true;
}

/* The result stays on the C allocator: its callers release it with free(). */
char *cbm_path_alias_resolve(const cbm_path_alias_map_t *map, const char *module_path) {
    char buf[CBM_PATH_ALIAS_RESULT_MAX];
    return cbm_path_alias_resolve_into(map, module_path, buf, sizeof(buf)) ? strdup(buf) : NULL;
}

/* ── Repo walk ─────────────────────────────────────────────────── */

typedef struct {
    char abs[CBM_SZ_512];
    char rel[CBM_SZ_256];
} alias_config_hit_t;

static const char *const TS_CONFIG_NAMES[] = {"tsconfig.json", "jsconfig.json"};
enum { TS_CONFIG_NAMES_COUNT = 2 };

static void find_alias_files(const char *abs_dir, const char *rel_dir, alias_config_hit_t *out,
                             int *count, int max_count, int depth, char **excluded_dirs,
                             int excluded_count) {
    if (*count >= max_count || depth > CBM_PATH_ALIAS_MAX_DEPTH) {
        return;
    }
    cbm_dir_t *d = cbm_opendir(abs_dir);
    if (!d) {
        return;
    }

    /* One config file per directory: prefer tsconfig.json over jsconfig.json. */
    for (int i = 0; i < TS_CONFIG_NAMES_COUNT && *count < max_count; i++) {
        char check[CBM_SZ_512];
        snprintf(check, sizeof(check), "%s/%s", abs_dir, TS_CONFIG_NAMES[i]);
        FILE *f = cbm_fopen(check, "r");
        if (f) {
            fclose(f);
            snprintf(out[*count].abs, sizeof(out[*count].abs), "%s", check);
            snprintf(out[*count].rel, sizeof(out[*count].rel), "%s", rel_dir);
            (*count)++;
            break;
        }
    }

    cbm_dirent_t *ent;
    while ((ent = cbm_readdir(d)) != NULL && *count < max_count) {
        if (!ent->is_dir) {
            continue;
        }
        const char *name = ent->name;
        if (name[0] == '.' || strcmp(name, "node_modules") == 0 || strcmp(name, "dist") == 0 ||
            strcmp(name, "build") == 0 || strcmp(name, ".next") == 0 ||
            strcmp(name, "coverage") == 0 || strcmp(name, "target") == 0 /* Rust */) {
            continue;
        }
        char child_abs[CBM_SZ_512];
        char child_rel[CBM_SZ_256];
        snprintf(child_abs, sizeof(child_abs), "%s/%s", abs_dir, name);
        if (rel_dir[0] == '\0') {
            snprintf(child_rel, sizeof(child_rel), "%s", name);
        } else {
            snprintf(child_rel, sizeof(child_rel), "%s/%s", rel_dir, name);
        }
        if (cbm_pipeline_relpath_is_excluded(child_rel, excluded_dirs, excluded_count)) {
            continue;
        }
        /* A link is not followed, as discovery does not follow one. is_dir is
         * also true for a junction or a directory symbolic link on Windows,
         * and either can lead out of the repository. A child whose metadata
         * cannot be read is skipped the same way. */
        cbm_path_info_t child_info;
        if (cbm_path_info_utf8(child_abs, &child_info) != CBM_PATH_INFO_OK ||
            child_info.is_symlink) {
            continue;
        }
        find_alias_files(child_abs, child_rel, out, count, max_count, depth + 1, excluded_dirs,
                         excluded_count);
    }
    cbm_closedir(d);
}

/* ── Solution-style tsconfig references ────────────────────────── */

/* A root config with "files": [] and "references" to sibling configs owns no
 * sources itself. Each referenced sibling governs the literal include paths
 * it declares (directories, files, or absent literal paths), and may extend
 * another directly referenced sibling in the same solution (`"extends":
 * "./tsconfig.app.json"`). A literal file include or absent include claims no
 * directory scope yet still proves the sibling cannot own another path and
 * still conflicts if it falls inside another sibling's include. Any unproven
 * shape (glob, exclude, files, non-sibling or chained extends, a backslash in
 * an include, overlap between siblings, a missing or unreadable sibling config,
 * a link or an unreadable include path) yields no reference-derived scope for
 * the whole solution: ownership is never guessed or taken from reference
 * order. Only forward-slash spellings are accepted. The names of the
 * referenced siblings are recorded regardless, so a later edit or removal of
 * one is recognised as an alias config change. */
enum { ALIAS_MAX_REFS = 16, ALIAS_MAX_INCLUDES = 16, JSON_EXT_LEN = sizeof(".json") - SKIP_ONE };

/* INC_ABSENT: a literal include that is proven not to exist. */
typedef enum { INC_DIR, INC_FILE, INC_ABSENT } alias_include_kind_t;

typedef struct {
    alias_include_kind_t kind;
    char rel[CBM_SZ_256]; /* repo-relative literal include, no trailing '/' */
} alias_include_t;

typedef struct {
    alias_include_t includes[ALIAS_MAX_INCLUDES];
    int include_count;
    char ref_name[CBM_SZ_128];     /* direct sibling filename (e.g. "tsconfig.app.json") */
    char extends_name[CBM_SZ_128]; /* extended sibling filename, or "" */
    char config_rel[CBM_SZ_256];   /* repo-relative sibling config */
    bool has_own_paths;
    bool has_own_base_url;
    bool has_non_dot_base_url;
    cbm_path_alias_map_t *map; /* sibling's own map (targets relative to its config) */
} alias_ref_t;

static bool is_path_under(const char *path, const char *dir) {
    size_t n = strlen(dir);
    return strncmp(path, dir, n) == 0 && (path[n] == '/' || path[n] == '\0');
}

/* Strip a single leading "./" and verify `path` names a direct sibling `.json`
 * file with no path separators. Returns the bare filename, or NULL. */
static const char *direct_sibling_json_name(const char *path) {
    if (!path) {
        return NULL;
    }
    if (strncmp(path, "./", PAIR_LEN) == 0) {
        path += PAIR_LEN;
    }
    size_t plen = strlen(path);
    if (plen <= JSON_EXT_LEN || strcmp(path + plen - JSON_EXT_LEN, ".json") != 0 ||
        strpbrk(path, "/\\") != NULL) {
        return NULL;
    }
    return path;
}

/* Classify an include that exists, or is proven absent, as a plain directory
 * or regular file; unknown for a link or anything else. */
static bool include_kind_of(const char *abs, alias_include_kind_t *kind) {
    cbm_path_info_t info;
    int status = cbm_path_info_utf8(abs, &info);
    if (status == CBM_PATH_INFO_ABSENT) {
        *kind = INC_ABSENT;
        return true;
    }
    if (status != CBM_PATH_INFO_OK || info.is_symlink) {
        return false;
    }
    *kind = info.is_directory ? INC_DIR : INC_FILE;
    return info.is_directory || info.is_regular;
}

/* Record the literal includes (and optional direct-sibling extends) of a
 * sibling config in ref. False when the shape is unsupported or ownership
 * unprovable. */
static bool classify_sibling_include(const char *repo_path, const char *dir_rel, yyjson_val *root,
                                     char *const *excluded_dirs, int excluded_count,
                                     alias_ref_t *ref) {
    yyjson_val *include = yyjson_obj_get(root, "include");
    size_t ninc = yyjson_is_arr(include) ? yyjson_arr_size(include) : 0;
    if (ninc == 0 || ninc > ALIAS_MAX_INCLUDES || yyjson_obj_get(root, "files") ||
        yyjson_obj_get(root, "exclude")) {
        return false;
    }
    yyjson_val *ext_val = yyjson_obj_get(root, "extends");
    if (ext_val) {
        const char *ext_name = direct_sibling_json_name(yyjson_get_str(ext_val));
        if (!ext_name || strlen(ext_name) >= sizeof(ref->extends_name)) {
            return false;
        }
        snprintf(ref->extends_name, sizeof(ref->extends_name), "%s", ext_name);
    }
    size_t idx;
    size_t max;
    yyjson_val *item;
    yyjson_arr_foreach(include, idx, max, item) {
        const char *inc = yyjson_get_str(item);
        if (!inc || inc[0] == '/' || strstr(inc, "..") || strpbrk(inc, "*?[{\\")) {
            return false;
        }
        char *rel = resolve_target_relative(dir_rel, inc);
        size_t len = rel ? strlen(rel) : 0;
        while (len > 0 && rel[len - SKIP_ONE] == '/') {
            rel[--len] = '\0';
        }
        alias_include_t *slot = &ref->includes[ref->include_count];
        bool ok = len > 0 && len < sizeof(slot->rel) &&
                  !cbm_pipeline_relpath_is_excluded(rel, excluded_dirs, excluded_count);
        if (ok) {
            char inc_abs[CBM_SZ_512];
            snprintf(inc_abs, sizeof(inc_abs), "%s/%s", repo_path, rel);
            ok = include_kind_of(inc_abs, &slot->kind);
            snprintf(slot->rel, sizeof(slot->rel), "%s", rel);
        }
        cbm_free(ALIAS_MEM, rel);
        if (!ok) {
            return false;
        }
        ref->include_count++;
    }
    return ref->include_count > 0;
}

/* Fill ref from a referenced sibling. False when ownership is not provable:
 * a missing or malformed config, an unsupported shape, an include that is a
 * link or cannot be inspected. A literal include that is proven absent is
 * recorded as INC_ABSENT and claims nothing. */
static bool read_sibling_ref(const char *repo_path, const char *dir_rel, const char *name,
                             char *const *excluded_dirs, int excluded_count, alias_ref_t *ref) {
    if (strlen(name) >= sizeof(ref->ref_name)) {
        return false;
    }
    snprintf(ref->ref_name, sizeof(ref->ref_name), "%s", name);
    char abs[CBM_SZ_512];
    snprintf(ref->config_rel, sizeof(ref->config_rel), "%s%s%s", dir_rel, dir_rel[0] ? "/" : "",
             name);
    snprintf(abs, sizeof(abs), "%s/%s", repo_path, ref->config_rel);
    yyjson_doc *doc = read_config_doc(abs);
    if (!doc) {
        return false;
    }
    yyjson_val *root = yyjson_doc_get_root(doc);
    bool ok =
        classify_sibling_include(repo_path, dir_rel, root, excluded_dirs, excluded_count, ref);
    if (ok) {
        yyjson_val *co = yyjson_obj_get(root, "compilerOptions");
        if (co && yyjson_is_obj(co)) {
            yyjson_val *bu = yyjson_obj_get(co, "baseUrl");
            const char *bu_str = bu ? yyjson_get_str(bu) : NULL;
            ref->has_own_paths = yyjson_obj_get(co, "paths") != NULL;
            ref->has_own_base_url = bu != NULL;
            ref->has_non_dot_base_url = bu_str && bu_str[0] != '\0' && strcmp(bu_str, ".") != 0;
        }
        ref->map = load_tsconfig_doc(doc, abs, dir_rel);
    }
    yyjson_doc_free(doc);
    return ok;
}

static bool alias_includes_conflict(const alias_include_t *a, const alias_include_t *b) {
    bool a_wide = a->kind != INC_FILE;
    bool b_wide = b->kind != INC_FILE;
    return strcmp(a->rel, b->rel) == 0 || (a_wide && is_path_under(b->rel, a->rel)) ||
           (b_wide && is_path_under(a->rel, b->rel));
}

/* The claims of distinct siblings must be disjoint: no equal or nested paths.
 * An existing file only conflicts inside a claimed directory; an absent include
 * may still become either kind, so it conflicts in both directions. */
static bool alias_refs_disjoint(const alias_ref_t *refs, int n) {
    for (int i = 0; i < n; i++) {
        for (int j = i + SKIP_ONE; j < n; j++) {
            for (int a = 0; a < refs[i].include_count; a++) {
                for (int b = 0; b < refs[j].include_count; b++) {
                    if (alias_includes_conflict(&refs[i].includes[a], &refs[j].includes[b])) {
                        return false;
                    }
                }
            }
        }
    }
    return true;
}

/* Verify every sibling `extends` targets another directly referenced sibling
 * that itself has no `extends` (single-hop, no cycles, and its ownership shape
 * was already proven to have no `files` or `exclude`). Return the parent index
 * or -1 if `ref` has no extends. */
static bool alias_refs_validate_extends(const alias_ref_t *refs, int n, int *parent_idx) {
    for (int i = 0; i < n; i++) {
        parent_idx[i] = CBM_NOT_FOUND;
        if (!refs[i].extends_name[0]) {
            continue;
        }
        int found = CBM_NOT_FOUND;
        for (int j = 0; j < n; j++) {
            if (j != i && strcmp(refs[j].ref_name, refs[i].extends_name) == 0) {
                found = j;
                break;
            }
        }
        if (found == CBM_NOT_FOUND || refs[found].extends_name[0] != '\0') {
            return false;
        }
        parent_idx[i] = found;
    }
    return true;
}

/* Append a scope, taking ownership of map on success. A NULL map only
 * records config_rel as a semantic input (a solution config whose edit can
 * change what its siblings own); lookups skip it. */
static bool add_scope(cbm_path_alias_collection_t *coll, const char *dir_prefix,
                      const char *config_rel, cbm_path_alias_map_t *map) {
    cbm_path_alias_scope_t *grown = cbm_realloc(
        ALIAS_MEM, coll->scopes, (size_t)(coll->count + CBM_ALLOC_ONE) * sizeof(*coll->scopes));
    if (!grown) {
        return false;
    }
    coll->scopes = grown;
    char *dir_copy = cbm_mem_strdup(ALIAS_MEM, dir_prefix);
    char *config_copy = cbm_mem_strdup(ALIAS_MEM, config_rel);
    if (!dir_copy || !config_copy) {
        cbm_free(ALIAS_MEM, dir_copy);
        cbm_free(ALIAS_MEM, config_copy);
        return false;
    }
    coll->scopes[coll->count].dir_prefix = dir_copy;
    coll->scopes[coll->count].source_rel_path = config_copy;
    coll->scopes[coll->count].map = map;
    coll->count++;
    return true;
}

/* Record a referenced sibling config (repo-relative) for change
 * classification. Best effort: an allocation failure only loses the record. */
static void add_solution_ref(cbm_path_alias_collection_t *coll, const char *dir_rel,
                             const char *name) {
    char rel[CBM_SZ_512];
    snprintf(rel, sizeof(rel), "%s%s%s", dir_rel, dir_rel[0] ? "/" : "", name);
    char **grown = cbm_realloc(ALIAS_MEM, coll->solution_refs,
                               (size_t)(coll->solution_ref_count + CBM_ALLOC_ONE) * sizeof(*grown));
    if (!grown) {
        return;
    }
    coll->solution_refs = grown;
    char *copy = cbm_mem_strdup(ALIAS_MEM, rel);
    if (copy) {
        coll->solution_refs[coll->solution_ref_count++] = copy;
    }
}

/* Append a scope per mapped directory include of the solution config at
 * config_abs/dir_rel. Scope ownership is the include directory; the map's
 * targets stay relative to the sibling config. A config already scoped at or
 * above the included directory (below the solution root) is nearer and wins. */
static void add_solution_scopes(cbm_path_alias_collection_t *coll, const char *repo_path,
                                const char *config_abs, const char *config_rel, const char *dir_rel,
                                char *const *excluded_dirs, int excluded_count) {
    yyjson_doc *doc = read_config_doc(config_abs);
    if (!doc) {
        return;
    }
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *files = yyjson_obj_get(root, "files");
    yyjson_val *refs_val = yyjson_obj_get(root, "references");
    size_t nrefs = yyjson_arr_size(refs_val);
    if (nrefs > 0) {
        add_scope(coll, dir_rel, config_rel, NULL);
    }
    alias_ref_t refs[ALIAS_MAX_REFS] = {0};
    int n = 0;
    bool ok = yyjson_is_arr(files) && yyjson_arr_size(files) == 0 && nrefs > 0 &&
              nrefs <= ALIAS_MAX_REFS && !yyjson_obj_get(root, "include") &&
              !yyjson_obj_get(root, "extends");
    size_t idx;
    size_t max;
    yyjson_val *item;
    yyjson_arr_foreach(refs_val, idx, max, item) {
        const char *path = direct_sibling_json_name(yyjson_get_str(yyjson_obj_get(item, "path")));
        bool named = path != NULL;
        if (named) {
            add_solution_ref(coll, dir_rel, path);
        }
        ok = ok && named &&
             read_sibling_ref(repo_path, dir_rel, path, excluded_dirs, excluded_count, &refs[n]);
        if (ok) {
            n++;
        }
    }
    yyjson_doc_free(doc);
    int parent_idx[ALIAS_MAX_REFS];
    ok = ok && alias_refs_disjoint(refs, n) && alias_refs_validate_extends(refs, n, parent_idx);

    size_t dir_len = strlen(dir_rel);
    for (int i = 0; i < n; i++) {
        const cbm_path_alias_map_t *effective = refs[i].map;
        if (ok && !effective && parent_idx[i] != CBM_NOT_FOUND && !refs[i].has_own_paths &&
            !refs[i].has_own_base_url) {
            const alias_ref_t *parent = &refs[parent_idx[i]];
            /* Skip inheriting paths when the parent has a non-dot baseUrl:
             * the loader resolves path targets relative to the config dir,
             * not the baseUrl subdir. */
            if (parent->map && !parent->has_non_dot_base_url) {
                effective = parent->map;
            }
        }
        if (ok && effective) {
            for (int inc = 0; inc < refs[i].include_count; inc++) {
                if (refs[i].includes[inc].kind != INC_DIR) {
                    continue;
                }
                const char *inc_rel = refs[i].includes[inc].rel;
                bool take = true;
                for (int s = 0; take && s < coll->count; s++) {
                    const char *prefix = coll->scopes[s].dir_prefix;
                    take = !(strlen(prefix) > dir_len && is_path_under(inc_rel, prefix));
                }
                if (!take) {
                    continue;
                }
                cbm_path_alias_map_t *copy = clone_alias_map(effective);
                if (copy && !add_scope(coll, inc_rel, refs[i].config_rel, copy)) {
                    free_alias_map(copy);
                }
            }
        }
    }
    for (int i = 0; i < n; i++) {
        free_alias_map(refs[i].map);
    }
}

/* A config without a usable map (or with an empty one) may be a solution
 * config whose references own sources; it is expanded after the plain scopes. */
static bool is_solution_candidate(const cbm_path_alias_map_t *map) {
    return !map || (map->count == 0 && !map->base_url);
}

/* Repo-relative path of the config file a hit selected into out. */
static const char *hit_config_rel(const alias_config_hit_t *hit, char *out) {
    const char *name = strrchr(hit->abs, '/');
    name = name ? name + SKIP_ONE : hit->abs;
    snprintf(out, CBM_SZ_512, "%s%s%s", hit->rel, hit->rel[0] ? "/" : "", name);
    return out;
}

cbm_path_alias_collection_t *cbm_load_path_aliases_excluded(const char *repo_path,
                                                            char **excluded_dirs,
                                                            int excluded_count) {
    if (!repo_path) {
        return NULL;
    }
    alias_config_hit_t *hits = cbm_calloc(ALIAS_MEM, CBM_PATH_ALIAS_MAX_FILES * sizeof(*hits));
    if (!hits) {
        return NULL;
    }
    int count = 0;
    find_alias_files(repo_path, "", hits, &count, CBM_PATH_ALIAS_MAX_FILES, 0, excluded_dirs,
                     excluded_count);
    if (count >= CBM_PATH_ALIAS_MAX_FILES) {
        cbm_log_warn("path_alias.files.cap_hit", "repo", repo_path, "kept", "256_of_more");
    }
    if (count == 0) {
        cbm_free(ALIAS_MEM, hits);
        return NULL;
    }

    cbm_path_alias_collection_t *coll = cbm_calloc(ALIAS_MEM, sizeof(*coll));
    if (!coll) {
        cbm_free(ALIAS_MEM, hits);
        return NULL;
    }
    coll->scopes = cbm_calloc(ALIAS_MEM, (size_t)count * sizeof(cbm_path_alias_scope_t));
    if (!coll->scopes) {
        cbm_free(ALIAS_MEM, coll);
        cbm_free(ALIAS_MEM, hits);
        return NULL;
    }

    bool solution[CBM_PATH_ALIAS_MAX_FILES] = {false};
    char config_rel[CBM_SZ_512];
    for (int i = 0; i < count; i++) {
        cbm_path_alias_map_t *map = load_tsconfig_file(hits[i].abs, hits[i].rel);
        solution[i] = is_solution_candidate(map);
        if (map && !add_scope(coll, hits[i].rel, hit_config_rel(&hits[i], config_rel), map)) {
            free_alias_map(map);
        }
    }
    for (int i = 0; i < count; i++) {
        if (solution[i]) {
            add_solution_scopes(coll, repo_path, hits[i].abs, hit_config_rel(&hits[i], config_rel),
                                hits[i].rel, excluded_dirs, excluded_count);
        }
    }
    cbm_free(ALIAS_MEM, hits);

    if (coll->count == 0) {
        cbm_free(ALIAS_MEM, coll->scopes);
        cbm_free(ALIAS_MEM, coll);
        return NULL;
    }

    qsort(coll->scopes, (size_t)coll->count, sizeof(cbm_path_alias_scope_t),
          cmp_scope_by_specificity);
    return coll;
}

cbm_path_alias_collection_t *cbm_load_path_aliases(const char *repo_path) {
    return cbm_load_path_aliases_excluded(repo_path, NULL, 0);
}

const cbm_path_alias_map_t *cbm_path_alias_find_for_file(const cbm_path_alias_collection_t *coll,
                                                         const char *rel_path) {
    if (!coll || !rel_path) {
        return NULL;
    }
    for (int i = 0; i < coll->count; i++) {
        const char *prefix = coll->scopes[i].dir_prefix;
        size_t plen = strlen(prefix);
        if (!coll->scopes[i].map) {
            continue;
        }
        if (plen == 0) {
            return coll->scopes[i].map;
        }
        if (strncmp(rel_path, prefix, plen) == 0 &&
            (rel_path[plen] == '/' || rel_path[plen] == '\0')) {
            return coll->scopes[i].map;
        }
    }
    return NULL;
}
