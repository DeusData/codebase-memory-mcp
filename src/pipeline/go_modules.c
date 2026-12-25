/*
 * go_modules.c — Which indexed project a Go import path belongs to (#969).
 *
 * The rules are the go command's: a module owns the import paths below its
 * module path at a path-segment boundary, and the longest module path wins.
 * Where it would pick a version, this only ever picks a project, and only when
 * exactly one declares the module.
 */
#include "pipeline/go_modules.h"

#include "foundation/compat_fs.h"
#include "foundation/constants.h"
#include "foundation/mem_core.h"
#include "foundation/platform.h"

#include <stdio.h>
#include <string.h>

enum {
    GM_INIT_CAP = 16,
    GM_PATH_BUF = 4096, /* cbm_canonical_path needs 4096 */
};

#define GM_BLANKS " \t\r\n"

/* ── Module table ────────────────────────────────────────────────── */

void cbm_go_modules_free(cbm_go_modules_t *mods) {
    for (int i = 0; i < mods->count; i++) {
        cbm_free(CBM_MEM_CLASS_OTHER, mods->items[i].path);
        cbm_free(CBM_MEM_CLASS_OTHER, mods->items[i].dir);
        cbm_free(CBM_MEM_CLASS_OTHER, mods->items[i].project);
        cbm_free(CBM_MEM_CLASS_OTHER, mods->items[i].rel_dir);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, mods->items);
    *mods = (cbm_go_modules_t){0};
}

/* Append a copy of the given strings; the NULL ones stay NULL. */
static bool gm_push(cbm_go_modules_t *mods, const char *path, const char *dir, const char *project,
                    const char *rel_dir) {
    if (mods->count == mods->cap) {
        int cap = mods->cap ? mods->cap * PAIR_LEN : GM_INIT_CAP;
        cbm_go_module_t *grown =
            cbm_realloc(CBM_MEM_CLASS_OTHER, mods->items, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return false;
        }
        mods->items = grown;
        mods->cap = cap;
    }
    cbm_go_module_t *m = &mods->items[mods->count++];
    m->path = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, path);
    m->dir = dir ? cbm_mem_strdup(CBM_MEM_CLASS_OTHER, dir) : NULL;
    m->project = project ? cbm_mem_strdup(CBM_MEM_CLASS_OTHER, project) : NULL;
    m->rel_dir = rel_dir ? cbm_mem_strdup(CBM_MEM_CLASS_OTHER, rel_dir) : NULL;
    return m->path && (m->dir || !dir) && (m->project || !project) && (m->rel_dir || !rel_dir);
}

/* `dir` joined with `rel` (absolute, or relative to dir), links resolved when
 * the directory exists. False when it does not fit. */
static bool gm_join(const char *dir, const char *rel, char *out, size_t out_sz) {
    char joined[GM_PATH_BUF];
    bool absolute = rel[0] == '/' || (rel[0] && rel[SKIP_ONE] == ':');
    int n = absolute ? snprintf(joined, sizeof(joined), "%s", rel)
                     : snprintf(joined, sizeof(joined), "%s%s%s", dir, rel[0] ? "/" : "", rel);
    if (n <= 0 || n >= (int)sizeof(joined)) {
        return false;
    }
    if (!cbm_canonical_path(joined, out, out_sz)) {
        snprintf(out, out_sz, "%s", joined);
    }
    cbm_normalize_path_sep(out);
    return true;
}

bool cbm_go_modules_add_declared(cbm_go_modules_t *mods, const char *path, const char *project,
                                 const char *root, const char *gomod_rel) {
    char rel_dir[GM_PATH_BUF];
    char dir[GM_PATH_BUF];
    const char *slash = strrchr(gomod_rel, '/');
    int n =
        snprintf(rel_dir, sizeof(rel_dir), "%.*s", slash ? (int)(slash - gomod_rel) : 0, gomod_rel);
    if (n < 0 || n >= (int)sizeof(rel_dir) || !gm_join(root, rel_dir, dir, sizeof(dir))) {
        return true; /* a path no file system has: declares nothing */
    }
    return gm_push(mods, path, dir, project, rel_dir);
}

bool cbm_go_modules_add_required(cbm_go_modules_t *mods, const char *path) {
    return gm_push(mods, path, NULL, NULL, NULL);
}

/* ── Paths ───────────────────────────────────────────────────────── */

bool cbm_go_path_is_built(const char *rel_path) {
    for (const char *seg = rel_path;;) {
        if (seg[0] == '.' || seg[0] == '_') {
            return false;
        }
        const char *slash = strchr(seg, '/');
        if (!slash) {
            return true; /* the file name */
        }
        size_t len = (size_t)(slash - seg);
        if ((len == strlen("vendor") && strncmp(seg, "vendor", len) == 0) ||
            (len == strlen("testdata") && strncmp(seg, "testdata", len) == 0)) {
            return false;
        }
        seg = slash + SKIP_ONE;
    }
}

bool cbm_go_import_in_module(const char *import, const char *module) {
    size_t len = strlen(module);
    return len > 0 && strncmp(import, module, len) == 0 &&
           (import[len] == '\0' || import[len] == '/');
}

const cbm_go_module_t *cbm_go_modules_owner(const cbm_go_modules_t *mods, const char *project,
                                            const char *rel_path) {
    const cbm_go_module_t *best = NULL;
    for (int i = 0; i < mods->count; i++) {
        const cbm_go_module_t *m = &mods->items[i];
        if (strcmp(m->project, project) != 0 ||
            (m->rel_dir[0] && !cbm_go_import_in_module(rel_path, m->rel_dir))) {
            continue;
        }
        if (!best || strlen(m->rel_dir) > strlen(best->rel_dir)) {
            best = m;
        }
    }
    return best;
}

/* ── go.work ─────────────────────────────────────────────────────── */

/* The next word of a go.mod or go.work line at *p, unquoted, copied to out.
 * False at the end of the line or at a comment. */
static bool gm_word(const char **p, char *out, size_t out_sz) {
    const char *s = *p + strspn(*p, GM_BLANKS);
    if (!*s || strncmp(s, "//", PAIR_LEN) == 0) {
        return false;
    }
    size_t len;
    const char *next;
    if (*s == '"' || *s == '`') {
        char quote[] = {*s, '\0'};
        s++;
        len = strcspn(s, quote);
        next = s + len + (s[len] ? SKIP_ONE : 0);
    } else {
        len = *s == '(' || *s == ')' ? SKIP_ONE : strcspn(s, GM_BLANKS "()");
        next = s + len;
    }
    *p = next;
    if (len >= out_sz) {
        return false;
    }
    memcpy(out, s, len);
    out[len] = '\0';
    return true;
}

/* The argument of the next `verb` directive of f, written on one line or
 * inside `verb ( ... )`; *in_block carries the block across calls. */
static bool gm_next_arg(FILE *f, const char *verb, bool *in_block, char *out, size_t out_sz) {
    char line[GM_PATH_BUF];
    while (fgets(line, sizeof(line), f)) {
        const char *p = line;
        if (!gm_word(&p, out, out_sz)) {
            continue;
        }
        if (*in_block) {
            if (strcmp(out, ")") != 0) {
                return true;
            }
            *in_block = false;
        } else if (strcmp(out, verb) == 0 && gm_word(&p, out, out_sz)) {
            if (strcmp(out, "(") != 0) {
                return true;
            }
            *in_block = true;
        }
    }
    return false;
}

static FILE *gm_open_gomod(const char *dir) {
    char file[GM_PATH_BUF];
    int n = snprintf(file, sizeof(file), "%s/go.mod", dir);
    return n > 0 && n < (int)sizeof(file) ? cbm_fopen(file, "rb") : NULL;
}

/* The module path the go.mod in `dir` declares. */
static bool gm_read_module_path(const char *dir, char *out, size_t out_sz) {
    FILE *f = gm_open_gomod(dir);
    if (!f) {
        return false;
    }
    bool in_block = false;
    bool found = gm_next_arg(f, "module", &in_block, out, out_sz);
    (void)fclose(f);
    return found;
}

/* Add the modules the go.mod or go.work `f` of directory `dir` replaces. */
static bool gm_read_replaced(FILE *f, const char *dir, cbm_go_modules_t *replaced) {
    char path[CBM_SZ_1K];
    bool in_block = false;
    bool ok = true;
    while (ok && gm_next_arg(f, "replace", &in_block, path, sizeof(path))) {
        ok = gm_push(replaced, path, dir, NULL, NULL);
    }
    return ok;
}

static bool gm_load_replaced(const char *dir, cbm_go_modules_t *replaced) {
    FILE *f = gm_open_gomod(dir);
    bool ok = !f || gm_read_replaced(f, dir, replaced);
    if (f) {
        (void)fclose(f);
    }
    return ok;
}

/* Open the nearest go.work at or above `dir`, which is cut to its directory. */
static FILE *gm_open_workspace(char *dir) {
    for (;;) {
        char file[GM_PATH_BUF];
        int n = snprintf(file, sizeof(file), "%s/go.work", dir);
        if (n > 0 && n < (int)sizeof(file) && cbm_file_exists(file)) {
            return cbm_fopen(file, "rb");
        }
        char *slash = strrchr(dir, '/');
        if (!slash) {
            return NULL;
        }
        *slash = '\0';
    }
}

/* Whether directory `dir` is `above` or lies below it. */
static bool gm_dir_in(const char *dir, const char *above) {
    return !above[0] || cbm_go_import_in_module(dir, above); /* "" is the file system root */
}

/* Read the go.work `f` of directory `dir`. */
static bool gm_read_workspace(FILE *f, const char *dir, cbm_go_workspace_t *out) {
    out->dir = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, dir);
    bool ok = out->dir && gm_read_replaced(f, dir, &out->replaced);
    rewind(f);
    bool in_block = false;
    char use[GM_PATH_BUF];
    while (ok && gm_next_arg(f, "use", &in_block, use, sizeof(use))) {
        char mod_dir[GM_PATH_BUF];
        char path[CBM_SZ_1K];
        if (gm_join(dir, use, mod_dir, sizeof(mod_dir)) &&
            gm_read_module_path(mod_dir, path, sizeof(path))) {
            ok = gm_push(&out->used, path, mod_dir, NULL, NULL) &&
                 gm_load_replaced(mod_dir, &out->replaced);
        } else {
            out->unread_use = true;
        }
    }
    return ok;
}

/* Add the go.work in force at `module_dir`, once per go.work. */
static bool gm_load_workspace(const char *module_dir, cbm_go_importer_t *out) {
    char dir[GM_PATH_BUF];
    snprintf(dir, sizeof(dir), "%s", module_dir);
    FILE *f = gm_open_workspace(dir);
    if (!f) {
        return true;
    }
    bool ok = true;
    bool known = false;
    for (int i = 0; i < out->workspace_count && !known; i++) {
        known = strcmp(out->workspaces[i].dir, dir) == 0;
    }
    if (!known) {
        cbm_go_workspace_t *grown =
            cbm_realloc(CBM_MEM_CLASS_OTHER, out->workspaces,
                        ((size_t)out->workspace_count + 1U) * sizeof(*out->workspaces));
        ok = grown != NULL;
        if (ok) {
            out->workspaces = grown;
            grown[out->workspace_count] = (cbm_go_workspace_t){0};
            ok = gm_read_workspace(f, dir, &grown[out->workspace_count++]);
        }
    }
    (void)fclose(f);
    return ok;
}

bool cbm_go_importer_load(const char *project, const cbm_go_modules_t *declared,
                          cbm_go_importer_t *out) {
    bool ok = true;
    for (int i = 0; ok && i < declared->count; i++) {
        if (strcmp(declared->items[i].project, project) == 0) {
            ok = gm_load_replaced(declared->items[i].dir, &out->replaced) &&
                 gm_load_workspace(declared->items[i].dir, out);
        }
    }
    return ok;
}

void cbm_go_importer_free(cbm_go_importer_t *importer) {
    for (int i = 0; i < importer->workspace_count; i++) {
        cbm_free(CBM_MEM_CLASS_OTHER, importer->workspaces[i].dir);
        cbm_go_modules_free(&importer->workspaces[i].used);
        cbm_go_modules_free(&importer->workspaces[i].replaced);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, importer->workspaces);
    cbm_go_modules_free(&importer->replaced);
    cbm_go_modules_free(&importer->required);
    *importer = (cbm_go_importer_t){0};
}

bool cbm_go_workspace_has(const cbm_go_workspace_t *workspace, const cbm_go_module_t *mod) {
    for (int i = 0; workspace && i < workspace->used.count; i++) {
        if (strcmp(workspace->used.items[i].path, mod->path) == 0 &&
            strcmp(workspace->used.items[i].dir, mod->dir) == 0) {
            return true;
        }
    }
    return false;
}

const cbm_go_workspace_t *cbm_go_workspace_of(const cbm_go_importer_t *importer,
                                              const cbm_go_module_t *from) {
    const cbm_go_workspace_t *nearest = NULL;
    for (int i = 0; i < importer->workspace_count; i++) {
        const cbm_go_workspace_t *w = &importer->workspaces[i];
        if (gm_dir_in(from->dir, w->dir) && (!nearest || strlen(w->dir) > strlen(nearest->dir))) {
            nearest = w;
        }
    }
    return cbm_go_workspace_has(nearest, from) ? nearest : NULL;
}

/* ── Resolution ──────────────────────────────────────────────────── */

/* The longer of `best` and the longest module path of `mods` (of `project`
 * only, when given) that owns `import`. */
static const char *gm_longest(const char *best, const cbm_go_modules_t *mods, const char *project,
                              const char *import) {
    for (int i = 0; i < mods->count; i++) {
        const cbm_go_module_t *m = &mods->items[i];
        if ((!project || strcmp(m->project, project) == 0) &&
            cbm_go_import_in_module(import, m->path) && (!best || strlen(m->path) > strlen(best))) {
            best = m->path;
        }
    }
    return best;
}

/* Whether the build of module `from` may take module `path` from elsewhere than
 * the one project that declares it. A replace directive counts in the go.mod of
 * the main module; in a workspace every module of it is one. */
static bool gm_may_be_elsewhere(const char *path, const cbm_go_module_t *from,
                                const cbm_go_importer_t *importer,
                                const cbm_go_workspace_t *workspace) {
    if (!memchr(path, '.', strcspn(path, "/")) || (workspace && workspace->unread_use)) {
        return true;
    }
    const cbm_go_modules_t *replaced = workspace ? &workspace->replaced : &importer->replaced;
    for (int i = 0; i < replaced->count; i++) {
        const cbm_go_module_t *r = &replaced->items[i];
        if (strcmp(r->path, path) == 0 && (workspace || strcmp(r->dir, from->dir) == 0)) {
            return true;
        }
    }
    return false;
}

cbm_go_import_result_t cbm_go_import_resolve(const char *import, const cbm_go_module_t *from,
                                             const cbm_go_modules_t *declared,
                                             const cbm_go_importer_t *importer,
                                             const cbm_go_module_t **hit,
                                             const cbm_go_module_t **other) {
    *hit = NULL;
    *other = NULL;
    const cbm_go_workspace_t *workspace = cbm_go_workspace_of(importer, from);
    const char *path = gm_longest(NULL, workspace ? &workspace->used : declared, NULL, import);
    path = gm_longest(path, declared, from->project, import);
    path = gm_longest(path, &importer->required, NULL, import);
    path = path ? path : gm_longest(NULL, declared, NULL, import);
    if (!path) {
        return CBM_GO_IMPORT_NONE;
    }

    int uses = 0;
    for (int i = 0; workspace && i < workspace->used.count; i++) {
        uses += strcmp(workspace->used.items[i].path, path) == 0;
    }
    if (uses == 0 && gm_may_be_elsewhere(path, from, importer, workspace)) {
        return CBM_GO_IMPORT_NONE;
    }
    for (int i = 0; i < declared->count; i++) {
        const cbm_go_module_t *m = &declared->items[i];
        if (strcmp(m->path, path) != 0) {
            continue;
        }
        if (strcmp(m->project, from->project) == 0) {
            *hit = NULL;
            *other = NULL;
            return CBM_GO_IMPORT_NONE; /* the importing project's own module */
        }
        if (uses > 0 && !cbm_go_workspace_has(workspace, m)) {
            continue;
        }
        if (!*hit) {
            *hit = m;
        } else if (!*other && strcmp(m->project, (*hit)->project) != 0) {
            *other = m;
        }
    }
    if (!*hit) {
        return CBM_GO_IMPORT_NONE;
    }
    return *other || uses > SKIP_ONE ? CBM_GO_IMPORT_AMBIGUOUS : CBM_GO_IMPORT_MATCH;
}
