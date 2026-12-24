/*
 * go_modules.h — Which indexed project a Go import path belongs to (#969).
 *
 * Pure resolution over the modules the indexed projects declare: no store, no
 * graph. The cross-repo pass fills the tables and writes the edges.
 */
#ifndef CBM_PIPELINE_GO_MODULES_H
#define CBM_PIPELINE_GO_MODULES_H

#include <stdbool.h>

/* One Go module. Strings are heap-owned by the table. */
typedef struct {
    char *path;    /* the module path its go.mod declares */
    char *dir;     /* absolute module directory; NULL for a go.mod requirement */
    char *project; /* the indexed project holding it; NULL for a go.work or go.mod row */
    char *rel_dir; /* module directory inside the project, "" for its root; NULL as above */
} cbm_go_module_t;

typedef struct {
    cbm_go_module_t *items;
    int count;
    int cap;
} cbm_go_modules_t;

void cbm_go_modules_free(cbm_go_modules_t *mods);

/* Add the module `path` declared by `gomod_rel` ("lib/go.mod") of `project`,
 * whose root directory is `root`. False when memory ran out. */
bool cbm_go_modules_add_declared(cbm_go_modules_t *mods, const char *path, const char *project,
                                 const char *root, const char *gomod_rel);

/* Add a module path a go.mod requires. False when memory ran out. */
bool cbm_go_modules_add_required(cbm_go_modules_t *mods, const char *path);

/* False for a path the go command leaves out of its packages: below a vendor
 * or testdata directory, or one whose name starts with "." or "_". */
bool cbm_go_path_is_built(const char *rel_path);

/* `module` is `import` itself or a prefix of it that ends at a path segment. */
bool cbm_go_import_in_module(const char *import, const char *module);

/* The declared module of `project` that `rel_path` lies in (the nearest go.mod
 * at or above the file), or NULL. */
const cbm_go_module_t *cbm_go_modules_owner(const cbm_go_modules_t *mods, const char *project,
                                            const char *rel_path);

/* The modules the go.work in force at `root` uses: the nearest go.work at or
 * above it, as GOWORK=auto finds it. `used` stays empty without one, and for
 * one that uses no module outside `root`: it splits up a single repository and
 * says nothing about the others it imports. False when memory ran out. */
bool cbm_go_workspace_load(const char *root, cbm_go_modules_t *used);

/* Whether the go.work rows `used` contain the declared module `mod`. */
bool cbm_go_workspace_has(const cbm_go_modules_t *used, const cbm_go_module_t *mod);

typedef enum {
    CBM_GO_IMPORT_NONE = 0,  /* no other indexed project declares the module */
    CBM_GO_IMPORT_MATCH,     /* exactly one does: *hit */
    CBM_GO_IMPORT_AMBIGUOUS, /* several do: *hit and *other (NULL when go.work lists it twice) */
} cbm_go_import_result_t;

/* Resolve `import`, written in a file of module `from`, to the project that
 * declares its module. The longest known module path wins, known being the
 * declared modules plus `required` (the importing project's go.mod
 * requirements), so an import of a longer module nobody indexed is not given
 * to a shorter one. When `from` is in the go.work `used`, only the modules of
 * that workspace count. */
cbm_go_import_result_t cbm_go_import_resolve(const char *import, const cbm_go_module_t *from,
                                             const cbm_go_modules_t *declared,
                                             const cbm_go_modules_t *used,
                                             const cbm_go_modules_t *required,
                                             const cbm_go_module_t **hit,
                                             const cbm_go_module_t **other);

#endif /* CBM_PIPELINE_GO_MODULES_H */
