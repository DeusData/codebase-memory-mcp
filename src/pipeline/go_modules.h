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
    char *path;    /* the module path */
    char *dir;     /* absolute directory of the go.mod naming it; NULL for a requirement */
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

/* A go.work and the modules it uses. */
typedef struct {
    char *dir;                 /* absolute directory of the go.work */
    cbm_go_modules_t used;     /* the modules it uses */
    bool unread_use;           /* it uses a directory without a readable go.mod */
    cbm_go_modules_t replaced; /* modules it or a go.mod of its modules replaces */
} cbm_go_workspace_t;

/* What the importing project's own files say about the modules it uses. */
typedef struct {
    cbm_go_workspace_t *workspaces; /* each go.work in force for a module of the project */
    int workspace_count;
    cbm_go_modules_t replaced; /* modules a go.mod of the project replaces */
    cbm_go_modules_t required; /* modules a go.mod requires; filled by the caller */
} cbm_go_importer_t;

/* Read, for every module `project` declares, the replace directives of its
 * go.mod and the go.work in force there (the nearest one at or above the
 * module, as GOWORK=auto finds it). False when memory ran out. */
bool cbm_go_importer_load(const char *project, const cbm_go_modules_t *declared,
                          cbm_go_importer_t *out);

void cbm_go_importer_free(cbm_go_importer_t *importer);

/* False for a path the go command leaves out of its packages: below a vendor
 * or testdata directory, or with a name that starts with "." or "_". */
bool cbm_go_path_is_built(const char *rel_path);

/* `module` is `import` itself or a prefix of it that ends at a path segment. */
bool cbm_go_import_in_module(const char *import, const char *module);

/* The declared module of `project` that `rel_path` lies in (the nearest go.mod
 * at or above the file), or NULL. */
const cbm_go_module_t *cbm_go_modules_owner(const cbm_go_modules_t *mods, const char *project,
                                            const char *rel_path);

/* The go.work in force for module `from` of the importing project, or NULL
 * when there is none or it does not use that module. */
const cbm_go_workspace_t *cbm_go_workspace_of(const cbm_go_importer_t *importer,
                                              const cbm_go_module_t *from);

/* Whether `workspace` (NULL: none) uses the declared module `mod`. */
bool cbm_go_workspace_has(const cbm_go_workspace_t *workspace, const cbm_go_module_t *mod);

typedef enum {
    CBM_GO_IMPORT_NONE = 0,  /* no other indexed project declares the module */
    CBM_GO_IMPORT_MATCH,     /* exactly one does: *hit */
    CBM_GO_IMPORT_AMBIGUOUS, /* several do: *hit and *other (NULL when go.work lists it twice) */
} cbm_go_import_result_t;

/* Resolve `import`, written in a file of module `from`, to the project that
 * declares its module. The longest known module path wins, known being the
 * declared modules plus the requirements, so an import of a longer module
 * nobody indexed is not given to a shorter one.
 *
 * When the go.work in force uses `from` and the module, it says which copy is
 * meant. Any other module has to be declared by exactly one project, and is not
 * resolved when a replace directive or a go.work member nobody could read may
 * point elsewhere, nor when its path has no dot in the first element: the go
 * command keeps those for the standard library and local modules. */
cbm_go_import_result_t cbm_go_import_resolve(const char *import, const cbm_go_module_t *from,
                                             const cbm_go_modules_t *declared,
                                             const cbm_go_importer_t *importer,
                                             const cbm_go_module_t **hit,
                                             const cbm_go_module_t **other);

#endif /* CBM_PIPELINE_GO_MODULES_H */
