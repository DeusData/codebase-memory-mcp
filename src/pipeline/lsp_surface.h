/*
 * lsp_surface.h — per-file LSP-surface codec (closure-repair incremental).
 *
 * A file's SURFACE is everything another file's resolution can consume from
 * it: the CBMLSPDefs pass_lsp_cross registers into the cross registries,
 * plus the registry-only symbols (labels the name registry serves that
 * pxc_map_label drops — Field, today). Serialized to canonical JSON, hashed,
 * and persisted per file (store: lsp_surface rows) at publication, so an
 * incremental run can (a) detect that an edit left a file's surface
 * unchanged — a body edit — and skip recomputing its dependents, and
 * (b) rehydrate the cross registries for files it does not re-parse.
 *
 * The JSON is a versioned object {"v":2,"lang":N,"lsp":[...],"reg":[...],"py":...}.
 * Python rows carry content-only namespace facts, including ordered binding
 * events and unknown effects; other languages carry an explicit null.
 * Field order and array order are fixed by the writer, so byte equality of the
 * serialization is surface equality; the sha256 of these bytes is the
 * stored surface_sha. A def's declared-type identities ("ty", type_scope.h)
 * are stored in the row but are not part of the hashed bytes nor of the
 * Python comparison: they are not file content (see
 * cbm_lsp_surface_identity_decline). A C++ file's opened namespaces ("cns") and
 * include digest ("inc") are stored unhashed too: they matter only to the files
 * that include it. Rows written by a different codec
 * version fail the "v" check on load and route the run to a full rebuild.
 */
#ifndef CBM_PIPELINE_LSP_SURFACE_H
#define CBM_PIPELINE_LSP_SURFACE_H

#include "pipeline/pass_lsp_cross.h"
#include "store/store.h"
#include "foundation/arena.h"

/* Build one store row per file that produced surface content. `def_starts`
 * is the (file_count + 1)-entry prefix array from cbm_pxc_collect_all_defs:
 * all_defs[def_starts[i] .. def_starts[i+1]) are file i's defs. Rows carry
 * heap strings; release with cbm_store_free_lsp_surfaces. Files with an
 * empty surface still get a row (empty arrays hash too — "no defs" must be
 * distinguishable from "no data"). Returns 0, or -1 on allocation failure
 * or invalid/incomplete Python namespace metadata. */
int cbm_lsp_surface_build_rows(const cbm_pipeline_ctx_t *ctx, const char *project,
                               CBMFileResult **cache, const cbm_file_info_t *files, int file_count,
                               const CBMLSPDef *all_defs, const int *def_starts,
                               cbm_lsp_surface_row_t **out_rows, int *out_count);

/* Decode one row's defs_json back into the CBMLSPDef array pass_lsp_cross
 * registration consumes. Strings are arena-allocated. Returns the def count,
 * 0 for an empty surface, or -1 when the JSON is missing, malformed, or a
 * different codec version — callers route that to a full rebuild. */
int cbm_lsp_surface_defs_from_json(CBMArena *arena, const char *defs_json, CBMLSPDef **out_defs);

/* A restored Python namespace retains its raw module identity and source path.
 * Facts and origin strings live in the caller arena; no JSON storage is borrowed. */
typedef struct {
    const char *module_qn;
    const char *rel_path;
    CBMPyNamespaceFacts facts;
} cbm_lsp_python_namespace_t;

/* Returns 1 for a complete Python payload, 0 for a valid non-Python row, or
 * -1 for invalid/incomplete metadata or allocation failure. Output is empty
 * unless a complete Python payload was copied successfully. */
int cbm_lsp_surface_python_namespace_from_json(CBMArena *arena, const char *json,
                                               cbm_lsp_python_namespace_t *out);

/* A stored file's scope facts (the "is" key, see lsp_surface.c). Events keep
 * their kind and flags; pos is the stored rank (source order, equal positions
 * equal); a DEF's index is into defs (name, qualified_name), an INCLUDE's
 * into modules (module paths). QREF events are not stored. */
typedef struct {
    CBMScopeEvent *events;
    int event_count;
    CBMDefinition *defs;
    int def_count;
    const char **modules;
    int module_count;
} cbm_lsp_scope_facts_t;

/* Returns 1 with the row's facts copied into `arena`, 0 for a row without
 * "is" (a language without a scope row, or a row an older binary wrote), -1
 * for a malformed row or another "is" version. */
int cbm_lsp_surface_scope_from_json(CBMArena *arena, const char *json, cbm_lsp_scope_facts_t *out);

/* The C++ namespaces a stored row's file opens (its "cns" key,
 * CBMFileResult.cpp_namespaces), pointing into the row and ended by a '"', or
 * NULL. Reads the row's head only, never the whole JSON. */
const char *cbm_lsp_surface_cpp_namespaces(const char *defs_json);

/* Conservative namespace admission for incremental planning. Both rows must
 * have a current, valid fact envelope before any equality shortcut is used.
 * Returns -1 for invalid/incomplete metadata, 0 when both rows are non-Python
 * or their complete Python surfaces are identical, and 1 for a Python surface
 * change or a language transition involving Python. A NULL new_json denotes
 * deletion: valid Python metadata returns 1, valid non-Python metadata 0.
 * NULL old_json is invalid. The full Python surface comparison deliberately
 * includes definition properties until a narrower dependency closure is proven.
 */
int cbm_lsp_surface_python_change(const char *old_json, const char *new_json);

/* Whether two surface rows' values under `key` differ: "vb", the VB.NET
 * declared-type payload (Field and Property return types, <Extension()>
 * receiver types — review #3402), "grpc", the gRPC services Go code is
 * generated for or serves, "pkg", the package a .proto or Groovy file
 * declares, or "shared", the JS/TS object members no lookup by name finds (cbm.h
 * CBM_PROP_SHARED_MEMBER). Returns 1 when they differ or exactly one row carries the key,
 * 0 when both are absent or equal, -1 when either row is unreadable. */
int cbm_lsp_surface_key_changed(const char *old_json, const char *new_json, const char *key);

/* Whether two rows of one JS/TS file declare the same, though their hashes
 * differ: the closure plan reads a changed file alone, where the types that come
 * from other files have no resolved name, so after an edit of a body or a comment
 * its row is not the stored one. False for every other language, and when a row
 * cannot be read. */
bool cbm_lsp_surface_same_declarations(const char *old_json, const char *new_json);

/* Why a repair cannot follow a change of a Go interface, or NULL when it can. A
 * call of a method an interface has from one it embeds ends at the declaration
 * there; its file need not have an edge to the file that changed. So a repair
 * would miss such a call when the interface embeds other types now, and when a
 * method goes that an interface has from a second embedded one too: until then the
 * call had two declarations, and now it has one. An interface that nothing embeds
 * keeps the repair, as every call of its own methods is an edge to its file.
 * `stored` are the previous generation's rows. */
const char *cbm_lsp_surface_go_interface_decline(const char *old_json, const char *new_json,
                                                 const cbm_lsp_surface_row_t *stored,
                                                 int stored_count);

/* Why a repair cannot follow a change of a PHP type's properties, or NULL when it can. A
 * call follows property types from type to type (`$b->solo->conn->ask()`), and its file
 * need not have an edge to a file in the middle of that way. So a repair would miss such
 * a call when a type other types can read a property of gets another property type, or
 * goes, whether or not something inherits from it. (A changed base or trait rebuilds as
 * it is: the file's doc-link scope lists them.) `old_json[i]` and `new_json[i]` are the
 * rows of one changed file, `new_json[i]` NULL when it is deleted. */
const char *cbm_lsp_surface_php_property_decline(const char *const *old_json,
                                                 const char *const *new_json, int count);

/* Why a repair cannot follow a change of what a Ruby class, module or method says to
 * the lookup of a member, or NULL when it can. A word calls the first method in the
 * order of its class's ancestors (ruby_lsp.c), and it has no edge to a class it only
 * passes: a repair would miss the files for which an `attr_reader`, an `include`, a
 * superclass or a prepended method in between comes or goes. Rows as above. */
const char *cbm_lsp_surface_ruby_members_decline(const char *const *old_json,
                                                 const char *const *new_json, int count);

/* Why a repair cannot follow a change of a Go struct's fields that hold an HTTP
 * handler, or NULL when it can. A gorilla/mux route in any file is given the one
 * handler field of its name (go_handler_field), and its file need not have an
 * edge to the struct's. So the answer changes elsewhere when a field becomes a
 * handler's by its type, and when one of several of a name goes. A project that
 * does not import gorilla/mux keeps the repair. */
const char *cbm_lsp_surface_go_handler_field_decline(const char *old_json, const char *new_json,
                                                     const cbm_lsp_surface_row_t *stored,
                                                     int stored_count);

/* Whether a closure repair keeps every stored declared-type identity valid.
 * An identity depends on the writing file's own content, which the surface
 * hash covers, and on which project definitions are types of the label its
 * language row allows; a repair cannot recompute the second for files it does
 * not re-extract, so the planner declines when it changes:
 *   - "declared_types_changed": a changed file now has a type definition (a
 *     QN of a type label of its language's row) it did not have;
 *   - "identity_target_changed": a type definition some stored identity names
 *     left a changed or deleted file, or its definition changed (an alias
 *     that became a defined type, another label, other fields or embedded
 *     types): the files resolving through that identity are not the type's
 *     dependents in the graph.
 * old_rows/new_rows: the stored and the fresh row of each changed file whose
 * surface changed (new NULL for a deleted file); stored: the whole previous
 * generation. Returns NULL when the repair keeps them, else the reason. *work
 * (may be NULL) counts the defs and identity entries examined. */
const char *cbm_lsp_surface_identity_decline(const char *const *old_rows,
                                             const char *const *new_rows, int changed_count,
                                             const cbm_lsp_surface_row_t *stored, int stored_count,
                                             uint64_t *work);

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
/* Bracket each file callback, including skipped/error rows. Install only with
 * no surface build running; clear after the observed build returns. */
typedef void (*cbm_lsp_surface_row_observer_fn)(int index, bool entering, void *ctx);
void cbm_lsp_surface_test_set_row_observer(cbm_lsp_surface_row_observer_fn observer, void *ctx);
#endif

#endif /* CBM_PIPELINE_LSP_SURFACE_H */
