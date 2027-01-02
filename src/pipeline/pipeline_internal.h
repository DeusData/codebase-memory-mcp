#include "foundation/constants.h"
/*
 * pipeline_internal.h — Internal pipeline state shared between pass files.
 *
 * NOT a public header. Only included by pipeline.c and pass_*.c files.
 * Exposes the pipeline context struct for direct field access by passes.
 */
#ifndef CBM_PIPELINE_INTERNAL_H
#define CBM_PIPELINE_INTERNAL_H

#include "pipeline/pipeline.h"
#include "pipeline/path_alias.h"
#include "graph_buffer/graph_buffer.h"
#include "store/store.h"
#include "discover/discover.h"
#include "discover/discover_policy_internal.h" /* the safety core */
#include "discover/userconfig.h"
#include "discover/test_conventions.h"
#include "git/git_context.h"
#include "foundation/hash_table.h"
#include "spawn_patterns.h"
#include "service_patterns.h" /* cbm_svc_kind_t */
#include "cbm.h"
#include "lsp/php_lsp.h"
#include "lsp/go_lsp.h" /* CBMLSPDef for cbm_parallel_resolve cross-LSP inputs */
#include <stdatomic.h>
#include <string.h>

typedef struct cbm_pipeline_frozen cbm_pipeline_frozen_t;

typedef enum {
    CBM_PIPELINE_FROZEN_OK = 0,
    CBM_PIPELINE_FROZEN_INVALID,
    CBM_PIPELINE_FROZEN_CONFIG,
    CBM_PIPELINE_FROZEN_UNSUPPORTED,
    CBM_PIPELINE_FROZEN_BUSY,
    CBM_PIPELINE_FROZEN_DEST_EXISTS,
    CBM_PIPELINE_FROZEN_INPUT_CHANGED,
    CBM_PIPELINE_FROZEN_CANCELLED,
    CBM_PIPELINE_FROZEN_LIMIT,
    CBM_PIPELINE_FROZEN_OOM,
    CBM_PIPELINE_FROZEN_IO,
    CBM_PIPELINE_FROZEN_PIPELINE_ERROR
} cbm_pipeline_frozen_status_t;

/* One file of a classified pinned ledger: a path relative to source_root
 * ('/'-separated; no empty, "." or ".." segment) and the language the ledger
 * gave it. CBM_LANG_COUNT: the file has no supported language and is not
 * indexed, as discovery does not index it. */
typedef struct {
    const char *rel_path;
    CBMLanguage language;
} cbm_pipeline_frozen_file_t;

typedef struct {
    /* Explicit native absolute paths. Source root and destination parent are
     * private, caller-owned directories for the entire owner lifetime.
     * DB is outside source_root and must not exist (including sidecars).
     */
    const char *source_root;
    const char *candidate_db_path;
    const char *project; /* exact accepted project label; never silently renamed */

    cbm_userconfig_source_state_t config_state; /* ABSENT or PRESENT */
    const void *config_bytes;
    size_t config_len; /* PRESENT: strict JSON object, 1..65536 bytes */

    /* Display/semantic-input data, NOT authenticated facts. All nine string
     * members are required non-NULL and copied. head_sha is pinned H and
     * base_sha is actual pinned merge-base M, each full 40/64 hex characters.
     * Their lengths must match; copied OIDs normalize to lowercase.
     * No resolver is invoked and no path in this context is traversed.
     */
    const cbm_git_context_t *pinned_git;

    /* Existing discovery policy value, copied. Existing disabled/finite-limit
     * semantics remain; this is not a new whole-process memory/time budget.
     */
    cbm_index_resource_policy_t resource_policy;

    /* Optional external cancellation flag. Borrowed until owner free, including
     * after build returns; caller initializes it and keeps it alive. Observed
     * cancellation is latched internally even if caller later clears the flag.
     * Sampled at owner/orchestration/manifest checkpoints. Nested existing
     * consumers may see only the internal latch until the next such sample.
     */
    atomic_int *cancelled;

    /* Optional: the files to index, from a classified pinned ledger (see
     * test_impact_classify.h). With a list the build walks no directory: it
     * indexes exactly these files under these languages, and the pre-commit
     * reconciliation re-hashes exactly them, so a file added to source_root
     * after the ledger was made is never indexed and a listed file that is not
     * there is INPUT_CHANGED. NULL with 0 discovers source_root. Copied. */
    const cbm_pipeline_frozen_file_t *files;
    size_t file_count;

    /* Optional: an earlier candidate of the SAME project label (the team
     * artifact's graph, imported). The build copies it into its stage and routes
     * through the incremental closure repair; every doubt there declines to the
     * full build, so the candidate is the full build's graph either way.
     * Absolute, a regular SQLite file outside source_root; never modified.
     * NULL builds from scratch. Copied. */
    const char *base_db_path;
} cbm_pipeline_frozen_inputs_t;

/* Which route built the candidate. A base whose repair declined is FULL. */
typedef enum {
    CBM_PIPELINE_FROZEN_ROUTE_FULL = 0,
    CBM_PIPELINE_FROZEN_ROUTE_INCREMENTAL = 1,
} cbm_pipeline_frozen_route_t;

/* Clear *out first. Deep-copy/validate all input; no Git/config filesystem
 * reads, no pipeline/global changes, no directory/DB creation. Caller input
 * buffers may be destroyed after return. NULL result on any failure.
 */
cbm_pipeline_frozen_status_t cbm_pipeline_frozen_create(const cbm_pipeline_frozen_inputs_t *inputs,
                                                        cbm_pipeline_frozen_t **out);

/* Synchronous, single-use after successful start. Internally try-acquires the
 * existing global pipeline lock; BUSY leaves the owner READY and may retry.
 * Fixed FULL / one worker / no Git history / no artifact export; no existing DB
 * backup, incremental route or mode promotion. Final reconciliation compares
 * the retained baseline with freshly read tree inputs using the OWNED config
 * and Git context. OK means a sealed private candidate exists, not admission.
 * No call is allowed to overlap build except cancel. Ordinary setters/run are
 * never exposed on this owner's pipeline. See text for downstream limits.
 */
cbm_pipeline_frozen_status_t cbm_pipeline_frozen_build(cbm_pipeline_frozen_t *owner);

/* Inside a frozen build: whether the owner was given a file list, and that
 * list as discovery records (absolute path under the source root, the listed
 * language, the size on disk), sorted by relative path, files without a
 * language left out. A listed file that is not a regular file records
 * INPUT_CHANGED and returns CBM_NOT_FOUND. Free with cbm_discover_free. */
bool cbm_pipeline_frozen_has_file_list(const cbm_pipeline_t *p);
int cbm_pipeline_frozen_listed_files(cbm_pipeline_t *p, cbm_file_info_t **out, int *count);

/* Thread-safe while owner is alive; sets the internal atomic immediately.
 * No concurrent free. This does not await a sample of the external flag. */
void cbm_pipeline_frozen_cancel(cbm_pipeline_frozen_t *owner);

/* Borrowed immutable diagnostic source, only before/after (not during) build.
 * Valid until owner free. Use existing const getters for file errors, ignored
 * paths, exclusions, counts and resource violations. Never cast away const or
 * pass this to a mutating ordinary-pipeline API. No completeness getter exists.
 */
const cbm_pipeline_t *cbm_pipeline_frozen_diagnostics(const cbm_pipeline_frozen_t *owner);
/* FULL until a build produced a candidate; then the route that built it. */
cbm_pipeline_frozen_route_t cbm_pipeline_frozen_route(const cbm_pipeline_frozen_t *owner);

/* Monotone negative observations; zero is NOT a completeness certificate.
 * PARSE_GAP alone does not refuse the candidate: a file that parsed only
 * partially stays in the graph with its unparsed ranges recorded, and the
 * selection treats a change to it as a parse gap (the file is seeded whole and
 * its language's lane runs whole). Every other bit refuses publication. */
enum {
    CBM_PIPELINE_FROZEN_FILE_DIAGNOSTIC = 1,
    CBM_PIPELINE_FROZEN_DIAGNOSTIC_INCOMPLETE = 2,
    CBM_PIPELINE_FROZEN_DIAGNOSTIC_OOM = 4,
    CBM_PIPELINE_FROZEN_PARSE_GAP = 8,
    /* A file indexed without configured test roles (degraded per file). */
    CBM_PIPELINE_FROZEN_TEST_DECLARATION_GAP = 16
};

/* Clears supplied output first. Returns false for NULL owner/output or while
 * BUILDING; otherwise copies the mask. No overlap with build is permitted.
 * Evidence survives failed/invalid retries until owner free; no reset API.
 */
bool cbm_pipeline_frozen_negative_evidence(const cbm_pipeline_frozen_t *owner, unsigned *out_flags);

/* Borrowed copied path only after build returned OK; otherwise NULL. */
const char *cbm_pipeline_frozen_candidate_path(const cbm_pipeline_frozen_t *owner);

/* NULL-safe; never concurrent with build/cancel. Does not delete the caller's
 * source tree, candidate DB or destination directory. Build cleans its own
 * temporary stages; caller owns final namespace cleanup and later publication.
 */
void cbm_pipeline_frozen_free(cbm_pipeline_frozen_t *owner);

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
/* One-shot failures at the frozen recorder's allocation boundaries only. */
typedef enum {
    CBM_PIPELINE_FROZEN_DIAG_FAULT_NONE = 0,
    CBM_PIPELINE_FROZEN_DIAG_FAULT_GROW = 1,
    CBM_PIPELINE_FROZEN_DIAG_FAULT_PATH = 2,
    CBM_PIPELINE_FROZEN_DIAG_FAULT_REASON = 3,
    CBM_PIPELINE_FROZEN_DIAG_FAULT_PHASE = 4
} cbm_pipeline_frozen_diag_fault_t;

/* READY-only. Invalid input leaves the prior setting unchanged; NONE clears.
 * A fault is consumed only at its matching allocation, not by other records
 * or allocations. This simulates NULL, not physical allocator exhaustion.
 */
cbm_pipeline_frozen_status_t cbm_pipeline_frozen_set_diagnostic_fault_for_tests(
    cbm_pipeline_frozen_t *owner, cbm_pipeline_frozen_diag_fault_t fault);

/* Actual dispatch observations, emitted only when the corresponding frozen
 * orchestration branch is reached. worker_count includes the calling thread
 * for a serial dispatch (1); it is 0 for HISTORY_SKIPPED. It says nothing about
 * nested pass threads or successful completion of the dispatched work.
 */
typedef enum {
    CBM_PIPELINE_FROZEN_ROUTE_EXTRACTION_WORKERS = 0,
    CBM_PIPELINE_FROZEN_ROUTE_MANIFEST_WORKERS,
    CBM_PIPELINE_FROZEN_ROUTE_HISTORY_SKIPPED
} cbm_pipeline_frozen_route_kind_t;

typedef struct {
    cbm_pipeline_frozen_route_kind_t kind;
    unsigned worker_count;
} cbm_pipeline_frozen_route_event_t;

typedef void (*cbm_pipeline_frozen_route_observer_t)(const cbm_pipeline_frozen_route_event_t *event,
                                                     void *context);

/* READY-only, instance-local, synchronous observer. NULL clears it/context.
 * The event is borrowed only during the callback; copy it to retain it.
 * Context remains borrowed until cleared or owner free. The callback only
 * records observations: no pipeline/store/scope reentry, mutation or freeing.
 * No callback-count/order promise; repeated reconciliation may emit repeated
 * manifest events. No globals and no effect on production routing or results.
 */
cbm_pipeline_frozen_status_t cbm_pipeline_frozen_set_route_observer_for_tests(
    cbm_pipeline_frozen_t *owner, cbm_pipeline_frozen_route_observer_t observer, void *context);

/* A READY-only adapter to existing per-instance publication/rename hooks.
 * No new fault allocator or phase/callback-count contract. These hooks may
 * mutate fixture inputs/cancel or simulate rename failure. The before-publish
 * hook may also invoke cbm_pipeline_add_file_error on its supplied pipeline.
 * They cannot run a pipeline, free owner, install config/options, or
 * publish/admit a witness.
 */
cbm_pipeline_frozen_status_t cbm_pipeline_frozen_set_publish_hooks_for_tests(
    cbm_pipeline_frozen_t *owner, void (*before_publish)(cbm_pipeline_t *, const char *, void *),
    int (*rename_stage)(const char *, const char *, void *), void *context);
#endif

/* Frozen-only orchestration/manifest bridge; NULL/ordinary p are no-ops. */
bool cbm_pipeline_is_frozen(const cbm_pipeline_t *p);
int cbm_pipeline_frozen_checkpoint(cbm_pipeline_t *p);
const cbm_git_context_t *cbm_pipeline_frozen_git(const cbm_pipeline_t *p);
const cbm_userconfig_t *cbm_pipeline_frozen_config(const cbm_pipeline_t *p);
void cbm_pipeline_frozen_manifest_dispatch(cbm_pipeline_t *p);
int cbm_pipeline_build_frozen_manifest(cbm_pipeline_t *p, const cbm_file_info_t *files,
                                       int file_count, char **excluded, int excluded_count,
                                       cbm_file_hash_t **out, int *out_count);
bool cbm_pipeline_frozen_manifests_equal(cbm_pipeline_t *p, const cbm_file_hash_t *left,
                                         int left_count, const cbm_file_hash_t *right,
                                         int right_count);

/* Freeze Swift declaration/extension ownership after all definitions are registered. */
void cbm_registry_build_swift_owners(cbm_registry_t *registry, const cbm_gbuf_t *graph,
                                     const char *repo_path, char **excluded_dirs,
                                     int excluded_count);

/* Memoize every VB/C# class's Inherits closure for the member-access
 * ownership walk, while the registry is still mutable (the resolve phase
 * shares it read-only across workers). No-op without VB definitions; the
 * walk falls back to a bounded live walk when this did not run. */
void cbm_registry_build_vb_base_closures(cbm_registry_t *registry, const cbm_gbuf_t *graph);

/* For the calls of ONE file, on this thread: the names its imports bind through
 * a path that starts inside the project. A qualified callee past the registry's
 * candidate cap may take one as its root (#2924). `names` is borrowed until
 * cbm_registry_project_names_end. */
void cbm_registry_project_names_begin(const char *const *names, int count);
void cbm_registry_project_names_end(void);

/* Internal explicit-language resolution; public raw/lineage APIs stay raw. */
cbm_resolution_t cbm_registry_resolve_lang(const cbm_registry_t *r, const char *callee_name,
                                           const char *module_qn, const char **import_map_keys,
                                           const char **import_map_vals, int import_map_count,
                                           CBMLanguage lang);
/* As cbm_registry_resolve_lang, for a base class, interface or trait name:
 * Field and Method nodes, which can never be one, do not compete for it. A
 * constructor is a Method named like its class and would otherwise shadow it
 * (#2874). The caller still checks that the answer is type-like. */
cbm_resolution_t cbm_registry_resolve_base(const cbm_registry_t *r, const char *base_name,
                                           const char *module_qn, const char **import_map_keys,
                                           const char **import_map_vals, int import_map_count,
                                           CBMLanguage lang);
/* As cbm_registry_resolve_lang, for a reference made by a definition (USAGE,
 * READS, WRITES): `caller_test` is that definition's test verdict
 * (cbm_pipeline_caller_is_test). Test or test-double code may use test code
 * as freely as real code, so for it no candidate takes the registry's test
 * penalty; a production reference keeps the full rule. */
cbm_resolution_t cbm_registry_resolve_ref(const cbm_registry_t *r, const char *ref_name,
                                          const char *module_qn, const char **import_map_keys,
                                          const char **import_map_vals, int import_map_count,
                                          CBMLanguage lang, bool caller_test);
/* A value named by its bare name or through an object (own_first below). */
static inline bool cbm_usage_own_first(const CBMUsage *usage) {
    return usage->kind == CBM_USAGE_VALUE && !usage->may_be_call_reference && !usage->of_other_type;
}
/* The registry step of BOTH reference resolvers (pass_usages.c,
 * pass_parallel.c). Java and Kotlin, with `own_first`: a member of the class
 * around the reference (cbm_registry_resolve_own_member; `scope_qn` is the
 * definition that makes the reference). Otherwise, and when the class has none,
 * cbm_registry_resolve_ref. `own_first` is wrong for a member of another type
 * (CBMUsage.of_other_type) and for a reference to a callable. `java_owner`
 * (CBMJavaOwner) says which class `this.x` and its like mean: no class outside
 * that one has the field, and a class that inherits nothing has only its own. */
cbm_resolution_t cbm_registry_resolve_ref_scoped(
    const cbm_registry_t *r, const cbm_gbuf_t *gb, const char *ref_name, bool own_first,
    uint8_t java_owner, const char *scope_qn, const char *module_qn, const char **import_map_keys,
    const char **import_map_vals, int import_map_count, CBMLanguage lang, bool caller_test);
/* Java and Kotlin: the member `name` (a callable one with `call`) of the class
 * around `scope_qn`, else of the bases that class names, else of the classes
 * outside it. Empty when they have none, when it is `scope_qn` itself, and for
 * a name only one definition has. */
cbm_resolution_t cbm_registry_resolve_own_member(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                                 const char *name, bool call, const char *scope_qn,
                                                 const char *module_qn,
                                                 const char **import_map_keys,
                                                 const char **import_map_vals, int import_map_count,
                                                 CBMLanguage lang);
/* Java and Kotlin: the type `name` nested in one of the classes around the class
 * `class_qn`, the innermost first, or NULL. It hides an imported type and any
 * other of that name (JLS 6.4.1). */
const char *cbm_registry_nested_type(const cbm_registry_t *r, const char *name,
                                     const char *class_qn, const char *module_qn);
/* The CALLS variant: as cbm_registry_resolve_lang, except that a bare C call
 * (no `.` / `->`) does not consider Field or Method nodes, which it can never
 * call, and that in a C# file a built-in type keyword root (`int.TryParse`)
 * names a type for the receiver chain check (#2121). */
cbm_resolution_t cbm_registry_resolve_call_lang(const cbm_registry_t *r, const char *callee_name,
                                                const char *module_qn, const char **import_map_keys,
                                                const char **import_map_vals, int import_map_count,
                                                CBMLanguage lang);
/* VB.NET receiver-typed member resolution (the vb_call_receivers side
 * array). Looks the
 * member up by its simple name and keeps the candidates whose ancestry
 * contains a segment equal to the receiver's declared type (compared without
 * case: VB.NET identifiers are case-insensitive). With matches, ranks them as
 * every multi-candidate pick (best_by_import_distance) and returns the
 * "vb_receiver_type" resolution; with none, returns EMPTY — the caller then
 * refuses a name-only guess instead of binding the member to whichever class
 * happens to share the method name. */
cbm_resolution_t cbm_registry_resolve_vb_receiver(const cbm_registry_t *r, const char *callee_name,
                                                  const char *receiver_type, const char *module_qn,
                                                  const char **import_map_vals,
                                                  int import_map_count, bool caller_test);
/* VB.NET member-access guards (TZ member-access-resolution): whether the
 * receiver of a member-access reference names an owner of the candidate —
 * directly (`RMHomeConst.ADD`), through Inherits (`DerivedConst.ADD`), or
 * through the caller's own class for a self receiver (`Me.Cache`;
 * `caller_class` is the caller's class from its enclosing QN). Used by both
 * reference resolvers (pass_usages.c / pass_parallel.c — MUST stay in
 * lockstep). */
bool cbm_vb_receiver_owns_candidate(const cbm_registry_t *r, const cbm_gbuf_t *gbuf,
                                    const char *receiver, const char *receiver_type,
                                    const char *candidate_qn, const char *caller_class);
/* VB.NET member-access value reference (TZ member-access-resolution A2):
 * pick the Field/Variable candidate the receiver's ownership closure owns
 * (strategy "vb_receiver_member"), empty when none — the caller keeps its
 * suppression behavior then. `receiver_type` (CBMVbMemberRef.receiver_type) states
 * the receiver's declared type; NULL keeps the receiver-text rules. */
cbm_resolution_t cbm_registry_resolve_vb_member_ref(const cbm_registry_t *r, const cbm_gbuf_t *gbuf,
                                                    const char *ref_name, const char *receiver,
                                                    const char *receiver_type,
                                                    const char *caller_class, const char *module_qn,
                                                    const char **import_map_vals,
                                                    int import_map_count, bool caller_test);
/* The caller's own class from its enclosing QN (see
 * cbm_vb_receiver_owns_candidate). Writes it into `out` (empty when none). */
void cbm_vb_caller_class(const char *enclosing_func_qn, char *out, size_t cap);
/* The member of the caller's own class a self-rooted VB.NET call (`Me.X()`,
 * `MyClass.X()`) names, or NULL. Shared by both call resolvers. */
const cbm_gbuf_node_t *cbm_vb_self_member(const cbm_gbuf_t *gb, const char *module_qn,
                                          const char *enclosing_func_qn, const char *callee_name);
/* The registry step of BOTH call resolvers once the LSP has not answered:
 * for VB6, the member of the caller's own class first (`scope_qn` names the
 * class); for Python, the def or class `callee_name` binds in the nearest def
 * enclosing `scope_qn` (cbm_registry_resolve_lexical, "lexical_scope");
 * otherwise, or when there is no such member or local,
 * cbm_registry_resolve_call_lang. `caller_test`: the calling definition's test
 * verdict, as for cbm_registry_resolve_ref. */
cbm_resolution_t cbm_registry_resolve_call_scoped(const cbm_registry_t *r, const char *callee_name,
                                                  const char *module_qn,
                                                  const char **import_map_keys,
                                                  const char **import_map_vals,
                                                  int import_map_count, CBMLanguage lang,
                                                  const char *scope_qn, bool caller_test);
/* Whether `chosen_qn` may answer a call whose callee names its class in its
 * receiver chain (CBMCall.python_iris_class_call): the file's imports reach
 * it, or the chain names its class, the receiver-chain check the registry's
 * name-only exits make. */
bool cbm_registry_named_class_admits(const cbm_registry_t *r, const char *callee_name,
                                     const char *chosen_qn, const char **import_map_vals,
                                     int import_map_count, CBMLanguage lang);
/* The VB6 call step of BOTH call resolvers: no answer for a callee a local or
 * parameter binds (CBMCall.callee_is_locally_bound); the caller's own class
 * member first, then cbm_registry_resolve_call_lang; and an answer whose
 * definition cannot take the call (CBM_PROP_VB6_MEMBER on its node in `gb`:
 * `Left$(s, 3)` is the String function, not a `Property Get Left()`) is none. */
cbm_resolution_t cbm_registry_resolve_vb6_call(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                               const CBMCall *call, const char *module_qn,
                                               const char **import_map_keys,
                                               const char **import_map_vals, int import_map_count,
                                               bool caller_test);
/* The OCaml step of BOTH call resolvers, before cbm_registry_resolve_call_scoped
 * (cbm_pipeline_resolve_bound_call): the nearest enclosing module's binding of a
 * bare callee written before the call (registry.c). `gb` holds the candidates'
 * lines; NULL binds nothing. */
cbm_resolution_t cbm_registry_resolve_ocaml_enclosing(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                                      const char *callee_name, const char *scope_qn,
                                                      const char *module_qn, int call_line);
/* JS/TS lexical ownership check for the plain CALLS fallback in both resolvers. */
bool cbm_js_binding_contradicts(const cbm_registry_t *r, CBMLanguage lang, const CBMCall *call,
                                const CBMFileResult *file, const cbm_gbuf_t *graph, const char *rel,
                                const cbm_resolution_t *res, const char **keys, const char **vals,
                                int count);
/* Whether the declared calling file (cbm_registry_caller_file_begin) imports `local` straight
 * from the file `target`, not through another one that passes it on. `local` is borrowed
 * until that file ends: the IMPORTS edges are looked through once for each name. */
bool cbm_js_imports_straight_from(const char *project, const char *local, const char *target);
/* Whether `res` found an object member by a name that does not say which object is meant
 * (CBM_PROP_SHARED_MEMBER). */
bool cbm_registry_shared_member_by_name(const cbm_registry_t *r, const cbm_gbuf_t *graph,
                                        const cbm_resolution_t *res);
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
/* Imports, IMPORTS edges and questions looked at by these two rules. */
uint64_t cbm_registry_test_js_module_name_work(void);
uint64_t cbm_registry_test_shared_member_work(void);
#endif
/* JS/TS #3406: a bare callee a flat `const { m: c } = require('./x')` binds (in
 * `imports`) is member `m` of `x` or nothing. True when it claims the call, with
 * the answer in `res` (empty when the member is absent or `c` is shadowed). */
bool cbm_registry_resolve_require_member(const cbm_registry_t *r, const CBMCall *call,
                                         CBMLanguage lang, const CBMImportArray *imports,
                                         const char **import_map_keys, const char **import_map_vals,
                                         int import_map_count, cbm_resolution_t *res);
/* JS/TS #3446: a bare callee a whole-module import (`const c = require('./x')`)
 * binds is x's CBM_CJS_EXPORTS_NAME Function when x defines one. True, with the
 * answer in `res`, only then; false for a callee a parameter shadows. */
bool cbm_registry_resolve_require_exports(const cbm_registry_t *r, const CBMCall *call,
                                          CBMLanguage lang, const CBMImportArray *imports,
                                          const char **import_map_keys,
                                          const char **import_map_vals, int import_map_count,
                                          cbm_resolution_t *res);
/* The one binding-precedence choice of BOTH call resolvers, before generic name
 * resolution: the require-member answer when it claims the call, then the
 * require-exports one, then for OCaml the enclosing modules' binding written
 * before the call (`gb` holds the candidates' lines), for Java and Kotlin a
 * member of the caller's class (cbm_registry_resolve_own_member) unless a row of
 * `result` ties the call to another class, otherwise
 * cbm_registry_resolve_call_scoped on the call's callee and enclosing scope.
 * `result` is the calling file's; NULL when it is not at hand. */
cbm_resolution_t cbm_pipeline_resolve_bound_call(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                                 const CBMCall *call, const char *module_qn,
                                                 const char **import_map_keys,
                                                 const char **import_map_vals, int import_map_count,
                                                 CBMLanguage lang, const CBMFileResult *result,
                                                 bool caller_test);
/* The field-type hint of both call resolvers: a member call `obj.m()` left with
 * several candidates re-picks the one whose owner segment is `obj` capitalized
 * (C# `_`/`m_` stripped) or its `I` interface, never the caller itself
 * (`source_id`). pass_parallel.c runs it for most languages, pass_calls.c for
 * Rust (#3006), so both routes make the same pick. */
void cbm_pipeline_field_type_hint(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                  cbm_resolution_t *res, const char *callee_name,
                                  int64_t source_id);
/* The test verdict of the code making a reference, by the same three rules the
 * registry ranks candidates with: the extractor's verdict stored on the
 * caller's node (cbm_node_is_test), the extractor's file rule
 * (cbm_is_test_file on `rel` and `lang`) and the test-double path rule
 * (cbm_registry_test_double_path). Both call resolvers and both reference
 * resolvers ask it, so full and incremental indexes agree. */
bool cbm_pipeline_caller_is_test(const cbm_gbuf_node_t *source, const char *rel, CBMLanguage lang);
/* Python: the bare base `base` of the class `class_qn` nested in a class body
 * binds the sibling class of that body (`<enclosing class>.<base>`) when the
 * sibling is defined earlier in the same file (Python evaluates the bases in
 * the class body). Exact lookups only; the registry-owned sibling QN, or NULL
 * to resolve the base as before. Every base-class resolver asks this first. */
const char *cbm_registry_resolve_python_class_body_base(const cbm_registry_t *r,
                                                        const cbm_gbuf_t *gb, const char *class_qn,
                                                        const char *base, CBMLanguage lang);
#ifdef CBM_ENABLE_TEST_SEAMS
void cbm_pxc_test_import_probe_fail_after(int successful_allocations);
/* Slots this thread has looked at while joining unresolved sites to calls, cumulative. */
uint64_t cbm_pipeline_test_unresolved_carrier_probes(void);
#endif

/* ── Shared pipeline constants ─────────────────────────────────── */

/* Per-file tree-sitter parse budget, in MICROSECONDS of this thread's CPU time
 * (5 s). Passed as cbm_extract_file*()'s timeout_micros; a generous wall-clock
 * ceiling (CBM_PARSE_WALL_CEILING_FACTOR x, ~60 s) backstops a stuck parse.
 * It is a time budget, not a byte budget. */
#define CBM_EXTRACT_BUDGET 5000000

/* Route node QN buffer size (must fit __route__METHOD__/full/url/path) */
#define CBM_ROUTE_QN_SIZE 768

/* CBM_PIPELINE_ABORT_PRESERVE_DB / CBM_PIPELINE_PERSIST_FAILED moved to
 * pipeline.h — callers legitimately distinguish them (the header's contract
 * always said so). FORCE_FULL_REINDEX never escapes the orchestrator and
 * stays internal. All three are distinct from CBM_NOT_FOUND, the normal
 * "no incremental route; continue with a full index" sentinel. */
#define CBM_PIPELINE_FORCE_FULL_REINDEX (-3)

/* cbm_route_canon_path: cbm.h (route_path.c). */

/* A definition's decorator route (def->route_path, e.g. an ASP.NET [HttpGet("x")]
 * action): upsert its Route node and the definition -> Route HANDLES edge. Both
 * resolvers call it per DEFINITION at node creation (pass_parallel.c,
 * pass_definitions.c), so overloads sharing one QN -- a GET form action and its
 * POST submit -- each keep their route; the merged node properties hold only one
 * of them. Defined in pass_route_nodes.c. */
void cbm_pipeline_emit_def_route(cbm_gbuf_t *gb, int64_t func_id, const CBMDefinition *def,
                                 const char *rel);

/* A file and the directory beside it share a stem (`pkg/foo.sh` beside
 * `pkg/foo/`): the file's Module QN equals the directory's Folder QN, and the
 * graph buffer keeps only the Folder. One side yields:
 * - the Folder, spelled `proj.pkg.foo/` (cbm_stem_marks_folder_qn);
 * - but a Java/Go package directory keeps its plain QN -- it IS their module,
 *   and their imports resolve to it -- so there the file's Module yields,
 *   spelled `proj.pkg.foo#sh` (cbm_stem_marks_module_qn).
 * A stylesheet beside a JS/TS script also takes `#ext`; the script keeps
 * its plain QN. Symbol QNs never change. The marks are built from discovered
 * files once per run and read-only during extraction. */
typedef struct {
    CBMArena arena;               /* owns the QN keys of the tables */
    CBMHashTable *module_qns;     /* Module QNs of files outside Java/Go */
    CBMHashTable *dir_module_qns; /* Module QNs of Java/Go files: their package dirs */
    CBMHashTable *script_qns;     /* Module QNs of JS/TS files */
} cbm_stem_marks_t;

static inline bool cbm_stem_is_script(CBMLanguage lang) {
    return lang == CBM_LANG_JAVASCRIPT || lang == CBM_LANG_TYPESCRIPT || lang == CBM_LANG_TSX;
}

static inline bool cbm_stem_is_style(CBMLanguage lang) {
    return lang == CBM_LANG_CSS || lang == CBM_LANG_SCSS;
}

void cbm_stem_marks_init(cbm_stem_marks_t *m, const char *project, const cbm_file_info_t *files,
                         int file_count);
void cbm_stem_marks_free(cbm_stem_marks_t *m);
/* rel_dir's Folder QN, marked when it must yield, written into buf; NULL
 * when it does not fit. */
const char *cbm_stem_marks_folder_qn(const cbm_stem_marks_t *m, const char *project,
                                     const char *rel_dir, char *buf, size_t buf_size);
/* The QN a file's Module definition takes: `qn#ext` when it must yield,
 * written into buf; qn itself otherwise (and when m is NULL). */
const char *cbm_stem_marks_module_qn(const cbm_stem_marks_t *m, const char *qn,
                                     const char *rel_path, CBMLanguage lang, char *buf,
                                     size_t buf_size);

/* True when a graph node is a structural directory container (Folder/Project)
 * rather than a code node. In a directory-based-module language (Java/Go, see
 * cbm_lang_module_is_dir) a file's module QN equals its directory QN, so an
 * enclosing-scope lookup for a CLASS-LEVEL usage/call (enclosing_func_qn ==
 * module_qn) resolves to the ONE Folder/Project node shared by every file in
 * that package. Sourcing an edge there conflates all same-package files into a
 * single source node with an arbitrary file_path (#787). Source-node finders
 * must treat such a hit as a miss and fall back to the per-file File node. */
static inline bool cbm_pipeline_node_is_dir_container(const cbm_gbuf_node_t *node) {
    return node && node->label &&
           (strcmp(node->label, "Folder") == 0 || strcmp(node->label, "Project") == 0);
}

/* True when the node an enclosing QN found for a reference in the index file
 * `rel` is ANOTHER file's Module node. An index file's definitions are named
 * under its directory (index.html's `const app = () => ...` is `dir.app`), so
 * one can carry the module QN of a sibling file (app.py's `dir.app`), and the
 * lookup lands on that file's Module. Source-node finders treat such a hit as
 * a miss and fall back to the caller's own File node. Other files are not
 * judged (their answer stays as before). */
static inline bool cbm_pipeline_node_is_foreign_module(const cbm_gbuf_node_t *node,
                                                       const char *rel) {
    if (!node || !node->label || strcmp(node->label, "Module") != 0 || !node->file_path || !rel ||
        strcmp(node->file_path, rel) == 0) {
        return false;
    }
    const char *stem = NULL;
    size_t len = cbm_fqn_path_stem(rel, &stem);
    return cbm_fqn_stem_left_out(stem, len) && stem[0] != '_'; /* index, not __init__ */
}

/* Time unit conversions */
#define CBM_NS_PER_SEC 1000000000LL
#define CBM_US_PER_SEC 1000000LL
#define CBM_MS_PER_SEC 1000.0
#define CBM_US_PER_SEC_F 1e6

/* ── Pipeline context (internal) ─────────────────────────────────── */

/* Per-worker manifest collection entry. */
typedef struct {
    char *pkg_name;     /* heap: "@myorg/pkg", "github.com/foo/bar" */
    char *entry_rel;    /* heap: "packages/pkg/src/index" (no extension) */
    char *manifest_rel; /* heap: owning SwiftPM manifest, NULL for other ecosystems */
    char *source_rel;   /* heap: the manifest file that yielded this entry; NULL if hand-built */
    int source_seq;     /* position among that manifest's entries, in the parser's order */
    /* A registry dependency a package.json declares, named by pkg_name; entry_rel is NULL. */
    bool npm_dependency;
} cbm_pkg_entry_t;

/* Growable array of package entries (per-worker, no thread contention). */
typedef struct {
    cbm_pkg_entry_t *items;
    int count;
    int cap;
} cbm_pkg_entries_t;

void cbm_pkg_entries_init(cbm_pkg_entries_t *e);
void cbm_pkg_entries_free(cbm_pkg_entries_t *e);

/* A file's declared namespace/package clause, as persisted on its File node
 * (`package` property) by the previous index generation. */
typedef struct {
    char *rel_path;       /* heap */
    char *namespace_name; /* heap, raw (un-normalized) clause */
} cbm_file_namespace_t;

/* One IMPORTS edge between two files, as repository paths. */
typedef struct {
    const char *from;
    const char *to;
} cbm_cpp_include_t;

/* Index of top-level names, for Scala and for Java and Kotlin imports
 * (pass_pkgmap.c); see cbm_pipeline_import_maps_build. */
typedef struct cbm_scala_index cbm_scala_index_t;
typedef struct cbm_python_packages cbm_python_packages_t;

/* The env join's inputs held by the unchanged files of an incremental
 * repair (pass_envjoin.c), read from the store before the K8s pass; ids are
 * the stored rows, i.e. the repair buffer's proxies. */
typedef struct {
    int64_t node;      /* a Dockerfile Module */
    const char *path;  /* its file */
    const char *props; /* its properties (image_files, image_ignore) */
} cbm_envjoin_set_row_t;

typedef struct {
    int64_t owner; /* USAGE {ref:image} source */
    int64_t image; /* its Image */
    const char *props;
} cbm_envjoin_img_row_t;

typedef struct {
    int64_t reader; /* CONFIGURES {strategy:env_access} source */
    const char *file;
    const char *key; /* the global EnvVar's name */
} cbm_envjoin_reader_row_t;

typedef struct {
    CBMArena arena; /* owns every string and array */
    cbm_envjoin_set_row_t *sets;
    int set_count;
    cbm_envjoin_img_row_t *imgs;
    int img_count;
    cbm_envjoin_reader_row_t *readers;
    int reader_count;
} cbm_envjoin_base_t;

/* A Terraform helm_release (pass_terraform.c): the chart it DEPLOYS and its
 * values -- `values = [...]` coalesced in order, then `set` -- as JSON; NULL
 * when a part is not a literal (an interpolation, a variable). pass_k8s.c
 * renders the chart's images with them. */
typedef struct cbm_tf_release {
    int64_t src;   /* the resource.helm_release node */
    int64_t chart; /* the Chart node */
    char *values;  /* owned (cbm_free); NULL: unknown */
} cbm_tf_release_t;

/* Shared context passed to each pass function.
 * Derived from cbm_pipeline_t fields during run. */
typedef struct {
    const char *project_name; /* borrowed from pipeline */
    const char *repo_path;    /* borrowed from pipeline */
    /* The rel_path of every file of the run's whole discovery (keys borrowed
     * from its file list), also when a pass is handed only some of them: the
     * files a C-family #include may resolve to (#2993). NULL: none resolves. */
    const CBMHashTable *indexed_files;
    /* An incremental run: the unchanged files whose earlier run declared
     * image builds (docker build ...), read again by the shell pass, as
     * those edges are recomputed whole. Borrowed; NULL in a full run. */
    const char *const *build_decl_files;
    int build_decl_count;
    cbm_gbuf_t *gbuf;         /* owned by pipeline */
    cbm_registry_t *registry; /* owned by pipeline */
    atomic_int *cancelled;    /* pointer to pipeline's cancelled flag */
    cbm_pipeline_t *pipeline; /* back-pointer for recording per-file skips
                               * (Stage 2 / Track B). May be NULL on paths that
                               * don't record; cbm_pipeline_add_file_error is
                               * NULL-safe. */
    int mode;                 /* cbm_index_mode_t (0=full, 1=moderate, 2=fast, 3=advanced) */
    bool keep_related_edges;  /* the SEMANTICALLY_RELATED edges are kept from the stored
                               * graph; the semantic pass makes none */

    /* Extraction result cache (sequential pipeline optimization).
     * When non-NULL, pass_definitions stores results here instead of freeing,
     * and pass_calls/usages/semantic reuse cached results instead of re-extracting.
     * Indexed by file position in the files[] array. Owned by pipeline.c. */
    CBMFileResult **result_cache;

    /* Run-owned immutable snapshot; direct borrow also works for probe contexts
     * whose pipeline back-pointer is NULL. Workers only write the fatal latch. */
    const cbm_test_declarations_t *test_declarations;
    _Atomic int test_declarations_failed;
    /* Negative-obligation witness, not a completeness certificate: at least
     * one extracted definition needs the configured-owner cross walk. */
    _Atomic int test_definition_owners_seen;
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    unsigned test_fault_mask; /* copied from one pipeline instance, immutable */
#endif

    /* Build-tool path aliases (tsconfig/jsconfig today; webpack/vite-style
     * configs are an easy follow-on). NULL when no usable configs were found.
     * Owned by pipeline.c / pipeline_incremental.c. */
    const cbm_path_alias_collection_t *path_aliases;

    /* Directory subtrees excluded during discovery. Borrowed from pipeline.c. */
    char **excluded_dirs;
    int excluded_count;

    /* Package clauses of the files this run does NOT re-extract, read back
     * from their File nodes by the incremental routes. The import maps
     * (namespace map, Scala index) are built from the files handed to a pass,
     * and an incremental pass receives only the changed files; without these
     * the maps would know only the changed files' packages and an import into
     * an unchanged package would resolve differently than in a full build.
     * NULL/0 on a full build. Owned by pipeline_incremental.c. */
    const cbm_file_namespace_t *stored_namespaces;
    int stored_namespace_count;

    /* The previous generation's surface rows and C++ include edges, for the
     * files a closure repair does not re-extract: its graph holds the IMPORTS
     * of the others only (cbm_pipeline_label_cpp_namespace_functions). NULL/0
     * on every other route. Borrowed. */
    const cbm_lsp_surface_row_t *stored_surfaces;
    int stored_surface_count;
    const cbm_cpp_include_t *stored_includes;
    int stored_include_count;

    /* Stem collisions of the discovered files: which Module definitions take
     * `qn#ext`. Borrowed for the extraction phase; NULL elsewhere. */
    const cbm_stem_marks_t *stem_marks;

    /* An incremental repair: the env join's inputs held by the unchanged
     * files (pass_envjoin.c). Borrowed; NULL in a full run. */
    const cbm_envjoin_base_t *envjoin_base;

    /* An incremental repair: the buffer holds the unchanged files' nodes as
     * stand-ins (ids at or below standin_max_id) without their edges. A pass
     * that reads those edges loads them with load_standin_edges: the stored
     * edges of `types` (NULL-terminated) out of `node_ids`, as read-only
     * stand-ins (cbm_gbuf_insert_standin_edge) that no writer persists.
     * Returns the number loaded, -1 on failure. NULL in a full run. A partial
     * update of the whole graph lacks only the edges its purge took. */
    int (*load_standin_edges)(const void *ud, cbm_gbuf_t *gb, const char *const *types,
                              const int64_t *node_ids, int count);
    const void *standin_ud;
    int64_t standin_max_id;
    /* Set by a pass whose stand-in load failed: its edges would be short of a
     * full build's, so the repair declines to a full rebuild. */
    bool standin_failed;

    /* Sequential cross-LSP registry arena. The lsp_cross pass builds its
     * shared per-language registries here; resolved_calls entries may BORROW
     * strings owned by these registries, and the later calls pass still
     * reads them — so the arena is OWNED and destroyed by
     * run_sequential_pipeline AFTER all passes, never by the lsp_cross pass
     * itself (destroying at pass end was a use-after-free in pass_calls).
     * Mirrors the parallel path, where cross_lsp_arena outlives the fused
     * resolve. */
    CBMArena seq_cross_arena;
    bool seq_cross_arena_live;
    /* Sequential lsp_cross only: the per-file module-QN strings the collected
     * defs (and through them the shared cross registries in seq_cross_arena)
     * borrow. The registries outlive the pass so pass_calls can read borrowed
     * strings -- these must too. Ownership transfers here at the end of the
     * pass; released beside the arena. Freeing them at pass end was a
     * use-after-free first observable on the real-repo corpus tier. */
    char **seq_cross_def_modules;
    int seq_cross_def_module_count;

    /* ObjectScript $$$macro table built from .inc files in the repo (NULL if
     * no ObjectScript include files were found). Owned by pipeline.c. */
    const CBMMacroTable *macro_table;

    /* ObjectScript method-return-type table built from extracted definitions
     * (NULL until pass_calls builds it). Owned by pipeline.c. */
    const CBMReturnTypeTable *return_type_table;

    /* Spill / admission control (2026-09-13). spill_mode latches on the first
     * over-budget observation in the extract gate (or on CBM_MEM_SPILL=1):
     * from then on every compacted result is parked on disk instead of held
     * in the cache, results already cached are swept out, and every later
     * consumer (registry build, def collection, resolve) loads a result only
     * for the moment it reads it. Memory then sits at the floor -- graph +
     * registries + in-flight files -- and the run pays with disk reads.
     * NULL/0 = results stay in memory as always. Owned by pipeline.c. */
    struct cbm_result_spill *spill;
    _Atomic int spill_mode;
    /* Set by the ONE owner whose every result-cache consumer goes through
     * cbm_pipeline_result_acquire()/release() and that closes the store
     * (run_parallel_pipeline). An owner that leaves it false never spills:
     * the incremental and probe routes still hand the cache array to passes
     * that index it directly, so they keep results in memory (follow-up). */
    bool spill_allowed;

    /* Doc-comment references -> MENTIONS (doc_links.h). doc_links is the
     * run's resolver state while the resolve phase runs (NULL otherwise);
     * doc_link_base holds the stored scopes of the files an incremental run
     * does not re-extract (borrowed from the route that loaded them);
     * doc_links_failed records a failed build so publication can mark it. */
    struct cbm_doclinks *doc_links;
    const struct cbm_doclink_scope *doc_link_base;
    int doc_link_base_count;
    bool doc_links_failed;

    /* The run's Terraform helm_releases (pass_terraform.c fills them, the K8s
     * pass reads and frees them right after). */
    cbm_tf_release_t *tf_releases;
    int tf_release_n;
    int tf_release_cap;

    /* The path rule's universe (include_path.h): built from the run's indexed
     * files with the context, read-only afterwards, freed with it. NULL: no
     * import is read by the path rule (main's strategies decide). */
    struct cbm_include_universe *include_universe;

    /* The run's top-level Python packages (cbm_python_packages_new): made from
     * the indexed files with the context, read-only afterwards, freed with it.
     * NULL: none. */
    const struct cbm_python_packages *python_packages;

    /* The shared cross-file layer's scope (site_bind.h): built after IMPORTS
     * on one thread, read only by the resolvers, freed by the route that
     * built it. NULL: no file of a row language (every site NO_ANSWER). */
    struct cbm_site_scope *site_scope;

    /* What the project's Rust `use` items make of a function path
     * (rust_scope.h): built before the first import is resolved, read only
     * from then on, freed by the route that runs the resolvers. NULL: no Rust
     * file in the run. */
    struct cbm_rust_scope *rust_scope;
} cbm_pipeline_ctx_t;

/* The local names of a Rust file's imports whose written path starts in the
 * project: `crate`, `self`, `super`, a child module or a workspace crate; never
 * `std`, `core` or a dependency. Writes at most `cap` of them to `out`, borrowed
 * from `imports`, and returns how many. */
int cbm_pipeline_rust_project_import_names(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                           const CBMImportArray *imports, const char **out,
                                           int cap);

/* The set for cbm_pipeline_ctx_t.indexed_files: every rel_path of `files`
 * (keys borrowed; free with cbm_ht_free). NULL on allocation failure. */
CBMHashTable *cbm_pipeline_indexed_files_new(const cbm_file_info_t *files, int file_count);
/* The #include scope of a pass's C-family extraction: the run's repository
 * root and its indexed files. */
CBMIncludeScope cbm_pipeline_include_scope(const cbm_pipeline_ctx_t *ctx);

/* Origin-aware LSP returns only success/failure. Never retain partial output
 * when its configured owner proof cannot be applied to current source. */
static inline void cbm_pipeline_test_owner_error(CBMFileResult *result) {
    if (!result || result->test_declarations_status != CBM_TEST_EXTRACT_OK) {
        return;
    }
    result->test_declarations_status = CBM_TEST_EXTRACT_UNSUPPORTED_FORM;
    result->test_declaration_index = -1;
    result->test_declaration_line = 0;
    if (!result->has_error) {
        result->test_error_only = true;
    }
    result->has_error = true;
    result->error_msg =
        cbm_arena_strdup(&result->arena, "configured test body ownership could not be verified");
    if (!result->error_msg) {
        result->test_declarations_status = CBM_TEST_EXTRACT_OOM;
    }
    cbm_test_declarations_degrade(result); /* per file, not the index */
}

static inline bool cbm_pipeline_test_result_ok(cbm_pipeline_ctx_t *ctx,
                                               const CBMFileResult *result) {
    if (result && result->test_declarations_status != CBM_TEST_EXTRACT_OK) {
        atomic_store(&ctx->test_declarations_failed, 1);
        return false;
    }
    if (result && result->has_test_definition_owners) {
        atomic_store(&ctx->test_definition_owners_seen, 1);
    }
    return true;
}

/* Mirror the extractor's consumed definition language/preset activation.
 * Registration records and the legacy native presets do not activate the
 * configured-definition adapter. NULL/default snapshots keep legacy skips. */
static inline bool cbm_pipeline_test_definitions_apply(const cbm_pipeline_ctx_t *ctx,
                                                       CBMLanguage language) {
    const cbm_test_declarations_t *snapshot = ctx ? ctx->test_declarations : NULL;
    if (!snapshot ||
        (language != CBM_LANG_C && language != CBM_LANG_CPP && language != CBM_LANG_CUDA)) {
        return false;
    }
    bool enabled = false;
    if (language == CBM_LANG_C &&
        cbm_test_declarations_preset(snapshot, CBM_TEST_PRESET_C_CBM, &enabled) && enabled) {
        return true;
    }
    int count = 0;
    const cbm_test_declaration_t *items = cbm_test_declarations_items(snapshot, &count);
    for (int i = 0; i < count; i++) {
        if (items[i].role != CBM_TEST_DECL_CASE && items[i].role != CBM_TEST_DECL_SUITE) {
            continue;
        }
        const char *name = items[i].language;
        if (name &&
            ((language == CBM_LANG_C && (strcmp(name, "c") == 0 || strcmp(name, "C") == 0)) ||
             (language == CBM_LANG_CPP &&
              (strcmp(name, "cpp") == 0 || strcmp(name, "c++") == 0 || strcmp(name, "C++") == 0)) ||
             (language == CBM_LANG_CUDA &&
              (strcmp(name, "cuda") == 0 || strcmp(name, "CUDA") == 0)))) {
            return true;
        }
    }
    return false;
}

static inline bool cbm_pipeline_test_extraction_ok(cbm_pipeline_ctx_t *ctx, CBMLanguage language,
                                                   const CBMFileResult *result) {
    if (!result && cbm_pipeline_test_definitions_apply(ctx, language)) {
        atomic_store(&ctx->test_declarations_failed, 1);
        return false;
    }
    return cbm_pipeline_test_result_ok(ctx, result);
}

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
enum {
    CBM_PIPELINE_TEST_FAULT_EXTRACT_NULL = 1u << 0,
    CBM_PIPELINE_TEST_FAULT_DEF_MODULES_NULL = 1u << 1,
    CBM_PIPELINE_TEST_FAULT_COLLECT_SPILL_NULL = 1u << 2
};
void cbm_pipeline_test_set_fault_mask(cbm_pipeline_t *p, unsigned mask);
unsigned cbm_pipeline_test_fault_mask(const cbm_pipeline_t *p);
#endif

static inline bool cbm_pipeline_test_force_extract_null(const cbm_pipeline_ctx_t *ctx,
                                                        CBMLanguage language) {
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    return ctx && (ctx->test_fault_mask & CBM_PIPELINE_TEST_FAULT_EXTRACT_NULL) &&
           cbm_pipeline_test_definitions_apply(ctx, language);
#else
    (void)ctx;
    (void)language;
    return false;
#endif
}

static inline bool cbm_pipeline_test_force_def_modules_null(const cbm_pipeline_ctx_t *ctx) {
#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
    return ctx && (ctx->test_fault_mask & CBM_PIPELINE_TEST_FAULT_DEF_MODULES_NULL) &&
           atomic_load(&ctx->test_definition_owners_seen);
#else
    (void)ctx;
    return false;
#endif
}

/* ── Result-cache access contract (spill mode) ────────────────────────
 * After extraction a slot of the result cache is either the in-memory result
 * or NULL with the result parked on disk (ctx->spill). Every consumer reads a
 * slot through this pair; a pass that indexes the array itself is blind to
 * parked results (the infra-route passes lost every __route__infra__ node
 * that way, 2026-09-13). `want` (NULL = always) sees the parked HEADER first
 * -- counts are valid, pointers are not -- and can veto the load, so a pass
 * after one rare list does not read every parked result back from disk. */
typedef bool (*cbm_result_want_fn)(const CBMFileResult *header);
CBMFileResult *cbm_pipeline_result_acquire(const cbm_pipeline_ctx_t *ctx, CBMFileResult **cache,
                                           int i, cbm_result_want_fn want, bool *loaded);
/* True when a graph-buffer node carries is_test:true in its properties JSON.
 * The incremental registry seed has only the persisted node, not the
 * CBMDefinition the definition passes hand to cbm_registry_add, and both must
 * give the registry the same verdict for the same symbol. */
bool cbm_node_is_test(const cbm_gbuf_node_t *n);

void cbm_pipeline_result_release(CBMFileResult *r, bool loaded);

/* Log the store counters, close and delete the store, drop the latch. */
void cbm_pipeline_spill_close(cbm_pipeline_ctx_t *ctx);

/* The File node of `rel` in `gbuf` (NULL when it has none): the one lookup
 * for "this file as an edge source", by the name cbm_pipeline_fqn_compute
 * gives every File node. */
const cbm_gbuf_node_t *cbm_pipeline_file_node(const cbm_gbuf_t *gbuf, const char *project,
                                              const char *rel);

/* Transcode an ObjectScript Studio Export XML file and compose every generated
 * UDL class into one cacheable result. The returned result owns all child
 * extraction arenas and is released with the ordinary cbm_free_result(). */
CBMFileResult *cbm_pipeline_extract_objectscript_export(
    const char *source, int source_len, const char *project_name, const char *rel_path,
    const CBMMacroTable *macro_table, const CBMReturnTypeTable *return_type_table);

/* Explicit per-class parse deadline for bounded extraction and ownership tests.
 * Zero disables the parse deadline; production callers use the wrapper above. */
CBMFileResult *cbm_pipeline_extract_objectscript_export_with_timeout(
    const char *source, int source_len, const char *project_name, const char *rel_path,
    const CBMMacroTable *macro_table, const CBMReturnTypeTable *return_type_table,
    int64_t timeout_micros);

/* Synchronous thread-local extraction seam for verifying timeout forwarding.
 * NULL restores cbm_extract_file_ex; tests must restore it before asserting. */
typedef CBMFileResult *(*cbm_objectscript_export_extractor_t)(const char *, int, CBMLanguage,
                                                              const char *, const char *, int64_t,
                                                              const char **, const char **,
                                                              const CBMMacroTable *,
                                                              const CBMReturnTypeTable *);
void cbm_pipeline_set_objectscript_export_extractor_for_tests(
    cbm_objectscript_export_extractor_t extractor);

/* Materialize CONFIGURES edges from one extracted file's env-access carriers.
 * Shared by sequential definition processing and the parallel cache registry. */
int cbm_pipeline_create_env_configures_for_file(cbm_pipeline_ctx_t *ctx,
                                                const CBMFileResult *result, const char *rel);

static inline int cbm_pipeline_relpath_is_excluded(const char *rel_path, char *const *excluded_dirs,
                                                   int excluded_count) {
    if (!rel_path || rel_path[0] == '\0' || !excluded_dirs || excluded_count <= 0) {
        return 0;
    }
    for (int i = 0; i < excluded_count; i++) {
        const char *excluded = excluded_dirs[i];
        if (!excluded || excluded[0] == '\0') {
            continue;
        }
        size_t n = strlen(excluded);
        if (strncmp(rel_path, excluded, n) == 0 && (rel_path[n] == '\0' || rel_path[n] == '/')) {
            return SKIP_ONE;
        }
    }
    return 0;
}

/* The one rule by which a walker of the repository leaves out a directory. The
 * list of discovery's exclusions decides: it holds the built-in skips, the
 * ignore files and every .cbmignore negation. The safety core (.git,
 * node_modules, worktrees) is left out whatever the list says. NULL: no
 * discovery ran (a frozen build from a file list), so the built-in names do. */
static inline bool cbm_pipeline_walk_skips_dir(const char *name, const char *rel_path,
                                               char *const *excluded_dirs, int excluded_count) {
    if (cbm_discover_is_safety_core_directory(name)) {
        return true;
    }
    return excluded_dirs
               ? cbm_pipeline_relpath_is_excluded(rel_path, excluded_dirs, excluded_count) != 0
               : cbm_should_skip_dir(name, CBM_MODE_FULL);
}

/* Diagrams (pass_diagrams.c). The DEFINES edge from a Diagram's or a
 * DiagramElement's container (the Section a diagram block sits in, the
 * Diagram of an element) to the definition's node; nothing for other
 * definitions. */
void cbm_pipeline_diagram_parent_edge(cbm_pipeline_ctx_t *ctx, const CBMDefinition *def,
                                      int64_t node_id);
/* The DIAGRAM_ARROW edges of one file's diagrams. */
void cbm_pipeline_diagram_arrows(cbm_pipeline_ctx_t *ctx, const CBMFileResult *result);

/* Get the current pipeline's package map (NULL if none). */
CBMHashTable *cbm_pipeline_get_pkgmap(void);
void cbm_pipeline_set_pkgmap(CBMHashTable *map);

/* Resolve a route handler reference (the registry's answer for route passes).
 * A class-qualified "Ns\\Class::method" reference — the extractor's form for
 * Laravel `[Class::class, 'method']` and invokable `Class::class` handlers
 * (#1146), with the class already qualified through the file's `use` imports
 * and namespace — is placed on a method QN only by what places the class file:
 * the composer.json PSR-4 class file in gbuf (cbm_pipeline_psr4_member_qn).
 * When a PSR-4 prefix covers the class, that answer is final: a covered class
 * whose file or member is absent stays unresolved, as its `use` import does
 * (#1186). Only a class no prefix covers falls back to the one candidate whose
 * directories end with the class's namespace. Never by short name alone, so a
 * vendor controller that is not in the repo gets no handler. A reference
 * without "::" resolves exactly as cbm_registry_resolve_lang does for the
 * calling file's language. */
cbm_resolution_t cbm_registry_resolve_handler(const cbm_registry_t *r, const char *handler_ref,
                                              const char *module_qn, const char **import_map_keys,
                                              const char **import_map_vals, int import_map_count,
                                              const cbm_gbuf_t *gbuf, CBMLanguage lang);

/* Shared route-handler node resolver for pass_calls.c and pass_parallel.c:
 * applies Python lexical resolution, Rust non-project crate abstention, and Go
 * call-handler project/wrapper rules (#2883). */
/* Whether a Go field of this declared type holds an HTTP handler: http.Handler,
 * http.HandlerFunc, or a function of a ResponseWriter. */
bool cbm_go_type_holds_handler(const char *type);

const cbm_gbuf_node_t *cbm_pipeline_resolve_route_handler(
    const cbm_registry_t *r, const cbm_gbuf_t *gbuf, const char *project_name,
    const cbm_gbuf_node_t *source_node, const CBMCall *call, const char *handler_ref,
    const char *module_qn, const CBMFileResult *file_result, const char **import_map_keys,
    const char **import_map_vals, int import_map_count, CBMLanguage lang);

/* The edges of one route registration: the registering function CALLS the Route
 * and, when the registration names one the project has, `handler` HANDLES it.
 * The CALLS edge names each such handler too (`handlers`,
 * cbm_gbuf_note_handler): an update learns from it which file a HANDLES edge
 * comes from (cbm_delta_unlink_handlers). */
#define CBM_ROUTE_REGISTRATION_PROP "\"via\":\"route_registration\""
bool cbm_pipeline_emit_route_registration(cbm_gbuf_t *gb, int64_t source_id, int64_t route_id,
                                          const char *callee, const char *path,
                                          const cbm_gbuf_node_t *handler);

/* Whether the decorator, annotation or file of a definition with these node
 * properties makes the Route `route_qn` by itself. */
bool cbm_pipeline_decorates_route(const char *properties_json, const char *route_qn);

/* -- The file of a Route (#1366) --
 *
 * A Route is one node for all who register, handle or call its path, so the
 * passes make it without a file. Its file is read from the finished edges: the
 * file that declares it, by a registration call or by the decorator or place of
 * its handler. Of several the first by path, one outside the tests before a
 * test. A Route that is only called has none, and one that comes from a
 * configuration or .proto file keeps the file its pass gave it.
 *
 * declares: whether the edge (type, properties) from a node with
 * `source_props` declares the Route `route_qn`. pick: the one of two files that
 * goes first; either may be NULL or empty. */
bool cbm_pipeline_declares_route(const char *edge_type, const char *edge_props,
                                 const char *source_props, const char *route_qn);
const char *cbm_pipeline_pick_route_file(const char *a, const char *b);
void cbm_pipeline_attribute_routes(cbm_gbuf_t *gb);
/* Before an update purges `paths`: take the file from every Route that another
 * file declares or calls, so that it stays and meets the passes as a full build
 * makes it. */
void cbm_pipeline_release_routes(cbm_gbuf_t *gb, const char *const *paths, int path_count);

/* Where composer's PSR-4 autoloader places a PHP class member. Tri-state, so
 * "no prefix covers the class" (another strategy may answer) is never
 * confused with "a prefix covers it but places nothing" (final). */
typedef enum {
    CBM_PSR4_MEMBER_NOT_COVERED = 0, /* no psr-4 prefix covers the class */
    CBM_PSR4_MEMBER_RESOLVED,        /* *out_qn is the member's QN */
    CBM_PSR4_MEMBER_UNRESOLVED,      /* covered, but no class file holds the
                                      * class with this member: leave it
                                      * unresolved, never guess elsewhere */
} cbm_psr4_member_t;

/* Place `member` on the PHP class `class_fqn` ("Ns\\Class", NUL-terminated)
 * the way composer's PSR-4 autoloader places the class: the class file the
 * import resolver picks for `use Ns\\Class;` (#1186), the class that file
 * defines, then that class's member. *out_qn is set only on
 * CBM_PSR4_MEMBER_RESOLVED (else NULL) and is owned by gbuf. Missing
 * arguments or no package map give CBM_PSR4_MEMBER_NOT_COVERED. Read-only on
 * gbuf. */
cbm_psr4_member_t cbm_pipeline_psr4_member_qn(const cbm_gbuf_t *gbuf, const char *class_fqn,
                                              const char *member, const char **out_qn);

/* Get the current pipeline's declared-package map (NULL if none): the
 * namespace/package → File-QN map built by cbm_pipeline_namespace_map_build
 * from every indexed file's own `package`/`namespace`/`using` declaration.
 * The import passes build it to resolve namespace imports; it is published
 * here so the call passes can ask whether a package-path specifier names a
 * package the tree itself declares (#1355). Set before resolve starts, read
 * only afterwards — same single-writer contract as the pkgmap above. */
CBMHashTable *cbm_pipeline_get_nsmap(void);
void cbm_pipeline_set_nsmap(CBMHashTable *map);

/* Unified module resolver: relative → pkgmap → fqn_module fallback.
 * Handles bare specifiers via pkgmap lookup with prefix matching.
 * Caller must free() the returned string. */
char *cbm_pipeline_resolve_module(const cbm_pipeline_ctx_t *ctx, const char *source_rel,
                                  const char *module_path);

/* #1916: HTTP client-instance calls. When `call` is `<recv>.<verb>(url)` with
 * an HTTP verb suffix and a path/URL first argument, and `recv` is bound —
 * in the calling module itself, or via an ES import (named or default) — to a
 * binding the extractor marked as an `axios.create(...)` instance
 * (`http_client` node property), write the request URL to `out` (the
 * instance's literal `http_base_url` joined with a '/'-leading path, the path
 * unchanged when the base is unknown or the URL is absolute) and return true.
 * Both call resolvers (pass_calls.c, pass_parallel.c) call this before any
 * route-registration or registry fallback, so a wrapper client's `api.get`
 * is never mistaken for an Express `app.get` route registration. */
bool cbm_pipeline_http_client_call_url(const cbm_gbuf_t *gbuf, const char *project, const char *rel,
                                       const CBMFileResult *result, const char **imp_keys,
                                       const char **imp_vals, int imp_count, const CBMCall *call,
                                       char *out, size_t out_sz);

/* #1147: the URL of a JS/TS client call that names constants of other modules
 * (CBMCallUrlRef), read from those constants' nodes through the file's
 * imports. Only for an HTTP client, a global fetch or an axios instance: any
 * other call keeps the arguments the extractor read. Both call resolvers ask
 * before their service patterns and then see the call with this URL as its
 * first argument. False when no constant is known. `known` keeps what the
 * calls of the file have read so far. */
struct cbm_external_import_index;
bool cbm_pipeline_imported_call_url(const cbm_gbuf_t *gbuf, const char *project, const char *rel,
                                    const CBMFileResult *result, int call_index,
                                    const char **imp_keys, const char **imp_vals, int imp_count,
                                    struct cbm_external_import_index *known, char *out,
                                    size_t out_sz);

/* Finish a call edge's props: `props` is a CBM_SZ_2K buffer holding `n` bytes
 * of an unclosed JSON object. Appends the call's ,"args":[...] (and, when
 * `with_line`, its ,"line":N), then the closing brace. The one formatter
 * behind both passes' HTTP_CALLS / ASYNC_CALLS props (pass_parallel.c). */
void cbm_pipeline_close_call_props(char *props, int n, const CBMCall *call, bool with_line);

/* An infra Route node's props into `props` (`n` bytes): {"source":"infra"}
 * plus the string ref's key path, JSON-escaped, when it has one. */
void cbm_pipeline_infra_route_props(char *props, int n, const char *key_path);

/* Go 1.22 ServeMux registrations may name a method and a host before the path
 * ("POST /v1/x", "GET api.example.com/v1/x", #2537). For a Go `Handle` /
 * `HandleFunc` call, the path inside its first argument; NULL for any other
 * language or callee (`store.Get("users/123")`), for a URL argument, and for an
 * argument that is no such pattern (a plain "/v1/x" included). The one reader
 * of that grammar behind both passes (pass_parallel.c). */
const char *cbm_pipeline_mux_route_path(const CBMCall *call, CBMLanguage lang);

/* The path a route registration names, and in *out_handler the handler it
 * names: a first argument that opens with a slash (not comment text) or a Go
 * ServeMux pattern, with the second argument as the handler; else a path
 * keyword argument (`prefix="/api"`, `path=`, `route=`, ...) or the first
 * argument, with the first identifier argument as the handler. NULL when the
 * call names no path. The one reader behind both call passes (pass_parallel.c). */
const char *cbm_pipeline_route_path_in_args(const CBMCall *call, const char **out_handler,
                                            CBMLanguage lang);

/* The method of a route registration's Route: the verb its callee names
 * (`router.GET`), else the method its Go ServeMux pattern names
 * (`mux.HandleFunc("POST /v1/x", h)`, #2537), else the callee's own answer
 * (ANY or NULL). `buf` (CBM_SZ_16) holds a pattern method. Shared by both
 * passes so their Routes stay byte-identical (pass_parallel.c). */
const char *cbm_pipeline_route_reg_method(const CBMCall *call, CBMLanguage lang, char *buf,
                                          size_t buf_sz);

/* The methods of a gorilla/mux route (CBMCall.mux_route) one at a time: each
 * call copies the next into `buf` (CBM_SZ_16) and points `one`, a copy of the
 * registration, at it. Starts with *rest = call->http_method; the last one
 * leaves *rest NULL. A route for any method gives one copy without a method. */
void cbm_pipeline_mux_route_next(CBMCall *one, const char **rest, char *buf, size_t buf_sz);

/* Per-file index of the names a file's imports bind onto EXTERNAL modules:
 * local name -> the binding import. Built lazily, on the first call that
 * asks, from the file's extraction imports and its IMPORTS edges; one hash
 * lookup per call after that. Zero-initialize, pass to
 * cbm_pipeline_external_import_service for every call of ONE file, then
 * release with cbm_pipeline_external_import_index_free. */
typedef struct cbm_external_import_index {
    CBMHashTable *by_local;
    bool built;
    struct pc_url_constants *constants; /* cbm_pipeline_imported_call_url's, on its first URL */
} cbm_external_import_index_t;

void cbm_pipeline_external_import_index_free(cbm_external_import_index_t *index);

/* A call no project symbol resolved, whose callee is bound by an import of an
 * EXTERNAL library: `send(...)` under `from paho.mqtt import publish as send`,
 * `navigate(...)` under `import { get as navigate } from 'axios'`. Spells the
 * callee as its import makes it (paho.mqtt.publish, axios.get), runs the
 * service patterns on that name, and returns CBM_SVC_HTTP or CBM_SVC_ASYNC
 * (writing the spelled name to `spelled`) for an HTTP request -- the spelled
 * name ends in a request verb, so urllib.parse.urljoin is none -- with a URL
 * argument, or a messaging call with a URL or topic argument; CBM_SVC_NONE
 * otherwise.
 *
 * Only adds what the resolvers had no answer for: a project import (one an
 * IMPORTS edge materialized, or a relative path), a name bound by two
 * different imports, a Python callee rebound as a parameter, and every call
 * the route-suffix and global-fetch fallbacks already own are left alone.
 * Python, JS/TS and Go's net/http (a URL or a path literal) today; a language
 * plugs in with its binding rule in pass_calls.c. Both call resolvers call
 * this, so they cannot diverge. */
cbm_svc_kind_t cbm_pipeline_external_import_service(cbm_external_import_index_t *index,
                                                    const cbm_gbuf_t *gbuf, const char *project,
                                                    const char *rel, CBMLanguage lang,
                                                    const CBMImportArray *imports,
                                                    const CBMCall *call, char *spelled,
                                                    size_t spelled_sz);

/* A spawn site (pass_spawns.c): the API the call names and the program it
 * starts (CBM_SPAWN_DYNAMIC when not a literal). */
typedef struct {
    const char *api;
    char program[CBM_SPAWN_PROGRAM_MAX];
} cbm_pipeline_spawn_t;

/* True when `call` starts another program (spawn_patterns.h) and `res`, the
 * registry answer after the cross-language veto, does not make it a call into
 * the project's own code. `imports` are the file's extracted imports, not the
 * resolver's import map: that one holds only imports that resolved to project
 * nodes, and subprocess or os/exec never do. Both call resolvers ask at the
 * same point and, on true, emit cbm_pipeline_emit_spawn INSTEAD of a CALLS
 * edge. */
bool cbm_pipeline_spawn_site(const cbm_gbuf_t *gbuf, CBMLanguage lang, const CBMCall *call,
                             const CBMImportArray *imports, const cbm_resolution_t *res,
                             cbm_pipeline_spawn_t *out);

/* The Process node of the spawned program (QN __process__<program>, one per
 * program) and the SPAWNS edge from `source` to it. */
void cbm_pipeline_emit_spawn(cbm_gbuf_t *gbuf, const cbm_gbuf_node_t *source, const CBMCall *call,
                             const cbm_pipeline_spawn_t *spawn);

/* CBM_FIELD_CALL_AS_USAGE: the USAGE edge from `source` to the Field a call
 * landed on, with the properties the usage pass writes. Shared by
 * pass_calls.c and pass_parallel.c. */
void cbm_pipeline_emit_field_call_usage(cbm_gbuf_t *gbuf, const cbm_gbuf_node_t *source,
                                        const cbm_gbuf_node_t *field, const CBMCall *call,
                                        const char *vb_receiver_type);

/* Resolve an import to its in-graph target node, or NULL if unresolvable.
 *
 * Resolution order (first hit wins):
 *   1. Module-path resolution (relative / pkgmap / fqn_module) → existing node.
 *      This preserves the behavior for Python/TS/Go whose module path maps
 *      directly to a sibling Module/File QN.
 *   2. namespace_map[module_path-prefix] → File/symbol node QN (Java/Kotlin/Scala/C#/PHP
 *      `using`/`import` of a NAMESPACE that the path-based QN cannot express).
 *   3. Symbol-name fallback: the import's last path segment matched against an
 *      in-graph definition node of the same simple name in a different file
 *      (Rust `use crate::util::helper`, Java `import com.example.Util`, ...).
 *
 * A Java or Kotlin import (cbm_import_names_declaration) stops after step 1:
 * its target is the file that declares the imported name, or none.
 *
 * `namespace_map` may be NULL (skips step 2 and that rule).  `scala_index` is
 * the index of top-level names from cbm_pipeline_import_maps_build (NULL when
 * no Scala, Java or Kotlin file is among the importers).  `source_file_qn` is
 * the importing file's __file__ QN, used to avoid self-imports in step 3. */
const cbm_gbuf_node_t *cbm_pipeline_resolve_import_node(const cbm_pipeline_ctx_t *ctx,
                                                        const char *source_rel,
                                                        const char *source_file_qn,
                                                        CBMLanguage language, const CBMImport *imp,
                                                        CBMHashTable *namespace_map,
                                                        const cbm_scala_index_t *scala_index);
/* Create the IMPORTS edge source -> target of one import row, for both routes:
 * its local name, and for `export ... from` how it re-exports and the name it
 * takes from the module. A name is written whole, whatever its length. A JS/TS
 * named import also records its request in `barrels` (pass_lsp_cross.h;
 * nullable). `copies` is what cbm_pipeline_resolve_import_target counted; above
 * one the edge says so (`candidates`). */
struct CBMTsBarrels;
/* In the properties of an IMPORTS edge: the import binds no name
 * (`import './x'`), its local_name is the path's last segment
 * (CBMImport.local_name_synthesized). When a re-export or an import of that
 * very name has the same target, the two share one edge, and this one gives way:
 * the graph buffer keeps the greater text (edge_props_should_replace). */
#define CBM_IMPORT_PROP_STAND_IN "\"binds\":false"
void cbm_pipeline_insert_import_edge(const cbm_pipeline_ctx_t *ctx, const char *rel,
                                     const CBMImport *imp, int copies,
                                     const cbm_gbuf_node_t *source, const cbm_gbuf_node_t *target,
                                     struct CBMTsBarrels *barrels);
/* The same, and in *copies how many files the import may equally well name: more
 * than one for a C include that several headers of that name match, none of them
 * nearer than another (include_target_outranks). The node is the first by path. */
const cbm_gbuf_node_t *cbm_pipeline_resolve_import_target(
    const cbm_pipeline_ctx_t *ctx, const char *source_rel, const char *source_file_qn,
    CBMLanguage language, const CBMImport *imp, CBMHashTable *namespace_map,
    const cbm_scala_index_t *scala_index, int *copies);
const cbm_gbuf_node_t *cbm_pipeline_resolve_rust_type_import(const cbm_pipeline_ctx_t *ctx,
                                                             const char *source_rel,
                                                             const char *path);

/* The import-resolution maps of one definitions/registry pass, built after
 * all definition nodes are in the graph buffer:
 *
 *   namespace_map: namespace → '\n'-separated File-node QNs of every file
 *     declaring it (e.g. "App.Utils", "com.example"), for C# `using`, Java/
 *     Kotlin `import`, PHP `use`. NULL when no file declares a namespace.
 *   scala_index: "<package>.<Name>" → the node declaring a top-level `Name`
 *     in a file whose package clause is `<package>`, plus the package's
 *     wildcard target, so the Scala resolver does every step in O(1). A name
 *     declared at top level by two files of a split package is recorded as
 *     ambiguous and never binds. For Java and Kotlin it maps the same names to
 *     all files declaring them. Each part is there only when a file of its
 *     language is among `files`; NULL when none is.
 *
 * `namespaces[i]` is the clause of files[i] or NULL — a caller that spilled
 * results must still supply it (cbm_result_spill_namespace): a file missing
 * from the map does not fail to resolve, it resolves through the looser
 * fallback, so an incomplete map CHANGES the graph instead of shrinking it.
 * ctx->stored_namespaces complete the maps on an incremental run. Each
 * declaring file's clause is also recorded as the `package` property of its
 * File node, which is where a later incremental run reads it from. Frees via
 * cbm_pipeline_import_maps_free. */
void cbm_pipeline_import_maps_build(const cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                    int file_count, const char *const *namespaces,
                                    CBMHashTable **namespace_map, cbm_scala_index_t **scala_index);
void cbm_pipeline_import_maps_free(CBMHashTable *namespace_map, cbm_scala_index_t *scala_index);

/* Whether an import of this language names a declaration through its package
 * alone (Java, Kotlin): the file declaring it is the target, and a package no
 * file of the project declares has none. */
bool cbm_import_names_declaration(CBMLanguage lang);
/* Whether only Java and Kotlin imports read the package a file of this language
 * declares (pass_pkgmap.c). */
bool cbm_package_for_jvm_only(CBMLanguage lang);

/* PHP binding arrays borrow current result and graph strings. Free before
 * releasing/reloading the result; never cache this state across files. */
typedef CBMPHPImportBindings cbm_php_vendor_names_t;
void cbm_pipeline_php_vendor_names_build(const cbm_gbuf_t *gbuf, const char *project_name,
                                         const char *rel, const CBMFileResult *result,
                                         cbm_php_vendor_names_t *out);
void cbm_pipeline_php_vendor_names_free(cbm_php_vendor_names_t *value);
bool cbm_pipeline_php_vendor_bound(const cbm_php_vendor_names_t *value, const char *name);
bool cbm_pipeline_php_vendor_call(const cbm_php_vendor_names_t *value, const CBMFileResult *result,
                                  const CBMCall *call);
bool cbm_pipeline_php_vendor_usage(const cbm_php_vendor_names_t *value, const CBMFileResult *result,
                                   const CBMUsage *usage);
/* PHP: the project type base `b` of `def` names by its fully qualified name
 * (pass_pkgmap.c). True when decided (*out NULL: no project file declares
 * it); false: keep the short-name lookup (not PHP, a global-namespace name,
 * or no namespace map). */
bool cbm_pipeline_php_base_type(const cbm_gbuf_t *gbuf, const CBMDefinition *def, int b,
                                const cbm_gbuf_node_t **out);
/* An explicit Java type import decides the base even when its owner is
 * external or ambiguous (*out NULL). Otherwise keep ordinary resolution. */
bool cbm_pipeline_java_imported_base(const cbm_gbuf_t *gbuf, const char *project,
                                     const CBMImportArray *imports, const char *name,
                                     const cbm_gbuf_node_t **out);
int cbm_pipeline_php_create_import_edges(cbm_pipeline_ctx_t *ctx, const CBMFileResult *result,
                                         const char *rel, const char *file_qn,
                                         const cbm_gbuf_node_t *file, CBMHashTable *namespace_map);

/* Build a namespace → File-node-QN map from a set of extraction results.
 * Each result that declared a namespace/package contributes one entry keyed by
 * the namespace string (e.g. "App.Utils", "com.example").  Returns NULL when no
 * results declared a namespace.  Caller frees via cbm_pipeline_namespace_map_free. */
CBMHashTable *cbm_pipeline_namespace_map_build(const char *project_name,
                                               CBMFileResult *const *results,
                                               const char *const *rels, int count);
/* The same map built from the namespace names directly. The parallel pass needs
 * this: results it has spilled are NULL in its cache, and a file missing from
 * the map does not fail to resolve -- it resolves through the looser fallback,
 * so an incomplete map CHANGES the graph instead of shrinking it. */
CBMHashTable *cbm_pipeline_namespace_map_build_names(const char *project_name,
                                                     const char *const *namespaces,
                                                     const char *const *rels, int count);
void cbm_pipeline_namespace_map_free(CBMHashTable *map);

/* Parse a manifest file and collect pkg entries. Returns true if basename matched. */
bool cbm_pkgmap_try_parse(const char *basename, const char *rel_path, const char *source,
                          int source_len, cbm_pkg_entries_t *entries);

/* Merge per-worker entries into a hash table. Returns NULL if no entries. */
CBMHashTable *cbm_pkgmap_build(cbm_pkg_entries_t *worker_entries, int worker_count,
                               const char *project_name);

/* Build pkgmap by reading manifest files from the files array (sequential path). */
int cbm_pkgmap_scan_repo(const char *repo_path, cbm_pkg_entries_t *entries, char **excluded_dirs,
                         int excluded_count);
/* Swift target roots plus package boundaries (pkg_name == NULL), using the literal parser. */
int cbm_pkgmap_scan_swift_targets(const char *repo_path, cbm_pkg_entries_t *entries,
                                  char **excluded_dirs, int excluded_count);
CBMHashTable *cbm_pkgmap_build_from_repo(const char *repo_path, const cbm_file_info_t *files,
                                         int file_count, const char *project_name,
                                         char **excluded_dirs, int excluded_count);
CBMHashTable *cbm_pkgmap_build_from_files(const cbm_file_info_t *files, int file_count,
                                          const char *project_name);

/* Free pkgmap and all owned strings. */
void cbm_pkgmap_free(CBMHashTable *pkgmap);

/* Check cancellation. Returns non-zero if cancelled. */
static inline int cbm_pipeline_check_cancel(const cbm_pipeline_ctx_t *ctx) {
    return atomic_load(ctx->cancelled) ? CBM_NOT_FOUND : 0;
}

/* ── Testable helpers ────────────────────────────────────────────── */

/* #1934: whether the import resolver's name-guess fallbacks — Strategy 1b
 * (sibling file; its label filter admits symbols) and Strategy 3 (symbol
 * name) — may run for imports from this language. False for Go: an import
 * path names a package, never a symbol, so a Strategy-1 miss means the import
 * is external and the correct result is no edge. Pure; exercised through
 * ei_go_import_never_binds_symbol. */
bool cbm_import_symbol_fallback_allowed(CBMLanguage lang);

/* The top-level Python packages among the run's files: directories with an
 * __init__.py whose parent has none. Made once per run, read only from then on.
 * NULL: the run has none. */
cbm_python_packages_t *cbm_python_packages_new(const cbm_file_info_t *files, int count);
void cbm_python_packages_free(cbm_python_packages_t *t);

/* The QN an absolute Python import spells, its top-level package looked up in
 * the run's files, also below a source root: `click.testing` with
 * src/click/__init__.py is `proj.src.click.testing`. Of several packages of the
 * name the one nearest to the importing file counts. NULL when there is none,
 * or two that are equally near. The caller frees it. */
char *cbm_pipeline_python_import_qn(const cbm_python_packages_t *packages, const char *project,
                                    const char *source_rel, const char *module_path);

/* #2127: true when the module segments preceding `name` in a Python import
 * path (`unittest.mock.patch` -> unittest, mock) occur, in order, among the
 * enclosing segments of `hit_qn`. Leading relative dots and ` as alias` are
 * ignored; a path with no module chain before `name` always matches. Gates
 * the import resolver's symbol-name fallback for Python. */
bool cbm_python_import_path_matches_qn(const char *module_path, const char *name,
                                       const char *hit_qn);

/* #2127: true when the callee's root identifier is bound by the file's Python
 * imports and every such binding is EXTERNAL (no IMPORTS edge from `rel_path`
 * in `gbuf` carries its local name; NULL gbuf = none) with a module chain that
 * contradicts `resolved_qn`. Feeds cbm_suppress_weak_import_bound_call at both
 * resolver call sites. */
bool cbm_python_import_binding_contradicts(const CBMImportArray *imports, const char *callee_name,
                                           const char *resolved_qn, const cbm_gbuf_t *gbuf,
                                           const char *project_name, const char *rel_path);

/* #1128: true when a JS/TS-family member call resolved by `same_module` only
 * through the lookup that drops its receiver (`resolved_qn` does not end in the
 * whole callee), while that receiver is bound to an import of the file
 * (`file_imports`: ES import or CommonJS require), to an AMD dependency
 * (`receiver_is_amd_dependency`, the extractor's per-call fact), or is a
 * builtin global of the JS runtime (`console`, `Math`, `JSON`, ...):
 * `axios.get()` must not bind the `get` this file happens to define. Any other
 * receiver keeps the edge (`context.push()` onto an object-literal method
 * stored at module level). The language list is inside the helper, so
 * pass_calls.c and pass_parallel.c cannot drift. Only the plain-CALLS
 * fall-through is dropped. Pure; unit-tested in test_registry.c. */
bool cbm_suppress_same_module_bound_receiver(CBMLanguage lang, bool is_method,
                                             const char *callee_name, const char *resolved_qn,
                                             const char *strategy,
                                             const CBMImportArray *file_imports,
                                             bool receiver_is_amd_dependency);

/* Base-class twin: true when a Python base spelling (`unittest.TestCase`,
 * `TestCase` under `from unittest import TestCase`, `ut.TestCase` under
 * `import unittest as ut`) is bound by an EXTERNAL import whose chain
 * contradicts `base_qn` -- the INHERITS / embedded-type resolution must then
 * leave the base unresolved. False for every other language. Shared by
 * pass_semantic.c, pass_parallel.c and pass_lsp_cross.c. */
bool cbm_python_external_base_contradicts(CBMLanguage lang, const CBMImportArray *imports,
                                          const char *base_spelling, const char *base_qn,
                                          const cbm_gbuf_t *gbuf, const char *project_name,
                                          const char *rel_path);

/* Check if a file path is worth tracking for git history analysis. */
bool cbm_is_trackable_file(const char *path);

/* Check if a function name looks like a test function (language-agnostic). */
bool cbm_is_test_func_name(const char *name);

/* Coupling result from computeChangeCoupling */
typedef struct {
    char file_a[CBM_SZ_512];
    char file_b[CBM_SZ_512];
    int co_change_count;
    double coupling_score;
    /* Unix epoch of the most recent commit that touched both files together.
     * 0 when no timestamp was available (e.g. older callers / popen path
     * without %ct). */
    long long last_co_change;
} cbm_change_coupling_t;

/* Commit data for coupling analysis */
typedef struct {
    char **files;
    int count;
    /* Unix epoch of the commit. 0 means unknown — coupling computation
     * still works but last_co_change on the resulting edge will be 0. */
    long long timestamp;
} cbm_commit_files_t;

/* Per-file temporal metadata. Populated alongside change-coupling so File
 * nodes can carry change_count and last_modified for hotspot / risk
 * analysis queries. */
typedef struct {
    char file_path[CBM_SZ_512];
    int change_count;
    long long last_modified; /* unix epoch of most recent commit */
} cbm_file_temporal_t;

/* Compute change coupling from commit history.
 * Returns number of couplings written to out (up to max_out).
 * Caller owns out[]. */
int cbm_compute_change_coupling(const cbm_commit_files_t *commits, int commit_count,
                                cbm_change_coupling_t *out, int max_out);

/* Go-style implicit interface satisfaction on graph buffer.
 * Finds Interface nodes, matches method sets against Class nodes,
 * creates IMPLEMENTS + OVERRIDE edges. Returns edge count created. */
int cbm_pipeline_implements_go(cbm_pipeline_ctx_t *ctx);

/* Both semantic passes read the same file facts and write to their own edge buffer. */
typedef struct {
    const CBMImportArray *imports;
    const char *rel;
    CBMLanguage lang;
    const char *module_qn;
    const char **imp_keys;
    const char **imp_vals;
    int imp_count;
    const cbm_php_vendor_names_t *php_vendor;
    /* Python: what a base or a decorator reads where the class or function stands
     * (cbm_py_base_index_new); NULL for the other languages. */
    const struct CBMPyBaseIndex *py_names;
} cbm_base_scope_t;

int cbm_semantic_base_edges(const cbm_pipeline_ctx_t *ctx, cbm_gbuf_t *edges,
                            const CBMDefinition *def, const cbm_gbuf_node_t *node,
                            const cbm_base_scope_t *scope);

/* The typed object literals of the files one worker resolved (TypeScript,
 * CBMFileResult.typed_literals): their member functions and the types they implement, as
 * nodes. They wait for cbm_pipeline_override_literals: only then does the graph hold the
 * bases of the types. `*to` is made for the first file that has one. */
typedef struct cbm_typed_literals cbm_typed_literals_t;
void cbm_semantic_typed_literals(const cbm_pipeline_ctx_t *ctx, const CBMFileResult *result,
                                 const cbm_base_scope_t *scope, cbm_typed_literals_t **to);
/* Both lists as one; either may be NULL. */
cbm_typed_literals_t *cbm_typed_literals_join(cbm_typed_literals_t *list,
                                              cbm_typed_literals_t *more);
void cbm_typed_literals_free(cbm_typed_literals_t *list);

/* Python: the module's own function or class that the decorator `name` of `def`
 * is, when `res` took an import for it that an own definition has replaced. NULL:
 * `res` stands. */
const cbm_gbuf_node_t *cbm_semantic_own_decorator(const cbm_gbuf_t *gbuf,
                                                  const cbm_base_scope_t *scope,
                                                  const CBMDefinition *def, const char *name,
                                                  const cbm_resolution_t *res);

/* The IMPLEMENTS edge of a Rust `impl Trait for Type` written in file `rel`.
 * Such a block may stand in any file of the crate. Away from the type's file
 * the edge names its file as `impl_file`: an update that re-creates the type
 * re-parses that file too, else the edge would be lost
 * (cbm_store_get_variant_partner_files). */
void cbm_semantic_impl_trait_edge(cbm_gbuf_t *edges, const cbm_gbuf_node_t *type,
                                  const cbm_gbuf_node_t *trait, const char *rel);

/* Edge type for an explicit base-class relation, keyed off the resolved
 * TARGET node's label: Interface → IMPLEMENTS, anything else → INHERITS.
 * The single decision point for BOTH the sequential semantic pass and the
 * parallel per-file resolve — the two venues must never diverge. */
const char *cbm_semantic_base_edge_type(const cbm_gbuf_node_t *base_node);

/* Explicit-language override detection on the full graph (serial tail).
 * For every IMPLEMENTS/INHERITS edge whose source is a non-Go class, matches
 * the class's DEFINES_METHOD children by name against the base's and creates
 * Method→Method OVERRIDE edges (Java @Override, TS/C#/Kotlin override, PHP
 * redefinition). Go is excluded: implicit satisfaction already covers it.
 * Returns edge count created. */
int cbm_pipeline_override_explicit(cbm_pipeline_ctx_t *ctx);
/* The same for the members of typed object literals: each overrides the method of its name
 * of the types the literal is written with, or of the nearest base that declares one. */
int cbm_pipeline_override_literals(cbm_pipeline_ctx_t *ctx, const cbm_typed_literals_t *literals);
#ifdef CBM_ENABLE_TEST_SEAMS
/* Methods visited matching overrides by name on this thread, cumulative. */
uint64_t cbm_test_override_match_work(void);
#endif

/* ── Git diff helpers (pass_gitdiff.c) ───────────────────────────── */

typedef struct {
    char status[CBM_SZ_4]; /* M/A/D/R */ /* "M", "A", "D", "R" */
    char path[CBM_SZ_512];
    char old_path[CBM_SZ_512]; /* non-empty only for renames */
} cbm_changed_file_t;

/* cbm_changed_hunk_t + cbm_parse_hunks moved to pipeline.h (public — consumed
 * by src/mcp/mcp.c's detect_changes for line-scoped seed detection). Visible
 * here via the `#include "pipeline/pipeline.h"` above. */

/* Parse git diff --name-status output. Returns count written to out. */
int cbm_parse_name_status(const char *output, cbm_changed_file_t *out, int max_out);

/* Parse "start,count" or "start" → (start, count). */
void cbm_parse_range(const char *s, int *out_start, int *out_count);

/* ── Config helpers (pass_configures.c) ──────────────────────────── */

/* Check if a string looks like an environment variable name
 * (uppercase + underscore + digits, at least 2 chars with uppercase). */
bool cbm_is_env_var_name(const char *s);

/* Normalize a config key: split camelCase/snake/dots, lowercase.
 * Writes normalized form to norm_out (underscore-joined).
 * Returns token count. tokens_out[] receives borrowed pointers into norm_out. */
int cbm_normalize_config_key(const char *key, char *norm_out, size_t norm_sz);

/* Check if a file path has a config file extension (.toml, .yaml, .env, etc.) */
bool cbm_has_config_extension(const char *path);

/* ── Enrichment helpers (pass_enrichment.c) ──────────────────────── */

/* Split camelCase string on lowercase→uppercase transitions.
 * Writes substrings to out[]. Returns count. Caller must free each out[i]. */
int cbm_split_camel_case(const char *s, char **out, int max_out);

/* Tokenize a decorator into lowercase words, filtering stopwords.
 * E.g. "@login_required" → ["login", "required"].
 * Writes words to out[]. Returns count. Caller must free each out[i]. */
int cbm_tokenize_decorator(const char *dec, char **out, int max_out);

/* ── Compile commands helpers (pass_compile_commands.c) ──────────── */

typedef struct {
    char **include_paths;
    int include_count;
    char **defines;
    int define_count;
    char standard[CBM_SZ_32];
} cbm_compile_flags_t;

/* Split a shell command string into arguments (handles quoting).
 * Writes args to out[]. Returns count. Caller must free each out[i]. */
int cbm_split_command(const char *cmd, char **out, int max_out);

/* Extract -I, -isystem, -D, -std= flags from compiler arguments.
 * Caller must free result with cbm_compile_flags_free(). */
cbm_compile_flags_t *cbm_extract_flags(const char **args, int argc, const char *directory);

/* Free a compile_flags_t allocated by cbm_extract_flags(). */
void cbm_compile_flags_free(cbm_compile_flags_t *f);

/* Parse compile_commands.json content. Returns map as parallel arrays.
 * out_paths[i] is the relative file path, out_flags[i] is its flags.
 * Returns count. Caller must free out_paths[i] and cbm_compile_flags_free(out_flags[i]). */
int cbm_parse_compile_commands(const char *json_data, const char *repo_path, char ***out_paths,
                               cbm_compile_flags_t ***out_flags);

/* ── Infrascan helpers (pass_infrascan.c) ─────────────────────────── */

/* File identification helpers */
bool cbm_is_kustomize_file(const char *name);
bool cbm_is_k8s_manifest(const char *name, const char *content);
/* A Helm values file name: values.yaml / .yml, values-<x>.yaml / .yml
 * (pass_k8s.c; beside Chart.yaml it CONFIGURES the chart). */
bool cbm_helm_values_name(const char *base);
/* Is `dir` (repository relative) a werf chart: a `.helm` directory without a
 * Chart.yaml whose parent holds werf.yaml (pass_k8s.c)? */
bool cbm_werf_helm_dir(const char *repo_path, const char *dir);

/* Secret detection */
bool cbm_is_secret_binding(const char *key, const char *value);
bool cbm_is_secret_value(const char *value);

/* Helm Chart.yaml parse result: chart name + its dependencies (#338). */
enum { CBM_HELM_NAME_MAX = 128, CBM_HELM_REPO_MAX = 512 };
typedef struct {
    char name[CBM_HELM_NAME_MAX];
    char repository[CBM_HELM_REPO_MAX]; /* "" when the entry names none */
} cbm_helm_dep_t;
typedef struct {
    char chart_name[CBM_HELM_NAME_MAX];
    cbm_helm_dep_t *deps; /* heap-owned; release with cbm_helm_chart_free */
    int dep_count;
    int dep_cap;
} cbm_helm_chart_t;

/* Parse a Helm Chart.yaml: top-level `name:` and every `dependencies:` entry's
 * name and repository. Returns 0 if parsed (name or deps found), -1 otherwise;
 * either way the caller releases `out` with cbm_helm_chart_free. */
int cbm_parse_helm_chart(const char *source, cbm_helm_chart_t *out);
void cbm_helm_chart_free(cbm_helm_chart_t *hc);

/* Build an infrastructure QN. Caller must free the returned string. */
char *cbm_infra_qn(const char *project_name, const char *rel_path, const char *infra_type,
                   const char *service_name);

/* ── Parallel pipeline prototypes (pass_parallel.c) ─────────────── */

/* Phase 3A: Parallel extract + create definition nodes.
 * Each worker creates nodes in a per-worker gbuf, then merges into ctx->gbuf.
 * Caches CBMFileResult* in result_cache[file_idx] for reuse in Phase 3B/4.
 * shared_ids provides globally unique node/edge IDs across workers. */

/* Source-retention tuning for cbm_parallel_extract_ex. Zero-valued byte caps
 * mean "use the derived default" (RAM-fraction total, clamped to an absolute
 * ceiling; modest per-file cap); CBM_RETAIN_TOTAL_MB / CBM_RETAIN_PER_FILE_MB
 * override those. retain_sources_set=false keeps the default retain policy. */
typedef struct {
    bool retain_sources;
    bool retain_sources_set; /* false keeps the default retain_sources policy */
    size_t retain_total_budget_bytes;
    size_t retain_per_file_max_bytes;
} cbm_parallel_extract_opts_t;

int cbm_parallel_extract_ex(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count,
                            CBMFileResult **result_cache, _Atomic int64_t *shared_ids,
                            int worker_count, const cbm_parallel_extract_opts_t *opts);
int cbm_parallel_extract(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count,
                         CBMFileResult **result_cache, _Atomic int64_t *shared_ids,
                         int worker_count);

/* Sync the main buffer's id counter after a parallel extract or resolve.
 * Merged worker nodes keep their shared ids, and merged edges take fresh ids
 * from the main counter after the highest of them, so the main counter can
 * end above the shared one. */
void cbm_pipeline_sync_next_id(cbm_gbuf_t *gb, _Atomic int64_t *shared_ids);
/* Test seam: runs on the syncing thread right before each such sync. */
void cbm_pipeline_set_id_sync_hook_for_tests(void (*hook)(cbm_gbuf_t *, void *), void *ctx);

/* Phase 3B: Serial registry build from cached extraction results.
 * Creates DEFINES, DEFINES_METHOD, and IMPORTS edges in ctx->gbuf.
 * Registers callable symbols (Function/Method/Class) in ctx->registry. */
int cbm_build_registry_from_cache(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                  int file_count, CBMFileResult **result_cache);

/* Phase 4: Parallel call/usage/semantic resolution.
 * Each worker resolves calls, usages, throws, rw, inherits, decorates,
 * and implements edges into per-worker edge bufs, then merges.
 * Runs Go-style implicit IMPLEMENTS as serial post-step. */
/* Opaque module-def index — defined in pass_lsp_cross.c. Forward-declared
 * here so we can include it in cbm_parallel_resolve's signature without
 * pulling the pass header into every consumer of pipeline_internal.h. */
struct CBMModuleDefIndex;

/* cbm_parallel_resolve's cross_registries param is typed `void*` to avoid
 * pulling lsp/go_lsp.h into every TU that includes pipeline_internal.h.
 * Callers cast a CBMCrossLspRegistries* (defined in pass_lsp_cross.h). */

int cbm_parallel_resolve(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count,
                         CBMFileResult **result_cache, _Atomic int64_t *shared_ids,
                         int worker_count,
                         /* Cross-file LSP inputs — pre-built once by the caller and
                          * shared read-only across workers (typed non-const to match
                          * the existing cbm_run_X_lsp_cross signatures the resolve
                          * worker forwards them to). Pass NULL/0/NULL to skip. */
                         CBMLSPDef *all_defs, int def_count, char *const *def_modules,
                         /* Optional inverted index module_qn → defs[] — fallback
                          * path when there's no pre-built registry for this lang. */
                         struct CBMModuleDefIndex *module_def_index,
                         /* Optional Tier 2 full: pre-built per-language registries.
                          * For each language with a non-NULL entry, workers use the
                          * cbm_run_X_lsp_cross_with_registry fast path (skip per-
                          * file registry build entirely). Falls back to the filter
                          * + per-file build path when entry is NULL or struct is NULL.
                          * Typed as void* here to dodge the typedef/tag ordering
                          * problem — pass_parallel.c casts back to CBMCrossLspRegistries*. */
                         void *cross_registries);

/* Post-merge: create Route nodes for HTTP_CALLS/ASYNC_CALLS edges that
 * have url_path in properties but point to library functions instead of routes.
 * Re-targets these edges to Route nodes for cross-service traversal. Ends with
 * cbm_pipeline_post_resolve_routes_all and cbm_pipeline_attribute_routes. */
void cbm_pipeline_create_route_nodes(cbm_gbuf_t *gb);

/* -- Post-resolve file step --
 * The edges and Route nodes that one file's own content decides once its calls
 * are resolved. Every path that resolves files runs this step for exactly those
 * files: the full builds, sequential and parallel, for every file, and the
 * incremental repair for the files it re-parsed (whose old rows the repair
 * purged). A producer added here reaches all of them.
 *
 * The step has two slots, because the full build's pass order fixes where each
 * output may first appear, and moving one would change what a full build
 * produces:
 *   calls  - right after resolve, before the TESTS pass reads every CALLS
 *            edge: FastAPI Depends() CALLS edges;
 *   routes - inside the route pass, after its cross-file phases (HTTP
 *            retargeting, decorator, prefix and infra routes, DATA_FLOWS),
 *            which never see these Routes: gRPC rpc Routes and SvelteKit
 *            filesystem Routes, each with its HANDLES edges, and the HANDLES of
 *            Go methods that serve an rpc.
 * The incremental repair calls the routes slot at the same point of its own
 * post passes (after doclinks, before similarity).
 *
 * The routes slot has two entries, so no list value can mean "everything":
 * cbm_pipeline_post_resolve_routes_all covers every file in the buffer and is
 * the full build's (cbm_pipeline_create_route_nodes calls it);
 * cbm_pipeline_post_resolve_routes covers exactly the listed files, and an
 * empty or NULL list covers none (an update that only deletes files). A repair
 * touches only its re-parsed files and costs nothing when none of them is a
 * .proto, Go or SvelteKit server file. Returns 0, or CBM_NOT_FOUND when memory runs
 * out, so the repair fails over to a full rebuild rather than lose routes. */
void cbm_pipeline_post_resolve_calls(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                     int file_count);
void cbm_pipeline_post_resolve_routes_all(cbm_gbuf_t *gb);
int cbm_pipeline_post_resolve_routes(cbm_gbuf_t *gb, const cbm_file_info_t *files, int file_count);

/* gRPC Route keys. A service is keyed by its full proto name,
 * __grpc__<package>.<Service>/<Method>, and __grpc__.<Service>/<Method> when it
 * is known to have no package (protobuf's own notation for a full name). A call
 * whose client does not tell the package has the short key
 * __grpc__<Service>/<Method>, which no service has as its own; its Route gets the
 * HANDLES edges (via CBM_GRPC_VIA_NAME) of the one service of that name the
 * project declares, and none when it declares two. Which services there are is
 * a fact of the whole project, so an update drops these edges and makes them
 * again: unlink before file-less Routes without edges are dropped, link after
 * the last Route is made. `gb` must hold the whole graph. */
#define CBM_GRPC_ROUTE_PREFIX "__grpc__"
#define CBM_GRPC_VIA_NAME "proto_name"
void cbm_pipeline_grpc_route_qn(char *out, size_t out_size, const char *full_name,
                                const char *method);
/* `via` of the HANDLES edge from the Go method that serves an rpc. Its Route has
 * the short key when the proto package is not known (generated code of another
 * module). */
#define CBM_GRPC_VIA_SERVER "grpc_server"
/* On such an edge, the Go import path of that generated code. It is not the proto
 * package; the project that holds the code tells which one it is
 * (pass_cross_repo.c). */
#define CBM_GRPC_GO_PACKAGE "go_package"
void cbm_pipeline_unlink_grpc_short_routes(cbm_gbuf_t *gb);
void cbm_pipeline_link_grpc_short_routes(cbm_gbuf_t *gb);

/* A call through a Python client whose generated file is not in the project knows
 * the file's module, and its Route has the module key
 * __grpc__<module>_pb2_grpc.<Service>/<Method>. protoc names the module after the
 * path of the .proto, so the key belongs to the service whose .proto lies there:
 * the whole module path ends the file's path, or the .proto is in the directory
 * its package names and the module path ends with that package and file. The name
 * of the service alone is no evidence. Such a Route gets the HANDLES edges of
 * that service (via CBM_GRPC_VIA_PATH), linked and unlinked with the short ones. */
#define CBM_GRPC_VIA_PATH "proto_path"

/* The rpcs of the .proto files of one or more projects, for the module keys. */
typedef struct {
    CBMArena arena;
    CBMHashTable *by_short; /* short Route key -> its rpcs; NULL before the first add */
} cbm_grpc_protos_t;

bool cbm_grpc_module_key(const char *route_qn);
/* `route_qn` is the full key of the rpc, `short_qn` its short one. False: no memory. */
bool cbm_grpc_protos_add(cbm_grpc_protos_t *protos, const char *short_qn, const char *route_qn,
                         const char *proto_path);
/* The full key of the one service that the module key `route_qn` belongs to; ""
 * when it may be one of several, NULL when it is none of them. */
const char *cbm_grpc_protos_find(const cbm_grpc_protos_t *protos, const char *route_qn);
void cbm_grpc_protos_free(cbm_grpc_protos_t *protos);
/* Add the rpcs that the .proto files of an indexed project declare. */
bool cbm_grpc_protos_load(cbm_grpc_protos_t *protos, cbm_store_t *store, const char *project);

/* The full proto name of the service `node` (a .proto service, a generated
 * client, server base or a Go constant) stands for (CBM_PROP_GRPC_SERVICE), or false. */
bool cbm_pipeline_grpc_service(const cbm_gbuf_node_t *node, char *out, size_t out_size);

/* GRPC_CALLS from `source` to the Route a go-kit gRPC client names, when `call`
 * makes one (CBMCall.go_kit_grpc_client) and both names are known. go-kit calls
 * "/<service>/<method>", so the service string is the full proto name. `graph`
 * holds the project's definitions, `module_qn` is the caller's package, `out`
 * takes the Route and the edge. Both call resolvers call this, so they cannot
 * diverge. */
void cbm_pipeline_emit_go_kit_grpc(cbm_gbuf_t *out, const cbm_gbuf_t *graph,
                                   const cbm_gbuf_node_t *source, const CBMCall *call,
                                   const char *module_qn, const char **imp_keys,
                                   const char **imp_vals, int imp_count);

/* DATA_FLOWS after an incremental update: the route pass's phase 3 for the
 * pairs with an end in one of `files` (the re-parsed files), through every
 * Route such an end calls or handles, directly or behind an INFRA_MAPS hop.
 * The repair purged those pairs' flows, and nothing else re-makes them; a
 * pair with both ends elsewhere keeps the flow on disk. A full build pairs
 * before the gRPC, SvelteKit and ensemble Routes and HANDLES exist, so this
 * skips them. `gb` must hold each such Route with its callers, handlers,
 * INFRA_MAPS hops and the CALLS between them: the legacy partial route's
 * whole graph, or the closure route's cbm_delta_data_flows load. Returns the
 * flows made, or CBM_NOT_FOUND when memory runs out. */
int cbm_pipeline_route_data_flows_scoped(cbm_gbuf_t *gb, const cbm_file_info_t *files,
                                         int file_count);

/* ── Pass function prototypes ────────────────────────────────────── */

/* C++: `void ns::g() {}` in a file that does not open `ns` looks like a method
 * of a class `ns` to the extractor, which sees one file. But a translation unit
 * can define `ns::g` only after it has seen `namespace ns`, and has no class of
 * the same path: turn each such Method into a Function when a file its own file
 * includes, directly or through others (the graph's IMPORTS edges), opens the
 * namespace. A method of a class stays one, and so does a definition marked
 * CBM_PROP_PARSE_UNCERTAIN, whose name may be a misparse (#3474). Call once the
 * IMPORTS edges are made and before any call is resolved. `cache[i]` is
 * files[i]'s result, NULL when ctx->spill has parked it. */
void cbm_pipeline_label_cpp_namespace_functions(cbm_pipeline_ctx_t *ctx,
                                                const cbm_file_info_t *files, int file_count,
                                                CBMFileResult **cache);

/* The path between a C++ file's symbol scope and the name in the definition's
 * QN `<scope>.<path>.<name>` ("a.b" for `a::b::g`) into `out`; false when there
 * is none or it does not fit. */
bool cbm_pipeline_cpp_owner_path(const char *scope, const char *qn, const char *name, char *out,
                                 size_t cap);

int cbm_pipeline_pass_definitions(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                  int file_count);

int cbm_pipeline_pass_k8s(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count);

int cbm_pipeline_pass_calls(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count);

/* Cross-file LSP type-aware call resolution pass. Augments per-file
 * resolved_calls with cross-file resolutions before call edges are emitted.
 * Implementation: src/pipeline/pass_lsp_cross.c. */
int cbm_pipeline_pass_lsp_cross(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                int file_count, CBMFileResult **cache);

/* Sub-passes called from pass_calls: pattern-based edge extraction */
void cbm_pipeline_pass_fastapi_depends(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                       int file_count);

int cbm_pipeline_pass_usages(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count);

int cbm_pipeline_pass_semantic(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                               int file_count);

int cbm_pipeline_pass_tests(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count);

/* TESTS from a test function to each Route it requests (HTTP_CALLS) that
 * production code of the project HANDLES. Runs once the Routes have their
 * handlers. An update runs it over the Routes it touched (cbm_delta_data_flows)
 * and finds the edges whose handler is gone by these properties. Returns how
 * many it made. */
#define CBM_TESTS_OVER_HTTP_PROPS "{\"via\":\"http_call\"}"
int cbm_pipeline_tests_over_routes(cbm_gbuf_t *gb);

int cbm_pipeline_pass_githistory(cbm_pipeline_ctx_t *ctx);

/* Pre-computed git history result for fused post-pass parallelism. */
typedef struct {
    cbm_change_coupling_t *couplings;
    int count;
    int commit_count;
    /* Per-file temporal data (change_count + last_modified) for File nodes.
     * NULL when the history pass had no commits to analyse. */
    cbm_file_temporal_t *file_temporal;
    int file_temporal_count;
    /* The history could not be read, or not all of it. */
    bool failed;
} cbm_githistory_result_t;

/* Compute change couplings without touching the graph buffer.
 * Can run on a separate thread while other passes use the gbuf. */
int cbm_pipeline_githistory_compute(const char *repo_path, cbm_githistory_result_t *result);

/* A commit that changed no file still changes the history: replace what a full
 * index takes from it, the FILE_CHANGES_WITH edges and the change data of the
 * File nodes, in a stored index. When git cannot read the history, the stored
 * one stays and the log says so. CBM_STORE_OK, or CBM_STORE_ERR with a part
 * written: call it in a transaction. */
int cbm_pipeline_githistory_refresh(cbm_store_t *s, const char *project, const char *repo_path);

/* Apply pre-computed couplings to the graph buffer (main thread only). */
int cbm_pipeline_githistory_apply(cbm_pipeline_ctx_t *ctx, const cbm_githistory_result_t *result);

/* Pre-dump pass: decorator tags enrichment (operates on gbuf). */
int cbm_pipeline_pass_decorator_tags(cbm_gbuf_t *gbuf, const char *project);

/* Pre-dump pass: config ↔ code linking. */
int cbm_pipeline_pass_configlink(cbm_pipeline_ctx_t *ctx);

/* Go Kubernetes operators (pass_operator.c): controller-runtime controllers
 * HANDLES the kinds they reconcile, CRDs -> their Go types, //go:embed files.
 * Runs after USAGE resolution. */
int cbm_pipeline_pass_operator(cbm_pipeline_ctx_t *ctx);

/* Shell scripts, Make recipes and the commands CI runs (pass_shell.c): a
 * command that puts manifests, kustomizations or charts on a cluster DEPLOYS
 * them; one that starts a program by a path, or a script of the repository,
 * SPAWNS it. Run at the end of the K8s pass, over the same files. */
void cbm_pipeline_pass_shell(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files, int file_count);

/* One command line a CI configuration runs (pass_ci.c). */
typedef struct {
    const char *ci;         /* "github-actions" | "prow" */
    const char *job;        /* the job; NULL: none (a composite action's step) */
    const char *text;       /* shell text; CBM_SZ_16 zero bytes past len */
    size_t len;             /* bytes of text */
    int row;                /* 0-based source row of the text's first line */
    const char *wd;         /* start directory, repo-relative ("" = root); NULL: unknown */
    const char *action_dir; /* a composite action's directory; NULL: none */
    const char **env;       /* name, value pairs (a value NULL: unknown) */
    int nenv;               /* pairs in env */
    bool exec;              /* an argv exec'd without a shell, quoted into text */
} cbm_ci_cmd_t;

typedef void (*cbm_ci_cmd_fn)(const cbm_ci_cmd_t *cmd, void *ud);

/* `rel` is a CI configuration by its path: a GitHub workflow
 * (.github/workflows/<name>.yml|yaml) or a composite action (action.yml|yaml). */
bool cbm_ci_path(const char *rel);

/* A local `uses:` of a GitHub workflow or composite action (pass_ci.c): a
 * path from the repository root ("./..."), which is how GitHub reads it
 * wherever the file lies. A step's names an action's directory (`path`; ""
 * is the root), a job's names a reusable workflow file. `line` is 1-based. */
typedef struct {
    const char *path;
    bool job;
    int line;
} cbm_ci_use_t;
typedef void (*cbm_ci_use_fn)(const cbm_ci_use_t *use, void *ud);

/* Hand each command line the CI configuration `rel` (YAML text src) runs to
 * fn: GitHub Actions run: steps for a workflow or composite action, else
 * Prow job containers. In the same walk, each local `uses:` of a workflow or
 * composite action goes to use_fn (NULL: not wanted) with use_ud, in
 * document order. Strings live in arena `a`. */
void cbm_ci_commands(CBMArena *a, const char *rel, const char *src, size_t len, cbm_ci_cmd_fn fn,
                     void *ud, cbm_ci_use_fn use_fn, void *use_ud);

/* An image a build configuration builds from a Dockerfile (pass_ci.c). */
typedef struct {
    const char *via;        /* "skaffold" / "compose" */
    const char *image;      /* the reference, variables expanded */
    const char *dockerfile; /* repository path */
    const char *build_args; /* compose build.args as a JSON object; NULL: none */
    int line;
} cbm_build_site_t;
typedef void (*cbm_build_site_fn)(const cbm_build_site_t *site, void *ud);

/* A repository file a compose service names (pass_ci.c): a path relative to
 * the compose file's directory, normalised -- a bind mount's host side
 * ("volume"), an env_file entry ("env_file"), the file of a config or secret
 * the service lists ("config" / "secret") -- with the 1-based line where the
 * service names it. The path may be a directory, or a file the index does
 * not hold. */
typedef struct {
    const char *path;
    const char *via;
    int line;
} cbm_compose_file_t;

/* A compose service (pass_ci.c): its image (a reference, variables
 * expanded; NULL: none or unknown), the Dockerfile its build names
 * (repository path; NULL: no build, or unknown), the service names its
 * depends_on and links list, and the names of the environment variables its
 * environment sets (map keys / list items' names -- never a value), with
 * their 1-based lines and the service name each value addresses (a bare
 * name, `name:port`, a URL's host; NULL: none -- cbm_env_address).
 * image_default_of: the variables whose inline default (${X:-d}) named the
 * image; image_override_of: those whose default the project's .env replaced
 * (JSON arrays, NULL: none), and default_image the image those defaults
 * name. files: the repository paths it names (cbm_compose_file_t). */
typedef struct {
    const char *name;
    const char *image;
    const char *image_default_of;
    const char *image_override_of;
    const char *default_image;
    const char *dockerfile;
    const char **deps;
    int ndeps;
    const char **env;
    const int *env_lines;
    const char **env_hosts;
    int nenv;
    const cbm_compose_file_t *files;
    int nfiles;
    int line;
    int end_line;
} cbm_compose_service_t;
typedef void (*cbm_compose_service_fn)(const cbm_compose_service_t *svc, void *ud);

/* Hand fn each service of compose file `rel` (YAML text src; `dotenv` the
 * project's .env text or NULL). Nothing for a file that is no compose file. */
void cbm_compose_services(CBMArena *a, const char *rel, const char *src, size_t len,
                          const char *dotenv, cbm_compose_service_fn fn, void *ud);

/* Whether `rel` names a build configuration: skaffold*.yaml|yml,
 * [docker-]compose[.x].yaml|yml. */
bool cbm_build_path(const char *rel);

/* Hand fn each image build configuration `rel` (YAML text src) declares:
 * skaffold build.artifacts (top level and profiles; the docker builder),
 * compose services with build and image. `dotenv` (may be NULL): the text of
 * the compose project's .env, whose variables compose interpolates. */
void cbm_build_sites(CBMArena *a, const char *rel, const char *src, size_t len, const char *dotenv,
                     cbm_build_site_fn fn, void *ud);

/* Terraform / OpenTofu / Terragrunt (pass_terraform.c): references, module
 * calls, tfvars, Terragrunt units; a helm_release DEPLOYS its chart. Run at
 * the end of the K8s pass, over the same files. */
void cbm_pipeline_pass_terraform(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                 int file_count);

/* Kubernetes objects Terraform declares (pass_terraform.c): a
 * kubernetes_<type> resource with a literal name is a Resource of the K8s
 * identity scheme, ecosystem terraform. Run by the K8s pass before its joins. */
void cbm_pipeline_tf_k8s_objects(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                                 int file_count);

/* A Resource's properties from its identity QN (pass_k8s.c,
 * k8s_resource_props); `ecosystem` NULL for a manifest's. Caller frees. */
char *cbm_k8s_resource_props(const char *qn, const char *effective_ns, const char *version,
                             const char *labels, const char *ecosystem);

/* Ansible (pass_ansible.c): a playbook or task file IMPORTS the playbooks,
 * task files and roles its directives name; its tasks and handlers are
 * Functions, a notify CALLS the handlers it names, a kube / k8s task
 * DEPLOYS the template it applies. Run at the end of the K8s pass, over the
 * same files. */
void cbm_pipeline_pass_ansible(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                               int file_count);

/* Does a YAML text's first content line start a sequence item (pass_ansible.c)?
 * The incremental planner's test for Ansible content. */
bool cbm_ansible_is_sequence(const char *src);

/* `v` (a path; "./" and "../" allowed) from repository directory `dir`, as a
 * repository path into out; false past the root or when it does not fit
 * (pass_terraform.c). */
bool cbm_repo_rel_join(const char *dir, const char *v, char *out, size_t sz);

/* The Image node of image reference `ref` (its repository as written, tag
 * and digest dropped; Docker Hub's host spellings as docker.io with library/
 * for an official image; registry "unknown" when the reference names no
 * host -- none is invented), made when new; 0 for scratch or no image. */
int64_t cbm_pipeline_image_node(cbm_pipeline_ctx_t *ctx, const char *ref);
/* Does `ref` follow the image reference grammar (distribution/reference):
 * [host[:port]/]path[:tag][@algo:hex], path components lowercase alphanumerics
 * joined by `.`, `_`, `__` or dashes, a tag of word characters, `.` and `-`
 * (128 at most)? A value rendered from a template is checked before it names
 * an Image (pass_docker.c). */
bool cbm_image_ref_valid(const char *ref);

/* A chart repository URL as an identity (pass_k8s.c): `url` trimmed, its
 * scheme and host lower-cased, trailing `/` and `.git` dropped. False for no
 * URL: no scheme or host, a file:// directory, credentials in the authority,
 * a query or fragment (`?`, `#`: a token may ride there), or a byte no
 * stated URL holds (whitespace, quote, template, `$`). A
 * repository URL is never cut: oci://host/x with chart x is oci://host/x/x. */
bool cbm_chart_repo_url(const char *url, char *out, size_t sz);

/* The repository of chart reference `ref` (a Flux OCIRepository url, a
 * Terraform `chart = "oci://..."`): all before its last segment, the chart.
 * False when none is left. */
bool cbm_chart_ref_repo(const char *ref, char *out, size_t sz);

/* The external Chart node of chart `name` from repository `url` (pass_k8s.c),
 * made when new and owned by `file`: `__chart__<url>/<name>` {source,
 * external, repository} -- one QN in every project -- when `url` resolves
 * (cbm_chart_repo_url), else `<project>.__helm_dep__.<name>`. */
int64_t cbm_pipeline_external_chart(cbm_pipeline_ctx_t *ctx, const char *name, const char *url,
                                    const char *file);

/* Is Chart node `node` an external chart (either identity) rather than one
 * a Chart.yaml of this repository declares? */
bool cbm_pipeline_chart_is_external(const cbm_gbuf_node_t *node);

/* Environment variable `key` that `owner` sets (pass_docker.c): a K8s or
 * compose Resource for its container `container`, a Dockerfile Module for
 * its image (container NULL). Makes the container-scoped EnvVar
 * `<owner QN>#env/<container | ->/<key>` {env_key, scope, container,
 * source}, owned by the owner's file at `line`, and owner -CONFIGURES
 * {strategy:env_set, source}-> it. No edge to the global EnvVar of the key:
 * the same name read elsewhere is another program's. `source` says where the
 * value comes from; the value is never stored. 0 when `key` is no variable
 * name ([A-Za-z_][A-Za-z0-9_.-]*). */
int64_t cbm_pipeline_env_setter(cbm_pipeline_ctx_t *ctx, const cbm_gbuf_node_t *owner,
                                const char *container, const char *key, const char *source,
                                int line);

/* Container builds (pass_docker.c): a Dockerfile DEPENDS_ON the Images it
 * builds on (FROM, COPY --from). Run at the end of the K8s pass. */
void cbm_pipeline_pass_docker(cbm_pipeline_ctx_t *ctx, const cbm_file_info_t *files,
                              int file_count);

/* The env join (pass_envjoin.c): a container's EnvVar CONFIGURES {strategy:
 * env_read} each reader of its name inside the files the container's image
 * is built from. Recomputes every such edge; after the Docker pass. Returns
 * how many. */
int cbm_pipeline_env_join(cbm_pipeline_ctx_t *ctx);

/* Whether a Dockerfile Module's properties (image_files) copy `path` into
 * the image, ignore patterns aside. */
bool cbm_envjoin_props_hold(const char *props, const char *path);

/* Pre-dump pass: markdown → file REFERENCES_FILE linking. */
int cbm_pipeline_pass_doclinks(cbm_pipeline_ctx_t *ctx);

/* Pre-dump pass: SIMILAR_TO edges via MinHash fingerprinting. */
int cbm_pipeline_pass_similarity(cbm_pipeline_ctx_t *ctx);
/* The SIMILAR_TO edges of a stored project, all made again from the stored
 * fingerprints, as a full index has them; only what differs is written. The
 * number of rows changed, or CBM_NOT_FOUND. */
int cbm_pipeline_similarity_recompute_store(cbm_store_t *store, const char *project);

/* Pre-dump pass: SEMANTICALLY_RELATED edges via algorithmic embeddings.
 * Opt-in: only runs when CBM_SEMANTIC_ENABLED=1. */
int cbm_pipeline_pass_semantic_edges(cbm_pipeline_ctx_t *ctx);

/* Pre-dump pass: interprocedural complexity propagation (Tier B).
 * Propagates per-function loop_depth along CALLS edges into a transitive
 * worst-case nested-loop estimate (transitive_loop_depth) and flags call-graph
 * cycles (recursive). Runs on the graph buffer before the dump. */
void cbm_pipeline_pass_complexity(cbm_pipeline_ctx_t *ctx);

/* Pre-dump pass: per-symbol importance score (weighted degree).
 *   importance = sqrt(num_refs) * priv * generic * distinct * test_penalty
 * Stored as a numeric "importance" key inside the node's EXISTING
 * properties_json — no schema change and no index-format bump; indexes written
 * by older builds simply lack the key and consumers must tolerate its absence.
 * MUST run after pass_tests and after CALLS/USAGE extraction — a pass ordered
 * earlier would see zero TESTS edges and num_refs = 0 everywhere. It is
 * therefore registered last in run_predump_passes and last in the incremental
 * post-pass sequence. */
void cbm_pipeline_pass_importance(cbm_pipeline_ctx_t *ctx);

/* Gathered inputs for one symbol. Each scoring route fills this its own way
 * (gbuf lookups, or SQL aggregates) and then calls the ONE rule below. */
typedef struct {
    const char *name;
    const char *file_path;
    int num_refs;            /* incoming CALLS + USAGE */
    int name_distinct_files; /* distinct files the NAME is defined in */
    bool tests_target;       /* has an incoming TESTS edge */
} cbm_importance_inputs_t;

/* THE scoring rule — single definition, shared by every route, so the two
 * gathering strategies cannot drift apart in what a score means. */
double cbm_pipeline_importance_score(const cbm_importance_inputs_t *in);

/* Produce a copy of `json` with the numeric "importance" key set to `score`,
 * or NULL when `json` is not a JSON object or allocation fails. Caller owns
 * the result. IDEMPOTENT: an existing key is overwritten in place, never
 * appended twice — every re-scoring route sees nodes that already carry it.
 * Single definition, shared by the in-memory and SQL writers alike. */
char *cbm_pipeline_importance_set_prop(const char *json, double score);

/* gbuf-node convenience wrapper around cbm_pipeline_importance_set_prop. */
void cbm_pipeline_importance_append_prop(cbm_gbuf_node_t *node, double score);

/* Recompute importance for an ENTIRE project directly in a store, in SQL.
 * Used by the closure-delta incremental route, whose in-RAM graph is a proxy
 * buffer with no project-wide edges — scoring there would persist a near-zero
 * in-degree for heavily-referenced symbols in the changed files. Must be
 * called on the STAGING store AFTER cbm_delta_patch has merged nodes and
 * re-linked inbound edges. Returns 0 on success; the caller treats failure as
 * a delta-route failure and falls back to a full rebuild. */
int cbm_pipeline_importance_recompute_store(cbm_store_t *store, const char *project);

/* transitive_loop_depth/recursive over the complete staging store of the
 * closure-delta route (the in-memory pass's traversal, gathered from SQL).
 * Runs before the importance rescore. 0 on success. */
int cbm_pipeline_complexity_recompute_store(cbm_store_t *store, const char *project);

/* Work counters for the importance pass (pass_importance.c). Deltas are read
 * by the complexity suite's linearity gate; never reset by the pass itself, so
 * nested/repeated runs compose. g_importance_name_visits counts same-name-group
 * member visits during distinct-file counting — the quantity that goes
 * superlinear if the per-distinct-name memoization is ever lost. */
extern _Atomic uint64_t g_importance_nodes;
extern _Atomic uint64_t g_importance_name_visits;
/* Rows rescored by the SQL-level store recompute. Lets a test prove the
 * closure-delta route actually took that path instead of passing vacuously. */
extern _Atomic uint64_t g_importance_store_rows;

/* Work counters of the infra resolvers, gated by the complexity suite:
 * candidate objects the K8s pass examines for references, selectors and
 * CRDs (pass_k8s.c), and candidate Go types / package dirs the operator pass
 * examines (pass_operator.c). Independent copies must grow them linearly. */
extern _Atomic uint64_t g_k8s_candidates;
extern _Atomic uint64_t g_op_candidates;
extern _Atomic uint64_t g_sh_candidates;
/* Targets, prerequisites and target-prerequisite pairs the Make dependency
 * drawing looked at (pass_shell.c sh_make_deps): linear in a rule line's
 * words plus its distinct pairs, however often a name is repeated. */
extern _Atomic uint64_t g_sh_make_pairs;

/* ── Incremental pipeline (pipeline_incremental.c) ───────────────── */

/* Run incremental re-index on an existing disk DB.
 * Classifies files by mtime+size, deletes changed nodes, re-parses changed
 * files, merges into disk DB. Returns 0 on success. */
int cbm_pipeline_run_incremental(cbm_pipeline_t *p, const char *db_path, cbm_file_info_t *files,
                                 int file_count, const cbm_file_hash_t *baseline_manifest,
                                 int baseline_count, bool force_full_on_mismatch);

/* The exact no-op test cbm_pipeline_run_incremental routes by, read-only on
 * an already opened generation: true when that generation is current for the
 * pipeline's mode and records exactly the baseline manifest. */
bool cbm_pipeline_incremental_generation_exact(cbm_pipeline_t *p, cbm_store_t *store,
                                               const cbm_file_hash_t *baseline_manifest,
                                               int baseline_count);

/* Exact semantic inputs for no-op/forced-full routing. The manifest contains
 * every discovered source plus repository controls actually consumed by
 * discovery, package mapping, path aliases, and extension overrides. */
#define CBM_SEMANTIC_INPUT_PREFIX ".codebase-memory/.semantic-input/"
#define CBM_SEMANTIC_INPUT_GIT_CONTEXT CBM_SEMANTIC_INPUT_PREFIX "git-context-v1"
#define CBM_SEMANTIC_INPUT_GLOBAL_CONFIG CBM_SEMANTIC_INPUT_PREFIX "global-extension-config-v1"
#define CBM_SEMANTIC_INPUT_PROJECT_CONFIG CBM_SEMANTIC_INPUT_PREFIX "project-extension-config-v1"
/* The path rule's inventory (include_path.h): the indexed files named like
 * what a path row's import names; present only when a file of a path-row
 * language is discovered. A changed set of such names, anywhere, routes the
 * run to a full index. */
#define CBM_SEMANTIC_INPUT_INCLUDE_LISTING CBM_SEMANTIC_INPUT_PREFIX "include-listing-v1"

int cbm_pipeline_build_semantic_manifest(const cbm_pipeline_t *p, const char *project,
                                         const char *repo_path, const cbm_file_info_t *files,
                                         int file_count, char **excluded_dirs, int excluded_count,
                                         const cbm_git_context_t *git_ctx,
                                         const cbm_userconfig_t *userconfig, cbm_file_hash_t **out,
                                         int *out_count);
void cbm_pipeline_free_semantic_manifest(cbm_file_hash_t *manifest, int count);
bool cbm_pipeline_semantic_manifests_equal(const cbm_file_hash_t *left, int left_count,
                                           const cbm_file_hash_t *right, int right_count);
/* Compare every manifest row except the git-context synthetic row on both
 * sides. The git-context row is metadata-only once file/config digests match. */
bool cbm_pipeline_manifests_equal_ignoring_git_context(const cbm_file_hash_t *left, int left_count,
                                                       const cbm_file_hash_t *right,
                                                       int right_count);
/* Copy the git-context row's sha256 from baseline into manifest in place so a
 * publish uses one consistent run-start git snapshot. Returns 0 on success,
 * -1 on invalid arguments or OOM. */
int cbm_pipeline_align_manifest_git_context(cbm_file_hash_t *manifest, int manifest_count,
                                            const cbm_file_hash_t *baseline, int baseline_count);
/* Log differing manifest rows (up to 8 sample paths) and return their count. */
int cbm_pipeline_log_manifest_diff(const char *reason, const cbm_file_hash_t *left, int left_count,
                                   const cbm_file_hash_t *right, int right_count);
/* Re-run discovery and hash its exact semantic inputs. Used at the publication
 * boundary so late additions/deletions cannot escape a frozen file list. */
int cbm_pipeline_build_fresh_semantic_manifest(cbm_pipeline_t *p, const char *project,
                                               cbm_file_hash_t **out, int *out_count);

/* Compatibility contract persisted in coverage metadata. Increment when a
 * graph/manifest semantic change makes prior exact-input indexes unsafe.
 *   4: C-family node identities changed. A preprocessor macro's QN ends in
 *      "#macro"; unscoped C/C++/Objective-C enumerators are `<scope>.<NAME>`
 *      (the enum name is no longer a segment); typedef names, anonymous-enum
 *      constants and macro-prefixed functions are nodes; a bodyless
 *      `struct X` is no node. An index written before this holds the old
 *      QNs for every unchanged file, so it is rebuilt in full once.
 *   5: doc-comment references became MENTIONS edges and doc_link_unresolved
 *      rows, and C# LSP surfaces carry the doc-link scope ("dl"); an index
 *      built before has neither, so it rebuilds once on upgrade.
 *   6: documents became link sources: Markdown, reStructuredText and AsciiDoc
 *      sections and PDF pages hold MENTIONS edges into the code, ADR records
 *      are nodes, and AsciiDoc files, PDFs and a Sphinx project's extra
 *      source suffixes are indexed. An index built before has none of this
 *      for its unchanged documents, so it rebuilds once on upgrade.
 *   7: SEMANTICALLY_RELATED changed: TF-IDF compares vocabulary, string
 *      properties are read with their escapes, admission is best-first and
 *      every edge carries "p"; doc_link_candidates holds doc section -> code
 *      candidates. An index built before has the old pairs and no
 *      candidates, so it rebuilds once on upgrade. Released together with
 *      7 (no release in between, so no number of its own): doc comments of
 *      Go, Java, Kotlin, Rust, Perl, TS/JS, PHP and C hold MENTIONS edges;
 *      diagrams are Diagram/DiagramElement nodes with DIAGRAM_ARROW edges;
 *      OpenAPI operations are Routes; a Markdown section's text keeps a
 *      diagram fence's labels instead of its syntax, and its candidates
 *      carry the p of its diagrams' kind family; a non-static file-scope
 *      C/C++/CUDA/ObjC function in a platform file or directory (foo_win.c,
 *      src/unix/) keeps its path QN and carries a `variant_key` property
 *      (its platform-neutral QN) that relates its platform variants.
 *   8: a file and the directory beside it with one stem (`pkg/foo.sh`,
 *      `pkg/foo/`) no longer share a QN (cbm_stem_marks_t): the Folder is
 *      spelled `proj.pkg.foo/`, or, where the directory is a Java/Go package,
 *      the file's Module is `proj.pkg.foo#sh`. The Module the Folder used to
 *      swallow is a node again. An index built before holds neither, so it
 *      rebuilds once on upgrade.
 *   9: a container's variable reaches its program: the EnvVar a container
 *      sets CONFIGURES {strategy:env_read} the readers of its name inside the
 *      files the container's image is built from (pass_envjoin.c); a K8s
 *      image reference says its container (USAGE {ref:image, container}) and
 *      a Dockerfile's Module its image's files (image_context, image_files,
 *      image_ignore). A workload or compose service CONNECTS_TO the Service
 *      its environment addresses (extract_k8s.c, pass_docker.c). A script's
 *      curl / wget HTTP_CALLS the Route of the URL it states (pass_shell.c).
 *      A kustomize patch OVERRIDEs the objects of its build it changes, its
 *      file an IMPORTS of the kustomization; a Resource keeps the version of
 *      its apiVersion and its labels; a kustomization DEPLOYS the charts it inflates
 *      (helmCharts); an object a namePrefix / nameSuffix renames has a
 *      variant Resource {ecosystem:kustomize} with its deployed name, which
 *      OVERRIDEs {via:namePrefix|nameSuffix} it (extract_k8s.c,
 *      pass_k8s.c). A Terraform reference
 *      USAGEs {ref, via:terraform}, from its block, the block of its module
 *      (directory) declaring it (one in depends_on: DEPENDS_ON), instead of
 *      the generic name matcher's USAGE / CALLS; a bare block label names
 *      its block like a quoted one; a module call with a local source
 *      IMPORTS its directory's Folder (the root: the Project) and module.X.Y
 *      USAGEs {ref:output} the output there; a .tfvars assignment OVERRIDEs
 *      {via:tfvars} the variable block of its own directory (or, inferred,
 *      of the nearest ancestor module declaring its names); a Terragrunt
 *      unit's include / read_terragrunt_config IMPORTS {via:terragrunt} the
 *      file it names, a dependency DEPENDS_ON the other unit; a
 *      kubernetes_* resource with a literal name is a Resource
 *      {ecosystem:terraform} its block DEPLOYS
 *      (pass_terraform.c, extract_unified.c, extract_defs.c); an Ansible
 *      playbook / task file IMPORTS {via:ansible} the playbooks, task files
 *      and roles its directives name, its tasks and handlers are Functions
 *      {source:ansible}, a notify CALLS {via:notify} the handlers it names,
 *      a kube / k8s task DEPLOYS {via:ansible} the template it applies
 *      (pass_ansible.c). An external Chart is keyed by its publisher URL.
 *      An index built before holds none of them, so it rebuilds once on
 *      upgrade.
 *  10: combine the platform variants, stem disambiguation and infrastructure
 *      layers above with unresolved-call evidence capture and its candidate
 *      index. Both upstream version 9 and this branch's earlier version 9
 *      lack part of these semantics, so unchanged files rebuild once.
 *  11: Python local defs and classes bind through their enclosing lexical
 *      scope, including app-factory route handlers. Published version 10
 *      predates this resolution, so unchanged files rebuild once on upgrade.
 *  12: repeated ATX and Setext Markdown headings use parent-qualified Section
 *      names only when distinct parent chains separate them. Unchanged bare names
 *      are preserved and dotted-name collisions are disambiguated before section
 *      references resolve. Old indices rebuild once so Section nodes, MENTIONS
 *      and diagram owners agree.
 *  13: a Next.js App Router route handler, the HTTP verb Function a route.ts
 *      / route.js under app/ or src/app/ exports, carries the route_path its
 *      directories name and HANDLES its Route (extract_nextjs.c). An index
 *      built before has none of these Routes for its unchanged route files,
 *      so it rebuilds once on upgrade.
 *  14: a config file REFERENCES_FILE the files it names: a Dockerfile's COPY
 *      and ADD sources {via:copy|add}, a compose service's bind mounts,
 *      env_file, configs and secrets, a Terraform block's file() family, a
 *      workflow's local actions and reusable workflows {via:uses}, a
 *      kustomization's generator files and configurations; and a Make rule
 *      DEPENDS_ON {via:prerequisite} the rules of its makefile that its
 *      prerequisites name (pass_docker.c, pass_ci.c, pass_terraform.c,
 *      pass_k8s.c, pass_shell.c). An index built before has none of these
 *      edges for its unchanged config files, so it rebuilds once on upgrade.
 *  15: a Scala object with a same-named class, trait or enum beside it is
 *      <Owner>#object and its members <Owner>#object.<m> (extract_defs.c,
 *      helpers.c cbm_scala_object_qn). An index built before holds one merged
 *      node for the type and its companion, so it rebuilds once on upgrade.
 *  16: a Terragrunt stack (terragrunt.stack.hcl) IMPORTS {via:
 *      terragrunt-stack} the Folder each unit / stack block's local source
 *      names and the file each include names, its locals resolving
 *      local.X; its reads IMPORTS {via: terragrunt} as a unit's
 *      (pass_terraform.c). An index built before holds none of them, so it
 *      rebuilds once on upgrade.
 *  19: Markdown Section ranges include their bodies (extract_defs.c: a
 *      Section ends before the next heading of equal or higher rank), so
 *      unchanged Markdown files rebuild once on upgrade.
 *  20: a proto rpc whose `google.api.http` option names a get / put / post /
 *      delete / patch path HANDLES that HTTP Route, as a decorator route does
 *      (extract_defs.c proto_http_route). An index built before holds none of
 *      them, so it rebuilds once on upgrade.
 *  21: a Rust request whose URL argument is an allowlisted URL-helper call
 *      (`make_url` / `build_url` on a literal or `format!` string) HTTP_CALLS
 *      {via: arg_url} the Route of the path after the helper's unknown base
 *      (extract_url_fold.c). An index built before has none of these edges
 *      for its unchanged Rust files, so it rebuilds once on upgrade.
 *  22: a Java file's on-demand imports (`import a.b.*;`, `import static
 *      a.B.*;`) are open imports: their IMPORTS edges carry local_name `*`,
 *      and a file's several on-demand imports with one target are one
 *      IMPORTS edge (extract_imports.c parse_java_imports). An index built
 *      before holds the last package or type segment there, one edge per
 *      import, so it rebuilds once on upgrade.
 *  23: Rust `generic_function` call nodes (turbofish calls such as
 *      `parse::<T>()`) now unwrap their `function` child during callee
 *      extraction (extract_calls.c), so their CALLS edges are present. An
 *      index built before omitted those call sites, so it rebuilds once on
 *      upgrade.
 *  24: Dart: a mixin's members are Methods of the mixin (extract_defs.c,
 *      extract_unified.c); local names and a member's parameters bind their
 *      scope (extract_usages.c, extract_unified.c); and a bare call in a
 *      member's body to the one Method of its name that the enclosing
 *      class-like declaration declares is proven to that method, strategy
 *      import_scope (site_bind.c). An index built before holds the name
 *      chain's edges for those calls and usages of locals as references, so
 *      it rebuilds once on upgrade.
 *  25: Scala: a file's calls are bound by Scala's scope rules from per-file
 *      scope facts (extract_scope.c, scope_closure.c, site_bind.c); a proven
 *      answer draws the CALLS edge with strategy import_scope, and a Scala
 *      file's surface row stores its scope facts (lsp_surface.c). An index
 *      built before holds the name chain's edges for those calls and no
 *      facts in its rows, so it rebuilds once on upgrade.
 *  26: Catch2 test macros are test Functions of C++ files (catch2 test
 *      preset): a TEST_CASE, SCENARIO or TEMPLATE_TEST_CASE body is a
 *      Function named after the macro and its first string argument, a
 *      TEST_CASE_METHOD body after its second, the calls inside a body are
 *      CALLS from that Function, and one unreadable TEST_CASE no longer
 *      declines the file's other tests (extract_defs.c, extract_unified.c,
 *      c_lsp.c, test_conventions.c). An index built before holds none of
 *      these Functions or their CALLS for its unchanged C++ test files, so it
 *      rebuilds once on upgrade. (The merges of 2026-12-10/11 that changed
 *      extraction or resolution without an entry of their own, #3295, #3282,
 *      #3189, #3196, #3257, #3274, #3192 and #3012, landed before version 25,
 *      whose rebuild already covers them.)
 *  27: Rust: a name a `use` binds is resolved through the node its IMPORTS
 *      edge names, not through the path as written (rust_lsp.c); a `use`
 *      never names a method, and two definitions of the name at one depth
 *      below the named module are no target (pass_pkgmap.c). An index built
 *      before holds the old IMPORTS targets and the calls that followed
 *      them, so it rebuilds once on upgrade.
 *  28: a Kotlin file's declared types resolve as a Java file's do (the
 *      Kotlin row of type_scope.c): a call typed by a project class's
 *      declared return, parameter or supertype type is an engine CALLS edge
 *      through its identity, read by kotlinc's rules (a class's own name,
 *      fully qualified names, explicit imports over the own package, no
 *      equals call for a comparison with null); a supertype of several
 *      segments keeps every one (`: a.b.Base()` no longer names `a`), and a
 *      nullable parameter's type is its user type (extract_defs.c). An index
 *      built before holds the edges and texts of the version before for its
 *      unchanged Kotlin files, so it rebuilds once on upgrade.
 *  29: C/C++/CUDA: an out-of-line definition, namespaced or not, belongs to
 *      its class, a member call never binds a free function, the name
 *      fallback stays off system headers, type names and foreign fields, an
 *      include of a source file targets that File, and `auto` is typed from a
 *      member template's explicit arguments (extract_defs.c,
 *      extract_unified.c, c_lsp.c, registry.c, pass_pkgmap.c). C, C++, CUDA,
 *      Objective-C and C#: a class member below 16 conditional blocks is
 *      extracted, and so is every method of an Objective-C implementation
 *      (extract_defs.c). Rust: a std-rooted path never binds a same-named
 *      local function, the package's own crate and its in-tree path
 *      dependencies are the project's, and a std trait's fully qualified call
 *      reaches the receiver's impl (rust_lsp.c, rust_cargo.c). Go: a grouped
 *      `var ( ... )` declares Variables, a local shadows an imported
 *      package's name, non-test code never CALLS into a _test.go file, and a
 *      sarama consumer group ID is no topic (extract_defs.c, go_lsp.c,
 *      registry.c, extract_calls.c). JS/TS/TSX: calls to returned functions,
 *      callbacks and loaded modules keep their lexical and module origin, a
 *      destructured require binds by member, calls in a nested index file
 *      keep their component or method as caller, a namespace import names its
 *      module and a named-import class its static members, only a true getter
 *      is read as its value and no setter shadows it, a constructor's option
 *      callbacks bind no call by name alone, a literal fetch / axios `method`
 *      gives the Route its verb, a referenced tsconfig's path aliases apply
 *      to its own project, and a stylesheet beside a same-stem script takes
 *      `#ext` (extract_usages.c, extract_imports.c, extract_defs.c,
 *      extract_calls.c, ts_lsp.c, registry.c, path_alias.c, pass_pkgmap.c).
 *      OCaml: an enclosing module's binding is visible from the line its
 *      `let` is written on, and a `let rec` sees itself (registry.c). C#
 *      class fields and return types past 512 walk nodes, and PHP classes,
 *      traits and enums past 256, are read (cs_lsp.c, php_lsp.c); VB.NET
 *      parses the statements, queries and REM lines it left as errors (vbnet
 *      parser.c); a Spring mapping path without a leading slash is a Route
 *      (extract_defs.c); a Kotlin or Java test file TESTS_FILE its production
 *      file, and spec and test packages under src/main are production
 *      (helpers.c, pass_tests.c). C/C++: a call through a lower-case scope
 *      that names a namespace the index has seen binds only a candidate under
 *      that namespace, a std:: call binds a project definition only in std or
 *      its reserved inline namespaces, and a call through a namespace alias
 *      is named by its target (extract_calls.c, registry.c). Python: an
 *      import inside a def binds in that def's scope only, from the statement
 *      on (extract_imports.c, py_lsp.c, pass_semantic.c, registry.c). C#: a
 *      generic type's QN carries its arity (Box`1), so Box and Box<T> are two
 *      types, and its references, bases and doc comments name it so; a plain
 *      name binds only the framework types (extract_defs.c,
 *      extract_unified.c, cs_lsp.c, doc_links_cs.c). F#: a type's members are
 *      Methods that own their calls, an auto-property is named by its
 *      property, and a member call named like a member every .NET value has
 *      (ToString, Equals, Dispose, Add, ...) binds no project member by a
 *      name guess (extract_defs.c, extract_unified.c, registry.c). Svelte: a
 *      call or usage a component's markup writes (attribute values, `{...}`
 *      tags, `{#if}` conditions, `{#each}` collections) is the component's,
 *      except a name an enclosing block binds, and a markup usage reaches only
 *      what the component's <script> declares at its top level (in an
 *      index.svelte too) or imports (extract_imports.c). An index built before
 *      holds the previous nodes, QNs and edges for its unchanged files, so it
 *      rebuilds once on upgrade. (The merges after version 28 that changed
 *      extraction or resolution: #3331, #3430, #3458, #3440, #3404, #2453,
 *      #3383, #3385, #3442, #3417, #3410, #3409, #3432, #3431, #3361, #3447,
 *      #3389, #3414, #3419, #3321, #3376, #3433, #3368, #3377, #3382, #3311,
 *      #2976, #3357, #3319 and #3443.)
 *  30: C++: `Widget w(size);`, whose argument names a local, a parameter or a
 *      data member, declares a variable constructed from it, not a function:
 *      the variable is typed and its constructor call recorded, so the calls
 *      through it bind (c_lsp.c). With several workers, a constructor row no
 *      longer stands in for a call site when the parallel route decides
 *      whether a C, C++ or CUDA file needs the cross-file run
 *      (pass_parallel.c). An index built before holds the old edges for its
 *      unchanged files, so it rebuilds once on upgrade.
 *  31: a name an index file (index.ts, index.svelte, index.php, index.py,
 *      ...) uses without a receiver binds that file's own definition: the
 *      same-module lookup also searches the scope those definitions are
 *      named under (the directory) and takes only what that index file made,
 *      in the caller's language, on a node in that very file; a reference in
 *      an index file is never sourced from another file's Module node whose
 *      QN one of its definitions shares (helpers.c, fqn.c, registry.c,
 *      pass_calls.c, pass_usages.c, pass_semantic.c, pass_parallel.c,
 *      pass_definitions.c, pass_lsp_cross.c, pipeline_incremental.c). An
 *      index built before holds the old targets and sources for its
 *      unchanged index files, so it rebuilds once on upgrade.
 *  32: Visual Basic 6 files (.bas, .cls, .frm, .ctl, .dsr, .pag, chosen by
 *      their content) are indexed as VB6: classes, procedures, properties,
 *      variables; a bare or `Me.` call binds the class module's own member
 *      first, a reference into the caller's own file stands, names meet
 *      their definitions without the type character, and `Implements`
 *      names the nearest class; a built-in written with a type character or
 *      called with arguments binds no property or scalar of that name, a
 *      local or parameter is no member, and a declaration is no usage of
 *      itself (language.c, extract_defs.c, extract_calls.c, extract_usages.c,
 *      extract_semantic.c, registry.c, pass_calls.c, pass_usages.c,
 *      pass_parallel.c, pass_pkgmap.c, doc_links_md.c). An index built before
 *      holds these files under another language or none, so it rebuilds once
 *      on upgrade.
 *  33: VB.NET: a member call, read or write binds through its receiver's
 *      declared type (a local, parameter, field or module global, the cast
 *      or New of an initializer, a chain through the members of that type)
 *      and the nearest owner up the Inherits chain, the Inherits of all parts
 *      of a Partial Class joined, never a candidate in a language VB.NET
 *      cannot call (a VB6 class); an <Extension()> answers a receiver whose
 *      type evidences it, or by name where the hierarchy leaves the index,
 *      never for a project type the receiver cannot be; a module global
 *      counts only when Public or Friend and unambiguous, and a local
 *      declared without a type shadows it; escape brackets are dropped from
 *      declared names, callees and receivers (extract_calls.c,
 *      extract_defs.c, extract_usages.c, extract_semantic.c, helpers.c,
 *      graph_buffer.c, registry.c, pass_calls.c, pass_usages.c,
 *      pass_parallel.c, lsp_surface.c). An index built before holds the old
 *      targets and the bracketed names for its unchanged VB.NET files, so it
 *      rebuilds once on upgrade.
 *  34: C++: a base class names the type the derived class sees: the shared
 *      C/C++ registry resolves it once, from the derived class's scopes
 *      innermost first, to its own file's type or to the one C++ type that
 *      scope names in the project (`class Memory : public detail::Buffer`,
 *      Buffer in another header), so a call through the derived class binds
 *      the base's method; a base two files declare, a bare name at the
 *      global scope, a C type and a name only a `using` brings in stay as
 *      written (c_lsp.c). An index built before holds the old targets for
 *      its unchanged C++ files, so it rebuilds once on upgrade.
 *  35: JavaScript and TypeScript: a function or arrow assigned anonymously to
 *      `module.exports` at the top of a file is a Function named
 *      <module_exports> in that file, which owns the calls in its body, and a
 *      bare call through a whole-module `require` (or default import) of that
 *      file binds it (extract_defs.c, helpers.c, cbm.c, registry.c,
 *      pass_calls.c). An index built before holds no such node and credits
 *      those calls to the Module for its unchanged files, so it rebuilds once
 *      on upgrade.
 *  36: Python: the parallel route resolves calls with the sequential
 *      route's import reach; a bare call never binds a method by a name
 *      guess; a local imported twice binds its runtime import on both
 *      routes; an IRIS class call binds only a method of the class it
 *      names. The definitions of an index file (index.py, index.cls,
 *      index.vb) bind their own class members (pass_lsp_cross.c,
 *      pass_parallel.c, pass_calls.c, registry.c, py_lsp.c). An index built
 *      before holds the old targets for its unchanged files, so it rebuilds
 *      once on upgrade.
 *  37: VB.NET: a call on a well-known framework type (List, Dictionary,
 *      HashSet, Queue, Stack) that names one of that type's own members no
 *      longer binds a project extension of the same name (registry.c). An
 *      index built before holds the old targets for its unchanged files, so
 *      it rebuilds once on upgrade.
 *  38: Rust: a struct field's type is resolved through the imports of the
 *      file that declares it, so a call through the field binds the method
 *      of that type in another module or crate; a generic function's return
 *      type is inferred from the call's arguments, its signature read
 *      through the declaring file's imports (extract_defs.c, rust_lsp.c,
 *      pass_lsp_cross.c, pass_pkgmap.c). An index built before holds the old
 *      targets for its unchanged files, so it rebuilds once on upgrade.
 *  39: Rust with one worker: a call through a receiver variable binds the
 *      type the variable's name points to, as with many workers
 *      (pass_calls.c, pass_parallel.c). VB.NET: in `Dim a, b, ... As T`
 *      every name gets the type, however long the list (extract_defs.c). An
 *      index built before holds the old targets and types for its unchanged
 *      files, so it rebuilds once on upgrade.
 *  40: gRPC: a client call's Route is keyed by the service its generated
 *      client names, without the project and package path in front of it, so
 *      it equals the Route the .proto declares (pass_parallel.c). An index
 *      built before holds the old keys for its unchanged files, so it
 *      rebuilds once on upgrade.
 *  41: Rust: a call through a field typed by a wrapper (`Arc<T>`, `Box<T>`,
 *      `&T`) binds the method of the inner type, read through the declaring
 *      imports; a type the module declares shadows a prelude name, and
 *      RefCell and Cell do not dereference (extract_defs.c, rust_lsp.c,
 *      pass_lsp_cross.c). SQL: CREATE PROCEDURE is a Function definition and
 *      the scope of the calls in its body (extract_defs.c). An index built
 *      before holds the old targets and definitions for its unchanged files,
 *      so it rebuilds once on upgrade.
 *  42: C++: a class whose body holds a macro between #if and #endif keeps
 *      its class and method definitions instead of free functions (cbm.c). A
 *      method defined outside the folder of the header that declares its
 *      class is found through the class the caller knows, decided once over
 *      the whole project (c_lsp.c, pass_lsp_cross.c). An index built before
 *      holds the old definitions and targets for its unchanged files, so it
 *      rebuilds once on upgrade.
 *  43: A call whose first answer names the caller itself reaches another
 *      target only through an import, a path, the scope rules or the
 *      receiver's type, never by its bare name, with one worker as with many
 *      (pass_calls.c, pass_parallel.c, registry.c). An index built before
 *      holds the old targets for its unchanged files, so it rebuilds once on
 *      upgrade.
 *  44: C#: a local typed by a call with written type arguments
 *      (`var w = reg.Get<Widget>()`) takes the type argument where the
 *      method returns its own type parameter, so calls on it bind that
 *      type's methods (extract_defs.c, cs_lsp.c, pass_lsp_cross.c). An index
 *      built before holds the old targets for its unchanged files, so it
 *      rebuilds once on upgrade.
 *  45: C++: a line comment inside a macro call no longer hides the rest of
 *      the expansion, so a class behind such a call keeps its members
 *      (preprocessor.cpp). A bare call bound by name alone onto the method
 *      of a class the caller is not part of loses its edge where the caller,
 *      the class and their lines parsed clean (cbm.c, extract_defs.c,
 *      registry.c). An index built before holds the old definitions and
 *      targets for its unchanged files, so it rebuilds once on upgrade.
 *  46: gRPC: a Route is keyed by the service's full proto name where the
 *      .proto or the generated Go client tells its package, and a call that
 *      does not know it reaches the service only when one has that name
 *      (extract_defs.c, cbm.c, pass_parallel.c, pass_route_nodes.c). An index
 *      built before holds the short keys, so it rebuilds once on upgrade.
 *  47: Go: a selector call on a type or package outside the project is no
 *      longer bound to a project definition by its name alone
 *      (cbm_pipeline_go_name_guess_foreign). An index built before keeps such
 *      CALLS edges for its unchanged files, so it rebuilds once on upgrade.
 *  48: Rust: an import, a call or a function value whose path goes through a
 *      `pub use` item reaches the function that item re-exports, under its
 *      own name or another (rust_scope.h, pass_pkgmap.c, rust_lsp.c). A path
 *      that an import of another module closes (private, a cycle, another
 *      crate's item) takes no function by name instead. A pattern binds after
 *      what it is matched against (`let x = x();`, the value of an `if let`,
 *      a `for` iterator; a match arm binds with the matched value's type), and
 *      a path through a type (`Type::new`) is left to the per-file pass. An
 *      index built before holds the old targets for its unchanged files, so it
 *      rebuilds once on upgrade.
 *  49: The Route of a gRPC call whose client type a language engine knows is
 *      named after that type, not after the variable (emit_grpc_edge). An index
 *      built before keeps the old keys for its unchanged files.
 *  50: Go: a call on a generated gRPC client whose package lies outside the
 *      project gets its GRPC_CALLS edge, by the client's type (go_lsp.c,
 *      pass_parallel.c). An index built before lacks these edges for its
 *      unchanged files, so it rebuilds once on upgrade.
 *  51: gRPC: a service without a package has a full Route key of its own
 *      (__grpc__.<Service>/<Method>), so the short key only means that the
 *      call's package is not known (pass_parallel.c, pass_route_nodes.c). An
 *      index built before mixes the two, so it rebuilds once on upgrade.
 *  52: Go: a method that serves a gRPC rpc HANDLES its Route
 *      (create_grpc_handles). An index built before lacks the edges and the
 *      services on the structs they need, so it rebuilds once on upgrade.
 *  53: Go: go-kit's grpc.NewClient makes a GRPC_CALLS edge to the rpc it names
 *      (extract_calls.c, extract_defs.c, cbm_pipeline_emit_go_kit_grpc). An
 *      index built before has none for its unchanged files, so it rebuilds once
 *      on upgrade.
 *  54: gRPC, GraphQL and tRPC calls get their own edges in a project indexed
 *      by one worker or of at most 50 files too (pass_calls.c), and a call of
 *      a gRPC client's constructor keeps its CALLS edge in a larger one
 *      (pass_parallel.c). An index built before lacks these edges for its
 *      unchanged files, so it rebuilds once on upgrade.
 *  55: C++: a function defined as `ns::f()` in a file that does not open
 *      `ns` is a Function, not a Method, when a file it includes, directly or
 *      through other files, opens the namespace (pass_definitions.c); each
 *      file's surface row stores the namespaces it opens (lsp_surface.c). An
 *      index built before holds the old labels and no namespaces for its
 *      unchanged files, so it rebuilds once on upgrade.
 *  56: C++: an export macro may end in one underscore (`GTEST_API_`), and a
 *      definition whose namespace the first parse lost around an export-macro
 *      class gets it back (`testing.internal.X`, not `testing.X`), with no
 *      Function left beside the class (preprocessor.cpp, cbm.c). An index
 *      built before holds the old names for its unchanged files, so it
 *      rebuilds once on upgrade.
 *  57: TypeScript and TSX: both parsers are regenerated from the shared
 *      grammar source with three rules: a tagged template with type
 *      arguments (db<Row[]>`...`) is a call of its tag; a call whose type
 *      argument is `typeof import(...)` stays a call
 *      (f<typeof import('./x')>()); an import type is a primary type, so
 *      an array of one (import('./x').T[]) parses in a type argument
 *      (typescript/parser.c, tsx/parser.c). An index built before holds
 *      these files as partial parses that miss the call at the error, so
 *      it rebuilds once on upgrade.
 *  58: JSON, Rust and C++: json is upstream's newer parser, where an
 *      exponent may carry a plus sign (3.4e+38); rust accepts an attribute
 *      before any tuple element ((a, #[cfg(x)] b)); cpp accepts the explicit
 *      instantiation of a class template (template struct Bar<&f>;)
 *      (json/parser.c, rust/parser.c, cpp/parser.c). An index built before
 *      holds these files as partial parses that miss what the error took,
 *      so it rebuilds once on upgrade.
 *  59: CSS and PowerShell: css accepts a named container query
 *      (@container sidebar (max-width: 760px)) and Tailwind's
 *      @custom-variant dark (&:is(.dark *)); (css/parser.c, css/scanner.c);
 *      powershell is upstream's v0.26.6 (bare -- and - native arguments,
 *      --opt=value, comma lists) plus -cin, -cnotin, -iin and -inotin
 *      (powershell/parser.c, powershell/scanner.c). An index built before
 *      holds these files as partial parses that miss what the error took,
 *      so it rebuilds once on upgrade.
 *  60: an update re-parses the files that write edges onto a node it
 *      re-creates (the header that shares a source's Module node, the files
 *      holding a re-created type's methods, Go not yet; store.c partner
 *      files), and reads the methods of unchanged bases for OVERRIDE
 *      (pass_semantic.c, stand-in edges). An index that went through updates
 *      before can lack such USAGE, DEFINES_METHOD and OVERRIDE edges, so it
 *      rebuilds once on upgrade.
 *  61: Go: an update reads the method sets of unchanged interfaces
 *      (pass_semantic.c, stand-in edges), so a type it re-creates keeps its
 *      IMPLEMENTS and OVERRIDE edges to them. An index that went through
 *      updates before can lack those edges, so it rebuilds once on upgrade.
 *  62: C++: a default argument may be an empty braced list
 *      (void f(Options o = {})), and a function with an rvalue reference
 *      parameter like that is a Function (cpp/parser.c). An index built
 *      before holds these files as partial parses, so it rebuilds once on
 *      upgrade.
 *  63: an update resolves every closure against the shared cross-LSP
 *      registries of its languages, as a full build does, instead of a
 *      per-file view of each file's own imports (pipeline_incremental.c),
 *      and re-parses the other method files of a re-created Go type
 *      (store.c). An update before could miss typed calls in C#, PHP and Go
 *      (a member typed through a sibling file's import), so an index that
 *      went through updates rebuilds once on upgrade.
 *  64: Scala: a named infix call (`xs contains n`) is recorded as the method
 *      call it stands for (`xs.contains`), so its receiver is judged as the
 *      dotted form's is: a value nothing ties to a class of the project no
 *      longer binds one of several members of that name, an object's member
 *      is proven, and a call on another object is no self-recursion
 *      (extract_calls.c). An index built before holds the old edges for its
 *      unchanged Scala files, so it rebuilds once on upgrade.
 *  65: Python: an import never takes a member of a class (a method, a nested
 *      class) by its bare name. Where the package lies below src/ or lib/,
 *      `from pkg import f` and the calls of f reach the module-level f
 *      instead of a method f (pass_pkgmap.c). An index built before holds
 *      the old targets for its unchanged files, so it rebuilds once on
 *      upgrade.
 *  66: Rust: more receivers have a type. A `match` used as a value has the
 *      type of its first arm that does not diverge, read with the arm's
 *      pattern bound; `x.name` without a call is the field even when a method
 *      has that name, also through a lock guard; the types of a signature are
 *      read through its file's imports, to the project types they name, as
 *      those of a field are; a bare call that no
 *      import explains has the type of the one function of that name in its
 *      crate; and a call in an `impl` block away from its type is joined to
 *      its caller (rust_lsp.c, pass_lsp_cross.c). A field named like a method
 *      of its type in the same file is fenced as `<Owner>.<name>#field`, so
 *      both nodes exist (extract_defs.c, registry.c). An index built before
 *      holds the old targets for its unchanged files, so it rebuilds once on
 *      upgrade.
 *  67: Rust: the IMPLEMENTS edge of an `impl Trait for Type` outside the
 *      type's file names the file it stands in (`impl_file`), and an update
 *      that re-creates the type re-parses that file (pass_semantic.c,
 *      store.c). An update before lost the edge, and the OVERRIDE edges that
 *      rest on it, so an index built before rebuilds once on upgrade.
 *  68: Python: `import pkg` and `from pkg import mod` reach the package also
 *      where it lies below src/ or lib/ or is declared by a manifest, so
 *      `pkg.f()` binds what the package exports as f and an object made
 *      through it has its type (pass_pkgmap.c, pass_lsp_cross.c, py_lsp.c). A
 *      call on a module is no longer bound to a method by its name
 *      (pass_calls.c, pass_parallel.c). An index built before holds the old
 *      targets for its unchanged files, so it rebuilds once on upgrade.
 *  69: every Folder has the CONTAINS_FOLDER edge from its parent. The first
 *      subfolder met in a folder without earlier files had none (pipeline.c,
 *      create_folder_chain). Updates keep these edges as stored, so an index
 *      built before rebuilds once on upgrade.
 *  70: the discovered files are sorted by the bytes of their relative path
 *      (discover.c, file_list_order). Before, they came as the file system
 *      lists a directory, and the first of several equal candidates (a method
 *      of that name, a file of an imported package) depended on it. An index
 *      built before may hold another choice than a build of the same tree
 *      now, so it rebuilds once on upgrade.
 *  71: Go: a declared type from outside the project keeps the import path the
 *      declaring file gives it (type_scope.c), so a call on it is no longer
 *      bound by name where the project has a type of the same name. An
 *      interface from outside the project is not answered by its one
 *      implementer in the project. An index built before keeps such CALLS
 *      edges for its unchanged files, so it rebuilds once on upgrade.
 *  72: Python: a request on an object of an HTTP library's client class is an
 *      HTTP_CALLS edge, no longer the registration of a route (py_lsp.c). An
 *      index built before keeps the registration for its unchanged files, so
 *      it rebuilds once on upgrade. A test's request to a route the project
 *      serves is a TESTS edge too, in every language (pass_tests.c).
 *  73: Python: a call on a gRPC Servicer, the serving side, is a plain CALLS
 *      edge and no GRPC_CALLS to a service named after the class
 *      (pass_parallel.c). An index built before keeps such edges for its
 *      unchanged files, so it rebuilds once on upgrade.
 *  74: Python: a call of a method of a gRPC client, <Service>Stub of a
 *      *_pb2_grpc module, gets its GRPC_CALLS edge (py_lsp.c,
 *      cbm_pipeline_emit_grpc_stub), to a Route with a module key when the
 *      generated file is not in the project (cbm_grpc_protos_t). An index built
 *      before lacks these edges for its unchanged files, so it rebuilds once on
 *      upgrade.
 *  75: Python: a method of a class whose base is a generated <Service>Servicer
 *      HANDLES the Route of its rpc (create_grpc_handles). An index built before
 *      lacks the edges and the services on the classes they need, so it rebuilds
 *      once on upgrade.
 *  76: an update takes the first of several equal candidates by path too, as a
 *      full index does: it registers the kept and the re-parsed definitions,
 *      and the files of a package, in the order of the paths
 *      (pipeline_incremental.c, registry.c, pass_pkgmap.c). Before, it took the
 *      stored order, which differs from run to run, and the re-parsed files
 *      last or first. An index that went through updates may hold those
 *      choices, so it rebuilds once on upgrade.
 *  77: Go: a call to a method an interface has from an interface it embeds
 *      leads to its declaration there (go_lsp.c, extract_defs.c). An index
 *      built before lacks those calls for its unchanged files, so it rebuilds
 *      once on upgrade.
 *  78: Go: the HANDLES edge of a gRPC server whose generated code is in another
 *      module keeps the import path of that code (pass_route_nodes.c), which
 *      tells two services of one name apart across projects. An index built
 *      before lacks it for its unchanged files, so it rebuilds once on upgrade.
 *  79: Go: a gorilla/mux chain (`r.Path("/x").Methods("POST").Handler(h)`)
 *      registers its Route with the chain's methods and the prefix of its
 *      subrouters, and its path is no longer read as a request
 *      (extract_calls.c, pass_calls.c, pass_parallel.c, registry.c). An index
 *      built before lacks those Routes for its unchanged files, so it rebuilds
 *      once on upgrade.
 *  80: Python: in the project of an HTTP library a call on its client class
 *      reaches the project's own method (`httpx.Client().get(url)` in httpx;
 *      pass_lsp_cross.c, pxc_is_py_external). An index built before lacks those
 *      calls for its unchanged files, so it rebuilds once on upgrade.
 *  81: the fingerprint of a very wide function body (more than 2047 syntax
 *      nodes waiting at once) covers its first statements too (minhash.c): its
 *      SIMILAR_TO and SEMANTICALLY_RELATED edges can change. An index built
 *      before holds the old fingerprint for its unchanged files, so it rebuilds
 *      once on upgrade.
 *  82: C# and VB.NET: a declaration with more than 16 attribute lists keeps
 *      the attributes behind the sixteenth too (extract_defs.c): decorators,
 *      ASP.NET routes and the <Extension()> marker. An index built before
 *      lacks them for its unchanged files, so it rebuilds once on upgrade.
 *  83: the CALLS edge of a route registration names its handlers, so that an
 *      update knows which file a HANDLES edge comes from (pipeline_delta.c,
 *      cbm_delta_unlink_handlers). An index built before lacks the names and
 *      may hold Routes of changed paths, so it rebuilds once on upgrade.
 *  84: Python: a package keeps the names its __init__.py imports although a
 *      statement after them runs code (`logger = getLogger()`, a class with a
 *      base, `__all__ = a + b`), if nothing in the module can take the name
 *      away (extract_imports.c, "Imports that keep their name"). So
 *      `httpx.Client()` and `models.CharField()` reach their definitions, and
 *      an object made that way has its type. An index built before holds the
 *      old targets for its unchanged files, so it rebuilds once on upgrade.
 *  85: JavaScript and TypeScript: a named import through a file that only
 *      re-exports the name (`export * from './button'`,
 *      `export { X as Y } from './x'`, `import { X } from './x'; export { X }`)
 *      reaches the definition behind it, over any number of files, and a
 *      re-export statement has one IMPORTS edge per exported name instead of one
 *      for the statement. The edge of an import that binds no name says so
 *      (`binds`), and the stored scope of a file also lists the names an
 *      exported pattern binds, which exports are types only and whether there
 *      is an export line that could not be read
 *      (extract_imports.c, doclink_ts.c, pass_pkgmap.c, pass_lsp_cross.c,
 *      pass_calls.c); its surface row has a fingerprint of what it declares
 *      (lsp_surface.c). An index built before holds the old
 *      targets and edges for its unchanged files, so it rebuilds once on
 *      upgrade.
 *  86: Java and Kotlin: an import goes to the file that declares the imported
 *      name, not to the first file of its package, and a package the project
 *      does not declare gives no edge instead of a guess by name
 *      (pass_pkgmap.c). The calls that rest on the imports change with them.
 *      An index built before holds the old edges for its unchanged files, so
 *      it rebuilds once on upgrade.
 *  87: Java and Kotlin: a name in a class is a member of that class, of its
 *      bases or of the classes around it before it is one of a class the file
 *      imports (registry.c, cbm_registry_resolve_own_member), and its base is
 *      a class nested beside it before one of that name elsewhere. An index
 *      built before links uses and writes of a class's own fields, and such
 *      bases, to other classes, so it rebuilds once on upgrade.
 *  88: a Java or Kotlin import makes a candidate reachable by whole segments of
 *      its name (registry.c, is_import_reachable): importing `p.Order` no longer
 *      prefers the members of `p.OrderItem`. An index built before holds such
 *      picks for its unchanged files, so it rebuilds once on upgrade.
 *  89: Kotlin, sequential route: a call follows the import to the declaration
 *      it names (pass_lsp_cross.c, cbm_pxc_build_calls_import_map), and a Java
 *      import of a class not named like its file reaches the members of that
 *      class. An index built before may hold calls to a namesake, so it
 *      rebuilds once on upgrade.
 *  90: Java and Kotlin imports reach the .proto a class is generated from, a
 *      Groovy class and the class of a Kotlin file's functions (NamesKt); a
 *      comment behind a Kotlin import is no part of the name (pass_pkgmap.c,
 *      extract_imports.c). An index built before lacks these imports and the
 *      packages of the .proto and Groovy files, so it rebuilds once on upgrade.
 *  91: JavaScript: an untyped parameter that every call in the file gives an
 *      array of strings, numbers or booleans has that type (ts_lsp.c), so a call
 *      of `map` on it is one of the language and no longer listed as unresolved.
 *      An index built before lists those calls for its unchanged files, so it
 *      rebuilds once on upgrade.
 *  92: unchanged files read differently: a Ruby class reopened in another
 *      package root finds the methods of its defining record
 *      (ruby_lsp.c), a union of unions keeps all its members
 *      (type_rep.c), a bash file is read past a heredoc that stands before an
 *      opened block (cbm.c), a Dart typedef is a Type node (extract_defs.c),
 *      a long IRIS property parameter ends where its text ends
 *      (iris_export_xml.c), and a C++ namespace alias after the sixteenth of
 *      its file is followed (extract_calls.c). An index built before lacks these for its
 *      unchanged files, so it rebuilds once on upgrade.
 *  93: sequential route: a call with an API path in its arguments gets the
 *      Route and "via":"arg_url" HTTP_CALLS edge the parallel route gives it,
 *      and a route registration's path is read as the parallel route reads it
 *      (`include_router(r, prefix="/api")`; pass_calls.c, #2848). An index
 *      built before on that route lacks them, so it rebuilds once on upgrade.
 *  94: a Kotlin file whose class reaches itself as a supertype is indexed
 *      (kotlin_lsp.c, #3639), a C# interpolation hole after an escaped brace is
 *      read (c_sharp/scanner.c, #1801), and a call in a nested Java block has
 *      one record (java_lsp.c). An index built before lacks the first two for
 *      its unchanged files, so it rebuilds once on upgrade.
 *  95: Perl `use` and `require` lead to the file of the module
 *      (extract_imports.c, include_path.c, #2949), a Kotlin interface is an
 *      Interface node (extract_defs.c, #1557), and a method records its
 *      parameter names (#514). An index built before lacks these for its
 *      unchanged files, so it rebuilds once on upgrade.
 *  96: Python calls: super() reaches a base class of another file and is no guess
 *      (#3609), a guess by name does not lead into tests or to another class
 *      than the one named (#3592), every elif and else clause is walked with
 *      types (#3591), as is the body of a lambda (#3612), and more values have a
 *      type: a parameter written through its module (`models.User`) or with
 *      dishka's FromDishka (#3593), an imported variable of a module (#3608), a
 *      result declared as `X | None` (#3610) and an attribute typed by the type
 *      argument of a library class (#3611) (py_lsp.c, extract_defs.c,
 *      registry.c, pass_lsp_cross.c). An index built before holds the old calls
 *      for its unchanged files, so it rebuilds once on upgrade.
 *  97: an `unresolved_calls` coverage row is stored in a compact form whose
 *      header names the callees and candidates of the sites past the row's
 *      limit (store/coverage_detail.c), so a row cut at its limit no longer
 *      yields the empty "may be any" candidate (unless those names outgrow
 *      their own budget). An index built before keeps that candidate for its
 *      unchanged files, and an older build would read a compact row's sites
 *      as that candidate, so the index rebuilds once on upgrade and on
 *      downgrade.
 *  98: C# calls: the members of a type in another file have their types (#3598),
 *      a nested type keeps the outer one in its name (#3681), a base class is
 *      found with the usings of the file that names it (#3682), and a method
 *      that cannot take the arguments of a call is not its target (cs_lsp.c,
 *      extract_defs.c, pass_lsp_cross.c). An index built before holds the old
 *      names and calls for its unchanged files, so it rebuilds once on upgrade.
 *  99: TypeScript: a member declared without a body (an interface's method
 *      signature, an abstract method, a method signature of an ambient
 *      class) is a Method node of its container, marked `generated:
 *      signature` and typed only: a call through a receiver of the
 *      container's type binds it, no name strategy and no lookup by name
 *      answers with it, and the member that implements it OVERRIDEs it
 *      (extract_defs.c, ts_lsp.c, pass_semantic.c). An update seeds its
 *      registry from the stored nodes of the files it does not re-extract,
 *      and an index of a lower version lacks these nodes for them, so it
 *      rebuilds once on upgrade.
 *  100: an import binds the names that the file writes: every module of a Python
 *      `import a, b` (#3717), a C# using alias and a using inside a namespace
 *      (#3730), every name of a Julia list (#3731), a Go package behind `/v2`
 *      (#3718), a Kotlin and a Haskell alias (#3735, #3736). Values of a Go
 *      declaration with several names (#3708), a PHP union type with a vendor
 *      class (#3716) and a Rust iterator over a slice (#3733) keep their types.
 *      An index built before lacks these for its unchanged files, so it
 *      rebuilds once on upgrade.
 *  101: PHP: `f()` has no edge to a method and `$x->m()` / `X::m()` none to a function of
 *      the name, so a builtin such as count() does not reach a method count
 *      (extract_calls.c, registry.c). An index built without this holds such
 *      edges for its unchanged files, so it rebuilds once on upgrade.
 *  102: Java: `this.x` is the field and never a parameter or local of the name
 *      (#3709), a call goes to an inherited overload when the nearer class has
 *      none of that number of arguments (#3695), and pattern variables have
 *      their types (#3721). An index built before holds other edges for its
 *      unchanged files, so it rebuilds once on upgrade.
 *  103: TypeScript and JavaScript: an import is the definition it names under
 *      any name and through any number of files, as a call, an element, a type,
 *      a base class, a decorator or a value (#3522, #3600), and one that binds
 *      no name is none. A bare call of a global has no edge to a method of the
 *      name (#3680), nor `Logger.create()` to a function beside the class
 *      Logger. `<Ns.Part />` uses or calls the definition that Ns names, also
 *      outside of functions, and nothing by its last name alone. An axios
 *      client has its base URL from static expressions (#3597). An index built
 *      before holds other edges for its unchanged files, so it rebuilds once on
 *      upgrade.
 *  104: a file test_* below a source folder is no test because of its name
 *      (#3602): src/mcp/test_impact.c is code about tests. Its definitions
 *      lose is_test and get their TESTS edges; Python keeps the prefix
 *      everywhere, and other languages keep it outside src/ (helpers.c,
 *      pass_tests.c). And a Function or Method node holds orm_call_in_loop,
 *      the number of its calls in the body of a loop that look like a
 *      database query by receiver and method (#600, #3690) (cbm.c,
 *      extract_unified.c). An index built before lacks both for its
 *      unchanged files, so it rebuilds once on upgrade.
 *  105: JS and TS: an object member that shares its name with a later one of its
 *      file is a node of its own (`<QN>#callback<n>`, extract_defs.c) and the
 *      caller of the calls in its body; a call in a named function inside a class
 *      member belongs to that member (extract_unified.c). An index built before
 *      names the last member of that name, or the file, as the caller, so it
 *      rebuilds once on upgrade.
 *  106: Routes name the file that declares them (pass_route_nodes.c, #1366), carry
 *      the prefix of their FastAPI router (helpers.c, #678) and none comes from
 *      the label of a log line or an event (service_patterns.c, #1248); two
 *      parameters in one segment are both parameters (route_path.c, #3672).
 *      HTTP calls follow imported URL constants (extract_url_fold.c,
 *      pass_calls.c, #1147) and injected Java clients, formatted URLs and OkHttp
 *      builders (extract_calls.c, #2668). PHP: a static call is no guess when the
 *      method comes from outside the project (registry.c, #1186), and a property
 *      has the type that its `@var` or its constructor names (php_lsp.c, #953).
 *      An index built before holds the old routes and calls for its unchanged
 *      files, so it rebuilds once on upgrade.
 *  107: Rust: a definition found by its name alone is no target where the syntax of
 *      the call contradicts it: `x.f()` and `T::f()` have no edge to a free function
 *      or a field, `f()` and `m::f()` none to a method or a field (extract_calls.c,
 *      registry.c). An index built without this holds such edges for its unchanged
 *      files, so it rebuilds once on upgrade.
 *  108: JS and TS: a call, use or write found by name alone has no edge to an
 *      object member whose name members of several objects of its file share and
 *      nothing else in the file has (cbm.h CBM_PROP_SHARED_MEMBER). A call so
 *      refused is in the unresolved calls of its file. An index built before has an
 *      edge to the last of those members from its unchanged files, so it rebuilds
 *      once on upgrade.
 *  109: Rust: the engine walks the bodies that a trait gives its methods, so their calls
 *      go by the types of their receivers (rust_lsp.c). An index built without this
 *      holds name guesses for the trait bodies of its unchanged files, so it rebuilds
 *      once on upgrade.
 *  110: PHP: a class import names its class although another `use` of the file
 *      cannot be placed; a parent is the class its own file names, also behind
 *      a parent of a third file; and a property another type declares for its
 *      readers has its declared type (php_lsp.c, extract_defs.c,
 *      pass_lsp_cross.c). The stored surface of a PHP type holds the full names
 *      of its bases and those property types. An index built without this lacks
 *      the calls and these facts for its unchanged files, so it rebuilds once
 *      on upgrade.
 *  111: Fortran: fixed-form files and their extensions are read (cbm.c,
 *      language.c, #3649). An element read `name(i)` of a local is no call in
 *      VB.NET, Fortran, MATLAB, Ada and Scala (extract_usages.c, #3647), and a
 *      call through a variable of a declared type names that type's method in
 *      Objective-C, Dart and Fortran (extract_calls.c, #3648). Rust: `Self`
 *      inside a nested type is its type, and the short-name fallback refuses
 *      only roots outside the project (rust_lsp.c, rust_cargo.c, #3696).
 *      C++ and Rust: a field access leads to the field of its object's type,
 *      each access by its own position (#3706), and a member named without an
 *      object to the one of its class or of a base; a read of a C++ array
 *      member is a USAGE and no call (#3638) (c_lsp.c, rust_lsp.c,
 *      lsp_resolve.h). An index built before holds other edges for its
 *      unchanged files, so it rebuilds once on upgrade.
 *  112: with up to 50 files or one worker, a base class, an interface and a
 *      decorator resolve through the import map of the parallel route, so a
 *      relative or a renamed import finds its target (pass_semantic.c). Python,
 *      on both routes: a base or a decorator is the class or function that the
 *      module defines between the import and the use (py_lsp.c); its rows and
 *      those of Rust hold a number that keeps an edit of a body to one file
 *      (lsp_surface.c). Go: every name of `first, second T` is a field, a
 *      parameter or a result of that type, not only the first, and a field is
 *      no method of an interface (extract_defs.c, go_lsp.c). C#: a call to an
 *      extension method that the project defines leads to the one whose `this`
 *      parameter takes the receiver (cs_lsp.c, #3323). An index built before
 *      holds the old edges for its unchanged files, so it rebuilds once on
 *      upgrade.
 *  113: C++: a data member named without an object has its type, every local hides
 *      it, and of several classes of one name the headers that the file includes
 *      decide; an include means the header a compiler would take (c_lsp.c,
 *      pass_lsp_cross.c, #2541). Java: the variable of a for-each, a catch
 *      parameter, a resource and a pattern's variable are locals, and `this.x` and
 *      its like name the field of the class that is meant (java_scope.c,
 *      extract_usages.c, registry.c). TypeScript and JavaScript: an element
 *      `<App />` calls its component outside of functions as well (ts_lsp.c,
 *      extract_usages.c), and a member of a typed object literal overrides the
 *      method of that type (extract_literals.c, pass_semantic.c, #3355). C#:
 *      `a?.M()` is a call of M on a, as `a.M()` is (extract_calls.c, cs_lsp.c,
 *      #3783). PHP: a class without a name has its types when the file returns it
 *      (php_lsp.c). SQL: `SET name = value` among the options of CREATE FUNCTION is
 *      part of the function (#3752). Julia: the calls in the target of an
 *      assignment are calls (extract_calls.c, #3790). An index built before holds
 *      the old edges for its unchanged files, so it rebuilds once on upgrade.
 * The unresolved-call coverage threshold remains independent. */
enum { CBM_SEMANTIC_INDEX_VERSION = 113 };

typedef struct {
    cbm_gbuf_t *gbuf;
    const char *final_db_path;
    const char *project;
    atomic_int *cancelled;
    const cbm_file_hash_t *manifest;
    int manifest_count;
    const cbm_coverage_row_t *coverage;
    int coverage_count;
    cbm_coverage_meta_t coverage_meta;
    /* Per-file LSP surfaces for the generation being published (may be NULL:
     * cross-LSP disabled, or a caller that has none). Written into the
     * staging store alongside the manifest so surface data and graph always
     * belong to the same generation. */
    const cbm_lsp_surface_row_t *surface_rows;
    int surface_row_count;
    /* True when the caller already wrote this generation's surface rows
     * into the staging store (delta patch); publish then skips the
     * wholesale delete+rewrite. */
    bool surfaces_in_place;
    /* The generation's doc_link_unresolved rows (complete: an incremental
     * route passes the merge of carried-forward and fresh rows), and whether
     * the doc-link layer failed for it (publish then adds the error marker
     * row that index_status reports as doc_links.status = "error"). */
    const cbm_doc_link_row_t *doc_link_rows;
    int doc_link_row_count;
    bool doc_links_failed;
    /* Doc -> code candidates of this generation (pass_semantic_edges; may be
     * NULL: none found, or a mode without the semantic pass), written into
     * the staging store with the graph. */
    const cbm_doc_candidate_t *doc_candidates;
    int doc_candidate_count;
    /* True when the staging store already holds this generation's
     * candidates: the delta clone keeps the previous generation's rows (its
     * proxy buffer has no section text or function tokens to recompute
     * them); a row whose node is gone resolves to nothing when read. */
    bool doc_candidates_in_place;
} cbm_pipeline_generation_t;

int cbm_pipeline_storage_admit(cbm_pipeline_t *p, cbm_pipeline_storage_checkpoint_t checkpoint,
                               const char *final_path, const char *staging_path);

/* Serialize and fully populate a sibling staging database, then atomically
 * replace final_db_path. The old generation is untouched on every failure or
 * cancellation observed before the rename commit point. */
int cbm_pipeline_publish_generation(const cbm_pipeline_generation_t *generation);
/* Final leg shared by the dump-built and delta-patched publication paths:
 * sidecar removal, previous-generation quarantine, atomic rename. The stage
 * must be complete and sealed with its store handle closed. Discards the
 * stage on every failure. Does NOT free stage_path. */
int cbm_pipeline_finalize_staged_generation(char *stage_path, const char *final_db_path,
                                            atomic_int *cancelled, bool destination_known_healthy);
/* Metadata writes + FTS policy + integrity + seal + finalize for an
 * already-materialized staging DB. Takes ownership of stage_path. The dump
 * path passes fts_wholesale=true; the delta path passes false (its patch
 * wrote row-level FTS inserts). generation->gbuf is not read here. */
int cbm_pipeline_publish_staged(char *stage_path, const cbm_pipeline_generation_t *generation,
                                bool fts_wholesale, bool destination_known_healthy);

/* mkstemp-minted staging sibling of final_path (exported for the delta
 * executor; the dump path uses it internally). malloc'd, caller frees. */
char *cbm_pipeline_create_staging_path(const char *final_path);

/* Stage ownership (#1839). Every stage minted by cbm_pipeline_create_staging_path
 * is owned through an exclusive kernel lock on the sidecar "<stage>.lock" for
 * as long as the stage exists; the lock -- and the sidecar -- go away when the
 * stage is discarded or renamed into place, and the kernel drops the lock
 * when the writer dies. Hold/drop are the same primitive, exposed so a test
 * can stand in for a live writer. hold returns a descriptor >= 0, or -1 when
 * another holder is live or the sidecar cannot be created. drop releases the
 * lock and unlinks the sidecar. */
int cbm_pipeline_stage_lock_hold(const char *stage_path);
void cbm_pipeline_stage_lock_drop(const char *stage_path, int lock_fd);

/* ── Delta-repair staging primitives (pipeline_delta.c) ──────────
 * Closure-route-only subsystem: clone the live generation, patch exactly
 * the repaired node/edge set, publish through the shared finalize leg. */
typedef struct {
    char *source_qn;
    char *target_qn;
    char *type;
    char *props;
} cbm_delta_saved_edge_t;

int cbm_delta_stage_clone(const char *final_db_path, char **out_stage_path);
int cbm_delta_snapshot_inbound(cbm_store_t *store, const char *project, const char *const *paths,
                               int path_count, cbm_delta_saved_edge_t **out, int *out_count);
void cbm_delta_free_snapshot(cbm_delta_saved_edge_t *items, int count);
int cbm_delta_purge(cbm_store_t *store, const char *project, const char *const *paths,
                    int path_count);
/* Delete the project's `label` nodes no edge of `edge_types` (NULL-terminated)
 * touches as source or target (a Process whose last spawner was purged, an
 * Image no Dockerfile or workload names any more); returns how many, or -1
 * on failure. */
int cbm_delta_drop_unreferenced(cbm_store_t *store, const char *project, const char *label,
                                const char *const *edge_types);
/* Delete the project's `label` nodes that carry no file and that no edge of
 * any type touches (a Route whose last caller and handler were purged);
 * returns how many, or -1 on failure. */
int cbm_delta_drop_edgeless(cbm_store_t *store, const char *project, const char *label);

/* cbm_pipeline_unlink_grpc_short_routes and cbm_pipeline_link_grpc_short_routes
 * over the patched staging graph, which alone holds every service of the
 * project. 0, or CBM_NOT_FOUND on a store failure. */
int cbm_delta_unlink_grpc_short_routes(cbm_store_t *store, const char *project);
/* cbm_pipeline_release_routes and cbm_pipeline_attribute_routes over the
 * staging graph, which alone holds the edges of the unchanged files. 0, or
 * CBM_NOT_FOUND on a store failure. */
int cbm_delta_release_routes(cbm_store_t *store, const char *project, const char *const *paths,
                             int path_count);
int cbm_delta_attribute_routes(cbm_store_t *store, const char *project);
int cbm_delta_link_grpc_short_routes(cbm_store_t *store, const char *project);
/* The HANDLES edges of route registrations that an update of `paths` (parsed
 * again or deleted) touches. Before the snapshot and the purge, unlink deletes
 * those of a kept handler that only files in `paths` register (`gone`): the run
 * makes the ones that stand again. After the patch, relink adds those of a
 * parsed handler that a kept file registers (`again`), and drops what followed
 * from a `gone` edge the run did not make: the handler's CROSS_* edges onto the
 * Route. It adds the CROSS_* edges of the parsed files' nodes (`cross`) where
 * another edge still joins the two. It deletes the DATA_FLOWS into every
 * handler whose Routes may have
 * changed, for cbm_delta_data_flows to make over `files` (in arena `a`: `paths`
 * and the files of these handlers), and returns their number. Both return
 * CBM_NOT_FOUND on failure. */
typedef struct {
    cbm_delta_saved_edge_t *gone;
    int gone_count;
    cbm_delta_saved_edge_t *again;
    int again_count;
    cbm_delta_saved_edge_t *cross;
    int cross_count;
} cbm_delta_handlers_t;
int cbm_delta_unlink_handlers(cbm_store_t *store, const char *project, const char *const *paths,
                              int path_count, cbm_delta_handlers_t *out);
int cbm_delta_relink_handlers(cbm_store_t *store, const char *project, const char *const *paths,
                              int path_count, const cbm_delta_handlers_t *handlers, CBMArena *a,
                              cbm_file_info_t **files);
void cbm_delta_free_handlers(cbm_delta_handlers_t *handlers);
/* The DATA_FLOWS of the Routes an update touched, on the patched staging
 * graph (the closure route's proxy buffer holds no edges of the unchanged
 * files): the Routes a node of one of `files` calls or handles, and those
 * mapping onto them through INFRA_MAPS, are loaded with their callers,
 * handlers, hops and the CALLS between them into a scratch buffer under their
 * database ids, cbm_pipeline_route_data_flows_scoped pairs them, and the new
 * flows are written. So are the TESTS of those Routes
 * (cbm_pipeline_tests_over_routes); the ones whose Route lost its handler are
 * deleted. Returns how many were written, or -1 on failure. */
int cbm_delta_data_flows(cbm_store_t *store, const char *project, const char *repo_path,
                         const cbm_file_info_t *files, int file_count);
/* A SEMANTICALLY_RELATED edge with an end in a file about to be re-parsed, and
 * that end's properties (NULL: its file stays). Taken before the purge (the
 * number, or CBM_NOT_FOUND; rows and texts in `a`), written again after the patch
 * where both functions still read the same (the number written, or
 * CBM_NOT_FOUND). */
typedef struct {
    const char *source_qn;
    const char *target_qn;
    const char *props;
    const char *source_was;
    const char *target_was;
} cbm_delta_related_t;
int cbm_delta_related_snapshot(cbm_store_t *store, const char *project, const char *const *paths,
                               int path_count, CBMArena *a, cbm_delta_related_t **out);
int cbm_delta_related_relink(cbm_store_t *store, const char *project,
                             const cbm_delta_related_t *rows, int count);
/* An Image's build edges (Image -DEPENDS_ON {via:build}-> Dockerfile,
 * pass_docker.c) belong to the build configuration declaring them, not to
 * either end: every run recomputes them whole from all build files, the
 * incremental routes drop the old set first and write the new one even
 * between pre-existing nodes. */
#define CBM_BUILD_EDGE_TYPE "DEPENDS_ON"
#define CBM_BUILD_EDGE_SOURCE "Image"
/* The env join's edges (EnvVar -CONFIGURES {strategy:env_read}-> reader,
 * pass_envjoin.c) likewise: no other producer draws CONFIGURES from an
 * EnvVar, every run recomputes them whole. */
#define CBM_ENVJOIN_EDGE_TYPE "CONFIGURES"
#define CBM_ENVJOIN_EDGE_SOURCE "EnvVar"

/* The env join's inputs the store holds (the unchanged files of a closure
 * repair, read after the purge), into `out` (its arena owns them); 0, or -1
 * on failure. cbm_envjoin_base_free releases it. */
int cbm_delta_envjoin_base(cbm_store_t *store, const char *project, cbm_envjoin_base_t *out);
void cbm_envjoin_base_free(cbm_envjoin_base_t *b);
/* The store's IMPORTS edges between files that leave a C, C++ or CUDA file,
 * into arena `a`; 0, or -1 on failure. */
int cbm_delta_cpp_includes(cbm_store_t *store, const char *project, CBMArena *a,
                           const cbm_cpp_include_t **out, int *out_count);
/* The stored IMPORTS edges that end in the file `rel`, or, when it is the index
 * file of its folder, in the folder: `fn` gets the importing file and the
 * properties, the edges of one file in a row. 0, or -1 on failure. */
int cbm_delta_importers(cbm_store_t *store, const char *project, const char *rel,
                        void (*fn)(void *ud, const char *path, const char *props), void *ud);
/* 1 when a stored image copies one of `paths` (a deletion then changes
 * which context the Dockerfile's sources resolve in), 0 when none, -1 on
 * failure. */
int cbm_delta_image_holds_any(cbm_store_t *store, const char *project, const char *const *paths,
                              int path_count);

/* The files whose File node the shell pass marked as running a container
 * build ({"declares_build":true}), into arena `a`; returns how many, or -1
 * on failure. */
int cbm_delta_build_decl_files(cbm_store_t *store, const char *project, CBMArena *a,
                               const char ***out);

/* The QNs of the component Images a split repository gave its components
 * (pass_docker.c P4.2b: Images with a `component` property), sorted, into
 * arena `a`; returns how many, or -1 on failure. A closure repair compares
 * them with the run's own: references in files it does not repair point at
 * the old ones. */
int cbm_delta_image_components(cbm_store_t *store, const char *project, CBMArena *a,
                               const char ***out);

/* Delete the project's `type` edges whose source node has label `label`;
 * returns how many, or -1 on failure. */
int cbm_delta_drop_edges_from_label(cbm_store_t *store, const char *project, const char *type,
                                    const char *label);
/* The edges that keep a file-less shared node alive. */
#define SH_PROCESS_EDGES ((const char *const[]){"SPAWNS", NULL})
/* An Image a release DEPLOYS (pass_k8s.c release images) may have no other edge. */
#define DK_IMAGE_EDGES ((const char *const[]){"DEPENDS_ON", "USAGE", "DEPLOYS", NULL})
/* Pre-seed proxy nodes with their REAL database ids and move the gbuf id
 * watermark above MAX(id); returns that max id, or -1 on failure. */
int64_t cbm_delta_preseed(cbm_store_t *store, const char *project, cbm_gbuf_t *gbuf);
/* Where an update reads stand-in edges from: the store, for edges between
 * files that stay, and the inbound snapshot, for those from a file that stays
 * into one the update makes again. The purge took the second kind; the
 * snapshot names both ends by QN, and a target made again under its QN gets
 * the edge. */
typedef struct {
    cbm_store_t *store; /* NULL: the graph holds the stored edges itself */
    const char *project;
    const cbm_delta_saved_edge_t *snapshot;
    CBMHashTable *snap_first; /* source QN -> its first row + 1 */
    int *snap_next;           /* row -> the next row of that source + 1, 0: none */
} cbm_delta_standin_src_t;
/* `store` and `snapshot` must outlive `src`. False when memory ran out; free
 * `src` either way. */
bool cbm_delta_standin_src_init(cbm_delta_standin_src_t *src, cbm_store_t *store,
                                const char *project, const cbm_delta_saved_edge_t *snapshot,
                                int snapshot_count);
void cbm_delta_standin_src_free(cbm_delta_standin_src_t *src);
/* ctx->load_standin_edges; `ud` is a cbm_delta_standin_src_t. */
int cbm_delta_load_standin_edges(const void *ud, cbm_gbuf_t *gbuf, const char *const *types,
                                 const int64_t *node_ids, int count);
int cbm_delta_patch(cbm_store_t *store, const char *project, cbm_gbuf_t *gbuf, int64_t max_db_id,
                    const cbm_delta_saved_edge_t *snapshot, int snapshot_count);
/* discard helper shared with the delta executor (unlink stage + sidecars). */
void cbm_pipeline_discard_stage(const char *stage_path);
/* Hand the pipeline the per-file LSP-surface rows serialized at the
 * collect_all_defs seam (the only moment the result cache is alive).
 * Takes ownership; dump_and_persist_hashes writes them into the staging
 * store and cbm_pipeline_free releases them. Passing NULL/0 clears. */
void cbm_pipeline_set_lsp_surfaces(cbm_pipeline_t *p, cbm_lsp_surface_row_t *rows, int count);
/* One entry per call, owned by the current file's resolve pass. Candidate
 * strings are borrowed from the graph and copied by coverage capture. */
typedef struct {
    const char *candidate_qn;
    bool calls_emitted;
    bool shared_member; /* refused: the name of several objects' members */
} CBMCallEvidence;
/* Add a row for every refused call (CBMCallEvidence.shared_member), which the engine has
 * none for where the call stands outside of a function or in a file it does not read. */
void cbm_pipeline_note_shared_member_calls(CBMFileResult *result, const CBMCallEvidence *evidence);
void cbm_pipeline_record_unresolved_calls(cbm_pipeline_t *p, const char *rel_path,
                                          const CBMFileResult *result,
                                          const CBMCallEvidence *evidence);
void cbm_pipeline_mark_unresolved_capture_failed(cbm_pipeline_t *p);
void cbm_pipeline_get_unresolved_calls(cbm_pipeline_t *p, cbm_coverage_row_t **rows, int *count,
                                       bool *complete);

/* The run's doc_link_unresolved rows and failure flag (doc_links.h), taken
 * over by the pipeline (set replaces and frees earlier rows; NULL p frees).
 * A full run publishes them from dump_and_persist_hashes; an incremental
 * route takes them back for its carry-forward merge. `ran` stays false until
 * a doc-link phase hands rows over, so a route that never resolved can tell. */
void cbm_pipeline_set_doc_link_rows(cbm_pipeline_t *p, cbm_doc_link_row_t *rows, int count,
                                    bool failed);
void cbm_pipeline_take_doc_link_rows(cbm_pipeline_t *p, cbm_doc_link_row_t **rows, int *count,
                                     bool *failed, bool *ran);

/* Hand the run's doc -> code candidates (pass_semantic_edges) to the
 * pipeline. Takes ownership (rows and strings in CBM_MEM_CLASS_STORE, released
 * with cbm_store_doc_candidates_free); a NULL p frees them. NULL/0 clears. */
void cbm_pipeline_set_doc_candidates(cbm_pipeline_t *p, cbm_doc_candidate_t *rows, int count);
const cbm_doc_candidate_t *cbm_pipeline_doc_candidates(const cbm_pipeline_t *p, int *count);

/* Pipeline accessors for incremental use */
const char *cbm_pipeline_repo_path(const cbm_pipeline_t *p);
const cbm_test_declarations_t *cbm_pipeline_test_declarations(const cbm_pipeline_t *p);
/* Without an active run snapshot this only validates fresh's source state. */
bool cbm_pipeline_project_source_matches(const cbm_pipeline_t *p, const cbm_userconfig_t *fresh);
const cbm_index_resource_policy_t *cbm_pipeline_resource_policy(const cbm_pipeline_t *p);
cbm_index_resource_violation_t *cbm_pipeline_resource_violation(cbm_pipeline_t *p);
/* Borrowed checkout identity captured and validated for this pipeline run. */
const char *cbm_pipeline_indexed_checkout_sha(const cbm_pipeline_t *p);
const char *cbm_pipeline_branch_git_qn(const cbm_pipeline_t *p);
const char *cbm_pipeline_branch_git_name(const cbm_pipeline_t *p);
int cbm_pipeline_branch_git_props_json(const cbm_pipeline_t *p, char *buf, int buf_size);
int cbm_pipeline_upsert_branch_git_node(cbm_pipeline_t *p, cbm_gbuf_t *gbuf);
atomic_int *cbm_pipeline_cancelled_ptr(cbm_pipeline_t *p);
/* Record committed graph size (#334 gate axis) from the incremental path,
 * which cannot see the opaque cbm_pipeline struct. Call before the dump. */
void cbm_pipeline_set_committed_counts(cbm_pipeline_t *p, int nodes, int edges);

/* Test seam: invoked after a complete staging DB is sealed and immediately
 * before the cancellation check + atomic replace. Not part of the public API. */
void cbm_pipeline_set_before_publish_hook_for_tests(
    cbm_pipeline_t *p, void (*hook)(cbm_pipeline_t *, const char *, void *), void *ctx);
/* Test seam: invoked with the complete graph buffer just before the full
 * route dumps it (the dump releases the buffer's indexes). */
void cbm_pipeline_set_before_dump_hook_for_tests(cbm_pipeline_t *p,
                                                 void (*hook)(const cbm_gbuf_t *, void *),
                                                 void *ctx);
void cbm_pipeline_set_rename_hook_for_tests(cbm_pipeline_t *p,
                                            int (*hook)(const char *, const char *, void *),
                                            void *ctx);

/* Test seam: the sequential CALLS pass's args formatter (pass_calls.c), so a
 * test can hand it an argument longer than its formatting buffer and read the
 * props it leaves behind. `props` is a NUL-terminated JSON object of `cap`
 * bytes; the formatter appends its "args" array in place. */
void cbm_pipeline_calls_append_args_for_tests(char *props, size_t cap, const CBMCall *call);

/* Synchronous thread-local seam for deterministic cross-repo cancellation
 * tests. The callback runs immediately after a CROSS_* edge is committed and
 * is never retained; it must not re-enter cross-repo matching. */
typedef void (*cbm_cross_repo_after_insert_test_hook_t)(const char *project, const char *edge_type,
                                                        void *context);
void cbm_cross_repo_set_after_insert_hook_for_tests(cbm_cross_repo_after_insert_test_hook_t hook,
                                                    void *context);

/* Parse a gRPC stub call "<service-stub>.<method>" into the canonical proto
 * service name + method. Returns true ONLY when a recognized gRPC stub/client
 * suffix is present (the stub-type signal that gates Route emission, #294).
 * Exposed for testing. */
bool extract_grpc_service_method(const char *callee, char *service, size_t srv_sz, char *method,
                                 size_t meth_sz);

/* Emit the GRPC_CALLS, GRAPHQL_CALLS or TRPC_CALLS edge of a call the service
 * patterns put in `svc`; CBM_SVC_NONE is gRPC too when the resolved name holds
 * a generated client type. False: no edge, the call is still the
 * caller's to emit (none of the three, or gRPC code that is no client method,
 * like the constructor NewCartServiceClient). Both call passes ask here, so one
 * worker and several give the same edges (pass_parallel.c). */
bool cbm_pipeline_emit_rpc_edge(cbm_gbuf_t *gbuf, const cbm_gbuf_node_t *source,
                                const CBMCall *call, const cbm_resolution_t *res,
                                const cbm_gbuf_t *main_gbuf, cbm_svc_kind_t svc);

/* The arg-URL step: the first argument of `call` that reads as an API path
 * (`callApi('/api/orders')`, `send("POST", "/api/cart")`) gets a Route and an
 * HTTP_CALLS edge from `source`, "via":"arg_url", typed with the verb the
 * callee names. For a call no service pattern gave its HTTP_CALLS edge; an
 * async call (`svc`, or its callee) and a client navigation in the JS family
 * (`lang`) get none. Both call passes ask here (pass_parallel.c). */
void cbm_pipeline_detect_url_in_args(cbm_gbuf_t *gbuf, const cbm_gbuf_node_t *source,
                                     const CBMCall *call, cbm_svc_kind_t svc, CBMLanguage lang);

/* Emit the GRPC_CALLS edge of an engine row that names a method of a Python gRPC
 * client (CBM_LSP_GRPC_STUB): of a call, or of the method handed to another call
 * (`self._call(self._stub.GetCart, request)`), whose edge says "via":"argument".
 * A test hands it over to look at a replaced client, so such a row there makes no
 * edge. False: no such row. Both call passes and both usage passes ask here. */
bool cbm_pipeline_emit_grpc_stub(cbm_gbuf_t *gbuf, const cbm_gbuf_node_t *source,
                                 const CBMResolvedCall *row, const char *callee, bool in_test,
                                 const cbm_gbuf_t *main_gbuf, const char *project_name);

/* Extraction back-pressure observability (pass_parallel.c): nap-cycle counter
 * for the over-budget collect+nap gate. Test hook — asserts the gate stops
 * re-paying the nap tax once a full cycle failed to reclaim under budget
 * (futile: the resident floor, not transients, holds the memory). */
long cbm_pp_bp_nap_cycles(void);
void cbm_pp_bp_nap_cycles_reset(void);

/* Number of resolved-call rows handed to the parallel resolver's linear LSP
 * fallback since the last reset. Test observability for occurrence-index
 * coverage; deterministic and independent of wall-clock timing. */
uint64_t cbm_pp_lsp_linear_fallback_rows(void);
void cbm_pp_lsp_linear_fallback_rows_reset(void);
/* Index lookups made by cbm_pipeline_lsp_index_find since the last reset of
 * the counter above (the same reset clears both). */
uint64_t cbm_pp_lsp_index_lookups(void);
/* Rows read by a per-call scan of a file's engine rows since that reset,
 * counted inside the scan itself (lsp_resolve.h), whoever called it. */
uint64_t cbm_pp_lsp_scan_rows(void);

/* One file's engine rows (CBMResolvedCall invocations) by caller, leaf and
 * span, built and searched by the same code on both resolvers
 * (pass_parallel.c). cbm_pipeline_lsp_index_find returns what the matcher
 * cbm_pipeline_find_lsp_resolution_in_graph returns, scanning only where the
 * index may not hold the answer. */
typedef struct {
    uint32_t start;
    uint32_t end;
    uint32_t origin;
    int row; /* position in the file's row array */
} cbm_pipeline_lsp_site_row_t;

typedef struct {
    CBMHashTable *exact;  /* caller|leaf|start:end|origin */
    CBMHashTable *legacy; /* caller|leaf|origin, rows without a span */
    bool exact_complete;
    bool legacy_complete;
    /* Every row with a span, sorted by span, origin and array position: the
     * rows at one occurrence are neighbours, in array order. Only such a row
     * ranks for a call that needs the engine, so that call is answered from
     * these alone; the JVM tail phase reads them for its exact rows. */
    cbm_pipeline_lsp_site_row_t *site_rows;
    int site_count;
    bool site_complete;
    /* JVM callers only: the rows without a span by the Class.method tail of
     * their caller (tail|leaf|origin), for the tail phase. Built only when
     * the index was built for tail matching (tail_indexed). */
    CBMHashTable *tail_legacy;
    bool tail_legacy_complete;
    bool tail_indexed;
    /* PHP's unindexed-receiver rows (cbm_pipeline_php_unindexed_row), which
     * lie below the confidence floor and so in neither table above: the first
     * row of each key in array order. */
    CBMHashTable *php_exact;  /* caller|leaf|start:end|origin */
    CBMHashTable *php_legacy; /* caller|leaf|origin, rows without a span */
    int php_rows;             /* such rows in the file */
    bool php_complete;
    /* The answers given for `X::m()` rows, by their callee, and for the classes
     * they name, by the class: one class may have many namesakes, and a file
     * may call many of its methods many times. The index serves one file on one
     * thread against one registry. */
    CBMHashTable *php_static_answers;
    CBMHashTable *php_class_answers;
} cbm_pipeline_lsp_index_t;

void cbm_pipeline_lsp_index_build(cbm_pipeline_lsp_index_t *idx, const CBMResolvedCallArray *arr,
                                  const cbm_gbuf_t *gbuf, const char *project_name,
                                  bool allow_tail);
const CBMResolvedCall *cbm_pipeline_lsp_index_find(const cbm_pipeline_lsp_index_t *idx,
                                                   const CBMResolvedCallArray *arr,
                                                   const CBMCall *call, bool allow_tail,
                                                   const cbm_gbuf_t *gbuf,
                                                   const char *project_name);
/* Refine the service classification with the Java receiver at this exact
 * call site. Leave the spelling-based classification for untyped calls. */
cbm_svc_kind_t cbm_pipeline_java_http_kind(CBMLanguage lang, const CBMCall *call,
                                           const CBMResolvedCall *lsp,
                                           const cbm_gbuf_node_t *target,
                                           const cbm_pipeline_lsp_index_t *idx,
                                           const CBMResolvedCallArray *arr, const cbm_gbuf_t *gbuf,
                                           const char *project, cbm_svc_kind_t fallback);
/* cbm_pipeline_php_receiver_type_unindexed's answer, from the index where the
 * index holds it and from that scan where it may not. */
bool cbm_pipeline_lsp_index_php_receiver_unindexed(const cbm_pipeline_lsp_index_t *idx,
                                                   const CBMResolvedCallArray *arr,
                                                   const CBMCall *call,
                                                   const cbm_registry_t *registry,
                                                   const cbm_gbuf_t *gbuf);
/* Emit the GRPC_CALLS edge of a Go call on a generated gRPC client of another
 * module: there is no definition to bind, but the client's type names the
 * service. False when the call is none. Both call passes ask here. */
bool cbm_pipeline_emit_go_grpc_client(cbm_gbuf_t *gbuf, const cbm_gbuf_node_t *source,
                                      const CBMCall *call, const cbm_pipeline_lsp_index_t *idx,
                                      const CBMResolvedCallArray *arr,
                                      const CBMImportArray *imports, const char **imp_keys,
                                      int imp_count, const cbm_registry_t *registry,
                                      const cbm_gbuf_t *main_gbuf, const char *project_name);

/* Go: a selector call bound by name alone (unique_name, same_module) whose
 * receiver type or package the engine rows of this call place outside the
 * project: `c.carts.GetCart()` on another module's client is not this project's
 * GetCart. False when the type is unknown or any row names a project package. */
bool cbm_pipeline_go_name_guess_foreign(const cbm_pipeline_lsp_index_t *idx,
                                        const CBMResolvedCallArray *arr, const CBMCall *call,
                                        const char *strategy, const CBMImportArray *imports,
                                        const char **imp_keys, int imp_count,
                                        const cbm_registry_t *registry, const cbm_gbuf_t *gbuf,
                                        const char *project_name);
/* Python: a name guess onto a method for a call whose receiver the engine knows
 * to be a module (`click.command()` onto Group.command). A module has functions,
 * classes and variables; it exports a method only through a variable of that
 * name (`register = registry.register`), and then the guess stands. */
bool cbm_pipeline_python_module_has_no_method(const cbm_pipeline_lsp_index_t *idx,
                                              const CBMResolvedCallArray *arr, const CBMCall *call,
                                              const cbm_resolution_t *res,
                                              const cbm_registry_t *registry);
void cbm_pipeline_lsp_index_free(cbm_pipeline_lsp_index_t *idx);

#if defined(CBM_COVERAGE_MARKER_TEST_API) && CBM_COVERAGE_MARKER_TEST_API
/* Test-only view of the Studio Export range join, so the ",+<N>" truncation
 * marker rules can be checked without building a 256-region export file. */
bool cbm_pipeline_coverage_marker_test_join(CBMFileResult *aggregate, const CBMFileResult *part);
#endif

#if defined(CBM_CALL_REFERENCE_LOOKUP_TEST_API) && CBM_CALL_REFERENCE_LOOKUP_TEST_API
/* Deterministic test-only operation count for the shared semantic-reference
 * matcher used by both sequential and fused-parallel usage materialization. */
void cbm_pipeline_lsp_reference_lookup_test_reset(void);
uint64_t cbm_pipeline_lsp_reference_lookup_test_rows_examined(void);
#endif

#if defined(CBM_INCREMENTAL_TEST_API) && CBM_INCREMENTAL_TEST_API
typedef enum {
    CBM_INCREMENTAL_ROUTE_NONE = 0,
    CBM_INCREMENTAL_ROUTE_NOOP,
    CBM_INCREMENTAL_ROUTE_FORCED_FULL,
    CBM_INCREMENTAL_ROUTE_LEGACY_PARTIAL,
    CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR,
} cbm_incremental_route_t;

/* Deterministic one-shot fault injection for the incremental-parallel result
 * cache allocation. Reset explicitly so one test cannot affect another. */
void cbm_pipeline_incremental_test_fail_result_cache_alloc_once(void);
void cbm_pipeline_incremental_test_force_legacy_partial_once(void);
/* Paths the delta repair binds per statement (pipeline_delta.c), lowered so a
 * test crosses chunk boundaries with a few files; 0 restores the default. */
void cbm_delta_test_set_in_chunk(int paths_per_chunk);
/* The next stand-in edge load of a repair fails (pipeline_delta.c). */
void cbm_delta_test_fail_standin_load_once(void);
void cbm_pipeline_incremental_test_fail_after_stage_dump_once(void);
void cbm_pipeline_incremental_test_cancel_after_predump_once(void);
void cbm_pipeline_incremental_test_cancel_after_destination_prepare_once(void);
typedef void (*cbm_pipeline_test_hook_fn)(void *userdata);
void cbm_pipeline_incremental_test_before_final_manifest_once(cbm_pipeline_test_hook_fn hook,
                                                              void *userdata);
/* Fires from create_staging_path(), right after the stage's main file is
 * created with O_EXCL. In the current lock-before-visible ordering its sidecar
 * lock is already held at this point, so a test hook installed here can run a
 * concurrent sweep (via another cbm_pipeline_run() against the same
 * final_path) and confirm the just-created stage survives it. Under the OLD
 * create-then-lock ordering this was the unlocked window, so the hook also
 * binds RED if that ordering regresses. */
void cbm_pipeline_incremental_test_after_stage_created_once(cbm_pipeline_test_hook_fn hook,
                                                            void *userdata);
cbm_incremental_route_t cbm_pipeline_incremental_test_last_route(void);
void cbm_pipeline_incremental_test_reset_faults(void);
/* The last closure plan: an accepted plan's re-parse set size, surface-changed
 * files and dependents (decline NULL), or a declined plan's reason (counters
 * -1). All -1 / NULL after a reset and when no plan ran. */
typedef struct {
    int files;
    int surface_changed;
    int dependents;
    const char *decline;
} cbm_incremental_closure_plan_t;
cbm_incremental_closure_plan_t cbm_pipeline_incremental_test_last_closure_plan(void);

/* Shared persistence-hook plumbing. Tests use the incremental facade above so
 * one reset covers route, extraction, and publication faults. */
bool cbm_pipeline_persist_test_take_failure_after_stage_dump(void);
bool cbm_pipeline_persist_test_take_cancel_after_predump(void);
bool cbm_pipeline_persist_test_take_cancel_after_destination_prepare(void);
void cbm_pipeline_persist_test_run_before_final_manifest(void);
void cbm_pipeline_persist_test_run_after_stage_created(void);
void cbm_pipeline_persist_test_reset_faults(void);
#endif

#endif /* CBM_PIPELINE_INTERNAL_H */
