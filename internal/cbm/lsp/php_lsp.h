#ifndef CBM_LSP_PHP_LSP_H
#define CBM_LSP_PHP_LSP_H

#include "lsp_name_rows.h"
#include "type_rep.h"
#include "scope.h"
#include "type_registry.h"
#include "../cbm.h"
#include "go_lsp.h"  /* CBMLSPDef reused across languages */

/* Per-file typed import evidence. NULL targets means unknown; otherwise
 * targets has one slot per represented import, NULL only for a binding whose
 * absence was established. Any unsupported unresolved binding makes the whole
 * file unknown. The array is caller-owned; strings and import records borrowed. */
typedef struct {
    const CBMImportArray *imports;
    const char **targets;
} CBMPHPImportBindings;

/* PHPLSPContext — per-file state for PHP type-aware call resolution.
 * Mirrors GoLSPContext / CLSPContext structure. */
typedef struct {
    CBMArena *arena;
    const char *source;
    int source_len;
    const CBMTypeRegistry *registry;
    CBMScope *current_scope;

    /* Namespace state. PHP files declare a single namespace
     * (or use the global namespace if none); empty string means global. */
    const char *current_namespace_qn;

    /* `use` clause map.
     * use_kinds[i] selects whether the local maps a class, function, or const. */
    const char **use_local_names;
    const char **use_target_qns;
    enum { CBM_PHP_USE_CLASS = 0, CBM_PHP_USE_FUNCTION, CBM_PHP_USE_CONST } *use_kinds;
    int use_count;
    int use_cap;
    CBMNameRows use_rows; /* use_local_names by name; zeroed whenever use_count is reset */

    /* Cross-file mode: dotted targets of the file's class `use` declarations
     * that the pipeline's import map left unresolved (vendor / unmapped
     * namespaces, #1186). A type named through one is outside the project: it
     * never matches a project type by short name. */
    const char **external_use_qns;
    int external_use_count;

    /* Current function/method/class context. */
    const char *enclosing_func_qn;
    const char *enclosing_class_qn; /* NULL outside class body */
    const char *enclosing_parent_qn; /* parent class QN (for parent::), or NULL */
    bool found_elsewhere; /* the last php_find_method() needed another file's parents or
                             traits (php_hit_elsewhere) */
    bool this_untyped; /* in a method of a class inside a method, where `$this` is an
                          object of a class without a name here */
    const char *module_qn;

    /* Output: resolved calls accumulate here. */
    CBMResolvedCallArray *resolved_calls;

    /* @phpstan-type alias map (per-file, populated from class docblocks).
     * Used by resolve_phpdoc_type before generic name resolution so user
     * type aliases like `@phpstan-type UserId int|string` and references
     * to `UserId` in @var/@param/@return all resolve to the aliased type.
     */
    const char **phpstan_alias_names;  /* arena-allocated, NULL-terminated */
    const CBMType **phpstan_alias_types;
    int phpstan_alias_count;
    int phpstan_alias_cap;

    /* Recursion guard for php_eval_expr_type. */
    int eval_depth;

    /* AST-walk recursion depth for php_resolve_calls_in_node (guards stack
     * overflow on deeply-nested/cyclic files; see cbm_lsp_max_walk_depth).
     * Zero via memset. */
    int walk_depth;

    /* The shared member lookup (member_walk.h) over this file's registry:
     * orders, walker and their scratch (php_lsp.c php_members_begin). NULL
     * until the registry is complete; zero via memset. */
    struct php_members *members;

    /* The registry's types by the name PHP gives them (namespace and short
     * name, lower case, '.'-separated) -> QN, from the namespace of the file
     * that declares each; a name two types share maps to "" (ambiguous).
     * Trait uses resolve here only (php_settle_trait). NULL until built. */
    struct CBMHashTable *type_fqns;

    /* Shared project-wide PHP cross-registry (read-only, built once per run)
     * for O(1) same-namespace and FQN lookups without copying namespace defs
     * into every file. NULL in single-file or per-file-defs mode. */
    const struct CBMPHPCrossRegistry *shared_cross;

    /* Debug mode (CBM_LSP_DEBUG env). */
    bool debug;
} PHPLSPContext;

/* Initialize a PHPLSPContext for processing one file. */
void php_lsp_init(PHPLSPContext *ctx, CBMArena *arena, const char *source, int source_len,
                  const CBMTypeRegistry *registry, const char *module_qn,
                  CBMResolvedCallArray *out);

/* Add a `use` mapping. */
void php_lsp_add_use(PHPLSPContext *ctx, const char *local_name, const char *target_qn,
                     int use_kind);

/* Process a file's AST: walk top-level decls, then function/method bodies. */
void php_lsp_process_file(PHPLSPContext *ctx, TSNode root);

/* Refine an already-populated registry from local class ASTs: declared and
 * PHPDoc returns, the supertypes and trait rules of the file's own classes,
 * and typed fields. */
void cbm_php_refine_lsp_registry(PHPLSPContext *ctx, CBMTypeRegistry *reg, TSNode root);

/* Attach the shared member lookup to ctx over its (complete) registry, and
 * release it. Lookups before begin find only a receiver's own members. */
void php_members_begin(PHPLSPContext *ctx, CBMTypeRegistry *reg);
void php_members_end(PHPLSPContext *ctx);

/* Evaluate a PHP expression's type. May return NULL / CBM_TYPE_UNKNOWN. */
const CBMType *php_eval_expr_type(PHPLSPContext *ctx, TSNode node);

/* Parse a PHP type-AST node (named_type, primitive_type, union_type, ...) to CBMType. */
const CBMType *php_parse_type_node(PHPLSPContext *ctx, TSNode node);

/* Resolve a class name (bare or qualified) using current namespace + use map. */
const char *php_resolve_class_name(PHPLSPContext *ctx, const char *name);

/* The method PHP calls for `method_name` on class_qn, found by the shared
 * member lookup (own members, traits, parent chain, interfaces); NULL when
 * the lookup finds none or does not know. A trait's method is reported as a
 * member of the class that uses the trait. */
const CBMRegisteredFunc *php_find_method(PHPLSPContext *ctx, const char *class_qn,
                                         const char *method_name);

/* Entry point: build registry from file defs + stdlib + composer (if present),
 * then run resolution. Called from cbm_extract_file(). */
void cbm_run_php_lsp(CBMArena *arena, CBMFileResult *result, const char *source, int source_len,
                    TSNode root);

/* Register PHP stdlib + curated framework types into a registry. */
void cbm_php_stdlib_register(CBMTypeRegistry *reg, CBMArena *arena);

/* --- Cross-file LSP resolution ---
 *
 * Mirrors cbm_run_py_lsp_cross / cbm_run_ts_lsp_cross. Caller supplies the
 * combined CBMLSPDef[] (file-local + cross-file) and a resolved import map
 * (use → target QN). Imports are added as CLASS-kind uses; file-internal
 * `use` declarations from the AST are layered on top by process_file.
 *
 * Reuses go_lsp.h's CBMLSPDef so cross-language registration is uniform. */
void cbm_php_register_lsp_defs(CBMArena *arena, CBMArena *idx_arena, CBMTypeRegistry *reg,
                               const CBMLSPDef *defs, int def_count);

void cbm_run_php_lsp_cross(
    CBMArena *arena,
    const char *source, int source_len,
    const char *module_qn,
    CBMLSPDef *defs, int def_count,
    const char **import_names, const char **import_qns, int import_count,
    TSTree *cached_tree,           /* NULL = parse internally */
    CBMResolvedCallArray *out);

/* Complete typed bindings enable external receiver evidence. */
void cbm_run_php_lsp_cross_with_bindings(CBMArena *arena, const char *source, int source_len,
                                         const char *module_qn, CBMLSPDef *defs, int def_count,
                                         const char **import_names, const char **import_qns,
                                         int import_count,
                                         TSTree *cached_tree, /* NULL = parse internally */
                                         CBMResolvedCallArray *out,
                                         const CBMPHPImportBindings *bindings);

/* --- Shared cross-file registry ---
 *
 * A PHP file sees the other classes and functions of its own namespace without
 * a `use` statement. Copying a namespace's defs into every file scales as
 * files x defs_per_namespace; indexing all PHP defs once into a sealed,
 * read-only registry plus arena-allocated FQN hash tables keeps cross-file
 * resolution O(1) per lookup and linear in corpus size. */
typedef struct CBMPHPCrossRegistry {
    CBMTypeRegistry reg; /* MUST be first: engine slot is CBMTypeRegistry* */
    const char **type_fqn_keys;
    const char **type_fqn_qns;
    uint32_t type_fqn_mask;
    const char **func_fqn_keys;
    const char **func_fqn_qns;
    uint32_t func_fqn_mask;
    /* "<type QN>\n<property>" -> the property's type as CBMDefTypeFacts.php_fields spells
     * it: what a type declares for its readers in other types. */
    const char **field_keys;
    const char **field_types;
    uint32_t field_mask;
} CBMPHPCrossRegistry;

/* Build the shared PHP cross-registry from all project defs (filtering to
 * CBM_LANG_PHP only). Returns NULL when there are no PHP defs or on OOM. */
CBMPHPCrossRegistry *cbm_php_build_cross_registry(CBMArena *arena, CBMLSPDef *defs, int def_count);

/* Resolve one PHP file against a per-file overlay registry chained to `shared`
 * (overlay->fallback == &shared->reg). `defs` holds only the file's own and
 * explicitly imported defs; same-namespace resolution queries `shared` in O(1). */
void cbm_run_php_lsp_cross_with_registry(CBMArena *arena, const char *source, int source_len,
                                         const char *module_qn, CBMTypeRegistry *overlay_reg,
                                         const CBMPHPCrossRegistry *shared, CBMLSPDef *defs,
                                         int def_count, const char **import_names,
                                         const char **import_qns, int import_count,
                                         TSTree *cached_tree, CBMResolvedCallArray *out,
                                         const CBMPHPImportBindings *bindings);

/* --- Batch cross-file LSP --- */

/* Per-file input for batch PHP LSP processing. */
typedef struct {
    const char *source;
    int source_len;
    const char *module_qn;
    TSTree *cached_tree;            /* NULL = parse internally */
    CBMLSPDef *defs;                /* combined file-local + cross-file defs */
    int def_count;
    const char **import_names;      /* parallel arrays, import_count long */
    const char **import_qns;
    int import_count;
} CBMBatchPHPLSPFile;

/* Process multiple PHP files' cross-file LSP in one call. out must point to
 * file_count pre-zeroed CBMResolvedCallArray structs. */
void cbm_batch_php_lsp_cross(
    CBMArena *arena,
    CBMBatchPHPLSPFile *files, int file_count,
    CBMResolvedCallArray *out);

#endif /* CBM_LSP_PHP_LSP_H */
