/*
 * kotlin_lsp.h — Kotlin Light Semantic Pass.
 *
 * In-process type-aware call resolver for Kotlin. Mirrors go_lsp / php_lsp
 * shape: a per-file pass that walks the tree-sitter Kotlin AST, tracks
 * scope, infers expression types, and emits CBMResolvedCall entries for
 * call_expression / navigation_expression nodes whose target FQN can be
 * determined statically.
 *
 * Reverse-engineered from the fwcd kotlin-language-server reference
 * implementation (Kotlin compiler frontend) plus the official Kotlin
 * language specification — distilled into a pure-C resolver with no JVM
 * dependency. The goal is ≥ 90% quality parity with the LSP for the
 * call-edge and method-dispatch attribution problems CBM cares about.
 *
 * The Kotlin features handled:
 *   - Package declaration (`package a.b.c`)
 *   - Default Kotlin imports (kotlin.*, kotlin.collections.*, etc.)
 *   - Explicit imports with optional `as` aliases
 *   - Wildcard imports (`import a.b.*`)
 *   - Top-level functions and properties
 *   - Class / interface / object / data class / enum / sealed class
 *   - Companion objects (named and anonymous) with `Foo.bar()` static-style dispatch
 *   - Primary and secondary constructors (incl. `class Foo(val x: Int)`)
 *   - Inheritance: delegation_specifier list, super-method lookup
 *   - Extension functions and properties (`fun String.uppercaseFirst()`)
 *   - Infix and operator functions (`a foo b`, `a + b`)
 *   - Smart casts after `is` / `as` / null-checks
 *   - Generics (basic substitution; we track but don't fully unify)
 *   - Nullable types (T?), safe calls (?.) and not-null assertions (!!)
 *   - `lateinit var` and `by` delegation (best-effort)
 *   - Lambdas with implicit `it` parameter
 *   - `with`, `let`, `also`, `apply`, `run`, `takeIf` scope functions
 *   - `when` expressions with subject smart-cast
 *   - `object` declarations as singletons
 *
 * Out of scope (low value or impractical without the Kotlin compiler):
 *   - Reified generics across call boundaries
 *   - Full type unification with constraints
 *   - Decompilation of compiled Kotlin/Java bytecode
 *   - DSL-style type-safe builders beyond direct lambda receivers
 *   - Inline class boxing/unboxing
 *
 * The unresolved fallthrough goes to the registry's name-based matcher,
 * just like Go/Python/PHP. We never produce *worse* attribution than the
 * pre-LSP baseline; if the LSP can't decide, it emits nothing.
 */
#ifndef CBM_LSP_KOTLIN_LSP_H
#define CBM_LSP_KOTLIN_LSP_H

#include "lsp_name_rows.h"
#include "type_rep.h"
#include "scope.h"
#include "type_registry.h"
#include "../cbm.h"
#include "go_lsp.h" /* CBMLSPDef, CBMResolvedCallArray reused across languages */
/* The JVM member-type walk (CBMJvmMemberWalk), shared with Java. */
#include "java_lsp.h"

/* Use-kind for `import a.b.c.foo` — tracks whether the import refers to a
 * type, a function/extension, a property, or an object. Determines how
 * `foo` is resolved when used as a bare identifier. */
typedef enum {
    CBM_KT_USE_UNKNOWN = 0,
    CBM_KT_USE_TYPE,     /* class / interface / object / typealias */
    CBM_KT_USE_FUNCTION, /* top-level fun, extension fun */
    CBM_KT_USE_PROPERTY, /* top-level val/var */
    CBM_KT_USE_WILDCARD, /* import a.b.* — local_name is a.b prefix */
} CBMKotlinUseKind;

typedef struct {
    const CBMScope *scope; /* exact lexical declaration frame, NULL for members */
    const char *owner_qn;  /* class/object QN for a member, NULL for lexical values */
    const char *name;
    const char *getter_qn;
    const char *setter_qn;
} CBMKotlinDelegateBinding;

/* KotlinLSPContext — per-file state for Kotlin call resolution. */
typedef struct KotlinLSPContext {
    CBMArena *arena;
    const char *source;
    int source_len;
    const CBMTypeRegistry *registry;
    CBMScope *current_scope;

    /* Package context. Empty string for default package. */
    const char *package_qn;    /* dotted form, e.g. "com.example.foo" */
    const char *module_qn;     /* file-level QN, e.g. "<project>.com.example.foo.<File>" */
    const char *project_name;  /* project prefix (without trailing dot) */
    const char *file_class_qn; /* JVM file-class QN, "<package>.<File>Kt" */
    const char *rel_path;      /* for diagnostics */

    /* Import map (parallel arrays). Kotlin imports are flat — no grouping
     * — but each may have an `as` alias. Wildcard imports record the
     * package prefix in `import_targets[i]` with `import_kinds[i] = WILDCARD`
     * and `import_locals[i] = NULL`. */
    const char **import_locals;  /* alias name (or short name) used in code */
    const char **import_targets; /* full FQN being imported */
    CBMKotlinUseKind *import_kinds;
    int import_count;
    int import_cap;
    CBMNameRows import_rows; /* import_locals by name, rows in table order */

    /* Current declaration context. */
    const char *enclosing_func_qn;      /* function we are resolving inside */
    const char *enclosing_class_qn;     /* innermost class/interface/object QN, or NULL */
    const char *enclosing_companion_qn; /* if inside a companion object body */
    const char *enclosing_super_qn;     /* primary super-class QN of current class, or NULL */
    /* Every direct supertype of the class whose method is being resolved, as
     * its registered type lists them (enclosing_super_qn is the first): where
     * `super<T>` finds T. NULL-terminated; NULL when none is known. */
    const char *const *enclosing_supers;

    /* Current `this` and `super` types. */
    const CBMType *this_type;
    const CBMType *super_type;

    /* `it` lambda parameter type, when inside a single-arg lambda.
     * Saved/restored across nested lambdas. */
    const CBMType *it_type;

    /* Output: resolved calls accumulate here. */
    CBMResolvedCallArray *resolved_calls;

    /* Access-level delegated-property semantics. The declaration records the
     * proven getValue/setValue targets; actual reads/writes inject exact call
     * carriers and resolutions at their source occurrences. */
    CBMCallArray *synthetic_calls;
    CBMKotlinDelegateBinding *delegate_bindings;
    int delegate_count;
    int delegate_cap;

    /* Recursion guard for kotlin_eval_expr_type. */
    int eval_depth;

    /* AST-walk recursion depth for kt_resolve_calls_in_node (guards stack
     * overflow on deeply-nested/cyclic files; see cbm_lsp_max_walk_depth).
     * Zero via memset. */
    int walk_depth;

    /* Debug mode (CBM_LSP_DEBUG env). */
    bool debug;
    /* Cross-file only (NULL per-file): unique short type name -> registered
     * QN, built from the project defs by cbm_run_kotlin_lsp_cross. Consulted
     * by kotlin_resolve_class_name before its blind same-package guess, so an
     * unimported cross-file receiver type ("Holder" defined in Holder.kt,
     * used in Use.kt) resolves to its real registered QN. An ambiguous short
     * name maps to a sentinel and resolves nothing (fail closed). Owned by
     * cbm_run_kotlin_lsp_cross; opaque pointer to avoid a foundation include
     * in this header. */
    const void *cross_type_short;
    /* Cross-file only (NULL per-file): receiver type QN -> KtCrossFieldList,
     * from cbm_kotlin_register_lsp_defs. Property-reference emission reads
     * each field's REAL def QN here (kotlin class properties are minted with
     * module-level QNs, so composing <class>.<member> would miss the node). */
    const void *cross_field_map;
    /* Cross-file only (NULL per-file): when set, `registry` is a per-file
     * overlay chained to the cross registry, and kotlin_lsp_process_file
     * indexes the overlay into this scratch arena once the file's own
     * declarations are collected. The overlay holds the AST registrations
     * (typed primary-constructor and body properties), so they are found
     * before the extraction-built entries of the same QN (#1555). */
    CBMArena *overlay_index_arena;
    /* Cross-file only, shared route (NULL otherwise): the run's one Kotlin
     * cross registry (cbm_kotlin_build_cross_registry) the overlay chains
     * to. Its name indexes stand in for cross_type_short, cross_field_map
     * and the sole-definer scan, each answer limited to what the file sees
     * (registry->visibility). Opaque here (KtCrossShared, kotlin_lsp.c). */
    const void *cross_shared;
    /* A cross-file run (cbm_run_kotlin_lsp_cross and _with_registry): the
     * JVM member-type walk judges the supertypes it meets (rule i withholds
     * an answer) with project_packages (NULL: the packages the registry
     * records), and memoises once the file's own declarations are in
     * (member_walk_ready). The memos are this file's: kotlin_lsp_process_file
     * frees them before it returns. */
    bool cross_run;
    bool member_walk_ready;
    const struct CBMJavaProjectPackages *project_packages;
    CBMJvmMemberWalk member_walk;
    /* kt_shared_unique_type's answers, per short name, for this file only
     * (a CBMHashTable; at most one entry per name the file looks up),
     * freed by kotlin_lsp_process_file before it returns. */
    void *unique_memo;
    /* The file's own run only (NULL on a cross run): the classes and named
     * objects this file's overlay registers, each keyed by the QN the overlay
     * holds it under, with the graph's QN (a CBMHashTable;
     * kt_own_graph_record). The run looks a class up under the overlay's QN;
     * what it emits for one of them, or a method of one, is a name the call
     * join compares as its target (kt_own_graph_qn). Freed by
     * kotlin_lsp_process_file before it returns. */
    void *own_classes;
    /* Both runs: the companion objects of the file's classes, keyed by the QN
     * the run's overlay holds each under (a CBMHashTable). Freed by
     * kotlin_lsp_process_file before it returns. */
    void *own_companions;
    /* The file's own run only: the QNs of the file's definitions as the
     * extractor minted them, the graph's QNs (a CBMHashTable, keys borrowed
     * from the file's result). A mapped answer is emitted only when it is one
     * of them, so the run never spells a node the graph does not hold. */
    void *own_graph_defs;
    /* Both runs: the names of the file's function, method and constructor
     * definitions (a CBMHashTable, keys borrowed from the file's result). A
     * row for a member of one of own_companions whose name no definition of
     * the file has is not emitted: the graph holds no node for it under any
     * name, so the call join could only place it on another declaration
     * (kt_companion_member_withheld). NULL: the test is not made. */
    void *own_def_names;
    /* kt_type_params_of: the `type_parameters` child (or none) of the last
     * regions the parser could not read (ERROR nodes) that a parameter's type
     * test met, so each is scanned once per file run, not once per parameter.
     * A slot whose id is NULL is empty. */
    struct {
        const void *id;
        TSNode tps;
    } tp_memo[4];
    int tp_memo_next;
} KotlinLSPContext;

/* Initialize a KotlinLSPContext for processing one file. */
void kotlin_lsp_init(KotlinLSPContext *ctx, CBMArena *arena, const char *source, int source_len,
                     const CBMTypeRegistry *registry, const char *package_qn, const char *module_qn,
                     const char *project_name, const char *rel_path, CBMResolvedCallArray *out);

/* Add an import mapping. local_name is the name used in code (alias or
 * short name); target_qn is the full dotted FQN. For wildcard imports,
 * pass the package prefix as target_qn and CBM_KT_USE_WILDCARD as kind. */
void kotlin_lsp_add_import(KotlinLSPContext *ctx, const char *local_name, const char *target_qn,
                           CBMKotlinUseKind kind);

/* Walk a file's AST: top-level decls, then function/method bodies. The
 * tables it builds as it walks (member_walk's memos, unique_memo, own_classes,
 * own_companions) are freed before it returns, so a direct caller owns no
 * cleanup for them; what the caller set up itself stays the caller's. */
void kotlin_lsp_process_file(KotlinLSPContext *ctx, TSNode root);

/* Evaluate a Kotlin expression's type. Returns cbm_type_unknown() on
 * failure — never NULL. */
const CBMType *kotlin_eval_expr_type(KotlinLSPContext *ctx, TSNode node);

/* Parse a Kotlin type-AST node (user_type, nullable_type, function_type, …)
 * to CBMType. */
const CBMType *kotlin_parse_type_node(KotlinLSPContext *ctx, TSNode node);

/* Resolve a bare class name (possibly qualified like "Foo" or "a.Foo")
 * to its full QN using current package + import map. NULL if unresolved. */
const char *kotlin_resolve_class_name(KotlinLSPContext *ctx, const char *name);

/* Resolve a bare top-level function name to its target QN. */
const char *kotlin_resolve_function_name(KotlinLSPContext *ctx, const char *name);

/* Look up a method on a class, walking the super-chain (registry-based). */
const CBMRegisteredFunc *kotlin_lookup_method(KotlinLSPContext *ctx, const char *class_qn,
                                              const char *method_name);

/* Look up a property/field on a class, walking super-chain. */
const CBMType *kotlin_lookup_property_type(KotlinLSPContext *ctx, const char *class_qn,
                                           const char *prop_name);

/* Entry point: build registry from file defs + stdlib, then run resolution.
 * Called from cbm_extract_file() after definitions and imports have been
 * extracted. */
void cbm_run_kotlin_lsp(CBMArena *arena, CBMFileResult *result, const char *source, int source_len,
                        TSNode root);

/* Cross-file LSP: build a registry from project-wide defs (local + cross-file)
 * + stdlib, re-parse the source if no cached tree, walk and resolve calls.
 * Mirrors cbm_run_java_lsp_cross. `defs` carries the graph QNs of every
 * project definition so a bare top-level call in file B resolves to the
 * definition node living in file A. Output is appended to `out`. */
/* out_field_map (optional): receives ownership of the receiver-QN -> field
 * list map built during registration (opaque CBMHashTable; the caller frees
 * with cbm_ht_free). Pass NULL to discard it. The forward declaration lives at
 * file scope -- a struct tag first named inside a prototype would get
 * prototype scope and conflict with the foundation typedef. */
struct CBMHashTable;
void cbm_kotlin_register_lsp_defs(CBMArena *arena, CBMTypeRegistry *reg, const CBMLSPDef *defs,
                                  int def_count, struct CBMHashTable **out_field_map);

/* `own` is the calling file's extraction result (its definitions' names,
 * own_def_names), NULL when there is none. */
void cbm_run_kotlin_lsp_cross(CBMArena *arena, const char *source, int source_len,
                              const char *module_qn, CBMLSPDef *defs, int def_count,
                              const char **import_names, const char **import_qns, int import_count,
                              TSTree *cached_tree, const struct CBMJavaProjectPackages *packages,
                              CBMResolvedCallArray *out, const CBMFileResult *own);

/* The run's one Kotlin cross registry: the stdlib and every JVM definition
 * (Kotlin and Java, the per-file filter's language rule) registered once in
 * `arena`, each entry with its definition's file module (origin_module),
 * plus the name indexes the walk reads (unique short type names, top-level
 * functions by name, each type's properties). Sealed: read-only from here.
 * A file sees of it what its per-file registry held: the caller hands each
 * run the file's CBMRegistryVisibility. */
CBMTypeRegistry *cbm_kotlin_build_cross_registry(CBMArena *arena, CBMLSPDef *defs, int def_count);

/* Owners whose properties come from more than one file, over every build so
 * far (their type entry would show a file another file's properties). */
uint64_t cbm_kotlin_cross_mixed_owner_fields(void);

/* One file's cross run against that registry (`shared`, or an overlay
 * chained to it), seeing only what `visibility` admits (NULL: everything).
 * In both cross runs `packages` are the run's project packages, for the
 * member-type walk's judge (NULL: the packages the registry records). */
void cbm_run_kotlin_lsp_cross_with_registry(CBMArena *arena, const char *source, int source_len,
                                            const char *module_qn, const CBMTypeRegistry *reg,
                                            const CBMTypeRegistry *shared,
                                            const CBMRegistryVisibility *visibility,
                                            const char **import_names, const char **import_qns,
                                            int import_count, TSTree *cached_tree,
                                            const struct CBMJavaProjectPackages *packages,
                                            CBMResolvedCallArray *out, const CBMFileResult *own);

/* The dotted names a Kotlin file writes outside its package and import
 * headers: each user type of two or more segments (`a.b.Foo`, type arguments
 * left out, those inside it listed too) and each outermost chain of two or
 * more plain names in an expression (`a.b.Foo(...)`, `a.b.Obj.f()`), in
 * source order, duplicates kept. A fully qualified name needs no import, so a
 * file sees its target as it sees an import's: the cross run's view and its
 * per-file filter read these as imported names (they bind no simple name).
 * kotlinc looks a chain's head up as a value before it looks it up as a
 * package, so an expression chain whose head is a value is left out: a value
 * the file declares or imports, a lambda's implicit `it`, or a top-level
 * property of the file's package (`package_value(ud, name)`, NULL for none).
 * Two walks of the tree at most. Returns the count; *out (in `arena`) the
 * texts. */
typedef bool (*CBMKotlinPackageValue)(const void *ud, const char *name);
int cbm_kotlin_qualified_names(CBMArena *arena, const char *source, TSTree *tree,
                               CBMKotlinPackageValue package_value, const void *ud,
                               const char ***out);

/* A Kotlin file's tree, as the cross run parses one when none is cached (the
 * caller frees it with cbm_free_tree_ptr); NULL on failure. */
TSTree *cbm_kotlin_parse(const char *source, int source_len);

/* Register the curated Kotlin stdlib (kotlin.*, kotlin.collections.*, …)
 * into a registry. Implemented in lsp/generated/kotlin_stdlib_data.c. */
void cbm_kotlin_stdlib_register(CBMTypeRegistry *reg, CBMArena *arena);

/* Register Kotlin default-import targets — the prefixes auto-imported
 * by every Kotlin file. Used by the LSP context init. */
const char *const *cbm_kotlin_default_import_packages(int *count_out);

#endif /* CBM_LSP_KOTLIN_LSP_H */
