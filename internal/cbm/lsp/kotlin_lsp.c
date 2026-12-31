/*
 * kotlin_lsp.c — Kotlin Light Semantic Pass implementation.
 *
 * See kotlin_lsp.h for the architectural overview. This file walks the
 * tree-sitter Kotlin AST, populates a per-file CBMTypeRegistry, builds
 * lexical scopes, infers expression types, and emits CBMResolvedCall
 * entries when a call's target FQN can be determined statically.
 *
 * Reverse-engineered from the official Kotlin language specification
 * (kotlinlang.org/spec/) and the reference fwcd/kotlin-language-server
 * implementation. No JVM, no PSI, no BindingContext — pure C, walking
 * tree-sitter syntax with hand-rolled name resolution.
 *
 * Confidence model:
 *   - 0.95 — direct constructor call, top-level fun, exact registry hit
 *   - 0.90 — method dispatch through known receiver type
 *   - 0.85 — extension function dispatch
 *   - 0.80 — companion / object-singleton call
 *   - 0.75 — super-call (with class-hierarchy lookup)
 *   - 0.70 — `this.x()` where `this_type` is known
 *   - 0.65 — partially resolved navigation (last segment)
 *   - 0.60 — minimum floor for the LSP override path; below = drop
 *
 * Strategies emitted:
 *   - "lsp_kt_constructor"       — Foo() / Foo(args)
 *   - "lsp_kt_method"            — receiver.method() with known receiver type
 *   - "lsp_kt_extension"         — extension function dispatch
 *   - "lsp_kt_static"            — Foo.bar() where Foo is object/companion
 *   - "lsp_kt_top_level"         — bare top-level fun call
 *   - "lsp_kt_super"             — super.foo() / super<Type>.foo()
 *   - "lsp_kt_this"              — this.foo() with resolved this-type
 *   - "lsp_kt_safe"              — obj?.foo() with known obj type
 *   - "lsp_kt_lambda_it"         — it.foo() inside scope-function lambda
 *   - "lsp_kt_import"            — direct import target hit (no receiver)
 */

#include "kotlin_lsp.h"
#include "lsp_work.h"
#include "../helpers.h"
/* CBMHashTable — cross-registry field bucketing. Relative path: the LSP
 * amalgamation compiles with -Iinternal/cbm only, not -Isrc. */
#include "../../../src/foundation/hash_table.h"
#include "../../../src/foundation/mem_core.h"

/* Growable field list for one receiver type, bucketed per cross-registry call
 * (see cbm_kotlin_register_lsp_defs). qns carries each field's REAL def QN --
 * kotlin class properties are minted with module-level QNs, so composing
 * <class>.<member> would name a node that does not exist. */
typedef struct {
    const char **names;
    const CBMType **types;
    const char **qns;
    const char **modules; /* each property's file module (the shared registry's visibility) */
    int count;
    int cap;
} KtCrossFieldList;

/* One name of a shared-registry index: the name, the entry's QN and the file
 * module it was registered from (NULL: the stdlib, visible to every file). */
typedef struct {
    const char *name;
    const char *qn;
    const char *module;
} KtCrossName;

/* A type's properties, keyed by the owner's QN (each with its module). */
typedef struct {
    const char *owner;
    const KtCrossFieldList *fields;
} KtCrossOwnerFields;

/* The run's one Kotlin cross registry (cbm_kotlin_build_cross_registry). The
 * registry comes first: the engine table hands this out as a CBMTypeRegistry.
 * The indexes are sorted by name (owner) for a binary search, in the arena
 * of the registry. */
typedef struct {
    CBMTypeRegistry reg;
    const KtCrossName *types; /* Class / Interface / Enum / Type definitions */
    int type_count;
    const KtCrossName *funs; /* top-level functions (no receiver) of reg, stdlib included */
    int fun_count;
    const KtCrossOwnerFields *fields;
    int field_count;
    /* Each type row also under its module's key and its package's key
     * (kt_index_type_rows; NULL: not indexed, the lookups scan the rows). */
    const struct KtTypeAt *type_at;
    int type_at_count;
} KtCrossShared;
#include <ctype.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Minimal Kotlin universal builtins as real graph nodes (kt_builtins_inject_defs).
 * Amalgamation-included (see lsp_all.c); mirror of py_builtins.c. */
#include "kotlin_builtins.c"

#define KT_EVAL_MAX_DEPTH 32
#define KT_IMPORT_INITIAL_CAP 16
#define KT_INDEX_ARENA_BLOCK 4096

#define KT_CONF_CONSTRUCTOR 0.95f
#define KT_CONF_METHOD 0.90f
#define KT_CONF_EXTENSION 0.85f
#define KT_CONF_STATIC 0.80f
#define KT_CONF_SUPER 0.75f
#define KT_CONF_THIS 0.70f
#define KT_CONF_PARTIAL 0.65f
#define KT_CONF_TOP_LEVEL 0.95f
#define KT_CONF_LAMBDA_IT 0.78f
#define KT_CONF_IMPORT 0.92f

/* ── forward declarations ─────────────────────────────────────────── */

static void kt_resolve_calls_in_node_inner(KotlinLSPContext *ctx, TSNode node);

/* Depth-guarded entry for the AST call-resolution walk. The walk recurses once
 * per nesting level; a deeply-nested or cyclic file can overflow the native
 * stack (SIGSEGV) and take down the whole index. Past the cap the subtree is
 * skipped — its calls stay unresolved, which is graceful degradation, not a
 * crash. The cap is CBM_LSP_MAX_WALK_DEPTH, env-overridable via the same name.
 * The walk_depth-- runs after the inner returns, so early returns in the body
 * never leak the counter. */
static void kt_resolve_calls_in_node(KotlinLSPContext *ctx, TSNode node) {
    if (ctx->walk_depth >= cbm_lsp_max_walk_depth())
        return;
    ctx->walk_depth++;
    kt_resolve_calls_in_node_inner(ctx, node);
    ctx->walk_depth--;
}
static void kt_process_class_decl(KotlinLSPContext *ctx, TSNode node);
static void kt_process_object_decl(KotlinLSPContext *ctx, TSNode node, bool is_companion,
                                   const char *outer_class_qn);
static void kt_process_function_decl(KotlinLSPContext *ctx, TSNode node);
static void kt_process_property_decl(KotlinLSPContext *ctx, TSNode node);
static void kt_register_class_members(KotlinLSPContext *ctx, const char *class_qn, TSNode body,
                                      bool is_object);
static const CBMType *kt_eval_call_expression_type(KotlinLSPContext *ctx, TSNode node);
static const CBMType *kt_eval_navigation_expression_type(KotlinLSPContext *ctx, TSNode node);
static const CBMType *kt_eval_navigation_expression_type_at(KotlinLSPContext *ctx, TSNode node,
                                                            TSNode site);
static const CBMType *kt_eval_user_type(KotlinLSPContext *ctx, TSNode node);
static void kt_process_block_stmts(KotlinLSPContext *ctx, TSNode block);
static void kt_bind_function_params(KotlinLSPContext *ctx, TSNode func_node);
static const char *kt_type_qn_of(const CBMType *t);
static char *kt_join_dot(CBMArena *a, const char *prefix, const char *name);
static const char *kt_short(const char *qn);
static const char *kt_own_graph_qn(KotlinLSPContext *ctx, const char *callee_qn);
static bool kt_companion_member_withheld(KotlinLSPContext *ctx, const char *callee_qn);
static char *kt_node_text(KotlinLSPContext *ctx, TSNode node);
static TSNode kt_child_kind(TSNode parent, const char *kind);
static TSNode kt_child_kind_named(TSNode parent, const char *kind);
static TSNode kt_field_named(TSNode parent, const char *field);
static bool kt_node_is(TSNode n, const char *kind);
static bool kt_node_kind_in(TSNode n, const char *const *kinds);
static const char *kt_resolve_in_default_imports(KotlinLSPContext *ctx, const char *name,
                                                 CBMKotlinUseKind kind);
static const CBMType *kt_try_smart_cast(KotlinLSPContext *ctx, TSNode call_or_nav);

/* ── helpers ──────────────────────────────────────────────────────── */

static char *kt_node_text(KotlinLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node)) {
        return NULL;
    }
    return cbm_node_text(ctx->arena, node, ctx->source);
}

/* Cross-grammar name-child resolver. Newer tree-sitter-kotlin dropped the
 * `name` field and names value decls (functions, vars, params) with
 * `simple_identifier` and type decls (classes, objects) with `type_identifier`;
 * older grammars and import/package paths use `identifier`. kt_child_kind_named
 * searches DIRECT named children only, so a class's nested constructor-param
 * simple_identifiers are never mistaken for the class name. */
static TSNode kt_name_child(TSNode node) {
    static const char *const kinds[] = {"simple_identifier", "type_identifier", "identifier"};
    for (int i = 0; i < 3; i++) {
        TSNode n = kt_child_kind_named(node, kinds[i]);
        if (!ts_node_is_null(n)) {
            return n;
        }
    }
    TSNode null_node;
    memset(&null_node, 0, sizeof(null_node));
    return null_node;
}

static bool kt_node_is(TSNode n, const char *kind) {
    if (ts_node_is_null(n)) {
        return false;
    }
    return strcmp(ts_node_type(n), kind) == 0;
}

static bool kt_node_kind_in(TSNode n, const char *const *kinds) {
    if (ts_node_is_null(n)) {
        return false;
    }
    const char *k = ts_node_type(n);
    for (int i = 0; kinds[i]; i++) {
        if (strcmp(k, kinds[i]) == 0) {
            return true;
        }
    }
    return false;
}

static bool kt_direct_unnamed_token(TSNode node, const char *token) {
    uint32_t count = ts_node_child_count(node);
    for (uint32_t i = 0; i < count; i++) {
        TSNode child = ts_node_child(node, i);
        if (!ts_node_is_named(child) && strcmp(ts_node_type(child), token) == 0) {
            return true;
        }
    }
    return false;
}

/* Whether an operand of `node` is the null literal. */
static bool kt_has_null_operand(TSNode node) {
    uint32_t n = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < n; i++) {
        if (kt_node_is(ts_node_named_child(node, i), "null_literal")) {
            return true;
        }
    }
    return false;
}

static const char *kt_binary_operator_method(TSNode node) {
    if (kt_direct_unnamed_token(node, "===") || kt_direct_unnamed_token(node, "!==")) {
        return NULL;
    }
    if (kt_direct_unnamed_token(node, "==") || kt_direct_unnamed_token(node, "!=")) {
        return "equals";
    }
    if (kt_direct_unnamed_token(node, "..<"))
        return "rangeUntil";
    if (kt_direct_unnamed_token(node, ".."))
        return "rangeTo";
    if (kt_direct_unnamed_token(node, "<=") || kt_direct_unnamed_token(node, ">=") ||
        kt_direct_unnamed_token(node, "<") || kt_direct_unnamed_token(node, ">")) {
        return "compareTo";
    }
    if (kt_direct_unnamed_token(node, "+"))
        return "plus";
    if (kt_direct_unnamed_token(node, "-"))
        return "minus";
    if (kt_direct_unnamed_token(node, "*"))
        return "times";
    if (kt_direct_unnamed_token(node, "/"))
        return "div";
    if (kt_direct_unnamed_token(node, "%"))
        return "rem";
    return NULL;
}

static const char *kt_unary_operator_method(TSNode node, const char *kind) {
    if (strcmp(kind, "postfix_expression") == 0) {
        if (kt_direct_unnamed_token(node, "++"))
            return "inc";
        if (kt_direct_unnamed_token(node, "--"))
            return "dec";
        return NULL;
    }
    if (kt_direct_unnamed_token(node, "++"))
        return "inc";
    if (kt_direct_unnamed_token(node, "--"))
        return "dec";
    if (kt_direct_unnamed_token(node, "!"))
        return "not";
    if (kt_direct_unnamed_token(node, "-"))
        return "unaryMinus";
    if (kt_direct_unnamed_token(node, "+"))
        return "unaryPlus";
    return NULL;
}

static bool kt_node_contains(TSNode outer, TSNode inner) {
    return !ts_node_is_null(outer) && !ts_node_is_null(inner) &&
           ts_node_start_byte(outer) <= ts_node_start_byte(inner) &&
           ts_node_end_byte(outer) >= ts_node_end_byte(inner);
}

static bool kt_node_is_update(TSNode node) {
    const char *kind = ts_node_type(node);
    return (strcmp(kind, "prefix_expression") == 0 || strcmp(kind, "postfix_expression") == 0 ||
            strcmp(kind, "unary_expression") == 0) &&
           (kt_direct_unnamed_token(node, "++") || kt_direct_unnamed_token(node, "--"));
}

static bool kt_index_is_write_lhs(TSNode index) {
    for (TSNode parent = ts_node_parent(index); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "assignment") == 0) {
            TSNode lhs = kt_field_named(parent, "left");
            if (ts_node_is_null(lhs) && ts_node_named_child_count(parent) > 0) {
                lhs = ts_node_named_child(parent, 0);
            }
            return kt_node_contains(lhs, index);
        }
        if (kt_node_is_update(parent)) {
            return kt_node_contains(parent, index);
        }
        if (strcmp(kind, "parenthesized_expression") != 0 &&
            strcmp(kind, "directly_assignable_expression") != 0 &&
            strcmp(kind, "assignable_expression") != 0 &&
            strcmp(kind, "parenthesized_directly_assignable_expression") != 0 &&
            strcmp(kind, "expression") != 0) {
            break;
        }
    }
    return false;
}

static TSNode kt_child_kind(TSNode parent, const char *kind) {
    if (ts_node_is_null(parent)) {
        return parent;
    }
    uint32_t nc = ts_node_child_count(parent);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(parent, i);
        if (!ts_node_is_null(c) && strcmp(ts_node_type(c), kind) == 0) {
            return c;
        }
    }
    TSNode null_node;
    memset(&null_node, 0, sizeof(null_node));
    return null_node;
}

static TSNode kt_child_kind_named(TSNode parent, const char *kind) {
    if (ts_node_is_null(parent)) {
        return parent;
    }
    uint32_t nc = ts_node_named_child_count(parent);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(parent, i);
        if (!ts_node_is_null(c) && strcmp(ts_node_type(c), kind) == 0) {
            return c;
        }
    }
    TSNode null_node;
    memset(&null_node, 0, sizeof(null_node));
    return null_node;
}

static TSNode kt_field_named(TSNode parent, const char *field) {
    if (ts_node_is_null(parent)) {
        return parent;
    }
    return ts_node_child_by_field_name(parent, field, (uint32_t)strlen(field));
}

/* Find the first descendant matching kind, depth-first, capped at max_depth. */
static TSNode kt_find_descendant_kind(TSNode node, const char *kind, int max_depth) {
    if (ts_node_is_null(node) || max_depth <= 0) {
        TSNode null_node;
        memset(&null_node, 0, sizeof(null_node));
        return null_node;
    }
    if (strcmp(ts_node_type(node), kind) == 0) {
        return node;
    }
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode found = kt_find_descendant_kind(ts_node_child(node, i), kind, max_depth - 1);
        if (!ts_node_is_null(found)) {
            return found;
        }
    }
    TSNode null_node;
    memset(&null_node, 0, sizeof(null_node));
    return null_node;
}

/* Return last segment after final '.'. */
static const char *kt_short(const char *qn) {
    if (!qn) {
        return NULL;
    }
    const char *last = qn;
    for (const char *p = qn; *p; p++) {
        if (*p == '.') {
            last = p + 1;
        }
    }
    return last;
}

static char *kt_join_dot(CBMArena *a, const char *prefix, const char *name) {
    if (!a || !name) {
        return NULL;
    }
    if (!prefix || !*prefix) {
        return cbm_arena_strdup(a, name);
    }
    size_t pl = strlen(prefix);
    size_t nl = strlen(name);
    char *out = (char *)cbm_arena_alloc(a, pl + 1 + nl + 1);
    if (!out) {
        return NULL;
    }
    memcpy(out, prefix, pl);
    out[pl] = '.';
    memcpy(out + pl + 1, name, nl);
    out[pl + 1 + nl] = '\0';
    return out;
}

static const char *kt_type_qn_of(const CBMType *t) {
    if (!t) {
        return NULL;
    }
    switch (t->kind) {
    case CBM_TYPE_NAMED:
        return t->data.named.qualified_name;
    case CBM_TYPE_BUILTIN:
        return t->data.builtin.name;
    case CBM_TYPE_TEMPLATE:
        return t->data.template_type.template_name;
    case CBM_TYPE_ALIAS:
        if (t->data.alias.underlying) {
            return kt_type_qn_of(t->data.alias.underlying);
        }
        return t->data.alias.alias_qn;
    case CBM_TYPE_POINTER:
        return kt_type_qn_of(t->data.pointer.elem);
    case CBM_TYPE_REFERENCE:
        return kt_type_qn_of(t->data.reference.elem);
    default:
        return NULL;
    }
}

/* Strip a single trailing '?' (nullable type). The tree-sitter grammar
 * exposes `nullable_type`; this utility flattens it. */
static const CBMType *kt_unwrap_nullable(const CBMType *t) {
    /* For our purposes, T? and T are the same — we don't track nullability
     * at the type level. Smart-cast handlers below treat them as the same.
     */
    return t;
}

/* A kotlin.Any member (toString / equals / hashCode) resolved on a stdlib or
 * JDK type -- `count.toString()` on `val count: Int` binds kotlin.Int.toString
 * from the stdlib seed. That target has no graph node, so the call join fell
 * back to a name guess and bound the call to whichever project class declares
 * a same-named override (#1555: detekt `defaultValue.toString()` ->
 * Entity.toString). The member is the universal kotlin.Any one, an external
 * builtin node: emit that, no project edge. `kotlin.` and `java.` are reserved
 * packages (the compilers reject project declarations in them), so the prefix
 * proves the owner is not a project type; project QNs in this resolver are
 * package-spelled and keep their declared override. */
static bool kt_is_any_member(const char *name) {
    return strcmp(name, "toString") == 0 || strcmp(name, "equals") == 0 ||
           strcmp(name, "hashCode") == 0;
}

static const char *kt_external_any_member(KotlinLSPContext *ctx, const char *callee_qn) {
    const char *dot = strrchr(callee_qn, '.');
    if (!dot || !kt_is_any_member(dot + 1)) {
        return NULL;
    }
    if (strncmp(callee_qn, "kotlin.Any.", strlen("kotlin.Any.")) == 0) {
        return NULL; /* already the builtin */
    }
    if (strncmp(callee_qn, "kotlin.", strlen("kotlin.")) != 0 &&
        strncmp(callee_qn, "java.", strlen("java.")) != 0) {
        return NULL; /* a project override: a real node */
    }
    return kt_join_dot(ctx->arena, "kotlin.Any", dot + 1);
}

/* Append a typed resolution result to the output array. */
static void kt_emit_resolved_kind(KotlinLSPContext *ctx, const char *callee_qn,
                                  const char *strategy, float confidence, CBMResolvedKind kind) {
    if (kind == CBM_RESOLVED_INVOCATION && callee_qn) {
        const char *any_qn = kt_external_any_member(ctx, callee_qn);
        if (any_qn) {
            callee_qn = any_qn;
            strategy = "lsp_kt_any";
            confidence = confidence < KT_CONF_PARTIAL ? confidence : KT_CONF_PARTIAL;
        }
    }
    /* A companion member the graph holds no node for: no row (both runs). */
    if (kt_companion_member_withheld(ctx, callee_qn)) {
        return;
    }
    /* The file's own run names its own declarations by the graph's QN. */
    const char *graph_qn = kt_own_graph_qn(ctx, callee_qn);
    if (graph_qn) {
        callee_qn = graph_qn;
    }
    if (ctx->debug) {
        fprintf(stderr, "[kotlin_lsp] EMIT %s -> %s [%s %.2f] (resolved_calls=%p enc=%s)\n",
                ctx->enclosing_func_qn ? ctx->enclosing_func_qn : "(null)",
                callee_qn ? callee_qn : "(null)", strategy ? strategy : "(null)",
                (double)confidence, (void *)ctx->resolved_calls,
                ctx->enclosing_func_qn ? ctx->enclosing_func_qn : "(null)");
    }
    if (!ctx->resolved_calls || !ctx->enclosing_func_qn || !callee_qn) {
        return;
    }
    if (confidence < 0.60f) {
        return;
    }

    CBMResolvedCallArray *arr = ctx->resolved_calls;
    if (arr->count >= arr->cap) {
        int new_cap = arr->cap == 0 ? 16 : arr->cap * 2;
        CBMResolvedCall *new_items = (CBMResolvedCall *)cbm_arena_alloc(
            ctx->arena, (size_t)new_cap * sizeof(CBMResolvedCall));
        if (!new_items) {
            return;
        }
        if (arr->items && arr->count > 0) {
            memcpy(new_items, arr->items, (size_t)arr->count * sizeof(CBMResolvedCall));
        }
        arr->items = new_items;
        arr->cap = new_cap;
    }
    CBMResolvedCall *rc = &arr->items[arr->count];
    memset(rc, 0, sizeof(CBMResolvedCall));
    rc->caller_qn = ctx->enclosing_func_qn;
    rc->callee_qn = cbm_arena_strdup(ctx->arena, callee_qn);
    rc->strategy = strategy;
    rc->confidence = confidence;
    rc->kind = kind;
    arr->count++;
}

static void kt_stamp_resolved_site(KotlinLSPContext *ctx, int first, TSNode site) {
    if (!ctx->resolved_calls || ts_node_is_null(site) || first < 0) {
        return;
    }
    for (int i = first; i < ctx->resolved_calls->count; i++) {
        ctx->resolved_calls->items[i].site_start_byte = ts_node_start_byte(site);
        ctx->resolved_calls->items[i].site_end_byte = ts_node_end_byte(site);
    }
}

static void kt_emit_resolved_kind_at(KotlinLSPContext *ctx, const char *callee_qn,
                                     const char *strategy, float confidence, CBMResolvedKind kind,
                                     TSNode site) {
    int first = ctx->resolved_calls ? ctx->resolved_calls->count : -1;
    kt_emit_resolved_kind(ctx, callee_qn, strategy, confidence, kind);
    kt_stamp_resolved_site(ctx, first, site);
}

static void kt_emit_resolved_reference_at(KotlinLSPContext *ctx, const char *callee_qn,
                                          const char *strategy, const char *reason,
                                          float confidence, TSNode site) {
    int first = ctx->resolved_calls ? ctx->resolved_calls->count : -1;
    kt_emit_resolved_kind(ctx, callee_qn, strategy, confidence, CBM_RESOLVED_CALL_REFERENCE);
    kt_stamp_resolved_site(ctx, first, site);
    if (!ctx->resolved_calls || !reason || first < 0)
        return;
    for (int i = first; i < ctx->resolved_calls->count; i++) {
        ctx->resolved_calls->items[i].reason = cbm_arena_strdup(ctx->arena, reason);
    }
}

static void kt_emit_resolved_invocation_reason_at(KotlinLSPContext *ctx, const char *callee_qn,
                                                  const char *strategy, const char *reason,
                                                  float confidence, TSNode site) {
    int first = ctx->resolved_calls ? ctx->resolved_calls->count : -1;
    kt_emit_resolved_kind(ctx, callee_qn, strategy, confidence, CBM_RESOLVED_INVOCATION);
    kt_stamp_resolved_site(ctx, first, site);
    if (!ctx->resolved_calls || !reason || first < 0)
        return;
    for (int i = first; i < ctx->resolved_calls->count; i++) {
        ctx->resolved_calls->items[i].reason = cbm_arena_strdup(ctx->arena, reason);
    }
}

static void kt_emit_resolved_at(KotlinLSPContext *ctx, const char *callee_qn, const char *strategy,
                                float confidence, TSNode site) {
    kt_emit_resolved_kind_at(ctx, callee_qn, strategy, confidence, CBM_RESOLVED_INVOCATION, site);
}

static const CBMScope *kt_scope_declaring_name(const CBMScope *scope, const char *name) {
    if (!name)
        return NULL;
    for (const CBMScope *current = scope; current; current = current->parent) {
        if (cbm_scope_lookup_local(current, name))
            return current;
    }
    return NULL;
}

static const CBMKotlinDelegateBinding *kt_find_delegate_binding(const KotlinLSPContext *ctx,
                                                                const CBMScope *scope,
                                                                const char *owner_qn,
                                                                const char *name) {
    if (!ctx || !name)
        return NULL;
    for (int i = ctx->delegate_count - 1; i >= 0; i--) {
        const CBMKotlinDelegateBinding *binding = &ctx->delegate_bindings[i];
        if (!binding->name || strcmp(binding->name, name) != 0)
            continue;
        if (scope) {
            if (binding->scope == scope)
                return binding;
        } else if (owner_qn && binding->owner_qn && strcmp(binding->owner_qn, owner_qn) == 0) {
            return binding;
        }
    }
    return NULL;
}

static void kt_record_delegate_binding(KotlinLSPContext *ctx, const CBMScope *scope,
                                       const char *owner_qn, const char *name,
                                       const char *getter_qn, const char *setter_qn) {
    if (!ctx || !name || (!getter_qn && !setter_qn))
        return;
    for (int i = 0; i < ctx->delegate_count; i++) {
        CBMKotlinDelegateBinding *existing = &ctx->delegate_bindings[i];
        if (existing->scope == scope &&
            ((!existing->owner_qn && !owner_qn) ||
             (existing->owner_qn && owner_qn && strcmp(existing->owner_qn, owner_qn) == 0)) &&
            existing->name && strcmp(existing->name, name) == 0) {
            existing->getter_qn = getter_qn;
            existing->setter_qn = setter_qn;
            return;
        }
    }
    if (ctx->delegate_count >= ctx->delegate_cap) {
        int new_cap = ctx->delegate_cap == 0 ? 8 : ctx->delegate_cap * 2;
        CBMKotlinDelegateBinding *grown = (CBMKotlinDelegateBinding *)cbm_arena_alloc(
            ctx->arena, (size_t)new_cap * sizeof(*grown));
        if (!grown)
            return;
        if (ctx->delegate_bindings && ctx->delegate_count > 0) {
            memcpy(grown, ctx->delegate_bindings, (size_t)ctx->delegate_count * sizeof(*grown));
        }
        ctx->delegate_bindings = grown;
        ctx->delegate_cap = new_cap;
    }
    CBMKotlinDelegateBinding *binding = &ctx->delegate_bindings[ctx->delegate_count++];
    memset(binding, 0, sizeof(*binding));
    binding->scope = scope;
    binding->owner_qn = owner_qn ? cbm_arena_strdup(ctx->arena, owner_qn) : NULL;
    binding->name = cbm_arena_strdup(ctx->arena, name);
    binding->getter_qn = getter_qn ? cbm_arena_strdup(ctx->arena, getter_qn) : NULL;
    binding->setter_qn = setter_qn ? cbm_arena_strdup(ctx->arena, setter_qn) : NULL;
}

static void kt_clear_lexical_delegate_binding(KotlinLSPContext *ctx, const CBMScope *scope,
                                              const char *name) {
    if (!ctx || !scope || !name)
        return;
    for (int i = ctx->delegate_count - 1; i >= 0; i--) {
        CBMKotlinDelegateBinding *binding = &ctx->delegate_bindings[i];
        if (binding->scope == scope && !binding->owner_qn && binding->name &&
            strcmp(binding->name, name) == 0) {
            /* Keep the frame/name tombstone so lookup cannot fall through to
             * copied member metadata. A later delegated declaration in this
             * exact frame may replace it through kt_record_delegate_binding. */
            binding->getter_qn = NULL;
            binding->setter_qn = NULL;
            return;
        }
    }
}

static void kt_inject_delegate_call(KotlinLSPContext *ctx, const char *callee_qn, TSNode site) {
    if (!ctx || !ctx->synthetic_calls || !ctx->enclosing_func_qn || !callee_qn ||
        ts_node_is_null(site)) {
        return;
    }
    const char *dot = strrchr(callee_qn, '.');
    const char *short_name = dot ? dot + 1 : callee_qn;
    uint32_t start = ts_node_start_byte(site);
    uint32_t end = ts_node_end_byte(site);
    if (!short_name[0] || end <= start)
        return;
    for (int i = 0; i < ctx->synthetic_calls->count; i++) {
        const CBMCall *existing = &ctx->synthetic_calls->items[i];
        if (existing->requires_lsp_resolution && existing->callee_name &&
            existing->enclosing_func_qn && strcmp(existing->callee_name, short_name) == 0 &&
            strcmp(existing->enclosing_func_qn, ctx->enclosing_func_qn) == 0 &&
            existing->site_start_byte == start && existing->site_end_byte == end) {
            return;
        }
    }
    CBMCall call = {0};
    call.callee_name = cbm_arena_strdup(ctx->arena, short_name);
    call.enclosing_func_qn = ctx->enclosing_func_qn;
    call.start_line = (int)ts_node_start_point(site).row + 1;
    call.site_start_byte = start;
    call.site_end_byte = end;
    call.requires_lsp_resolution = true;
    cbm_calls_push(ctx->synthetic_calls, ctx->arena, call);
}

static void kt_retarget_callable_carrier(KotlinLSPContext *ctx, TSNode site,
                                         const char *source_name, const char *target_qn) {
    if (!ctx || !ctx->synthetic_calls || ts_node_is_null(site) || !source_name || !target_qn ||
        !ctx->enclosing_func_qn) {
        return;
    }
    const char *target_name = kt_short(target_qn);
    uint32_t start = ts_node_start_byte(site);
    uint32_t end = ts_node_end_byte(site);
    int line = (int)ts_node_start_point(site).row + 1;
    const char *caller_leaf = kt_short(ctx->enclosing_func_qn);
    for (int i = 0; i < ctx->synthetic_calls->count; i++) {
        CBMCall *call = &ctx->synthetic_calls->items[i];
        if (!call->callee_name || !call->enclosing_func_qn ||
            strcmp(call->callee_name, source_name) != 0) {
            continue;
        }
        const char *call_caller_leaf = kt_short(call->enclosing_func_qn);
        if (strcmp(call->enclosing_func_qn, ctx->enclosing_func_qn) != 0 &&
            (!caller_leaf || !call_caller_leaf || strcmp(call_caller_leaf, caller_leaf) != 0)) {
            continue;
        }
        bool overlaps = call->site_end_byte > call->site_start_byte &&
                        call->site_start_byte < end && call->site_end_byte > start;
        if (!overlaps && call->start_line != line)
            continue;
        call->callee_name = cbm_arena_strdup(ctx->arena, target_name);
        call->requires_lsp_resolution = true;
    }
}

static void kt_emit_delegate_target(KotlinLSPContext *ctx, const char *callee_qn, TSNode site) {
    if (!ctx || !callee_qn || ts_node_is_null(site))
        return;
    uint32_t start = ts_node_start_byte(site);
    uint32_t end = ts_node_end_byte(site);
    for (int i = 0; ctx->resolved_calls && i < ctx->resolved_calls->count; i++) {
        const CBMResolvedCall *existing = &ctx->resolved_calls->items[i];
        if (existing->kind == CBM_RESOLVED_INVOCATION && existing->caller_qn &&
            existing->callee_qn && ctx->enclosing_func_qn &&
            strcmp(existing->caller_qn, ctx->enclosing_func_qn) == 0 &&
            strcmp(existing->callee_qn, callee_qn) == 0 && existing->site_start_byte == start &&
            existing->site_end_byte == end) {
            kt_inject_delegate_call(ctx, callee_qn, site);
            return;
        }
    }
    kt_emit_resolved_at(ctx, callee_qn, "lsp_kt_delegate_access", KT_CONF_METHOD, site);
    kt_inject_delegate_call(ctx, callee_qn, site);
}

enum {
    KT_DELEGATE_READ = 1,
    KT_DELEGATE_WRITE = 2,
};

static int kt_delegate_access_mode(KotlinLSPContext *ctx, TSNode expression) {
    TSNode child = expression;
    for (int depth = 0; depth < 4; depth++) {
        TSNode parent = ts_node_parent(child);
        if (ts_node_is_null(parent))
            break;
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "assignment") == 0) {
            uint32_t nc = ts_node_named_child_count(parent);
            if (nc < 2)
                return KT_DELEGATE_WRITE;
            TSNode lhs = ts_node_named_child(parent, 0);
            TSNode rhs = ts_node_named_child(parent, nc - 1);
            uint32_t start = ts_node_start_byte(expression);
            if (start < ts_node_start_byte(lhs) || start >= ts_node_end_byte(lhs)) {
                return KT_DELEGATE_READ;
            }
            uint32_t lhs_end = ts_node_end_byte(lhs);
            uint32_t rhs_start = ts_node_start_byte(rhs);
            if (ctx && rhs_start > lhs_end && rhs_start <= (uint32_t)ctx->source_len) {
                const char *between = ctx->source + lhs_end;
                size_t length = (size_t)(rhs_start - lhs_end);
                if (cbm_memmem(between, length, "+=", 2) || cbm_memmem(between, length, "-=", 2) ||
                    cbm_memmem(between, length, "*=", 2) || cbm_memmem(between, length, "/=", 2) ||
                    cbm_memmem(between, length, "%=", 2)) {
                    return KT_DELEGATE_READ | KT_DELEGATE_WRITE;
                }
            }
            return KT_DELEGATE_WRITE;
        }
        if (strcmp(kind, "postfix_expression") == 0 || strcmp(kind, "prefix_expression") == 0) {
            if (kt_direct_unnamed_token(parent, "++") || kt_direct_unnamed_token(parent, "--")) {
                return KT_DELEGATE_READ | KT_DELEGATE_WRITE;
            }
        }
        if (strcmp(kind, "navigation_expression") != 0 &&
            strcmp(kind, "parenthesized_expression") != 0 &&
            strcmp(kind, "directly_assignable_expression") != 0 &&
            strcmp(kind, "assignable_expression") != 0 &&
            strcmp(kind, "parenthesized_directly_assignable_expression") != 0 &&
            strcmp(kind, "expression") != 0) {
            break;
        }
        child = parent;
    }
    return KT_DELEGATE_READ;
}

static void kt_emit_delegate_access(KotlinLSPContext *ctx, const char *name, const char *owner_qn,
                                    TSNode expression, TSNode site) {
    if (!ctx || !name)
        return;
    const CBMKotlinDelegateBinding *binding = NULL;
    if (owner_qn) {
        binding = kt_find_delegate_binding(ctx, NULL, owner_qn, name);
    } else {
        const CBMScope *scope = kt_scope_declaring_name(ctx->current_scope, name);
        if (scope) {
            binding = kt_find_delegate_binding(ctx, scope, NULL, name);
            /* An ordinary nearer binding shadows any class/top-level delegate. */
            if (!binding)
                return;
        } else if (ctx->enclosing_class_qn) {
            binding = kt_find_delegate_binding(ctx, NULL, ctx->enclosing_class_qn, name);
        }
    }
    if (!binding)
        return;
    int mode = kt_delegate_access_mode(ctx, expression);
    if ((mode & KT_DELEGATE_READ) && binding->getter_qn) {
        kt_emit_delegate_target(ctx, binding->getter_qn, site);
    }
    if ((mode & KT_DELEGATE_WRITE) && binding->setter_qn) {
        kt_emit_delegate_target(ctx, binding->setter_qn, site);
    }
}

/* Detect a function_declaration's extension receiver type. The
 * tree-sitter Kotlin grammar inlines the rule `_receiver_type` (a hidden
 * rule starting with '_'), so the receiver doesn't appear as a named
 * child of that name — instead, a `user_type` (or `nullable_type` /
 * `parenthesized_type`) named child appears in source order BEFORE the
 * `identifier` (function name).
 *
 * Returns the inner type node and writes its raw text to `recv_text_out`
 * (arena-allocated). Returns null-node if the function is not an
 * extension function. */
static TSNode kt_find_extension_receiver(KotlinLSPContext *ctx, TSNode func_node, TSNode name_node,
                                         char **recv_text_out) {
    TSNode null_node;
    memset(&null_node, 0, sizeof(null_node));
    if (recv_text_out) {
        *recv_text_out = NULL;
    }
    if (ts_node_is_null(func_node) || ts_node_is_null(name_node)) {
        return null_node;
    }
    /* Try field first (some grammar variants expose this). */
    TSNode by_field = kt_field_named(func_node, "receiver");
    if (!ts_node_is_null(by_field)) {
        if (recv_text_out) {
            *recv_text_out = kt_node_text(ctx, by_field);
        }
        return by_field;
    }
    /* Walk named children for a type-shaped node before the name. */
    uint32_t name_start = ts_node_start_byte(name_node);
    uint32_t nc = ts_node_named_child_count(func_node);
    static const char *type_kinds[] = {"user_type",          "nullable_type", "non_nullable_type",
                                       "parenthesized_type", "type",          NULL};
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(func_node, i);
        if (ts_node_is_null(c)) {
            continue;
        }
        if (ts_node_start_byte(c) >= name_start) {
            break;
        }
        if (kt_node_kind_in(c, type_kinds)) {
            if (recv_text_out) {
                *recv_text_out = kt_node_text(ctx, c);
            }
            return c;
        }
    }
    return null_node;
}

/* Extract the return type node from a function_declaration. The grammar
 * exposes it via a `type` field or as a `type`/`user_type`/`nullable_type`
 * named child appearing AFTER the `function_value_parameters` and
 * BEFORE the `function_body`. */
static TSNode kt_find_return_type(TSNode func_node) {
    TSNode null_node;
    memset(&null_node, 0, sizeof(null_node));
    if (ts_node_is_null(func_node)) {
        return null_node;
    }
    TSNode by_field = kt_field_named(func_node, "type");
    if (!ts_node_is_null(by_field)) {
        return by_field;
    }
    /* Walk children for a type appearing after the parameters. */
    TSNode params = kt_child_kind(func_node, "function_value_parameters");
    uint32_t after_params = ts_node_is_null(params) ? 0 : ts_node_end_byte(params);
    uint32_t nc = ts_node_named_child_count(func_node);
    static const char *type_kinds[] = {"user_type",
                                       "nullable_type",
                                       "non_nullable_type",
                                       "parenthesized_type",
                                       "type",
                                       "function_type",
                                       NULL};
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(func_node, i);
        if (ts_node_is_null(c)) {
            continue;
        }
        if (ts_node_start_byte(c) < after_params) {
            continue;
        }
        const char *k = ts_node_type(c);
        if (strcmp(k, "function_body") == 0 || strcmp(k, "block") == 0) {
            break;
        }
        if (kt_node_kind_in(c, type_kinds)) {
            return c;
        }
    }
    return null_node;
}

/* A registration's parameter shape from its marks (one per declared
 * parameter, CBMDefinition.signature_param_marks; NULL: all plain): the
 * parameters a call must pass, neither defaulted nor vararg, as min_params,
 * and CBM_FUNC_FLAG_VARARG when one is a vararg. A list at the extractor's
 * cap (it may have been cut) or marks that are not one per parameter leave
 * the shape unknown: min_params -1, no flag. */
static void kt_apply_param_marks(CBMRegisteredFunc *rf, const char *marks, int count) {
    if (count >= CBM_KOTLIN_PARAM_CAP || (marks && (int)strlen(marks) != count)) {
        rf->min_params = -1;
        return;
    }
    int min = 0;
    for (int i = 0; i < count; i++) {
        char m = marks ? marks[i] : 'p';
        if (m == 'v') {
            rf->flags |= CBM_FUNC_FLAG_VARARG;
        } else if (m != 'd') {
            min++;
        }
    }
    rf->min_params = min;
}

/* The same shape for a declaration of this file, read from its syntax tree
 * the way the extractor stores it (cbm_kotlin_value_params). */
static void kt_param_shape_from_ast(KotlinLSPContext *ctx, CBMRegisteredFunc *rf,
                                    TSNode func_node) {
    TSNode params = kt_field_named(func_node, "parameters");
    if (ts_node_is_null(params)) {
        params = kt_child_kind(func_node, "function_value_parameters");
    }
    char marks[CBM_KOTLIN_PARAM_CAP + 1];
    int n = ts_node_is_null(params)
                ? 0
                : cbm_kotlin_value_params(params, ctx->source, NULL, marks, CBM_KOTLIN_PARAM_CAP);
    marks[n] = '\0';
    kt_apply_param_marks(rf, marks, n);
}

/* The `type_parameters` child of `n`, looked for only where the grammar puts
 * one: a function, class (or interface), property or type alias declaration,
 * or a region the parser could not read (ERROR), which may hold any of them.
 * A class body or the file root never holds one, so a parameter's test does
 * not scan the declarations beside it. An unread region is scanned once per
 * file run (ctx->tp_memo keeps the last few met), not once per parameter. */
static TSNode kt_type_params_of(KotlinLSPContext *ctx, TSNode n) {
    TSNode none;
    memset(&none, 0, sizeof(none));
    const char *kind = ts_node_type(n);
    bool unread = strcmp(kind, "ERROR") == 0;
    if (!unread && strcmp(kind, "function_declaration") != 0 &&
        strcmp(kind, "class_declaration") != 0 && strcmp(kind, "property_declaration") != 0 &&
        strcmp(kind, "type_alias") != 0) {
        return none;
    }
    enum { MEMO = (int)(sizeof(ctx->tp_memo) / sizeof(ctx->tp_memo[0])) };
    for (int i = 0; unread && i < MEMO; i++) {
        if (ctx->tp_memo[i].id && ctx->tp_memo[i].id == n.id) {
            return ctx->tp_memo[i].tps;
        }
    }
    CBM_LSP_WORK(ts_node_child_count(n)); /* the children kt_child_kind compares */
    TSNode tps = kt_child_kind(n, "type_parameters");
    if (unread) {
        ctx->tp_memo[ctx->tp_memo_next].id = n.id;
        ctx->tp_memo[ctx->tp_memo_next].tps = tps;
        ctx->tp_memo_next = (ctx->tp_memo_next + 1) % MEMO;
    }
    return tps;
}

/* Whether `type_node` is written as a bare name that a type parameter of
 * `decl` (a function or constructor) or of a declaration around it declares.
 * Such a position names no type the file can prove: `A<T : CharSequence>`'s
 * `m(x: T)` and `B<T>`'s `m(x: T)` write it alike for different types. The
 * cross run stores it as unknown (kt_signature_parse_type); the file's own run
 * does the same through this test. */
static bool kt_names_type_param(KotlinLSPContext *ctx, TSNode decl, TSNode type_node) {
    char *text = kt_node_text(ctx, type_node);
    if (!text) {
        return false;
    }
    size_t len = strlen(text);
    while (len > 0 && (text[len - 1] == '?' || isspace((unsigned char)text[len - 1]))) {
        len--;
    }
    if (len == 0) {
        return false;
    }
    for (size_t i = 0; i < len; i++) {
        if (!isalnum((unsigned char)text[i]) && text[i] != '_') {
            return false;
        }
    }
    for (TSNode n = decl; !ts_node_is_null(n); n = ts_node_parent(n)) {
        CBM_LSP_WORK(1);
        TSNode tps = kt_type_params_of(ctx, n);
        uint32_t tc = ts_node_is_null(tps) ? 0 : ts_node_named_child_count(tps);
        for (uint32_t i = 0; i < tc; i++) {
            TSNode tp = ts_node_named_child(tps, i);
            if (!kt_node_is(tp, "type_parameter")) {
                continue;
            }
            TSNode name = kt_child_kind(tp, "type_identifier");
            if (ts_node_is_null(name)) {
                name = kt_child_kind(tp, "simple_identifier");
            }
            char *pname = ts_node_is_null(name) ? NULL : kt_node_text(ctx, name);
            if (pname && strlen(pname) == len && strncmp(pname, text, len) == 0) {
                return true;
            }
        }
    }
    return false;
}

/* Materialize one positional type per explicit value parameter. Extension
 * receivers live outside function_value_parameters and are therefore excluded.
 * A parameter typed by a type parameter (kt_names_type_param) has no type. */
static const CBMType **kt_signature_param_types_from_ast(KotlinLSPContext *ctx, TSNode func_node) {
    TSNode params = kt_field_named(func_node, "parameters");
    if (ts_node_is_null(params))
        params = kt_child_kind(func_node, "function_value_parameters");
    if (ts_node_is_null(params))
        return NULL;

    uint32_t nc = ts_node_named_child_count(params);
    if (nc == 0)
        return NULL;
    const CBMType **types =
        (const CBMType **)cbm_arena_alloc(ctx->arena, (size_t)(nc + 1) * sizeof(*types));
    if (!types)
        return NULL;

    int count = 0;
    for (uint32_t i = 0; i < nc; i++) {
        TSNode param = ts_node_named_child(params, i);
        if (!kt_node_is(param, "parameter") && !kt_node_is(param, "class_parameter"))
            continue;
        TSNode type_node = kt_field_named(param, "type");
        if (ts_node_is_null(type_node))
            type_node = kt_child_kind(param, "type");
        if (ts_node_is_null(type_node))
            type_node = kt_child_kind(param, "nullable_type");
        if (ts_node_is_null(type_node))
            type_node = kt_child_kind(param, "user_type");
        if (ts_node_is_null(type_node))
            type_node = kt_child_kind(param, "function_type");
        types[count++] =
            ts_node_is_null(type_node) || kt_names_type_param(ctx, func_node, type_node)
                ? cbm_type_unknown()
                : kotlin_parse_type_node(ctx, type_node);
    }
    if (count == 0)
        return NULL;
    types[count] = NULL;
    return types;
}

/* Build a FUNC with positional parameters and, when known, its return type.
 * Ordered signatures deliberately do not carry parameter names. */
static const CBMType *kt_build_func_sig_with_return(KotlinLSPContext *ctx,
                                                    const CBMType **param_types,
                                                    const CBMType *return_type) {
    const CBMType **returns = NULL;
    if (return_type && !cbm_type_is_unknown(return_type)) {
        returns = (const CBMType **)cbm_arena_alloc(ctx->arena, 2 * sizeof(const CBMType *));
        if (!returns)
            return NULL;
        returns[0] = return_type;
        returns[1] = NULL;
    }
    return cbm_type_func(ctx->arena, NULL, param_types, returns);
}

/* ── public API ───────────────────────────────────────────────────── */

void kotlin_lsp_init(KotlinLSPContext *ctx, CBMArena *arena, const char *source, int source_len,
                     const CBMTypeRegistry *registry, const char *package_qn, const char *module_qn,
                     const char *project_name, const char *rel_path, CBMResolvedCallArray *out) {
    memset(ctx, 0, sizeof(KotlinLSPContext));
    ctx->arena = arena;
    ctx->source = source;
    ctx->source_len = source_len;
    ctx->registry = registry;
    ctx->package_qn = package_qn ? cbm_arena_strdup(arena, package_qn) : "";
    ctx->module_qn = module_qn ? cbm_arena_strdup(arena, module_qn) : "";
    ctx->project_name = project_name ? cbm_arena_strdup(arena, project_name) : "";
    ctx->rel_path = rel_path ? cbm_arena_strdup(arena, rel_path) : "";
    ctx->resolved_calls = out;
    ctx->import_cap = KT_IMPORT_INITIAL_CAP;
    ctx->import_locals =
        (const char **)cbm_arena_alloc(arena, sizeof(const char *) * (size_t)ctx->import_cap);
    ctx->import_targets =
        (const char **)cbm_arena_alloc(arena, sizeof(const char *) * (size_t)ctx->import_cap);
    ctx->import_kinds = (CBMKotlinUseKind *)cbm_arena_alloc(arena, sizeof(CBMKotlinUseKind) *
                                                                       (size_t)ctx->import_cap);
    ctx->import_count = 0;
    ctx->debug = (getenv("CBM_LSP_DEBUG") != NULL);

    /* Compute the JVM file class name. The Kotlin convention is that
     * top-level functions/properties live in a synthetic class named
     * "<FilenameWithoutExt>Kt". For internal references we don't usually
     * need this, but we expose it for completeness. */
    if (rel_path && *rel_path) {
        const char *base = rel_path;
        for (const char *p = rel_path; *p; p++) {
            if (*p == '/' || *p == '\\') {
                base = p + 1;
            }
        }
        const char *dot = strrchr(base, '.');
        size_t name_len = dot ? (size_t)(dot - base) : strlen(base);
        char *fn = (char *)cbm_arena_alloc(arena, name_len + 3);
        if (fn) {
            memcpy(fn, base, name_len);
            /* Capitalize first letter (Kotlin file class convention is
             * to keep filename casing, but for our purposes the literal
             * filename suffices). */
            if (name_len > 0 && fn[0] >= 'a' && fn[0] <= 'z') {
                fn[0] = (char)(fn[0] - 'a' + 'A');
            }
            fn[name_len] = 'K';
            fn[name_len + 1] = 't';
            fn[name_len + 2] = '\0';
            ctx->file_class_qn = kt_join_dot(arena, ctx->package_qn, fn);
        }
    }

    /* Push the file-level scope. */
    ctx->current_scope = cbm_scope_push(arena, NULL);
}

void kotlin_lsp_add_import(KotlinLSPContext *ctx, const char *local_name, const char *target_qn,
                           CBMKotlinUseKind kind) {
    if (!ctx || !target_qn) {
        return;
    }
    if (ctx->import_count >= ctx->import_cap) {
        int new_cap = ctx->import_cap * 2;
        const char **new_locals =
            (const char **)cbm_arena_alloc(ctx->arena, sizeof(const char *) * (size_t)new_cap);
        const char **new_targets =
            (const char **)cbm_arena_alloc(ctx->arena, sizeof(const char *) * (size_t)new_cap);
        CBMKotlinUseKind *new_kinds = (CBMKotlinUseKind *)cbm_arena_alloc(
            ctx->arena, sizeof(CBMKotlinUseKind) * (size_t)new_cap);
        if (!new_locals || !new_targets || !new_kinds) {
            return;
        }
        memcpy(new_locals, ctx->import_locals, sizeof(const char *) * (size_t)ctx->import_count);
        memcpy(new_targets, ctx->import_targets, sizeof(const char *) * (size_t)ctx->import_count);
        memcpy(new_kinds, ctx->import_kinds, sizeof(CBMKotlinUseKind) * (size_t)ctx->import_count);
        ctx->import_locals = new_locals;
        ctx->import_targets = new_targets;
        ctx->import_kinds = new_kinds;
        ctx->import_cap = new_cap;
    }
    ctx->import_locals[ctx->import_count] =
        local_name ? cbm_arena_strdup(ctx->arena, local_name) : NULL;
    ctx->import_targets[ctx->import_count] = cbm_arena_strdup(ctx->arena, target_qn);
    ctx->import_kinds[ctx->import_count] = kind;
    ctx->import_count++;
}

/* The imports with this local name, in table order (lsp_name_rows.h): a scan per
 * use made a file of thousands of imports quadratic. */
static int kt_import_first(KotlinLSPContext *ctx, const char *name) {
    return cbm_name_rows_first(&ctx->import_rows, ctx->arena, ctx->import_locals, ctx->import_count,
                               name);
}

static int kt_import_next(const KotlinLSPContext *ctx, const char *name, int row) {
    return cbm_name_rows_next(&ctx->import_rows, ctx->import_locals, ctx->import_count, name, row);
}

/* ── The shared cross registry's name indexes, seen from one file ── */

/* Whether the calling file sees an entry registered from `module` (the
 * visibility of the registry head the walk looks up through). */
static bool kt_shared_visible(const KotlinLSPContext *ctx, const char *module) {
    const CBMRegistryVisibility *vis = ctx->registry ? ctx->registry->visibility : NULL;
    return !module || !vis || !vis->visible || vis->visible(vis->ud, module);
}

/* The first row of `name` in a name-sorted index, or `count`. */
static int kt_names_first(const KtCrossName *rows, int count, const char *name) {
    int lo = 0;
    int hi = count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        CBM_LSP_WORK(1);
        if (strcmp(rows[mid].name, name) < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo;
}

/* One past the last row of `name` in `rows` (sorted by name), searched from
 * `first`: a name's row count without reading its rows, however many types
 * of the project share the short name. */
static int kt_names_end(const KtCrossName *rows, int count, int first, const char *name) {
    int lo = first;
    int hi = count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        CBM_LSP_WORK(1);
        if (strcmp(rows[mid].name, name) <= 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo;
}

/* One type row under one key: "M\x1f<module>\x1f<name>" or
 * "P\x1f<package key>\x1f<name>" (KtCrossShared.type_at, sorted by key, then
 * by row). */
enum { KT_TYPE_KEY_MAX = 1024 }; /* the longest "<kind>\x1f<key>\x1f<name>" looked up */

typedef struct KtTypeAt {
    const char *key;
    int row;
} KtTypeAt;

static int kt_type_at_cmp(const void *a, const void *b) {
    const KtTypeAt *x = (const KtTypeAt *)a;
    const KtTypeAt *y = (const KtTypeAt *)b;
    int c = strcmp(x->key, y->key);
    return c ? c : (x->row > y->row) - (x->row < y->row);
}

/* The package key a module's definitions are admitted under: the namespace of
 * the module's first JVM definition (the pipeline's view reads a module's
 * package from its first definition), spelled as the pipeline keys packages
 * (pass_lsp_cross.c pxc_namespace_index_key: the default package's key). */
static const char *kt_package_key(const char *namespace_name) {
    return namespace_name && namespace_name[0] ? namespace_name
                                               : "\x1f"
                                                 "cbm-jvm-default-package";
}

/* Each type row also under its module's key and its package's key, in the
 * registry's arena. Not built (the lookups then scan the name's rows) when
 * memory runs out or a row has no module (such a row is visible to every
 * file, and no key admits it). */
static void kt_index_type_rows(CBMArena *arena, KtCrossShared *s, const CBMLSPDef *jvm,
                               int jvm_count) {
    if (s->type_count <= 0) {
        return;
    }
    for (int r = 0; r < s->type_count; r++) {
        if (!s->types[r].module) {
            return;
        }
    }
    CBMHashTable *module_ns = cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 64);
    KtTypeAt *at = (KtTypeAt *)cbm_arena_alloc(arena, (size_t)s->type_count * 2 * sizeof(*at));
    bool ok = module_ns && at;
    for (int i = 0; ok && i < jvm_count; i++) {
        const char *m = jvm[i].def_module_qn;
        if (m && !cbm_ht_get(module_ns, m)) {
            cbm_ht_set(module_ns, m, (void *)kt_package_key(jvm[i].namespace_name));
            ok = cbm_ht_get(module_ns, m) != NULL;
        }
    }
    int n = 0;
    for (int r = 0; ok && r < s->type_count; r++) {
        const KtCrossName *row = &s->types[r];
        const char *pkg = (const char *)cbm_ht_get(module_ns, row->module);
        char *mk = cbm_arena_sprintf(arena, "M\x1f%s\x1f%s", row->module, row->name);
        char *pk = pkg ? cbm_arena_sprintf(arena, "P\x1f%s\x1f%s", pkg, row->name) : NULL;
        ok = mk && pkg && pk;
        if (ok) {
            at[n++] = (KtTypeAt){mk, r};
            at[n++] = (KtTypeAt){pk, r};
        }
    }
    cbm_ht_free(module_ns);
    if (!ok) {
        return;
    }
    qsort(at, (size_t)n, sizeof(*at), kt_type_at_cmp);
    s->type_at = at;
    s->type_at_count = n;
}

/* The first entry of `key` in type_at, or type_at_count. */
static int kt_type_at_first(const KtCrossShared *s, const char *key) {
    int lo = 0;
    int hi = s->type_at_count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        CBM_LSP_WORK(1);
        if (strcmp(s->type_at[mid].key, key) < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo;
}

typedef struct {
    const KtCrossShared *s;
    const char *name;
    const char *only;
    bool many;
} KtUniqueWalk;

/* CBMRegistryVisibility.each_admitted's callback: the rows of the name under
 * one admitted key. */
static void kt_unique_visit(void *arg, const char *key, bool package) {
    KtUniqueWalk *u = (KtUniqueWalk *)arg;
    if (u->many) {
        return;
    }
    char buf[KT_TYPE_KEY_MAX];
    int n = snprintf(buf, sizeof(buf), "%c\x1f%s\x1f%s", package ? 'P' : 'M', key, u->name);
    if (n <= 0 || (size_t)n >= sizeof(buf)) {
        u->many = true; /* a key too long to look up: no unique answer */
        return;
    }
    for (int i = kt_type_at_first(u->s, buf);
         i < u->s->type_at_count && strcmp(u->s->type_at[i].key, buf) == 0; i++) {
        CBM_LSP_WORK(1);
        const char *qn = u->s->types[u->s->type_at[i].row].qn;
        if (!u->only) {
            u->only = qn;
        } else if (strcmp(u->only, qn) != 0) {
            u->many = true;
            return;
        }
    }
}

/* The one QN the file sees under a short type name: what the per-file run's
 * table (cross_type_short) held for the file's defs, with "" (two QNs) as
 * NULL. The visible rows are found from the smaller side: the name's rows,
 * each tested by the file's view, or the keys the view admits wholesale
 * (CBMRegistryVisibility.each_admitted), each looked up with the name. A row
 * is visible exactly when its module or its module's package is admitted, so
 * both sides give the same set, and the answer depends on that set only. The
 * answer is kept per file and name (ctx->unique_memo, at most one entry per
 * name the file looks up). */
static const char *kt_shared_unique_type(KotlinLSPContext *ctx, const char *name) {
    const KtCrossShared *s = (const KtCrossShared *)ctx->cross_shared;
    if (!ctx->unique_memo) {
        ctx->unique_memo = cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 32);
    }
    if (ctx->unique_memo) {
        CBM_LSP_WORK(1);
        const char *hit = (const char *)cbm_ht_get((CBMHashTable *)ctx->unique_memo, name);
        if (hit) {
            return hit[0] ? hit : NULL;
        }
    }
    int first = kt_names_first(s->types, s->type_count, name);
    int rows = kt_names_end(s->types, s->type_count, first, name) - first;
    const CBMRegistryVisibility *vis = ctx->registry ? ctx->registry->visibility : NULL;
    bool by_view = vis && vis->visible && vis->each_admitted && s->type_at &&
                   vis->each_admitted(vis->ud, NULL, NULL) < (size_t)rows;
    const char *only = NULL;
    if (by_view) {
        KtUniqueWalk u = {.s = s, .name = name, .only = NULL, .many = false};
        (void)vis->each_admitted(vis->ud, kt_unique_visit, &u);
        only = u.many ? NULL : u.only;
    } else {
        for (int i = first; i < first + rows; i++) {
            CBM_LSP_WORK(1);
            if (!kt_shared_visible(ctx, s->types[i].module)) {
                continue;
            }
            if (!only) {
                only = s->types[i].qn;
            } else if (strcmp(only, s->types[i].qn) != 0) {
                only = NULL;
                break;
            }
        }
    }
    char *key = ctx->unique_memo ? cbm_arena_strdup(ctx->arena, name) : NULL;
    if (key) {
        cbm_ht_set((CBMHashTable *)ctx->unique_memo, key, (void *)(only ? only : ""));
    }
    return only;
}

/* The properties registered for `owner` (NULL: none); each one's module is in
 * fields->modules, for the caller's visibility test. */
static const KtCrossFieldList *kt_shared_fields(const KotlinLSPContext *ctx, const char *owner) {
    const KtCrossShared *s = (const KtCrossShared *)ctx->cross_shared;
    int lo = 0;
    int hi = s->field_count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        CBM_LSP_WORK(1);
        int cmp = strcmp(s->fields[mid].owner, owner);
        if (cmp == 0) {
            return s->fields[mid].fields;
        }
        if (cmp < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return NULL;
}

/* The type registered at `qn` from this file's own declarations (they carry
 * no origin module), or NULL. */
static const CBMRegisteredType *kt_own_type(const KotlinLSPContext *ctx, const char *qn) {
    const CBMRegisteredType *t = qn ? cbm_registry_lookup_type(ctx->registry, qn) : NULL;
    return t && !t->origin_module ? t : NULL;
}

/* The answer for the classifier this file declares at `qn` (`name` in some
 * class): the QN the run's own registry holds it under, since each run looks
 * a class up in its own names. The file's own run registers its classes in
 * its overlay at their nested QN, members included: `qn`. A cross run holds
 * them at `<package>.<name>` where its registry has that key, else at `qn`.
 * The two runs' rows for one call meet in the call join, which compares
 * targets, not spellings: the own run emits the graph's QN for what it
 * answers here (kt_own_graph_qn). */
static const char *kt_own_classifier_answer(KotlinLSPContext *ctx, const char *qn,
                                            const char *name) {
    if (!ctx->cross_run) {
        return qn;
    }
    if (ctx->package_qn && ctx->package_qn[0]) {
        char *flat = kt_join_dot(ctx->arena, ctx->package_qn, name);
        if (flat && cbm_registry_lookup_type(ctx->registry, flat)) {
            return flat;
        }
    }
    return qn;
}

/* Record that the run's overlay holds a class, named object or companion
 * object (`companion`) of this file at `qn`. Both runs note a companion
 * (own_companions); the file's own run notes a class's or named object's
 * graph QN, the file module followed by `short_name` (the extractor names a
 * Kotlin nested class flat under the file module), in own_classes. */
static void kt_own_graph_record(KotlinLSPContext *ctx, const char *qn, const char *short_name,
                                bool companion) {
    if (!qn || !short_name || !short_name[0]) {
        return;
    }
    char *key = cbm_arena_strdup(ctx->arena, qn);
    if (!key) {
        return;
    }
    if (companion) {
        if (!ctx->own_companions) {
            ctx->own_companions = cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 8);
        }
        if (ctx->own_companions) {
            cbm_ht_set((CBMHashTable *)ctx->own_companions, key, key);
        }
    }
    if (companion || ctx->cross_run || !ctx->module_qn || !ctx->module_qn[0]) {
        return;
    }
    if (!ctx->own_classes) {
        ctx->own_classes = cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 32);
        if (!ctx->own_classes) {
            return;
        }
    }
    char *graph = kt_join_dot(ctx->arena, ctx->module_qn, short_name);
    if (graph) {
        cbm_ht_set((CBMHashTable *)ctx->own_classes, key, graph);
    }
}

/* The file's definitions, for both runs: the names of its functions, methods
 * and constructors (own_def_names) and, on the file's own run (`with_qns`),
 * their QNs as the extractor minted them, the graph's QNs (own_graph_defs).
 * Keys are borrowed from the file's result, which outlives the run. */
static void kt_own_defs_index(KotlinLSPContext *ctx, const CBMFileResult *own, bool with_qns) {
    if (!own || own->defs.count <= 0) {
        return;
    }
    CBMHashTable *names = cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, (uint32_t)own->defs.count + 1);
    CBMHashTable *qns =
        with_qns ? cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, (uint32_t)own->defs.count + 1) : NULL;
    for (int i = 0; i < own->defs.count; i++) {
        const CBMDefinition *d = &own->defs.items[i];
        if (qns && d->qualified_name) {
            cbm_ht_set(qns, d->qualified_name, (void *)d->qualified_name);
        }
        if (names && d->name && d->label &&
            (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0 ||
             strcmp(d->label, "Constructor") == 0)) {
            cbm_ht_set(names, d->name, (void *)d->name);
        }
    }
    ctx->own_def_names = names;
    ctx->own_graph_defs = qns;
}

/* Free what kt_own_defs_index built before the run (NULL-safe). The tables
 * kt_own_graph_record builds during the run are freed by
 * kotlin_lsp_process_file before it returns; they are NULL here then. */
static void kt_own_defs_free(KotlinLSPContext *ctx) {
    cbm_ht_free((CBMHashTable *)ctx->own_classes);
    cbm_ht_free((CBMHashTable *)ctx->own_companions);
    cbm_ht_free((CBMHashTable *)ctx->own_graph_defs);
    cbm_ht_free((CBMHashTable *)ctx->own_def_names);
    ctx->own_classes = NULL;
    ctx->own_companions = NULL;
    ctx->own_graph_defs = NULL;
    ctx->own_def_names = NULL;
}

/* Whether a row for `callee_qn` is withheld: a member of a companion object
 * of the file's classes (own_companions) whose name no function, method or
 * constructor definition of the file has (own_def_names). The extractor makes
 * no node for the members of an unnamed companion it parses (and makes one,
 * under a name that depends on the parse, where it recovers the class from a
 * broken parse); a member with no definition of its name in the file has no
 * node under any name, so the row could never reach its own target, and the
 * call join would place it on another declaration of that name. */
static bool kt_companion_member_withheld(KotlinLSPContext *ctx, const char *callee_qn) {
    CBMHashTable *companions = (CBMHashTable *)ctx->own_companions;
    CBMHashTable *names = (CBMHashTable *)ctx->own_def_names;
    if (!companions || !names || !callee_qn) {
        return false;
    }
    const char *dot = strrchr(callee_qn, '.');
    if (!dot || dot == callee_qn || !dot[1]) {
        return false;
    }
    char *owner = cbm_arena_strndup(ctx->arena, callee_qn, (size_t)(dot - callee_qn));
    return owner && cbm_ht_get(companions, owner) && !cbm_ht_get(names, dot + 1);
}

/* The key every registry holds a class of this file under, `<package>.<name>`
 * (`<name>` in the default package): its QN on the cross run, and the
 * overlay's for a top-level class. */
static const char *kt_registry_form(KotlinLSPContext *ctx, const char *class_qn) {
    const char *name = kt_short(class_qn);
    return ctx->package_qn && ctx->package_qn[0] ? kt_join_dot(ctx->arena, ctx->package_qn, name)
                                                 : cbm_arena_strdup(ctx->arena, name);
}

/* What the file's own run emits for an answer `callee_qn` that names one of
 * its own declarations, so that the call join (lsp_resolve.h
 * cbm_pipeline_invocation_targets_equal) takes it and a cross run's row for
 * the same call as one target. The join takes two rows as one when their
 * strings are equal, or when one names a node exactly and the other reaches
 * that node through its Class.method tail, a step that admits functions and
 * methods only; two rows that both reach a node only through the tail are two
 * claims, and the call loses its answer. So:
 *   - a method of a class or named object the overlay recorded: the graph's
 *     QN, the node exactly (only a QN one of the file's definitions carries,
 *     own_graph_defs); its Class.method tail is the cross run's row's too;
 *   - a row that names such a class (a constructor call), or its constructor:
 *     the key both runs' registries share, `<package>.<name>`, since rows that
 *     name a class compare by their spelling only.
 * A top-level function keeps `<package>.<name>`, as both runs spell it: its
 * graph QN ends with the file's name and its own, a tail the cross run's row
 * does not share, so an exact row there would be a second claim.
 * NULL for every other answer, and on a cross run: the QN stands as it is. */
static const char *kt_own_graph_qn(KotlinLSPContext *ctx, const char *callee_qn) {
    CBMHashTable *classes = (CBMHashTable *)ctx->own_classes;
    CBMHashTable *defs = (CBMHashTable *)ctx->own_graph_defs;
    if (ctx->cross_run || !classes || !defs || !callee_qn) {
        return NULL;
    }
    if (cbm_ht_get(classes, callee_qn)) {
        return kt_registry_form(ctx, callee_qn);
    }
    const char *dot = strrchr(callee_qn, '.');
    if (!dot || dot == callee_qn || !dot[1]) {
        return NULL;
    }
    char *owner = cbm_arena_strndup(ctx->arena, callee_qn, (size_t)(dot - callee_qn));
    const char *cls = owner ? (const char *)cbm_ht_get(classes, owner) : NULL;
    if (!cls) {
        return NULL;
    }
    const char *member = dot + 1;
    if (strcmp(member, kt_short(owner)) == 0) {
        /* A constructor (the overlay registers a secondary one as `<init>`). */
        return kt_join_dot(ctx->arena, kt_registry_form(ctx, owner), member);
    }
    if (!cbm_registry_lookup_method(ctx->registry, owner, member)) {
        return NULL;
    }
    char *mapped = kt_join_dot(ctx->arena, cls, member);
    return mapped && cbm_ht_get(defs, mapped) ? mapped : NULL;
}

/* The answer for a member type the walk found: a type this file declares
 * (no origin module, in the file's package) takes the QN this run holds it
 * under (kt_own_classifier_answer), any other its registered QN. */
static const char *kt_member_answer(KotlinLSPContext *ctx, const char *qn, const char *name) {
    size_t pkg_len = ctx->package_qn ? strlen(ctx->package_qn) : 0;
    bool in_package =
        pkg_len == 0 || (strncmp(qn, ctx->package_qn, pkg_len) == 0 && qn[pkg_len] == '.');
    return in_package && kt_own_type(ctx, qn) ? kt_own_classifier_answer(ctx, qn, name) : qn;
}

/* The classifier `name` that a class of this file around the use declares or
 * inherits, the innermost class first: kotlinc looks a name up in the class
 * bodies around it, each with what it inherits, before any scope of the
 * file, so inside Outer a nested X shadows `import r.X`. Declared: a type
 * this file registers at the class's QN and the name. Inherited: the JVM
 * member-type walk Java uses (cbm_jvm_inherited_member, JLS 8.5) from the
 * class's supertypes. A member a registered supertype declares is the
 * answer. A member whose QN two types share, and on a cross run a supertype
 * the walk meets under rule (i) (a spelling that is no type name, or a type
 * the closure lacks), leave no answer (*withheld); a supertype under rule
 * (ii) (a library's, or one of a project package the index does not hold)
 * lets the lookup go on, its answer possible. NULL when no class around the use
 * declares or inherits the name. Work: per enclosing class one lookup and
 * one memoised walk. */
static const char *kt_enclosing_classifier(KotlinLSPContext *ctx, const char *name,
                                           bool *withheld) {
    const char *cls = ctx->enclosing_class_qn;
    if (!cls || !ctx->registry) {
        return NULL;
    }
    size_t pkg_len = ctx->package_qn ? strlen(ctx->package_qn) : 0;
    size_t len = strlen(cls);
    if (pkg_len > 0 &&
        (len <= pkg_len || strncmp(cls, ctx->package_qn, pkg_len) != 0 || cls[pkg_len] != '.')) {
        return NULL; /* not a class QN of this file's package */
    }
    while (len > pkg_len) {
        CBM_LSP_WORK(1);
        char *qn = cbm_arena_sprintf(ctx->arena, "%.*s.%s", (int)len, cls, name);
        if (kt_own_type(ctx, qn)) {
            return kt_own_classifier_answer(ctx, qn, name);
        }
        char *level = cbm_arena_strndup(ctx->arena, cls, len);
        bool unnamed = false;
        unsigned met = 0;
        const char *member =
            level ? cbm_jvm_inherited_member(&ctx->member_walk, ctx->member_walk_ready,
                                             ctx->registry, ctx->arena, level, name,
                                             ctx->project_packages, &unnamed, &met)
                  : NULL;
        if (member) {
            return kt_member_answer(ctx, member, name);
        }
        /* As Java's step 0: a member whose QN two types share is that member,
         * which no answer can name; rule (i) is judged on a cross run only. */
        if (unnamed || (ctx->cross_run && (met & CBM_JVM_UNSEEN_PROJECT))) {
            *withheld = true;
            return NULL;
        }
        size_t cut = len;
        while (cut > 0 && cls[cut - 1] != '.') {
            cut--;
        }
        if (cut == 0) {
            break;
        }
        len = cut - 1;
    }
    return NULL;
}

const char *kotlin_resolve_class_name(KotlinLSPContext *ctx, const char *name) {
    if (!ctx || !name || !*name) {
        return NULL;
    }
    /* Already qualified? */
    if (strchr(name, '.')) {
        /* Prefix with project? Best-effort heuristic: leave as-is, the
         * pipeline will retry with project prefix on miss. */
        return cbm_arena_strdup(ctx->arena, name);
    }

    /* The classes around the use first (kt_enclosing_classifier). */
    bool withheld = false;
    const char *nested = kt_enclosing_classifier(ctx, name, &withheld);
    if (nested || withheld) {
        return nested;
    }

    /* Then explicit imports: kotlinc binds an explicit import over a class of
     * the same name in the own package (test_kotlin_type_scope.c 13). Its
     * target as written is the type's fully qualified name: a project type's
     * registered QN, or a library type's (no project type of that name then,
     * not the own package's). */
    for (int i = kt_import_first(ctx, name); i >= 0; i = kt_import_next(ctx, name, i)) {
        const char *local = ctx->import_locals[i];
        if (local && strcmp(local, name) == 0 &&
            (ctx->import_kinds[i] == CBM_KT_USE_TYPE ||
             ctx->import_kinds[i] == CBM_KT_USE_UNKNOWN)) {
            return ctx->import_targets[i];
        }
    }

    /* Same-package lookup: <package>.<name> */
    if (ctx->package_qn && *ctx->package_qn) {
        char *cand = kt_join_dot(ctx->arena, ctx->package_qn, name);
        if (ctx->registry && cbm_registry_lookup_type(ctx->registry, cand)) {
            return cand;
        }
        /* Project-qualified candidate — keep alongside as fallback */
    }

    /* Bare-name lookup: when the file has no `package` declaration, all
     * user-defined types are registered under their unqualified name.
     * Check this BEFORE default imports so a user-defined `StringBuilder`
     * or `Logger` shadows the stdlib one with the same short name —
     * matching how the official compiler resolves names. */
    if (ctx->registry && cbm_registry_lookup_type(ctx->registry, name)) {
        return cbm_arena_strdup(ctx->arena, name);
    }

    /* Wildcard imports + default imports */
    for (int i = 0; i < ctx->import_count; i++) {
        if (ctx->import_kinds[i] == CBM_KT_USE_WILDCARD && ctx->import_targets[i]) {
            char *cand = kt_join_dot(ctx->arena, ctx->import_targets[i], name);
            if (ctx->registry && cbm_registry_lookup_type(ctx->registry, cand)) {
                return cand;
            }
        }
    }

    int n = 0;
    const char *const *defs = cbm_kotlin_default_import_packages(&n);
    for (int i = 0; i < n; i++) {
        char *cand = kt_join_dot(ctx->arena, defs[i], name);
        if (ctx->registry && cbm_registry_lookup_type(ctx->registry, cand)) {
            return cand;
        }
    }

    /* Cross-file short-name resolution: a project type with this UNIQUE short
     * name wins over the blind same-package guess below, which composes
     * <this file's module>.<name> and so can never name a type defined in
     * another file without an import. Hash lookup, no scan; an ambiguous
     * short name resolves nothing here (fail closed) and falls through. On
     * the shared registry the name is unique over what the file sees. */
    if (ctx->cross_shared) {
        const char *qn = kt_shared_unique_type(ctx, name);
        if (qn) {
            return qn;
        }
    } else if (ctx->cross_type_short) {
        const char *qn =
            (const char *)cbm_ht_get((const CBMHashTable *)ctx->cross_type_short, name);
        if (qn && qn[0]) {
            return qn;
        }
    }

    /* Same-package fallback — even if not in registry, useful for cross-file
     * lookups via the pipeline's <project>.<qn> retry. */
    if (ctx->package_qn && *ctx->package_qn) {
        return kt_join_dot(ctx->arena, ctx->package_qn, name);
    }
    return cbm_arena_strdup(ctx->arena, name);
}

const char *kotlin_resolve_function_name(KotlinLSPContext *ctx, const char *name) {
    if (!ctx || !name || !*name) {
        return NULL;
    }
    if (strchr(name, '.')) {
        return cbm_arena_strdup(ctx->arena, name);
    }

    /* Explicit function import. Import extraction carries use-kind UNKNOWN,
     * and the project import map may carry the imported MODULE rather than the
     * symbol itself. Prove that the candidate is a registered top-level
     * function before accepting it; otherwise `import values.handler` where
     * handler is a property would fabricate a callable target. */
    for (int i = kt_import_first(ctx, name); i >= 0; i = kt_import_next(ctx, name, i)) {
        const char *local = ctx->import_locals[i];
        if (local && strcmp(local, name) == 0 &&
            (ctx->import_kinds[i] == CBM_KT_USE_FUNCTION ||
             ctx->import_kinds[i] == CBM_KT_USE_UNKNOWN)) {
            const char *target = ctx->import_targets[i];
            const CBMRegisteredFunc *direct =
                ctx->registry && target ? cbm_registry_lookup_func(ctx->registry, target) : NULL;
            if (direct && !direct->receiver_type && direct->qualified_name) {
                return direct->qualified_name;
            }
            if (ctx->registry && target) {
                char *member = kt_join_dot(ctx->arena, target, name);
                const CBMRegisteredFunc *from_module =
                    member ? cbm_registry_lookup_func(ctx->registry, member) : NULL;
                if (from_module && !from_module->receiver_type && from_module->qualified_name) {
                    return from_module->qualified_name;
                }
            }
        }
    }

    /* Same-package top-level fun */
    if (ctx->package_qn && *ctx->package_qn) {
        char *cand = kt_join_dot(ctx->arena, ctx->package_qn, name);
        if (ctx->registry && cbm_registry_lookup_func(ctx->registry, cand)) {
            return cand;
        }
    }

    /* Bare-name lookup for files without a package declaration. */
    if (ctx->registry && cbm_registry_lookup_func(ctx->registry, name)) {
        return cbm_arena_strdup(ctx->arena, name);
    }

    /* Wildcard imports */
    for (int i = 0; i < ctx->import_count; i++) {
        if (ctx->import_kinds[i] == CBM_KT_USE_WILDCARD && ctx->import_targets[i]) {
            char *cand = kt_join_dot(ctx->arena, ctx->import_targets[i], name);
            if (ctx->registry && cbm_registry_lookup_func(ctx->registry, cand)) {
                return cand;
            }
        }
    }

    /* Default imports */
    const char *via_default = kt_resolve_in_default_imports(ctx, name, CBM_KT_USE_FUNCTION);
    if (via_default) {
        return via_default;
    }

    /* Cross-file sole-definer fallback. In the default package (no `package`
     * declaration) a top-level `double()` in Util.kt is callable bare from
     * Main.kt, but its registered QN embeds the defining file's path
     * ("<project>.Util.double") which the caller can't reconstruct.  When the
     * project-wide registry holds EXACTLY ONE top-level function (receiver_type
     * == NULL) whose short name matches, resolve to it.  Bounded to a single
     * candidate so an ambiguous name (>1 definer) is left unresolved — sound,
     * mirroring the registry's "unique_name" strategy.  Runs only after the
     * package/import/bare/default-import lookups miss, so it never overrides a
     * more specific match; in the per-file pass the registry holds just this
     * file's defs, so the candidate is the file's own sole top-level fun. */
    /* The cross-file walk runs on an own-file overlay chained to the cross
     * registry (#1555), so the candidates span the whole chain; a function
     * registered in both layers under one QN is one candidate. */
    {
        const char *only_qn = NULL;
        int matches = 0;
        const KtCrossShared *shared = (const KtCrossShared *)ctx->cross_shared;
        for (const CBMTypeRegistry *r = ctx->registry; r && matches < 2; r = r->fallback) {
            if (shared && r == &shared->reg) {
                /* The shared registry's top-level functions by name, each
                 * one the file sees a candidate (no scan of the project). */
                for (int i = kt_names_first(shared->funs, shared->fun_count, name);
                     i < shared->fun_count && matches < 2 && strcmp(shared->funs[i].name, name) == 0;
                     i++) {
                    if (kt_shared_visible(ctx, shared->funs[i].module) &&
                        !(only_qn && strcmp(only_qn, shared->funs[i].qn) == 0)) {
                        only_qn = shared->funs[i].qn;
                        matches++;
                    }
                }
                continue;
            }
            for (int i = 0; r->funcs && i < r->func_count && matches < 2; i++) {
                const CBMRegisteredFunc *f = &r->funcs[i];
                if (!f->qualified_name || !f->short_name) {
                    continue;
                }
                if (f->receiver_type) { /* method / extension — not a bare top-level fun */
                    continue;
                }
                if (strcmp(f->short_name, name) == 0 &&
                    !(only_qn && strcmp(only_qn, f->qualified_name) == 0)) {
                    only_qn = f->qualified_name;
                    matches++;
                }
            }
        }
        if (matches == 1 && only_qn) {
            return cbm_arena_strdup(ctx->arena, only_qn);
        }
    }

    return NULL;
}

static const char *kt_resolve_in_default_imports(KotlinLSPContext *ctx, const char *name,
                                                 CBMKotlinUseKind kind) {
    int n = 0;
    const char *const *defs = cbm_kotlin_default_import_packages(&n);
    for (int i = 0; i < n; i++) {
        char *cand = kt_join_dot(ctx->arena, defs[i], name);
        if (!ctx->registry) {
            continue;
        }
        if (kind == CBM_KT_USE_FUNCTION || kind == CBM_KT_USE_UNKNOWN) {
            if (cbm_registry_lookup_func(ctx->registry, cand)) {
                return cand;
            }
        }
        if (kind == CBM_KT_USE_TYPE || kind == CBM_KT_USE_UNKNOWN) {
            if (cbm_registry_lookup_type(ctx->registry, cand)) {
                return cand;
            }
        }
    }
    return NULL;
}

/* Synthesize a CBMRegisteredFunc on the fly for stdlib types where we
 * only have a method_names array (no full func registration). The
 * lifetime of the synthesized struct is the LSP context's arena. */
static const CBMRegisteredFunc *kt_synth_method(KotlinLSPContext *ctx, const char *class_qn,
                                                const char *method_name) {
    CBMRegisteredFunc *rf =
        (CBMRegisteredFunc *)cbm_arena_alloc(ctx->arena, sizeof(CBMRegisteredFunc));
    if (!rf) {
        return NULL;
    }
    memset(rf, 0, sizeof(CBMRegisteredFunc));
    rf->qualified_name = kt_join_dot(ctx->arena, class_qn, method_name);
    rf->receiver_type = cbm_arena_strdup(ctx->arena, class_qn);
    rf->short_name = cbm_arena_strdup(ctx->arena, method_name);
    rf->min_params = -1; /* no declaration read: its shape is unknown */
    return rf;
}

/* Heuristic: stdlib methods that return the same receiver type
 * (fluent style) — used for return-type tracking across chains. */
static bool kt_method_returns_self(const char *class_qn, const char *method) {
    if (!class_qn || !method) {
        return false;
    }
    if (strcmp(class_qn, "kotlin.String") == 0 || strcmp(class_qn, "java.lang.String") == 0 ||
        strcmp(class_qn, "kotlin.CharSequence") == 0 ||
        strcmp(class_qn, "kotlin.text.StringBuilder") == 0) {
        const char *self_returning[] = {
            "trim",         "trimStart",
            "trimEnd",      "trimIndent",
            "trimMargin",   "uppercase",
            "lowercase",    "replace",
            "padStart",     "padEnd",
            "repeat",       "removePrefix",
            "removeSuffix", "removeSurrounding",
            "replaceFirst", "reversed",
            "substring",    "intern",
            "format",       "plus",
            "subSequence",  NULL,
        };
        for (int i = 0; self_returning[i]; i++) {
            if (strcmp(method, self_returning[i]) == 0) {
                return true;
            }
        }
    }
    if (strstr(class_qn, ".List") || strstr(class_qn, ".MutableList") ||
        strstr(class_qn, ".Iterable") || strstr(class_qn, ".Collection")) {
        const char *self_returning[] = {
            "filter",     "filterNot",  "filterNotNull",    "filterIndexed",
            "map",        "mapNotNull", "mapIndexed",       "flatMap",
            "sorted",     "sortedBy",   "sortedDescending", "sortedByDescending",
            "sortedWith", "reversed",   "distinct",         "distinctBy",
            "take",       "takeLast",   "takeWhile",        "takeLastWhile",
            "drop",       "dropLast",   "dropWhile",        "dropLastWhile",
            "shuffled",   "asReversed", "toList",           "toMutableList",
            "ifEmpty",    NULL,
        };
        for (int i = 0; self_returning[i]; i++) {
            if (strcmp(method, self_returning[i]) == 0) {
                return true;
            }
        }
    }
    /* Builder pattern — methods named `add`, `append`, `with` typically
     * return self. Only triggered when no other info is available. */
    if (strcmp(method, "add") == 0 || strcmp(method, "append") == 0 ||
        strcmp(method, "with") == 0 || strcmp(method, "set") == 0) {
        return true;
    }
    return false;
}

/* Returns the return type of a known stdlib method when we can determine
 * it from heuristic rules (self-returning, common String/Int/Boolean
 * results). Best-effort — returns UNKNOWN when we don't know. */
static const CBMType *kt_stdlib_method_return_type(KotlinLSPContext *ctx, const char *class_qn,
                                                   const char *method) {
    if (!class_qn || !method) {
        return cbm_type_unknown();
    }
    if (kt_method_returns_self(class_qn, method)) {
        return cbm_type_named(ctx->arena, class_qn);
    }
    if (strcmp(method, "toString") == 0 || strcmp(method, "toRegex") == 0 ||
        strcmp(method, "joinToString") == 0 || strcmp(method, "toLowerCase") == 0 ||
        strcmp(method, "toUpperCase") == 0) {
        return cbm_type_named(ctx->arena, "kotlin.String");
    }
    if (strcmp(method, "size") == 0 || strcmp(method, "length") == 0 ||
        strcmp(method, "count") == 0 || strcmp(method, "indexOf") == 0 ||
        strcmp(method, "lastIndexOf") == 0 || strcmp(method, "compareTo") == 0 ||
        strcmp(method, "hashCode") == 0 || strcmp(method, "code") == 0) {
        return cbm_type_named(ctx->arena, "kotlin.Int");
    }
    if (strcmp(method, "isEmpty") == 0 || strcmp(method, "isNotEmpty") == 0 ||
        strcmp(method, "isBlank") == 0 || strcmp(method, "isNotBlank") == 0 ||
        strcmp(method, "contains") == 0 || strcmp(method, "containsAll") == 0 ||
        strcmp(method, "containsKey") == 0 || strcmp(method, "containsValue") == 0 ||
        strcmp(method, "startsWith") == 0 || strcmp(method, "endsWith") == 0 ||
        strcmp(method, "equals") == 0 || strcmp(method, "any") == 0 || strcmp(method, "all") == 0 ||
        strcmp(method, "none") == 0 || strcmp(method, "matches") == 0 ||
        strcmp(method, "isDigit") == 0 || strcmp(method, "isLetter") == 0 ||
        strcmp(method, "isWhitespace") == 0 || strcmp(method, "isFile") == 0 ||
        strcmp(method, "isDirectory") == 0 || strcmp(method, "exists") == 0) {
        return cbm_type_named(ctx->arena, "kotlin.Boolean");
    }
    if (strcmp(method, "sum") == 0 || strcmp(method, "sumOf") == 0 ||
        strcmp(method, "sumBy") == 0) {
        return cbm_type_named(ctx->arena, "kotlin.Int");
    }
    return cbm_type_unknown();
}

/* Iterative method lookup with a single depth bound on the combined
 * alias-then-super-chain walk. We never recurse — a class's alias chain
 * is followed first (capped at 16 hops to break self-referential cycles
 * that arise when a typealias resolves to a name that the registry maps
 * back to the same type), then the super chain is walked breadth-first
 * with a small visited set to break diamond inheritance. */
const CBMRegisteredFunc *kotlin_lookup_method(KotlinLSPContext *ctx, const char *class_qn,
                                              const char *method_name);

enum { KT_SUPER_CAP = 32, KT_SUPER_DECLARERS = 8, KT_SUPER_REGS = 4 };

/* Whether `to` is `from` or one of its supertypes (the registered types' walk,
 * breadth-first, bounded as the super walk is). */
static bool kt_type_reaches(KotlinLSPContext *ctx, const char *from, const char *to) {
    const char *queue[KT_SUPER_CAP];
    int qtail = 0;
    queue[qtail++] = from;
    for (int qhead = 0; qhead < qtail; qhead++) {
        const char *cur = queue[qhead];
        if (strcmp(cur, to) == 0) {
            return true;
        }
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, cur);
        for (int i = 0; rt && rt->embedded_types && rt->embedded_types[i] && qtail < KT_SUPER_CAP;
             i++) {
            queue[qtail++] = rt->embedded_types[i];
        }
    }
    return false;
}

/* A registration's declared parameter count, -1 when it has no signature. */
static int kt_param_count(const CBMRegisteredFunc *f) {
    if (!f || !f->signature || f->signature->kind != CBM_TYPE_FUNC) {
        return -1;
    }
    int n = 0;
    while (f->signature->data.func.param_types && f->signature->data.func.param_types[n]) {
        n++;
    }
    return n;
}

/* The arguments of a call site: how many (a trailing lambda counts as one,
 * a named argument as one) and how many of them are spread (`*xs`, which
 * may stand for any number and only a vararg parameter takes). n is -1 when
 * the site is no call or its arguments cannot be read. */
typedef struct {
    int n;
    int spreads;
} KtCallArgs;

/* Whether a registration has a vararg parameter (CBM_FUNC_FLAG_VARARG). */
static bool kt_reg_vararg(const CBMRegisteredFunc *f) {
    return (f->flags & CBM_FUNC_FLAG_VARARG) != 0;
}

/* Whether a registration of known shape (min_params >= 0) can take a
 * `super` call's arguments with every parameter but a vararg passed: kotlinc
 * rejects a super call that leaves a default to fill, so a default is never
 * the reason a declarer takes one. Without a vararg: no spread and n equal to
 * the declared count; with one: the arguments outside spreads at least the
 * declared count minus one. */
static bool kt_reg_takes(const CBMRegisteredFunc *f, KtCallArgs args) {
    int count = kt_param_count(f);
    if (kt_reg_vararg(f)) {
        return args.n - args.spreads >= count - 1;
    }
    return args.spreads == 0 && args.n == count;
}

/* Whether an override chain's nearest registration takes the call: a member
 * the walk cannot see (a library supertype's) may be the one the arguments
 * fit. Of known shape as kt_reg_takes; of unknown shape (no vararg recorded)
 * only with every parameter passed and no spread; arguments that cannot be
 * read, never. */
static bool kt_chain_takes(const CBMRegisteredFunc *f, KtCallArgs args) {
    if (args.n < 0) {
        return false;
    }
    if (f->min_params < 0) {
        return args.spreads == 0 && args.n == kt_param_count(f);
    }
    return kt_reg_takes(f, args);
}

/* Whether a parameter's type is a proven type: known, no type parameter, and
 * when named, qualified. A bare name (`T`) may be a type parameter of its
 * declarer, which two declarers write alike for different types
 * (`A<T : CharSequence>.m(x: T)` beside `B<T>.m(x: T)`). */
static bool kt_proven_param_type(const CBMType *t) {
    if (!t || cbm_type_is_unknown(t) || t->kind == CBM_TYPE_TYPE_PARAM) {
        return false;
    }
    return t->kind != CBM_TYPE_NAMED ||
           (t->data.named.qualified_name && strchr(t->data.named.qualified_name, '.'));
}

/* Whether two registrations declare the same parameter types as the index
 * stores them: the same count, each type proven (kt_proven_param_type) and
 * equal. */
static bool kt_same_params(const CBMRegisteredFunc *a, const CBMRegisteredFunc *b) {
    int n = kt_param_count(a);
    if (n < 0 || n != kt_param_count(b)) {
        return false;
    }
    for (int i = 0; i < n; i++) {
        const CBMType *x = a->signature->data.func.param_types[i];
        const CBMType *y = b->signature->data.func.param_types[i];
        if (!kt_proven_param_type(x) || !kt_proven_param_type(y) || !cbm_type_equal(x, y)) {
            return false;
        }
    }
    return true;
}

/* `super.m(...)` with the call's `args`, the walk starting at `start` (the
 * class `super` names, then its supertypes breadth-first, interfaces
 * included). One type along the walk declaring `m`, or none: the member
 * lookup's answer. Two or more: kotlinc picks among them by the arguments,
 * and the index holds each declaration's parameter types as written, whether
 * it has a vararg, and whether its shape is known at all (min_params -1 when
 * not; CBMDefinition.signature_param_marks). Two steps, each an answer only
 * where it is proven:
 *   - one override chain: every registration on the walk declares the same
 *     proven types (kt_same_params) and the same vararg-ness (defaults are
 *     not compared: an override never restates its base's), and one declarer
 *     has every other among its supertypes; that one, the nearest
 *     declaration, is the answer when it takes the call (kt_chain_takes),
 *     and no answer when it does not;
 *   - otherwise the count: exactly one declarer can take the call's
 *     arguments with every parameter but a vararg passed (kt_reg_takes).
 *     Where several can, every declarer's types are equal and proven, the
 *     call has no spread, and the non-vararg ones that take the arguments
 *     form one chain: the nearest of them (kotlinc prefers the candidate
 *     that needs no vararg). A declarer of unknown shape (min_params -1: a Java
 *     declaration, a list at the cap, damaged marks, a registration without
 *     a syntax tree) or a site whose arguments cannot be read leaves no
 *     answer.
 * Declarers on separate branches: no answer. The walk holds at most
 * KT_SUPER_CAP types, KT_SUPER_DECLARERS declaring types and KT_SUPER_REGS
 * registrations of m in one type; a walk that meets more gives no answer
 * once two types declare m (with fewer, the member lookup's answer). */
static const CBMRegisteredFunc *kt_super_target(KotlinLSPContext *ctx, const char *start,
                                                const char *method_name, KtCallArgs args) {
    const char *queue[KT_SUPER_CAP];
    int qtail = 0;
    queue[qtail++] = start;
    const char *decl[KT_SUPER_DECLARERS];
    const CBMRegisteredFunc *regs[KT_SUPER_DECLARERS][KT_SUPER_REGS];
    int nregs[KT_SUPER_DECLARERS];
    int nd = 0;
    int declaring = 0;     /* types declaring m met, kept or not */
    bool overflow = false; /* a cap met: the walk or its declarers are not all held */
    for (int qhead = 0; qhead < qtail; qhead++) {
        const char *cur = queue[qhead];
        bool seen = false;
        for (int v = 0; v < qhead; v++) {
            if (strcmp(queue[v], cur) == 0) {
                seen = true;
                break;
            }
        }
        if (seen) {
            continue;
        }
        const CBMRegisteredFunc *found[KT_SUPER_REGS];
        int n = cbm_registry_lookup_funcs(ctx->registry, kt_join_dot(ctx->arena, cur, method_name),
                                          found, KT_SUPER_REGS);
        if (n > 0) {
            declaring++;
            if (nd == KT_SUPER_DECLARERS || n > KT_SUPER_REGS) {
                overflow = true;
            } else {
                decl[nd] = cur;
                nregs[nd] = n;
                for (int r = 0; r < n; r++) {
                    regs[nd][r] = found[r];
                }
                nd++;
            }
        }
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, cur);
        for (int i = 0; rt && rt->embedded_types && rt->embedded_types[i]; i++) {
            if (qtail == KT_SUPER_CAP) {
                overflow = true; /* supertypes left that the walk cannot hold */
                break;
            }
            queue[qtail++] = rt->embedded_types[i];
        }
    }
    if (declaring < 2) {
        return kotlin_lookup_method(ctx, start, method_name);
    }
    if (overflow) {
        return NULL;
    }
    bool same_types = true;
    bool same_vararg = true;
    for (int d = 0; d < nd; d++) {
        for (int r = 0; r < nregs[d]; r++) {
            same_types = same_types && kt_same_params(regs[0][0], regs[d][r]);
            same_vararg = same_vararg && kt_reg_vararg(regs[0][0]) == kt_reg_vararg(regs[d][r]);
        }
    }
    if (same_types && same_vararg) {
        for (int d = 0; d < nd; d++) {
            bool all = true;
            for (int o = 0; o < nd && all; o++) {
                all = o == d || kt_type_reaches(ctx, decl[d], decl[o]);
            }
            if (all) {
                return kt_chain_takes(regs[d][0], args) ? regs[d][0] : NULL;
            }
        }
        return NULL;
    }
    if (args.n < 0) {
        return NULL;
    }
    const CBMRegisteredFunc *taker = NULL;
    int takers = 0;
    /* The tie between declarers of equal types: the non-vararg ones that take
     * the arguments (each with n equal to its declared count). */
    const CBMRegisteredFunc *exact[KT_SUPER_DECLARERS];
    int exact_decl[KT_SUPER_DECLARERS];
    int nexact = 0;
    for (int d = 0; d < nd; d++) {
        const CBMRegisteredFunc *takes = NULL;
        const CBMRegisteredFunc *takes_plain = NULL;
        for (int r = 0; r < nregs[d]; r++) {
            const CBMRegisteredFunc *f = regs[d][r];
            if (f->min_params < 0 || kt_param_count(f) < 0) {
                return NULL; /* a declarer of unknown shape */
            }
            if (!kt_reg_takes(f, args)) {
                continue;
            }
            takes = takes ? takes : f;
            if (!kt_reg_vararg(f)) {
                takes_plain = takes_plain ? takes_plain : f;
            }
        }
        if (takes) {
            takers++;
            taker = takes;
        }
        if (takes_plain) {
            exact[nexact] = takes_plain;
            exact_decl[nexact++] = d;
        }
    }
    if (takers == 1) {
        return taker;
    }
    if (takers < 2 || !same_types || args.spreads > 0 || nexact == 0) {
        return NULL;
    }
    /* kotlinc prefers the candidate that needs no vararg: the nearest of the
     * non-vararg declarers that take the arguments, when they form one
     * chain. */
    for (int e = 0; e < nexact; e++) {
        bool all = true;
        for (int o = 0; o < nexact && all; o++) {
            all = o == e || kt_type_reaches(ctx, decl[exact_decl[e]], decl[exact_decl[o]]);
        }
        if (all) {
            return exact[e];
        }
    }
    return NULL;
}

/* Whether an argument is spread (`*xs`): tree-sitter-kotlin's
 * spread_expression, as the argument or directly under it. */
static bool kt_argument_is_spread(TSNode arg) {
    if (kt_node_is(arg, "spread_expression")) {
        return true;
    }
    uint32_t cc = ts_node_named_child_count(arg);
    for (uint32_t i = 0; i < cc; i++) {
        if (kt_node_is(ts_node_named_child(arg, i), "spread_expression")) {
            return true;
        }
    }
    return false;
}

/* The arguments a call passes (KtCallArgs): the non-extra named children of
 * its argument list (value_argument nodes, named ones included, or bare
 * expressions in older grammars), each spread one counted in `spreads` too,
 * plus one for a trailing annotated lambda or lambda literal (kotlinc's last
 * argument), whether under `call_suffix` or directly under the call. n -1
 * when `call` is no call. */
static KtCallArgs kt_call_args(TSNode call) {
    KtCallArgs args = {-1, 0};
    if (ts_node_is_null(call) || !kt_node_is(call, "call_expression")) {
        return args;
    }
    args.n = 0;
    uint32_t nc = ts_node_named_child_count(call);
    for (uint32_t i = 1; i < nc; i++) {
        TSNode part = ts_node_named_child(call, i);
        uint32_t pn = kt_node_is(part, "call_suffix") ? ts_node_named_child_count(part) : 1;
        for (uint32_t j = 0; j < pn; j++) {
            TSNode c = kt_node_is(part, "call_suffix") ? ts_node_named_child(part, j) : part;
            if (kt_node_is(c, "value_arguments")) {
                uint32_t an = ts_node_named_child_count(c);
                for (uint32_t k = 0; k < an; k++) {
                    TSNode arg = ts_node_named_child(c, k);
                    if (ts_node_is_extra(arg)) {
                        continue;
                    }
                    args.n++;
                    args.spreads += kt_argument_is_spread(arg) ? 1 : 0;
                }
            } else if (kt_node_is(c, "annotated_lambda") || kt_node_is(c, "lambda_literal")) {
                args.n++;
            }
        }
    }
    return args;
}

/* The written last segment of a type name, without type arguments
 * (`a.b.Outer<T>` -> `Outer`), in the arena; NULL for an empty name. */
static const char *kt_type_last_segment(CBMArena *arena, const char *text) {
    if (!text) {
        return NULL;
    }
    size_t len = strcspn(text, "<");
    while (len > 0 && (text[len - 1] == ' ' || text[len - 1] == '?')) {
        len--;
    }
    size_t start = len;
    while (start > 0 && text[start - 1] != '.') {
        start--;
    }
    return len > start ? cbm_arena_strndup(arena, text + start, len - start) : NULL;
}

/* The label of `super@Label` or `super<T>@Label` as written (the name after
 * the '@'), in the arena; NULL when the super has none. */
static const char *kt_super_label(KotlinLSPContext *ctx, TSNode super_node) {
    const char *text = kt_node_text(ctx, super_node);
    const char *at = text ? strrchr(text, '@') : NULL;
    if (!at) {
        return NULL;
    }
    at++;
    while (*at == ' ' || *at == '`') {
        at++;
    }
    size_t len = strcspn(at, " `\t\r\n");
    return len > 0 ? cbm_arena_strndup(ctx->arena, at, len) : NULL;
}

/* Where `super` starts the walk. Plain `super`: the class's first supertype
 * (enclosing_super_qn). `super<T>`: the one direct supertype whose written
 * last segment is T's; NULL when none or several are. A label naming the
 * innermost enclosing class itself (`super@Self`) is no label; any other
 * label (`super@Outer`) and any other form the walk cannot place: NULL. */
static const char *kt_super_start(KotlinLSPContext *ctx, TSNode super_node) {
    const char *label = kt_super_label(ctx, super_node);
    if (label) {
        const char *self = kt_type_last_segment(ctx->arena, ctx->enclosing_class_qn);
        if (!self || strcmp(label, self) != 0) {
            return NULL;
        }
    }
    TSNode type;
    memset(&type, 0, sizeof(type));
    uint32_t nc = ts_node_named_child_count(super_node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(super_node, i);
        if (ts_node_is_extra(c)) {
            continue;
        }
        bool is_type = kt_node_is(c, "user_type") || kt_node_is(c, "type");
        if (label && !is_type) {
            continue; /* the label's own node */
        }
        if (!ts_node_is_null(type) || !is_type) {
            return NULL;
        }
        type = c;
    }
    if (ts_node_is_null(type)) {
        return ctx->enclosing_super_qn;
    }
    const char *want = kt_type_last_segment(ctx->arena, kt_node_text(ctx, type));
    const char *found = NULL;
    for (int i = 0; want && ctx->enclosing_supers && ctx->enclosing_supers[i]; i++) {
        const char *seg = kt_type_last_segment(ctx->arena, ctx->enclosing_supers[i]);
        if (seg && strcmp(seg, want) == 0) {
            if (found) {
                return NULL;
            }
            found = ctx->enclosing_supers[i];
        }
    }
    return found;
}

const CBMRegisteredFunc *kotlin_lookup_method(KotlinLSPContext *ctx, const char *class_qn,
                                              const char *method_name) {
    if (!ctx || !class_qn || !method_name || !ctx->registry) {
        return NULL;
    }

    /* Walk the alias chain iteratively, then the super chain, all using
     * a single visited-set so we cannot loop. */
    enum { VISIT_CAP = 32 };
    const char *visited[VISIT_CAP];
    int visited_n = 0;

    const char *queue[VISIT_CAP];
    int qhead = 0;
    int qtail = 0;
    queue[qtail++] = class_qn;

    while (qhead < qtail) {
        const char *cur_qn = queue[qhead++];
        if (!cur_qn) {
            continue;
        }
        bool seen = false;
        for (int v = 0; v < visited_n; v++) {
            if (strcmp(visited[v], cur_qn) == 0) {
                seen = true;
                break;
            }
        }
        if (seen) {
            continue;
        }
        if (visited_n < VISIT_CAP) {
            visited[visited_n++] = cur_qn;
        }

        /* Direct func registry hit (also follows alias chain internally
         * via cbm_registry_lookup_method_aliased). */
        const CBMRegisteredFunc *rf =
            cbm_registry_lookup_method_aliased(ctx->registry, cur_qn, method_name);
        if (rf) {
            /* A member wins over an extension of the same name (Kotlin
             * resolution). The file's own extension functions carry the
             * extended class as receiver_type, so the receiver lookup can
             * return `fun Builder.add(..)` for a call meant for the member
             * `Builder.add`; the member's QN nests under the class. */
            size_t cur_len = strlen(cur_qn);
            bool is_member = rf->qualified_name &&
                             strncmp(rf->qualified_name, cur_qn, cur_len) == 0 &&
                             rf->qualified_name[cur_len] == '.';
            if (!is_member) {
                const CBMRegisteredFunc *member = cbm_registry_lookup_func(
                    ctx->registry, kt_join_dot(ctx->arena, cur_qn, method_name));
                if (member) {
                    return member;
                }
            }
            return rf;
        }

        /* method_names fallback */
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, cur_qn);
        if (rt && rt->method_names) {
            for (int i = 0; rt->method_names[i]; i++) {
                if (strcmp(rt->method_names[i], method_name) == 0) {
                    return kt_synth_method(ctx, cur_qn, method_name);
                }
            }
        }
        if (!rt) {
            continue;
        }
        /* Enqueue alias target */
        if (rt->alias_of && qtail < VISIT_CAP) {
            queue[qtail++] = rt->alias_of;
        }
        /* Enqueue super-chain */
        if (rt->embedded_types) {
            for (int i = 0; rt->embedded_types[i] && qtail < VISIT_CAP; i++) {
                queue[qtail++] = rt->embedded_types[i];
            }
        }
    }
    return NULL;
}

/* Return the graph-facing QN of an explicitly declared constructor. Kotlin
 * constructors are not inherited, so use direct registry lookups rather than
 * kotlin_lookup_method's alias/super walk. The same-file registrar records a
 * secondary constructor as `<init>`; the definition extractor materializes it
 * under the class name so reference-site and graph target share the same leaf. */
static const char *kt_materialized_constructor_qn(KotlinLSPContext *ctx, const char *class_qn) {
    if (!ctx || !ctx->registry || !class_qn) {
        return NULL;
    }
    const char *class_name = kt_short(class_qn);
    if (!class_name || !class_name[0]) {
        return NULL;
    }
    const CBMRegisteredFunc *named =
        cbm_registry_lookup_method(ctx->registry, class_qn, class_name);
    if (named && named->qualified_name) {
        return named->qualified_name;
    }
    const CBMRegisteredFunc *init = cbm_registry_lookup_method(ctx->registry, class_qn, "<init>");
    return init ? kt_join_dot(ctx->arena, class_qn, class_name) : NULL;
}

/* Look up a property/field on a class, walking the super-chain depth-first
 * in declaration order. Iterative with a visited set: a class registered as
 * its own supertype (`class Foo : Foo()` with no import of the base) or two
 * classes that extend each other used to recurse until the stack overflowed.
 * At most KT_SUPER_CAP types are visited, as in the other super walks. */
const CBMType *kotlin_lookup_property_type(KotlinLSPContext *ctx, const char *class_qn,
                                           const char *prop_name) {
    if (!ctx || !class_qn || !prop_name || !ctx->registry) {
        return cbm_type_unknown();
    }
    const char *stack[KT_SUPER_CAP];
    const char *seen[KT_SUPER_CAP];
    int sp = 0;
    int seen_count = 0;
    stack[sp++] = class_qn;
    while (sp > 0 && seen_count < KT_SUPER_CAP) {
        const char *cur = stack[--sp];
        bool visited = false;
        for (int i = 0; i < seen_count && !visited; i++) {
            visited = strcmp(seen[i], cur) == 0;
        }
        if (visited) {
            continue;
        }
        seen[seen_count++] = cur;
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, cur);
        if (!rt) {
            continue;
        }
        bool declared = false;
        if (rt->field_names && rt->field_types) {
            for (int i = 0; rt->field_names[i] && !declared; i++) {
                if (strcmp(rt->field_names[i], prop_name) == 0) {
                    /* The class itself answers even with an unknown type; a
                     * supertype's unknown answer ends only its own branch. */
                    if (seen_count == 1 || !cbm_type_is_unknown(rt->field_types[i])) {
                        return rt->field_types[i];
                    }
                    declared = true;
                }
            }
        }
        if (!declared && rt->embedded_types) {
            int n = 0;
            while (rt->embedded_types[n]) {
                n++;
            }
            /* Push the first supertypes that fit, last one first, so the
             * first supertype is walked next, as the recursion did. */
            if (n > KT_SUPER_CAP - sp) {
                n = KT_SUPER_CAP - sp;
            }
            for (int i = n - 1; i >= 0; i--) {
                stack[sp++] = rt->embedded_types[i];
            }
        }
    }
    return cbm_type_unknown();
}

/* ── package and import parsing ───────────────────────────────────── */

static const char *kt_parse_package_header(KotlinLSPContext *ctx, TSNode header) {
    if (ts_node_is_null(header)) {
        return "";
    }
    /* package_header: 'package' identifier ('.' identifier)* ';'
     * The grammar has either `qualified_identifier` or a sequence of
     * identifiers; we extract the textual span between 'package' and
     * the trailing semi/newline. */
    TSNode qid = kt_child_kind_named(header, "qualified_identifier");
    if (ts_node_is_null(qid)) {
        qid = kt_name_child(header);
    }
    if (ts_node_is_null(qid)) {
        return "";
    }
    char *txt = kt_node_text(ctx, qid);
    if (!txt) {
        return "";
    }
    /* Strip whitespace around dots */
    char *out = (char *)cbm_arena_alloc(ctx->arena, strlen(txt) + 1);
    if (!out) {
        return "";
    }
    int oi = 0;
    for (int i = 0; txt[i]; i++) {
        if (txt[i] != ' ' && txt[i] != '\t' && txt[i] != '\n' && txt[i] != '\r') {
            out[oi++] = txt[i];
        }
    }
    out[oi] = '\0';
    return out;
}

static void kt_parse_import_directive(KotlinLSPContext *ctx, TSNode imp) {
    if (ts_node_is_null(imp)) {
        return;
    }
    /* Tree-sitter shape:
     *   import 'import' qualified_identifier ('.*' | 'as' identifier)?
     */
    TSNode qid = kt_child_kind_named(imp, "qualified_identifier");
    if (ts_node_is_null(qid)) {
        qid = kt_name_child(imp);
    }
    if (ts_node_is_null(qid)) {
        return;
    }
    char *qid_text = kt_node_text(ctx, qid);
    if (!qid_text) {
        return;
    }
    /* Compress whitespace */
    char *cleaned = (char *)cbm_arena_alloc(ctx->arena, strlen(qid_text) + 1);
    int oi = 0;
    for (int i = 0; qid_text[i]; i++) {
        if (qid_text[i] != ' ' && qid_text[i] != '\t' && qid_text[i] != '\n' &&
            qid_text[i] != '\r') {
            cleaned[oi++] = qid_text[i];
        }
    }
    cleaned[oi] = '\0';

    /* Detect wildcard suffix `.*` in raw text */
    char *full_text = kt_node_text(ctx, imp);
    bool wildcard = (full_text && strstr(full_text, ".*"));

    /* Detect `as <alias>` */
    const char *alias = NULL;
    if (full_text) {
        const char *as_kw = strstr(full_text, " as ");
        if (as_kw) {
            const char *p = as_kw + 4;
            while (*p == ' ' || *p == '\t') {
                p++;
            }
            char *al = (char *)cbm_arena_alloc(ctx->arena, 128);
            if (al) {
                int ai = 0;
                while (*p && (isalnum((unsigned char)*p) || *p == '_') && ai < 127) {
                    al[ai++] = *p++;
                }
                al[ai] = '\0';
                if (ai > 0) {
                    alias = al;
                }
            }
        }
    }

    if (wildcard) {
        kotlin_lsp_add_import(ctx, NULL, cleaned, CBM_KT_USE_WILDCARD);
        return;
    }

    /* Default: kind = UNKNOWN — we'll match it both ways at lookup time. */
    const char *local = alias ? alias : kt_short(cleaned);
    kotlin_lsp_add_import(ctx, local, cleaned, CBM_KT_USE_UNKNOWN);
}

/* ── definition collection ────────────────────────────────────────── */

/* Walk top-level declarations once to discover classes and top-level fns
 * so that intra-file references can resolve regardless of ordering. */
static void kt_collect_top_level_decls(KotlinLSPContext *ctx, TSNode root) {
    if (ts_node_is_null(root)) {
        return;
    }
    uint32_t nc = ts_node_named_child_count(root);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(root, i);
        const char *kind = ts_node_type(c);
        /* The vendored Kotlin grammar can't parse `interface` at file
         * scope (and a few other constructs), producing an ERROR node
         * that wraps everything that followed. Recurse into ERROR so
         * we can still register the class/function declarations the
         * parser managed to recognize inside it. */
        if (strcmp(kind, "ERROR") == 0) {
            kt_collect_top_level_decls(ctx, c);
            continue;
        }
        if (strcmp(kind, "class_declaration") == 0) {
            kt_process_class_decl(ctx, c);
        } else if (strcmp(kind, "object_declaration") == 0) {
            kt_process_object_decl(ctx, c, false, NULL);
        } else if (strcmp(kind, "function_declaration") == 0) {
            kt_process_function_decl(ctx, c);
        } else if (strcmp(kind, "property_declaration") == 0) {
            kt_process_property_decl(ctx, c);
        } else if (strcmp(kind, "type_alias") == 0) {
            /* type_alias: 'typealias' name '=' type */
            TSNode name = kt_field_named(c, "name");
            if (ts_node_is_null(name)) {
                name = kt_name_child(c);
            }
            char *n = kt_node_text(ctx, name);
            if (!n) {
                continue;
            }
            CBMRegisteredType rt = {0};
            rt.qualified_name = kt_join_dot(ctx->arena, ctx->package_qn, n);
            rt.short_name = n;
            /* Capture the underlying type and stamp alias_of so that
             * cbm_registry_resolve_alias / lookup_method_aliased follow
             * the chain to e.g. kotlin.Int's methods. */
            TSNode rhs = kt_field_named(c, "type");
            if (ts_node_is_null(rhs)) {
                /* Find first type-shaped named child after the name */
                static const char *type_kinds[] = {"user_type",
                                                   "nullable_type",
                                                   "non_nullable_type",
                                                   "parenthesized_type",
                                                   "type",
                                                   "function_type",
                                                   NULL};
                uint32_t name_end = ts_node_end_byte(name);
                uint32_t kc = ts_node_named_child_count(c);
                for (uint32_t j = 0; j < kc; j++) {
                    TSNode tc = ts_node_named_child(c, j);
                    if (ts_node_is_null(tc)) {
                        continue;
                    }
                    if (ts_node_start_byte(tc) < name_end) {
                        continue;
                    }
                    if (kt_node_kind_in(tc, type_kinds)) {
                        rhs = tc;
                        break;
                    }
                }
            }
            if (!ts_node_is_null(rhs)) {
                const CBMType *underlying = kotlin_parse_type_node(ctx, rhs);
                if (underlying && underlying->kind == CBM_TYPE_NAMED &&
                    underlying->data.named.qualified_name) {
                    rt.alias_of = underlying->data.named.qualified_name;
                }
            }
            cbm_registry_add_type((CBMTypeRegistry *)ctx->registry, rt);
        }
    }
}

static const char *kt_qn_for_class_decl(KotlinLSPContext *ctx, TSNode class_node) {
    TSNode name = kt_field_named(class_node, "name");
    if (ts_node_is_null(name)) {
        name = kt_name_child(class_node);
    }
    if (ts_node_is_null(name)) {
        return NULL;
    }
    char *short_name = kt_node_text(ctx, name);
    if (!short_name) {
        return NULL;
    }
    if (ctx->enclosing_class_qn) {
        return kt_join_dot(ctx->arena, ctx->enclosing_class_qn, short_name);
    }
    return kt_join_dot(ctx->arena, ctx->package_qn, short_name);
}

static void kt_process_class_decl(KotlinLSPContext *ctx, TSNode node) {
    const char *class_qn = kt_qn_for_class_decl(ctx, node);
    if (!class_qn) {
        return;
    }
    /* Register the class skeleton */
    CBMRegisteredType rt = {0};
    rt.qualified_name = class_qn;
    rt.short_name = kt_short(class_qn);

    /* Collect inheritance. Older grammars wrap specifiers in a
     * `delegation_specifiers` node; newer tree-sitter-kotlin places
     * `delegation_specifier` directly under the class declaration. */
    TSNode delegation = kt_child_kind(node, "delegation_specifiers");
    {
        TSNode dcontainer = ts_node_is_null(delegation) ? node : delegation;
        const char *parents[16];
        int parent_count = 0;
        uint32_t dnc = ts_node_named_child_count(dcontainer);
        for (uint32_t di = 0; di < dnc && parent_count < 15; di++) {
            TSNode dc = ts_node_named_child(dcontainer, di);
            if (kt_node_is(dc, "delegation_specifier")) {
                /* Find user_type or constructor_invocation */
                TSNode ut = kt_find_descendant_kind(dc, "user_type", 4);
                if (ts_node_is_null(ut)) {
                    ut = kt_find_descendant_kind(dc, "constructor_invocation", 4);
                    if (!ts_node_is_null(ut)) {
                        ut = kt_find_descendant_kind(ut, "user_type", 3);
                    }
                }
                if (!ts_node_is_null(ut)) {
                    char *name_text = kt_node_text(ctx, ut);
                    if (name_text) {
                        /* Strip generics */
                        char *lt = strchr(name_text, '<');
                        if (lt) {
                            *lt = '\0';
                        }
                        const char *resolved = kotlin_resolve_class_name(ctx, name_text);
                        if (resolved) {
                            parents[parent_count++] = resolved;
                        }
                    }
                }
            }
        }
        if (parent_count > 0) {
            const char **embedded = (const char **)cbm_arena_alloc(
                ctx->arena, sizeof(const char *) * (size_t)(parent_count + 1));
            if (embedded) {
                for (int p = 0; p < parent_count; p++) {
                    embedded[p] = parents[p];
                }
                embedded[parent_count] = NULL;
                rt.embedded_types = embedded;
            }
        }
    }

    /* Determine if interface */
    TSNode mods = kt_child_kind(node, "modifiers");
    bool is_interface = false;
    if (!ts_node_is_null(mods)) {
        char *mod_text = kt_node_text(ctx, mods);
        if (mod_text && strstr(mod_text, "interface") != NULL) {
            is_interface = true;
        }
    }
    /* Also possible: the class_declaration's first child is 'class' or
     * 'interface' keyword text. */
    {
        char *full = kt_node_text(ctx, node);
        if (full) {
            /* crude check: starts-with "interface " (after modifiers). */
            const char *p = full;
            while (*p && (*p == ' ' || *p == '\t' || *p == '\n')) {
                p++;
            }
            /* Skip annotations + modifiers tokens */
            while (*p && *p != 'c' && *p != 'i') {
                /* find class/interface keyword */
                const char *cls = strstr(p, "class ");
                const char *iface = strstr(p, "interface ");
                if (cls && (!iface || cls < iface)) {
                    p = cls;
                    break;
                }
                if (iface) {
                    p = iface;
                    break;
                }
                p = "";
            }
            if (p && strncmp(p, "interface", 9) == 0) {
                is_interface = true;
            }
        }
    }
    rt.is_interface = is_interface;

    /* Collect class fields BEFORE registering the type. Source 1: primary
     * constructor val/var parameters. Source 2: class-body val/var
     * `property_declaration` nodes (e.g. `private val data = ...`). Both
     * become accessible via `name`-based scope lookup inside any method. */
    const char *fnames[64];
    const CBMType *ftypes[64];
    int field_count = 0;

    TSNode pc = kt_child_kind(node, "primary_constructor");
    if (!ts_node_is_null(pc)) {
        /* Older grammars wrap params in a `class_parameters` node; newer
         * tree-sitter-kotlin places `class_parameter` directly under the
         * primary_constructor. */
        TSNode params = kt_find_descendant_kind(pc, "class_parameters", 3);
        TSNode pcontainer = ts_node_is_null(params) ? pc : params;
        {
            uint32_t pnc = ts_node_named_child_count(pcontainer);
            for (uint32_t pi = 0; pi < pnc && field_count < 63; pi++) {
                TSNode p = ts_node_named_child(pcontainer, pi);
                if (!kt_node_is(p, "class_parameter")) {
                    continue;
                }
                char *p_text = kt_node_text(ctx, p);
                if (!p_text) {
                    continue;
                }
                bool has_val_var = (strstr(p_text, "val ") || strstr(p_text, "var "));
                if (!has_val_var) {
                    continue;
                }
                TSNode name_node = kt_field_named(p, "name");
                if (ts_node_is_null(name_node)) {
                    name_node = kt_name_child(p);
                }
                if (ts_node_is_null(name_node)) {
                    continue;
                }
                char *fname = kt_node_text(ctx, name_node);
                if (!fname) {
                    continue;
                }
                TSNode type_node = kt_field_named(p, "type");
                if (ts_node_is_null(type_node)) {
                    type_node = kt_child_kind(p, "user_type");
                }
                if (ts_node_is_null(type_node)) {
                    type_node = kt_child_kind(p, "nullable_type");
                }
                const CBMType *ft = ts_node_is_null(type_node)
                                        ? cbm_type_unknown()
                                        : kotlin_parse_type_node(ctx, type_node);
                fnames[field_count] = fname;
                ftypes[field_count] = ft;
                field_count++;
            }
        }
    }

    /* Class-body property declarations. */
    TSNode body_for_props = kt_child_kind(node, "class_body");
    if (!ts_node_is_null(body_for_props)) {
        uint32_t bnc = ts_node_named_child_count(body_for_props);
        for (uint32_t i = 0; i < bnc && field_count < 63; i++) {
            TSNode m = ts_node_named_child(body_for_props, i);
            if (!kt_node_is(m, "property_declaration")) {
                continue;
            }
            TSNode var = kt_child_kind(m, "variable_declaration");
            if (ts_node_is_null(var)) {
                continue;
            }
            TSNode id = kt_name_child(var);
            if (ts_node_is_null(id)) {
                id = kt_child_kind_named(var, "simple_identifier");
            }
            if (ts_node_is_null(id)) {
                continue;
            }
            char *pname = kt_node_text(ctx, id);
            if (!pname) {
                continue;
            }
            /* Determine type from annotation or initializer. */
            TSNode type_node = kt_child_kind(var, "type");
            if (ts_node_is_null(type_node)) {
                type_node = kt_child_kind(var, "user_type");
            }
            if (ts_node_is_null(type_node)) {
                type_node = kt_child_kind(var, "nullable_type");
            }
            const CBMType *pt = cbm_type_unknown();
            if (!ts_node_is_null(type_node)) {
                pt = kotlin_parse_type_node(ctx, type_node);
            } else {
                /* Try inferring from initializer expression. */
                uint32_t mnc = ts_node_named_child_count(m);
                for (uint32_t k = 0; k < mnc; k++) {
                    TSNode mc = ts_node_named_child(m, k);
                    const char *mk = ts_node_type(mc);
                    if (strcmp(mk, "variable_declaration") == 0 || strcmp(mk, "modifiers") == 0) {
                        continue;
                    }
                    pt = kotlin_eval_expr_type(ctx, mc);
                    if (!cbm_type_is_unknown(pt)) {
                        break;
                    }
                }
            }
            fnames[field_count] = pname;
            ftypes[field_count] = pt;
            field_count++;
        }
    }

    if (field_count > 0) {
        const char **fn = (const char **)cbm_arena_alloc(ctx->arena, sizeof(const char *) *
                                                                         (size_t)(field_count + 1));
        const CBMType **ft = (const CBMType **)cbm_arena_alloc(
            ctx->arena, sizeof(const CBMType *) * (size_t)(field_count + 1));
        if (fn && ft) {
            for (int i = 0; i < field_count; i++) {
                fn[i] = fnames[i];
                ft[i] = ftypes[i];
            }
            fn[field_count] = NULL;
            ft[field_count] = NULL;
            rt.field_names = fn;
            rt.field_types = ft;
        }
    }

    cbm_registry_add_type((CBMTypeRegistry *)ctx->registry, rt);
    kt_own_graph_record(ctx, class_qn, kt_short(class_qn), false);

    /* Recurse into body for nested types and members */
    TSNode body = kt_child_kind(node, "class_body");
    if (ts_node_is_null(body)) {
        body = kt_child_kind(node, "enum_class_body");
    }
    if (!ts_node_is_null(body)) {
        const char *prev_class = ctx->enclosing_class_qn;
        ctx->enclosing_class_qn = class_qn;
        kt_register_class_members(ctx, class_qn, body, false);
        ctx->enclosing_class_qn = prev_class;
    }
}

static void kt_process_object_decl(KotlinLSPContext *ctx, TSNode node, bool is_companion,
                                   const char *outer_class_qn) {
    TSNode name = kt_field_named(node, "name");
    if (ts_node_is_null(name)) {
        name = kt_name_child(node);
    }
    char *short_name = ts_node_is_null(name) ? NULL : kt_node_text(ctx, name);
    const char *obj_qn = NULL;
    if (is_companion) {
        /* `companion object [Name]` — if no name given, use "Companion" */
        const char *companion_name = (short_name && *short_name) ? short_name : "Companion";
        obj_qn = kt_join_dot(ctx->arena, outer_class_qn ? outer_class_qn : ctx->enclosing_class_qn,
                             companion_name);
    } else {
        if (!short_name) {
            return;
        }
        if (ctx->enclosing_class_qn) {
            obj_qn = kt_join_dot(ctx->arena, ctx->enclosing_class_qn, short_name);
        } else {
            obj_qn = kt_join_dot(ctx->arena, ctx->package_qn, short_name);
        }
    }

    CBMRegisteredType rt = {0};
    rt.qualified_name = obj_qn;
    rt.short_name = kt_short(obj_qn);

    /* Inheritance for object (delegation_specifiers wrapper in older grammars,
     * else delegation_specifier directly under the object declaration). */
    TSNode delegation = kt_child_kind(node, "delegation_specifiers");
    {
        TSNode dcontainer = ts_node_is_null(delegation) ? node : delegation;
        const char *parents[16];
        int parent_count = 0;
        uint32_t dnc = ts_node_named_child_count(dcontainer);
        for (uint32_t di = 0; di < dnc && parent_count < 15; di++) {
            TSNode dc = ts_node_named_child(dcontainer, di);
            if (!kt_node_is(dc, "delegation_specifier")) {
                continue;
            }
            TSNode ut = kt_find_descendant_kind(dc, "user_type", 4);
            if (!ts_node_is_null(ut)) {
                char *t = kt_node_text(ctx, ut);
                if (t) {
                    char *lt = strchr(t, '<');
                    if (lt) {
                        *lt = '\0';
                    }
                    const char *resolved = kotlin_resolve_class_name(ctx, t);
                    if (resolved) {
                        parents[parent_count++] = resolved;
                    }
                }
            }
        }
        if (parent_count > 0) {
            const char **embedded = (const char **)cbm_arena_alloc(
                ctx->arena, sizeof(const char *) * (size_t)(parent_count + 1));
            if (embedded) {
                for (int p = 0; p < parent_count; p++) {
                    embedded[p] = parents[p];
                }
                embedded[parent_count] = NULL;
                rt.embedded_types = embedded;
            }
        }
    }

    rt.is_object = true; /* object / companion object → static-like member calls */
    cbm_registry_add_type((CBMTypeRegistry *)ctx->registry, rt);
    kt_own_graph_record(ctx, obj_qn, kt_short(obj_qn), is_companion);

    /* Recurse into body */
    TSNode body = kt_child_kind(node, "class_body");
    if (ts_node_is_null(body)) {
        body = kt_child_kind(node, "enum_class_body");
    }
    if (!ts_node_is_null(body)) {
        const char *prev_class = ctx->enclosing_class_qn;
        const char *prev_companion = ctx->enclosing_companion_qn;
        ctx->enclosing_class_qn = obj_qn;
        if (is_companion) {
            ctx->enclosing_companion_qn = obj_qn;
        }
        kt_register_class_members(ctx, obj_qn, body, true);
        ctx->enclosing_class_qn = prev_class;
        ctx->enclosing_companion_qn = prev_companion;
    }
}

static void kt_register_class_members(KotlinLSPContext *ctx, const char *class_qn, TSNode body,
                                      bool is_object) {
    (void)is_object;
    if (ts_node_is_null(body)) {
        return;
    }
    uint32_t nc = ts_node_named_child_count(body);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(body, i);
        const char *kind = ts_node_type(c);
        if (strcmp(kind, "function_declaration") == 0) {
            /* Method */
            TSNode name = kt_field_named(c, "name");
            if (ts_node_is_null(name)) {
                name = kt_name_child(c);
            }
            char *fname = kt_node_text(ctx, name);
            if (!fname) {
                continue;
            }
            CBMRegisteredFunc rf = {0};
            rf.qualified_name = kt_join_dot(ctx->arena, class_qn, fname);
            rf.short_name = fname;
            rf.receiver_type = class_qn;
            kt_param_shape_from_ast(ctx, &rf, c);
            if (cbm_kotlin_decl_is_override(c, ctx->source)) {
                rf.flags |= CBM_FUNC_FLAG_OVERRIDE;
            }
            const CBMType **param_types = kt_signature_param_types_from_ast(ctx, c);
            const CBMType *return_type = NULL;
            /* Capture return type for chain tracking. */
            TSNode rt_node = kt_find_return_type(c);
            if (!ts_node_is_null(rt_node)) {
                return_type = kotlin_parse_type_node(ctx, rt_node);
            }
            rf.signature = kt_build_func_sig_with_return(ctx, param_types, return_type);
            /* DSL receiver detection: scan the function's parameters for
             * a function_type node whose first child is a `user_type`
             * (the receiver, as in `Foo.() -> Unit`). Stash the receiver
             * QN in decorator_qns[0] with a `lambda_receiver:` prefix
             * so kt_process_call_with_lambda can pick it up at the call
             * site and propagate it as the lambda's `this`. */
            {
                TSNode params = kt_child_kind(c, "function_value_parameters");
                if (!ts_node_is_null(params)) {
                    uint32_t pnc = ts_node_named_child_count(params);
                    for (uint32_t pi = 0; pi < pnc; pi++) {
                        TSNode p = ts_node_named_child(params, pi);
                        if (!kt_node_is(p, "parameter")) {
                            continue;
                        }
                        TSNode tn = kt_field_named(p, "type");
                        if (ts_node_is_null(tn)) {
                            tn = kt_child_kind(p, "type");
                        }
                        if (ts_node_is_null(tn)) {
                            tn = kt_child_kind(p, "function_type");
                        }
                        TSNode ft = kt_node_is(tn, "function_type")
                                        ? tn
                                        : kt_find_descendant_kind(tn, "function_type", 3);
                        if (ts_node_is_null(ft)) {
                            continue;
                        }
                        TSNode recv = kt_child_kind_named(ft, "user_type");
                        if (ts_node_is_null(recv)) {
                            continue;
                        }
                        char *rt_text = kt_node_text(ctx, recv);
                        if (!rt_text) {
                            continue;
                        }
                        const char *resolved = kotlin_resolve_class_name(ctx, rt_text);
                        if (!resolved) {
                            continue;
                        }
                        const char **dq =
                            (const char **)cbm_arena_alloc(ctx->arena, 2 * sizeof(const char *));
                        if (dq) {
                            char *tag = (char *)cbm_arena_alloc(
                                ctx->arena, strlen("lambda_receiver:") + strlen(resolved) + 1);
                            if (tag) {
                                strcpy(tag, "lambda_receiver:");
                                strcat(tag, resolved);
                                dq[0] = tag;
                                dq[1] = NULL;
                                rf.decorator_qns = dq;
                            }
                        }
                        break;
                    }
                }
            }
            cbm_registry_add_func((CBMTypeRegistry *)ctx->registry, rf);
        } else if (strcmp(kind, "property_declaration") == 0) {
            /* Property — we don't track types deeply here, just register existence */
            (void)c;
        } else if (strcmp(kind, "object_declaration") == 0) {
            /* Could be `companion object` or nested `object` */
            char *otext = kt_node_text(ctx, c);
            bool is_comp = otext && strstr(otext, "companion");
            const char *prev_class = ctx->enclosing_class_qn;
            ctx->enclosing_class_qn = class_qn;
            kt_process_object_decl(ctx, c, is_comp, class_qn);
            ctx->enclosing_class_qn = prev_class;
        } else if (strcmp(kind, "companion_object") == 0) {
            const char *prev_class = ctx->enclosing_class_qn;
            ctx->enclosing_class_qn = class_qn;
            kt_process_object_decl(ctx, c, true, class_qn);
            ctx->enclosing_class_qn = prev_class;
        } else if (strcmp(kind, "class_declaration") == 0) {
            const char *prev_class = ctx->enclosing_class_qn;
            ctx->enclosing_class_qn = class_qn;
            kt_process_class_decl(ctx, c);
            ctx->enclosing_class_qn = prev_class;
        } else if (strcmp(kind, "secondary_constructor") == 0) {
            CBMRegisteredFunc rf = {0};
            rf.qualified_name = kt_join_dot(ctx->arena, class_qn, "<init>");
            rf.short_name = "<init>";
            rf.receiver_type = class_qn;
            kt_param_shape_from_ast(ctx, &rf, c);
            rf.signature =
                kt_build_func_sig_with_return(ctx, kt_signature_param_types_from_ast(ctx, c), NULL);
            cbm_registry_add_func((CBMTypeRegistry *)ctx->registry, rf);
        } else if (strcmp(kind, "enum_entry") == 0) {
            /* Enum entry — register a "field" of the enum class */
        }
    }
}

static void kt_process_function_decl(KotlinLSPContext *ctx, TSNode node) {
    TSNode name = kt_field_named(node, "name");
    if (ts_node_is_null(name)) {
        name = kt_name_child(node);
    }
    if (ts_node_is_null(name)) {
        return;
    }
    char *fname = kt_node_text(ctx, name);
    if (!fname) {
        return;
    }
    /* Detect extension function via the new helper which walks children
     * for a type-shaped node preceding the name. Handles the inlined
     * `_receiver_type` rule that tree-sitter doesn't expose as a named
     * child. */
    char *recv_text = NULL;
    TSNode receiver = kt_find_extension_receiver(ctx, node, name, &recv_text);
    (void)receiver;
    if (recv_text) {
        char *lt = strchr(recv_text, '<');
        if (lt) {
            *lt = '\0';
        }
        size_t rlen = strlen(recv_text);
        while (rlen > 0 && (recv_text[rlen - 1] == '?' || recv_text[rlen - 1] == ' ' ||
                            recv_text[rlen - 1] == '\t' || recv_text[rlen - 1] == '\n')) {
            recv_text[--rlen] = '\0';
        }
    }

    CBMRegisteredFunc rf = {0};
    rf.short_name = fname;
    kt_param_shape_from_ast(ctx, &rf, node);

    if (recv_text && *recv_text) {
        const char *recv_qn = kotlin_resolve_class_name(ctx, recv_text);
        rf.receiver_type = recv_qn;
        rf.qualified_name = kt_join_dot(ctx->arena, ctx->package_qn, fname);
    } else if (ctx->enclosing_class_qn) {
        rf.receiver_type = ctx->enclosing_class_qn;
        rf.qualified_name = kt_join_dot(ctx->arena, ctx->enclosing_class_qn, fname);
    } else {
        rf.qualified_name = kt_join_dot(ctx->arena, ctx->package_qn, fname);
    }
    const CBMType **param_types = kt_signature_param_types_from_ast(ctx, node);
    const CBMType *return_type = NULL;
    /* Capture return type for chain tracking. */
    TSNode rt_node = kt_find_return_type(node);
    if (!ts_node_is_null(rt_node)) {
        return_type = kotlin_parse_type_node(ctx, rt_node);
    }
    rf.signature = kt_build_func_sig_with_return(ctx, param_types, return_type);
    cbm_registry_add_func((CBMTypeRegistry *)ctx->registry, rf);
}

static void kt_process_property_decl(KotlinLSPContext *ctx, TSNode node) {
    /* property_declaration: ('val'|'var') variable_declaration ('=' expr)? */
    TSNode var = kt_child_kind(node, "variable_declaration");
    if (ts_node_is_null(var)) {
        return;
    }
    /* The variable_declaration's identifier becomes a top-level binding. */
    TSNode id = kt_name_child(var);
    if (ts_node_is_null(id)) {
        id = kt_child_kind_named(var, "simple_identifier");
    }
    if (ts_node_is_null(id)) {
        return;
    }
    char *pname = kt_node_text(ctx, id);
    if (!pname) {
        return;
    }
    /* Type annotation? */
    TSNode type_node = kt_child_kind(var, "type");
    if (ts_node_is_null(type_node)) {
        type_node = kt_child_kind(var, "user_type");
    }
    if (ts_node_is_null(type_node)) {
        type_node = kt_child_kind(var, "nullable_type");
    }
    const CBMType *pt = cbm_type_unknown();
    if (!ts_node_is_null(type_node)) {
        pt = kotlin_parse_type_node(ctx, type_node);
    } else {
        /* Try inferring from the initializer */
        TSNode init = kt_field_named(node, "value");
        if (ts_node_is_null(init)) {
            /* Last named child may be the initializer */
            uint32_t nc = ts_node_named_child_count(node);
            if (nc > 0) {
                TSNode last = ts_node_named_child(node, nc - 1);
                const char *kk = ts_node_type(last);
                if (strstr(kk, "expression") || strstr(kk, "literal") ||
                    strcmp(kk, "call_expression") == 0 ||
                    strcmp(kk, "navigation_expression") == 0 || strcmp(kk, "lambda_literal") == 0) {
                    init = last;
                }
            }
        }
        if (!ts_node_is_null(init)) {
            pt = kotlin_eval_expr_type(ctx, init);
        }
    }
    /* Bind into file scope so top-level-property references resolve. */
    cbm_scope_bind(ctx->current_scope, cbm_arena_strdup(ctx->arena, pname), pt);
}

/* ── type parsing ─────────────────────────────────────────────────── */

const CBMType *kotlin_parse_type_node(KotlinLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node)) {
        return cbm_type_unknown();
    }
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "type") == 0) {
        /* Unwrap to inner type */
        uint32_t nc = ts_node_named_child_count(node);
        if (nc > 0) {
            return kotlin_parse_type_node(ctx, ts_node_named_child(node, 0));
        }
    }
    if (strcmp(kind, "nullable_type") == 0) {
        TSNode inner = ts_node_named_child(node, 0);
        return kotlin_parse_type_node(ctx, inner);
    }
    if (strcmp(kind, "non_nullable_type") == 0) {
        TSNode inner = ts_node_named_child(node, 0);
        return kotlin_parse_type_node(ctx, inner);
    }
    if (strcmp(kind, "parenthesized_type") == 0) {
        TSNode inner = ts_node_named_child(node, 0);
        return kotlin_parse_type_node(ctx, inner);
    }
    if (strcmp(kind, "function_type") == 0) {
        /* (A, B) -> R — represent as CALLABLE for completeness */
        return cbm_type_unknown();
    }
    if (strcmp(kind, "user_type") == 0 || strcmp(kind, "_simple_user_type") == 0) {
        return kt_eval_user_type(ctx, node);
    }
    /* Fallback: textual */
    char *txt = kt_node_text(ctx, node);
    if (!txt) {
        return cbm_type_unknown();
    }
    /* Strip generics and nullability */
    char *lt = strchr(txt, '<');
    if (lt) {
        *lt = '\0';
    }
    size_t tl = strlen(txt);
    while (tl > 0 && txt[tl - 1] == '?') {
        txt[--tl] = '\0';
    }
    /* Trim whitespace */
    while (*txt == ' ' || *txt == '\t') {
        txt++;
    }
    const char *resolved = kotlin_resolve_class_name(ctx, txt);
    if (resolved) {
        return cbm_type_named(ctx->arena, resolved);
    }
    return cbm_type_named(ctx->arena, txt);
}

static const CBMType *kt_eval_user_type(KotlinLSPContext *ctx, TSNode node) {
    /* user_type: simple_user_type ('.' simple_user_type)*
     * simple_user_type: identifier type_arguments? */
    char *txt = kt_node_text(ctx, node);
    if (!txt) {
        return cbm_type_unknown();
    }
    /* Strip generics */
    char *lt = strchr(txt, '<');
    if (lt) {
        *lt = '\0';
    }
    /* Strip whitespace */
    char *clean = (char *)cbm_arena_alloc(ctx->arena, strlen(txt) + 1);
    int oi = 0;
    for (int i = 0; txt[i]; i++) {
        if (txt[i] != ' ' && txt[i] != '\t' && txt[i] != '\n') {
            clean[oi++] = txt[i];
        }
    }
    clean[oi] = '\0';
    if (oi == 0) {
        return cbm_type_unknown();
    }
    const char *resolved = kotlin_resolve_class_name(ctx, clean);
    if (!resolved) {
        return cbm_type_named(ctx->arena, clean);
    }
    return cbm_type_named(ctx->arena, resolved);
}

/* ── expression type inference ────────────────────────────────────── */

static const CBMType *kt_eval_literal_type(KotlinLSPContext *ctx, TSNode node) {
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "string_literal") == 0 || strcmp(kind, "multiline_string_literal") == 0) {
        return cbm_type_named(ctx->arena, "kotlin.String");
    }
    if (strcmp(kind, "character_literal") == 0) {
        return cbm_type_named(ctx->arena, "kotlin.Char");
    }
    if (strcmp(kind, "number_literal") == 0) {
        char *txt = kt_node_text(ctx, node);
        if (!txt) {
            return cbm_type_named(ctx->arena, "kotlin.Int");
        }
        size_t l = strlen(txt);
        if (l == 0) {
            return cbm_type_named(ctx->arena, "kotlin.Int");
        }
        char tail = (char)tolower((unsigned char)txt[l - 1]);
        if (tail == 'l') {
            return cbm_type_named(ctx->arena, "kotlin.Long");
        }
        if (tail == 'f') {
            return cbm_type_named(ctx->arena, "kotlin.Float");
        }
        if (strchr(txt, '.') || strchr(txt, 'e') || strchr(txt, 'E')) {
            return cbm_type_named(ctx->arena, "kotlin.Double");
        }
        return cbm_type_named(ctx->arena, "kotlin.Int");
    }
    if (strcmp(kind, "float_literal") == 0) {
        return cbm_type_named(ctx->arena, "kotlin.Double");
    }
    if (strcmp(kind, "boolean_literal") == 0) {
        return cbm_type_named(ctx->arena, "kotlin.Boolean");
    }
    if (strcmp(kind, "null_literal") == 0 ||
        (kt_node_text(ctx, node) && strcmp(kt_node_text(ctx, node), "null") == 0)) {
        return cbm_type_named(ctx->arena, "kotlin.Nothing");
    }
    return cbm_type_unknown();
}

static bool kt_callable_reference_has_ambiguous_parent(TSNode node) {
    TSNode child = node;
    for (int depth = 0; depth < 8; depth++) {
        TSNode parent = ts_node_parent(child);
        if (ts_node_is_null(parent))
            return false;
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "if_expression") == 0 || strcmp(kind, "when_expression") == 0 ||
            strcmp(kind, "elvis_expression") == 0) {
            return true;
        }
        /* Stop once the reference is the whole value at a precision-bearing
         * boundary. A direct property initializer or call argument is exact;
         * nested branch/map/operator expressions are not. */
        if (strcmp(kind, "property_declaration") == 0 || strcmp(kind, "value_argument") == 0 ||
            strcmp(kind, "call_expression") == 0 || strcmp(kind, "return_expression") == 0) {
            return false;
        }
        if (strcmp(kind, "binary_expression") == 0 || strcmp(kind, "additive_expression") == 0 ||
            strcmp(kind, "multiplicative_expression") == 0) {
            return true;
        }
        child = parent;
    }
    return false;
}

static bool kt_identifier_is_value_occurrence(TSNode node) {
    TSNode parent = ts_node_parent(node);
    if (ts_node_is_null(parent))
        return false;
    const char *kind = ts_node_type(parent);
    if (strcmp(kind, "variable_declaration") == 0 || strcmp(kind, "parameter") == 0 ||
        strcmp(kind, "class_parameter") == 0 || strcmp(kind, "function_declaration") == 0 ||
        strcmp(kind, "class_declaration") == 0 || strcmp(kind, "object_declaration") == 0 ||
        strcmp(kind, "import") == 0 || strcmp(kind, "import_header") == 0 ||
        strcmp(kind, "package_header") == 0 || strcmp(kind, "user_type") == 0 ||
        strcmp(kind, "callable_reference") == 0 ||
        /* A single-expression function body (`fun f() = holder::handler`) is an
         * unconditional context: the expression IS the value, no branch selects
         * among candidates. Treating it as ambiguous silently dropped the
         * reference to the name-only registry fallback, whose winner among
         * same-named symbols is registration order -- readdir order -- and so
         * differed between platforms. */
        strcmp(kind, "function_body") == 0) {
        return false;
    }
    if (strcmp(kind, "navigation_expression") == 0) {
        return ts_node_named_child_count(parent) > 0 &&
               ts_node_eq(node, ts_node_named_child(parent, 0));
    }
    if (strcmp(kind, "call_expression") == 0) {
        return ts_node_named_child_count(parent) == 0 ||
               !ts_node_eq(node, ts_node_named_child(parent, 0));
    }
    return true;
}

static bool kt_identifier_is_direct_argument(TSNode node) {
    TSNode child = node;
    for (int depth = 0; depth < 5; depth++) {
        TSNode parent = ts_node_parent(child);
        if (ts_node_is_null(parent))
            return false;
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "value_argument") == 0) {
            return ts_node_named_child_count(parent) == 1 &&
                   ts_node_eq(child, ts_node_named_child(parent, 0));
        }
        if (strcmp(kind, "value_arguments") == 0) {
            /* Older grammar revisions put a bare expression directly under
             * the argument list. Reaching that list without traversing a
             * member/operator node still proves a direct value occurrence. */
            return true;
        }
        if (strcmp(kind, "expression") != 0 && strcmp(kind, "primary_expression") != 0 &&
            strcmp(kind, "parenthesized_expression") != 0 &&
            strcmp(kind, "annotated_expression") != 0) {
            return false;
        }
        if (ts_node_named_child_count(parent) != 1 ||
            !ts_node_eq(child, ts_node_named_child(parent, 0))) {
            return false;
        }
        child = parent;
    }
    return false;
}

/* Pure target lookup used by lexical alias binding. It accepts only direct,
 * unambiguous references whose receiver identity is statically proven:
 * receiverless `::name`, a registered type `Type::member`, or a lexically
 * typed value `instance::member`. More complex receiver expressions stay
 * ordinary usages. */
static const char *kt_exact_callable_reference_target(KotlinLSPContext *ctx, TSNode node) {
    if (!ctx || ts_node_is_null(node))
        return NULL;
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "expression") == 0 || strcmp(kind, "primary_expression") == 0 ||
        strcmp(kind, "parenthesized_expression") == 0 ||
        strcmp(kind, "annotated_expression") == 0) {
        return ts_node_named_child_count(node) == 1
                   ? kt_exact_callable_reference_target(ctx, ts_node_named_child(node, 0))
                   : NULL;
    }
    if (strcmp(kind, "callable_reference") != 0 ||
        kt_callable_reference_has_ambiguous_parent(node)) {
        return NULL;
    }
    uint32_t count = ts_node_named_child_count(node);
    if (count == 0 || count > 2)
        return NULL;
    TSNode member_node = ts_node_named_child(node, count - 1);
    char *member = kt_node_text(ctx, member_node);
    if (!member)
        return NULL;

    if (count == 2) {
        TSNode receiver_node = ts_node_named_child(node, 0);
        char *receiver_name = kt_node_text(ctx, receiver_node);
        if (!receiver_name || !receiver_name[0])
            return NULL;

        const char *receiver_qn = NULL;
        if (cbm_scope_contains(ctx->current_scope, receiver_name)) {
            const CBMType *receiver_type = cbm_scope_lookup(ctx->current_scope, receiver_name);
            receiver_qn = kt_type_qn_of(receiver_type);
        } else {
            const char *candidate = kotlin_resolve_class_name(ctx, receiver_name);
            if (candidate && ctx->registry && cbm_registry_lookup_type(ctx->registry, candidate)) {
                receiver_qn = candidate;
            }
        }
        if (!receiver_qn)
            return NULL;
        const CBMRegisteredFunc *method = kotlin_lookup_method(ctx, receiver_qn, member);
        return method ? method->qualified_name : NULL;
    }

    if (cbm_scope_contains(ctx->current_scope, member)) {
        return cbm_scope_lookup_callable(ctx->current_scope, member);
    }

    const char *class_qn = kotlin_resolve_class_name(ctx, member);
    if (class_qn && ctx->registry && cbm_registry_lookup_type(ctx->registry, class_qn)) {
        return kt_materialized_constructor_qn(ctx, class_qn);
    }
    return kotlin_resolve_function_name(ctx, member);
}

const CBMType *kotlin_eval_expr_type(KotlinLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node) || !ctx) {
        return cbm_type_unknown();
    }
    if (ctx->eval_depth >= KT_EVAL_MAX_DEPTH) {
        return cbm_type_unknown();
    }
    ctx->eval_depth++;
    const CBMType *result = cbm_type_unknown();
    const char *kind = ts_node_type(node);

    if (strcmp(kind, "expression") == 0 || strcmp(kind, "primary_expression") == 0 ||
        strcmp(kind, "parenthesized_expression") == 0 ||
        strcmp(kind, "annotated_expression") == 0 || strcmp(kind, "labeled_expression") == 0) {
        uint32_t nc = ts_node_named_child_count(node);
        if (nc > 0) {
            result = kotlin_eval_expr_type(ctx, ts_node_named_child(node, 0));
        }
        goto out;
    }
    if (strcmp(kind, "string_literal") == 0 || strcmp(kind, "multiline_string_literal") == 0 ||
        strcmp(kind, "character_literal") == 0 || strcmp(kind, "number_literal") == 0 ||
        strcmp(kind, "float_literal") == 0 || strcmp(kind, "boolean_literal") == 0) {
        result = kt_eval_literal_type(ctx, node);
        goto out;
    }
    if (strcmp(kind, "identifier") == 0 || strcmp(kind, "simple_identifier") == 0) {
        char *name = kt_node_text(ctx, node);
        if (!name) {
            goto out;
        }
        if (strcmp(name, "true") == 0 || strcmp(name, "false") == 0) {
            result = cbm_type_named(ctx->arena, "kotlin.Boolean");
            goto out;
        }
        if (strcmp(name, "null") == 0) {
            result = cbm_type_named(ctx->arena, "kotlin.Nothing");
            goto out;
        }
        if (strcmp(name, "it") == 0 && ctx->it_type) {
            result = ctx->it_type;
            goto out;
        }
        /* Scope lookup */
        const CBMType *t = cbm_scope_lookup(ctx->current_scope, name);
        if (cbm_scope_contains(ctx->current_scope, name)) {
            const char *callable_qn = cbm_scope_lookup_callable(ctx->current_scope, name);
            if (callable_qn && kt_identifier_is_direct_argument(node)) {
                kt_emit_resolved_reference_at(ctx, callable_qn, "lsp_callable_value_reference",
                                              name, KT_CONF_TOP_LEVEL, node);
            }
            kt_emit_delegate_access(ctx, name, NULL, node, node);
            result = t;
            goto out;
        }
        /* Maybe a class name (object reference) */
        const char *cls_qn = kotlin_resolve_class_name(ctx, name);
        if (cls_qn) {
            const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, cls_qn);
            if (rt) {
                result = cbm_type_named(ctx->arena, cls_qn);
                goto out;
            }
        }
        /* Maybe top-level property */
        goto out;
    }
    if (strcmp(kind, "this_expression") == 0) {
        result = ctx->this_type ? ctx->this_type : cbm_type_unknown();
        goto out;
    }
    if (strcmp(kind, "super_expression") == 0) {
        result = ctx->super_type ? ctx->super_type : cbm_type_unknown();
        goto out;
    }
    if (strcmp(kind, "call_expression") == 0) {
        result = kt_eval_call_expression_type(ctx, node);
        goto out;
    }
    if (strcmp(kind, "navigation_expression") == 0) {
        result = kt_eval_navigation_expression_type(ctx, node);
        goto out;
    }
    if (strcmp(kind, "as_expression") == 0) {
        /* obj as Foo / obj as? Foo — result is Foo */
        TSNode rhs = ts_node_named_child(node, ts_node_named_child_count(node) - 1);
        result = kotlin_parse_type_node(ctx, rhs);
        goto out;
    }
    if (strcmp(kind, "is_expression") == 0) {
        result = cbm_type_named(ctx->arena, "kotlin.Boolean");
        goto out;
    }
    if (strcmp(kind, "binary_expression") == 0 || strcmp(kind, "additive_expression") == 0 ||
        strcmp(kind, "multiplicative_expression") == 0 ||
        strcmp(kind, "comparison_expression") == 0 || strcmp(kind, "equality_expression") == 0 ||
        strcmp(kind, "range_expression") == 0) {
        /* Operator-convention dispatch: Kotlin desugars `a OP b` to
         * `a.<method>(b)` for a fixed set of operators. We detect the
         * operator token, evaluate `a`'s type, and emit a method-call
         * edge — matching what the official Kotlin compiler frontend
         * does in BindingContext.RESOLVED_CALL. Newer tree-sitter-kotlin
         * splits the old `binary_expression` into precedence-specific nodes. */
        TSNode lhs = kt_field_named(node, "left");
        TSNode rhs = kt_field_named(node, "right");
        if (ts_node_is_null(lhs) && ts_node_named_child_count(node) >= 1) {
            lhs = ts_node_named_child(node, 0);
        }
        if (ts_node_is_null(rhs) && ts_node_named_child_count(node) >= 2) {
            rhs = ts_node_named_child(node, ts_node_named_child_count(node) - 1);
        }
        const CBMType *lhs_t = kotlin_eval_expr_type(ctx, lhs);
        /* Read only the direct unnamed operator token. Source slices between
         * operands also contain comments and can accidentally name a different
         * convention. Assignment operators intentionally remain fail-closed. */
        const char *op_method = kt_binary_operator_method(node);
        if (op_method && strcmp(op_method, "equals") == 0 && kt_has_null_operand(node)) {
            /* `x == null` / `x != null` is a null check (kotlinc: ifnull /
             * ifnonnull), no equals call (test_kotlin_type_scope.c 14). */
            result = cbm_type_named(ctx->arena, "kotlin.Boolean");
            goto out;
        }
        if (op_method && lhs_t && !cbm_type_is_unknown(lhs_t)) {
            const char *lhs_qn = kt_type_qn_of(lhs_t);
            if (lhs_qn) {
                const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, lhs_qn, op_method);
                if (rf && rf->qualified_name) {
                    kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_operator", KT_CONF_METHOD,
                                        node);
                    if (rf->signature && rf->signature->kind == CBM_TYPE_FUNC &&
                        rf->signature->data.func.return_types &&
                        rf->signature->data.func.return_types[0]) {
                        result = rf->signature->data.func.return_types[0];
                        goto out;
                    }
                }
            }
        }
        /* Default: type is LHS type (numeric ops, etc.) */
        result = lhs_t;
        goto out;
    }
    if (strcmp(kind, "unary_expression") == 0 || strcmp(kind, "prefix_expression") == 0 ||
        strcmp(kind, "postfix_expression") == 0) {
        /* Unary operator desugars to method call:
         *   +x → x.unaryPlus(), -x → x.unaryMinus(),
         *   !x → x.not(), ++x → x.inc(), --x → x.dec()
         * Newer tree-sitter-kotlin uses prefix_expression/postfix_expression. */
        uint32_t nc = ts_node_named_child_count(node);
        if (nc > 0) {
            TSNode operand = ts_node_named_child(node, 0);
            const CBMType *t = kotlin_eval_expr_type(ctx, operand);
            const char *op_method = kt_unary_operator_method(node, kind);
            if (op_method && t && !cbm_type_is_unknown(t)) {
                const char *qn = kt_type_qn_of(t);
                if (qn) {
                    const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, qn, op_method);
                    if (rf && rf->qualified_name) {
                        kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_operator",
                                            KT_CONF_METHOD, node);
                    }
                }
            }
            result = t;
        }
        goto out;
    }
    if (strcmp(kind, "in_expression") == 0 || strcmp(kind, "check_expression") == 0) {
        /* `a in b` desugars to `b.contains(a)`; `a is T` is a Boolean type
         * check (no method). Newer tree-sitter-kotlin emits both as
         * `check_expression`; disambiguate via the operator token. */
        bool is_membership =
            (kt_direct_unnamed_token(node, "in") || kt_direct_unnamed_token(node, "!in")) &&
            !kt_direct_unnamed_token(node, "is");
        uint32_t nc = ts_node_named_child_count(node);
        if (is_membership && nc >= 2) {
            TSNode container = ts_node_named_child(node, nc - 1);
            const CBMType *ct = kotlin_eval_expr_type(ctx, container);
            const char *cqn = kt_type_qn_of(ct);
            if (cqn) {
                const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, cqn, "contains");
                if (rf && rf->qualified_name) {
                    kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_operator", KT_CONF_METHOD,
                                        node);
                }
            }
        }
        result = cbm_type_named(ctx->arena, "kotlin.Boolean");
        goto out;
    }
    if (strcmp(kind, "index_expression") == 0 || strcmp(kind, "indexing_expression") == 0) {
        /* `a[i]` desugars to `a.get(i)`. */
        if (kt_index_is_write_lhs(node)) {
            /* A write/update requires set or compound-set semantics. Do not
             * emit a misleading read-side get row while those are unproved. */
            result = cbm_type_unknown();
            goto out;
        }
        uint32_t nc = ts_node_named_child_count(node);
        if (nc >= 1) {
            TSNode recv = ts_node_named_child(node, 0);
            const CBMType *rt = kotlin_eval_expr_type(ctx, recv);
            const char *rqn = kt_type_qn_of(rt);
            if (rqn) {
                const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, rqn, "get");
                if (rf && rf->qualified_name) {
                    kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_operator", KT_CONF_METHOD,
                                        node);
                    if (rf->signature && rf->signature->kind == CBM_TYPE_FUNC &&
                        rf->signature->data.func.return_types &&
                        rf->signature->data.func.return_types[0]) {
                        result = rf->signature->data.func.return_types[0];
                        goto out;
                    }
                }
            }
        }
        result = cbm_type_unknown();
        goto out;
    }
    if (strcmp(kind, "callable_reference") == 0) {
        if (kt_callable_reference_has_ambiguous_parent(node)) {
            /* Each branch mention remains an ordinary parser USAGE. Promoting
             * one branch would falsely claim the expression selects one target. */
            result = cbm_type_unknown();
            goto out;
        }
        /* Callable references take three shapes:
         *   `::topLevelFn`    — bound to receiverless top-level function
         *   `Foo::method`     — bound class method or property
         *   `instance::method`— bound to instance method
         *   `Foo::class`      — class literal (KClass<Foo>)
         *   `T::class` (reified) — class literal of reified type param
         *
         * We emit an edge with strategy `lsp_kt_callable_ref` so the call
         * graph captures the reference even when it's not invoked here.
         * The grammar exposes the LHS (optional) and RHS via named
         * children — typically two identifiers separated by `::`. */
        uint32_t nc = ts_node_named_child_count(node);
        if (ctx->debug) {
            char *reference_text = kt_node_text(ctx, node);
            fprintf(stderr, "[kotlin_lsp] callable_ref text=%s named_children=%u\n",
                    reference_text ? reference_text : "?", nc);
        }
        if (nc >= 1) {
            TSNode last = ts_node_named_child(node, nc - 1);
            char *member = kt_node_text(ctx, last);
            if (member) {
                if (nc >= 2) {
                    TSNode lhs = ts_node_named_child(node, 0);
                    /* lhs may be a type or expression. A textual class-name
                     * resolution has permissive fallbacks, so accept it as a
                     * type only when that type is actually registered. An
                     * unconfirmed lhs must be evaluated as an expression;
                     * otherwise `service::handler` can be misread as a class
                     * named `service`. */
                    char *lhs_text = kt_node_text(ctx, lhs);
                    const char *recv_qn = NULL;
                    if (lhs_text) {
                        const char *candidate = kotlin_resolve_class_name(ctx, lhs_text);
                        if (candidate && ctx->registry &&
                            cbm_registry_lookup_type(ctx->registry, candidate)) {
                            recv_qn = candidate;
                        }
                    }
                    if (!recv_qn) {
                        /* The grammar uses a type-shaped node for the LHS of
                         * both `Type::member` and `value::member`. For a bound
                         * value, consult the lexical scope by source name
                         * before evaluating the node as a type expression. */
                        const CBMType *t =
                            lhs_text ? cbm_scope_lookup(ctx->current_scope, lhs_text) : NULL;
                        if (!t || cbm_type_is_unknown(t)) {
                            t = kotlin_eval_expr_type(ctx, lhs);
                        }
                        recv_qn = kt_type_qn_of(t);
                    }
                    if (ctx->debug) {
                        fprintf(stderr,
                                "[kotlin_lsp] callable_ref member=%s receiver=%s source=%s\n",
                                member, recv_qn ? recv_qn : "?", lhs_text ? lhs_text : "?");
                    }
                    if (recv_qn) {
                        if (strcmp(member, "class") == 0) {
                            /* `Foo::class` produces KClass<Foo>. We track
                             * the reference but don't emit an edge — it's
                             * a literal, not a call. */
                            result = cbm_type_named(ctx->arena, "kotlin.reflect.KClass");
                            goto out;
                        }
                        const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, recv_qn, member);
                        if (rf && rf->qualified_name) {
                            kt_emit_resolved_kind_at(ctx, rf->qualified_name, "lsp_kt_callable_ref",
                                                     KT_CONF_METHOD, CBM_RESOLVED_CALL_REFERENCE,
                                                     last);
                        } else if (!cbm_type_is_unknown(
                                       kotlin_lookup_property_type(ctx, recv_qn, member))) {
                            /* The receiver type HAS this member, as a property.
                             * Emit the row against the property's QN so the
                             * occurrence is claimed by an exact target: without
                             * it the occurrence fell to the name-only registry
                             * fallback, whose winner among same-named symbols
                             * is registration order -- i.e. readdir order, and
                             * Windows (lexicographic NTFS) picked a same-named
                             * FUNCTION from another file where macOS happened
                             * to pick the property. The property is not a
                             * callable target, so the join emits USAGE, never
                             * a fabricated CALL_REFERENCE. */
                            const char *prop_qn =
                                cbm_arena_sprintf(ctx->arena, "%s.%s", recv_qn, member);
                            kt_emit_resolved_kind_at(ctx, prop_qn, "lsp_kt_property_ref",
                                                     KT_CONF_METHOD, CBM_RESOLVED_CALL_REFERENCE,
                                                     last);
                        }
                    }
                } else {
                    /* `::name` — bound to top-level fn or local. */
                    if (cbm_scope_contains(ctx->current_scope, member)) {
                        const CBMType *lexical = cbm_scope_lookup(ctx->current_scope, member);
                        const char *lexical_qn =
                            cbm_scope_lookup_callable(ctx->current_scope, member);
                        if (lexical_qn) {
                            kt_emit_resolved_kind_at(ctx, lexical_qn, "lsp_kt_callable_alias_ref",
                                                     KT_CONF_TOP_LEVEL, CBM_RESOLVED_CALL_REFERENCE,
                                                     last);
                        }
                        /* An ordinary nearer binding still shadows a top-level
                         * function, but cannot earn a precise reference edge. */
                        result = lexical;
                        goto out;
                    }

                    /* `::ClassName` is a constructor reference only when the
                     * source contains a concrete constructor declaration that
                     * the graph materializes. An implicit constructor remains
                     * an ordinary type usage. */
                    const char *class_qn = kotlin_resolve_class_name(ctx, member);
                    const CBMRegisteredType *class_type =
                        class_qn && ctx->registry
                            ? cbm_registry_lookup_type(ctx->registry, class_qn)
                            : NULL;
                    if (class_type) {
                        const char *constructor_qn = kt_materialized_constructor_qn(ctx, class_qn);
                        if (constructor_qn) {
                            kt_emit_resolved_kind_at(ctx, constructor_qn, "lsp_kt_constructor_ref",
                                                     KT_CONF_CONSTRUCTOR,
                                                     CBM_RESOLVED_CALL_REFERENCE, last);
                        }
                        result = cbm_type_unknown();
                        goto out;
                    }

                    const char *fn_qn = kotlin_resolve_function_name(ctx, member);
                    if (ctx->debug) {
                        fprintf(stderr, "[kotlin_lsp] callable_ref member=%s top_level=%s\n",
                                member, fn_qn ? fn_qn : "?");
                    }
                    if (fn_qn) {
                        kt_emit_resolved_kind_at(ctx, fn_qn, "lsp_kt_callable_ref",
                                                 KT_CONF_TOP_LEVEL, CBM_RESOLVED_CALL_REFERENCE,
                                                 last);
                    }
                }
            }
        }
        result = cbm_type_unknown();
        goto out;
    }
    if (strcmp(kind, "if_expression") == 0) {
        /* Pick first branch type */
        TSNode then_b = kt_field_named(node, "then");
        if (!ts_node_is_null(then_b)) {
            result = kotlin_eval_expr_type(ctx, then_b);
            goto out;
        }
    }
    if (strcmp(kind, "when_expression") == 0) {
        /* Find first when_entry's body */
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_named_child(node, i);
            if (kt_node_is(c, "when_entry")) {
                /* Last named child is the body expression */
                uint32_t en = ts_node_named_child_count(c);
                if (en > 0) {
                    TSNode body = ts_node_named_child(c, en - 1);
                    result = kotlin_eval_expr_type(ctx, body);
                    if (!cbm_type_is_unknown(result)) {
                        goto out;
                    }
                }
            }
        }
    }
    if (strcmp(kind, "lambda_literal") == 0 || strcmp(kind, "annotated_lambda") == 0 ||
        strcmp(kind, "anonymous_function") == 0) {
        /* Lambda — result type is unknown without context. */
        result = cbm_type_unknown();
        goto out;
    }
    if (strcmp(kind, "object_literal") == 0) {
        /* Anonymous object — closest thing is the inferred parent type */
        TSNode delegation = kt_child_kind(node, "delegation_specifiers");
        if (!ts_node_is_null(delegation)) {
            TSNode ut = kt_find_descendant_kind(delegation, "user_type", 5);
            if (!ts_node_is_null(ut)) {
                result = kt_eval_user_type(ctx, ut);
                goto out;
            }
        }
        result = cbm_type_named(ctx->arena, "kotlin.Any");
        goto out;
    }
    if (strcmp(kind, "collection_literal") == 0) {
        /* [a, b, c] — typically a List */
        result = cbm_type_named(ctx->arena, "kotlin.collections.List");
        goto out;
    }
    if (strcmp(kind, "range_expression") == 0) {
        result = cbm_type_named(ctx->arena, "kotlin.ranges.IntRange");
        goto out;
    }
    if (strcmp(kind, "throw_expression") == 0) {
        result = cbm_type_named(ctx->arena, "kotlin.Nothing");
        goto out;
    }
    if (strcmp(kind, "return_expression") == 0) {
        result = cbm_type_named(ctx->arena, "kotlin.Nothing");
        goto out;
    }
    /* Fallthrough: unwrap single-named-child wrappers */
    {
        uint32_t nc = ts_node_named_child_count(node);
        if (nc == 1) {
            result = kotlin_eval_expr_type(ctx, ts_node_named_child(node, 0));
        }
    }
out:
    ctx->eval_depth--;
    return result ? result : cbm_type_unknown();
}

/* `handshake()` inside a class whose constructor declares `private val
 * handshake: Handshake?` next to `override fun handshake()` (okhttp
 * RealConnection): the property is in the method scope (class fields are bound
 * there), but a value of a known type without an `invoke` operator is no call
 * candidate, so Kotlin resolves the call to the member function. Once #1555
 * typed the class's constructor vals, the lexical-shadow rule below failed
 * such calls closed and they fell to a name guess. An unknown or callable
 * binding still shadows, as before. */
static bool kt_value_binding_yields_to_member(KotlinLSPContext *ctx, const CBMType *bound,
                                              const char *name) {
    if (!bound || cbm_type_is_unknown(bound) || bound->kind == CBM_TYPE_CALLABLE ||
        bound->kind == CBM_TYPE_FUNC || !ctx->this_type || cbm_type_is_unknown(ctx->this_type)) {
        return false;
    }
    const CBMType *value = kt_unwrap_nullable(bound);
    const char *value_qn = kt_type_qn_of(value);
    if (value_qn && kotlin_lookup_method(ctx, value_qn, "invoke")) {
        return false; /* an invokable value: the call may be `value.invoke()` */
    }
    const char *this_qn = kt_type_qn_of(ctx->this_type);
    if (!this_qn) {
        return false;
    }
    const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, this_qn, name);
    if (!rf || !rf->qualified_name) {
        return false;
    }
    size_t len = strlen(this_qn);
    return strncmp(rf->qualified_name, this_qn, len) == 0 && rf->qualified_name[len] == '.';
}

static const CBMType *kt_eval_constructor_or_func_call(KotlinLSPContext *ctx, TSNode call_node,
                                                       const char *callee_text) {
    /* callee_text is a bare identifier — it may be:
     *   1) A class constructor: `Foo(...)` → returns Foo
     *   2) A top-level function: `foo(...)` → returns its declared return
     *   3) A scope binding (function reference held in a val): use type
     *   4) `it(arg)` if `it` is callable
     */
    if (!callee_text) {
        return cbm_type_unknown();
    }

    /* 0. Lexical callable values shadow implicit receivers and top-level
     * functions. Exact aliases dispatch to their carried target; an ordinary
     * local binding fails closed instead of borrowing a same-named function. */
    if (cbm_scope_contains(ctx->current_scope, callee_text)) {
        const char *target = cbm_scope_lookup_callable(ctx->current_scope, callee_text);
        const CBMType *bound = cbm_scope_lookup(ctx->current_scope, callee_text);
        if (target) {
            kt_emit_resolved_invocation_reason_at(ctx, target, "lsp_callable_alias", callee_text,
                                                  0.98f, call_node);
            kt_retarget_callable_carrier(ctx, call_node, callee_text, target);
            const CBMRegisteredFunc *rf =
                ctx->registry ? cbm_registry_lookup_func(ctx->registry, target) : NULL;
            if (rf && rf->signature && rf->signature->kind == CBM_TYPE_FUNC &&
                rf->signature->data.func.return_types && rf->signature->data.func.return_types[0]) {
                return rf->signature->data.func.return_types[0];
            }
        }
        if (bound && bound->kind == CBM_TYPE_CALLABLE) {
            return bound->data.callable.return_type ? bound->data.callable.return_type
                                                    : cbm_type_unknown();
        }
        if (bound && bound->kind == CBM_TYPE_FUNC && bound->data.func.return_types &&
            bound->data.func.return_types[0]) {
            return bound->data.func.return_types[0];
        }
        if (!kt_value_binding_yields_to_member(ctx, bound, callee_text)) {
            return cbm_type_unknown();
        }
        /* A known non-invokable value yields to the member function: step 1. */
    }

    /* 1. `this`-method dispatch: if we're inside a class method or DSL
     * lambda, bare calls resolve against this_type's members first. This
     * matches Kotlin's resolution order: implicit-receiver before global. */
    if (ctx->this_type && !cbm_type_is_unknown(ctx->this_type)) {
        const char *this_qn = kt_type_qn_of(ctx->this_type);
        if (this_qn) {
            const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, this_qn, callee_text);
            if (rf && rf->qualified_name) {
                kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_this", KT_CONF_THIS,
                                    call_node);
                if (rf->signature && rf->signature->kind == CBM_TYPE_FUNC &&
                    rf->signature->data.func.return_types &&
                    rf->signature->data.func.return_types[0]) {
                    return rf->signature->data.func.return_types[0];
                }
                return cbm_type_unknown();
            }
        }
    }

    /* 1b. Implicit receivers form a chain, innermost first: inside a lambda
     * whose receiver (or `it` type, which kt_process_lambda also installs as
     * `this`) is another type, and inside a member extension whose extension
     * receiver is another type, the enclosing class's members stay callable
     * bare. Once #1555 typed more receivers, `repo.let { ping() }` resolved
     * against Repo only and fell to a name guess. A call naming a class is a
     * constructor call, left to step 2 (a secondary constructor is registered
     * as a same-named member and would otherwise be taken for a method). */
    const char *ctor_cls = kotlin_resolve_class_name(ctx, callee_text);
    bool is_ctor_call =
        ctor_cls && ctx->registry && cbm_registry_lookup_type(ctx->registry, ctor_cls) != NULL;
    if (ctx->enclosing_class_qn && !is_ctor_call) {
        const char *this_qn = (ctx->this_type && !cbm_type_is_unknown(ctx->this_type))
                                  ? kt_type_qn_of(ctx->this_type)
                                  : NULL;
        if (!this_qn || strcmp(this_qn, ctx->enclosing_class_qn) != 0) {
            const CBMRegisteredFunc *rf =
                kotlin_lookup_method(ctx, ctx->enclosing_class_qn, callee_text);
            if (rf && rf->qualified_name) {
                kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_this", KT_CONF_THIS,
                                    call_node);
                if (rf->signature && rf->signature->kind == CBM_TYPE_FUNC &&
                    rf->signature->data.func.return_types &&
                    rf->signature->data.func.return_types[0]) {
                    return rf->signature->data.func.return_types[0];
                }
                return cbm_type_unknown();
            }
        }
    }

    /* 2. Class? */
    const char *cls_qn = kotlin_resolve_class_name(ctx, callee_text);
    if (cls_qn && ctx->registry) {
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, cls_qn);
        if (rt) {
            /* A constructor call `Foo()` resolves to the Foo CLASS node, which the
             * textual extractor stored; there is no separate `Foo.<init>` graph
             * node, and the textual call site's callee is the bare class name
             * `Foo` (not `<init>`). Emitting cls_qn (not cls_qn.<init>) makes the
             * pipeline join's callee bare-segment match AND resolves the target. */
            kt_emit_resolved_at(ctx, cls_qn, "lsp_kt_constructor", KT_CONF_CONSTRUCTOR, call_node);
            return cbm_type_named(ctx->arena, cls_qn);
        }
    }
    /* 3. Top-level fun */
    const char *fn_qn = kotlin_resolve_function_name(ctx, callee_text);
    if (fn_qn) {
        kt_emit_resolved_at(ctx, fn_qn, "lsp_kt_top_level", KT_CONF_TOP_LEVEL, call_node);
        if (ctx->registry) {
            const CBMRegisteredFunc *rf = cbm_registry_lookup_func(ctx->registry, fn_qn);
            if (rf && rf->signature && rf->signature->kind == CBM_TYPE_FUNC) {
                if (rf->signature->data.func.return_types &&
                    rf->signature->data.func.return_types[0]) {
                    return rf->signature->data.func.return_types[0];
                }
            }
        }
        /* Heuristic return types for stdlib top-level builders. The
         * curated stdlib registers these by name only (no signature)
         * to keep the data table compact; we provide return types here
         * so chains like `mutableListOf<X>().filter { … }` propagate. */
        struct {
            const char *qn;
            const char *ret;
        } stdlib_returns[] = {
            {"kotlin.collections.listOf", "kotlin.collections.List"},
            {"kotlin.collections.listOfNotNull", "kotlin.collections.List"},
            {"kotlin.collections.mutableListOf", "kotlin.collections.MutableList"},
            {"kotlin.collections.arrayListOf", "kotlin.collections.ArrayList"},
            {"kotlin.collections.emptyList", "kotlin.collections.List"},
            {"kotlin.collections.setOf", "kotlin.collections.Set"},
            {"kotlin.collections.mutableSetOf", "kotlin.collections.MutableSet"},
            {"kotlin.collections.hashSetOf", "kotlin.collections.HashSet"},
            {"kotlin.collections.linkedSetOf", "kotlin.collections.LinkedHashSet"},
            {"kotlin.collections.emptySet", "kotlin.collections.Set"},
            {"kotlin.collections.mapOf", "kotlin.collections.Map"},
            {"kotlin.collections.mutableMapOf", "kotlin.collections.MutableMap"},
            {"kotlin.collections.hashMapOf", "kotlin.collections.HashMap"},
            {"kotlin.collections.linkedMapOf", "kotlin.collections.LinkedHashMap"},
            {"kotlin.collections.emptyMap", "kotlin.collections.Map"},
            {"kotlin.arrayOf", "kotlin.Array"},
            {"kotlin.arrayOfNulls", "kotlin.Array"},
            {"kotlin.emptyArray", "kotlin.Array"},
            {"kotlin.intArrayOf", "kotlin.IntArray"},
            {"kotlin.longArrayOf", "kotlin.LongArray"},
            {"kotlin.floatArrayOf", "kotlin.FloatArray"},
            {"kotlin.doubleArrayOf", "kotlin.DoubleArray"},
            {"kotlin.byteArrayOf", "kotlin.ByteArray"},
            {"kotlin.booleanArrayOf", "kotlin.BooleanArray"},
            {"kotlin.charArrayOf", "kotlin.CharArray"},
            {"kotlin.sequences.sequenceOf", "kotlin.sequences.Sequence"},
            {"kotlin.sequences.emptySequence", "kotlin.sequences.Sequence"},
            {"kotlin.sequences.generateSequence", "kotlin.sequences.Sequence"},
            {"kotlin.sequences.sequence", "kotlin.sequences.Sequence"},
            {"kotlin.io.readLine", "kotlin.String"},
            {"kotlin.io.readln", "kotlin.String"},
            {"kotlin.text.buildString", "kotlin.String"},
            {"kotlin.lazy", "kotlin.Lazy"},
            {"kotlin.lazyOf", "kotlin.Lazy"},
            {"kotlin.runCatching", "kotlin.Result"},
            {"kotlin.to", "kotlin.Pair"},
            {NULL, NULL},
        };
        for (int i = 0; stdlib_returns[i].qn; i++) {
            if (strcmp(stdlib_returns[i].qn, fn_qn) == 0) {
                return cbm_type_named(ctx->arena, stdlib_returns[i].ret);
            }
        }
    }
    (void)call_node;
    return cbm_type_unknown();
}

static const CBMType *kt_eval_call_expression_type(KotlinLSPContext *ctx, TSNode node) {
    /* call_expression: <expr> value_arguments (annotated_lambda)? */
    /* The first named child is the callee expression. */
    uint32_t nc = ts_node_named_child_count(node);
    if (nc == 0) {
        return cbm_type_unknown();
    }
    TSNode callee = ts_node_named_child(node, 0);
    const char *kind = ts_node_type(callee);

    if (strcmp(kind, "identifier") == 0 || strcmp(kind, "simple_identifier") == 0) {
        char *name = kt_node_text(ctx, callee);
        return kt_eval_constructor_or_func_call(ctx, node, name);
    }
    if (strcmp(kind, "navigation_expression") == 0) {
        /* obj.method(...) — inner type evaluation handles emission */
        const CBMType *t = kt_eval_navigation_expression_type_at(ctx, callee, node);
        return t;
    }
    /* Could also be `call_expression` for chained calls like foo()(args) */
    return kotlin_eval_expr_type(ctx, callee);
}

/* Extract the member-name node from a navigation_expression. Newer
 * tree-sitter-kotlin wraps the member in a `navigation_suffix` node
 * (`. simple_identifier`); older grammars placed the simple_identifier
 * directly as the trailing named child. */
static TSNode kt_nav_member_node(TSNode nav) {
    uint32_t nc = ts_node_named_child_count(nav);
    if (nc == 0) {
        TSNode z;
        memset(&z, 0, sizeof(z));
        return z;
    }
    TSNode sel = ts_node_named_child(nav, nc - 1);
    if (kt_node_is(sel, "navigation_suffix")) {
        TSNode inner = kt_child_kind_named(sel, "simple_identifier");
        if (!ts_node_is_null(inner)) {
            return inner;
        }
    }
    return sel;
}

static const CBMType *kt_eval_navigation_expression_type(KotlinLSPContext *ctx, TSNode node) {
    return kt_eval_navigation_expression_type_at(ctx, node, node);
}

enum { KT_CHAIN_MAX = 32 };

static bool kt_is_name(TSNode node) {
    return kt_node_is(node, "identifier") || kt_node_is(node, "simple_identifier");
}

/* The names of the plain-name chain `node` spells (`a`, `a.b`, `a.b.c`), last
 * first: names[n - 1] is the head. Their count, or 0 when `node` is anything
 * else or longer than KT_CHAIN_MAX. */
static int kt_chain_names(TSNode node, TSNode *names) {
    int n = 0;
    while (n < KT_CHAIN_MAX) {
        if (kt_is_name(node)) {
            names[n++] = node;
            return n;
        }
        if (!kt_node_is(node, "navigation_expression") || ts_node_named_child_count(node) != 2) {
            return 0;
        }
        TSNode member = kt_nav_member_node(node);
        if (!kt_is_name(member)) {
            return 0;
        }
        names[n++] = member;
        node = ts_node_named_child(node, 0);
    }
    return 0;
}

/* `names` (kt_chain_names order) joined by '.', in `arena`. */
static char *kt_chain_dotted(CBMArena *arena, const char *source, const TSNode *names, int n) {
    size_t len = 0;
    for (int i = 0; i < n; i++) {
        len += (size_t)(ts_node_end_byte(names[i]) - ts_node_start_byte(names[i])) + 1;
    }
    char *out = (char *)cbm_arena_alloc(arena, len + 1);
    if (!out) {
        return NULL;
    }
    size_t at = 0;
    for (int i = n - 1; i >= 0; i--) {
        uint32_t s = ts_node_start_byte(names[i]);
        size_t w = (size_t)(ts_node_end_byte(names[i]) - s);
        memcpy(out + at, source + s, w);
        at += w;
        if (i > 0) {
            out[at++] = '.';
        }
    }
    out[at] = '\0';
    return out;
}

/* Whether `node` is a chain of plain names (`a`, `a.b`, `a.b.c`); its first
 * name in *head. */
static bool kt_name_chain(KotlinLSPContext *ctx, TSNode node, char **head) {
    TSNode names[KT_CHAIN_MAX];
    int n = kt_chain_names(node, names);
    *head = n > 0 ? kt_node_text(ctx, names[n - 1]) : NULL;
    return *head != NULL;
}

/* Whether `name` is bound in the calling file as anything but a package: a
 * local, an import, a class the registry holds, or a member of the enclosing
 * class. */
static bool kt_name_bound(KotlinLSPContext *ctx, const char *name) {
    if (cbm_scope_contains(ctx->current_scope, name)) {
        return true;
    }
    for (int i = kt_import_first(ctx, name); i >= 0; i = kt_import_next(ctx, name, i)) {
        if (ctx->import_locals[i] && strcmp(ctx->import_locals[i], name) == 0) {
            return true;
        }
    }
    const char *cls = kotlin_resolve_class_name(ctx, name);
    if (cls && cbm_registry_lookup_type(ctx->registry, cls)) {
        return true;
    }
    return ctx->enclosing_class_qn &&
           (kotlin_lookup_method(ctx, ctx->enclosing_class_qn, name) ||
            !cbm_type_is_unknown(kotlin_lookup_property_type(ctx, ctx->enclosing_class_qn, name)));
}

/* A class written fully qualified in an expression (`a.b.Foo(...)`,
 * `a.b.Obj.f()`): the receiver `a.b` is a chain of plain names whose head the
 * file binds to nothing but a package (kotlinc then reads it as one), and
 * `<receiver>.<member>` names a registered class. Its QN, or NULL. */
static const char *kt_qualified_class_ref(KotlinLSPContext *ctx, TSNode receiver_node,
                                          const char *member_text) {
    char *head = NULL;
    if (!ctx->registry || !kt_name_chain(ctx, receiver_node, &head) || kt_name_bound(ctx, head)) {
        return NULL;
    }
    char *recv = kt_node_text(ctx, receiver_node);
    if (!recv) {
        return NULL;
    }
    size_t at = 0;
    for (size_t i = 0; recv[i]; i++) {
        if (!isspace((unsigned char)recv[i])) {
            recv[at++] = recv[i];
        }
    }
    recv[at] = '\0';
    char *qn = kt_join_dot(ctx->arena, recv, member_text);
    return qn && cbm_registry_lookup_type(ctx->registry, qn) ? qn : NULL;
}

/* A user type's segments joined by '.' (`a.b.Foo<T>`: "a.b.Foo"), in
 * `arena`; NULL for a one-segment type or more than KT_CHAIN_MAX. */
static char *kt_user_type_dotted(CBMArena *arena, const char *source, TSNode ut) {
    TSNode names[KT_CHAIN_MAX];
    int n = 0;
    uint32_t nc = ts_node_named_child_count(ut);
    for (uint32_t i = nc; i > 0; i--) { /* last first, as kt_chain_names */
        TSNode c = ts_node_named_child(ut, i - 1);
        if (kt_node_is(c, "simple_user_type")) {
            c = ts_node_named_child(c, 0);
        }
        if (ts_node_is_null(c) ||
            (!kt_node_is(c, "type_identifier") && !kt_is_name(c))) {
            continue;
        }
        if (n == KT_CHAIN_MAX) {
            return NULL;
        }
        names[n++] = c;
    }
    return n >= 2 ? kt_chain_dotted(arena, source, names, n) : NULL;
}

extern const TSLanguage *tree_sitter_kotlin(void);

TSTree *cbm_kotlin_parse(const char *source, int source_len) {
    if (!source || source_len < 0) {
        return NULL;
    }
    TSParser *parser = ts_parser_new();
    if (!parser) {
        return NULL;
    }
    ts_parser_set_language(parser, tree_sitter_kotlin());
    TSTree *tree = cbm_parse_source(parser, source, (uint32_t)source_len, (TSParseOptions){0});
    ts_parser_delete(parser);
    return tree;
}

/* Whether `node` lies in a lambda that declares no parameters, where `it`
 * names the lambda's parameter (a value). */
static bool kt_in_implicit_it_lambda(TSNode node) {
    for (TSNode p = ts_node_parent(node); !ts_node_is_null(p); p = ts_node_parent(p)) {
        CBM_LSP_WORK(1);
        if (kt_node_is(p, "lambda_literal") &&
            ts_node_is_null(kt_child_kind(p, "lambda_parameters"))) {
            return true;
        }
    }
    return false;
}

/* The local name an import binds (its alias, else its last segment), in
 * `arena`; NULL for a star import. */
static char *kt_import_local_name(CBMArena *arena, const char *source, TSNode imp) {
    uint32_t s = ts_node_start_byte(imp);
    uint32_t e = ts_node_end_byte(imp);
    char *text = cbm_arena_strndup(arena, source + s, (size_t)(e - s));
    if (!text || strchr(text, '*')) {
        return NULL;
    }
    const char *as_kw = strstr(text, " as ");
    const char *from = NULL;
    if (as_kw) {
        from = as_kw + 4;
        while (*from == ' ' || *from == '\t') {
            from++;
        }
    } else {
        /* The last segment of the path: past the last '.', else past "import". */
        size_t len = strcspn(text, ";\r\n");
        while (len > 0 && isspace((unsigned char)text[len - 1])) {
            len--;
        }
        text[len] = '\0';
        const char *dot = strrchr(text, '.');
        from = dot ? dot + 1 : (strncmp(text, "import", 6) == 0 ? text + 6 : text);
        while (*from == ' ' || *from == '\t') {
            from++;
        }
    }
    size_t n = 0;
    while (from[n] && (isalnum((unsigned char)from[n]) || from[n] == '_' || from[n] == '`' ||
                       (unsigned char)from[n] >= 0x80)) {
        n++;
    }
    return n > 0 ? cbm_arena_strndup(arena, from, n) : NULL;
}

/* The simple names the file declares as values, into `names` (keys in
 * `arena`): each parameter (of a function, a constructor, a lambda, a catch),
 * property, local, loop variable and enum entry, wherever in the file it is
 * declared (a superset of the values in scope at a given chain, so a chain is
 * dropped more often, never kept wrongly), and each explicit import's local
 * name (a value or a class: no package either way). One walk of the tree. */
static void kt_value_names(CBMArena *arena, const char *source, TSTree *tree, CBMHashTable *names) {
    TSTreeCursor cur = ts_tree_cursor_new(ts_tree_root_node(tree));
    for (;;) {
        TSNode n = ts_tree_cursor_current_node(&cur);
        CBM_LSP_WORK(1);
        char *name = NULL;
        if (kt_node_is(n, "parameter") || kt_node_is(n, "class_parameter") ||
            kt_node_is(n, "variable_declaration") || kt_node_is(n, "catch_block") ||
            kt_node_is(n, "enum_entry")) {
            TSNode id = kt_field_named(n, "name");
            if (ts_node_is_null(id)) {
                id = kt_name_child(n);
            }
            if (!ts_node_is_null(id)) {
                uint32_t s = ts_node_start_byte(id);
                name = cbm_arena_strndup(arena, source + s, (size_t)(ts_node_end_byte(id) - s));
            }
        } else if (kt_node_is(n, "import_header") || kt_node_is(n, "import")) {
            name = kt_import_local_name(arena, source, n);
        }
        if (name && name[0] && !cbm_ht_get(names, name)) {
            cbm_ht_set(names, name, name);
        }
        if (ts_tree_cursor_goto_first_child(&cur)) {
            continue;
        }
        bool more = false;
        do {
            if (ts_tree_cursor_goto_next_sibling(&cur)) {
                more = true;
                break;
            }
        } while (ts_tree_cursor_goto_parent(&cur));
        if (!more) {
            break;
        }
    }
    ts_tree_cursor_delete(&cur);
}

int cbm_kotlin_qualified_names(CBMArena *arena, const char *source, TSTree *tree,
                               CBMKotlinPackageValue package_value, const void *ud,
                               const char ***out) {
    *out = NULL;
    if (!arena || !source || !tree) {
        return 0;
    }
    const char **names = NULL;
    const char **heads = NULL; /* an expression chain's head, NULL for a user type */
    int count = 0;
    int cap = 0;
    bool any_head = false;
    TSTreeCursor cur = ts_tree_cursor_new(ts_tree_root_node(tree));
    for (;;) {
        TSNode n = ts_tree_cursor_current_node(&cur);
        CBM_LSP_WORK(1);
        bool skip = kt_node_is(n, "package_header") || kt_node_is(n, "import_list") ||
                    kt_node_is(n, "import_header");
        const char *text = NULL;
        const char *head = NULL;
        if (!skip && kt_node_is(n, "user_type")) {
            text = kt_user_type_dotted(arena, source, n); /* its type arguments: below */
        } else if (!skip && kt_node_is(n, "navigation_expression")) {
            TSNode parts[KT_CHAIN_MAX];
            int pn = kt_chain_names(n, parts);
            if (pn >= 2) {
                skip = true; /* the outermost chain; its inner ones are prefixes */
                uint32_t hs = ts_node_start_byte(parts[pn - 1]);
                size_t hl = (size_t)(ts_node_end_byte(parts[pn - 1]) - hs);
                /* A lambda's implicit `it` is a value: no package spelling. */
                bool it_value =
                    hl == 2 && memcmp(source + hs, "it", 2) == 0 && kt_in_implicit_it_lambda(n);
                if (!it_value) {
                    text = kt_chain_dotted(arena, source, parts, pn);
                    head = cbm_arena_strndup(arena, source + hs, hl);
                }
            }
        }
        if (text) {
            if (count == cap) {
                int ncap = cap ? cap * 2 : 16;
                const char **grown =
                    (const char **)cbm_arena_alloc(arena, (size_t)ncap * sizeof(*grown));
                const char **grown_heads =
                    (const char **)cbm_arena_alloc(arena, (size_t)ncap * sizeof(*grown_heads));
                if (!grown || !grown_heads) {
                    break;
                }
                if (count) {
                    memcpy(grown, names, (size_t)count * sizeof(*grown));
                    memcpy(grown_heads, heads, (size_t)count * sizeof(*grown_heads));
                }
                names = grown;
                heads = grown_heads;
                cap = ncap;
            }
            names[count] = text;
            heads[count] = head;
            any_head = any_head || head;
            count++;
        }
        if (!skip && ts_tree_cursor_goto_first_child(&cur)) {
            continue;
        }
        bool more = false;
        do {
            if (ts_tree_cursor_goto_next_sibling(&cur)) {
                more = true;
                break;
            }
        } while (ts_tree_cursor_goto_parent(&cur));
        if (!more) {
            break;
        }
    }
    ts_tree_cursor_delete(&cur);
    /* kotlinc looks the head of `a.b.X` up as a value before it looks it up
     * as a package: an expression chain is a package spelling only when its
     * head is no value the file declares or imports, nor a top-level property
     * of the file's package. A value the index cannot see (a library's, a
     * star import's, a supertype's property of another file) is assumed
     * absent. */
    if (any_head) {
        CBMHashTable *values = cbm_ht_create(64);
        if (values) {
            kt_value_names(arena, source, tree, values);
        }
        int kept = 0;
        for (int i = 0; i < count; i++) {
            const char *h = heads[i];
            /* Without the set (out of memory) every chain is dropped: a chain
             * kept wrongly is the edge this guards against. */
            if (h &&
                (!values || cbm_ht_get(values, h) || (package_value && package_value(ud, h)))) {
                continue;
            }
            names[kept++] = names[i];
        }
        count = kept;
        cbm_ht_free(values); /* NULL-safe */
    }
    *out = names;
    return count;
}

static const CBMType *kt_eval_navigation_expression_type_at(KotlinLSPContext *ctx, TSNode node,
                                                            TSNode site) {
    /* navigation_expression: <expr> ('.'|'?.'|'!!.') (simple_identifier | navigation_suffix) */
    uint32_t nc = ts_node_named_child_count(node);
    if (nc < 2) {
        return cbm_type_unknown();
    }
    TSNode receiver_node = ts_node_named_child(node, 0);
    TSNode selector = kt_nav_member_node(node);
    char *member_text = kt_node_text(ctx, selector);
    if (!member_text) {
        return cbm_type_unknown();
    }

    /* Special: super.foo and super<T>.foo (kt_super_start, kt_super_target) */
    if (kt_node_is(receiver_node, "super_expression")) {
        const char *start = kt_super_start(ctx, receiver_node);
        if (start) {
            const CBMRegisteredFunc *rf =
                kt_super_target(ctx, start, member_text, kt_call_args(site));
            if (rf && rf->qualified_name) {
                kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_super", KT_CONF_SUPER, site);
                return cbm_type_unknown();
            }
        }
        return cbm_type_unknown();
    }

    /* Special: this.foo */
    if (kt_node_is(receiver_node, "this_expression")) {
        if (ctx->enclosing_class_qn) {
            const CBMRegisteredFunc *rf =
                kotlin_lookup_method(ctx, ctx->enclosing_class_qn, member_text);
            if (rf && rf->qualified_name) {
                kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_this", KT_CONF_THIS, site);
                if (rf->signature && rf->signature->kind == CBM_TYPE_FUNC &&
                    rf->signature->data.func.return_types &&
                    rf->signature->data.func.return_types[0]) {
                    return rf->signature->data.func.return_types[0];
                }
                return cbm_type_unknown();
            }
            /* Property access? */
            kt_emit_delegate_access(ctx, member_text, ctx->enclosing_class_qn, node, selector);
            const CBMType *pt =
                kotlin_lookup_property_type(ctx, ctx->enclosing_class_qn, member_text);
            if (!cbm_type_is_unknown(pt)) {
                return pt;
            }
        }
        return cbm_type_unknown();
    }

    const CBMType *recv_type = kotlin_eval_expr_type(ctx, receiver_node);
    recv_type = kt_unwrap_nullable(recv_type);
    const char *recv_qn = kt_type_qn_of(recv_type);

    /* `a.b.Foo(...)` / `a.b.Obj.f()`: a class written fully qualified. The
     * call is its constructor call (as `Foo(...)` is, step 2 of
     * kt_eval_constructor_or_func_call); the reference alone is the class,
     * as a bare class name is. */
    if (cbm_type_is_unknown(recv_type)) {
        const char *cls = kt_qualified_class_ref(ctx, receiver_node, member_text);
        if (cls) {
            if (!ts_node_eq(site, node) && kt_node_is(site, "call_expression")) {
                kt_emit_resolved_at(ctx, cls, "lsp_kt_constructor", KT_CONF_CONSTRUCTOR, site);
            }
            return cbm_type_named(ctx->arena, cls);
        }
    }

    /* Receiver might be a class reference itself — `Foo.bar()` where Foo is
     * a singleton object or an enum class with a companion. */
    if (recv_qn && ctx->registry) {
        /* Check object-singleton or companion lookup */
        const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, recv_qn, member_text);
        if (rf && rf->qualified_name) {
            /* Distinguish an extension function from a member method: a member's
             * QN nests under the receiver (`<recv_qn>.<member>`), while an
             * extension `fun Recv.ext()` is a TOP-LEVEL fun whose QN does NOT
             * nest under recv_qn (only its receiver_type points back).
             * kotlin_lookup_method matches both, so pick the strategy by QN shape. */
            size_t recv_len = strlen(recv_qn);
            bool is_member = (strncmp(rf->qualified_name, recv_qn, recv_len) == 0 &&
                              rf->qualified_name[recv_len] == '.');
            const char *strat = "lsp_kt_extension";
            if (is_member) {
                /* A member call on an `object`/`companion object` singleton is a
                 * static dispatch; on a regular class instance it is a method. */
                const CBMRegisteredType *recv_rt =
                    cbm_registry_lookup_type(ctx->registry, recv_qn);
                strat = (recv_rt && recv_rt->is_object) ? "lsp_kt_static" : "lsp_kt_method";
            }
            /* A call through the lambda implicit parameter `it` (e.g. inside
             * `x.let { it.m() }`) is lambda-scoped dispatch, not a plain method. */
            if (kt_node_is(receiver_node, "identifier") ||
                kt_node_is(receiver_node, "simple_identifier")) {
                char *rtext = kt_node_text(ctx, receiver_node);
                if (rtext && strcmp(rtext, "it") == 0) {
                    strat = "lsp_kt_lambda_it";
                }
            }
            kt_emit_resolved_at(ctx, rf->qualified_name, strat, KT_CONF_METHOD, site);
            if (rf->signature && rf->signature->kind == CBM_TYPE_FUNC &&
                rf->signature->data.func.return_types && rf->signature->data.func.return_types[0]) {
                return rf->signature->data.func.return_types[0];
            }
            /* Heuristic: stdlib self-returning / known-result methods. */
            const CBMType *guess = kt_stdlib_method_return_type(ctx, recv_qn, member_text);
            if (!cbm_type_is_unknown(guess)) {
                return guess;
            }
            return cbm_type_unknown();
        }

        /* Companion fallback: receiver is class Foo, lookup Foo.Companion.<member> */
        char *companion_qn = kt_join_dot(ctx->arena, recv_qn, "Companion");
        rf = kotlin_lookup_method(ctx, companion_qn, member_text);
        if (rf && rf->qualified_name) {
            kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_static", KT_CONF_STATIC, site);
            if (rf->signature && rf->signature->kind == CBM_TYPE_FUNC &&
                rf->signature->data.func.return_types && rf->signature->data.func.return_types[0]) {
                return rf->signature->data.func.return_types[0];
            }
            return cbm_type_unknown();
        }

        /* Property */
        kt_emit_delegate_access(ctx, member_text, recv_qn, node, selector);
        const CBMType *pt = kotlin_lookup_property_type(ctx, recv_qn, member_text);
        if (!cbm_type_is_unknown(pt)) {
            /* A property READ with a proven receiver claims its member
             * occurrence with an exact row (maintainer decision, option B):
             * without it the occurrence falls to the name-only registry
             * fallback, whose winner among same-named symbols is registration
             * order -- readdir order -- so `holder::handler` (parsed as
             * navigation by the vendored grammar) borrowed a same-named
             * FUNCTION from another file on Windows. The property is not a
             * callable target, so the join can only produce USAGE, never a
             * fabricated CALL_REFERENCE. Value reads only: when this
             * navigation is the callee of a call, site is the call node and
             * the invocation machinery owns the occurrence. */
            if (ts_node_eq(site, node)) {
                /* Prefer the field's REAL def QN from the cross field map --
                 * kotlin class properties are minted with module-level QNs, so
                 * the composed <class>.<member> form would name a node that
                 * does not exist and the join would drop the edge. */
                const char *prop_qn = NULL;
                if (ctx->cross_field_map || ctx->cross_shared) {
                    const KtCrossFieldList *fl =
                        ctx->cross_shared ? kt_shared_fields(ctx, recv_qn)
                                          : (const KtCrossFieldList *)cbm_ht_get(
                                                (const CBMHashTable *)ctx->cross_field_map, recv_qn);
                    for (int fi = 0; fl && fi < fl->count; fi++) {
                        if (fl->names[fi] && strcmp(fl->names[fi], member_text) == 0 &&
                            kt_shared_visible(ctx, fl->modules ? fl->modules[fi] : NULL)) {
                            prop_qn = fl->qns[fi];
                            break;
                        }
                    }
                }
                if (!prop_qn) {
                    prop_qn = kt_join_dot(ctx->arena, recv_qn, member_text);
                }
                if (ctx->debug) {
                    fprintf(stderr, "[kotlin_lsp] KTPROP recv_qn=%s prop_qn=%s\n", recv_qn,
                            prop_qn);
                }
                kt_emit_resolved_kind_at(ctx, prop_qn, "lsp_kt_property_ref", KT_CONF_METHOD,
                                         CBM_RESOLVED_CALL_REFERENCE, selector);
            }
            return pt;
        }

        /* Extension function: search for any registered func with
         * receiver_type == recv_qn and short_name == member_text. */
        rf = cbm_registry_lookup_method(ctx->registry, recv_qn, member_text);
        if (rf && rf->qualified_name) {
            kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_extension", KT_CONF_EXTENSION,
                                site);
            return cbm_type_unknown();
        }
    }

    /* Bare receiver via `it.member` when inside scope-function lambda. */
    if (ctx->it_type && kt_node_is(receiver_node, "identifier")) {
        char *recv_text = kt_node_text(ctx, receiver_node);
        if (recv_text && strcmp(recv_text, "it") == 0) {
            const char *it_qn = kt_type_qn_of(ctx->it_type);
            if (it_qn) {
                const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, it_qn, member_text);
                if (rf && rf->qualified_name) {
                    kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_lambda_it",
                                        KT_CONF_LAMBDA_IT, site);
                    return cbm_type_unknown();
                }
            }
        }
    }

    /* Universal-method fallback: if the receiver type is unknown but the
     * member is a method that EVERY Kotlin reference has via kotlin.Any
     * (toString, equals, hashCode), emit on kotlin.Any. This is what
     * the fwcd LSP also resolves to when no narrower receiver is known —
     * Any is the supertype of every Kotlin reference. We emit at slightly
     * lower confidence (KT_CONF_PARTIAL) since we couldn't pin the exact
     * override target. */
    {
        static const char *kt_any_methods[] = {"toString", "equals", "hashCode", NULL};
        bool is_any = false;
        for (int i = 0; kt_any_methods[i]; i++) {
            if (strcmp(member_text, kt_any_methods[i]) == 0) {
                is_any = true;
                break;
            }
        }
        if (is_any) {
            char *q = kt_join_dot(ctx->arena, "kotlin.Any", member_text);
            kt_emit_resolved_at(ctx, q, "lsp_kt_any", KT_CONF_PARTIAL, site);
        }
    }

    return cbm_type_unknown();
}

/* ── statement processing ─────────────────────────────────────────── */

static void kt_process_statement(KotlinLSPContext *ctx, TSNode stmt);

static void kt_process_block_stmts(KotlinLSPContext *ctx, TSNode block) {
    if (ts_node_is_null(block)) {
        return;
    }
    uint32_t nc = ts_node_named_child_count(block);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(block, i);
        kt_process_statement(ctx, c);
    }
}

static const char *kt_delegated_property_owner(KotlinLSPContext *ctx, TSNode prop) {
    TSNode child = prop;
    for (int depth = 0; depth < 12; depth++) {
        TSNode parent = ts_node_parent(child);
        if (ts_node_is_null(parent))
            return NULL;
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "function_declaration") == 0 || strcmp(kind, "lambda_literal") == 0 ||
            strcmp(kind, "anonymous_function") == 0) {
            return NULL;
        }
        if (strcmp(kind, "class_body") == 0 || strcmp(kind, "enum_class_body") == 0) {
            return ctx->enclosing_class_qn;
        }
        child = parent;
    }
    return NULL;
}

static void kt_register_property_delegate(KotlinLSPContext *ctx, TSNode prop,
                                          const char *explicit_owner) {
    TSNode delegate = kt_child_kind(prop, "property_delegate");
    TSNode var = kt_child_kind(prop, "variable_declaration");
    if (ts_node_is_null(delegate) || ts_node_is_null(var))
        return;
    TSNode id = kt_name_child(var);
    if (ts_node_is_null(id))
        id = kt_child_kind_named(var, "simple_identifier");
    if (ts_node_is_null(id) || ts_node_named_child_count(delegate) == 0)
        return;
    char *name = kt_node_text(ctx, id);
    if (!name)
        return;

    TSNode inner = ts_node_named_child(delegate, 0);
    const CBMType *delegate_type = kotlin_eval_expr_type(ctx, inner);
    const char *delegate_qn = kt_type_qn_of(delegate_type);
    if (!delegate_qn)
        return;
    const CBMRegisteredFunc *getter = kotlin_lookup_method(ctx, delegate_qn, "getValue");
    const CBMRegisteredFunc *setter = NULL;
    char *property_text = kt_node_text(ctx, prop);
    if (property_text && strstr(property_text, "var ")) {
        setter = kotlin_lookup_method(ctx, delegate_qn, "setValue");
    }
    const char *owner = explicit_owner ? explicit_owner : kt_delegated_property_owner(ctx, prop);
    const CBMScope *scope = owner ? NULL : ctx->current_scope;
    kt_record_delegate_binding(ctx, scope, owner, name, getter ? getter->qualified_name : NULL,
                               setter ? setter->qualified_name : NULL);
}

static void kt_bind_property_to_scope(KotlinLSPContext *ctx, TSNode prop) {
    /* property_declaration: ('val'|'var') (variable_declaration | multi_variable_declaration)
     *                       ('=' expr | property_delegate)?
     *
     * Handles three shapes:
     *   1. `val x: T = expr`       — single binding, optional type or initializer
     *   2. `val (a, b) = expr`     — destructuring; emits expr.component1(),
     *                                 expr.component2() per official LSP convention
     *   3. `val x by lazy { ... }` — records the delegate operators; actual
     *                                 getValue/setValue calls are emitted only
     *                                 when x is read or written.
     */
    /* Multi-variable destructuring */
    TSNode multi = kt_child_kind(prop, "multi_variable_declaration");
    if (!ts_node_is_null(multi)) {
        /* Find the initializer expression — the last named child of `prop`
         * that's not the modifiers/multi_variable_declaration. */
        uint32_t nc = ts_node_named_child_count(prop);
        TSNode init;
        memset(&init, 0, sizeof(init));
        for (uint32_t i = nc; i > 0; i--) {
            TSNode c = ts_node_named_child(prop, i - 1);
            const char *k = ts_node_type(c);
            if (strcmp(k, "modifiers") == 0 || strcmp(k, "multi_variable_declaration") == 0) {
                continue;
            }
            init = c;
            break;
        }
        const CBMType *init_t = cbm_type_unknown();
        if (!ts_node_is_null(init)) {
            init_t = kotlin_eval_expr_type(ctx, init);
        }
        /* Emit componentN calls for each variable in the multi-decl. */
        if (init_t && !cbm_type_is_unknown(init_t)) {
            const char *iqn = kt_type_qn_of(init_t);
            uint32_t mnc = ts_node_named_child_count(multi);
            for (uint32_t i = 0; i < mnc; i++) {
                TSNode v = ts_node_named_child(multi, i);
                if (!kt_node_is(v, "variable_declaration")) {
                    continue;
                }
                if (iqn) {
                    char comp[16];
                    snprintf(comp, sizeof(comp), "component%u", i + 1);
                    const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, iqn, comp);
                    if (rf && rf->qualified_name) {
                        kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_destructure",
                                            KT_CONF_METHOD, prop);
                    }
                }
                /* Bind variable to unknown type for now. */
                TSNode vid = kt_name_child(v);
                if (!ts_node_is_null(vid)) {
                    char *vname = kt_node_text(ctx, vid);
                    if (vname) {
                        cbm_scope_bind(ctx->current_scope, cbm_arena_strdup(ctx->arena, vname),
                                       cbm_type_unknown());
                    }
                }
            }
        }
        return;
    }

    TSNode var = kt_child_kind(prop, "variable_declaration");
    if (ts_node_is_null(var)) {
        return;
    }
    TSNode id = kt_name_child(var);
    if (ts_node_is_null(id)) {
        id = kt_child_kind_named(var, "simple_identifier");
    }
    if (ts_node_is_null(id)) {
        return;
    }
    char *name = kt_node_text(ctx, id);
    if (!name) {
        return;
    }
    /* Type annotation? */
    TSNode type_node = kt_child_kind(var, "type");
    if (ts_node_is_null(type_node)) {
        type_node = kt_child_kind(var, "user_type");
    }
    if (ts_node_is_null(type_node)) {
        type_node = kt_child_kind(var, "nullable_type");
    }

    /* Property delegation records the proven operators here, but does not emit
     * declaration-time calls. getValue/setValue are emitted only at actual
     * read/write occurrences below. */
    TSNode delegate = kt_child_kind(prop, "property_delegate");
    if (!ts_node_is_null(delegate)) {
        kt_register_property_delegate(ctx, prop, NULL);
    } else {
        /* Class delegate metadata is copied into a method's lexical frame so
         * bare member reads work. An ordinary local declaration in that same
         * frame shadows the member and must clear only that copied metadata. */
        kt_clear_lexical_delegate_binding(ctx, ctx->current_scope, name);
    }

    TSNode initializer;
    memset(&initializer, 0, sizeof(initializer));
    const CBMType *t = cbm_type_unknown();
    if (!ts_node_is_null(type_node)) {
        t = kotlin_parse_type_node(ctx, type_node);
    }
    /* Grammar variants can expose wrapper/accessor children before the real
     * initializer. Preserve the original first-known-type behavior instead of
     * committing to the first non-declaration child. */
    uint32_t nc = ts_node_named_child_count(prop);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_named_child(prop, i);
        const char *child_kind = ts_node_type(child);
        if (strcmp(child_kind, "variable_declaration") == 0 ||
            strcmp(child_kind, "modifiers") == 0 || strcmp(child_kind, "property_delegate") == 0) {
            continue;
        }
        if (ts_node_is_null(initializer) || kt_exact_callable_reference_target(ctx, child)) {
            initializer = child;
        }
        if (ts_node_is_null(type_node)) {
            const CBMType *candidate = kotlin_eval_expr_type(ctx, child);
            if (!cbm_type_is_unknown(candidate)) {
                t = candidate;
                break;
            }
        }
    }
    const char *callable_qn =
        ts_node_is_null(initializer) ? NULL : kt_exact_callable_reference_target(ctx, initializer);
    if (callable_qn) {
        cbm_scope_bind_callable(ctx->current_scope, cbm_arena_strdup(ctx->arena, name), t,
                                callable_qn);
    } else {
        cbm_scope_bind(ctx->current_scope, cbm_arena_strdup(ctx->arena, name), t);
    }
}

static TSNode kt_bare_assignable_identifier(TSNode node) {
    TSNode none;
    memset(&none, 0, sizeof(none));
    for (int depth = 0; depth < 5 && !ts_node_is_null(node); depth++) {
        if (kt_node_is(node, "identifier") || kt_node_is(node, "simple_identifier")) {
            return node;
        }
        const char *kind = ts_node_type(node);
        if (strcmp(kind, "directly_assignable_expression") != 0 &&
            strcmp(kind, "assignable_expression") != 0 &&
            strcmp(kind, "parenthesized_directly_assignable_expression") != 0 &&
            strcmp(kind, "expression") != 0 && strcmp(kind, "primary_expression") != 0 &&
            strcmp(kind, "parenthesized_expression") != 0) {
            return none;
        }
        if (ts_node_named_child_count(node) != 1)
            return none;
        node = ts_node_named_child(node, 0);
    }
    return none;
}

static void kt_bind_assignment_to_scope(KotlinLSPContext *ctx, TSNode assignment) {
    TSNode lhs = kt_field_named(assignment, "left");
    TSNode rhs = kt_field_named(assignment, "right");
    uint32_t nc = ts_node_named_child_count(assignment);
    if (ts_node_is_null(lhs) && nc > 0)
        lhs = ts_node_named_child(assignment, 0);
    if (ts_node_is_null(rhs) && nc > 1)
        rhs = ts_node_named_child(assignment, nc - 1);
    lhs = kt_bare_assignable_identifier(lhs);
    if (ts_node_is_null(lhs) || ts_node_is_null(rhs)) {
        return;
    }
    char *name = kt_node_text(ctx, lhs);
    if (!name || !cbm_scope_contains(ctx->current_scope, name))
        return;

    const char *callable_qn = kt_exact_callable_reference_target(ctx, rhs);
    (void)kotlin_eval_expr_type(ctx, rhs);
    if (callable_qn) {
        cbm_scope_update_callable(ctx->current_scope, name, callable_qn);
    } else {
        /* Dynamic/branch reassignment invalidates an earlier exact alias. */
        cbm_scope_update_callable(ctx->current_scope, name, NULL);
    }
}

static void kt_invalidate_conditionally_assigned_aliases(KotlinLSPContext *ctx, TSNode node) {
    if (!ctx || ts_node_is_null(node))
        return;
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "function_declaration") == 0 || strcmp(kind, "class_declaration") == 0 ||
        strcmp(kind, "object_declaration") == 0 || strcmp(kind, "lambda_literal") == 0 ||
        strcmp(kind, "anonymous_function") == 0) {
        return;
    }
    if (strcmp(kind, "assignment") == 0) {
        TSNode lhs = kt_field_named(node, "left");
        if (ts_node_is_null(lhs) && ts_node_named_child_count(node) > 0) {
            lhs = ts_node_named_child(node, 0);
        }
        lhs = kt_bare_assignable_identifier(lhs);
        if (!ts_node_is_null(lhs)) {
            char *name = kt_node_text(ctx, lhs);
            if (name) {
                /* The branch may or may not execute, so the post-merge value
                 * no longer proves either the old or assigned callable. Keep
                 * their occurrence-level references, but clear later alias use. */
                cbm_scope_update_callable(ctx->current_scope, name, NULL);
            }
        }
        return;
    }
    uint32_t nc = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        kt_invalidate_conditionally_assigned_aliases(ctx, ts_node_named_child(node, i));
    }
}

/* Smart-cast inside `if (x is Foo)`. Detects pattern in stmt and binds
 * narrowed type into a child scope on the then-branch. */
static void kt_apply_smart_cast(KotlinLSPContext *ctx, TSNode condition_expr, bool then_branch) {
    if (ts_node_is_null(condition_expr) || !then_branch) {
        return;
    }
    /* is_expression (older) or check_expression (newer grammar): <expr> 'is'
     * <type>. Only `is`/`!is` narrows the type — skip `in` membership. */
    bool is_check = kt_node_is(condition_expr, "is_expression");
    if (!is_check && kt_node_is(condition_expr, "check_expression")) {
        char *ctext = kt_node_text(ctx, condition_expr);
        if (ctext &&
            (cbm_memmem(ctext, strlen(ctext), " is ", 4) != NULL || strstr(ctext, "!is") != NULL)) {
            is_check = true;
        }
    }
    if (!is_check) {
        return;
    }
    TSNode lhs = ts_node_named_child(condition_expr, 0);
    TSNode rhs = ts_node_named_child(condition_expr, ts_node_named_child_count(condition_expr) - 1);
    if (ts_node_is_null(lhs) || ts_node_is_null(rhs)) {
        return;
    }
    if (!(kt_node_is(lhs, "identifier") || kt_node_is(lhs, "simple_identifier"))) {
        return;
    }
    char *name = kt_node_text(ctx, lhs);
    if (!name) {
        return;
    }
    const CBMType *t = kotlin_parse_type_node(ctx, rhs);
    if (!cbm_type_is_unknown(t)) {
        cbm_scope_bind(ctx->current_scope, cbm_arena_strdup(ctx->arena, name), t);
    }
}

static void kt_process_if_expression(KotlinLSPContext *ctx, TSNode node) {
    TSNode cond = kt_field_named(node, "condition");
    if (ts_node_is_null(cond)) {
        cond = kt_child_kind(node, "condition");
    }
    if (ts_node_is_null(cond)) {
        /* parenthesized condition fallback */
        cond = ts_node_named_child(node, 0);
    }

    TSNode then_b = kt_field_named(node, "then");
    if (ts_node_is_null(then_b)) {
        /* Find the first non-condition block/expression */
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = 1; i < nc; i++) {
            TSNode c = ts_node_named_child(node, i);
            const char *k = ts_node_type(c);
            if (strcmp(k, "block") == 0 || strcmp(k, "control_structure_body") == 0 ||
                strstr(k, "expression")) {
                then_b = c;
                break;
            }
        }
    }

    if (!ts_node_is_null(then_b)) {
        ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
        if (!ts_node_is_null(cond)) {
            kt_apply_smart_cast(ctx, cond, true);
        }
        if (kt_node_is(then_b, "block") || kt_node_is(then_b, "control_structure_body")) {
            kt_process_block_stmts(ctx, then_b);
        } else {
            kt_resolve_calls_in_node(ctx, then_b);
            kotlin_eval_expr_type(ctx, then_b);
        }
        ctx->current_scope = cbm_scope_pop(ctx->current_scope);
    }
    /* Resolve calls inside the condition itself */
    if (!ts_node_is_null(cond)) {
        kt_resolve_calls_in_node(ctx, cond);
    }
    kt_invalidate_conditionally_assigned_aliases(ctx, node);
}

static void kt_process_when_expression(KotlinLSPContext *ctx, TSNode node) {
    /* when (subject) { entries } — bind subject type as `it`-like? Actually
     * Kotlin's `when (x) { is Foo -> ... }` creates smart-cast on x. */
    TSNode subject = kt_child_kind(node, "when_subject");
    char *subject_name = NULL;
    const CBMType *subject_type = NULL;
    if (!ts_node_is_null(subject)) {
        /* when_subject: '(' expression ')' or '(' val name = expr ')' */
        TSNode inner = ts_node_named_child(subject, 0);
        if (!ts_node_is_null(inner)) {
            subject_type = kotlin_eval_expr_type(ctx, inner);
            if (kt_node_is(inner, "identifier") || kt_node_is(inner, "simple_identifier")) {
                subject_name = kt_node_text(ctx, inner);
            }
        }
    }
    uint32_t nc = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(node, i);
        if (!kt_node_is(c, "when_entry")) {
            continue;
        }
        ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
        /* Look for `is Type` conditions */
        uint32_t en = ts_node_named_child_count(c);
        for (uint32_t e = 0; e < en; e++) {
            TSNode ec = ts_node_named_child(c, e);
            if (kt_node_is(ec, "_when_condition") || kt_node_is(ec, "when_condition") ||
                kt_node_is(ec, "type_test")) {
                /* Find a 'type' node and apply smart-cast on subject_name */
                TSNode tt = kt_find_descendant_kind(ec, "type", 3);
                if (ts_node_is_null(tt)) {
                    tt = kt_find_descendant_kind(ec, "user_type", 3);
                }
                if (!ts_node_is_null(tt) && subject_name) {
                    const CBMType *narrow = kotlin_parse_type_node(ctx, tt);
                    if (!cbm_type_is_unknown(narrow)) {
                        cbm_scope_bind(ctx->current_scope,
                                       cbm_arena_strdup(ctx->arena, subject_name), narrow);
                    }
                }
            }
        }
        /* Process entry body */
        if (en > 0) {
            TSNode body = ts_node_named_child(c, en - 1);
            if (kt_node_is(body, "block")) {
                kt_process_block_stmts(ctx, body);
            } else {
                kt_resolve_calls_in_node(ctx, body);
                kotlin_eval_expr_type(ctx, body);
            }
        }
        ctx->current_scope = cbm_scope_pop(ctx->current_scope);
    }
    kt_invalidate_conditionally_assigned_aliases(ctx, node);
    (void)subject_type;
}

static void kt_process_for_statement(KotlinLSPContext *ctx, TSNode node) {
    /* for (x in iter) body
     *
     * Kotlin desugars this to roughly:
     *   val it = iter.iterator()
     *   while (it.hasNext()) {
     *       val x = it.next()
     *       body
     *   }
     *
     * We emit method calls for `iterator()`, `hasNext()`, and `next()`
     * to match what the official LSP's BindingContext.LOOP_RANGE_*
     * slices contain — these are real graph edges users care about. */
    TSNode loop_var = kt_child_kind_named(node, "variable_declaration");
    TSNode iter = kt_field_named(node, "iterable");
    if (ts_node_is_null(iter)) {
        /* Find 'in' position — iterable is the expr after 'in' */
        uint32_t nc = ts_node_named_child_count(node);
        if (nc >= 2) {
            iter = ts_node_named_child(node, 1);
        }
    }
    const CBMType *iter_t = kotlin_eval_expr_type(ctx, iter);
    if (iter_t && !cbm_type_is_unknown(iter_t)) {
        const char *iqn = kt_type_qn_of(iter_t);
        if (iqn) {
            const char *protocol[] = {"iterator", "hasNext", "next", NULL};
            for (int i = 0; protocol[i]; i++) {
                const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, iqn, protocol[i]);
                if (rf && rf->qualified_name) {
                    kt_emit_resolved_at(ctx, rf->qualified_name, "lsp_kt_iterator", KT_CONF_METHOD,
                                        node);
                }
            }
        }
    }
    (void)iter_t;

    ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
    if (!ts_node_is_null(loop_var)) {
        TSNode id = kt_name_child(loop_var);
        if (ts_node_is_null(id)) {
            id = kt_child_kind_named(loop_var, "simple_identifier");
        }
        if (!ts_node_is_null(id)) {
            char *name = kt_node_text(ctx, id);
            if (name) {
                cbm_scope_bind(ctx->current_scope, cbm_arena_strdup(ctx->arena, name),
                               cbm_type_unknown());
            }
        }
    }
    /* Body */
    uint32_t nc = ts_node_named_child_count(node);
    if (nc > 0) {
        TSNode body = ts_node_named_child(node, nc - 1);
        if (kt_node_is(body, "block")) {
            kt_process_block_stmts(ctx, body);
        } else {
            kt_resolve_calls_in_node(ctx, body);
            kotlin_eval_expr_type(ctx, body);
        }
    }
    ctx->current_scope = cbm_scope_pop(ctx->current_scope);
    kt_invalidate_conditionally_assigned_aliases(ctx, node);
}

static void kt_process_lambda(KotlinLSPContext *ctx, TSNode lambda, const CBMType *receiver_type) {
    /* lambda_literal: '{' lambda_parameters? '->' statements '}'
     * If no parameters, `it` is bound to the receiver. */
    if (ts_node_is_null(lambda)) {
        return;
    }
    ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
    const CBMType *prev_it = ctx->it_type;
    /* DSL receiver: when the callee's lambda parameter has a function-with-
     * receiver type (`Foo.() -> Unit`), the lambda's `this` is Foo and bare
     * calls inside resolve against Foo's members. The dsl_this_type is
     * passed via receiver_type when the caller can determine it. */
    const CBMType *prev_this = ctx->this_type;
    if (receiver_type && !cbm_type_is_unknown(receiver_type)) {
        ctx->this_type = receiver_type;
    }
    TSNode params = kt_child_kind(lambda, "lambda_parameters");
    if (ts_node_is_null(params)) {
        if (receiver_type && !cbm_type_is_unknown(receiver_type)) {
            ctx->it_type = receiver_type;
        }
    } else {
        uint32_t pnc = ts_node_named_child_count(params);
        for (uint32_t i = 0; i < pnc; i++) {
            TSNode pn = ts_node_named_child(params, i);
            TSNode id = kt_name_child(pn);
            if (ts_node_is_null(id)) {
                id = kt_child_kind_named(pn, "simple_identifier");
            }
            if (!ts_node_is_null(id)) {
                char *name = kt_node_text(ctx, id);
                if (name) {
                    /* Type annotation? */
                    TSNode tn = kt_child_kind(pn, "type");
                    const CBMType *t =
                        ts_node_is_null(tn) ? cbm_type_unknown() : kotlin_parse_type_node(ctx, tn);
                    cbm_scope_bind(ctx->current_scope, cbm_arena_strdup(ctx->arena, name), t);
                }
            }
        }
    }
    /* Walk lambda body */
    uint32_t nc = ts_node_named_child_count(lambda);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(lambda, i);
        const char *k = ts_node_type(c);
        if (strcmp(k, "lambda_parameters") == 0) {
            continue;
        }
        kt_process_statement(ctx, c);
    }
    ctx->it_type = prev_it;
    ctx->this_type = prev_this;
    ctx->current_scope = cbm_scope_pop(ctx->current_scope);
}

static void kt_process_call_with_lambda(KotlinLSPContext *ctx, TSNode call_node) {
    /* If call has trailing lambda, propagate the receiver type as `it`.
     *   xs.forEach { println(it) }   — `it` is element type of xs
     *   "abc".let { … }              — `it` is String
     */
    uint32_t nc = ts_node_named_child_count(call_node);
    /* Resolve callee normally for emission */
    (void)kt_eval_call_expression_type(ctx, call_node);
    /* The outer call resolver does not evaluate value arguments. Walk every
     * non-callee child so nested calls and callable references such as
     * `accept(::handler)` receive their own occurrence-exact resolutions.
     * Lambda nodes are deliberately skipped by the generic walker and are
     * processed below with their receiver-aware scope. */
    for (uint32_t i = 1; i < nc; i++) {
        kt_resolve_calls_in_node(ctx, ts_node_named_child(call_node, i));
    }
    /* Find trailing lambda */
    TSNode lambda;
    memset(&lambda, 0, sizeof(lambda));
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(call_node, i);
        /* Newer tree-sitter-kotlin nests the trailing lambda inside a
         * `call_suffix` node; descend into it. */
        if (kt_node_is(c, "call_suffix")) {
            TSNode al = kt_child_kind(c, "annotated_lambda");
            if (ts_node_is_null(al)) {
                al = kt_child_kind(c, "lambda_literal");
            }
            if (ts_node_is_null(al)) {
                continue;
            }
            c = al;
        }
        if (kt_node_is(c, "annotated_lambda") || kt_node_is(c, "lambda_literal")) {
            lambda = c;
            /* Could be wrapped in annotated_lambda */
            if (kt_node_is(c, "annotated_lambda")) {
                TSNode inner = kt_child_kind(c, "lambda_literal");
                if (!ts_node_is_null(inner)) {
                    lambda = inner;
                }
            }
            break;
        }
    }
    if (ts_node_is_null(lambda)) {
        return;
    }
    /* Receiver type for `it` and DSL `this`:
     *   - If callee is `recv.fn` and the resolved fn has a
     *     `lambda_receiver:` decorator hint stamped at registration, use
     *     that as the lambda's `this` (DSL builders).
     *   - Otherwise pass the navigation receiver's type as `it`.
     */
    const CBMType *recv_t = NULL;
    TSNode callee = ts_node_named_child(call_node, 0);
    if (kt_node_is(callee, "navigation_expression")) {
        TSNode rcv_node = ts_node_named_child(callee, 0);
        const CBMType *outer_recv = kotlin_eval_expr_type(ctx, rcv_node);
        const char *outer_qn = kt_type_qn_of(outer_recv);
        if (outer_qn) {
            TSNode sel = kt_nav_member_node(callee);
            char *member = kt_node_text(ctx, sel);
            if (member) {
                const CBMRegisteredFunc *rf = kotlin_lookup_method(ctx, outer_qn, member);
                if (rf && rf->decorator_qns) {
                    for (int i = 0; rf->decorator_qns[i]; i++) {
                        const char *d = rf->decorator_qns[i];
                        if (strncmp(d, "lambda_receiver:", 16) == 0) {
                            recv_t = cbm_type_named(ctx->arena, d + 16);
                            break;
                        }
                    }
                }
            }
        }
        if (!recv_t) {
            recv_t = outer_recv;
        }
    } else if (kt_node_is(callee, "identifier") || kt_node_is(callee, "simple_identifier")) {
        /* Bare-fun call: check the resolved function's lambda receiver. */
        char *fname = kt_node_text(ctx, callee);
        if (fname) {
            const char *fn_qn = kotlin_resolve_function_name(ctx, fname);
            if (fn_qn && ctx->registry) {
                const CBMRegisteredFunc *rf = cbm_registry_lookup_func(ctx->registry, fn_qn);
                if (rf && rf->decorator_qns) {
                    for (int i = 0; rf->decorator_qns[i]; i++) {
                        const char *d = rf->decorator_qns[i];
                        if (strncmp(d, "lambda_receiver:", 16) == 0) {
                            recv_t = cbm_type_named(ctx->arena, d + 16);
                            break;
                        }
                    }
                }
            }
        }
    }
    kt_process_lambda(ctx, lambda, recv_t);
}

static void kt_process_statement(KotlinLSPContext *ctx, TSNode stmt) {
    if (ts_node_is_null(stmt)) {
        return;
    }
    const char *kind = ts_node_type(stmt);
    /* Newer tree-sitter-kotlin wraps a body's statements in a `statements`
     * node (where older grammars used `block`/bare children). Unwrap either so
     * each real statement is bound + resolved in order. */
    if (strcmp(kind, "statements") == 0 || strcmp(kind, "block") == 0) {
        kt_process_block_stmts(ctx, stmt);
        return;
    }
    if (strcmp(kind, "property_declaration") == 0) {
        /* The generic walker binds the property before descending into its
         * initializer. Calling the binder here as well evaluates callable
         * reference initializers twice and emits duplicate resolutions. */
        kt_resolve_calls_in_node(ctx, stmt);
        return;
    }
    if (strcmp(kind, "function_declaration") == 0) {
        /* Local function — register and recurse */
        TSNode name = kt_field_named(stmt, "name");
        if (ts_node_is_null(name)) {
            name = kt_child_kind_named(stmt, "simple_identifier");
        }
        if (ts_node_is_null(name)) {
            name = kt_name_child(stmt);
        }
        char *fname = kt_node_text(ctx, name);
        if (!fname) {
            return;
        }
        /* Register the local fn so call sites in the enclosing scope
         * can resolve it via kotlin_resolve_function_name. The QN is
         * "<enclosing_func_qn>.<fname>" so it's distinct from a top-level
         * function with the same short name. */
        const char *prev_func = ctx->enclosing_func_qn;
        const char *new_qn = kt_join_dot(ctx->arena, prev_func ? prev_func : ctx->module_qn, fname);
        {
            CBMRegisteredFunc lrf = {0};
            lrf.qualified_name = new_qn;
            lrf.short_name = fname;
            lrf.min_params = -1; /* registered without its parameters: shape unknown */
            cbm_registry_add_func((CBMTypeRegistry *)ctx->registry, lrf);
            /* Preserve lexical shadowing independently of the registry aliases
             * below. A local function is a callable value, but until local
             * function definitions are materialized in the graph it cannot be
             * an exact CALL_REFERENCE target. */
            cbm_scope_bind(ctx->current_scope, cbm_arena_strdup(ctx->arena, fname),
                           cbm_type_callable(ctx->arena, NULL, 0, cbm_type_unknown()));
            /* Also register a same-package alias so bare `inner()` calls
             * succeed via the same-package fallback in
             * kotlin_resolve_function_name. */
            if (ctx->package_qn && *ctx->package_qn) {
                CBMRegisteredFunc alias = lrf;
                alias.qualified_name = kt_join_dot(ctx->arena, ctx->package_qn, fname);
                cbm_registry_add_func((CBMTypeRegistry *)ctx->registry, alias);
            } else {
                /* No package — register at root. */
                CBMRegisteredFunc alias = lrf;
                alias.qualified_name = cbm_arena_strdup(ctx->arena, fname);
                cbm_registry_add_func((CBMTypeRegistry *)ctx->registry, alias);
            }
        }
        ctx->enclosing_func_qn = new_qn;
        TSNode body = kt_field_named(stmt, "body");
        if (ts_node_is_null(body)) {
            body = kt_child_kind(stmt, "function_body");
        }
        if (ts_node_is_null(body)) {
            body = kt_child_kind(stmt, "block");
        }
        ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
        kt_bind_function_params(ctx, stmt);
        if (!ts_node_is_null(body)) {
            kt_resolve_calls_in_node(ctx, body);
        }
        ctx->current_scope = cbm_scope_pop(ctx->current_scope);
        ctx->enclosing_func_qn = prev_func;
        return;
    }
    if (strcmp(kind, "class_declaration") == 0 || strcmp(kind, "object_declaration") == 0) {
        /* Already registered in kt_collect_top_level_decls; recurse for nested */
        return;
    }
    if (strcmp(kind, "if_expression") == 0) {
        kt_process_if_expression(ctx, stmt);
        return;
    }
    if (strcmp(kind, "when_expression") == 0) {
        kt_process_when_expression(ctx, stmt);
        return;
    }
    if (strcmp(kind, "for_statement") == 0) {
        kt_process_for_statement(ctx, stmt);
        return;
    }
    if (strcmp(kind, "while_statement") == 0 || strcmp(kind, "do_while_statement") == 0) {
        kt_resolve_calls_in_node(ctx, stmt);
        kt_invalidate_conditionally_assigned_aliases(ctx, stmt);
        return;
    }
    if (strcmp(kind, "try_expression") == 0) {
        kt_resolve_calls_in_node(ctx, stmt);
        kt_invalidate_conditionally_assigned_aliases(ctx, stmt);
        return;
    }
    if (strcmp(kind, "call_expression") == 0) {
        kt_process_call_with_lambda(ctx, stmt);
        return;
    }
    if (strcmp(kind, "navigation_expression") == 0) {
        kt_eval_navigation_expression_type(ctx, stmt);
        return;
    }
    if (strcmp(kind, "block") == 0) {
        ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
        kt_process_block_stmts(ctx, stmt);
        ctx->current_scope = cbm_scope_pop(ctx->current_scope);
        return;
    }
    if (strcmp(kind, "assignment") == 0) {
        TSNode lhs = kt_field_named(stmt, "left");
        if (ts_node_is_null(lhs) && ts_node_named_child_count(stmt) > 0) {
            lhs = ts_node_named_child(stmt, 0);
        }
        TSNode bare_lhs = kt_bare_assignable_identifier(lhs);
        if (!ts_node_is_null(bare_lhs)) {
            (void)kotlin_eval_expr_type(ctx, bare_lhs);
        } else if (kt_node_is(lhs, "navigation_expression")) {
            (void)kt_eval_navigation_expression_type(ctx, lhs);
        }
        kt_bind_assignment_to_scope(ctx, stmt);
        kt_resolve_calls_in_node(ctx, stmt);
        return;
    }
    /* Fallthrough: treat as expression — eval to populate scope, recurse for calls */
    kotlin_eval_expr_type(ctx, stmt);
    kt_resolve_calls_in_node(ctx, stmt);
}

/* Generic walker that fires call resolution on every call_expression in
 * a subtree, *without* descending into nested function/class bodies (those
 * are processed separately with their own scope). */
static void kt_resolve_calls_in_node_inner(KotlinLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node)) {
        return;
    }
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "function_declaration") == 0 || strcmp(kind, "class_declaration") == 0 ||
        strcmp(kind, "object_declaration") == 0 || strcmp(kind, "lambda_literal") == 0 ||
        strcmp(kind, "anonymous_function") == 0) {
        /* Skip — handled elsewhere */
        return;
    }
    if (strcmp(kind, "callable_reference") == 0) {
        /* Callable references used as arguments are not type-evaluated by the
         * outer call resolver. Resolve the reference occurrence explicitly,
         * but avoid duplicating one already emitted while binding a property
         * initializer. */
        bool already_resolved = false;
        if (ctx->resolved_calls) {
            TSNode site = node;
            uint32_t named = ts_node_named_child_count(node);
            if (named > 0) {
                site = ts_node_named_child(node, named - 1);
            }
            uint32_t start = ts_node_start_byte(site);
            uint32_t end = ts_node_end_byte(site);
            for (int i = 0; i < ctx->resolved_calls->count; i++) {
                const CBMResolvedCall *resolved = &ctx->resolved_calls->items[i];
                if (resolved->kind == CBM_RESOLVED_CALL_REFERENCE &&
                    resolved->site_start_byte == start && resolved->site_end_byte == end) {
                    already_resolved = true;
                    break;
                }
            }
        }
        if (!already_resolved) {
            (void)kotlin_eval_expr_type(ctx, node);
        }
        return;
    }
    if (strcmp(kind, "call_expression") == 0) {
        kt_process_call_with_lambda(ctx, node);
        /* The call handler already walks every non-callee child. Descending
         * again here would visit its navigation-expression callee and emit a
         * second semantic record for the same source occurrence. */
        return;
    } else if (strcmp(kind, "navigation_expression") == 0) {
        kt_eval_navigation_expression_type(ctx, node);
    } else if (strcmp(kind, "if_expression") == 0) {
        kt_process_if_expression(ctx, node);
        return;
    } else if (strcmp(kind, "when_expression") == 0) {
        kt_process_when_expression(ctx, node);
        return;
    } else if (strcmp(kind, "for_statement") == 0) {
        kt_process_for_statement(ctx, node);
        return;
    } else if (strcmp(kind, "property_declaration") == 0) {
        kt_bind_property_to_scope(ctx, node);
    } else if ((strcmp(kind, "identifier") == 0 || strcmp(kind, "simple_identifier") == 0) &&
               kt_identifier_is_value_occurrence(node)) {
        (void)kotlin_eval_expr_type(ctx, node);
    }
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        kt_resolve_calls_in_node(ctx, ts_node_child(node, i));
    }
}

static void kt_bind_function_params(KotlinLSPContext *ctx, TSNode func_node) {
    TSNode params = kt_field_named(func_node, "parameters");
    if (ts_node_is_null(params)) {
        params = kt_child_kind(func_node, "function_value_parameters");
    }
    if (ts_node_is_null(params)) {
        return;
    }
    uint32_t nc = ts_node_named_child_count(params);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode p = ts_node_named_child(params, i);
        if (!kt_node_is(p, "parameter") && !kt_node_is(p, "_lambda_parameter")) {
            continue;
        }
        TSNode name = kt_field_named(p, "name");
        if (ts_node_is_null(name)) {
            name = kt_name_child(p);
        }
        if (ts_node_is_null(name)) {
            name = kt_child_kind_named(p, "simple_identifier");
        }
        if (ts_node_is_null(name)) {
            continue;
        }
        char *pname = kt_node_text(ctx, name);
        if (!pname) {
            continue;
        }
        TSNode type_node = kt_field_named(p, "type");
        if (ts_node_is_null(type_node)) {
            type_node = kt_child_kind(p, "type");
        }
        if (ts_node_is_null(type_node)) {
            type_node = kt_child_kind(p, "user_type");
        }
        if (ts_node_is_null(type_node)) {
            type_node = kt_child_kind(p, "nullable_type");
        }
        const CBMType *t = ts_node_is_null(type_node) ? cbm_type_unknown()
                                                      : kotlin_parse_type_node(ctx, type_node);
        cbm_scope_bind(ctx->current_scope, cbm_arena_strdup(ctx->arena, pname), t);
    }

    /* For extension fun and method: bind `this` */
    if (ctx->this_type) {
        cbm_scope_bind(ctx->current_scope, "this", ctx->this_type);
    }
}

/* ── top-level walking ────────────────────────────────────────────── */

static void kt_process_function_body(KotlinLSPContext *ctx, TSNode func_node, const char *func_qn,
                                     const char *receiver_class_qn) {
    const char *prev_func = ctx->enclosing_func_qn;
    const char *prev_class = ctx->enclosing_class_qn;
    const CBMType *prev_this = ctx->this_type;
    const CBMType *prev_super = ctx->super_type;
    const char *prev_super_qn = ctx->enclosing_super_qn;
    const char *const *prev_supers = ctx->enclosing_supers;

    ctx->enclosing_func_qn = func_qn;
    const CBMRegisteredType *receiver_rt = NULL;
    if (receiver_class_qn) {
        ctx->this_type = cbm_type_named(ctx->arena, receiver_class_qn);
        receiver_rt = cbm_registry_lookup_type(ctx->registry, receiver_class_qn);
        if (receiver_rt && receiver_rt->embedded_types && receiver_rt->embedded_types[0]) {
            ctx->enclosing_super_qn = receiver_rt->embedded_types[0];
            ctx->enclosing_supers = receiver_rt->embedded_types;
            ctx->super_type = cbm_type_named(ctx->arena, receiver_rt->embedded_types[0]);
        }
    }

    ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
    kt_bind_function_params(ctx, func_node);

    /* Bind class fields (primary-constructor val/var properties) into the
     * method scope so bare references like `name.uppercase()` inside a
     * method body resolve to the field's type. */
    if (receiver_rt && receiver_rt->field_names && receiver_rt->field_types) {
        for (int i = 0; receiver_rt->field_names[i]; i++) {
            if (kt_scope_declaring_name(ctx->current_scope, receiver_rt->field_names[i]) ==
                ctx->current_scope) {
                continue; /* parameter/local binding shadows the member */
            }
            cbm_scope_bind(ctx->current_scope,
                           cbm_arena_strdup(ctx->arena, receiver_rt->field_names[i]),
                           receiver_rt->field_types[i]);
            const CBMKotlinDelegateBinding *member_delegate =
                kt_find_delegate_binding(ctx, NULL, receiver_class_qn, receiver_rt->field_names[i]);
            if (member_delegate) {
                kt_record_delegate_binding(ctx, ctx->current_scope, NULL,
                                           receiver_rt->field_names[i], member_delegate->getter_qn,
                                           member_delegate->setter_qn);
            }
        }
    }

    TSNode body = kt_field_named(func_node, "body");
    if (ts_node_is_null(body)) {
        body = kt_child_kind(func_node, "function_body");
    }
    if (ts_node_is_null(body)) {
        body = kt_child_kind(func_node, "block");
    }
    /* Fallback: some grammar variants emit the single-expression body
     * directly as a child of function_declaration without wrapping it in
     * `function_body`. Scan the named children for the last node that
     * looks like an expression or statement (i.e. not modifiers, name,
     * type parameters, or value parameters). */
    if (ts_node_is_null(body)) {
        uint32_t nc = ts_node_named_child_count(func_node);
        for (uint32_t i = nc; i > 0; i--) {
            TSNode c = ts_node_named_child(func_node, i - 1);
            if (ts_node_is_null(c)) {
                continue;
            }
            const char *k = ts_node_type(c);
            if (strcmp(k, "modifiers") == 0 || strcmp(k, "identifier") == 0 ||
                strcmp(k, "simple_identifier") == 0 ||
                strcmp(k, "function_value_parameters") == 0 || strcmp(k, "type_parameters") == 0 ||
                strcmp(k, "type_constraints") == 0 || strcmp(k, "annotation") == 0) {
                continue;
            }
            /* Skip the return-type node — the return type appears AFTER
             * the parameters but is itself not the body. We identify it
             * heuristically: type-shaped nodes appearing immediately
             * after parameters when there's also a later body candidate.
             * Since we want the LAST candidate, we accept any non-skip
             * kind here — this is the body. */
            body = c;
            break;
        }
    }
    if (!ts_node_is_null(body)) {
        /* Three body shapes:
         *   1. `block` — { ... }, walk via kt_process_block_stmts so local
         *      function declarations are registered before being called.
         *   2. `function_body` — wrapper around either a block or an expr.
         *   3. Bare expression — single-expression body.
         *
         * For (2) and (3) we walk every named child via
         * kt_resolve_calls_in_node, which already handles call_expression /
         * navigation_expression / nested constructs. We deliberately walk
         * ALL children of function_body (not just the first) because the
         * grammar may emit additional siblings under it (e.g. annotation
         * decorations) and we want to be conservative. We also evaluate
         * the body expression to populate any chained types. */
        if (kt_node_is(body, "block")) {
            kt_process_block_stmts(ctx, body);
        } else if (kt_node_is(body, "function_body")) {
            uint32_t nc = ts_node_named_child_count(body);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode c = ts_node_named_child(body, i);
                if (ts_node_is_null(c)) {
                    continue;
                }
                if (kt_node_is(c, "block") || kt_node_is(c, "statements")) {
                    kt_process_block_stmts(ctx, c);
                } else {
                    kt_resolve_calls_in_node(ctx, c);
                    kotlin_eval_expr_type(ctx, c);
                }
            }
        } else {
            kt_resolve_calls_in_node(ctx, body);
            kotlin_eval_expr_type(ctx, body);
        }
    }

    ctx->current_scope = cbm_scope_pop(ctx->current_scope);
    ctx->enclosing_func_qn = prev_func;
    ctx->enclosing_class_qn = prev_class;
    ctx->this_type = prev_this;
    ctx->super_type = prev_super;
    ctx->enclosing_super_qn = prev_super_qn;
    ctx->enclosing_supers = prev_supers;
}

static void kt_walk_top_level_for_resolution(KotlinLSPContext *ctx, TSNode root,
                                             const char *enclosing_class_qn) {
    if (ts_node_is_null(root)) {
        return;
    }
    uint32_t nc = ts_node_named_child_count(root);
    if (ctx->debug) {
        fprintf(stderr, "[kotlin_lsp] walk_top_level enclosing=%s root_kind=%s nc=%u\n",
                enclosing_class_qn ? enclosing_class_qn : "(top)", ts_node_type(root), nc);
    }
    /* Register delegated members before resolving any method bodies so source
     * order cannot decide whether an earlier reader sees getValue/setValue. */
    for (uint32_t i = 0; i < nc; i++) {
        TSNode candidate = ts_node_named_child(root, i);
        if (kt_node_is(candidate, "property_declaration")) {
            kt_register_property_delegate(ctx, candidate, enclosing_class_qn);
        }
    }
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(root, i);
        const char *kind = ts_node_type(c);
        if (ctx->debug) {
            uint32_t sb = ts_node_start_byte(c);
            uint32_t eb = ts_node_end_byte(c);
            int len = (int)(eb - sb);
            if (len > 50) {
                len = 50;
            }
            fprintf(stderr, "[kotlin_lsp]   child[%u]: %s '%.*s'\n", i, kind, len,
                    ctx->source + sb);
        }
        /* Recurse into ERROR nodes so partial parses (e.g. when the
         * grammar can't parse `interface` at file scope) still get their
         * recoverable function/class bodies resolved. */
        if (strcmp(kind, "ERROR") == 0) {
            kt_walk_top_level_for_resolution(ctx, c, enclosing_class_qn);
            continue;
        }
        if (strcmp(kind, "function_declaration") == 0) {
            TSNode name = kt_field_named(c, "name");
            if (ts_node_is_null(name)) {
                name = kt_name_child(c);
            }
            char *fname = kt_node_text(ctx, name);
            if (!fname) {
                continue;
            }
            /* Detect extension receiver */
            TSNode receiver = kt_field_named(c, "receiver");
            const char *ext_recv_qn = NULL;
            if (!ts_node_is_null(receiver)) {
                char *rt = kt_node_text(ctx, receiver);
                if (rt) {
                    char *lt = strchr(rt, '<');
                    if (lt) {
                        *lt = '\0';
                    }
                    size_t rl = strlen(rt);
                    while (rl > 0 && rt[rl - 1] == '?') {
                        rt[--rl] = '\0';
                    }
                    ext_recv_qn = kotlin_resolve_class_name(ctx, rt);
                }
            }
            char *func_qn = NULL;
            if (enclosing_class_qn) {
                func_qn = kt_join_dot(ctx->arena, enclosing_class_qn, fname);
            } else {
                func_qn = kt_join_dot(ctx->arena, ctx->package_qn, fname);
            }
            const char *recv_qn = enclosing_class_qn ? enclosing_class_qn : ext_recv_qn;
            kt_process_function_body(ctx, c, func_qn, recv_qn);
        } else if (strcmp(kind, "class_declaration") == 0 ||
                   strcmp(kind, "object_declaration") == 0) {
            const char *cls_qn = kt_qn_for_class_decl(ctx, c);
            if (!cls_qn) {
                continue;
            }
            TSNode body = kt_child_kind(c, "class_body");
            if (ts_node_is_null(body)) {
                body = kt_child_kind(c, "enum_class_body");
            }
            const char *prev_class = ctx->enclosing_class_qn;
            ctx->enclosing_class_qn = cls_qn;
            kt_walk_top_level_for_resolution(ctx, body, cls_qn);
            ctx->enclosing_class_qn = prev_class;
        } else if (strcmp(kind, "companion_object") == 0) {
            const char *companion_qn = kt_join_dot(
                ctx->arena, enclosing_class_qn ? enclosing_class_qn : ctx->package_qn, "Companion");
            TSNode body = kt_child_kind(c, "class_body");
            kt_walk_top_level_for_resolution(ctx, body, companion_qn);
        } else if (strcmp(kind, "property_declaration") == 0) {
            /* Top-level property — bind into file scope and resolve calls
             * in initializer (with caller QN = property's getter QN). */
            const char *prev = ctx->enclosing_func_qn;
            char *prop_name = NULL;
            TSNode var = kt_child_kind(c, "variable_declaration");
            if (!ts_node_is_null(var)) {
                TSNode id = kt_name_child(var);
                if (ts_node_is_null(id)) {
                    id = kt_child_kind_named(var, "simple_identifier");
                }
                if (!ts_node_is_null(id)) {
                    prop_name = kt_node_text(ctx, id);
                }
            }
            if (prop_name) {
                ctx->enclosing_func_qn = kt_join_dot(
                    ctx->arena, enclosing_class_qn ? enclosing_class_qn : ctx->package_qn,
                    prop_name);
            }
            kt_bind_property_to_scope(ctx, c);
            kt_resolve_calls_in_node(ctx, c);
            ctx->enclosing_func_qn = prev;
        } else if (strcmp(kind, "secondary_constructor") == 0) {
            const char *prev_func = ctx->enclosing_func_qn;
            ctx->enclosing_func_qn = kt_join_dot(
                ctx->arena, enclosing_class_qn ? enclosing_class_qn : ctx->package_qn, "<init>");
            ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
            kt_bind_function_params(ctx, c);
            TSNode body = kt_child_kind(c, "block");
            if (!ts_node_is_null(body)) {
                kt_process_block_stmts(ctx, body);
            }
            ctx->current_scope = cbm_scope_pop(ctx->current_scope);
            ctx->enclosing_func_qn = prev_func;
        } else if (strcmp(kind, "anonymous_initializer") == 0) {
            const char *prev_func = ctx->enclosing_func_qn;
            ctx->enclosing_func_qn = kt_join_dot(
                ctx->arena, enclosing_class_qn ? enclosing_class_qn : ctx->package_qn, "<init>");
            kt_resolve_calls_in_node(ctx, c);
            ctx->enclosing_func_qn = prev_func;
        }
    }
}

/* Debug AST dumper — only active when CBM_LSP_KOTLIN_AST=1 in env. */
static void kt_debug_dump_ast(TSNode node, const char *src, int depth) {
    if (depth > 8) {
        return;
    }
    const char *kind = ts_node_type(node);
    uint32_t sb = ts_node_start_byte(node);
    uint32_t eb = ts_node_end_byte(node);
    int len = (int)(eb - sb);
    if (len > 40) {
        len = 40;
    }
    fprintf(stderr, "%*s[%s] %.*s%s\n", depth * 2, "", kind, len, src + sb,
            (int)(eb - sb) > 40 ? "…" : "");
    uint32_t nc = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        kt_debug_dump_ast(ts_node_named_child(node, i), src, depth + 1);
    }
}

/* The tables kotlin_lsp_process_file creates as it walks: the member walk's
 * memos, the short-name answers (unique_memo) and the file's class and
 * companion tables (kt_own_graph_record). Each is freed and set to NULL, so a
 * later release of the same field frees nothing. */
static void kt_walk_tables_free(KotlinLSPContext *ctx) {
    cbm_jvm_member_walk_done(&ctx->member_walk); /* NULL-safe; sets both memos to NULL */
    ctx->member_walk_ready = false;
    cbm_ht_free((CBMHashTable *)ctx->unique_memo); /* NULL-safe */
    ctx->unique_memo = NULL;
    cbm_ht_free((CBMHashTable *)ctx->own_classes); /* NULL-safe */
    ctx->own_classes = NULL;
    cbm_ht_free((CBMHashTable *)ctx->own_companions); /* NULL-safe */
    ctx->own_companions = NULL;
}

void kotlin_lsp_process_file(KotlinLSPContext *ctx, TSNode root) {
    if (ts_node_is_null(root)) {
        return;
    }
    if (getenv("CBM_LSP_KOTLIN_AST")) {
        fprintf(stderr, "=== AST for %s ===\n", ctx->rel_path ? ctx->rel_path : "<unknown>");
        kt_debug_dump_ast(root, ctx->source, 0);
        fprintf(stderr, "=== END AST ===\n");
    }

    /* 1. Package + imports */
    uint32_t nc = ts_node_named_child_count(root);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(root, i);
        const char *kind = ts_node_type(c);
        if (strcmp(kind, "package_header") == 0) {
            const char *pkg = kt_parse_package_header(ctx, c);
            if (pkg && *pkg) {
                ctx->package_qn = pkg;
            }
        } else if (strcmp(kind, "import_list") == 0) {
            /* Newer tree-sitter-kotlin wraps imports in an import_list node. */
            uint32_t inc = ts_node_named_child_count(c);
            for (uint32_t j = 0; j < inc; j++) {
                kt_parse_import_directive(ctx, ts_node_named_child(c, j));
            }
        } else if (strcmp(kind, "import") == 0 || strcmp(kind, "import_directive") == 0 ||
                   strcmp(kind, "import_header") == 0) {
            kt_parse_import_directive(ctx, c);
        }
    }

    /* 2. Collect top-level definitions for intra-file resolution. */
    kt_collect_top_level_decls(ctx, root);
    /* The member-type names among the file's own declarations, as Java's
     * per-file registrar marks its batch: the JVM member walk skips a name no
     * type declares as a member. */
    if (ctx->registry) {
        CBMTypeRegistry *own = (CBMTypeRegistry *)ctx->registry;
        cbm_jvm_mark_member_names(own, ctx->arena, 0, own->fallback == NULL);
    }
    /* Cross-file: index the own-file overlay now that its declarations are
     * in; later additions stay visible through the post-finalize tail. */
    if (ctx->overlay_index_arena && ctx->registry) {
        cbm_registry_finalize_into((CBMTypeRegistry *)ctx->registry, ctx->overlay_index_arena);
    }

    /* The file's declarations are in: the member walk may memoise (its
     * memos are freed at the end of this call). */
    ctx->member_walk_ready = true;

    /* 3. Walk for call resolution. */
    kt_walk_top_level_for_resolution(ctx, root, NULL);

    /* 4. What this call built as it went, which only the walk reads. */
    kt_walk_tables_free(ctx);
}

static const CBMType *kt_try_smart_cast(KotlinLSPContext *ctx, TSNode call_or_nav) {
    /* Currently a stub — smart-cast is applied during if/when traversal. */
    (void)ctx;
    (void)call_or_nav;
    return NULL;
}

/* ── public entry point used by cbm.c dispatcher ──────────────────── */

/* Tree-sitter handle for re-parsing repaired sources. */
extern const TSLanguage *tree_sitter_kotlin(void);

/* Detect bodyless interface methods (`fun foo()` without `: ReturnType`
 * and without `{ … }`) inside `interface X { … }` bodies — the vendored
 * tree-sitter-kotlin grammar produces an `ERROR` node for these and
 * loses the rest of the file. We patch the source by inserting `: Unit`
 * right after the closing paren of each affected method, then re-parse
 * with tree-sitter.
 *
 * Heuristic and intentionally permissive: walk the source byte-by-byte,
 * track whether we're inside an `interface ... { ... }` block (depth
 * counter on '{' / '}') and, while inside, look for `fun ` followed by
 * an identifier, optional whitespace, '(', balanced parens, then check
 * what follows — if it's whitespace + (',' | ';' | '\n' | '}' ) without
 * an intervening ':' or '=' or '{', insert `: Unit`.
 *
 * Returns NULL when no patches were applied (caller keeps original
 * source). Otherwise the returned arena-allocated buffer is a complete
 * patched source. */
static char *kt_repair_bodyless_interface_methods(CBMArena *arena, const char *src, int src_len,
                                                  int *out_len) {
    if (!src || src_len <= 0) {
        return NULL;
    }
    /* Cheap early-out: skip when neither `interface` nor a function-type
     * with a receiver (`X.() ->`) appears anywhere — those are the two
     * grammar pain points this pass repairs. */
    if (!strstr(src, "interface") && !strstr(src, ".() ->") && !strstr(src, ".()->")) {
        return NULL;
    }

    /* Two-pass: first scan to find insertion points, then build.
     * Each fix has an offset (insert BEFORE this src index) and an
     * insertion string. The insertion strings are static const so they
     * don't need to be arena-copied. */
    enum {
        MAX_FIXES = 64,
    };
    typedef struct {
        int offset;
        const char *text;
        int text_len;
    } kt_fix_t;
    kt_fix_t fixes[MAX_FIXES];
    int fix_count = 0;
    static const char insert_unit[] = ": Unit";
    static const int insert_unit_len = (int)(sizeof(insert_unit) - 1);
    static const char insert_parens[] = "()";
    static const int insert_parens_len = (int)(sizeof(insert_parens) - 1);

    const char *p = src;
    const char *end = src + src_len;
    int iface_depth = 0;    /* nesting of `interface ... { ... }` blocks */
    int brace_depth = 0;    /* total braces (so we can subtract on '}') */
    int iface_brace_at[16]; /* brace_depth at which each interface opened */
    int iface_stack_n = 0;

    while (p < end) {
        char c = *p;
        /* Skip line comments */
        if (c == '/' && p + 1 < end && p[1] == '/') {
            while (p < end && *p != '\n') {
                p++;
            }
            continue;
        }
        /* Skip block comments */
        if (c == '/' && p + 1 < end && p[1] == '*') {
            p += 2;
            while (p + 1 < end && !(*p == '*' && p[1] == '/')) {
                p++;
            }
            if (p + 1 < end) {
                p += 2;
            } else {
                p = end;
            }
            continue;
        }
        /* Skip string literals */
        if (c == '"') {
            p++;
            while (p < end && *p != '"') {
                if (*p == '\\' && p + 1 < end) {
                    p += 2;
                } else {
                    p++;
                }
            }
            if (p < end) {
                p++;
            }
            continue;
        }

        /* Detect `interface ` keyword at word boundary */
        if (c == 'i' && p + 9 < end && strncmp(p, "interface", 9) == 0 &&
            (p == src || !isalnum((unsigned char)p[-1])) &&
            (isspace((unsigned char)p[9]) || p[9] == '\n')) {
            /* Skip ahead to opening brace of interface body */
            const char *q = p + 9;
            while (q < end && *q != '{' && *q != ';' && *q != '\n') {
                q++;
            }
            if (q < end && *q == '{') {
                if (iface_stack_n < 16) {
                    iface_brace_at[iface_stack_n++] = brace_depth;
                }
                iface_depth++;
                brace_depth++;
                p = q + 1;
                continue;
            }
            p = q;
            continue;
        }

        if (c == '{') {
            brace_depth++;
            p++;
            continue;
        }
        if (c == '}') {
            brace_depth--;
            if (iface_stack_n > 0 && iface_brace_at[iface_stack_n - 1] == brace_depth) {
                iface_stack_n--;
                iface_depth--;
            }
            p++;
            continue;
        }

        /* Inside an interface body, detect `fun NAME(...)` followed by
         * end-of-statement without a return type or body. */
        if (iface_depth > 0 && c == 'f' && p + 3 < end && strncmp(p, "fun", 3) == 0 &&
            (p == src || !isalnum((unsigned char)p[-1])) &&
            (isspace((unsigned char)p[3]) || p[3] == '\n')) {
            const char *q = p + 3;
            while (q < end && (isspace((unsigned char)*q) || *q == '\n')) {
                q++;
            }
            /* Identifier */
            while (q < end && (isalnum((unsigned char)*q) || *q == '_' || *q == '`')) {
                q++;
            }
            /* Optional generic type parameters */
            if (q < end && *q == '<') {
                int g = 1;
                q++;
                while (q < end && g > 0) {
                    if (*q == '<') {
                        g++;
                    } else if (*q == '>') {
                        g--;
                    }
                    q++;
                }
            }
            /* Optional whitespace, then '(' */
            while (q < end && (isspace((unsigned char)*q) || *q == '\n')) {
                q++;
            }
            if (q >= end || *q != '(') {
                p++;
                continue;
            }
            int paren = 1;
            q++;
            while (q < end && paren > 0) {
                if (*q == '(') {
                    paren++;
                } else if (*q == ')') {
                    paren--;
                }
                q++;
            }
            /* q is now positioned just past the ')'. */
            int paren_close = (int)(q - src) - 1;
            /* Skip whitespace */
            const char *r = q;
            while (r < end && (*r == ' ' || *r == '\t')) {
                r++;
            }
            /* Check what follows */
            if (r < end && (*r == ':' || *r == '=' || *r == '{')) {
                /* Has return type, body, or expression — fine. */
                p = r;
                continue;
            }
            /* Bodyless / no return type — insert `: Unit` after the ')'. */
            if (fix_count < MAX_FIXES) {
                fixes[fix_count].offset = paren_close + 1;
                fixes[fix_count].text = insert_unit;
                fixes[fix_count].text_len = insert_unit_len;
                fix_count++;
            }
            p = r;
            continue;
        }
        p++;
    }

    /* Second pass: strip the receiver-with-dot from `<Type>.() -> X`
     * function-type patterns. The vendored grammar can't parse the
     * receiver-style function type at file scope, so removing the
     * `<Type>.` prefix preserves parseability while losing only the
     * receiver-binding hint (which we recover separately via
     * decorator_qns at registration time). */
    typedef struct {
        int start; /* inclusive */
        int end;   /* exclusive */
    } cut_range_t;
    enum { MAX_CUTS = 64 };
    cut_range_t cuts[MAX_CUTS];
    int cut_count = 0;
    {
        const char *p2 = src;
        const char *end2 = src + src_len;
        while (p2 < end2 - 4) {
            /* Skip strings/comments to keep things simple */
            if (*p2 == '"') {
                p2++;
                while (p2 < end2 && *p2 != '"') {
                    if (*p2 == '\\' && p2 + 1 < end2) {
                        p2 += 2;
                    } else {
                        p2++;
                    }
                }
                if (p2 < end2) {
                    p2++;
                }
                continue;
            }
            if (*p2 == '/' && p2 + 1 < end2 && p2[1] == '/') {
                while (p2 < end2 && *p2 != '\n') {
                    p2++;
                }
                continue;
            }
            if (*p2 == '/' && p2 + 1 < end2 && p2[1] == '*') {
                p2 += 2;
                while (p2 + 1 < end2 && !(*p2 == '*' && p2[1] == '/')) {
                    p2++;
                }
                p2 += (p2 + 1 < end2 ? 2 : 1);
                continue;
            }
            /* Look for `.()` */
            if (*p2 == '.' && p2 + 2 < end2 && p2[1] == '(' && p2[2] == ')') {
                /* Walk backwards to find the identifier preceding '.' */
                const char *q = p2 - 1;
                while (q > src && (*q == ' ' || *q == '\t')) {
                    q--;
                }
                /* q now points at the last char of the identifier (or
                 * a non-identifier character). */
                const char *id_end = q + 1;
                while (q >= src && (isalnum((unsigned char)*q) || *q == '_' || *q == '`')) {
                    q--;
                }
                const char *id_start = q + 1;
                if (id_start >= id_end) {
                    p2++;
                    continue;
                }
                /* Look ahead past `.()` for ` -> ` or `->` to confirm
                 * this is a function-type receiver and not a method
                 * reference. */
                const char *r = p2 + 3;
                while (r < end2 && (*r == ' ' || *r == '\t')) {
                    r++;
                }
                if (r + 1 >= end2 || r[0] != '-' || r[1] != '>') {
                    p2++;
                    continue;
                }
                /* Cut range: from id_start to (p2+1), removing the
                 * "<Name>." prefix and leaving "()". */
                if (cut_count < MAX_CUTS) {
                    cuts[cut_count].start = (int)(id_start - src);
                    cuts[cut_count].end = (int)(p2 + 1 - src);
                    cut_count++;
                }
                p2 += 3;
                continue;
            }
            p2++;
        }
    }

    /* Third pass: add `()` after `: <Type>` in class delegation when
     * the next token is `{` (interface inheritance). The vendored
     * tree-sitter-kotlin grammar treats `class X : Y { ... }` as a
     * parse error and produces an ERROR node swallowing the rest of
     * the file; rewriting to `class X : Y() { ... }` keeps the parse
     * intact (even though, for interface inheritance, parens are
     * non-idiomatic Kotlin). We only insert when no parens already
     * follow the type. */
    {
        const char *p3 = src;
        const char *end3 = src + src_len;
        while (p3 < end3) {
            if (*p3 == '"') {
                p3++;
                while (p3 < end3 && *p3 != '"') {
                    if (*p3 == '\\' && p3 + 1 < end3) {
                        p3 += 2;
                    } else {
                        p3++;
                    }
                }
                if (p3 < end3) {
                    p3++;
                }
                continue;
            }
            if (*p3 == '/' && p3 + 1 < end3 && p3[1] == '/') {
                while (p3 < end3 && *p3 != '\n') {
                    p3++;
                }
                continue;
            }
            if (*p3 == '/' && p3 + 1 < end3 && p3[1] == '*') {
                p3 += 2;
                while (p3 + 1 < end3 && !(*p3 == '*' && p3[1] == '/')) {
                    p3++;
                }
                p3 += (p3 + 1 < end3 ? 2 : 1);
                continue;
            }
            if (*p3 == ':' && p3 + 1 < end3 && (p3[1] == ' ' || p3[1] == '\t' || p3[1] == '\n')) {
                /* Walk back: ensure preceded by `class IDENT[(params)]?`. */
                /* Walk forward: skip ws, read identifier (possibly dotted),
                 * skip generics, then check for parens or `{`. */
                const char *q = p3 + 1;
                while (q < end3 && (*q == ' ' || *q == '\t' || *q == '\n')) {
                    q++;
                }
                /* dotted identifier */
                while (q < end3 && (isalnum((unsigned char)*q) || *q == '_' || *q == '.')) {
                    q++;
                }
                /* generics? */
                if (q < end3 && *q == '<') {
                    int g = 1;
                    q++;
                    while (q < end3 && g > 0) {
                        if (*q == '<') {
                            g++;
                        } else if (*q == '>') {
                            g--;
                        }
                        q++;
                    }
                }
                /* Skip ws */
                while (q < end3 && (*q == ' ' || *q == '\t' || *q == '\n')) {
                    q++;
                }
                if (q >= end3) {
                    p3++;
                    continue;
                }
                if (*q == '(') {
                    /* Already has parens. */
                    p3 = q;
                    continue;
                }
                if (*q != '{') {
                    p3++;
                    continue;
                }
                /* Walk back to verify this is class inheritance: look for
                 * "class " keyword on the same logical line before `:`. */
                const char *back = p3 - 1;
                while (back > src && *back != '\n' && back > p3 - 200) {
                    back--;
                }
                if (back <= src || back < p3 - 200) {
                    p3++;
                    continue;
                }
                if (!strstr(back, "class ") && !strstr(back, "object ")) {
                    p3++;
                    continue;
                }
                /* Insert `()` right before `{` (which is at position q). */
                if (fix_count < MAX_FIXES) {
                    fixes[fix_count].offset = (int)(q - src);
                    fixes[fix_count].text = insert_parens;
                    fixes[fix_count].text_len = insert_parens_len;
                    fix_count++;
                }
                p3 = q;
                continue;
            }
            p3++;
        }
    }

    if (fix_count == 0 && cut_count == 0) {
        return NULL;
    }

    /* Sort cuts by start offset (small N — bubble sort is fine). */
    for (int i = 0; i < cut_count - 1; i++) {
        for (int j = i + 1; j < cut_count; j++) {
            if (cuts[j].start < cuts[i].start) {
                cut_range_t tmp = cuts[i];
                cuts[i] = cuts[j];
                cuts[j] = tmp;
            }
        }
    }

    /* Sort fixes by offset (different passes may interleave). */
    for (int i = 0; i < fix_count - 1; i++) {
        for (int j = i + 1; j < fix_count; j++) {
            if (fixes[j].offset < fixes[i].offset) {
                kt_fix_t tmp = fixes[i];
                fixes[i] = fixes[j];
                fixes[j] = tmp;
            }
        }
    }

    /* Build patched source. Cuts remove a [start, end) range. */
    int new_len = src_len;
    for (int i = 0; i < fix_count; i++) {
        new_len += fixes[i].text_len;
    }
    for (int i = 0; i < cut_count; i++) {
        new_len -= (cuts[i].end - cuts[i].start);
    }
    char *out = (char *)cbm_arena_alloc(arena, (size_t)new_len + 1);
    if (!out) {
        return NULL;
    }
    int oi = 0;
    int next_fix = 0;
    int next_cut = 0;
    for (int i = 0; i <= src_len; i++) {
        while (next_fix < fix_count && fixes[next_fix].offset == i) {
            memcpy(out + oi, fixes[next_fix].text, (size_t)fixes[next_fix].text_len);
            oi += fixes[next_fix].text_len;
            next_fix++;
        }
        /* Skip range [start, end) when cutting */
        if (next_cut < cut_count && cuts[next_cut].start == i) {
            i = cuts[next_cut].end - 1; /* loop's i++ moves past `end-1` */
            next_cut++;
            continue;
        }
        if (i < src_len) {
            out[oi++] = src[i];
        }
    }
    out[oi] = '\0';
    if (out_len) {
        *out_len = oi;
    }
    return out;
}

void cbm_run_kotlin_lsp(CBMArena *arena, CBMFileResult *result, const char *source, int source_len,
                        TSNode root) {
    if (!arena || !result || !source || ts_node_is_null(root)) {
        return;
    }

    /* Repair pass: if the source uses interface declarations with
     * bodyless `fun X()` methods or function-types with receivers
     * (`Foo.() -> X`), our vendored tree-sitter grammar produces
     * ERROR nodes and loses parts of the file. Patch the source and
     * re-parse. */
    int patched_len = 0;
    char *patched_src =
        kt_repair_bodyless_interface_methods(arena, source, source_len, &patched_len);
    TSTree *patched_tree = NULL;
    TSNode use_root = root;
    const char *use_source = source;
    int use_source_len = source_len;
    bool debug = (getenv("CBM_LSP_DEBUG") != NULL);
    if (debug && patched_src) {
        fprintf(stderr, "[kotlin_lsp] preprocessed %d → %d bytes\n", source_len, patched_len);
        fprintf(stderr, "[kotlin_lsp] patched source:\n%s\n[end patched]\n", patched_src);
    } else if (debug) {
        fprintf(stderr, "[kotlin_lsp] no preprocessing applied (no interface or .() patterns)\n");
    }
    if (patched_src) {
        TSParser *parser = ts_parser_new();
        if (parser) {
            const TSLanguage *lang = tree_sitter_kotlin();
            if (debug) {
                fprintf(stderr, "[kotlin_lsp] tree_sitter_kotlin lang=%p\n", (void *)lang);
            }
            ts_parser_set_language(parser, lang);
            patched_tree = ts_parser_parse_string(parser, NULL, patched_src, (uint32_t)patched_len);
            ts_parser_delete(parser);
            if (debug) {
                fprintf(stderr, "[kotlin_lsp] re-parse result tree=%p\n", (void *)patched_tree);
            }
            if (patched_tree) {
                use_root = ts_tree_root_node(patched_tree);
                use_source = patched_src;
                use_source_len = patched_len;
            }
        }
    }

    /* Build per-file registry. Indexed once the file's declarations are in, as the
     * cross-file pass does: a scan finds the first registration, so the index
     * answers with that one too. */
    CBMTypeRegistry registry;
    cbm_registry_init(&registry, arena);
    registry.index_first_registered = true;

    /* Curated stdlib */
    cbm_kotlin_stdlib_register(&registry, arena);

    /* Compute project name + package_qn from result->module_qn (which is
     * "<project>.<rel.path.parts>"). The Kotlin convention places the
     * file class as "<project>.<package>" — or "<project>.<rel-path>" for
     * the module_qn. We honour module_qn as-is and strip the trailing
     * filename to derive the package_qn at the FS-path level — but for
     * cross-file resolution we additionally need the dotted package
     * declared in the source. The kotlin_lsp_process_file pass updates
     * package_qn from the actual `package_header` node when present.
     */
    const char *project_name = "";
    const char *module_qn = result->module_qn ? result->module_qn : "";
    const char *first_dot = strchr(module_qn, '.');
    if (first_dot) {
        size_t pl = (size_t)(first_dot - module_qn);
        char *pn = (char *)cbm_arena_alloc(arena, pl + 1);
        if (pn) {
            memcpy(pn, module_qn, pl);
            pn[pl] = '\0';
            project_name = pn;
        }
    } else {
        project_name = module_qn;
    }

    /* Initial package_qn is the FS-path module_qn ("<project>.<rel.path>"),
     * matching the textual extractor's QN prefix so the LSP's caller_qn equals
     * the call site's enclosing_func_qn (the join keys on an exact caller_qn
     * match). A source `package_header`, when present, overrides this in
     * kotlin_lsp_process_file for cross-file import resolution. */
    KotlinLSPContext ctx;
    kotlin_lsp_init(&ctx, arena, use_source, use_source_len, &registry, module_qn, module_qn,
                    project_name, /*rel_path=*/NULL, &result->resolved_calls);
    ctx.synthetic_calls = &result->calls;
    /* The registry's lookups run while it fills and after: its types are found by
     * name as they come (tail_arena), and all of it once it is indexed. */
    CBMArena index_arena;
    cbm_arena_init_lazy(&index_arena, KT_INDEX_ARENA_BLOCK);
    ctx.overlay_index_arena = &index_arena;
    registry.tail_arena = &index_arena;
    /* This file's definitions (kt_own_graph_qn, kt_companion_member_withheld). */
    kt_own_defs_index(&ctx, result, true);

    kotlin_lsp_process_file(&ctx, use_root);
    kt_own_defs_free(&ctx);
    cbm_arena_destroy(&index_arena);

    /* Inject kotlin.Any universal-method nodes (toString/equals/hashCode) so the
     * lsp_kt_any fallback emitted above has a target node to form a CALLS edge. */
    kt_builtins_inject_defs(result, arena);

    if (patched_tree) {
        ts_tree_delete(patched_tree);
    }
}

/* ── Cross-file LSP ───────────────────────────────────────────────── */

/* Register one cross-file definition into the registry under its graph QN so
 * a call site in another file resolves to the right node. Types and functions
 * keep their full project-qualified QN; functions carry receiver_type so the
 * sole-definer fallback can tell a top-level fun from a method. */
static const char *kt_cross_builtin_return_qn(const char *name) {
    if (!name) {
        return NULL;
    }
    if (strcmp(name, "String") == 0) {
        return "kotlin.String";
    }
    if (strcmp(name, "Int") == 0 || strcmp(name, "Integer") == 0) {
        return "kotlin.Int";
    }
    if (strcmp(name, "Long") == 0) {
        return "kotlin.Long";
    }
    if (strcmp(name, "Float") == 0) {
        return "kotlin.Float";
    }
    if (strcmp(name, "Double") == 0) {
        return "kotlin.Double";
    }
    if (strcmp(name, "Boolean") == 0 || strcmp(name, "Bool") == 0) {
        return "kotlin.Boolean";
    }
    if (strcmp(name, "Char") == 0 || strcmp(name, "Character") == 0) {
        return "kotlin.Char";
    }
    if (strcmp(name, "Byte") == 0) {
        return "kotlin.Byte";
    }
    if (strcmp(name, "Short") == 0) {
        return "kotlin.Short";
    }
    if (strcmp(name, "Unit") == 0 || strcmp(name, "Void") == 0 || strcmp(name, "void") == 0) {
        return "kotlin.Unit";
    }
    if (strcmp(name, "Any") == 0 || strcmp(name, "Object") == 0) {
        return "kotlin.Any";
    }
    return NULL;
}

typedef struct {
    const CBMLSPDef *def;
    const cbm_type_scope_index_t *ix; /* the def's identities (type_scope.c), or NULL */
} KotlinSignatureParseContext;

/* The declared-type step's identity of a type text (`Foo`, `Foo?`,
 * `Foo<Bar>`, `a.Outer.Inner`): the QN the defining file's scope gives the
 * text's type name, or NULL when the def has none for it (then the registrar
 * qualifies as before). */
static const char *kt_identity_of(CBMArena *arena, const cbm_type_scope_index_t *ix,
                                  const char *text) {
    (void)arena; /* the index owns the QN it returns */
    if (!ix || !text) {
        return NULL;
    }
    while (*text && isspace((unsigned char)*text)) {
        text++;
    }
    size_t n = 0;
    while (text[n] && text[n] != '<' && text[n] != '?' && text[n] != '(' &&
           !isspace((unsigned char)text[n])) {
        n++;
    }
    return n ? cbm_type_scope_find(ix, text, n) : NULL;
}

static const CBMType *kt_signature_parse_type(CBMArena *arena, const char *text, void *parser_ctx) {
    const KotlinSignatureParseContext *ctx = (const KotlinSignatureParseContext *)parser_ctx;
    const CBMLSPDef *def = ctx ? ctx->def : NULL;
    if (!text || !text[0])
        return cbm_type_unknown();
    const char *identity = kt_identity_of(arena, ctx ? ctx->ix : NULL, text);
    if (identity) {
        return cbm_type_named(arena, identity);
    }

    char *clean = cbm_arena_strdup(arena, text);
    if (!clean)
        return cbm_type_unknown();
    while (*clean && isspace((unsigned char)*clean))
        clean++;
    char *end = clean + strlen(clean);
    while (end > clean && isspace((unsigned char)end[-1]))
        *--end = '\0';
    while (end > clean && end[-1] == '?')
        *--end = '\0';
    char *generic = strchr(clean, '<');
    if (generic)
        *generic = '\0';
    if (!clean[0])
        return cbm_type_unknown();

    (void)def;
    const char *qualified = kt_cross_builtin_return_qn(clean);
    if (!qualified) {
        if (!strchr(clean, '.')) {
            /* A bare name the declaring file's scope gave no identity is no
             * proven project type (a type parameter, a library or default
             * import type, or a name the step could not decide): no type, not
             * the `<package>.<Name>` guess the identities replace. */
            return cbm_type_unknown();
        }
        qualified = clean;
    }
    return cbm_type_named(arena, qualified);
}

static const CBMType *kt_cross_return_type(CBMArena *arena, const CBMLSPDef *d,
                                           const cbm_type_scope_index_t *ix) {
    if (!arena || !d || !d->return_types || !d->return_types[0]) {
        return NULL;
    }
    const char *text = d->return_types;
    const char *bar = strchr(text, '|');
    const char *first = bar ? cbm_arena_strndup(arena, text, (size_t)(bar - text)) : text;
    if (!first || !first[0]) {
        return NULL;
    }
    const char *identity = kt_identity_of(arena, ix, first);
    if (identity) {
        return cbm_type_named(arena, identity);
    }
    if (!strchr(first, '.')) {
        /* A builtin, or no type: a bare name without an identity is no proven
         * project type (see kt_signature_parse_type). */
        const char *builtin = kt_cross_builtin_return_qn(first);
        return builtin ? cbm_type_named(arena, builtin) : NULL;
    }
    return cbm_type_named(arena, first);
}

static const CBMType *kt_cross_func_sig_with_return(CBMArena *arena, const CBMLSPDef *d) {
    const cbm_type_scope_index_t *ix = cbm_type_scope_index(arena, d->type_scope);
    const CBMType *ret = kt_cross_return_type(arena, d, ix);
    KotlinSignatureParseContext parse_ctx = {.def = d, .ix = ix};
    const CBMType **param_types = cbm_type_materialize_signature_params(
        arena, d->signature_param_types, d->signature_param_count, kt_signature_parse_type,
        &parse_ctx);
    const CBMType **rets = NULL;
    if (ret && !cbm_type_is_unknown(ret)) {
        rets = (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(*rets));
        if (!rets)
            return NULL;
        rets[0] = ret;
        rets[1] = NULL;
    }
    return cbm_type_func(arena, NULL, param_types, rets);
}

static void kt_register_cross_def(CBMTypeRegistry *reg, CBMArena *arena, const CBMLSPDef *d,
                                  const CBMHashTable *field_map) {
    if (!d->qualified_name || !d->short_name || !d->label) {
        return;
    }
    if (strcmp(d->label, "Class") == 0 || strcmp(d->label, "Interface") == 0 ||
        strcmp(d->label, "Enum") == 0 || strcmp(d->label, "Type") == 0) {
        CBMRegisteredType rt;
        memset(&rt, 0, sizeof(rt));
        rt.qualified_name = d->qualified_name;
        rt.short_name = d->short_name;
        rt.origin_module = d->def_module_qn;
        rt.is_interface = (strcmp(d->label, "Interface") == 0) || d->is_interface;
        if (d->members_unread) {
            rt.member_flags |= CBM_MEMBERS_TYPES_UNREAD;
        }
        if (field_map) {
            const KtCrossFieldList *fl =
                (const KtCrossFieldList *)cbm_ht_get((CBMHashTable *)field_map,
                                                     d->qualified_name);
            if (fl && fl->count > 0) {
                rt.field_names = fl->names;
                rt.field_types = fl->types;
            }
        }
        if (d->embedded_types && d->embedded_types[0]) {
            int n = 1;
            for (const char *p = d->embedded_types; *p; p++) {
                if (*p == '|') {
                    n++;
                }
            }
            const char **emb =
                (const char **)cbm_arena_alloc(arena, (size_t)(n + 1) * sizeof(*emb));
            /* A supertype the defining file's scope names is its identity;
             * any other keeps its raw spelling, as before. */
            const cbm_type_scope_index_t *ix = cbm_type_scope_index(arena, d->type_scope);
            int idx = 0;
            const char *start = d->embedded_types;
            while (*start) {
                const char *end = start;
                while (*end && *end != '|') {
                    end++;
                }
                if (end > start) {
                    const char *raw = cbm_arena_strndup(arena, start, (size_t)(end - start));
                    const char *identity = kt_identity_of(arena, ix, raw);
                    emb[idx++] = identity ? identity : raw;
                }
                if (!*end) {
                    break;
                }
                start = end + 1;
            }
            emb[idx] = NULL;
            rt.embedded_types = emb;
        }
        cbm_registry_add_type(reg, rt);
        /* A nested type's owner (receiver_type): the member-type index the
         * JVM member walk reads. A type is never a method of its owner. */
        cbm_jvm_register_member_links(arena, reg, d);
    } else if (strcmp(d->label, "Method") == 0 || strcmp(d->label, "Function") == 0 ||
               strcmp(d->label, "Constructor") == 0) {
        CBMRegisteredFunc rf;
        memset(&rf, 0, sizeof(rf));
        rf.qualified_name = d->qualified_name;
        rf.short_name = d->short_name;
        rf.min_params = -1;
        if (d->lang == CBM_LANG_KOTLIN) {
            /* The stored marks: defaults and a vararg (a Java declaration's
             * varargs are not marked; it keeps min_params unknown). */
            kt_apply_param_marks(&rf, d->signature_param_marks, d->signature_param_count);
            if (d->is_override) {
                rf.flags |= CBM_FUNC_FLAG_OVERRIDE;
            }
        }
        /* receiver_type distinguishes a top-level fun (NULL) from a method
         * (set) — the sole-definer fallback only matches top-level funs. */
        rf.receiver_type = d->receiver_type;
        rf.signature = kt_cross_func_sig_with_return(arena, d);
        rf.origin_module = d->def_module_qn;
        cbm_registry_add_func(reg, rf);
    }
}

void cbm_kotlin_register_lsp_defs(CBMArena *arena, CBMTypeRegistry *reg, const CBMLSPDef *defs,
                                  int def_count, CBMHashTable **out_field_map) {
    /* Pass 1: bucket property (Variable) defs by receiver type, so a class
     * registers WITH its fields. Cross registration previously dropped
     * properties entirely (pxc_map_label filtered the label), which left
     * kotlin_lookup_property_type blind across files -- so `holder::handler`
     * could not be claimed by the receiver-typed resolution and fell to the
     * name-only fallback (maintainer decision, option B). Hash-bucketed: the
     * per-type field scan over all defs would be the registry-tail-scan
     * quadratic pattern. */
    CBMHashTable *field_map = cbm_ht_create(64);
    if (field_map) {
        for (int i = 0; i < def_count; i++) {
            const CBMLSPDef *d = &defs[i];
            if (!d->qualified_name || !d->short_name || !d->label ||
                strcmp(d->label, "Variable") != 0 || !d->receiver_type || !d->receiver_type[0]) {
                continue;
            }
            KtCrossFieldList *fl = (KtCrossFieldList *)cbm_ht_get(field_map, d->receiver_type);
            if (!fl) {
                fl = (KtCrossFieldList *)cbm_arena_alloc(arena, sizeof(*fl));
                if (!fl) {
                    continue;
                }
                memset(fl, 0, sizeof(*fl));
                cbm_ht_set(field_map, d->receiver_type, fl);
            }
            if (fl->count + 1 >= fl->cap) {
                int new_cap = fl->cap ? fl->cap * 2 : 4;
                const char **nn =
                    (const char **)cbm_arena_alloc(arena, (size_t)new_cap * sizeof(*nn));
                const CBMType **nt =
                    (const CBMType **)cbm_arena_alloc(arena, (size_t)new_cap * sizeof(*nt));
                const char **nq =
                    (const char **)cbm_arena_alloc(arena, (size_t)new_cap * sizeof(*nq));
                const char **nm =
                    (const char **)cbm_arena_alloc(arena, (size_t)new_cap * sizeof(*nm));
                if (!nn || !nt || !nq || !nm) {
                    continue;
                }
                if (fl->count > 0) {
                    memcpy(nn, fl->names, (size_t)fl->count * sizeof(*nn));
                    memcpy(nt, fl->types, (size_t)fl->count * sizeof(*nt));
                    memcpy(nq, fl->qns, (size_t)fl->count * sizeof(*nq));
                    memcpy(nm, fl->modules, (size_t)fl->count * sizeof(*nm));
                }
                fl->names = nn;
                fl->types = nt;
                fl->qns = nq;
                fl->modules = nm;
                fl->cap = new_cap;
            }
            const CBMType *ft =
                kt_cross_return_type(arena, d, cbm_type_scope_index(arena, d->type_scope));
            fl->names[fl->count] = d->short_name;
            /* The declared type when the def carries one; a generic named type
             * otherwise, so the field's EXISTENCE is still visible to
             * kotlin_lookup_property_type's presence gate. */
            fl->types[fl->count] = ft ? ft : cbm_type_named(arena, "kotlin.Any");
            fl->qns[fl->count] = d->qualified_name;
            fl->modules[fl->count] = d->def_module_qn;
            fl->count++;
            fl->names[fl->count] = NULL;
            fl->types[fl->count] = NULL;
            fl->qns[fl->count] = NULL;
            fl->modules[fl->count] = NULL;
        }
    }
    for (int i = 0; i < def_count; i++) {
        kt_register_cross_def(reg, arena, &defs[i], field_map);
    }
    if (out_field_map) {
        /* Ownership transfers: the caller keeps the map alive for the resolve
         * walk (property references need each field's real def QN). */
        *out_field_map = field_map;
    } else {
        cbm_ht_free(field_map);
    }
}

void cbm_run_kotlin_lsp_cross(CBMArena *arena, const char *source, int source_len,
                              const char *module_qn, CBMLSPDef *defs, int def_count,
                              const char **import_names, const char **import_qns, int import_count,
                              TSTree *cached_tree, const struct CBMJavaProjectPackages *packages,
                              CBMResolvedCallArray *out, const CBMFileResult *own) {
    if (!arena || !source) {
        return;
    }

    CBMTypeRegistry reg;
    cbm_registry_init(&reg, arena);
    cbm_kotlin_stdlib_register(&reg, arena);

    /* Register project-wide defs (local + cross-file) under their graph QNs.
     * Keep the field map alive for the resolve walk: property references emit
     * against each field's REAL def QN. */
    CBMHashTable *cross_field_map = NULL;
    cbm_kotlin_register_lsp_defs(arena, &reg, defs, def_count, &cross_field_map);
    /* The member-type names (the JVM member walk skips any other name). */
    cbm_jvm_mark_member_names(&reg, arena, 0, true);

    /* Build the hash indexes: without this every registry lookup in the walk
     * is a LINEAR scan over the whole cross registry — O(lookups x defs) per
     * file (same class as the java_lsp/elasticsearch slowdown). Indexes live
     * in a per-call scratch arena (reg's arena is pipeline-lifetime). */
    CBMArena idx_arena;
    cbm_arena_init(&idx_arena);
    cbm_registry_finalize_into(&reg, &idx_arena);

    /* Parse the source if the pipeline didn't hand us a cached tree. */
    TSTree *tree = cached_tree;
    bool owns_tree = false;
    if (!tree) {
        TSParser *parser = ts_parser_new();
        if (!parser) {
            cbm_arena_destroy(&idx_arena);
            cbm_ht_free(cross_field_map);
            return;
        }
        ts_parser_set_language(parser, tree_sitter_kotlin());
        tree = cbm_parse_source(parser, source, (uint32_t)source_len, (TSParseOptions){0});
        ts_parser_delete(parser);
        owns_tree = true;
    }
    if (!tree) {
        cbm_arena_destroy(&idx_arena);
        cbm_ht_free(cross_field_map);
        return;
    }
    TSNode root = ts_tree_root_node(tree);

    /* project_name prefix (everything before the first dot of module_qn). */
    const char *project_name = "";
    const char *first_dot = module_qn ? strchr(module_qn, '.') : NULL;
    if (first_dot) {
        size_t pl = (size_t)(first_dot - module_qn);
        char *pn = (char *)cbm_arena_alloc(arena, pl + 1);
        if (pn) {
            memcpy(pn, module_qn, pl);
            pn[pl] = '\0';
            project_name = pn;
        }
    } else if (module_qn) {
        project_name = module_qn;
    }

    /* Own-file overlay (#1555). The cross registry above already holds this
     * file's classes, built from extraction defs whose properties carry no
     * type (primary-constructor vals none at all). The walk re-registers each
     * class from the AST with typed fields; registered into `reg` under the
     * same QN that entry was shadowed by the earlier one, so every
     * `repository.inserir()` on an injected property fell to the name guess.
     * In an overlay checked first, the AST entry wins. */
    CBMTypeRegistry overlay;
    cbm_registry_init(&overlay, arena);
    overlay.fallback = &reg;

    KotlinLSPContext ctx;
    /* Match the per-file pass: until a source package declaration overrides
     * it, the path-derived module is the callable-QN prefix. This preserves
     * exact caller identity for default-package functions across files. */
    kotlin_lsp_init(&ctx, arena, source, source_len, &overlay, module_qn ? module_qn : "",
                    module_qn ? module_qn : "", project_name, /*rel_path=*/NULL, out);
    ctx.overlay_index_arena = &idx_arena;
    overlay.tail_arena = &idx_arena;

    ctx.cross_run = true;
    ctx.project_packages = packages;

    /* Unique short type name -> registered QN, for receiver annotations that
     * name a type defined in another file without an import. Two types
     * sharing a short name map to "" so the lookup resolves nothing (fail
     * closed) rather than picking one arbitrarily. Built after the early
     * parse-failure returns so nothing leaks on those paths. */
    CBMHashTable *type_short = cbm_ht_create(64);
    if (type_short) {
        for (int i = 0; i < def_count; i++) {
            const CBMLSPDef *d = &defs[i];
            if (!d->qualified_name || !d->short_name || !d->label) {
                continue;
            }
            if (strcmp(d->label, "Class") != 0 && strcmp(d->label, "Interface") != 0 &&
                strcmp(d->label, "Enum") != 0 && strcmp(d->label, "Type") != 0) {
                continue;
            }
            const char *prev = (const char *)cbm_ht_get(type_short, d->short_name);
            if (!prev) {
                cbm_ht_set(type_short, d->short_name, (void *)d->qualified_name);
            } else if (strcmp(prev, d->qualified_name) != 0) {
                cbm_ht_set(type_short, d->short_name, (void *)"");
            }
        }
    }
    ctx.cross_type_short = type_short;
    ctx.cross_field_map = cross_field_map;

    /* Apply caller-supplied imports (resolved IMPORTS edges). */
    for (int i = 0; i < import_count; i++) {
        if (!import_names || !import_qns || !import_names[i] || !import_qns[i]) {
            continue;
        }
        kotlin_lsp_add_import(&ctx, import_names[i], import_qns[i], CBM_KT_USE_UNKNOWN);
    }
    kt_own_defs_index(&ctx, own, false); /* kt_companion_member_withheld */

    kotlin_lsp_process_file(&ctx, root);
    kt_own_defs_free(&ctx);
    cbm_arena_destroy(&idx_arena);
    cbm_ht_free(type_short);
    cbm_ht_free(cross_field_map);

    if (owns_tree) {
        ts_tree_delete(tree);
    }
}

/* ── The run's one Kotlin cross registry ── */

static int kt_cross_name_cmp(const void *a, const void *b) {
    const KtCrossName *x = (const KtCrossName *)a;
    const KtCrossName *y = (const KtCrossName *)b;
    return strcmp(x->name, y->name);
}

static int kt_cross_owner_cmp(const void *a, const void *b) {
    return strcmp(((const KtCrossOwnerFields *)a)->owner, ((const KtCrossOwnerFields *)b)->owner);
}

typedef struct {
    KtCrossOwnerFields *rows;
    int count;
    int cap;
} KtCrossOwnerCollect;

static void kt_collect_owner(const char *key, void *value, void *userdata) {
    KtCrossOwnerCollect *c = (KtCrossOwnerCollect *)userdata;
    if (c->count < c->cap && key && value) {
        c->rows[c->count].owner = key;
        c->rows[c->count].fields = (const KtCrossFieldList *)value;
        c->count++;
    }
}

static bool kt_is_type_label(const char *label) {
    return label && (strcmp(label, "Class") == 0 || strcmp(label, "Interface") == 0 ||
                     strcmp(label, "Enum") == 0 || strcmp(label, "Type") == 0);
}

static _Atomic uint64_t g_kt_mixed_owner_fields;

/* pass_lsp_cross.c: per-file registry work of a shared-registry walk. */
extern void cbm_pxc_count_perfile_defs(uint64_t defs);

uint64_t cbm_kotlin_cross_mixed_owner_fields(void) {
    return atomic_load_explicit(&g_kt_mixed_owner_fields, memory_order_relaxed);
}

CBMTypeRegistry *cbm_kotlin_build_cross_registry(CBMArena *arena, CBMLSPDef *defs, int def_count) {
    if (!arena) {
        return NULL;
    }
    /* A run without Kotlin definitions builds none (a Java project would pay
     * for registering every Java definition); a Kotlin file of such a run
     * takes the per-file path, which sees the same definitions. */
    bool any_kotlin = false;
    for (int i = 0; i < def_count && !any_kotlin; i++) {
        any_kotlin = defs[i].lang == CBM_LANG_KOTLIN;
    }
    if (!any_kotlin) {
        return NULL;
    }
    KtCrossShared *s = (KtCrossShared *)cbm_arena_alloc(arena, sizeof(*s));
    if (!s) {
        return NULL;
    }
    memset(s, 0, sizeof(*s));
    cbm_registry_init(&s->reg, arena);
    cbm_kotlin_stdlib_register(&s->reg, arena);

    /* The JVM definitions, in order: what a Kotlin file's per-file filter can
     * select from (pxc_def_lang_matches). */
    int jvm_count = 0;
    CBMLSPDef *jvm = NULL;
    if (def_count > 0) {
        /* Spelled as a realloc of NULL (the same as cbm_alloc) so the memory
         * core's test fault (cbm_mem_test_fail_next_realloc) can fail it. */
        size_t bytes = (size_t)def_count * sizeof(*jvm);
        jvm = (CBMLSPDef *)cbm_realloc(CBM_MEM_CLASS_RESOLVE, NULL, bytes);
        if (!jvm) {
            return NULL; /* not built: each Kotlin file takes the per-file run */
        }
    }
    for (int i = 0; jvm && i < def_count; i++) {
        if (defs[i].lang == CBM_LANG_KOTLIN || defs[i].lang == CBM_LANG_JAVA) {
            jvm[jvm_count++] = defs[i];
        }
    }
    CBMHashTable *field_map = NULL;
    cbm_kotlin_register_lsp_defs(arena, &s->reg, jvm, jvm_count, &field_map);
    /* The packages the JVM member walk's judge reads (as Java's registry). */
    cbm_jvm_register_packages(arena, &s->reg, jvm, jvm_count);

    /* Short type names, from the definitions (as cross_type_short was). */
    int nt = 0;
    for (int i = 0; i < jvm_count; i++) {
        nt += jvm[i].qualified_name && jvm[i].short_name && kt_is_type_label(jvm[i].label);
    }
    KtCrossName *types = nt > 0 ? (KtCrossName *)cbm_arena_alloc(arena, (size_t)nt * sizeof(*types))
                                : NULL;
    int ti = 0;
    for (int i = 0; types && i < jvm_count; i++) {
        const CBMLSPDef *d = &jvm[i];
        if (d->qualified_name && d->short_name && kt_is_type_label(d->label)) {
            types[ti++] = (KtCrossName){d->short_name, d->qualified_name, d->def_module_qn};
        }
    }
    if (nt > 0 && !types) {
        cbm_ht_free(field_map); /* NULL-safe */
        cbm_free(CBM_MEM_CLASS_RESOLVE, jvm);
        return NULL; /* not built, as above */
    }
    if (types) {
        qsort(types, (size_t)ti, sizeof(*types), kt_cross_name_cmp);
    }
    s->types = types;
    s->type_count = types ? ti : 0;
    kt_index_type_rows(arena, s, jvm, jvm_count);

    /* Top-level functions of the registry (the sole-definer candidates). */
    int nf = 0;
    for (int i = 0; i < s->reg.func_count; i++) {
        const CBMRegisteredFunc *f = &s->reg.funcs[i];
        nf += f->qualified_name && f->short_name && !f->receiver_type;
    }
    KtCrossName *funs =
        nf > 0 ? (KtCrossName *)cbm_arena_alloc(arena, (size_t)nf * sizeof(*funs)) : NULL;
    int fi = 0;
    for (int i = 0; funs && i < s->reg.func_count; i++) {
        const CBMRegisteredFunc *f = &s->reg.funcs[i];
        if (f->qualified_name && f->short_name && !f->receiver_type) {
            funs[fi++] = (KtCrossName){f->short_name, f->qualified_name, f->origin_module};
        }
    }
    if (nf > 0 && !funs) {
        cbm_ht_free(field_map); /* NULL-safe */
        cbm_free(CBM_MEM_CLASS_RESOLVE, jvm);
        return NULL; /* not built, as above */
    }
    if (funs) {
        qsort(funs, (size_t)fi, sizeof(*funs), kt_cross_name_cmp);
    }
    s->funs = funs;
    s->fun_count = funs ? fi : 0;

    /* Each owner's properties, by owner. A type entry carries its owner's
     * list whole; an owner whose properties come from more than one file
     * would show a file the others' too, which the counter reports. */
    if (field_map) {
        size_t owners = cbm_ht_count(field_map);
        KtCrossOwnerCollect c = {
            .rows = owners ? (KtCrossOwnerFields *)cbm_arena_alloc(
                                 arena, (size_t)owners * sizeof(KtCrossOwnerFields))
                           : NULL,
            .count = 0,
            .cap = (int)owners};
        if (c.rows) {
            cbm_ht_foreach(field_map, kt_collect_owner, &c);
            qsort(c.rows, (size_t)c.count, sizeof(*c.rows), kt_cross_owner_cmp);
            for (int i = 0; i < c.count; i++) {
                const KtCrossFieldList *fl = c.rows[i].fields;
                for (int k = 1; k < fl->count; k++) {
                    const char *a = fl->modules[0];
                    const char *b = fl->modules[k];
                    if ((a == NULL) != (b == NULL) || (a && strcmp(a, b) != 0)) {
                        atomic_fetch_add_explicit(&g_kt_mixed_owner_fields, 1,
                                                  memory_order_relaxed);
                        break;
                    }
                }
            }
            s->fields = c.rows;
            s->field_count = c.count;
        }
        cbm_ht_free(field_map);
    }
    cbm_free(CBM_MEM_CLASS_RESOLVE, jvm);

    cbm_jvm_mark_member_names(&s->reg, arena, 0, true); /* the stdlib's and the JVM defs' */
    cbm_registry_finalize_into(&s->reg, arena);
    s->reg.read_only = true;
    return &s->reg;
}

void cbm_run_kotlin_lsp_cross_with_registry(CBMArena *arena, const char *source, int source_len,
                                            const char *module_qn, const CBMTypeRegistry *reg,
                                            const CBMTypeRegistry *shared,
                                            const CBMRegistryVisibility *visibility,
                                            const char **import_names, const char **import_qns,
                                            int import_count, TSTree *cached_tree,
                                            const struct CBMJavaProjectPackages *packages,
                                            CBMResolvedCallArray *out, const CBMFileResult *own) {
    if (!arena || !source || !reg || !shared) {
        return;
    }
    TSTree *tree = cached_tree;
    bool owns_tree = false;
    if (!tree) {
        TSParser *parser = ts_parser_new();
        if (!parser) {
            return;
        }
        ts_parser_set_language(parser, tree_sitter_kotlin());
        tree = cbm_parse_source(parser, source, (uint32_t)source_len, (TSParseOptions){0});
        ts_parser_delete(parser);
        owns_tree = true;
    }
    if (!tree) {
        return;
    }
    TSNode root = ts_tree_root_node(tree);

    const char *project_name = "";
    const char *first_dot = module_qn ? strchr(module_qn, '.') : NULL;
    if (first_dot) {
        size_t pl = (size_t)(first_dot - module_qn);
        char *pn = (char *)cbm_arena_alloc(arena, pl + 1);
        if (pn) {
            memcpy(pn, module_qn, pl);
            pn[pl] = '\0';
            project_name = pn;
        }
    } else if (module_qn) {
        project_name = module_qn;
    }

    /* The own-file overlay (#1555), as in cbm_run_kotlin_lsp_cross, chained
     * to the shared registry and seeing of it what the file sees. */
    CBMArena idx_arena;
    cbm_arena_init(&idx_arena);
    CBMTypeRegistry overlay;
    cbm_registry_init(&overlay, arena);
    overlay.fallback = reg;
    overlay.visibility = visibility;

    KotlinLSPContext ctx;
    kotlin_lsp_init(&ctx, arena, source, source_len, &overlay, module_qn ? module_qn : "",
                    module_qn ? module_qn : "", project_name, /*rel_path=*/NULL, out);
    ctx.overlay_index_arena = &idx_arena;
    overlay.tail_arena = &idx_arena;
    ctx.cross_shared = (const KtCrossShared *)shared;
    ctx.cross_run = true;
    ctx.project_packages = packages;

    for (int i = 0; i < import_count; i++) {
        if (!import_names || !import_qns || !import_names[i] || !import_qns[i]) {
            continue;
        }
        kotlin_lsp_add_import(&ctx, import_names[i], import_qns[i], CBM_KT_USE_UNKNOWN);
    }
    kt_own_defs_index(&ctx, own, false); /* kt_companion_member_withheld */

    kotlin_lsp_process_file(&ctx, root);
    kt_own_defs_free(&ctx);
    /* The file's own registrations are its per-file registry work (the
     * complexity gate sums them, as for the other shared-registry engines). */
    cbm_pxc_count_perfile_defs((uint64_t)overlay.type_count + (uint64_t)overlay.func_count);
    cbm_arena_destroy(&idx_arena);
    if (owns_tree) {
        ts_tree_delete(tree);
    }
}
