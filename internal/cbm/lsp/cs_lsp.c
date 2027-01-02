/*
 * cs_lsp.c — C# Light Semantic Pass.
 *
 * Reverse-engineered from Roslyn (dotnet/roslyn). Roslyn's resolution
 * pipeline is built on a chain of `Binder` objects representing lexical
 * scopes (namespace, type, member, block). LookupSymbolsInternal walks
 * the chain inside-out and merges results. We model the same chain with
 * a CBMScope stack plus a CSLSPContext that tracks type/namespace/using
 * state that does not naturally live in the value scope.
 *
 * Resolution order for a bare identifier `X` inside member `M` in type
 * `T` in namespace `N`:
 *
 *    1. local variables / parameters in the current block          (CBMScope)
 *    2. type members of T (and base types, transitively)           (registry)
 *    3. type members of any enclosing-type chain                   (registry)
 *    4. members of N, then enclosing namespaces outward            (registry)
 *    5. types/aliases in `using` directives (in declaration order) (CSUsing)
 *    6. static members imported by `using static`                  (CSUsing)
 *    7. extension methods imported by `using` directives           (registry)
 *
 * All lookups eventually short-circuit to a registry.
 *
 * tree-sitter-c-sharp grammar reference (relevant node kinds):
 *   compilation_unit, namespace_declaration, file_scoped_namespace_declaration,
 *   using_directive, class_declaration, struct_declaration, record_declaration,
 *   interface_declaration, enum_declaration, base_list, type_parameter_list,
 *   method_declaration, constructor_declaration, property_declaration,
 *   indexer_declaration, field_declaration, event_declaration,
 *   parameter_list, parameter, type_parameter_constraints_clause,
 *   block, local_declaration_statement, variable_declaration,
 *   variable_declarator, expression_statement, return_statement,
 *   if_statement, switch_statement, for_statement, foreach_statement,
 *   identifier, qualified_name, generic_name, member_access_expression,
 *   invocation_expression, object_creation_expression, anonymous_object_creation_expression,
 *   implicit_object_creation_expression, lambda_expression, conditional_expression,
 *   tuple_expression, await_expression, cast_expression, as_expression,
 *   is_expression, predefined_type, nullable_type, array_type, pointer_type,
 *   tuple_type, function_pointer_type.
 */

#include "cs_lsp.h"
#include "../../../src/foundation/hash_table.h"
#include "lsp_name_rows.h"
#include "lsp_work.h"
#include "lsp_node_iter.h"
#include "../helpers.h"
#include "../../../src/foundation/str_util.h" /* cbm_str_split */
#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CS_EVAL_MAX_DEPTH 64
#define CS_USING_INITIAL_CAP 16
#define CS_NAMESPACE_INITIAL_CAP 8
#define CS_LSP_PARENT_WALK_MAX 32
/* Nested-type qualifier walk depth: one level per type nesting step of `A.B.C`
 * (a namespace-qualified top-level type binds without recursing), so 8 covers
 * real nesting while a cyclic alias such as `using A = A.B;` stops after 8. */
#define CS_QUALIFIER_MAX_DEPTH 8

extern const TSLanguage *tree_sitter_c_sharp(void);

/* ── forward decls ──────────────────────────────────────────────── */

static void cs_resolve_calls_in_node(CSLSPContext *ctx, TSNode node);
static int cs_count_args(TSNode args_node);
static const CBMType *cs_method_type_param(CBMArena *arena, const char *const *names,
                                           const char *text);
static void cs_process_function_like(CSLSPContext *ctx, TSNode node);
static void cs_process_type_decl(CSLSPContext *ctx, TSNode node);
static int cs_namespace_twins(CSLSPContext *ctx, const CBMRegisteredType *t,
                              const CBMRegisteredType **out, int cap);
static const CBMType *cs_eval_invocation_type(CSLSPContext *ctx, TSNode call);
static const CBMType *cs_eval_member_access_type(CSLSPContext *ctx, TSNode node);
static const CBMType *cs_eval_object_creation_type(CSLSPContext *ctx, TSNode node);
static const CBMType *cs_eval_identifier_type(CSLSPContext *ctx, TSNode node);
static const CBMType *cs_eval_receiver_type(CSLSPContext *ctx, TSNode node);
static const CBMType *cs_nullable_of(CBMArena *arena, const CBMType *t);
static const CBMType *cs_substitute_type_params(CBMArena *arena, const CBMType *t,
                                                const char **param_names,
                                                const CBMType **param_args);
static void cs_collect_imports(CSLSPContext *ctx, TSNode root);
static void cs_collect_namespace(CSLSPContext *ctx, TSNode ns_node, bool file_scoped);
static const char *cs_namespace_qn(CSLSPContext *ctx);
static void cs_register_type_decls(CSLSPContext *ctx, CBMTypeRegistry *reg, TSNode root);
static char *cs_node_text_cached(CSLSPContext *ctx, TSNode node);
static const CBMType *cs_unwrap_task(CSLSPContext *ctx, const CBMType *t);
static const CBMType *cs_unwrap_nullable(const CBMType *t);
static const CBMType *cs_nullable_of(CBMArena *arena, const CBMType *t);
static bool cs_is_value_type_name(const char *name);
static const char *cs_resolve_callable_value(CSLSPContext *ctx, TSNode node, TSNode *callable_leaf);
static const char *cs_top_level_namespace(const char *type_qn, const char *short_name,
                                          const char *module_qn, const char *namespace_name);

/* ── small helpers ──────────────────────────────────────────────── */

static char *cs_node_text(CSLSPContext *ctx, TSNode node) {
    return cbm_node_text(ctx->arena, node, ctx->source);
}

static char *cs_node_text_cached(CSLSPContext *ctx, TSNode node) {
    return cs_node_text(ctx, node);
}

static bool cs_node_is(TSNode n, const char *kind) {
    if (ts_node_is_null(n))
        return false;
    return strcmp(ts_node_type(n), kind) == 0;
}

static TSNode cs_child_named_kind(TSNode parent, const char *kind) {
    if (ts_node_is_null(parent))
        return parent;
    uint32_t nc = ts_node_child_count(parent);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(parent, i);
        if (!ts_node_is_null(c) && strcmp(ts_node_type(c), kind) == 0)
            return c;
    }
    TSNode null_node;
    memset(&null_node, 0, sizeof(null_node));
    return null_node;
}

static TSNode cs_first_named_child(TSNode parent) {
    if (ts_node_is_null(parent))
        return parent;
    uint32_t nc = ts_node_child_count(parent);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(parent, i);
        if (!ts_node_is_null(c) && ts_node_is_named(c))
            return c;
    }
    TSNode null_node;
    memset(&null_node, 0, sizeof(null_node));
    return null_node;
}

/* Last segment after '.'. */
static const char *cs_short_name(const char *qn) {
    if (!qn)
        return NULL;
    const char *last = qn;
    for (const char *p = qn; *p; p++) {
        if (*p == '.')
            last = p + 1;
    }
    return last;
}

/* C# uses '.' separators natively; no conversion needed for identifiers.
 * Strip leading "global::" / "::" if present. */
static const char *cs_strip_global(const char *name) {
    if (!name)
        return name;
    if (strncmp(name, "global::", 8) == 0)
        return name + 8;
    if (strncmp(name, "::", 2) == 0)
        return name + 2;
    return name;
}

static char *cs_normalize_name(CBMArena *a, const char *name) {
    if (!name)
        return NULL;
    name = cs_strip_global(name);
    /* Replace "::" with "." (C# scope qualifier in source forms like
     * `global::System.Foo` becomes `System.Foo`). */
    size_t n = strlen(name);
    char *out = (char *)cbm_arena_alloc(a, n + 1);
    if (!out)
        return NULL;
    size_t w = 0;
    for (size_t i = 0; i < n; i++) {
        if (name[i] == ':' && i + 1 < n && name[i + 1] == ':') {
            out[w++] = '.';
            i++;
            continue;
        }
        out[w++] = name[i];
    }
    out[w] = '\0';
    return out;
}

/* Walk up from `name` past any leading '<' or whitespace. */
static char *cs_strip_generic_args(CBMArena *a, const char *name) {
    if (!name)
        return NULL;
    const char *lt = strchr(name, '<');
    if (!lt)
        return cbm_arena_strdup(a, name);
    size_t len = (size_t)(lt - name);
    return cbm_arena_strndup(a, name, len);
}

/* Predefined C# type aliases: int → System.Int32, etc. */
static const char *cs_predefined_alias(const char *name) {
    if (!name)
        return NULL;
    /* Roslyn predefined-type list: Binder_Symbols.cs BindPredefinedTypeSymbol */
    if (strcmp(name, "int") == 0)
        return "System.Int32";
    if (strcmp(name, "uint") == 0)
        return "System.UInt32";
    if (strcmp(name, "long") == 0)
        return "System.Int64";
    if (strcmp(name, "ulong") == 0)
        return "System.UInt64";
    if (strcmp(name, "short") == 0)
        return "System.Int16";
    if (strcmp(name, "ushort") == 0)
        return "System.UInt16";
    if (strcmp(name, "byte") == 0)
        return "System.Byte";
    if (strcmp(name, "sbyte") == 0)
        return "System.SByte";
    if (strcmp(name, "float") == 0)
        return "System.Single";
    if (strcmp(name, "double") == 0)
        return "System.Double";
    if (strcmp(name, "decimal") == 0)
        return "System.Decimal";
    if (strcmp(name, "bool") == 0)
        return "System.Boolean";
    if (strcmp(name, "char") == 0)
        return "System.Char";
    if (strcmp(name, "string") == 0)
        return "System.String";
    if (strcmp(name, "object") == 0)
        return "System.Object";
    if (strcmp(name, "nint") == 0)
        return "System.IntPtr";
    if (strcmp(name, "nuint") == 0)
        return "System.UIntPtr";
    if (strcmp(name, "void") == 0)
        return "System.Void";
    if (strcmp(name, "dynamic") == 0)
        return "System.Object"; /* dynamic ≈ object */
    return NULL;
}

static bool cs_is_keyword_self(const char *name) {
    if (!name)
        return false;
    return strcmp(name, "this") == 0 || strcmp(name, "base") == 0;
}

/* ── init ───────────────────────────────────────────────────────── */

void cs_lsp_init(CSLSPContext *ctx, CBMArena *arena, const char *source, int source_len,
                 const CBMTypeRegistry *registry, const char *module_qn,
                 CBMResolvedCallArray *out) {
    memset(ctx, 0, sizeof(*ctx));
    ctx->arena = arena;
    ctx->source = source;
    ctx->source_len = source_len;
    ctx->registry = registry;
    ctx->module_qn = module_qn;
    ctx->resolved_calls = out;
    ctx->current_scope = cbm_scope_push(arena, NULL);

    /* Implicit `using System;` — C# always brings in System. We pretend
     * Program.cs has it explicitly so primitive aliases and System.Console
     * resolve out of the box. The real LSP picks this up from the project
     * file's <ImplicitUsings>; we just always include it. */
    cs_lsp_add_using(ctx, CBM_CS_USING_NAMESPACE, "", "System", false);

    const char *dbg = getenv("CBM_LSP_DEBUG");
    ctx->debug = (dbg && dbg[0]);
}

/* ── using management ───────────────────────────────────────────── */

static void cs_append_using(CSLSPContext *ctx, CBMCSUsing u) {
    if (!u.local_name || !u.target_qn)
        return; /* no memory for its names */
    if (ctx->using_count >= ctx->using_cap) {
        int new_cap = ctx->using_cap ? ctx->using_cap * 2 : CS_USING_INITIAL_CAP;
        CBMCSUsing *nu = (CBMCSUsing *)cbm_arena_alloc(ctx->arena, (size_t)new_cap * sizeof(*nu));
        if (!nu)
            return;
        for (int i = 0; i < ctx->using_count; i++)
            nu[i] = ctx->usings[i];
        ctx->usings = nu;
        ctx->using_cap = new_cap;
    }
    ctx->usings[ctx->using_count++] = u;
}

/* Where a using directive stands: in a file's own scope or in a namespace body. */
typedef enum { CS_USING_SOMEWHERE, CS_USING_OF_FILE, CS_USING_IN_NAMESPACE } cs_using_place_t;

/* Add a using directive unless it is there. `scope_qn` is the namespace whose body
 * has it (CBMCSUsing.scope_qn). */
static void cs_add_using_scoped(CSLSPContext *ctx, CBMCSUsingKind kind, const char *local_name,
                                const char *target_qn, bool is_global, cs_using_place_t place,
                                const char *scope_qn) {
    bool in_namespace = place == CS_USING_IN_NAMESPACE;
    if (!target_qn)
        return;
    /* Dedupe by (kind, local_name, target). The cross-file entry pre-loads
     * the pipeline's import list without placement; the AST walk then finds
     * the same directive and is the authority on where it was declared. */
    for (int i = 0; i < ctx->using_count; i++) {
        CBMCSUsing *u = &ctx->usings[i];
        if (u->kind != kind)
            continue;
        if (strcmp(u->target_qn, target_qn) != 0)
            continue;
        const char *a = local_name ? local_name : "";
        const char *b = u->local_name ? u->local_name : "";
        if (strcmp(a, b) != 0)
            continue;
        if (in_namespace && !u->in_namespace) {
            u->scope_qn = scope_qn;
        } else if (in_namespace && (!u->scope_qn || strcmp(u->scope_qn, scope_qn) != 0)) {
            u->scope_qn = NULL;
        }
        u->in_namespace = u->in_namespace || in_namespace;
        u->of_file = u->of_file || place == CS_USING_OF_FILE;
        return;
    }
    cs_append_using(
        ctx, (CBMCSUsing){.kind = kind,
                          .local_name = local_name ? cbm_arena_strdup(ctx->arena, local_name) : "",
                          .target_qn = cbm_arena_strdup(ctx->arena, target_qn),
                          .is_global = is_global,
                          .in_namespace = in_namespace,
                          .scope_qn = scope_qn,
                          .of_file = place == CS_USING_OF_FILE});
}

void cs_lsp_add_using(CSLSPContext *ctx, CBMCSUsingKind kind, const char *local_name,
                      const char *target_qn, bool is_global) {
    cs_add_using_scoped(ctx, kind, local_name, target_qn, is_global, CS_USING_SOMEWHERE, NULL);
}

/* ── namespace stack ────────────────────────────────────────────── */

static void cs_namespace_push(CSLSPContext *ctx, const char *ns_name) {
    if (!ns_name || !*ns_name)
        return;
    if (ctx->namespace_count >= ctx->namespace_cap) {
        int new_cap = ctx->namespace_cap ? ctx->namespace_cap * 2 : CS_NAMESPACE_INITIAL_CAP;
        const char **arr =
            (const char **)cbm_arena_alloc(ctx->arena, (size_t)new_cap * sizeof(*arr));
        if (!arr)
            return;
        for (int i = 0; i < ctx->namespace_count; i++)
            arr[i] = ctx->namespace_stack[i];
        ctx->namespace_stack = arr;
        ctx->namespace_cap = new_cap;
    }
    ctx->namespace_stack[ctx->namespace_count++] = cbm_arena_strdup(ctx->arena, ns_name);
}

static void cs_namespace_pop(CSLSPContext *ctx) {
    if (ctx->namespace_count > 0)
        ctx->namespace_count--;
}

/* Concatenate the namespace stack into a dotted QN (outer to inner). */
static const char *cs_namespace_qn(CSLSPContext *ctx) {
    if (ctx->namespace_count == 0)
        return "";
    /* Compute total length first. */
    size_t total = 0;
    for (int i = 0; i < ctx->namespace_count; i++) {
        total += strlen(ctx->namespace_stack[i]);
        if (i > 0)
            total += 1; /* dot */
    }
    char *out = (char *)cbm_arena_alloc(ctx->arena, total + 1);
    if (!out)
        return "";
    size_t w = 0;
    for (int i = 0; i < ctx->namespace_count; i++) {
        if (i > 0)
            out[w++] = '.';
        size_t len = strlen(ctx->namespace_stack[i]);
        memcpy(out + w, ctx->namespace_stack[i], len);
        w += len;
    }
    out[w] = '\0';
    return out;
}

/* ── type-name resolution ───────────────────────────────────────── */

static const CBMRegisteredType *cs_lookup_type_qn(CSLSPContext *ctx, const char *qn) {
    if (!ctx->registry || !qn)
        return NULL;
    return cbm_registry_lookup_type(ctx->registry, qn);
}

/* The length of the QN of the type around the one that the first `len` bytes of
 * `type_qn` name (`Outer` of `Outer.Inner`), 0 for a top-level type: a type's QN
 * is the file's module, then the types around it, outermost first. */
static size_t cs_outer_type_len(const CSLSPContext *ctx, const char *type_qn, size_t len) {
    size_t mlen = ctx->module_qn ? strlen(ctx->module_qn) + 1 : 0;
    while (len > 0 && type_qn[len - 1] != '.') {
        len--;
    }
    return len > mlen + 1 ? len - 1 : 0;
}

/* "<first len bytes of scope>.<name>" for a lookup, in a buffer the next call
 * overwrites: a walk outward asks for one name per type, and a copy of each
 * would fill the arena with the names around a deeply nested type. */
static const char *cs_probe_qn(CSLSPContext *ctx, const char *scope, size_t len, const char *name) {
    size_t name_len = strlen(name);
    size_t need = len + name_len + 2;
    if (need > ctx->probe_cap) {
        char *grown = (char *)cbm_arena_alloc(ctx->arena, need * 2);
        if (!grown) {
            return "";
        }
        ctx->probe = grown;
        ctx->probe_cap = need * 2;
    }
    memmove(ctx->probe, scope, len); /* the scope may be the last probe */
    ctx->probe[len] = '.';
    memcpy(ctx->probe + len + 1, name, name_len + 1);
    return ctx->probe;
}

/* Try a candidate QN; if found, return it (interned in arena). */
static const char *cs_try_type_qn(CSLSPContext *ctx, const char *qn) {
    if (!qn)
        return NULL;
    if (cs_lookup_type_qn(ctx, qn))
        return qn;
    return NULL;
}

/* Append the file's using-namespace targets declared inside (`in_namespace`)
 * or outside a namespace body. */
static int cs_append_using_namespaces(const CSLSPContext *ctx, bool in_namespace, const char **out,
                                      int n, int cap) {
    for (int i = 0; i < ctx->using_count && n < cap; i++) {
        const CBMCSUsing *u = &ctx->usings[i];
        if (u->kind == CBM_CS_USING_NAMESPACE && u->in_namespace == in_namespace && u->target_qn &&
            u->target_qn[0])
            out[n++] = u->target_qn;
    }
    return n;
}

/* Append `text` at `at` and return the end; the caller has made room for it. */
static char *cs_append_text(char *at, const char *text) {
    size_t len = strlen(text);
    memcpy(at, text, len);
    return at + len;
}

/* The namespaces and aliases the file's usings give, as CBMLSPDef.usings wants
 * them. */
static const char *cs_usings_text(CBMArena *arena, const CSLSPContext *ctx) {
    enum { MARKS = 3 }; /* '|', '+' and '=' */
    size_t cap = 1;
    for (int i = 0; i < ctx->using_count; i++)
        cap += strlen(ctx->usings[i].target_qn) + strlen(ctx->usings[i].local_name) + MARKS;
    char *out = (char *)cbm_arena_alloc(arena, cap);
    char *at = out;
    for (int i = 0; out && i < ctx->using_count; i++) {
        const CBMCSUsing *u = &ctx->usings[i];
        bool alias = u->kind == CBM_CS_USING_ALIAS && u->local_name[0];
        if ((alias || u->kind == CBM_CS_USING_NAMESPACE) && u->target_qn[0]) {
            at = at == out ? at : cs_append_text(at, "|");
            at = u->in_namespace ? cs_append_text(at, "+") : at;
            at = alias ? cs_append_text(cs_append_text(at, u->local_name), "=") : at;
            at = cs_append_text(at, u->target_qn);
        }
    }
    if (at == out)
        return NULL;
    *at = '\0';
    return out;
}

/* Namespaces through which `qualifier` (the part of a type reference before
 * its simple name, NULL for a simple name) can reach a top-level type, in C#
 * lookup order: each enclosing namespace innermost outward, then the global
 * namespace (qualified references only) or, for a simple name, the usings
 * of the enclosing namespace bodies, the global namespace "" and last the
 * compilation-unit usings (a using-namespace directive does not import nested
 * namespaces). C# consults the members of the global namespace BEFORE the
 * compilation unit's usings: a top-level type declared without a namespace
 * hides an imported type of the same name. Returns the count written to
 * `out` (at most `cap`). */
static int cs_visible_namespaces(CSLSPContext *ctx, const char *qualifier, const char **out,
                                 int cap) {
    int n = 0;
    const char *ns = ctx->namespace_count > 0 ? cs_namespace_qn(ctx) : NULL;
    while (ns && *ns && n < cap) {
        out[n++] = qualifier ? cbm_arena_sprintf(ctx->arena, "%s.%s", ns, qualifier) : ns;
        const char *dot = strrchr(ns, '.');
        ns = dot ? cbm_arena_strndup(ctx->arena, ns, (size_t)(dot - ns)) : NULL;
    }
    if (qualifier) {
        if (n < cap)
            out[n++] = qualifier;
        return n;
    }
    n = cs_append_using_namespaces(ctx, true, out, n, cap);
    /* The global namespace (#2120 residual: such types used to be invisible
     * to step 8b) ranks after every enclosing namespace and namespace-body
     * using, and before the compilation-unit usings. */
    if (n < cap)
        out[n++] = "";
    return cs_append_using_namespaces(ctx, false, out, n, cap);
}

/* Bind a (possibly namespace-qualified) type reference to the project type
 * whose DECLARED namespace the current file can see, preferring the earliest
 * namespace in C# lookup order; equal ranks keep registration order. NULL when
 * no top-level type with that simple name is visible (#2120). */
static const char *cs_resolve_by_declared_namespace(CSLSPContext *ctx, const char *name) {
    if (!ctx->registry || !name || !*name)
        return NULL;
    const char *simple = cs_short_name(name);
    if (!simple || !*simple)
        return NULL;
    const char *qualifier =
        simple > name ? cbm_arena_strndup(ctx->arena, name, (size_t)(simple - name - 1)) : NULL;
    enum { CS_VISIBLE_NS_MAX = 128 };
    const char *visible[CS_VISIBLE_NS_MAX];
    int visible_count = cs_visible_namespaces(ctx, qualifier, visible, CS_VISIBLE_NS_MAX);
    if (visible_count == 0)
        return NULL;

    const CBMRegisteredType *best = NULL;
    int best_rank = visible_count;
    CBMTypeShortIter it;
    cbm_registry_types_by_short_name_chain(ctx->registry, simple, &it);
    int i;
    while ((i = cbm_type_short_iter_next(&it)) >= 0) {
        const CBMRegisteredType *cand = &it.reg->types[i];
        if (!cand->namespace_qn || !cand->short_name || strcmp(cand->short_name, simple) != 0)
            continue;
        for (int r = 0; r < best_rank; r++) {
            if (strcmp(cand->namespace_qn, visible[r]) == 0) {
                best = cand;
                best_rank = r;
                break;
            }
        }
    }
    /* No namespace-qualified hit: a qualified `A.B` may name a NESTED type —
     * A a type in scope (resolved recursively, one segment shorter), B a
     * member type of it. Nested QNs are the parent QN plus the simple name,
     * which step 8b's namespace scan can never produce because nested types
     * carry no namespace_qn (#2120 residual: `new Command.Result(...)`,
     * `new Grain.Handler(dep).Handle(...)`). The walk is depth-bounded: an
     * alias whose target names the alias itself (`using A = A.B;`, or a
     * mutual pair) re-enters this path through step 8 with no end. */
    if (!best && qualifier && ctx->qualifier_depth < CS_QUALIFIER_MAX_DEPTH) {
        ctx->qualifier_depth++;
        const char *qtype = cs_resolve_type_name(ctx, qualifier);
        ctx->qualifier_depth--;
        if (qtype) {
            const char *nested = cbm_arena_sprintf(ctx->arena, "%s.%s", qtype, simple);
            if (cs_lookup_type_qn(ctx, nested))
                return nested;
        }
    }
    return best ? best->qualified_name : NULL;
}

/* Returns a fully-qualified type name resolved against:
 *   1. predefined alias (int -> System.Int32)
 *   2. type-parameter substitution map
 *   3. exact registry hit
 *   4. nested type of the current type or of a type around it (for
 *      unqualified inside-class refs)
 *   5. each namespace prefix from innermost outward
 *   6. module-prefixed (file-local QN that the unified extractor produced)
 *   7. each `using namespace X` prefix
 *   8. each `using A = X` alias substitution
 *   8b. declared namespace of a top-level project type (enclosing namespaces,
 *       then `using` namespaces)
 *   9. short-name fallback, then the bare name (registry miss drops the call)
 */
/* The whole name is an alias (`using A = X;`): the type X names. A generic X
 * names the type of its arity (`using X = Y<int>;` is Y`1) and its plain name
 * only a seed type, resolved like any reference with type arguments (#3357).
 * A non-generic X binds the registered type, else through the declared
 * namespace (a project type is registered under its path-derived QN), else
 * stays as written. */
static const char *cs_resolve_alias_target(CSLSPContext *ctx, const char *target) {
    if (strchr(target, '<')) {
        if (ctx->in_alias_target) {
            return NULL;
        }
        ctx->in_alias_target = true;
        const char *qn = cs_resolve_type_name(ctx, target);
        ctx->in_alias_target = false;
        return qn;
    }
    if (cs_lookup_type_qn(ctx, target)) {
        return cbm_arena_strdup(ctx->arena, target);
    }
    const char *declared = cs_resolve_by_declared_namespace(ctx, target);
    return declared ? declared : cbm_arena_strdup(ctx->arena, target);
}

/* Whether `name`, `A` or `A.Sub`, starts with the A of a `using A = X;` of the
 * file; `*qn` is then what it names, NULL when that is not known. X may have
 * type arguments (`using IL = ...List<int>`), the registry has the bare name. */
static bool cs_resolve_alias(CSLSPContext *ctx, const char *name, const char **qn) {
    for (int i = 0; i < ctx->using_count; i++) {
        const CBMCSUsing *u = &ctx->usings[i];
        if (u->kind != CBM_CS_USING_ALIAS || !u->local_name)
            continue;
        size_t alias_len = strlen(u->local_name);
        if (strncmp(name, u->local_name, alias_len) != 0)
            continue;
        if (name[alias_len] == '\0') {
            *qn = cs_resolve_alias_target(ctx, u->target_qn);
            return true;
        }
        if (name[alias_len] == '.') {
            /* `Alias.Sub` -> `Target.Sub` */
            char *target = cs_strip_generic_args(ctx->arena, u->target_qn);
            const char *try_qn = cbm_arena_sprintf(
                ctx->arena, "%s%s", target ? target : u->target_qn, name + alias_len);
            if (cs_lookup_type_qn(ctx, try_qn)) {
                *qn = try_qn;
                return true;
            }
        }
    }
    return false;
}

static const char *cs_resolve_type_name_plain(CSLSPContext *ctx, const char *raw) {
    if (!raw || !*raw)
        return NULL;
    char *name = cs_normalize_name(ctx->arena, raw);
    if (!name)
        return NULL;

    /* Strip generic args for lookup purposes; the caller can re-attach
     * a TEMPLATE wrapping. */
    char *bare = cs_strip_generic_args(ctx->arena, name);
    if (!bare)
        bare = name;

    /* 1. Predefined. */
    const char *pre = cs_predefined_alias(bare);
    if (pre)
        return pre;

    /* 2. Type-parameter substitution. */
    for (int i = 0; i < ctx->type_param_count; i++) {
        if (strcmp(ctx->type_param_names[i], bare) == 0) {
            const CBMType *arg = ctx->type_param_args[i];
            if (arg && arg->kind == CBM_TYPE_NAMED)
                return arg->data.named.qualified_name;
            /* Builtin or unknown — fall through. */
        }
    }

    /* 3. Exact registry hit. */
    if (cs_lookup_type_qn(ctx, bare))
        return bare;

    /* 4. Inside the current class? Try the nested types of the enclosing
     * classes, innermost first. */
    const char *cls = ctx->enclosing_class_qn;
    for (size_t len = cls ? strlen(cls) : 0; len > 0; len = cs_outer_type_len(ctx, cls, len)) {
        const char *try_qn = cs_probe_qn(ctx, cls, len, bare);
        if (cs_lookup_type_qn(ctx, try_qn))
            return cbm_arena_strdup(ctx->arena, try_qn);
    }

    /* 5. Each namespace prefix from innermost outward. */
    if (ctx->namespace_count > 0) {
        const char *ns = cs_namespace_qn(ctx);
        size_t len = strlen(ns);
        while (len > 0) {
            const char *try_qn = cs_probe_qn(ctx, ns, len, bare);
            if (cs_lookup_type_qn(ctx, try_qn))
                return cbm_arena_strdup(ctx->arena, try_qn);
            while (len > 0 && ns[--len] != '.') {}
        }
    }

    /* 6. Module-prefixed (matches what unified extractor produces for file-
     * local types). */
    if (ctx->module_qn && ctx->module_qn[0]) {
        const char *try_qn = cs_probe_qn(ctx, ctx->module_qn, strlen(ctx->module_qn), bare);
        if (cs_lookup_type_qn(ctx, try_qn))
            return cbm_arena_strdup(ctx->arena, try_qn);
    }

    /* 7. using namespace X — try X.bare. */
    for (int i = 0; i < ctx->using_count; i++) {
        const CBMCSUsing *u = &ctx->usings[i];
        if (u->kind != CBM_CS_USING_NAMESPACE)
            continue;
        const char *try_qn = cs_probe_qn(ctx, u->target_qn, strlen(u->target_qn), bare);
        if (cs_lookup_type_qn(ctx, try_qn))
            return cbm_arena_strdup(ctx->arena, try_qn);
    }

    /* 8. using A = X — substitute. */
    const char *aliased = NULL;
    if (cs_resolve_alias(ctx, bare, &aliased))
        return aliased;

    /* 8b. Declared-namespace binding for project types (#2120): their QNs are
     * path-derived, so steps 5 and 7 cannot hit them; bind by the namespace
     * each top-level type declares, in C# lookup order. */
    {
        const char *declared = cs_resolve_by_declared_namespace(ctx, bare);
        if (declared)
            return declared;
    }

    /* 9. Short-name fallback: scan the registry for any type whose
     * short_name equals `bare` and whose QN shares the longest namespace
     * prefix with the file's namespace stack. This recovers cross-file
     * lookups that the namespace heuristics miss when the file's
     * `namespace` declaration doesn't line up with the directory tree. */
    {
        const char *the_short = cs_short_name(bare);
        if (the_short && *the_short) {
            const CBMRegisteredType *best = NULL;
            int best_score = -1;
            int best_idx = -1;
            const char *namespace_dotted = cs_namespace_qn(ctx);
            /* Candidates come from the type short-name index, not a scan over
             * every registered type: against the shared Tier-2 registry this
             * fallback ran per unresolved type name during BOTH the registry
             * build and per-file resolution, making each linear in the whole
             * corpus (#1669 follow-up). The iterator degrades to the same full
             * scan on an unfinalized registry, and best-score ties keep the
             * scan's first-in-registration-order winner via best_idx. */
            CBMTypeShortIter ts_it;
            int i;
            if (ctx->registry) {
                cbm_registry_types_by_short_name_chain(ctx->registry, the_short, &ts_it);
            }
            while (ctx->registry && (i = cbm_type_short_iter_next(&ts_it)) >= 0) {
                const CBMRegisteredType *cand = &ts_it.reg->types[i];
                if (!cand->short_name || strcmp(cand->short_name, the_short) != 0)
                    continue;
                /* The parts of one `partial` type are one. */
                bool part = best && best->namespace_qn && best->namespace_qn[0] &&
                            cand->namespace_qn &&
                            strcmp(best->namespace_qn, cand->namespace_qn) == 0;
                if (best && !part && ctx->only_unique_short_name) {
                    best = NULL;
                    break;
                }
                int score = 0;
                if (cand->qualified_name && namespace_dotted && *namespace_dotted) {
                    const char *m = namespace_dotted;
                    const char *q = cand->qualified_name;
                    while (*m && *q && *m == *q) {
                        if (*m == '.')
                            score++;
                        m++;
                        q++;
                    }
                }
                if (score > best_score || (score == best_score && best_idx >= 0 && i < best_idx)) {
                    best_score = score;
                    best = cand;
                    best_idx = i;
                }
            }
            if (best)
                return best->qualified_name;
        }
    }

    /* 10. Last-resort: return bare so the caller can build a NAMED type even
     * if not registered. The registry-miss path simply drops the edge. */
    return bare;
}

/* The number of type arguments a reference writes (`Box<int>` 1,
 * `Dictionary<K, Map<A, B>>` 2, `Box` 0): top-level commas of its first
 * `<..>`, plus one. */
/* A generic type's QN and short name carry its arity per path segment
 * (`Box`1`, `Outer`1.Inner`: extracted so that `class Box` and `class Box<T>`
 * in one file are two types). A reference with type arguments binds that form;
 * the arity is part of the type's identity, so its plain name may name only a
 * seed type, which the seed knows without an arity (`List<T>` is
 * System.Collections.Generic.List), never a project type (#3357). */
const char *cs_resolve_type_name(CSLSPContext *ctx, const char *raw) {
    if (!raw || !strchr(raw, '<')) {
        return cs_resolve_type_name_plain(ctx, raw);
    }
    char *name = cs_normalize_name(ctx->arena, raw);
    const char *with_arity = name ? cbm_csharp_arity_name(ctx->arena, name) : NULL;
    const char *hit = with_arity ? cs_resolve_type_name_plain(ctx, with_arity) : NULL;
    if (hit && strchr(hit, '`') && cs_lookup_type_qn(ctx, hit)) {
        return hit;
    }
    const char *plain = cs_resolve_type_name_plain(ctx, raw);
    const CBMRegisteredType *rt = plain ? cs_lookup_type_qn(ctx, plain) : NULL;
    return rt && !rt->is_seed ? NULL : plain;
}

/* The short name a type registers under: its QN's last segment when that
 * carries an arity (`Box`1`), else its name. */
static const char *cs_registered_short_name(const char *qn, const char *name) {
    const char *dot = qn ? strrchr(qn, '.') : NULL;
    const char *tail = dot ? dot + 1 : qn;
    return tail && strchr(tail, '`') ? tail : name;
}

/* A seed type (stdlib, frameworks): the seed knows a generic type by its plain
 * name, without an arity. */
static bool cs_is_seed_type(CSLSPContext *ctx, const char *qn) {
    const CBMRegisteredType *rt = cs_lookup_type_qn(ctx, qn);
    return rt && rt->is_seed;
}

/* `base` (as recorded) names `name`: exactly, or, for a seed type only, by its
 * plain form. A generic base is recorded with its arity (`List<Order>` is
 * List`1); the arity is part of a project type's identity, while the seed and
 * the extension receivers know a framework type as List. */
static bool cs_base_names(CSLSPContext *ctx, const char *base, const char *name) {
    if (strcmp(base, name) == 0) {
        return true;
    }
    size_t len = cbm_csharp_plain_base_len(base);
    return len > 0 && strlen(name) == len && strncmp(base, name, len) == 0 &&
           cs_is_seed_type(ctx, name);
}

/* No project type of a base's arity: its plain name is asked next when that
 * names a seed type (`System.Collections.Generic.List` for its List`1), while
 * the frontier has room. Never a project type: the arity is its identity. */
static void cs_frontier_push_plain(CSLSPContext *ctx, const char *parent, const char **frontier,
                                   int *count) {
    size_t len = cbm_csharp_plain_base_len(parent);
    if (len == 0 || *count >= CS_LSP_PARENT_WALK_MAX) {
        return;
    }
    const char *plain = cbm_arena_strndup(ctx->arena, parent, len);
    if (plain && cs_is_seed_type(ctx, plain)) {
        frontier[(*count)++] = plain;
    }
}

/* Put the bases of `t` on the walk's stack, while it holds fewer than `cap`,
 * in reverse: the first one written is asked first. A base class precedes the
 * interfaces, and its members are the ones a call on the class reaches. */
static void cs_frontier_push_bases(const CBMRegisteredType *t, const char **frontier, int *count,
                                   int cap) {
    int n = 0;
    while (t->embedded_types && t->embedded_types[n] && *count + n < cap)
        n++;
    while (n > 0)
        frontier[(*count)++] = t->embedded_types[--n];
}

/* A TEMPLATE extension receiver (IEnumerable<T>) matches when the receiver
 * type, or one of its bases, shares the template name. */
static bool cs_template_receiver_matches(CSLSPContext *ctx, const char *receiver_qn,
                                         const char *tn) {
    if (!tn) {
        return false;
    }
    const CBMRegisteredType *rt = cs_lookup_type_qn(ctx, receiver_qn);
    for (int j = 0; rt && rt->embedded_types && rt->embedded_types[j]; j++) {
        if (cs_base_names(ctx, rt->embedded_types[j], tn)) {
            return true;
        }
    }
    return strcmp(receiver_qn, tn) == 0;
}

/* Other top-level declarations of the type `t` names: same simple name, same
 * declared namespace, different entry. Registration order; at most `cap`.
 * A type in the global namespace ("") has no twins: without a namespace the
 * same name across a repository is a different type per assembly (every test
 * project's own `Program`), so pooling them would bind a member of one to an
 * unrelated other, ahead of the type's own base classes. */
static int cs_namespace_twins(CSLSPContext *ctx, const CBMRegisteredType *t,
                              const CBMRegisteredType **out, int cap) {
    if (!ctx->registry || !t || !t->namespace_qn || !t->namespace_qn[0] || !t->short_name)
        return 0;
    /* One type is asked again and again: by every call on it and on the types
     * below it. */
    cs_twins_t *memo = &ctx->twins[((uintptr_t)t / sizeof(*t)) % CBM_CS_TWIN_SLOTS];
    if (memo->type == t && memo->registered == ctx->registry->type_count && memo->cap == cap) {
        memcpy(out, memo->twins, (size_t)memo->count * sizeof(*out));
        return memo->count;
    }
    int n = 0;
    CBMTypeShortIter it;
    cbm_registry_types_by_short_name_chain(ctx->registry, t->short_name, &it);
    int i;
    while (n < cap && (i = cbm_type_short_iter_next(&it)) >= 0) {
        CBM_LSP_WORK(1);
        const CBMRegisteredType *c = &it.reg->types[i];
        if (!c->namespace_qn || !c->short_name || !c->qualified_name ||
            strcmp(c->short_name, t->short_name) != 0 ||
            strcmp(c->namespace_qn, t->namespace_qn) != 0 ||
            strcmp(c->qualified_name, t->qualified_name) == 0)
            continue;
        out[n++] = c;
    }
    const CBMRegisteredType **kept =
        (const CBMRegisteredType **)cbm_arena_alloc(ctx->arena, (size_t)(n + 1) * sizeof(*kept));
    if (kept) {
        memcpy(kept, out, (size_t)n * sizeof(*kept));
        *memo = (cs_twins_t){t, kept, n, cap, ctx->registry->type_count};
    }
    return n;
}

/* The C# seed (stdlib, test frameworks), its types marked is_seed: a reference
 * with type arguments falls back to its plain name only for a seed type. */
static void cs_register_seed(CBMTypeRegistry *reg, CBMArena *arena) {
    int first = reg->type_count;
    cbm_csharp_stdlib_register(reg, arena);
    for (int i = first; i < reg->type_count; i++) {
        reg->types[i].is_seed = true;
    }
}

/* The method `method_name` that `type_qn` itself declares. `#if` around a brace
 * can tear a class apart in the parse: its methods then belong to no class, but
 * to the file, which is named like the class (`d/Dep.cs` has d.Dep.Go). */
static const CBMRegisteredFunc *cs_declared_method(CSLSPContext *ctx, const char *type_qn,
                                                   const char *method_name) {
    const CBMRegisteredFunc *f = cbm_registry_lookup_method(ctx->registry, type_qn, method_name);
    const char *name = strrchr(type_qn, '.');
    const char *folder = name;
    while (folder && folder > type_qn && folder[-1] != '.') {
        folder--;
    }
    if (!f && folder && folder > type_qn) {
        const char *file = cs_probe_qn(ctx, type_qn, (size_t)(folder - type_qn - 1), name + 1);
        f = cbm_registry_lookup_func(ctx->registry,
                                     cs_probe_qn(ctx, file, strlen(file), method_name));
        f = f && !f->receiver_type ? f : NULL;
    }
    return f;
}

/* The parameters a call must pass, and whether one is `params`
 * (CBMDefinition.signature_param_marks). */
static void cs_param_shape(CBMRegisteredFunc *rf, const char *marks, int count) {
    /* The extraction stores no more: how many there are is not known. */
    enum { STORED_PARAMS = 31 };
    if (count >= STORED_PARAMS || (marks && (marks[0] == '?' || (int)strlen(marks) != count))) {
        rf->min_params = -1;
        return;
    }
    rf->min_params = 0;
    for (int i = 0; i < count; i++) {
        char mark = marks ? marks[i] : 'p';
        rf->min_params += mark == 'p';
        rf->flags |= mark == 'v' ? CBM_FUNC_FLAG_VARARG : 0;
    }
}

static bool cs_takes(const CBMRegisteredFunc *f, int args) {
    int count = 0;
    const CBMType *signature = f->signature;
    while (signature && signature->kind == CBM_TYPE_FUNC && signature->data.func.param_types &&
           signature->data.func.param_types[count]) {
        count++;
    }
    return f->min_params < 0 ||
           (args >= f->min_params && (args <= count || (f->flags & CBM_FUNC_FLAG_VARARG) != 0));
}

/* cs_declared_method, while a call is resolved one that can take its arguments;
 * none when no overload can: the call is then a base's, or an extension's. */
static const CBMRegisteredFunc *cs_method_of(CSLSPContext *ctx, const char *type_qn,
                                             const char *method_name) {
    enum { OVERLOADS = 32 };
    const CBMRegisteredFunc *f = cs_declared_method(ctx, type_qn, method_name);
    if (!f || ctx->call_args == 0 || cs_takes(f, ctx->call_args - 1)) {
        return f;
    }
    const CBMRegisteredFunc *all[OVERLOADS];
    int n = cbm_registry_lookup_funcs(ctx->registry, f->qualified_name, all, OVERLOADS);
    for (int i = 0; i < n && i < OVERLOADS; i++) {
        if (cs_takes(all[i], ctx->call_args - 1)) {
            return all[i];
        }
    }
    return n > OVERLOADS ? f : NULL;
}

/* Look up a method on a type, walking inheritance chain. */
const CBMRegisteredFunc *cs_lookup_method(CSLSPContext *ctx, const char *type_qn,
                                          const char *method_name) {
    if (!type_qn || !method_name)
        return NULL;

    const CBMRegisteredFunc *f = cs_method_of(ctx, type_qn, method_name);
    if (f)
        return f;

    const CBMRegisteredType *t = cs_lookup_type_qn(ctx, type_qn);
    if (!t)
        return NULL;

    /* The other declarations of this same type -- `partial` pieces in other
     * files, reference-assembly copies -- are separate registry entries
     * (path-derived QNs) but one C# type: a member declared on any of them is
     * a member of this one, and so is a base declared on any of them. */
    const CBMRegisteredType *twins[CS_LSP_PARENT_WALK_MAX] = {0};
    int twin_count = cs_namespace_twins(ctx, t, twins, CS_LSP_PARENT_WALK_MAX);
    for (int k = 0; k < twin_count; k++) {
        f = cs_method_of(ctx, twins[k]->qualified_name, method_name);
        if (f)
            return f;
    }

    /* Walk inheritance chain (base + interfaces + transitive bases). */
    const char *visited[CS_LSP_PARENT_WALK_MAX];
    int visited_count = 0;
    const char *frontier[CS_LSP_PARENT_WALK_MAX];
    int frontier_count = 0;

    /* The type's own bases last, so first asked, with their room kept. */
    int own_bases = 0;
    while (t->embedded_types && t->embedded_types[own_bases] && own_bases < CS_LSP_PARENT_WALK_MAX)
        own_bases++;
    for (int k = twin_count - 1; k >= 0; k--)
        cs_frontier_push_bases(twins[k], frontier, &frontier_count,
                               CS_LSP_PARENT_WALK_MAX - own_bases);
    cs_frontier_push_bases(t, frontier, &frontier_count, CS_LSP_PARENT_WALK_MAX);

    /* Always try System.Object as the universal root. */
    while (frontier_count > 0 && visited_count < CS_LSP_PARENT_WALK_MAX) {
        const char *parent = frontier[--frontier_count];
        bool seen = false;
        for (int v = 0; v < visited_count; v++) {
            if (strcmp(visited[v], parent) == 0) {
                seen = true;
                break;
            }
        }
        if (seen)
            continue;
        visited[visited_count++] = parent;

        f = cs_method_of(ctx, parent, method_name);
        if (f)
            return f;

        const CBMRegisteredType *next = cs_lookup_type_qn(ctx, parent);
        if (!next) {
            cs_frontier_push_plain(ctx, parent, frontier, &frontier_count);
            continue;
        }
        /* The base's other parts, as the type's own above. */
        twin_count = cs_namespace_twins(ctx, next, twins, CS_LSP_PARENT_WALK_MAX);
        for (int k = 0; k < twin_count; k++) {
            f = cs_method_of(ctx, twins[k]->qualified_name, method_name);
            if (f)
                return f;
        }
        for (int k = twin_count - 1; k >= 0; k--)
            cs_frontier_push_bases(twins[k], frontier, &frontier_count, CS_LSP_PARENT_WALK_MAX);
        cs_frontier_push_bases(next, frontier, &frontier_count, CS_LSP_PARENT_WALK_MAX);
    }

    /* Fall back to System.Object root members (ToString, Equals, GetHashCode). */
    if (strcmp(type_qn, "System.Object") != 0) {
        f = cbm_registry_lookup_method(ctx->registry, "System.Object", method_name);
        if (f)
            return f;
    }
    return NULL;
}

/* Whether the base `at` of the type `t` may have members that a simple name in
 * `t` reaches. Only a class has, and that is the first base of a class. One that
 * is not registered is taken for an interface when it is named like one
 * (IDisposable), and those of a struct all are. An interface reaches the members of all its bases.
 */
static bool cs_base_has_members(CSLSPContext *ctx, const CBMRegisteredType *t, int at) {
    if (t->is_interface)
        return true;
    if (at > 0)
        return false;
    const char *base = t->embedded_types[at];
    const CBMRegisteredType *known = cs_lookup_type_qn(ctx, base);
    if (known)
        return !known->is_interface;
    const char *name = base;
    for (const char *p = base; *p && *p != '`' && *p != '<'; p++) {
        if (*p == '.')
            name = p + 1;
    }
    return !(name[0] == 'I' && name[1] >= 'A' && name[1] <= 'Z');
}

/* Whether every ancestor of the type `type_qn` is registered: only then does a
 * failed cs_lookup_method say that the type has no such member. */
static bool cs_ancestry_known(CSLSPContext *ctx, const char *type_qn) {
    const char *seen[CS_LSP_PARENT_WALK_MAX] = {type_qn};
    int count = 1;
    for (int at = 0; at < count; at++) {
        const CBMRegisteredType *t = cs_lookup_type_qn(ctx, seen[at]);
        if (!t)
            return false;
        for (int i = 0; t->embedded_types && t->embedded_types[i]; i++) {
            if (!cs_base_has_members(ctx, t, i))
                continue;
            int k = 0;
            while (k < count && strcmp(seen[k], t->embedded_types[i]) != 0)
                k++;
            if (k < count)
                continue;
            if (count == CS_LSP_PARENT_WALK_MAX)
                return false;
            seen[count++] = t->embedded_types[i];
        }
    }
    return true;
}

/* The method a simple name calls inside the enclosing class: a member of the
 * class or of its base, else of a type around it (C# 12.8.4: each enclosing
 * type in turn, innermost first). A nearer type with an ancestor this registry
 * does not hold may inherit the name from it, so the search stops there.
 * `own` tells whether the enclosing type itself declares it, or a base. */
static const CBMRegisteredFunc *cs_lookup_enclosing_method(CSLSPContext *ctx, const char *name,
                                                           bool *own) {
    char *cls =
        ctx->enclosing_class_qn ? cbm_arena_strdup(ctx->arena, ctx->enclosing_class_qn) : NULL;
    size_t full = cls ? strlen(cls) : 0;
    for (size_t len = full; len > 0; len = cs_outer_type_len(ctx, cls, len)) {
        cls[len] = '\0';
        const CBMRegisteredFunc *f = cs_lookup_method(ctx, cls, name);
        if (!f && len == full && ctx->enclosing_base_qn)
            f = cs_lookup_method(ctx, ctx->enclosing_base_qn, name);
        if (f) {
            if (own)
                *own = f->receiver_type && strcmp(f->receiver_type, cls) == 0;
            return f;
        }
        if (!cs_ancestry_known(ctx, cls))
            return NULL;
    }
    return NULL;
}

/* The same for the call `name(...)`: a method that can take its arguments. */
static const CBMRegisteredFunc *cs_lookup_bare_call(CSLSPContext *ctx, TSNode call,
                                                    const char *name, bool *own) {
    int outer_args = ctx->call_args;
    ctx->call_args = cs_count_args(ts_node_child_by_field_name(call, "arguments", 9)) + 1;
    const CBMRegisteredFunc *f = cs_lookup_enclosing_method(ctx, name, own);
    ctx->call_args = outer_args;
    return f;
}

/* A static import is precise only when every matching directive reaches the
 * same method. Repeated imports of one type are harmless, but selecting the
 * first of two distinct targets would make resolution declaration-order
 * dependent. */
static const CBMRegisteredFunc *cs_lookup_using_static_method(CSLSPContext *ctx,
                                                              const char *method_name,
                                                              bool *ambiguous) {
    if (ambiguous)
        *ambiguous = false;
    if (!ctx || !method_name)
        return NULL;

    const CBMRegisteredFunc *only = NULL;
    for (int i = 0; i < ctx->using_count; i++) {
        const CBMCSUsing *u = &ctx->usings[i];
        if (u->kind != CBM_CS_USING_STATIC)
            continue;
        const char *host = cs_resolve_type_name(ctx, u->target_qn);
        const CBMRegisteredFunc *candidate =
            cs_lookup_method(ctx, host ? host : u->target_qn, method_name);
        if (!candidate || !candidate->qualified_name)
            continue;
        if (only && strcmp(only->qualified_name, candidate->qualified_name) != 0) {
            if (ambiguous)
                *ambiguous = true;
            return NULL;
        }
        only = candidate;
    }
    return only;
}

/* ── extension methods of the seed ──────────────────────────────── */

/* Search for a static extension method `M(this U self, ...)` accessible
 * via using-imported namespaces. Returns the func entry or NULL. */
static const CBMRegisteredFunc *cs_lookup_seed_extension(CSLSPContext *ctx, const char *receiver_qn,
                                                         const char *method_name) {
    if (!ctx->registry || !receiver_qn || !method_name)
        return NULL;
    /* Walk every static class accessible in scope. We approximate accessibility
     * by checking that the function's qualified_name's first dotted prefixes
     * line up with one of: the file's namespace, an imported using namespace,
     * or the file's module.
     *
     * Candidates come from the free-function short-name index, NOT a scan over
     * reg->funcs: against the shared Tier-2 registry (963k funcs on
     * dotnet/runtime) the old full scan ran per unresolved invocation and made
     * per-file resolve cost proportional to the whole corpus (#1669 follow-up).
     * The iterator degrades to the same full scan on an unfinalized registry,
     * and the min-index selection below preserves the scan's first-match-in-
     * registration-order tie-break exactly (bucket chains are not in funcs[]
     * order). */
    CBMFreeFuncIter ext_it;
    cbm_registry_free_funcs_by_short_name_chain(ctx->registry, method_name, &ext_it);
    const CBMRegisteredFunc *best = NULL;
    int best_idx = -1;
    int i;
    while ((i = cbm_free_func_iter_next(&ext_it)) >= 0) {
        const CBMRegisteredFunc *cand = &ext_it.reg->funcs[i];
        if (!cand->short_name || strcmp(cand->short_name, method_name) != 0)
            continue;
        if (cand->receiver_type)
            continue; /* must be a free static method */
        if (!cand->signature || cand->signature->kind != CBM_TYPE_FUNC)
            continue;
        const CBMType *sig = cand->signature;
        if (!sig->data.func.param_types)
            continue;
        const CBMType *first = sig->data.func.param_types[0];
        if (!first)
            continue;
        /* Only consider candidates marked as extensions (param[0] is named
         * "this" in our convention). param_names[0] == "this self" or "this". */
        if (!sig->data.func.param_names || !sig->data.func.param_names[0])
            continue;
        const char *p0 = sig->data.func.param_names[0];
        if (strncmp(p0, "this", 4) != 0)
            continue;

        /* Receiver compatibility: NAMED receiver must match receiver_qn or
         * one of receiver_qn's bases. TEMPLATE receiver (e.g. IEnumerable<T>)
         * matches if receiver type or any base shares the template name. */
        bool match = false;
        if (first->kind == CBM_TYPE_NAMED && first->data.named.qualified_name) {
            if (strcmp(first->data.named.qualified_name, receiver_qn) == 0)
                match = true;
            if (!match && strcmp(first->data.named.qualified_name, "System.Object") == 0)
                match = true;
            /* Walk receiver's bases. */
            const CBMRegisteredType *rt = cs_lookup_type_qn(ctx, receiver_qn);
            if (rt && rt->embedded_types && !match) {
                for (int j = 0; rt->embedded_types[j]; j++) {
                    if (cs_base_names(ctx, rt->embedded_types[j],
                                      first->data.named.qualified_name)) {
                        match = true;
                        break;
                    }
                }
            }
        } else if (first->kind == CBM_TYPE_TEMPLATE) {
            match = cs_template_receiver_matches(ctx, receiver_qn,
                                                 first->data.template_type.template_name);
        }
        if (!match)
            continue;

        /* Accessibility check: the candidate's namespace must be in
         * usings or namespace stack. We'll be lenient here — the user's
         * project tree generally has consistent namespaces. */
        if (best_idx < 0 || i < best_idx) {
            best = cand;
            best_idx = i;
        }
    }
    return best;
}

/* ── extension methods of the project ───────────────────────────── */

/* Are the type name `have` (a receiver's type or one of its bases, as the
 * registry has it) and `want` (an extension's receiver) one type? A type of the
 * project by its identity, parts of a `partial` one included; a type that nobody
 * registers (of a framework) by its simple name, and by the number of its type
 * arguments (`IRule`1`). */
static bool cs_is_one_type(CSLSPContext *ctx, const char *have, const char *want) {
    size_t len = strcspn(cs_short_name(have), "`");
    if (strcspn(cs_short_name(want), "`") != len ||
        strncmp(cs_short_name(have), cs_short_name(want), len) != 0) {
        return false; /* whatever makes them one, they have one simple name */
    }
    if (cs_base_names(ctx, have, want)) {
        return true;
    }
    const CBMRegisteredType *h = cs_lookup_type_qn(ctx, have);
    const CBMRegisteredType *w = cs_lookup_type_qn(ctx, want);
    const char *have_name = cs_short_name(have);
    if (h && w) {
        return h->short_name && w->short_name && strcmp(h->short_name, w->short_name) == 0 &&
               h->namespace_qn && h->namespace_qn[0] && w->namespace_qn &&
               strcmp(h->namespace_qn, w->namespace_qn) == 0;
    }
    if (!h && w && w->is_seed) {
        return cs_short_name(want)[len] == '\0';
    }
    return !h && !w && strcmp(have_name, cs_short_name(want)) == 0;
}

/* A type and its ancestors, the nearest first: 0 steps for the type itself, 1 for a
 * base written on any part of it. */
typedef struct {
    const char *names[CS_LSP_PARENT_WALK_MAX];
    int steps[CS_LSP_PARENT_WALK_MAX];
    int count;
} cs_ancestors_t;

static void cs_list_ancestors(CSLSPContext *ctx, const char *type_qn, cs_ancestors_t *out) {
    out->names[0] = type_qn;
    out->steps[0] = 0;
    out->count = 1;
    for (int at = 0; at < out->count; at++) {
        const CBMRegisteredType *parts[CS_LSP_PARENT_WALK_MAX + 1];
        parts[0] = cs_lookup_type_qn(ctx, out->names[at]);
        if (!parts[0]) {
            /* `List`1` of a framework that the seed knows as List */
            size_t len = cbm_csharp_plain_base_len(out->names[at]);
            const char *plain = len ? cbm_arena_strndup(ctx->arena, out->names[at], len) : NULL;
            parts[0] = plain && cs_is_seed_type(ctx, plain) ? cs_lookup_type_qn(ctx, plain) : NULL;
        }
        int n =
            parts[0] ? 1 + cs_namespace_twins(ctx, parts[0], parts + 1, CS_LSP_PARENT_WALK_MAX) : 0;
        for (int p = 0; p < n; p++) {
            const char **bases = parts[p]->embedded_types;
            for (int b = 0; bases && bases[b] && out->count < CS_LSP_PARENT_WALK_MAX; b++) {
                int k = 0;
                while (k < out->count && strcmp(out->names[k], bases[b]) != 0) {
                    k++;
                }
                if (k == out->count) {
                    out->names[out->count] = bases[b];
                    out->steps[out->count++] = out->steps[at] + 1;
                }
            }
        }
    }
}

/* How many steps up the type `want` is; -1 when it is none of them. */
static int cs_steps_to(CSLSPContext *ctx, const cs_ancestors_t *up, const char *want) {
    for (int i = 0; i < up->count; i++) {
        if (cs_is_one_type(ctx, up->names[i], want)) {
            return up->steps[i];
        }
    }
    return -1;
}

/* The QN that a value of type `t` is looked up by. A framework type with type
 * arguments is told from its plain namesake by their number, as in a base. */
static const char *cs_receiver_name(CSLSPContext *ctx, const CBMType *t) {
    if (t && t->kind == CBM_TYPE_NAMED) {
        return t->data.named.qualified_name;
    }
    if (!t || t->kind != CBM_TYPE_TEMPLATE) {
        return NULL;
    }
    const char *name = t->data.template_type.template_name;
    int arity = t->data.template_type.arg_count;
    if (!name || arity == 0 || strchr(name, '`') || cs_lookup_type_qn(ctx, name)) {
        return name;
    }
    return cbm_arena_sprintf(ctx->arena, "%s`%d", name, arity);
}

/* Is `name` one of the sealed types of the framework that take nothing but
 * themselves: no type derives from them, and C# converts none to them? */
static bool cs_takes_only_itself(const char *name) {
    static const char *const sealed_types[] = {
        "String", "Boolean", "TimeSpan", "DateTime", "DateTimeOffset", "CancellationToken", "Guid"};
    for (size_t i = 0; i < sizeof(sealed_types) / sizeof(sealed_types[0]); i++) {
        if (strcmp(name, sealed_types[i]) == 0) {
            return true;
        }
    }
    return false;
}

/* An argument: its type and, once asked for, the ancestors of that type. */
typedef struct {
    const CBMType *type;
    cs_ancestors_t *up;
} cs_arg_t;

/* Does the argument plainly not fit the parameter type `param`? A type of the project
 * says so by its ancestors, and a parameter of a sealed framework type takes no other
 * type and no lambda. All else may fit: C# converts the built-in and the framework's
 * types in ways not known here. */
static bool cs_arg_misfits(CSLSPContext *ctx, cs_arg_t *arg, const CBMType *param) {
    const char *want =
        param && param->kind == CBM_TYPE_NAMED ? param->data.named.qualified_name : NULL;
    if (!want || !arg->type || strcmp(want, "System.Object") == 0) {
        return false;
    }
    const char *have = cs_receiver_name(ctx, arg->type);
    const CBMRegisteredType *w = cs_lookup_type_qn(ctx, want);
    bool of_project = w && !w->is_seed;
    if (!of_project && cs_takes_only_itself(cs_short_name(want))) {
        return arg->type->kind == CBM_TYPE_FUNC ||
               (have && strcmp(cs_short_name(have), cs_short_name(want)) != 0);
    }
    const CBMRegisteredType *t = have ? cs_lookup_type_qn(ctx, have) : NULL;
    if (!t || t->is_seed || (!of_project && !cs_ancestry_known(ctx, have))) {
        return false;
    }
    if (!arg->up) {
        arg->up = (cs_ancestors_t *)cbm_arena_alloc(ctx->arena, sizeof(*arg->up));
        if (!arg->up) {
            return false;
        }
        cs_list_ancestors(ctx, have, arg->up);
    }
    return cs_steps_to(ctx, arg->up, want) < 0;
}

/* A chain of members, calls and indexes. */
typedef struct {
    bool conditional; /* it has a `?.` */
    /* The grammar reads `a + n?.B` as `(a + n)?.B`. Then the chain begins with an operator: this
     * one, of which the first receiver is the last operand. Else a null node. */
    TSNode op;
    TSNode operand;
} cs_chain_t;

static cs_chain_t cs_read_chain(TSNode node) {
    cs_chain_t chain = {0};
    while (!ts_node_is_null(node)) {
        const char *kind = ts_node_type(node);
        if (strcmp(kind, "conditional_access_expression") == 0) {
            chain.conditional = true;
            TSNode first = ts_node_child_by_field_name(node, "condition", 9);
            if (!ts_node_is_null(first) && !ts_node_is_null(cbm_csharp_last_operand(first))) {
                chain.op = first;
                chain.operand = cbm_csharp_null_conditional_receiver(node);
                return chain;
            }
            node = first;
        } else if (strcmp(kind, "invocation_expression") == 0) {
            node = ts_node_child_by_field_name(node, "function", 8);
        } else if (strcmp(kind, "member_access_expression") == 0 ||
                   strcmp(kind, "element_access_expression") == 0) {
            node = ts_node_child_by_field_name(node, "expression", 10);
        } else if (strcmp(kind, "postfix_unary_expression") == 0) {
            node = cs_first_named_child(node); /* `n?.B!` */
        } else {
            break;
        }
    }
    return chain;
}

/* How tightly the operator of a binary expression binds; 0 for any other node. */
static int cs_operator_rank(const CSLSPContext *ctx, TSNode node) {
    static const struct {
        const char *text;
        int rank;
    } ranks[] = {{"??", 1},  {"||", 2}, {"&&", 3}, {"|", 4},  {"^", 5},  {"&", 6},  {"==", 7},
                 {"!=", 7},  {"<", 8},  {">", 8},  {"<=", 8}, {">=", 8}, {"<<", 9}, {">>", 9},
                 {">>>", 9}, {"+", 10}, {"-", 10}, {"*", 11}, {"/", 11}, {"%", 11}};
    TSNode op = cs_node_is(node, "binary_expression")
                    ? ts_node_child_by_field_name(node, "operator", 8)
                    : (TSNode){0};
    if (ts_node_is_null(op)) {
        return 0;
    }
    const char *text = ctx->source + ts_node_start_byte(op);
    size_t length = ts_node_end_byte(op) - ts_node_start_byte(op);
    for (size_t i = 0; i < sizeof(ranks) / sizeof(ranks[0]); i++) {
        if (strlen(ranks[i].text) == length && memcmp(ranks[i].text, text, length) == 0) {
            return ranks[i].rank;
        }
    }
    return 0;
}

/* In `a == n?.B + c` the grammar has `+` outside, and C# has `==`. The chain at the left end of
 * the binary expression `node` that begins with a weaker operator than node's, or one without
 * an operator. `deep`: also one further left, `a == n?.B + m?.C + d`. */
static cs_chain_t cs_weaker_operator_in(const CSLSPContext *ctx, TSNode node, bool deep) {
    int rank = cs_operator_rank(ctx, node);
    while (rank > 0) {
        node = ts_node_child_by_field_name(node, "left", 4);
        while (deep && cs_node_is(node, "binary_expression")) {
            node = ts_node_child_by_field_name(node, "left", 4);
        }
        cs_chain_t chain = cs_read_chain(node);
        int before = ts_node_is_null(chain.op) ? 0 : cs_operator_rank(ctx, chain.op);
        if (before > 0 && before < rank) {
            return chain;
        }
        if (before == 0 || !deep) {
            break;
        }
        node = chain.op;
    }
    return (cs_chain_t){0};
}

static bool cs_is_string(const CBMType *t) {
    return t && t->kind == CBM_TYPE_NAMED &&
           strcmp(cs_short_name(t->data.named.qualified_name), "String") == 0;
}

/* The type of a value, unknown where cs_eval_expr_type has only a guess: the left
 * side's type for an operator, the tested value's for `switch`. Of `+` one thing is
 * sure: a string on either side makes a string. `read` is what cs_eval_expr_type gave
 * for the node, NULL when it was not asked: nested calls must not read a node twice. */
static const CBMType *cs_sure_type(CSLSPContext *ctx, TSNode node, const CBMType *read);

static const CBMType *cs_sure_type_in(CSLSPContext *ctx, // NOLINT(misc-no-recursion)
                                      TSNode node, const CBMType *read) {
    bool sum = false;    /* inside a chain of `+`, going down its left sides */
    bool bottom = false; /* its leftmost side was asked for an operator that binds weaker */
    for (;;) {
        if (ctx->operand_type && ts_node_eq(node, ctx->operand)) {
            break;
        }
        cs_chain_t chain = cs_read_chain(node);
        if (!ts_node_is_null(chain.op)) { /* `a + n?.B` */
            const CBMType *last = cs_nullable_of(ctx->arena, cs_eval_receiver_type(ctx, node));
            ctx->operand = chain.operand;
            ctx->operand_type = last;
            node = chain.op;
            continue;
        }
        const char *kind = ts_node_is_null(node) ? "" : ts_node_type(node);
        if (strcmp(kind, "parenthesized_expression") == 0 ||
            strcmp(kind, "prefix_unary_expression") == 0 ||
            strcmp(kind, "postfix_unary_expression") == 0) {
            TSNode inner = cs_first_named_child(node);
            node = ts_node_is_null(inner) ? cbm_csharp_last_operand(node) : inner;
            bottom = false;
            continue;
        }
        if (strcmp(kind, "conditional_expression") == 0) {
            node = ts_node_child_by_field_name(node, "consequence", 11);
            bottom = false;
            continue;
        }
        if (strcmp(kind, "switch_expression") == 0) {
            return cbm_type_unknown();
        }
        if (strcmp(kind, "binary_expression") != 0) {
            break;
        }
        TSNode op = ts_node_child_by_field_name(node, "operator", 8);
        const char *text = ts_node_is_null(op) ? "" : cs_node_text(ctx, op);
        static const char *const sure[] = {"==", "!=", "<", ">", "<=", ">=", "&&", "||", "??"};
        size_t k = 0;
        while (k < sizeof(sure) / sizeof(sure[0]) && strcmp(sure[k], text) != 0) {
            k++;
        }
        if (k < sizeof(sure) / sizeof(sure[0])) {
            break;
        }
        if (strcmp(text, "+") != 0) {
            return cbm_type_unknown();
        }
        if (ctx->eval_depth >= CS_EVAL_MAX_DEPTH) {
            return cbm_type_unknown();
        }
        if (!bottom) {
            bottom = true;
            chain = cs_weaker_operator_in(ctx, node, true);
            if (!ts_node_is_null(chain.op)) {
                ctx->operand = chain.operand;
                ctx->operand_type = cbm_type_unknown();
                node = chain.op;
                continue;
            }
        }
        ctx->eval_depth++;
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        bool text_right = cs_is_string(cs_sure_type(ctx, right, NULL));
        ctx->eval_depth--;
        if (text_right) {
            return cbm_type_named(ctx->arena, "System.String");
        }
        sum = true;
        node = ts_node_child_by_field_name(node, "left", 4);
    }
    /* an operator has the type of its left side there, so `read` is this one's too */
    const CBMType *t = read || ts_node_is_null(node) ? read : cs_eval_expr_type(ctx, node);
    return t && (!sum || cs_is_string(t)) ? t : cbm_type_unknown();
}

static const CBMType *cs_sure_type(CSLSPContext *ctx, // NOLINT(misc-no-recursion)
                                   TSNode node, const CBMType *read) {
    const TSNode operand = ctx->operand;
    const CBMType *operand_type = ctx->operand_type;
    const CBMType *t = cs_sure_type_in(ctx, node, read);
    ctx->operand = operand;
    ctx->operand_type = operand_type;
    return t;
}

/* An operation or a `switch` that is a receiver stands in parentheses. */
static bool cs_in_parentheses(TSNode node) {
    return strcmp(ts_node_type(node), "parenthesized_expression") == 0;
}

/* The type of an argument. A lambda is a function and nothing else is said of it.
 * `TimeSpan.Zero` and `CancellationToken.None` are of the type they stand in. */
static const CBMType *cs_arg_type(CSLSPContext *ctx, TSNode value) {
    const char *kind = ts_node_type(value);
    if (strcmp(kind, "lambda_expression") == 0) {
        return cbm_type_func(ctx->arena, NULL, NULL, NULL);
    }
    const CBMType *t = cs_unwrap_nullable(cs_sure_type(ctx, value, NULL));
    if ((!t || cbm_type_is_unknown(t)) && strcmp(kind, "member_access_expression") == 0) {
        TSNode of = ts_node_child_by_field_name(value, "expression", 10);
        const char *name = ts_node_is_null(of) ? NULL : cs_node_text(ctx, of);
        if (name && cs_takes_only_itself(cs_short_name(name))) {
            return cbm_type_named(ctx->arena, cs_short_name(name));
        }
    }
    return t ? t : cbm_type_unknown();
}

/* The arguments of a call, their types read once for all the candidates. */
typedef struct {
    TSNode list;     /* null for a method group: it says nothing */
    cs_arg_t *items; /* NULL until asked for */
    int count;
    bool named; /* `M(x: 1)`: counted, not placed */
} cs_call_args_t;

static void cs_read_args(CSLSPContext *ctx, cs_call_args_t *args) {
    args->items =
        (cs_arg_t *)cbm_arena_alloc(ctx->arena, (size_t)(args->count + 1) * sizeof(*args->items));
    int n = 0;
    uint32_t children = ts_node_named_child_count(args->list);
    for (uint32_t i = 0; args->items && i < children && n < args->count; i++) {
        TSNode a = ts_node_named_child(args->list, i);
        if (strcmp(ts_node_type(a), "argument") != 0) {
            continue;
        }
        args->named |= !ts_node_is_null(ts_node_child_by_field_name(a, "name", 4));
        uint32_t parts = ts_node_named_child_count(a);
        TSNode value = parts > 0 ? ts_node_named_child(a, parts - 1) : (TSNode){0};
        args->items[n++] =
            (cs_arg_t){.type = parts > 0 ? cs_arg_type(ctx, value) : cbm_type_unknown()};
    }
    while (args->items && n < args->count) {
        args->items[n++] = (cs_arg_t){.type = cbm_type_unknown()};
    }
}

/* Can the extension `f` take the call's arguments? Its receiver is its first
 * parameter, so the call passes one more than it writes. */
static bool cs_extension_takes(CSLSPContext *ctx, const CBMRegisteredFunc *f,
                               cs_call_args_t *args) {
    if (ts_node_is_null(args->list)) {
        return true;
    }
    if (!cs_takes(f, args->count + 1)) {
        return false;
    }
    if (!args->items) {
        cs_read_args(ctx, args);
    }
    const CBMType *const *params = f->signature->data.func.param_types;
    for (int i = 0; args->items && !args->named && i < args->count && params[i + 1]; i++) {
        bool last = !params[i + 2];
        if (last && (f->flags & CBM_FUNC_FLAG_VARARG)) {
            break; /* an element or the array */
        }
        if (cs_arg_misfits(ctx, &args->items[i], params[i + 1])) {
            return false;
        }
    }
    return true;
}

/* What an extension method of the project is registered under: the namespace of its
 * class in the place of the receiver, and for the name CS_EXTENSION_MARK, its own name
 * and the simple name of its receiver's type. So no lookup of a method, and none of a
 * function, finds it, and a call asks only those that its receiver may fit. A second
 * entry, under the receiver cs_any_extension, says that one of the name exists. */
#define CS_EXTENSION_MARK "this "
static const char cs_global_namespace[] = "global::";
static const char cs_any_extension[] = "this";
enum { CS_EXTENSION_NAMES = 64 }; /* first size of the set of names */

/* The search for the extension of one call. */
typedef struct {
    const char *name;
    cs_ancestors_t up; /* the receiver's type and what it derives from */
    cs_call_args_t args;
    const CBMRegisteredFunc *best;
    int steps; /* from the receiver's type up to the one best takes */
    int idx;   /* of best, for a choice that does not hang on the order */
    bool two;  /* another one fits as well */
    const char *keys[CS_LSP_PARENT_WALK_MAX]; /* cs_extension_key of each in `up` */
} cs_extension_search_t;

/* The name to register or look up the extension `name` of the type `type_qn` by. */
static const char *cs_extension_key(CBMArena *arena, const char *name, const char *type_qn) {
    const char *type = cs_short_name(type_qn);
    return cbm_arena_sprintf(arena, CS_EXTENSION_MARK "%s %.*s", name, (int)strcspn(type, "`"),
                             type);
}

/* Is the extension `f` declared in a class called `cls`? */
static bool cs_is_extension_of(const CBMRegisteredFunc *f, const char *cls) {
    const char *dot = strrchr(f->qualified_name, '.');
    size_t len = strlen(cls);
    return dot && (size_t)(dot - f->qualified_name) > len && dot[-(ptrdiff_t)len - 1] == '.' &&
           strncmp(dot - len, cls, len) == 0;
}

/* Weigh the extensions of the namespace `ns`, or of its class `cls` only: the one
 * for the nearest ancestor of the receiver that can take the arguments. */
static void cs_weigh_extensions(CSLSPContext *ctx, cs_extension_search_t *s, const char *ns,
                                const char *cls) {
    for (int a = 0; a < s->up.count; a++) {
        int steps = s->up.steps[a];
        /* None further up is nearer, and two for one type stay two. */
        if (s->best && (steps > s->steps || (s->two && steps == s->steps))) {
            return;
        }
        CBMMethodIter it;
        cbm_registry_methods_chain(ctx->registry, ns && ns[0] ? ns : cs_global_namespace,
                                   s->keys[a], &it);
        int i;
        while (!(s->two && steps == s->steps) && (i = cbm_method_iter_next(&it)) >= 0) {
            const CBMRegisteredFunc *f = &it.reg->funcs[i];
            CBM_LSP_WORK(1);
            if ((cls && !cs_is_extension_of(f, cls)) ||
                !cs_is_one_type(
                    ctx, s->up.names[a],
                    f->signature->data.func.param_types[0]->data.named.qualified_name) ||
                !cs_extension_takes(ctx, f, &s->args)) {
                continue;
            }
            bool nearer = !s->best || steps < s->steps;
            s->two = !nearer && (s->two || strcmp(s->best->qualified_name, f->qualified_name) != 0);
            if (nearer || i < s->idx) {
                s->best = f;
                s->steps = steps;
                s->idx = i;
            }
        }
    }
}

/* Weigh what the usings give that stand in the body of the namespace `ns`, or for NULL
 * those of the file. `innermost`: `ns` is the namespace of the call. Returns whether
 * System.Linq is one of them. */
static bool cs_weigh_used_extensions(CSLSPContext *ctx, cs_extension_search_t *s, const char *ns,
                                     bool innermost) {
    bool linq = false;
    for (int i = 0; i < ctx->using_count; i++) {
        const CBMCSUsing *u = &ctx->usings[i];
        bool here =
            !ns ? u->of_file || !u->in_namespace
                : u->in_namespace && (u->scope_qn ? strcmp(u->scope_qn, ns) == 0 : innermost);
        if (!here || !u->target_qn) {
            continue;
        }
        if (u->kind == CBM_CS_USING_NAMESPACE) {
            linq = linq || strcmp(u->target_qn, "System.Linq") == 0;
            cs_weigh_extensions(ctx, s, u->target_qn, NULL);
        } else if (u->kind == CBM_CS_USING_STATIC) {
            const char *dot = strrchr(u->target_qn, '.');
            cs_weigh_extensions(
                ctx, s,
                dot ? cbm_arena_strndup(ctx->arena, u->target_qn, (size_t)(dot - u->target_qn))
                    : NULL,
                dot ? dot + 1 : u->target_qn);
        }
    }
    return linq;
}

/* Does System.Linq have an extension `name` of IEnumerable<T>? The seed has most of
 * them; the others of .NET Framework 3.5 are named here. Later ones (DistinctBy)
 * are left out: a project that has its own needs it, or it would not compile. */
static bool cs_linq_has(CSLSPContext *ctx, const char *name) {
    static const char *const others[] = {
        "AsEnumerable", "DefaultIfEmpty", "Except",    "GroupJoin",       "Intersect",
        "Join",         "LongCount",      "SkipWhile", "TakeWhile",       "SequenceEqual",
        "ThenBy",       "ToLookup",       "Union",     "ThenByDescending"};
    for (size_t i = 0; i < sizeof(others) / sizeof(others[0]); i++) {
        if (strcmp(others[i], name) == 0) {
            return true;
        }
    }
    return cbm_registry_lookup_func(
               ctx->registry, cbm_arena_sprintf(ctx->arena, "System.Linq.Enumerable.%s", name)) !=
           NULL;
}

/* Does System.Linq, whose using was met `before` the place where the search ended or
 * `beside` it, have an extension of the name that fits the receiver as well? A project
 * keeps its own copy for an old framework and leaves the choice to `#if`: what the build
 * takes is not said here. */
static bool cs_level_with_linq(CSLSPContext *ctx, const cs_extension_search_t *s, bool before,
                               bool beside) {
    if ((!before && !beside) || !cs_linq_has(ctx, s->name)) {
        return false;
    }
    int linq = cs_steps_to(ctx, &s->up, "System.Collections.Generic.IEnumerable");
    return linq >= 0 && (before || linq <= s->steps);
}

/* The project's extension method that `x.name(...)` calls on a receiver of the
 * type `type_qn`, after no instance method took the call: of those the call sees,
 * whose receiver is that type or one of its ancestors and that can take the
 * arguments, the one in the nearest place, then the one for the nearest ancestor
 * (C# 12.8.10.3). The places are the namespace of the call, the usings in its body,
 * the namespace around it and so on, at last the global namespace and the usings of
 * the file. NULL when two are left, in two classes or in two parts of a `partial`
 * one: that would be a guess.
 * The pass over a single file answers only when it has the type and its
 * ancestors: an instance method in another file comes first. */
static const CBMRegisteredFunc *cs_lookup_project_extension(CSLSPContext *ctx, const char *type_qn,
                                                            const char *name, TSNode arg_list) {
    bool nullable = strchr(type_qn, '?') != NULL; /* nothing is missing of `int?` */
    if (ctx->single_file && !nullable &&
        (!cs_lookup_type_qn(ctx, type_qn) || !cs_ancestry_known(ctx, type_qn))) {
        return NULL;
    }
    if (!cbm_registry_lookup_method(ctx->registry, cs_any_extension, name)) {
        return NULL;
    }
    cs_extension_search_t s = {.name = name,
                               .args = {.list = arg_list, .count = cs_count_args(arg_list)}};
    cs_list_ancestors(ctx, type_qn, &s.up);
    for (int a = 0; a < s.up.count; a++) {
        s.keys[a] = cs_extension_key(ctx->arena, name, s.up.names[a]);
    }
    const char *around = cs_namespace_qn(ctx);
    char *ns = cbm_arena_strdup(ctx->arena, around ? around : "");
    bool before = false; /* System.Linq */
    bool beside = false;
    bool innermost = true;
    for (char *end = ns; end && ns[0] && !s.best; innermost = false) {
        before = before || beside;
        beside = false;
        cs_weigh_extensions(ctx, &s, ns, NULL);
        if (!s.best) {
            beside = cs_weigh_used_extensions(ctx, &s, ns, innermost);
        }
        end = strrchr(ns, '.');
        if (end && !s.best) {
            *end = '\0';
        }
    }
    if (!s.best) {
        before = before || beside;
        beside = false;
        cs_weigh_extensions(ctx, &s, NULL, NULL);
    }
    if (!s.best) {
        beside = cs_weigh_used_extensions(ctx, &s, NULL, false);
    }
    return !s.best || s.two || cs_level_with_linq(ctx, &s, before, beside) ? NULL : s.best;
}

/* The extension method that `x.name(...)` calls on a receiver of the type `type`, which
 * may be a nullable one; `type_qn` names it without that. `base.M()` calls none. */
static const CBMRegisteredFunc *cs_lookup_extension(CSLSPContext *ctx, TSNode receiver,
                                                    const CBMType *type, const char *type_qn,
                                                    const char *name, TSNode arg_list) {
    if (!ctx->registry || !type_qn || !name ||
        (!ts_node_is_null(receiver) &&
         ts_node_end_byte(receiver) - ts_node_start_byte(receiver) == 4 &&
         strncmp(ctx->source + ts_node_start_byte(receiver), "base", 4) == 0)) {
        return NULL;
    }
    /* Most receivers have the type they were read with. */
    const CBMType *sure = ts_node_is_null(receiver) || !cs_in_parentheses(receiver)
                              ? type
                              : cs_sure_type(ctx, receiver, type);
    const CBMType *plain = cs_unwrap_nullable(sure);
    const char *as_base = cs_receiver_name(ctx, plain);
    if (as_base && plain != sure) {
        as_base = cbm_arena_sprintf(ctx->arena, "%s?", as_base); /* as `this int? x` has it */
    }
    const CBMRegisteredFunc *f =
        as_base ? cs_lookup_project_extension(ctx, as_base, name, arg_list) : NULL;
    return f ? f : cs_lookup_seed_extension(ctx, type_qn, name);
}

/* What an extension method is registered from. */
typedef struct {
    const char *qn;
    const char *name;
    const char *const *param_texts;
    int param_count;
    const char *param_marks;
    const char **type_params;
    const char *return_text;
    const char *bound; /* CBMDefinition.extension_bound */
    bool conditional;  /* CBMDefinition.is_conditional */
} cs_extension_def_t;

/* The type name `text` means in `scope`, kept in `arena`: the project's or the
 * seed's type, else the simple name a framework type is known by, with the number
 * of its type arguments. The mark of a nullable type is dropped. NULL when it is neither
 * (`Box<int>` where the project has only Box). */
static const char *cs_type_name_in(CBMArena *arena, CSLSPContext *scope, const char *text) {
    size_t n = text ? strlen(text) : 0;
    while (n > 0 && (text[n - 1] == ' ' || text[n - 1] == '?')) {
        n--;
    }
    if (n == 0) {
        return NULL;
    }
    char *written = cbm_arena_strndup(scope->arena, text, n);
    const char *alias = cs_predefined_alias(written);
    const char *qn = alias ? alias : cs_resolve_type_name(scope, written);
    const CBMRegisteredType *t = cs_lookup_type_qn(scope, qn);
    if (t || alias || !qn) {
        return t ? t->qualified_name : alias;
    }
    const char *name =
        cbm_csharp_arity_name(scope->arena, cs_normalize_name(scope->arena, written));
    return name ? cbm_arena_strdup(arena, cs_short_name(name)) : NULL;
}

/* Whether both names begin with the same project. */
static bool cs_same_project(const char *a, const char *b) {
    size_t n = strcspn(b, ".");
    return strncmp(a, b, n) == 0 && a[n] == '.';
}

/* The type the extension takes: as cs_type_name_in, and `int?` is another than `int`. */
static const char *cs_extension_receiver(CBMArena *arena, CSLSPContext *scope, const char *text) {
    const char *name = cs_type_name_in(arena, scope, text);
    return name && strchr(text, '?') && cs_is_value_type_name(cs_short_name(name))
               ? cbm_arena_sprintf(arena, "%s?", name)
               : name;
}

/* Register the extension `d` of a class in the namespace `ns` a second time, for the
 * lookup by receiver (CS_EXTENSION_MARK): a call without a receiver reaches it as the
 * method it is. `scope` reads the names its file writes. An extension of every type - `this object
 * o`, `this T x` without a bound - is left out: which call it answers, only the missing instance
 * method would say. So is one of an array: the element type is not compared. And so is one of a
 * library's type below `#if`: it stands in for a method that other versions of the library have,
 * and which of the two a build calls is not in the project.
 * `known` holds the names that have their cs_any_extension entry. */
static void cs_register_extension(CBMArena *arena, CBMTypeRegistry *reg, CSLSPContext *scope,
                                  const char *ns, const cs_extension_def_t *d,
                                  CBMHashTable *known) {
    if (d->param_count < 1 || !d->param_texts || !d->name) {
        return; /* a stored row may be incomplete */
    }
    const char *written = d->bound ? d->bound : d->param_texts[0];
    if (!written || !written[0] || strchr(written, '[')) {
        return;
    }
    const char *want = cs_extension_receiver(arena, scope, written);
    if (!want || strcmp(want, "System.Object") == 0 ||
        (d->conditional && !cs_same_project(want, d->qn))) {
        return;
    }
    const CBMType **params =
        (const CBMType **)cbm_arena_alloc(arena, (size_t)(d->param_count + 1) * sizeof(*params));
    const char **names =
        (const char **)cbm_arena_alloc(arena, (size_t)(d->param_count + 1) * sizeof(*names));
    const CBMType **rets = (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(*rets));
    if (!params || !names || !rets) {
        return;
    }
    for (int i = 0; i < d->param_count; i++) {
        const CBMType *own = cs_method_type_param(arena, d->type_params, d->param_texts[i]);
        const char *qn = own || i == 0 ? want : cs_type_name_in(arena, scope, d->param_texts[i]);
        params[i] = i > 0 && own ? own : qn ? cbm_type_named(arena, qn) : cbm_type_unknown();
        names[i] = i == 0 ? "this" : "";
    }
    params[d->param_count] = NULL;
    names[d->param_count] = NULL;
    const CBMType *own = cs_method_type_param(arena, d->type_params, d->return_text);
    const char *ret = own ? NULL : cs_type_name_in(arena, scope, d->return_text);
    rets[0] = own ? own : ret ? cbm_type_named(arena, ret) : cbm_type_unknown();
    rets[1] = NULL;
    CBMRegisteredFunc rf = {.qualified_name = d->qn,
                            .receiver_type =
                                ns && ns[0] ? cbm_arena_strdup(arena, ns) : cs_global_namespace,
                            .short_name = cs_extension_key(arena, d->name, want),
                            .type_param_names = d->type_params};
    cs_param_shape(&rf, d->param_marks, d->param_count);
    /* `TB AddX<TB>(this TB b)` has its receiver's type */
    if (d->bound && d->return_text && strcmp(d->return_text, d->param_texts[0]) == 0) {
        rf.flags |= CBM_FUNC_FLAG_CS_FLUENT;
    }
    rf.signature = cbm_type_func(arena, names, params, rets);
    if (!rf.signature || rf.signature->kind != CBM_TYPE_FUNC ||
        !rf.signature->data.func.param_types || !rf.signature->data.func.param_types[0]) {
        return; /* no memory for it */
    }
    cbm_registry_add_func(reg, rf);
    if (!known || !cbm_ht_has(known, d->name)) {
        if (known) {
            (void)cbm_ht_set(known, d->name, (void *)d->name);
        }
        cbm_registry_add_func(reg, (CBMRegisteredFunc){.qualified_name = rf.short_name,
                                                       .receiver_type = cs_any_extension,
                                                       .short_name = d->name});
    }
}

/* ── type AST parsing ───────────────────────────────────────────── */

const CBMType *cs_parse_type_node(CSLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return cbm_type_unknown();
    const char *kind = ts_node_type(node);

    if (strcmp(kind, "predefined_type") == 0) {
        char *t = cs_node_text(ctx, node);
        if (!t)
            return cbm_type_unknown();
        const char *aliased = cs_predefined_alias(t);
        if (aliased)
            return cbm_type_named(ctx->arena, aliased);
        return cbm_type_builtin(ctx->arena, t);
    }
    if (strcmp(kind, "nullable_type") == 0) {
        /* Recurse into the underlying. */
        TSNode inner = ts_node_child_by_field_name(node, "type", 4);
        if (ts_node_is_null(inner))
            inner = cs_first_named_child(node);
        if (ts_node_is_null(inner))
            return cbm_type_unknown();
        return cs_nullable_of(ctx->arena, cs_parse_type_node(ctx, inner));
    }
    if (strcmp(kind, "array_type") == 0) {
        TSNode inner = ts_node_child_by_field_name(node, "type", 4);
        if (ts_node_is_null(inner))
            inner = cs_first_named_child(node);
        const CBMType *elem = cs_parse_type_node(ctx, inner);
        return cbm_type_template(ctx->arena, "System.Array", (const CBMType *[]){elem, NULL}, 1);
    }
    if (strcmp(kind, "pointer_type") == 0) {
        TSNode inner = ts_node_child_by_field_name(node, "type", 4);
        if (ts_node_is_null(inner))
            inner = cs_first_named_child(node);
        return cs_parse_type_node(ctx, inner);
    }
    if (strcmp(kind, "tuple_type") == 0) {
        /* Build a TUPLE of element types. */
        uint32_t nc = ts_node_child_count(node);
        const CBMType **elems =
            (const CBMType **)cbm_arena_alloc(ctx->arena, (size_t)(nc + 1) * sizeof(*elems));
        if (!elems)
            return cbm_type_unknown();
        int count = 0;
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(node, i);
            if (ts_node_is_null(c) || !ts_node_is_named(c))
                continue;
            const char *ck = ts_node_type(c);
            if (strcmp(ck, "tuple_element") != 0)
                continue;
            TSNode te = ts_node_child_by_field_name(c, "type", 4);
            if (ts_node_is_null(te))
                te = cs_first_named_child(c);
            elems[count++] = cs_parse_type_node(ctx, te);
        }
        return cbm_type_tuple(ctx->arena, elems, count);
    }
    if (strcmp(kind, "generic_name") == 0) {
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        if (ts_node_is_null(name_node))
            name_node = cs_child_named_kind(node, "identifier");
        TSNode args_node = ts_node_child_by_field_name(node, "type_arguments", 14);
        if (ts_node_is_null(args_node))
            args_node = cs_child_named_kind(node, "type_argument_list");
        if (ts_node_is_null(name_node))
            return cbm_type_unknown();
        char *raw = cs_node_text(ctx, ts_node_is_null(args_node) ? name_node : node);
        if (!raw)
            return cbm_type_unknown();
        const char *resolved = cs_resolve_type_name(ctx, raw);
        if (!resolved)
            return cbm_type_unknown();

        if (ts_node_is_null(args_node)) {
            return cbm_type_named(ctx->arena, resolved);
        }
        /* Parse args. */
        uint32_t nc = ts_node_child_count(args_node);
        const CBMType **args =
            (const CBMType **)cbm_arena_alloc(ctx->arena, (size_t)(nc + 1) * sizeof(*args));
        if (!args)
            return cbm_type_named(ctx->arena, resolved);
        int count = 0;
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(args_node, i);
            if (ts_node_is_null(c) || !ts_node_is_named(c))
                continue;
            args[count++] = cs_parse_type_node(ctx, c);
        }
        args[count] = NULL;
        return cbm_type_template(ctx->arena, resolved, args, count);
    }
    if (strcmp(kind, "qualified_name") == 0 || strcmp(kind, "identifier") == 0 ||
        strcmp(kind, "alias_qualified_name") == 0 || strcmp(kind, "name") == 0) {
        char *t = cs_node_text(ctx, node);
        if (!t)
            return cbm_type_unknown();
        const char *resolved = cs_resolve_type_name(ctx, t);
        if (!resolved)
            return cbm_type_unknown();
        const char *pre = cs_predefined_alias(resolved);
        if (pre)
            return cbm_type_named(ctx->arena, pre);
        return cbm_type_named(ctx->arena, resolved);
    }
    if (strcmp(kind, "ref_type") == 0) {
        TSNode inner = ts_node_child_by_field_name(node, "type", 4);
        if (ts_node_is_null(inner))
            inner = cs_first_named_child(node);
        const CBMType *t = cs_parse_type_node(ctx, inner);
        return cbm_type_reference(ctx->arena, t);
    }
    if (strcmp(kind, "implicit_type") == 0 || strcmp(kind, "var") == 0) {
        return cbm_type_unknown();
    }
    /* Fallback: read raw text + resolve. */
    char *t = cs_node_text(ctx, node);
    if (!t)
        return cbm_type_unknown();
    const char *resolved = cs_resolve_type_name(ctx, t);
    if (!resolved)
        return cbm_type_unknown();
    const char *pre = cs_predefined_alias(resolved);
    if (pre)
        return cbm_type_named(ctx->arena, pre);
    return cbm_type_named(ctx->arena, resolved);
}

/* ── expression evaluation ──────────────────────────────────────── */

static const CBMType *cs_unwrap_task(CSLSPContext *ctx, const CBMType *t) {
    (void)ctx;
    if (!t)
        return cbm_type_unknown();
    if (t->kind == CBM_TYPE_TEMPLATE) {
        const char *n = t->data.template_type.template_name;
        if (n && (strcmp(n, "System.Threading.Tasks.Task") == 0 ||
                  strcmp(n, "System.Threading.Tasks.ValueTask") == 0)) {
            if (t->data.template_type.template_args && t->data.template_type.template_args[0]) {
                return t->data.template_type.template_args[0];
            }
        }
    }
    if (t->kind == CBM_TYPE_NAMED) {
        const char *qn = t->data.named.qualified_name;
        if (qn && (strcmp(qn, "System.Threading.Tasks.Task") == 0 ||
                   strcmp(qn, "System.Threading.Tasks.ValueTask") == 0)) {
            return cbm_type_unknown();
        }
    }
    return t;
}

/* Is `name` a framework type that `?` makes another type: a value type, as far as its
 * simple name is known here? */
static bool cs_is_value_type_name(const char *name) {
    static const char *const names[] = {
        "Int32",   "UInt32",   "Int64",    "UInt64",         "Int16",
        "UInt16",  "Byte",     "SByte",    "Single",         "Double",
        "Decimal", "Boolean",  "Char",     "IntPtr",         "UIntPtr",
        "Guid",    "DateTime", "TimeSpan", "DateTimeOffset", "CancellationToken"};
    for (size_t i = 0; name && i < sizeof(names) / sizeof(names[0]); i++) {
        if (strcmp(names[i], name) == 0) {
            return true;
        }
    }
    return false;
}

/* `T?`: Nullable<T> for a value type known as one, T itself for every other. */
static const CBMType *cs_nullable_of(CBMArena *arena, const CBMType *t) {
    if (!t || t->kind != CBM_TYPE_NAMED ||
        !cs_is_value_type_name(cs_short_name(t->data.named.qualified_name))) {
        return t;
    }
    const CBMType *args[] = {t};
    return cbm_type_template(arena, "System.Nullable", args, 1);
}

static const CBMType *cs_unwrap_nullable(const CBMType *t) {
    if (!t)
        return t;
    if (t->kind == CBM_TYPE_TEMPLATE) {
        const char *n = t->data.template_type.template_name;
        if (n && strcmp(n, "System.Nullable") == 0) {
            if (t->data.template_type.template_args && t->data.template_type.template_args[0]) {
                return t->data.template_type.template_args[0];
            }
        }
    }
    return t;
}

/* The receiver and the name of `x.M` or `x?.M`; either may be null. True for `x?.M`, whose
 * receiver is a value: reading its text as the name of a type is wrong, and for every link
 * of a long chain it costs a copy of the whole text before it, several times. */
static bool cs_access_parts(TSNode access, TSNode *receiver, TSNode *name) {
    bool conditional = strcmp(ts_node_type(access), "conditional_access_expression") == 0;
    *receiver = conditional ? cbm_csharp_null_conditional_receiver(access)
                            : ts_node_child_by_field_name(access, "expression", 10);
    if (ts_node_is_null(*receiver)) {
        *receiver = cs_first_named_child(access);
    }
    if (conditional) {
        TSNode binding = cs_child_named_kind(access, "member_binding_expression"); /* not `x?[i]` */
        *name =
            ts_node_is_null(binding) ? binding : ts_node_child_by_field_name(binding, "name", 4);
        return true;
    }
    *name = ts_node_child_by_field_name(access, "name", 4);
    uint32_t count = ts_node_is_null(*name) ? ts_node_child_count(access) : 0;
    for (uint32_t i = 0; i < count; i++) {
        TSNode c = ts_node_child(access, i);
        if (cs_node_is(c, "identifier") || cs_node_is(c, "generic_name")) {
            *name = c;
        }
    }
    return false;
}

/* The type of the operator a chain begins with, `type` being the chain's own. */
static const CBMType *cs_eval_operator_before(CSLSPContext *ctx, const cs_chain_t *chain,
                                              const CBMType *type) {
    const TSNode operand = ctx->operand;
    const CBMType *operand_type = ctx->operand_type;
    ctx->operand = chain->operand;
    ctx->operand_type = type;
    const CBMType *t = cs_eval_expr_type(ctx, chain->op);
    ctx->operand = operand;
    ctx->operand_type = operand_type;
    return t;
}

/* The type of the value of `node`, whose last member has the type `t`. */
static const CBMType *cs_value_of_chain(CSLSPContext *ctx, TSNode node, const CBMType *t) {
    cs_chain_t chain = cs_read_chain(node);
    if (!chain.conditional) {
        return t;
    }
    t = t ? cs_nullable_of(ctx->arena, t) : cbm_type_unknown();
    return ts_node_is_null(chain.op) ? t : cs_eval_operator_before(ctx, &chain, t);
}

/* The type of `x` in `x.M`. In `a?.B.M` the member is asked of B's own type: where `a`
 * is null, nothing after it is read. */
static const CBMType *cs_eval_receiver_type(CSLSPContext *ctx, TSNode node) {
    ctx->eval_receiver = true;
    return cs_eval_expr_type(ctx, node);
}

/* The type of `x[i]` or `x?[i]`: the value type of a dictionary, else the element type. */
static const CBMType *cs_eval_element_type(CSLSPContext *ctx, TSNode node) {
    TSNode obj;
    TSNode name;
    (void)cs_access_parts(node, &obj, &name);
    const CBMType *recv = ts_node_is_null(obj) ? NULL : cs_eval_receiver_type(ctx, obj);
    const CBMType *const *args =
        recv && recv->kind == CBM_TYPE_TEMPLATE ? recv->data.template_type.template_args : NULL;
    if (!args || !args[0]) {
        return cbm_type_unknown();
    }
    return args[1] ? args[1] : args[0];
}

const CBMType *cs_eval_expr_type(CSLSPContext *ctx, TSNode node) {
    bool receiver = ctx->eval_receiver;
    ctx->eval_receiver = false;
    if (ctx->operand_type && ts_node_eq(node, ctx->operand)) {
        return ctx->operand_type;
    }
    if (ts_node_is_null(node) || ctx->eval_depth >= CS_EVAL_MAX_DEPTH) {
        return cbm_type_unknown();
    }
    ctx->eval_depth++;
    const CBMType *result = cbm_type_unknown();
    const char *kind = ts_node_type(node);

    if (strcmp(kind, "identifier") == 0) {
        result = cs_eval_identifier_type(ctx, node);
    } else if (strcmp(kind, "this_expression") == 0 || strcmp(kind, "this") == 0) {
        if (ctx->enclosing_class_qn) {
            result = cbm_type_named(ctx->arena, ctx->enclosing_class_qn);
        }
    } else if (strcmp(kind, "base_expression") == 0 || strcmp(kind, "base") == 0) {
        if (ctx->enclosing_base_qn) {
            result = cbm_type_named(ctx->arena, ctx->enclosing_base_qn);
        }
    } else if (strcmp(kind, "invocation_expression") == 0) {
        result = cs_eval_invocation_type(ctx, node);
    } else if (strcmp(kind, "conditional_access_expression") == 0 &&
               !ts_node_is_null(cs_child_named_kind(node, "element_binding_expression"))) {
        result = cs_eval_element_type(ctx, node);
    } else if (strcmp(kind, "member_access_expression") == 0 ||
               strcmp(kind, "conditional_access_expression") == 0) {
        result = cs_eval_member_access_type(ctx, node);
    } else if (strcmp(kind, "object_creation_expression") == 0 ||
               strcmp(kind, "implicit_object_creation_expression") == 0) {
        result = cs_eval_object_creation_type(ctx, node);
    } else if (strcmp(kind, "string_literal") == 0 ||
               strcmp(kind, "verbatim_string_literal") == 0 ||
               strcmp(kind, "interpolated_string_expression") == 0 ||
               strcmp(kind, "raw_string_literal") == 0) {
        result = cbm_type_named(ctx->arena, "System.String");
    } else if (strcmp(kind, "character_literal") == 0) {
        result = cbm_type_named(ctx->arena, "System.Char");
    } else if (strcmp(kind, "integer_literal") == 0) {
        result = cbm_type_named(ctx->arena, "System.Int32");
    } else if (strcmp(kind, "real_literal") == 0) {
        result = cbm_type_named(ctx->arena, "System.Double");
    } else if (strcmp(kind, "boolean_literal") == 0) {
        result = cbm_type_named(ctx->arena, "System.Boolean");
    } else if (strcmp(kind, "null_literal") == 0) {
        result = cbm_type_unknown();
    } else if (strcmp(kind, "parenthesized_expression") == 0) {
        TSNode c = cs_first_named_child(node);
        if (!ts_node_is_null(c))
            result = cs_eval_expr_type(ctx, c);
    } else if (strcmp(kind, "cast_expression") == 0) {
        TSNode tnode = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(tnode))
            result = cs_parse_type_node(ctx, tnode);
    } else if (strcmp(kind, "as_expression") == 0) {
        /* x as T → T */
        TSNode rhs = ts_node_child_by_field_name(node, "right", 5);
        if (ts_node_is_null(rhs)) {
            uint32_t nc = ts_node_child_count(node);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode c = ts_node_child(node, i);
                if (!ts_node_is_null(c) && ts_node_is_named(c))
                    rhs = c;
            }
        }
        if (!ts_node_is_null(rhs))
            result = cs_parse_type_node(ctx, rhs);
    } else if (strcmp(kind, "is_expression") == 0 || strcmp(kind, "is_pattern_expression") == 0) {
        result = cbm_type_named(ctx->arena, "System.Boolean");
    } else if (strcmp(kind, "await_expression") == 0) {
        TSNode inner = cbm_csharp_last_operand(node);
        if (!ts_node_is_null(inner)) {
            const CBMType *t = cs_eval_expr_type(ctx, inner);
            result = cs_unwrap_task(ctx, t);
        }
    } else if (strcmp(kind, "binary_expression") == 0 ||
               strcmp(kind, "prefix_unary_expression") == 0 ||
               strcmp(kind, "postfix_unary_expression") == 0) {
        /* Best-effort: take left's type. For comparisons, return Boolean. */
        TSNode op = ts_node_child_by_field_name(node, "operator", 8);
        char *opt = ts_node_is_null(op) ? NULL : cs_node_text(ctx, op);
        if (opt && (strcmp(opt, "==") == 0 || strcmp(opt, "!=") == 0 || strcmp(opt, "<") == 0 ||
                    strcmp(opt, ">") == 0 || strcmp(opt, "<=") == 0 || strcmp(opt, ">=") == 0 ||
                    strcmp(opt, "&&") == 0 || strcmp(opt, "||") == 0 || strcmp(opt, "!") == 0)) {
            result = cbm_type_named(ctx->arena, "System.Boolean");
        } else {
            TSNode left = ts_node_child_by_field_name(node, "left", 4);
            cs_chain_t weaker = cs_weaker_operator_in(ctx, node, false);
            if (ts_node_is_null(left))
                left = cs_first_named_child(node);
            if (ts_node_is_null(left))
                left = cbm_csharp_last_operand(node); /* `-this` */
            if (!ts_node_is_null(weaker.op)) {
                result = cs_eval_operator_before(ctx, &weaker, cbm_type_unknown());
            } else if (strcmp(kind, "postfix_unary_expression") == 0) {
                result = cs_eval_receiver_type(ctx, left); /* `n?.B!` is in the chain */
            } else if (!ts_node_is_null(left)) {
                result = cs_eval_expr_type(ctx, left);
            }
            /* `a ?? b` is null only when b can be */
            if (opt && strcmp(opt, "??") == 0 && cs_unwrap_nullable(result) != result) {
                TSNode right = ts_node_child_by_field_name(node, "right", 5);
                const CBMType *other =
                    ts_node_is_null(right) ? NULL : cs_eval_expr_type(ctx, right);
                result = cs_unwrap_nullable(other) == other ? cs_unwrap_nullable(result) : result;
            }
        }
    } else if (strcmp(kind, "assignment_expression") == 0) {
        TSNode rhs = ts_node_child_by_field_name(node, "right", 5);
        if (!ts_node_is_null(rhs))
            result = cs_eval_expr_type(ctx, rhs);
    } else if (strcmp(kind, "conditional_expression") == 0 ||
               strcmp(kind, "switch_expression") == 0) {
        /* a ? b : c → take b's type. */
        TSNode b = ts_node_child_by_field_name(node, "consequence", 11);
        if (ts_node_is_null(b))
            b = ts_node_child_by_field_name(node, "alternative", 11);
        if (ts_node_is_null(b)) {
            uint32_t nc = ts_node_child_count(node);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode c = ts_node_child(node, i);
                if (!ts_node_is_null(c) && ts_node_is_named(c)) {
                    const CBMType *t = cs_eval_expr_type(ctx, c);
                    if (t && t->kind != CBM_TYPE_UNKNOWN) {
                        result = t;
                        break;
                    }
                }
            }
        } else {
            result = cs_eval_expr_type(ctx, b);
        }
    } else if (strcmp(kind, "tuple_expression") == 0) {
        /* (a, b) -> tuple of element types. */
        uint32_t nc = ts_node_child_count(node);
        const CBMType **elems =
            (const CBMType **)cbm_arena_alloc(ctx->arena, (size_t)(nc + 1) * sizeof(*elems));
        if (!elems) {
            ctx->eval_depth--;
            return cbm_type_unknown();
        }
        int count = 0;
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(node, i);
            if (ts_node_is_null(c) || !ts_node_is_named(c))
                continue;
            elems[count++] = cs_eval_expr_type(ctx, c);
        }
        elems[count] = NULL;
        result = cbm_type_tuple(ctx->arena, elems, count);
    } else if (strcmp(kind, "lambda_expression") == 0 ||
               strcmp(kind, "anonymous_method_expression") == 0) {
        /* We approximate the lambda's type as System.Func<TR>; we don't
         * walk the body here. */
        result = cbm_type_unknown();
    } else if (strcmp(kind, "typeof_expression") == 0) {
        result = cbm_type_named(ctx->arena, "System.Type");
    } else if (strcmp(kind, "nameof_expression") == 0) {
        result = cbm_type_named(ctx->arena, "System.String");
    } else if (strcmp(kind, "default_expression") == 0) {
        TSNode tnode = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(tnode))
            result = cs_parse_type_node(ctx, tnode);
    } else if (strcmp(kind, "element_access_expression") == 0) {
        result = cs_eval_element_type(ctx, node);
    } else if (strcmp(kind, "checked_expression") == 0 ||
               strcmp(kind, "unchecked_expression") == 0) {
        TSNode c = cs_first_named_child(node);
        if (!ts_node_is_null(c))
            result = cs_eval_expr_type(ctx, c);
    } else if (strcmp(kind, "array_creation_expression") == 0) {
        TSNode tnode = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(tnode)) {
            const CBMType *elem = cs_parse_type_node(ctx, tnode);
            result =
                cbm_type_template(ctx->arena, "System.Array", (const CBMType *[]){elem, NULL}, 1);
        }
    } else if (strcmp(kind, "implicit_array_creation_expression") == 0) {
        result = cbm_type_template(ctx->arena, "System.Array",
                                   (const CBMType *[]){cbm_type_unknown(), NULL}, 1);
    }

    ctx->eval_depth--;
    if (!receiver) {
        result = cs_value_of_chain(ctx, node, result);
    }
    return result ? result : cbm_type_unknown();
}

/* ── variables and members ──────────────────────────────────────── */

/* The type of the member `name` of `type_qn`: its own, one another part of the
 * type declares, then one of its bases. NULL when none has it. */
static const CBMType *cs_type_member(CSLSPContext *ctx, const char *type_qn, const char *name) {
    const char *walk[CS_LSP_PARENT_WALK_MAX] = {type_qn};
    int count = 1;
    for (int at = 0; at < count; at++) {
        const CBMRegisteredType *parts[CS_LSP_PARENT_WALK_MAX + 1] = {
            cs_lookup_type_qn(ctx, walk[at])};
        if (!parts[0]) {
            continue;
        }
        int n = 1 + cs_namespace_twins(ctx, parts[0], parts + 1, CS_LSP_PARENT_WALK_MAX);
        for (int p = 0; p < n; p++) {
            for (int i = 0; parts[p]->field_names && parts[p]->field_names[i]; i++) {
                if (strcmp(parts[p]->field_names[i], name) == 0) {
                    return parts[p]->field_types && parts[p]->field_types[i]
                               ? parts[p]->field_types[i]
                               : cbm_type_unknown();
                }
            }
        }
        for (int p = 0; p < n; p++) {
            const char **bases = parts[p]->embedded_types;
            for (int i = 0; bases && bases[i] && count < CS_LSP_PARENT_WALK_MAX; i++) {
                bool seen = false;
                for (int w = 0; w < count && !seen; w++) {
                    seen = strcmp(walk[w], bases[i]) == 0;
                }
                if (!seen) {
                    walk[count++] = bases[i];
                }
            }
        }
    }
    return NULL;
}

/* The type of the simple name `name` as a variable or a member, in the order
 * C# looks one up: the function's own names, then for each type around it the
 * types nested in it and its members with those it inherits. NULL when none of
 * them has the name; the type of one that has it may still be unknown. */
static const CBMType *cs_variable_type(CSLSPContext *ctx, const char *name) {
    const CBMType *local = cbm_scope_lookup(ctx->current_scope, name);
    if (local && local->kind != CBM_TYPE_UNKNOWN) {
        return local;
    }
    if (cbm_scope_contains(ctx->current_scope, name)) {
        return cbm_type_unknown();
    }
    char *cls =
        ctx->enclosing_class_qn ? cbm_arena_strdup(ctx->arena, ctx->enclosing_class_qn) : NULL;
    for (size_t len = cls ? strlen(cls) : 0; len > 0; len = cs_outer_type_len(ctx, cls, len)) {
        cls[len] = '\0';
        if (cs_lookup_type_qn(ctx, cs_probe_qn(ctx, cls, len, name))) {
            return NULL;
        }
        const CBMType *member = cs_type_member(ctx, cls, name);
        if (member) {
            return member;
        }
        /* A base that is not known may have a member of that name. */
        if (!cs_ancestry_known(ctx, cls)) {
            return NULL;
        }
    }
    return NULL;
}

/* Whether the receiver `text` (`x`, `x.y`) starts with a variable or a member
 * whose type is known. C# reads a simple name as one of these before it reads
 * it as a type: `Library.Get()` calls through the property Library, though a
 * class Library exists. */
static bool cs_starts_with_variable(CSLSPContext *ctx, const char *text) {
    size_t len = strcspn(text, ".");
    if (len == 0 || strcspn(text, "()<>[]?:! \t\r\n\"") < len) {
        return false;
    }
    const char *head = cbm_arena_strndup(ctx->arena, text, len);
    const CBMType *t = head ? cs_variable_type(ctx, head) : NULL;
    return t && t->kind != CBM_TYPE_UNKNOWN;
}

/* ── identifier resolution ──────────────────────────────────────── */

static const CBMType *cs_eval_identifier_type(CSLSPContext *ctx, TSNode node) {
    char *name = cs_node_text(ctx, node);
    if (!name)
        return cbm_type_unknown();

    const CBMType *variable = cs_variable_type(ctx, name);
    if (variable)
        return variable;

    /* Predefined alias: e.g. `int.Parse(...)` — but that's parsed as a
     * predefined_type, not identifier. Still: handle bare type names. */
    const char *resolved = cs_resolve_type_name(ctx, name);
    if (resolved) {
        const CBMRegisteredType *rt = cs_lookup_type_qn(ctx, resolved);
        if (rt)
            return cbm_type_named(ctx->arena, rt->qualified_name);
    }

    return cbm_type_unknown();
}

/* ── invocation ─────────────────────────────────────────────────── */

static int cs_count_args(TSNode args_node) {
    if (ts_node_is_null(args_node))
        return 0;
    int count = 0;
    uint32_t nc = ts_node_child_count(args_node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(args_node, i);
        if (!ts_node_is_null(c) && ts_node_is_named(c)) {
            const char *k = ts_node_type(c);
            if (strcmp(k, "argument") == 0)
                count++;
        }
    }
    return count;
}

/* The method's own type parameter a declared return type spells, as a type
 * parameter, or NULL: `text` is exactly one of `names` (a trailing `?`
 * allowed). Registered so, `T Get<T>()` returns no class that happens to be
 * called T, and `Other.TItem Get<TItem>()` keeps its class (#3457). */
static const CBMType *cs_method_type_param(CBMArena *arena, const char *const *names,
                                           const char *text) {
    if (!names || !text)
        return NULL;
    while (*text == ' ' || *text == ':')
        text++;
    size_t n = strlen(text);
    while (n > 0 && (text[n - 1] == ' ' || text[n - 1] == '?'))
        n--;
    for (int i = 0; names[i]; i++) {
        if (strlen(names[i]) == n && strncmp(names[i], text, n) == 0)
            return cbm_type_type_param(arena, names[i]);
    }
    return NULL;
}

/* A method's own type parameters in its declared return type, replaced by the
 * type arguments the call writes (`T Get<T>()` called `Get<Widget>()` returns
 * Widget, #3457). `name` is the callee's name node. Without one written
 * argument per parameter the return type stays as declared. */
static const CBMType *cs_apply_method_type_args(CSLSPContext *ctx, const CBMRegisteredFunc *f,
                                                TSNode name, const CBMType *ret) {
    if (!f->type_param_names || ts_node_is_null(name) ||
        strcmp(ts_node_type(name), "generic_name") != 0)
        return ret;
    TSNode list = cs_child_named_kind(name, "type_argument_list");
    if (ts_node_is_null(list))
        return ret;
    int want = 0;
    while (f->type_param_names[want])
        want++;
    if ((int)ts_node_named_child_count(list) != want)
        return ret;
    const CBMType **args =
        (const CBMType **)cbm_arena_alloc(ctx->arena, (size_t)(want + 1) * sizeof(*args));
    if (!args)
        return ret;
    for (int i = 0; i < want; i++) {
        args[i] = cs_parse_type_node(ctx, ts_node_named_child(list, (uint32_t)i));
    }
    args[want] = NULL;
    return cs_substitute_type_params(ctx->arena, ret, f->type_param_names, args);
}

static const CBMType *cs_eval_invocation_type(CSLSPContext *ctx, TSNode call) {
    TSNode fn = ts_node_child_by_field_name(call, "function", 8);
    if (ts_node_is_null(fn)) {
        /* tree-sitter sometimes uses "expression" instead of "function". */
        uint32_t nc = ts_node_child_count(call);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(call, i);
            if (!ts_node_is_null(c) && ts_node_is_named(c)) {
                const char *k = ts_node_type(c);
                if (strcmp(k, "argument_list") == 0)
                    continue;
                fn = c;
                break;
            }
        }
    }
    if (ts_node_is_null(fn))
        return cbm_type_unknown();
    const char *fk = ts_node_type(fn);

    /* Member call: `recv.Method` or `recv?.Method`. */
    if (strcmp(fk, "member_access_expression") == 0 ||
        strcmp(fk, "conditional_access_expression") == 0) {
        TSNode recv;
        TSNode name;
        bool conditional = cs_access_parts(fn, &recv, &name);
        if (ts_node_is_null(name))
            return cbm_type_unknown();
        char *mname = cs_node_text(ctx, name);
        if (!mname)
            return cbm_type_unknown();
        char *bare_name = cs_strip_generic_args(ctx->arena, mname);

        const CBMType *recv_type = cbm_type_unknown();
        if (!ts_node_is_null(recv))
            recv_type = cs_eval_receiver_type(ctx, recv);
        const CBMType *written_type = recv_type;
        recv_type = cs_unwrap_nullable(recv_type);
        if (conditional)
            written_type = recv_type; /* `x?.M()` calls on the value, not on `int?` */

        const char *type_qn = NULL;
        if (recv_type && recv_type->kind == CBM_TYPE_NAMED) {
            type_qn = recv_type->data.named.qualified_name;
        } else if (recv_type && recv_type->kind == CBM_TYPE_TEMPLATE) {
            type_qn = recv_type->data.template_type.template_name;
        }
        if (!type_qn)
            return cbm_type_unknown();

        int outer_args = ctx->call_args;
        ctx->call_args = cs_count_args(ts_node_child_by_field_name(call, "arguments", 9)) + 1;
        const CBMRegisteredFunc *f = cs_lookup_method(ctx, type_qn, bare_name);
        ctx->call_args = outer_args;
        if (!f)
            f = cs_lookup_extension(ctx, recv, written_type, type_qn, bare_name,
                                    cs_child_named_kind(call, "argument_list"));
        /* None fits, and no base is unknown: what the parse has of the
         * parameters is then not all. */
        if (!f && cs_ancestry_known(ctx, type_qn)) {
            ctx->call_args = 0;
            f = cs_lookup_method(ctx, type_qn, bare_name);
            ctx->call_args = outer_args;
        }
        if (!f || !f->signature)
            return cbm_type_unknown();
        if (f->signature->kind == CBM_TYPE_FUNC && f->signature->data.func.return_types &&
            f->signature->data.func.return_types[0]) {
            /* The method's own type arguments first: its parameters shadow the
             * class's of the same name (`class Box<T> { T Get<T>() }`). */
            if (f->flags & CBM_FUNC_FLAG_CS_FLUENT)
                return recv_type;
            const CBMType *ret =
                cs_apply_method_type_args(ctx, f, name, f->signature->data.func.return_types[0]);
            /* If receiver is templated and method's return type contains type
             * parameters, substitute. */
            if (recv_type && recv_type->kind == CBM_TYPE_TEMPLATE) {
                const CBMRegisteredType *rt = cs_lookup_type_qn(ctx, type_qn);
                bool shadowed = false;
                for (int i = 0; rt && rt->type_param_names && rt->type_param_names[i] && !shadowed;
                     i++) {
                    shadowed = cs_method_type_param(ctx->arena, f->type_param_names,
                                                    rt->type_param_names[i]) != NULL;
                }
                if (rt && rt->type_param_names && recv_type->data.template_type.template_args &&
                    !shadowed) {
                    ret = cs_substitute_type_params(ctx->arena, ret, rt->type_param_names,
                                                    recv_type->data.template_type.template_args);
                }
            }
            return ret;
        }
        return cbm_type_unknown();
    }

    /* Bare invocation: `Method(args)`. */
    if (strcmp(fk, "identifier") == 0 || strcmp(fk, "generic_name") == 0) {
        char *fname = cs_node_text(ctx, fn);
        if (!fname)
            return cbm_type_unknown();
        char *bare = cs_strip_generic_args(ctx->arena, fname);

        /* Contextual keywords that tree-sitter parses as invocation
         * expressions but the C# language treats specially. */
        if (strcmp(bare, "nameof") == 0) {
            return cbm_type_named(ctx->arena, "System.String");
        }
        if (strcmp(bare, "typeof") == 0) {
            return cbm_type_named(ctx->arena, "System.Type");
        }

        /* Try enclosing class member. */
        {
            const CBMRegisteredFunc *f = cs_lookup_bare_call(ctx, call, bare, NULL);
            if (f && f->signature && f->signature->kind == CBM_TYPE_FUNC &&
                f->signature->data.func.return_types && f->signature->data.func.return_types[0]) {
                return cs_apply_method_type_args(ctx, f, fn,
                                                 f->signature->data.func.return_types[0]);
            }
        }
        /* Try free function in current namespace / using static targets. */
        const char *ns = cs_namespace_qn(ctx);
        if (ns && *ns) {
            const char *qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ns, bare);
            const CBMRegisteredFunc *f = cbm_registry_lookup_func(ctx->registry, qn);
            if (f && f->signature && f->signature->data.func.return_types &&
                f->signature->data.func.return_types[0]) {
                return cs_apply_method_type_args(ctx, f, fn,
                                                 f->signature->data.func.return_types[0]);
            }
        }
        bool ambiguous = false;
        const CBMRegisteredFunc *f = cs_lookup_using_static_method(ctx, bare, &ambiguous);
        if (ambiguous)
            return cbm_type_unknown();
        if (f && f->signature && f->signature->data.func.return_types &&
            f->signature->data.func.return_types[0]) {
            return cs_apply_method_type_args(ctx, f, fn, f->signature->data.func.return_types[0]);
        }
    }

    return cbm_type_unknown();
}

/* ── member access (no invocation) ──────────────────────────────── */

static const CBMType *cs_eval_member_access_type(CSLSPContext *ctx, TSNode node) {
    TSNode obj;
    TSNode name;
    bool conditional = cs_access_parts(node, &obj, &name);
    if (ts_node_is_null(obj) || ts_node_is_null(name))
        return cbm_type_unknown();
    char *fname = cs_node_text(ctx, name);
    if (!fname)
        return cbm_type_unknown();
    fname = cs_strip_generic_args(ctx->arena, fname);

    /* If obj is a type identifier → static member access */
    char *obj_text = conditional ? NULL : cs_node_text(ctx, obj);
    if (obj_text && !cs_starts_with_variable(ctx, obj_text)) {
        const char *type_qn = cs_resolve_type_name(ctx, obj_text);
        if (type_qn && cs_lookup_type_qn(ctx, type_qn)) {
            const CBMRegisteredType *rt = cs_lookup_type_qn(ctx, type_qn);
            if (rt && rt->field_names) {
                for (int i = 0; rt->field_names[i]; i++) {
                    if (strcmp(rt->field_names[i], fname) == 0) {
                        if (rt->field_types && rt->field_types[i])
                            return rt->field_types[i];
                    }
                }
            }
            /* Try as method (returns its return type, which is what
             * `Math.Sqrt(...)` would propagate via invocation). */
            const CBMRegisteredFunc *f = cs_lookup_method(ctx, type_qn, fname);
            if (f && f->signature && f->signature->kind == CBM_TYPE_FUNC &&
                f->signature->data.func.return_types && f->signature->data.func.return_types[0]) {
                return f->signature->data.func.return_types[0];
            }
        }
    }

    const CBMType *recv = cs_eval_receiver_type(ctx, obj);
    recv = cs_unwrap_nullable(recv);
    if (!recv)
        return cbm_type_unknown();

    const char *type_qn = NULL;
    if (recv->kind == CBM_TYPE_NAMED) {
        type_qn = recv->data.named.qualified_name;
    } else if (recv->kind == CBM_TYPE_TEMPLATE) {
        type_qn = recv->data.template_type.template_name;
    }
    if (!type_qn)
        return cbm_type_unknown();
    const CBMRegisteredType *rt = cs_lookup_type_qn(ctx, type_qn);
    /* Walk the receiver type and its base types (BFS, bounded) so inherited
     * cross-file fields and properties resolve too (#3457). */
    const char *f_frontier[CS_LSP_PARENT_WALK_MAX];
    int f_count = 0;
    f_frontier[f_count++] = type_qn;
    for (int fi = 0; fi < f_count; fi++) {
        const CBMRegisteredType *cur = cs_lookup_type_qn(ctx, f_frontier[fi]);
        if (!cur) {
            continue;
        }
        if (cur->field_names && cur->field_types) {
            for (int i = 0; cur->field_names[i]; i++) {
                if (strcmp(cur->field_names[i], fname) == 0 && cur->field_types[i]) {
                    const CBMType *ft = cur->field_types[i];
                    if (fi == 0 && recv->kind == CBM_TYPE_TEMPLATE && cur->type_param_names &&
                        recv->data.template_type.template_args) {
                        return cs_substitute_type_params(ctx->arena, ft, cur->type_param_names,
                                                         recv->data.template_type.template_args);
                    }
                    return ft;
                }
            }
        }
        if (cur->embedded_types) {
            for (int e = 0; cur->embedded_types[e] && f_count < CS_LSP_PARENT_WALK_MAX; e++) {
                /* In the pass over a single file a base is as written. Else it
                 * is bound, or no type is known for it. */
                const char *parent = cur->embedded_types[e];
                if (ctx->single_file && !cs_lookup_type_qn(ctx, parent)) {
                    parent = cs_resolve_type_name(ctx, parent);
                }
                if (!parent) {
                    continue;
                }
                bool seen = false;
                for (int k = 0; k < f_count; k++) {
                    if (strcmp(f_frontier[k], parent) == 0) {
                        seen = true;
                        break;
                    }
                }
                if (!seen) {
                    f_frontier[f_count++] = parent;
                }
            }
        }
    }
    /* Treat as property — call lookup_method with `get_<name>` or just `name`.
     * Properties are stored as methods in our registry with return type. */
    const CBMRegisteredFunc *f = cs_lookup_method(ctx, type_qn, fname);
    if (f && f->signature && f->signature->kind == CBM_TYPE_FUNC &&
        f->signature->data.func.return_types && f->signature->data.func.return_types[0]) {
        const CBMType *ret = f->signature->data.func.return_types[0];
        if (recv->kind == CBM_TYPE_TEMPLATE && rt && rt->type_param_names &&
            recv->data.template_type.template_args) {
            return cs_substitute_type_params(ctx->arena, ret, rt->type_param_names,
                                             recv->data.template_type.template_args);
        }
        return ret;
    }

    return cbm_type_unknown();
}

/* ── object creation ────────────────────────────────────────────── */

static const CBMType *cs_eval_object_creation_type(CSLSPContext *ctx, TSNode node) {
    if (cs_node_is(node, "implicit_object_creation_expression")) {
        /* `new(...)` — target-typed; we don't have the target binding here. */
        return cbm_type_unknown();
    }
    TSNode tnode = ts_node_child_by_field_name(node, "type", 4);
    if (ts_node_is_null(tnode)) {
        uint32_t nc = ts_node_child_count(node);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(node, i);
            if (ts_node_is_null(c) || !ts_node_is_named(c))
                continue;
            const char *k = ts_node_type(c);
            if (strcmp(k, "argument_list") == 0 || strcmp(k, "initializer_expression") == 0)
                continue;
            tnode = c;
            break;
        }
    }
    if (ts_node_is_null(tnode))
        return cbm_type_unknown();
    return cs_parse_type_node(ctx, tnode);
}

/* ── generic substitution ───────────────────────────────────────── */

static const CBMType *cs_substitute_type_params(CBMArena *arena, const CBMType *t,
                                                const char **param_names,
                                                const CBMType **param_args) {
    if (!t || !param_names || !param_args)
        return t;
    if (t->kind == CBM_TYPE_NAMED) {
        const char *qn = t->data.named.qualified_name;
        if (!qn)
            return t;
        for (int i = 0; param_names[i]; i++) {
            if (strcmp(param_names[i], qn) == 0) {
                /* If the type is `T` and we have an arg for T, substitute. */
                return param_args[i] ? param_args[i] : t;
            }
        }
        return t;
    }
    if (t->kind == CBM_TYPE_TEMPLATE) {
        const CBMType *const *old_args = t->data.template_type.template_args;
        if (!old_args)
            return t;
        int n = 0;
        while (old_args[n])
            n++;
        const CBMType **new_args =
            (const CBMType **)cbm_arena_alloc(arena, (size_t)(n + 1) * sizeof(*new_args));
        if (!new_args)
            return t;
        for (int i = 0; i < n; i++) {
            new_args[i] = cs_substitute_type_params(arena, old_args[i], param_names, param_args);
        }
        new_args[n] = NULL;
        return cbm_type_template(arena, t->data.template_type.template_name, new_args, n);
    }
    if (t->kind == CBM_TYPE_TYPE_PARAM) {
        const char *p = t->data.type_param.name;
        if (!p)
            return t;
        for (int i = 0; param_names[i]; i++) {
            if (strcmp(param_names[i], p) == 0)
                return param_args[i] ? param_args[i] : t;
        }
    }
    return t;
}

/* ── parameter binding ──────────────────────────────────────────── */

/* The type that the clause `where name : X` of `method` names first, or a null
 * node: a value of the type parameter `name` has the members of X. */
static TSNode cs_type_param_bound(CSLSPContext *ctx, TSNode method, const char *name) {
    uint32_t n = ts_node_is_null(method) || !name ? 0 : ts_node_named_child_count(method);
    for (uint32_t i = 0; i < n; i++) {
        TSNode clause = ts_node_named_child(method, i);
        if (strcmp(ts_node_type(clause), "type_parameter_constraints_clause") != 0)
            continue;
        TSNode target = ts_node_named_child(clause, 0);
        char *t = ts_node_is_null(target) ? NULL : cs_node_text(ctx, target);
        if (!t || strcmp(t, name) != 0)
            continue;
        for (uint32_t k = 1; k < ts_node_named_child_count(clause); k++) {
            TSNode type = ts_node_child_by_field_name(ts_node_named_child(clause, k), "type", 4);
            if (!ts_node_is_null(type))
                return type;
        }
    }
    return (TSNode){0};
}

static void cs_bind_parameters(CSLSPContext *ctx, TSNode params_node, bool is_extension,
                               TSNode method) {
    if (ts_node_is_null(params_node))
        return;
    uint32_t nc = ts_node_child_count(params_node);
    int idx = 0;
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(params_node, i);
        if (ts_node_is_null(c) || !ts_node_is_named(c))
            continue;
        const char *k = ts_node_type(c);
        if (strcmp(k, "parameter") != 0)
            continue;

        /* Detect `this` modifier (extension methods). */
        bool has_this = is_extension && (idx == 0);
        TSNode tnode = ts_node_child_by_field_name(c, "type", 4);
        TSNode nnode = ts_node_child_by_field_name(c, "name", 4);
        if (ts_node_is_null(tnode) || ts_node_is_null(nnode)) {
            uint32_t pc = ts_node_child_count(c);
            for (uint32_t j = 0; j < pc; j++) {
                TSNode cc = ts_node_child(c, j);
                if (ts_node_is_null(cc) || !ts_node_is_named(cc))
                    continue;
                const char *ck = ts_node_type(cc);
                if (strcmp(ck, "identifier") == 0 && ts_node_is_null(nnode))
                    nnode = cc;
                else if (ts_node_is_null(tnode) && strcmp(ck, "identifier") != 0)
                    tnode = cc;
            }
        }
        if (ts_node_is_null(nnode)) {
            idx++;
            continue;
        }
        char *pname = cs_node_text(ctx, nnode);
        if (!pname) {
            idx++;
            continue;
        }
        const CBMType *ptype = cbm_type_unknown();
        if (!ts_node_is_null(tnode) && strcmp(ts_node_type(tnode), "identifier") == 0) {
            TSNode bound = cs_type_param_bound(ctx, method, cs_node_text(ctx, tnode));
            tnode = ts_node_is_null(bound) ? tnode : bound;
        }
        if (!ts_node_is_null(tnode))
            ptype = cs_parse_type_node(ctx, tnode);
        cbm_scope_bind(ctx->current_scope, pname, ptype);
        (void)has_this;
        idx++;
    }
}

/* ── statement processing ───────────────────────────────────────── */

/* Resolve a source expression only when it denotes one exact callable value.
 * This deliberately accepts just direct method groups (bare or member access):
 * conditional/switch/lambda expressions remain ordinary usages because they
 * do not prove one target at this occurrence. */
static const char *cs_resolve_callable_name(CSLSPContext *ctx, const char *name) {
    if (!ctx || !name || !name[0])
        return NULL;

    /* A lexical binding always wins, including an UNKNOWN ordinary binding:
     * a nearer non-callable value must suppress a same-named class method. */
    if (cbm_scope_contains(ctx->current_scope, name)) {
        return cbm_scope_lookup_callable(ctx->current_scope, name);
    }

    const CBMRegisteredFunc *member = cs_lookup_enclosing_method(ctx, name, NULL);
    if (member && member->qualified_name)
        return member->qualified_name;

    bool using_static_ambiguous = false;
    const CBMRegisteredFunc *using_static =
        cs_lookup_using_static_method(ctx, name, &using_static_ambiguous);
    if (using_static_ambiguous)
        return NULL;
    if (using_static)
        return using_static->qualified_name;

    const char *ns = cs_namespace_qn(ctx);
    if (ns && ns[0]) {
        const char *qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ns, name);
        const CBMRegisteredFunc *f = cbm_registry_lookup_func(ctx->registry, qn);
        if (f && f->qualified_name)
            return f->qualified_name;
    }

    /* C# has no true namespace-level functions, but error-tolerant parses and
     * generated fixtures can register receiverless callables. Only accept a
     * unique short-name match; ambiguity is intentionally not guessed. */
    const CBMRegisteredFunc *only = NULL;
    CBMFreeFuncIter all_funcs;
    if (ctx->registry) {
        cbm_registry_all_funcs_chain(ctx->registry, &all_funcs);
    }
    for (int i = -1; ctx->registry && (i = cbm_free_func_iter_next(&all_funcs)) >= 0;) {
        const CBMRegisteredFunc *candidate = &all_funcs.reg->funcs[i];
        if (candidate->receiver_type || !candidate->short_name ||
            strcmp(candidate->short_name, name) != 0) {
            continue;
        }
        if (only && strcmp(only->qualified_name, candidate->qualified_name) != 0) {
            return NULL;
        }
        only = candidate;
    }
    return only ? only->qualified_name : NULL;
}

static TSNode cs_callable_name_leaf(TSNode node) {
    if (ts_node_is_null(node) || strcmp(ts_node_type(node), "generic_name") != 0) {
        return node;
    }

    TSNode leaf = ts_node_child_by_field_name(node, "name", 4);
    if (!ts_node_is_null(leaf))
        return leaf;
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_child(node, i);
        if (!ts_node_is_null(child) && ts_node_is_named(child) &&
            strcmp(ts_node_type(child), "identifier") == 0) {
            return child;
        }
    }
    return node;
}

static const char *cs_resolve_callable_value(CSLSPContext *ctx, TSNode node,
                                             TSNode *callable_leaf) {
    if (callable_leaf)
        memset(callable_leaf, 0, sizeof(*callable_leaf));
    if (!ctx || ts_node_is_null(node))
        return NULL;
    const char *kind = ts_node_type(node);

    if (strcmp(kind, "argument") == 0 || strcmp(kind, "parenthesized_expression") == 0 ||
        strcmp(kind, "equals_value_clause") == 0) {
        TSNode inner = ts_node_child_by_field_name(node, "expression", 10);
        if (ts_node_is_null(inner))
            inner = ts_node_child_by_field_name(node, "value", 5);
        if (ts_node_is_null(inner))
            inner = cs_first_named_child(node);
        return ts_node_is_null(inner) ? NULL : cs_resolve_callable_value(ctx, inner, callable_leaf);
    }

    if (strcmp(kind, "identifier") == 0 || strcmp(kind, "generic_name") == 0) {
        char *raw = cs_node_text(ctx, node);
        char *bare = raw ? cs_strip_generic_args(ctx->arena, raw) : NULL;
        const char *target = bare ? cs_resolve_callable_name(ctx, bare) : NULL;
        if (target && callable_leaf)
            *callable_leaf = cs_callable_name_leaf(node);
        return target;
    }

    if (strcmp(kind, "member_access_expression") != 0)
        return NULL;
    TSNode receiver = ts_node_child_by_field_name(node, "expression", 10);
    TSNode member = ts_node_child_by_field_name(node, "name", 4);
    if (ts_node_is_null(receiver))
        receiver = cs_first_named_child(node);
    if (ts_node_is_null(member)) {
        uint32_t nc = ts_node_child_count(node);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode child = ts_node_child(node, i);
            if (ts_node_is_null(child) || !ts_node_is_named(child) || ts_node_eq(child, receiver)) {
                continue;
            }
            const char *child_kind = ts_node_type(child);
            if (strcmp(child_kind, "identifier") == 0 || strcmp(child_kind, "generic_name") == 0) {
                member = child;
            }
        }
    }
    if (ts_node_is_null(receiver) || ts_node_is_null(member))
        return NULL;

    char *member_raw = cs_node_text(ctx, member);
    char *member_name = member_raw ? cs_strip_generic_args(ctx->arena, member_raw) : NULL;
    if (!member_name)
        return NULL;

    char *receiver_text = cs_node_text(ctx, receiver);
    if (receiver_text) {
        const char *type_qn = cs_resolve_type_name(ctx, receiver_text);
        if (type_qn && cs_lookup_type_qn(ctx, type_qn)) {
            const CBMRegisteredFunc *f = cs_lookup_method(ctx, type_qn, member_name);
            if (f && callable_leaf)
                *callable_leaf = cs_callable_name_leaf(member);
            return f ? f->qualified_name : NULL;
        }
    }

    const CBMType *written_type = cs_eval_receiver_type(ctx, receiver);
    const CBMType *receiver_type = cs_unwrap_nullable(written_type);
    const char *type_qn = NULL;
    if (receiver_type && receiver_type->kind == CBM_TYPE_NAMED) {
        type_qn = receiver_type->data.named.qualified_name;
    } else if (receiver_type && receiver_type->kind == CBM_TYPE_TEMPLATE) {
        type_qn = receiver_type->data.template_type.template_name;
    }
    if (!type_qn)
        return NULL;
    const CBMRegisteredFunc *f = cs_lookup_method(ctx, type_qn, member_name);
    if (!f)
        f = cs_lookup_extension(ctx, receiver, written_type, type_qn, member_name, (TSNode){0});
    if (f && callable_leaf)
        *callable_leaf = cs_callable_name_leaf(member);
    return f ? f->qualified_name : NULL;
}

static void cs_process_local_decl(CSLSPContext *ctx, TSNode node) {
    /* local_declaration_statement -> variable_declaration */
    TSNode vd = cs_child_named_kind(node, "variable_declaration");
    if (ts_node_is_null(vd))
        return;
    TSNode tnode = ts_node_child_by_field_name(vd, "type", 4);
    if (ts_node_is_null(tnode))
        tnode = cs_first_named_child(vd);
    /* For each declarator, bind the variable to (rhs_type or declared type). */
    uint32_t nc = ts_node_child_count(vd);
    bool is_var = false;
    if (!ts_node_is_null(tnode)) {
        char *tt = cs_node_text(ctx, tnode);
        if (tt && (strcmp(tt, "var") == 0 || strcmp(ts_node_type(tnode), "implicit_type") == 0)) {
            is_var = true;
        }
    }
    const CBMType *declared_type =
        ts_node_is_null(tnode) ? cbm_type_unknown() : cs_parse_type_node(ctx, tnode);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(vd, i);
        if (ts_node_is_null(c) || !ts_node_is_named(c))
            continue;
        const char *k = ts_node_type(c);
        if (strcmp(k, "variable_declarator") != 0)
            continue;
        TSNode nm = cs_child_named_kind(c, "identifier");
        if (ts_node_is_null(nm)) {
            nm = ts_node_child_by_field_name(c, "name", 4);
        }
        if (ts_node_is_null(nm))
            continue;
        char *vname = cs_node_text(ctx, nm);
        if (!vname)
            continue;
        /* Find initializer (= rhs). variable_declarator children depend on
         * the grammar: tree-sitter-c-sharp emits `_identifier_or_global`
         * (the name) + optional `=` token + value-expression; the value
         * may also be wrapped in equals_value_clause in some grammar
         * variants. Try the field-name path first, then fall back to
         * walking named children for any expression after the identifier. */
        TSNode init = ts_node_child_by_field_name(c, "value", 5);
        TSNode rhs_node;
        memset(&rhs_node, 0, sizeof(rhs_node));
        const CBMType *rhs_t = NULL;
        if (!ts_node_is_null(init)) {
            if (strcmp(ts_node_type(init), "equals_value_clause") == 0) {
                TSNode rhs = cs_first_named_child(init);
                if (!ts_node_is_null(rhs)) {
                    rhs_node = rhs;
                    rhs_t = cs_eval_expr_type(ctx, rhs);
                }
            } else {
                rhs_node = init;
                rhs_t = cs_eval_expr_type(ctx, init);
            }
        }
        if (!rhs_t || rhs_t->kind == CBM_TYPE_UNKNOWN) {
            /* Walk named children: skip identifier (the name), evaluate
             * the next named child as the rhs expression. Also catch the
             * legacy equals_value_clause shape. */
            uint32_t cc = ts_node_child_count(c);
            int seen_named = 0;
            for (uint32_t j = 0; j < cc; j++) {
                TSNode cn = ts_node_child(c, j);
                if (ts_node_is_null(cn) || !ts_node_is_named(cn))
                    continue;
                const char *ck = ts_node_type(cn);
                if (strcmp(ck, "equals_value_clause") == 0) {
                    TSNode rhs = cs_first_named_child(cn);
                    if (!ts_node_is_null(rhs)) {
                        rhs_node = rhs;
                        const CBMType *t = cs_eval_expr_type(ctx, rhs);
                        if (t && t->kind != CBM_TYPE_UNKNOWN)
                            rhs_t = t;
                    }
                    break;
                }
                if (seen_named == 0) {
                    seen_named++;
                    continue; /* the identifier name */
                }
                if (seen_named >= 1) {
                    rhs_node = cn;
                    const CBMType *t = cs_eval_expr_type(ctx, cn);
                    if (t && t->kind != CBM_TYPE_UNKNOWN) {
                        rhs_t = t;
                        break;
                    }
                }
            }
        }
        const CBMType *bind = is_var ? (rhs_t ? rhs_t : declared_type) : declared_type;
        if (!bind)
            bind = cbm_type_unknown();
        const char *callable_qn =
            ts_node_is_null(rhs_node) ? NULL : cs_resolve_callable_value(ctx, rhs_node, NULL);
        if (callable_qn) {
            cbm_scope_bind_callable(ctx->current_scope, vname, bind, callable_qn);
        } else {
            cbm_scope_bind(ctx->current_scope, vname, bind);
        }
    }
}

static void cs_process_foreach(CSLSPContext *ctx, TSNode node) {
    /* foreach_statement: type, identifier, expression. */
    TSNode tnode = ts_node_child_by_field_name(node, "type", 4);
    TSNode nnode = ts_node_child_by_field_name(node, "left", 4);
    if (ts_node_is_null(nnode))
        nnode = cs_child_named_kind(node, "identifier");
    TSNode iter = ts_node_child_by_field_name(node, "right", 5);
    if (ts_node_is_null(iter)) {
        /* Fallback: look for an expression-shaped child after the type. */
        uint32_t nc = ts_node_child_count(node);
        bool past_id = false;
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(node, i);
            if (ts_node_is_null(c) || !ts_node_is_named(c))
                continue;
            const char *k = ts_node_type(c);
            if (strcmp(k, "identifier") == 0 && !past_id) {
                past_id = true;
                continue;
            }
            if (past_id) {
                if (strcmp(k, "block") == 0)
                    break;
                iter = c;
                break;
            }
        }
    }
    if (ts_node_is_null(nnode))
        return;
    char *vname = cs_node_text(ctx, nnode);
    if (!vname)
        return;

    const CBMType *element_t = cbm_type_unknown();
    if (!ts_node_is_null(iter)) {
        const CBMType *iter_t = cs_eval_expr_type(ctx, iter);
        if (iter_t && iter_t->kind == CBM_TYPE_TEMPLATE) {
            const CBMType *const *args = iter_t->data.template_type.template_args;
            if (args && args[0])
                element_t = args[0];
        }
    }
    if (!ts_node_is_null(tnode)) {
        const CBMType *declared = cs_parse_type_node(ctx, tnode);
        char *tt = cs_node_text(ctx, tnode);
        bool is_var = (tt && (strcmp(tt, "var") == 0));
        if (!is_var && declared && declared->kind != CBM_TYPE_UNKNOWN)
            element_t = declared;
    }
    cbm_scope_bind(ctx->current_scope, vname, element_t);
}

static void cs_process_using_statement(CSLSPContext *ctx, TSNode node) {
    /* `using (var x = expr) { ... }` — bind x. */
    TSNode vd = cs_child_named_kind(node, "variable_declaration");
    if (!ts_node_is_null(vd)) {
        /* Wrap as if it were a local_declaration_statement and dispatch. */
        TSNode wrapper;
        memset(&wrapper, 0, sizeof(wrapper));
        cs_process_local_decl(ctx, node);
    }
}

static void cs_process_assignment(CSLSPContext *ctx, TSNode node) {
    TSNode lhs = ts_node_child_by_field_name(node, "left", 4);
    TSNode rhs = ts_node_child_by_field_name(node, "right", 5);
    if (ts_node_is_null(lhs) || ts_node_is_null(rhs))
        return;
    if (!cs_node_is(lhs, "identifier"))
        return;
    char *vname = cs_node_text(ctx, lhs);
    if (!vname)
        return;
    const char *callable_qn = cs_resolve_callable_value(ctx, rhs, NULL);
    (void)cs_eval_expr_type(ctx, rhs);
    if (callable_qn) {
        cbm_scope_update_callable(ctx->current_scope, vname, callable_qn);
    } else {
        /* An ordinary or ambiguous reassignment clears stale callable identity
         * while retaining the best type already known for the variable. */
        cbm_scope_update_callable(ctx->current_scope, vname, NULL);
    }
}

/* ── call resolution + emit ─────────────────────────────────────── */

static void cs_invalidate_conditionally_assigned_callables(CSLSPContext *ctx, TSNode node) {
    if (!ctx || ts_node_is_null(node))
        return;
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "method_declaration") == 0 || strcmp(kind, "local_function_statement") == 0 ||
        strcmp(kind, "lambda_expression") == 0 ||
        strcmp(kind, "anonymous_method_expression") == 0 ||
        strcmp(kind, "class_declaration") == 0 || strcmp(kind, "struct_declaration") == 0) {
        return;
    }
    if (strcmp(kind, "assignment_expression") == 0) {
        TSNode lhs = ts_node_child_by_field_name(node, "left", 4);
        if (ts_node_is_null(lhs))
            lhs = cs_first_named_child(node);
        if (cs_node_is(lhs, "identifier")) {
            char *name = cs_node_text(ctx, lhs);
            if (name)
                cbm_scope_update_callable(ctx->current_scope, name, NULL);
        }
        return;
    }
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_child(node, i);
        if (!ts_node_is_null(child) && ts_node_is_named(child)) {
            cs_invalidate_conditionally_assigned_callables(ctx, child);
        }
    }
}

static void cs_emit_resolved_kind_reason(CSLSPContext *ctx, const char *callee_qn,
                                         const char *strategy, float confidence,
                                         CBMResolvedKind kind, const char *reason) {
    if (!ctx->resolved_calls || !callee_qn || !ctx->enclosing_func_qn)
        return;
    CBMResolvedCall rc = {0};
    rc.caller_qn = ctx->enclosing_func_qn;
    rc.callee_qn = callee_qn;
    rc.strategy = strategy;
    rc.confidence = confidence;
    rc.reason = reason;
    rc.kind = kind;
    cbm_resolvedcall_push(ctx->resolved_calls, ctx->arena, rc);
}

static void cs_emit_resolved_kind(CSLSPContext *ctx, const char *callee_qn, const char *strategy,
                                  float confidence, CBMResolvedKind kind) {
    cs_emit_resolved_kind_reason(ctx, callee_qn, strategy, confidence, kind, NULL);
}

static void cs_emit_resolved(CSLSPContext *ctx, const char *callee_qn, const char *strategy,
                             float confidence) {
    cs_emit_resolved_kind(ctx, callee_qn, strategy, confidence, CBM_RESOLVED_INVOCATION);
}

static void cs_emit_resolved_reason(CSLSPContext *ctx, const char *callee_qn, const char *strategy,
                                    float confidence, const char *reason) {
    cs_emit_resolved_kind_reason(ctx, callee_qn, strategy, confidence, CBM_RESOLVED_INVOCATION,
                                 reason);
}

static void cs_stamp_resolved_site(CSLSPContext *ctx, int first, TSNode site) {
    if (!ctx->resolved_calls || ts_node_is_null(site) || first < 0)
        return;
    for (int i = first; i < ctx->resolved_calls->count; i++) {
        ctx->resolved_calls->items[i].site_start_byte = ts_node_start_byte(site);
        ctx->resolved_calls->items[i].site_end_byte = ts_node_end_byte(site);
    }
}

static void cs_emit_resolved_kind_reason_at(CSLSPContext *ctx, const char *callee_qn,
                                            const char *strategy, float confidence,
                                            CBMResolvedKind kind, const char *reason, TSNode site) {
    int first = ctx->resolved_calls ? ctx->resolved_calls->count : -1;
    cs_emit_resolved_kind_reason(ctx, callee_qn, strategy, confidence, kind, reason);
    cs_stamp_resolved_site(ctx, first, site);
}

static void cs_retarget_callable_carrier(CSLSPContext *ctx, TSNode site, const char *source_name,
                                         const char *target_qn) {
    if (!ctx || !ctx->call_carriers || ts_node_is_null(site) || !source_name || !target_qn ||
        !ctx->enclosing_func_qn) {
        return;
    }
    const char *target_name = cs_short_name(target_qn);
    uint32_t start = ts_node_start_byte(site);
    uint32_t end = ts_node_end_byte(site);
    for (int i = 0; i < ctx->call_carriers->count; i++) {
        CBMCall *call = &ctx->call_carriers->items[i];
        if (!call->callee_name || !call->enclosing_func_qn ||
            strcmp(call->callee_name, source_name) != 0 ||
            strcmp(call->enclosing_func_qn, ctx->enclosing_func_qn) != 0 ||
            call->site_start_byte < start || call->site_end_byte > end) {
            continue;
        }
        call->callee_name = cbm_arena_strdup(ctx->arena, target_name);
        call->requires_lsp_resolution = true;
    }
}

/* Promote only direct argument expressions whose value resolves to one exact
 * method group. Wrappers are peeled, but conditionals/switches/lambdas are not
 * traversed, so complex values retain parser-produced USAGE edges. */
static void cs_resolve_callable_arguments(CSLSPContext *ctx, TSNode call) {
    TSNode args = ts_node_child_by_field_name(call, "arguments", 9);
    if (ts_node_is_null(args))
        args = cs_child_named_kind(call, "argument_list");
    if (ts_node_is_null(args))
        return;

    uint32_t nc = ts_node_child_count(args);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode argument = ts_node_child(args, i);
        if (ts_node_is_null(argument) || !ts_node_is_named(argument) ||
            strcmp(ts_node_type(argument), "argument") != 0) {
            continue;
        }
        TSNode value = ts_node_child_by_field_name(argument, "expression", 10);
        if (ts_node_is_null(value))
            value = ts_node_child_by_field_name(argument, "value", 5);
        if (ts_node_is_null(value)) {
            uint32_t ac = ts_node_child_count(argument);
            for (uint32_t j = ac; j > 0; j--) {
                TSNode child = ts_node_child(argument, j - 1);
                if (!ts_node_is_null(child) && ts_node_is_named(child)) {
                    value = child;
                    break;
                }
            }
        }
        if (ts_node_is_null(value))
            continue;
        TSNode callable_leaf;
        memset(&callable_leaf, 0, sizeof(callable_leaf));
        const char *target = cs_resolve_callable_value(ctx, value, &callable_leaf);
        if (!target)
            continue;
        if (ts_node_is_null(callable_leaf))
            continue;
        char *source_name = cs_node_text(ctx, callable_leaf);
        cs_emit_resolved_kind_reason_at(ctx, target, "lsp_callable_value_reference", 0.95f,
                                        CBM_RESOLVED_CALL_REFERENCE, source_name, callable_leaf);
    }
}

static void cs_resolve_invocation(CSLSPContext *ctx, TSNode call) {
    TSNode fn = ts_node_child_by_field_name(call, "function", 8);
    if (ts_node_is_null(fn)) {
        uint32_t nc = ts_node_child_count(call);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(call, i);
            if (!ts_node_is_null(c) && ts_node_is_named(c)) {
                const char *k = ts_node_type(c);
                if (strcmp(k, "argument_list") == 0)
                    continue;
                fn = c;
                break;
            }
        }
    }
    if (ts_node_is_null(fn))
        return;
    const char *fk = ts_node_type(fn);

    /* Member call. */
    if (strcmp(fk, "member_access_expression") == 0 ||
        strcmp(fk, "conditional_access_expression") == 0) {
        TSNode recv;
        TSNode name;
        bool conditional = cs_access_parts(fn, &recv, &name);
        if (ts_node_is_null(name))
            return;
        char *mname = cs_node_text(ctx, name);
        if (!mname)
            return;
        char *bare = cs_strip_generic_args(ctx->arena, mname);

        /* Static member call: receiver is a type identifier. */
        char *recv_text = conditional || ts_node_is_null(recv) ? NULL : cs_node_text(ctx, recv);
        if (recv_text && !cs_starts_with_variable(ctx, recv_text)) {
            const char *type_qn = cs_resolve_type_name(ctx, recv_text);
            if (type_qn && cs_lookup_type_qn(ctx, type_qn)) {
                const CBMRegisteredFunc *f = cs_lookup_method(ctx, type_qn, bare);
                if (f) {
                    cs_emit_resolved(ctx, f->qualified_name, "cs_static_typed", 0.95f);
                    return;
                }
                /* Type known, method not in registry — synth a call. */
                cs_emit_resolved(ctx, cbm_arena_sprintf(ctx->arena, "%s.%s", type_qn, bare),
                                 "cs_static_typed_unindexed", 0.55f);
                return;
            }
        }

        /* Instance call. */
        const CBMType *recv_type = cbm_type_unknown();
        if (!ts_node_is_null(recv))
            recv_type = cs_eval_receiver_type(ctx, recv);
        const CBMType *written_type = recv_type;
        recv_type = cs_unwrap_nullable(recv_type);
        if (conditional)
            written_type = recv_type;
        const char *type_qn = NULL;
        if (recv_type && recv_type->kind == CBM_TYPE_NAMED) {
            type_qn = recv_type->data.named.qualified_name;
        } else if (recv_type && recv_type->kind == CBM_TYPE_TEMPLATE) {
            type_qn = recv_type->data.template_type.template_name;
        }
        if (!type_qn)
            return;
        ctx->call_args = cs_count_args(ts_node_child_by_field_name(call, "arguments", 9)) + 1;
        const CBMRegisteredFunc *f = cs_lookup_method(ctx, type_qn, bare);
        ctx->call_args = 0;
        if (f) {
            const char *strategy = (f->receiver_type && strcmp(f->receiver_type, type_qn) == 0)
                                       ? "cs_method_typed"
                                       : "cs_method_inherited";
            cs_emit_resolved(ctx, f->qualified_name, strategy, 0.95f);
            return;
        }
        /* Try extension method. */
        f = cs_lookup_extension(ctx, recv, written_type, type_qn, bare,
                                cs_child_named_kind(call, "argument_list"));
        if (f) {
            cs_emit_resolved(ctx, f->qualified_name, "cs_extension_method", 0.90f);
            return;
        }
        /* Type known, method missing — emit unindexed marker so the textual
         * fallback in the pipeline is suppressed. */
        cs_emit_resolved(ctx, cbm_arena_sprintf(ctx->arena, "%s.%s", type_qn, bare),
                         "cs_method_typed_unindexed", 0.55f);
        return;
    }

    /* Bare invocation: `Method()` */
    if (strcmp(fk, "identifier") == 0 || strcmp(fk, "generic_name") == 0) {
        char *fname = cs_node_text(ctx, fn);
        if (!fname)
            return;
        char *bare = cs_strip_generic_args(ctx->arena, fname);

        /* Callable-valued locals and parameters shadow class/static methods.
         * An exact alias carries its real target; an ordinary lexical value
         * suppresses all same-name fallbacks so we never fabricate a call. */
        if (cbm_scope_contains(ctx->current_scope, bare)) {
            const char *target = cbm_scope_lookup_callable(ctx->current_scope, bare);
            if (target) {
                cs_emit_resolved_reason(ctx, target, "lsp_callable_alias", 0.98f, bare);
                cs_retarget_callable_carrier(ctx, call, bare, target);
            }
            return;
        }

        /* Try a member of the enclosing class, its bases, or a type around it.
         * The base chain is walked, so a bare call may resolve to an INHERITED
         * method. Distinguish, exactly as the instance-call path does: a method
         * actually declared on an enclosing class is cs_self_method; one found
         * on a base is cs_inherited_method. */
        bool own = false;
        const CBMRegisteredFunc *member = cs_lookup_bare_call(ctx, call, bare, &own);
        if (member) {
            cs_emit_resolved(ctx, member->qualified_name,
                             own ? "cs_self_method" : "cs_inherited_method", own ? 0.95f : 0.92f);
            return;
        }
        /* Try `using static` imports. The directive target is the namespace-
         * qualified name as written ("Demo.MathUtil"), but types register under
         * the file-stem QN ("proj.Client.MathUtil"); resolve the target through
         * the type-name resolver (its short-name fallback bridges the two)
         * before the method lookup. */
        bool using_static_ambiguous = false;
        const CBMRegisteredFunc *using_static =
            cs_lookup_using_static_method(ctx, bare, &using_static_ambiguous);
        if (using_static_ambiguous)
            return;
        if (using_static) {
            cs_emit_resolved(ctx, using_static->qualified_name, "cs_using_static", 0.90f);
            return;
        }

        /* Free function in current namespace. */
        const char *ns = cs_namespace_qn(ctx);
        if (ns && *ns) {
            const char *qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ns, bare);
            const CBMRegisteredFunc *f = cbm_registry_lookup_func(ctx->registry, qn);
            if (f) {
                cs_emit_resolved(ctx, f->qualified_name, "cs_namespace_func", 0.92f);
                return;
            }
        }
        /* Last resort: any free function with this short name in registry. */
        const CBMRegisteredFunc *best = NULL;
        int best_score = -1;
        CBMFreeFuncIter all_funcs;
        if (ctx->registry) {
            cbm_registry_all_funcs_chain(ctx->registry, &all_funcs);
        }
        for (int i = -1; ctx->registry && (i = cbm_free_func_iter_next(&all_funcs)) >= 0;) {
            const CBMRegisteredFunc *cand = &all_funcs.reg->funcs[i];
            if (cand->receiver_type)
                continue;
            if (!cand->short_name || strcmp(cand->short_name, bare) != 0)
                continue;
            int score = 0;
            if (cand->qualified_name && ctx->module_qn) {
                const char *m = ctx->module_qn;
                const char *q = cand->qualified_name;
                while (*m && *q && *m == *q) {
                    if (*m == '.')
                        score++;
                    m++;
                    q++;
                }
            }
            if (score > best_score) {
                best_score = score;
                best = cand;
            }
        }
        if (best) {
            cs_emit_resolved(ctx, best->qualified_name, "cs_free_func_fallback", 0.65f);
            return;
        }
    }
}

static void cs_resolve_object_creation(CSLSPContext *ctx, TSNode call) {
    /* `new Foo(...)` adds an implicit constructor CALLS edge: to Foo's ctor
     * Method node when one is indexed, otherwise to the Foo class node. */
    TSNode tnode = ts_node_child_by_field_name(call, "type", 4);
    if (ts_node_is_null(tnode))
        return;
    const CBMType *t = cs_parse_type_node(ctx, tnode);
    const char *tqn = NULL;
    if (t && t->kind == CBM_TYPE_NAMED)
        tqn = t->data.named.qualified_name;
    else if (t && t->kind == CBM_TYPE_TEMPLATE)
        tqn = t->data.template_type.template_name;
    if (!tqn)
        return;
    /* A C# constructor is extracted as a Method whose short name is the class's
     * short name (the constructor_declaration `name` field is the class
     * identifier), so the ctor QN is `<type_qn>.<ShortName>` — never ".ctor".
     * Look it up by the class short name, mirroring the Java resolver. */
    const char *dot = strrchr(tqn, '.');
    const char *short_name = dot ? dot + 1 : tqn;
    const char *tick = strchr(short_name, '`');
    if (tick)
        short_name = cbm_arena_strndup(ctx->arena, short_name, (size_t)(tick - short_name));
    const CBMRegisteredFunc *f = cs_lookup_method(ctx, tqn, short_name);
    if (f) {
        cs_emit_resolved(ctx, f->qualified_name, "cs_ctor", 0.95f);
        return;
    }
    /* No explicit constructor in the registry. Resolve the `new Foo()` call to
     * the Foo CLASS node (`tqn`): its short name equals the call's textual
     * callee_name ("Foo"), so the pipeline join matches, and the class node
     * always exists, so a CALLS edge forms carrying the strategy — rather than
     * the old `Foo..ctor`, whose ".ctor" short name joined nothing and resolved
     * to no node. */
    /* Only to a type the registry holds: an unregistered name (a type of
     * another file the per-file pass cannot see, `Box` for `Box<int>` before
     * the cross-file pass binds Box`1) named no class node and was joined to
     * a same-named module instead. */
    if (!cs_lookup_type_qn(ctx, tqn))
        return;
    /* A generic type's leaf carries its arity (Box`1) and the call's does not
     * (`new Box<int>()`): the written name is the reason the pipeline joins
     * the call by. */
    if (tick) {
        cs_emit_resolved_reason(ctx, tqn, "cs_ctor_synthetic", 0.85f, short_name);
        return;
    }
    cs_emit_resolved(ctx, tqn, "cs_ctor_synthetic", 0.85f);
}

static void cs_resolve_calls_in_node(CSLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return;
    const char *kind = ts_node_type(node);

    /* Scope-shaping nodes. */
    if (strcmp(kind, "block") == 0) {
        CBMScope *prev = ctx->current_scope;
        ctx->current_scope = cbm_scope_push(ctx->arena, prev);
        // Cursor walk (O(n)); ts_node_child(node,i) is O(i) → O(n²) on a wide block.
        TSTreeCursor cursor = ts_tree_cursor_new(node);
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            do {
                cs_resolve_calls_in_node(ctx, ts_tree_cursor_current_node(&cursor));
            } while (ts_tree_cursor_goto_next_sibling(&cursor));
        }
        ts_tree_cursor_delete(&cursor);
        ctx->current_scope = prev;
        return;
    }

    if (strcmp(kind, "local_declaration_statement") == 0) {
        cs_process_local_decl(ctx, node);
    } else if (strcmp(kind, "for_each_statement") == 0 || strcmp(kind, "foreach_statement") == 0) {
        cs_process_foreach(ctx, node);
    } else if (strcmp(kind, "using_statement") == 0) {
        cs_process_using_statement(ctx, node);
    } else if (strcmp(kind, "assignment_expression") == 0) {
        cs_process_assignment(ctx, node);
    } else if (strcmp(kind, "invocation_expression") == 0) {
        int first = ctx->resolved_calls ? ctx->resolved_calls->count : -1;
        cs_resolve_invocation(ctx, node);
        cs_stamp_resolved_site(ctx, first, node);
        cs_resolve_callable_arguments(ctx, node);
    } else if (strcmp(kind, "object_creation_expression") == 0) {
        int first = ctx->resolved_calls ? ctx->resolved_calls->count : -1;
        cs_resolve_object_creation(ctx, node);
        cs_stamp_resolved_site(ctx, first, node);
    }

    /* Recurse into children. We do NOT pre-bind anything that would only be
     * available after the child is processed — left-to-right walk is fine for
     * most C# constructs at a Light-Semantic-Pass level. */
    // Cursor walk (O(n)); ts_node_child(node,i) is O(i) → O(n²) on a wide node.
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode c = ts_tree_cursor_current_node(&cursor);
        const char *ck = ts_node_type(c);
        /* Don't recurse into nested type/method bodies — they're processed by
         * the pass-2 walker which rebuilds enclosing context. */
        if (strcmp(ck, "class_declaration") == 0 || strcmp(ck, "struct_declaration") == 0 ||
            strcmp(ck, "record_declaration") == 0 || strcmp(ck, "interface_declaration") == 0 ||
            strcmp(ck, "enum_declaration") == 0 || strcmp(ck, "method_declaration") == 0 ||
            strcmp(ck, "constructor_declaration") == 0 ||
            strcmp(ck, "destructor_declaration") == 0 || strcmp(ck, "operator_declaration") == 0 ||
            strcmp(ck, "conversion_operator_declaration") == 0 ||
            strcmp(ck, "indexer_declaration") == 0 || strcmp(ck, "property_declaration") == 0 ||
            strcmp(ck, "event_declaration") == 0 || strcmp(ck, "local_function_statement") == 0 ||
            strcmp(ck, "namespace_declaration") == 0 ||
            strcmp(ck, "file_scoped_namespace_declaration") == 0) {
            continue;
        }
        cs_resolve_calls_in_node(ctx, c);
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
    if (strcmp(kind, "if_statement") == 0 || strcmp(kind, "switch_statement") == 0 ||
        strcmp(kind, "switch_expression") == 0 || strcmp(kind, "for_statement") == 0 ||
        strcmp(kind, "for_each_statement") == 0 || strcmp(kind, "foreach_statement") == 0 ||
        strcmp(kind, "while_statement") == 0 || strcmp(kind, "do_statement") == 0 ||
        strcmp(kind, "try_statement") == 0) {
        cs_invalidate_conditionally_assigned_callables(ctx, node);
    }
}

/* ── method/constructor processing ──────────────────────────────── */

static void cs_collect_type_params(CSLSPContext *ctx, TSNode node, const char ***out_names,
                                   int *out_count) {
    *out_names = NULL;
    *out_count = 0;
    TSNode tplist = ts_node_child_by_field_name(node, "type_parameters", 15);
    if (ts_node_is_null(tplist))
        tplist = cs_child_named_kind(node, "type_parameter_list");
    if (ts_node_is_null(tplist))
        return;
    uint32_t nc = ts_node_child_count(tplist);
    int cap = 4;
    const char **arr = (const char **)cbm_arena_alloc(ctx->arena, (size_t)cap * sizeof(*arr));
    if (!arr)
        return;
    int n = 0;
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_child(tplist, i);
        if (ts_node_is_null(c) || !ts_node_is_named(c))
            continue;
        if (strcmp(ts_node_type(c), "type_parameter") != 0)
            continue;
        TSNode id = cs_first_named_child(c);
        if (ts_node_is_null(id))
            continue;
        char *name = cs_node_text(ctx, id);
        if (!name)
            continue;
        if (n + 1 >= cap) {
            int new_cap = cap * 2;
            const char **ne =
                (const char **)cbm_arena_alloc(ctx->arena, (size_t)new_cap * sizeof(*ne));
            if (!ne)
                break;
            for (int j = 0; j < n; j++)
                ne[j] = arr[j];
            arr = ne;
            cap = new_cap;
        }
        arr[n++] = name;
    }
    arr[n] = NULL;
    *out_names = arr;
    *out_count = n;
}

static void cs_process_function_like(CSLSPContext *ctx, TSNode node) {
    const char *kind = ts_node_type(node);
    bool is_method =
        (strcmp(kind, "method_declaration") == 0 || strcmp(kind, "local_function_statement") == 0);
    bool is_ctor = strcmp(kind, "constructor_declaration") == 0;
    bool is_dtor = strcmp(kind, "destructor_declaration") == 0;
    bool is_property = strcmp(kind, "property_declaration") == 0;
    bool is_indexer = strcmp(kind, "indexer_declaration") == 0;
    bool is_op = strcmp(kind, "operator_declaration") == 0 ||
                 strcmp(kind, "conversion_operator_declaration") == 0;

    CBMScope *saved_scope = ctx->current_scope;
    const char *saved_func = ctx->enclosing_func_qn;
    const char **saved_tp = ctx->type_param_names;
    const CBMType **saved_tp_args = ctx->type_param_args;
    int saved_tp_count = ctx->type_param_count;

    ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);

    /* Determine func short name + QN. */
    const char *short_name = NULL;
    if (is_method) {
        TSNode nm = ts_node_child_by_field_name(node, "name", 4);
        if (!ts_node_is_null(nm))
            short_name = cs_node_text(ctx, nm);
    } else if (is_ctor) {
        short_name = ".ctor";
    } else if (is_dtor) {
        short_name = ".dtor";
    } else if (is_property) {
        TSNode nm = ts_node_child_by_field_name(node, "name", 4);
        if (!ts_node_is_null(nm))
            short_name = cs_node_text(ctx, nm);
    } else if (is_indexer) {
        short_name = "this[]";
    } else if (is_op) {
        TSNode op = ts_node_child_by_field_name(node, "operator", 8);
        if (!ts_node_is_null(op))
            short_name = cs_node_text(ctx, op);
    }

    if (short_name) {
        if (ctx->enclosing_class_qn) {
            ctx->enclosing_func_qn =
                cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->enclosing_class_qn, short_name);
        } else if (ctx->module_qn) {
            ctx->enclosing_func_qn =
                cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, short_name);
        } else {
            ctx->enclosing_func_qn = cbm_arena_strdup(ctx->arena, short_name);
        }
    }

    /* Collect generic type parameters. */
    if (is_method) {
        const char **tp_names = NULL;
        int tp_count = 0;
        cs_collect_type_params(ctx, node, &tp_names, &tp_count);
        if (tp_count > 0) {
            const CBMType **args = (const CBMType **)cbm_arena_alloc(
                ctx->arena, (size_t)(tp_count + 1) * sizeof(*args));
            if (args) {
                for (int i = 0; i < tp_count; i++) {
                    args[i] = cbm_type_type_param(ctx->arena, tp_names[i]);
                }
                args[tp_count] = NULL;
                ctx->type_param_names = tp_names;
                ctx->type_param_args = args;
                ctx->type_param_count = tp_count;
            }
        }
    }

    /* Bind parameters. Detect extension method (first param has `this`). */
    bool is_extension = false;
    if (is_method) {
        TSNode params = ts_node_child_by_field_name(node, "parameters", 10);
        if (ts_node_is_null(params))
            params = cs_child_named_kind(node, "parameter_list");
        if (!ts_node_is_null(params)) {
            /* Detect `this` modifier on first parameter. */
            uint32_t nc = ts_node_child_count(params);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode c = ts_node_child(params, i);
                if (ts_node_is_null(c) || !ts_node_is_named(c))
                    continue;
                if (strcmp(ts_node_type(c), "parameter") != 0)
                    continue;
                /* Look for "this" keyword child. */
                uint32_t pc = ts_node_child_count(c);
                for (uint32_t j = 0; j < pc; j++) {
                    TSNode cc = ts_node_child(c, j);
                    if (ts_node_is_null(cc))
                        continue;
                    if (strcmp(ts_node_type(cc), "this") == 0) {
                        is_extension = true;
                        break;
                    }
                }
                break;
            }
            cs_bind_parameters(ctx, params, is_extension, node);
        }
    } else if (is_indexer) {
        TSNode params = cs_child_named_kind(node, "bracketed_parameter_list");
        if (!ts_node_is_null(params))
            cs_bind_parameters(ctx, params, false, (TSNode){0});
    } else if (is_ctor || is_op) {
        TSNode params = cs_child_named_kind(node, "parameter_list");
        if (!ts_node_is_null(params))
            cs_bind_parameters(ctx, params, false, (TSNode){0});
    }

    /* Walk body. */
    TSNode body = ts_node_child_by_field_name(node, "body", 4);
    if (ts_node_is_null(body)) {
        /* Expression-bodied: => expr; */
        TSNode arrow = cs_child_named_kind(node, "arrow_expression_clause");
        if (!ts_node_is_null(arrow)) {
            TSNode expr = cs_first_named_child(arrow);
            if (!ts_node_is_null(expr))
                cs_resolve_calls_in_node(ctx, expr);
        }
    } else {
        cs_resolve_calls_in_node(ctx, body);
    }

    /* Property accessors */
    if (is_property || is_indexer) {
        TSNode accessors = cs_child_named_kind(node, "accessor_list");
        if (!ts_node_is_null(accessors)) {
            uint32_t nc = ts_node_child_count(accessors);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode a = ts_node_child(accessors, i);
                if (ts_node_is_null(a) || !ts_node_is_named(a))
                    continue;
                if (strcmp(ts_node_type(a), "accessor_declaration") != 0)
                    continue;
                TSNode abody = ts_node_child_by_field_name(a, "body", 4);
                if (ts_node_is_null(abody))
                    abody = cs_child_named_kind(a, "block");
                if (!ts_node_is_null(abody))
                    cs_resolve_calls_in_node(ctx, abody);
                else {
                    TSNode arrow = cs_child_named_kind(a, "arrow_expression_clause");
                    if (!ts_node_is_null(arrow)) {
                        TSNode expr = cs_first_named_child(arrow);
                        if (!ts_node_is_null(expr))
                            cs_resolve_calls_in_node(ctx, expr);
                    }
                }
            }
        }
    }

    /* Restore. */
    ctx->current_scope = saved_scope;
    ctx->enclosing_func_qn = saved_func;
    ctx->type_param_names = saved_tp;
    ctx->type_param_args = saved_tp_args;
    ctx->type_param_count = saved_tp_count;
}

/* ── type declaration processing ────────────────────────────────── */

static bool cs_is_member_type_decl(const char *kind) {
    return strcmp(kind, "class_declaration") == 0 || strcmp(kind, "struct_declaration") == 0 ||
           strcmp(kind, "record_declaration") == 0 ||
           strcmp(kind, "record_struct_declaration") == 0 ||
           strcmp(kind, "interface_declaration") == 0;
}

/* List the types the file declares, in the order they stand, with the QN the
 * extractor gives each: the file's module, the types around it and its own name,
 * a generic one with its arity (Outer`1.Inner). NULL when a name is missing. */
static void cs_list_type_decls(CSLSPContext *ctx, TSNode root) {
    int cap = 0;
    ctx->type_decls_listed = true;
    TSTreeCursor cur = ts_tree_cursor_new(root);
    bool more = true;
    while (more) {
        CBM_LSP_WORK(1);
        TSNode n = ts_tree_cursor_current_node(&cur);
        if (ts_node_is_named(n) && cs_is_member_type_decl(ts_node_type(n))) {
            if (ctx->type_decl_count == cap) {
                int grown_cap = cap ? cap * 2 : 16;
                cs_type_decl_t *grown = (cs_type_decl_t *)cbm_arena_alloc(
                    ctx->arena, (size_t)grown_cap * sizeof(*grown));
                if (!grown)
                    break;
                if (cap)
                    memcpy(grown, ctx->type_decls, (size_t)cap * sizeof(*grown));
                ctx->type_decls = grown;
                cap = grown_cap;
            }
            int outer = ctx->type_decl_count - 1;
            while (outer >= 0 && ctx->type_decls[outer].end < ts_node_end_byte(n))
                outer = ctx->type_decls[outer].outer;
            TSNode nm = ts_node_child_by_field_name(n, "name", 4);
            const char *name = ts_node_is_null(nm) ? NULL : cs_node_text(ctx, nm);
            const char **tpn = NULL;
            int tpc = 0;
            cs_collect_type_params(ctx, n, &tpn, &tpc);
            if (name && tpc > 0)
                name = cbm_arena_sprintf(ctx->arena, "%s`%d", name, tpc);
            const char *scope = outer >= 0 ? ctx->type_decls[outer].qn : ctx->module_qn;
            if (name && scope)
                name = cbm_arena_sprintf(ctx->arena, "%s.%s", scope, name);
            else if (outer >= 0)
                name = NULL;
            ctx->type_decls[ctx->type_decl_count++] =
                (cs_type_decl_t){.start = ts_node_start_byte(n),
                                 .end = ts_node_end_byte(n),
                                 .outer = outer,
                                 .qn = name};
        }
        if (ts_tree_cursor_goto_first_child(&cur))
            continue;
        while (more && !ts_tree_cursor_goto_next_sibling(&cur))
            more = ts_tree_cursor_goto_parent(&cur);
    }
    ts_tree_cursor_delete(&cur);
}

/* The QN of the type `node` declares, or of the one whose body holds the member
 * `node`. NULL when there is none, or a name is missing. */
static const char *cs_type_qn_at(CSLSPContext *ctx, TSNode node) {
    if (!ctx->type_decls_listed)
        cs_list_type_decls(ctx, ts_tree_root_node(node.tree));
    uint32_t start = ts_node_start_byte(node);
    int lo = 0;
    int hi = ctx->type_decl_count;
    while (lo < hi) { /* the last type that starts at or before the node */
        int mid = lo + (hi - lo) / 2;
        if (ctx->type_decls[mid].start <= start)
            lo = mid + 1;
        else
            hi = mid;
    }
    int at = lo - 1;
    while (at >= 0 && ctx->type_decls[at].end < ts_node_end_byte(node))
        at = ctx->type_decls[at].outer;
    return at >= 0 ? ctx->type_decls[at].qn : NULL;
}

static void cs_process_type_decl(CSLSPContext *ctx, TSNode node) {
    const char *kind = ts_node_type(node);
    bool is_class = strcmp(kind, "class_declaration") == 0;
    bool is_struct = strcmp(kind, "struct_declaration") == 0;
    bool is_record =
        strcmp(kind, "record_declaration") == 0 || strcmp(kind, "record_struct_declaration") == 0;
    bool is_iface = strcmp(kind, "interface_declaration") == 0;
    bool is_enum = strcmp(kind, "enum_declaration") == 0;
    (void)is_struct;
    (void)is_record;
    (void)is_iface;

    TSNode nm = ts_node_child_by_field_name(node, "name", 4);
    if (ts_node_is_null(nm)) {
        ctx->debug &&fprintf(stderr, "[cs_lsp] type decl missing name\n");
        return;
    }
    char *cname = cs_node_text(ctx, nm);
    if (!cname)
        return;

    const char *saved_class = ctx->enclosing_class_qn;
    const char *saved_base = ctx->enclosing_base_qn;
    const char **saved_ifs = ctx->enclosing_iface_qns;
    const char **saved_tp = ctx->type_param_names;
    const CBMType **saved_tp_args = ctx->type_param_args;
    int saved_tp_count = ctx->type_param_count;
    /* A nested type does not inherit the bases of the type around it. */
    ctx->enclosing_base_qn = NULL;
    ctx->enclosing_iface_qns = NULL;

    /* Compute QN: prefer module-qn-prefixed (matches unified extractor),
     * even though the C# `namespace` is also tracked for resolution. A nested
     * type's QN goes through the type around it. */
    const char *scope_qn = saved_class ? saved_class : ctx->module_qn;
    if (scope_qn) {
        ctx->enclosing_class_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", scope_qn, cname);
    } else {
        ctx->enclosing_class_qn = cbm_arena_strdup(ctx->arena, cname);
    }

    /* Type parameters. */
    const char **tp_names = NULL;
    int tp_count = 0;
    cs_collect_type_params(ctx, node, &tp_names, &tp_count);
    /* A generic type's QN carries its arity, as the extractor writes it
     * (emit_class_def): `class Svc<T>` is Svc`1, so its own methods resolve. */
    if (tp_count > 0 && ctx->enclosing_class_qn) {
        ctx->enclosing_class_qn =
            cbm_arena_sprintf(ctx->arena, "%s`%d", ctx->enclosing_class_qn, tp_count);
    }
    if (tp_count > 0) {
        const CBMType **args =
            (const CBMType **)cbm_arena_alloc(ctx->arena, (size_t)(tp_count + 1) * sizeof(*args));
        if (args) {
            for (int i = 0; i < tp_count; i++) {
                args[i] = cbm_type_type_param(ctx->arena, tp_names[i]);
            }
            args[tp_count] = NULL;
            ctx->type_param_names = tp_names;
            ctx->type_param_args = args;
            ctx->type_param_count = tp_count;
        }
    }

    /* Base list -> enclosing_base_qn + enclosing_iface_qns. */
    {
        TSNode bl = cs_child_named_kind(node, "base_list");
        if (!ts_node_is_null(bl)) {
            uint32_t nc = ts_node_child_count(bl);
            int icap = 4, icount = 0;
            const char **ifs =
                (const char **)cbm_arena_alloc(ctx->arena, (size_t)icap * sizeof(*ifs));
            for (uint32_t i = 0; i < nc; i++) {
                TSNode c = ts_node_child(bl, i);
                if (ts_node_is_null(c) || !ts_node_is_named(c))
                    continue;
                char *t = cs_node_text(ctx, c);
                if (!t)
                    continue;
                /* With its type arguments: `Base<T>` binds the arity-1 type
                 * (Base`1) first, the plain name after (#3357). */
                const char *qn = cs_resolve_type_name(ctx, t);
                if (!qn)
                    continue;
                /* Heuristic: first base whose registry says is_interface=true
                 * goes to interfaces; first non-interface goes to base. */
                const CBMRegisteredType *rt = cs_lookup_type_qn(ctx, qn);
                if (rt && rt->is_interface) {
                    if (icount + 1 >= icap) {
                        int nc2 = icap * 2;
                        const char **ne =
                            (const char **)cbm_arena_alloc(ctx->arena, (size_t)nc2 * sizeof(*ne));
                        if (!ne)
                            continue;
                        for (int j = 0; j < icount; j++)
                            ne[j] = ifs[j];
                        ifs = ne;
                        icap = nc2;
                    }
                    ifs[icount++] = qn;
                } else {
                    if (!ctx->enclosing_base_qn)
                        ctx->enclosing_base_qn = qn;
                    else {
                        if (icount + 1 >= icap) {
                            int nc2 = icap * 2;
                            const char **ne = (const char **)cbm_arena_alloc(
                                ctx->arena, (size_t)nc2 * sizeof(*ne));
                            if (!ne)
                                continue;
                            for (int j = 0; j < icount; j++)
                                ne[j] = ifs[j];
                            ifs = ne;
                            icap = nc2;
                        }
                        ifs[icount++] = qn;
                    }
                }
            }
            ifs[icount] = NULL;
            ctx->enclosing_iface_qns = ifs;
        }
    }

    /* Walk body. Enums don't have methods worth resolving; skip recurse. */
    if (!is_enum) {
        TSNode body = ts_node_child_by_field_name(node, "body", 4);
        if (ts_node_is_null(body))
            body = cs_child_named_kind(node, "declaration_list");
        if (!ts_node_is_null(body)) {
            uint32_t nc = ts_node_child_count(body);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode c = ts_node_child(body, i);
                if (ts_node_is_null(c) || !ts_node_is_named(c))
                    continue;
                const char *k = ts_node_type(c);
                if (strcmp(k, "method_declaration") == 0 ||
                    strcmp(k, "constructor_declaration") == 0 ||
                    strcmp(k, "destructor_declaration") == 0 ||
                    strcmp(k, "operator_declaration") == 0 ||
                    strcmp(k, "conversion_operator_declaration") == 0 ||
                    strcmp(k, "indexer_declaration") == 0 ||
                    strcmp(k, "property_declaration") == 0 || strcmp(k, "event_declaration") == 0) {
                    cs_process_function_like(ctx, c);
                } else if (strcmp(k, "class_declaration") == 0 ||
                           strcmp(k, "struct_declaration") == 0 ||
                           strcmp(k, "record_declaration") == 0 ||
                           strcmp(k, "interface_declaration") == 0 ||
                           strcmp(k, "enum_declaration") == 0) {
                    /* Nested type. Recurse, but with the OUTER class's
                     * enclosing_class_qn replaced. */
                    cs_process_type_decl(ctx, c);
                }
            }
        }
        /* Records with primary constructor parameter list — bind in a synthetic
         * `.ctor` scope so any default-value expressions get resolved. */
        TSNode pctor = cs_child_named_kind(node, "parameter_list");
        if (!ts_node_is_null(pctor)) {
            CBMScope *prev = ctx->current_scope;
            ctx->current_scope = cbm_scope_push(ctx->arena, prev);
            const char *prev_func = ctx->enclosing_func_qn;
            ctx->enclosing_func_qn =
                cbm_arena_sprintf(ctx->arena, "%s..ctor", ctx->enclosing_class_qn);
            cs_bind_parameters(ctx, pctor, false, (TSNode){0});
            ctx->enclosing_func_qn = prev_func;
            ctx->current_scope = prev;
        }
    }
    (void)is_class;

    ctx->enclosing_class_qn = saved_class;
    ctx->enclosing_base_qn = saved_base;
    ctx->enclosing_iface_qns = saved_ifs;
    ctx->type_param_names = saved_tp;
    ctx->type_param_args = saved_tp_args;
    ctx->type_param_count = saved_tp_count;
}

/* ── using collection ───────────────────────────────────────────── */

/* The name of the namespace that `ns_node` declares inside `outer` (NULL: none). */
static const char *cs_inner_namespace(CSLSPContext *ctx, const char *outer, TSNode ns_node) {
    TSNode nm = ts_node_child_by_field_name(ns_node, "name", 4);
    char *raw = ts_node_is_null(nm) ? NULL : cs_node_text(ctx, nm);
    const char *name = raw ? cs_normalize_name(ctx->arena, raw) : NULL;
    return !name ? outer : outer ? cbm_arena_sprintf(ctx->arena, "%s.%s", outer, name) : name;
}

static void cs_collect_imports(CSLSPContext *ctx, TSNode root) {
    /* Walk the entire tree once at top — using directives can appear at file
     * scope or inside namespace blocks. `in_ns` records per stacked node
     * whether it sits inside a namespace declaration: a block namespace's
     * body, or the compilation-unit siblings after a file-scoped namespace
     * (the grammar may attach those either way); `ns` is that namespace. */
    typedef struct {
        TSNode node;
        bool in_ns;
        const char *ns;
    } cs_import_walk_t;
    enum { CS_IMPORT_WALK_INLINE = 256 };
    cs_import_walk_t held[CS_IMPORT_WALK_INLINE];
    cs_import_walk_t *stack = held;
    int top = 0, capacity = CS_IMPORT_WALK_INLINE;
    stack[top++] = (cs_import_walk_t){.node = root, .in_ns = false};
    while (top > 0) {
        TSNode n = stack[--top].node;
        bool n_in_ns = stack[top].in_ns;
        const char *n_ns = stack[top].ns;
        if (ts_node_is_null(n))
            continue;
        const char *k = ts_node_type(n);
        if (strcmp(k, "using_directive") == 0) {
            /* Inspect modifiers and target. tree-sitter-c-sharp uses the
             * `alias` field on using_directive for the alias name (in
             * `using A = X;` the field "alias" holds A). When the field
             * isn't populated (older grammar), we detect aliasing by the
             * presence of an `=` token between identifier children. */
            bool is_global = false;
            bool is_static = false;
            bool is_alias = false;
            const char *alias_name = NULL;
            const char *target = NULL;
            TSNode alias_node = ts_node_child_by_field_name(n, "alias", 5);
            if (!ts_node_is_null(alias_node)) {
                is_alias = true;
                char *t = cs_node_text(ctx, alias_node);
                if (t)
                    alias_name = t;
            }
            /* Detect `=` token between named children to flag aliasing
             * even when the `alias` field isn't populated. */
            uint32_t nc = ts_node_child_count(n);
            bool seen_equals = false;
            TSNode pre_eq;
            memset(&pre_eq, 0, sizeof(pre_eq));
            TSNode post_eq;
            memset(&post_eq, 0, sizeof(post_eq));
            for (uint32_t i = 0; i < nc; i++) {
                TSNode c = ts_node_child(n, i);
                if (ts_node_is_null(c))
                    continue;
                const char *ck = ts_node_type(c);
                /* Tokens (anonymous and named alike) for keywords + `=`. */
                if (strcmp(ck, "global") == 0) {
                    is_global = true;
                    continue;
                }
                if (strcmp(ck, "static") == 0) {
                    is_static = true;
                    continue;
                }
                if (strcmp(ck, "=") == 0) {
                    seen_equals = true;
                    continue;
                }
                if (!ts_node_is_named(c))
                    continue;
                if (strcmp(ck, "name_equals") == 0) {
                    /* Older grammar variant. */
                    is_alias = true;
                    TSNode id = cs_first_named_child(c);
                    if (!ts_node_is_null(id))
                        alias_name = cs_node_text(ctx, id);
                    continue;
                }
                /* identifier / qualified_name / generic_name. */
                if (!seen_equals && ts_node_is_null(pre_eq)) {
                    pre_eq = c;
                } else if (seen_equals && ts_node_is_null(post_eq)) {
                    post_eq = c;
                }
            }
            if (seen_equals && !ts_node_is_null(pre_eq) && !ts_node_is_null(post_eq)) {
                /* `using <pre_eq> = <post_eq>;` — aliasing. */
                is_alias = true;
                if (!alias_name) {
                    char *t = cs_node_text(ctx, pre_eq);
                    if (t)
                        alias_name = t;
                }
                char *t = cs_node_text(ctx, post_eq);
                if (t)
                    target = cs_normalize_name(ctx->arena, t);
            } else if (!ts_node_is_null(pre_eq) && !target) {
                /* Non-aliased: `using X;` — pre_eq is the target. */
                char *t = cs_node_text(ctx, pre_eq);
                if (t)
                    target = cs_normalize_name(ctx->arena, t);
            }
            if (target) {
                cs_using_place_t place = n_in_ns ? CS_USING_IN_NAMESPACE : CS_USING_OF_FILE;
                if (is_alias) {
                    cs_add_using_scoped(ctx, CBM_CS_USING_ALIAS, alias_name ? alias_name : "",
                                        target, is_global, place, n_ns);
                } else if (is_static) {
                    cs_add_using_scoped(ctx, CBM_CS_USING_STATIC, "", target, is_global, place,
                                        n_ns);
                } else {
                    cs_add_using_scoped(ctx, CBM_CS_USING_NAMESPACE, "", target, is_global, place,
                                        n_ns);
                }
            }
        }
        /* Push children for traversal. We don't recurse into method bodies
         * (using directives can't appear there), but namespace bodies may
         * contain more usings. */
        bool is_ns = strcmp(k, "namespace_declaration") == 0 ||
                     strcmp(k, "file_scoped_namespace_declaration") == 0;
        bool child_in_ns = n_in_ns || is_ns;
        const char *child_ns = is_ns ? cs_inner_namespace(ctx, n_ns, n) : n_ns;
        uint32_t cnc = ts_node_child_count(n);
        for (uint32_t i = 0; i < cnc; i++) {
            TSNode c = ts_node_child(n, i);
            if (ts_node_is_null(c))
                continue;
            const char *ck = ts_node_type(c);
            if (strcmp(ck, "method_declaration") == 0 ||
                strcmp(ck, "constructor_declaration") == 0 || strcmp(ck, "block") == 0) {
                continue;
            }
            if (top == capacity) {
                cs_import_walk_t *grown =
                    cbm_arena_alloc(ctx->arena, (size_t)capacity * 2 * sizeof(*grown));
                if (!grown)
                    return;
                memcpy(grown, stack, (size_t)top * sizeof(*grown));
                stack = grown;
                capacity *= 2;
            }
            stack[top++] = (cs_import_walk_t){.node = c, .in_ns = child_in_ns, .ns = child_ns};
            /* A file-scoped namespace covers the siblings that follow it. */
            if (strcmp(ck, "file_scoped_namespace_declaration") == 0) {
                child_in_ns = true;
                child_ns = cs_inner_namespace(ctx, n_ns, c);
            }
        }
    }
}

/* ── namespace collection ───────────────────────────────────────── */

static void cs_collect_namespace(CSLSPContext *ctx, TSNode ns_node, bool file_scoped) {
    TSNode nm = ts_node_child_by_field_name(ns_node, "name", 4);
    if (ts_node_is_null(nm))
        return;
    char *raw = cs_node_text(ctx, nm);
    if (!raw)
        return;
    const char *normalized = cs_normalize_name(ctx->arena, raw);
    cs_namespace_push(ctx, normalized);
    /* Walk body — file-scoped namespaces have body items as siblings of nm.
     * Block-style have a body node. */
    if (file_scoped) {
        /* The file-scoped namespace's siblings (in the compilation_unit, after
         * the namespace decl) are the contents — handled by the caller's
         * top-level walk. We just push the namespace and return. */
        return;
    }
    TSNode body = ts_node_child_by_field_name(ns_node, "body", 4);
    if (ts_node_is_null(body))
        body = cs_child_named_kind(ns_node, "declaration_list");
    if (!ts_node_is_null(body)) {
        uint32_t nc = ts_node_child_count(body);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_child(body, i);
            if (ts_node_is_null(c) || !ts_node_is_named(c))
                continue;
            const char *ck = ts_node_type(c);
            if (strcmp(ck, "namespace_declaration") == 0) {
                cs_collect_namespace(ctx, c, false);
            } else if (strcmp(ck, "file_scoped_namespace_declaration") == 0) {
                cs_collect_namespace(ctx, c, true);
            } else if (strcmp(ck, "class_declaration") == 0 ||
                       strcmp(ck, "struct_declaration") == 0 ||
                       strcmp(ck, "record_declaration") == 0 ||
                       strcmp(ck, "interface_declaration") == 0 ||
                       strcmp(ck, "enum_declaration") == 0) {
                cs_process_type_decl(ctx, c);
            }
        }
    }
    cs_namespace_pop(ctx);
}

/* ── top-level walk ─────────────────────────────────────────────── */

void cs_lsp_process_file(CSLSPContext *ctx, TSNode root) {
    if (ts_node_is_null(root))
        return;

    /* Pass 1: collect using directives. */
    cs_collect_imports(ctx, root);

    /* Pass 2: walk top-level. file-scoped namespaces apply to ALL siblings,
     * so we keep the namespace pushed for the rest of the walk. */
    // Collect top-level children once (O(n)); ts_node_child(root,i) is O(i) → O(n²).
    uint32_t kn = 0;
    TSNode *kids = cbm_lsp_collect_children(ctx->arena, root, &kn);
    bool file_scoped_active = false;
    for (uint32_t i = 0; i < kn; i++) {
        TSNode c = kids[i];
        if (!ts_node_is_named(c))
            continue;
        const char *k = ts_node_type(c);
        if (strcmp(k, "using_directive") == 0)
            continue;
        if (strcmp(k, "file_scoped_namespace_declaration") == 0) {
            cs_collect_namespace(ctx, c, true);
            file_scoped_active = true;
        } else if (strcmp(k, "namespace_declaration") == 0) {
            cs_collect_namespace(ctx, c, false);
        } else if (strcmp(k, "class_declaration") == 0 || strcmp(k, "struct_declaration") == 0 ||
                   strcmp(k, "record_declaration") == 0 ||
                   strcmp(k, "interface_declaration") == 0 || strcmp(k, "enum_declaration") == 0) {
            cs_process_type_decl(ctx, c);
        } else if (strcmp(k, "global_statement") == 0 || strcmp(k, "expression_statement") == 0 ||
                   strcmp(k, "if_statement") == 0 || strcmp(k, "for_statement") == 0 ||
                   strcmp(k, "foreach_statement") == 0 || strcmp(k, "for_each_statement") == 0 ||
                   strcmp(k, "while_statement") == 0 ||
                   strcmp(k, "local_declaration_statement") == 0 ||
                   strcmp(k, "return_statement") == 0) {
            /* Top-level statements (Program.cs without explicit Main).
             * We treat them as a synthetic enclosing function `<top>` so
             * the resolved-call array carries the caller correctly. */
            const char *saved = ctx->enclosing_func_qn;
            if (!saved && ctx->module_qn) {
                ctx->enclosing_func_qn = ctx->module_qn;
            }
            cs_resolve_calls_in_node(ctx, c);
            ctx->enclosing_func_qn = saved;
        }
    }
    if (file_scoped_active && ctx->namespace_count > 0)
        cs_namespace_pop(ctx);
}

/* ── registry building from defs ─────────────────────────────────── */

/* Parse a parenthesized signature like `(int x, string s = "")` into
 * NULL-terminated arrays of param names + types. Best-effort: drops
 * default-value expressions, ignores ref/out/in modifiers. */
static void cs_parse_signature(CBMArena *arena, const char *signature, CSLSPContext *ctx,
                               const char ***out_names, const CBMType ***out_types) {
    *out_names = NULL;
    *out_types = NULL;
    if (!signature)
        return;
    const char *p = signature;
    while (*p == ' ' || *p == '(')
        p++;
    /* Walk param-by-param. We split on top-level ',' (ignoring those inside
     * generic <> brackets). */
    int cap = 8;
    int count = 0;
    const char **names = (const char **)cbm_arena_alloc(arena, (size_t)cap * sizeof(*names));
    const CBMType **types = (const CBMType **)cbm_arena_alloc(arena, (size_t)cap * sizeof(*types));
    if (!names || !types)
        return;

    while (*p && *p != ')') {
        /* Skip leading whitespace. */
        while (*p == ' ' || *p == '\t' || *p == ',')
            p++;
        if (!*p || *p == ')')
            break;
        /* Skip param modifiers: ref, out, in, params, this. */
        const char *modifiers[] = {"ref ", "out ", "in ", "params ", "this "};
        bool ate;
        do {
            ate = false;
            for (int m = 0; m < 5; m++) {
                size_t ml = strlen(modifiers[m]);
                if (strncmp(p, modifiers[m], ml) == 0) {
                    p += ml;
                    ate = true;
                }
            }
        } while (ate);
        /* Read type tokens until we hit a name. The type may include '<...>'
         * or '[]'. The name is the last token before ',' or '=' or ')'. */
        const char *type_start = p;
        int depth = 0;
        const char *last_space = NULL;
        while (*p && (depth > 0 || (*p != ',' && *p != ')' && *p != '='))) {
            if (*p == '<')
                depth++;
            else if (*p == '>')
                depth--;
            else if (depth == 0 && (*p == ' ' || *p == '\t'))
                last_space = p;
            p++;
        }
        const char *name_end = p;
        while (name_end > type_start && (name_end[-1] == ' ' || name_end[-1] == '\t'))
            name_end--;
        if (!last_space) {
            /* No name — treat the whole token as the type with synthetic name. */
            char *type_text = cbm_arena_strndup(arena, type_start, (size_t)(name_end - type_start));
            const CBMType *t = cbm_type_unknown();
            if (ctx)
                t = cs_resolve_type_name(ctx, type_text)
                        ? cbm_type_named(ctx->arena, cs_resolve_type_name(ctx, type_text))
                        : cbm_type_unknown();
            (void)t;
            if (count + 1 >= cap)
                break;
            names[count] = cbm_arena_sprintf(arena, "_arg%d", count);
            types[count] = t;
            count++;
        } else {
            char *type_text =
                cbm_arena_strndup(arena, type_start, (size_t)(last_space - type_start));
            char *pname =
                cbm_arena_strndup(arena, last_space + 1, (size_t)(name_end - last_space - 1));
            const CBMType *t = cbm_type_unknown();
            if (ctx) {
                const char *resolved = cs_resolve_type_name(ctx, type_text);
                if (resolved)
                    t = cbm_type_named(ctx->arena, resolved);
            }
            if (count + 1 >= cap)
                break;
            names[count] = pname;
            types[count] = t;
            count++;
        }
        /* Skip default value if any. */
        if (*p == '=') {
            int d = 0;
            while (*p && (d > 0 || (*p != ',' && *p != ')'))) {
                if (*p == '(' || *p == '<')
                    d++;
                else if (*p == ')' || *p == '>') {
                    if (d == 0)
                        break;
                    d--;
                }
                p++;
            }
        }
        if (*p == ',')
            p++;
    }
    if (count + 1 < cap) {
        names[count] = NULL;
        types[count] = NULL;
        *out_names = names;
        *out_types = types;
    }
}

static void cs_register_type_decls(CSLSPContext *ctx, CBMTypeRegistry *reg, TSNode root) {
    /* We rely on CBMFileResult.defs entries already being filled by the
     * unified extractor. This function is reserved for future expansions
     * (e.g. parsing field declarations directly from the AST). */
    (void)ctx;
    (void)reg;
    (void)root;
}

/* ── field/property collection from AST ─────────────────────────── */

typedef struct {
    const char *class_qn;
    const char **field_names;
    const CBMType **field_types;
    int count;
    int cap;
} cs_fields_t;

typedef struct {
    cs_fields_t *items;
    int count;
    int cap;
} cs_fields_table_t;

static cs_fields_t *cs_fields_get(CBMArena *arena, cs_fields_table_t *tab, const char *class_qn) {
    for (int i = 0; i < tab->count; i++) {
        if (strcmp(tab->items[i].class_qn, class_qn) == 0)
            return &tab->items[i];
    }
    if (tab->count + 1 >= tab->cap) {
        int new_cap = tab->cap ? tab->cap * 2 : 8;
        cs_fields_t *ne = (cs_fields_t *)cbm_arena_alloc(arena, (size_t)new_cap * sizeof(*ne));
        if (!ne)
            return NULL;
        for (int i = 0; i < tab->count; i++)
            ne[i] = tab->items[i];
        tab->items = ne;
        tab->cap = new_cap;
    }
    cs_fields_t *slot = &tab->items[tab->count++];
    memset(slot, 0, sizeof(*slot));
    slot->class_qn = class_qn;
    slot->cap = 8;
    slot->field_names =
        (const char **)cbm_arena_alloc(arena, (size_t)slot->cap * sizeof(*slot->field_names));
    slot->field_types =
        (const CBMType **)cbm_arena_alloc(arena, (size_t)slot->cap * sizeof(*slot->field_types));
    return slot;
}

static void cs_fields_add_debug(CBMArena *arena, cs_fields_t *f, const char *name,
                                const CBMType *type, bool debug);

static void cs_fields_add(CBMArena *arena, cs_fields_t *f, const char *name, const CBMType *type) {
    cs_fields_add_debug(arena, f, name, type, false);
}

static void cs_fields_add_debug(CBMArena *arena, cs_fields_t *f, const char *name,
                                const CBMType *type, bool debug) {
    (void)debug;
    if (!f || !name)
        return;
    /* Dedupe. */
    for (int i = 0; i < f->count; i++) {
        if (strcmp(f->field_names[i], name) == 0)
            return;
    }
    if (f->count + 2 >= f->cap) {
        int new_cap = f->cap * 2;
        const char **nn = (const char **)cbm_arena_alloc(arena, (size_t)new_cap * sizeof(*nn));
        const CBMType **nt =
            (const CBMType **)cbm_arena_alloc(arena, (size_t)new_cap * sizeof(*nt));
        if (!nn || !nt)
            return;
        for (int i = 0; i < f->count; i++) {
            nn[i] = f->field_names[i];
            nt[i] = f->field_types[i];
        }
        f->field_names = nn;
        f->field_types = nt;
        f->cap = new_cap;
    }
    f->field_names[f->count] = cbm_arena_strdup(arena, name);
    f->field_types[f->count] = type ? type : cbm_type_unknown();
    f->count++;
    f->field_names[f->count] = NULL;
    f->field_types[f->count] = NULL;
}

enum { CS_WALK_STACK_INLINE = 512 };

static bool cs_walk_stack_push(TSNode **stack, int *cap, int *top, TSNode n,
                               const TSNode *inline_buf, const char *walker) {
    if (*top >= *cap && !cbm_walk_stack_reserve((void **)stack, cap, *top + 1, sizeof(TSNode),
                                                inline_buf, walker)) {
        return false;
    }
    (*stack)[(*top)++] = n;
    return true;
}

static void cs_collect_class_fields(CSLSPContext *ctx, CBMTypeRegistry *reg, TSNode root,
                                    cs_fields_table_t *tab) {
    if (ts_node_is_null(root))
        return;
    /* Walk the AST and collect field/property/event declarations into tab.
     * We need the namespace + using context to resolve types, so this runs
     * after cs_collect_imports. The stack grows on demand so wide types are
     * never truncated (#2388). */
    TSNode inline_stack[CS_WALK_STACK_INLINE];
    TSNode *stack = inline_stack;
    int cap = CS_WALK_STACK_INLINE;
    int top = 0;
    bool walking = true;
    stack[top++] = root;
    TSTreeCursor cur = ts_tree_cursor_new(root);
    while (walking && top > 0) {
        TSNode n = stack[--top];
        if (ts_node_is_null(n))
            continue;
        const char *k = ts_node_type(n);

        if (strcmp(k, "field_declaration") == 0 || strcmp(k, "property_declaration") == 0 ||
            strcmp(k, "event_field_declaration") == 0) {
            /* Find enclosing class/struct/record. */
            const char *cls_qn = cs_type_qn_at(ctx, n);
            if (cls_qn) {
                cs_fields_t *f = cs_fields_get(ctx->arena, tab, cls_qn);
                if (strcmp(k, "field_declaration") == 0 ||
                    strcmp(k, "event_field_declaration") == 0) {
                    TSNode vd = cs_child_named_kind(n, "variable_declaration");
                    if (!ts_node_is_null(vd)) {
                        TSNode tnode = ts_node_child_by_field_name(vd, "type", 4);
                        if (ts_node_is_null(tnode))
                            tnode = cs_first_named_child(vd);
                        const CBMType *t = ts_node_is_null(tnode) ? cbm_type_unknown()
                                                                  : cs_parse_type_node(ctx, tnode);
                        uint32_t vc = ts_node_child_count(vd);
                        for (uint32_t i = 0; i < vc; i++) {
                            TSNode c = ts_node_child(vd, i);
                            if (ts_node_is_null(c) || !ts_node_is_named(c))
                                continue;
                            if (strcmp(ts_node_type(c), "variable_declarator") != 0)
                                continue;
                            TSNode id = cs_child_named_kind(c, "identifier");
                            if (ts_node_is_null(id))
                                id = ts_node_child_by_field_name(c, "name", 4);
                            if (ts_node_is_null(id))
                                continue;
                            char *fn = cs_node_text(ctx, id);
                            if (fn)
                                cs_fields_add_debug(ctx->arena, f, fn, t, ctx->debug);
                        }
                    }
                } else {
                    /* property */
                    TSNode tnode = ts_node_child_by_field_name(n, "type", 4);
                    TSNode nm = ts_node_child_by_field_name(n, "name", 4);
                    if (!ts_node_is_null(tnode) && !ts_node_is_null(nm)) {
                        const CBMType *t = cs_parse_type_node(ctx, tnode);
                        char *fn = cs_node_text(ctx, nm);
                        if (fn)
                            cs_fields_add_debug(ctx->arena, f, fn, t, ctx->debug);
                    }
                }
            }
        }

        /* Primary constructor parameters of records / classes — register as fields */
        if (strcmp(k, "record_declaration") == 0 || strcmp(k, "record_struct_declaration") == 0 ||
            strcmp(k, "class_declaration") == 0 || strcmp(k, "struct_declaration") == 0) {
            TSNode params = cs_child_named_kind(n, "parameter_list");
            if (!ts_node_is_null(params)) {
                const char *cls_qn = cs_type_qn_at(ctx, n);
                if (cls_qn) {
                    cs_fields_t *f = cs_fields_get(ctx->arena, tab, cls_qn);
                    uint32_t pc = ts_node_child_count(params);
                    for (uint32_t i = 0; i < pc; i++) {
                        TSNode c = ts_node_child(params, i);
                        if (ts_node_is_null(c) || !ts_node_is_named(c))
                            continue;
                        if (strcmp(ts_node_type(c), "parameter") != 0)
                            continue;
                        TSNode tn = ts_node_child_by_field_name(c, "type", 4);
                        TSNode pn = ts_node_child_by_field_name(c, "name", 4);
                        if (ts_node_is_null(tn) || ts_node_is_null(pn))
                            continue;
                        const CBMType *t = cs_parse_type_node(ctx, tn);
                        char *pname = cs_node_text(ctx, pn);
                        if (pname)
                            cs_fields_add(ctx->arena, f, pname, t);
                    }
                }
            }
        }

        if (ts_node_child_count(n) > 0) {
            ts_tree_cursor_reset(&cur, n);
            if (ts_tree_cursor_goto_first_child(&cur)) {
                do {
                    TSNode c = ts_tree_cursor_current_node(&cur);
                    if (ts_node_is_null(c))
                        continue;
                    const char *ck = ts_node_type(c);
                    /* Skip method/ctor bodies — fields can't be there. */
                    if (strcmp(ck, "method_declaration") == 0 ||
                        strcmp(ck, "constructor_declaration") == 0 ||
                        strcmp(ck, "destructor_declaration") == 0 ||
                        strcmp(ck, "operator_declaration") == 0 ||
                        strcmp(ck, "indexer_declaration") == 0 || strcmp(ck, "block") == 0) {
                        continue;
                    }
                    if (!cs_walk_stack_push(&stack, &cap, &top, c, inline_stack,
                                            "cs_class_fields")) {
                        walking = false;
                        break;
                    }
                } while (ts_tree_cursor_goto_next_sibling(&cur));
            }
        }
    }
    ts_tree_cursor_delete(&cur);
    cbm_walk_stack_release(stack, inline_stack);
    (void)reg;
}

/* ── extract method return types directly from AST ──────────────
 *
 * The unified extractor leaves CBMDefinition.return_type NULL for C#
 * methods (the C# code path takes a different branch). Without return
 * types, method-chain resolution like `a.GetB().Tag()` can't propagate
 * the result type from GetB into the next dispatch. To restore the
 * chain we do our own AST pass here, mapping method QNs to their
 * declared return type, then patching the registry's signatures.
 */

typedef struct {
    const char *qn;
    const CBMType *rt;
} cs_method_rt_entry_t;

enum { CS_SCRATCH_ARENA_BLOCK = 4096 };

typedef struct {
    cs_method_rt_entry_t *items;
    int count;
    int cap;
    /* The rows by QN (lsp_name_rows.h), when the caller gives a scratch arena;
     * without one, or once a row could not be filed, the dedup scans. */
    CBMNameRows by_qn;
    CBMArena *rows_arena;
    bool rows_failed;
} cs_method_rt_table_t;

static bool cs_method_rt_seen(const cs_method_rt_table_t *tab, const char *qn) {
    if (tab->rows_arena && !tab->rows_failed) {
        CBM_LSP_WORK(1);
        return cbm_name_rows_lookup(&tab->by_qn, NULL, qn) >= 0;
    }
    for (int i = 0; i < tab->count; i++) {
        CBM_LSP_WORK(1);
        if (strcmp(tab->items[i].qn, qn) == 0)
            return true;
    }
    return false;
}

static void cs_method_rt_add(CBMArena *arena, cs_method_rt_table_t *tab, const char *qn,
                             const CBMType *rt) {
    if (!qn || !rt)
        return;
    if (cs_method_rt_seen(tab, qn))
        return;
    if (tab->count + 1 >= tab->cap) {
        int new_cap = tab->cap ? tab->cap * 2 : 16;
        cs_method_rt_entry_t *ne =
            (cs_method_rt_entry_t *)cbm_arena_alloc(arena, (size_t)new_cap * sizeof(*ne));
        if (!ne)
            return;
        for (int i = 0; i < tab->count; i++)
            ne[i] = tab->items[i];
        tab->items = ne;
        tab->cap = new_cap;
    }
    tab->items[tab->count].qn = qn;
    tab->items[tab->count].rt = rt;
    if (tab->rows_arena && !tab->rows_failed &&
        !cbm_name_rows_add(tab->rows_arena, &tab->by_qn, NULL, qn, tab->count))
        tab->rows_failed = true;
    tab->count++;
}

/* The first registration of `qn` among reg's functions or types. `qns` is a
 * snapshot of their QNs, chained by name (lsp_name_rows.h); nothing registers
 * while a caller uses it. Without a snapshot this is the scan it replaces. */
static int cs_first_func_row(const CBMTypeRegistry *reg, CBMNameRows *rows, CBMArena *arena,
                             const char **qns, const char *qn) {
    if (qns)
        return cbm_name_rows_first(rows, arena, qns, reg->func_count, qn);
    for (int j = 0; j < reg->func_count; j++) {
        CBM_LSP_WORK(1);
        if (reg->funcs[j].qualified_name && strcmp(reg->funcs[j].qualified_name, qn) == 0)
            return j;
    }
    return -1;
}

static int cs_first_type_row(const CBMTypeRegistry *reg, CBMNameRows *rows, CBMArena *arena,
                             const char **qns, const char *qn) {
    if (qns)
        return cbm_name_rows_first(rows, arena, qns, reg->type_count, qn);
    for (int t = 0; t < reg->type_count; t++) {
        CBM_LSP_WORK(1);
        if (reg->types[t].qualified_name && strcmp(reg->types[t].qualified_name, qn) == 0)
            return t;
    }
    return -1;
}

/* The QNs of reg's functions (types: false -> functions), in a scratch arena. */
static const char **cs_qn_snapshot(CBMArena *arena, const CBMTypeRegistry *reg, bool types) {
    int count = types ? reg->type_count : reg->func_count;
    const char **qns =
        count > 0 ? (const char **)cbm_arena_alloc(arena, (size_t)count * sizeof(*qns)) : NULL;
    for (int i = 0; qns && i < count; i++)
        qns[i] = types ? reg->types[i].qualified_name : reg->funcs[i].qualified_name;
    return qns;
}

/* Walk the tree, finding method_declaration / property_declaration nodes
 * and recording (parent_class_qn + "." + method_name → return type). */
static void cs_collect_method_return_types(CSLSPContext *ctx, TSNode root,
                                           cs_method_rt_table_t *tab) {
    if (ts_node_is_null(root))
        return;
    /* Growable DFS stack so wide types never truncate late methods (#2388). */
    TSNode inline_stack[CS_WALK_STACK_INLINE];
    TSNode *stack = inline_stack;
    int cap = CS_WALK_STACK_INLINE;
    int top = 0;
    bool walking = true;
    stack[top++] = root;
    TSTreeCursor cur = ts_tree_cursor_new(root);
    while (walking && top > 0) {
        TSNode n = stack[--top];
        if (ts_node_is_null(n))
            continue;
        const char *k = ts_node_type(n);

        bool is_method = (strcmp(k, "method_declaration") == 0);
        bool is_property = (strcmp(k, "property_declaration") == 0);
        bool is_indexer = (strcmp(k, "indexer_declaration") == 0);
        if (is_method || is_property || is_indexer) {
            /* Find enclosing class. */
            const char *cls_qn = cs_type_qn_at(ctx, n);
            if (!cls_qn) {
                if (ts_node_child_count(n) > 0) {
                    ts_tree_cursor_reset(&cur, n);
                    if (ts_tree_cursor_goto_first_child(&cur)) {
                        do {
                            TSNode c = ts_tree_cursor_current_node(&cur);
                            if (!ts_node_is_null(c) &&
                                !cs_walk_stack_push(&stack, &cap, &top, c, inline_stack,
                                                    "cs_method_return_types")) {
                                walking = false;
                                break;
                            }
                        } while (ts_tree_cursor_goto_next_sibling(&cur));
                    }
                }
                continue;
            }
            TSNode tnode = ts_node_child_by_field_name(n, "type", 4);
            TSNode nm = ts_node_child_by_field_name(n, "name", 4);
            /* tree-sitter-c-sharp doesn't always set the type field on
             * method_declaration. Walk named children to find the return
             * type: it's the first non-modifier non-attribute named child
             * whose kind isn't an identifier matching the method name. */
            if (ts_node_is_null(tnode)) {
                uint32_t cn = ts_node_child_count(n);
                for (uint32_t i = 0; i < cn; i++) {
                    TSNode c = ts_node_child(n, i);
                    if (ts_node_is_null(c) || !ts_node_is_named(c))
                        continue;
                    const char *ck = ts_node_type(c);
                    if (strcmp(ck, "modifier") == 0 || strcmp(ck, "attribute_list") == 0 ||
                        strcmp(ck, "type_parameter_list") == 0)
                        continue;
                    /* The name comes after the type; skip it. */
                    if (!ts_node_is_null(nm) && ts_node_eq(c, nm))
                        continue;
                    if (strcmp(ck, "parameter_list") == 0 || strcmp(ck, "block") == 0 ||
                        strcmp(ck, "arrow_expression_clause") == 0 ||
                        strcmp(ck, "type_parameter_constraints_clause") == 0)
                        break;
                    /* Heuristic: the first remaining named child is the
                     * return type. */
                    tnode = c;
                    break;
                }
            }
            if (is_indexer) {
                const char *short_name = "this[]";
                if (!ts_node_is_null(tnode)) {
                    const CBMType *rt = cs_parse_type_node(ctx, tnode);
                    cs_method_rt_add(ctx->arena, tab,
                                     cbm_arena_sprintf(ctx->arena, "%s.%s", cls_qn, short_name),
                                     rt);
                }
            } else if (!ts_node_is_null(tnode) && !ts_node_is_null(nm)) {
                char *short_name = cs_node_text(ctx, nm);
                if (short_name) {
                    const char **own = NULL;
                    int own_count = 0;
                    if (is_method) {
                        cs_collect_type_params(ctx, n, &own, &own_count);
                    }
                    const CBMType *rt =
                        own_count > 0
                            ? cs_method_type_param(ctx->arena, own, cs_node_text(ctx, tnode))
                            : NULL;
                    rt = rt ? rt : cs_parse_type_node(ctx, tnode);
                    cs_method_rt_add(ctx->arena, tab,
                                     cbm_arena_sprintf(ctx->arena, "%s.%s", cls_qn, short_name),
                                     rt);
                }
            }
        }

        /* Push children unless we're inside a method body. */
        if (ts_node_child_count(n) > 0) {
            ts_tree_cursor_reset(&cur, n);
            if (ts_tree_cursor_goto_first_child(&cur)) {
                do {
                    TSNode c = ts_tree_cursor_current_node(&cur);
                    if (ts_node_is_null(c))
                        continue;
                    const char *ck = ts_node_type(c);
                    if (strcmp(ck, "block") == 0 || strcmp(ck, "arrow_expression_clause") == 0) {
                        continue;
                    }
                    if (!cs_walk_stack_push(&stack, &cap, &top, c, inline_stack,
                                            "cs_method_return_types")) {
                        walking = false;
                        break;
                    }
                } while (ts_tree_cursor_goto_next_sibling(&cur));
            }
        }
    }
    ts_tree_cursor_delete(&cur);
    cbm_walk_stack_release(stack, inline_stack);
}

void cbm_cs_refine_ast_return_types(CSLSPContext *ctx, CBMTypeRegistry *reg, TSNode root) {
    if (!ctx || !reg || ts_node_is_null(root))
        return;

    /* Each method patches the first registration of its QN; the loop starts there. */
    CBMArena scratch;
    cbm_arena_init_lazy(&scratch, CS_SCRATCH_ARENA_BLOCK);
    cs_method_rt_table_t mtab = {0};
    mtab.rows_arena = &scratch;
    cs_collect_method_return_types(ctx, root, &mtab);
    const char **func_qns = mtab.count > 0 ? cs_qn_snapshot(&scratch, reg, false) : NULL;
    CBMNameRows func_rows = {0};
    for (int i = 0; i < mtab.count; i++) {
        const char *qn = mtab.items[i].qn;
        const CBMType *rt = mtab.items[i].rt;
        bool patched = false;
        int first = cs_first_func_row(reg, &func_rows, &scratch, func_qns, qn);
        for (int j = first >= 0 ? first : reg->func_count; j < reg->func_count; j++) {
            if (strcmp(reg->funcs[j].qualified_name, qn) == 0) {
                const CBMType **rets =
                    (const CBMType **)cbm_arena_alloc(ctx->arena, 2 * sizeof(const CBMType *));
                if (rets) {
                    rets[0] = rt;
                    rets[1] = NULL;
                    reg->funcs[j].signature =
                        cbm_type_func_replace_returns(ctx->arena, reg->funcs[j].signature, rets);
                }
                patched = true;
                break;
            }
        }
        (void)patched;
    }
    cbm_arena_destroy(&scratch);
}

/* ── parse return type from CBMDefinition.return_type ──────────── */

static const CBMType *cs_parse_return_type_text(CSLSPContext *ctx, const char *text) {
    if (!text || !*text)
        return cbm_type_unknown();
    const char *p = text;
    while (*p == ' ' || *p == ':')
        p++;
    if (!*p)
        return cbm_type_unknown();
    /* Strip trailing whitespace + '?' nullability. */
    size_t n = strlen(p);
    bool nullable = false;
    while (n > 0 && (p[n - 1] == ' ' || p[n - 1] == '?')) {
        n--;
        nullable = nullable || p[n] == '?';
    }
    if (n == 0)
        return cbm_type_unknown();
    char *trimmed = cbm_arena_strndup(ctx->arena, p, n);
    const char *resolved = cs_resolve_type_name(ctx, trimmed);
    if (!resolved)
        return cbm_type_unknown();
    const char *pre = cs_predefined_alias(resolved);
    const CBMType *t = cbm_type_named(ctx->arena, pre ? pre : resolved);
    return nullable ? cs_nullable_of(ctx->arena, t) : t;
}

static const CBMType *cs_signature_param_type_adapter(CBMArena *arena, const char *text,
                                                      void *parser_ctx) {
    (void)arena;
    CSLSPContext *ctx = (CSLSPContext *)parser_ctx;
    return ctx ? cs_parse_return_type_text(ctx, text) : cbm_type_unknown();
}

/* ── single-file entry: cbm_run_cs_lsp ──────────────────────────── */

void cbm_run_cs_lsp(CBMArena *arena, CBMFileResult *result, const char *source, int source_len,
                    TSNode root) {
    if (!result || !arena || ts_node_is_null(root))
        return;

    CBMTypeRegistry reg;
    cbm_registry_init(&reg, arena);

    /* Phase A: stdlib. */
    cs_register_seed(&reg, arena);

    const char *module_qn = result->module_qn;
    int first_func = reg.func_count;

    /* Phase B: register types + functions from this file's defs. */
    for (int i = 0; i < result->defs.count; i++) {
        CBMDefinition *d = &result->defs.items[i];
        if (!d->qualified_name || !d->name || !d->label)
            continue;

        if (strcmp(d->label, "Class") == 0 || strcmp(d->label, "Interface") == 0 ||
            strcmp(d->label, "Struct") == 0 || strcmp(d->label, "Record") == 0 ||
            strcmp(d->label, "Enum") == 0 || strcmp(d->label, "Type") == 0) {
            CBMRegisteredType rt;
            memset(&rt, 0, sizeof(rt));
            rt.qualified_name = d->qualified_name;
            rt.short_name = cs_registered_short_name(d->qualified_name, d->name);
            rt.namespace_qn = cs_top_level_namespace(d->qualified_name, rt.short_name, module_qn,
                                                     d->decl_namespace);
            rt.is_interface = (strcmp(d->label, "Interface") == 0);
            if (d->base_classes) {
                int bc = 0;
                while (d->base_classes[bc])
                    bc++;
                if (bc > 0) {
                    const char **emb = (const char **)cbm_arena_alloc(
                        arena, (size_t)(bc + 1) * sizeof(const char *));
                    if (emb) {
                        for (int j = 0; j < bc; j++) {
                            const char *base = d->base_classes[j];
                            const char *q = base;
                            if (base[0] != '.' && !strchr(base, '.') && module_qn) {
                                q = cbm_arena_sprintf(arena, "%s.%s", module_qn, base);
                            }
                            emb[j] = q;
                        }
                        emb[bc] = NULL;
                        rt.embedded_types = emb;
                    }
                }
            }
            cbm_registry_add_type(&reg, rt);
        }

        if (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0) {
            CBMRegisteredFunc rf;
            memset(&rf, 0, sizeof(rf));
            rf.qualified_name = d->qualified_name;
            rf.short_name = d->name;
            if (strcmp(d->label, "Method") == 0 && d->parent_class) {
                rf.receiver_type = d->parent_class;
            }
            const char *tparams = d->type_facts ? d->type_facts->type_params : NULL;
            if (tparams) {
                int ntp = 0;
                rf.type_param_names = (const char **)cbm_str_split(arena, tparams, '|', &ntp);
            }
            const CBMType *rt = d->return_type ? cbm_type_unknown() /* will refine below with ctx */
                                               : cbm_type_unknown();
            const CBMType **rets =
                (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(const CBMType *));
            if (rets) {
                rets[0] = rt;
                rets[1] = NULL;
            }
            rf.signature = cbm_type_func(arena, NULL, NULL, rets);
            cbm_registry_add_func(&reg, rf);
        }
    }

    /* The registrations are complete: each patch below finds the first registration
     * of its QN by name instead of scanning them all per definition. */
    CBMArena scratch;
    cbm_arena_init_lazy(&scratch, CS_SCRATCH_ARENA_BLOCK);
    const char **func_qns = cs_qn_snapshot(&scratch, &reg, false);
    const char **type_qns = cs_qn_snapshot(&scratch, &reg, true);
    CBMNameRows func_rows = {0};
    CBMNameRows type_rows = {0};
    /* Each parameter and each extension below asks for the types it names. */
    cbm_registry_index_types_into(&reg, &scratch);

    /* Phase C: build context for type resolution + run the resolver. */
    CSLSPContext ctx;
    cs_lsp_init(&ctx, arena, source, source_len, &reg, module_qn, &result->resolved_calls);
    ctx.call_carriers = &result->calls;
    ctx.single_file = true;

    /* Pass 1: collect imports + namespaces (for type-resolution context). */
    cs_collect_imports(&ctx, root);
    result->cs_usings = cs_usings_text(arena, &ctx);

    /* The parameters of every function, overloads too: the functions stand in the
     * registry in the order of their definitions. Only now, since the types in
     * them are read with the imports, like declared returns. */
    int row = first_func;
    for (int i = 0; i < result->defs.count && row < reg.func_count; i++) {
        CBMDefinition *d = &result->defs.items[i];
        if (!d->qualified_name || !d->name || !d->label ||
            (strcmp(d->label, "Function") != 0 && strcmp(d->label, "Method") != 0)) {
            continue;
        }
        CBMRegisteredFunc *f = &reg.funcs[row++];
        cs_param_shape(f, d->signature_param_marks, d->signature_param_count);
        if ((!d->signature_param_types && d->signature_param_count <= 0) || !f->signature ||
            f->signature->kind != CBM_TYPE_FUNC) {
            continue;
        }
        const CBMType **param_types = cbm_type_materialize_signature_params(
            arena, d->signature_param_types, d->signature_param_count,
            cs_signature_param_type_adapter, &ctx);
        f->signature =
            cbm_type_func(arena, NULL, param_types, f->signature->data.func.return_types);
    }

    /* Now refine return types of registered funcs using ctx (which has using
     * directives). Also refine field types via collect_class_fields. */
    for (int i = 0; i < result->defs.count; i++) {
        CBMDefinition *d = &result->defs.items[i];
        if (!d->qualified_name || !d->return_type)
            continue;
        if (strcmp(d->label, "Function") != 0 && strcmp(d->label, "Method") != 0)
            continue;
        const CBMType *rt = cs_parse_return_type_text(&ctx, d->return_type);
        /* Find the registered func and patch its signature. */
        int first = cs_first_func_row(&reg, &func_rows, &scratch, func_qns, d->qualified_name);
        for (int j = first >= 0 ? first : reg.func_count; j < reg.func_count; j++) {
            if (strcmp(reg.funcs[j].qualified_name, d->qualified_name) == 0) {
                const CBMType **rets =
                    (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(const CBMType *));
                if (rets) {
                    const CBMType *own =
                        cs_method_type_param(arena, reg.funcs[j].type_param_names, d->return_type);
                    rets[0] = own ? own : rt;
                    rets[1] = NULL;
                    reg.funcs[j].signature =
                        cbm_type_func_replace_returns(arena, reg.funcs[j].signature, rets);
                }
                break;
            }
        }
    }

    /* Phase B.1.5: AST-driven return-type patch. The unified extractor
     * leaves CBMDefinition.return_type NULL for C# methods, so we walk the
     * AST ourselves to recover declared return types. */
    cbm_cs_refine_ast_return_types(&ctx, &reg, root);

    /* The extension methods, their types read with the file's usings and in the
     * namespace of their class. */
    CBMHashTable *extension_names = cbm_ht_create(CS_EXTENSION_NAMES);
    for (int i = 0; i < result->defs.count; i++) {
        const CBMDefinition *d = &result->defs.items[i];
        if (!d->is_extension || !d->qualified_name || !d->parent_class) {
            continue;
        }
        const char *tparams = d->type_facts ? d->type_facts->type_params : NULL;
        int ntp = 0;
        const CBMRegisteredType *home = cbm_registry_lookup_type(&reg, d->parent_class);
        ctx.namespace_count = 0;
        cs_namespace_push(&ctx, home ? home->namespace_qn : NULL);
        ctx.enclosing_class_qn = d->parent_class;
        cs_register_extension(
            arena, &reg, &ctx, home ? home->namespace_qn : NULL,
            &(cs_extension_def_t){
                .qn = d->qualified_name,
                .name = d->name,
                .param_texts = d->signature_param_types,
                .param_count = d->signature_param_types ? d->signature_param_count : 0,
                .param_marks = d->signature_param_marks,
                .type_params =
                    tparams ? (const char **)cbm_str_split(arena, tparams, '|', &ntp) : NULL,
                .return_text =
                    d->return_types && d->return_types[0] ? d->return_types[0] : d->return_type,
                .bound = d->extension_bound,
                .conditional = d->is_conditional},
            extension_names);
    }
    ctx.enclosing_class_qn = NULL;
    cbm_ht_free(extension_names);

    /* Phase B.1: collect typed properties + fields. */
    {
        cs_fields_table_t tab = {0};
        cs_collect_class_fields(&ctx, &reg, root, &tab);
        for (int i = 0; i < tab.count; i++) {
            cs_fields_t *f = &tab.items[i];
            if (f->count == 0)
                continue;
            int first = cs_first_type_row(&reg, &type_rows, &scratch, type_qns, f->class_qn);
            for (int t = first >= 0 ? first : reg.type_count; t < reg.type_count; t++) {
                if (strcmp(reg.types[t].qualified_name, f->class_qn) == 0) {
                    reg.types[t].field_names = f->field_names;
                    reg.types[t].field_types = f->field_types;
                    break;
                }
            }
        }
    }
    cbm_arena_destroy(&scratch);

    /* Re-bind ctx state since collect_class_fields may have temporarily
     * adjusted namespace stack (it doesn't, but be safe). */
    ctx.namespace_count = 0;
    /* Restore implicit `using System;`. */

    /* Every call asks this registry once per type and base: with its index. */
    cbm_registry_finalize(&reg);
    cs_lsp_process_file(&ctx, root);

    if (ctx.debug) {
        fprintf(stderr, "[cs_lsp] module=%s defs=%d types=%d funcs=%d resolved=%d\n",
                module_qn ? module_qn : "?", result->defs.count, reg.type_count, reg.func_count,
                result->resolved_calls.count);
        for (int i = 0; i < result->resolved_calls.count; i++) {
            const CBMResolvedCall *rc = &result->resolved_calls.items[i];
            fprintf(stderr, "[cs_lsp]   %s -> %s [%s %.2f]\n", rc->caller_qn ? rc->caller_qn : "?",
                    rc->callee_qn ? rc->callee_qn : "?", rc->strategy ? rc->strategy : "?",
                    rc->confidence);
        }
    }
}

/* ── cross-file entry ───────────────────────────────────────────── */

/* The type's declared `namespace_name` when `type_qn` is a TOP-LEVEL type of
 * the file whose module QN is `module_qn` (top-level C# type QNs are exactly
 * module.Name; nested ones are module.Outer.Name and stay NULL, since a nested
 * type is not reachable by its simple name through a namespace). */
static const char *cs_top_level_namespace(const char *type_qn, const char *short_name,
                                          const char *module_qn, const char *namespace_name) {
    if (!type_qn || !short_name || !module_qn)
        return NULL;
    size_t mlen = strlen(module_qn);
    if (strncmp(type_qn, module_qn, mlen) != 0 || type_qn[mlen] != '.' ||
        strcmp(type_qn + mlen + 1, short_name) != 0)
        return NULL;
    /* Top-level C# type: its declared namespace, "" for the global namespace
     * so step 8b can bind it, NULL when extraction could not tell (a parse
     * error dissolved the namespace; see cs_type_decl_namespace). NULL stays
     * invisible to step 8b, as do nested types. */
    return namespace_name;
}

/* Register one batch of CBMLSPDef[] into a registry. Shared by the
 * per-file cross-LSP path and the Tier 2 pre-built registry builder.
 * Def-driven (no per-file AST mutation) so deterministic per def set. */
static void cs_register_lsp_defs(CBMArena *arena, CBMTypeRegistry *reg, CBMLSPDef *defs,
                                 int def_count) {
    for (int i = 0; i < def_count; i++) {
        CBMLSPDef *d = &defs[i];
        if (!d->qualified_name || !d->short_name || !d->label)
            continue;
        if (strcmp(d->label, "Class") == 0 || strcmp(d->label, "Interface") == 0 ||
            strcmp(d->label, "Struct") == 0 || strcmp(d->label, "Record") == 0 ||
            strcmp(d->label, "Enum") == 0 || strcmp(d->label, "Type") == 0) {
            CBMRegisteredType rt;
            memset(&rt, 0, sizeof(rt));
            rt.qualified_name = d->qualified_name;
            rt.short_name = cs_registered_short_name(d->qualified_name, d->short_name);
            rt.namespace_qn = cs_top_level_namespace(d->qualified_name, rt.short_name,
                                                     d->def_module_qn, d->namespace_name);
            rt.is_interface = d->is_interface || (strcmp(d->label, "Interface") == 0);
            if (d->type_params && *d->type_params) {
                int ntp = 0;
                rt.type_param_names =
                    (const char **)cbm_str_split(arena, d->type_params, '|', &ntp);
            }
            if (d->embedded_types && *d->embedded_types) {
                /* Parse "|"-separated list. */
                int n = 1;
                for (const char *p = d->embedded_types; *p; p++)
                    if (*p == '|')
                        n++;
                const char **arr =
                    (const char **)cbm_arena_alloc(arena, (size_t)(n + 1) * sizeof(*arr));
                if (arr) {
                    int idx = 0;
                    const char *start = d->embedded_types;
                    for (const char *p = d->embedded_types;; p++) {
                        if (*p == '|' || *p == '\0') {
                            size_t len = (size_t)(p - start);
                            if (len > 0) {
                                arr[idx++] = cbm_arena_strndup(arena, start, len);
                            }
                            if (*p == '\0')
                                break;
                            start = p + 1;
                        }
                    }
                    arr[idx] = NULL;
                    rt.embedded_types = arr;
                }
            }
            cbm_registry_add_type(reg, rt);
        }
        if (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0) {
            CBMRegisteredFunc rf;
            memset(&rf, 0, sizeof(rf));
            rf.qualified_name = d->qualified_name;
            rf.short_name = d->short_name;
            cs_param_shape(&rf, d->signature_param_marks, d->signature_param_count);
            if (strcmp(d->label, "Method") == 0 && d->receiver_type) {
                rf.receiver_type = d->receiver_type;
            }
            if (d->type_params) {
                int ntp = 0;
                rf.type_param_names =
                    (const char **)cbm_str_split(arena, d->type_params, '|', &ntp);
            }
            CSLSPContext parser_ctx = {0};
            parser_ctx.arena = arena;
            parser_ctx.registry = reg;
            parser_ctx.module_qn = d->def_module_qn;
            const CBMType **rets =
                (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(const CBMType *));
            if (rets) {
                const CBMType *own =
                    cs_method_type_param(arena, rf.type_param_names, d->return_types);
                rets[0] = own ? own
                          : d->return_types && d->return_types[0]
                              ? cs_parse_return_type_text(&parser_ctx, d->return_types)
                              : cbm_type_unknown();
                rets[1] = NULL;
            }
            const CBMType **param_types = cbm_type_materialize_signature_params(
                arena, d->signature_param_types, d->signature_param_count,
                cs_signature_param_type_adapter, &parser_ctx);
            rf.signature = cbm_type_func(arena, NULL, param_types, rets);
            cbm_registry_add_func(reg, rf);
        }
    }
}

/* Tier 2: build a project-wide C# registry ONCE from all defs (filters
 * by lang). Shared READ-ONLY across resolve workers. Def-driven →
 * identical entries to the per-file build, zero quality loss. */
/* True iff a CS def registers as a TYPE — must mirror cs_register_lsp_defs'
 * own label branch exactly, or the two-phase split below silently mis-buckets. */
static bool cs_def_is_type(const CBMLSPDef *d) {
    return d->label && (strcmp(d->label, "Class") == 0 || strcmp(d->label, "Interface") == 0 ||
                        strcmp(d->label, "Struct") == 0 || strcmp(d->label, "Record") == 0 ||
                        strcmp(d->label, "Enum") == 0 || strcmp(d->label, "Type") == 0);
}

/* What names mean in one file: kept while its definitions are read one after
 * the other. */
typedef struct {
    CBMArena scratch;
    CSLSPContext ctx;
    const char *usings;
} cs_file_scope_t;

static bool cs_same_text(const char *a, const char *b) {
    return a == b || (a && b && strcmp(a, b) == 0);
}

/* The context for names that `d` writes, which stands in the namespace `ns`.
 * What it finds lives until the next file. */
static CSLSPContext *cs_file_scope(cs_file_scope_t *s, const CBMTypeRegistry *reg,
                                   const CBMLSPDef *d, const char *ns) {
    if (!s->ctx.registry || !cs_same_text(s->ctx.module_qn, d->def_module_qn) ||
        !cs_same_text(s->usings, d->usings)) {
        cbm_arena_destroy(&s->scratch);
        cbm_arena_init_lazy(&s->scratch, CS_SCRATCH_ARENA_BLOCK);
        s->ctx =
            (CSLSPContext){.arena = &s->scratch, .registry = reg, .module_qn = d->def_module_qn};
        s->usings = d->usings;
        int n = 0;
        char **usings = d->usings ? cbm_str_split(&s->scratch, d->usings, '|', &n) : NULL;
        for (int u = 0; usings && u < n; u++) {
            CBM_LSP_WORK(1);
            bool inner = usings[u][0] == '+';
            char *target = usings[u] + inner;
            char *equals = strchr(target, '=');
            if (equals)
                *equals = '\0';
            cs_append_using(
                &s->ctx, (CBMCSUsing){.kind = equals ? CBM_CS_USING_ALIAS : CBM_CS_USING_NAMESPACE,
                                      .local_name = equals ? target : "",
                                      .target_qn = equals ? equals + 1 : target,
                                      .in_namespace = inner});
        }
    }
    s->ctx.namespace_count = 0;
    cs_namespace_push(&s->ctx, ns);
    return &s->ctx;
}

/* Attach cross-file field and property types ("name:type|...") onto each
 * already-registered C# type. Runs after the first cbm_registry_finalize() so
 * type-name resolution uses O(1) hash buckets, with the declaring type's own
 * module, enclosing class, and declared namespace in scope (#3457). */
static void cs_register_type_fields(CBMArena *arena, CBMTypeRegistry *reg, const CBMLSPDef *defs,
                                    int def_count) {
    if (!arena || !reg || !defs || def_count <= 0) {
        return;
    }
    cs_file_scope_t scope = {0};
    cbm_arena_init_lazy(&scope.scratch, CS_SCRATCH_ARENA_BLOCK);
    for (int i = 0; i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        if (!d->qualified_name || !d->field_defs || !d->field_defs[0] || !cs_def_is_type(d)) {
            continue;
        }
        CBMRegisteredType *slot = cbm_registry_first_own_type(reg, d->qualified_name);
        if (!slot || slot->field_names) {
            continue;
        }
        CSLSPContext *ctx = cs_file_scope(&scope, reg, d, d->namespace_name);
        ctx->enclosing_class_qn = d->qualified_name;
        /* Which of two types is meant would be a guess: a `global using` of
         * another file, or a library's type of that name, is not seen here. */
        ctx->only_unique_short_name = true;
        int raw_count = 0;
        char **entries = cbm_str_split(ctx->arena, d->field_defs, '|', &raw_count);
        if (!entries || raw_count <= 0) {
            continue;
        }
        const char **names =
            (const char **)cbm_arena_alloc(arena, (size_t)(raw_count + 1) * sizeof(*names));
        const CBMType **types =
            (const CBMType **)cbm_arena_alloc(arena, (size_t)(raw_count + 1) * sizeof(*types));
        if (!names || !types) {
            continue;
        }
        int kept = 0;
        for (int j = 0; j < raw_count; j++) {
            const char *entry = entries[j];
            const char *colon = entry ? strchr(entry, ':') : NULL;
            if (!colon || colon == entry || !colon[1]) {
                continue;
            }
            const char *fname = cbm_arena_strndup(arena, entry, (size_t)(colon - entry));
            const char *ftext = colon + 1;
            const CBMType *ftype = cs_method_type_param(arena, slot->type_param_names, ftext);
            if (!ftype) {
                ftype = cs_parse_return_type_text(ctx, ftext);
                const CBMType *plain = cs_unwrap_nullable(ftype);
                bool nullable = plain != ftype;
                ftype = plain && plain->kind == CBM_TYPE_NAMED
                            ? cbm_type_named(arena, plain->data.named.qualified_name)
                            : cbm_type_unknown();
                ftype = nullable ? cs_nullable_of(arena, ftype) : ftype;
            }
            if (!fname) {
                continue;
            }
            names[kept] = fname;
            types[kept] = ftype;
            kept++;
        }
        if (kept > 0) {
            names[kept] = NULL;
            types[kept] = NULL;
            slot->field_names = names;
            slot->field_types = types;
        }
    }
    cbm_arena_destroy(&scope.scratch);
}

/* Whether a second type without a namespace has the simple name of `t`. */
static bool cs_global_name_repeats(CSLSPContext *ctx, const CBMRegisteredType *t) {
    CBMTypeShortIter it;
    cbm_registry_types_by_short_name_chain(ctx->registry, t->short_name, &it);
    int i;
    while ((i = cbm_type_short_iter_next(&it)) >= 0) {
        const CBMRegisteredType *c = &it.reg->types[i];
        if (c != t && c->namespace_qn && !c->namespace_qn[0] && c->short_name &&
            strcmp(c->short_name, t->short_name) == 0)
            return true;
    }
    return false;
}

/* The project type a base written as `raw` on the type `type_qn` names, in the
 * scope of the declaration: a member of a type around it, a type of its own
 * file and namespace, then whatever its namespaces and usings reach. `ns` is
 * the declared namespace, NULL when extraction could not tell: only its own
 * file is asked then. NULL: no project type is known to be meant (a framework
 * base, or a global name that several assemblies of the repository declare). */
static const char *cs_resolve_base(CSLSPContext *ctx, const char *type_qn, const char *ns,
                                   const char *raw) {
    const char *name = cs_normalize_name(ctx->arena, raw);
    if (!name)
        return NULL;
    for (size_t len = cs_outer_type_len(ctx, type_qn, strlen(type_qn)); len > 0;
         len = cs_outer_type_len(ctx, type_qn, len)) {
        const char *hit = cs_probe_qn(ctx, type_qn, len, name);
        if (cs_lookup_type_qn(ctx, hit))
            return cbm_arena_strdup(ctx->arena, hit);
    }
    const char *local = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, name);
    const CBMRegisteredType *t = cs_lookup_type_qn(ctx, local);
    if (t && (ns && t->namespace_qn ? strcmp(ns, t->namespace_qn) == 0 : ns == t->namespace_qn))
        return local;
    const char *aliased = NULL;
    if (cs_resolve_alias(ctx, name, &aliased))
        return aliased;
    const char *hit = ns ? cs_resolve_by_declared_namespace(ctx, name) : NULL;
    t = hit ? cs_lookup_type_qn(ctx, hit) : NULL;
    return t && t->namespace_qn && !t->namespace_qn[0] && cs_global_name_repeats(ctx, t) ? NULL
                                                                                         : hit;
}

/* Replace each base of the types registered from `defs` (reg's types from
 * `first` on, in the same order) by the QN of the project type it names. A def
 * carries its bases as written, and a type of another file is registered under
 * a path-derived QN, so the base walk found none of them (#2876). A base that
 * names no project type stays as written. Runs on a finalized registry. */
static void cs_resolve_registered_bases(CBMArena *arena, CBMTypeRegistry *reg, int first,
                                        const CBMLSPDef *defs, int def_count) {
    cs_file_scope_t scope = {0};
    cbm_arena_init_lazy(&scope.scratch, CS_SCRATCH_ARENA_BLOCK);
    for (int i = 0, t = first; i < def_count && t < reg->type_count; i++) {
        const CBMLSPDef *d = &defs[i];
        if (reg->types[t].qualified_name != d->qualified_name)
            continue;
        CBMRegisteredType *slot = &reg->types[t++];
        if (!slot->embedded_types || !d->def_module_qn)
            continue;
        /* A nested type is in the namespace of the outermost type around it. */
        size_t mlen = strlen(d->def_module_qn);
        const char *ns = slot->namespace_qn;
        if (!ns && strlen(d->qualified_name) > mlen) {
            size_t top = mlen + 1 + strcspn(d->qualified_name + mlen + 1, ".");
            CSLSPContext *any = cs_file_scope(&scope, reg, d, NULL);
            const CBMRegisteredType *outer =
                cs_lookup_type_qn(any, cbm_arena_strndup(any->arena, d->qualified_name, top));
            ns = outer ? outer->namespace_qn : NULL;
        }
        CSLSPContext *ctx = cs_file_scope(&scope, reg, d, ns);
        for (int b = 0; slot->embedded_types[b]; b++) {
            const char *qn = cs_resolve_base(ctx, d->qualified_name, ns, slot->embedded_types[b]);
            if (qn && strcmp(qn, d->qualified_name) != 0)
                slot->embedded_types[b] = cbm_arena_strdup(arena, qn);
        }
    }
    cbm_arena_destroy(&scope.scratch);
}

/* The extension methods among `defs`, on a registry whose types are final: each
 * receiver is read in the scope of the file that declares it. */
static void cs_register_extensions(CBMArena *arena, CBMTypeRegistry *reg, const CBMLSPDef *defs,
                                   int def_count) {
    CBMHashTable *extension_names = cbm_ht_create(CS_EXTENSION_NAMES);
    cs_file_scope_t scope = {0};
    cbm_arena_init_lazy(&scope.scratch, CS_SCRATCH_ARENA_BLOCK);
    for (int i = 0; i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        const CBMRegisteredType *home = d->is_extension && d->receiver_type
                                            ? cbm_registry_lookup_type(reg, d->receiver_type)
                                            : NULL;
        if (!home) {
            continue;
        }
        CSLSPContext *ctx = cs_file_scope(&scope, reg, d, home->namespace_qn);
        ctx->enclosing_class_qn = d->receiver_type;
        ctx->only_unique_short_name = true;
        int ntp = 0;
        cs_register_extension(
            arena, reg, ctx, home->namespace_qn,
            &(cs_extension_def_t){
                .qn = d->qualified_name,
                .name = d->short_name,
                .param_texts = d->signature_param_types,
                .param_count = d->signature_param_types ? d->signature_param_count : 0,
                .param_marks = d->signature_param_marks,
                .type_params = d->type_params
                                   ? (const char **)cbm_str_split(arena, d->type_params, '|', &ntp)
                                   : NULL,
                .return_text = d->return_types,
                .bound = d->extension_bound,
                .conditional = d->is_conditional},
            extension_names);
    }
    cbm_ht_free(extension_names);
    cbm_arena_destroy(&scope.scratch);
}

CBMTypeRegistry *cbm_cs_build_cross_registry(CBMArena *arena, CBMLSPDef *defs, int def_count) {
    if (!arena)
        return NULL;
    CBMTypeRegistry *reg = (CBMTypeRegistry *)cbm_arena_alloc(arena, sizeof(*reg));
    if (!reg)
        return NULL;
    cbm_registry_init(reg, arena);
    cs_register_seed(reg, arena);
    /* Two-phase registration, same fix as the Java builder: func registration
     * parses signatures, and type-name qualification does registry lookups
     * that are LINEAR scans until finalize builds the hash buckets — one
     * mixed pass over a 963k-def corpus measured ~280 s of lsp_cross_prepare.
     * Register all TYPES (no lookups in their registration), finalize once so
     * the type buckets exist, then register FUNCS with O(1) lookups, and
     * finalize again to index them. Stable order per phase: overload ties
     * resolve to the first registered QN match. */
    /* def_count == 0 is a valid corpus (no C# files): arena_alloc(0) returns
     * NULL, which must not be mistaken for OOM — the empty registry is still
     * built, finalized, and shared. */
    CBMLSPDef *cs = NULL;
    int cs_count = 0;
    for (int i = 0; i < def_count; i++) {
        cs_count += defs[i].lang == CBM_LANG_CSHARP;
    }
    if (cs_count > 0) {
        cs = (CBMLSPDef *)cbm_arena_alloc(arena, (size_t)cs_count * sizeof(*cs));
        if (!cs)
            return NULL;
    }
    int total = 0;
    for (int i = 0; i < def_count; i++) {
        if (defs[i].lang == CBM_LANG_CSHARP && cs_def_is_type(&defs[i]))
            cs[total++] = defs[i];
    }
    int type_count = total;
    for (int i = 0; i < def_count; i++) {
        if (defs[i].lang == CBM_LANG_CSHARP && !cs_def_is_type(&defs[i]))
            cs[total++] = defs[i];
    }
    int first_type = reg->type_count;
    cs_register_lsp_defs(arena, reg, cs, type_count);
    cbm_registry_finalize(reg);
    cs_register_type_fields(arena, reg, cs, type_count);
    if (total > type_count) { /* cs is NULL for an empty corpus: no offset */
        cs_register_lsp_defs(arena, reg, cs + type_count, total - type_count);
    }
    /* Before the last finalize: it indexes the types by their bases. */
    cs_resolve_registered_bases(arena, reg, first_type, cs, type_count);
    if (total > type_count) {
        cs_register_extensions(arena, reg, cs + type_count, total - type_count);
    }
    cbm_registry_finalize(reg);
    reg->read_only = true; /* seal: shared Tier-2 registry is read-only during resolve */
    return reg;
}

void cbm_run_cs_lsp_cross_with_registry(CBMArena *arena, const char *source, int source_len,
                                        const char *module_qn, CBMTypeRegistry *reg,
                                        const char **using_targets, int using_count,
                                        TSTree *cached_tree, CBMResolvedCallArray *out) {
    if (!source || !arena || !out || !reg)
        return;

    TSTree *tree = cached_tree;
    bool owns = false;
    if (!tree) {
        TSParser *parser = ts_parser_new();
        if (!parser)
            return;
        ts_parser_set_language(parser, tree_sitter_c_sharp());
        tree = cbm_parse_source(parser, source,
                                source_len > 0 ? (uint32_t)source_len : (uint32_t)strlen(source),
                                (TSParseOptions){0});
        ts_parser_delete(parser);
        owns = true;
    }
    if (!tree)
        return;
    TSNode root = ts_tree_root_node(tree);

    CSLSPContext ctx;
    cs_lsp_init(&ctx, arena, source, source_len, reg, module_qn, out);
    for (int i = 0; i < using_count; i++) {
        if (using_targets[i]) {
            cs_lsp_add_using(&ctx, CBM_CS_USING_NAMESPACE, "", using_targets[i], false);
        }
    }
    cs_lsp_process_file(&ctx, root);

    if (owns)
        ts_tree_delete(tree);
}

void cbm_run_cs_lsp_cross(CBMArena *arena, const char *source, int source_len,
                          const char *module_qn, CBMLSPDef *defs, int def_count,
                          const char **using_targets, int using_count, TSTree *cached_tree,
                          CBMResolvedCallArray *out) {
    if (!source || !arena)
        return;

    CBMTypeRegistry reg;
    cbm_registry_init(&reg, arena);
    cs_register_seed(&reg, arena);
    int first_type = reg.type_count;
    cs_register_lsp_defs(arena, &reg, defs, def_count);

    /* Parse if needed. */
    TSTree *tree = cached_tree;
    bool owns = false;
    if (!tree) {
        TSParser *parser = ts_parser_new();
        if (!parser)
            return;
        ts_parser_set_language(parser, tree_sitter_c_sharp());
        tree = cbm_parse_source(parser, source,
                                source_len > 0 ? (uint32_t)source_len : (uint32_t)strlen(source),
                                (TSParseOptions){0});
        ts_parser_delete(parser);
        owns = true;
    }
    if (!tree)
        return;
    TSNode root = ts_tree_root_node(tree);

    /* Finalize registry — O(1) lookups. See go_lsp.c "3c. Finalize"
     * comment for the rationale. */
    cbm_registry_finalize(&reg);
    cs_register_type_fields(arena, &reg, defs, def_count);

    CSLSPContext ctx;
    cs_lsp_init(&ctx, arena, source, source_len, &reg, module_qn, out);

    cs_resolve_registered_bases(arena, &reg, first_type, defs, def_count);
    cs_register_extensions(arena, &reg, defs, def_count);
    cbm_registry_finalize(&reg);

    /* Pre-populate using directives from the supplied list. */
    for (int i = 0; i < using_count; i++) {
        if (using_targets[i]) {
            cs_lsp_add_using(&ctx, CBM_CS_USING_NAMESPACE, "", using_targets[i], false);
        }
    }
    cs_lsp_process_file(&ctx, root);

    if (owns)
        ts_tree_delete(tree);
}

void cbm_batch_cs_lsp_cross(CBMArena *arena, CBMBatchCSLSPFile *files, int file_count,
                            CBMResolvedCallArray *out) {
    if (!arena || !files)
        return;
    for (int i = 0; i < file_count; i++) {
        CBMBatchCSLSPFile *f = &files[i];
        cbm_run_cs_lsp_cross(arena, f->source, f->source_len, f->module_qn, f->defs, f->def_count,
                             f->using_targets, f->using_count, f->cached_tree, &out[i]);
    }
}
