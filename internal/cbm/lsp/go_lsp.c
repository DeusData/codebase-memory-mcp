#include "go_lsp.h"
#include "lsp_node_iter.h"
#include "lsp_neg_memo.h"
#include "lsp_work.h"
#include "../../../src/foundation/hash_table.h"
#include "../helpers.h"
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdatomic.h>

// Forward declarations
static void resolve_calls_in_node_inner(GoLSPContext *ctx, TSNode node);

/* Depth-guarded entry for the AST call-resolution walk. The walk recurses once
 * per nesting level; a deeply-nested or cyclic file can overflow the native
 * stack (SIGSEGV) and take down the whole index. Past the cap the subtree is
 * skipped — its calls stay unresolved, which is graceful degradation, not a
 * crash. The cap is CBM_LSP_MAX_WALK_DEPTH, env-overridable via the same name.
 * The walk_depth-- runs after the inner returns, so early returns in the body
 * never leak the counter. */
static void resolve_calls_in_node(GoLSPContext *ctx, TSNode node) {
    if (ctx->walk_depth >= cbm_lsp_max_walk_depth())
        return;
    ctx->walk_depth++;
    resolve_calls_in_node_inner(ctx, node);
    ctx->walk_depth--;
}
static void emit_resolved_call(GoLSPContext *ctx, const char *callee_qn, const char *strategy,
                               float confidence, TSNode site);
static const char *go_exact_callable_target(GoLSPContext *ctx, TSNode node);
static const CBMType *go_lookup_field(GoLSPContext *ctx, const char *type_qn,
                                      const char *field_name, int depth);
static void extract_type_params_from_ast(CBMArena *arena, CBMTypeRegistry *reg, TSNode root,
                                         const char *source, const char *module_qn);
static const char *go_embedded_spelling(const char **next, size_t *len);
static const char *go_embedded_field_name(CBMArena *a, const char *s, size_t len);
static const char **go_local_embedded_qns(CBMArena *a, const char *embedded, const char *module_qn);
static int go_pipe_pieces(const char *s);

// --- Initialization ---

void go_lsp_init(GoLSPContext *ctx, CBMArena *arena, const char *source, int source_len,
                 const CBMTypeRegistry *registry, const char *package_qn,
                 CBMResolvedCallArray *out) {
    memset(ctx, 0, sizeof(GoLSPContext));
    ctx->arena = arena;
    ctx->source = source;
    ctx->source_len = source_len;
    ctx->registry = registry;
    ctx->package_qn = package_qn;
    ctx->resolved_calls = out;
    ctx->current_scope = cbm_scope_push(arena, NULL); // root scope

    {
        const char *debug_env = getenv("CBM_LSP_DEBUG");
        ctx->debug = (debug_env && debug_env[0]);
    }
}

void go_lsp_add_import(GoLSPContext *ctx, const char *local_name, const char *pkg_qn) {
    // Store in parallel arrays (arena-allocated, grow by doubling)
    if (ctx->import_count % 32 == 0) {
        int new_cap = ctx->import_count + 32;
        const char **new_names =
            (const char **)cbm_arena_alloc(ctx->arena, (new_cap + 1) * sizeof(const char *));
        const char **new_qns =
            (const char **)cbm_arena_alloc(ctx->arena, (new_cap + 1) * sizeof(const char *));
        if (!new_names || !new_qns)
            return;
        if (ctx->import_local_names && ctx->import_count > 0) {
            memcpy(new_names, ctx->import_local_names, ctx->import_count * sizeof(const char *));
            memcpy(new_qns, ctx->import_package_qns, ctx->import_count * sizeof(const char *));
        }
        ctx->import_local_names = new_names;
        ctx->import_package_qns = new_qns;
    }
    ctx->import_local_names[ctx->import_count] = cbm_arena_strdup(ctx->arena, local_name);
    ctx->import_package_qns[ctx->import_count] = cbm_arena_strdup(ctx->arena, pkg_qn);
    ctx->import_count++;
}

// --- Helper: get node text ---

static char *lsp_node_text(GoLSPContext *ctx, TSNode node) {
    return cbm_node_text(ctx->arena, node, ctx->source);
}

// --- Helper: resolve import alias to package QN ---

/* The first import of this local name. Found by name (lsp_name_rows.h): a scan
 * per use made a file of thousands of imports quadratic. */
static const char *resolve_import(GoLSPContext *ctx, const char *local_name) {
    if (!local_name)
        return NULL;
    int i = cbm_name_rows_first(&ctx->import_rows, ctx->arena, ctx->import_local_names,
                                ctx->import_count, local_name);
    return i >= 0 ? ctx->import_package_qns[i] : NULL;
}

/* Resolve an import alias only when no local binding in the lexical scope
 * chain shadows that identifier (Go's scoping rule: local bindings shadow
 * file-block imports from their point of declaration onward). */
static const char *resolve_unshadowed_import(GoLSPContext *ctx, const char *local_name) {
    if (!local_name || cbm_scope_contains(ctx->current_scope, local_name))
        return NULL;
    return resolve_import(ctx, local_name);
}

// --- Helper: check if name is a Go builtin ---

static bool is_go_builtin_func(const char *name) {
    static const char *builtins[] = {"make",   "new",     "append",  "len",   "cap",
                                     "delete", "close",   "copy",    "panic", "recover",
                                     "print",  "println", "complex", "real",  "imag",
                                     "min",    "max",     "clear",   NULL};
    for (const char **b = builtins; *b; b++) {
        if (strcmp(name, *b) == 0)
            return true;
    }
    return false;
}

// --- Helper: check if name is a Go builtin type ---

static const CBMType *resolve_builtin_type(GoLSPContext *ctx, const char *name) {
    static const char *builtin_types[] = {
        "int",    "int8",   "int16",   "int32",   "int64",     "uint",       "uint8",  "uint16",
        "uint32", "uint64", "float32", "float64", "complex64", "complex128", "string", "bool",
        "byte",   "rune",   "error",   "uintptr", "any",       NULL};
    for (const char **b = builtin_types; *b; b++) {
        if (strcmp(name, *b) == 0) {
            return cbm_type_builtin(ctx->arena, name);
        }
    }
    return NULL;
}

// --- go_parse_type_node: AST type node -> CBMType ---

/* ── Type names a function declares itself ────────────────────────────
 *
 * A function's type parameters (and its receiver's) and the types it declares
 * in its body are not the package's types of those names: `func F[T any](x T)`
 * and `func F() { type T struct{...}; var t T }` in a package with its own T.
 * The walker types such a name as unknown (it abstains) instead of the
 * package-level type. Each one is bound in the walker's own lexical scope
 * under a key no identifier can spell ("#T"), so it holds exactly where Go's
 * does: a type parameter for the function, a local type from its declaration
 * to the end of its block or closure. */
#define GO_SHADOW_KEY_MAX 256

static bool go_shadow_key(const char *name, char *key) {
    size_t n = name ? strlen(name) : 0;
    if (n == 0 || n + 2 > GO_SHADOW_KEY_MAX) {
        return false;
    }
    key[0] = '#';
    memcpy(key + 1, name, n + 1);
    return true;
}

static bool go_type_shadowed(const GoLSPContext *ctx, const char *name) {
    char key[GO_SHADOW_KEY_MAX];
    return go_shadow_key(name, key) && cbm_scope_contains(ctx->current_scope, key);
}

static void go_shadow_add(GoLSPContext *ctx, TSNode name_node) {
    char *name = ts_node_is_null(name_node) ? NULL : lsp_node_text(ctx, name_node);
    char key[GO_SHADOW_KEY_MAX];
    if (!name || strcmp(name, "_") == 0 || !go_shadow_key(name, key)) {
        return;
    }
    cbm_scope_bind(ctx->current_scope, cbm_arena_strdup(ctx->arena, key), cbm_type_unknown());
}

/* `[K comparable, V any]`: every name of every type_parameter_declaration. */
static void go_shadow_type_params(GoLSPContext *ctx, TSNode list) {
    uint32_t n = ts_node_is_null(list) ? 0 : ts_node_named_child_count(list);
    for (uint32_t i = 0; i < n; i++) {
        TSNode decl = ts_node_named_child(list, i);
        if (strcmp(ts_node_type(decl), "type_parameter_declaration") != 0) {
            continue;
        }
        uint32_t cc = ts_node_child_count(decl);
        for (uint32_t k = 0; k < cc; k++) {
            const char *field = ts_node_field_name_for_child(decl, k);
            if (field && strcmp(field, "name") == 0) {
                go_shadow_add(ctx, ts_node_child(decl, k));
            }
        }
    }
}

/* A generic receiver `(s *Set[K, V])` declares K and V: the type identifiers
 * inside the receiver type's type arguments. */
static void go_shadow_receiver_params(GoLSPContext *ctx, TSNode node, bool in_args, int depth) {
    if (ts_node_is_null(node) || depth > CBM_LSP_MAX_LOOKUP_DEPTH) {
        return;
    }
    const char *kind = ts_node_type(node);
    if (in_args && strcmp(kind, "type_identifier") == 0) {
        go_shadow_add(ctx, node);
        return;
    }
    bool args = in_args || strcmp(kind, "type_arguments") == 0;
    uint32_t n = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < n; i++) {
        go_shadow_receiver_params(ctx, ts_node_named_child(node, i), args, depth + 1);
    }
}

/* `type T struct{...}` / `type T = U` inside the function being walked. */
static void go_shadow_declared_types(GoLSPContext *ctx, TSNode decl) {
    uint32_t n = ts_node_named_child_count(decl);
    for (uint32_t i = 0; i < n; i++) {
        TSNode spec = ts_node_named_child(decl, i);
        const char *sk = ts_node_type(spec);
        if (strcmp(sk, "type_spec") == 0 || strcmp(sk, "type_alias") == 0) {
            go_shadow_add(ctx, ts_node_child_by_field_name(spec, "name", 4));
        }
    }
}

const CBMType *go_parse_type_node(GoLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return cbm_type_unknown();

    const char *kind = ts_node_type(node);

    // type_identifier: simple named type
    if (strcmp(kind, "type_identifier") == 0) {
        char *name = lsp_node_text(ctx, node);
        if (!name)
            return cbm_type_unknown();
        if (go_type_shadowed(ctx, name))
            return cbm_type_unknown(); /* the function's own T, not the package's */
        const CBMType *builtin = resolve_builtin_type(ctx, name);
        if (builtin)
            return builtin;
        // Resolve as local type: package_qn.TypeName
        return cbm_type_named(ctx->arena,
                              cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->package_qn, name));
    }

    // qualified_type: pkg.Type
    if (strcmp(kind, "qualified_type") == 0) {
        TSNode pkg_node = ts_node_child_by_field_name(node, "package", 7);
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        if (!ts_node_is_null(pkg_node) && !ts_node_is_null(name_node)) {
            char *pkg = lsp_node_text(ctx, pkg_node);
            char *name = lsp_node_text(ctx, name_node);
            const char *pkg_qn = resolve_import(ctx, pkg);
            if (pkg_qn) {
                return cbm_type_named(ctx->arena,
                                      cbm_arena_sprintf(ctx->arena, "%s.%s", pkg_qn, name));
            }
        }
        return cbm_type_unknown();
    }

    // pointer_type: *T
    if (strcmp(kind, "pointer_type") == 0) {
        uint32_t nc = ts_node_named_child_count(node);
        if (nc > 0) {
            return cbm_type_pointer(ctx->arena,
                                    go_parse_type_node(ctx, ts_node_named_child(node, nc - 1)));
        }
        return cbm_type_unknown();
    }

    // slice_type: []T
    if (strcmp(kind, "slice_type") == 0) {
        TSNode elem = ts_node_child_by_field_name(node, "element", 7);
        if (ts_node_is_null(elem) && ts_node_named_child_count(node) > 0) {
            elem = ts_node_named_child(node, ts_node_named_child_count(node) - 1);
        }
        return cbm_type_slice(ctx->arena, go_parse_type_node(ctx, elem));
    }

    // array_type: [N]T — treat as slice for our purposes
    if (strcmp(kind, "array_type") == 0) {
        TSNode elem = ts_node_child_by_field_name(node, "element", 7);
        if (ts_node_is_null(elem) && ts_node_named_child_count(node) > 0) {
            elem = ts_node_named_child(node, ts_node_named_child_count(node) - 1);
        }
        return cbm_type_slice(ctx->arena, go_parse_type_node(ctx, elem));
    }

    // map_type: map[K]V
    if (strcmp(kind, "map_type") == 0) {
        TSNode key = ts_node_child_by_field_name(node, "key", 3);
        TSNode value = ts_node_child_by_field_name(node, "value", 5);
        return cbm_type_map(ctx->arena, go_parse_type_node(ctx, key),
                            go_parse_type_node(ctx, value));
    }

    // channel_type: chan T
    if (strcmp(kind, "channel_type") == 0) {
        TSNode value = ts_node_child_by_field_name(node, "value", 5);
        if (ts_node_is_null(value) && ts_node_named_child_count(node) > 0) {
            value = ts_node_named_child(node, ts_node_named_child_count(node) - 1);
        }
        // Determine direction from text
        char *text = lsp_node_text(ctx, node);
        int dir = 0;
        if (text) {
            if (strncmp(text, "chan<-", 6) == 0 || strncmp(text, "chan <-", 7) == 0)
                dir = 1;
            else if (strncmp(text, "<-chan", 6) == 0 || strncmp(text, "<- chan", 7) == 0)
                dir = 2;
        }
        return cbm_type_channel(ctx->arena, go_parse_type_node(ctx, value), dir);
    }

    // function_type: func(...)...
    if (strcmp(kind, "function_type") == 0) {
        return cbm_type_func(ctx->arena, NULL, NULL, NULL); // simplified
    }

    // interface_type
    if (strcmp(kind, "interface_type") == 0) {
        CBMType *t = (CBMType *)cbm_arena_alloc(ctx->arena, sizeof(CBMType));
        memset(t, 0, sizeof(CBMType));
        t->kind = CBM_TYPE_INTERFACE;
        return t;
    }

    // struct_type
    if (strcmp(kind, "struct_type") == 0) {
        CBMType *t = (CBMType *)cbm_arena_alloc(ctx->arena, sizeof(CBMType));
        memset(t, 0, sizeof(CBMType));
        t->kind = CBM_TYPE_STRUCT;
        return t;
    }

    // parenthesized_type: (T)
    if (strcmp(kind, "parenthesized_type") == 0 && ts_node_named_child_count(node) > 0) {
        return go_parse_type_node(ctx, ts_node_named_child(node, 0));
    }

    // type_elem: wrapper in type_arguments, unwrap to inner type
    if (strcmp(kind, "type_elem") == 0 && ts_node_named_child_count(node) > 0) {
        return go_parse_type_node(ctx, ts_node_named_child(node, 0));
    }

    // generic_type: Type[T1, T2] — return as named without generic args for now
    if (strcmp(kind, "generic_type") == 0) {
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(type_node)) {
            return go_parse_type_node(ctx, type_node);
        }
    }

    // parameter_list used as result type (multi-return)
    if (strcmp(kind, "parameter_list") == 0) {
        int count = 0;
        const CBMType *elems[16];
        uint32_t nc = ts_node_child_count(node);
        for (uint32_t i = 0; i < nc && count < 16; i++) {
            TSNode child = ts_node_child(node, i);
            if (ts_node_is_null(child) || !ts_node_is_named(child))
                continue;
            const char *ck = ts_node_type(child);
            if (strcmp(ck, "parameter_declaration") == 0) {
                TSNode tn = ts_node_child_by_field_name(child, "type", 4);
                if (!ts_node_is_null(tn)) {
                    elems[count++] = go_parse_type_node(ctx, tn);
                }
            } else {
                elems[count++] = go_parse_type_node(ctx, child);
            }
        }
        if (count == 1)
            return elems[0];
        if (count > 1)
            return cbm_type_tuple(ctx->arena, elems, count);
    }

    return cbm_type_unknown();
}

// --- Implicit generics: type unification ---

// Unify a parameter type pattern (containing TYPE_PARAM) against a concrete argument type.
// Fills inferred[i] with the concrete type bound to type_param_names[i].
static void go_unify_type(const CBMType *param_type, const CBMType *arg_type,
                          const char **type_param_names, const CBMType **inferred,
                          int param_count) {
    if (!param_type || !arg_type || cbm_type_is_unknown(arg_type))
        return;

    if (param_type->kind == CBM_TYPE_TYPE_PARAM) {
        for (int i = 0; i < param_count; i++) {
            if (strcmp(param_type->data.type_param.name, type_param_names[i]) == 0) {
                if (!inferred[i])
                    inferred[i] = arg_type;
                break;
            }
        }
        return;
    }

    // Structural matching — recurse into composite types
    if (param_type->kind == CBM_TYPE_SLICE && arg_type->kind == CBM_TYPE_SLICE) {
        go_unify_type(param_type->data.slice.elem, arg_type->data.slice.elem, type_param_names,
                      inferred, param_count);
    }
    if (param_type->kind == CBM_TYPE_POINTER && arg_type->kind == CBM_TYPE_POINTER) {
        go_unify_type(param_type->data.pointer.elem, arg_type->data.pointer.elem, type_param_names,
                      inferred, param_count);
    }
    if (param_type->kind == CBM_TYPE_MAP && arg_type->kind == CBM_TYPE_MAP) {
        go_unify_type(param_type->data.map.key, arg_type->data.map.key, type_param_names, inferred,
                      param_count);
        go_unify_type(param_type->data.map.value, arg_type->data.map.value, type_param_names,
                      inferred, param_count);
    }
    if (param_type->kind == CBM_TYPE_CHANNEL && arg_type->kind == CBM_TYPE_CHANNEL) {
        go_unify_type(param_type->data.channel.elem, arg_type->data.channel.elem, type_param_names,
                      inferred, param_count);
    }
    if (param_type->kind == CBM_TYPE_FUNC && arg_type->kind == CBM_TYPE_FUNC) {
        // Match param types
        if (param_type->data.func.param_types && arg_type->data.func.param_types) {
            for (int i = 0;
                 param_type->data.func.param_types[i] && arg_type->data.func.param_types[i]; i++) {
                go_unify_type(param_type->data.func.param_types[i],
                              arg_type->data.func.param_types[i], type_param_names, inferred,
                              param_count);
            }
        }
        // Match return types
        if (param_type->data.func.return_types && arg_type->data.func.return_types) {
            for (int i = 0;
                 param_type->data.func.return_types[i] && arg_type->data.func.return_types[i];
                 i++) {
                go_unify_type(param_type->data.func.return_types[i],
                              arg_type->data.func.return_types[i], type_param_names, inferred,
                              param_count);
            }
        }
    }
}

// --- go_eval_expr_type: recursive expression type evaluator ---

/* Walk a closure's body in a child scope (inheriting every outer binding)
 * with its declared parameters bound: `func(reg *httpmock.Registry) {
 * reg.Register(...) }` types `reg` wherever the literal stands (an
 * argument, an assignment, a composite literal's field value). */
static void go_walk_func_literal(GoLSPContext *ctx, TSNode node) {
    TSNode body = ts_node_child_by_field_name(node, "body", 4);
    if (ts_node_is_null(body)) {
        return;
    }
    CBMScope *saved = ctx->current_scope;
    ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
    TSNode params = ts_node_child_by_field_name(node, "parameters", 10);
    if (!ts_node_is_null(params)) {
        uint32_t nc = ts_node_child_count(params);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode param = ts_node_child(params, i);
            if (ts_node_is_null(param) || !ts_node_is_named(param) ||
                strcmp(ts_node_type(param), "parameter_declaration") != 0) {
                continue;
            }
            TSNode type_node = ts_node_child_by_field_name(param, "type", 4);
            const CBMType *pt = go_parse_type_node(ctx, type_node);
            uint32_t pnc = ts_node_child_count(param);
            for (uint32_t j = 0; j < pnc; j++) {
                TSNode ch = ts_node_child(param, j);
                if (!ts_node_is_null(ch) && ts_node_is_named(ch) &&
                    strcmp(ts_node_type(ch), "identifier") == 0) {
                    char *pname = lsp_node_text(ctx, ch);
                    if (pname && strcmp(pname, "_") != 0) {
                        cbm_scope_bind(ctx->current_scope, pname, pt);
                    }
                }
            }
        }
    }
    resolve_calls_in_node(ctx, body);
    ctx->current_scope = saved;
}

/* The type a package-level symbol has as an expression: a value's declared
 * type (CBM_FUNC_FLAG_VALUE: the signature's single result), a function's
 * own signature. NULL when unknown. */
static const CBMType *go_symbol_type(const CBMRegisteredFunc *f) {
    if (!f || !f->signature) {
        return NULL;
    }
    if ((f->flags & CBM_FUNC_FLAG_VALUE) == 0) {
        return f->signature;
    }
    const CBMType **rets =
        f->signature->kind == CBM_TYPE_FUNC ? f->signature->data.func.return_types : NULL;
    return rets && rets[0] ? rets[0] : NULL;
}

/* A package-level symbol a call can target: a function, never a value. */
static const CBMRegisteredFunc *go_lookup_callable(const CBMTypeRegistry *reg,
                                                   const char *package_qn, const char *name) {
    const CBMRegisteredFunc *f = cbm_registry_lookup_symbol(reg, package_qn, name);
    return f && (f->flags & CBM_FUNC_FLAG_VALUE) ? NULL : f;
}

/* The same rule for a lookup by full QN (the fast resolve path). */
static const CBMRegisteredFunc *go_lookup_func_callable(const CBMTypeRegistry *reg,
                                                        const char *qn) {
    const CBMRegisteredFunc *f = cbm_registry_lookup_func(reg, qn);
    return f && (f->flags & CBM_FUNC_FLAG_VALUE) ? NULL : f;
}

#define GO_GRPC_PATH "google.golang.org/grpc"

/* Whether a type is grpc-go's connection. The type of a field or a result whose
 * package is outside the project is spelled "<declaring package>.<alias>.<type>".
 * This file's imports tell what the alias is; the cross-file run has only those
 * of project packages, and there the package's own name, "grpc", must do. */
static bool go_is_grpc_conn(GoLSPContext *ctx, const CBMType *type) {
    if (type->kind == CBM_TYPE_POINTER) {
        type = cbm_type_deref(type);
    }
    const char *qn = type->kind == CBM_TYPE_NAMED ? type->data.named.qualified_name : NULL;
    const char *name = qn ? strrchr(qn, '.') : NULL;
    if (!name || (strcmp(name, ".ClientConn") != 0 && strcmp(name, ".ClientConnInterface") != 0)) {
        return false;
    }
    const char *package = cbm_arena_strndup(ctx->arena, qn, (size_t)(name - qn));
    if (strcmp(package, GO_GRPC_PATH) == 0) {
        return true;
    }
    const char *alias = strrchr(package, '.');
    if (!alias || cbm_registry_lookup_type(ctx->registry, qn)) {
        return false; /* a registered type is the project's own */
    }
    const char *path = resolve_import(ctx, alias + 1);
    return path ? strcmp(path, GO_GRPC_PATH) == 0 : strcmp(alias, ".grpc") == 0;
}

/* The type a call into a gRPC package outside the project returns, by the names
 * grpc-go and protoc-gen-go-grpc give their functions: grpc.NewClient, Dial and
 * DialContext open a connection, and New<X>ServiceClient(connection) makes the
 * <X>ServiceClient of its package. NULL for any other call: an argument that is
 * not known to be a connection proves nothing about the constructor. */
static const CBMType *go_grpc_call_type(GoLSPContext *ctx, TSNode func_node, TSNode args_node) {
    static const char service_client[] = "ServiceClient";
    if (strcmp(ts_node_type(func_node), "selector_expression") != 0) {
        return NULL;
    }
    TSNode operand = ts_node_child_by_field_name(func_node, "operand", 7);
    TSNode field = ts_node_child_by_field_name(func_node, "field", 5);
    if (ts_node_is_null(operand) || ts_node_is_null(field) ||
        strcmp(ts_node_type(operand), "identifier") != 0) {
        return NULL;
    }
    const char *alias = lsp_node_text(ctx, operand);
    const char *func = lsp_node_text(ctx, field);
    if (!alias || !func || cbm_scope_contains(ctx->current_scope, alias)) {
        return NULL;
    }
    const char *path = resolve_import(ctx, alias);
    if (!path) {
        /* The cross-file run, which alone knows a field declared in another
         * file, has no imports from outside the project. */
        path = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->package_qn, alias);
    }
    if (strcmp(path, GO_GRPC_PATH) == 0 &&
        (strcmp(func, "NewClient") == 0 || strcmp(func, "Dial") == 0 ||
         strcmp(func, "DialContext") == 0)) {
        const CBMType *results[] = {
            cbm_type_pointer(ctx->arena, cbm_type_named(ctx->arena, GO_GRPC_PATH ".ClientConn")),
            cbm_type_builtin(ctx->arena, "error")};
        return cbm_type_tuple(ctx->arena, results, 2);
    }
    size_t len = strlen(func);
    size_t suffix = sizeof(service_client) - 1;
    if (strncmp(func, "New", 3) != 0 || len <= 3 + suffix ||
        strcmp(func + len - suffix, service_client) != 0 || ts_node_is_null(args_node) ||
        ts_node_named_child_count(args_node) != 1) {
        return NULL;
    }
    if (!go_is_grpc_conn(ctx, go_eval_expr_type(ctx, ts_node_named_child(args_node, 0)))) {
        return NULL;
    }
    return cbm_type_named(ctx->arena, cbm_arena_sprintf(ctx->arena, "%s.%s", path, func + 3));
}

const CBMType *go_eval_expr_type(GoLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return cbm_type_unknown();

    const char *kind = ts_node_type(node);

    // --- Identifier: scope lookup ---
    if (strcmp(kind, "identifier") == 0) {
        char *name = lsp_node_text(ctx, node);
        if (!name)
            return cbm_type_unknown();

        // Check scope first
        const CBMType *t = cbm_scope_lookup(ctx->current_scope, name);
        if (cbm_scope_contains(ctx->current_scope, name))
            return t ? t : cbm_type_unknown();
        // A type the function declares itself (a conversion `T(x)`)
        if (go_type_shadowed(ctx, name))
            return cbm_type_unknown();

        // A package-level function or value (of any file of the package)
        const CBMType *st =
            go_symbol_type(cbm_registry_lookup_symbol(ctx->registry, ctx->package_qn, name));
        if (st)
            return st;

        // Check if it's a builtin type (for type conversions like string(x), int(x))
        const CBMType *bt = resolve_builtin_type(ctx, name);
        if (bt)
            return cbm_type_named(ctx->arena, name);

        // Check if it's a registered type (for type conversions like MyType(x))
        const char *type_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->package_qn, name);
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, type_qn);
        if (rt)
            return cbm_type_named(ctx->arena, type_qn);

        return cbm_type_unknown();
    }

    // --- Selector expression: a.B ---
    if (strcmp(kind, "selector_expression") == 0) {
        TSNode operand = ts_node_child_by_field_name(node, "operand", 7);
        TSNode field = ts_node_child_by_field_name(node, "field", 5);
        if (ts_node_is_null(operand) || ts_node_is_null(field))
            return cbm_type_unknown();

        char *field_name = lsp_node_text(ctx, field);
        if (!field_name)
            return cbm_type_unknown();

        // Check if operand is an import alias (pkg.Symbol)
        if (strcmp(ts_node_type(operand), "identifier") == 0) {
            char *pkg_name = lsp_node_text(ctx, operand);
            if (pkg_name) {
                const char *pkg_qn = resolve_unshadowed_import(ctx, pkg_name);
                if (pkg_qn) {
                    // Look up pkg.Symbol as a function, a value or a type
                    const CBMType *st = go_symbol_type(
                        cbm_registry_lookup_symbol(ctx->registry, pkg_qn, field_name));
                    if (st)
                        return st;
                    // Check if it's a type
                    char *type_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", pkg_qn, field_name);
                    const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, type_qn);
                    if (rt)
                        return cbm_type_named(ctx->arena, type_qn);
                    return cbm_type_unknown();
                }
            }
        }

        // Evaluate operand type
        const CBMType *recv_type = go_eval_expr_type(ctx, operand);
        if (cbm_type_is_unknown(recv_type))
            return cbm_type_unknown();

        // Auto-deref pointers for method calls
        const CBMType *base_type = recv_type;
        if (base_type->kind == CBM_TYPE_POINTER) {
            base_type = cbm_type_deref(base_type);
        }

        if (base_type->kind == CBM_TYPE_NAMED) {
            const char *type_qn = base_type->data.named.qualified_name;

            // Look up method/field (methods recurse through embeddings)
            const CBMRegisteredFunc *method = go_lookup_field_or_method(ctx, type_qn, field_name);
            if (method && method->signature)
                return method->signature;

            // Check struct fields (with embedded field promotion)
            const CBMType *field_type = go_lookup_field(ctx, type_qn, field_name, 0);
            if (field_type && !cbm_type_is_unknown(field_type))
                return field_type;
        }

        return cbm_type_unknown();
    }

    // --- Call expression: f(...) ---
    if (strcmp(kind, "call_expression") == 0) {
        TSNode func_node = ts_node_child_by_field_name(node, "function", 8);
        TSNode args_node = ts_node_child_by_field_name(node, "arguments", 9);
        if (ts_node_is_null(func_node))
            return cbm_type_unknown();

        // Check for builtin calls
        if (strcmp(ts_node_type(func_node), "identifier") == 0) {
            char *name = lsp_node_text(ctx, func_node);
            if (name && is_go_builtin_func(name)) {
                return go_eval_builtin_call(ctx, name, args_node);
            }
        }

        // Evaluate function type
        const CBMType *func_type = go_eval_expr_type(ctx, func_node);

        // If it's a FUNC type, return its return type
        if (func_type && func_type->kind == CBM_TYPE_FUNC && func_type->data.func.return_types &&
            func_type->data.func.return_types[0]) {

            // Check for explicit type arguments: call_expression has type_arguments field
            // Go tree-sitter: Func[T1, T2](args) → call_expression { function, type_arguments,
            // arguments }
            TSNode targs_node = ts_node_child_by_field_name(node, "type_arguments", 14);
            if (!ts_node_is_null(targs_node)) {
                // Look up the registered function to get type_param_names
                const CBMRegisteredFunc *rfunc = NULL;
                char *func_name = lsp_node_text(ctx, func_node);
                if (func_name) {
                    const char *func_qn =
                        cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->package_qn, func_name);
                    rfunc = cbm_registry_lookup_func(ctx->registry, func_qn);
                    // If not found as local, try via import (selector_expression: pkg.Func)
                    if (!rfunc && strcmp(ts_node_type(func_node), "selector_expression") == 0) {
                        TSNode operand = ts_node_child_by_field_name(func_node, "operand", 7);
                        TSNode field = ts_node_child_by_field_name(func_node, "field", 5);
                        if (!ts_node_is_null(operand) && !ts_node_is_null(field) &&
                            strcmp(ts_node_type(operand), "identifier") == 0) {
                            char *pkg = lsp_node_text(ctx, operand);
                            char *fn = lsp_node_text(ctx, field);
                            if (pkg && fn) {
                                const char *pkg_qn = resolve_unshadowed_import(ctx, pkg);
                                if (pkg_qn) {
                                    rfunc = cbm_registry_lookup_symbol(ctx->registry, pkg_qn, fn);
                                }
                            }
                        }
                    }
                }

                if (rfunc && rfunc->type_param_names) {
                    // Parse type arguments from AST
                    const CBMType *type_args[16];
                    int targ_count = 0;
                    uint32_t ta_nc = ts_node_child_count(targs_node);
                    for (uint32_t ti = 0; ti < ta_nc && targ_count < 15; ti++) {
                        TSNode targ = ts_node_child(targs_node, ti);
                        if (ts_node_is_null(targ) || !ts_node_is_named(targ))
                            continue;
                        type_args[targ_count++] = go_parse_type_node(ctx, targ);
                    }

                    // Count type params
                    int param_count = 0;
                    while (rfunc->type_param_names[param_count])
                        param_count++;

                    if (targ_count > 0 && targ_count == param_count) {
                        const CBMType **targ_arr = (const CBMType **)cbm_arena_alloc(
                            ctx->arena, (targ_count + 1) * sizeof(const CBMType *));
                        for (int ti = 0; ti < targ_count; ti++)
                            targ_arr[ti] = type_args[ti];
                        targ_arr[targ_count] = NULL;

                        // Substitute type params in return type(s)
                        int ret_count = 0;
                        while (func_type->data.func.return_types[ret_count])
                            ret_count++;

                        if (ret_count == 1) {
                            return cbm_type_substitute(ctx->arena,
                                                       func_type->data.func.return_types[0],
                                                       rfunc->type_param_names, targ_arr);
                        }
                        // Multi-return: substitute all
                        const CBMType **new_rets = (const CBMType **)cbm_arena_alloc(
                            ctx->arena, (ret_count + 1) * sizeof(const CBMType *));
                        for (int ri = 0; ri < ret_count; ri++) {
                            new_rets[ri] = cbm_type_substitute(
                                ctx->arena, func_type->data.func.return_types[ri],
                                rfunc->type_param_names, targ_arr);
                        }
                        new_rets[ret_count] = NULL;
                        return cbm_type_tuple(ctx->arena, new_rets, ret_count);
                    }
                }
            }

            // Implicit generics: infer type args from argument types
            if (ts_node_is_null(targs_node)) {
                // Look up registered function to check for type_param_names
                const CBMRegisteredFunc *rfunc = NULL;
                char *func_name = lsp_node_text(ctx, func_node);
                if (func_name) {
                    const char *func_qn =
                        cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->package_qn, func_name);
                    rfunc = cbm_registry_lookup_func(ctx->registry, func_qn);
                    if (!rfunc && strcmp(ts_node_type(func_node), "selector_expression") == 0) {
                        TSNode operand = ts_node_child_by_field_name(func_node, "operand", 7);
                        TSNode field = ts_node_child_by_field_name(func_node, "field", 5);
                        if (!ts_node_is_null(operand) && !ts_node_is_null(field) &&
                            strcmp(ts_node_type(operand), "identifier") == 0) {
                            char *pkg = lsp_node_text(ctx, operand);
                            char *fn = lsp_node_text(ctx, field);
                            if (pkg && fn) {
                                const char *pkg_qn = resolve_unshadowed_import(ctx, pkg);
                                if (pkg_qn)
                                    rfunc = cbm_registry_lookup_symbol(ctx->registry, pkg_qn, fn);
                            }
                        }
                    }
                }

                if (rfunc && rfunc->type_param_names && func_type->data.func.param_types) {
                    int tpc = 0;
                    while (rfunc->type_param_names[tpc])
                        tpc++;

                    // Check if any return type uses a type param
                    bool has_type_param = false;
                    int ret_count = 0;
                    while (func_type->data.func.return_types[ret_count])
                        ret_count++;
                    for (int ri = 0; ri < ret_count && !has_type_param; ri++) {
                        // Quick check: walk return type tree for TYPE_PARAM nodes
                        const CBMType *rt = func_type->data.func.return_types[ri];
                        if (rt->kind == CBM_TYPE_TYPE_PARAM)
                            has_type_param = true;
                        else if (rt->kind == CBM_TYPE_SLICE && rt->data.slice.elem &&
                                 rt->data.slice.elem->kind == CBM_TYPE_TYPE_PARAM)
                            has_type_param = true;
                        else if (rt->kind == CBM_TYPE_POINTER && rt->data.pointer.elem &&
                                 rt->data.pointer.elem->kind == CBM_TYPE_TYPE_PARAM)
                            has_type_param = true;
                        else if (rt->kind == CBM_TYPE_MAP) {
                            if (rt->data.map.key && rt->data.map.key->kind == CBM_TYPE_TYPE_PARAM)
                                has_type_param = true;
                            if (rt->data.map.value &&
                                rt->data.map.value->kind == CBM_TYPE_TYPE_PARAM)
                                has_type_param = true;
                        }
                    }

                    if (has_type_param && tpc > 0 && tpc <= 16) {
                        // Evaluate argument types and unify
                        const CBMType *inferred[16] = {0};

                        if (!ts_node_is_null(args_node)) {
                            uint32_t argc = ts_node_named_child_count(args_node);
                            int pi = 0;
                            for (uint32_t ai = 0; ai < argc && func_type->data.func.param_types[pi];
                                 ai++) {
                                TSNode arg = ts_node_named_child(args_node, ai);
                                if (ts_node_is_null(arg))
                                    continue;
                                const CBMType *arg_type = go_eval_expr_type(ctx, arg);
                                go_unify_type(func_type->data.func.param_types[pi], arg_type,
                                              rfunc->type_param_names, inferred, tpc);
                                pi++;
                            }
                        }

                        // Check if all type params were inferred
                        bool all_inferred = true;
                        for (int i = 0; i < tpc; i++) {
                            if (!inferred[i]) {
                                all_inferred = false;
                                break;
                            }
                        }

                        if (all_inferred) {
                            const CBMType **targ_arr = (const CBMType **)cbm_arena_alloc(
                                ctx->arena, (tpc + 1) * sizeof(const CBMType *));
                            for (int i = 0; i < tpc; i++)
                                targ_arr[i] = inferred[i];
                            targ_arr[tpc] = NULL;

                            if (ret_count == 1) {
                                return cbm_type_substitute(ctx->arena,
                                                           func_type->data.func.return_types[0],
                                                           rfunc->type_param_names, targ_arr);
                            }
                            const CBMType **new_rets = (const CBMType **)cbm_arena_alloc(
                                ctx->arena, (ret_count + 1) * sizeof(const CBMType *));
                            for (int ri = 0; ri < ret_count; ri++) {
                                new_rets[ri] = cbm_type_substitute(
                                    ctx->arena, func_type->data.func.return_types[ri],
                                    rfunc->type_param_names, targ_arr);
                            }
                            new_rets[ret_count] = NULL;
                            return cbm_type_tuple(ctx->arena, new_rets, ret_count);
                        }
                    }
                }
            }

            // No type arguments or no substitution needed — return as-is
            if (!func_type->data.func.return_types[1]) {
                return func_type->data.func.return_types[0];
            }
            int count = 0;
            while (func_type->data.func.return_types[count])
                count++;
            if (count > 1) {
                return cbm_type_tuple(ctx->arena, func_type->data.func.return_types, count);
            }
        }

        // Type conversion: Type(expr) — if func_node resolves to a named type
        if (func_type && func_type->kind == CBM_TYPE_NAMED) {
            return func_type;
        }

        // Type conversion with composite type syntax: []byte(s), map[K]V(x), etc.
        // The function node is a type node (slice_type, map_type, etc.)
        {
            const char *fk = ts_node_type(func_node);
            if (strcmp(fk, "slice_type") == 0 || strcmp(fk, "array_type") == 0 ||
                strcmp(fk, "map_type") == 0 || strcmp(fk, "pointer_type") == 0 ||
                strcmp(fk, "channel_type") == 0) {
                return go_parse_type_node(ctx, func_node);
            }
        }

        const CBMType *grpc_type = go_grpc_call_type(ctx, func_node, args_node);
        return grpc_type ? grpc_type : cbm_type_unknown();
    }

    // --- Composite literal: Type{...} ---
    if (strcmp(kind, "composite_literal") == 0) {
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(type_node)) {
            return go_parse_type_node(ctx, type_node);
        }
        return cbm_type_unknown();
    }

    // --- Unary expression: &x, *x, <-ch, !x ---
    if (strcmp(kind, "unary_expression") == 0) {
        TSNode operand = ts_node_child_by_field_name(node, "operand", 7);
        if (ts_node_is_null(operand))
            return cbm_type_unknown();

        // Get operator
        for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
            TSNode child = ts_node_child(node, i);
            if (!ts_node_is_named(child)) {
                char *op = lsp_node_text(ctx, child);
                if (!op)
                    continue;
                if (strcmp(op, "&") == 0) {
                    return cbm_type_pointer(ctx->arena, go_eval_expr_type(ctx, operand));
                }
                if (strcmp(op, "*") == 0) {
                    return cbm_type_deref(go_eval_expr_type(ctx, operand));
                }
                if (strcmp(op, "<-") == 0) {
                    const CBMType *ch_type = go_eval_expr_type(ctx, operand);
                    if (ch_type && ch_type->kind == CBM_TYPE_CHANNEL) {
                        return ch_type->data.channel.elem;
                    }
                    return cbm_type_unknown();
                }
                if (strcmp(op, "!") == 0) {
                    return cbm_type_builtin(ctx->arena, "bool");
                }
                break;
            }
        }
        return cbm_type_unknown();
    }

    // --- Index expression: a[i] ---
    if (strcmp(kind, "index_expression") == 0) {
        TSNode operand = ts_node_child_by_field_name(node, "operand", 7);
        if (ts_node_is_null(operand))
            return cbm_type_unknown();
        const CBMType *op_type = go_eval_expr_type(ctx, operand);
        if (!op_type)
            return cbm_type_unknown();
        if (op_type->kind == CBM_TYPE_MAP)
            return op_type->data.map.value;
        if (op_type->kind == CBM_TYPE_SLICE)
            return op_type->data.slice.elem;
        return cbm_type_unknown();
    }

    // --- Type assertion: x.(Type) ---
    if (strcmp(kind, "type_assertion_expression") == 0) {
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(type_node)) {
            return go_parse_type_node(ctx, type_node);
        }
        return cbm_type_unknown();
    }

    // --- Parenthesized expression: (x) ---
    if (strcmp(kind, "parenthesized_expression") == 0 && ts_node_named_child_count(node) > 0) {
        return go_eval_expr_type(ctx, ts_node_named_child(node, 0));
    }

    // --- Binary expression ---
    if (strcmp(kind, "binary_expression") == 0) {
        // For comparisons, return bool
        // For arithmetic, return left operand type
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
            TSNode child = ts_node_child(node, i);
            if (!ts_node_is_named(child)) {
                char *op = lsp_node_text(ctx, child);
                if (op && (strcmp(op, "==") == 0 || strcmp(op, "!=") == 0 || strcmp(op, "<") == 0 ||
                           strcmp(op, ">") == 0 || strcmp(op, "<=") == 0 || strcmp(op, ">=") == 0 ||
                           strcmp(op, "&&") == 0 || strcmp(op, "||") == 0)) {
                    return cbm_type_builtin(ctx->arena, "bool");
                }
                break;
            }
        }
        if (!ts_node_is_null(left))
            return go_eval_expr_type(ctx, left);
        return cbm_type_unknown();
    }

    // --- Slice expression: a[low:high] ---
    if (strcmp(kind, "slice_expression") == 0) {
        TSNode operand = ts_node_child_by_field_name(node, "operand", 7);
        if (!ts_node_is_null(operand))
            return go_eval_expr_type(ctx, operand);
        return cbm_type_unknown();
    }

    // --- Literals ---
    if (strcmp(kind, "interpreted_string_literal") == 0 ||
        strcmp(kind, "raw_string_literal") == 0) {
        return cbm_type_builtin(ctx->arena, "string");
    }
    if (strcmp(kind, "int_literal") == 0) {
        return cbm_type_builtin(ctx->arena, "int");
    }
    if (strcmp(kind, "float_literal") == 0) {
        return cbm_type_builtin(ctx->arena, "float64");
    }
    if (strcmp(kind, "true") == 0 || strcmp(kind, "false") == 0) {
        return cbm_type_builtin(ctx->arena, "bool");
    }
    if (strcmp(kind, "nil") == 0) {
        return cbm_type_unknown(); // nil has no concrete type
    }

    // --- Func literal (closure) ---
    if (strcmp(kind, "func_literal") == 0) {
        // Process the closure body to resolve calls with captured scope
        go_walk_func_literal(ctx, node);

        // Build full FUNC type with param/return types from AST
        const CBMType *pt_arr[16];
        int pt_count = 0;
        TSNode params2 = ts_node_child_by_field_name(node, "parameters", 10);
        if (!ts_node_is_null(params2)) {
            uint32_t nc2 = ts_node_child_count(params2);
            for (uint32_t i = 0; i < nc2 && pt_count < 15; i++) {
                TSNode p = ts_node_child(params2, i);
                if (ts_node_is_null(p) || !ts_node_is_named(p))
                    continue;
                if (strcmp(ts_node_type(p), "parameter_declaration") != 0)
                    continue;
                TSNode pt = ts_node_child_by_field_name(p, "type", 4);
                if (!ts_node_is_null(pt))
                    pt_arr[pt_count++] = go_parse_type_node(ctx, pt);
            }
        }
        pt_arr[pt_count] = NULL;

        const CBMType *rt_arr[16];
        int rt_count = 0;
        TSNode result = ts_node_child_by_field_name(node, "result", 6);
        if (!ts_node_is_null(result)) {
            if (strcmp(ts_node_type(result), "parameter_list") == 0) {
                uint32_t rnc = ts_node_child_count(result);
                for (uint32_t i = 0; i < rnc && rt_count < 15; i++) {
                    TSNode rc = ts_node_child(result, i);
                    if (ts_node_is_null(rc) || !ts_node_is_named(rc))
                        continue;
                    TSNode rt = ts_node_child_by_field_name(rc, "type", 4);
                    if (ts_node_is_null(rt))
                        rt = rc;
                    rt_arr[rt_count++] = go_parse_type_node(ctx, rt);
                }
            } else {
                rt_arr[rt_count++] = go_parse_type_node(ctx, result);
            }
        }
        rt_arr[rt_count] = NULL;

        return cbm_type_func(ctx->arena, NULL, pt_count > 0 ? (const CBMType **)pt_arr : NULL,
                             rt_count > 0 ? (const CBMType **)rt_arr : NULL);
    }

    return cbm_type_unknown();
}

// --- go_eval_builtin_call ---

const CBMType *go_eval_builtin_call(GoLSPContext *ctx, const char *name, TSNode args) {
    // make(Type, ...) -> Type
    if (strcmp(name, "make") == 0 && !ts_node_is_null(args)) {
        uint32_t nc = ts_node_named_child_count(args);
        if (nc > 0) {
            TSNode first_arg = ts_node_named_child(args, 0);
            return go_parse_type_node(ctx, first_arg);
        }
    }

    // new(Type) -> *Type
    if (strcmp(name, "new") == 0 && !ts_node_is_null(args)) {
        uint32_t nc = ts_node_named_child_count(args);
        if (nc > 0) {
            TSNode first_arg = ts_node_named_child(args, 0);
            return cbm_type_pointer(ctx->arena, go_parse_type_node(ctx, first_arg));
        }
    }

    // append(slice, ...) -> same slice type
    if (strcmp(name, "append") == 0 && !ts_node_is_null(args)) {
        uint32_t nc = ts_node_named_child_count(args);
        if (nc > 0) {
            return go_eval_expr_type(ctx, ts_node_named_child(args, 0));
        }
    }

    // len, cap -> int
    if (strcmp(name, "len") == 0 || strcmp(name, "cap") == 0) {
        return cbm_type_builtin(ctx->arena, "int");
    }

    // delete -> void (no return)
    if (strcmp(name, "delete") == 0) {
        return cbm_type_unknown();
    }

    return cbm_type_unknown();
}

// --- go_lookup_field: struct field lookup with embedding recursion ---

// --- Import-alias re-qualification ------------------------------------
//
// parse_field_defs qualifies a struct field type text the defining file's
// scope did not resolve (no identity in the def's type_scope) as
// "<def_module>.<text>". Written through an import alias ("Svc:svc.Svc" in
// module test.main), that yields a QN ("test.main.svc.Svc") that exists
// nowhere in the project-wide registry. On an exact-QN miss this rewrites the
// alias segment through the calling file's imports; returns NULL when no alias
// segment is involved.

static const char *go_requalify_via_imports(GoLSPContext *ctx, const char *type_qn) {
    if (!ctx || !type_qn || !type_qn[0] || ctx->import_count <= 0)
        return NULL;
    for (int j = 0; j < ctx->import_count; j++) {
        const char *alias = ctx->import_local_names[j];
        const char *alias_qn = ctx->import_package_qns[j];
        if (!alias || !alias[0] || !alias_qn || strchr(alias, '.'))
            continue;
        size_t alias_len = strlen(alias);
        /* Last occurrence of a "<dot>alias<dot>" segment in type_qn. */
        const char *hit = NULL;
        for (const char *p = type_qn;;) {
            p = strstr(p, ".");
            if (!p)
                break;
            p++;
            if (strncmp(p, alias, alias_len) == 0 && p[alias_len] == '.') {
                hit = p;
                p += alias_len;
            }
        }
        if (hit) {
            const char *rest = hit + alias_len + 1; /* past "<alias>." */
            return cbm_arena_sprintf(ctx->arena, "%s.%s", alias_qn, rest);
        }
    }
    return NULL;
}

/* Go's selector rule: `x.f` names the field or method f at the shallowest
 * depth of x's embedding tree that has one, and more than one at that depth
 * (two embedded types with a method of that name, a field and a method) is
 * no selection at all. An alias is its target, at the same depth. The walk is
 * breadth-first and visits each type once; max_depth is the depth the
 * depth-first walks it replaces went to. The one member, or none.
 *
 * An interface has the methods of the interfaces it embeds as its own, so they
 * are searched at its depth. A method the interface spells itself is that one;
 * a method two embedded interfaces declare is no single declaration: none. When
 * an embedded interface is not in the registry (the one-file pass does not see
 * other files), whether it declares the method too is not known: none, `open`.
 * That does not touch a member of another type at the same depth: with both, the
 * selection would not compile. */
typedef struct {
    const CBMRegisteredFunc *method;
    const CBMType *field;
    const char *field_owner; /* the type declaring the field */
    int found;               /* distinct members at the shallowest depth with any */
    bool open;               /* an interface on the way embeds a type the registry lacks */
} go_member_t;

enum { GO_FIELD_LOOKUP_DEPTH = 5 }; /* the depth go_lookup_field always went to */

static go_member_t go_select_member(GoLSPContext *ctx, const char *type_qn, const char *name,
                                    int max_depth);

/* A field's type: the type's own field, else the one member the selector
 * rule picks (go_select_member) when that is a field. */
static const CBMType *go_lookup_field(GoLSPContext *ctx, const char *type_qn,
                                      const char *field_name, int depth) {
    (void)depth;
    if (!type_qn || !field_name)
        return NULL;
    const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, type_qn);
    if (rt && !rt->alias_of && rt->field_names) {
        for (int i = 0; rt->field_names[i]; i++) {
            if (strcmp(rt->field_names[i], field_name) == 0 && rt->field_types &&
                rt->field_types[i]) {
                return rt->field_types[i];
            }
        }
    }
    go_member_t m = go_select_member(ctx, type_qn, field_name, GO_FIELD_LOOKUP_DEPTH);
    return m.field && !cbm_type_is_unknown(m.field) ? m.field : NULL;
}

// --- go_lookup_field_or_method: method sets + embedding ---

static void go_member_note(go_member_t *m, const CBMRegisteredFunc *method, const CBMType *field,
                           const char *owner) {
    if (!method && !field) {
        return; /* nothing of that name here */
    }
    if (method) {
        if (m->method == method ||
            (m->method && m->method->qualified_name && method->qualified_name &&
             strcmp(m->method->qualified_name, method->qualified_name) == 0)) {
            return;
        }
        if (!m->method) {
            m->method = method;
        }
        m->found++;
        return;
    }
    if (m->field_owner && owner && strcmp(m->field_owner, owner) == 0) {
        return;
    }
    if (!m->field) {
        m->field = field;
        m->field_owner = owner;
    }
    m->found++;
}

static const CBMType *go_own_field(const CBMRegisteredType *rt, const char *name) {
    for (int i = 0; rt->field_names && rt->field_names[i]; i++) {
        if (strcmp(rt->field_names[i], name) == 0) {
            return rt->field_types && rt->field_types[i] ? rt->field_types[i] : cbm_type_unknown();
        }
    }
    return NULL;
}

/* Append `qn` to a level unless the walk has seen it. */
static void go_member_push(CBMArena *a, CBMHashTable *seen, const char ***level, int *count,
                           int *cap, const char *qn) {
    if (!qn || !seen || cbm_ht_get(seen, qn)) {
        return;
    }
    cbm_ht_set(seen, qn, (void *)qn);
    if (*count == *cap) {
        int grown_cap = *cap ? *cap * 2 : 8;
        const char **grown = (const char **)cbm_arena_alloc(a, (size_t)grown_cap * sizeof(char *));
        if (!grown) {
            return;
        }
        if (*count) {
            memcpy(grown, *level, (size_t)*count * sizeof(char *));
        }
        *level = grown;
        *cap = grown_cap;
    }
    (*level)[(*count)++] = qn;
}

/* The walk of go_select_member: the types it met, those of the depth it is at
 * and those of the next one. */
typedef struct {
    CBMHashTable *seen;
    const char **level;
    int count;
    int cap;
    const char **next;
    int next_count;
    int next_cap;
} go_member_walk_t;

/* Note the member `name` of the type `t`, or of the type it is an alias of, and
 * queue what that embeds: the interfaces of an interface at the same depth, all
 * else at the next one. False when the registry does not have the type. */
static bool go_member_look(GoLSPContext *ctx, go_member_walk_t *w, go_member_t *m, const char *t,
                           const char *name) {
    while (t) {
        const CBMRegisteredFunc *own = cbm_registry_lookup_method(ctx->registry, t, name);
        go_member_note(m, own, NULL, NULL);
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, t);
        if (!rt) {
            return false;
        }
        const CBMType *field = go_own_field(rt, name);
        if (field) {
            go_member_note(m, NULL, field, t);
        }
        for (int e = 0; rt->embedded_types && rt->embedded_types[e]; e++) {
            if (!rt->is_interface) {
                go_member_push(ctx->arena, w->seen, &w->next, &w->next_count, &w->next_cap,
                               rt->embedded_types[e]);
            } else if (!own) {
                go_member_push(ctx->arena, w->seen, &w->level, &w->count, &w->cap,
                               rt->embedded_types[e]);
            }
        }
        /* the alias target is this type, at this depth */
        const char *target = rt->alias_of;
        t = target && !cbm_ht_get(w->seen, target) ? target : NULL;
        if (t) {
            cbm_ht_set(w->seen, t, (void *)t);
        }
    }
    return true;
}

static go_member_t go_select_member(GoLSPContext *ctx, const char *type_qn, const char *name,
                                    int max_depth) {
    go_member_t m = {0};
    go_member_walk_t w = {.seen = cbm_ht_create(16)};
    if (!type_qn || !name || !w.seen) {
        cbm_ht_free(w.seen);
        return m;
    }
    go_member_push(ctx->arena, w.seen, &w.level, &w.count, &w.cap, type_qn);
    /* Import-alias re-qualification: NAMED receivers built from cross-package
     * field type texts can carry a "<module>.svc.Svc" QN only this file's
     * import map resolves (go_requalify_via_imports); it names the same type. */
    go_member_push(ctx->arena, w.seen, &w.level, &w.count, &w.cap,
                   go_requalify_via_imports(ctx, type_qn));
    for (int depth = 0; w.count > 0 && depth <= max_depth && m.found == 0; depth++) {
        const int types = w.count; /* behind them: the interfaces they embed */
        bool open = false;         /* one of them may have the member too */
        for (int i = 0; i < types; i++) {
            const int before = m.found;
            bool missing = false;
            int embedded = w.count;
            (void)go_member_look(ctx, &w, &m, w.level[i], name);
            for (; embedded < w.count; embedded++) {
                missing = !go_member_look(ctx, &w, &m, w.level[embedded], name) || missing;
            }
            open = open || missing;
            m.open = m.open || (missing && m.found > before);
        }
        m.open = m.open || (open && m.found == 0);
        w.level = w.next;
        w.count = w.next_count;
        w.cap = w.next_cap;
        w.next = NULL;
        w.next_count = 0;
        w.next_cap = 0;
    }
    cbm_ht_free(w.seen);
    if (m.found != 1 || m.open) {
        m.method = NULL;
        m.field = NULL;
    }
    return m;
}

const CBMRegisteredFunc *go_lookup_field_or_method(GoLSPContext *ctx, const char *type_qn,
                                                   const char *member_name) {
    if (!type_qn || !member_name)
        return NULL;
    // Direct method lookup (a type has no field of a method's name)
    const CBMRegisteredFunc *f = cbm_registry_lookup_method(ctx->registry, type_qn, member_name);
    if (f)
        return f;
    // Its own field of that name: a field, never a promoted method
    const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, type_qn);
    if (rt && !rt->alias_of && go_own_field(rt, member_name))
        return NULL;
    return go_select_member(ctx, type_qn, member_name, CBM_LSP_MAX_LOOKUP_DEPTH).method;
}

/* Resolve only source forms that prove one callable identity.  This is
 * intentionally narrower than go_eval_expr_type: conditional expressions,
 * indexed dispatch tables, interfaces with several implementers, and unknown
 * locals remain ordinary values. */
static const char *go_exact_callable_target(GoLSPContext *ctx, TSNode node) {
    if (!ctx || ts_node_is_null(node))
        return NULL;
    const char *kind = ts_node_type(node);

    if (strcmp(kind, "parenthesized_expression") == 0 && ts_node_named_child_count(node) == 1) {
        return go_exact_callable_target(ctx, ts_node_named_child(node, 0));
    }

    if (strcmp(kind, "identifier") == 0) {
        char *name = lsp_node_text(ctx, node);
        if (!name)
            return NULL;
        /* A local value shadows the package declaration even when its type is
         * UNKNOWN.  Only an explicitly tracked callable alias may pass. */
        if (cbm_scope_contains(ctx->current_scope, name)) {
            return cbm_scope_lookup_callable(ctx->current_scope, name);
        }
        const CBMRegisteredFunc *f = go_lookup_callable(ctx->registry, ctx->package_qn, name);
        return f ? f->qualified_name : NULL;
    }

    if (strcmp(kind, "selector_expression") == 0) {
        TSNode operand = ts_node_child_by_field_name(node, "operand", 7);
        TSNode field = ts_node_child_by_field_name(node, "field", 5);
        if (ts_node_is_null(operand) || ts_node_is_null(field))
            return NULL;
        char *member = lsp_node_text(ctx, field);
        if (!member)
            return NULL;

        if (strcmp(ts_node_type(operand), "identifier") == 0) {
            char *local = lsp_node_text(ctx, operand);
            const char *package_qn = local ? resolve_unshadowed_import(ctx, local) : NULL;
            if (package_qn) {
                const CBMRegisteredFunc *f = go_lookup_callable(ctx->registry, package_qn, member);
                return f ? f->qualified_name : NULL;
            }
        }

        const CBMType *recv = go_eval_expr_type(ctx, operand);
        if (recv && recv->kind == CBM_TYPE_POINTER)
            recv = cbm_type_deref(recv);
        if (recv && recv->kind == CBM_TYPE_NAMED) {
            /* A direct method name is unique in a valid Go method set.
             * Promoted lookup through embedded types can be ambiguous; without
             * full selector-depth resolution, fail closed and retain USAGE. */
            const CBMRegisteredFunc *method =
                cbm_registry_lookup_method(ctx->registry, recv->data.named.qualified_name, member);
            return method ? method->qualified_name : NULL;
        }
    }
    return NULL;
}

static void go_scope_bind_value(GoLSPContext *ctx, const char *name, const CBMType *type,
                                const char *callable_qn) {
    if (callable_qn) {
        cbm_scope_bind_callable(ctx->current_scope, name, type, callable_qn);
    } else {
        cbm_scope_bind(ctx->current_scope, name, type);
    }
}

/* The expressions of an expression_list in order, or `node` itself when it is a
 * single expression. A comment between them (`x, // first`) is a named child of
 * the list too and is none of them. NULL and 0 on allocation failure. */
static TSNode *go_list_exprs(GoLSPContext *ctx, TSNode node, uint32_t *count) {
    bool is_list = strcmp(ts_node_type(node), "expression_list") == 0;
    uint32_t children = is_list ? ts_node_named_child_count(node) : 1;
    TSNode *exprs = (TSNode *)cbm_arena_alloc(ctx->arena, (children + 1) * sizeof(TSNode));
    *count = 0;
    for (uint32_t i = 0; exprs && i < children; i++) {
        TSNode expr = is_list ? ts_node_named_child(node, i) : node;
        if (!ts_node_is_extra(expr))
            exprs[(*count)++] = expr;
    }
    return exprs;
}

/* Type each of the `count` values of an expression_list, and find the exact
 * callable each one names. On allocation failure both outputs stay NULL. */
static void go_eval_expr_list(GoLSPContext *ctx, const TSNode *values, uint32_t count,
                              const CBMType ***types_out, const char ***callables_out) {
    const CBMType **types =
        (const CBMType **)cbm_arena_alloc(ctx->arena, count * sizeof(const CBMType *));
    const char **callables =
        (const char **)cbm_arena_alloc(ctx->arena, count * sizeof(const char *));
    if (!types || !callables)
        return;
    for (uint32_t j = 0; j < count; j++) {
        const CBMType *t = go_eval_expr_type(ctx, values[j]);
        types[j] = t ? t : cbm_type_unknown();
        callables[j] = go_exact_callable_target(ctx, values[j]);
    }
    *types_out = types;
    *callables_out = callables;
}

// --- go_process_statement: bind variables from statements ---

void go_process_statement(GoLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return;
    const char *kind = ts_node_type(node);

    // short_var_declaration: a, b := expr
    if (strcmp(kind, "short_var_declaration") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        if (ts_node_is_null(left) || ts_node_is_null(right))
            return;

        const CBMType *rhs_type = NULL;
        TSNode single_rhs = {0};
        /* `a, b := x, y`: value i gives name i. Every value is typed before
         * any name is bound, because Go evaluates them all first. */
        const CBMType **rhs_types = NULL;
        const char **rhs_callables = NULL;
        uint32_t rhs_count = 0;

        // Check if RHS is an expression_list (multiple values)
        if (strcmp(ts_node_type(right), "expression_list") == 0) {
            const TSNode *values = go_list_exprs(ctx, right, &rhs_count);
            if (rhs_count == 1) {
                // Single expression that might return a tuple (multi-return)
                single_rhs = values[0];
                rhs_type = go_eval_expr_type(ctx, single_rhs);
            } else if (rhs_count > 1) {
                go_eval_expr_list(ctx, values, rhs_count, &rhs_types, &rhs_callables);
            }
        } else {
            single_rhs = right;
            rhs_type = go_eval_expr_type(ctx, right);
        }
        const char *rhs_callable =
            ts_node_is_null(single_rhs) ? NULL : go_exact_callable_target(ctx, single_rhs);

        // Bind left-hand side variables
        if (strcmp(ts_node_type(left), "expression_list") == 0) {
            uint32_t lhs_count = 0;
            const TSNode *names = go_list_exprs(ctx, left, &lhs_count);
            for (uint32_t i = 0; i < lhs_count; i++) {
                TSNode lhs_var = names[i];
                if (strcmp(ts_node_type(lhs_var), "identifier") != 0)
                    continue;
                char *var_name = lsp_node_text(ctx, lhs_var);
                if (!var_name || strcmp(var_name, "_") == 0)
                    continue;

                const CBMType *var_type = cbm_type_unknown();
                const char *callable = i == 0 ? rhs_callable : NULL;
                if (rhs_types) {
                    if (i < rhs_count) {
                        var_type = rhs_types[i];
                        callable = rhs_callables[i];
                    }
                } else if (rhs_type) {
                    if (rhs_type->kind == CBM_TYPE_TUPLE && (int)i < rhs_type->data.tuple.count) {
                        var_type = rhs_type->data.tuple.elems[i];
                    } else if (i == 0) {
                        var_type = rhs_type;
                    }
                }
                go_scope_bind_value(ctx, var_name, var_type, callable);
            }
        } else if (strcmp(ts_node_type(left), "identifier") == 0) {
            char *var_name = lsp_node_text(ctx, left);
            if (var_name && strcmp(var_name, "_") != 0 && rhs_type) {
                go_scope_bind_value(ctx, var_name, rhs_type, rhs_callable);
            }
        }
        return;
    }

    /* Reassignment must update (or clear) callable identity just like :=.
     * Without this, `alias := target; alias = dynamic; alias()` would retain a
     * stale exact target and fabricate a call. */
    if (strcmp(kind, "assignment_statement") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        if (ts_node_is_null(left) || ts_node_is_null(right))
            return;
        uint32_t lhs_count = 0;
        uint32_t rhs_count = 0;
        const TSNode *targets = go_list_exprs(ctx, left, &lhs_count);
        const TSNode *values = go_list_exprs(ctx, right, &rhs_count);
        const CBMType *single_rhs_type = NULL;
        const char *single_rhs_callable = NULL;
        if (rhs_count == 1 && lhs_count > 1) {
            single_rhs_type = go_eval_expr_type(ctx, values[0]);
            single_rhs_callable = go_exact_callable_target(ctx, values[0]);
        }
        for (uint32_t i = 0; i < lhs_count; i++) {
            if (strcmp(ts_node_type(targets[i]), "identifier") != 0)
                continue;
            char *name = lsp_node_text(ctx, targets[i]);
            if (!name || strcmp(name, "_") == 0)
                continue;
            const CBMType *type = cbm_type_unknown();
            const char *callable = NULL;
            if (rhs_count == lhs_count) {
                type = go_eval_expr_type(ctx, values[i]);
                callable = go_exact_callable_target(ctx, values[i]);
            } else if (rhs_count == 1 && single_rhs_type) {
                if (single_rhs_type->kind == CBM_TYPE_TUPLE &&
                    (int)i < single_rhs_type->data.tuple.count) {
                    type = single_rhs_type->data.tuple.elems[i];
                } else if (i == 0) {
                    type = single_rhs_type;
                }
                callable = i == 0 ? single_rhs_callable : NULL;
            }
            /* Preserve an existing non-unknown declared type when the RHS
             * could not be typed, while still updating/clearing callable. */
            if (cbm_type_is_unknown(type) && cbm_scope_contains(ctx->current_scope, name)) {
                const CBMType *prev = cbm_scope_lookup(ctx->current_scope, name);
                if (prev && !cbm_type_is_unknown(prev)) {
                    type = prev;
                }
            }
            go_scope_bind_value(ctx, name, type, callable);
        }
        return;
    }

    // var_spec: var x Type = expr  OR  var a, b, c Type = expr
    if (strcmp(kind, "var_spec") == 0) {
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        TSNode value_node = ts_node_child_by_field_name(node, "value", 5);

        const CBMType *var_type = cbm_type_unknown();
        TSNode callable_value = value_node;
        /* `var a, b = x, y`: value i gives name i. */
        const CBMType **value_types = NULL;
        const char **value_callables = NULL;
        uint32_t value_count = 0;
        const TSNode *values = NULL;
        if (!ts_node_is_null(value_node)) {
            values = go_list_exprs(ctx, value_node, &value_count);
            callable_value = value_count == 1 ? values[0] : (TSNode){0};
        }
        if (!ts_node_is_null(type_node)) {
            var_type = go_parse_type_node(ctx, type_node);
        } else if (value_count > 1) {
            go_eval_expr_list(ctx, values, value_count, &value_types, &value_callables);
        } else if (value_count == 1) {
            var_type = go_eval_expr_type(ctx, values[0]);
        }
        const char *callable_qn =
            ts_node_is_null(callable_value) ? NULL : go_exact_callable_target(ctx, callable_value);

        // Bind all name identifiers (handles: var a, b, c int and var a, b = f())
        uint32_t vnc = ts_node_child_count(node);
        int var_idx = 0;
        for (uint32_t vi = 0; vi < vnc; vi++) {
            TSNode ch = ts_node_child(node, vi);
            if (ts_node_is_null(ch) || !ts_node_is_named(ch))
                continue;
            if (strcmp(ts_node_type(ch), "identifier") == 0) {
                char *var_name = lsp_node_text(ctx, ch);
                if (var_name && strcmp(var_name, "_") != 0) {
                    const CBMType *elem_type = var_type;
                    const char *elem_callable = var_idx == 0 ? callable_qn : NULL;
                    if (value_types) {
                        bool in_range = (uint32_t)var_idx < value_count;
                        elem_type = in_range ? value_types[var_idx] : cbm_type_unknown();
                        elem_callable = in_range ? value_callables[var_idx] : NULL;
                    } else if (var_type && var_type->kind == CBM_TYPE_TUPLE) {
                        elem_type = var_idx < var_type->data.tuple.count
                                        ? var_type->data.tuple.elems[var_idx]
                                        : cbm_type_unknown();
                    }
                    go_scope_bind_value(ctx, var_name, elem_type, elem_callable);
                }
                var_idx++;
            }
        }
        return;
    }

    // const_spec: const x Type = expr  OR  const x = expr
    if (strcmp(kind, "const_spec") == 0) {
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        TSNode value_node = ts_node_child_by_field_name(node, "value", 5);
        if (ts_node_is_null(name_node))
            return;

        const CBMType *const_type = cbm_type_unknown();
        TSNode callable_value = value_node;
        uint32_t value_count = 0;
        const TSNode *values = NULL;
        if (!ts_node_is_null(value_node)) {
            values = go_list_exprs(ctx, value_node, &value_count);
            callable_value = value_count == 1 ? values[0] : (TSNode){0};
        }
        if (!ts_node_is_null(type_node)) {
            const_type = go_parse_type_node(ctx, type_node);
        } else if (value_count > 0) {
            // For expression_list values, evaluate first element
            const_type = go_eval_expr_type(ctx, values[0]);
        }
        const char *callable_qn =
            ts_node_is_null(callable_value) ? NULL : go_exact_callable_target(ctx, callable_value);

        if (strcmp(ts_node_type(name_node), "identifier") == 0) {
            char *name = lsp_node_text(ctx, name_node);
            if (name && strcmp(name, "_") != 0)
                go_scope_bind_value(ctx, name, const_type, callable_qn);
        }
        return;
    }

    // range_clause: for k, v := range container
    if (strcmp(kind, "range_clause") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        if (ts_node_is_null(right))
            return;

        const CBMType *container_type = go_eval_expr_type(ctx, right);

        // Determine key and value types based on container type
        const CBMType *key_type = cbm_type_unknown();
        const CBMType *val_type = cbm_type_unknown();

        if (container_type) {
            switch (container_type->kind) {
            case CBM_TYPE_SLICE:
                key_type = cbm_type_builtin(ctx->arena, "int");
                val_type = container_type->data.slice.elem;
                break;
            case CBM_TYPE_MAP:
                key_type = container_type->data.map.key;
                val_type = container_type->data.map.value;
                break;
            case CBM_TYPE_CHANNEL:
                val_type = container_type->data.channel.elem;
                break;
            default:
                if (container_type->kind == CBM_TYPE_BUILTIN &&
                    strcmp(container_type->data.builtin.name, "string") == 0) {
                    key_type = cbm_type_builtin(ctx->arena, "int");
                    val_type = cbm_type_builtin(ctx->arena, "rune");
                }
                break;
            }
        }

        if (!ts_node_is_null(left) && strcmp(ts_node_type(left), "expression_list") == 0) {
            uint32_t lhs_count = ts_node_named_child_count(left);
            for (uint32_t i = 0; i < lhs_count; i++) {
                TSNode var_node = ts_node_named_child(left, i);
                if (strcmp(ts_node_type(var_node), "identifier") != 0)
                    continue;
                char *var_name = lsp_node_text(ctx, var_node);
                if (!var_name || strcmp(var_name, "_") == 0)
                    continue;
                cbm_scope_bind(ctx->current_scope, var_name, i == 0 ? key_type : val_type);
            }
        }
        return;
    }

    // type_switch_statement is handled in resolve_calls_in_node, not here
    // (needs per-case scope narrowing, not just variable binding)
}

// --- Emit a resolved call/reference ---

static void go_emit_resolved_kind(GoLSPContext *ctx, const char *callee_qn, const char *strategy,
                                  float confidence, const char *source_name, CBMResolvedKind kind,
                                  TSNode site) {
    if (!ctx->resolved_calls || !callee_qn || !ctx->enclosing_func_qn)
        return;

    CBMResolvedCall rc = {0};
    rc.caller_qn = ctx->enclosing_func_qn;
    rc.callee_qn = callee_qn;
    rc.strategy = strategy;
    rc.confidence = confidence;
    /* When a callable alias has a different textual leaf, retain that source
     * name for the exact-site join. */
    rc.reason = source_name;
    rc.kind = kind;
    if (!ts_node_is_null(site)) {
        rc.site_start_byte = ts_node_start_byte(site);
        rc.site_end_byte = ts_node_end_byte(site);
    }
    cbm_resolvedcall_push(ctx->resolved_calls, ctx->arena, rc);
}

static void emit_resolved_call(GoLSPContext *ctx, const char *callee_qn, const char *strategy,
                               float confidence, TSNode site) {
    go_emit_resolved_kind(ctx, callee_qn, strategy, confidence, NULL, CBM_RESOLVED_INVOCATION,
                          site);
}

static void emit_resolved_alias_call(GoLSPContext *ctx, const char *callee_qn,
                                     const char *source_name, TSNode site) {
    go_emit_resolved_kind(ctx, callee_qn, "lsp_callable_alias", 0.97f, source_name,
                          CBM_RESOLVED_INVOCATION, site);
}

static void emit_resolved_reference(GoLSPContext *ctx, const char *callee_qn,
                                    const char *source_name, TSNode site) {
    const char *leaf = strrchr(callee_qn, '.');
    leaf = leaf ? leaf + 1 : callee_qn;
    const char *join_name = source_name && strcmp(source_name, leaf) != 0 ? source_name : NULL;
    go_emit_resolved_kind(ctx, callee_qn, "lsp_callable_value_reference", 0.97f, join_name,
                          CBM_RESOLVED_CALL_REFERENCE, site);
}

static void emit_unresolved_reference(GoLSPContext *ctx, const char *source_name, TSNode site) {
    if (!ctx || !ctx->resolved_calls || !ctx->enclosing_func_qn || !source_name ||
        ts_node_is_null(site)) {
        return;
    }
    CBMResolvedCall rc = {0};
    rc.caller_qn = ctx->enclosing_func_qn;
    rc.callee_qn = source_name;
    rc.strategy = "lsp_unresolved";
    rc.confidence = 0.0f;
    rc.reason = "callable_value_not_in_registry";
    rc.kind = CBM_RESOLVED_CALL_REFERENCE;
    rc.site_start_byte = ts_node_start_byte(site);
    rc.site_end_byte = ts_node_end_byte(site);
    cbm_resolvedcall_push(ctx->resolved_calls, ctx->arena, rc);
}

// Emit a diagnostic for an unresolved call (confidence 0.0).
static void go_emit_unresolved(GoLSPContext *ctx, const char *expr_text, const char *reason,
                               bool pointer_receiver, TSNode site) {
    if (!ctx->resolved_calls || !ctx->enclosing_func_qn)
        return;

    CBMResolvedCall rc = {0};
    rc.caller_qn = ctx->enclosing_func_qn;
    rc.callee_qn = expr_text ? expr_text : "?";
    rc.strategy = "lsp_unresolved";
    rc.confidence = 0.0f;
    rc.reason = reason;
    rc.kind = CBM_RESOLVED_INVOCATION;
    rc.pointer_receiver = pointer_receiver;
    if (!ts_node_is_null(site)) {
        rc.site_start_byte = ts_node_start_byte(site);
        rc.site_end_byte = ts_node_end_byte(site);
    }
    cbm_resolvedcall_push(ctx->resolved_calls, ctx->arena, rc);
}

static void emit_unresolved_call(GoLSPContext *ctx, const char *expr_text, const char *reason,
                                 TSNode site) {
    go_emit_unresolved(ctx, expr_text, reason, false, site);
}

/* Only direct argument expressions are candidates. Descending into a
 * conditional/map/index expression would promote its constituent names even
 * though the runtime callable is not statically unique. */
static void go_resolve_value_references_at(GoLSPContext *ctx, TSNode call) {
    TSNode args = ts_node_child_by_field_name(call, "arguments", 9);
    if (ts_node_is_null(args))
        return;
    uint32_t count = ts_node_named_child_count(args);
    for (uint32_t i = 0; i < count; i++) {
        TSNode arg = ts_node_named_child(args, i);
        const char *kind = ts_node_type(arg);
        if (strcmp(kind, "identifier") != 0 && strcmp(kind, "selector_expression") != 0 &&
            strcmp(kind, "parenthesized_expression") != 0)
            continue;
        const char *target = go_exact_callable_target(ctx, arg);
        char *source_name = lsp_node_text(ctx, arg);
        if (target) {
            emit_resolved_reference(ctx, target, source_name, arg);
        } else if (strcmp(kind, "identifier") == 0 && source_name &&
                   !cbm_scope_contains(ctx->current_scope, source_name)) {
            /* The per-file registry cannot see an unqualified function from
             * another file in the same Go package. Preserve the exact source
             * occurrence for the metadata-only project pass. */
            emit_unresolved_reference(ctx, source_name, arg);
        }
    }
}

/* ── Functions held in struct fields ──────────────────────────────
 * `Endpoints{Create: makeCreate(s)}` sets a field, `e.Create(ctx, req)` calls
 * what it holds. The walk records both with the struct that declares the field;
 * the pipeline joins them over the whole project (go_field_funcs.c). */

/* The field `name` selects on `type`, as `<declaring struct>.<name>`, with its
 * declared type; NULL for a method, an ambiguous or an unknown member. */
static const char *go_selected_field(GoLSPContext *ctx, const CBMType *type, const char *name,
                                     const CBMType **field_type) {
    if (type && type->kind == CBM_TYPE_POINTER) {
        type = cbm_type_deref(type);
    }
    if (!type || type->kind != CBM_TYPE_NAMED || !name) {
        return NULL;
    }
    go_member_t m =
        go_select_member(ctx, type->data.named.qualified_name, name, GO_FIELD_LOOKUP_DEPTH);
    if (!m.field || !m.field_owner) {
        return NULL;
    }
    *field_type = m.field;
    return cbm_arena_sprintf(ctx->arena, "%s.%s", m.field_owner, name);
}

/* The field a selector expression `x.f` names, or NULL. */
static const char *go_selector_field(GoLSPContext *ctx, TSNode sel, const CBMType **field_type) {
    TSNode operand = ts_node_child_by_field_name(sel, "operand", 7);
    TSNode field = ts_node_child_by_field_name(sel, "field", 5);
    if (ts_node_is_null(operand) || ts_node_is_null(field)) {
        return NULL;
    }
    if (strcmp(ts_node_type(operand), "identifier") == 0) {
        char *pkg = lsp_node_text(ctx, operand);
        if (pkg && resolve_unshadowed_import(ctx, pkg)) {
            return NULL; /* a package's member, no field */
        }
    }
    return go_selected_field(ctx, go_eval_expr_type(ctx, operand), lsp_node_text(ctx, field),
                             field_type);
}

/* False for a field that cannot hold a function: a built-in value, a
 * container, or a struct or interface the registry knows. */
static bool go_may_hold_func(GoLSPContext *ctx, const CBMType *type) {
    if (type->kind == CBM_TYPE_FUNC || type->kind == CBM_TYPE_UNKNOWN) {
        return true;
    }
    if (type->kind != CBM_TYPE_NAMED) {
        return false;
    }
    const CBMRegisteredType *rt =
        cbm_registry_lookup_type(ctx->registry, type->data.named.qualified_name);
    return !rt || (!rt->is_interface && !(rt->field_names && rt->field_names[0]));
}

/* The text of a func type written out in another file (`func(w http.Resp...`),
 * which the project's registry has as a named type; NULL for another type. */
static const char *go_func_type_text(const CBMType *type) {
    const char *qn = type && type->kind == CBM_TYPE_NAMED ? type->data.named.qualified_name : NULL;
    const char *text = qn ? strstr(qn, ".func(") : NULL;
    return text ? text + 1 : NULL;
}

/* True for a type that names a handler: a func type, or one called Endpoint
 * (go-kit), Handler or HandlerFunc. */
static bool go_is_handler_type(const CBMType *type) {
    if (type->kind == CBM_TYPE_FUNC || go_func_type_text(type)) {
        return true;
    }
    if (type->kind != CBM_TYPE_NAMED || !type->data.named.qualified_name) {
        return false;
    }
    const char *leaf = strrchr(type->data.named.qualified_name, '.');
    leaf = leaf ? leaf + 1 : type->data.named.qualified_name;
    return strcmp(leaf, "Endpoint") == 0 || strcmp(leaf, "Handler") == 0 ||
           strcmp(leaf, "HandlerFunc") == 0;
}

/* The constructors of servers that keep the function they are given and call it
 * from one of their methods. A field holding such a server stands for that
 * function, and `x.f.<method>(...)` calls it. One line per constructor; a new one
 * needs no other code. */
typedef struct {
    const char *package;     /* its import path */
    const char *constructor; /* its name there */
    int argument;            /* the place of the function among the arguments, from 1 */
    const char *method;      /* what calls the function */
    /* `TraceServer(tracer, "x")(f)` calls f too and is taken off: the packages,
     * by the start of their path, and the names, by their start */
    const char *wrapper_packages;
    const char *wrappers;
} go_server_maker_t;

static const go_server_maker_t GO_SERVER_MAKERS[] = {
    {"github.com/go-kit/kit/transport/grpc", "NewServer", 1, "ServeGRPC",
     "github.com/go-kit/kit/tracing/", "Trace"},
    {"github.com/go-kit/kit/transport/http", "NewServer", 1, "ServeHTTP",
     "github.com/go-kit/kit/tracing/", "Trace"},
};
enum { GO_SERVER_MAKER_COUNT = sizeof(GO_SERVER_MAKERS) / sizeof(GO_SERVER_MAKERS[0]) };

/* Whether a server of GO_SERVER_MAKERS calls its function from `name`. */
static bool go_is_server_method(const char *name) {
    for (int i = 0; name && i < GO_SERVER_MAKER_COUNT; i++) {
        if (strcmp(name, GO_SERVER_MAKERS[i].method) == 0) {
            return true;
        }
    }
    return false;
}

/* True for an interface that such a server fits (`http.Handler`): a field of it
 * holds no function, but it may hold the server. */
static bool go_may_hold_server(GoLSPContext *ctx, const CBMType *type) {
    const CBMRegisteredType *rt =
        type->kind == CBM_TYPE_NAMED
            ? cbm_registry_lookup_type(ctx->registry, type->data.named.qualified_name)
            : NULL;
    for (int i = 0; rt && rt->is_interface && rt->method_names && rt->method_names[i]; i++) {
        if (go_is_server_method(rt->method_names[i])) {
            return true;
        }
    }
    return false;
}

/* Keep the name and the path of every import below `node`. */
static void go_note_file_imports(GoLSPContext *ctx, TSNode node) {
    uint32_t count = 0;
    TSNode *items = cbm_lsp_collect_named_children(ctx->arena, node, &count);
    for (uint32_t i = 0; i < count; i++) {
        if (strcmp(ts_node_type(items[i]), "import_spec_list") == 0) {
            go_note_file_imports(ctx, items[i]);
            continue;
        }
        TSNode path_node = ts_node_child_by_field_name(items[i], "path", 4);
        TSNode name_node = ts_node_child_by_field_name(items[i], "name", 4);
        const char *quoted = ts_node_is_null(path_node) ? NULL : lsp_node_text(ctx, path_node);
        size_t len = quoted ? strlen(quoted) : 0;
        if (len < 3) {
            continue;
        }
        const char *path = cbm_arena_strndup(ctx->arena, quoted + 1, len - 2);
        const char *slash = path ? strrchr(path, '/') : NULL;
        const char *name = !ts_node_is_null(name_node) ? lsp_node_text(ctx, name_node)
                           : slash                     ? slash + 1
                                                       : path;
        int n = ctx->file_import_count;
        if ((n & (n - 1)) == 0) { /* full: room for twice as many */
            size_t size = (size_t)(n ? n * 2 : 1) * sizeof(char *);
            const char **names = (const char **)cbm_arena_alloc(ctx->arena, size);
            const char **paths = (const char **)cbm_arena_alloc(ctx->arena, size);
            if (!names || !paths) {
                return;
            }
            if (n) {
                memcpy(names, ctx->file_import_names, (size_t)n * sizeof(char *));
                memcpy(paths, ctx->file_import_paths, (size_t)n * sizeof(char *));
            }
            ctx->file_import_names = names;
            ctx->file_import_paths = paths;
        }
        ctx->file_import_names[n] = name;
        ctx->file_import_paths[n] = path;
        ctx->file_import_count++;
    }
}

/* The member of a package that `callee` names (`kitgrpc.NewServer`), with the
 * import path of the package in *path; NULL for anything else. */
static const char *go_package_member(GoLSPContext *ctx, TSNode callee, const char **path) {
    if (ts_node_is_null(callee) || strcmp(ts_node_type(callee), "selector_expression") != 0) {
        return NULL;
    }
    TSNode operand = ts_node_child_by_field_name(callee, "operand", 7);
    TSNode field = ts_node_child_by_field_name(callee, "field", 5);
    if (ts_node_is_null(operand) || ts_node_is_null(field) ||
        strcmp(ts_node_type(operand), "identifier") != 0) {
        return NULL;
    }
    const char *name = lsp_node_text(ctx, operand);
    int row = name && !cbm_scope_contains(ctx->current_scope, name)
                  ? cbm_name_rows_first(&ctx->file_import_rows, ctx->arena, ctx->file_import_names,
                                        ctx->file_import_count, name)
                  : -1;
    *path = row >= 0 ? ctx->file_import_paths[row] : NULL;
    return *path ? lsp_node_text(ctx, field) : NULL;
}

static TSNode go_unparenthesized(TSNode value) {
    while (strcmp(ts_node_type(value), "parenthesized_expression") == 0 &&
           ts_node_named_child_count(value) == 1) {
        value = ts_node_named_child(value, 0);
    }
    return value;
}

/* The argument of a call at `place` (from 1), or a null node. */
static TSNode go_argument(TSNode call, int place) {
    TSNode args = ts_node_child_by_field_name(call, "arguments", 9);
    uint32_t count = ts_node_is_null(args) ? 0 : ts_node_named_child_count(args);
    for (uint32_t i = 0; i < count; i++) {
        TSNode arg = ts_node_named_child(args, i);
        if (strcmp(ts_node_type(arg), "comment") != 0 && --place == 0) {
            return go_unparenthesized(arg);
        }
    }
    return (TSNode){0};
}

/* The function the server `value` is made from and calls from its method
 * *method, by GO_SERVER_MAKERS; a null node for any other value. */
static TSNode go_served_function(GoLSPContext *ctx, TSNode value, const char **method) {
    const char *path = NULL;
    const char *name =
        go_package_member(ctx, ts_node_child_by_field_name(value, "function", 8), &path);
    const go_server_maker_t *maker = NULL;
    for (int i = 0; name && !maker && i < GO_SERVER_MAKER_COUNT; i++) {
        const go_server_maker_t *m = &GO_SERVER_MAKERS[i];
        maker = strcmp(name, m->constructor) == 0 && strcmp(path, m->package) == 0 ? m : NULL;
    }
    TSNode func = maker ? go_argument(value, maker->argument) : (TSNode){0};
    if (ts_node_is_null(func)) {
        return func;
    }
    *method = maker->method;
    TSNode wrap = strcmp(ts_node_type(func), "call_expression") == 0
                      ? ts_node_child_by_field_name(func, "function", 8)
                      : (TSNode){0};
    if (!ts_node_is_null(wrap) && strcmp(ts_node_type(wrap), "call_expression") == 0) {
        name = go_package_member(ctx, ts_node_child_by_field_name(wrap, "function", 8), &path);
        if (name && strncmp(name, maker->wrappers, strlen(maker->wrappers)) == 0 &&
            strncmp(path, maker->wrapper_packages, strlen(maker->wrapper_packages)) == 0) {
            func = go_argument(func, 1);
        }
    }
    return func;
}

/* The function `value` is (`list`, `s.List`), or the one that makes it
 * (`makeList(s)`); NULL when it names none. A call that is given a function
 * (`logged(makeList(s))`) wraps it: neither of the two is the value. A server of
 * GO_SERVER_MAKERS stands for its function, which *method calls; that may be a
 * field in turn (`NewServer(e.List, ...)`): then the value is that field. */
static const char *go_func_value(GoLSPContext *ctx, TSNode value, const char **method) {
    value = go_unparenthesized(value);
    TSNode served = strcmp(ts_node_type(value), "call_expression") == 0
                        ? go_served_function(ctx, value, method)
                        : (TSNode){0};
    if (!ts_node_is_null(served)) {
        value = served;
        const CBMType *field_type = NULL;
        const char *field_qn = strcmp(ts_node_type(value), "selector_expression") == 0
                                   ? go_selector_field(ctx, value, &field_type)
                                   : NULL;
        if (field_qn) {
            return go_may_hold_func(ctx, field_type) ? field_qn : NULL;
        }
    }
    if (strcmp(ts_node_type(value), "call_expression") == 0) {
        TSNode args = ts_node_child_by_field_name(value, "arguments", 9);
        uint32_t count = ts_node_is_null(args) ? 0 : ts_node_named_child_count(args);
        for (uint32_t i = 0; i < count; i++) {
            TSNode arg = ts_node_named_child(args, i);
            if (strcmp(ts_node_type(arg), "func_literal") == 0 ||
                go_is_handler_type(go_eval_expr_type(ctx, arg)) ||
                go_exact_callable_target(ctx, arg)) {
                return NULL;
            }
        }
        value = ts_node_child_by_field_name(value, "function", 8);
    }
    return go_exact_callable_target(ctx, value);
}

static void go_emit_field_func(GoLSPContext *ctx, CBMResolvedKind kind, const char *strategy,
                               const char *field_qn, const char *func_qn, TSNode site) {
    const char *caller = ctx->enclosing_func_qn;
    if (!caller) {
        ctx->enclosing_func_qn = ctx->package_qn; /* a package variable's value */
    }
    /* a value that names no function yet: the project-wide run may read it */
    float confidence = kind == CBM_RESOLVED_FIELD_FUNC_SET && !func_qn ? 0.0f : 0.95f;
    go_emit_resolved_kind(ctx, field_qn, strategy, confidence, func_qn, kind, site);
    ctx->enclosing_func_qn = caller;
}

/* False for a value that is certainly no function and holds none: a literal, an
 * operator's result, or one whose type is a built-in or a container. */
static bool go_value_may_be_func(GoLSPContext *ctx, TSNode value) {
    if (ts_node_is_null(value)) {
        return true;
    }
    const char *kind = ts_node_type(value);
    if (strcmp(kind, "func_literal") == 0) {
        return true;
    }
    if (strcmp(kind, "nil") == 0 || strcmp(kind, "true") == 0 || strcmp(kind, "false") == 0 ||
        strcmp(kind, "binary_expression") == 0 || strcmp(kind, "literal_value") == 0 ||
        (strstr(kind, "_literal") && strcmp(kind, "composite_literal") != 0)) {
        return false;
    }
    if (strcmp(kind, "call_expression") == 0) {
        TSNode fn = ts_node_child_by_field_name(value, "function", 8);
        char *name = ts_node_is_null(fn) ? NULL : lsp_node_text(ctx, fn);
        if (name && strcmp(name, "append") == 0 && !cbm_scope_contains(ctx->current_scope, name)) {
            return false; /* a slice, also of elements not known */
        }
    }
    const CBMType *type = go_eval_expr_type(ctx, value);
    return !type || (type->kind != CBM_TYPE_BUILTIN && type->kind != CBM_TYPE_SLICE &&
                     type->kind != CBM_TYPE_MAP && type->kind != CBM_TYPE_CHANNEL);
}

/* Record that a field `name` of a struct the resolver does not know is given a
 * value: it may be any field of that name. */
static void go_note_unowned_set(GoLSPContext *ctx, const char *name, TSNode value, TSNode site) {
    if (name && strcmp(name, "_") != 0 && go_value_may_be_func(ctx, value)) {
        go_emit_field_func(ctx, CBM_RESOLVED_FIELD_FUNC_SET, "lsp_unowned_field", name, NULL, site);
    }
}

/* True for a type that has no fields: a write through it, or a key in its
 * literal, names none. */
static bool go_has_no_fields(const CBMType *type) {
    return type && (type->kind == CBM_TYPE_BUILTIN || type->kind == CBM_TYPE_SLICE ||
                    type->kind == CBM_TYPE_MAP || type->kind == CBM_TYPE_CHANNEL);
}

/* Record `field = value`; a null `value` node is one that cannot be read. */
static void go_note_field_set(GoLSPContext *ctx, const char *field_qn, const CBMType *field_type,
                              TSNode value, TSNode site) {
    bool holds_func = field_qn && go_may_hold_func(ctx, field_type);
    if (!field_qn || (!holds_func && !go_may_hold_server(ctx, field_type))) {
        return;
    }
    if (!ts_node_is_null(value) && strcmp(ts_node_type(value), "nil") == 0) {
        return; /* no function */
    }
    const char *method = NULL;
    const char *func_qn = ts_node_is_null(value) ? NULL : go_func_value(ctx, value, &method);
    if (!holds_func && !method) {
        func_qn = NULL; /* what makes another handler is not what that runs */
    }
    go_emit_field_func(ctx, CBM_RESOLVED_FIELD_FUNC_SET, method ? method : "lsp_field_value",
                       field_qn, func_qn, site);
}

/* The registered struct `type` names, also through an alias; NULL for another. */
static const CBMRegisteredType *go_struct_of(GoLSPContext *ctx, const CBMType *type) {
    const CBMRegisteredType *rt =
        type && type->kind == CBM_TYPE_NAMED
            ? cbm_registry_lookup_type(ctx->registry, type->data.named.qualified_name)
            : NULL;
    for (int depth = 0; rt && rt->alias_of && depth < GO_FIELD_LOOKUP_DEPTH; depth++) {
        rt = cbm_registry_lookup_type(ctx->registry, rt->alias_of);
    }
    return rt;
}

/* Record at `site` that every field of `type` that can hold a function, or a
 * server made from one, is given a value that cannot be read. */
static void go_note_unread_fields(GoLSPContext *ctx, const CBMType *type, TSNode site) {
    const CBMRegisteredType *rt = go_struct_of(ctx, type);
    for (int i = 0; rt && rt->field_names && rt->field_names[i]; i++) {
        const CBMType *field_type = NULL;
        const char *field_qn = go_selected_field(ctx, type, rt->field_names[i], &field_type);
        if (field_qn &&
            (go_may_hold_func(ctx, field_type) || go_may_hold_server(ctx, field_type))) {
            go_emit_field_func(ctx, CBM_RESOLVED_FIELD_FUNC_SET, CBM_GO_UNREAD_FIELD, field_qn,
                               NULL, site);
        }
    }
}

/* `T(h)` and `(*T)(h)`: the fields of T hold what h holds, whatever that is.
 * `(*T)(nil)`, as in `var _ I = (*T)(nil)`, has no fields to give a value. */
static void go_note_conversion(GoLSPContext *ctx, TSNode call) {
    TSNode target = ts_node_child_by_field_name(call, "function", 8);
    TSNode args = ts_node_child_by_field_name(call, "arguments", 9);
    if (ts_node_is_null(target) || ts_node_is_null(args) || ts_node_named_child_count(args) != 1 ||
        strcmp(ts_node_type(ts_node_named_child(args, 0)), "nil") == 0) {
        return;
    }
    while (strcmp(ts_node_type(target), "parenthesized_expression") == 0 ||
           strcmp(ts_node_type(target), "unary_expression") == 0) {
        target = ts_node_named_child(target, 0); /* `(*T)` */
        if (ts_node_is_null(target)) {
            return;
        }
    }
    if (strcmp(ts_node_type(target), "selector_expression") == 0) {
        TSNode package = ts_node_child_by_field_name(target, "operand", 7);
        if (ts_node_is_null(package) || strcmp(ts_node_type(package), "identifier") != 0) {
            return;
        }
    } else if (strcmp(ts_node_type(target), "identifier") != 0) {
        return;
    }
    const CBMType *type = go_eval_expr_type(ctx, target);
    const CBMRegisteredType *to = go_struct_of(ctx, type);
    if (!to || !to->field_names) {
        return; /* no value of a struct type can be called: with fields it is a conversion */
    }
    const CBMType *given = go_eval_expr_type(ctx, ts_node_named_child(args, 0));
    if (given && given->kind == CBM_TYPE_POINTER) {
        given = cbm_type_deref(given);
    }
    if (go_struct_of(ctx, given) != to) {
        go_note_unread_fields(ctx, type, call);
    }
}

/* Whether the values of the literal `items` of `rt` without keys can be told
 * apart by their place: the registry has every field, in the struct's order. */
static bool go_fields_in_place(const CBMRegisteredType *rt, const TSNode *items, uint32_t count) {
    uint32_t values = 0;
    for (uint32_t i = 0; i < count; i++) {
        const char *kind = ts_node_type(items[i]);
        if (strcmp(kind, "keyed_element") == 0) {
            return true;
        }
        values += strcmp(kind, "comment") != 0;
    }
    uint32_t fields = 0;
    while (rt->field_names && rt->field_names[fields]) {
        fields++;
    }
    return values == 0 || (values == fields && !rt->fields_unordered);
}

/* `{Create: f}` or `{f, g}` of a literal of `type`. An element that leaves its
 * type out (`[]T{{Create: f}}`) is read here too; one that names it is a
 * composite literal the walk reaches itself. */
static void go_note_literal_sets(GoLSPContext *ctx, const CBMType *type, TSNode body, int depth) {
    if (type && type->kind == CBM_TYPE_POINTER) {
        type = cbm_type_deref(type);
    }
    if (ts_node_is_null(body) || depth > CBM_LSP_MAX_LOOKUP_DEPTH) {
        return;
    }
    const CBMTypeKind type_kind = type ? type->kind : CBM_TYPE_UNKNOWN;
    const CBMType *elem = type_kind == CBM_TYPE_SLICE ? type->data.slice.elem
                          : type_kind == CBM_TYPE_MAP ? type->data.map.value
                                                      : NULL;
    const CBMRegisteredType *rt = go_struct_of(ctx, type);
    /* a struct the registry lacks, or another type: only the project tells */
    bool unknown = !rt && type_kind == CBM_TYPE_NAMED;
    bool noted = false;
    uint32_t count = 0;
    TSNode *items = cbm_lsp_collect_named_children(ctx->arena, body, &count);
    const char **next_field = rt ? rt->field_names : NULL; /* of an element without a key */
    if (next_field && !go_fields_in_place(rt, items, count)) {
        next_field = NULL;
        go_note_unread_fields(ctx, type, body);
    }
    for (uint32_t i = 0; i < count; i++) {
        TSNode item = items[i];
        const char *kind = ts_node_type(item);
        if (strcmp(kind, "comment") == 0) {
            continue;
        }
        bool keyed = strcmp(kind, "keyed_element") == 0;
        TSNode key = keyed ? ts_node_named_child(item, 0) : (TSNode){0};
        TSNode value =
            keyed ? ts_node_named_child(item, ts_node_named_child_count(item) - 1) : item;
        if (!ts_node_is_null(key) && strcmp(ts_node_type(key), "literal_element") == 0) {
            key = ts_node_named_child(key, 0);
        }
        if (!ts_node_is_null(value) && strcmp(ts_node_type(value), "literal_element") == 0) {
            value = ts_node_named_child(value, 0);
        }
        if (ts_node_is_null(value)) {
            continue;
        }
        const CBMType *field_type = NULL;
        if (!go_has_no_fields(type)) {
            const char *name = NULL;
            if (!keyed) {
                name = next_field && *next_field ? *next_field++ : NULL;
            } else if (!ts_node_is_null(key) && strcmp(ts_node_type(key), "identifier") == 0) {
                name = lsp_node_text(ctx, key);
            }
            const char *field_qn = go_selected_field(ctx, type, name, &field_type);
            if (field_qn) {
                go_note_field_set(ctx, field_qn, field_type, value, value);
            } else {
                go_note_unowned_set(ctx, name, value, value);
            }
            if (unknown && !keyed && !noted && go_value_may_be_func(ctx, value)) {
                go_emit_field_func(ctx, CBM_RESOLVED_FIELD_FUNC_SET, CBM_GO_UNREAD_STRUCT,
                                   type->data.named.qualified_name, NULL, body);
                noted = true;
            }
        }
        if (strcmp(ts_node_type(value), "literal_value") == 0) {
            const CBMType *inner = elem ? elem : field_type;
            go_note_literal_sets(ctx, !inner && unknown ? type : inner, value, depth + 1);
        }
    }
}

/* Record that the expression `lhs` is given `value` when it is a field. `blind`:
 * the names in it are not bound here, so its struct is not known. */
static void go_note_selector_set(GoLSPContext *ctx, TSNode lhs, TSNode value, bool blind) {
    while (strcmp(ts_node_type(lhs), "parenthesized_expression") == 0 &&
           ts_node_named_child_count(lhs) == 1) {
        lhs = ts_node_named_child(lhs, 0);
    }
    if (strcmp(ts_node_type(lhs), "selector_expression") != 0) {
        return;
    }
    const CBMType *field_type = NULL;
    const char *field_qn = blind ? NULL : go_selector_field(ctx, lhs, &field_type);
    if (field_qn) {
        go_note_field_set(ctx, field_qn, field_type, value, lhs);
        return;
    }
    TSNode operand = ts_node_child_by_field_name(lhs, "operand", 7);
    TSNode field = ts_node_child_by_field_name(lhs, "field", 5);
    if (ts_node_is_null(operand) || ts_node_is_null(field)) {
        return;
    }
    if (!blind) {
        bool is_name = strcmp(ts_node_type(operand), "identifier") == 0;
        char *pkg = is_name ? lsp_node_text(ctx, operand) : NULL;
        const CBMType *type = go_eval_expr_type(ctx, operand);
        if ((pkg && resolve_unshadowed_import(ctx, pkg)) || go_has_no_fields(type)) {
            return; /* a package's variable, no field */
        }
    }
    go_note_unowned_set(ctx, lsp_node_text(ctx, field), value, lhs);
}

/* The fields a statement or expression sets: a struct literal, a conversion to a
 * struct, `x.f = v`, `for _, x.f = range v`, `case x.f = <-v`, or `&x.f`, through
 * which any function may be stored. */
static void go_note_field_sets_at(GoLSPContext *ctx, TSNode node, const char *kind, bool blind) {
    if (strcmp(kind, "composite_literal") == 0) {
        go_note_literal_sets(ctx, go_eval_expr_type(ctx, node),
                             ts_node_child_by_field_name(node, "body", 4), 0);
    } else if (strcmp(kind, "call_expression") == 0) {
        go_note_conversion(ctx, node);
    } else if (strcmp(kind, "assignment_statement") == 0 || strcmp(kind, "range_clause") == 0 ||
               strcmp(kind, "receive_statement") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        TSNode op = ts_node_child_by_field_name(node, "operator", 8);
        if (ts_node_is_null(left) || ts_node_is_null(right) ||
            (!ts_node_is_null(op) && strcmp(ts_node_type(op), "=") != 0)) {
            return; /* `x.n += 1` keeps what x.n is */
        }
        uint32_t count = 0;
        uint32_t values = 0;
        TSNode *targets = cbm_lsp_collect_named_children(ctx->arena, left, &count);
        TSNode *given = strcmp(kind, "assignment_statement") == 0
                            ? cbm_lsp_collect_named_children(ctx->arena, right, &values)
                            : NULL;
        for (uint32_t i = 0; i < count; i++) {
            go_note_selector_set(ctx, targets[i], values == count ? given[i] : (TSNode){0}, blind);
        }
    } else if (strcmp(kind, "unary_expression") == 0) {
        TSNode op = ts_node_child_by_field_name(node, "operator", 8);
        TSNode operand = ts_node_child_by_field_name(node, "operand", 7);
        if (!ts_node_is_null(op) && strcmp(ts_node_type(op), "&") == 0 &&
            !ts_node_is_null(operand)) {
            go_note_selector_set(ctx, operand, (TSNode){0}, blind);
        }
    }
}

/* True for an argument beside a handler that is a handler itself. A func type
 * is one when it takes a ResponseWriter first: `newServer(e.List, decode, encode)`. */
static bool go_is_second_handler(const CBMType *other) {
    if (!other) {
        return false;
    }
    const char *text = go_func_type_text(other);
    if (text) {
        const char *writer = strstr(text, "http.ResponseWriter");
        return writer && strcspn(text, ",)") > (size_t)(writer - text);
    }
    if (other->kind != CBM_TYPE_FUNC) {
        return go_is_handler_type(other);
    }
    const CBMType *const *params = other->data.func.param_types;
    const CBMType *first = params ? params[0] : NULL;
    const char *name =
        first && first->kind == CBM_TYPE_NAMED ? first->data.named.qualified_name : NULL;
    return name && strcmp(name, "net/http.ResponseWriter") == 0;
}

/* `x.f(...)` calls the function in f, `g(x.f)` hands it on, unless g is given
 * another handler too; `x.f.ServeGRPC(...)` calls it when f holds a server of
 * GO_SERVER_MAKERS with that method. */
static void go_note_field_uses_at(GoLSPContext *ctx, TSNode call) {
    const CBMType *field_type = NULL;
    TSNode fn = ts_node_child_by_field_name(call, "function", 8);
    if (!ts_node_is_null(fn) && strcmp(ts_node_type(fn), "selector_expression") == 0) {
        const char *field_qn = go_selector_field(ctx, fn, &field_type);
        TSNode held = ts_node_child_by_field_name(fn, "operand", 7);
        TSNode member = ts_node_child_by_field_name(fn, "field", 5);
        const char *name = field_qn || ts_node_is_null(member) || ts_node_is_null(held) ||
                                   strcmp(ts_node_type(held), "selector_expression") != 0
                               ? NULL
                               : lsp_node_text(ctx, member);
        const char *method = go_is_server_method(name) ? name : NULL;
        field_qn = method ? go_selector_field(ctx, held, &field_type) : field_qn;
        if (field_qn && (go_may_hold_func(ctx, field_type) ||
                         (method && go_may_hold_server(ctx, field_type)))) {
            go_emit_field_func(ctx, CBM_RESOLVED_FIELD_FUNC_USE,
                               method ? "lsp_field_method" : "lsp_field_call", field_qn, method,
                               call);
        }
    }
    TSNode args = ts_node_child_by_field_name(call, "arguments", 9);
    uint32_t count = 0;
    TSNode *given =
        ts_node_is_null(args) ? NULL : cbm_lsp_collect_named_children(ctx->arena, args, &count);
    for (uint32_t i = 0; i < count; i++) {
        TSNode arg = given[i];
        if (strcmp(ts_node_type(arg), "selector_expression") != 0) {
            continue;
        }
        const char *field_qn = go_selector_field(ctx, arg, &field_type);
        bool only = field_qn && go_is_handler_type(field_type);
        for (uint32_t k = 0; only && k < count; k++) {
            only = k == i || !go_is_second_handler(go_eval_expr_type(ctx, given[k]));
        }
        if (only) {
            go_emit_field_func(ctx, CBM_RESOLVED_FIELD_FUNC_USE, "lsp_field_argument", field_qn,
                               NULL, arg);
        }
    }
}

/* The fields a package variable's value sets. The names in the body of a
 * function literal there are not bound here; where the variable takes its type
 * from the literal, that has read the body with them bound, and the join takes
 * its rows first. */
static void go_note_package_sets(GoLSPContext *ctx, TSNode decl) {
    uint32_t blind_end = 0; /* where the outermost function literal ends */
    int depth = 0;
    TSTreeCursor cursor = ts_tree_cursor_new(decl);
    for (bool more = true; more;) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        bool blind = ts_node_start_byte(node) < blind_end;
        if (!blind && strcmp(kind, "func_literal") == 0) {
            blind_end = ts_node_end_byte(node);
        }
        go_note_field_sets_at(ctx, node, kind, blind);
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            depth++;
            continue;
        }
        while (!(more = ts_tree_cursor_goto_next_sibling(&cursor)) && depth > 0) {
            (void)ts_tree_cursor_goto_parent(&cursor);
            depth--;
        }
    }
    ts_tree_cursor_delete(&cursor);
}

/* Any assignment that is guarded by a branch/loop makes the post-construct
 * callable identity a join of at least two paths. Clear the outer exact
 * identity before walking the construct; assignments inside its temporary
 * scope may still be exact locally, but cannot leak past the join. */
static void go_invalidate_control_flow_aliases(GoLSPContext *ctx, TSNode node, int depth) {
    if (!ctx || ts_node_is_null(node) || depth > 64)
        return;
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "func_literal") == 0)
        return;
    if (strcmp(kind, "assignment_statement") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        if (!ts_node_is_null(left)) {
            uint32_t count = strcmp(ts_node_type(left), "expression_list") == 0
                                 ? ts_node_named_child_count(left)
                                 : 1;
            for (uint32_t i = 0; i < count; i++) {
                TSNode target = count == 1 && strcmp(ts_node_type(left), "expression_list") != 0
                                    ? left
                                    : ts_node_named_child(left, i);
                if (ts_node_is_null(target) || strcmp(ts_node_type(target), "identifier") != 0) {
                    continue;
                }
                char *name = lsp_node_text(ctx, target);
                if (name && cbm_scope_lookup_callable(ctx->current_scope, name)) {
                    cbm_scope_update_callable(ctx->current_scope, name, NULL);
                }
            }
        }
        return;
    }
    uint32_t count = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < count; i++) {
        go_invalidate_control_flow_aliases(ctx, ts_node_named_child(node, i), depth + 1);
    }
}

// --- Walk call expressions and resolve them ---

static bool go_is_binding_statement(const char *kind) {
    return strcmp(kind, "short_var_declaration") == 0 ||
           strcmp(kind, "assignment_statement") == 0 || strcmp(kind, "var_spec") == 0 ||
           strcmp(kind, "const_spec") == 0 || strcmp(kind, "range_clause") == 0;
}

/* Whether two QNs begin with the same name: for two names of the project that is
 * the project's own. */
static bool go_same_qn_root(const char *a, const char *b) {
    size_t len = strcspn(a, ".");
    return len == strcspn(b, ".") && strncmp(a, b, len) == 0;
}

static void resolve_calls_in_node_inner(GoLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return;
    const char *kind = ts_node_type(node);

    /* A closure the walk reaches is walked with its parameters bound, not
     * as plain children in the enclosing scope. */
    if (strcmp(kind, "func_literal") == 0) {
        go_walk_func_literal(ctx, node);
        return;
    }
    /* A type declared in the function shadows the package's from here on. */
    if (ctx->in_function && strcmp(kind, "type_declaration") == 0) {
        go_shadow_declared_types(ctx, node);
    }

    if (strcmp(kind, "if_statement") == 0 || strcmp(kind, "for_statement") == 0 ||
        strcmp(kind, "expression_switch_statement") == 0 ||
        strcmp(kind, "type_switch_statement") == 0 || strcmp(kind, "select_statement") == 0) {
        go_invalidate_control_flow_aliases(ctx, node, 0);
    }

    go_note_field_sets_at(ctx, node, kind, false);

    // Resolve call expressions
    if (strcmp(kind, "call_expression") == 0) {
        go_resolve_value_references_at(ctx, node);
        go_note_field_uses_at(ctx, node);
        TSNode func_node = ts_node_child_by_field_name(node, "function", 8);
        if (!ts_node_is_null(func_node)) {
            const char *fk = ts_node_type(func_node);

            // selector_expression: obj.Method() or pkg.Func()
            if (strcmp(fk, "selector_expression") == 0) {
                TSNode operand = ts_node_child_by_field_name(func_node, "operand", 7);
                TSNode field = ts_node_child_by_field_name(func_node, "field", 5);
                if (!ts_node_is_null(operand) && !ts_node_is_null(field)) {
                    char *field_name = lsp_node_text(ctx, field);

                    // Check if operand is a package import
                    if (strcmp(ts_node_type(operand), "identifier") == 0) {
                        char *pkg_name = lsp_node_text(ctx, operand);
                        if (pkg_name) {
                            const char *pkg_qn = resolve_unshadowed_import(ctx, pkg_name);
                            if (pkg_qn && field_name) {
                                const CBMRegisteredFunc *f =
                                    go_lookup_callable(ctx->registry, pkg_qn, field_name);
                                if (f) {
                                    emit_resolved_call(ctx, f->qualified_name, "lsp_direct", 0.95f,
                                                       node);
                                    goto recurse;
                                }
                                // Package found but symbol not in registry
                                emit_unresolved_call(
                                    ctx,
                                    cbm_arena_sprintf(ctx->arena, "%s.%s", pkg_name, field_name),
                                    "symbol_not_in_registry", node);
                                goto recurse;
                            }
                        }
                    }

                    // Type-based method dispatch
                    if (field_name) {
                        const CBMType *recv_type = go_eval_expr_type(ctx, operand);
                        const CBMType *base = recv_type;
                        if (base && base->kind == CBM_TYPE_POINTER)
                            base = cbm_type_deref(base);

                        if (base && base->kind == CBM_TYPE_NAMED) {
                            const char *recv_qn = base->data.named.qualified_name;
                            const CBMRegisteredType *receiver_type =
                                cbm_registry_lookup_type(ctx->registry, recv_qn);
                            const char *alt_qn = NULL;
                            /* Re-qualify NAMED receivers that embed an import
                             * alias segment (cross-package field type texts) —
                             * the real type only exists under the import QN. */
                            if (!receiver_type) {
                                alt_qn = go_requalify_via_imports(ctx, recv_qn);
                                if (alt_qn) {
                                    receiver_type = cbm_registry_lookup_type(ctx->registry, alt_qn);
                                    if (receiver_type)
                                        recv_qn = alt_qn;
                                }
                            }
                            /* Registered interface receivers must reach the
                             * interface-resolution branch below. Their semantic
                             * method registrations are signatures, not concrete
                             * dispatch targets. */
                            if (!receiver_type || !receiver_type->is_interface) {
                                const CBMRegisteredFunc *method =
                                    go_lookup_field_or_method(ctx, recv_qn, field_name);
                                if (method) {
                                    const char *strategy = "lsp_type_dispatch";
                                    if (method->receiver_type &&
                                        strcmp(method->receiver_type, recv_qn) != 0) {
                                        strategy = "lsp_embed_dispatch";
                                    }
                                    emit_resolved_call(ctx, method->qualified_name, strategy, 0.95f,
                                                       node);
                                    goto recurse;
                                }
                            }
                        }

                        // Interface dispatch: NAMED type that is an interface, or bare INTERFACE
                        // type
                        if (base && field_name) {
                            bool is_iface = (base->kind == CBM_TYPE_INTERFACE);
                            const char *iface_qn = NULL;
                            if (!is_iface && base->kind == CBM_TYPE_NAMED) {
                                const CBMRegisteredType *rt = cbm_registry_lookup_type(
                                    ctx->registry, base->data.named.qualified_name);
                                if (!rt) {
                                    const char *alt_qn = go_requalify_via_imports(
                                        ctx, base->data.named.qualified_name);
                                    if (alt_qn)
                                        rt = cbm_registry_lookup_type(ctx->registry, alt_qn);
                                }
                                if (rt && rt->is_interface) {
                                    is_iface = true;
                                    iface_qn = rt->qualified_name;
                                }
                            }
                            if (is_iface) {
                                // Try interface satisfaction: find concrete types implementing this
                                // interface
                                const CBMRegisteredType *iface_rt =
                                    iface_qn ? cbm_registry_lookup_type(ctx->registry, iface_qn)
                                             : NULL;
                                if (iface_rt && iface_rt->method_names &&
                                    iface_rt->method_names[0]) {
                                    // Count interface methods
                                    int iface_mcount = 0;
                                    while (iface_rt->method_names[iface_mcount])
                                        iface_mcount++;

                                    // Scan all registered types for satisfaction
                                    const char *sole_impl_qn = NULL;
                                    int impl_count = 0;
                                    // Skip stdlib types when interface is from a project package
                                    bool iface_is_project =
                                        iface_qn && strchr(iface_qn, '/') != NULL;
                                    CBMTypeShortIter all_types;
                                    cbm_registry_all_types_chain(ctx->registry, &all_types);
                                    for (int ti = -1;
                                         impl_count < 2 &&
                                         (ti = cbm_type_short_iter_next(&all_types)) >= 0;) {
                                        const CBMRegisteredType *cand = &all_types.reg->types[ti];
                                        if (cand->is_interface)
                                            continue;
                                        if (!cand->qualified_name)
                                            continue;
                                        if (cand->alias_of)
                                            continue;
                                        // For project interfaces, skip stdlib candidates (no '/' in
                                        // QN)
                                        if (iface_is_project && !strchr(cand->qualified_name, '/'))
                                            continue;

                                        // Check if candidate has all interface methods
                                        bool satisfies = true;
                                        for (int mi = 0; mi < iface_mcount; mi++) {
                                            if (!cbm_registry_lookup_method(
                                                    ctx->registry, cand->qualified_name,
                                                    iface_rt->method_names[mi])) {
                                                satisfies = false;
                                                break;
                                            }
                                        }
                                        if (satisfies) {
                                            sole_impl_qn = cand->qualified_name;
                                            impl_count++;
                                        }
                                    }

                                    // The one type of the project with the methods of an interface
                                    // from outside is no such answer: behind a context.Context is
                                    // as a rule a type of the standard library, not a test's fake.
                                    if (impl_count == 1 && sole_impl_qn &&
                                        go_same_qn_root(iface_qn, sole_impl_qn)) {
                                        // Single implementer: resolve to concrete method
                                        const CBMRegisteredFunc *concrete_method =
                                            cbm_registry_lookup_method(ctx->registry, sole_impl_qn,
                                                                       field_name);
                                        if (concrete_method) {
                                            // Sole-implementer interface dispatch is an unambiguous
                                            // resolution (exactly one concrete method); rank it at
                                            // least as high as a direct type dispatch (0.95) so the
                                            // concrete `Type.method` wins over the interface-method
                                            // type_dispatch for the same call site.
                                            emit_resolved_call(ctx, concrete_method->qualified_name,
                                                               "lsp_interface_resolve", 0.95f,
                                                               node);
                                            goto recurse;
                                        }
                                    }
                                }

                                // A method of an embedded interface: its declaration there
                                if (iface_qn && !cbm_registry_lookup_method(ctx->registry, iface_qn,
                                                                            field_name)) {
                                    go_member_t m = go_select_member(ctx, iface_qn, field_name,
                                                                     CBM_LSP_MAX_LOOKUP_DEPTH);
                                    if (m.method) {
                                        emit_resolved_call(ctx, m.method->qualified_name,
                                                           "lsp_interface_dispatch", 0.85f, node);
                                        goto recurse;
                                    }
                                    if (m.open) {
                                        /* Left to the pass that sees the embedded interface: a
                                         * second target for this call would void its answer. */
                                        go_emit_unresolved(ctx,
                                                           cbm_arena_sprintf(ctx->arena, "%s.%s",
                                                                             iface_qn, field_name),
                                                           "method_not_found",
                                                           recv_type->kind == CBM_TYPE_POINTER,
                                                           node);
                                        goto recurse;
                                    }
                                }

                                // Fallback: generic interface dispatch
                                emit_resolved_call(
                                    ctx,
                                    cbm_arena_sprintf(ctx->arena, "%s.%s",
                                                      iface_qn ? iface_qn : "interface",
                                                      field_name),
                                    "lsp_interface_dispatch", 0.85f, node);
                                goto recurse;
                            }
                        }

                        // Type resolved to NAMED but neither method nor interface matched
                        if (base && base->kind == CBM_TYPE_NAMED) {
                            go_emit_unresolved(
                                ctx,
                                cbm_arena_sprintf(ctx->arena, "%s.%s",
                                                  base->data.named.qualified_name, field_name),
                                "method_not_found", recv_type->kind == CBM_TYPE_POINTER, node);
                        } else if (cbm_type_is_unknown(recv_type)) {
                            char *operand_text = lsp_node_text(ctx, operand);
                            emit_unresolved_call(
                                ctx,
                                cbm_arena_sprintf(ctx->arena, "%s.%s",
                                                  operand_text ? operand_text : "?", field_name),
                                "unknown_receiver_type", node);
                        }
                    }
                }
            }

            // Direct function call: FuncName()
            if (strcmp(fk, "identifier") == 0) {
                char *name = lsp_node_text(ctx, func_node);
                if (name && !is_go_builtin_func(name)) {
                    if (cbm_scope_contains(ctx->current_scope, name)) {
                        const char *alias_target =
                            cbm_scope_lookup_callable(ctx->current_scope, name);
                        if (alias_target) {
                            emit_resolved_alias_call(ctx, alias_target, name, node);
                        } else {
                            emit_unresolved_call(ctx, name, "lexical_value_not_exact_callable",
                                                 node);
                        }
                        goto recurse;
                    }
                    // Package-local function
                    const CBMRegisteredFunc *f =
                        go_lookup_callable(ctx->registry, ctx->package_qn, name);
                    if (f) {
                        emit_resolved_call(ctx, f->qualified_name, "lsp_direct", 0.95f, node);
                    } else {
                        emit_unresolved_call(ctx, name, "function_not_in_registry", node);
                    }
                }
            }
        }
    }

recurse:;
    // Push scope for blocks and statements that introduce variables.
    // For if/for/expression_switch statements, the cursor loop below visits
    // any initializer / for_clause / range_clause child first in source order,
    // which resolves its RHS calls in the pre-declaration scope before binding
    // its LHS into the pushed scope (and without double-visiting the init).
    bool push_scope =
        (strcmp(kind, "block") == 0 || strcmp(kind, "if_statement") == 0 ||
         strcmp(kind, "for_statement") == 0 || strcmp(kind, "expression_switch_statement") == 0 ||
         strcmp(kind, "type_switch_statement") == 0);
    if (push_scope) {
        ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
    }

    // Type switch: switch [init;] [a :=] expr.(type) { case *T: a.Method() }
    // Go tree-sitter structure: type_switch_statement has flat children:
    //   optional initializer statement
    //   expression_list (contains var name "a")
    //   value expression (operand being switched on)
    //   type_case (case clause, may repeat)
    if (strcmp(kind, "type_switch_statement") == 0) {
        TSNode init = ts_node_child_by_field_name(node, "initializer", 11);
        if (!ts_node_is_null(init)) {
            resolve_calls_in_node(ctx, init);
        }
        TSNode val = ts_node_child_by_field_name(node, "value", 5);
        if (!ts_node_is_null(val)) {
            resolve_calls_in_node(ctx, val);
        }
        const char *switch_var = NULL;
        // Pass 1: find switch variable and operand type
        uint32_t nc2 = ts_node_child_count(node);
        bool found_assign = false;
        for (uint32_t i = 0; i < nc2; i++) {
            TSNode child = ts_node_child(node, i);
            if (ts_node_is_null(child))
                continue;
            const char *ck = ts_node_type(child);

            // expression_list before := is the LHS (variable name)
            if (!found_assign && strcmp(ck, "expression_list") == 0) {
                TSNode var_node = ts_node_named_child(child, 0);
                if (!ts_node_is_null(var_node) && strcmp(ts_node_type(var_node), "identifier") == 0)
                    switch_var = lsp_node_text(ctx, var_node);
            }
            // := operator marks the assignment
            if (!ts_node_is_named(child)) {
                char *tok = lsp_node_text(ctx, child);
                if (tok && strcmp(tok, ":=") == 0)
                    found_assign = true;
            }
            // identifier after := is the operand being type-switched
            if (found_assign && strcmp(ck, "identifier") == 0) {
                (void)go_eval_expr_type(ctx, child);
            }
        }

        // Pass 2: process each type_case with narrowed scope
        for (uint32_t i = 0; i < nc2; i++) {
            TSNode child = ts_node_child(node, i);
            if (ts_node_is_null(child) || !ts_node_is_named(child))
                continue;
            if (strcmp(ts_node_type(child), "type_case") != 0)
                continue;

            CBMScope *saved = ctx->current_scope;
            ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);

            // Find case type and bind switch variable
            uint32_t cc_count = ts_node_child_count(child);
            for (uint32_t j = 0; j < cc_count; j++) {
                TSNode cc_child = ts_node_child(child, j);
                if (ts_node_is_null(cc_child) || !ts_node_is_named(cc_child))
                    continue;
                const char *cc_kind = ts_node_type(cc_child);
                if (strcmp(cc_kind, "type_identifier") == 0 ||
                    strcmp(cc_kind, "qualified_type") == 0 ||
                    strcmp(cc_kind, "pointer_type") == 0 || strcmp(cc_kind, "slice_type") == 0) {
                    if (switch_var) {
                        cbm_scope_bind(ctx->current_scope, switch_var,
                                       go_parse_type_node(ctx, cc_child));
                    }
                    break;
                }
            }

            // Recurse into case body statements
            for (uint32_t j = 0; j < cc_count; j++) {
                TSNode cc_child = ts_node_child(child, j);
                if (ts_node_is_null(cc_child) || !ts_node_is_named(cc_child))
                    continue;
                const char *cc_kind = ts_node_type(cc_child);
                // Skip type nodes, process everything else (expression_statement, etc.)
                if (strcmp(cc_kind, "type_identifier") == 0 ||
                    strcmp(cc_kind, "qualified_type") == 0 ||
                    strcmp(cc_kind, "pointer_type") == 0 || strcmp(cc_kind, "slice_type") == 0)
                    continue;
                resolve_calls_in_node(ctx, cc_child);
            }

            ctx->current_scope = saved;
        }

        if (push_scope)
            ctx->current_scope = cbm_scope_pop(ctx->current_scope);
        return;
    }

    // Select statement: each communication_case gets its own scope
    // case msg := <-ch:  →  receive_statement has left (vars) + unary_expression (<-ch)
    if (strcmp(kind, "select_statement") == 0) {
        uint32_t nc3 = ts_node_child_count(node);
        for (uint32_t i = 0; i < nc3; i++) {
            TSNode child = ts_node_child(node, i);
            if (ts_node_is_null(child) || !ts_node_is_named(child))
                continue;
            const char *ck3 = ts_node_type(child);

            if (strcmp(ck3, "communication_case") == 0 || strcmp(ck3, "default_case") == 0) {
                CBMScope *saved = ctx->current_scope;
                ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);

                // Process children: receive_statement binds vars, then recurse body
                uint32_t cc_count = ts_node_child_count(child);
                for (uint32_t j = 0; j < cc_count; j++) {
                    TSNode cc_child = ts_node_child(child, j);
                    if (ts_node_is_null(cc_child) || !ts_node_is_named(cc_child))
                        continue;
                    const char *cc_kind = ts_node_type(cc_child);

                    if (strcmp(cc_kind, "receive_statement") == 0) {
                        go_note_field_sets_at(ctx, cc_child, cc_kind, false);
                        // receive_statement: left := <-right
                        // tree-sitter Go: right field is the channel expression (after <-)
                        // The receive value type is the channel's element type
                        TSNode left = ts_node_child_by_field_name(cc_child, "left", 4);
                        TSNode right = ts_node_child_by_field_name(cc_child, "right", 5);
                        if (!ts_node_is_null(right)) {
                            const CBMType *right_type = go_eval_expr_type(ctx, right);
                            // right_type might be a channel (if right is the channel)
                            // or already the elem type (if right is a <-ch unary expr)
                            const CBMType *recv_type = right_type;
                            if (right_type && right_type->kind == CBM_TYPE_CHANNEL) {
                                recv_type = right_type->data.channel.elem;
                            }
                            if (!ts_node_is_null(left)) {
                                if (strcmp(ts_node_type(left), "expression_list") == 0) {
                                    uint32_t lhs_count = ts_node_named_child_count(left);
                                    for (uint32_t k = 0; k < lhs_count; k++) {
                                        TSNode var_node = ts_node_named_child(left, k);
                                        if (strcmp(ts_node_type(var_node), "identifier") != 0)
                                            continue;
                                        char *var_name = lsp_node_text(ctx, var_node);
                                        if (!var_name || strcmp(var_name, "_") == 0)
                                            continue;
                                        if (k == 0) {
                                            cbm_scope_bind(ctx->current_scope, var_name, recv_type);
                                        } else {
                                            // second var is the ok bool
                                            cbm_scope_bind(ctx->current_scope, var_name,
                                                           cbm_type_builtin(ctx->arena, "bool"));
                                        }
                                    }
                                } else if (strcmp(ts_node_type(left), "identifier") == 0) {
                                    char *var_name = lsp_node_text(ctx, left);
                                    if (var_name && strcmp(var_name, "_") != 0) {
                                        cbm_scope_bind(ctx->current_scope, var_name, recv_type);
                                    }
                                }
                            }
                        }
                    } else {
                        // Body statements
                        resolve_calls_in_node(ctx, cc_child);
                    }
                }

                ctx->current_scope = saved;
            }
        }
        if (push_scope)
            ctx->current_scope = cbm_scope_pop(ctx->current_scope);
        return;
    }

    // Recurse into children via a cursor (O(n)); ts_node_child(node,i) is O(i)
    // → O(n²) on a wide node.
    // The cursor is this depth's pooled one (cbm_cursor_acquire): the recursion
    // below runs one level deeper and never touches it.
    {
        cbm_cursor_lease_t lease;
        TSTreeCursor *cursor = cbm_cursor_acquire(&lease, ctx->walk_depth, node);
        if (ts_tree_cursor_goto_first_child(cursor)) {
            do {
                resolve_calls_in_node(ctx, ts_tree_cursor_current_node(cursor));
            } while (ts_tree_cursor_goto_next_sibling(cursor));
        }
        cbm_cursor_release(&lease);
    }

    // Bind variables AFTER recursing into children so RHS expressions
    // (e.g. `meta, err := meta.Accessor(obj)`) resolve against the
    // pre-declaration scope before the new local shadows the import.
    if (go_is_binding_statement(kind)) {
        go_process_statement(ctx, node);
    }

    if (push_scope) {
        ctx->current_scope = cbm_scope_pop(ctx->current_scope);
    }
}

// --- Process a single function body ---

static void process_function(GoLSPContext *ctx, TSNode func_node) {
    // Set enclosing function QN
    TSNode name_node = ts_node_child_by_field_name(func_node, "name", 4);
    if (ts_node_is_null(name_node))
        return;

    char *func_name = lsp_node_text(ctx, name_node);
    if (!func_name || !func_name[0])
        return;

    // Enclosing-function QN must be EXACTLY the QN the textual call events
    // (extract_unified.c compute_func_qn) and the defs pass produce, or the
    // caller-QN join in cbm_pipeline_find_lsp_resolution breaks and the
    // LSP-resolved call silently falls back to the registry short-name
    // resolver. Since #1909 receiver-qualified Go method QNs, that shared
    // form is package_qn.ReceiverType.method for methods (the ONE-formula
    // contract: cbm_go_receiver_type_name) and package_qn.func for functions.
    // A package may hold any number of init() functions, so each one is
    // package_qn.init#<file>:<N> (#1910, cbm_go_init_qn — the same formula).
    ctx->enclosing_func_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->package_qn, func_name);
    if (strcmp(ts_node_type(func_node), "method_declaration") == 0) {
        TSNode recv = ts_node_child_by_field_name(func_node, "receiver", 8);
        if (!ts_node_is_null(recv)) {
            char *recv_type = cbm_go_receiver_type_name(ctx->arena, recv, ctx->source);
            if (recv_type && recv_type[0]) {
                ctx->enclosing_func_qn = cbm_arena_sprintf(ctx->arena, "%s.%s.%s", ctx->package_qn,
                                                           recv_type, func_name);
            }
        }
    } else if (strcmp(func_name, "init") == 0) {
        ctx->enclosing_func_qn = cbm_go_init_qn(ctx->arena, ctx->enclosing_func_qn, ctx->rel_path,
                                                func_node, ctx->source);
    }

    // Push function scope
    CBMScope *saved_scope = ctx->current_scope;
    ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);

    // The function's type parameters (and its receiver's) shadow the
    // package's types of those names, in its signature and its body (bound in
    // the function scope just pushed).
    bool saved_in_function = ctx->in_function;
    ctx->in_function = true;
    go_shadow_type_params(ctx, ts_node_child_by_field_name(func_node, "type_parameters", 15));
    if (strcmp(ts_node_type(func_node), "method_declaration") == 0) {
        go_shadow_receiver_params(ctx, ts_node_child_by_field_name(func_node, "receiver", 8), false,
                                  0);
    }

    // Bind parameters into scope (including variadic)
    TSNode params = ts_node_child_by_field_name(func_node, "parameters", 10);
    if (!ts_node_is_null(params)) {
        uint32_t nc = ts_node_child_count(params);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode param = ts_node_child(params, i);
            if (ts_node_is_null(param) || !ts_node_is_named(param))
                continue;
            const char *pk = ts_node_type(param);

            bool is_variadic = (strcmp(pk, "variadic_parameter_declaration") == 0);
            if (!is_variadic && strcmp(pk, "parameter_declaration") != 0)
                continue;

            // Get type
            TSNode type_node = ts_node_child_by_field_name(param, "type", 4);
            const CBMType *param_type = go_parse_type_node(ctx, type_node);

            // Variadic: ...T is []T in the function body
            if (is_variadic && param_type) {
                param_type = cbm_type_slice(ctx->arena, param_type);
            }

            // Get name(s) — Go allows multiple names per declaration: a, b int
            uint32_t pnc = ts_node_child_count(param);
            for (uint32_t j = 0; j < pnc; j++) {
                TSNode child = ts_node_child(param, j);
                if (ts_node_is_null(child) || !ts_node_is_named(child))
                    continue;
                if (strcmp(ts_node_type(child), "identifier") == 0) {
                    char *pname = lsp_node_text(ctx, child);
                    if (pname && strcmp(pname, "_") != 0) {
                        cbm_scope_bind(ctx->current_scope, pname, param_type);
                    }
                }
            }
        }
    }

    // Bind named return values into scope
    TSNode result_node = ts_node_child_by_field_name(func_node, "result", 6);
    if (!ts_node_is_null(result_node)) {
        // result can be a parameter_list (named returns) or a simple type
        const char *rk = ts_node_type(result_node);
        if (strcmp(rk, "parameter_list") == 0) {
            uint32_t rnc = ts_node_child_count(result_node);
            for (uint32_t i = 0; i < rnc; i++) {
                TSNode rparam = ts_node_child(result_node, i);
                if (ts_node_is_null(rparam) || !ts_node_is_named(rparam))
                    continue;
                if (strcmp(ts_node_type(rparam), "parameter_declaration") != 0)
                    continue;

                TSNode rtype = ts_node_child_by_field_name(rparam, "type", 4);
                const CBMType *ret_type = go_parse_type_node(ctx, rtype);

                uint32_t rpnc = ts_node_child_count(rparam);
                for (uint32_t j = 0; j < rpnc; j++) {
                    TSNode child = ts_node_child(rparam, j);
                    if (ts_node_is_null(child) || !ts_node_is_named(child))
                        continue;
                    if (strcmp(ts_node_type(child), "identifier") == 0) {
                        char *rname = lsp_node_text(ctx, child);
                        if (rname && strcmp(rname, "_") != 0) {
                            cbm_scope_bind(ctx->current_scope, rname, ret_type);
                        }
                    }
                }
            }
        }
    }

    // Bind receiver for methods
    TSNode recv = ts_node_child_by_field_name(func_node, "receiver", 8);
    if (!ts_node_is_null(recv)) {
        // receiver is a parameter_list with one parameter_declaration
        uint32_t rnc = ts_node_child_count(recv);
        for (uint32_t i = 0; i < rnc; i++) {
            TSNode rp = ts_node_child(recv, i);
            if (ts_node_is_null(rp) || !ts_node_is_named(rp))
                continue;
            if (strcmp(ts_node_type(rp), "parameter_declaration") != 0)
                continue;

            TSNode rtype = ts_node_child_by_field_name(rp, "type", 4);
            const CBMType *recv_type = go_parse_type_node(ctx, rtype);

            // Find receiver name
            uint32_t rpnc = ts_node_child_count(rp);
            for (uint32_t j = 0; j < rpnc; j++) {
                TSNode rc = ts_node_child(rp, j);
                if (!ts_node_is_null(rc) && ts_node_is_named(rc) &&
                    strcmp(ts_node_type(rc), "identifier") == 0) {
                    char *rname = lsp_node_text(ctx, rc);
                    if (rname && strcmp(rname, "_") != 0) {
                        cbm_scope_bind(ctx->current_scope, rname, recv_type);
                    }
                    break;
                }
            }
        }
    }

    // Walk function body
    TSNode body = ts_node_child_by_field_name(func_node, "body", 4);
    if (!ts_node_is_null(body)) {
        resolve_calls_in_node(ctx, body);
    }

    // Restore scope
    ctx->current_scope = saved_scope;
    ctx->in_function = saved_in_function;
}

// --- Process entire file ---

void go_lsp_process_file(GoLSPContext *ctx, TSNode root) {
    if (ts_node_is_null(root))
        return;

    // Collect top-level children once (O(n)); ts_node_child(root,i) is O(i) → O(n²).
    uint32_t kn = 0;
    TSNode *kids = cbm_lsp_collect_children(ctx->arena, root, &kn);

    // Pass 1: Bind package-level var/const declarations into root scope.
    // Must happen before processing functions so all globals are visible.
    for (uint32_t i = 0; i < kn; i++) {
        TSNode child = kids[i];
        const char *kind = ts_node_type(child);

        if (strcmp(kind, "var_declaration") == 0 || strcmp(kind, "const_declaration") == 0) {
            uint32_t vnc = ts_node_child_count(child);
            for (uint32_t j = 0; j < vnc; j++) {
                TSNode spec = ts_node_child(child, j);
                if (ts_node_is_null(spec) || !ts_node_is_named(spec))
                    continue;
                go_process_statement(ctx, spec);
            }
        }
    }

    for (uint32_t i = 0; i < kn; i++) {
        if (strcmp(ts_node_type(kids[i]), "import_declaration") == 0) {
            go_note_file_imports(ctx, kids[i]);
        }
    }
    for (uint32_t i = 0; i < kn; i++) {
        if (strcmp(ts_node_type(kids[i]), "var_declaration") == 0) {
            go_note_package_sets(ctx, kids[i]);
        }
    }

    // Pass 2: Process function/method bodies
    for (uint32_t i = 0; i < kn; i++) {
        TSNode child = kids[i];
        const char *kind = ts_node_type(child);

        if (strcmp(kind, "function_declaration") == 0 || strcmp(kind, "method_declaration") == 0) {
            process_function(ctx, child);
        }
    }
}

// --- Helper: parse Go return type text into CBMType ---

/* scope_ix: the defining def's resolved type identities (CBMLSPDef.type_scope,
 * indexed), NULL when it has none. A named type the scope knows is that
 * identity; any other named type keeps the module qualification. */
static const CBMType *go_parse_type_text_scoped(CBMArena *a, const char *text,
                                                const char *module_qn,
                                                const cbm_type_scope_index_t *scope_ix) {
    if (!text || !text[0])
        return cbm_type_unknown();

    // Pointer: *Foo
    if (text[0] == '*') {
        return cbm_type_pointer(a, go_parse_type_text_scoped(a, text + 1, module_qn, scope_ix));
    }

    // Slice: []Foo
    if (text[0] == '[' && text[1] == ']') {
        return cbm_type_slice(a, go_parse_type_text_scoped(a, text + 2, module_qn, scope_ix));
    }

    // Builtin types
    static const char *builtins[] = {"int",     "int8",    "int16",  "int32",   "int64",
                                     "uint",    "uint8",   "uint16", "uint32",  "uint64",
                                     "float32", "float64", "string", "bool",    "byte",
                                     "rune",    "error",   "any",    "uintptr", NULL};
    for (const char **b = builtins; *b; b++) {
        if (strcmp(text, *b) == 0)
            return cbm_type_builtin(a, text);
    }

    // Named type the defining file's scope resolved (`pkg.T` through its import).
    const char *scoped = cbm_type_scope_find(scope_ix, text, strlen(text));
    if (scoped) {
        return cbm_type_named(a, scoped);
    }

    // Named type: assume local to module
    return cbm_type_named(a, cbm_arena_sprintf(a, "%s.%s", module_qn, text));
}

const CBMType *cbm_parse_return_type_text(CBMArena *a, const char *text, const char *module_qn) {
    return go_parse_type_text_scoped(a, text, module_qn, NULL);
}

typedef struct {
    const char *module_qn;
    const cbm_type_scope_index_t *scope_ix; /* the def's resolved type identities, or NULL */
} CBMGoLSPSignatureParserContext;

static const CBMType *cbm_go_lsp_parse_signature_param_text(CBMArena *arena, const char *text,
                                                            void *parser_ctx) {
    const CBMGoLSPSignatureParserContext *ctx = (const CBMGoLSPSignatureParserContext *)parser_ctx;
    const char *module_qn = ctx && ctx->module_qn ? ctx->module_qn : "";
    return go_parse_type_text_scoped(arena, text, module_qn, ctx ? ctx->scope_ix : NULL);
}

// --- Shared Go stdlib registry ---

/* The Go stdlib (2,328 functions, 321 types) registered ONCE per process into
 * a finalized, sealed registry that every per-file registry chains to as its
 * fallback -- the overlay contract of type_registry.h: lookups and the chain
 * iterators reach it, refinements copy into the head, nothing writes it.
 * Registered into each file's registry instead, it was 13.4 k re-registrations
 * on the Go corpus, 2.5 GB of copies, and every lookup of the unfinalized
 * per-file registry scanned the stdlib linearly (waste sanitizer, 2026-09-17).
 * Threads racing the first build each build a copy and the first to publish
 * wins; the others free theirs -- no thread waits. NULL on allocation
 * failure: the caller registers the stdlib into its own registry as before. */
typedef struct {
    CBMArena arena;
    CBMTypeRegistry reg;
} go_stdlib_holder_t;

static _Atomic(go_stdlib_holder_t *) g_go_stdlib_shared;

static const CBMTypeRegistry *go_stdlib_shared(void) {
    go_stdlib_holder_t *ready = atomic_load_explicit(&g_go_stdlib_shared, memory_order_acquire);
    if (ready)
        return &ready->reg;
    go_stdlib_holder_t *built = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*built));
    if (!built)
        return NULL;
    cbm_arena_init(&built->arena);
    if (built->arena.nblocks == 0) {
        cbm_free(CBM_MEM_CLASS_OTHER, built);
        return NULL;
    }
    cbm_registry_init(&built->reg, &built->arena);
    cbm_go_stdlib_register(&built->reg, &built->arena);
    cbm_registry_finalize(&built->reg);
    built->reg.read_only = true;
    go_stdlib_holder_t *expected = NULL;
    if (atomic_compare_exchange_strong_explicit(&g_go_stdlib_shared, &expected, built,
                                                memory_order_acq_rel, memory_order_acquire)) {
        return &built->reg;
    }
    cbm_arena_destroy(&built->arena);
    cbm_free(CBM_MEM_CLASS_OTHER, built);
    return &expected->reg;
}

/* A per-file registry sees the stdlib: chained to the shared copy, or
 * registered into it when the shared copy cannot be built. */
static void go_registry_with_stdlib(CBMTypeRegistry *reg, CBMArena *arena) {
    const CBMTypeRegistry *shared = go_stdlib_shared();
    if (shared) {
        reg->fallback = shared;
    } else {
        cbm_go_stdlib_register(reg, arena);
    }
}

/* The first row of each type QN in a filling registry, as a scan from the top
 * finds it. Registering and refining a file's types asked a scan of every type
 * per definition, and a generated file holds thousands. A row the memo cannot
 * take (no memory) sends every later question back to the scan. */
enum { GO_MEMO_ARENA_BLOCK = 4096 };

typedef struct {
    CBMIdxMemo first;
    CBMArena *arena;
    bool failed;
} GoTypeRows;

static void go_type_rows_note(GoTypeRows *rows, const CBMTypeRegistry *reg, int row) {
    const char *qn = reg->types[row].qualified_name;
    if (rows->failed || !qn)
        return;
    CBM_LSP_WORK(1);
    cbm_idxmemo_put_if_absent(&rows->first, rows->arena, qn, row);
    if (cbm_idxmemo_get(&rows->first, qn) < 0)
        rows->failed = true;
}

static void go_type_rows_add(CBMTypeRegistry *reg, GoTypeRows *rows, CBMRegisteredType type) {
    int before = reg->type_count;
    cbm_registry_add_type(reg, type);
    if (reg->type_count > before)
        go_type_rows_note(rows, reg, reg->type_count - 1);
}

static int go_type_rows_first(const GoTypeRows *rows, const CBMTypeRegistry *reg, const char *qn) {
    CBM_LSP_WORK(1);
    if (!rows->failed)
        return cbm_idxmemo_get(&rows->first, qn);
    for (int ti = 0; ti < reg->type_count; ti++) {
        CBM_LSP_WORK(1);
        if (reg->types[ti].qualified_name && strcmp(reg->types[ti].qualified_name, qn) == 0)
            return ti;
    }
    return -1;
}

// --- Entry point: build registry from file defs + run LSP ---

void cbm_run_go_lsp(CBMArena *arena, CBMFileResult *result, const char *source, int source_len,
                    TSNode root, const char *rel_path) {

    CBMTypeRegistry reg;
    cbm_registry_init(&reg, arena);

    // Go stdlib types/functions: the shared sealed registry, chained
    go_registry_with_stdlib(&reg, arena);

    /* Rows of the file's own registry by QN, from whatever it holds already (the
     * stdlib, when it could not be shared) to the types registered below. */
    CBMArena memo_arena;
    cbm_arena_init_lazy(&memo_arena, GO_MEMO_ARENA_BLOCK);
    GoTypeRows own_types = {.arena = &memo_arena};
    for (int ti = 0; ti < reg.type_count; ti++)
        go_type_rows_note(&own_types, &reg, ti);

    const char *module_qn = result->module_qn;

    // Phase 1: Register all types and functions from the file's own definitions
    for (int i = 0; i < result->defs.count; i++) {
        CBMDefinition *d = &result->defs.items[i];
        if (!d->qualified_name || !d->name)
            continue;

        // Register every type-like container (Class/Struct/Type/Interface/Enum/
        // Trait). Struct included so a Go `type T struct {...}` (now labelled
        // "Struct") is registered as a type and its methods/embedding resolve.
        if (cbm_label_is_type_like(d->label)) {
            CBMRegisteredType rt;
            memset(&rt, 0, sizeof(rt));
            rt.qualified_name = d->qualified_name;
            rt.short_name = d->name;
            rt.is_interface = d->label && strcmp(d->label, "Interface") == 0;

            // Populate embedded_types from base_classes (Go struct embedding)
            if (d->base_classes) {
                int bc_count = 0;
                while (d->base_classes[bc_count])
                    bc_count++;
                if (bc_count > 0) {
                    const char **embedded = (const char **)cbm_arena_alloc(
                        arena, (bc_count + 1) * sizeof(const char *));
                    for (int j = 0; j < bc_count; j++) {
                        const char *bc = d->base_classes[j];
                        // Strip pointer prefix for embedded *Type
                        while (bc[0] == '*')
                            bc++;
                        // Qualify the embedded type name
                        embedded[j] = cbm_arena_sprintf(arena, "%s.%s", module_qn, bc);
                    }
                    embedded[bc_count] = NULL;
                    rt.embedded_types = embedded;
                }
            }
            /* An interface's embedded interfaces: this file's by name; another
             * package's stays a name the registry does not have. */
            if (rt.is_interface && d->type_facts) {
                rt.embedded_types =
                    go_local_embedded_qns(arena, d->type_facts->go_embedded, module_qn);
            }

            go_type_rows_add(&reg, &own_types, rt);
        }

        // Register Function/Method nodes
        if (d->label && (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0)) {
            CBMRegisteredFunc rf;
            memset(&rf, 0, sizeof(rf));
            rf.qualified_name = d->qualified_name;
            rf.short_name = d->name;

            // Build FUNC type from return_types
            const CBMType **ret_types = NULL;
            if (d->return_types) {
                int count = 0;
                while (d->return_types[count])
                    count++;
                if (count > 0) {
                    ret_types = (const CBMType **)cbm_arena_alloc(
                        arena, (count + 1) * sizeof(const CBMType *));
                    for (int j = 0; j < count; j++) {
                        ret_types[j] =
                            cbm_parse_return_type_text(arena, d->return_types[j], module_qn);
                    }
                    ret_types[count] = NULL;
                }
            } else if (d->return_type && d->return_type[0]) {
                // Fallback: single return_type string
                ret_types = (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(const CBMType *));
                ret_types[0] = cbm_parse_return_type_text(arena, d->return_type, module_qn);
                ret_types[1] = NULL;
            }

            /* The occurrence-preserving carrier is authoritative whenever it
             * is present, including a non-NULL carrier with an explicit zero
             * count. Its slots deliberately have no names because legacy name
             * extraction is not guaranteed to have the same multiplicity. */
            const CBMType **param_types_arr = NULL;
            const char **param_names_arr = NULL;
            bool has_ordered_params =
                d->signature_param_types != NULL || d->signature_param_count > 0;
            CBMGoLSPSignatureParserContext param_parser_ctx = {module_qn};
            if (has_ordered_params) {
                param_types_arr = cbm_type_materialize_signature_params(
                    arena, d->signature_param_types, d->signature_param_count,
                    cbm_go_lsp_parse_signature_param_text, &param_parser_ctx);
            } else if (d->param_types) {
                param_names_arr = d->param_names;
                int count = 0;
                while (d->param_types[count])
                    count++;
                if (count > 0) {
                    param_types_arr = (const CBMType **)cbm_arena_alloc(
                        arena, (count + 1) * sizeof(const CBMType *));
                    for (int j = 0; j < count; j++) {
                        param_types_arr[j] =
                            cbm_parse_return_type_text(arena, d->param_types[j], module_qn);
                    }
                    param_types_arr[count] = NULL;
                }
            } else {
                param_names_arr = d->param_names;
            }

            rf.signature = cbm_type_func(arena, param_names_arr, param_types_arr, ret_types);

            // Prefer the extractor's semantic receiver QN. Raw receiver text is
            // retained only as a compatibility fallback for hand-built defs;
            // reparsing it alone loses valid unnamed receivers such as `(Right)`.
            if (strcmp(d->label, "Method") == 0) {
                if (d->parent_class && d->parent_class[0]) {
                    rf.receiver_type = d->parent_class;
                } else if (d->receiver && d->receiver[0]) {
                    // Legacy named receiver formats: "(name *Type)" / "(name Type)".
                    const char *r = d->receiver;
                    while (*r == '(' || *r == ' ')
                        r++;
                    while (*r && *r != ' ' && *r != '*')
                        r++;
                    while (*r == ' ' || *r == '*')
                        r++;
                    const char *end = r;
                    while (*end && *end != ')' && *end != ' ')
                        end++;
                    if (end > r) {
                        char *type_name = cbm_arena_strndup(arena, r, (size_t)(end - r));
                        rf.receiver_type = cbm_arena_sprintf(arena, "%s.%s", module_qn, type_name);
                    }
                }

                /* reg's own types are all in own_types; the stdlib is behind. */
                if (rf.receiver_type &&
                    go_type_rows_first(&own_types, &reg, rf.receiver_type) < 0 &&
                    !cbm_registry_lookup_type(reg.fallback, rf.receiver_type)) {
                    const char *dot = strrchr(rf.receiver_type, '.');
                    CBMRegisteredType auto_type;
                    memset(&auto_type, 0, sizeof(auto_type));
                    auto_type.qualified_name = rf.receiver_type;
                    auto_type.short_name = dot ? dot + 1 : rf.receiver_type;
                    go_type_rows_add(&reg, &own_types, auto_type);
                }
            }

            cbm_registry_add_func(&reg, rf);
        }
    }

    // Phase 1b: Scan AST for struct definitions to populate embedded_types
    {
        // Collect top-level children once (O(n)); ts_node_child(root,i) is O(i) → O(n²).
        uint32_t rkn = 0;
        TSNode *rkids = cbm_lsp_collect_children(arena, root, &rkn);
        for (uint32_t i = 0; i < rkn; i++) {
            TSNode top = rkids[i];
            const char *tk = ts_node_type(top);
            // type_declaration contains type_spec children
            if (strcmp(tk, "type_declaration") != 0)
                continue;
            uint32_t td_nc = ts_node_child_count(top);
            for (uint32_t j = 0; j < td_nc; j++) {
                TSNode spec = ts_node_child(top, j);
                if (ts_node_is_null(spec) || !ts_node_is_named(spec))
                    continue;
                const char *spec_kind = ts_node_type(spec);

                // type_alias: type Foo = Bar
                if (strcmp(spec_kind, "type_alias") == 0) {
                    TSNode alias_name = ts_node_child_by_field_name(spec, "name", 4);
                    TSNode alias_type = ts_node_child_by_field_name(spec, "type", 4);
                    if (!ts_node_is_null(alias_name) && !ts_node_is_null(alias_type)) {
                        char *aname = cbm_node_text(arena, alias_name, source);
                        char *atarget = cbm_node_text(arena, alias_type, source);
                        if (aname && aname[0] && atarget && atarget[0]) {
                            const char *alias_type_qn =
                                cbm_arena_sprintf(arena, "%s.%s", module_qn, aname);
                            const char *alias_target_qn =
                                cbm_arena_sprintf(arena, "%s.%s", module_qn, atarget);
                            int alias_at = go_type_rows_first(&own_types, &reg, alias_type_qn);
                            if (alias_at >= 0) {
                                reg.types[alias_at].alias_of = alias_target_qn;
                            } else {
                                CBMRegisteredType alias_rt;
                                memset(&alias_rt, 0, sizeof(alias_rt));
                                alias_rt.qualified_name = alias_type_qn;
                                alias_rt.short_name = aname;
                                alias_rt.alias_of = alias_target_qn;
                                go_type_rows_add(&reg, &own_types, alias_rt);
                            }
                        }
                    }
                    continue;
                }

                if (strcmp(spec_kind, "type_spec") != 0)
                    continue;

                TSNode name_node = ts_node_child_by_field_name(spec, "name", 4);
                TSNode type_node = ts_node_child_by_field_name(spec, "type", 4);
                if (ts_node_is_null(name_node) || ts_node_is_null(type_node))
                    continue;

                char *type_name = cbm_node_text(arena, name_node, source);
                if (!type_name || !type_name[0])
                    continue;
                const char *type_qn = cbm_arena_sprintf(arena, "%s.%s", module_qn, type_name);

                // Interface type: extract method names for satisfaction checking
                if (strcmp(ts_node_type(type_node), "interface_type") == 0) {
                    const char *iface_methods[64];
                    int iface_method_count = 0;
                    uint32_t inl_nc = ts_node_named_child_count(type_node);
                    for (uint32_t k = 0; k < inl_nc && iface_method_count < 63; k++) {
                        TSNode child = ts_node_named_child(type_node, k);
                        if (ts_node_is_null(child))
                            continue;
                        const char *ck = ts_node_type(child);
                        // method_spec: MethodName(params) returns
                        if (strcmp(ck, "method_spec") == 0 || strcmp(ck, "method_elem") == 0) {
                            TSNode mname = ts_node_child_by_field_name(child, "name", 4);
                            if (!ts_node_is_null(mname)) {
                                char *mn = cbm_node_text(arena, mname, source);
                                if (mn && mn[0]) {
                                    iface_methods[iface_method_count++] = mn;
                                }
                            }
                        }
                    }
                    int iface_at =
                        iface_method_count > 0 ? go_type_rows_first(&own_types, &reg, type_qn) : -1;
                    if (iface_at >= 0) {
                        const char **names = (const char **)cbm_arena_alloc(
                            arena, (iface_method_count + 1) * sizeof(const char *));
                        for (int mi = 0; mi < iface_method_count; mi++) {
                            names[mi] = iface_methods[mi];
                        }
                        names[iface_method_count] = NULL;
                        reg.types[iface_at].method_names = names;
                    }
                    continue;
                }

                if (strcmp(ts_node_type(type_node), "struct_type") != 0)
                    continue;

                // Find field_declaration_list inside struct_type
                TSNode field_list = ts_node_child_by_field_name(type_node, "body", 4);
                if (ts_node_is_null(field_list)) {
                    // Some grammars use first named child
                    if (ts_node_named_child_count(type_node) > 0)
                        field_list = ts_node_named_child(type_node, 0);
                }
                if (ts_node_is_null(field_list))
                    continue;

                // Scan field_declarations for embeds and named fields: all of
                // them (no count decides what the registry holds). An embedded
                // type is also a field named by its unqualified type name.
                uint32_t fl_cap = ts_node_child_count(field_list) * 2 + 1;
                const char **embeds =
                    (const char **)cbm_arena_alloc(arena, fl_cap * sizeof(const char *));
                int embed_count = 0;
                const char **fld_names =
                    (const char **)cbm_arena_alloc(arena, fl_cap * sizeof(const char *));
                const CBMType **fld_types =
                    (const CBMType **)cbm_arena_alloc(arena, fl_cap * sizeof(const CBMType *));
                int fld_count = 0;
                if (!embeds || !fld_names || !fld_types)
                    continue;

                // Create a temporary LSP context for parsing field types
                GoLSPContext tmp_ctx;
                memset(&tmp_ctx, 0, sizeof(tmp_ctx));
                tmp_ctx.arena = arena;
                tmp_ctx.source = source;
                tmp_ctx.source_len = (int)strlen(source);
                tmp_ctx.registry = &reg;
                tmp_ctx.package_qn = module_qn;

                uint32_t fl_nc = ts_node_child_count(field_list);
                for (uint32_t k = 0; k < fl_nc; k++) {
                    TSNode field = ts_node_child(field_list, k);
                    if (ts_node_is_null(field) || !ts_node_is_named(field))
                        continue;
                    if (strcmp(ts_node_type(field), "field_declaration") != 0)
                        continue;

                    TSNode fname = ts_node_child_by_field_name(field, "name", 4);
                    TSNode ftype = ts_node_child_by_field_name(field, "type", 4);

                    if (ts_node_is_null(fname) && !ts_node_is_null(ftype)) {
                        // Embedded field: has type but no name
                        char *embed_text = cbm_node_text(arena, ftype, source);
                        if (embed_text && embed_text[0]) {
                            const char *et = embed_text;
                            while (*et == '*')
                                et++;
                            const char *eqn = cbm_arena_sprintf(arena, "%s.%s", module_qn, et);
                            embeds[embed_count++] = eqn;
                            size_t elen = 0;
                            const char *enext = embed_text;
                            const char *es = go_embedded_spelling(&enext, &elen);
                            const char *ename = es ? go_embedded_field_name(arena, es, elen) : NULL;
                            if (ename && eqn) {
                                fld_names[fld_count] = ename;
                                fld_types[fld_count] = cbm_type_named(arena, eqn);
                                fld_count++;
                            }
                        }
                    } else if (!ts_node_is_null(fname) && !ts_node_is_null(ftype)) {
                        // Named field: name + type
                        char *fn = cbm_node_text(arena, fname, source);
                        if (fn && fn[0] && strcmp(fn, "_") != 0) {
                            fld_names[fld_count] = fn;
                            fld_types[fld_count] = go_parse_type_node(&tmp_ctx, ftype);
                            fld_count++;
                        }
                    }
                }

                // Find the registered type and update it
                int ti = go_type_rows_first(&own_types, &reg, type_qn);
                if (ti >= 0) {
                    if (embed_count > 0) {
                        const char **arr = (const char **)cbm_arena_alloc(
                            arena, (embed_count + 1) * sizeof(const char *));
                        for (int ei = 0; ei < embed_count; ei++)
                            arr[ei] = embeds[ei];
                        arr[embed_count] = NULL;
                        reg.types[ti].embedded_types = arr;
                        /* read as the project's registry, which has them last */
                        reg.types[ti].fields_unordered = true;
                    }
                    if (fld_count > 0) {
                        const char **names = (const char **)cbm_arena_alloc(
                            arena, (fld_count + 1) * sizeof(const char *));
                        const CBMType **types = (const CBMType **)cbm_arena_alloc(
                            arena, (fld_count + 1) * sizeof(const CBMType *));
                        for (int fi = 0; fi < fld_count; fi++) {
                            names[fi] = fld_names[fi];
                            types[fi] = fld_types[fi];
                        }
                        names[fld_count] = NULL;
                        types[fld_count] = NULL;
                        reg.types[ti].field_names = names;
                        reg.types[ti].field_types = types;
                    }
                }
            }
        }
    }
    cbm_arena_destroy(&memo_arena);

    // Phase 1c: Extract type parameters from generic function declarations
    extract_type_params_from_ast(arena, &reg, root, source, module_qn);

    // Phase 2: Build LSP context and run
    GoLSPContext lsp_ctx;
    go_lsp_init(&lsp_ctx, arena, source, source_len, &reg, module_qn, &result->resolved_calls);
    lsp_ctx.rel_path = rel_path;

    // Add imports
    for (int i = 0; i < result->imports.count; i++) {
        CBMImport *imp = &result->imports.items[i];
        if (imp->local_name && imp->module_path) {
            go_lsp_add_import(&lsp_ctx, imp->local_name, imp->module_path);
        }
    }

    // Process the file
    go_lsp_process_file(&lsp_ctx, root);
}

// --- Cross-file LSP: parse source, build registry from defs, run LSP ---

// Helper: split "|"-separated string into array of CBMType*. scope_ix: the
// defining def's resolved type identities (go_parse_type_text_scoped).
static const CBMType **split_pipe_types(CBMArena *a, const char *text, const char *module_qn,
                                        const cbm_type_scope_index_t *scope_ix) {
    if (!text || !text[0])
        return NULL;

    // Count separators
    int count = 1;
    for (const char *p = text; *p; p++) {
        if (*p == '|')
            count++;
    }

    const CBMType **arr =
        (const CBMType **)cbm_arena_alloc(a, (count + 1) * sizeof(const CBMType *));
    if (!arr)
        return NULL;

    // Split and parse each type
    char *buf = cbm_arena_strdup(a, text);
    int idx = 0;
    char *start = buf;
    for (char *p = buf;; p++) {
        if (*p == '|' || *p == '\0') {
            char save = *p;
            *p = '\0';
            if (start[0]) {
                arr[idx++] = go_parse_type_text_scoped(a, start, module_qn, scope_ix);
            }
            if (save == '\0')
                break;
            start = p + 1;
        }
    }
    arr[idx] = NULL;
    return idx > 0 ? arr : NULL;
}

/* The mark of a QN in the value table below (go_value_qn_counts) whose
 * definitions give different answers; any other value is the QN's first
 * definition. */
static char g_go_qn_shared_mark;

static bool go_type_qn_shared(const CBMHashTable *shared, const char *qn) {
    return shared && qn && cbm_ht_get(shared, qn) == &g_go_qn_shared_mark;
}

static bool go_same_text(const char *a, const char *b) {
    return (!a || !a[0]) ? (!b || !b[0]) : (b && strcmp(a, b) == 0);
}

/* The QN a package-level value registers under: <package>.<name>, or NULL
 * for a def that is no typed value. */
static const char *go_value_qn(CBMArena *a, const CBMLSPDef *d, const char *def_mod) {
    if (!d->label || strcmp(d->label, "Variable") != 0 || !d->short_name || !d->return_types ||
        !d->return_types[0] || strchr(d->return_types, '|') || !def_mod || !def_mod[0]) {
        return NULL;
    }
    return cbm_arena_sprintf(a, "%s.%s", def_mod, d->short_name);
}

/* Every Go def QN and every value QN, marked shared when two defs that give
 * different answers have it. A directory holds both `package foo` and
 * `package foo_test`, and their package-level names live under one directory
 * QN: a value whose QN another definition also has (a value of another type
 * or identity, a function, a type of the other package) is registered for
 * neither, so no answer depends on file order. Two values of one QN that
 * spell the same type with the same identities (build variants of one
 * declaration) give one answer and stay. NULL on allocation failure (then no
 * value is registered). */
static CBMHashTable *go_value_qn_counts(CBMArena *a, const CBMLSPDef *defs, int def_count,
                                        const char *fallback_mod) {
    CBMHashTable *seen = cbm_ht_create((uint32_t)(def_count / 4 + 64));
    for (int i = 0; seen && i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        if (!d->qualified_name || d->lang != CBM_LANG_GO) {
            continue;
        }
        const char *def_mod = d->def_module_qn ? d->def_module_qn : fallback_mod;
        const char *value_qn = go_value_qn(a, d, def_mod);
        const char *keys[2] = {d->qualified_name,
                               value_qn && strcmp(value_qn, d->qualified_name) != 0 ? value_qn
                                                                                    : NULL};
        for (int k = 0; k < 2; k++) {
            if (!keys[k]) {
                continue;
            }
            void *prev = cbm_ht_get(seen, keys[k]);
            if (!prev) {
                cbm_ht_set(seen, keys[k], (void *)d); /* the first definition */
                continue;
            }
            const CBMLSPDef *first = (const CBMLSPDef *)prev;
            bool same_value =
                prev != &g_go_qn_shared_mark && value_qn &&
                go_value_qn(a, first, first->def_module_qn ? first->def_module_qn : fallback_mod) &&
                go_same_text(first->return_types, d->return_types) &&
                go_same_text(first->type_scope, d->type_scope);
            if (!same_value) {
                cbm_ht_set(seen, keys[k], &g_go_qn_shared_mark);
            }
        }
    }
    return seen;
}

/* ── Language hook: promotion of embedded-struct members ─────────────
 *
 * Go promotes the methods and fields of an embedded type to the struct that
 * embeds it. A member lookup on the struct falls through to its embedded
 * types (go_lookup_promoted), which needs their QNs; a struct from another
 * file brings them as their source spelling ("logging.LogHolder", "*Base").
 * The QN of a spelling is its identity in the declaring file's scope
 * (type_scope.h), or for a bare name the declaring package's own type; a
 * spelling neither gives is dropped. This is the one Go-specific step on top
 * of the shared layer. */
/* One embedded spelling of a '|'-joined list, without its `*` and its type
 * arguments (a generic instance names its type): sets *len, returns its
 * start, or NULL at the end of the list. *next moves past it. */
static const char *go_embedded_spelling(const char **next, size_t *len) {
    const char *p = *next;
    if (!p || !*p) {
        return NULL;
    }
    const char *bar = strchr(p, '|');
    size_t n = bar ? (size_t)(bar - p) : strlen(p);
    *next = bar ? bar + 1 : p + n;
    while (n > 0 && *p == '*') {
        p++;
        n--;
    }
    const char *bracket = memchr(p, '[', n);
    *len = bracket ? (size_t)(bracket - p) : n;
    return p;
}

/* The QN of one embedded spelling: its identity in the declaring file's
 * scope, or for a bare name the declaring package's own type; NULL when
 * neither gives one. */
static const char *go_embedded_qn(CBMArena *a, const char *s, size_t len, const char *def_mod,
                                  const cbm_type_scope_index_t *scope_ix) {
    const char *qn = len ? cbm_type_scope_find(scope_ix, s, len) : NULL;
    if (!qn && len && !memchr(s, '.', len) && def_mod && def_mod[0]) {
        qn = cbm_arena_sprintf(a, "%s.%.*s", def_mod, (int)len, s);
    }
    return qn;
}

/* The field name an embedded spelling declares: Go's unqualified type name
 * (`pkg.T` -> `T`). NULL when it has none. */
static const char *go_embedded_field_name(CBMArena *a, const char *s, size_t len) {
    const char *name = s;
    for (size_t i = 0; i < len; i++) {
        if (s[i] == '.') {
            name = s + i + 1;
        }
    }
    size_t n = len - (size_t)(name - s);
    return n ? cbm_arena_strndup(a, name, n) : NULL;
}

static const char **go_embedded_qns(CBMArena *a, const char *embedded, const char *def_mod,
                                    const cbm_type_scope_index_t *scope_ix) {
    if (!embedded || !embedded[0]) {
        return NULL;
    }
    int count = 1;
    for (const char *p = embedded; *p; p++) {
        count += *p == '|';
    }
    const char **out = (const char **)cbm_arena_alloc(a, (size_t)(count + 1) * sizeof(*out));
    if (!out) {
        return NULL;
    }
    int n = 0;
    size_t len = 0;
    for (const char *next = embedded, *s; (s = go_embedded_spelling(&next, &len)) != NULL;) {
        const char *qn = go_embedded_qn(a, s, len, def_mod, scope_ix);
        if (qn) {
            out[n++] = qn;
        }
    }
    out[n] = NULL;
    return n > 0 ? out : NULL;
}

/* The one-file spelling of the same list: every entry under the file's package,
 * so that no embedded type is lost (`pkg.T` names no type of the package). */
static const char **go_local_embedded_qns(CBMArena *a, const char *embedded,
                                          const char *module_qn) {
    const int count = go_pipe_pieces(embedded);
    const char **out =
        count ? (const char **)cbm_arena_alloc(a, (size_t)(count + 1) * sizeof(*out)) : NULL;
    if (!out) {
        return NULL;
    }
    int n = 0;
    size_t len = 0;
    for (const char *next = embedded, *s; (s = go_embedded_spelling(&next, &len)) != NULL;) {
        out[n++] = cbm_arena_sprintf(a, "%s.%.*s", module_qn, (int)len, s);
    }
    out[n] = NULL;
    return out;
}

/* Append fields to rt (a name rt already declares keeps its entry). One hash
 * set of the names, so the cost is linear in the fields. */
static void go_append_fields(CBMArena *a, CBMRegisteredType *rt, const char *const *names,
                             const CBMType *const *types, int n) {
    if (n <= 0) {
        return;
    }
    int had = 0;
    while (rt->field_names && rt->field_names[had]) {
        had++;
    }
    const char **out_names =
        (const char **)cbm_arena_alloc(a, (size_t)(had + n + 1) * sizeof(char *));
    const CBMType **out_types =
        (const CBMType **)cbm_arena_alloc(a, (size_t)(had + n + 1) * sizeof(CBMType *));
    CBMHashTable *present = cbm_ht_create((uint32_t)(had + n + 8));
    if (!out_names || !out_types || !present) {
        cbm_ht_free(present);
        return;
    }
    int count = 0;
    for (int i = 0; i < had; i++) {
        out_names[count] = rt->field_names[i];
        out_types[count++] = rt->field_types ? rt->field_types[i] : NULL;
        cbm_ht_set(present, rt->field_names[i], (void *)1);
    }
    for (int i = 0; i < n; i++) {
        if (!names[i] || cbm_ht_get(present, names[i])) {
            continue;
        }
        cbm_ht_set(present, names[i], (void *)1);
        out_names[count] = names[i];
        out_types[count++] = types[i] ? types[i] : cbm_type_unknown();
    }
    cbm_ht_free(present);
    out_names[count] = NULL;
    out_types[count] = NULL;
    rt->field_names = out_names;
    rt->field_types = out_types;
    rt->fields_unordered = rt->fields_unordered || count > had;
}

/* Go's selector rule names an embedded field by its unqualified type name, at
 * the embedding type's depth: `s.Config` is the embedded Config even where an
 * embedded type has a field Config one level down, and a method of that name
 * one level down is shadowed by it. Each embedded spelling of `embedded`
 * becomes a field of rt: typed as the embedded type when `typed` and its QN is
 * known, else of unknown type (it shadows, and answers nothing). */
static void go_add_embedded_fields(CBMArena *a, CBMRegisteredType *rt, const char *embedded,
                                   const char *def_mod, const cbm_type_scope_index_t *scope_ix,
                                   bool typed) {
    if (!embedded || !embedded[0] || rt->is_interface) {
        return;
    }
    int count = 1;
    for (const char *p = embedded; *p; p++) {
        count += *p == '|';
    }
    const char **names = (const char **)cbm_arena_alloc(a, (size_t)count * sizeof(char *));
    const CBMType **types = (const CBMType **)cbm_arena_alloc(a, (size_t)count * sizeof(CBMType *));
    if (!names || !types) {
        return;
    }
    int n = 0;
    size_t len = 0;
    for (const char *next = embedded, *s; (s = go_embedded_spelling(&next, &len)) != NULL;) {
        const char *name = go_embedded_field_name(a, s, len);
        if (!name) {
            continue;
        }
        const char *qn = typed ? go_embedded_qn(a, s, len, def_mod, scope_ix) : NULL;
        names[n] = name;
        types[n++] = qn ? cbm_type_named(a, qn) : cbm_type_unknown();
    }
    go_append_fields(a, rt, names, types, n);
}

/* A package-level value (a Go `var`/`const` Variable def whose declaration or
 * initializer spells its type): registered under <package>.<name> with
 * CBM_FUNC_FLAG_VALUE and that type as the signature's single result, so
 * `pkg.V.Method()` and a bare `V.Method()` of another file are typed. A
 * value is never a call target (go_lookup_callable, go_lookup_func_callable),
 * and a QN another definition shares registers no value (go_value_qn_counts). */
static void go_register_value(CBMTypeRegistry *reg, CBMArena *a, const CBMLSPDef *d,
                              const char *def_mod, const cbm_type_scope_index_t *scope_ix,
                              const CBMHashTable *value_qns) {
    const char *qn = go_value_qn(a, d, def_mod);
    if (!qn || !value_qns || go_type_qn_shared(value_qns, qn)) {
        return;
    }
    const CBMType **ret = split_pipe_types(a, d->return_types, def_mod, scope_ix);
    if (!ret || !ret[0] || cbm_type_is_unknown(ret[0])) {
        return;
    }
    CBMRegisteredFunc rf;
    memset(&rf, 0, sizeof(rf));
    rf.qualified_name = qn;
    rf.short_name = d->short_name;
    rf.signature = cbm_type_func(a, NULL, NULL, ret);
    rf.flags = CBM_FUNC_FLAG_VALUE;
    cbm_registry_add_func(reg, rf);
}

// Helper: split "|"-separated string into array of const char*.
static const char **split_pipe_strings(CBMArena *a, const char *text) {
    if (!text || !text[0])
        return NULL;

    int count = 1;
    for (const char *p = text; *p; p++) {
        if (*p == '|')
            count++;
    }

    const char **arr = (const char **)cbm_arena_alloc(a, (count + 1) * sizeof(const char *));
    if (!arr)
        return NULL;

    char *buf = cbm_arena_strdup(a, text);
    int idx = 0;
    char *start = buf;
    for (char *p = buf;; p++) {
        if (*p == '|' || *p == '\0') {
            char save = *p;
            *p = '\0';
            if (start[0]) {
                arr[idx++] = cbm_arena_strdup(a, start);
            }
            if (save == '\0')
                break;
            start = p + 1;
        }
    }
    arr[idx] = NULL;
    return idx > 0 ? arr : NULL;
}

/* QN of the type an identity alias `type A = B` names, for the def-driven
 * cross-file registries (#2033). The per-file AST scan sets alias_of only for
 * the file it walks, so an alias declared in another file of the package
 * reaches a call only through here. Only a bare identifier is qualified (B
 * declared in A's package); a qualified, pointer, composite or generic target
 * stays NULL rather than guessed. */
static const char *go_alias_target_qn(CBMArena *arena, const char *target,
                                      const char *def_module_qn) {
    if (!target || !target[0] || !def_module_qn || !def_module_qn[0]) {
        return NULL;
    }
    for (const unsigned char *p = (const unsigned char *)target; *p; p++) {
        bool ident = (*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') ||
                     (*p >= '0' && *p <= '9') || *p == '_' || *p >= 0x80;
        if (!ident) {
            return NULL;
        }
    }
    return cbm_arena_sprintf(arena, "%s.%s", def_module_qn, target);
}

// Helper: parse "|"-separated "name:type" field definitions and populate a registered type.
// Format: "Binder:Binder|Name:string|Count:int"
// type_text is resolved relative to def_module_qn.
/* Parse "name:type|name:type" into NULL-terminated name/type arrays. False when
 * nothing parsed (or on allocation failure): the type keeps no field info. */
static bool parse_field_defs(CBMArena *arena, const char *field_defs, const char *def_module_qn,
                             const cbm_type_scope_index_t *scope_ix, const char ***names_out,
                             const CBMType ***types_out) {

    // Count fields: all of them (no count decides which fields a struct has)
    int count = 1;
    for (const char *p = field_defs; *p; p++) {
        if (*p == '|')
            count++;
    }

    const char **names = (const char **)cbm_arena_alloc(arena, (count + 1) * sizeof(const char *));
    const CBMType **types =
        (const CBMType **)cbm_arena_alloc(arena, (count + 1) * sizeof(const CBMType *));
    if (!names || !types)
        return false;

    char *buf = cbm_arena_strdup(arena, field_defs);
    int idx = 0;
    char *start = buf;
    for (char *p = buf;; p++) {
        if (*p == '|' || *p == '\0') {
            char save = *p;
            *p = '\0';
            // Parse "name:type"
            char *colon = NULL;
            for (char *q = start; *q; q++) {
                if (*q == ':') {
                    colon = q;
                    break;
                }
            }
            if (colon && idx < count) {
                *colon = '\0';
                names[idx] = cbm_arena_strdup(arena, start);
                types[idx] = go_parse_type_text_scoped(arena, colon + 1, def_module_qn, scope_ix);
                idx++;
            }
            if (save == '\0')
                break;
            start = p + 1;
        }
    }
    names[idx] = NULL;
    types[idx] = NULL;
    *names_out = names;
    *types_out = types;
    return idx > 0;
}

/* Go module QNs are directories, so a package and its external test package
 * (`foo` and `foo_test`), or build-tagged variants, can declare two types of
 * one QN. A type lookup answers with one entry of a name, which one depends on
 * file order, so what is keyed by such a QN is registered only where every
 * definition of the QN gives the same answer:
 *   - a field when every definition declares it with the same type text whose
 *     name means the same type (its identity, or the package's own type);
 *   - the embedded types when every definition embeds the same types.
 * Build variants of one struct keep what they share; `foo` and `foo_test`
 * declaring different structs of one name keep only what agrees. A name any
 * definition declares as a field (named or embedded) is still a field of the
 * QN at its depth, of unknown type where they do not agree, so no deeper
 * member of that name is selected (go_type_qn_shadow). */
typedef struct {
    const CBMLSPDef *first;
    int count;                /* definitions of the QN */
    const char *first_embeds; /* the first definition's embedded QNs, '|'-joined */
    bool embeds_differ;
    bool fields_done;
    const char *fields;    /* count > 1: the fields every definition agrees on, or NULL */
    const CBMLSPDef **all; /* count > 1: every definition of the QN */
    int all_cap;
    bool shadow_done;
    const char **shadow_names; /* every field name some definition declares */
    int shadow_count;
} go_type_qn_t;

/* What a field type text means in one definition: the part the parser looks
 * up after `*` and `[]`, resolved through the def's identities, or NULL for
 * the package's own name (the same in every definition of one directory). */
static const char *go_field_type_identity(const cbm_type_scope_index_t *ix, const char *text) {
    while (text && (*text == '*' || (text[0] == '[' && text[1] == ']'))) {
        text += *text == '*' ? 1 : 2;
    }
    return text ? cbm_type_scope_find(ix, text, strlen(text)) : NULL;
}

static const char *go_join_embeds(CBMArena *a, const CBMLSPDef *d) {
    const char *mod = d->def_module_qn ? d->def_module_qn : "";
    const char **qns =
        go_embedded_qns(a, d->embedded_types, mod, cbm_type_scope_index(a, d->type_scope));
    size_t total = 1;
    for (int i = 0; qns && qns[i]; i++) {
        total += strlen(qns[i]) + 1;
    }
    char *out = (char *)cbm_arena_alloc(a, total);
    if (!out) {
        return "";
    }
    size_t at = 0;
    for (int i = 0; qns && qns[i]; i++) {
        if (i) {
            out[at++] = '|';
        }
        size_t n = strlen(qns[i]);
        memcpy(out + at, qns[i], n);
        at += n;
    }
    out[at] = '\0';
    return out;
}

/* Keep the fields of `agreed` ("name:type|...") that `d` declares alike. */
static const char *go_agreed_fields(CBMArena *a, const char *agreed, const CBMLSPDef *agreed_def,
                                    const CBMLSPDef *d) {
    if (!agreed || !agreed[0] || !d->field_defs || !d->field_defs[0]) {
        return NULL;
    }
    const cbm_type_scope_index_t *agreed_ix = cbm_type_scope_index(a, agreed_def->type_scope);
    const cbm_type_scope_index_t *d_ix = cbm_type_scope_index(a, d->type_scope);
    CBMHashTable *mine = cbm_ht_create(16);
    char *copy = cbm_arena_strdup(a, d->field_defs);
    for (char *p = copy; mine && p && *p;) {
        char *bar = strchr(p, '|');
        if (bar) {
            *bar = '\0';
        }
        char *colon = strchr(p, ':');
        if (colon) {
            *colon = '\0';
            cbm_ht_set(mine, p, colon + 1); /* name -> type text */
        }
        p = bar ? bar + 1 : NULL;
    }
    /* The kept fields are a subset of `agreed`: one buffer of its size. */
    char *out = (char *)cbm_arena_alloc(a, strlen(agreed) + 1);
    size_t at = 0;
    char *keep = cbm_arena_strdup(a, agreed);
    for (char *p = keep; mine && out && p && *p;) {
        char *bar = strchr(p, '|');
        if (bar) {
            *bar = '\0';
        }
        char *colon = strchr(p, ':');
        const char *theirs =
            colon ? (const char *)cbm_ht_get(mine, cbm_arena_strndup(a, p, (size_t)(colon - p)))
                  : NULL;
        if (theirs && strcmp(theirs, colon + 1) == 0 &&
            go_same_text(go_field_type_identity(agreed_ix, colon + 1),
                         go_field_type_identity(d_ix, theirs))) {
            size_t n = strlen(p);
            if (at) {
                out[at++] = '|';
            }
            memcpy(out + at, p, n);
            at += n;
        }
        p = bar ? bar + 1 : NULL;
    }
    cbm_ht_free(mine);
    if (!out || at == 0) {
        return NULL;
    }
    out[at] = '\0';
    return out;
}

/* QN -> go_type_qn_t for every Go type definition (keys borrowed from defs;
 * free with cbm_ht_free, entries live in `a`), or NULL on allocation failure
 * (then a QN of two definitions keeps nothing). */
static CBMHashTable *go_type_qn_table(CBMArena *a, const CBMLSPDef *defs, int def_count) {
    CBMHashTable *table = cbm_ht_create((uint32_t)(def_count / 4 + 64));
    for (int i = 0; table && i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        if (!d->qualified_name || !d->label || d->lang != CBM_LANG_GO ||
            !cbm_label_is_type_like(d->label)) {
            continue;
        }
        go_type_qn_t *e = (go_type_qn_t *)cbm_ht_get(table, d->qualified_name);
        if (!e) {
            e = (go_type_qn_t *)cbm_arena_alloc(a, sizeof(*e));
            if (!e) {
                cbm_ht_free(table);
                return NULL;
            }
            memset(e, 0, sizeof(*e));
            e->first = d;
            cbm_ht_set(table, d->qualified_name, e);
        }
        e->count++;
        if (e->count == 2) {
            e->first_embeds = go_join_embeds(a, e->first);
            e->fields = e->first->field_defs;
        }
        if (e->count >= 2) {
            e->embeds_differ =
                e->embeds_differ || !go_same_text(e->first_embeds, go_join_embeds(a, d));
            e->fields = go_agreed_fields(a, e->fields, e->first, d);
            if (e->count > e->all_cap) {
                int cap = e->all_cap ? e->all_cap * 2 : 4;
                const CBMLSPDef **grown =
                    (const CBMLSPDef **)cbm_arena_alloc(a, (size_t)cap * sizeof(*grown));
                if (!grown) {
                    cbm_ht_free(table);
                    return NULL;
                }
                if (e->all_cap) {
                    memcpy(grown, e->all, (size_t)(e->count - 1) * sizeof(*grown));
                } else {
                    grown[0] = e->first;
                }
                e->all = grown;
                e->all_cap = cap;
            }
            e->all[e->count - 1] = d;
        }
    }
    return table;
}

/* The field names some definition of a QN of several declares (named fields
 * and embedded types), each once; computed on the first call. */
static int go_pipe_pieces(const char *s) {
    int n = s && *s ? 1 : 0;
    for (; s && *s; s++) {
        n += *s == '|';
    }
    return n;
}

static void go_shadow_note(go_type_qn_t *e, CBMHashTable *seen, const char *name) {
    if (name && !cbm_ht_get(seen, name)) {
        cbm_ht_set(seen, name, (void *)name);
        e->shadow_names[e->shadow_count++] = name;
    }
}

static void go_type_qn_shadow(CBMArena *a, go_type_qn_t *e) {
    if (e->shadow_done) {
        return;
    }
    e->shadow_done = true;
    int bound = 0;
    for (int i = 0; i < e->count; i++) {
        bound += go_pipe_pieces(e->all[i]->field_defs) + go_pipe_pieces(e->all[i]->embedded_types);
    }
    CBMHashTable *seen = bound ? cbm_ht_create((uint32_t)(bound + 8)) : NULL;
    e->shadow_names =
        seen ? (const char **)cbm_arena_alloc(a, (size_t)(bound + 1) * sizeof(char *)) : NULL;
    if (!e->shadow_names) {
        cbm_ht_free(seen);
        return;
    }
    /* In definition order, then declaration order: a fixed order. */
    for (int i = 0; i < e->count; i++) {
        const CBMLSPDef *d = e->all[i];
        for (const char *p = d->field_defs; p && *p;) {
            const char *colon = strchr(p, ':');
            const char *bar = strchr(p, '|');
            if (colon && (!bar || colon < bar) && colon > p) {
                go_shadow_note(e, seen, cbm_arena_strndup(a, p, (size_t)(colon - p)));
            }
            p = bar ? bar + 1 : NULL;
        }
        size_t len = 0;
        for (const char *next = d->embedded_types, *s;
             (s = go_embedded_spelling(&next, &len)) != NULL;) {
            go_shadow_note(e, seen, go_embedded_field_name(a, s, len));
        }
    }
    e->shadow_names[e->shadow_count] = NULL;
    cbm_ht_free(seen);
}

/* A type QN of several definitions: every field name some definition
 * declares that rt does not register with a type becomes a field of unknown
 * type (it shadows deeper members and answers nothing). */
static void go_add_shadow_fields(CBMArena *a, CBMRegisteredType *rt, const CBMHashTable *table,
                                 const CBMLSPDef *d) {
    go_type_qn_t *e = table ? (go_type_qn_t *)cbm_ht_get(table, d->qualified_name) : NULL;
    if (!e || e->count < 2 || rt->is_interface) {
        return;
    }
    go_type_qn_shadow(a, e);
    if (e->shadow_count == 0) {
        return;
    }
    const CBMType **types =
        (const CBMType **)cbm_arena_alloc(a, (size_t)e->shadow_count * sizeof(CBMType *));
    if (!types) {
        return;
    }
    for (int i = 0; i < e->shadow_count; i++) {
        types[i] = cbm_type_unknown();
    }
    go_append_fields(a, rt, e->shadow_names, types, e->shadow_count);
}

/* The fields to register for `d`: its own when it is its QN's only definition,
 * else those every definition of the QN agrees on (NULL: none). Without a
 * table (allocation failure) every def keeps its own, as before the table. */
static const char *go_type_qn_fields(const CBMHashTable *table, const CBMLSPDef *d) {
    const go_type_qn_t *e =
        table ? (const go_type_qn_t *)cbm_ht_get(table, d->qualified_name) : NULL;
    return !e || e->count < 2 ? d->field_defs : e->fields;
}

/* Whether `d`'s embedded types are the same in every definition of its QN. */
static bool go_type_qn_embeds(const CBMHashTable *table, const CBMLSPDef *d) {
    const go_type_qn_t *e =
        table ? (const go_type_qn_t *)cbm_ht_get(table, d->qualified_name) : NULL;
    return !e || e->count < 2 || !e->embeds_differ;
}

// --- Phase 1c: Extract type parameters from generic function declarations ---

// Helper: parse a tree-sitter type AST node with type param awareness.
// Like go_parse_type_node but checks type_identifier against type_param_names first,
// and works without a full GoLSPContext (uses raw arena/source/module_qn).
static const CBMType *parse_type_node_with_params(CBMArena *arena, TSNode node, const char *source,
                                                  const char *module_qn,
                                                  const char **type_param_names) {
    if (ts_node_is_null(node))
        return cbm_type_unknown();

    const char *kind = ts_node_type(node);

    // type_identifier: check type params first, then resolve as named type
    if (strcmp(kind, "type_identifier") == 0) {
        char *name = cbm_node_text(arena, node, source);
        if (!name)
            return cbm_type_unknown();
        // Check type param names
        if (type_param_names) {
            for (int i = 0; type_param_names[i]; i++) {
                if (strcmp(name, type_param_names[i]) == 0) {
                    return cbm_type_type_param(arena, name);
                }
            }
        }
        // Builtin types
        if (strcmp(name, "int") == 0 || strcmp(name, "string") == 0 || strcmp(name, "bool") == 0 ||
            strcmp(name, "float64") == 0 || strcmp(name, "float32") == 0 ||
            strcmp(name, "byte") == 0 || strcmp(name, "rune") == 0 || strcmp(name, "error") == 0 ||
            strcmp(name, "any") == 0 || strcmp(name, "int8") == 0 || strcmp(name, "int16") == 0 ||
            strcmp(name, "int32") == 0 || strcmp(name, "int64") == 0 || strcmp(name, "uint") == 0 ||
            strcmp(name, "uint8") == 0 || strcmp(name, "uint16") == 0 ||
            strcmp(name, "uint32") == 0 || strcmp(name, "uint64") == 0 ||
            strcmp(name, "uintptr") == 0) {
            return cbm_type_builtin(arena, name);
        }
        return cbm_type_named(arena, cbm_arena_sprintf(arena, "%s.%s", module_qn, name));
    }

    // type_elem: wrapper in type_arguments
    if (strcmp(kind, "type_elem") == 0 && ts_node_named_child_count(node) > 0) {
        return parse_type_node_with_params(arena, ts_node_named_child(node, 0), source, module_qn,
                                           type_param_names);
    }

    // qualified_type: pkg.Type
    if (strcmp(kind, "qualified_type") == 0) {
        TSNode pkg_node = ts_node_child_by_field_name(node, "package", 7);
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        if (!ts_node_is_null(pkg_node) && !ts_node_is_null(name_node)) {
            char *pkg = cbm_node_text(arena, pkg_node, source);
            char *name = cbm_node_text(arena, name_node, source);
            if (pkg && name) {
                return cbm_type_named(arena, cbm_arena_sprintf(arena, "%s.%s", pkg, name));
            }
        }
        return cbm_type_unknown();
    }

    // pointer_type: *T
    if (strcmp(kind, "pointer_type") == 0) {
        uint32_t nc = ts_node_named_child_count(node);
        if (nc > 0)
            return cbm_type_pointer(
                arena, parse_type_node_with_params(arena, ts_node_named_child(node, nc - 1), source,
                                                   module_qn, type_param_names));
        return cbm_type_unknown();
    }

    // slice_type: []T
    if (strcmp(kind, "slice_type") == 0) {
        TSNode elem = ts_node_child_by_field_name(node, "element", 7);
        if (ts_node_is_null(elem) && ts_node_named_child_count(node) > 0)
            elem = ts_node_named_child(node, ts_node_named_child_count(node) - 1);
        return cbm_type_slice(
            arena, parse_type_node_with_params(arena, elem, source, module_qn, type_param_names));
    }

    // array_type: [N]T
    if (strcmp(kind, "array_type") == 0) {
        TSNode elem = ts_node_child_by_field_name(node, "element", 7);
        if (ts_node_is_null(elem) && ts_node_named_child_count(node) > 0)
            elem = ts_node_named_child(node, ts_node_named_child_count(node) - 1);
        return cbm_type_slice(
            arena, parse_type_node_with_params(arena, elem, source, module_qn, type_param_names));
    }

    // map_type: map[K]V
    if (strcmp(kind, "map_type") == 0) {
        TSNode key = ts_node_child_by_field_name(node, "key", 3);
        TSNode value = ts_node_child_by_field_name(node, "value", 5);
        return cbm_type_map(
            arena, parse_type_node_with_params(arena, key, source, module_qn, type_param_names),
            parse_type_node_with_params(arena, value, source, module_qn, type_param_names));
    }

    // channel_type: chan T
    if (strcmp(kind, "channel_type") == 0) {
        TSNode value = ts_node_child_by_field_name(node, "value", 5);
        if (ts_node_is_null(value) && ts_node_named_child_count(node) > 0)
            value = ts_node_named_child(node, ts_node_named_child_count(node) - 1);
        char *text = cbm_node_text(arena, node, source);
        int dir = 0;
        if (text) {
            if (strncmp(text, "chan<-", 6) == 0 || strncmp(text, "chan <-", 7) == 0)
                dir = 1;
            else if (strncmp(text, "<-chan", 6) == 0 || strncmp(text, "<- chan", 7) == 0)
                dir = 2;
        }
        return cbm_type_channel(
            arena, parse_type_node_with_params(arena, value, source, module_qn, type_param_names),
            dir);
    }

    // function_type: func(T) R — full parsing with type param awareness
    if (strcmp(kind, "function_type") == 0) {
        TSNode params_node = ts_node_child_by_field_name(node, "parameters", 10);
        TSNode result_node = ts_node_child_by_field_name(node, "result", 6);

        const CBMType *param_types_arr[16];
        int pc = 0;
        if (!ts_node_is_null(params_node)) {
            uint32_t pnc = ts_node_child_count(params_node);
            for (uint32_t i = 0; i < pnc && pc < 15; i++) {
                TSNode child = ts_node_child(params_node, i);
                if (ts_node_is_null(child) || !ts_node_is_named(child))
                    continue;
                if (strcmp(ts_node_type(child), "parameter_declaration") == 0) {
                    TSNode pt = ts_node_child_by_field_name(child, "type", 4);
                    if (!ts_node_is_null(pt))
                        param_types_arr[pc++] = parse_type_node_with_params(
                            arena, pt, source, module_qn, type_param_names);
                }
            }
        }
        param_types_arr[pc] = NULL;

        const CBMType *ret_types_arr[16];
        int rc = 0;
        if (!ts_node_is_null(result_node)) {
            if (strcmp(ts_node_type(result_node), "parameter_list") == 0) {
                uint32_t rnc = ts_node_child_count(result_node);
                for (uint32_t i = 0; i < rnc && rc < 15; i++) {
                    TSNode child = ts_node_child(result_node, i);
                    if (ts_node_is_null(child) || !ts_node_is_named(child))
                        continue;
                    TSNode rt = ts_node_child_by_field_name(child, "type", 4);
                    if (ts_node_is_null(rt))
                        rt = child;
                    ret_types_arr[rc++] =
                        parse_type_node_with_params(arena, rt, source, module_qn, type_param_names);
                }
            } else {
                ret_types_arr[rc++] = parse_type_node_with_params(arena, result_node, source,
                                                                  module_qn, type_param_names);
            }
        }
        ret_types_arr[rc] = NULL;

        const CBMType **pt = pc > 0 ? (const CBMType **)param_types_arr : NULL;
        const CBMType **rt = rc > 0 ? (const CBMType **)ret_types_arr : NULL;
        return cbm_type_func(arena, NULL, pt, rt);
    }

    // interface_type
    if (strcmp(kind, "interface_type") == 0) {
        CBMType *t = (CBMType *)cbm_arena_alloc(arena, sizeof(CBMType));
        memset(t, 0, sizeof(CBMType));
        t->kind = CBM_TYPE_INTERFACE;
        return t;
    }

    // parenthesized_type: (T)
    if (strcmp(kind, "parenthesized_type") == 0 && ts_node_named_child_count(node) > 0) {
        return parse_type_node_with_params(arena, ts_node_named_child(node, 0), source, module_qn,
                                           type_param_names);
    }

    // generic_type: Type[T1, T2]
    if (strcmp(kind, "generic_type") == 0) {
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(type_node))
            return parse_type_node_with_params(arena, type_node, source, module_qn,
                                               type_param_names);
    }

    return cbm_type_unknown();
}

/* Go permits one AST parameter declaration to introduce several call
 * positions: `first, second T`. Count direct names without exposing or
 * rewriting the legacy public param_names projection. */
static int cbm_go_lsp_signature_param_multiplicity(TSNode param) {
    const char *kind = ts_node_type(param);
    if (strcmp(kind, "parameter_declaration") != 0 &&
        strcmp(kind, "variadic_parameter_declaration") != 0) {
        return 1;
    }

    int field_names = 0;
    int identifier_names = 0;
    uint32_t child_count = ts_node_child_count(param);
    for (uint32_t i = 0; i < child_count; i++) {
        TSNode child = ts_node_child(param, i);
        if (ts_node_is_null(child) || !ts_node_is_named(child))
            continue;
        const char *field = ts_node_field_name_for_child(param, i);
        if (field && strcmp(field, "name") == 0)
            field_names++;
        if (strcmp(ts_node_type(child), "identifier") == 0)
            identifier_names++;
    }

    int names = field_names > 0 ? field_names : identifier_names;
    return names > 0 ? names : 1;
}

static const CBMType *cbm_go_lsp_keep_known_refinement(const CBMType *candidate,
                                                       const CBMType *existing) {
    if (cbm_type_is_unknown(candidate) && !cbm_type_is_unknown(existing)) {
        return existing;
    }
    return candidate ? candidate : cbm_type_unknown();
}

/* The first registration of each function QN, listed when the first generic
 * function asks: each one scanned every registered function for its own. The
 * functions do not change while they are patched. */
typedef struct {
    CBMIdxMemo first;
    CBMArena arena;
    bool listed;
    bool failed; /* a row could not be remembered: scan instead */
} GoFuncRows;

static int go_func_rows_first(GoFuncRows *rows, const CBMTypeRegistry *reg, const char *qn) {
    for (int fi = 0; !rows->listed && !rows->failed && fi < reg->func_count; fi++) {
        const char *name = reg->funcs[fi].qualified_name;
        if (!name)
            continue;
        CBM_LSP_WORK(1);
        cbm_idxmemo_put_if_absent(&rows->first, &rows->arena, name, fi);
        if (cbm_idxmemo_get(&rows->first, name) < 0)
            rows->failed = true;
    }
    rows->listed = true;
    CBM_LSP_WORK(1);
    if (!rows->failed)
        return cbm_idxmemo_get(&rows->first, qn);
    for (int fi = 0; fi < reg->func_count; fi++) {
        CBM_LSP_WORK(1);
        if (reg->funcs[fi].qualified_name && strcmp(reg->funcs[fi].qualified_name, qn) == 0)
            return fi;
    }
    return -1;
}

// Scan AST for generic function declarations and set type_param_names + re-parse
// return types on matching registered functions.
static void extract_type_params_from_ast(CBMArena *arena, CBMTypeRegistry *reg, TSNode root,
                                         const char *source, const char *module_qn) {
    GoFuncRows func_rows;
    memset(&func_rows, 0, sizeof(func_rows));
    cbm_arena_init_lazy(&func_rows.arena, GO_MEMO_ARENA_BLOCK);

    // Collect top-level children once (O(n)); ts_node_child(root,i) is O(i) → O(n²).
    uint32_t rkn = 0;
    TSNode *rkids = cbm_lsp_collect_children(arena, root, &rkn);
    for (uint32_t i = 0; i < rkn; i++) {
        TSNode top = rkids[i];
        if (strcmp(ts_node_type(top), "function_declaration") != 0)
            continue;

        // Check for type_parameter_list (field name: "type_parameters", 15 chars)
        TSNode tp_list = ts_node_child_by_field_name(top, "type_parameters", 15);
        if (ts_node_is_null(tp_list))
            continue;

        // Get function name
        TSNode name_node = ts_node_child_by_field_name(top, "name", 4);
        if (ts_node_is_null(name_node))
            continue;
        char *func_name = cbm_node_text(arena, name_node, source);
        if (!func_name || !func_name[0])
            continue;

        // Extract type param names from type_parameter_declaration children
        const char *params[16];
        int param_count = 0;
        uint32_t tp_nc = ts_node_child_count(tp_list);
        for (uint32_t j = 0; j < tp_nc && param_count < 15; j++) {
            TSNode child = ts_node_child(tp_list, j);
            if (ts_node_is_null(child) || !ts_node_is_named(child))
                continue;
            if (strcmp(ts_node_type(child), "type_parameter_declaration") != 0)
                continue;
            TSNode pname = ts_node_child_by_field_name(child, "name", 4);
            if (ts_node_is_null(pname)) {
                // Fallback: first type_identifier child
                uint32_t cc = ts_node_child_count(child);
                for (uint32_t k = 0; k < cc; k++) {
                    TSNode c = ts_node_child(child, k);
                    if (!ts_node_is_null(c) && ts_node_is_named(c) &&
                        strcmp(ts_node_type(c), "type_identifier") == 0) {
                        pname = c;
                        break;
                    }
                }
            }
            if (!ts_node_is_null(pname)) {
                char *pn = cbm_node_text(arena, pname, source);
                if (pn && pn[0]) {
                    params[param_count++] = cbm_arena_strdup(arena, pn);
                }
            }
        }
        if (param_count == 0)
            continue;
        params[param_count] = NULL;

        // Build arena-allocated type_param_names array
        const char **tp_names =
            (const char **)cbm_arena_alloc(arena, (param_count + 1) * sizeof(const char *));
        for (int j = 0; j <= param_count; j++)
            tp_names[j] = params[j];

        // Find the matching registered function and set type_param_names
        const char *func_qn = cbm_arena_sprintf(arena, "%s.%s", module_qn, func_name);
        int first_fi = go_func_rows_first(&func_rows, reg, func_qn);
        for (int fi = first_fi >= 0 ? first_fi : reg->func_count; fi < reg->func_count; fi++) {
            if (reg->funcs[fi].qualified_name &&
                strcmp(reg->funcs[fi].qualified_name, func_qn) == 0) {
                reg->funcs[fi].type_param_names = tp_names;

                // Re-parse return types with type param awareness
                if (reg->funcs[fi].signature && reg->funcs[fi].signature->kind == CBM_TYPE_FUNC &&
                    reg->funcs[fi].signature->data.func.return_types) {
                    const CBMType **old_rets = reg->funcs[fi].signature->data.func.return_types;
                    int ret_count = 0;
                    while (old_rets[ret_count])
                        ret_count++;

                    // Check if any return type is a NAMED that matches a type param
                    bool needs_reparse = false;
                    for (int ri = 0; ri < ret_count && !needs_reparse; ri++) {
                        const CBMType *check = old_rets[ri];
                        // Unwrap slice/pointer to get inner named type
                        if (check->kind == CBM_TYPE_SLICE && check->data.slice.elem)
                            check = check->data.slice.elem;
                        else if (check->kind == CBM_TYPE_POINTER && check->data.pointer.elem)
                            check = check->data.pointer.elem;
                        if (check->kind == CBM_TYPE_NAMED) {
                            const char *qn = check->data.named.qualified_name;
                            const char *dot = strrchr(qn, '.');
                            const char *short_name = dot ? dot + 1 : qn;
                            for (int pi = 0; pi < param_count; pi++) {
                                if (strcmp(short_name, tp_names[pi]) == 0) {
                                    needs_reparse = true;
                                    break;
                                }
                            }
                        }
                    }

                    if (needs_reparse) {
                        TSNode result_node = ts_node_child_by_field_name(top, "result", 6);
                        if (!ts_node_is_null(result_node)) {
                            const CBMType **new_rets = (const CBMType **)cbm_arena_alloc(
                                arena, (ret_count + 1) * sizeof(const CBMType *));

                            if (strcmp(ts_node_type(result_node), "parameter_list") == 0) {
                                int idx = 0;
                                uint32_t rnc = ts_node_child_count(result_node);
                                for (uint32_t ri = 0; ri < rnc && idx < ret_count; ri++) {
                                    TSNode rchild = ts_node_child(result_node, ri);
                                    if (ts_node_is_null(rchild) || !ts_node_is_named(rchild))
                                        continue;
                                    TSNode rtype = ts_node_child_by_field_name(rchild, "type", 4);
                                    if (ts_node_is_null(rtype))
                                        rtype = rchild;
                                    const CBMType *parsed = parse_type_node_with_params(
                                        arena, rtype, source, module_qn, tp_names);
                                    new_rets[idx] =
                                        cbm_go_lsp_keep_known_refinement(parsed, old_rets[idx]);
                                    idx++;
                                }
                                while (idx < ret_count) {
                                    new_rets[idx] = old_rets[idx];
                                    idx++;
                                }
                                new_rets[ret_count] = NULL;
                            } else {
                                const CBMType *parsed = parse_type_node_with_params(
                                    arena, result_node, source, module_qn, tp_names);
                                new_rets[0] = cbm_go_lsp_keep_known_refinement(parsed, old_rets[0]);
                                for (int idx = 1; idx < ret_count; idx++) {
                                    new_rets[idx] = old_rets[idx];
                                }
                                new_rets[ret_count] = NULL;
                            }

                            const CBMType *new_sig = cbm_type_func_replace_returns(
                                arena, reg->funcs[fi].signature, new_rets);
                            if (new_sig && new_sig->kind == CBM_TYPE_FUNC) {
                                reg->funcs[fi].signature = new_sig;
                            }
                        }
                    }
                }

                // Also re-parse param types with TYPE_PARAM awareness (for implicit generics)
                if (reg->funcs[fi].signature && reg->funcs[fi].signature->kind == CBM_TYPE_FUNC &&
                    reg->funcs[fi].signature->data.func.param_types) {
                    const CBMType **old_params = reg->funcs[fi].signature->data.func.param_types;
                    int pc = 0;
                    while (old_params[pc])
                        pc++;
                    // Re-parse from AST parameter list
                    TSNode params_node = ts_node_child_by_field_name(top, "parameters", 10);
                    if (!ts_node_is_null(params_node)) {
                        const CBMType **new_params = (const CBMType **)cbm_arena_alloc(
                            arena, (pc + 1) * sizeof(const CBMType *));
                        int idx = 0;
                        bool overflow = false;
                        uint32_t pnc = ts_node_child_count(params_node);
                        for (uint32_t pi = 0; pi < pnc && !overflow; pi++) {
                            TSNode pchild = ts_node_child(params_node, pi);
                            if (ts_node_is_null(pchild) || !ts_node_is_named(pchild))
                                continue;
                            const char *param_kind = ts_node_type(pchild);
                            if (strcmp(param_kind, "parameter_declaration") != 0 &&
                                strcmp(param_kind, "variadic_parameter_declaration") != 0) {
                                continue;
                            }
                            TSNode ptype = ts_node_child_by_field_name(pchild, "type", 4);
                            const CBMType *parsed =
                                ts_node_is_null(ptype)
                                    ? cbm_type_unknown()
                                    : parse_type_node_with_params(arena, ptype, source, module_qn,
                                                                  tp_names);
                            int multiplicity = cbm_go_lsp_signature_param_multiplicity(pchild);
                            for (int occurrence = 0; occurrence < multiplicity; occurrence++) {
                                if (idx >= pc) {
                                    overflow = true;
                                    break;
                                }
                                new_params[idx] =
                                    cbm_go_lsp_keep_known_refinement(parsed, old_params[idx]);
                                idx++;
                            }
                        }
                        new_params[idx] = NULL;
                        if (!overflow && idx == pc) {
                            const CBMType *old_sig = reg->funcs[fi].signature;
                            const CBMType *new_sig =
                                cbm_type_func(arena, old_sig->data.func.param_names, new_params,
                                              old_sig->data.func.return_types);
                            if (new_sig && new_sig->kind == CBM_TYPE_FUNC) {
                                reg->funcs[fi].signature = new_sig;
                            }
                        }
                    }
                }
                break;
            }
        }
    }
    cbm_arena_destroy(&func_rows.arena);
}

// Forward: tree-sitter Go language (from lang_specs.c)
extern const TSLanguage *tree_sitter_go(void);

void cbm_run_go_lsp_cross(CBMArena *arena, const char *source, int source_len,
                          const char *module_qn, const char *rel_path, CBMLSPDef *defs,
                          int def_count, const char **import_names, const char **import_qns,
                          int import_count, TSTree *cached_tree, CBMResolvedCallArray *out) {
    if (!source || source_len <= 0)
        return;

    // 1. Use cached tree if available, otherwise parse fresh
    TSParser *parser = NULL;
    TSTree *tree = cached_tree;
    bool owns_tree = false;
    if (!tree) {
        parser = ts_parser_new();
        if (!parser)
            return;
        ts_parser_set_language(parser, tree_sitter_go());
        tree = cbm_parse_source(parser, source, (uint32_t)source_len, (TSParseOptions){0});
        owns_tree = true;
        if (!tree) {
            ts_parser_delete(parser);
            return;
        }
    }
    TSNode root = ts_tree_root_node(tree);

    // 2. Build registry (the stdlib is the shared sealed registry, chained)
    CBMTypeRegistry reg;
    cbm_registry_init(&reg, arena);
    go_registry_with_stdlib(&reg, arena);

    // Register all defs (file-local + cross-file).
    // Perf: borrow strings from defs[] directly — they live in the
    // caller's arena which outlives this call, so cbm_arena_strdup is
    // wasted work. On kubernetes (~110k defs × 11k files × 5 strdups
    // ~= 6B mallocs) this alone saves ~90s of resolve wall time.
    CBMHashTable *type_qns = go_type_qn_table(arena, defs, def_count);
    CBMHashTable *value_qns = go_value_qn_counts(arena, defs, def_count, module_qn);
    for (int i = 0; i < def_count; i++) {
        CBMLSPDef *d = &defs[i];
        if (!d->qualified_name || !d->short_name || !d->label)
            continue;

        const char *def_mod = d->def_module_qn ? d->def_module_qn : module_qn;
        /* The def's declared-type identities, indexed once for its texts. */
        const cbm_type_scope_index_t *scope_ix = cbm_type_scope_index(arena, d->type_scope);

        // Every type-like container (Type/Class/Struct/Interface/Enum/Trait).
        // Struct included so Go structs (now labelled "Struct") register as types.
        if (cbm_label_is_type_like(d->label)) {
            CBMRegisteredType rt;
            memset(&rt, 0, sizeof(rt));
            rt.qualified_name = d->qualified_name; // borrowed
            rt.short_name = d->short_name;         // borrowed
            rt.is_interface = d->is_interface || strcmp(d->label, "Interface") == 0;
            /* Embedded types other definitions of the QN differ in promote
             * nothing (go_type_qn_table). */
            rt.embedded_types = go_type_qn_embeds(type_qns, d)
                                    ? go_embedded_qns(arena, d->embedded_types, def_mod, scope_ix)
                                    : NULL;

            // Set method_names for interfaces from "|"-separated string
            if (rt.is_interface && d->method_names_str && d->method_names_str[0]) {
                rt.method_names = split_pipe_strings(arena, d->method_names_str);
            }
            rt.alias_of = go_alias_target_qn(arena, d->alias_target, def_mod);

            // Struct field types from field_defs, on this def's own entry: a
            // type lookup answers with the last entry of a name, so fields on
            // an earlier receiver placeholder were never seen. A QN of several
            // definitions keeps the fields they agree on (go_type_qn_table).
            const char *fields = go_type_qn_fields(type_qns, d);
            if (fields && fields[0]) {
                (void)parse_field_defs(arena, fields, def_mod, scope_ix, &rt.field_names,
                                       &rt.field_types);
            }
            /* Embedded types are fields too (Go's selector rule), and a QN of
             * several definitions shadows every field name one declares. */
            go_add_embedded_fields(arena, &rt, d->embedded_types, def_mod, scope_ix,
                                   go_type_qn_embeds(type_qns, d));
            go_add_shadow_fields(arena, &rt, type_qns, d);

            cbm_registry_add_type(&reg, rt);
        }

        // Function/Method
        if (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0) {
            CBMRegisteredFunc rf;
            memset(&rf, 0, sizeof(rf));
            rf.qualified_name = d->qualified_name; // borrowed
            rf.short_name = d->short_name;         // borrowed

            // Build FUNC type from return_types text
            const CBMType **ret_types = split_pipe_types(arena, d->return_types, def_mod, scope_ix);
            CBMGoLSPSignatureParserContext param_parser_ctx = {def_mod, scope_ix};
            const CBMType **param_types = cbm_type_materialize_signature_params(
                arena, d->signature_param_types, d->signature_param_count,
                cbm_go_lsp_parse_signature_param_text, &param_parser_ctx);
            rf.signature = cbm_type_func(arena, NULL, param_types, ret_types);

            // Method receiver
            if (strcmp(d->label, "Method") == 0 && d->receiver_type && d->receiver_type[0]) {
                rf.receiver_type = d->receiver_type; // borrowed
                // Auto-create type entry if not exists
                if (!cbm_registry_lookup_type(&reg, rf.receiver_type)) {
                    CBMRegisteredType auto_type;
                    memset(&auto_type, 0, sizeof(auto_type));
                    auto_type.qualified_name = rf.receiver_type;
                    const char *dot = strrchr(d->receiver_type, '.');
                    auto_type.short_name = dot ? dot + 1 : rf.receiver_type; // borrowed substring
                    cbm_registry_add_type(&reg, auto_type);
                }
            }

            cbm_registry_add_func(&reg, rf);
        }
        go_register_value(&reg, arena, d, def_mod, scope_ix, value_qns);
    }
    cbm_ht_free(type_qns); /* NULL-safe */
    cbm_ht_free(value_qns);

    // 3. Phase 1b: the walked file's type aliases. Its structs' fields and
    // embedded types come from their definitions, as on the shared registry:
    // every field and every embedded type, the same answer on every route.
    {
        // Collect top-level children once (O(n)); ts_node_child(root,i) is O(i) → O(n²).
        uint32_t rkn = 0;
        TSNode *rkids = cbm_lsp_collect_children(arena, root, &rkn);
        for (uint32_t i = 0; i < rkn; i++) {
            TSNode top = rkids[i];
            if (strcmp(ts_node_type(top), "type_declaration") != 0)
                continue;
            uint32_t td_nc = ts_node_child_count(top);
            for (uint32_t j = 0; j < td_nc; j++) {
                TSNode spec = ts_node_child(top, j);
                if (ts_node_is_null(spec) || !ts_node_is_named(spec))
                    continue;
                const char *spec_kind2 = ts_node_type(spec);

                // type_alias: type Foo = Bar
                if (strcmp(spec_kind2, "type_alias") == 0) {
                    TSNode alias_name = ts_node_child_by_field_name(spec, "name", 4);
                    TSNode alias_type = ts_node_child_by_field_name(spec, "type", 4);
                    if (!ts_node_is_null(alias_name) && !ts_node_is_null(alias_type)) {
                        char *aname = cbm_node_text(arena, alias_name, source);
                        char *atarget = cbm_node_text(arena, alias_type, source);
                        if (aname && aname[0] && atarget && atarget[0]) {
                            const char *alias_type_qn =
                                cbm_arena_sprintf(arena, "%s.%s", module_qn, aname);
                            const char *alias_target_qn =
                                cbm_arena_sprintf(arena, "%s.%s", module_qn, atarget);
                            bool found_a = false;
                            for (int ti = 0; ti < reg.type_count; ti++) {
                                if (reg.types[ti].qualified_name &&
                                    strcmp(reg.types[ti].qualified_name, alias_type_qn) == 0) {
                                    reg.types[ti].alias_of = alias_target_qn;
                                    found_a = true;
                                    break;
                                }
                            }
                            if (!found_a) {
                                CBMRegisteredType alias_rt;
                                memset(&alias_rt, 0, sizeof(alias_rt));
                                alias_rt.qualified_name = alias_type_qn;
                                alias_rt.short_name = aname;
                                alias_rt.alias_of = alias_target_qn;
                                cbm_registry_add_type(&reg, alias_rt);
                            }
                        }
                    }
                    continue;
                }
            }
        }
    }

    // 3b. Phase 1c: Extract type params from generic function declarations
    extract_type_params_from_ast(arena, &reg, root, source, module_qn);

    // 3c. Finalize registry — builds hash buckets for O(1) lookups in
    // cbm_registry_lookup_method / lookup_type. Without this, every
    // lookup falls through to the O(N) linear scan in type_registry.c,
    // turning the resolution pass below into an O(N·C·F) cost per file
    // (kubernetes: ~64B strcmps observed = 35min). Must come AFTER all
    // mutations (Phase 1b/1c above) and BEFORE the LSP context init.
    cbm_registry_finalize(&reg);

    // 4. Build LSP context and run
    GoLSPContext ctx;
    go_lsp_init(&ctx, arena, source, source_len, &reg, module_qn, out);
    ctx.rel_path = rel_path;

    for (int i = 0; i < import_count; i++) {
        if (import_names[i] && import_qns[i]) {
            go_lsp_add_import(&ctx, import_names[i], import_qns[i]);
        }
    }

    go_lsp_process_file(&ctx, root);

    // 5. Cleanup — only free if we allocated
    if (owns_tree) {
        ts_tree_delete(tree);
        if (parser)
            ts_parser_delete(parser);
    }
}

/* ── Tier 2: pre-built per-language registry (gopls package summary pattern) ──
 *
 * cbm_go_build_cross_registry runs the registry build ONCE per project (in
 * pipeline.c, before the parallel resolve workers fire). The returned
 * registry is finalized (O(1) lookups) and shared READ-ONLY across all
 * workers in the resolve phase.
 *
 * cbm_run_go_lsp_cross_with_registry is the per-file entrypoint used by
 * the resolve worker. It SKIPS the registry build (uses the pre-built reg)
 * AND skips Phase 1b/1c AST scans (those mutate the registry, which would
 * race with other workers reading the shared reg). Accuracy trade-off:
 * file-local type aliases and struct embeddings discovered ONLY by Phase
 * 1b (and not already in defs[] embedded_types/field_defs strings) are
 * missed. In practice the per-file LSP during extract already captures
 * those via the def strings. */
CBMTypeRegistry *cbm_go_build_cross_registry(CBMArena *arena, CBMLSPDef *defs, int def_count) {
    if (!arena)
        return NULL;
    CBMTypeRegistry *reg = (CBMTypeRegistry *)cbm_arena_alloc(arena, sizeof(*reg));
    if (!reg)
        return NULL;
    cbm_registry_init(reg, arena);
    cbm_go_stdlib_register(reg, arena);

    /* Qualified name -> FIRST type index while the registry is built: it is
     * not finalized until the end, so its own lookup scans every type, and the
     * receiver check below plus the field-definition lookup made the build
     * O(types x (methods + structs)) -- 4.4 s single-threaded on the Go corpus,
     * the scaling lane's field-definition lookup x2.9 (waste sanitizer,
     * 2026-09-17). A receiver's placeholder type added before its struct
     * receives the struct's fields as well as the struct's own entry.
     * NULL on allocation failure: the receiver check scans the registry. */
    CBMHashTable *first_type = cbm_ht_create((uint32_t)(def_count / 4 + 1024));
    CBMHashTable *type_qns = go_type_qn_table(arena, defs, def_count);
    CBMHashTable *value_qns = go_value_qn_counts(arena, defs, def_count, "");
    int noted_types = 0;
#define GO_NOTE_NEW_TYPES()                                                        \
    do {                                                                           \
        for (; first_type && noted_types < reg->type_count; noted_types++) {       \
            const char *tqn = reg->types[noted_types].qualified_name;              \
            if (tqn && !cbm_ht_has(first_type, tqn)) {                             \
                cbm_ht_set(first_type, tqn, (void *)(uintptr_t)(noted_types + 1)); \
            }                                                                      \
        }                                                                          \
    } while (0)
    GO_NOTE_NEW_TYPES();

    for (int i = 0; i < def_count; i++) {
        CBMLSPDef *d = &defs[i];
        if (!d->qualified_name || !d->short_name || !d->label)
            continue;
        /* Filter to Go defs only — the all_defs[] array is mixed-language. */
        if (d->lang != CBM_LANG_GO)
            continue;
        /* In the pre-built path every def carries its own def_module_qn
         * (set by cbm_pxc_collect_all_defs). There is no caller module to
         * fall back to — this registry is project-wide, not per-file. */
        const char *def_mod = d->def_module_qn ? d->def_module_qn : "";
        /* The def's declared-type identities, indexed once for its texts. */
        const cbm_type_scope_index_t *scope_ix = cbm_type_scope_index(arena, d->type_scope);

        // Every type-like container (Type/Class/Struct/Interface/Enum/Trait).
        // Struct included so Go structs (now labelled "Struct") register as types.
        if (cbm_label_is_type_like(d->label)) {
            CBMRegisteredType rt;
            memset(&rt, 0, sizeof(rt));
            rt.qualified_name = d->qualified_name; /* borrowed */
            rt.short_name = d->short_name;
            rt.is_interface = d->is_interface || strcmp(d->label, "Interface") == 0;
            /* Embedded types other definitions of the QN differ in promote
             * nothing (go_type_qn_table). */
            rt.embedded_types = go_type_qn_embeds(type_qns, d)
                                    ? go_embedded_qns(arena, d->embedded_types, def_mod, scope_ix)
                                    : NULL;
            if (rt.is_interface && d->method_names_str && d->method_names_str[0]) {
                rt.method_names = split_pipe_strings(arena, d->method_names_str);
            }
            rt.alias_of = go_alias_target_qn(arena, d->alias_target, def_mod);
            /* Fields on this def's own entry, which a lookup after finalize
             * answers with (the last entry of a name). The first entry -- a
             * receiver placeholder when a method came earlier -- keeps them
             * too, for the first-registered readers. A QN of several
             * definitions keeps the fields they agree on (go_type_qn_table). */
            const char *fields = go_type_qn_fields(type_qns, d);
            if (fields && fields[0]) {
                (void)parse_field_defs(arena, fields, def_mod, scope_ix, &rt.field_names,
                                       &rt.field_types);
            }
            /* Embedded types are fields too (Go's selector rule), and a QN of
             * several definitions shadows every field name one declares. */
            go_add_embedded_fields(arena, &rt, d->embedded_types, def_mod, scope_ix,
                                   go_type_qn_embeds(type_qns, d));
            go_add_shadow_fields(arena, &rt, type_qns, d);
            cbm_registry_add_type(reg, rt);
            GO_NOTE_NEW_TYPES();
            uintptr_t at = first_type ? (uintptr_t)cbm_ht_get(first_type, rt.qualified_name) : 0;
            if (rt.field_names && at && (int)at - 1 != reg->type_count - 1) {
                reg->types[at - 1].field_names = rt.field_names;
                reg->types[at - 1].field_types = rt.field_types;
                reg->types[at - 1].fields_unordered = rt.fields_unordered;
            }
        }

        if (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0) {
            CBMRegisteredFunc rf;
            memset(&rf, 0, sizeof(rf));
            rf.qualified_name = d->qualified_name; /* borrowed */
            rf.short_name = d->short_name;
            const CBMType **ret_types = split_pipe_types(arena, d->return_types, def_mod, scope_ix);
            CBMGoLSPSignatureParserContext param_parser_ctx = {def_mod, scope_ix};
            const CBMType **param_types = cbm_type_materialize_signature_params(
                arena, d->signature_param_types, d->signature_param_count,
                cbm_go_lsp_parse_signature_param_text, &param_parser_ctx);
            rf.signature = cbm_type_func(arena, NULL, param_types, ret_types);
            if (strcmp(d->label, "Method") == 0 && d->receiver_type && d->receiver_type[0]) {
                rf.receiver_type = d->receiver_type;
                bool known = first_type ? cbm_ht_has(first_type, rf.receiver_type)
                                        : cbm_registry_lookup_type(reg, rf.receiver_type) != NULL;
                if (!known) {
                    CBMRegisteredType auto_type;
                    memset(&auto_type, 0, sizeof(auto_type));
                    auto_type.qualified_name = rf.receiver_type;
                    const char *dot = strrchr(d->receiver_type, '.');
                    auto_type.short_name = dot ? dot + 1 : rf.receiver_type;
                    cbm_registry_add_type(reg, auto_type);
                    GO_NOTE_NEW_TYPES();
                }
            }
            cbm_registry_add_func(reg, rf);
        }
        go_register_value(reg, arena, d, def_mod, scope_ix, value_qns);
    }
#undef GO_NOTE_NEW_TYPES
    cbm_ht_free(first_type);
    cbm_ht_free(type_qns); /* NULL-safe */
    cbm_ht_free(value_qns);

    cbm_registry_finalize(reg);
    reg->read_only = true; /* seal: shared Tier-2 registry is read-only during resolve */
    return reg;
}

void cbm_run_go_lsp_cross_with_registry(CBMArena *arena, const char *source, int source_len,
                                        const char *module_qn, const char *rel_path,
                                        CBMTypeRegistry *reg, const char **import_names,
                                        const char **import_qns, int import_count,
                                        TSTree *cached_tree, CBMResolvedCallArray *out) {
    if (!source || source_len <= 0 || !reg)
        return;

    TSParser *parser = NULL;
    TSTree *tree = cached_tree;
    bool owns_tree = false;
    if (!tree) {
        parser = ts_parser_new();
        if (!parser)
            return;
        ts_parser_set_language(parser, tree_sitter_go());
        tree = cbm_parse_source(parser, source, (uint32_t)source_len, (TSParseOptions){0});
        owns_tree = true;
        if (!tree) {
            ts_parser_delete(parser);
            return;
        }
    }
    TSNode root = ts_tree_root_node(tree);

    /* Phase 1b/1c (per-file AST mutations on registry) DELIBERATELY SKIPPED —
     * shared registry must stay immutable across parallel workers. */

    GoLSPContext ctx;
    go_lsp_init(&ctx, arena, source, source_len, reg, module_qn, out);
    ctx.rel_path = rel_path;
    for (int i = 0; i < import_count; i++) {
        if (import_names[i] && import_qns[i]) {
            go_lsp_add_import(&ctx, import_names[i], import_qns[i]);
        }
    }
    go_lsp_process_file(&ctx, root);

    if (owns_tree) {
        ts_tree_delete(tree);
        if (parser)
            ts_parser_delete(parser);
    }
}

/* ── Tier 3: AST-walk-free metadata-driven cross-file resolver ────
 *
 * KEY INSIGHT: the per-file LSP during extract ALREADY emits one
 * CBMResolvedCall per call site, with strategy="lsp_unresolved" for
 * calls it couldn't resolve. For those unresolved entries:
 *
 *   * "symbol_not_in_registry" (go_lsp.c:1142) → callee_qn is
 *     "pkg_name.field_name" (literal local import alias)
 *   * "method_not_found" (go_lsp.c:1242) → callee_qn is
 *     "<FullyQualifiedReceiverTypeQN>.<MethodName>" — receiver type
 *     was ALREADY inferred by per-file LSP, just the method wasn't
 *     in the per-file registry (cross-file)
 *   * "function_not_in_registry" (go_lsp.c:1266) → callee_qn is
 *     the bare function name (likely a same-package symbol we
 *     missed, or a cross-file package function used unqualified)
 *   * "unknown_receiver_type" (go_lsp.c:1248) → per-file LSP
 *     couldn't infer the receiver type. Cross-LSP can't either
 *     without re-walking — leave unresolved.
 *
 * So cross-LSP work reduces to:
 *   for each unresolved entry → look up callee_qn (or pkg.x via
 *   import map) in the global registry → emit resolved version
 *   on top. NO TREE-SITTER PARSE. NO AST WALK. Just hash lookups.
 *
 * This is what the user meant: walk the AST ONCE (during extract),
 * capture everything cross-LSP needs as metadata, and let cross-LSP
 * be a pure lookup pass. */
int cbm_go_fast_resolve_qualified_calls(CBMFileResult *result, CBMTypeRegistry *reg,
                                        const char **import_names, const char **import_qns,
                                        int import_count) {
    if (!result || !reg)
        return 0;
    /* Snapshot the count: we append to resolved_calls inside the loop,
     * but only want to scan the original unresolved entries. */
    int initial_count = result->resolved_calls.count;
    int newly_resolved = 0;

    for (int i = 0; i < initial_count; i++) {
        const CBMResolvedCall *uc = &result->resolved_calls.items[i];
        if (!uc->strategy || !uc->callee_qn || !uc->caller_qn)
            continue;
        if (strcmp(uc->strategy, "lsp_unresolved") != 0)
            continue;
        /* unknown_receiver_type means the operand was not an unshadowed import
         * (e.g. a local shadowing an import whose type needs cross-file
         * resolution); lexical_value_not_exact_callable means a local variable
         * shadowed any same-package function. Leave both for the AST walk. */
        if (uc->reason && (strcmp(uc->reason, "unknown_receiver_type") == 0 ||
                           strcmp(uc->reason, "lexical_value_not_exact_callable") == 0))
            continue;

        /* Case 1: callee_qn is already a fully-qualified type/pkg
         * symbol that per-file LSP couldn't find in its local registry
         * but the global registry has. (method_not_found with NAMED
         * receiver, or any other case where callee_qn looks like a
         * full QN). Direct lookup. */
        const CBMRegisteredFunc *f = go_lookup_func_callable(reg, uc->callee_qn);

        /* Case 2: callee_qn is "local_pkg_alias.suffix" — the alias
         * needs translating through the file's import map to get the
         * real module QN. */
        if (!f) {
            const char *dot = strchr(uc->callee_qn, '.');
            if (dot) {
                size_t prefix_len = (size_t)(dot - uc->callee_qn);
                if (prefix_len > 0 && prefix_len < 256) {
                    char prefix[256];
                    memcpy(prefix, uc->callee_qn, prefix_len);
                    prefix[prefix_len] = '\0';
                    const char *suffix = dot + 1;
                    for (int j = 0; j < import_count; j++) {
                        if (import_names[j] && import_qns[j] &&
                            strcmp(prefix, import_names[j]) == 0) {
                            char fq[1024];
                            int n = snprintf(fq, sizeof(fq), "%s.%s", import_qns[j], suffix);
                            if (n > 0 && n < (int)sizeof(fq)) {
                                f = go_lookup_func_callable(reg, fq);
                            }
                            break;
                        }
                    }
                }
            }
        }

        /* Case 3: an unqualified function value from another source file in
         * the same Go package. Go module QNs are directory-based, so this is
         * an exact package-local lookup rather than a project-wide short-name
         * guess. */
        if (!f && !strchr(uc->callee_qn, '.') && result->module_qn) {
            f = go_lookup_callable(reg, result->module_qn, uc->callee_qn);
        }

        if (!f)
            continue;

        /* Emit a resolved entry. cbm_pipeline_find_lsp_resolution
         * picks the highest-confidence match, so the unresolved entry
         * stays (harmless duplicate) but our resolved entry wins. */
        CBMResolvedCall rc = {0};
        rc.caller_qn = uc->caller_qn;
        rc.callee_qn = f->qualified_name; /* borrowed from pipeline arena */
        rc.strategy = "lsp_strategy_cross_file";
        rc.confidence = 0.92f;
        rc.reason = NULL;
        rc.kind = uc->kind;
        rc.site_start_byte = uc->site_start_byte;
        rc.site_end_byte = uc->site_end_byte;
        cbm_resolvedcall_push(&result->resolved_calls, &result->arena, rc);
        newly_resolved++;
    }

    /* Return value mirrors the old contract (count of items still
     * needing the slow path) but is always 0 now — caller should
     * unconditionally skip the slow path for Go. */
    (void)newly_resolved;
    return 0;
}

// --- Batch cross-file LSP ---

void cbm_batch_go_lsp_cross(CBMArena *arena, CBMBatchGoLSPFile *files, int file_count,
                            CBMResolvedCallArray *out) {
    if (!files || file_count <= 0 || !out)
        return;

    for (int f = 0; f < file_count; f++) {
        CBMBatchGoLSPFile *file = &files[f];
        memset(&out[f], 0, sizeof(CBMResolvedCallArray));

        if (!file->source || file->source_len <= 0 || file->def_count <= 0)
            continue;

        // Per-file arena: registry + temp data freed after each file
        CBMArena file_arena;
        cbm_arena_init(&file_arena);

        CBMResolvedCallArray file_out;
        memset(&file_out, 0, sizeof(file_out));

        // Delegate to existing per-file function
        cbm_run_go_lsp_cross(&file_arena, file->source, file->source_len, file->module_qn,
                             file->rel_path, file->defs, file->def_count, file->import_names,
                             file->import_qns, file->import_count, file->cached_tree, &file_out);

        // Copy results to output arena (must outlive per-file arena)
        if (file_out.count > 0) {
            out[f].count = file_out.count;
            out[f].items =
                (CBMResolvedCall *)cbm_arena_alloc(arena, file_out.count * sizeof(CBMResolvedCall));
            for (int j = 0; j < file_out.count; j++) {
                CBMResolvedCall *src = &file_out.items[j];
                CBMResolvedCall *dst = &out[f].items[j];
                memset(dst, 0, sizeof(*dst));
                dst->caller_qn = src->caller_qn ? cbm_arena_strdup(arena, src->caller_qn) : NULL;
                dst->callee_qn = src->callee_qn ? cbm_arena_strdup(arena, src->callee_qn) : NULL;
                dst->strategy = src->strategy ? cbm_arena_strdup(arena, src->strategy) : NULL;
                dst->confidence = src->confidence;
                dst->reason = src->reason ? cbm_arena_strdup(arena, src->reason) : NULL;
                dst->kind = src->kind;
                dst->site_start_byte = src->site_start_byte;
                dst->site_end_byte = src->site_end_byte;
            }
        }

        cbm_arena_destroy(&file_arena);
    }
}
