#include "c_lsp.h"
#include "lsp_node_iter.h"
#include "lsp_work.h"
#include "../helpers.h"
#include "../../../src/foundation/hash_table.h" /* C++ base resolution */
#include "../../../src/foundation/mem_core.h"
#include "../../../src/foundation/str_util.h"
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <ctype.h>
#include <limits.h>

/* Safe kind accessor — returns CBM_TYPE_UNKNOWN for NULL types.
 * Prevents SEGV in c_eval_expr_type_inner on unusual C++ AST shapes. */
static inline CBMTypeKind safe_kind(const CBMType *t) {
    return t ? t->kind : CBM_TYPE_UNKNOWN;
}

#ifdef CBM_ENABLE_TEST_SEAMS
static _Thread_local int c_test_memo_allocations_left = -1;
static _Thread_local bool c_test_depth_failure;
void cbm_c_lsp_test_depth_fail(bool enabled) {
    c_test_depth_failure = enabled;
}
static _Thread_local uint32_t c_test_walks;
uint32_t cbm_c_lsp_test_walks_take(void) {
    uint32_t walks = c_test_walks;
    c_test_walks = 0;
    return walks;
}
void cbm_c_lsp_test_memo_fail_after(int successful_allocations) {
    c_test_memo_allocations_left = successful_allocations;
}
#endif

static void c_memo_test_stage(CLSPContext *ctx, const char *stage) {
#ifdef CBM_ENABLE_TEST_SEAMS
    c_test_walks++;
    const char *depth_stage = getenv("CBM_TEST_C_LSP_DEPTH_FAIL_STAGE");
    if (depth_stage && strcmp(depth_stage, stage) == 0)
        ctx->eval_depth = 257;
    const char *fail_stage = getenv("CBM_TEST_C_LSP_MEMO_FAIL_STAGE");
    if (fail_stage && strcmp(fail_stage, stage) == 0)
        ctx->test_memo_allocations_left = 0;
#else
    (void)ctx;
    (void)stage;
#endif
}

void cbm_c_lsp_record_failure(CBMFileResult *result, CBMLSPStatus status) {
    result->has_error = true;
    result->lsp_skipped = true;
    /* Static lifetime keeps the reason available even when the arena is full.
     * Result compaction/spilling copies strings, including non-arena strings. */
    result->error_msg =
        status == CBM_LSP_DEPTH_EXCEEDED ? CBM_C_LSP_DEPTH_ERROR : CBM_C_LSP_MEMO_ERROR;
}

// Forward declarations
static void c_resolve_calls_in_node(CLSPContext *ctx, TSNode node);
static void c_emit_resolved_call(CLSPContext *ctx, const char *callee_qn, const char *strategy,
                                 float confidence);
static void c_emit_unresolved_call(CLSPContext *ctx, const char *expr_text, const char *reason);
static const CBMType *c_lookup_field_type(CLSPContext *ctx, const char *type_qn,
                                          const char *field_name, int depth);
static const CBMRegisteredType *c_resolve_field_owner_type(CLSPContext *ctx, const char *type_qn);
static const CBMRegisteredType *c_member_owner(CLSPContext *ctx, const char *type_qn,
                                               const char *name, int depth);
static void c_process_function(CLSPContext *ctx, TSNode func_node);
static bool c_process_configured_test_body(CLSPContext *ctx, TSNode scope);
static void c_process_namespace(CLSPContext *ctx, TSNode ns_node);
static void c_process_class(CLSPContext *ctx, TSNode class_node);
static void c_process_body_child(CLSPContext *ctx, TSNode child);
static const char *type_to_qn(const CBMType *t);
const CBMType *c_simplify_type(CLSPContext *ctx, const CBMType *t, bool unwrap_pointer);
const CBMType *c_eval_expr_type(CLSPContext *ctx, TSNode node);

// External tree-sitter language functions (defined in grammar_*.c)
extern const TSLanguage *tree_sitter_c(void);
extern const TSLanguage *tree_sitter_cpp(void);

// --- Smart pointer names for deref ---
static bool c_smart_ptr_name(const char *name) {
    const char *short_name = name ? strrchr(name, '.') : NULL;
    short_name = short_name ? short_name + 1 : name;
    return short_name &&
           (strcmp(short_name, "unique_ptr") == 0 || strcmp(short_name, "shared_ptr") == 0 ||
            strcmp(short_name, "weak_ptr") == 0 || strcmp(short_name, "auto_ptr") == 0 ||
            strcmp(short_name, "scoped_ptr") == 0);
}

// Checks suffix: "std.shared_ptr", "test.main.std.shared_ptr" both match
static bool is_smart_ptr(const char *name) {
    return c_smart_ptr_name(name) && (strstr(name, "std") != NULL || strstr(name, "boost") != NULL);
}

/* What a smart pointer points to, NULL for another type. A project that wraps
 * `std::unique_ptr` in a class of that name writes what its operators return in terms of
 * the wrapped class. */
static const CBMType *c_smart_pointee(const CBMType *t) {
    return c_smart_ptr_name(t->data.template_type.template_name) &&
                   t->data.template_type.arg_count > 0
               ? t->data.template_type.template_args[0]
               : NULL;
}

// --- Helper: get node text ---
static char *c_node_text(CLSPContext *ctx, TSNode node) {
    return cbm_node_text(ctx->arena, node, ctx->source);
}

// --- Initialization ---

void c_lsp_init(CLSPContext *ctx, CBMArena *arena, const char *source, int source_len,
                const CBMTypeRegistry *registry, const char *module_qn, bool cpp_mode,
                CBMResolvedCallArray *out) {
    memset(ctx, 0, sizeof(CLSPContext));
#ifdef CBM_ENABLE_TEST_SEAMS
    ctx->test_memo_allocations_left = c_test_memo_allocations_left;
    if (c_test_depth_failure)
        ctx->eval_depth = 257;
#endif
    ctx->arena = arena;
    ctx->source = source;
    ctx->source_len = source_len;
    ctx->registry = registry;
    ctx->registry_head = (CBMTypeRegistry *)registry;
    ctx->module_qn = module_qn;
    ctx->module_qn_len = module_qn ? strlen(module_qn) : 0;
    ctx->enclosing_func_qn = module_qn;
    ctx->cpp_mode = cpp_mode;
    ctx->resolved_calls = out;
    ctx->source_origin = CBM_SOURCE_ORIGIN_RAW;
    ctx->current_scope = cbm_scope_push(arena, NULL);

    const char *debug_env = getenv("CBM_LSP_DEBUG");
    ctx->debug = (debug_env && debug_env[0]);
}

void c_lsp_add_include(CLSPContext *ctx, const char *header_path, const char *ns_qn) {
    if (ctx->include_count % 32 == 0) {
        int new_cap = ctx->include_count + 32;
        const char **new_paths =
            (const char **)cbm_arena_alloc(ctx->arena, (new_cap + 1) * sizeof(const char *));
        const char **new_qns =
            (const char **)cbm_arena_alloc(ctx->arena, (new_cap + 1) * sizeof(const char *));
        if (!new_paths || !new_qns)
            return;
        if (ctx->include_paths && ctx->include_count > 0) {
            memcpy(new_paths, ctx->include_paths, ctx->include_count * sizeof(const char *));
            memcpy(new_qns, ctx->include_ns_qns, ctx->include_count * sizeof(const char *));
        }
        ctx->include_paths = new_paths;
        ctx->include_ns_qns = new_qns;
    }
    ctx->include_paths[ctx->include_count] = cbm_arena_strdup(ctx->arena, header_path);
    ctx->include_ns_qns[ctx->include_count] = cbm_arena_strdup(ctx->arena, ns_qn);
    ctx->include_count++;
}

// --- Helper: add using namespace ---
static void c_add_using_namespace(CLSPContext *ctx, const char *ns_qn) {
    if (ctx->using_ns_count >= ctx->using_ns_cap) {
        int new_cap = ctx->using_ns_cap == 0 ? 16 : ctx->using_ns_cap * 2;
        const char **new_arr =
            (const char **)cbm_arena_alloc(ctx->arena, new_cap * sizeof(const char *));
        if (!new_arr)
            return;
        if (ctx->using_namespaces && ctx->using_ns_count > 0)
            memcpy(new_arr, ctx->using_namespaces, ctx->using_ns_count * sizeof(const char *));
        ctx->using_namespaces = new_arr;
        ctx->using_ns_cap = new_cap;
    }
    ctx->using_namespaces[ctx->using_ns_count++] = cbm_arena_strdup(ctx->arena, ns_qn);
}

// --- Helper: add using declaration ---
static void c_add_using_decl(CLSPContext *ctx, const char *short_name, const char *full_qn) {
    if (ctx->using_decl_count >= ctx->using_decl_cap) {
        int new_cap = ctx->using_decl_cap == 0 ? 16 : ctx->using_decl_cap * 2;
        const char **new_names =
            (const char **)cbm_arena_alloc(ctx->arena, new_cap * sizeof(const char *));
        const char **new_qns =
            (const char **)cbm_arena_alloc(ctx->arena, new_cap * sizeof(const char *));
        if (!new_names || !new_qns)
            return;
        if (ctx->using_decl_names && ctx->using_decl_count > 0) {
            memcpy(new_names, ctx->using_decl_names, ctx->using_decl_count * sizeof(const char *));
            memcpy(new_qns, ctx->using_decl_qns, ctx->using_decl_count * sizeof(const char *));
        }
        ctx->using_decl_names = new_names;
        ctx->using_decl_qns = new_qns;
        ctx->using_decl_cap = new_cap;
    }
    ctx->using_decl_names[ctx->using_decl_count] = cbm_arena_strdup(ctx->arena, short_name);
    ctx->using_decl_qns[ctx->using_decl_count] = cbm_arena_strdup(ctx->arena, full_qn);
    ctx->using_decl_count++;
}

// --- Helper: add namespace alias ---
static void c_add_ns_alias(CLSPContext *ctx, const char *alias, const char *full_qn) {
    if (ctx->ns_alias_count >= ctx->ns_alias_cap) {
        int new_cap = ctx->ns_alias_cap == 0 ? 8 : ctx->ns_alias_cap * 2;
        const char **new_names =
            (const char **)cbm_arena_alloc(ctx->arena, new_cap * sizeof(const char *));
        const char **new_qns =
            (const char **)cbm_arena_alloc(ctx->arena, new_cap * sizeof(const char *));
        if (!new_names || !new_qns)
            return;
        if (ctx->ns_alias_names && ctx->ns_alias_count > 0) {
            memcpy(new_names, ctx->ns_alias_names, ctx->ns_alias_count * sizeof(const char *));
            memcpy(new_qns, ctx->ns_alias_qns, ctx->ns_alias_count * sizeof(const char *));
        }
        ctx->ns_alias_names = new_names;
        ctx->ns_alias_qns = new_qns;
        ctx->ns_alias_cap = new_cap;
    }
    ctx->ns_alias_names[ctx->ns_alias_count] = cbm_arena_strdup(ctx->arena, alias);
    ctx->ns_alias_qns[ctx->ns_alias_count] = cbm_arena_strdup(ctx->arena, full_qn);
    ctx->ns_alias_count++;
}

// --- Helper: track function pointer target ---
static void c_add_fp_target(CLSPContext *ctx, const char *var_name, const char *target_qn) {
    if (ctx->fp_count >= ctx->fp_cap) {
        int new_cap = ctx->fp_cap == 0 ? 16 : ctx->fp_cap * 2;
        const char **new_names =
            (const char **)cbm_arena_alloc(ctx->arena, new_cap * sizeof(const char *));
        const char **new_qns =
            (const char **)cbm_arena_alloc(ctx->arena, new_cap * sizeof(const char *));
        const CBMScope **new_scopes =
            (const CBMScope **)cbm_arena_alloc(ctx->arena, new_cap * sizeof(const CBMScope *));
        if (!new_names || !new_qns || !new_scopes)
            return;
        if (ctx->fp_var_names && ctx->fp_count > 0) {
            memcpy(new_names, ctx->fp_var_names, ctx->fp_count * sizeof(const char *));
            memcpy(new_qns, ctx->fp_target_qns, ctx->fp_count * sizeof(const char *));
            memcpy(new_scopes, ctx->fp_binding_scopes, ctx->fp_count * sizeof(const CBMScope *));
        }
        ctx->fp_var_names = new_names;
        ctx->fp_target_qns = new_qns;
        ctx->fp_binding_scopes = new_scopes;
        ctx->fp_cap = new_cap;
    }
    ctx->fp_var_names[ctx->fp_count] = cbm_arena_strdup(ctx->arena, var_name);
    ctx->fp_target_qns[ctx->fp_count] = target_qn ? cbm_arena_strdup(ctx->arena, target_qn) : NULL;
    ctx->fp_binding_scopes[ctx->fp_count] = ctx->current_scope;
    ctx->fp_count++;
}

static bool c_scope_declares_name(const CBMScope *scope, const char *var_name) {
    if (!scope || !var_name) {
        return false;
    }
    return cbm_scope_lookup_local(scope, var_name) != NULL;
}

/* Return the exact fp-state entry for the nearest lexical declaration. An
 * ordinary declaration in an intervening scope blocks an outer fp target even
 * though it has no fp-state entry of its own. */
static int c_find_fp_binding_index(CLSPContext *ctx, const char *var_name) {
    if (!ctx || !var_name) {
        return -1;
    }
    for (int i = ctx->fp_count - 1; i >= 0; i--) {
        if (!ctx->fp_var_names[i] || strcmp(ctx->fp_var_names[i], var_name) != 0) {
            continue;
        }
        const CBMScope *binding_scope = ctx->fp_binding_scopes[i];
        for (const CBMScope *scope = ctx->current_scope; scope; scope = scope->parent) {
            if (scope == binding_scope) {
                return i;
            }
            if (c_scope_declares_name(scope, var_name)) {
                return -1;
            }
        }
    }
    return -1;
}

// Look up an exact target; NULL also represents a present but ambiguous binding.
static const char *c_lookup_fp_target(CLSPContext *ctx, const char *var_name) {
    int index = c_find_fp_binding_index(ctx, var_name);
    return index >= 0 ? ctx->fp_target_qns[index] : NULL;
}

// Reassignment updates the nearest visible fp binding. `target_qn == NULL`
// records an explicit unknown state rather than leaking the previous target.
static void c_update_fp_target(CLSPContext *ctx, const char *var_name, const char *target_qn) {
    if (!ctx || !var_name)
        return;
    int index = c_find_fp_binding_index(ctx, var_name);
    if (index >= 0) {
        ctx->fp_target_qns[index] = target_qn ? cbm_arena_strdup(ctx->arena, target_qn) : NULL;
    }
}

// --- Helper: extract function name from DLL/dynamic resolver call ---
// Heuristic: if an expression is a call (possibly cast-wrapped) with a string
// literal argument, the string is likely an external function name being resolved
// dynamically (GetProcAddress, dlsym, or custom resolver).
// Returns the function name string (without quotes), or NULL.
// Sets *out_has_cast to true if the expression was wrapped in a cast.
static const char *c_extract_dll_resolve_name(CLSPContext *ctx, TSNode expr, bool *out_has_cast) {
    if (ts_node_is_null(expr))
        return NULL;
    *out_has_cast = false;

    // Unwrap cast expressions to find inner call
    TSNode inner = expr;
    const char *ik = ts_node_type(inner);
    for (int unwrap_depth = 0; unwrap_depth < 8; unwrap_depth++) {
        // Standard cast nodes: (Type)expr, static_cast<T>(expr) etc.
        if (strcmp(ik, "cast_expression") == 0 || strcmp(ik, "static_cast_expression") == 0 ||
            strcmp(ik, "reinterpret_cast_expression") == 0 ||
            strcmp(ik, "dynamic_cast_expression") == 0 ||
            strcmp(ik, "const_cast_expression") == 0) {
            *out_has_cast = true;
            uint32_t nc = ts_node_named_child_count(inner);
            if (nc == 0)
                return NULL;
            inner = ts_node_named_child(inner, nc - 1);
            if (ts_node_is_null(inner))
                return NULL;
            ik = ts_node_type(inner);
            continue;
        }
        // C++ named casts may parse as call_expression with template_function:
        // static_cast<T>(expr) → call_expression(template_function("static_cast",<T>), (expr))
        if (strcmp(ik, "call_expression") == 0) {
            TSNode fn = ts_node_child_by_field_name(inner, "function", 8);
            if (!ts_node_is_null(fn)) {
                char *fname = NULL;
                const char *fk = ts_node_type(fn);
                if (strcmp(fk, "template_function") == 0) {
                    TSNode nn = ts_node_child_by_field_name(fn, "name", 4);
                    if (!ts_node_is_null(nn))
                        fname = c_node_text(ctx, nn);
                } else if (strcmp(fk, "identifier") == 0) {
                    fname = c_node_text(ctx, fn);
                }
                if (fname &&
                    (strcmp(fname, "static_cast") == 0 || strcmp(fname, "reinterpret_cast") == 0 ||
                     strcmp(fname, "dynamic_cast") == 0 || strcmp(fname, "const_cast") == 0)) {
                    *out_has_cast = true;
                    TSNode cargs = ts_node_child_by_field_name(inner, "arguments", 9);
                    if (!ts_node_is_null(cargs) && ts_node_named_child_count(cargs) > 0) {
                        inner = ts_node_named_child(cargs, 0);
                        if (ts_node_is_null(inner))
                            return NULL;
                        ik = ts_node_type(inner);
                        continue;
                    }
                    return NULL;
                }
            }
        }
        break;
    }

    // Must be a call_expression
    if (strcmp(ik, "call_expression") != 0)
        return NULL;

    // Scan call arguments for a string literal
    TSNode args = ts_node_child_by_field_name(inner, "arguments", 9);
    if (ts_node_is_null(args))
        return NULL;

    uint32_t anc = ts_node_named_child_count(args);
    for (uint32_t i = 0; i < anc; i++) {
        TSNode arg = ts_node_named_child(args, i);
        if (ts_node_is_null(arg))
            continue;
        const char *ak = ts_node_type(arg);
        if (strcmp(ak, "string_literal") != 0 && strcmp(ak, "raw_string_literal") != 0)
            continue;
        char *text = c_node_text(ctx, arg);
        if (!text)
            continue;
        size_t len = strlen(text);
        if (len < 2 || text[0] != '"' || text[len - 1] != '"')
            continue;
        char *name = cbm_arena_strndup(ctx->arena, text + 1, len - 2);
        if (!name || !name[0])
            continue;
        // Validate: function names are identifiers (no spaces, path separators, dots)
        bool valid = true;
        for (const char *p = name; *p; p++) {
            if (*p == ' ' || *p == '/' || *p == '\\' || *p == '.') {
                valid = false;
                break;
            }
        }
        if (valid)
            return name;
    }
    return NULL;
}

// --- Helper: pending template calls (member calls on TYPE_PARAM inside templates) ---
static void c_add_pending_template_call(CLSPContext *ctx, const char *func_qn,
                                        const char *type_param, const char *method_name,
                                        int arg_count) {
    if (!func_qn || !type_param || !method_name)
        return;
    if (ctx->pending_tc_count >= ctx->pending_tc_cap) {
        int new_cap = ctx->pending_tc_cap == 0 ? 16 : ctx->pending_tc_cap * 2;
        size_t sz = new_cap * sizeof(ctx->pending_template_calls[0]);
        void *new_arr = cbm_arena_alloc(ctx->arena, sz);
        if (!new_arr)
            return;
        if (ctx->pending_template_calls && ctx->pending_tc_count > 0)
            memcpy(new_arr, ctx->pending_template_calls,
                   ctx->pending_tc_count * sizeof(ctx->pending_template_calls[0]));
        ctx->pending_template_calls = new_arr;
        ctx->pending_tc_cap = new_cap;
    }
    const char *func_qn_copy = cbm_arena_strdup(ctx->arena, func_qn);
    const char *type_param_copy = cbm_arena_strdup(ctx->arena, type_param);
    const char *method_name_copy = cbm_arena_strdup(ctx->arena, method_name);
    if (!func_qn_copy || !type_param_copy || !method_name_copy)
        return;

    int i = ctx->pending_tc_count++;
    ctx->pending_template_calls[i].func_qn = func_qn_copy;
    ctx->pending_template_calls[i].type_param = type_param_copy;
    ctx->pending_template_calls[i].method_name = method_name_copy;
    ctx->pending_template_calls[i].arg_count = arg_count;
}

// Resolve pending template calls for a function being called with known arg types.
// Deduces type params from call-site args and resolves stored method calls.
static void c_resolve_pending_template_calls(CLSPContext *ctx, const CBMRegisteredFunc *callee,
                                             const CBMType **call_arg_types, int call_arg_count) {
    if (!callee || !callee->type_param_names || !call_arg_types)
        return;

    // Build type param → concrete type mapping from call-site arguments
    const char **tpn = callee->type_param_names;
    const CBMType *param_map[8] = {0};
    int tpn_count = 0;
    while (tpn[tpn_count] && tpn_count < 8)
        tpn_count++;

    // Match call arg types against function param types to deduce type params.
    // The call site may contain more arguments than the parsed function signature
    // knows about (invalid code, macros, variadic calls, or parser recovery).  The
    // signature arrays are NULL-terminated, so never index past the sentinel.
    if (callee->signature && callee->signature->kind == CBM_TYPE_FUNC &&
        callee->signature->data.func.param_types) {
        int formal_count = 0;
        while (callee->signature->data.func.param_types[formal_count])
            formal_count++;
        int limit = call_arg_count < formal_count ? call_arg_count : formal_count;
        for (int i = 0; i < limit; i++) {
            const CBMType *formal = callee->signature->data.func.param_types[i];
            if (!formal || !call_arg_types[i])
                continue;
            // Unwrap references/pointers
            while (formal &&
                   (formal->kind == CBM_TYPE_REFERENCE || formal->kind == CBM_TYPE_RVALUE_REF ||
                    formal->kind == CBM_TYPE_POINTER)) {
                formal = (formal->kind == CBM_TYPE_POINTER) ? formal->data.pointer.elem
                                                            : formal->data.reference.elem;
            }
            if (formal && formal->kind == CBM_TYPE_TYPE_PARAM) {
                for (int j = 0; j < tpn_count; j++) {
                    if (strcmp(tpn[j], formal->data.type_param.name) == 0) {
                        const CBMType *arg = call_arg_types[i];
                        arg = c_simplify_type(ctx, arg, false);
                        param_map[j] = arg;
                    }
                }
            }
        }
    }

    // Resolve pending calls for this function — emit with template func as caller
    const char *saved_func_qn = ctx->enclosing_func_qn;
    ctx->enclosing_func_qn = callee->qualified_name;
    for (int i = 0; i < ctx->pending_tc_count; i++) {
        if (!ctx->pending_template_calls[i].func_qn || !ctx->pending_template_calls[i].type_param ||
            !ctx->pending_template_calls[i].method_name)
            continue;
        if (strcmp(ctx->pending_template_calls[i].func_qn, callee->qualified_name) != 0)
            continue;
        const char *tp = ctx->pending_template_calls[i].type_param;
        const char *method = ctx->pending_template_calls[i].method_name;

        // Find which type param this is
        for (int j = 0; j < tpn_count; j++) {
            if (strcmp(tpn[j], tp) != 0 || !param_map[j])
                continue;
            const char *concrete_qn = type_to_qn(param_map[j]);
            if (!concrete_qn)
                continue;
            // Look up the method on the concrete type
            const CBMRegisteredFunc *m = c_lookup_call_target(ctx, concrete_qn, method);
            if (m) {
                c_emit_resolved_call(ctx, m->qualified_name, "lsp_template_instantiation", 0.90f);
            }
            break;
        }
    }
    ctx->enclosing_func_qn = saved_func_qn;
}

// --- Helper: extract call argument types for overload scoring ---
static const CBMType **c_extract_call_arg_types(CLSPContext *ctx, TSNode call_node,
                                                int *out_count) {
    TSNode args = ts_node_child_by_field_name(call_node, "arguments", 9);
    if (ts_node_is_null(args)) {
        *out_count = 0;
        return NULL;
    }
    uint32_t nc = ts_node_named_child_count(args);
    if (nc == 0) {
        *out_count = 0;
        return NULL;
    }
    const CBMType **types =
        (const CBMType **)cbm_arena_alloc(ctx->arena, (nc + 1) * sizeof(const CBMType *));
    if (!types) {
        *out_count = 0;
        return NULL;
    }
    int count = 0;
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_named_child(args, i);
        if (!ts_node_is_null(child)) {
            types[count++] = c_eval_expr_type(ctx, child);
        }
    }
    types[count] = NULL;
    *out_count = count;
    return types;
}

// --- Helper: parse template parameter defaults ---
static void c_parse_template_params(CLSPContext *ctx, TSNode template_decl) {
    TSNode params = ts_node_child_by_field_name(template_decl, "parameters", 10);
    if (ts_node_is_null(params))
        return;

    ctx->template_param_count = 0;
    uint32_t nc = ts_node_named_child_count(params);
    if (nc == 0)
        return;

    const char **names =
        (const char **)cbm_arena_alloc(ctx->arena, (nc + 1) * sizeof(const char *));
    const CBMType **defaults =
        (const CBMType **)cbm_arena_alloc(ctx->arena, (nc + 1) * sizeof(const CBMType *));
    if (!names || !defaults)
        return;

    int idx = 0;
    for (uint32_t i = 0; i < nc && idx < 16; i++) {
        TSNode param = ts_node_named_child(params, i);
        if (ts_node_is_null(param))
            continue;
        const char *pk = ts_node_type(param);

        // type_parameter_declaration: template<class T = int>
        // optional_type_parameter_declaration: template<class T = Default>
        if (strcmp(pk, "type_parameter_declaration") == 0 ||
            strcmp(pk, "optional_type_parameter_declaration") == 0) {
            // Get parameter name
            TSNode name_node = ts_node_child_by_field_name(param, "name", 4);
            if (ts_node_is_null(name_node)) {
                // Some grammars put the identifier as a direct child
                name_node = cbm_type_param_child_name(param);
            }

            char *pname = NULL;
            if (!ts_node_is_null(name_node))
                pname = c_node_text(ctx, name_node);
            if (!pname)
                pname = cbm_arena_sprintf(ctx->arena, "T%d", idx);

            names[idx] = pname;

            // Get default type
            TSNode default_node = ts_node_child_by_field_name(param, "default_type", 12);
            if (ts_node_is_null(default_node)) {
                // Try "default_value" field
                default_node = ts_node_child_by_field_name(param, "default", 7);
            }
            if (!ts_node_is_null(default_node)) {
                defaults[idx] = c_parse_type_node(ctx, default_node);
            } else {
                defaults[idx] = NULL;
            }
            idx++;
        }
    }

    names[idx] = NULL;
    defaults[idx] = NULL;
    ctx->template_param_names = names;
    ctx->template_param_defaults = defaults;
    ctx->template_param_count = idx;
}

// Resolve a template type parameter using defaults from current template scope
static const CBMType *c_resolve_template_param(CLSPContext *ctx, const char *param_name) {
    if (!param_name || !ctx->template_param_names)
        return NULL;
    for (int i = 0; i < ctx->template_param_count; i++) {
        if (ctx->template_param_names[i] && strcmp(ctx->template_param_names[i], param_name) == 0) {
            return ctx->template_param_defaults[i]; // may be NULL if no default
        }
    }
    return NULL;
}

// --- Helper: resolve namespace alias ---
static const char *c_resolve_ns_alias(CLSPContext *ctx, const char *name) {
    for (int i = 0; i < ctx->ns_alias_count; i++) {
        if (strcmp(ctx->ns_alias_names[i], name) == 0)
            return ctx->ns_alias_qns[i];
    }
    return NULL;
}

// --- C/C++ builtin check ---
static bool is_c_builtin_type(const char *name) {
    static const char *builtins[] = {
        "int",     "char",     "short",    "long",      "float",    "double",    "void",
        "bool",    "size_t",   "ssize_t",  "ptrdiff_t", "intptr_t", "uintptr_t", "int8_t",
        "int16_t", "int32_t",  "int64_t",  "uint8_t",   "uint16_t", "uint32_t",  "uint64_t",
        "wchar_t", "char16_t", "char32_t", "char8_t",   "unsigned", "signed",    NULL};
    for (const char **b = builtins; *b; b++) {
        if (strcmp(name, *b) == 0)
            return true;
    }
    return false;
}

static bool is_c_builtin_func(const char *name) {
    // C stdlib functions are registered in the registry, not hardcoded here.
    // But we skip certain compiler builtins that should not generate CALLS edges.
    static const char *skip[] = {"__builtin_expect",
                                 "__builtin_unreachable",
                                 "__builtin_offsetof",
                                 "__builtin_va_start",
                                 "__builtin_va_end",
                                 "__builtin_va_arg",
                                 "sizeof",
                                 "alignof",
                                 "_Alignof",
                                 "typeof",
                                 "decltype",
                                 "static_assert",
                                 "_Static_assert",
                                 NULL};
    for (const char **b = skip; *b; b++) {
        if (strcmp(name, *b) == 0)
            return true;
    }
    return false;
}

// --- Qualified name construction ---

// Build a qualified name from a namespace-qualified identifier.
// Converts "::" to "." for our QN format.
// Inline ABI namespaces to strip during QN construction.
// Only ABI-internal segments, NOT __detail (contains internal types).
static bool is_inline_abi_ns(const char *seg, size_t seg_len) {
    return (seg_len == 3 && memcmp(seg, "__1", 3) == 0) ||
           (seg_len == 7 && memcmp(seg, "__cxx11", 7) == 0) ||
           (seg_len == 9 && memcmp(seg, "__gnu_cxx", 9) == 0);
}

static const char *c_build_qn(CLSPContext *ctx, const char *text) {
    if (!text)
        return NULL;
    // Replace :: with . and strip inline ABI namespaces
    size_t len = strlen(text);
    char *buf = (char *)cbm_arena_alloc(ctx->arena, len + 1);
    if (!buf)
        return text;
    size_t j = 0;
    for (size_t i = 0; i < len; i++) {
        if (text[i] == ':' && i + 1 < len && text[i + 1] == ':') {
            // Peek at next segment to check for inline ABI namespace
            size_t seg_start = i + 2;
            size_t seg_end = seg_start;
            while (seg_end < len && text[seg_end] != ':')
                seg_end++;
            size_t seg_len = seg_end - seg_start;
            if (seg_len > 0 && is_inline_abi_ns(text + seg_start, seg_len) && seg_end + 1 < len &&
                text[seg_end] == ':' && text[seg_end + 1] == ':') {
                // Skip ABI ns + its trailing ::
                i = seg_end + 1; // loop increments to seg_end+2 = after "::"
                // Don't emit a dot — we're removing this segment
                continue;
            }
            buf[j++] = '.';
            i++; // skip second ':'
        } else {
            buf[j++] = text[i];
        }
    }
    buf[j] = '\0';
    return buf;
}

// --- Name lookup (C++ multi-scope resolution) ---

// Look up a name following C++ name resolution order:
// 1. Current scope chain
// 2. Using declarations
// 3. Enclosing class (implicit this)
// 4. Using namespaces
// 5. Current namespace
// 6. Module scope
static const char *c_resolve_name(CLSPContext *ctx, const char *name) {
    if (!name)
        return NULL;

    // 1. Scope lookup
    const CBMType *t = cbm_scope_lookup(ctx->current_scope, name);
    if (!cbm_type_is_unknown(t))
        return NULL; // found in scope, not a function

    // 2. Using declarations
    for (int i = 0; i < ctx->using_decl_count; i++) {
        if (strcmp(ctx->using_decl_names[i], name) == 0)
            return ctx->using_decl_qns[i];
    }

    // 3. Enclosing class (implicit this)
    if (ctx->enclosing_class_qn) {
        const CBMRegisteredFunc *f =
            cbm_registry_lookup_method(ctx->registry, ctx->enclosing_class_qn, name);
        if (f)
            return f->qualified_name;
    }

    // 4. Using namespaces
    for (int i = 0; i < ctx->using_ns_count; i++) {
        const CBMRegisteredFunc *f =
            cbm_registry_lookup_symbol(ctx->registry, ctx->using_namespaces[i], name);
        if (f)
            return f->qualified_name;
    }

    // 5. Current namespace + parent namespaces
    if (ctx->current_namespace) {
        const char *ns = ctx->current_namespace;
        while (ns && ns[0]) {
            const CBMRegisteredFunc *f = cbm_registry_lookup_symbol(ctx->registry, ns, name);
            if (f)
                return f->qualified_name;
            // Walk up: "a.b.c" -> "a.b" -> "a"
            const char *dot = strrchr(ns, '.');
            if (!dot)
                break;
            char *parent = (char *)cbm_arena_alloc(ctx->arena, (size_t)(dot - ns) + 1);
            if (!parent)
                break;
            memcpy(parent, ns, (size_t)(dot - ns));
            parent[dot - ns] = '\0';
            ns = parent;
        }
    }

    // 6. Module scope
    if (ctx->module_qn) {
        const CBMRegisteredFunc *f =
            cbm_registry_lookup_symbol(ctx->registry, ctx->module_qn, name);
        if (f)
            return f->qualified_name;
    }

    // 7. Global scope (no prefix — C stdlib functions)
    const CBMRegisteredFunc *f = cbm_registry_lookup_func(ctx->registry, name);
    if (f)
        return f->qualified_name;

    return NULL;
}

// --- ADL (Argument-Dependent Lookup) ---
// Extract the namespace from a qualified name: "std.vector" → "std", "boost.asio.ip" → "boost.asio"
static const char *extract_namespace_from_qn(CBMArena *arena, const char *qn) {
    if (!qn)
        return NULL;
    const char *dot = strrchr(qn, '.');
    if (!dot || dot == qn)
        return NULL;
    size_t len = (size_t)(dot - qn);
    char *ns = (char *)cbm_arena_alloc(arena, len + 1);
    if (!ns)
        return NULL;
    memcpy(ns, qn, len);
    ns[len] = '\0';
    return ns;
}

// ADL: resolve unqualified function call by searching namespaces of argument types.
// E.g., swap(a, b) where a is std::string → look up std::swap.
static const char *c_adl_resolve(CLSPContext *ctx, const char *name, TSNode call_node) {
    if (!ctx->cpp_mode || !name)
        return NULL;

    TSNode args = ts_node_child_by_field_name(call_node, "arguments", 9);
    if (ts_node_is_null(args))
        return NULL;

    uint32_t nc = ts_node_named_child_count(args);
    if (nc == 0)
        return NULL;

    // Collect unique namespace QNs from argument types (max 8 to bound work)
    const char *namespaces[8];
    int ns_count = 0;

    for (uint32_t i = 0; i < nc && ns_count < 8; i++) {
        TSNode arg = ts_node_named_child(args, i);
        if (ts_node_is_null(arg))
            continue;

        const CBMType *arg_type = c_eval_expr_type(ctx, arg);
        const char *qn = type_to_qn(c_simplify_type(ctx, arg_type, false));
        if (!qn)
            continue;

        const char *ns = extract_namespace_from_qn(ctx->arena, qn);
        if (!ns)
            continue;

        // Deduplicate
        bool dup = false;
        for (int j = 0; j < ns_count; j++) {
            if (strcmp(namespaces[j], ns) == 0) {
                dup = true;
                break;
            }
        }
        if (!dup)
            namespaces[ns_count++] = ns;
    }

    // Try each namespace, then the module-prefixed form of it. An argument type
    // written as `ns::Data` evaluates to the namespace QN `ns`, but the function
    // is registered under the module-qualified `<module>.ns.serialize`; without
    // the module-prefixed retry the namespace-scoped overload is never found.
    for (int i = 0; i < ns_count; i++) {
        const CBMRegisteredFunc *f = cbm_registry_lookup_symbol(ctx->registry, namespaces[i], name);
        if (!f && ctx->module_qn) {
            const char *prefixed =
                cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, namespaces[i]);
            f = cbm_registry_lookup_symbol(ctx->registry, prefixed, name);
        }
        if (f)
            return f->qualified_name;
    }

    return NULL;
}

// Resolve a name to a function QN via registry only (skips scope check).
// Used for function pointer target resolution where the name IS in scope
// as a function definition but we need the registry QN, not NULL.
static const char *c_resolve_name_to_func_qn(CLSPContext *ctx, const char *name) {
    if (!name)
        return NULL;

    // Using declarations
    for (int i = 0; i < ctx->using_decl_count; i++) {
        if (strcmp(ctx->using_decl_names[i], name) == 0)
            return ctx->using_decl_qns[i];
    }

    // Enclosing class
    if (ctx->enclosing_class_qn) {
        const CBMRegisteredFunc *f =
            cbm_registry_lookup_method(ctx->registry, ctx->enclosing_class_qn, name);
        if (f)
            return f->qualified_name;
    }

    // Using namespaces
    for (int i = 0; i < ctx->using_ns_count; i++) {
        const CBMRegisteredFunc *f =
            cbm_registry_lookup_symbol(ctx->registry, ctx->using_namespaces[i], name);
        if (f)
            return f->qualified_name;
    }

    // Current namespace + parents
    if (ctx->current_namespace) {
        const char *ns = ctx->current_namespace;
        while (ns && ns[0]) {
            const CBMRegisteredFunc *f = cbm_registry_lookup_symbol(ctx->registry, ns, name);
            if (f)
                return f->qualified_name;
            const char *dot = strrchr(ns, '.');
            if (!dot)
                break;
            char *parent = (char *)cbm_arena_alloc(ctx->arena, (size_t)(dot - ns) + 1);
            if (!parent)
                break;
            memcpy(parent, ns, (size_t)(dot - ns));
            parent[dot - ns] = '\0';
            ns = parent;
        }
    }

    // Module scope
    if (ctx->module_qn) {
        const CBMRegisteredFunc *f =
            cbm_registry_lookup_symbol(ctx->registry, ctx->module_qn, name);
        if (f)
            return f->qualified_name;
    }

    // Global scope
    const CBMRegisteredFunc *gf = cbm_registry_lookup_func(ctx->registry, name);
    if (gf)
        return gf->qualified_name;

    return NULL;
}

/* Resolve only the two C-family expression shapes that denote one named
 * function without evaluation: `handler` and `&handler`. Casts, conditionals,
 * comma expressions, dereferences, and calls are intentionally non-exact. */
static const char *c_exact_function_target_from_expr(CLSPContext *ctx, TSNode expr) {
    if (!ctx || ts_node_is_null(expr)) {
        return NULL;
    }
    const char *kind = ts_node_type(expr);
    if (strcmp(kind, "identifier") == 0) {
        char *name = c_node_text(ctx, expr);
        if (!name) {
            return NULL;
        }
        int fp_index = c_find_fp_binding_index(ctx, name);
        if (fp_index >= 0) {
            return ctx->fp_target_qns[fp_index];
        }
        if (cbm_scope_contains(ctx->current_scope, name)) {
            return NULL;
        }
        return c_resolve_name_to_func_qn(ctx, name);
    }
    if (strcmp(kind, "pointer_expression") != 0 && strcmp(kind, "unary_expression") != 0) {
        return NULL;
    }

    bool address_of = false;
    TSNode operand = (TSNode){0};
    uint32_t child_count = ts_node_child_count(expr);
    for (uint32_t i = 0; i < child_count; i++) {
        TSNode child = ts_node_child(expr, i);
        if (ts_node_is_named(child)) {
            if (!ts_node_is_null(operand)) {
                return NULL;
            }
            operand = child;
            continue;
        }
        char *token = c_node_text(ctx, child);
        if (token && strcmp(token, "&") == 0) {
            address_of = true;
        }
    }
    if (!address_of || ts_node_is_null(operand) ||
        strcmp(ts_node_type(operand), "identifier") != 0) {
        return NULL;
    }
    char *name = c_node_text(ctx, operand);
    if (!name || cbm_scope_contains(ctx->current_scope, name)) {
        return NULL;
    }
    return c_resolve_name_to_func_qn(ctx, name);
}

// Resolve a name to a type (for identifiers used as types)
static const CBMType *c_resolve_name_to_type(CLSPContext *ctx, const char *name) {
    if (!name)
        return cbm_type_unknown();

    // Builtin types
    if (is_c_builtin_type(name))
        return cbm_type_builtin(ctx->arena, name);

    // Scope lookup: typedef/using aliases are bound here.
    // If the name resolves to an alias, follow it to the underlying type.
    {
        const CBMType *scoped = cbm_scope_lookup(ctx->current_scope, name);
        if (scoped && scoped->kind == CBM_TYPE_ALIAS) {
            const CBMType *resolved = cbm_type_resolve_alias(scoped);
            if (resolved && !cbm_type_is_unknown(resolved))
                return resolved;
        }
    }

    // Template type parameters (T, U, etc.)
    if (ctx->in_template && ctx->template_param_names) {
        for (int i = 0; i < ctx->template_param_count; i++) {
            if (ctx->template_param_names[i] && strcmp(ctx->template_param_names[i], name) == 0) {
                // Return default if available, otherwise TYPE_PARAM
                if (ctx->template_param_defaults && ctx->template_param_defaults[i])
                    return ctx->template_param_defaults[i];
                return cbm_type_type_param(ctx->arena, name);
            }
        }
    }

    // Using declarations
    for (int i = 0; i < ctx->using_decl_count; i++) {
        if (strcmp(ctx->using_decl_names[i], name) == 0) {
            const CBMRegisteredType *rt =
                cbm_registry_lookup_type(ctx->registry, ctx->using_decl_qns[i]);
            if (rt)
                return cbm_type_named(ctx->arena, rt->qualified_name);
        }
    }

    // Enclosing class (nested types: Factory::Product)
    if (ctx->enclosing_class_qn) {
        const char *qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->enclosing_class_qn, name);
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, qn);
        if (rt)
            return cbm_type_named(ctx->arena, qn);
    }

    // Current namespace
    if (ctx->current_namespace) {
        const char *qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->current_namespace, name);
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, qn);
        if (rt)
            return cbm_type_named(ctx->arena, qn);
    }

    // Module scope
    if (ctx->module_qn) {
        const char *qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, name);
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, qn);
        if (rt)
            return cbm_type_named(ctx->arena, qn);
    }

    // Using namespaces
    for (int i = 0; i < ctx->using_ns_count; i++) {
        const char *qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->using_namespaces[i], name);
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, qn);
        if (rt)
            return cbm_type_named(ctx->arena, qn);
    }

    // Try std:: prefix (very common)
    if (ctx->cpp_mode) {
        const char *std_qn = cbm_arena_sprintf(ctx->arena, "std.%s", name);
        const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, std_qn);
        if (rt)
            return cbm_type_named(ctx->arena, std_qn);
    }

    // Unresolved — return named with module prefix
    if (ctx->module_qn) {
        return cbm_type_named(ctx->arena,
                              cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, name));
    }
    return cbm_type_named(ctx->arena, name);
}

static const char *c_enclosing_ns_qn(CLSPContext *ctx, size_t *at, const char *tail) {
    size_t mlen = ctx->module_qn ? ctx->module_qn_len : 0;
    const char *ns = ctx->current_namespace;
    if (!mlen || !ns || strncmp(ns, ctx->module_qn, mlen) != 0 || ns[mlen] != '.') {
        return NULL;
    }
    size_t len = *at ? *at : strlen(ns);
    if (len <= mlen) {
        return NULL;
    }
    const char *qn = cbm_arena_sprintf(ctx->arena, "%.*s.%s", (int)len, ns, tail);
    while (len > mlen && ns[len - 1] != '.' && ns[len - 1] != ':') {
        len--;
    }
    *at = len > mlen ? len - (ns[len - 1] == ':' ? 2 : 1) : mlen;
    return qn;
}

static const CBMType *c_named_registered_type(CLSPContext *ctx, const char *scope_qn) {
    if (cbm_registry_lookup_type(ctx->registry, scope_qn)) {
        return cbm_type_named(ctx->arena, scope_qn);
    }
    const char *mod_qn =
        cbm_registry_type_under(ctx->registry, ctx->arena, ctx->module_qn, scope_qn);
    if (mod_qn) {
        return cbm_type_named(ctx->arena, mod_qn);
    }
    size_t at = 0;
    const char *ns_qn;
    while ((ns_qn = c_enclosing_ns_qn(ctx, &at, scope_qn))) {
        if (cbm_registry_lookup_type(ctx->registry, ns_qn)) {
            return cbm_type_named(ctx->arena, ns_qn);
        }
    }
    return NULL;
}

static const char *c_module_bare_name(const CLSPContext *ctx, const char *type_qn) {
    size_t mlen = ctx->module_qn_len;
    if (!mlen || strncmp(type_qn, ctx->module_qn, mlen) != 0 || type_qn[mlen] != '.' ||
        strchr(type_qn + mlen + 1, '.')) {
        return NULL;
    }
    return type_qn + mlen + 1;
}

static bool c_same_origin_class(const CLSPContext *ctx, const char *receiver,
                                const char *type_qn) {
    const char *dot = strrchr(type_qn, '.');
    if (!receiver || !dot) {
        return false;
    }
    size_t mlen = ctx->module_qn ? ctx->module_qn_len : 0;
    bool in_module = mlen && strncmp(type_qn, ctx->module_qn, mlen) == 0 && type_qn[mlen] == '.';
    const char *tail = in_module ? type_qn + mlen : dot;
    size_t tlen = strlen(tail);
    size_t rlen = strlen(receiver);
    if (rlen <= tlen || strcmp(receiver + rlen - tlen, tail) != 0) {
        return false;
    }
    size_t olen = (size_t)(dot - type_qn);
    return in_module ||
           (rlen > olen + tlen && strncmp(receiver, type_qn, olen) == 0 && receiver[olen] == '.');
}

static const char *c_resolve_scope_class_qn(CLSPContext *ctx, const char *scope_qn) {
    if (!ctx->registry || !scope_qn || !scope_qn[0]) {
        return NULL;
    }
    if (cbm_registry_lookup_type(ctx->registry, scope_qn)) {
        return scope_qn;
    }
    if (ctx->module_qn) {
        const char *mod_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, scope_qn);
        if (cbm_registry_lookup_type(ctx->registry, mod_qn)) {
            return mod_qn;
        }
    }
    const char *last_dot = strrchr(scope_qn, '.');
    const char *short_name = last_dot ? last_dot + 1 : scope_qn;
    size_t scope_len = strlen(scope_qn);
    const char *found = NULL;
    CBMTypeShortIter it;
    cbm_registry_types_by_short_name_chain(ctx->registry, short_name, &it);
    int i;
    while ((i = cbm_type_short_iter_next(&it)) >= 0) {
        const char *q = it.reg->types[i].qualified_name;
        size_t qlen = q ? strlen(q) : 0;
        if (qlen <= scope_len || q[qlen - scope_len - 1] != '.' ||
            strcmp(q + qlen - scope_len, scope_qn) != 0) {
            continue;
        }
        if (found && strcmp(found, q) != 0) {
            return NULL;
        }
        found = q;
    }
    return found;
}

static const CBMRegisteredFunc *c_lookup_scope_member(CLSPContext *ctx, const char *class_qn,
                                                      const char *member_name);

// ============================================================================
// c_parse_type_node: AST type node -> CBMType
// ============================================================================

const CBMType *c_parse_type_node(CLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return cbm_type_unknown();
    const char *kind = ts_node_type(node);

    // primitive_type: int, double, char, void, bool
    if (strcmp(kind, "primitive_type") == 0) {
        char *name = c_node_text(ctx, node);
        return name ? cbm_type_builtin(ctx->arena, name) : cbm_type_unknown();
    }

    // sized_type_specifier: unsigned int, long long, etc.
    if (strcmp(kind, "sized_type_specifier") == 0) {
        char *name = c_node_text(ctx, node);
        return name ? cbm_type_builtin(ctx->arena, name) : cbm_type_unknown();
    }

    // type_identifier: Foo, MyClass
    if (strcmp(kind, "type_identifier") == 0) {
        char *name = c_node_text(ctx, node);
        if (!name)
            return cbm_type_unknown();
        return c_resolve_name_to_type(ctx, name);
    }

    // qualified_identifier: std::vector, ns::Foo
    if (strcmp(kind, "qualified_identifier") == 0 || strcmp(kind, "scoped_type_identifier") == 0) {
        // Check if name field is a template_type (e.g., std::vector<Widget>)
        // If so, build scoped QN prefix and delegate to template_type handler
        TSNode name_child = ts_node_child_by_field_name(node, "name", 4);
        if (!ts_node_is_null(name_child) &&
            strcmp(ts_node_type(name_child), "template_type") == 0) {
            // Build scope prefix from scope chain
            TSNode scope_node = ts_node_child_by_field_name(node, "scope", 5);
            char *scope_text = NULL;
            if (!ts_node_is_null(scope_node)) {
                scope_text = c_node_text(ctx, scope_node);
                if (scope_text) {
                    const char *alias_qn = c_resolve_ns_alias(ctx, scope_text);
                    if (alias_qn)
                        scope_text = (char *)alias_qn;
                }
            }
            // Parse the template_type's own name
            TSNode tmpl_name = ts_node_child_by_field_name(name_child, "name", 4);
            TSNode tmpl_args = ts_node_child_by_field_name(name_child, "arguments", 9);
            char *tmpl_name_text = NULL;
            if (!ts_node_is_null(tmpl_name))
                tmpl_name_text = c_node_text(ctx, tmpl_name);
            if (!tmpl_name_text)
                return cbm_type_unknown();

            // Build full QN: scope.template_name
            const char *template_qn;
            if (scope_text) {
                const char *scoped =
                    cbm_arena_sprintf(ctx->arena, "%s::%s", scope_text, tmpl_name_text);
                template_qn = c_build_qn(ctx, scoped);
            } else {
                template_qn = c_build_qn(ctx, tmpl_name_text);
            }

            // Resolve against registry
            const CBMRegisteredType *trt = cbm_registry_lookup_type(ctx->registry, template_qn);
            if (!trt && ctx->module_qn) {
                const char *mod_qn =
                    cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, template_qn);
                trt = cbm_registry_lookup_type(ctx->registry, mod_qn);
                if (trt)
                    template_qn = mod_qn;
            }

            // Parse template arguments
            const CBMType *targs[16] = {
                NULL}; /* zero-fill: cbm_type_substitute requires NULL-terminated args
                          (uninitialized tail bound T to stack garbage -> corrupt type graph,
                          bitcoin serialize.h) */
            int targ_count = 0;
            if (!ts_node_is_null(tmpl_args)) {
                uint32_t nc = ts_node_named_child_count(tmpl_args);
                for (uint32_t i = 0; i < nc && targ_count < 15; i++) {
                    TSNode arg = ts_node_named_child(tmpl_args, i);
                    if (ts_node_is_null(arg))
                        continue;
                    targs[targ_count++] = c_parse_type_node(ctx, arg);
                }
            }

            if (targ_count > 0)
                return cbm_type_template(ctx->arena, template_qn, targs, targ_count);
            return cbm_type_named(ctx->arena, template_qn);
        }

        char *text = c_node_text(ctx, node);
        if (!text)
            return cbm_type_unknown();

        // Check for namespace alias at start
        TSNode scope_node = ts_node_child_by_field_name(node, "scope", 5);
        if (!ts_node_is_null(scope_node)) {
            char *scope_text = c_node_text(ctx, scope_node);
            if (scope_text) {
                const char *alias_qn = c_resolve_ns_alias(ctx, scope_text);
                if (alias_qn) {
                    if (!ts_node_is_null(name_child)) {
                        char *name = c_node_text(ctx, name_child);
                        if (name)
                            text = (char *)cbm_arena_sprintf(ctx->arena, "%s::%s", alias_qn, name);
                    }
                }
            }
        }

        const char *qn = c_build_qn(ctx, text);
        return cbm_type_named(ctx->arena, qn);
    }

    // template_type: vector<int>, map<K,V>
    if (strcmp(kind, "template_type") == 0) {
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        TSNode args_node = ts_node_child_by_field_name(node, "arguments", 9);

        char *name_text = NULL;
        if (!ts_node_is_null(name_node)) {
            name_text = c_node_text(ctx, name_node);
        }
        if (!name_text)
            return cbm_type_unknown();

        const char *template_qn = c_build_qn(ctx, name_text);

        // Try resolving short name to full QN
        const CBMRegisteredType *trt = cbm_registry_lookup_type(ctx->registry, template_qn);
        if (!trt && ctx->module_qn) {
            // Try with module prefix
            const char *mod_qn =
                cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, template_qn);
            trt = cbm_registry_lookup_type(ctx->registry, mod_qn);
            if (trt)
                template_qn = mod_qn;
        }
        if (!trt && ctx->current_namespace) {
            // Try with current namespace prefix (e.g., inside namespace std, "shared_ptr" →
            // "std.shared_ptr")
            const char *ns_qn =
                cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->current_namespace, template_qn);
            trt = cbm_registry_lookup_type(ctx->registry, ns_qn);
            if (trt)
                template_qn = ns_qn;
            // Also try module + namespace
            if (!trt && ctx->module_qn) {
                const char *full_qn = cbm_arena_sprintf(ctx->arena, "%s.%s.%s", ctx->module_qn,
                                                        ctx->current_namespace, template_qn);
                trt = cbm_registry_lookup_type(ctx->registry, full_qn);
                if (trt)
                    template_qn = full_qn;
            }
        }
        if (!trt) {
            // Try with std:: prefix
            const char *std_qn = cbm_arena_sprintf(ctx->arena, "std.%s", template_qn);
            trt = cbm_registry_lookup_type(ctx->registry, std_qn);
            if (trt)
                template_qn = std_qn;
        }

        // Parse template arguments
        const CBMType *targs[16] = {
            NULL}; /* zero-fill: cbm_type_substitute requires NULL-terminated args (uninitialized
                      tail bound T to stack garbage -> corrupt type graph, bitcoin serialize.h) */
        int targ_count = 0;
        if (!ts_node_is_null(args_node)) {
            uint32_t nc = ts_node_named_child_count(args_node);
            for (uint32_t i = 0; i < nc && targ_count < 15; i++) {
                TSNode arg = ts_node_named_child(args_node, i);
                if (ts_node_is_null(arg))
                    continue;
                targs[targ_count++] = c_parse_type_node(ctx, arg);
            }
        }

        if (targ_count > 0) {
            return cbm_type_template(ctx->arena, template_qn, targs, targ_count);
        }
        return cbm_type_named(ctx->arena, template_qn);
    }

    // pointer_declarator / pointer (*) in type context
    if (strcmp(kind, "pointer_declarator") == 0 || strcmp(kind, "pointer_type") == 0) {
        if (ts_node_named_child_count(node) > 0) {
            return cbm_type_pointer(ctx->arena,
                                    c_parse_type_node(ctx, ts_node_named_child(node, 0)));
        }
        return cbm_type_pointer(ctx->arena, cbm_type_unknown());
    }

    // reference_declarator / reference_type (&)
    if (strcmp(kind, "reference_declarator") == 0 ||
        strcmp(kind, "abstract_reference_declarator") == 0) {
        if (ts_node_named_child_count(node) > 0) {
            return cbm_type_reference(ctx->arena,
                                      c_parse_type_node(ctx, ts_node_named_child(node, 0)));
        }
        return cbm_type_reference(ctx->arena, cbm_type_unknown());
    }

    // auto keyword
    if (strcmp(kind, "auto") == 0 || strcmp(kind, "placeholder_type_specifier") == 0) {
        return cbm_type_unknown(); // will be resolved from initializer
    }

    // decltype
    if (strcmp(kind, "decltype") == 0) {
        if (ts_node_named_child_count(node) > 0) {
            return c_eval_expr_type(ctx, ts_node_named_child(node, 0));
        }
        return cbm_type_unknown();
    }

    // const/volatile qualifier — strip and recurse
    if (strcmp(kind, "type_qualifier") == 0) {
        return cbm_type_unknown(); // qualifier itself has no type
    }

    // array_declarator: int[10]
    if (strcmp(kind, "array_declarator") == 0 || strcmp(kind, "array_type") == 0) {
        if (ts_node_named_child_count(node) > 0) {
            return cbm_type_slice(ctx->arena, c_parse_type_node(ctx, ts_node_named_child(node, 0)));
        }
        return cbm_type_unknown();
    }

    // function_declarator: int (*)(int)
    if (strcmp(kind, "function_declarator") == 0 ||
        strcmp(kind, "abstract_function_declarator") == 0) {
        return cbm_type_func(ctx->arena, NULL, NULL, NULL);
    }

    // struct_specifier / class_specifier (inline struct/class type)
    if (strcmp(kind, "struct_specifier") == 0 || strcmp(kind, "class_specifier") == 0) {
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        if (!ts_node_is_null(name_node)) {
            char *name = c_node_text(ctx, name_node);
            if (name)
                return c_resolve_name_to_type(ctx, name);
        }
        // Anonymous struct
        CBMType *t = (CBMType *)cbm_arena_alloc(ctx->arena, sizeof(CBMType));
        memset(t, 0, sizeof(CBMType));
        t->kind = CBM_TYPE_STRUCT;
        return t;
    }

    // enum_specifier
    if (strcmp(kind, "enum_specifier") == 0) {
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        if (!ts_node_is_null(name_node)) {
            char *name = c_node_text(ctx, name_node);
            if (name)
                return c_resolve_name_to_type(ctx, name);
        }
        return cbm_type_builtin(ctx->arena, "int");
    }

    // type_descriptor: wraps a type with optional qualifiers
    if (strcmp(kind, "type_descriptor") == 0) {
        uint32_t nc = ts_node_named_child_count(node);
        // Find the actual type node (skip qualifiers)
        for (uint32_t i = 0; i < nc; i++) {
            TSNode child = ts_node_named_child(node, i);
            const char *ck = ts_node_type(child);
            if (strcmp(ck, "type_qualifier") != 0) {
                return c_parse_type_node(ctx, child);
            }
        }
        return cbm_type_unknown();
    }

    // parenthesized_type: (T)
    if (strcmp(kind, "parenthesized_type") == 0 && ts_node_named_child_count(node) > 0) {
        return c_parse_type_node(ctx, ts_node_named_child(node, 0));
    }

    // dependent_type: in template scope
    if (strcmp(kind, "dependent_type") == 0 || strcmp(kind, "dependent_name") == 0) {
        char *text = c_node_text(ctx, node);
        if (text)
            return cbm_type_named(ctx->arena, c_build_qn(ctx, text));
        return cbm_type_unknown();
    }

    return cbm_type_unknown();
}

// ============================================================================
// c_simplify_type: multi-step type unwrapping (clangd simplifyType)
// ============================================================================

const CBMType *c_simplify_type(CLSPContext *ctx, const CBMType *t, bool unwrap_pointer) {
    for (int i = 0; i < 64 && t; i++) {
        // Resolve aliases
        if (t->kind == CBM_TYPE_ALIAS) {
            if (t->data.alias.underlying) {
                t = t->data.alias.underlying;
                continue;
            }
            break;
        }

        // Resolve template type parameters using defaults
        if (t->kind == CBM_TYPE_TYPE_PARAM && ctx->in_template) {
            const CBMType *resolved = c_resolve_template_param(ctx, t->data.type_param.name);
            if (resolved) {
                t = resolved;
                continue;
            }
            break; // no default available
        }

        // Unwrap references
        if (t->kind == CBM_TYPE_REFERENCE || t->kind == CBM_TYPE_RVALUE_REF) {
            t = t->data.reference.elem;
            continue;
        }

        if (!unwrap_pointer)
            break;

        // Unwrap pointer
        if (t->kind == CBM_TYPE_POINTER) {
            t = t->data.pointer.elem;
            break;
        }

        // Smart pointer: extract first template arg
        if (t->kind == CBM_TYPE_TEMPLATE && is_smart_ptr(t->data.template_type.template_name)) {
            if (t->data.template_type.arg_count > 0 && t->data.template_type.template_args) {
                t = t->data.template_type.template_args[0];
                break;
            }
        }

        // Named type with operator->
        if (t->kind == CBM_TYPE_NAMED) {
            const CBMRegisteredFunc *op = cbm_registry_lookup_method(
                ctx->registry, t->data.named.qualified_name, "operator->");
            if (op && op->signature && op->signature->kind == CBM_TYPE_FUNC &&
                op->signature->data.func.return_types && op->signature->data.func.return_types[0]) {
                t = op->signature->data.func.return_types[0];
                // deref the pointer return
                if (t->kind == CBM_TYPE_POINTER)
                    t = t->data.pointer.elem;
                break;
            }
        }

        // Template type with operator-> (e.g., optional<Widget>::operator->)
        if (t->kind == CBM_TYPE_TEMPLATE) {
            const char *tqn = t->data.template_type.template_name;
            const CBMRegisteredFunc *op = c_lookup_member(ctx, tqn, "operator->");
            if (op && c_smart_pointee(t)) {
                t = c_smart_pointee(t);
                break;
            }
            if (op && op->signature && op->signature->kind == CBM_TYPE_FUNC &&
                op->signature->data.func.return_types && op->signature->data.func.return_types[0]) {
                const CBMType *ret = op->signature->data.func.return_types[0];
                // Substitute template params using receiver's template args
                if (ret->kind == CBM_TYPE_TYPE_PARAM || ret->kind == CBM_TYPE_POINTER ||
                    ret->kind == CBM_TYPE_REFERENCE) {
                    const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, tqn);
                    if (!rt && ctx->module_qn) {
                        rt = cbm_registry_lookup_type(
                            ctx->registry,
                            cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, tqn));
                    }
                    if (rt && rt->type_param_names) {
                        ret = cbm_type_substitute(ctx->arena, ret, rt->type_param_names,
                                                  t->data.template_type.template_args);
                    } else {
                        const char *fb[] = {"T", "K", "V", NULL};
                        const CBMType *fa[3] = {NULL};
                        int na = t->data.template_type.arg_count;
                        if (na > 0)
                            fa[0] = t->data.template_type.template_args[0];
                        if (na > 1)
                            fa[1] = t->data.template_type.template_args[1];
                        if (na > 2)
                            fa[2] = t->data.template_type.template_args[2];
                        ret = cbm_type_substitute(ctx->arena, ret, fb, fa);
                    }
                }
                t = ret;
                if (t->kind == CBM_TYPE_POINTER)
                    t = t->data.pointer.elem;
                break;
            }
            // Fallback: known smart pointer types — use first template arg
            if (is_smart_ptr(tqn) && t->data.template_type.arg_count > 0 &&
                t->data.template_type.template_args[0]) {
                t = t->data.template_type.template_args[0];
                break;
            }
        }

        break;
    }
    return t ? t : cbm_type_unknown();
}

// Get the QN string from a type (for member lookup)
static const char *type_to_qn(const CBMType *t) {
    if (!t)
        return NULL;
    switch (t->kind) {
    case CBM_TYPE_NAMED:
        return t->data.named.qualified_name;
    case CBM_TYPE_TEMPLATE:
        return t->data.template_type.template_name;
    default:
        return NULL;
    }
}

// ============================================================================
// c_eval_expr_type: recursive expression type evaluator
// ============================================================================

static const CBMType *c_eval_expr_type_inner(CLSPContext *ctx, TSNode node);

/* Stack guard: the evaluator recurses once per expression NESTING level (a
 * call argument, a lambda body, an operand outside a chain). The links of a
 * left-associative chain are not nesting and do not count against it; see
 * c_eval_chain_operands.
 * There is deliberately NO per-file work budget (#1527): the 10000-step cap
 * that used to sit here (#323) left every later expression in a large file
 * unresolved while the file still reported status `indexed`. What it was
 * containing -- a fluent chain re-evaluating its receiver at every link, 2^N
 * evaluations (the Bitcoin versionbits hang) -- is removed at the root by the
 * per-evaluation memo below. */
#define C_EVAL_DEPTH_LIMIT 256
enum { C_EVAL_MEMO_INITIAL_CAP = 64, C_EVAL_CHAIN_INITIAL_CAP = 64 };

static uint32_t c_eval_memo_hash(const void *id) {
    uintptr_t v = (uintptr_t)id >> 3; /* node structs are >=8-byte aligned */
    return (uint32_t)((v ^ (v >> 29)) * 2654435761u);
}

/* Empty the memo for a new outermost evaluation: O(slots the last one used). */
static void c_eval_memo_reset(CLSPContext *ctx) {
    for (int i = 0; i < ctx->eval_memo_count; i++) {
        ctx->eval_memo[ctx->eval_memo_used[i]].node_id = NULL;
    }
    ctx->eval_memo_count = 0;
}

static const CBMType *c_eval_memo_lookup(const CLSPContext *ctx, const void *id) {
    if (ctx->eval_memo_cap == 0) {
        return NULL;
    }
    uint32_t mask = (uint32_t)ctx->eval_memo_cap - 1;
    for (uint32_t i = c_eval_memo_hash(id) & mask;; i = (i + 1) & mask) {
        const struct CLSPEvalMemoSlot *e = &ctx->eval_memo[i];
        if (!e->node_id) {
            return NULL;
        }
        if (e->node_id == id) {
            return e->result;
        }
    }
}

static void c_eval_memo_place(CLSPContext *ctx, const void *id, const CBMType *result) {
    uint32_t mask = (uint32_t)ctx->eval_memo_cap - 1;
    uint32_t i = c_eval_memo_hash(id) & mask;
    while (ctx->eval_memo[i].node_id) {
        i = (i + 1) & mask;
    }
    ctx->eval_memo[i].node_id = id;
    ctx->eval_memo[i].result = result;
    ctx->eval_memo_used[ctx->eval_memo_count++] = (int)i;
}

static void *c_eval_memo_alloc(CLSPContext *ctx, size_t size) {
#ifdef CBM_ENABLE_TEST_SEAMS
    if (ctx->test_memo_allocations_left == 0)
        return NULL;
    if (ctx->test_memo_allocations_left > 0)
        ctx->test_memo_allocations_left--;
#endif
    return cbm_arena_alloc(ctx->arena, size);
}

/* Memoization is required to bound receiver re-evaluation. An allocation
 * failure stops this file's refinement and is reported to the caller. */
static bool c_eval_memo_insert(CLSPContext *ctx, const void *id, const CBMType *result) {
    if (ctx->eval_memo_count >= ctx->eval_memo_cap / 2) {
        if (ctx->eval_memo_cap > INT_MAX / 2)
            return false;
        int new_cap = ctx->eval_memo_cap ? ctx->eval_memo_cap * 2 : C_EVAL_MEMO_INITIAL_CAP;
        if ((size_t)new_cap > SIZE_MAX / sizeof(struct CLSPEvalMemoSlot) ||
            (size_t)(new_cap / 2) > SIZE_MAX / sizeof(int))
            return false;
        struct CLSPEvalMemoSlot *slots = c_eval_memo_alloc(ctx, (size_t)new_cap * sizeof(*slots));
        if (!slots)
            return false;
        int *used = c_eval_memo_alloc(ctx, (size_t)(new_cap / 2) * sizeof(int));
        if (!used)
            return false;
        memset(slots, 0, (size_t)new_cap * sizeof(*slots));
        struct CLSPEvalMemoSlot *old = ctx->eval_memo;
        const int *old_used = ctx->eval_memo_used;
        int old_count = ctx->eval_memo_count;
        ctx->eval_memo = slots;
        ctx->eval_memo_used = used;
        ctx->eval_memo_cap = new_cap;
        ctx->eval_memo_count = 0;
        for (int k = 0; k < old_count; k++) {
            const struct CLSPEvalMemoSlot *e = &old[old_used[k]];
            c_eval_memo_place(ctx, e->node_id, e->result);
        }
    }
    c_eval_memo_place(ctx, id, result);
    return true;
}

/* --- Left-associative chains are evaluated iteratively ------------------
 * A chain's length is not nesting. `a + b + ... + z`, `x.a().b()...`,
 * `p->f->g`, `m[i][j]`, consequence-nested `c ? (d ? ..) : e`, runs of
 * parentheses and comma lists are left-deep trees in which every link first
 * evaluates ONE operand and derives its own type from that operand's type.
 * Recursing through them spent native stack and a C_EVAL_DEPTH_LIMIT unit per
 * link, so a 300-term sum exceeded the guard and rolled back the whole file.
 *
 * c_eval_expr_type therefore first walks down the chain operands below the
 * node, then evaluates them innermost first, each at the caller's depth. When
 * a link is evaluated, its chain operand is already memoized, so the
 * evaluator's own recursive call into it is a memo hit one frame deep. The
 * types are exactly the recursive ones: every node is still evaluated by
 * c_eval_expr_type_inner, evaluation never mutates scope or context within
 * one outermost call (the memo relies on the same fact), and only an operand
 * the inner evaluator evaluates first and unconditionally is pre-evaluated,
 * so no node is evaluated that the recursion would not have evaluated.
 * Operands in any other position (call arguments, lambda bodies, std::move
 * operands, unary operands, ...) are genuine nesting and still count depth. */

/* A binary operator whose result is bool: c_eval_expr_type_inner returns
 * bool for it WITHOUT evaluating the left operand. Mirrors its operator test
 * (the first anonymous child's source text). */
static bool c_binary_yields_bool(const CLSPContext *ctx, TSNode node) {
    static const char *const bool_ops[] = {"==", "!=", "<", ">", "<=", ">=", "&&", "||"};
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_child(node, i);
        if (ts_node_is_named(child)) {
            continue;
        }
        uint32_t start = ts_node_start_byte(child);
        uint32_t end = ts_node_end_byte(child);
        if (end > (uint32_t)ctx->source_len) {
            return true; /* unreadable operator: do not pre-evaluate */
        }
        size_t len = end > start ? (size_t)(end - start) : 0;
        for (size_t k = 0; k < sizeof(bool_ops) / sizeof(bool_ops[0]); k++) {
            if (strlen(bool_ops[k]) == len && memcmp(ctx->source + start, bool_ops[k], len) == 0) {
                return true;
            }
        }
        return false;
    }
    return false;
}

/* The chain operand of a link: the operand c_eval_expr_type_inner evaluates
 * first and unconditionally, whose type the link's type is derived from. A
 * null node when `node` is not a chain link. */
static TSNode c_chain_operand(const CLSPContext *ctx, TSNode node) {
    const TSNode none = {0};
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "field_expression") == 0) {
        if (ts_node_is_null(ts_node_child_by_field_name(node, "field", 5))) {
            return none;
        }
        return ts_node_child_by_field_name(node, "argument", 8);
    }
    if (strcmp(kind, "call_expression") == 0) {
        TSNode fn = ts_node_child_by_field_name(node, "function", 8);
        if (ts_node_is_null(fn)) {
            return none;
        }
        /* A callee name is a leaf, and std::move/std::forward evaluate their
         * argument instead of the callee: neither continues a chain. */
        const char *fk = ts_node_type(fn);
        if (strcmp(fk, "identifier") == 0 || strcmp(fk, "qualified_identifier") == 0 ||
            strcmp(fk, "scoped_identifier") == 0 || strcmp(fk, "template_function") == 0) {
            return none;
        }
        return fn;
    }
    if (strcmp(kind, "subscript_expression") == 0) {
        return ts_node_child_by_field_name(node, "argument", 8);
    }
    if (strcmp(kind, "binary_expression") == 0) {
        return c_binary_yields_bool(ctx, node) ? none
                                               : ts_node_child_by_field_name(node, "left", 4);
    }
    if (strcmp(kind, "conditional_expression") == 0) {
        return ts_node_child_by_field_name(node, "consequence", 11);
    }
    if (strcmp(kind, "parenthesized_expression") == 0) {
        return ts_node_named_child_count(node) > 0 ? ts_node_named_child(node, 0) : none;
    }
    if (strcmp(kind, "comma_expression") == 0) {
        return ts_node_child_by_field_name(node, "right", 5);
    }
    return none;
}

/* Push a pending link. On allocation failure the caller stops collecting:
 * the rest of the chain is then evaluated recursively, under the depth
 * guard, exactly as before -- slower to fail, never a wrong type. */
static bool c_eval_chain_push(CLSPContext *ctx, TSNode link) {
    if (ctx->eval_chain_len == ctx->eval_chain_cap) {
        if (ctx->eval_chain_cap > INT_MAX / 2) {
            return false;
        }
        int new_cap = ctx->eval_chain_cap ? ctx->eval_chain_cap * 2 : C_EVAL_CHAIN_INITIAL_CAP;
        if ((size_t)new_cap > SIZE_MAX / sizeof(TSNode)) {
            return false;
        }
        TSNode *grown = cbm_arena_alloc(ctx->arena, (size_t)new_cap * sizeof(TSNode));
        if (!grown) {
            return false;
        }
        if (ctx->eval_chain_len > 0) {
            memcpy(grown, ctx->eval_chain, (size_t)ctx->eval_chain_len * sizeof(TSNode));
        }
        ctx->eval_chain = grown;
        ctx->eval_chain_cap = new_cap;
    }
    ctx->eval_chain[ctx->eval_chain_len++] = link;
    return true;
}

/* One real evaluation of a node that has no memo entry. */
static const CBMType *c_eval_expr_type_node(CLSPContext *ctx, TSNode node) {
    CBM_LSP_WORK(1); /* one real evaluation (complexity tests) */
    uint32_t trunc_before = ctx->eval_truncations;
    ctx->eval_depth++;
    const CBMType *result = c_eval_expr_type_inner(ctx, node);
    ctx->eval_depth--;
    if (!result) {
        result = cbm_type_unknown();
    }
    /* Never memoize a result a depth cutoff may have truncated: the incomplete walk
     * must stop before a second receiver branch repeats the truncated work. */
    if (!ctx->eval_failure && ctx->eval_truncations == trunc_before &&
        !c_eval_memo_insert(ctx, node.id, result)) {
        ctx->eval_failure = CBM_LSP_MEMO_FAILED;
    }
    return ctx->eval_failure ? cbm_type_unknown() : result;
}

/* Evaluate the not-yet-memoized chain operands below `node`, innermost first.
 * Nested evaluations push above the links still pending, so the stack is
 * shared; a link's index is re-read after each evaluation (it may grow). */
static void c_eval_chain_operands(CLSPContext *ctx, TSNode node) {
    int base = ctx->eval_chain_len;
    for (TSNode op = c_chain_operand(ctx, node); !ts_node_is_null(op);
         op = c_chain_operand(ctx, op)) {
        if (c_eval_memo_lookup(ctx, op.id) || !c_eval_chain_push(ctx, op)) {
            break;
        }
    }
    for (int i = ctx->eval_chain_len - 1; i >= base && !ctx->eval_failure; i--) {
        TSNode link = ctx->eval_chain[i];
        ctx->eval_chain_len = i;
        if (!c_eval_memo_lookup(ctx, link.id)) {
            (void)c_eval_expr_type_node(ctx, link);
        }
    }
    ctx->eval_chain_len = base;
}

const CBMType *c_eval_expr_type(CLSPContext *ctx, TSNode node) {
    if (ctx->eval_failure || ts_node_is_null(node))
        return cbm_type_unknown();
    if (ctx->eval_depth > C_EVAL_DEPTH_LIMIT) {
        ctx->eval_truncations++;
        ctx->eval_failure = CBM_LSP_DEPTH_EXCEEDED;
        return cbm_type_unknown();
    }
    if (ctx->eval_depth == 0) {
        c_eval_memo_reset(ctx); /* scope may have changed since the last evaluation */
    }
    const CBMType *cached = c_eval_memo_lookup(ctx, node.id);
    if (cached) {
        return cached;
    }
    c_eval_chain_operands(ctx, node);
    if (ctx->eval_failure) {
        return cbm_type_unknown();
    }
    return c_eval_expr_type_node(ctx, node);
}

/* A member call's name node: `op->Cast<LogicalGet>()` names Cast through its
 * template_method's `name` field; any other field is its own name. */
static TSNode c_member_name_node(TSNode field) {
    return strcmp(ts_node_type(field), "template_method") == 0
               ? ts_node_child_by_field_name(field, "name", 4)
               : field;
}

/* `f` called with explicit template arguments (`args_node`, the `<...>`): its
 * return type with them substituted for its registered parameter names. With
 * no names registered, a free function guesses the positional T, U, V, W; a
 * member call (`positional` false) guesses nothing, since a member's explicit
 * arguments are its own template's and the class's T is no fallback for them
 * (`b.with<Foo>(1)` on a Box<Bar> never makes T Foo). */
static const CBMType *c_func_with_explicit_args(CLSPContext *ctx, const CBMRegisteredFunc *f,
                                                TSNode args_node, bool positional) {
    // Get the base return type from the function signature
    const CBMType *base_ret = NULL;
    if (f->signature->kind == CBM_TYPE_FUNC && f->signature->data.func.return_types &&
        f->signature->data.func.return_types[0]) {
        base_ret = f->signature->data.func.return_types[0];
    }
    if (!base_ret)
        return f->signature;

    // Parse explicit template arguments from <...>
    const CBMType *targs[16] = {
        NULL}; /* zero-fill: cbm_type_substitute requires NULL-terminated args (uninitialized
                  tail bound T to stack garbage -> corrupt type graph, bitcoin serialize.h) */
    int targ_count = 0;
    if (!ts_node_is_null(args_node)) {
        uint32_t nc = ts_node_named_child_count(args_node);
        for (uint32_t i = 0; i < nc && targ_count < 15; i++) {
            TSNode arg = ts_node_named_child(args_node, i);
            if (ts_node_is_null(arg))
                continue;
            targs[targ_count++] = c_parse_type_node(ctx, arg);
        }
    }

    // Substitute explicit template args into return type
    if (targ_count > 0) {
        const char **tpn = f->type_param_names;
        if (tpn) {
            // Use registered type param names (e.g., ["T", NULL])
            base_ret = cbm_type_substitute(ctx->arena, base_ret, tpn, targs);
        } else if (positional) {
            // Fallback: positional T, U, V
            const char *fallback_names[] = {"T", "U", "V", "W", NULL};
            base_ret = cbm_type_substitute(ctx->arena, base_ret, fallback_names, targs);
        }
    }

    // Wrap return type in FUNC signature
    const CBMType **rets = cbm_arena_alloc(ctx->arena, 2 * sizeof(CBMType *));
    rets[0] = base_ret;
    rets[1] = NULL;
    return cbm_type_func_replace_returns(ctx->arena, f->signature, rets);
}

/* What a parameter or a local of the function that is walked binds to the name, NULL
 * without one: a name of the file hides no member of the class. */
static const CBMVarBinding *c_local_binding(const CLSPContext *ctx, const char *name) {
    const CBMVarBinding *found = NULL;
    for (const CBMScope *s = ctx->current_scope; name && s && s != ctx->outer_scope && !found;
         s = s->parent) {
        found = cbm_scope_lookup_local(s, name);
    }
    return found;
}

/* The type of a data member named without an object in a method: of the class or of
 * the first base that has it. NULL: no such member, or a local hides it. */
static const CBMType *c_bare_member_type(CLSPContext *ctx, const char *name) {
    if (!ctx->enclosing_class_qn || c_local_binding(ctx, name)) {
        return NULL;
    }
    const CBMType *type =
        c_member_owner(ctx, ctx->enclosing_class_qn, name, 0) ? ctx->member_type : NULL;
    /* `using Ptr = std::unique_ptr<Gear>; Ptr gear_;`: what Ptr stands for is known where
     * it is in scope, the registry has the name alone. */
    const char *alias = type && type->kind == CBM_TYPE_NAMED
                            ? c_module_bare_name(ctx, type->data.named.qualified_name)
                            : NULL;
    const CBMType *stands_for = alias ? cbm_scope_lookup(ctx->current_scope, alias) : NULL;
    if (stands_for && stands_for->kind == CBM_TYPE_ALIAS) {
        stands_for = cbm_type_resolve_alias(stands_for);
        type = stands_for && !cbm_type_is_unknown(stands_for) ? stands_for : type;
    }
    return type;
}

/* A name that no local and no data member has: a function, or a type to construct. */
static const CBMType *c_eval_free_name(CLSPContext *ctx, const char *name) {
    // Check if it's a registered function (before type check -- functions
    // return FUNC type which lets call_expression extract return types)
    const char *fqn = c_resolve_name(ctx, name);
    const CBMRegisteredFunc *f = fqn ? cbm_registry_lookup_func(ctx->registry, fqn) : NULL;
    if (f && f->signature) {
        return f->signature;
    }
    // Check if it's a type name (for constructor calls / casts)
    const CBMType *type = c_resolve_name_to_type(ctx, name);
    return type && type->kind == CBM_TYPE_NAMED ? type : cbm_type_unknown();
}

/* What is called in `name(...)`. A data member is that only when it is an object with a
 * call operator; `next()` beside a pointer `next` of a base is a method whose
 * declaration is not known here. */
static const CBMType *c_eval_callee(CLSPContext *ctx, TSNode func_node) {
    const char *name =
        strcmp(ts_node_type(func_node), "identifier") == 0 ? c_node_text(ctx, func_node) : NULL;
    const CBMType *member = name ? c_bare_member_type(ctx, name) : NULL;
    if (!member || cbm_type_is_unknown(member)) {
        return c_eval_expr_type(ctx, func_node);
    }
    const char *type_qn = member->kind == CBM_TYPE_POINTER
                              ? NULL
                              : type_to_qn(c_simplify_type(ctx, member, false));
    const CBMRegisteredFunc *op = type_qn ? c_lookup_member(ctx, type_qn, "operator()") : NULL;
    return op && op->signature ? op->signature : c_eval_free_name(ctx, name);
}

static const CBMType *c_eval_expr_type_inner(CLSPContext *ctx, TSNode node) {
    const char *kind = ts_node_type(node);

    // --- identifier: scope lookup ---
    if (strcmp(kind, "identifier") == 0) {
        char *name = c_node_text(ctx, node);
        if (!name)
            return cbm_type_unknown();

        const CBMType *member = c_bare_member_type(ctx, name);
        if (member && !cbm_type_is_unknown(member))
            return member;

        // Scope lookup
        const CBMType *t = cbm_scope_lookup(ctx->current_scope, name);
        if (!cbm_type_is_unknown(t))
            return t;

        return c_eval_free_name(ctx, name);
    }

    // --- this ---
    if (strcmp(kind, "this") == 0) {
        if (ctx->enclosing_class_qn) {
            return cbm_type_pointer(ctx->arena,
                                    cbm_type_named(ctx->arena, ctx->enclosing_class_qn));
        }
        return cbm_type_unknown();
    }

    // --- field_expression: a.b or a->b ---
    if (strcmp(kind, "field_expression") == 0) {
        TSNode arg_node = ts_node_child_by_field_name(node, "argument", 8);
        TSNode field_node = ts_node_child_by_field_name(node, "field", 5);
        if (ts_node_is_null(arg_node) || ts_node_is_null(field_node))
            return cbm_type_unknown();

        char *field_name = c_node_text(ctx, c_member_name_node(field_node));
        if (!field_name)
            return cbm_type_unknown();

        const CBMType *obj_type = c_eval_expr_type(ctx, arg_node);
        if (cbm_type_is_unknown(obj_type))
            return cbm_type_unknown();

        // Determine if this is . or -> access
        // Check for "->" operator in node text
        bool is_arrow = false;
        uint32_t nc = ts_node_child_count(node);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode child = ts_node_child(node, i);
            if (!ts_node_is_named(child)) {
                char *op = c_node_text(ctx, child);
                if (op && strcmp(op, "->") == 0) {
                    is_arrow = true;
                    break;
                }
            }
        }

        // Simplify type for member lookup
        const CBMType *base;
        if (is_arrow) {
            base = c_simplify_type(ctx, obj_type, true); // unwrap pointer/smart ptr
        } else {
            base = c_simplify_type(ctx, obj_type, false); // just unwrap refs/aliases
        }

        const char *type_qn = type_to_qn(base);
        if (!type_qn)
            return cbm_type_unknown();

        // Look up method
        const CBMRegisteredFunc *method = c_lookup_member(ctx, type_qn, field_name);
        if (method && method->signature) {
            TSNode targs = strcmp(ts_node_type(field_node), "template_method") == 0
                               ? ts_node_child_by_field_name(field_node, "arguments", 9)
                               : (TSNode){0};
            return ts_node_is_null(targs) ? method->signature
                                          : c_func_with_explicit_args(ctx, method, targs, false);
        }

        // Look up field
        const CBMType *field_type = c_lookup_field_type(ctx, type_qn, field_name, 0);
        if (field_type && !cbm_type_is_unknown(field_type)) {
            // Template field substitution: if field type is TYPE_PARAM (or NAMED matching
            // a template param name) and receiver is a TEMPLATE type, substitute using
            // receiver's template args.
            // e.g., pair<int, Foo>.second where second has type V → substitute V=Foo
            bool is_tparam = (field_type->kind == CBM_TYPE_TYPE_PARAM);
            // Also check NAMED types that match template param names (extract_defs
            // may register template fields as NAMED("V") rather than TYPE_PARAM("V"))
            if (!is_tparam && field_type->kind == CBM_TYPE_NAMED &&
                base->kind == CBM_TYPE_TEMPLATE) {
                const CBMRegisteredType *trt = cbm_registry_lookup_type(ctx->registry, type_qn);
                if (!trt && ctx->module_qn) {
                    trt = cbm_registry_lookup_type(
                        ctx->registry,
                        cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, type_qn));
                }
                if (trt && trt->type_param_names) {
                    const char *fname_qn = field_type->data.named.qualified_name;
                    // Extract short name from QN (after last dot)
                    const char *short_fn = strrchr(fname_qn, '.');
                    short_fn = short_fn ? short_fn + 1 : fname_qn;
                    for (int tpi = 0; trt->type_param_names[tpi]; tpi++) {
                        if (strcmp(trt->type_param_names[tpi], short_fn) == 0) {
                            is_tparam = true;
                            // Convert to TYPE_PARAM for substitution
                            field_type = cbm_type_type_param(ctx->arena, short_fn);
                            break;
                        }
                    }
                }
            }
            if (is_tparam && base->kind == CBM_TYPE_TEMPLATE &&
                base->data.template_type.template_args) {
                const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, type_qn);
                if (!rt && ctx->module_qn) {
                    rt = cbm_registry_lookup_type(
                        ctx->registry,
                        cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, type_qn));
                }
                if (rt && rt->type_param_names) {
                    field_type = cbm_type_substitute(ctx->arena, field_type, rt->type_param_names,
                                                     base->data.template_type.template_args);
                } else {
                    // Fallback: positional T, K, V
                    const char *params[] = {"T", "K", "V", "T1", "T2", NULL};
                    const CBMType *args[5] = {NULL};
                    int nargs = base->data.template_type.arg_count;
                    if (nargs > 0)
                        args[0] = base->data.template_type.template_args[0];
                    if (nargs > 0)
                        args[1] = base->data.template_type.template_args[0];
                    if (nargs > 1)
                        args[2] = base->data.template_type.template_args[1];
                    if (nargs > 0)
                        args[3] = base->data.template_type.template_args[0];
                    if (nargs > 1)
                        args[4] = base->data.template_type.template_args[1];
                    field_type = cbm_type_substitute(ctx->arena, field_type, params, args);
                }
            }
            return field_type;
        }

        return cbm_type_unknown();
    }

    // --- qualified_identifier / scoped_identifier: ns::Class::method or Enum::Value ---
    if (strcmp(kind, "qualified_identifier") == 0 || strcmp(kind, "scoped_identifier") == 0) {
        char *text = c_node_text(ctx, node);
        if (!text)
            return cbm_type_unknown();

        // Check if name child is template_function: ns::func<T> → strip template args
        TSNode qi_name_child = ts_node_child_by_field_name(node, "name", 4);
        bool qi_has_tmpl_args = false;
        TSNode qi_tmpl_args = (TSNode){0};
        if (!ts_node_is_null(qi_name_child) &&
            strcmp(ts_node_type(qi_name_child), "template_function") == 0) {
            qi_has_tmpl_args = true;
            qi_tmpl_args = ts_node_child_by_field_name(qi_name_child, "arguments", 9);
            // Build scope::bare_name without template args
            TSNode scope_node = ts_node_child_by_field_name(node, "scope", 5);
            TSNode tmpl_bare = ts_node_child_by_field_name(qi_name_child, "name", 4);
            char *scope_text = !ts_node_is_null(scope_node) ? c_node_text(ctx, scope_node) : NULL;
            char *bare_name = !ts_node_is_null(tmpl_bare) ? c_node_text(ctx, tmpl_bare) : NULL;
            if (bare_name) {
                text = scope_text
                           ? (char *)cbm_arena_sprintf(ctx->arena, "%s::%s", scope_text, bare_name)
                           : bare_name;
            }
        }

        const char *qn = c_build_qn(ctx, text);

        // Try as function: module-prefixed first (shadows stdlib stubs), then bare QN
        const CBMRegisteredFunc *f = NULL;
        if (ctx->module_qn) {
            f = cbm_registry_lookup_func(
                ctx->registry, cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, qn));
        }
        if (!f)
            f = cbm_registry_lookup_func(ctx->registry, qn);
        size_t ns_at = 0;
        const char *nq;
        while (!f && (nq = c_enclosing_ns_qn(ctx, &ns_at, qn))) {
            f = cbm_registry_lookup_func(ctx->registry, nq);
        }
        // Namespace fallback: extract_defs may omit namespace from QN.
        // "utils.create_logger" → try just "create_logger" with module prefix
        if (!f) {
            const char *ns_dot = strrchr(qn, '.');
            if (ns_dot && ctx->module_qn) {
                const char *bare = ns_dot + 1;
                f = cbm_registry_lookup_func(
                    ctx->registry, cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, bare));
                if (!f)
                    f = cbm_registry_lookup_func(ctx->registry, bare);
            }
        }
        if (f && f->signature) {
            // If template args present, substitute into return type
            if (qi_has_tmpl_args && !ts_node_is_null(qi_tmpl_args) &&
                f->signature->kind == CBM_TYPE_FUNC && f->signature->data.func.return_types &&
                f->signature->data.func.return_types[0]) {
                const CBMType *base_ret = f->signature->data.func.return_types[0];
                const CBMType *targs[16] = {
                    NULL}; /* zero-fill: cbm_type_substitute requires NULL-terminated args
                              (uninitialized tail bound T to stack garbage -> corrupt type graph,
                              bitcoin serialize.h) */
                int targ_count = 0;
                uint32_t tnc = ts_node_named_child_count(qi_tmpl_args);
                for (uint32_t ti = 0; ti < tnc && targ_count < 15; ti++) {
                    TSNode targ = ts_node_named_child(qi_tmpl_args, ti);
                    if (ts_node_is_null(targ))
                        continue;
                    targs[targ_count++] = c_parse_type_node(ctx, targ);
                }
                if (targ_count > 0) {
                    const char **tpn = f->type_param_names;
                    if (tpn) {
                        base_ret = cbm_type_substitute(ctx->arena, base_ret, tpn, targs);
                    } else {
                        const char *fallback[] = {"T", "U", "V", "W", NULL};
                        base_ret = cbm_type_substitute(ctx->arena, base_ret, fallback, targs);
                    }
                    // If return type is still NAMED after substitution (no TYPE_PARAM was
                    // present), wrap as TEMPLATE with explicit args so downstream code
                    // (e.g., smart pointer dereference) can extract inner types.
                    // e.g., make_shared<Widget> returns NAMED("std.shared_ptr") →
                    //        TEMPLATE("std.shared_ptr", [Widget])
                    if (base_ret->kind == CBM_TYPE_NAMED) {
                        const CBMType **final_targs = (const CBMType **)cbm_arena_alloc(
                            ctx->arena, (targ_count + 1) * sizeof(const CBMType *));
                        for (int i = 0; i < targ_count; i++)
                            final_targs[i] = targs[i];
                        final_targs[targ_count] = NULL;
                        base_ret =
                            cbm_type_template(ctx->arena, base_ret->data.named.qualified_name,
                                              final_targs, targ_count);
                    }
                }
                const CBMType **rets =
                    (const CBMType **)cbm_arena_alloc(ctx->arena, 2 * sizeof(const CBMType *));
                rets[0] = base_ret;
                rets[1] = NULL;
                return cbm_type_func_replace_returns(ctx->arena, f->signature, rets);
            }
            return f->signature;
        }

        // Try as type (bare QN then module-prefixed)
        const CBMType *as_type = c_named_registered_type(ctx, qn);
        if (as_type)
            return as_type;

        // Try as enum member: Enum::Value → look up Enum type, return int/enum type
        const char *dot = strrchr(qn, '.');
        if (dot) {
            size_t prefix_len = (size_t)(dot - qn);
            char *enum_qn = (char *)cbm_arena_alloc(ctx->arena, prefix_len + 1);
            if (enum_qn) {
                memcpy(enum_qn, qn, prefix_len);
                enum_qn[prefix_len] = '\0';
                const CBMType *enum_type = c_named_registered_type(ctx, enum_qn);
                if (enum_type) {
                    return enum_type;
                }
            }

            // Template heuristic: T::member where T is a template param with default
            if (ctx->in_template && dot) {
                size_t prefix_len2 = (size_t)(dot - qn);
                char *scope_name = (char *)cbm_arena_alloc(ctx->arena, prefix_len2 + 1);
                if (scope_name) {
                    memcpy(scope_name, qn, prefix_len2);
                    scope_name[prefix_len2] = '\0';
                    const CBMType *default_type = c_resolve_template_param(ctx, scope_name);
                    if (default_type) {
                        default_type = c_simplify_type(ctx, default_type, false);
                        const char *default_qn = type_to_qn(default_type);
                        if (default_qn) {
                            // Try as method: DefaultType::member
                            const char *member = dot + 1;
                            const CBMRegisteredFunc *mf =
                                cbm_registry_lookup_method(ctx->registry, default_qn, member);
                            if (mf && mf->signature)
                                return mf->signature;
                            // Try as static function
                            const char *dep_qn =
                                cbm_arena_sprintf(ctx->arena, "%s.%s", default_qn, member);
                            const CBMRegisteredFunc *sf =
                                cbm_registry_lookup_func(ctx->registry, dep_qn);
                            if (sf && sf->signature)
                                return sf->signature;
                        }
                    }
                }
            }

            // Class::member of a class declared in another file: its signature
            // carries the return type a chained or auto receiver dispatches on.
            const char *scope_class =
                c_resolve_scope_class_qn(ctx, cbm_arena_strndup(ctx->arena, qn, prefix_len));
            const CBMRegisteredFunc *sm =
                scope_class ? c_lookup_scope_member(ctx, scope_class, dot + 1) : NULL;
            if (sm && sm->signature) {
                return sm->signature;
            }
        }

        return cbm_type_unknown();
    }

    // --- template_function: make_shared<Widget>, make_unique<Foo> ---
    // Returns a FUNC type whose return type is TEMPLATE(base_return, [explicit_args]).
    if (strcmp(kind, "template_function") == 0) {
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        TSNode args_node = ts_node_child_by_field_name(node, "arguments", 9);
        if (ts_node_is_null(name_node))
            return cbm_type_unknown();

        char *name = c_node_text(ctx, name_node);
        if (!name)
            return cbm_type_unknown();

        // Look up the function — handle both simple and qualified names
        const CBMRegisteredFunc *f = NULL;
        const char *nk = ts_node_type(name_node);
        if (strcmp(nk, "qualified_identifier") == 0 || strcmp(nk, "scoped_identifier") == 0) {
            // Qualified: std::make_shared → std.make_shared
            const char *qn = c_build_qn(ctx, name);
            f = cbm_registry_lookup_func(ctx->registry, qn);
            if (!f && ctx->module_qn) {
                const char *mod_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, qn);
                f = cbm_registry_lookup_func(ctx->registry, mod_qn);
            }
        } else {
            const char *fqn = c_resolve_name(ctx, name);
            if (fqn)
                f = cbm_registry_lookup_func(ctx->registry, fqn);
        }
        if (!f || !f->signature)
            return cbm_type_unknown();
        return c_func_with_explicit_args(ctx, f, args_node, true);
    }

    // --- call_expression: f(args) ---
    if (strcmp(kind, "call_expression") == 0) {
        TSNode func_node = ts_node_child_by_field_name(node, "function", 8);
        if (ts_node_is_null(func_node))
            return cbm_type_unknown();

        // Special-case std::move/std::forward: return operand's type (rvalue ref)
        {
            const char *fk = ts_node_type(func_node);
            char *fname = NULL;
            if (strcmp(fk, "qualified_identifier") == 0 || strcmp(fk, "scoped_identifier") == 0 ||
                strcmp(fk, "identifier") == 0) {
                fname = c_node_text(ctx, func_node);
            } else if (strcmp(fk, "template_function") == 0) {
                TSNode name_node = ts_node_child_by_field_name(func_node, "name", 4);
                if (!ts_node_is_null(name_node))
                    fname = c_node_text(ctx, name_node);
            }
            if (fname && (strcmp(fname, "std::move") == 0 || strcmp(fname, "move") == 0 ||
                          strcmp(fname, "std::forward") == 0 || strcmp(fname, "forward") == 0)) {
                TSNode call_args = ts_node_child_by_field_name(node, "arguments", 9);
                if (!ts_node_is_null(call_args) && ts_node_named_child_count(call_args) > 0) {
                    TSNode first_arg = ts_node_named_child(call_args, 0);
                    if (!ts_node_is_null(first_arg)) {
                        const CBMType *arg_type = c_eval_expr_type(ctx, first_arg);
                        // Unwrap to base type — move/forward preserves the type
                        arg_type = c_simplify_type(ctx, arg_type, false);
                        if (!cbm_type_is_unknown(arg_type))
                            return arg_type;
                    }
                }
            }
        }

        const CBMType *func_type = c_eval_callee(ctx, func_node);
        if (!func_type)
            return cbm_type_unknown();
        // FUNC type -> return its return type
        if (func_type->kind == CBM_TYPE_FUNC && func_type->data.func.return_types &&
            func_type->data.func.return_types[0]) {
            const CBMType *ret = func_type->data.func.return_types[0];

            // Template param substitution: try receiver's template args (method calls)
            // then try TAD from call-site argument types (free function calls)
            bool needs_subst = (ret->kind == CBM_TYPE_TYPE_PARAM || ret->kind == CBM_TYPE_NAMED ||
                                ret->kind == CBM_TYPE_POINTER || ret->kind == CBM_TYPE_REFERENCE ||
                                ret->kind == CBM_TYPE_RVALUE_REF ||
                                ret->kind == CBM_TYPE_TEMPLATE || ret->kind == CBM_TYPE_SLICE);

            if (needs_subst) {
                bool substituted = false;

                // Strategy 1: method call on templated receiver — use receiver's template args
                if (strcmp(ts_node_type(func_node), "field_expression") == 0) {
                    TSNode arg_node = ts_node_child_by_field_name(func_node, "argument", 8);
                    if (!ts_node_is_null(arg_node)) {
                        const CBMType *obj_type = c_eval_expr_type(ctx, arg_node);
                        // Use false to preserve TEMPLATE type — we need template args
                        // for substitution, not the pointed-to type from operator->
                        obj_type = c_simplify_type(ctx, obj_type, false);
                        if (obj_type && obj_type->kind == CBM_TYPE_TEMPLATE &&
                            obj_type->data.template_type.template_args) {
                            /* The receiver's arguments are its CLASS's (Box<Bar>: T = Bar),
                             * so they bind to the class's parameter names, never to the
                             * method's own: a member template's names (`template <class U>
                             * U as(U)`) take explicit arguments only
                             * (c_func_with_explicit_args). Binding Bar to U typed
                             * `b.as(foo)` as Bar, and the out-of-line
                             * `template <class T> template <class... A> T &Box<T>::emplace`,
                             * registered with its own [A], lost T. */
                            const char *recv_qn = type_to_qn(obj_type);
                            const char **tpn = NULL;
                            if (recv_qn) {
                                const CBMRegisteredType *rrt =
                                    cbm_registry_lookup_type(ctx->registry, recv_qn);
                                if (!rrt && ctx->module_qn) {
                                    rrt = cbm_registry_lookup_type(
                                        ctx->registry, cbm_arena_sprintf(ctx->arena, "%s.%s",
                                                                         ctx->module_qn, recv_qn));
                                }
                                if (rrt && rrt->type_param_names)
                                    tpn = rrt->type_param_names;
                            }

                            // Build substitution from receiver template args
                            int nargs = obj_type->data.template_type.arg_count;
                            if (tpn) {
                                // Use actual type param names from class/function registration
                                ret =
                                    cbm_type_substitute(ctx->arena, ret, tpn,
                                                        obj_type->data.template_type.template_args);
                                substituted = true;
                            } else {
                                // Fallback: positional params T, K, V, T1, T2
                                const char *params[] = {"T", "K", "V", "T1", "T2", NULL};
                                const CBMType *pargs[5] = {NULL};
                                if (nargs > 0)
                                    pargs[0] = obj_type->data.template_type.template_args[0];
                                if (nargs > 0)
                                    pargs[1] = obj_type->data.template_type.template_args[0];
                                if (nargs > 1)
                                    pargs[2] = obj_type->data.template_type.template_args[1];
                                if (nargs > 0)
                                    pargs[3] = obj_type->data.template_type.template_args[0];
                                if (nargs > 1)
                                    pargs[4] = obj_type->data.template_type.template_args[1];
                                ret = cbm_type_substitute(ctx->arena, ret, params, pargs);
                                substituted = true;
                            }
                        }
                    }
                }

                // Strategy 2: TAD — deduce template params from call-site argument types
                if (!substituted) {
                    // Find the registered function to get its type_param_names and param_types
                    const CBMRegisteredFunc *rf = NULL;
                    const char *fn_type = ts_node_type(func_node);
                    if (strcmp(fn_type, "identifier") == 0) {
                        char *fname = c_node_text(ctx, func_node);
                        if (fname) {
                            const char *fqn = c_resolve_name(ctx, fname);
                            if (fqn)
                                rf = cbm_registry_lookup_func(ctx->registry, fqn);
                        }
                    } else if (strcmp(fn_type, "qualified_identifier") == 0 ||
                               strcmp(fn_type, "scoped_identifier") == 0) {
                        char *fname = c_node_text(ctx, func_node);
                        if (fname) {
                            const char *qn = c_build_qn(ctx, fname);
                            rf = cbm_registry_lookup_func(ctx->registry, qn);
                        }
                    } else if (strcmp(fn_type, "template_function") == 0) {
                        TSNode name_node = ts_node_child_by_field_name(func_node, "name", 4);
                        if (!ts_node_is_null(name_node)) {
                            char *fname = c_node_text(ctx, name_node);
                            if (fname) {
                                const char *nk = ts_node_type(name_node);
                                if (strcmp(nk, "qualified_identifier") == 0 ||
                                    strcmp(nk, "scoped_identifier") == 0) {
                                    const char *qn = c_build_qn(ctx, fname);
                                    rf = cbm_registry_lookup_func(ctx->registry, qn);
                                    if (!rf && ctx->module_qn) {
                                        rf = cbm_registry_lookup_func(
                                            ctx->registry, cbm_arena_sprintf(ctx->arena, "%s.%s",
                                                                             ctx->module_qn, qn));
                                    }
                                } else {
                                    const char *fqn = c_resolve_name(ctx, fname);
                                    if (fqn)
                                        rf = cbm_registry_lookup_func(ctx->registry, fqn);
                                }
                            }
                        }
                    }

                    if (rf && rf->type_param_names && rf->signature &&
                        rf->signature->kind == CBM_TYPE_FUNC &&
                        rf->signature->data.func.param_types) {
                        // Deduce: match call-site arg types against param types
                        // to bind type_param_names
                        int tp_count = 0;
                        while (rf->type_param_names[tp_count])
                            tp_count++;
                        if (tp_count > 0 && tp_count <= 8) {
                            const CBMType *deduced[8] = {NULL};
                            TSNode call_args = ts_node_child_by_field_name(node, "arguments", 9);
                            int pi = 0;
                            if (!ts_node_is_null(call_args)) {
                                uint32_t anc = ts_node_named_child_count(call_args);
                                for (uint32_t ai = 0;
                                     ai < anc && rf->signature->data.func.param_types[pi]; ai++) {
                                    TSNode carg = ts_node_named_child(call_args, ai);
                                    if (ts_node_is_null(carg))
                                        continue;
                                    const CBMType *arg_t = c_eval_expr_type(ctx, carg);
                                    if (cbm_type_is_unknown(arg_t)) {
                                        pi++;
                                        continue;
                                    }
                                    // Unwrap ref/ptr from param type
                                    const CBMType *param_t =
                                        rf->signature->data.func.param_types[pi];
                                    while (param_t && (param_t->kind == CBM_TYPE_REFERENCE ||
                                                       param_t->kind == CBM_TYPE_RVALUE_REF ||
                                                       param_t->kind == CBM_TYPE_POINTER)) {
                                        if (param_t->kind == CBM_TYPE_POINTER)
                                            param_t = param_t->data.pointer.elem;
                                        else
                                            param_t = param_t->data.reference.elem;
                                    }
                                    // If param type is TYPE_PARAM, bind it
                                    if (param_t && param_t->kind == CBM_TYPE_TYPE_PARAM) {
                                        for (int ti = 0; ti < tp_count; ti++) {
                                            if (strcmp(rf->type_param_names[ti],
                                                       param_t->data.type_param.name) == 0) {
                                                // Unwrap ref/ptr from actual arg too
                                                const CBMType *unwrapped = arg_t;
                                                while (unwrapped &&
                                                       (unwrapped->kind == CBM_TYPE_REFERENCE ||
                                                        unwrapped->kind == CBM_TYPE_RVALUE_REF ||
                                                        unwrapped->kind == CBM_TYPE_POINTER)) {
                                                    if (unwrapped->kind == CBM_TYPE_POINTER)
                                                        unwrapped = unwrapped->data.pointer.elem;
                                                    else
                                                        unwrapped = unwrapped->data.reference.elem;
                                                }
                                                if (!deduced[ti])
                                                    deduced[ti] = unwrapped;
                                                break;
                                            }
                                        }
                                    }
                                    pi++;
                                }
                            }
                            // Apply deduced substitutions
                            bool any_deduced = false;
                            for (int ti = 0; ti < tp_count; ti++) {
                                if (deduced[ti]) {
                                    any_deduced = true;
                                    break;
                                }
                            }
                            if (any_deduced) {
                                const CBMType *substituted_ret = cbm_type_substitute(
                                    ctx->arena, ret, rf->type_param_names, deduced);
                                if (substituted_ret)
                                    ret = substituted_ret;
                            }
                        }
                    }
                }
            }

            // Unwrap references in return type
            if (!ret)
                return cbm_type_unknown();
            if (ret->kind == CBM_TYPE_REFERENCE || ret->kind == CBM_TYPE_RVALUE_REF)
                ret = ret->data.reference.elem;
            return ret;
        }

        // Constructor call: Type(args) — if func_node resolves to a named type
        if (func_type->kind == CBM_TYPE_NAMED) {
            return func_type;
        }

        return cbm_type_unknown();
    }

    // --- new_expression: new Foo(args) ---
    if (strcmp(kind, "new_expression") == 0) {
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(type_node)) {
            return cbm_type_pointer(ctx->arena, c_parse_type_node(ctx, type_node));
        }
        // Try first named child
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode child = ts_node_named_child(node, i);
            const char *ck = ts_node_type(child);
            if (strcmp(ck, "type_identifier") == 0 || strcmp(ck, "template_type") == 0 ||
                strcmp(ck, "scoped_type_identifier") == 0 || strcmp(ck, "primitive_type") == 0) {
                return cbm_type_pointer(ctx->arena, c_parse_type_node(ctx, child));
            }
        }
        return cbm_type_pointer(ctx->arena, cbm_type_unknown());
    }

    // --- delete_expression ---
    if (strcmp(kind, "delete_expression") == 0) {
        return cbm_type_unknown(); // void
    }

    // --- subscript_expression: a[i] ---
    if (strcmp(kind, "subscript_expression") == 0) {
        TSNode arg_node = ts_node_child_by_field_name(node, "argument", 8);
        if (ts_node_is_null(arg_node))
            return cbm_type_unknown();
        const CBMType *arr_type = c_eval_expr_type(ctx, arg_node);
        if (!arr_type)
            return cbm_type_unknown();

        // Array/slice: return element
        if (arr_type->kind == CBM_TYPE_SLICE)
            return arr_type->data.slice.elem;
        if (arr_type->kind == CBM_TYPE_POINTER)
            return arr_type->data.pointer.elem;

        // Template with operator[]: return via method lookup
        const char *qn = type_to_qn(c_simplify_type(ctx, arr_type, false));
        if (qn) {
            const CBMRegisteredFunc *op =
                cbm_registry_lookup_method(ctx->registry, qn, "operator[]");
            if (op && op->signature && op->signature->kind == CBM_TYPE_FUNC &&
                op->signature->data.func.return_types && op->signature->data.func.return_types[0]) {
                const CBMType *ret = op->signature->data.func.return_types[0];
                if (ret->kind == CBM_TYPE_REFERENCE)
                    ret = ret->data.reference.elem;

                // Substitute template params
                if (ret->kind == CBM_TYPE_TYPE_PARAM && arr_type->kind == CBM_TYPE_TEMPLATE) {
                    const char *params[] = {"T", "K", "V", NULL};
                    const CBMType *args[3] = {NULL};
                    int nargs = arr_type->data.template_type.arg_count;
                    if (nargs > 0)
                        args[0] = arr_type->data.template_type.template_args[0];
                    if (nargs > 0)
                        args[1] = arr_type->data.template_type.template_args[0];
                    if (nargs > 1)
                        args[2] = arr_type->data.template_type.template_args[1];
                    ret = cbm_type_substitute(ctx->arena, ret, params, args);
                }
                return ret;
            }
        }
        return cbm_type_unknown();
    }

    // --- cast expressions ---
    if (strcmp(kind, "cast_expression") == 0) {
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(type_node))
            return c_parse_type_node(ctx, type_node);
        // Fallback: first named child might be type_descriptor
        if (ts_node_named_child_count(node) > 0) {
            TSNode first = ts_node_named_child(node, 0);
            if (strcmp(ts_node_type(first), "type_descriptor") == 0)
                return c_parse_type_node(ctx, first);
        }
        return cbm_type_unknown();
    }
    if (strcmp(kind, "static_cast_expression") == 0 ||
        strcmp(kind, "dynamic_cast_expression") == 0 ||
        strcmp(kind, "reinterpret_cast_expression") == 0 ||
        strcmp(kind, "const_cast_expression") == 0) {
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(type_node))
            return c_parse_type_node(ctx, type_node);
        return cbm_type_unknown();
    }

    // --- unary_expression: *p, &x, !x, -x ---
    if (strcmp(kind, "unary_expression") == 0) {
        TSNode operand = ts_node_child_by_field_name(node, "argument", 8);
        if (ts_node_is_null(operand)) {
            // Try "operand" field name
            operand = ts_node_child_by_field_name(node, "operand", 7);
        }
        if (ts_node_is_null(operand))
            return cbm_type_unknown();

        // Get operator from first non-named child
        for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
            TSNode child = ts_node_child(node, i);
            if (!ts_node_is_named(child)) {
                char *op = c_node_text(ctx, child);
                if (!op)
                    continue;
                if (strcmp(op, "*") == 0) {
                    const CBMType *inner = c_eval_expr_type(ctx, operand);
                    inner = c_simplify_type(ctx, inner, false);
                    // TEMPLATE with operator*(): look up and substitute return type
                    if (inner && inner->kind == CBM_TYPE_TEMPLATE) {
                        const char *tqn = inner->data.template_type.template_name;
                        const CBMRegisteredFunc *opf = c_lookup_member(ctx, tqn, "operator*");
                        if (opf && c_smart_pointee(inner)) {
                            return c_smart_pointee(inner);
                        }
                        if (opf && opf->signature && opf->signature->kind == CBM_TYPE_FUNC &&
                            opf->signature->data.func.return_types &&
                            opf->signature->data.func.return_types[0]) {
                            const CBMType *ret = opf->signature->data.func.return_types[0];
                            const CBMRegisteredType *rt =
                                cbm_registry_lookup_type(ctx->registry, tqn);
                            if (!rt && ctx->module_qn) {
                                rt = cbm_registry_lookup_type(
                                    ctx->registry,
                                    cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, tqn));
                            }
                            if (rt && rt->type_param_names) {
                                ret = cbm_type_substitute(ctx->arena, ret, rt->type_param_names,
                                                          inner->data.template_type.template_args);
                            } else {
                                const char *fb[] = {"T", "K", "V", NULL};
                                const CBMType *fa[3] = {NULL};
                                int na = inner->data.template_type.arg_count;
                                if (na > 0)
                                    fa[0] = inner->data.template_type.template_args[0];
                                if (na > 1)
                                    fa[1] = inner->data.template_type.template_args[1];
                                if (na > 2)
                                    fa[2] = inner->data.template_type.template_args[2];
                                ret = cbm_type_substitute(ctx->arena, ret, fb, fa);
                            }
                            if (ret->kind == CBM_TYPE_REFERENCE)
                                ret = ret->data.reference.elem;
                            return ret;
                        }
                    }
                    return cbm_type_deref(inner);
                }
                if (strcmp(op, "&") == 0) {
                    return cbm_type_pointer(ctx->arena, c_eval_expr_type(ctx, operand));
                }
                if (strcmp(op, "!") == 0 || strcmp(op, "~") == 0) {
                    return c_eval_expr_type(ctx, operand);
                }
                if (strcmp(op, "-") == 0 || strcmp(op, "+") == 0) {
                    return c_eval_expr_type(ctx, operand);
                }
                break;
            }
        }
        return cbm_type_unknown();
    }

    // --- pointer_expression: *p or &x (C tree-sitter uses this instead of unary_expression) ---
    if (strcmp(kind, "pointer_expression") == 0) {
        TSNode arg = ts_node_child_by_field_name(node, "argument", 8);
        if (ts_node_is_null(arg))
            return cbm_type_unknown();
        // Check operator
        for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
            TSNode child = ts_node_child(node, i);
            if (!ts_node_is_named(child)) {
                char *op = c_node_text(ctx, child);
                if (op && strcmp(op, "*") == 0) {
                    const CBMType *inner = c_eval_expr_type(ctx, arg);
                    inner = c_simplify_type(ctx, inner, false);
                    if (inner && inner->kind == CBM_TYPE_TEMPLATE) {
                        const char *tqn = inner->data.template_type.template_name;
                        const CBMRegisteredFunc *opf = c_lookup_member(ctx, tqn, "operator*");
                        if (opf && c_smart_pointee(inner)) {
                            return c_smart_pointee(inner);
                        }
                        if (opf && opf->signature && opf->signature->kind == CBM_TYPE_FUNC &&
                            opf->signature->data.func.return_types &&
                            opf->signature->data.func.return_types[0]) {
                            const CBMType *ret = opf->signature->data.func.return_types[0];
                            const CBMRegisteredType *rt =
                                cbm_registry_lookup_type(ctx->registry, tqn);
                            if (!rt && ctx->module_qn) {
                                rt = cbm_registry_lookup_type(
                                    ctx->registry,
                                    cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, tqn));
                            }
                            if (rt && rt->type_param_names) {
                                ret = cbm_type_substitute(ctx->arena, ret, rt->type_param_names,
                                                          inner->data.template_type.template_args);
                            } else {
                                const char *fb[] = {"T", "K", "V", NULL};
                                const CBMType *fa[3] = {NULL};
                                int na = inner->data.template_type.arg_count;
                                if (na > 0)
                                    fa[0] = inner->data.template_type.template_args[0];
                                if (na > 1)
                                    fa[1] = inner->data.template_type.template_args[1];
                                if (na > 2)
                                    fa[2] = inner->data.template_type.template_args[2];
                                ret = cbm_type_substitute(ctx->arena, ret, fb, fa);
                            }
                            if (ret->kind == CBM_TYPE_REFERENCE)
                                ret = ret->data.reference.elem;
                            return ret;
                        }
                    }
                    return cbm_type_deref(inner);
                }
                if (op && strcmp(op, "&") == 0)
                    return cbm_type_pointer(ctx->arena, c_eval_expr_type(ctx, arg));
                break;
            }
        }
        return cbm_type_unknown();
    }

    // --- update_expression: ++i, i++ ---
    if (strcmp(kind, "update_expression") == 0) {
        TSNode operand = ts_node_child_by_field_name(node, "argument", 8);
        if (!ts_node_is_null(operand))
            return c_eval_expr_type(ctx, operand);
        return cbm_type_unknown();
    }

    // --- binary_expression ---
    if (strcmp(kind, "binary_expression") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        // Check operator for comparison (returns bool)
        for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
            TSNode child = ts_node_child(node, i);
            if (!ts_node_is_named(child)) {
                char *op = c_node_text(ctx, child);
                if (op && (strcmp(op, "==") == 0 || strcmp(op, "!=") == 0 || strcmp(op, "<") == 0 ||
                           strcmp(op, ">") == 0 || strcmp(op, "<=") == 0 || strcmp(op, ">=") == 0 ||
                           strcmp(op, "&&") == 0 || strcmp(op, "||") == 0)) {
                    return cbm_type_builtin(ctx->arena, "bool");
                }
                break;
            }
        }
        if (!ts_node_is_null(left))
            return c_eval_expr_type(ctx, left);
        return cbm_type_unknown();
    }

    // --- conditional_expression: a ? b : c ---
    if (strcmp(kind, "conditional_expression") == 0) {
        TSNode consequence = ts_node_child_by_field_name(node, "consequence", 11);
        if (!ts_node_is_null(consequence))
            return c_eval_expr_type(ctx, consequence);
        return cbm_type_unknown();
    }

    // --- parenthesized_expression: (expr) ---
    if (strcmp(kind, "parenthesized_expression") == 0 && ts_node_named_child_count(node) > 0) {
        return c_eval_expr_type(ctx, ts_node_named_child(node, 0));
    }

    // --- comma_expression ---
    if (strcmp(kind, "comma_expression") == 0) {
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        if (!ts_node_is_null(right))
            return c_eval_expr_type(ctx, right);
        return cbm_type_unknown();
    }

    // --- sizeof / alignof ---
    if (strcmp(kind, "sizeof_expression") == 0 || strcmp(kind, "alignof_expression") == 0) {
        return cbm_type_builtin(ctx->arena, "size_t");
    }

    // --- lambda_expression ---
    if (strcmp(kind, "lambda_expression") == 0) {
        const CBMType *ret_type = NULL;

        // Phase A: trailing return type on declarator (e.g., [](int x) -> Widget { ... })
        TSNode declarator = ts_node_child_by_field_name(node, "declarator", 10);
        if (!ts_node_is_null(declarator)) {
            uint32_t dnc = ts_node_named_child_count(declarator);
            for (uint32_t di = 0; di < dnc; di++) {
                TSNode ch = ts_node_named_child(declarator, di);
                if (strcmp(ts_node_type(ch), "trailing_return_type") == 0) {
                    TSNode type_desc =
                        ts_node_named_child_count(ch) > 0 ? ts_node_named_child(ch, 0) : ch;
                    ret_type = c_parse_type_node(ctx, type_desc);
                    break;
                }
            }
        }

        // Phase B: infer from body's immediate return statements (no descent into nested lambdas)
        if (!ret_type || cbm_type_is_unknown(ret_type)) {
            TSNode body = ts_node_child_by_field_name(node, "body", 4);
            if (!ts_node_is_null(body)) {
                uint32_t bnc = ts_node_named_child_count(body);
                for (uint32_t bi = 0; bi < bnc; bi++) {
                    TSNode stmt = ts_node_named_child(body, bi);
                    if (ts_node_is_null(stmt))
                        continue;
                    const char *sk = ts_node_type(stmt);
                    // Skip nested lambdas, loops, etc. — only immediate returns
                    if (strcmp(sk, "return_statement") == 0) {
                        if (ts_node_named_child_count(stmt) > 0) {
                            TSNode ret_expr = ts_node_named_child(stmt, 0);
                            ret_type = c_eval_expr_type(ctx, ret_expr);
                        }
                        break; // first return only
                    }
                }
            }
        }

        if (ret_type && !cbm_type_is_unknown(ret_type)) {
            const CBMType **ret_types =
                (const CBMType **)cbm_arena_alloc(ctx->arena, 2 * sizeof(const CBMType *));
            if (ret_types) {
                ret_types[0] = ret_type;
                ret_types[1] = NULL;
                return cbm_type_func(ctx->arena, NULL, NULL, ret_types);
            }
        }
        return cbm_type_func(ctx->arena, NULL, NULL, NULL);
    }

    // --- co_await_expression: co_await expr → evaluate operand, return await_resume type ---
    if (strcmp(kind, "co_await_expression") == 0) {
        if (ts_node_named_child_count(node) > 0) {
            TSNode operand = ts_node_named_child(node, 0);
            const CBMType *op_type = c_eval_expr_type(ctx, operand);
            // co_await returns the result of operator co_await or the awaitable's await_resume
            // Heuristic: if operand is a template type (e.g., Task<T>), return first template arg
            op_type = c_simplify_type(ctx, op_type, false);
            if (op_type && op_type->kind == CBM_TYPE_TEMPLATE &&
                op_type->data.template_type.arg_count > 0) {
                return op_type->data.template_type.template_args[0];
            }
            // Fallback: check for await_resume method
            const char *op_qn = type_to_qn(op_type);
            if (op_qn) {
                const CBMRegisteredFunc *ar = c_lookup_member(ctx, op_qn, "await_resume");
                if (ar && ar->signature && ar->signature->kind == CBM_TYPE_FUNC &&
                    ar->signature->data.func.return_types &&
                    ar->signature->data.func.return_types[0]) {
                    return ar->signature->data.func.return_types[0];
                }
            }
        }
        return cbm_type_unknown();
    }

    // --- fold_expression: (args op ...) → return type of operand ---
    if (strcmp(kind, "fold_expression") == 0) {
        // Fold expressions apply a binary operator across a parameter pack.
        // The result type is the type of the operator applied to the pack elements.
        // Heuristic: return the type of the first named child that isn't an operator.
        uint32_t fnc = ts_node_named_child_count(node);
        for (uint32_t fi = 0; fi < fnc; fi++) {
            TSNode child = ts_node_named_child(node, fi);
            if (!ts_node_is_null(child)) {
                const CBMType *ct = c_eval_expr_type(ctx, child);
                if (!cbm_type_is_unknown(ct))
                    return ct;
            }
        }
        return cbm_type_unknown();
    }

    // --- requires_expression: requires(T x) { x.method(); } → bool ---
    if (strcmp(kind, "requires_expression") == 0) {
        return cbm_type_builtin(ctx->arena, "bool");
    }

    // --- generic_expression: _Generic(expr, type1: val1, type2: val2, ...) ---
    if (strcmp(kind, "generic_expression") == 0) {
        // C11 _Generic: evaluate the controlling expression's type,
        // then match against the association list.
        // Heuristic: return the type of the first non-default association value.
        uint32_t gnc = ts_node_named_child_count(node);
        for (uint32_t gi = 1; gi < gnc; gi++) {
            TSNode assoc = ts_node_named_child(node, gi);
            if (!ts_node_is_null(assoc)) {
                // Each association may have type + value children
                uint32_t anc = ts_node_named_child_count(assoc);
                if (anc > 0) {
                    TSNode val = ts_node_named_child(assoc, anc - 1);
                    const CBMType *vt = c_eval_expr_type(ctx, val);
                    if (!cbm_type_is_unknown(vt))
                        return vt;
                }
            }
        }
        return cbm_type_unknown();
    }

    // --- Literals ---
    if (strcmp(kind, "number_literal") == 0) {
        char *text = c_node_text(ctx, node);
        if (text) {
            // Check for float suffix or decimal point
            for (const char *p = text; *p; p++) {
                if (*p == '.' || *p == 'f' || *p == 'F' || *p == 'e' || *p == 'E')
                    return cbm_type_builtin(ctx->arena, "double");
            }
        }
        return cbm_type_builtin(ctx->arena, "int");
    }
    if (strcmp(kind, "string_literal") == 0 || strcmp(kind, "concatenated_string") == 0 ||
        strcmp(kind, "raw_string_literal") == 0) {
        // C and C++ string literals are const char*, not std::string
        // (std::string requires explicit construction or "hello"s suffix)
        return cbm_type_pointer(ctx->arena, cbm_type_builtin(ctx->arena, "char"));
    }
    if (strcmp(kind, "char_literal") == 0) {
        return cbm_type_builtin(ctx->arena, "char");
    }
    if (strcmp(kind, "true") == 0 || strcmp(kind, "false") == 0) {
        return cbm_type_builtin(ctx->arena, "bool");
    }
    if (strcmp(kind, "null") == 0 || strcmp(kind, "nullptr") == 0) {
        return cbm_type_pointer(ctx->arena, cbm_type_unknown());
    }

    // --- compound_literal_expression: (Type){...} ---
    if (strcmp(kind, "compound_literal_expression") == 0) {
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(type_node))
            return c_parse_type_node(ctx, type_node);
        return cbm_type_unknown();
    }

    // --- assignment_expression: a = b (returns LHS type) ---
    if (strcmp(kind, "assignment_expression") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        if (!ts_node_is_null(left))
            return c_eval_expr_type(ctx, left);
        return cbm_type_unknown();
    }

    // --- initializer_list: {1, 2, 3} ---
    if (strcmp(kind, "initializer_list") == 0) {
        return cbm_type_unknown(); // context-dependent
    }

    return cbm_type_unknown();
}

// ============================================================================
// c_lookup_member: method/field lookup with base class traversal
// ============================================================================

// Build "<module_qn>.<type_qn>" into a caller-provided stack buffer, replacing the
// vsnprintf("%s.%s") path (whose %s does a strlen of both args) that otherwise
// dominates the kernel cross-file resolve miss cascade. Uses the cached module_qn_len.
// Returns buf on success, or NULL if the result would not fit (caller falls back to
// cbm_arena_sprintf). The buffer is only read by the immediate registry lookup — a
// stack lifetime is sufficient (the QN is never retained).
static const char *c_build_module_prefixed(const CLSPContext *ctx, const char *type_qn, char *buf,
                                           size_t bufsz) {
    size_t mlen = ctx->module_qn_len;
    size_t tlen = strlen(type_qn);
    if (mlen + 1 + tlen + 1 > bufsz)
        return NULL; // would truncate → fall back to arena sprintf
    memcpy(buf, ctx->module_qn, mlen);
    buf[mlen] = '.';
    memcpy(buf + mlen + 1, type_qn, tlen);
    buf[mlen + 1 + tlen] = '\0';
    return buf;
}

/* A miss of a call target (c_lookup_call_target) in the memo of misses. A type
 * question may still find an answer then; its own miss holds for both. */
#define C_CALL_TARGET_SALT 0x9e3779b97f4a7c15ULL

// FNV-1a over (type_qn, 0xff separator, member_name) for the negative-lookup memo.
// 0 is remapped to 1 so it can serve as the empty-slot sentinel.
static uint64_t c_neg_memo_hash(const char *type_qn, const char *member_name) {
    uint64_t h = 1469598103934665603ULL; // FNV-1a offset basis
    for (const unsigned char *p = (const unsigned char *)type_qn; *p; p++) {
        h ^= (uint64_t)*p;
        h *= 1099511628211ULL;
    }
    h ^= (uint64_t)0xffu;
    h *= 1099511628211ULL;
    for (const unsigned char *p = (const unsigned char *)member_name; *p; p++) {
        h ^= (uint64_t)*p;
        h *= 1099511628211ULL;
    }
    return h ? h : 1ULL;
}

// Open-addressing uint64 hash set, 0 = empty slot. Shared by the negative-lookup
// memo and the emitted-field-reference set; both are malloc-owned by the context.
static bool c_u64_set_contains(const uint64_t *table, int cap, uint64_t h) {
    if (!table || cap == 0)
        return false;
    uint64_t mask = (uint64_t)cap - 1;
    for (uint64_t i = h & mask;; i = (i + 1) & mask) {
        uint64_t slot = table[i];
        if (slot == 0)
            return false; // empty slot → not present
        if (slot == h)
            return true;
    }
}

// Returns true when h was not in the set before this call. Lazy alloc /
// grow-by-rehash at 70% load. On OOM the set stays as it is and h counts as new:
// every caller is correct without the set, it only saves repeated work.
static bool c_u64_set_insert(uint64_t **table, int *cap, int *count, uint64_t h) {
    if (*table == NULL) {
        uint64_t *nm = (uint64_t *)calloc(1024, sizeof(uint64_t));
        if (!nm)
            return true;
        *table = nm;
        *cap = 1024;
        *count = 0;
    } else if ((*count + 1) * 10 >= *cap * 7) {
        int new_cap = *cap * 2;
        uint64_t *nm = (uint64_t *)calloc((size_t)new_cap, sizeof(uint64_t));
        if (nm) {
            uint64_t nmask = (uint64_t)new_cap - 1;
            for (int j = 0; j < *cap; j++) {
                uint64_t v = (*table)[j];
                if (v == 0)
                    continue;
                uint64_t k = v & nmask;
                while (nm[k] != 0)
                    k = (k + 1) & nmask;
                nm[k] = v;
            }
            free(*table);
            *table = nm;
            *cap = new_cap;
        }
        // if calloc failed: keep the existing table (load may exceed 70%, still correct)
    }
    uint64_t mask = (uint64_t)*cap - 1;
    for (uint64_t i = h & mask;; i = (i + 1) & mask) {
        if ((*table)[i] == 0) {
            (*table)[i] = h;
            (*count)++;
            return true;
        }
        if ((*table)[i] == h)
            return false; // already recorded
    }
}

/* The scopes open at the use, for the memo of misses: what a bare name means
 * depends on them (c_class_by_short_name). 0 where none is, as in all of C. */
static uint64_t c_scope_hash(const CLSPContext *ctx) {
    uint64_t opened = (uint64_t)ctx->using_ns_count + (uint64_t)ctx->using_decl_count;
    if (!ctx->current_namespace && !ctx->enclosing_class_qn && !opened) {
        return 0;
    }
    return c_neg_memo_hash(ctx->current_namespace ? ctx->current_namespace : "",
                           ctx->enclosing_class_qn ? ctx->enclosing_class_qn : "") +
           opened;
}

static bool c_neg_memo_contains(const CLSPContext *ctx, uint64_t h) {
    return c_u64_set_contains(ctx->neg_memo, ctx->neg_memo_cap, h);
}

static void c_neg_memo_insert(CLSPContext *ctx, uint64_t h) {
    // On OOM the memo is silently disabled (correctness is unaffected — the full
    // cascade still runs).
    (void)c_u64_set_insert(&ctx->neg_memo, &ctx->neg_memo_cap, &ctx->neg_memo_count, h);
}

static void c_u64_set_free(uint64_t **table, int *cap, int *count) {
    free(*table);
    *table = NULL;
    *cap = 0;
    *count = 0;
}

static void c_neg_memo_free(CLSPContext *ctx) {
    c_u64_set_free(&ctx->neg_memo, &ctx->neg_memo_cap, &ctx->neg_memo_count);
    c_u64_set_free(&ctx->field_ref_seen, &ctx->field_ref_seen_cap, &ctx->field_ref_seen_count);
    c_u64_set_free(&ctx->include_set, &ctx->include_set_cap, &ctx->include_set_count);
    c_u64_set_free(&ctx->scope_misses, &ctx->scope_misses_cap, &ctx->scope_misses_count);
    cbm_free(CBM_MEM_CLASS_EXTRACT, ctx->member_owners);
    ctx->member_owners = NULL;
    ctx->member_owner_cap = 0;
    ctx->member_owner_count = 0;
}

// True when qn is `prefix` followed by a '.' segment boundary.
static bool c_qn_in_module(const char *qn, const char *prefix) {
    size_t plen = prefix ? strlen(prefix) : 0;
    return plen > 0 && strncmp(qn, prefix, plen) == 0 && qn[plen] == '.';
}

// True when qn starts with the project's name: not a built-in library type.
static bool c_qn_in_project(const CLSPContext *ctx, const char *qn) {
    size_t root = ctx->module_qn ? strcspn(ctx->module_qn, ".") : 0;
    return root > 0 && strncmp(qn, ctx->module_qn, root) == 0 && qn[root] == '.';
}

/* Whether the file itself includes the header, or the source file, with this
 * module QN (CBM_C_SOURCE_INCLUDE). */
static bool c_includes_module(CLSPContext *ctx, const char *module, bool source) {
    for (; ctx->include_set_seen < ctx->include_count; ctx->include_set_seen++) {
        const char *path = ctx->include_paths[ctx->include_set_seen];
        const char *kind = path && strcmp(path, CBM_C_SOURCE_INCLUDE) == 0 ? path : "";
        (void)c_u64_set_insert(&ctx->include_set, &ctx->include_set_cap, &ctx->include_set_count,
                               c_neg_memo_hash(ctx->include_ns_qns[ctx->include_set_seen], kind));
    }
    return c_u64_set_contains(ctx->include_set, ctx->include_set_cap,
                              c_neg_memo_hash(module, source ? CBM_C_SOURCE_INCLUDE : ""));
}

/* Whether the last parts of a QN are this scope. */
static bool c_ends_with_scope(const char *qn, size_t qn_len, const char *scope, size_t len) {
    return qn_len >= len && memcmp(qn + qn_len - len, scope, len) == 0 &&
           (qn_len == len || qn[qn_len - len - 1] == '.');
}

/* Whether the class `qn`, or one it derives from, is this scope. Each class is asked
 * once for a scope, however many derive from it; a search that ended at its limit
 * answers only for classes at least as far from the one it is for. */
#define C_SCOPE_MISS(key, from) (((key) + (uint64_t)((from) + 2) * 0x9e3779b97f4a7c15ULL) | 1)
static bool c_class_has_scope(CLSPContext *ctx, const char *qn, const char *scope, size_t len,
                              int depth) {
    if (!qn || depth > CBM_LSP_MAX_LOOKUP_DEPTH) {
        ctx->scope_cut |= qn != NULL;
        return false;
    }
    if (c_ends_with_scope(qn, strlen(qn), scope, len)) {
        return true;
    }
    uint64_t key = c_neg_memo_hash(qn, "");
    for (size_t i = 0; i < len; i++) {
        key = (key ^ (unsigned char)scope[i]) * 1099511628211ULL;
    }
    /* One entry for a full search, one for each depth a cut one began at. */
    for (int from = -1; from <= depth; from++) {
        if (c_u64_set_contains(ctx->scope_misses, ctx->scope_misses_cap,
                               C_SCOPE_MISS(key, from))) {
            ctx->scope_cut |= from >= 0;
            return false;
        }
    }
    CBM_LSP_WORK(1);
    const bool cut_before = ctx->scope_cut;
    ctx->scope_cut = false; /* of this class alone */
    const CBMRegisteredType *type = cbm_registry_lookup_type(ctx->registry, qn);
    const char *const *base = type ? type->embedded_types : NULL;
    for (; base && *base; base++) {
        if (c_class_has_scope(ctx, *base, scope, len, depth + 1)) {
            return true;
        }
    }
    (void)c_u64_set_insert(&ctx->scope_misses, &ctx->scope_misses_cap, &ctx->scope_misses_count,
                           C_SCOPE_MISS(key, ctx->scope_cut ? depth : -1));
    ctx->scope_cut |= cut_before;
    return false;
}

/* Whether a name written without a qualifier finds what `scope` (`len` bytes, the
 * namespaces and classes around it) holds: it is a namespace around the use or
 * one opened with `using namespace`, the enclosing class or a base of it. A name
 * another file wrote (`elsewhere`: the return type of its function) was looked up
 * from there. Of the scopes around the use only the outermost namespace, which
 * the files of a project share, still speaks for it. */
static bool c_scope_open(CLSPContext *ctx, const char *scope, size_t len, bool elsewhere) {
    const char *ns = ctx->current_namespace;
    if (ns && c_qn_in_module(ns, ctx->module_qn)) {
        ns += ctx->module_qn_len + 1;
        const size_t ns_len = strlen(ns);
        if (len <= ns_len && memcmp(ns, scope, len) == 0 && (ns[len] == '.' || ns[len] == '\0') &&
            (!elsewhere || !memchr(scope, '.', len))) {
            return true;
        }
    }
    for (int i = 0; i < ctx->using_ns_count; i++) {
        const char *opened = ctx->using_namespaces[i];
        if (c_ends_with_scope(scope, len, opened, strlen(opened))) {
            return true;
        }
    }
    return !elsewhere && c_class_has_scope(ctx, ctx->enclosing_class_qn, scope, len, 0);
}

/* The registered type whose QN is the first `len` bytes of `qn`, then `tail`. On
 * the stack: this is asked for every candidate of every call. */
static const CBMRegisteredType *c_type_of_parts(const CLSPContext *ctx, const char *qn, size_t len,
                                                const char *tail) {
    char buf[1024];
    int n = snprintf(buf, sizeof(buf), "%.*s%s", (int)len, qn, tail);
    return n > 0 && (size_t)n < sizeof(buf) ? cbm_registry_lookup_type(ctx->registry, buf) : NULL;
}

/* Whether the class is nested in another one. */
static bool c_class_is_nested(const CLSPContext *ctx, const char *qn) {
    const char *dot = strrchr(qn, '.');
    return dot && c_type_of_parts(ctx, qn, (size_t)(dot - qn), "") != NULL;
}

#define C_NAMED_CLASS "class" /* the kind of an entry of include_set for `class Counter;` */

/* Whether another source file keeps the class for itself. Not when this file includes
 * it or says `class Counter;`, nor when it lies beside this one, a header, which it may
 * include after the class. */
static bool c_class_private(CLSPContext *ctx, const CBMRegisteredType *type) {
    const char *module = type->origin_module;
    if (!type->in_source_file || !module || c_qn_in_module(type->qualified_name, ctx->module_qn) ||
        c_includes_module(ctx, module, true) ||
        c_u64_set_contains(ctx->include_set, ctx->include_set_cap,
                           c_neg_memo_hash(type->short_name, C_NAMED_CLASS))) {
        return false;
    }
    char folder[1024];
    const char *last = strrchr(module, '.');
    int len = last ? snprintf(folder, sizeof(folder), "%.*s", (int)(last - module), module) : 0;
    return len <= 0 || (size_t)len >= sizeof(folder) || !c_includes_module(ctx, folder, true);
}

/* The next part of a dotted type name, template arguments left out:
 * `SkipList<Key, Cmp>.Iterator` gives SkipList, then Iterator. */
static bool c_next_name_part(const char **at, const char **part, size_t *len) {
    const char *s = *at;
    while (*s == '.' || *s == ' ') {
        s++;
    }
    *part = s;
    *len = strcspn(s, ". <");
    s += *len;
    int depth = 0;
    while (*s == '<' || (depth > 0 && *s)) {
        depth += *s == '<' ? 1 : *s == '>' ? -1 : 0;
        s++;
    }
    *at = s;
    return *len > 0;
}

static bool c_qn_has_part(const char *qn, const char *part, size_t len) {
    const char *have;
    size_t have_len;
    while (c_next_name_part(&qn, &have, &have_len)) {
        if (have_len == len && strncmp(have, part, len) == 0) {
            return true;
        }
    }
    return false;
}

/* Whether one of the qualifiers the source wrote in `type_qn` stands in the
 * class `cand`; true without any. A name the project's own modules prefix was
 * completed by this resolver. No match proves nothing: the qualifier may be a
 * derived class, an alias, a macro. */
static bool c_written_name_fits(const CLSPContext *ctx, const char *type_qn, const char *cand) {
    if (!strchr(type_qn, '.') || c_qn_in_project(ctx, type_qn)) {
        return true;
    }
    const char *want;
    const char *next;
    size_t want_len;
    size_t next_len;
    bool qualified = false;
    bool more = c_next_name_part(&type_qn, &want, &want_len);
    while (more && (more = c_next_name_part(&type_qn, &next, &next_len))) {
        if (c_qn_has_part(cand, want, want_len)) {
            return true;
        }
        qualified = true;
        want = next;
        want_len = next_len;
    }
    return !qualified;
}

/* What the qualifiers written for a type name say of a class: 1 one of them stands
 * in the class's own scope (`lib::Doc` for lib::v2::Doc of an inline namespace), -1
 * none does, which may be an alias or a macro, 0 there are none. A `using lib::Doc;`
 * of the file counts for a bare `Doc`. */
static int c_written_scope_says(const CLSPContext *ctx, const char *type_qn,
                                const CBMRegisteredType *type) {
    const char *scope = type->qualified_name;
    scope += type->origin_module ? strlen(type->origin_module) + 1 : 0;
    const char *dot = strchr(type_qn, '.');
    if (dot && !c_qn_in_project(ctx, type_qn)) {
        return c_written_name_fits(ctx, type_qn, scope) ? 1 : -1;
    }
    const char *bare = ctx->using_decl_count > 0 ? c_module_bare_name(ctx, type_qn) : NULL;
    int says = 0;
    for (int i = 0; bare && says <= 0 && i < ctx->using_decl_count; i++) {
        if (strcmp(ctx->using_decl_names[i], bare) == 0) {
            says = c_written_name_fits(ctx, ctx->using_decl_qns[i], scope) ? 1 : -1;
        }
    }
    return says;
}

/* Whether the name at the use can mean the class: the qualifiers written for it
 * say so (`scoped`: the name shares more than its last part with the class), or
 * there are none and it stands at the top level of its file (in C every struct
 * does) or in a scope that is open there. A bare `Node` is not Links::Node. A typedef
 * is out of reach: `typedef struct Engine Engine;` in one header must not hide the
 * struct that another one defines. */
static bool c_class_in_reach(CLSPContext *ctx, const CBMRegisteredType *type, const char *type_qn,
                             bool scoped) {
    if (type->is_typedef) {
        return false;
    }
    const int says = scoped ? 1 : c_written_scope_says(ctx, type_qn, type);
    if (says != 0) {
        return says > 0;
    }
    const char *scope = type->qualified_name;
    scope += type->origin_module ? strlen(type->origin_module) + 1 : 0;
    const char *end = strrchr(scope, '.');
    const bool elsewhere =
        c_qn_in_project(ctx, type_qn) && !c_qn_in_module(type_qn, ctx->module_qn);
    return !ctx->cpp_mode || !end || c_scope_open(ctx, scope, (size_t)(end - scope), elsewhere);
}

/* Whether a header the file includes itself declares this class where the name can
 * reach it, or has one of the name at its top level, a twin of it: a class in a
 * namespace that a macro opens is there twice, as the plain text has it and as the
 * preprocessor does, and one of the two is empty. */
static bool c_class_included(CLSPContext *ctx, const CBMRegisteredType *type, bool in_reach) {
    const char *module = type->origin_module;
    if (!module || type->is_typedef || !c_includes_module(ctx, module, type->in_source_file)) {
        return false;
    }
    const char *name = strrchr(type->qualified_name, '.');
    return in_reach || c_type_of_parts(ctx, module, strlen(module), name) != NULL;
}

/* Whether the source wrote the name of a class in a class of the standard
 * library: `std::map<K, V>::iterator`. Two parts are not enough: `std.optional`
 * is also this resolver's own guess for a bare `optional`. */
static bool c_name_in_std_class(const char *type_qn) {
    const char *part;
    size_t len;
    return c_next_name_part(&type_qn, &part, &len) && len == 3 && memcmp(part, "std", 3) == 0 &&
           c_next_name_part(&type_qn, &part, &len) && c_next_name_part(&type_qn, &part, &len);
}

/* Whether a class of the project can be what such a name means: it is declared in
 * std itself, or the calling file has it as a stand-in: `using day =
 * std::chrono::day;` in one branch of an #if, `class day` in the other. A class
 * nested in another one is no stand-in. */
static bool c_class_stands_for_std(const CLSPContext *ctx, const char *cand) {
    return c_qn_has_part(cand, "std", 3) ||
           (c_qn_in_module(cand, ctx->module_qn) && !c_class_is_nested(ctx, cand));
}

/* A class of the right short name and what speaks for it. */
typedef struct {
    const CBMRegisteredType *type;
    size_t shared;  /* trailing part shared with the name known at the use */
    size_t open;    /* c_class_opened */
    bool origin;    /* in the module the type's name was completed with */
    bool in_module; /* in the calling file's module */
    bool in_reach;  /* c_class_in_reach, known when `included` is */
    int included;   /* c_class_included, or C_NOT_ASKED */
    int has_member; /* a class of the project that has the member, or C_NOT_ASKED */
} c_class_t;

enum { C_NOT_ASKED = -1, C_OPENED = 1 };

/* How far a scope that is open at the use opens the class to a type written without a
 * qualifier: 0 not at all, C_OPENED by a `using namespace`, more by a `using lib::Doc;`
 * or a namespace around the use, and the more the longer that is. */
static size_t c_class_opened(const CLSPContext *ctx, const CBMRegisteredType *type,
                             const char *type_qn) {
    const char *bare = c_module_bare_name(ctx, type_qn);
    const char *scope = type->qualified_name;
    scope += type->origin_module ? strlen(type->origin_module) + 1 : 0;
    const char *end = strrchr(scope, '.');
    if (!bare || !end) {
        return 0;
    }
    const size_t len = (size_t)(end - scope);
    const char *ns = ctx->current_namespace;
    if (ns && c_qn_in_module(ns, ctx->module_qn)) {
        ns += ctx->module_qn_len + 1;
        if (strncmp(ns, scope, len) == 0 && (ns[len] == '.' || ns[len] == '\0')) {
            return C_OPENED + len;
        }
    }
    for (int i = 0; i < ctx->using_decl_count; i++) {
        const char *named = ctx->using_decl_qns[i];
        const char *last = strrchr(named, '.');
        if (last && strcmp(ctx->using_decl_names[i], bare) == 0 &&
            c_ends_with_scope(scope, len, named, (size_t)(last - named))) {
            return C_OPENED + (size_t)(last - named);
        }
    }
    for (int i = 0; i < ctx->using_ns_count; i++) {
        const char *opened = ctx->using_namespaces[i];
        if (c_ends_with_scope(scope, len, opened, strlen(opened))) {
            return C_OPENED;
        }
    }
    return 0;
}

/* > 0: a stands above b; 0: nothing in their names tells them apart. */
static int c_class_order(const c_class_t *a, const c_class_t *b) {
    if (a->origin != b->origin) {
        return a->origin ? 1 : -1;
    }
    /* A scope around the use goes before one it opens, and both before the shared
     * tail, which for a bare name is the file's. */
    const size_t a_open = a->open > C_OPENED ? C_OPENED + 1 : a->open;
    const size_t b_open = b->open > C_OPENED ? C_OPENED + 1 : b->open;
    if (a_open != b_open) {
        return a_open > b_open ? 1 : -1;
    }
    if (a->shared != b->shared) {
        return a->shared > b->shared ? 1 : -1;
    }
    return (int)a->in_module - (int)b->in_module;
}

/* The next class of this short name. */
static const CBMRegisteredType *c_short_name_candidate(CBMTypeShortIter *it, const char *shortn,
                                                       const char *type_qn) {
    size_t slen = strlen(shortn);
    int i;
    while ((i = cbm_type_short_iter_next(it)) >= 0) {
        const CBMRegisteredType *type = &it->reg->types[i];
        const char *q = type->qualified_name;
        size_t qlen = q ? strlen(q) : 0;
        if (qlen > slen + 1 && q[qlen - slen - 1] == '.' && strcmp(q + qlen - slen, shortn) == 0 &&
            strcmp(q, type_qn) != 0) {
            return type;
        }
    }
    return NULL;
}

static const CBMRegisteredFunc *c_lookup_member_depth(CLSPContext *ctx, const char *type_qn,
                                                      const char *member_name, int depth,
                                                      bool call_target);

static bool c_class_has_member(CLSPContext *ctx, c_class_t *cls, const char *member_name,
                               bool call_target) {
    if (cls->has_member == C_NOT_ASKED) {
        const char *qn = cls->type->qualified_name;
        cls->has_member = c_qn_in_project(ctx, qn) &&
                          c_lookup_member_depth(ctx, qn, member_name, 1, call_target) != NULL;
    }
    return cls->has_member;
}

/* The leading parts two QNs share: the folders and the file. */
static int c_parts_shared(const char *a, const char *b) {
    int parts = 0;
    for (; a && *a && *a == *b; a++, b++) {
        parts += *a == '.';
    }
    return parts;
}

static void c_class_ask_includes(CLSPContext *ctx, c_class_t *cls, bool scoped,
                                 const char *type_qn) {
    if (cls->included == C_NOT_ASKED) {
        cls->in_reach = c_class_in_reach(ctx, cls->type, type_qn, scoped);
        cls->included = c_class_included(ctx, cls->type, cls->in_reach);
    }
}

/* Whether `cls` takes the place of `best`, which is tied with it by name. First
 * comes the class of a header the file includes, then -- where more than the
 * short name speaks for the two -- one of the project that has the member, then
 * the one in the innermost scope, then one the name can reach. When nothing of
 * that tells them apart, the class nearer to the calling file stands, and of two
 * equally near the last one by name, not the one registered last, which in an update
 * is the one just edited. All of it costs lookups, so a class without a rival is never
 * asked. */
static bool c_class_wins_tie(CLSPContext *ctx, c_class_t *best, c_class_t *cls, bool scoped,
                             const char *type_qn, const char *member_name, bool call_target) {
    c_class_ask_includes(ctx, best, scoped, type_qn);
    c_class_ask_includes(ctx, cls, scoped, type_qn);
    if (cls->included != best->included) {
        return cls->included;
    }
    if (cls->origin || cls->in_module || cls->included || scoped) {
        bool best_has = c_class_has_member(ctx, best, member_name, call_target);
        bool cls_has = c_class_has_member(ctx, cls, member_name, call_target);
        if (cls_has != best_has) {
            return cls_has;
        }
    }
    if (cls->open != best->open) {
        return cls->open > best->open;
    }
    if (cls->in_reach != best->in_reach) {
        return cls->in_reach;
    }
    const int nearer = c_parts_shared(ctx->module_qn, cls->type->qualified_name) -
                       c_parts_shared(ctx->module_qn, best->type->qualified_name);
    return nearer != 0 ? nearer > 0
                       : strcmp(cls->type->qualified_name, best->type->qualified_name) > 0;
}

/* The class of the project that a type name means which resolves nowhere: it may
 * be declared inside a namespace whose registered QN carries the namespace
 * ("<module>.<ns>.Logger"), while the use site only knew the file-scoped
 * "<module>.Logger" or the bare "Logger" (e.g. the return type of a
 * namespace-scoped factory used outside that namespace). Among the classes of its
 * SHORT name (last segment) the one in the module the name was completed with
 * comes first, then the one sharing the most trailing segments with it or with a
 * scope open at the use
 * (Scalar.ExecInput, not Table.ExecInput), then one of this module, then one an
 * include of this file names (c_class_included). Otherwise one of them stands
 * (c_class_wins_tie), since refusing the tie loses far more right calls than
 * wrong ones. Mirrors the C# short-name type fallback.
 *
 * It is the class also when it lacks the member: an interface's pure virtual
 * method has no node, and the next class of that name is not its stand-in. Only
 * among equals that more than the short name speaks for does a project class that
 * has the member go first. `with_member` asks among the classes that have it, for
 * the type that comes out of a member of a class nobody knows.
 *
 * call_target: the answer is what a call binds to, so a project's class is ruled
 * out for a name of the standard library, a library's class for a name with
 * another qualifier (`dap::optional` is not `std::optional`), and a class that
 * another source file keeps for itself. */
static const CBMRegisteredType *c_class_by_short_name(CLSPContext *ctx, const char *type_qn,
                                                      const char *member_name, bool call_target,
                                                      bool with_member) {
    const char *dot = strrchr(type_qn, '.');
    const char *shortn = dot ? dot + 1 : type_qn;
    size_t origin_len = dot ? (size_t)(dot - type_qn) : 0;
    const size_t short_len = strlen(shortn);
    c_class_t best = {0};
    const bool std_name = call_target && c_name_in_std_class(type_qn);
    CBMTypeShortIter it;
    cbm_registry_types_by_short_name_chain(ctx->registry, shortn, &it);
    const CBMRegisteredType *type;
    while ((type = c_short_name_candidate(&it, shortn, type_qn))) {
        const char *q = type->qualified_name;
        if (std_name && !c_class_stands_for_std(ctx, q)) {
            continue;
        }
        c_class_t cls = {.type = type,
                         .shared = cbm_qn_shared_tail(q, type_qn),
                         .open = c_class_opened(ctx, type, type_qn),
                         .in_module = c_qn_in_module(q, ctx->module_qn),
                         .included = C_NOT_ASKED,
                         .has_member = C_NOT_ASKED};
        cls.origin = origin_len > 0 && strncmp(q, type_qn, origin_len) == 0 && q[origin_len] == '.';
        if ((with_member && !c_class_has_member(ctx, &cls, member_name, call_target)) ||
            c_class_private(ctx, type) ||
            (call_target && !c_qn_in_project(ctx, q) && !c_written_name_fits(ctx, type_qn, q))) {
            continue;
        }
        int order = best.type ? c_class_order(&cls, &best) : 1;
        bool scoped = cls.open > 0 || cls.shared > short_len;
        if (order > 0 || (order == 0 && c_class_wins_tie(ctx, &best, &cls, scoped, type_qn,
                                                         member_name, call_target))) {
            best = cls;
        }
    }
    return best.type;
}

/* call_target: the caller binds a call to the answer. Without it the caller only
 * asks which type comes out, and there a class of the same name still helps when
 * the class meant gives no answer: the `operator->` of the project's own
 * `optional` tells what a `std::optional<Item>` points to, a mock's method what
 * the interface's returns. */
static const CBMRegisteredFunc *c_lookup_member_depth(CLSPContext *ctx, const char *type_qn,
                                                      const char *member_name, int depth,
                                                      bool call_target) {
    if (!type_qn || !member_name)
        return NULL;
    if (depth > CBM_LSP_MAX_LOOKUP_DEPTH)
        return NULL;

    // Direct method lookup. Runs FIRST, before consulting the memo, so a real
    // direct-resolvable member (incl. a hash-collision victim, or one registered
    // mid-file) can never be skipped: it is returned here regardless of the memo.
    const CBMRegisteredFunc *f = cbm_registry_lookup_method(ctx->registry, type_qn, member_name);
    if (f)
        return f;

    // Negative-lookup memo (depth==0, shared read-only registry only). A recorded
    // hit means this exact (type_qn, member) already failed the whole cascade. Under
    // the sealed Tier-2 registry the module-prefix (below), base-class and short-name
    // cascades are pure, immutable functions of (type_qn, registry), so they are
    // provably still NULL and can be skipped. Only the SCOPE-ALIAS and namespace paths are
    // context-dependent, so they are still evaluated below before we trust the memo.
    // The direct lookup above already served as the collision/staleness verification.
    bool neg_memo_hit = false;
    uint64_t neg_h = 0;
    if (depth == 0 && ctx->registry_shared) {
        neg_h = c_neg_memo_hash(type_qn, member_name) ^ c_scope_hash(ctx);
        neg_memo_hit = c_neg_memo_contains(ctx, neg_h) ||
                       (call_target && c_neg_memo_contains(ctx, neg_h ^ C_CALL_TARGET_SALT));
    }

    // Try module-prefixed QN (e.g., "Container" -> "test.main.Container").
    // Skipped on a memo hit: provably NULL under the read-only shared registry.
    if (!neg_memo_hit && ctx->module_qn) {
        char sbuf[1024];
        const char *prefixed = c_build_module_prefixed(ctx, type_qn, sbuf, sizeof(sbuf));
        if (!prefixed)
            prefixed = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, type_qn);
        f = cbm_registry_lookup_method(ctx->registry, prefixed, member_name);
        if (f)
            return f;
    }

    // Scope-based alias: using Vec = std::vector<T>;
    // Vec is in scope as ALIAS → follow to underlying type's QN.
    // ALWAYS evaluated (scope is context-dependent — not covered by the memo).
    {
        const CBMType *scoped = cbm_scope_lookup(ctx->current_scope, type_qn);
        if (scoped && scoped->kind == CBM_TYPE_ALIAS) {
            const CBMType *underlying = cbm_type_resolve_alias(scoped);
            if (underlying && !cbm_type_is_unknown(underlying)) {
                const char *alias_target_qn = type_to_qn(underlying);
                if (alias_target_qn) {
                    f = c_lookup_member_depth(ctx, alias_target_qn, member_name, depth + 1,
                                              call_target);
                    if (f)
                        return f;
                }
            }
        }
    }

    {
        const char *bare = c_module_bare_name(ctx, type_qn);
        size_t ns_at = 0;
        const char *nq;
        while (bare && (nq = c_enclosing_ns_qn(ctx, &ns_at, bare))) {
            f = cbm_registry_lookup_method(ctx->registry, nq, member_name);
            if (f)
                return f;
        }
    }

    // Memo hit and the scope-alias path also missed: the remaining base-class and
    // short-name cascades are registry-only and provably NULL → skip them (this is
    // where the O(type_count) short-name scan is avoided). Idempotent re-insert is
    // unnecessary since neg_h is already present.
    if (neg_memo_hit)
        return NULL;

    // Check registered type for alias and base classes
    const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, type_qn);
    if (!rt && ctx->module_qn) {
        char sbuf[1024];
        const char *prefixed = c_build_module_prefixed(ctx, type_qn, sbuf, sizeof(sbuf));
        if (!prefixed)
            prefixed = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, type_qn);
        rt = cbm_registry_lookup_type(ctx->registry, prefixed);
    }
    if (rt) {
        // Alias chain
        if (rt->alias_of) {
            f = c_lookup_member_depth(ctx, rt->alias_of, member_name, depth + 1, call_target);
            if (f)
                return f;
        }

        // Base classes (embedded_types stores base class QNs)
        if (rt->embedded_types) {
            for (int i = 0; rt->embedded_types[i]; i++) {
                f = c_lookup_member_depth(ctx, rt->embedded_types[i], member_name, depth + 1,
                                          call_target);
                if (f)
                    return f;
            }
        }
    }

    // Namespaced-type short-name fallback (c_class_by_short_name). Reached only
    // after the direct/module/alias/base lookups all miss.
    if (depth == 0 && ctx->registry) {
        const CBMRegisteredType *type =
            c_class_by_short_name(ctx, type_qn, member_name, call_target, false);
        f = type ? c_lookup_member_depth(ctx, type->qualified_name, member_name, 1, call_target)
                 : NULL;
        if (!f && type && !rt && !call_target) {
            type = c_class_by_short_name(ctx, type_qn, member_name, false, true);
            f = type ? c_lookup_member_depth(ctx, type->qualified_name, member_name, 1, false)
                     : NULL;
        }
        if (f) {
            return f;
        }
    }

    // Whole cascade missed: record the negative result so a repeat of this exact
    // (type_qn, member) can skip the module-prefix/base-class/short-name work.
    if (depth == 0 && ctx->registry_shared)
        c_neg_memo_insert(ctx, call_target ? neg_h ^ C_CALL_TARGET_SALT : neg_h);
    return NULL;
}

const CBMRegisteredFunc *c_lookup_member(CLSPContext *ctx, const char *type_qn,
                                         const char *member_name) {
    return c_lookup_member_depth(ctx, type_qn, member_name, 0, false);
}

const CBMRegisteredFunc *c_lookup_call_target(CLSPContext *ctx, const char *type_qn,
                                              const char *member_name) {
    return c_lookup_member_depth(ctx, type_qn, member_name, 0, true);
}

/* A member of a class c_resolve_scope_class_qn already pinned down: direct,
 * then through its aliases and base classes. Entering below depth 0 skips the
 * short-name fallback, which would re-anchor the lookup onto a same-named
 * class elsewhere -- the scope names exactly this class. */
static const CBMRegisteredFunc *c_lookup_scope_member(CLSPContext *ctx, const char *class_qn,
                                                      const char *member_name) {
    return c_lookup_member_depth(ctx, class_qn, member_name, 1, true);
}

// True if any BASE class of type_qn (not type_qn itself) declares member_name —
// i.e. a method found directly on type_qn is an OVERRIDE of an inherited method.
// This mirrors the existing virtual-dispatch notion (a derived override of a base
// method) for the case where the override is resolved directly on the derived
// type rather than through the base.
static bool c_base_declares_member(CLSPContext *ctx, const char *type_qn, const char *member_name) {
    const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, type_qn);
    if (!rt && ctx->module_qn) {
        rt = cbm_registry_lookup_type(
            ctx->registry, cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, type_qn));
    }
    if (!rt || !rt->embedded_types)
        return false;
    for (int i = 0; rt->embedded_types[i]; i++) {
        if (c_lookup_member(ctx, rt->embedded_types[i], member_name))
            return true;
    }
    return false;
}

/* Type of the idx-th declared field, for structured-binding decomposition.
 * field_types[] is parallel to field_names[] and may hold NULL entries, so
 * only field_names[] bounds it: a binding list longer than the field list
 * (ill-formed, but present in compiler test suites) must yield NULL, never
 * read past the array into the next arena object (#1743). */
static const CBMType *c_struct_field_type_at(const CBMRegisteredType *rt, int idx) {
    if (!rt || !rt->field_names || !rt->field_types || idx < 0) {
        return NULL;
    }
    for (int i = 0; i < idx; i++) {
        if (!rt->field_names[i]) {
            return NULL;
        }
    }
    return rt->field_names[idx] ? rt->field_types[idx] : NULL;
}

// Field type lookup
static const CBMType *c_lookup_field_type(CLSPContext *ctx, const char *type_qn,
                                          const char *field_name, int depth) {
    if (!type_qn || !field_name || depth > 5)
        return NULL;

    /* The same type lookup the field-owner rows use: a use site names the
     * struct under its own module, the registry holds it under the header
     * that declares it. Without it `d->ops->shut` loses its type at the first
     * step whenever `d`'s struct comes from a header. */
    const CBMRegisteredType *rt = c_resolve_field_owner_type(ctx, type_qn);
    if (!rt)
        return NULL;

    if (rt->alias_of)
        return c_lookup_field_type(ctx, rt->alias_of, field_name, depth + 1);

    if (rt->field_names) {
        for (int i = 0; rt->field_names[i]; i++) {
            if (strcmp(rt->field_names[i], field_name) == 0 && rt->field_types &&
                rt->field_types[i])
                return rt->field_types[i];
        }
    }

    // Base classes
    if (rt->embedded_types) {
        for (int i = 0; rt->embedded_types[i]; i++) {
            const CBMType *f =
                c_lookup_field_type(ctx, rt->embedded_types[i], field_name, depth + 1);
            if (f)
                return f;
        }
    }
    return NULL;
}

// The registered type a member access is made on: as written, then
// module-qualified, then by short name -- a C use site names `struct Alpha`
// while the struct is registered under the header that declares it.
//
// A short name several modules declare is taken from this module, else from a
// directly included header, else only when it is the single candidate. Two
// same-named structs with no evidence between them resolve to NOTHING: binding
// a field of the wrong struct is the defect this lookup exists to remove.
//
// Only a type that HAS members can own one. `struct Ops *ops;` inside another
// struct, a forward declaration and a parameter type each register a memberless
// `Ops` of their own scope; counted as candidates they made every such name
// ambiguous and left the object untyped. They are considered only when no
// candidate with members exists (the "typed, declares no such field" answer).
static bool c_type_has_members(const CBMRegisteredType *t) {
    return (t->field_names && t->field_names[0]) || (t->embedded_types && t->embedded_types[0]) ||
           t->alias_of;
}

// One short-name scan of c_resolve_field_owner_type. *found says whether the
// scan decided anything, including "ambiguous" (NULL with *found set).
static const CBMRegisteredType *c_field_owner_by_short_name(CLSPContext *ctx, const char *type_qn,
                                                            const char *shortn, bool members_only,
                                                            bool *found) {
    size_t slen = strlen(shortn);
    const CBMRegisteredType *included = NULL;
    const CBMRegisteredType *only = NULL;
    bool included_ambiguous = false;
    bool only_ambiguous = false;
    size_t best = 0;
    CBMTypeShortIter it;
    cbm_registry_types_by_short_name_chain(ctx->registry, shortn, &it);
    int i;
    while ((i = cbm_type_short_iter_next(&it)) >= 0) {
        const CBMRegisteredType *cand = &it.reg->types[i];
        size_t shared = cbm_qn_shared_tail(cand->qualified_name, type_qn);
        if ((!members_only || c_type_has_members(cand)) && shared > best)
            best = shared;
    }
    cbm_registry_types_by_short_name_chain(ctx->registry, shortn, &it);
    *found = false;
    while ((i = cbm_type_short_iter_next(&it)) >= 0) {
        const CBMRegisteredType *cand = &it.reg->types[i];
        const char *q = cand->qualified_name;
        size_t qlen = q ? strlen(q) : 0;
        if (qlen <= slen + 1 || q[qlen - slen - 1] != '.' || strcmp(q + qlen - slen, shortn) != 0)
            continue;
        if (members_only && !c_type_has_members(cand))
            continue;
        if (cbm_qn_shared_tail(q, type_qn) < best)
            continue;
        *found = true;
        if (c_qn_in_module(q, ctx->module_qn))
            return cand;
        if (only && strcmp(only->qualified_name, q) != 0)
            only_ambiguous = true;
        only = cand;
        if (c_class_in_reach(ctx, cand, type_qn, best > slen) &&
            c_class_included(ctx, cand, true)) {
            if (included && strcmp(included->qualified_name, q) != 0)
                included_ambiguous = true;
            included = cand;
        }
    }
    if (included)
        return included_ambiguous ? NULL : included;
    return only_ambiguous ? NULL : only;
}

static const CBMRegisteredType *c_resolve_field_owner_type(CLSPContext *ctx, const char *type_qn) {
    const CBMRegisteredType *rt = cbm_registry_lookup_type(ctx->registry, type_qn);
    if (!rt && ctx->module_qn) {
        char sbuf[1024];
        const char *prefixed = c_build_module_prefixed(ctx, type_qn, sbuf, sizeof(sbuf));
        if (!prefixed)
            prefixed = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, type_qn);
        rt = cbm_registry_lookup_type(ctx->registry, prefixed);
    }
    if (!ctx->registry || (rt && c_type_has_members(rt)))
        return rt;

    const char *dot = strrchr(type_qn, '.');
    const char *shortn = dot ? dot + 1 : type_qn;
    bool found = false;
    const CBMRegisteredType *owner =
        c_field_owner_by_short_name(ctx, type_qn, shortn, true, &found);
    if (found)
        return owner;
    if (rt)
        return rt;
    return c_field_owner_by_short_name(ctx, type_qn, shortn, false, &found);
}

// The registered type that DECLARES field_name, reached from type_qn through
// aliases and base classes as c_lookup_field_type walks them. A field whose
// type text did not parse still has an owner, so only the name decides.
static const CBMRegisteredType *c_lookup_field_owner(CLSPContext *ctx, const char *type_qn,
                                                     const char *field_name, int depth) {
    if (!type_qn || !field_name || depth > 5)
        return NULL;

    const CBMRegisteredType *rt = c_resolve_field_owner_type(ctx, type_qn);
    if (!rt)
        return NULL;

    if (rt->alias_of)
        return c_lookup_field_owner(ctx, rt->alias_of, field_name, depth + 1);

    if (rt->field_names) {
        for (int i = 0; rt->field_names[i]; i++) {
            if (strcmp(rt->field_names[i], field_name) == 0)
                return rt;
        }
    }

    if (rt->embedded_types) {
        for (int i = 0; rt->embedded_types[i]; i++) {
            const CBMRegisteredType *owner =
                c_lookup_field_owner(ctx, rt->embedded_types[i], field_name, depth + 1);
            if (owner)
                return owner;
        }
    }
    return NULL;
}

// ============================================================================
// c_process_statement: bind variables from statements
// ============================================================================

// Parse a declaration to extract type and declarators
static const CBMType *c_parse_declaration_type(CLSPContext *ctx, TSNode decl_node) {
    // Look for type node in declaration children
    uint32_t nc = ts_node_named_child_count(decl_node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_named_child(decl_node, i);
        const char *ck = ts_node_type(child);

        // Skip declarators and non-type specifiers
        if (strcmp(ck, "init_declarator") == 0 || strcmp(ck, "identifier") == 0 ||
            strcmp(ck, "pointer_declarator") == 0 || strcmp(ck, "reference_declarator") == 0 ||
            strcmp(ck, "array_declarator") == 0 || strcmp(ck, "function_declarator") == 0 ||
            strcmp(ck, "storage_class_specifier") == 0 || strcmp(ck, "type_qualifier") == 0 ||
            strcmp(ck, "virtual") == 0 || strcmp(ck, "explicit") == 0 ||
            strcmp(ck, "virtual_function_specifier") == 0 || strcmp(ck, "access_specifier") == 0 ||
            strcmp(ck, "friend") == 0 || strcmp(ck, "comment") == 0)
            continue;

        // Found a type node
        return c_parse_type_node(ctx, child);
    }
    return cbm_type_unknown();
}

/* A local variable, a parameter or a data member. It hides any type of the same
 * name. */
static bool c_names_a_value(CLSPContext *ctx, const char *name) {
    const CBMVarBinding *local = cbm_scope_lookup_binding(ctx->current_scope, name);
    if (local) {
        return !local->type || local->type->kind != CBM_TYPE_ALIAS;
    }
    return name && ctx->enclosing_class_qn &&
           c_lookup_field_type(ctx, ctx->enclosing_class_qn, name, 0) != NULL;
}

/* `Color::kRed` in a function, a name inside of a class that is no type of this class. Not
 * every type a class declares is known, and the prototypes stand outside of functions. */
static bool c_names_a_class_value(CLSPContext *ctx, TSNode node) {
    TSNode scope = ts_node_child_by_field_name(node, "scope", 5);
    TSNode last = ts_node_child_by_field_name(node, "name", 4);
    if (!ctx->outer_scope || ts_node_is_null(scope) || ts_node_is_null(last) ||
        strcmp(ts_node_type(last), "type_identifier") != 0) {
        return false;
    }
    const char *scope_qn = type_to_qn(c_resolve_name_to_type(ctx, c_node_text(ctx, scope)));
    const CBMRegisteredType *cls = scope_qn ? c_resolve_field_owner_type(ctx, scope_qn) : NULL;
    const char *name = c_node_text(ctx, last);
    return cls && name &&
           !cbm_registry_lookup_type(
               ctx->registry, cbm_arena_sprintf(ctx->arena, "%s.%s", cls->qualified_name, name));
}

/* `Widget w(size);` and `Widget w(Color::kRed);` have the syntax of a prototype, so the
 * grammar reports the argument as a parameter type. A prototype lists types only: one
 * argument that names a value settles that this is a variable with constructor arguments. */
static bool c_declares_constructed_variable(CLSPContext *ctx, TSNode function_declarator) {
    TSNode name = ts_node_child_by_field_name(function_declarator, "declarator", 10);
    TSNode params = ts_node_child_by_field_name(function_declarator, "parameters", 10);
    if (!ctx->cpp_mode || ts_node_is_null(name) || ts_node_is_null(params) ||
        strcmp(ts_node_type(name), "identifier") != 0) {
        return false;
    }
    uint32_t count = ts_node_named_child_count(params);
    for (uint32_t i = 0; i < count; i++) {
        TSNode type = ts_node_child_by_field_name(ts_node_named_child(params, i), "type", 4);
        if (ts_node_is_null(type)) {
            continue;
        }
        const char *kind = ts_node_type(type);
        if ((strcmp(kind, "type_identifier") == 0 &&
             c_names_a_value(ctx, c_node_text(ctx, type))) ||
            (strcmp(kind, "qualified_identifier") == 0 && c_names_a_class_value(ctx, type))) {
            return true;
        }
    }
    return false;
}

enum { DECLARATORS_DEEP = 16 };

/* Bind the name of a pointer to a member, `int Gear::*w` or `int (Gear::*w)(int)`, its
 * type unknown; false when `decl` is none. The declarator `*w` is there the last part
 * of a qualified name. */
static bool c_bind_pointer_to_member(CLSPContext *ctx, TSNode decl) {
    bool to_member = false;
    for (int depth = 0; depth < DECLARATORS_DEEP && !ts_node_is_null(decl); depth++) {
        const char *kind = ts_node_type(decl);
        const uint32_t count = ts_node_named_child_count(decl);
        if (strcmp(kind, "pointer_type_declarator") == 0 ||
            (to_member && strcmp(kind, "pointer_declarator") == 0)) {
            to_member = true;
            decl = ts_node_child_by_field_name(decl, "declarator", 10);
        } else if (to_member) {
            const char *name = c_node_text(ctx, decl);
            if (name && name[0]) {
                cbm_scope_bind(ctx->current_scope, name, cbm_type_unknown());
            }
            return true;
        } else if (strcmp(kind, "qualified_identifier") == 0) {
            decl = ts_node_child_by_field_name(decl, "name", 4);
        } else if (strcmp(kind, "parenthesized_declarator") == 0 && count > 0) {
            decl = ts_node_named_child(decl, count - 1);
        } else if (strcmp(kind, "init_declarator") == 0 ||
                   strcmp(kind, "function_declarator") == 0) {
            decl = ts_node_child_by_field_name(decl, "declarator", 10);
        } else {
            return false;
        }
    }
    return false;
}

/* What the type handed to c_bind_declarator belongs to. C_LOCAL: a name with a
 * parameter list right behind it is a variable with constructor arguments, or a
 * prototype. C_DEDUCED: `auto`, the type is that of the name itself. */
enum { C_PARAMETER, C_LOCAL, C_DEDUCED };

/* Bind the name that `decl` declares, whatever declarators stand around it, so that it
 * hides a member of its name: `*w`, `w = 0`, `w[16]`, `(&w)[3]`, `*&w`, `&&... w`.
 * `type` is what stands before them. The type is unknown for a pack, a pointer to a
 * function and a prototype inside of a function. Nothing is bound for a prototype of
 * the file and for a structured binding. */
static void c_bind_declarator(CLSPContext *ctx, TSNode decl, const CBMType *type, int of) {
    for (int depth = 0; depth < DECLARATORS_DEEP && !ts_node_is_null(decl); depth++) {
        const char *kind = ts_node_type(decl);
        if (strcmp(kind, "identifier") == 0) {
            const char *name = c_node_text(ctx, decl);
            if (name) {
                cbm_scope_bind(ctx->current_scope, name, type);
            }
            return;
        }
        TSNode inner = ts_node_child_by_field_name(decl, "declarator", 10);
        if (of == C_LOCAL && strcmp(kind, "function_declarator") == 0 && !ts_node_is_null(inner) &&
            strcmp(ts_node_type(inner), "identifier") == 0) {
            if (!c_declares_constructed_variable(ctx, decl)) {
                if (!ctx->outer_scope) {
                    return;
                }
                type = cbm_type_unknown();
            }
        } else if (strcmp(kind, "structured_binding_declarator") == 0) {
            return;
        } else if (of == C_DEDUCED) {
            /* the declarators are part of what was deduced */
        } else if (strcmp(kind, "pointer_declarator") == 0) {
            type = cbm_type_pointer(ctx->arena, type);
        } else if (strcmp(kind, "reference_declarator") == 0) {
            type = cbm_type_reference(ctx->arena, type);
        } else if (strcmp(kind, "array_declarator") == 0) {
            type = cbm_type_slice(ctx->arena, type);
        } else if (strcmp(kind, "parenthesized_declarator") != 0) {
            type = cbm_type_unknown();
        }
        const uint32_t count = ts_node_named_child_count(decl);
        decl = ts_node_is_null(inner) && count > 0 ? ts_node_named_child(decl, count - 1) : inner;
    }
}

static void c_bind_parameter(CLSPContext *ctx, TSNode node) {
    TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
    TSNode decl = ts_node_child_by_field_name(node, "declarator", 10);
    if (ts_node_is_null(type_node) || ts_node_is_null(decl) ||
        c_bind_pointer_to_member(ctx, decl)) {
        return;
    }
    c_bind_declarator(ctx, decl, c_parse_type_node(ctx, type_node), C_PARAMETER);
}

void c_process_statement(CLSPContext *ctx, TSNode node) {
    if (ctx->eval_failure)
        return;
    if (ts_node_is_null(node))
        return;
    const char *kind = ts_node_type(node);

    // declaration: Type var = expr; or Type var1, var2;
    if (strcmp(kind, "declaration") == 0) {
        const CBMType *base_type = c_parse_declaration_type(ctx, node);
        bool has_auto = false;

        // Check if type is auto/decltype
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode child = ts_node_named_child(node, i);
            const char *ck = ts_node_type(child);
            if (strcmp(ck, "placeholder_type_specifier") == 0 || strcmp(ck, "auto") == 0) {
                has_auto = true;
                break;
            }
            if (strcmp(ck, "decltype") == 0) {
                base_type = c_parse_type_node(ctx, child);
                break;
            }
        }

        // Process each declarator
        for (uint32_t i = 0; i < nc; i++) {
            TSNode child = ts_node_named_child(node, i);
            const char *ck = ts_node_type(child);

            if (c_bind_pointer_to_member(ctx, child)) {
                continue;
            }
            if (strcmp(ck, "init_declarator") == 0) {
                TSNode decl = ts_node_child_by_field_name(child, "declarator", 10);
                TSNode value = ts_node_child_by_field_name(child, "value", 5);

                const CBMType *var_type = base_type;

                // For auto, infer from initializer
                if (has_auto && !ts_node_is_null(value)) {
                    var_type = c_eval_expr_type(ctx, value);
                }

                // Get variable name from declarator
                const CBMType *stated = var_type;
                if (!ts_node_is_null(decl)) {
                    const char *dk = ts_node_type(decl);
                    char *var_name = NULL;

                    if (strcmp(dk, "identifier") == 0) {
                        var_name = c_node_text(ctx, decl);
                    } else if (strcmp(dk, "pointer_declarator") == 0) {
                        // Count pointer depth and find identifier
                        int ptr_depth = 0;
                        TSNode inner = decl;
                        while (!ts_node_is_null(inner) &&
                               strcmp(ts_node_type(inner), "pointer_declarator") == 0) {
                            ptr_depth++;
                            uint32_t dnc = ts_node_named_child_count(inner);
                            inner = dnc > 0 ? ts_node_named_child(inner, dnc - 1) : (TSNode){0};
                        }
                        if (!ts_node_is_null(inner) &&
                            strcmp(ts_node_type(inner), "identifier") == 0)
                            var_name = c_node_text(ctx, inner);
                        // For auto*, the deduced type already includes pointer depth
                        // (e.g., auto* w = new Widget() → eval gives Widget*)
                        if (!has_auto) {
                            for (int d = 0; d < ptr_depth; d++)
                                var_type = cbm_type_pointer(ctx->arena, var_type);
                        }
                    } else if (strcmp(dk, "reference_declarator") == 0) {
                        if (ts_node_named_child_count(decl) > 0) {
                            TSNode inner = ts_node_named_child(decl, 0);
                            const char *ik = ts_node_type(inner);
                            if (strcmp(ik, "identifier") == 0) {
                                var_name = c_node_text(ctx, inner);
                            } else if (strcmp(ik, "structured_binding_declarator") == 0) {
                                // const auto& [a, b] = expr; — delegate to structured binding
                                const CBMType *rhs_type = cbm_type_unknown();
                                if (!ts_node_is_null(value)) {
                                    rhs_type = c_eval_expr_type(ctx, value);
                                    rhs_type = c_simplify_type(ctx, rhs_type, false);
                                }
                                uint32_t bnc = ts_node_named_child_count(inner);
                                int binding_idx = 0;
                                for (uint32_t bi = 0; bi < bnc; bi++) {
                                    TSNode bn = ts_node_named_child(inner, bi);
                                    if (strcmp(ts_node_type(bn), "identifier") == 0) {
                                        char *bname = c_node_text(ctx, bn);
                                        if (!bname)
                                            continue;
                                        const CBMType *elem_type = cbm_type_unknown();
                                        if (rhs_type && rhs_type->kind == CBM_TYPE_TEMPLATE &&
                                            rhs_type->data.template_type.template_args) {
                                            int nta = rhs_type->data.template_type.arg_count;
                                            if (binding_idx < nta)
                                                elem_type = rhs_type->data.template_type
                                                                .template_args[binding_idx];
                                        }
                                        if (cbm_type_is_unknown(elem_type) && rhs_type &&
                                            rhs_type->kind == CBM_TYPE_SLICE)
                                            elem_type = rhs_type->data.slice.elem;
                                        if (cbm_type_is_unknown(elem_type) && rhs_type) {
                                            const char *rhs_qn = type_to_qn(rhs_type);
                                            const CBMRegisteredType *rt =
                                                rhs_qn ? cbm_registry_lookup_type(ctx->registry,
                                                                                  rhs_qn)
                                                       : NULL;
                                            if (!rt && rhs_qn && ctx->module_qn)
                                                rt = cbm_registry_lookup_type(
                                                    ctx->registry,
                                                    cbm_arena_sprintf(ctx->arena, "%s.%s",
                                                                      ctx->module_qn, rhs_qn));
                                            const CBMType *ft =
                                                c_struct_field_type_at(rt, binding_idx);
                                            if (ft)
                                                elem_type = ft;
                                        }
                                        cbm_scope_bind(ctx->current_scope, bname, elem_type);
                                        binding_idx++;
                                    }
                                }
                                continue;
                            }
                        }
                        // For auto&, the deduced type is already correct
                        if (!has_auto)
                            var_type = cbm_type_reference(ctx->arena, var_type);
                    } else if (strcmp(dk, "function_declarator") == 0) {
                        // Function pointer: int (*fp)(int) = &target_func;
                        // Walk into function_declarator → parenthesized_declarator →
                        // pointer_declarator → identifier
                        TSNode inner = ts_node_child_by_field_name(decl, "declarator", 10);
                        while (!ts_node_is_null(inner)) {
                            const char *ik = ts_node_type(inner);
                            if (strcmp(ik, "identifier") == 0) {
                                var_name = c_node_text(ctx, inner);
                                break;
                            } else if (strcmp(ik, "parenthesized_declarator") == 0 ||
                                       strcmp(ik, "pointer_declarator") == 0) {
                                // Walk deeper: get last named child
                                uint32_t nc = ts_node_named_child_count(inner);
                                inner = nc > 0 ? ts_node_named_child(inner, nc - 1) : (TSNode){0};
                            } else {
                                break;
                            }
                        }
                        // Mark as pointer type (function pointer decays to pointer)
                        var_type = cbm_type_pointer(ctx->arena, var_type);
                    } else if (strcmp(dk, "array_declarator") == 0) {
                        // Type var[N]; — extract name and wrap in slice
                        TSNode inner = ts_node_child_by_field_name(decl, "declarator", 10);
                        if (!ts_node_is_null(inner) &&
                            strcmp(ts_node_type(inner), "identifier") == 0) {
                            var_name = c_node_text(ctx, inner);
                        }
                        var_type = cbm_type_slice(ctx->arena, var_type);
                    } else if (strcmp(dk, "structured_binding_declarator") == 0) {
                        // auto [a, b] = expr;
                        // Try to decompose pair/tuple from initializer type
                        const CBMType *rhs_type = cbm_type_unknown();
                        if (!ts_node_is_null(value)) {
                            rhs_type = c_eval_expr_type(ctx, value);
                            rhs_type = c_simplify_type(ctx, rhs_type, false);
                        }
                        uint32_t bnc = ts_node_named_child_count(decl);
                        int binding_idx = 0;
                        for (uint32_t bi = 0; bi < bnc; bi++) {
                            TSNode bn = ts_node_named_child(decl, bi);
                            if (strcmp(ts_node_type(bn), "identifier") == 0) {
                                char *bname = c_node_text(ctx, bn);
                                if (!bname)
                                    continue;
                                const CBMType *elem_type = cbm_type_unknown();
                                // Decompose std::pair<T1,T2> → first=T1, second=T2
                                if (rhs_type && rhs_type->kind == CBM_TYPE_TEMPLATE &&
                                    rhs_type->data.template_type.template_args) {
                                    int nta = rhs_type->data.template_type.arg_count;
                                    if (binding_idx < nta) {
                                        elem_type =
                                            rhs_type->data.template_type.template_args[binding_idx];
                                    }
                                }
                                // Decompose array (SLICE) → each binding gets element type
                                if (cbm_type_is_unknown(elem_type) && rhs_type &&
                                    rhs_type->kind == CBM_TYPE_SLICE) {
                                    elem_type = rhs_type->data.slice.elem;
                                }
                                // Decompose struct fields
                                if (cbm_type_is_unknown(elem_type) && rhs_type) {
                                    const char *rhs_qn = type_to_qn(rhs_type);
                                    const CBMRegisteredType *rt =
                                        rhs_qn ? cbm_registry_lookup_type(ctx->registry, rhs_qn)
                                               : NULL;
                                    if (!rt && rhs_qn && ctx->module_qn)
                                        rt = cbm_registry_lookup_type(
                                            ctx->registry,
                                            cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn,
                                                              rhs_qn));
                                    const CBMType *ft = c_struct_field_type_at(rt, binding_idx);
                                    if (ft) {
                                        elem_type = ft;
                                    }
                                }
                                cbm_scope_bind(ctx->current_scope, bname, elem_type);
                                binding_idx++;
                            }
                        }
                        continue;
                    }

                    if (!var_name) {
                        c_bind_declarator(ctx, decl, stated, has_auto ? C_DEDUCED : C_LOCAL);
                    }
                    if (var_name && var_name[0] && strcmp(var_name, "_") != 0) {
                        cbm_scope_bind(ctx->current_scope, var_name, var_type);

                        /* Record one lexical fp state, including an explicit
                         * NULL state for callable-looking declarations whose
                         * initializer is dynamic/ambiguous. The NULL entry is
                         * important: it shadows an outer exact fp of the same
                         * name and can later become exact after an unconditional
                         * direct assignment. */
                        bool function_pointer_like =
                            var_type &&
                            (var_type->kind == CBM_TYPE_FUNC || var_type->kind == CBM_TYPE_POINTER);
                        const char *fp_target = ts_node_is_null(value)
                                                    ? NULL
                                                    : c_exact_function_target_from_expr(ctx, value);

                        // DLL/dynamic resolver heuristic: fp = (FuncType)Resolve("FuncName")
                        // If RHS is a call (possibly cast-wrapped) with a string literal arg,
                        // and variable has function-pointer-like type or RHS has a cast,
                        // treat the string as an external function name.
                        if (!fp_target && !ts_node_is_null(value)) {
                            bool has_cast = false;
                            const char *dll_func =
                                c_extract_dll_resolve_name(ctx, value, &has_cast);
                            if (dll_func) {
                                bool is_fp_type = var_type && (var_type->kind == CBM_TYPE_FUNC ||
                                                               var_type->kind == CBM_TYPE_POINTER);
                                if (is_fp_type || has_cast) {
                                    fp_target =
                                        cbm_arena_sprintf(ctx->arena, "external.%s", dll_func);
                                }
                            }
                        }
                        if (function_pointer_like || fp_target) {
                            c_add_fp_target(ctx, var_name, fp_target);
                        }
                    }
                }
            } else if (strcmp(ck, "identifier") == 0) {
                // Bare declaration without initializer: Type var;
                char *var_name = c_node_text(ctx, child);
                if (var_name && var_name[0]) {
                    cbm_scope_bind(ctx->current_scope, var_name, base_type);
                }
            } else if (strcmp(ck, "pointer_declarator") == 0 ||
                       strcmp(ck, "reference_declarator") == 0 ||
                       strcmp(ck, "array_declarator") == 0) {
                // Type *var; Type var[N]; without initializer
                c_bind_declarator(ctx, child, base_type, C_LOCAL);
            } else if (strcmp(ck, "function_declarator") == 0 &&
                       c_declares_constructed_variable(ctx, child)) {
                TSNode name = ts_node_child_by_field_name(child, "declarator", 10);
                cbm_scope_bind(ctx->current_scope, c_node_text(ctx, name), base_type);
            } else if (strcmp(ck, "function_declarator") == 0) {
                /* Bare function-pointer declaration: `int (*fp)(void);`. An
                 * ordinary prototype has no pointer in the nested declarator;
                 * inside of a function it hides a member of the name. */
                TSNode inner = ts_node_child_by_field_name(child, "declarator", 10);
                bool saw_pointer = false;
                while (!ts_node_is_null(inner)) {
                    const char *inner_kind = ts_node_type(inner);
                    if (strcmp(inner_kind, "pointer_declarator") == 0) {
                        saw_pointer = true;
                    }
                    if (strcmp(inner_kind, "identifier") == 0) {
                        if (saw_pointer) {
                            char *var_name = c_node_text(ctx, inner);
                            if (var_name && var_name[0]) {
                                const CBMType *var_type = cbm_type_pointer(ctx->arena, base_type);
                                cbm_scope_bind(ctx->current_scope, var_name, var_type);
                                c_add_fp_target(ctx, var_name, NULL);
                            }
                        } else {
                            c_bind_declarator(ctx, child, base_type, C_LOCAL);
                        }
                        break;
                    }
                    if ((strcmp(inner_kind, "parenthesized_declarator") != 0 &&
                         strcmp(inner_kind, "pointer_declarator") != 0 &&
                         strcmp(inner_kind, "reference_declarator") != 0) ||
                        ts_node_named_child_count(inner) == 0) {
                        break;
                    }
                    inner = ts_node_named_child(inner, ts_node_named_child_count(inner) - 1);
                }
            }
        }
        return;
    }

    /* Function-pointer reassignment. Only a plain, unconditional assignment to
     * one named function preserves exact identity. Every other assignment to a
     * tracked fp explicitly invalidates the old target. Inside control flow we
     * also invalidate after an exact-looking assignment: without path merging,
     * the pre-branch value remains a possible runtime target. */
    if (strcmp(kind, "assignment_expression") == 0) {
        bool simple_assignment = false;
        for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
            TSNode child = ts_node_child(node, i);
            if (!ts_node_is_named(child)) {
                char *op = c_node_text(ctx, child);
                if (op && strcmp(op, "=") == 0) {
                    simple_assignment = true;
                    break;
                }
            }
        }
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        if (!ts_node_is_null(left) && strcmp(ts_node_type(left), "identifier") == 0) {
            char *var_name = c_node_text(ctx, left);
            if (var_name && c_find_fp_binding_index(ctx, var_name) >= 0) {
                const char *target_qn = simple_assignment && !ts_node_is_null(right)
                                            ? c_exact_function_target_from_expr(ctx, right)
                                            : NULL;
                c_update_fp_target(ctx, var_name, ctx->control_flow_depth == 0 ? target_qn : NULL);
            }
        }
        return;
    }

    // using_declaration: using namespace std; or using std::cout;
    if (strcmp(kind, "using_declaration") == 0) {
        char *text = c_node_text(ctx, node);
        if (!text)
            return;

        // "using namespace XXX;"
        if (strstr(text, "namespace")) {
            // Extract namespace name after "namespace"
            uint32_t nc = ts_node_named_child_count(node);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode child = ts_node_named_child(node, i);
                const char *ck = ts_node_type(child);
                if (strcmp(ck, "identifier") == 0 || strcmp(ck, "qualified_identifier") == 0 ||
                    strcmp(ck, "scoped_identifier") == 0) {
                    char *ns_name = c_node_text(ctx, child);
                    if (ns_name)
                        c_add_using_namespace(ctx, c_build_qn(ctx, ns_name));
                }
            }
        } else if (strstr(text, "enum")) {
            // "using enum MyEnum;" — import enum members into scope
            uint32_t nc = ts_node_named_child_count(node);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode child = ts_node_named_child(node, i);
                const char *ck = ts_node_type(child);
                if (strcmp(ck, "identifier") == 0 || strcmp(ck, "qualified_identifier") == 0 ||
                    strcmp(ck, "scoped_identifier") == 0 || strcmp(ck, "type_identifier") == 0) {
                    char *enum_text = c_node_text(ctx, child);
                    if (enum_text) {
                        const char *enum_qn = c_build_qn(ctx, enum_text);
                        // Try to find the enum type in registry, import its members
                        const CBMRegisteredType *et =
                            cbm_registry_lookup_type(ctx->registry, enum_qn);
                        if (!et && ctx->module_qn) {
                            enum_qn =
                                cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, enum_qn);
                            et = cbm_registry_lookup_type(ctx->registry, enum_qn);
                        }
                        if (!et && ctx->current_namespace) {
                            enum_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->current_namespace,
                                                        enum_text);
                            et = cbm_registry_lookup_type(ctx->registry, enum_qn);
                        }
                        // Even if enum type not found, add as using namespace for name lookup
                        c_add_using_namespace(ctx, enum_qn);
                    }
                }
            }
        } else {
            // "using std::cout;" — specific declaration
            uint32_t nc = ts_node_named_child_count(node);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode child = ts_node_named_child(node, i);
                const char *ck = ts_node_type(child);
                if (strcmp(ck, "qualified_identifier") == 0 ||
                    strcmp(ck, "scoped_identifier") == 0) {
                    char *full_text = c_node_text(ctx, child);
                    if (full_text) {
                        const char *qn = c_build_qn(ctx, full_text);
                        // Extract short name (last component)
                        const char *short_name = strrchr(qn, '.');
                        short_name = short_name ? short_name + 1 : qn;
                        c_add_using_decl(ctx, short_name, qn);
                    }
                }
            }
        }
        return;
    }

    // alias_declaration: using Foo = Bar;
    if (strcmp(kind, "alias_declaration") == 0) {
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(name_node) && !ts_node_is_null(type_node)) {
            char *alias_name = c_node_text(ctx, name_node);
            const CBMType *target = c_parse_type_node(ctx, type_node);
            if (alias_name && target) {
                // Build alias QN
                const char *alias_qn =
                    ctx->current_namespace
                        ? cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->current_namespace, alias_name)
                        : cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, alias_name);
                cbm_scope_bind(ctx->current_scope, alias_name,
                               cbm_type_alias(ctx->arena, alias_qn, target));
            }
        }
        return;
    }

    // type_definition: typedef Bar Foo; or typedef struct X Y;
    if (strcmp(kind, "type_definition") == 0) {
        // Get the type being aliased and the alias name(s).
        // Tree-sitter produces: type_definition { type_spec alias_name }
        // For "typedef RealWidget Widget": { type_identifier("RealWidget")
        // type_identifier("Widget") } For "typedef struct Foo Bar": { struct_specifier
        // type_identifier("Bar") } The first type_identifier may be the source type (when no
        // specifier precedes it).
        const CBMType *target = cbm_type_unknown();
        uint32_t nc = ts_node_named_child_count(node);
        bool found_type = false;
        int first_type_id_idx = -1;
        for (uint32_t i = 0; i < nc; i++) {
            TSNode child = ts_node_named_child(node, i);
            const char *ck = ts_node_type(child);
            if (!found_type && strcmp(ck, "type_identifier") != 0 &&
                strcmp(ck, "pointer_declarator") != 0 && strcmp(ck, "identifier") != 0) {
                target = c_parse_type_node(ctx, child);
                found_type = true;
            } else if (!found_type && strcmp(ck, "type_identifier") == 0 && first_type_id_idx < 0) {
                // First type_identifier without a preceding specifier — this IS the source type.
                // Mark it and parse; the NEXT type_identifier will be the alias name.
                first_type_id_idx = (int)i;
                target = c_parse_type_node(ctx, child);
                found_type = true;
            } else if (found_type && strcmp(ck, "type_identifier") == 0) {
                /* `typedef struct { ... } Name;`: the aggregate has no name of
                 * its own, so `Name` is not an alias of anything -- it IS the
                 * type, registered with its members under that name. Aliasing
                 * it to the nameless struct made every `Name *p` untyped. */
                if (target && target->kind == CBM_TYPE_STRUCT)
                    continue;
                char *alias_name = c_node_text(ctx, child);
                if (alias_name) {
                    const char *alias_qn =
                        ctx->current_namespace
                            ? cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->current_namespace,
                                                alias_name)
                            : cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, alias_name);
                    cbm_scope_bind(ctx->current_scope, alias_name,
                                   cbm_type_alias(ctx->arena, alias_qn, target));
                }
            }
        }
        return;
    }

    // namespace_alias_definition: namespace fs = std::filesystem;
    if (strcmp(kind, "namespace_alias_definition") == 0) {
        TSNode name_node = ts_node_child_by_field_name(node, "name", 4);
        TSNode value_node = ts_node_child_by_field_name(node, "value", 5);
        if (ts_node_is_null(value_node)) {
            // Try last named child
            uint32_t nc = ts_node_named_child_count(node);
            if (nc >= 2) {
                name_node = ts_node_named_child(node, 0);
                value_node = ts_node_named_child(node, nc - 1);
            }
        }
        if (!ts_node_is_null(name_node) && !ts_node_is_null(value_node)) {
            char *alias = c_node_text(ctx, name_node);
            char *target = c_node_text(ctx, value_node);
            if (alias && target) {
                c_add_ns_alias(ctx, alias, c_build_qn(ctx, target));
            }
        }
        return;
    }

    // for_range_loop: for (auto& x : container) { ... }
    if (strcmp(kind, "for_range_loop") == 0) {
        TSNode decl = ts_node_child_by_field_name(node, "declarator", 10);
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        TSNode right = ts_node_child_by_field_name(node, "right", 5);

        const CBMType *elem_type = cbm_type_unknown();
        if (!ts_node_is_null(right)) {
            const CBMType *container_type =
                c_simplify_type(ctx, c_eval_expr_type(ctx, right), false);
            // Deduce element type: container's begin()->operator* or element type
            if (container_type) {
                if (container_type->kind == CBM_TYPE_SLICE) {
                    elem_type = container_type->data.slice.elem;
                } else if (container_type->kind == CBM_TYPE_TEMPLATE &&
                           container_type->data.template_type.arg_count > 0) {
                    // Map containers: element is pair<K,V> not just K
                    const char *tname = container_type->data.template_type.template_name;
                    if (tname && container_type->data.template_type.arg_count >= 2 &&
                        (strstr(tname, "map") || strstr(tname, "Map"))) {
                        const CBMType *pair_args[3];
                        pair_args[0] = container_type->data.template_type.template_args[0];
                        pair_args[1] = container_type->data.template_type.template_args[1];
                        pair_args[2] = NULL;
                        elem_type = cbm_type_template(ctx->arena, "std.pair", pair_args, 2);
                    } else {
                        elem_type = container_type->data.template_type.template_args[0];
                    }
                }
                // Iterator protocol fallback: begin() -> iter -> operator*() -> elem
                if (cbm_type_is_unknown(elem_type) && container_type->kind == CBM_TYPE_NAMED) {
                    const char *cqn = container_type->data.named.qualified_name;
                    const CBMRegisteredFunc *begin_fn = c_lookup_member(ctx, cqn, "begin");
                    if (begin_fn && begin_fn->signature &&
                        begin_fn->signature->kind == CBM_TYPE_FUNC &&
                        begin_fn->signature->data.func.return_types &&
                        begin_fn->signature->data.func.return_types[0]) {
                        const CBMType *iter_type = begin_fn->signature->data.func.return_types[0];
                        const char *iter_qn = type_to_qn(iter_type);
                        if (iter_qn) {
                            const CBMRegisteredFunc *deref =
                                c_lookup_member(ctx, iter_qn, "operator*");
                            if (deref && deref->signature &&
                                deref->signature->kind == CBM_TYPE_FUNC &&
                                deref->signature->data.func.return_types &&
                                deref->signature->data.func.return_types[0]) {
                                elem_type = deref->signature->data.func.return_types[0];
                            }
                        }
                    }
                }
            }
        }

        // If explicit type, use that
        bool deduced = true;
        if (!ts_node_is_null(type_node)) {
            const char *tk = ts_node_type(type_node);
            if (strcmp(tk, "placeholder_type_specifier") != 0 && strcmp(tk, "auto") != 0) {
                elem_type = c_parse_type_node(ctx, type_node);
                deduced = false;
            }
        }

        // Bind declarator
        if (!ts_node_is_null(decl)) {
            // Unwrap reference_declarator to get inner declarator
            TSNode bind_target = decl;
            const char *dk = ts_node_type(bind_target);
            if (strcmp(dk, "reference_declarator") == 0 &&
                ts_node_named_child_count(bind_target) > 0) {
                bind_target = ts_node_named_child(bind_target, 0);
                dk = ts_node_type(bind_target);
            }

            if (strcmp(dk, "identifier") == 0) {
                char *var_name = c_node_text(ctx, bind_target);
                if (var_name)
                    cbm_scope_bind(ctx->current_scope, var_name, elem_type);
            } else if (strcmp(dk, "structured_binding_declarator") == 0) {
                // for (auto& [k, v] : container) — decompose elem_type
                uint32_t bnc = ts_node_named_child_count(bind_target);
                int binding_idx = 0;
                for (uint32_t bi = 0; bi < bnc; bi++) {
                    TSNode bn = ts_node_named_child(bind_target, bi);
                    if (strcmp(ts_node_type(bn), "identifier") == 0) {
                        char *bname = c_node_text(ctx, bn);
                        if (!bname)
                            continue;
                        const CBMType *bt = cbm_type_unknown();
                        // TEMPLATE decomposition (e.g., pair<K,V>)
                        if (elem_type && elem_type->kind == CBM_TYPE_TEMPLATE &&
                            elem_type->data.template_type.template_args &&
                            binding_idx < elem_type->data.template_type.arg_count) {
                            bt = elem_type->data.template_type.template_args[binding_idx];
                        }
                        // SLICE decomposition
                        if (cbm_type_is_unknown(bt) && elem_type &&
                            elem_type->kind == CBM_TYPE_SLICE) {
                            bt = elem_type->data.slice.elem;
                        }
                        // Struct field decomposition
                        if (cbm_type_is_unknown(bt) && elem_type) {
                            const char *eq = type_to_qn(elem_type);
                            const CBMRegisteredType *rt =
                                eq ? cbm_registry_lookup_type(ctx->registry, eq) : NULL;
                            if (!rt && eq && ctx->module_qn)
                                rt = cbm_registry_lookup_type(
                                    ctx->registry,
                                    cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, eq));
                            const CBMType *ft = c_struct_field_type_at(rt, binding_idx);
                            if (ft)
                                bt = ft;
                        }
                        cbm_scope_bind(ctx->current_scope, bname, bt);
                        binding_idx++;
                    }
                }
            } else {
                c_bind_declarator(ctx, decl, elem_type, deduced ? C_DEDUCED : C_LOCAL);
            }
        }
        return;
    }

    if (strcmp(kind, "parameter_declaration") == 0 ||
        strcmp(kind, "optional_parameter_declaration") == 0 ||
        strcmp(kind, "variadic_parameter_declaration") == 0) {
        c_bind_parameter(ctx, node);
    }
}

// ============================================================================
// Emit helpers
// ============================================================================

static bool c_qn_has_exact_scope(const char *qualified_name, const char *scope) {
    if (!qualified_name || !scope || !scope[0])
        return false;
    const char *dot = strrchr(qualified_name, '.');
    size_t qn_scope_len = dot ? (size_t)(dot - qualified_name) : 0;
    return qn_scope_len == strlen(scope) && strncmp(qualified_name, scope, qn_scope_len) == 0;
}

static int c_operator_param_count(const CBMRegisteredFunc *candidate) {
    if (!candidate || !candidate->signature || candidate->signature->kind != CBM_TYPE_FUNC) {
        return -1;
    }
    int count = 0;
    const CBMType *const *params = candidate->signature->data.func.param_types;
    while (params && params[count]) {
        count++;
    }
    return count;
}

static bool c_operator_signature_matches(CLSPContext *ctx, const CBMRegisteredFunc *candidate,
                                         const CBMType *const *actuals, int actual_count) {
    if (!candidate || candidate->receiver_type || !candidate->signature ||
        candidate->signature->kind != CBM_TYPE_FUNC || actual_count < 0 ||
        c_operator_param_count(candidate) != actual_count) {
        return false;
    }
    const CBMType *const *params = candidate->signature->data.func.param_types;
    for (int i = 0; i < actual_count; i++) {
        const CBMType *expected = c_simplify_type(ctx, params[i], false);
        const CBMType *actual = c_simplify_type(ctx, actuals[i], false);
        const char *expected_qn = type_to_qn(expected);
        const char *actual_qn = type_to_qn(actual);
        if (!expected_qn || !actual_qn || strcmp(expected_qn, actual_qn) != 0) {
            return false;
        }
    }
    return true;
}

/* Resolve a non-member C++ operator only when both operand types exactly match
 * a unique free overload in the current/associated namespace. Ambiguous,
 * templated, or otherwise unprovable cases deliberately stay unresolved. */
static const CBMRegisteredFunc *c_lookup_free_operator(CLSPContext *ctx, const char *operator_name,
                                                       const CBMType *left_type,
                                                       const CBMType *right_type) {
    if (!ctx || !ctx->registry || !operator_name || !left_type || !right_type)
        return NULL;

    const char *left_qn = type_to_qn(c_simplify_type(ctx, left_type, false));
    const char *right_qn = type_to_qn(c_simplify_type(ctx, right_type, false));
    const char *left_ns = extract_namespace_from_qn(ctx->arena, left_qn);
    const char *right_ns = extract_namespace_from_qn(ctx->arena, right_qn);
    const CBMRegisteredFunc *match = NULL;
    CBMFreeFuncIter it;
    cbm_registry_free_funcs_by_short_name_chain(ctx->registry, operator_name, &it);
    for (int index = cbm_free_func_iter_next(&it); index >= 0;
         index = cbm_free_func_iter_next(&it)) {
        if (index >= it.reg->func_count)
            continue;
        const CBMRegisteredFunc *candidate = &it.reg->funcs[index];
        if (candidate->receiver_type || !candidate->short_name ||
            strcmp(candidate->short_name, operator_name) != 0 || !candidate->qualified_name) {
            continue;
        }
        bool associated = c_qn_has_exact_scope(candidate->qualified_name, ctx->current_namespace) ||
                          c_qn_has_exact_scope(candidate->qualified_name, ctx->module_qn) ||
                          c_qn_has_exact_scope(candidate->qualified_name, left_ns) ||
                          c_qn_has_exact_scope(candidate->qualified_name, right_ns);
        const CBMType *actuals[2] = {left_type, right_type};
        bool signature_matches = c_operator_signature_matches(ctx, candidate, actuals, 2);
        if (ctx->debug) {
            const CBMType *const *params =
                candidate->signature && candidate->signature->kind == CBM_TYPE_FUNC
                    ? candidate->signature->data.func.param_types
                    : NULL;
            int param_count = 0;
            while (params && params[param_count]) {
                param_count++;
            }
            const char *p0 =
                param_count > 0 ? type_to_qn(c_simplify_type(ctx, params[0], false)) : NULL;
            const char *p1 =
                param_count > 1 ? type_to_qn(c_simplify_type(ctx, params[1], false)) : NULL;
            fprintf(stderr,
                    "  [clsp] free operator candidate=%s lhs=%s rhs=%s associated=%d "
                    "signature=%d p0=%s p1=%s extra=%d\n",
                    candidate->qualified_name, left_qn ? left_qn : "?", right_qn ? right_qn : "?",
                    associated, signature_matches, p0 ? p0 : "?", p1 ? p1 : "?", param_count > 2);
        }
        if (!associated || !signature_matches) {
            continue;
        }
        if (match && strcmp(match->qualified_name, candidate->qualified_name) != 0) {
            return NULL;
        }
        match = candidate;
    }
    return match;
}

/* Unary ADL is intentionally narrower than ordinary free-function lookup: the
 * operand type must exactly match a single one-parameter overload in the
 * current or associated namespace. Unknown/ambiguous cases stay unresolved. */
static const CBMRegisteredFunc *c_lookup_free_unary_operator(CLSPContext *ctx,
                                                             const char *operator_name,
                                                             const CBMType *operand_type) {
    if (!ctx || !ctx->registry || !operator_name || !operand_type) {
        return NULL;
    }
    const char *operand_qn = type_to_qn(c_simplify_type(ctx, operand_type, false));
    const char *operand_ns = extract_namespace_from_qn(ctx->arena, operand_qn);
    const CBMRegisteredFunc *match = NULL;
    const CBMType *actuals[1] = {operand_type};
    CBMFreeFuncIter it;
    cbm_registry_free_funcs_by_short_name_chain(ctx->registry, operator_name, &it);
    for (int index = cbm_free_func_iter_next(&it); index >= 0;
         index = cbm_free_func_iter_next(&it)) {
        if (index >= it.reg->func_count) {
            continue;
        }
        const CBMRegisteredFunc *candidate = &it.reg->funcs[index];
        if (candidate->receiver_type || !candidate->short_name ||
            strcmp(candidate->short_name, operator_name) != 0 || !candidate->qualified_name) {
            continue;
        }
        bool associated = c_qn_has_exact_scope(candidate->qualified_name, ctx->current_namespace) ||
                          c_qn_has_exact_scope(candidate->qualified_name, ctx->module_qn) ||
                          c_qn_has_exact_scope(candidate->qualified_name, operand_ns);
        if (!associated || !c_operator_signature_matches(ctx, candidate, actuals, 1)) {
            continue;
        }
        if (match && strcmp(match->qualified_name, candidate->qualified_name) != 0) {
            return NULL;
        }
        match = candidate;
    }
    return match;
}

/* Operator syntax has a fixed explicit arity. Refuse the registry API's
 * permissive "any overload" fallback when no exact-arity method exists. */
static const CBMRegisteredFunc *c_lookup_member_operator_by_arity(CLSPContext *ctx,
                                                                  const char *type_qn,
                                                                  const char *operator_name,
                                                                  int explicit_arg_count) {
    if (!ctx || !ctx->registry || !type_qn || !operator_name) {
        return NULL;
    }
    const CBMRegisteredFunc *candidate = cbm_registry_lookup_method_by_args(
        ctx->registry, type_qn, operator_name, explicit_arg_count);
    if (candidate && c_operator_param_count(candidate) == explicit_arg_count) {
        return candidate;
    }
    if (ctx->module_qn) {
        const char *prefixed = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, type_qn);
        candidate = cbm_registry_lookup_method_by_args(ctx->registry, prefixed, operator_name,
                                                       explicit_arg_count);
        if (candidate && c_operator_param_count(candidate) == explicit_arg_count) {
            return candidate;
        }
    }
    candidate = c_lookup_call_target(ctx, type_qn, operator_name);
    return candidate && c_operator_param_count(candidate) == explicit_arg_count ? candidate : NULL;
}

static bool c_is_compound_assignment_operator(const char *operator_token) {
    return operator_token &&
           (strcmp(operator_token, "+=") == 0 || strcmp(operator_token, "-=") == 0 ||
            strcmp(operator_token, "*=") == 0 || strcmp(operator_token, "/=") == 0 ||
            strcmp(operator_token, "%=") == 0 || strcmp(operator_token, "<<=") == 0 ||
            strcmp(operator_token, ">>=") == 0 || strcmp(operator_token, "&=") == 0 ||
            strcmp(operator_token, "|=") == 0 || strcmp(operator_token, "^=") == 0);
}

/* The additive owner APIs publish rows that outlive their input owner,
 * definition and registry arenas. A registry entry may borrow a caller's QN,
 * so copy the published strings at the common emission boundary. NULL-owner
 * legacy calls retain their existing allocation and borrowing behavior. */
static void c_publish_resolved_call(CLSPContext *ctx, CBMResolvedCall call) {
    if (ctx->test_definition_owners) {
        const char **strings[] = {&call.caller_qn, &call.callee_qn, &call.strategy, &call.reason};
        for (size_t i = 0; i < sizeof(strings) / sizeof(strings[0]); i++) {
            if (!*strings[i])
                continue;
            *strings[i] = cbm_arena_strdup(ctx->arena, *strings[i]);
            if (!*strings[i]) {
                ctx->test_owner_error = true;
                return; /* No row containing a borrowed or failed string escapes. */
            }
        }
    }
    cbm_resolvedcall_push(ctx->resolved_calls, ctx->arena, call);
}

static void c_emit_resolved_call_orig_at(CLSPContext *ctx, const char *callee_qn, const char *orig,
                                         const char *strategy, float confidence, TSNode site) {
    if (!ctx->resolved_calls || !callee_qn || !ctx->enclosing_func_qn)
        return;
    CBMResolvedCall rc = {0};
    rc.caller_qn = ctx->enclosing_func_qn;
    rc.callee_qn = callee_qn;
    rc.strategy = strategy;
    rc.confidence = confidence;
    // For a data-flow resolution (e.g. a function pointer `fp` resolved to its
    // target), `reason` carries the ORIGINAL textual callee name the LSP
    // resolved FROM, so the pipeline join can match the call site on that name
    // even though it differs from the resolved callee_qn's short name. `reason`
    // is otherwise NULL for resolved calls and is never read for them by the
    // pipeline consumers, so this overload is side-effect-free.
    rc.reason = orig;
    rc.source_origin = ctx->source_origin;
    if (!ts_node_is_null(site)) {
        rc.site_start_byte = ts_node_start_byte(site);
        rc.site_end_byte = ts_node_end_byte(site);
    }
    c_publish_resolved_call(ctx, rc);
}

static void c_emit_resolved_call_orig(CLSPContext *ctx, const char *callee_qn, const char *orig,
                                      const char *strategy, float confidence) {
    c_emit_resolved_call_orig_at(ctx, callee_qn, orig, strategy, confidence, (TSNode){0});
}

static void c_emit_resolved_call(CLSPContext *ctx, const char *callee_qn, const char *strategy,
                                 float confidence) {
    c_emit_resolved_call_orig(ctx, callee_qn, NULL, strategy, confidence);
}

static void c_emit_resolved_call_at(CLSPContext *ctx, const char *callee_qn, const char *strategy,
                                    float confidence, TSNode site) {
    c_emit_resolved_call_orig_at(ctx, callee_qn, NULL, strategy, confidence, site);
}

static void c_emit_resolved_reference_at(CLSPContext *ctx, const char *callee_qn,
                                         const char *source_name, TSNode site) {
    if (!ctx->resolved_calls || !callee_qn || !ctx->enclosing_func_qn || ts_node_is_null(site)) {
        return;
    }
    const char *target_leaf = strrchr(callee_qn, '.');
    target_leaf = target_leaf ? target_leaf + 1 : callee_qn;
    CBMResolvedCall resolved = {0};
    resolved.caller_qn = ctx->enclosing_func_qn;
    resolved.callee_qn = callee_qn;
    resolved.strategy = source_name && strcmp(source_name, target_leaf) != 0 ? "lsp_callable_alias"
                                                                             : "lsp_callable_value";
    resolved.confidence = 0.95f;
    resolved.reason = source_name;
    resolved.kind = CBM_RESOLVED_CALL_REFERENCE;
    resolved.site_start_byte = ts_node_start_byte(site);
    resolved.site_end_byte = ts_node_end_byte(site);
    resolved.source_origin = ctx->source_origin;
    c_publish_resolved_call(ctx, resolved);
}

// FNV-1a over (caller, type, field) with 0xff separators; 0 is remapped to 1
// because it is the set's empty-slot sentinel.
static uint64_t c_field_ref_hash(const char *caller_qn, const char *type_qn,
                                 const char *field_name) {
    const char *parts[] = {caller_qn, type_qn, field_name};
    uint64_t h = 1469598103934665603ULL;
    for (int part = 0; part < 3; part++) {
        for (const unsigned char *p = (const unsigned char *)parts[part]; *p; p++) {
            h ^= (uint64_t)*p;
            h *= 1099511628211ULL;
        }
        h ^= (uint64_t)0xffu;
        h *= 1099511628211ULL;
    }
    return h ? h : 1ULL;
}

/* `a.b` / `a->b`: only the type of `a` says WHICH struct's `b` is meant. The
 * usage and read/write resolvers see the member name alone, and a bare-name
 * lookup of `b` returns whichever Field happens to be called `b`. Publish the
 * owner here so they bind the member through its object's type.
 *
 * C: one row per (enclosing function, object type, field): the pipeline edge
 * is function -> Field, so repeating the row for every occurrence would add a
 * record per member access in the corpus and no edge. C++: one row per access,
 * matched by position. An object whose type is unknown publishes nothing. */
static void c_publish_field_owner(CLSPContext *ctx, const char *type_qn, const char *field_name,
                                  TSNode site);
static void c_push_field_row(CLSPContext *ctx, const CBMRegisteredType *owner,
                             const char *field_name, const char *strategy, TSNode site);

static void c_emit_field_reference(CLSPContext *ctx, TSNode node) {
    if (!ctx->resolved_calls || !ctx->enclosing_func_qn)
        return;
    TSNode arg_node = ts_node_child_by_field_name(node, "argument", 8);
    TSNode field_node = ts_node_child_by_field_name(node, "field", 5);
    if (ts_node_is_null(arg_node) || ts_node_is_null(field_node) ||
        strcmp(ts_node_type(field_node), "field_identifier") != 0)
        return;
    char *field_name = c_node_text(ctx, field_node);
    if (!field_name || !field_name[0])
        return;
    const CBMVarBinding *local =
        ctx->cpp_mode && strcmp(ts_node_type(arg_node), "identifier") == 0
            ? c_local_binding(ctx, c_node_text(ctx, arg_node))
            : NULL;
    if (local && cbm_type_is_unknown(local->type))
        return;

    const CBMType *obj_type = c_eval_expr_type(ctx, arg_node);
    if (cbm_type_is_unknown(obj_type))
        return;
    bool is_arrow = false;
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc && !is_arrow; i++) {
        TSNode child = ts_node_child(node, i);
        is_arrow = !ts_node_is_named(child) && strcmp(ts_node_type(child), "->") == 0;
    }
    c_publish_field_owner(ctx, type_to_qn(c_simplify_type(ctx, obj_type, is_arrow)), field_name,
                          node);
}

/* Publish the owner of member `field_name` of the type `type_qn` for the
 * enclosing function (the module, at file scope). */
static void c_publish_field_owner(CLSPContext *ctx, const char *type_qn, const char *field_name,
                                  TSNode site) {
    if (!ctx->resolved_calls || !ctx->enclosing_func_qn || !type_qn || !field_name ||
        !field_name[0])
        return;

    /* Decided once per (function, type, field), in C++ once per access, hit or
     * miss: the owner lookup below formats a module-qualified name on its way. */
    uint64_t seen = c_field_ref_hash(ctx->enclosing_func_qn, type_qn, field_name);
    if (ctx->cpp_mode)
        seen = ((seen ^ ts_node_end_byte(site)) * 1099511628211ULL) | 1ULL;
    if (!c_u64_set_insert(&ctx->field_ref_seen, &ctx->field_ref_seen_cap,
                          &ctx->field_ref_seen_count, seen))
        return;

    const CBMRegisteredType *owner = c_lookup_field_owner(ctx, type_qn, field_name, 0);
    if (!owner && ctx->cpp_mode) {
        /* C++: an object of a KNOWN type that declares no such field
         * (`text.size()` on a std::string) is evidence that no project Field
         * is meant. Publish the type anyway: the row names no node, so the
         * resolvers bind nothing instead of falling back to the member name.
         * C keeps the fallback, since a C aggregate's nested anonymous members
         * are not all registered on it. */
        owner = c_resolve_field_owner_type(ctx, type_qn);
    }
    c_push_field_row(ctx, owner, field_name, "lsp_field_access", site);
}

/* The row that says: this access means the member `field_name` of `owner`. */
static void c_push_field_row(CLSPContext *ctx, const CBMRegisteredType *owner,
                             const char *field_name, const char *strategy, TSNode site) {
    if (!owner || !owner->qualified_name)
        return;

    CBMResolvedCall resolved = {0};
    resolved.caller_qn = ctx->enclosing_func_qn;
    resolved.callee_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", owner->qualified_name, field_name);
    resolved.strategy = strategy;
    resolved.confidence = 0.95f;
    resolved.kind = CBM_RESOLVED_FIELD_REFERENCE;
    resolved.source_origin = ctx->source_origin;
    if (ctx->cpp_mode) {
        resolved.site_start_byte = ts_node_start_byte(site);
        resolved.site_end_byte = ts_node_end_byte(site);
    }
    if (resolved.callee_qn)
        c_publish_resolved_call(ctx, resolved);
}

/* ── Members named without an object ─────────────────────────────── */

struct CMemberOwner {
    uint64_t key;                   /* 0: empty */
    const CBMRegisteredType *owner; /* NULL: no such member; for the empty name: not all known */
    const CBMType *type;            /* of the member, NULL when it is not known */
    int cut_from; /* not 0: the search stopped at its limit. Begun fewer than `cut_from`
                   * classes away from the one it is for, it gets further. */
};

enum { C_MEMBER_OWNERS_MIN = 256, C_MEMBER_BASES_DEEP = 64 };

/* The slot of `key`: its entry, or the empty one it goes into. NULL without memory. */
static struct CMemberOwner *c_member_owner_slot(CLSPContext *ctx, uint64_t key) {
    if ((ctx->member_owner_count + 1) * 2 > ctx->member_owner_cap) {
        int cap = ctx->member_owner_cap > 0 ? ctx->member_owner_cap * 2 : C_MEMBER_OWNERS_MIN;
        struct CMemberOwner *grown =
            cbm_calloc(CBM_MEM_CLASS_EXTRACT, (size_t)cap * sizeof(*grown));
        if (!grown && ctx->member_owner_count + 1 >= ctx->member_owner_cap) {
            return NULL;
        }
        for (int i = 0; grown && i < ctx->member_owner_cap; i++) {
            if (ctx->member_owners[i].key != 0) {
                uint64_t at = ctx->member_owners[i].key & (uint64_t)(cap - 1);
                while (grown[at].key != 0) {
                    at = (at + 1) & (uint64_t)(cap - 1);
                }
                grown[at] = ctx->member_owners[i];
            }
        }
        if (grown) {
            cbm_free(CBM_MEM_CLASS_EXTRACT, ctx->member_owners);
            ctx->member_owners = grown;
            ctx->member_owner_cap = cap;
        }
    }
    uint64_t at = key & (uint64_t)(ctx->member_owner_cap - 1);
    while (ctx->member_owners[at].key != 0 && ctx->member_owners[at].key != key) {
        at = (at + 1) & (uint64_t)(ctx->member_owner_cap - 1);
    }
    return &ctx->member_owners[at];
}

/* Note the short name of a type that no file known here declares, each name once. */
static void c_note_open_type(CLSPContext *ctx, const char *type_qn) {
    size_t end = strcspn(type_qn, "<");
    size_t start = end;
    while (start > 0 && type_qn[start - 1] != '.' && type_qn[start - 1] != ':') {
        start--;
    }
    const size_t len = end - start;
    if (len == 0) {
        return;
    }
    if (ctx->open_types_len + len + 2 > ctx->open_types_cap) {
        size_t cap = (ctx->open_types_cap + len + 2) * 2;
        char *grown = cbm_arena_alloc(ctx->arena, cap);
        if (!grown) {
            return;
        }
        if (ctx->open_types_len > 0) {
            memcpy(grown, ctx->open_types, ctx->open_types_len);
        }
        ctx->open_types = grown;
        ctx->open_types_cap = cap;
    }
    const size_t before = ctx->open_types_len;
    if (before > 0) {
        ctx->open_types[ctx->open_types_len++] = '|';
    }
    char *noted = ctx->open_types + ctx->open_types_len;
    memcpy(noted, type_qn + start, len);
    noted[len] = '\0';
    const uint64_t key = c_neg_memo_hash(noted, "|");
    struct CMemberOwner *slot = c_member_owner_slot(ctx, key);
    if (slot && slot->key != 0) { /* noted before: take it back */
        ctx->open_types_len = before;
        ctx->open_types[before] = '\0';
        return;
    }
    if (slot) {
        *slot = (struct CMemberOwner){.key = key};
        ctx->member_owner_count++;
    }
    ctx->open_types_len += len;
}

/* Whether the class has a method or a class of its own of this name: it hides a data
 * member that a base has. */
static bool c_class_hides_field(const CLSPContext *ctx, const CBMRegisteredType *type,
                                const char *name) {
    char nested[1024];
    const int len = snprintf(nested, sizeof(nested), "%s.%s", type->qualified_name, name);
    return cbm_registry_lookup_method(ctx->registry, type->qualified_name, name) ||
           (len > 0 && (size_t)len < sizeof(nested) &&
            cbm_registry_lookup_type(ctx->registry, nested));
}

/* The class that declares the data member `name` of the class `type_qn`: itself or the
 * first base that has it, unless a class on the way has another member of the name. For
 * the empty name: the class if it and all its bases are known here; those that are not
 * are noted. Each class is asked once for a name, however many derive from it, and again
 * only when a search that had stopped at its limit now comes by a shorter way; one that
 * derives from itself finds its own open entry. */
static const CBMRegisteredType *c_member_owner(CLSPContext *ctx, const char *type_qn,
                                               const char *name, int depth) {
    if (depth > C_MEMBER_BASES_DEEP) {
        ctx->member_owner_cut = true;
        return NULL;
    }
    const uint64_t key = c_neg_memo_hash(type_qn, name);
    struct CMemberOwner *slot = c_member_owner_slot(ctx, key);
    if (!slot || (slot->key != 0 && (slot->cut_from == 0 || depth >= slot->cut_from))) {
        ctx->member_owner_cut |= slot && slot->cut_from > 0;
        ctx->member_type = slot ? slot->type : NULL;
        return slot ? slot->owner : NULL;
    }
    CBM_LSP_WORK(1);
    ctx->member_owner_count += slot->key == 0;
    *slot = (struct CMemberOwner){.key = key};
    const bool cut_before = ctx->member_owner_cut;
    ctx->member_owner_cut = false; /* of this class alone */
    const CBMRegisteredType *type = c_resolve_field_owner_type(ctx, type_qn);
    const CBMRegisteredType *owner = NULL;
    if (type && type->alias_of) {
        owner = c_member_owner(ctx, type->alias_of, name, depth + 1);
    } else if (!name[0]) {
        owner = type && !type->is_undeclared ? type : NULL;
        if (!owner) {
            c_note_open_type(ctx, type_qn);
        }
        const char **base = owner ? owner->embedded_types : NULL;
        for (; base && *base; base++) {
            owner = c_member_owner(ctx, *base, name, depth + 1) ? owner : NULL;
        }
    } else if (type) {
        const char **field = type->field_names;
        for (; field && *field && !owner; field++) {
            CBM_LSP_WORK(1);
            owner = strcmp(*field, name) == 0 ? type : NULL;
        }
        ctx->member_type = owner && type->field_types
                               ? type->field_types[field - type->field_names - 1]
                               : NULL;
        const char **base = type->embedded_types;
        if (base && *base && !owner && c_class_hides_field(ctx, type, name)) {
            base = NULL;
        }
        for (; base && *base && !owner; base++) {
            owner = c_member_owner(ctx, *base, name, depth + 1);
        }
    }
    slot = c_member_owner_slot(ctx, key); /* the bases may have moved the table */
    if (slot) {
        slot->owner = owner;
        slot->type = owner ? ctx->member_type : NULL;
        slot->cut_from = !owner && ctx->member_owner_cut ? depth : 0;
    }
    ctx->member_owner_cut = cut_before || (!owner && ctx->member_owner_cut);
    return owner;
}

/* The member `name` of the class `type_qn`, named at `site` without an object. */
static void c_publish_member_name(CLSPContext *ctx, const char *type_qn, const char *name,
                                  const char *strategy, TSNode site) {
    const CBMRegisteredType *owner = c_member_owner(ctx, type_qn, name, 0);
    if (owner) {
        c_push_field_row(ctx, owner, name, strategy, site);
    } else {
        (void)c_member_owner(ctx, type_qn, "", 0); /* notes the types of other files */
    }
}

/* `total` in a method: a member of the class or of a base of it, unless a local has
 * the name. */
static void c_walk_bare_name(CLSPContext *ctx, TSNode node) {
    if (!ctx->resolved_calls || !ctx->enclosing_func_qn || !ctx->enclosing_class_qn ||
        ts_node_end_byte(node) == ctx->qualified_end) {
        return;
    }
    const char *name = c_node_text(ctx, node);
    if (name && name[0] && !c_local_binding(ctx, name)) {
        c_publish_member_name(ctx, ctx->enclosing_class_qn, name, "lsp_field_access", node);
    }
}

/* `Defaults::width` names a member of Defaults, wherever it stands; `std::string`
 * names a type and is none. */
static void c_walk_qualified_name(CLSPContext *ctx, TSNode node) {
    const uint32_t saved_end = ctx->qualified_end;
    const uint32_t end = ts_node_end_byte(node);
    TSNode last = node;
    while (!ts_node_is_null(last) && strcmp(ts_node_type(last), "qualified_identifier") == 0) {
        last = ts_node_child_by_field_name(last, "name", 4);
    }
    if (end != saved_end && ctx->resolved_calls && ctx->enclosing_func_qn &&
        !ts_node_is_null(last) && strcmp(ts_node_type(last), "identifier") == 0) {
        char *scope = c_node_text(ctx, node);
        const char *name = c_node_text(ctx, last);
        size_t len = ts_node_start_byte(last) - ts_node_start_byte(node);
        while (scope && len > 0 && (scope[len - 1] == ':' || scope[len - 1] == ' ')) {
            scope[--len] = '\0';
        }
        if (scope && scope[0] && name && name[0]) {
            c_publish_member_name(ctx, c_build_qn(ctx, scope), name, CBM_LSP_STRATEGY_SCOPED_FIELD,
                                  node);
        }
    }
    ctx->qualified_end = end;
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            c_resolve_calls_in_node(ctx, ts_tree_cursor_current_node(&cursor));
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    ctx->qualified_end = saved_end;
}

/* ── Designated initializers ─────────────────────────────────────────
 * `.open = my_open` names a member with no object expression: the type being
 * initialized says whose member it is. That type is known where the list
 * starts (a declarator, a compound literal, an enclosing list) and is handed
 * down the walk; nothing here looks upward, so a table of ten thousand entries
 * costs ten thousand steps. */

/* Hand `type` to the walk of `list`, when `list` is an initializer list. */
static void c_hint_initializer_list(CLSPContext *ctx, TSNode list, const CBMType *type) {
    if (ts_node_is_null(list) || !type || cbm_type_is_unknown(type) ||
        strcmp(ts_node_type(list), "initializer_list") != 0)
        return;
    ctx->init_list_type = type;
    ctx->init_list_id = list.id;
}

/* `Type name[N] = {...}` / `Type *name = ...`: the declared type of one
 * init_declarator, its declarator's pointer and array levels applied to the
 * declaration's base type. */
static void c_hint_declared_initializer(CLSPContext *ctx, TSNode init_declarator) {
    TSNode value = ts_node_child_by_field_name(init_declarator, "value", 5);
    if (ts_node_is_null(value) || strcmp(ts_node_type(value), "initializer_list") != 0)
        return;
    TSNode declaration = ts_node_parent(init_declarator);
    if (ts_node_is_null(declaration) || strcmp(ts_node_type(declaration), "declaration") != 0)
        return;
    const CBMType *type = c_parse_declaration_type(ctx, declaration);
    TSNode decl = ts_node_child_by_field_name(init_declarator, "declarator", 10);
    for (int depth = 0; depth < 8 && !ts_node_is_null(decl); depth++) {
        const char *dk = ts_node_type(decl);
        if (strcmp(dk, "identifier") == 0) {
            c_hint_initializer_list(ctx, value, type);
            return;
        }
        if (strcmp(dk, "pointer_declarator") == 0)
            type = cbm_type_pointer(ctx->arena, type);
        else if (strcmp(dk, "array_declarator") == 0)
            type = cbm_type_slice(ctx->arena, type);
        else
            return; /* a parenthesized or function declarator: not followed */
        decl = ts_node_child_by_field_name(decl, "declarator", 10);
    }
}

/* One `.name` step of a designator on a value of type `type`: publish the
 * member's owner and return the member's type (NULL when unknown). */
static const CBMType *c_designate_member(CLSPContext *ctx, const CBMType *type, TSNode name_node) {
    if (!type || ts_node_is_null(name_node))
        return NULL;
    const char *type_qn = type_to_qn(c_simplify_type(ctx, type, false));
    char *name = c_node_text(ctx, name_node);
    if (!type_qn || !name || !name[0])
        return NULL;
    c_publish_field_owner(ctx, type_qn, name, name_node);
    return c_lookup_field_type(ctx, type_qn, name, 0);
}

/* The type of one element of an array being initialized, NULL otherwise. */
static const CBMType *c_initialized_element_type(CLSPContext *ctx, const CBMType *type) {
    if (!type)
        return NULL;
    const CBMType *base = c_simplify_type(ctx, type, false);
    return base && base->kind == CBM_TYPE_SLICE ? base->data.slice.elem : NULL;
}

static void c_walk_initializer_pair(CLSPContext *ctx, TSNode pair, const CBMType *list_type) {
    TSNode value = ts_node_child_by_field_name(pair, "value", 5);
    const CBMType *type = list_type;
    uint32_t nc = ts_node_named_child_count(pair);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode part = ts_node_named_child(pair, i);
        if (!ts_node_is_null(value) && part.id == value.id)
            continue;
        const char *pk = ts_node_type(part);
        if (strcmp(pk, "field_designator") == 0) {
            type = c_designate_member(ctx, type, ts_node_named_child(part, 0));
        } else if (strcmp(pk, "field_identifier") == 0) {
            type = c_designate_member(ctx, type, part); /* GNU `name: value` */
        } else if (strcmp(pk, "subscript_designator") == 0 ||
                   strcmp(pk, "subscript_range_designator") == 0) {
            type = c_initialized_element_type(ctx, type);
            c_resolve_calls_in_node(ctx, part); /* the index is an expression */
        }
    }
    if (!ts_node_is_null(value)) {
        c_hint_initializer_list(ctx, value, type);
        c_resolve_calls_in_node(ctx, value);
    }
}

static void c_walk_initializer_list(CLSPContext *ctx, TSNode list) {
    const CBMType *list_type = ctx->init_list_id == list.id ? ctx->init_list_type : NULL;
    ctx->init_list_type = NULL;
    ctx->init_list_id = NULL;

    const CBMType *elem_type = c_initialized_element_type(ctx, list_type);
    /* A positional nested list initializes the member at its position, as
     * long as no designator has moved the position. */
    const CBMRegisteredType *record = NULL;
    if (list_type && !elem_type) {
        const char *record_qn = type_to_qn(c_simplify_type(ctx, list_type, false));
        record = record_qn ? c_resolve_field_owner_type(ctx, record_qn) : NULL;
        for (int hop = 0; record && record->alias_of && hop < 5; hop++)
            record = c_resolve_field_owner_type(ctx, record->alias_of);
    }
    int position = 0;
    uint32_t nc = ts_node_named_child_count(list);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_named_child(list, i);
        const char *ck = ts_node_type(child);
        if (strcmp(ck, "comment") == 0)
            continue;
        if (strcmp(ck, "initializer_pair") == 0) {
            record = NULL;
            c_walk_initializer_pair(ctx, child, list_type);
            continue;
        }
        if (strcmp(ck, "initializer_list") == 0) {
            c_hint_initializer_list(ctx, child,
                                    elem_type ? elem_type
                                              : c_struct_field_type_at(record, position));
        }
        position++;
        c_resolve_calls_in_node(ctx, child);
    }
}

/* A direct identifier argument denotes a precise callable value only when its
 * nearest lexical binding is a tracked function pointer target, or when no
 * lexical value shadows one exact registered function. Conditional/composite
 * expressions are intentionally not walked here and remain ordinary USAGE. */
static void c_resolve_callable_argument_references(CLSPContext *ctx, TSNode call) {
    TSNode arguments = ts_node_child_by_field_name(call, "arguments", 9);
    if (ts_node_is_null(arguments)) {
        return;
    }
    uint32_t count = ts_node_named_child_count(arguments);
    for (uint32_t i = 0; i < count; i++) {
        TSNode argument = ts_node_named_child(arguments, i);
        if (strcmp(ts_node_type(argument), "identifier") != 0) {
            continue;
        }
        char *name = c_node_text(ctx, argument);
        if (!name || !name[0]) {
            continue;
        }
        const char *target = c_lookup_fp_target(ctx, name);
        if (!target && cbm_scope_contains(ctx->current_scope, name)) {
            continue;
        }
        if (!target) {
            target = c_resolve_name_to_func_qn(ctx, name);
        }
        if (target) {
            c_emit_resolved_reference_at(ctx, target, name, argument);
        }
    }
}

static void c_emit_unresolved_call(CLSPContext *ctx, const char *expr_text, const char *reason) {
    if (!ctx->resolved_calls || !ctx->enclosing_func_qn)
        return;
    CBMResolvedCall rc = {0};
    rc.caller_qn = ctx->enclosing_func_qn;
    rc.callee_qn = expr_text ? expr_text : "?";
    rc.strategy = "lsp_unresolved";
    rc.confidence = 0.0f;
    rc.reason = reason;
    rc.source_origin = ctx->source_origin;
    c_publish_resolved_call(ctx, rc);
}

// ============================================================================
// resolve_calls_in_node: walk AST and resolve calls
// ============================================================================

static void c_resolve_calls_in_node_inner(CLSPContext *ctx, TSNode node);

#define C_LSP_MAX_WALK_DEPTH 512

/* Depth-guarded entry: the AST walk recurses per nesting level and crashed
 * with a stack overflow on deeply nested real-world C++ (bitcoin, SIGSEGV in
 * cbm_type_substitute under hundreds of recursive c_resolve_calls_in_node
 * frames via c_adl_resolve). Past the cap the subtree is skipped — its calls
 * stay unresolved, which is graceful degradation, not a crash. */
static void c_resolve_calls_in_node(CLSPContext *ctx, TSNode node) {
    if (ctx->eval_failure)
        return;
    if (ctx->walk_depth >= C_LSP_MAX_WALK_DEPTH)
        return;
    ctx->walk_depth++;
    c_resolve_calls_in_node_inner(ctx, node);
    ctx->walk_depth--;
}

static void c_resolve_calls_in_node_inner(CLSPContext *ctx, TSNode node) {
    if (ts_node_is_null(node))
        return;
    const char *kind = ts_node_type(node);

    if (ctx->test_definition_owners && ctx->test_definition_owners->has_test_definition_owners &&
        (ctx->test_definition_owners->test_owner_language == CBM_LANG_C ||
         (ctx->test_definition_owners->test_owner_language == CBM_LANG_CPP &&
          strcmp(kind, "compound_statement") == 0))) {
        if (c_process_configured_test_body(ctx, node))
            return;
        /* Nested native functions are independent owners even when they occur
         * inside the raw body of a configured C definition. */
        if (strcmp(kind, "function_definition") == 0) {
            c_process_function(ctx, node);
            return;
        }
    }

    // Process statements for scope building
    c_process_statement(ctx, node);

    // --- Initializers: hand the initialized type down to the list ---
    if (strcmp(kind, "initializer_list") == 0) {
        c_walk_initializer_list(ctx, node);
        return;
    }
    if (strcmp(kind, "init_declarator") == 0) {
        c_hint_declared_initializer(ctx, node);
    } else if (strcmp(kind, "compound_literal_expression") == 0) {
        TSNode literal_type = ts_node_child_by_field_name(node, "type", 4);
        if (!ts_node_is_null(literal_type))
            c_hint_initializer_list(ctx, ts_node_child_by_field_name(node, "value", 5),
                                    c_parse_type_node(ctx, literal_type));
    }

    // --- Member access: publish which type owns the field ---
    if (strcmp(kind, "field_expression") == 0) {
        c_emit_field_reference(ctx, node);
    } else if (ctx->cpp_mode && strcmp(kind, "identifier") == 0) {
        c_walk_bare_name(ctx, node);
    } else if (ctx->cpp_mode && strcmp(kind, "qualified_identifier") == 0) {
        c_walk_qualified_name(ctx, node);
        return;
    }

    // --- Resolve call expressions ---
    if (strcmp(kind, "call_expression") == 0) {
        c_resolve_callable_argument_references(ctx, node);
        TSNode func_node = ts_node_child_by_field_name(node, "function", 8);
        if (!ts_node_is_null(func_node)) {
            const char *fk = ts_node_type(func_node);

            // field_expression: obj.method() or ptr->method()
            if (strcmp(fk, "field_expression") == 0) {
                TSNode arg_node = ts_node_child_by_field_name(func_node, "argument", 8);
                TSNode field_node = ts_node_child_by_field_name(func_node, "field", 5);
                if (!ts_node_is_null(arg_node) && !ts_node_is_null(field_node)) {
                    char *field_name = c_node_text(ctx, c_member_name_node(field_node));
                    if (field_name) {
                        const CBMType *obj_type = c_eval_expr_type(ctx, arg_node);

                        // Determine if arrow or dot
                        bool is_arrow = false;
                        uint32_t fnc = ts_node_child_count(func_node);
                        for (uint32_t fi = 0; fi < fnc; fi++) {
                            TSNode ch = ts_node_child(func_node, fi);
                            if (!ts_node_is_named(ch)) {
                                char *op = c_node_text(ctx, ch);
                                if (op && strcmp(op, "->") == 0) {
                                    is_arrow = true;
                                    break;
                                }
                            }
                        }

                        const CBMType *base = is_arrow ? c_simplify_type(ctx, obj_type, true)
                                                       : c_simplify_type(ctx, obj_type, false);

                        const char *type_qn = type_to_qn(base);
                        if (type_qn) {
                            int arg_count = 0;
                            const CBMType **arg_types =
                                c_extract_call_arg_types(ctx, node, &arg_count);
                            if (ctx->debug)
                                fprintf(stderr,
                                        "  [clsp] member call: type_qn=%s field=%s args=%d\n",
                                        type_qn, field_name, arg_count);
                            // Use type-aware overload scoring
                            const CBMRegisteredFunc *method = cbm_registry_lookup_method_by_types(
                                ctx->registry, type_qn, field_name, arg_types, arg_count);
                            // Fall back to c_lookup_call_target for base class traversal
                            if (!method)
                                method = c_lookup_call_target(ctx, type_qn, field_name);
                            if (ctx->debug)
                                fprintf(stderr, "  [clsp] member call result: %s\n",
                                        method ? method->qualified_name : "NULL");
                            if (method) {
                                const char *strategy = "lsp_type_dispatch";
                                const char *self_qn = type_qn;
                                if (c_same_origin_class(ctx, method->receiver_type, type_qn))
                                    self_qn = method->receiver_type;
                                // Check if resolved through base class — prefer derived override
                                if (method->receiver_type &&
                                    strcmp(method->receiver_type, self_qn) != 0) {
                                    const CBMRegisteredFunc *override_m =
                                        cbm_registry_lookup_method(ctx->registry, self_qn,
                                                                   field_name);
                                    if (override_m) {
                                        method = override_m;
                                        strategy = "lsp_virtual_dispatch";
                                    } else {
                                        strategy = "lsp_base_dispatch";
                                    }
                                } else if (c_base_declares_member(ctx, self_qn, field_name)) {
                                    // Method resolved directly on type_qn but also
                                    // declared in a base → a derived override of an
                                    // inherited (virtual) method → polymorphic dispatch.
                                    strategy = "lsp_virtual_dispatch";
                                }
                                // Check if through smart pointer
                                if (is_arrow && obj_type->kind == CBM_TYPE_TEMPLATE &&
                                    is_smart_ptr(obj_type->data.template_type.template_name))
                                    strategy = "lsp_smart_ptr_dispatch";
                                c_emit_resolved_call_at(ctx, method->qualified_name, strategy,
                                                        0.95f, node);
                                goto recurse;
                            }
                        }

                        // TYPE_PARAM receiver: store as pending template call
                        if (base && base->kind == CBM_TYPE_TYPE_PARAM && ctx->enclosing_func_qn &&
                            ctx->in_template) {
                            int ac = 0;
                            c_extract_call_arg_types(ctx, node, &ac);
                            c_add_pending_template_call(ctx, ctx->enclosing_func_qn,
                                                        base->data.type_param.name, field_name, ac);
                        }

                        // Unresolved
                        if (cbm_type_is_unknown(obj_type)) {
                            char *arg_text = c_node_text(ctx, arg_node);
                            c_emit_unresolved_call(ctx,
                                                   cbm_arena_sprintf(ctx->arena, "%s.%s",
                                                                     arg_text ? arg_text : "?",
                                                                     field_name),
                                                   "unknown_receiver_type");
                        } else if (type_qn) {
                            c_emit_unresolved_call(
                                ctx, cbm_arena_sprintf(ctx->arena, "%s.%s", type_qn, field_name),
                                "method_not_found");
                        }
                    }
                }
                goto recurse;
            }

            // qualified_identifier: ns::func() or Class::static_method()
            // Also handles ns::func<T>() where name child is template_function
            if (strcmp(fk, "qualified_identifier") == 0 || strcmp(fk, "scoped_identifier") == 0) {
                char *text = c_node_text(ctx, func_node);
                if (text) {
                    const char *qn = c_build_qn(ctx, text);
                    // Strip template args from last component only:
                    // std.get<Widget> → std.get, but Registry<int>.init stays unchanged
                    const char *angle = strchr(qn, '<');
                    if (angle) {
                        // Only strip if no '.' follows the '<' (i.e., template is in the last
                        // segment)
                        const char *dot_after = strchr(angle, '.');
                        if (!dot_after) {
                            size_t strip_len = (size_t)(angle - qn);
                            char *stripped = (char *)cbm_arena_alloc(ctx->arena, strip_len + 1);
                            memcpy(stripped, qn, strip_len);
                            stripped[strip_len] = '\0';
                            qn = stripped;
                        } else {
                            // Strip <...> segment but keep what follows: Registry<int>.init →
                            // Registry.init
                            const char *close = strchr(angle, '>');
                            if (close && close < dot_after) {
                                size_t prefix_len = (size_t)(angle - qn);
                                size_t suffix_len = strlen(dot_after);
                                char *stripped = (char *)cbm_arena_alloc(
                                    ctx->arena, prefix_len + suffix_len + 1);
                                memcpy(stripped, qn, prefix_len);
                                memcpy(stripped + prefix_len, dot_after, suffix_len);
                                stripped[prefix_len + suffix_len] = '\0';
                                qn = stripped;
                            }
                        }
                    }
                    int arg_count = 0;
                    const CBMType **arg_types = c_extract_call_arg_types(ctx, node, &arg_count);
                    // Module-prefixed first (shadows stdlib stubs), then bare QN
                    const CBMRegisteredFunc *f = NULL;
                    if (ctx->module_qn) {
                        f = cbm_registry_lookup_func(
                            ctx->registry,
                            cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, qn));
                    }
                    if (!f)
                        f = cbm_registry_lookup_func(ctx->registry, qn);
                    if (f) {
                        c_emit_resolved_call_at(ctx, f->qualified_name, "lsp_scoped", 0.95f, node);
                        goto recurse;
                    }
                    // Try as method (Class::method) with type-aware overload resolution
                    const char *dot = strrchr(qn, '.');
                    if (dot) {
                        size_t prefix_len = dot - qn;
                        char *class_qn = (char *)cbm_arena_alloc(ctx->arena, prefix_len + 1);
                        memcpy(class_qn, qn, prefix_len);
                        class_qn[prefix_len] = '\0';
                        const CBMRegisteredFunc *m = cbm_registry_lookup_method_by_types(
                            ctx->registry, class_qn, dot + 1, arg_types, arg_count);
                        // Try with module prefix
                        if (!m && ctx->module_qn) {
                            const char *mod_class =
                                cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, class_qn);
                            m = cbm_registry_lookup_method_by_types(ctx->registry, mod_class,
                                                                    dot + 1, arg_types, arg_count);
                        }
                        if (m) {
                            c_emit_resolved_call_at(ctx, m->qualified_name, "lsp_scoped", 0.95f,
                                                    node);
                            goto recurse;
                        }
                    }
                    // Namespace fallback: extract_defs may omit namespace from QN.
                    // "utils.create_logger" → try "create_logger" and "mod.create_logger"
                    if (dot && ctx->module_qn) {
                        const char *bare_name = dot + 1;
                        const CBMRegisteredFunc *nf =
                            cbm_registry_lookup_func(ctx->registry, bare_name);
                        if (!nf) {
                            nf = cbm_registry_lookup_func(
                                ctx->registry,
                                cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, bare_name));
                        }
                        if (nf) {
                            c_emit_resolved_call_at(ctx, nf->qualified_name, "lsp_scoped", 0.90f,
                                                    node);
                            goto recurse;
                        }
                    }
                    // Class::method of a class declared in another file (#1153).
                    if (dot) {
                        const char *scope_class = c_resolve_scope_class_qn(
                            ctx, cbm_arena_strndup(ctx->arena, qn, (size_t)(dot - qn)));
                        const CBMRegisteredFunc *sm = NULL;
                        if (scope_class) {
                            sm = cbm_registry_lookup_method_by_types(ctx->registry, scope_class,
                                                                     dot + 1, arg_types, arg_count);
                            if (!sm) {
                                sm = c_lookup_scope_member(ctx, scope_class, dot + 1);
                            }
                        }
                        if (sm) {
                            c_emit_resolved_call_at(ctx, sm->qualified_name, "lsp_scoped", 0.95f,
                                                    node);
                            goto recurse;
                        }
                    }
                    c_emit_unresolved_call(ctx, qn, "scoped_not_in_registry");
                }
                goto recurse;
            }

            // template_function: func<T>(args) or ns::func<T>(args)
            if (strcmp(fk, "template_function") == 0) {
                TSNode name_node = ts_node_child_by_field_name(func_node, "name", 4);
                if (!ts_node_is_null(name_node)) {
                    char *name = c_node_text(ctx, name_node);
                    if (name) {
                        const char *nk = ts_node_type(name_node);
                        const CBMRegisteredFunc *f = NULL;
                        if (strcmp(nk, "qualified_identifier") == 0 ||
                            strcmp(nk, "scoped_identifier") == 0) {
                            const char *qn = c_build_qn(ctx, name);
                            f = cbm_registry_lookup_func(ctx->registry, qn);
                            if (!f && ctx->module_qn) {
                                const char *mod_qn =
                                    cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, qn);
                                f = cbm_registry_lookup_func(ctx->registry, mod_qn);
                            }
                            // Try as Class::method
                            if (!f) {
                                const char *dot = strrchr(qn, '.');
                                if (dot) {
                                    size_t plen = dot - qn;
                                    char *cls = (char *)cbm_arena_alloc(ctx->arena, plen + 1);
                                    memcpy(cls, qn, plen);
                                    cls[plen] = '\0';
                                    const CBMRegisteredFunc *m =
                                        cbm_registry_lookup_method(ctx->registry, cls, dot + 1);
                                    if (!m && ctx->module_qn) {
                                        const char *mc = cbm_arena_sprintf(ctx->arena, "%s.%s",
                                                                           ctx->module_qn, cls);
                                        m = cbm_registry_lookup_method(ctx->registry, mc, dot + 1);
                                    }
                                    if (m)
                                        f = m;
                                }
                            }
                        } else {
                            const char *fqn = c_resolve_name(ctx, name);
                            if (fqn)
                                f = cbm_registry_lookup_func(ctx->registry, fqn);
                        }
                        if (f) {
                            c_emit_resolved_call_at(ctx, f->qualified_name, "lsp_template", 0.95f,
                                                    node);
                            // Resolve pending template calls at this call site
                            if (ctx->pending_tc_count > 0 && f->type_param_names) {
                                int ac = 0;
                                const CBMType **at = c_extract_call_arg_types(ctx, node, &ac);
                                if (at)
                                    c_resolve_pending_template_calls(ctx, f, at, ac);
                            }
                        } else {
                            c_emit_unresolved_call(ctx, c_build_qn(ctx, name),
                                                   "template_not_in_registry");
                        }
                    }
                }
                goto recurse;
            }

            // Direct identifier call: func()
            if (strcmp(fk, "identifier") == 0) {
                char *name = c_node_text(ctx, func_node);
                if (name && !is_c_builtin_func(name)) {
                    // Check function pointer target map FIRST (before scope type check)
                    // because C function pointer declarators like int (*fp)(int)
                    // parse as pointer(int) in scope, not as FUNC type.
                    const char *fp_target = c_lookup_fp_target(ctx, name);
                    if (fp_target) {
                        // Distinguish DLL/dynamic resolution from static fp targets
                        bool is_dll = (strncmp(fp_target, "external.", 9) == 0);
                        // The textual callee is the pointer variable `name` (e.g.
                        // `fp`), resolved to a differently named target. Pass it
                        // as orig so the join matches the call on the pointer name.
                        c_emit_resolved_call_orig_at(ctx, fp_target, name,
                                                     is_dll ? "lsp_dll_resolve" : "lsp_func_ptr",
                                                     is_dll ? 0.80f : 0.85f, node);
                        goto recurse;
                    }

                    // Check if it's a variable with callable type
                    const CBMType *var_type = cbm_scope_lookup(ctx->current_scope, name);
                    if (!cbm_type_is_unknown(var_type)) {
                        if (var_type->kind == CBM_TYPE_FUNC) {
                            // Function type variable without tracked target — can't resolve
                            goto recurse;
                        }
                        // Functor call: variable with operator()
                        const CBMType *base = c_simplify_type(ctx, var_type, false);
                        const char *type_qn = type_to_qn(base);
                        if (type_qn) {
                            const CBMRegisteredFunc *op =
                                c_lookup_call_target(ctx, type_qn, "operator()");
                            if (op) {
                                c_emit_resolved_call_at(ctx, op->qualified_name, "lsp_operator",
                                                        0.90f, node);
                                goto recurse;
                            }
                        }
                    }

                    // Check if it's a type name (constructor call)
                    const CBMType *type = c_resolve_name_to_type(ctx, name);
                    if (type && type->kind == CBM_TYPE_NAMED) {
                        const char *type_qn_str = type->data.named.qualified_name;
                        const CBMRegisteredType *rt =
                            cbm_registry_lookup_type(ctx->registry, type_qn_str);
                        if (rt && !rt->is_interface) {
                            // Constructor call
                            const char *ctor_qn =
                                cbm_arena_sprintf(ctx->arena, "%s.%s", type_qn_str, name);
                            c_emit_resolved_call_at(ctx, ctor_qn, "lsp_constructor", 0.95f, node);
                            goto recurse;
                        }
                    }

                    // Regular function call
                    const char *fqn = c_resolve_name(ctx, name);
                    if (fqn) {
                        // Check if this is implicit 'this' call
                        const char *strategy = "lsp_direct";
                        if (ctx->enclosing_class_qn) {
                            const CBMRegisteredFunc *m = cbm_registry_lookup_method(
                                ctx->registry, ctx->enclosing_class_qn, name);
                            if (m && strcmp(fqn, m->qualified_name) == 0) {
                                strategy = "lsp_implicit_this";
                            }
                        }
                        c_emit_resolved_call_at(ctx, fqn, strategy, 0.95f, node);
                        // Resolve pending template calls at this call site
                        if (ctx->pending_tc_count > 0) {
                            const CBMRegisteredFunc *called =
                                cbm_registry_lookup_func(ctx->registry, fqn);
                            if (called && called->type_param_names) {
                                int ac = 0;
                                const CBMType **at = c_extract_call_arg_types(ctx, node, &ac);
                                if (at)
                                    c_resolve_pending_template_calls(ctx, called, at, ac);
                            }
                        }
                    } else {
                        // ADL: search namespaces of argument types
                        const char *adl_qn = c_adl_resolve(ctx, name, node);
                        if (adl_qn) {
                            c_emit_resolved_call_at(ctx, adl_qn, "lsp_adl", 0.90f, node);
                        } else {
                            c_emit_unresolved_call(ctx, name, "function_not_in_registry");
                        }
                    }
                }
                goto recurse;
            }
        }
    }

    // --- Constructor calls from declarations ---
    if (strcmp(kind, "declaration") == 0 && ctx->cpp_mode) {
        // Check for Foo x(args) or Foo x{args} patterns
        uint32_t nc = ts_node_named_child_count(node);
        const CBMType *decl_type = cbm_type_unknown();
        bool has_type = false;
        for (uint32_t i = 0; i < nc; i++) {
            TSNode child = ts_node_named_child(node, i);
            const char *ck = ts_node_type(child);
            if (!has_type &&
                (strcmp(ck, "type_identifier") == 0 || strcmp(ck, "scoped_type_identifier") == 0 ||
                 strcmp(ck, "template_type") == 0)) {
                decl_type = c_parse_type_node(ctx, child);
                has_type = true;
            }
            bool constructs = false;
            if (has_type && strcmp(ck, "init_declarator") == 0) {
                // Check if value is argument_list (constructor with parens)
                TSNode value = ts_node_child_by_field_name(child, "value", 5);
                const char *vk = ts_node_is_null(value) ? "" : ts_node_type(value);
                constructs =
                    strcmp(vk, "argument_list") == 0 || strcmp(vk, "initializer_list") == 0;
            } else if (has_type && strcmp(ck, "function_declarator") == 0) {
                constructs = c_declares_constructed_variable(ctx, child);
            }
            const char *type_qn = constructs ? type_to_qn(decl_type) : NULL;
            if (type_qn) {
                const char *short_name = strrchr(type_qn, '.');
                short_name = short_name ? short_name + 1 : type_qn;
                const char *last_colon = strrchr(type_qn, ':');
                if (last_colon) {
                    short_name = last_colon + 1;
                }
                const char *ctor_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", type_qn, short_name);
                c_emit_resolved_call(ctx, ctor_qn, "lsp_constructor", 0.90f);
            }
        }
    }

    // --- new_expression: emit constructor ---
    if (strcmp(kind, "new_expression") == 0) {
        TSNode type_node = ts_node_child_by_field_name(node, "type", 4);
        if (ts_node_is_null(type_node)) {
            uint32_t nc = ts_node_named_child_count(node);
            for (uint32_t i = 0; i < nc; i++) {
                TSNode child = ts_node_named_child(node, i);
                const char *ck = ts_node_type(child);
                if (strcmp(ck, "type_identifier") == 0 || strcmp(ck, "template_type") == 0 ||
                    strcmp(ck, "scoped_type_identifier") == 0) {
                    type_node = child;
                    break;
                }
            }
        }
        if (!ts_node_is_null(type_node)) {
            const CBMType *t = c_parse_type_node(ctx, type_node);
            const char *type_qn = type_to_qn(t);
            if (type_qn) {
                const char *short_name = strrchr(type_qn, '.');
                short_name = short_name ? short_name + 1 : type_qn;
                const char *ctor_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", type_qn, short_name);
                c_emit_resolved_call_at(ctx, ctor_qn, "lsp_constructor", 0.95f, node);
            }
        }
    }

    // --- delete_expression: emit destructor ---
    if (strcmp(kind, "delete_expression") == 0 && ctx->cpp_mode) {
        TSNode operand = ts_node_child_by_field_name(node, "argument", 8);
        if (ts_node_is_null(operand)) {
            if (ts_node_named_child_count(node) > 0)
                operand = ts_node_named_child(node, 0);
        }
        if (!ts_node_is_null(operand)) {
            const CBMType *ptr_type = c_eval_expr_type(ctx, operand);
            const CBMType *base = c_simplify_type(ctx, ptr_type, true);
            const char *type_qn = type_to_qn(base);
            if (type_qn) {
                const char *short_name = strrchr(type_qn, '.');
                short_name = short_name ? short_name + 1 : type_qn;
                const char *dtor_name = cbm_arena_sprintf(ctx->arena, "~%s", short_name);
                const CBMRegisteredFunc *dtor =
                    c_lookup_member_operator_by_arity(ctx, type_qn, dtor_name, 0);
                if (dtor) {
                    c_emit_resolved_call_at(ctx, dtor->qualified_name, "lsp_destructor", 0.90f,
                                            node);
                }
            }
        }
    }

    // --- Operator calls (C++ only) ---
    if (ctx->cpp_mode && strcmp(kind, "binary_expression") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        if (!ts_node_is_null(left) && !ts_node_is_null(right)) {
            const CBMType *lhs_type = c_eval_expr_type(ctx, left);
            const CBMType *rhs_type = c_eval_expr_type(ctx, right);
            const CBMType *base = c_simplify_type(ctx, lhs_type, false);
            // Extract operator. Prefer a member overload on the lhs type, then
            // perform exact argument-dependent lookup for a free overload.
            for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
                TSNode child = ts_node_child(node, i);
                if (!ts_node_is_named(child)) {
                    char *op = c_node_text(ctx, child);
                    if (op) {
                        const char *op_name = cbm_arena_sprintf(ctx->arena, "operator%s", op);
                        const CBMRegisteredFunc *m = NULL;
                        if (base && base->kind != CBM_TYPE_BUILTIN && !cbm_type_is_unknown(base)) {
                            const char *type_qn = type_to_qn(base);
                            if (type_qn) {
                                m = c_lookup_call_target(ctx, type_qn, op_name);
                                if (m)
                                    c_emit_resolved_call_at(ctx, m->qualified_name, "lsp_operator",
                                                            0.90f, node);
                            }
                        }
                        if (!m) {
                            m = c_lookup_free_operator(ctx, op_name, lhs_type, rhs_type);
                            if (m) {
                                c_emit_resolved_call_at(ctx, m->qualified_name, "lsp_operator_adl",
                                                        0.90f, node);
                            }
                        }
                    }
                    break;
                }
            }
        }
    }

    // --- Compound assignment operator calls (C++ only): a += b, a -= b, etc. ---
    if (ctx->cpp_mode && strcmp(kind, "assignment_expression") == 0) {
        TSNode left = ts_node_child_by_field_name(node, "left", 4);
        TSNode right = ts_node_child_by_field_name(node, "right", 5);
        if (!ts_node_is_null(left) && !ts_node_is_null(right)) {
            const CBMType *lhs_type = c_eval_expr_type(ctx, left);
            const CBMType *rhs_type = c_eval_expr_type(ctx, right);
            const CBMType *base = c_simplify_type(ctx, lhs_type, false);
            // Extract only the compound-assignment operators. Plain `=` is
            // never an overload candidate at this occurrence.
            for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
                TSNode child = ts_node_child(node, i);
                if (!ts_node_is_named(child)) {
                    char *op = c_node_text(ctx, child);
                    if (c_is_compound_assignment_operator(op)) {
                        const char *op_name = cbm_arena_sprintf(ctx->arena, "operator%s", op);
                        const CBMRegisteredFunc *m = NULL;
                        if (base && base->kind != CBM_TYPE_BUILTIN && !cbm_type_is_unknown(base)) {
                            const char *type_qn = type_to_qn(base);
                            if (type_qn) {
                                m = c_lookup_member_operator_by_arity(ctx, type_qn, op_name, 1);
                                if (m) {
                                    c_emit_resolved_call_at(ctx, m->qualified_name, "lsp_operator",
                                                            0.90f, node);
                                }
                            }
                        }
                        if (!m) {
                            m = c_lookup_free_operator(ctx, op_name, lhs_type, rhs_type);
                            if (m) {
                                c_emit_resolved_call_at(ctx, m->qualified_name, "lsp_operator_adl",
                                                        0.90f, node);
                            }
                        }
                    }
                    break;
                }
            }
        }
    }

    // --- field_expression operator-> ---
    if (ctx->cpp_mode && strcmp(kind, "field_expression") == 0) {
        TSNode receiver = ts_node_child_by_field_name(node, "argument", 8);
        TSNode member = ts_node_child_by_field_name(node, "field", 5);
        bool is_arrow = false;
        for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
            TSNode child = ts_node_child(node, i);
            if (!ts_node_is_named(child)) {
                const char *token = c_node_text(ctx, child);
                if (token && strcmp(token, "->") == 0) {
                    is_arrow = true;
                    break;
                }
            }
        }
        if (is_arrow && !ts_node_is_null(receiver) && !ts_node_is_null(member)) {
            const CBMType *receiver_type = c_eval_expr_type(ctx, receiver);
            const CBMType *base = c_simplify_type(ctx, receiver_type, false);
            if (base && base->kind != CBM_TYPE_BUILTIN && base->kind != CBM_TYPE_POINTER &&
                !cbm_type_is_unknown(base)) {
                const char *type_qn = type_to_qn(base);
                const CBMRegisteredFunc *method =
                    type_qn ? c_lookup_member_operator_by_arity(ctx, type_qn, "operator->", 0)
                            : NULL;
                if (method) {
                    c_emit_resolved_call_at(ctx, method->qualified_name, "lsp_operator", 0.90f,
                                            node);
                }
            }
        }
    }

    // --- subscript_expression operator[] ---
    if (ctx->cpp_mode && strcmp(kind, "subscript_expression") == 0) {
        TSNode arg_node = ts_node_child_by_field_name(node, "argument", 8);
        if (!ts_node_is_null(arg_node)) {
            const CBMType *arr_type = c_eval_expr_type(ctx, arg_node);
            const CBMType *base = c_simplify_type(ctx, arr_type, false);
            if (base && base->kind != CBM_TYPE_BUILTIN && !cbm_type_is_unknown(base) &&
                base->kind != CBM_TYPE_POINTER && base->kind != CBM_TYPE_SLICE) {
                const char *type_qn = type_to_qn(base);
                if (type_qn) {
                    const CBMRegisteredFunc *m =
                        c_lookup_member_operator_by_arity(ctx, type_qn, "operator[]", 1);
                    if (m) {
                        c_emit_resolved_call_at(ctx, m->qualified_name, "lsp_operator", 0.90f,
                                                node);
                    }
                }
            }
        }
    }

    // --- unary_expression/pointer_expression: operator* / operator++ / operator-- on custom types
    // ---
    if (ctx->cpp_mode &&
        (strcmp(kind, "unary_expression") == 0 || strcmp(kind, "pointer_expression") == 0 ||
         strcmp(kind, "update_expression") == 0)) {
        TSNode operand = ts_node_child_by_field_name(node, "argument", 8);
        if (ts_node_is_null(operand))
            operand = ts_node_child_by_field_name(node, "operand", 7);
        if (!ts_node_is_null(operand)) {
            const CBMType *op_type = c_eval_expr_type(ctx, operand);
            const CBMType *base = c_simplify_type(ctx, op_type, false);
            if (base && base->kind != CBM_TYPE_BUILTIN && !cbm_type_is_unknown(base) &&
                base->kind != CBM_TYPE_POINTER) {
                const char *type_qn = type_to_qn(base);
                if (type_qn) {
                    // Determine which operator
                    const char *op_name = NULL;
                    TSNode operator_node = {0};
                    for (uint32_t ui = 0; ui < ts_node_child_count(node); ui++) {
                        TSNode ch = ts_node_child(node, ui);
                        if (!ts_node_is_named(ch)) {
                            char *op = c_node_text(ctx, ch);
                            if (!op)
                                continue;
                            if (strcmp(op, "*") == 0)
                                op_name = "operator*";
                            else if (strcmp(op, "-") == 0)
                                op_name = "operator-";
                            else if (strcmp(op, "++") == 0)
                                op_name = "operator++";
                            else if (strcmp(op, "--") == 0)
                                op_name = "operator--";
                            else if (strcmp(op, "!") == 0)
                                op_name = "operator!";
                            operator_node = ch;
                            break;
                        }
                    }
                    if (op_name) {
                        int explicit_arg_count = 0;
                        if (strcmp(kind, "update_expression") == 0 &&
                            !ts_node_is_null(operator_node) &&
                            ts_node_start_byte(operator_node) >= ts_node_end_byte(operand)) {
                            explicit_arg_count = 1; // postfix ++/-- carries the dummy int
                        }
                        const CBMRegisteredFunc *m = c_lookup_member_operator_by_arity(
                            ctx, type_qn, op_name, explicit_arg_count);
                        if (m) {
                            c_emit_resolved_call_at(ctx, m->qualified_name, "lsp_operator", 0.90f,
                                                    node);
                        } else if (explicit_arg_count == 0) {
                            m = c_lookup_free_unary_operator(ctx, op_name, op_type);
                            if (m) {
                                c_emit_resolved_call_at(ctx, m->qualified_name, "lsp_operator_adl",
                                                        0.90f, node);
                            }
                        }
                    }
                }
            }
        }
    }

    // --- Copy/move constructor: Foo a = expr; where expr has Foo type ---
    if (ctx->cpp_mode && strcmp(kind, "declaration") == 0) {
        const CBMType *decl_type = c_parse_declaration_type(ctx, node);
        if (decl_type && decl_type->kind == CBM_TYPE_NAMED) {
            uint32_t dnc = ts_node_named_child_count(node);
            for (uint32_t di = 0; di < dnc; di++) {
                TSNode dchild = ts_node_named_child(node, di);
                if (strcmp(ts_node_type(dchild), "init_declarator") == 0) {
                    TSNode val = ts_node_child_by_field_name(dchild, "value", 5);
                    if (!ts_node_is_null(val)) {
                        const char *vk = ts_node_type(val);
                        // Skip if it's argument_list (already handled as constructor above)
                        // or initializer_list (also handled)
                        if (strcmp(vk, "argument_list") != 0 &&
                            strcmp(vk, "initializer_list") != 0) {
                            const CBMType *val_type = c_eval_expr_type(ctx, val);
                            const CBMType *val_base = c_simplify_type(ctx, val_type, false);
                            // If assigning an object of the same type -> copy/move constructor
                            const char *type_qn = type_to_qn(decl_type);
                            const char *val_qn = type_to_qn(val_base);
                            if (type_qn && val_qn && strcmp(type_qn, val_qn) == 0) {
                                const char *short_name = strrchr(type_qn, '.');
                                short_name = short_name ? short_name + 1 : type_qn;
                                const char *ctor_qn =
                                    cbm_arena_sprintf(ctx->arena, "%s.%s", type_qn, short_name);
                                c_emit_resolved_call_at(ctx, ctor_qn, "lsp_copy_constructor", 0.85f,
                                                        node);
                            }
                        }
                    }
                }
            }
        }
    }

    // --- Conversion operator: implicit bool/int conversion in conditions ---
    if (ctx->cpp_mode &&
        (strcmp(kind, "if_statement") == 0 || strcmp(kind, "while_statement") == 0 ||
         strcmp(kind, "do_statement") == 0)) {
        TSNode cond = ts_node_child_by_field_name(node, "condition", 9);
        if (!ts_node_is_null(cond)) {
            // The `condition` field is a `condition_clause` wrapping the `( expr )`;
            // unwrap it to the inner expression so its type evaluates (a clause
            // node has no type, so `if (obj)` would never resolve obj's type).
            if (strcmp(ts_node_type(cond), "condition_clause") == 0 &&
                ts_node_named_child_count(cond) == 1) {
                cond = ts_node_named_child(cond, 0);
            }
            // If condition is a single expression of a custom type with operator bool
            const CBMType *cond_type = c_eval_expr_type(ctx, cond);
            const CBMType *base = c_simplify_type(ctx, cond_type, false);
            if (base && base->kind != CBM_TYPE_BUILTIN && !cbm_type_is_unknown(base) &&
                base->kind != CBM_TYPE_POINTER) {
                const char *type_qn = type_to_qn(base);
                if (type_qn) {
                    const CBMRegisteredFunc *m =
                        c_lookup_call_target(ctx, type_qn, "operator bool");
                    if (m) {
                        c_emit_resolved_call_at(ctx, m->qualified_name, "lsp_conversion", 0.85f,
                                                node);
                    }
                }
            }
        }
    }

    // --- throw_statement: throw MyError("msg") → emit constructor call ---
    if (strcmp(kind, "throw_statement") == 0) {
        uint32_t tnc = ts_node_named_child_count(node);
        if (tnc > 0) {
            TSNode thrown = ts_node_named_child(node, 0);
            if (!ts_node_is_null(thrown)) {
                // If the thrown expression is a call_expression (constructor),
                // it will be resolved by the normal call_expression handler during recursion.
                // Just let the recursion handle it — no special emission needed.
            }
        }
        // throw; (rethrow) — no calls, just skip
    }

    // --- co_yield_statement: co_yield expr → resolve inner expression calls ---
    if (strcmp(kind, "co_yield_statement") == 0) {
        // co_yield's operand is processed by normal recursion into children
    }

    // --- co_return_statement: co_return expr → resolve inner expression calls ---
    if (strcmp(kind, "co_return_statement") == 0) {
        // co_return's operand is processed by normal recursion into children
    }

    // --- Designated initializer: {.field = value} ---
    if (strcmp(kind, "initializer_pair") == 0 || strcmp(kind, "field_designator") == 0) {
        // These appear inside initializer_list for aggregate init
        // We don't emit CALLS for field access, but we could track which struct is being
        // initialized This is primarily for completeness — no CALLS edge needed for field
        // designators
    }

recurse:;
    // Push scope for blocks and control structures
    bool push_scope =
        (strcmp(kind, "compound_statement") == 0 || strcmp(kind, "if_statement") == 0 ||
         strcmp(kind, "for_statement") == 0 || strcmp(kind, "for_range_loop") == 0 ||
         strcmp(kind, "while_statement") == 0 || strcmp(kind, "do_statement") == 0 ||
         strcmp(kind, "switch_statement") == 0 || strcmp(kind, "catch_clause") == 0 ||
         strcmp(kind, "lambda_expression") == 0);
    bool control_flow_scope =
        strcmp(kind, "if_statement") == 0 || strcmp(kind, "for_statement") == 0 ||
        strcmp(kind, "for_range_loop") == 0 || strcmp(kind, "while_statement") == 0 ||
        strcmp(kind, "do_statement") == 0 || strcmp(kind, "switch_statement") == 0 ||
        strcmp(kind, "catch_clause") == 0;

    int saved_fp_count = ctx->fp_count;
    if (push_scope) {
        ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);
    }
    if (control_flow_scope) {
        ctx->control_flow_depth++;
    }

    // Process catch clause parameter
    if (strcmp(kind, "catch_clause") == 0) {
        TSNode params = ts_node_child_by_field_name(node, "parameters", 10);
        if (!ts_node_is_null(params)) {
            uint32_t pnc = ts_node_named_child_count(params);
            for (uint32_t pi = 0; pi < pnc; pi++) {
                c_process_statement(ctx, ts_node_named_child(params, pi));
            }
        }
    }

    // Process lambda init-captures: [captured = expr] binds 'captured' in lambda scope
    if (strcmp(kind, "lambda_expression") == 0) {
        uint32_t lnc = ts_node_named_child_count(node);
        for (uint32_t li = 0; li < lnc; li++) {
            TSNode child = ts_node_named_child(node, li);
            if (ts_node_is_null(child))
                continue;
            if (strcmp(ts_node_type(child), "lambda_capture_specifier") == 0) {
                uint32_t cnc = ts_node_named_child_count(child);
                for (uint32_t ci = 0; ci < cnc; ci++) {
                    TSNode cap = ts_node_named_child(child, ci);
                    if (ts_node_is_null(cap))
                        continue;
                    const char *ck = ts_node_type(cap);
                    if (strcmp(ck, "lambda_capture_initializer") == 0) {
                        // Init-capture: name = value
                        // Try field-based access first (name field = 4 chars)
                        TSNode name_node = ts_node_child_by_field_name(cap, "name", 4);
                        TSNode val_node = ts_node_child_by_field_name(cap, "value", 5);
                        // Fallback: positional — first named child is name, second is value
                        if (ts_node_is_null(name_node) && ts_node_named_child_count(cap) >= 2) {
                            name_node = ts_node_named_child(cap, 0);
                            val_node = ts_node_named_child(cap, 1);
                        }
                        if (!ts_node_is_null(name_node) && !ts_node_is_null(val_node)) {
                            char *cap_name = c_node_text(ctx, name_node);
                            const CBMType *cap_type = c_eval_expr_type(ctx, val_node);
                            /* `[t = t->Ref()]`: where the value has no type here, the
                             * outer t still tells it; a member of that name does not. */
                            if (cap_name &&
                                (!cbm_type_is_unknown(cap_type) ||
                                 !cbm_scope_lookup_binding(ctx->current_scope, cap_name))) {
                                cbm_scope_bind(ctx->current_scope, cap_name, cap_type);
                            }
                        }
                    }
                }
                break; // only one capture specifier per lambda
            }
        }
    }

    // Recurse into children via a cursor (O(n)); ts_node_child(node,i) is O(i)
    // in tree-sitter → O(n²) on a wide node.
    {
        TSTreeCursor cursor = ts_tree_cursor_new(node);
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            do {
                c_resolve_calls_in_node(ctx, ts_tree_cursor_current_node(&cursor));
            } while (ts_tree_cursor_goto_next_sibling(&cursor));
        }
        ts_tree_cursor_delete(&cursor);
    }

    if (push_scope) {
        ctx->current_scope = cbm_scope_pop(ctx->current_scope);
        ctx->fp_count = saved_fp_count;
    }
    if (control_flow_scope) {
        ctx->control_flow_depth--;
    }
}

// ============================================================================
// Process function: set enclosing QN, bind params, walk body
// ============================================================================

/* The source digest and RAW origin have already been checked by the entry
 * point, which reparses the source. The shared candidate then proves exact
 * name/body spans against an owner row in that fresh tree. Macro arguments are
 * not native function parameters: enter the proved body directly. */
static bool c_process_configured_test_body(CLSPContext *ctx, TSNode scope) {
    const char *kind = ts_node_type(scope);
    if (!ctx->test_definition_owners ||
        (ctx->test_definition_owners->test_owner_language != CBM_LANG_C &&
         (ctx->test_definition_owners->test_owner_language != CBM_LANG_CPP ||
          strcmp(kind, "compound_statement") != 0)))
        return false;
    if (strcmp(kind, "function_definition") != 0 && strcmp(kind, "compound_statement") != 0)
        return false;
    const char *qn = cbm_test_definition_owner_qn(ctx->test_definition_owners, scope);
    if (!qn)
        return false;
    TSNode name, body;
    if (!cbm_test_definition_candidate(scope, ctx->test_definition_owners->test_owner_language,
                                       &name, &body) ||
        ts_node_is_null(body)) {
        ctx->test_owner_error = true;
        return true;
    }
    ctx->test_owner_seen_count++;
    if (ctx->arena != &ctx->test_definition_owners->arena) {
        qn = cbm_arena_strdup(ctx->arena, qn);
        if (!qn) {
            ctx->test_owner_error = true;
            return true;
        }
    }
    const char *saved_func = ctx->enclosing_func_qn;
    CBMScope *saved_scope = ctx->current_scope;
    int saved_fp_count = ctx->fp_count;
    ctx->enclosing_func_qn = qn;
    ctx->current_scope = cbm_scope_push(ctx->arena, saved_scope);
    if (!ctx->current_scope) {
        ctx->test_owner_error = true;
    } else {
        /* The compound node itself may be the owner scope. Walk its children
         * once so entering it cannot recursively re-enter the same owner. */
        TSTreeCursor cursor = ts_tree_cursor_new(body);
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            do {
                c_resolve_calls_in_node(ctx, ts_tree_cursor_current_node(&cursor));
            } while (ts_tree_cursor_goto_next_sibling(&cursor));
        }
        ts_tree_cursor_delete(&cursor);
    }
    ctx->fp_count = saved_fp_count;
    ctx->current_scope = saved_scope;
    ctx->enclosing_func_qn = saved_func;
    return true;
}

// #946: a macro-wrapped definition (`Cls::__API_HOOK(Spawn)`, `FNAME(first)`) is
// named by the macro's argument, keeping any class qualifier: replace the last
// `::` segment of the walked name (or the whole unqualified name) with it, the
// same name cbm_resolve_c_declarator_name_node gives the def.
static char *c_macro_wrapped_func_name(CLSPContext *ctx, char *func_name, TSNode macro_arg) {
    char *arg = c_node_text(ctx, macro_arg);
    if (!func_name || !arg || !arg[0])
        return func_name;
    const char *last_sep = NULL;
    for (const char *p = strstr(func_name, "::"); p; p = strstr(p + 2, "::"))
        last_sep = p;
    if (!last_sep)
        return arg;
    return cbm_arena_sprintf(ctx->arena, "%.*s::%s", (int)(last_sep - func_name), func_name, arg);
}

/* The namespace of the definition at `node`: the walk's own, plus the segments
 * the raw tree lost there and the extraction gave back (#3335). The file's
 * definitions and calls carry those, and the pipeline joins callers by exact QN. */
static const char *c_restored_namespace(CLSPContext *ctx, TSNode node) {
    const char *cur = ctx->current_namespace ? ctx->current_namespace : ctx->module_qn;
    const CBMScopeMoveArray *moves = ctx->scope_moves;
    if (!moves || moves->count == 0 || !cur) {
        return ctx->current_namespace;
    }
    uint32_t line = ts_node_start_point(node).row + 1;
    int lo = 0;
    int hi = moves->count;
    while (lo < hi) { /* the first entry that ends at or after `line` */
        int mid = lo + (hi - lo) / 2;
        if (moves->items[mid].end_line < line) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if (lo == moves->count || moves->items[lo].start_line > line) {
        return ctx->current_namespace;
    }
    const CBMScopeMove *mv = &moves->items[lo];
    size_t cur_len = strlen(cur);
    if (strncmp(mv->from, cur, cur_len) != 0 || mv->from[cur_len] != '.') {
        return ctx->current_namespace; /* already corrected by an enclosing class */
    }
    const char *tail = mv->from + cur_len; /* what the namespace holds: ".Class.method" */
    size_t to_len = strlen(mv->to);
    size_t tail_len = strlen(tail);
    if (to_len <= tail_len || strcmp(mv->to + to_len - tail_len, tail) != 0) {
        return ctx->current_namespace;
    }
    const char *ns = cbm_arena_strndup(ctx->arena, mv->to, to_len - tail_len);
    return ns ? ns : ctx->current_namespace;
}

static void c_process_function_in_namespace(CLSPContext *ctx, TSNode func_node) {
    TSNode decl = ts_node_child_by_field_name(func_node, "declarator", 10);
    if (ts_node_is_null(decl))
        return;

    // Extract function name from declarator chain
    char *func_name = NULL;
    const char *saved_class_qn = ctx->enclosing_class_qn;
    const char *saved_func_qn = ctx->enclosing_func_qn;
    TSNode params_node = (TSNode){0};
    TSNode macro_arg = (TSNode){0};
    const char *owner_qn = NULL;
    const char *owner_member = NULL;

    // Navigate declarator to find name and parameters
    TSNode cur = decl;
    // Set after stepping through a recovered `RetT::name` (see
    // cbm_c_qualifier_is_recovered): that path names the function with a
    // type_identifier, and the "scope" is the return type, not a class.
    bool recovered = false;
    for (int depth = 0; depth < 10 && !ts_node_is_null(cur); depth++) {
        const char *dk = ts_node_type(cur);

        if (strcmp(dk, "function_declarator") == 0) {
            TSNode fdecl = ts_node_child_by_field_name(cur, "declarator", 10);
            params_node = ts_node_child_by_field_name(cur, "parameters", 10);
            // `API RetT name(...)`: the real name sits in an ERROR before the
            // parameters; the declarator identifier is the return type.
            TSNode real = cbm_c_recovered_func_name(cur);
            if (!ts_node_is_null(real)) {
                func_name = c_node_text(ctx, real);
                break;
            }
            /* #946: the nested declarator is a macro call. These parameters are
             * the real ones; step past the macro's own argument list to the
             * (possibly class-qualified) macro name, which still scopes it. */
            macro_arg = cbm_c_macro_wrapped_name_node(cur);
            if (!ts_node_is_null(macro_arg))
                fdecl = ts_node_child_by_field_name(fdecl, "declarator", 10);
            cur = fdecl;
            continue;
        }
        if (strcmp(dk, "pointer_declarator") == 0 || strcmp(dk, "reference_declarator") == 0 ||
            (recovered && strcmp(dk, "pointer_type_declarator") == 0)) {
            if (ts_node_named_child_count(cur) > 0)
                cur = ts_node_named_child(cur, ts_node_named_child_count(cur) - 1);
            else
                break;
            continue;
        }
        if (recovered && strcmp(dk, "type_identifier") == 0) {
            func_name = c_node_text(ctx, cur);
            break;
        }
        if ((strcmp(dk, "qualified_identifier") == 0 || strcmp(dk, "scoped_identifier") == 0) &&
            cbm_c_qualifier_is_recovered(cur)) {
            cur = ts_node_child_by_field_name(cur, "name", 4);
            recovered = true;
            continue;
        }
        if (strcmp(dk, "qualified_identifier") == 0 || strcmp(dk, "scoped_identifier") == 0) {
            func_name = c_node_text(ctx, cur);
            // Check if this is a method (has Class:: prefix)
            char *path = cbm_cpp_out_of_line_parent_class(ctx->arena, func_node, ctx->source);
            TSNode last = cur;
            for (TSNode inner = ts_node_child_by_field_name(last, "name", 4);
                 !ts_node_is_null(inner) &&
                 (strcmp(ts_node_type(inner), "qualified_identifier") == 0 ||
                  strcmp(ts_node_type(inner), "scoped_identifier") == 0);
                 inner = ts_node_child_by_field_name(last, "name", 4)) {
                last = inner;
            }
            char *member = c_node_text(ctx, ts_node_is_null(macro_arg)
                                                ? ts_node_child_by_field_name(last, "name", 4)
                                                : macro_arg);
            owner_member = member;
            if (!path && member) {
                func_name = member;
            }
            if (path && owner_member) {
                const char *base = ctx->current_namespace ? ctx->current_namespace : ctx->module_qn;
                owner_qn = base ? cbm_arena_sprintf(ctx->arena, "%s.%s", base, path) : path;
                // Try as a type for enclosing class
                if (cbm_registry_lookup_type(ctx->registry, owner_qn)) {
                    ctx->enclosing_class_qn = owner_qn;
                } else if (cbm_registry_lookup_type(ctx->registry, path)) {
                    ctx->enclosing_class_qn = path;
                    owner_qn = path;
                } else {
                    const CBMRegisteredType *owner = c_resolve_field_owner_type(ctx, owner_qn);
                    if (owner)
                        ctx->enclosing_class_qn = owner->qualified_name;
                }
            }
            break;
        }
        if (strcmp(dk, "identifier") == 0) {
            func_name = c_node_text(ctx, cur);
            break;
        }
        if (strcmp(dk, "field_identifier") == 0) {
            func_name = c_node_text(ctx, cur);
            break;
        }
        // Destructor
        if (strcmp(dk, "destructor_name") == 0) {
            func_name = c_node_text(ctx, cur);
            break;
        }
        break;
    }
    if (!ts_node_is_null(macro_arg))
        func_name = c_macro_wrapped_func_name(ctx, func_name, macro_arg);

    // A keyword "name" is an error-recovery artifact (see cbm_c_reserved_func_name):
    // the def extractor mints no node for it, so no caller QN may name it either.
    if (!func_name || !func_name[0] || cbm_c_reserved_func_name(func_name))
        return;

    const char *func_qn = cbm_test_definition_owner_qn(ctx->test_definition_owners, func_node);
    if (func_qn) {
        ctx->test_owner_seen_count++;
        if (ctx->arena != &ctx->test_definition_owners->arena) {
            func_qn = cbm_arena_strdup(ctx->arena, func_qn);
            if (!func_qn) {
                ctx->test_owner_error = true;
                ctx->enclosing_class_qn = saved_class_qn;
                return;
            }
        }
    }
    if (!func_qn && ctx->pp_test_spans) {
        /* The preprocessed view: a raw GoogleTest definition's body is that
         * test, whatever its expanded head reads (cbm_test_span_owner_qn). */
        func_qn = cbm_test_span_owner_qn(ctx->pp_test_spans, func_node);
    }
    if (!func_qn) {
        /* GoogleTest `TEST(Suite, Case)`: the definition is TEST_Suite_Case
         * (#1266), named by the same helper as the def walk and the call
         * scope; the pipeline joins this caller with theirs by exact QN. */
        const char *test_name = cbm_cpp_test_macro_name(ctx->arena, ctx->test_macro_names,
                                                        func_name, func_node, ctx->source);
        // Build enclosing function QN
        func_qn = c_build_qn(ctx, test_name ? test_name : func_name);
        // For a method defined INLINE inside its class body, func_name is a bare
        // identifier ("compute") and enclosing_class_qn was inherited from
        // c_process_class (saved_class_qn == enclosing_class_qn). The textual
        // extractor and the registry qualify the method as module.Class.method, so
        // building func_qn as module.method here (no class) made the LSP-resolved
        // call's caller_qn disagree with the textual call's enclosing_func_qn and
        // cbm_pipeline_find_lsp_resolution never joined them — every in-method call
        // (e.g. lsp_implicit_this) silently lost its type-aware strategy. Prepend
        // the enclosing class, mirroring the Go receiver-QN fix. Out-of-line
        // definitions (Widget::compute) already carry the class in func_name (a
        // qualified_identifier), so c_build_qn produces module.Class.method and the
        // enclosing_class_qn was set HERE (saved_class_qn != enclosing_class_qn);
        // skip those, and skip names that already contain the class scope.
        if (ctx->enclosing_class_qn && saved_class_qn == ctx->enclosing_class_qn &&
            !strchr(func_qn, '.')) {
            func_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->enclosing_class_qn, func_qn);
        } else if (ctx->enclosing_class_qn && saved_class_qn != ctx->enclosing_class_qn &&
                   strchr(func_qn, '.')) {
            /* Out-of-line method `Class::method`: c_build_qn yields the bare
             * "Class.method" (no module) — the class scope was resolved HERE to the
             * full module-qualified class QN (saved_class_qn != enclosing_class_qn).
             * Rebuild as <class QN>.<method short name> so the caller_qn matches the
             * def walk and call-scope QN, which qualify out-of-line methods the same
             * way. Without this the caller_qn stays "Class.method", the exact-equality
             * lsp_resolve join misses, and the LSP rescue is discarded (gap #5a). */
            const char *dot = strrchr(func_qn, '.');
            func_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->enclosing_class_qn, dot + 1);
        } else if (!strchr(func_qn, '.')) {
            /* A free function in a namespace is qualified by the namespace scope
             * (current_namespace is module_qn.ns), matching the def QN the extractor
             * now produces; outside any namespace this falls back to the file module
             * so non-namespaced free functions are unchanged. */
            const char *scope = ctx->current_namespace ? ctx->current_namespace : ctx->module_qn;
            if (scope) {
                func_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", scope, func_qn);
            }
        }
        if (owner_qn && owner_member) {
            func_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", owner_qn, owner_member);
        }
    }
    ctx->enclosing_func_qn = func_qn;

    // If inside a template, attach type_param_names to the registered function
    // so pending template calls can be resolved at call sites. NEVER do this
    // against the shared Tier-2 cross registry: resolve workers walk files
    // concurrently, so the write races other readers AND stores a pointer to
    // THIS worker's per-file arena into shared state — once that arena is
    // recycled the registry holds dangling memory (intermittent SIGSEGV
    // indexing bitcoin). Cross-phase template deduction then relies on the
    // positional fallback, which is graceful degradation.
    if (ctx->in_template && ctx->template_param_count > 0 && !ctx->registry_shared) {
        // Set type_param_names on the registered function -- on the head's
        // own copy of it (copy-on-write), never on a shared base entry.
        CBMRegisteredFunc *rf = cbm_registry_func_for_update(ctx->registry_head, func_qn);
        if (rf && !rf->type_param_names) {
            const char **tpn = (const char **)cbm_arena_alloc(
                ctx->arena, (ctx->template_param_count + 1) * sizeof(const char *));
            for (int ti = 0; ti < ctx->template_param_count; ti++)
                tpn[ti] = ctx->template_param_names[ti];
            tpn[ctx->template_param_count] = NULL;
            rf->type_param_names = tpn;
        }
    }

    // Push function scope
    CBMScope *saved_scope = ctx->current_scope;
    const CBMScope *saved_outer = ctx->outer_scope;
    ctx->outer_scope = saved_scope;
    ctx->current_scope = cbm_scope_push(ctx->arena, ctx->current_scope);

    // Bind 'this' if in a method
    if (ctx->enclosing_class_qn) {
        cbm_scope_bind(
            ctx->current_scope, "this",
            cbm_type_pointer(ctx->arena, cbm_type_named(ctx->arena, ctx->enclosing_class_qn)));
    }

    // Bind parameters and count defaults for min_params
    int total_params = 0, defaulted_params = 0;
    if (!ts_node_is_null(params_node)) {
        uint32_t pnc = ts_node_named_child_count(params_node);
        for (uint32_t i = 0; i < pnc; i++) {
            TSNode param = ts_node_named_child(params_node, i);
            if (!ts_node_is_null(param)) {
                const char *pk = ts_node_type(param);
                if (strcmp(pk, "parameter_declaration") == 0 ||
                    strcmp(pk, "optional_parameter_declaration") == 0) {
                    total_params++;
                    TSNode dv = ts_node_child_by_field_name(param, "default_value", 13);
                    if (!ts_node_is_null(dv))
                        defaulted_params++;
                }
                c_process_statement(ctx, param);
            }
        }
    }
    // Set min_params on the registered function (for default-arg overload matching)
    if (total_params > 0 && defaulted_params > 0) {
        CBMRegisteredFunc *rf = cbm_registry_func_for_update(ctx->registry_head, func_qn);
        if (rf && rf->min_params < 0) {
            rf->min_params = total_params - defaulted_params;
        }
    }

    // Walk function body
    TSNode body = ts_node_child_by_field_name(func_node, "body", 4);
    if (!ts_node_is_null(body)) {
        c_resolve_calls_in_node(ctx, body);
    }

    // Restore
    ctx->current_scope = saved_scope;
    ctx->outer_scope = saved_outer;
    ctx->enclosing_class_qn = saved_class_qn;
    ctx->enclosing_func_qn = saved_func_qn;
}

static void c_process_function(CLSPContext *ctx, TSNode func_node) {
    if (ctx->eval_failure)
        return;
    if (c_process_configured_test_body(ctx, func_node))
        return;
    const char *saved_ns = ctx->current_namespace;
    ctx->current_namespace = c_restored_namespace(ctx, func_node);
    c_process_function_in_namespace(ctx, func_node);
    ctx->current_namespace = saved_ns;
}

// ============================================================================
// Process namespace
// ============================================================================

// Node kinds that only group top-level items: the branches of `#if` / `#ifdef`
// (an include guard is one) and the body of `extern "C" { ... }`.
static bool c_is_body_container(const char *kind) {
    return strcmp(kind, "preproc_if") == 0 || strcmp(kind, "preproc_ifdef") == 0 ||
           strcmp(kind, "preproc_else") == 0 || strcmp(kind, "preproc_elif") == 0 ||
           strcmp(kind, "preproc_elifdef") == 0 || strcmp(kind, "linkage_specification") == 0 ||
           strcmp(kind, "declaration_list") == 0;
}

// Process a top-level or nested declaration within a namespace/class body,
// handling template_declaration wrapping.
static void c_process_body_child(CLSPContext *ctx, TSNode child) {
    if (ctx->eval_failure)
        return;
    if (ts_node_is_null(child))
        return;
    const char *ck = ts_node_type(child);

    if (c_process_configured_test_body(ctx, child))
        return;
    if (strcmp(ck, "function_definition") == 0) {
        c_process_function(ctx, child);
    } else if (strcmp(ck, "namespace_definition") == 0) {
        c_process_namespace(ctx, child);
    } else if (strcmp(ck, "class_specifier") == 0 || strcmp(ck, "struct_specifier") == 0) {
        c_process_class(ctx, child);
    } else if (strcmp(ck, "declaration") == 0) {
        // declaration may contain class/struct specifier: class Foo { ... };
        // Extract and process the class before resolving calls.
        bool has_class = false;
        uint32_t dnc = ts_node_named_child_count(child);
        for (uint32_t di = 0; di < dnc; di++) {
            TSNode dch = ts_node_named_child(child, di);
            const char *dk = ts_node_type(dch);
            if (strcmp(dk, "class_specifier") == 0 || strcmp(dk, "struct_specifier") == 0) {
                c_process_class(ctx, dch);
                has_class = true;
            }
            // Register bare function declarations: ReturnType func_name(params);
            // Unwrap reference_declarator/pointer_declarator to find function_declarator
            {
                TSNode func_decl_node = dch;
                bool is_ref_ret = false;
                bool is_ptr_ret = false;
                if (strcmp(dk, "reference_declarator") == 0 && ts_node_named_child_count(dch) > 0) {
                    TSNode inner = ts_node_named_child(dch, 0);
                    if (strcmp(ts_node_type(inner), "function_declarator") == 0) {
                        func_decl_node = inner;
                        is_ref_ret = true;
                    }
                } else if (strcmp(dk, "pointer_declarator") == 0 &&
                           ts_node_named_child_count(dch) > 0) {
                    TSNode inner = ts_node_named_child(dch, ts_node_named_child_count(dch) - 1);
                    if (strcmp(ts_node_type(inner), "function_declarator") == 0) {
                        func_decl_node = inner;
                        is_ptr_ret = true;
                    }
                }
                if (strcmp(ts_node_type(func_decl_node), "function_declarator") == 0) {
                    TSNode fn_name = ts_node_child_by_field_name(func_decl_node, "declarator", 10);
                    if (!ts_node_is_null(fn_name)) {
                        char *fname = c_node_text(ctx, fn_name);
                        if (fname && fname[0]) {
                            // Parse return type from declaration's type specifier
                            const CBMType *ret_type = NULL;
                            for (uint32_t ri = 0; ri < dnc; ri++) {
                                TSNode rch = ts_node_named_child(child, ri);
                                const char *rk = ts_node_type(rch);
                                if (strcmp(rk, "function_declarator") != 0 &&
                                    strcmp(rk, "identifier") != 0 &&
                                    strcmp(rk, "pointer_declarator") != 0 &&
                                    strcmp(rk, "reference_declarator") != 0) {
                                    ret_type = c_parse_type_node(ctx, rch);
                                    if (!cbm_type_is_unknown(ret_type))
                                        break;
                                }
                            }
                            if (ret_type && !cbm_type_is_unknown(ret_type)) {
                                if (is_ref_ret)
                                    ret_type = cbm_type_reference(ctx->arena, ret_type);
                                if (is_ptr_ret)
                                    ret_type = cbm_type_pointer(ctx->arena, ret_type);
                                const char *func_qn = c_build_qn(ctx, fname);
                                if (ctx->module_qn && !strchr(func_qn, '.'))
                                    func_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn,
                                                                func_qn);
                                // Use namespace if available
                                if (ctx->current_namespace &&
                                    !strstr(func_qn, ctx->current_namespace))
                                    func_qn = cbm_arena_sprintf(ctx->arena, "%s.%s",
                                                                ctx->current_namespace, fname);
                                // Only register if not already registered. On the
                                // shared Tier-2 registry, skip entirely: it is
                                // finalized + read-only, the def is already present
                                // from the project-wide build, and the lookup + add
                                // would otherwise hit/grow the post-finalize tail ->
                                // O(files*defs) on large C codebases (the Linux-kernel
                                // full-index hang) plus a cross-worker heap race.
                                if (!ctx->registry_shared &&
                                    !cbm_registry_lookup_func(ctx->registry, func_qn)) {
                                    const CBMType **rets = (const CBMType **)cbm_arena_alloc(
                                        ctx->arena, 2 * sizeof(const CBMType *));
                                    rets[0] = ret_type;
                                    rets[1] = NULL;
                                    CBMRegisteredFunc rf = {0};
                                    rf.qualified_name = func_qn;
                                    rf.short_name = fname;
                                    rf.signature = cbm_type_func(ctx->arena, NULL, NULL, rets);
                                    // Copy template params if in template context
                                    if (ctx->in_template && ctx->template_param_count > 0) {
                                        const char **tpn = (const char **)cbm_arena_alloc(
                                            ctx->arena,
                                            (ctx->template_param_count + 1) * sizeof(char *));
                                        for (int tp = 0; tp < ctx->template_param_count; tp++)
                                            tpn[tp] = ctx->template_param_names[tp];
                                        tpn[ctx->template_param_count] = NULL;
                                        rf.type_param_names = tpn;
                                    }
                                    cbm_registry_add_func(ctx->registry_head, rf);
                                }
                            }
                        }
                    }
                }
            }
        }
        if (!has_class) {
            c_resolve_calls_in_node(ctx, child);
        } else {
            /* The specifier was handled as a class above; what the declaration
             * DECLARES is still code. `static struct Ops table = { .open = f };`
             * names a struct and never opened its initializer. */
            for (uint32_t di = 0; di < dnc; di++) {
                TSNode dch = ts_node_named_child(child, di);
                if (strcmp(ts_node_type(dch), "init_declarator") == 0)
                    c_resolve_calls_in_node(ctx, dch);
            }
        }
    } else if (strcmp(ck, "concept_definition") == 0) {
        // C++20 concept: concept Sortable = requires(T a) { a.sort(); };
        // No CALLS edges from concept definitions — they are constraints, not runtime calls.
        // Skip processing to avoid false positive CALLS from requires-expressions.
        return;
    } else if (strcmp(ck, "template_declaration") == 0) {
        // Save template state, parse params for defaults, set flag
        bool saved_template = ctx->in_template;
        const char **saved_tpn = ctx->template_param_names;
        const CBMType **saved_tpd = ctx->template_param_defaults;
        int saved_tpc = ctx->template_param_count;

        ctx->in_template = true;
        c_parse_template_params(ctx, child);

        uint32_t tnc = ts_node_named_child_count(child);
        for (uint32_t ti = 0; ti < tnc; ti++) {
            TSNode inner = ts_node_named_child(child, ti);
            c_process_body_child(ctx, inner);
        }

        ctx->in_template = saved_template;
        ctx->template_param_names = saved_tpn;
        ctx->template_param_defaults = saved_tpd;
        ctx->template_param_count = saved_tpc;
    } else if (c_is_body_container(ck)) {
        /* A preprocessor branch or an `extern "C"` block holds top-level
         * items, not statements: its functions are functions. Walked as an
         * expression they kept the FILE as their enclosing scope, so every
         * typed row of a function behind an include guard or an `#ifdef` was
         * attributed to the module and matched no call or member site.
         * Cursor walk (O(n)): an include guard holds the whole header. */
        TSTreeCursor cursor = ts_tree_cursor_new(child);
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            do {
                TSNode inner = ts_tree_cursor_current_node(&cursor);
                if (ts_node_is_named(inner))
                    c_process_body_child(ctx, inner);
            } while (ts_tree_cursor_goto_next_sibling(&cursor));
        }
        ts_tree_cursor_delete(&cursor);
    } else {
        c_resolve_calls_in_node(ctx, child);
    }
}

static void c_process_namespace(CLSPContext *ctx, TSNode ns_node) {
    const char *saved_ns = ctx->current_namespace;

    TSNode name_node = ts_node_child_by_field_name(ns_node, "name", 4);
    if (!ts_node_is_null(name_node)) {
        char *ns_name = cbm_cpp_namespace_segments(ctx->arena, c_node_text(ctx, name_node));
        if (ns_name) {
            if (saved_ns) {
                ctx->current_namespace = cbm_arena_sprintf(ctx->arena, "%s.%s", saved_ns, ns_name);
            } else if (ctx->module_qn) {
                ctx->current_namespace =
                    cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, ns_name);
            } else {
                ctx->current_namespace = ns_name;
            }
        }
    }

    TSNode body = ts_node_child_by_field_name(ns_node, "body", 4);
    if (!ts_node_is_null(body)) {
        // Cursor walk (O(n)); namespace bodies can be very wide.
        TSTreeCursor cursor = ts_tree_cursor_new(body);
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            do {
                c_process_body_child(ctx, ts_tree_cursor_current_node(&cursor));
            } while (ts_tree_cursor_goto_next_sibling(&cursor));
        }
        ts_tree_cursor_delete(&cursor);
    }

    ctx->current_namespace = saved_ns;
}

// ============================================================================
// Process class/struct: process method bodies
// ============================================================================

static void c_process_class(CLSPContext *ctx, TSNode class_node) {
    const char *saved_ns = ctx->current_namespace;
    ctx->current_namespace = c_restored_namespace(ctx, class_node);
    const char *saved_class = ctx->enclosing_class_qn;
    const char **saved_tpn = ctx->template_param_names;
    const CBMType **saved_tpd = ctx->template_param_defaults;
    int saved_tpc = ctx->template_param_count;

    char *class_name = NULL;
    TSNode name_node = ts_node_child_by_field_name(class_node, "name", 4);
    if (!ts_node_is_null(name_node)) {
        class_name = c_node_text(ctx, name_node);
        if (class_name && ts_node_is_null(ts_node_child_by_field_name(class_node, "body", 4))) {
            (void)c_u64_set_insert(&ctx->include_set, &ctx->include_set_cap,
                                   &ctx->include_set_count,
                                   c_neg_memo_hash(class_name, C_NAMED_CLASS));
        }
        if (class_name) {
            const char *class_qn;
            if (ctx->current_namespace) {
                class_qn =
                    cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->current_namespace, class_name);
            } else if (ctx->module_qn) {
                class_qn = cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->module_qn, class_name);
            } else {
                class_qn = class_name;
            }
            ctx->enclosing_class_qn = class_qn;

            // Store template param names on the registered type (for substitution)
            if (ctx->in_template && ctx->template_param_names && ctx->template_param_count > 0) {
                CBMRegisteredType *rt = cbm_registry_type_for_update(ctx->registry_head, class_qn);
                if (rt && !rt->type_param_names) {
                    const char **tpn = (const char **)cbm_arena_alloc(
                        ctx->arena, (ctx->template_param_count + 1) * sizeof(const char *));
                    for (int pi = 0; pi < ctx->template_param_count; pi++)
                        tpn[pi] = ctx->template_param_names[pi];
                    tpn[ctx->template_param_count] = NULL;
                    rt->type_param_names = tpn;
                }
            }
        }
    }

    // CRTP detection: class Derived : Base<Derived>
    // When a base class template argument matches the class name,
    // bind that template parameter to the derived class type.
    if (class_name && ctx->enclosing_class_qn) {
        // Walk base_class_clause children looking for template base classes
        uint32_t cnc = ts_node_named_child_count(class_node);
        for (uint32_t ci = 0; ci < cnc; ci++) {
            TSNode child = ts_node_named_child(class_node, ci);
            if (ts_node_is_null(child))
                continue;
            const char *ck = ts_node_type(child);
            if (strcmp(ck, "base_class_clause") != 0)
                continue;
            // Iterate base specifiers
            uint32_t bnc = ts_node_named_child_count(child);
            for (uint32_t bi = 0; bi < bnc; bi++) {
                TSNode base_spec = ts_node_named_child(child, bi);
                if (ts_node_is_null(base_spec))
                    continue;
                // Look for template_type as base: Base<Derived>
                TSNode type_node = base_spec;
                if (strcmp(ts_node_type(base_spec), "access_specifier") == 0)
                    continue;
                // The base type might be directly a template_type or wrapped
                if (strcmp(ts_node_type(type_node), "template_type") != 0) {
                    // Try walking children for template_type
                    uint32_t snc = ts_node_named_child_count(type_node);
                    bool found = false;
                    for (uint32_t si = 0; si < snc; si++) {
                        TSNode sc = ts_node_named_child(type_node, si);
                        if (strcmp(ts_node_type(sc), "template_type") == 0) {
                            type_node = sc;
                            found = true;
                            break;
                        }
                    }
                    if (!found)
                        continue;
                }
                // type_node is template_type: check arguments for CRTP
                TSNode targs = ts_node_child_by_field_name(type_node, "arguments", 9);
                if (ts_node_is_null(targs))
                    continue;
                // Check each template argument for CRTP pattern
                uint32_t tanc = ts_node_named_child_count(targs);
                for (uint32_t ti = 0; ti < tanc; ti++) {
                    TSNode ta = ts_node_named_child(targs, ti);
                    if (ts_node_is_null(ta))
                        continue;
                    TSNode ta_inner = ta;
                    // type_descriptor wraps the actual type
                    if (strcmp(ts_node_type(ta), "type_descriptor") == 0 &&
                        ts_node_named_child_count(ta) > 0) {
                        ta_inner = ts_node_named_child(ta, 0);
                    }
                    char *arg_text = c_node_text(ctx, ta_inner);
                    if (arg_text && strcmp(arg_text, class_name) == 0) {
                        // CRTP detected! Map template param at position ti to derived class
                        // For now, bind using positional names (T0, T1, ...)
                        // Also check existing template params
                        if (ctx->template_param_names) {
                            for (int pi = 0; pi < ctx->template_param_count; pi++) {
                                if (ctx->template_param_names[pi] && ctx->template_param_defaults &&
                                    !ctx->template_param_defaults[pi]) {
                                    // Bind unbound template param to derived class
                                    // Only bind the first unbound one at position ti
                                    if (pi == (int)ti) {
                                        ctx->template_param_defaults[pi] =
                                            cbm_type_named(ctx->arena, ctx->enclosing_class_qn);
                                        break;
                                    }
                                }
                            }
                        }
                        break; // found CRTP for this base
                    }
                }
            }
            break; // only one base_class_clause
        }
    }

    TSNode body = ts_node_child_by_field_name(class_node, "body", 4);
    if (!ts_node_is_null(body)) {
        // Pre-pass: register method declarations (no body) as methods in registry.
        // This allows template return type substitution for methods like T& value();
        if (ctx->enclosing_class_qn) {
            uint32_t bkn = 0;
            TSNode *bkids = cbm_lsp_collect_children(ctx->arena, body, &bkn);
            for (uint32_t i = 0; i < bkn; i++) {
                TSNode child = bkids[i];
                if (!ts_node_is_named(child))
                    continue;
                const char *ck = ts_node_type(child);
                // field_declaration, declaration, or function_definition = method
                if (strcmp(ck, "field_declaration") != 0 && strcmp(ck, "declaration") != 0 &&
                    strcmp(ck, "function_definition") != 0)
                    continue;
                // Parse return type from type specifier
                const CBMType *ret_type = c_parse_declaration_type(ctx, child);
                // Walk declarator chain to find function_declarator + method name
                uint32_t dnc = ts_node_named_child_count(child);
                for (uint32_t di = 0; di < dnc; di++) {
                    TSNode decl = ts_node_named_child(child, di);
                    // Navigate through reference_declarator, pointer_declarator to
                    // function_declarator
                    TSNode cur = decl;
                    const CBMType *actual_ret = ret_type;
                    for (int depth = 0; depth < 5 && !ts_node_is_null(cur); depth++) {
                        const char *dk = ts_node_type(cur);
                        if (strcmp(dk, "function_declarator") == 0) {
                            // Found method declaration — extract name
                            TSNode name_node = ts_node_child_by_field_name(cur, "declarator", 10);
                            if (ts_node_is_null(name_node))
                                break;
                            char *method_name = NULL;
                            const char *nk = ts_node_type(name_node);
                            if (strcmp(nk, "field_identifier") == 0 ||
                                strcmp(nk, "identifier") == 0) {
                                method_name = c_node_text(ctx, name_node);
                            } else if (strcmp(nk, "destructor_name") == 0 ||
                                       strcmp(nk, "operator_name") == 0) {
                                method_name = c_node_text(ctx, name_node);
                            }
                            if (!method_name || !method_name[0])
                                break;
                            const char *method_qn = cbm_arena_sprintf(
                                ctx->arena, "%s.%s", ctx->enclosing_class_qn, method_name);
                            // Check if already registered — if so, upgrade return type
                            // if pre-pass has a more specific type (e.g., TEMPLATE vs NAMED)
                            // Check both full QN and short QN (extract_defs may use shorter)
                            const CBMRegisteredFunc *existing = cbm_registry_lookup_method(
                                ctx->registry, ctx->enclosing_class_qn, method_name);
                            if (!existing && ctx->module_qn) {
                                // Try without module prefix: "test.main.std.X" -> "std.X"
                                const char *class_qn = ctx->enclosing_class_qn;
                                size_t mod_len = strlen(ctx->module_qn);
                                if (strncmp(class_qn, ctx->module_qn, mod_len) == 0 &&
                                    class_qn[mod_len] == '.') {
                                    existing = cbm_registry_lookup_method(
                                        ctx->registry, class_qn + mod_len + 1, method_name);
                                }
                            }
                            if (existing) {
                                // Upgrade: if existing return type is NAMED but we have
                                // TEMPLATE/TYPE_PARAM/POINTER(TYPE_PARAM), update in-place
                                bool should_upgrade = false;
                                if (existing->signature &&
                                    existing->signature->kind == CBM_TYPE_FUNC &&
                                    existing->signature->data.func.return_types &&
                                    existing->signature->data.func.return_types[0]) {
                                    int ek = existing->signature->data.func.return_types[0]->kind;
                                    int nk2 = actual_ret ? actual_ret->kind : CBM_TYPE_UNKNOWN;
                                    // Upgrade if existing is NAMED and new is more specific
                                    if (ek == CBM_TYPE_NAMED &&
                                        (nk2 == CBM_TYPE_TEMPLATE || nk2 == CBM_TYPE_TYPE_PARAM ||
                                         nk2 == CBM_TYPE_POINTER || nk2 == CBM_TYPE_REFERENCE))
                                        should_upgrade = true;
                                }
                                if (should_upgrade) {
                                    /* Refine the return type on the HEAD copy only
                                     * (copy-on-write). `existing` may live in the
                                     * sealed shared base; writing a scratch-arena
                                     * signature into it was read by other workers
                                     * after this file's arena died (ASan heap-use-
                                     * after-free in c_adl_resolve on dotnet/runtime,
                                     * 2026-09-14). NULL = the head is sealed too:
                                     * skip the refinement. */
                                    CBMRegisteredFunc *mut = cbm_registry_func_for_update(
                                        ctx->registry_head, existing->qualified_name);
                                    if (mut) {
                                        const CBMType **new_rets =
                                            (const CBMType **)cbm_arena_alloc(
                                                ctx->arena, 2 * sizeof(const CBMType *));
                                        new_rets[0] = actual_ret;
                                        new_rets[1] = NULL;
                                        mut->signature = cbm_type_func_replace_returns(
                                            ctx->arena, mut->signature, new_rets);
                                    }
                                }
                                break;
                            }
                            // Build return type with ref/ptr wrapping
                            const CBMType **rets = (const CBMType **)cbm_arena_alloc(
                                ctx->arena, 2 * sizeof(const CBMType *));
                            rets[0] = actual_ret;
                            rets[1] = NULL;
                            CBMRegisteredFunc rf;
                            memset(&rf, 0, sizeof(rf));
                            rf.qualified_name = method_qn;
                            rf.short_name = method_name;
                            rf.receiver_type = ctx->enclosing_class_qn;
                            rf.signature = cbm_type_func(ctx->arena, NULL, NULL, rets);
                            rf.min_params = -1;
                            cbm_registry_add_func(ctx->registry_head, rf);
                            break;
                        } else if (strcmp(dk, "reference_declarator") == 0) {
                            actual_ret = cbm_type_reference(ctx->arena, actual_ret);
                            cur = ts_node_named_child_count(cur) > 0 ? ts_node_named_child(cur, 0)
                                                                     : (TSNode){0};
                        } else if (strcmp(dk, "pointer_declarator") == 0) {
                            actual_ret = cbm_type_pointer(ctx->arena, actual_ret);
                            cur = ts_node_named_child_count(cur) > 0 ? ts_node_named_child(cur, 0)
                                                                     : (TSNode){0};
                        } else {
                            break;
                        }
                    }
                }
            }
        }

        uint32_t bkn = 0;
        TSNode *bkids = cbm_lsp_collect_children(ctx->arena, body, &bkn);
        for (uint32_t i = 0; i < bkn; i++) {
            TSNode child = bkids[i];
            if (!ts_node_is_named(child))
                continue;
            c_process_body_child(ctx, child);
        }
    }

    ctx->current_namespace = saved_ns;
    ctx->enclosing_class_qn = saved_class;
    ctx->template_param_names = saved_tpn;
    ctx->template_param_defaults = saved_tpd;
    ctx->template_param_count = saved_tpc;
}

// Need forward declaration since c_process_namespace and c_process_class reference each other
// Already defined above via forward declaration pattern — both reference c_resolve_calls_in_node

// ============================================================================
// Process file: top-level walk
// ============================================================================

/* Pass 1 for one file-scope item: bind using declarations, typedefs and global
 * variables before any function body is walked. Preprocessor branches and
 * `extern "C"` blocks are descended: everything in a header sits inside its
 * include guard, and a global behind an `#ifdef` is a global. */
static void c_bind_file_scope_item(CLSPContext *ctx, TSNode item, int depth) {
    const char *ck = ts_node_type(item);
    if (strcmp(ck, "using_declaration") == 0 || strcmp(ck, "alias_declaration") == 0 ||
        strcmp(ck, "type_definition") == 0 || strcmp(ck, "namespace_alias_definition") == 0 ||
        strcmp(ck, "declaration") == 0) {
        c_process_statement(ctx, item);
    } else if (strcmp(ck, "template_declaration") == 0) {
        // template<class T> using Vec = std::vector<T>;
        // Unwrap template_declaration to process inner alias/typedef
        uint32_t tnc = ts_node_named_child_count(item);
        for (uint32_t ti = 0; ti < tnc; ti++) {
            TSNode inner = ts_node_named_child(item, ti);
            const char *ik = ts_node_type(inner);
            if (strcmp(ik, "alias_declaration") == 0 || strcmp(ik, "type_definition") == 0) {
                c_process_statement(ctx, inner);
            }
        }
    } else if (c_is_body_container(ck) && depth < C_LSP_MAX_WALK_DEPTH) {
        // Cursor walk (O(n)): an include guard holds the whole header.
        TSTreeCursor cursor = ts_tree_cursor_new(item);
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            do {
                TSNode inner = ts_tree_cursor_current_node(&cursor);
                if (ts_node_is_named(inner))
                    c_bind_file_scope_item(ctx, inner, depth + 1);
            } while (ts_tree_cursor_goto_next_sibling(&cursor));
        }
        ts_tree_cursor_delete(&cursor);
    }
}

void c_lsp_process_file(CLSPContext *ctx, TSNode root) {
    if (ts_node_is_null(root))
        return;

    int resolved_before = ctx->resolved_calls ? ctx->resolved_calls->count : 0;

    // Collect top-level children once (O(n)); both passes reuse the array.
    // Indexing ts_node_child(root,i) per iteration is O(i) → O(n²) on a wide root.
    uint32_t kn = 0;
    TSNode *kids = cbm_lsp_collect_children(ctx->arena, root, &kn);
    TSNode child; // Hoisted: prevents ASan stack-use-after-scope between passes

    // Pass 1: process using declarations and global variables
    for (uint32_t i = 0; i < kn && !ctx->eval_failure; i++) {
        child = kids[i];
        c_bind_file_scope_item(ctx, child, 0);
    }

    // Pass 2: process functions, namespaces, classes, templates
    for (uint32_t i = 0; i < kn && !ctx->eval_failure; i++) {
        child = kids[i];
        c_process_body_child(ctx, child);
    }

    // Release the per-file negative-lookup memo (malloc-owned; only allocated in
    // shared-registry mode). No-op when it was never populated.
    c_neg_memo_free(ctx);
    if (ctx->eval_failure && ctx->resolved_calls)
        ctx->resolved_calls->count = resolved_before;
}

// ============================================================================
// Parse C/C++ return type text into CBMType (for cross-file defs)
// ============================================================================

static const CBMType *c_parse_return_type_text(CBMArena *a, const char *text,
                                               const char *module_qn) {
    if (!text || !text[0])
        return cbm_type_unknown();

    // Skip const/volatile qualifiers and the elaborated-type keyword: a member
    // declared `struct Ops *ops;` has the type text `struct Ops`, and the
    // struct is registered as `Ops`.
    static const char *const skipped[] = {"const ", "volatile ", "struct ", "union ", "enum "};
    for (bool again = true; again;) {
        again = false;
        for (size_t k = 0; k < sizeof(skipped) / sizeof(skipped[0]); k++) {
            size_t klen = strlen(skipped[k]);
            if (strncmp(text, skipped[k], klen) == 0) {
                text += klen;
                again = true;
            }
        }
    }

    // Pointer to function, the way the extractor spells the type of an inline
    // pointer-to-function member: `ret (*)(params)`, `ret (*[4])(params)`. A
    // call through it yields `ret`.
    size_t len = strlen(text);
    const char *fp_open = strstr(text, "(*");
    if (fp_open && fp_open > text && len > 0 && text[len - 1] == ')' &&
        strncmp(text, "decltype(", 9) != 0) {
        char *ret_text = cbm_arena_strndup(a, text, (size_t)(fp_open - text));
        size_t rlen = ret_text ? strlen(ret_text) : 0;
        while (rlen > 0 && ret_text[rlen - 1] == ' ')
            ret_text[--rlen] = '\0';
        const CBMType *rets[2] = {
            rlen > 0 ? c_parse_return_type_text(a, ret_text, module_qn) : cbm_type_unknown(), NULL};
        return cbm_type_func(a, NULL, NULL, rets);
    }

    // A qualifier on the outermost pointer level (`char *const`) says nothing
    // about the type's shape.
    static const char *const trailing[] = {"const", "volatile", "restrict", "__restrict"};
    for (size_t k = 0; k < sizeof(trailing) / sizeof(trailing[0]); k++) {
        size_t klen = strlen(trailing[k]);
        if (len > klen && strcmp(text + len - klen, trailing[k]) == 0 &&
            (text[len - klen - 1] == '*' || text[len - klen - 1] == ' ')) {
            char *inner = cbm_arena_strndup(a, text, len - klen);
            size_t ilen = inner ? strlen(inner) : 0;
            while (ilen > 0 && inner[ilen - 1] == ' ')
                inner[--ilen] = '\0';
            return c_parse_return_type_text(a, inner, module_qn);
        }
    }

    // Array member (`int [8]`, `char *[4]`): indexing it yields the element.
    if (len > 0 && text[len - 1] == ']') {
        const char *open = strrchr(text, '[');
        if (open && open > text) {
            char *inner = cbm_arena_strndup(a, text, (size_t)(open - text));
            size_t ilen = inner ? strlen(inner) : 0;
            while (ilen > 0 && inner[ilen - 1] == ' ')
                inner[--ilen] = '\0';
            return cbm_type_slice(a, c_parse_return_type_text(a, inner, module_qn));
        }
    }

    // Pointer
    if (len > 0 && text[len - 1] == '*') {
        char *inner = cbm_arena_strndup(a, text, len - 1);
        // Trim trailing space
        size_t ilen = strlen(inner);
        while (ilen > 0 && inner[ilen - 1] == ' ')
            inner[--ilen] = '\0';
        return cbm_type_pointer(a, c_parse_return_type_text(a, inner, module_qn));
    }

    // Reference
    if (len > 0 && text[len - 1] == '&') {
        char *inner = cbm_arena_strndup(a, text, len - 1);
        size_t ilen = strlen(inner);
        while (ilen > 0 && inner[ilen - 1] == ' ')
            inner[--ilen] = '\0';
        // Check for rvalue ref
        if (ilen > 0 && inner[ilen - 1] == '&') {
            inner[ilen - 1] = '\0';
            while (ilen > 1 && inner[ilen - 2] == ' ')
                inner[--ilen - 1] = '\0';
            return cbm_type_rvalue_ref(a, c_parse_return_type_text(a, inner, module_qn));
        }
        return cbm_type_reference(a, c_parse_return_type_text(a, inner, module_qn));
    }

    // decltype(expr) — extract the type from the expression
    if (strncmp(text, "decltype(", 9) == 0 && len > 10 && text[len - 1] == ')') {
        char *inner = cbm_arena_strndup(a, text + 9, len - 10);
        size_t ilen = strlen(inner);
        // decltype(auto) — auto deduction, can't resolve statically
        if (strcmp(inner, "auto") == 0)
            return cbm_type_unknown();
        // decltype(TypeName()) — constructor call → type is TypeName
        if (ilen >= 2 && inner[ilen - 1] == ')' && inner[ilen - 2] == '(') {
            inner[ilen - 2] = '\0';
            return c_parse_return_type_text(a, inner, module_qn);
        }
        // decltype(expr) — try to interpret as type name (covers decltype(x) where x is a type)
        return c_parse_return_type_text(a, inner, module_qn);
    }

    // Builtins
    if (is_c_builtin_type(text))
        return cbm_type_builtin(a, text);

    // Template type parameters: only T, U, V, K, W (common conventions) or T1-T9.
    // Do NOT treat all single uppercase letters as type params — A, B, C, etc.
    // are legitimate class names (especially in C++ code with short names).
    if (len == 1 &&
        (text[0] == 'T' || text[0] == 'U' || text[0] == 'V' || text[0] == 'K' || text[0] == 'W')) {
        return cbm_type_type_param(a, text);
    }
    if (len == 2 && text[0] == 'T' && text[1] >= '1' && text[1] <= '9') {
        return cbm_type_type_param(a, text);
    }

    // Template type: Name<Arg1, Arg2, ...>
    {
        const char *angle = strchr(text, '<');
        if (angle && len > 0 && text[len - 1] == '>') {
            // Extract template name
            size_t name_len = (size_t)(angle - text);
            char *tmpl_name = cbm_arena_strndup(a, text, name_len);
            while (name_len > 0 && tmpl_name[name_len - 1] == ' ')
                tmpl_name[--name_len] = '\0';
            // Replace :: with .
            for (char *p = tmpl_name; *p; p++) {
                if (p[0] == ':' && p[1] == ':') {
                    p[0] = '.';
                    memmove(p + 1, p + 2, strlen(p + 2) + 1);
                }
            }

            // Extract args between < and >
            const char *args_start = angle + 1;
            size_t args_len = (size_t)((text + len - 1) - args_start);
            char *args_text = cbm_arena_strndup(a, args_start, args_len);

            // Split by comma at nesting depth 0
            const CBMType *arg_types[16];
            int arg_count = 0;
            int depth = 0;
            const char *arg_begin = args_text;
            for (const char *p = args_text;; p++) {
                if (*p == '<')
                    depth++;
                else if (*p == '>')
                    depth--;
                if ((*p == ',' && depth == 0) || *p == '\0') {
                    if (arg_count < 16) {
                        size_t alen = (size_t)(p - arg_begin);
                        char *arg = cbm_arena_strndup(a, arg_begin, alen);
                        // Trim whitespace
                        while (*arg == ' ')
                            arg++;
                        size_t al = strlen(arg);
                        while (al > 0 && arg[al - 1] == ' ')
                            arg[--al] = '\0';
                        if (arg[0]) {
                            arg_types[arg_count++] = c_parse_return_type_text(a, arg, module_qn);
                        }
                    }
                    if (*p == '\0')
                        break;
                    arg_begin = p + 1;
                }
            }

            // Qualify with module if unqualified
            const char *qname = tmpl_name;
            if (!strchr(tmpl_name, '.') && module_qn && module_qn[0]) {
                qname = cbm_arena_sprintf(a, "%s.%s", module_qn, tmpl_name);
            }
            return cbm_type_template(a, qname, arg_types, arg_count);
        }
    }

    // Qualified name (has ::)
    if (strstr(text, "::")) {
        // Replace :: with .
        char *qn = cbm_arena_strdup(a, text);
        for (char *p = qn; *p; p++) {
            if (p[0] == ':' && p[1] == ':') {
                p[0] = '.';
                memmove(p + 1, p + 2, strlen(p + 2) + 1);
            }
        }
        return cbm_type_named(a, qn);
    }

    // Named type: qualify with module
    if (module_qn && module_qn[0]) {
        return cbm_type_named(a, cbm_arena_sprintf(a, "%s.%s", module_qn, text));
    }
    return cbm_type_named(a, text);
}

/* Materialize the extractor's counted, positional parameter-type carrier.
 * A NULL slot is meaningful (unknown), so never scan for a NULL terminator
 * before `count` and never leave an interior hole in the CBMType array. */
static const CBMType **c_parse_signature_param_types(CBMArena *arena, const char **type_texts,
                                                     int count, const char *module_qn) {
    if (!arena || count <= 0)
        return NULL;
    const CBMType **types =
        (const CBMType **)cbm_arena_alloc(arena, (size_t)(count + 1) * sizeof(const CBMType *));
    if (!types)
        return NULL;
    for (int i = 0; i < count; i++) {
        const char *text = type_texts ? type_texts[i] : NULL;
        const CBMType *type = NULL;
        if (text && text[0] && !(text[0] == '?' && text[1] == '\0')) {
            type = c_parse_return_type_text(arena, text, module_qn);
        }
        types[i] = type ? type : cbm_type_unknown();
    }
    types[count] = NULL;
    return types;
}

// ============================================================================
// Entry point: single-file LSP
// ============================================================================

static void c_rewrite_proved_destructor_candidates(CBMFileResult *result) {
    if (!result) {
        return;
    }
    for (int ci = 0; ci < result->calls.count; ci++) {
        CBMCall *call = &result->calls.items[ci];
        if (!call->requires_lsp_resolution || !call->callee_name ||
            strcmp(call->callee_name, "~") != 0 || call->site_end_byte <= call->site_start_byte) {
            continue;
        }
        for (int ri = 0; ri < result->resolved_calls.count; ri++) {
            const CBMResolvedCall *resolved = &result->resolved_calls.items[ri];
            if (!resolved->strategy || strcmp(resolved->strategy, "lsp_destructor") != 0 ||
                !resolved->callee_qn || !resolved->caller_qn || !call->enclosing_func_qn ||
                strcmp(resolved->caller_qn, call->enclosing_func_qn) != 0 ||
                resolved->site_start_byte != call->site_start_byte ||
                resolved->site_end_byte != call->site_end_byte ||
                resolved->source_origin != call->source_origin) {
                continue;
            }
            const char *leaf = strrchr(resolved->callee_qn, '.');
            leaf = leaf ? leaf + 1 : resolved->callee_qn;
            if (leaf[0] == '~' && leaf[1]) {
                call->callee_name = leaf;
            }
            break;
        }
    }
}

/* Every configured owner must have been visited in this exact raw tree.
 * A stale/mismatched cached tree cannot quietly fall back to bare macro QNs. */
static bool c_test_owners_complete(const CLSPContext *ctx) {
    if (ctx->test_owner_error) return false;
    if (!ctx->test_definition_owners ||
        !ctx->test_definition_owners->has_test_definition_owners) return true;
    int expected = 0;
    for (int i = 0; i < ctx->test_definition_owners->defs.count; i++)
        if (ctx->test_definition_owners->defs.items[i].test_role != CBM_TEST_ROLE_NONE) expected++;
    return expected == ctx->test_owner_seen_count;
}

/* QN -> index of its FIRST registration in reg->types, for the single-file
 * registration loop below (#1527). That loop asked "is this type registered
 * yet, and where?" by scanning every registered type per Field and per
 * Method -- O(defs x types) before the registry was indexed. Tracking the
 * first index as types are added answers the same question in O(1); the
 * types array may be reallocated as it grows, so indices, not pointers. */
typedef struct {
    const char **qn; /* NULL = empty slot */
    int *first;
    int cap; /* power of two, or 0 when unavailable */
    int count;
} CTypeFirstIndex;

static uint32_t c_type_first_hash(const char *s) {
    uint32_t h = 2166136261u;
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        h ^= *p;
        h *= 16777619u;
    }
    return h;
}

/* Slot holding qn, or the empty slot where it belongs. */
static int c_type_first_slot(const CTypeFirstIndex *ix, const char *qn) {
    uint32_t mask = (uint32_t)ix->cap - 1;
    uint32_t i = c_type_first_hash(qn) & mask;
    while (ix->qn[i] && strcmp(ix->qn[i], qn) != 0) {
        CBM_LSP_WORK(1);
        i = (i + 1) & mask;
    }
    return (int)i;
}

static bool c_type_first_alloc(CTypeFirstIndex *ix, CBMArena *arena, int cap) {
    const char **qn = (const char **)cbm_arena_alloc(arena, (size_t)cap * sizeof(*qn));
    int *first = (int *)cbm_arena_alloc(arena, (size_t)cap * sizeof(*first));
    if (!qn || !first) {
        return false;
    }
    memset(qn, 0, (size_t)cap * sizeof(*qn));
    ix->qn = qn;
    ix->first = first;
    ix->cap = cap;
    ix->count = 0;
    return true;
}

/* Record reg->types[idx]; an existing QN keeps its first index. On OOM the
 * index turns itself off (cap 0) and callers fall back to the scan. */
static void c_type_first_note(CTypeFirstIndex *ix, CBMArena *arena, const CBMTypeRegistry *reg,
                              int idx) {
    const char *qn = reg->types[idx].qualified_name;
    if (ix->cap == 0 || !qn) {
        return;
    }
    if ((ix->count + 1) * 2 > ix->cap) {
        CTypeFirstIndex grown = {0};
        if (!c_type_first_alloc(&grown, arena, ix->cap * 2)) {
            ix->cap = 0;
            return;
        }
        for (int i = 0; i < ix->cap; i++) {
            if (ix->qn[i]) {
                int s = c_type_first_slot(&grown, ix->qn[i]);
                grown.qn[s] = ix->qn[i];
                grown.first[s] = ix->first[i];
                grown.count++;
            }
        }
        *ix = grown;
    }
    int s = c_type_first_slot(ix, qn);
    if (!ix->qn[s]) {
        ix->qn[s] = qn;
        ix->first[s] = idx;
        ix->count++;
    }
}

/* Index of the first registered type named qn, or -1. Same answer as the
 * linear scan it replaces (which also serves as the OOM fallback). */
static int c_type_first_find(const CTypeFirstIndex *ix, const CBMTypeRegistry *reg,
                             const char *qn) {
    if (ix->cap > 0) {
        int s = c_type_first_slot(ix, qn);
        return ix->qn[s] ? ix->first[s] : -1;
    }
    for (int ri = 0; ri < reg->type_count; ri++) {
        CBM_LSP_WORK(1);
        if (strcmp(reg->types[ri].qualified_name, qn) == 0) {
            return ri;
        }
    }
    return -1;
}

/* cbm_registry_add_type plus the first-index bookkeeping. */
static void c_add_type_indexed(CBMTypeRegistry *reg, CTypeFirstIndex *ix, CBMArena *arena,
                               CBMRegisteredType rt) {
    int before = reg->type_count;
    cbm_registry_add_type(reg, rt);
    if (reg->type_count > before) {
        c_type_first_note(ix, arena, reg, before);
    }
}

static bool c_lsp_file_run(CBMArena *arena, CBMFileResult *result, const char *source,
                           int source_len, TSNode root, bool cpp_mode,
                           CBMSourceOrigin source_origin, const CBMFileResult *test_owners,
                           const CBMTestSpanMap *pp_test_spans);

void cbm_run_c_lsp(CBMArena *arena, CBMFileResult *result, const char *source, int source_len,
                   TSNode root, bool cpp_mode, CBMSourceOrigin source_origin,
                   const CBMTestSpanMap *pp_test_spans) {
    (void)c_lsp_file_run(arena, result, source, source_len, root, cpp_mode, source_origin, NULL,
                         pp_test_spans);
}

bool cbm_run_c_lsp_with_test_owners(CBMArena *arena, CBMFileResult *result, const char *source,
                                    int source_len, TSNode root, bool cpp_mode,
                                    CBMSourceOrigin source_origin,
                                    const CBMFileResult *test_owners) {
    return c_lsp_file_run(arena, result, source, source_len, root, cpp_mode, source_origin,
                          test_owners, NULL);
}

static bool c_lsp_file_run(CBMArena *arena, CBMFileResult *result, const char *source,
                           int source_len, TSNode root, bool cpp_mode,
                           CBMSourceOrigin source_origin, const CBMFileResult *test_owners,
                           const CBMTestSpanMap *pp_test_spans) {
    if ((test_owners && test_owners->has_test_definition_owners &&
         source_origin != CBM_SOURCE_ORIGIN_RAW) ||
        !cbm_test_definition_owners_match(test_owners, source, source_len, cpp_mode,
                                          result->module_qn)) return false;

    /* An earlier walk of this file stopped on a memo or depth failure
     * (#1527) and is not repeated. The failure is already reported through
     * lsp_skipped, which the pipeline treats as unverifiable owners for a
     * file with configured owners. */
    if (result->lsp_skipped)
        return true;

    /* TSNode carries no authenticated source-byte provenance. For configured
     * owners, parse the verified buffer here rather than trusting a supplied
     * root whose numeric spans could coincide with a different expression. */
    TSTree *owner_tree = NULL;
    if (test_owners && test_owners->has_test_definition_owners) {
        TSParser *parser = ts_parser_new();
        if (!parser) return false;
        const TSLanguage *ts_lang = cpp_mode ? tree_sitter_cpp() : tree_sitter_c();
        if (!ts_parser_set_language(parser, ts_lang)) {
            ts_parser_delete(parser);
            return false;
        }
        owner_tree = ts_parser_parse_string(parser, NULL, source, (uint32_t)source_len);
        ts_parser_delete(parser);
        if (!owner_tree) return false;
        root = ts_tree_root_node(owner_tree);
    }

    CBMTypeRegistry reg;
    cbm_registry_init(&reg, arena);

    // Register stdlib
    cbm_c_stdlib_register(&reg, arena);
    if (cpp_mode)
        cbm_cpp_stdlib_register(&reg, arena);

    const char *module_qn = result->module_qn;

    /* Scratch for the registration index and the registry's hash index; both
     * die with this call (quadratic-pattern #6: never per-file index memory in
     * a longer-lived arena). */
    CBMArena idx_arena;
    cbm_arena_init(&idx_arena);
    CTypeFirstIndex first_ix = {0};
    if (c_type_first_alloc(&first_ix, &idx_arena, 256)) {
        for (int ti = 0; ti < reg.type_count; ti++) {
            c_type_first_note(&first_ix, &idx_arena, &reg, ti);
        }
    }

    // Register file's own definitions
    for (int i = 0; i < result->defs.count; i++) {
        CBMDefinition *d = &result->defs.items[i];
        if (!d->qualified_name || !d->name)
            continue;

        if (d->label && (strcmp(d->label, "Class") == 0 || strcmp(d->label, "Type") == 0)) {
            CBMRegisteredType rt;
            memset(&rt, 0, sizeof(rt));
            rt.qualified_name = d->qualified_name;
            rt.short_name = d->name;

            // Base classes
            if (d->base_classes) {
                int bc_count = 0;
                while (d->base_classes[bc_count])
                    bc_count++;
                if (bc_count > 0) {
                    const char **embedded = (const char **)cbm_arena_alloc(
                        arena, (bc_count + 1) * sizeof(const char *));
                    for (int j = 0; j < bc_count; j++) {
                        const char *bc = d->base_classes[j];
                        // Check if already qualified
                        if (strchr(bc, '.') || strstr(bc, "::")) {
                            embedded[j] = bc;
                        } else {
                            embedded[j] = cbm_arena_sprintf(arena, "%s.%s", module_qn, bc);
                        }
                    }
                    embedded[bc_count] = NULL;
                    rt.embedded_types = embedded;
                }
            }
            c_add_type_indexed(&reg, &first_ix, &idx_arena, rt);
        }

        // Field definitions → populate field_names/field_types on parent type
        if (d->label && strcmp(d->label, "Field") == 0 && d->parent_class && d->return_type) {
            // Find or add the parent type in registry
            int parent_idx = c_type_first_find(&first_ix, &reg, d->parent_class);
            CBMRegisteredType *parent_rt = parent_idx >= 0 ? &reg.types[parent_idx] : NULL;
            if (parent_rt) {
                // Count existing fields
                int existing = 0;
                if (parent_rt->field_names) {
                    while (parent_rt->field_names[existing])
                        existing++;
                }
                // Add this field
                const char **new_fnames =
                    (const char **)cbm_arena_alloc(arena, (existing + 2) * sizeof(const char *));
                const CBMType **new_ftypes = (const CBMType **)cbm_arena_alloc(
                    arena, (existing + 2) * sizeof(const CBMType *));
                if (new_fnames && new_ftypes) {
                    for (int j = 0; j < existing; j++) {
                        new_fnames[j] = parent_rt->field_names[j];
                        new_ftypes[j] = parent_rt->field_types ? parent_rt->field_types[j] : NULL;
                    }
                    new_fnames[existing] = d->name;
                    new_ftypes[existing] =
                        c_parse_return_type_text(arena, d->return_type, module_qn);
                    new_fnames[existing + 1] = NULL;
                    new_ftypes[existing + 1] = NULL;
                    parent_rt->field_names = new_fnames;
                    parent_rt->field_types = new_ftypes;
                }
            }
        }

        if (d->label && (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0)) {
            CBMRegisteredFunc rf;
            memset(&rf, 0, sizeof(rf));
            rf.min_params = -1;
            rf.qualified_name = d->qualified_name;
            rf.short_name = d->name;

            // Build return type — prefer return_type (raw text) over return_types
            // (cleaned by clean_type_name which strips template args like <Service>).
            const CBMType **ret_types = NULL;
            if (d->return_type && d->return_type[0]) {
                ret_types = (const CBMType **)cbm_arena_alloc(arena, 2 * sizeof(const CBMType *));
                ret_types[0] = c_parse_return_type_text(arena, d->return_type, module_qn);
                ret_types[1] = NULL;
            } else if (d->return_types) {
                int count = 0;
                while (d->return_types[count])
                    count++;
                if (count > 0) {
                    ret_types = (const CBMType **)cbm_arena_alloc(
                        arena, (count + 1) * sizeof(const CBMType *));
                    for (int j = 0; j < count; j++)
                        ret_types[j] =
                            c_parse_return_type_text(arena, d->return_types[j], module_qn);
                    ret_types[count] = NULL;
                }
            }

            // Build positional param types from the internal signature carrier.
            const CBMType **param_types_arr = c_parse_signature_param_types(
                arena, d->signature_param_types, d->signature_param_count, module_qn);

            rf.signature = cbm_type_func(arena, NULL, param_types_arr, ret_types);

            // Method receiver
            if (strcmp(d->label, "Method") == 0 && d->parent_class) {
                rf.receiver_type = d->parent_class;
                // Auto-create type if needed
                if (c_type_first_find(&first_ix, &reg, d->parent_class) < 0) {
                    CBMRegisteredType auto_type;
                    memset(&auto_type, 0, sizeof(auto_type));
                    auto_type.qualified_name = d->parent_class;
                    // Extract short name
                    const char *dot = strrchr(d->parent_class, '.');
                    auto_type.short_name = dot ? dot + 1 : d->parent_class;
                    auto_type.is_undeclared = true;
                    c_add_type_indexed(&reg, &first_ix, &idx_arena, auto_type);
                }
            }
            int tp_count = 0;
            rf.type_param_names = (const char **)cbm_str_split(
                arena, d->type_facts ? d->type_facts->type_params : NULL, '|', &tp_count);

            cbm_registry_add_func(&reg, rf);
        }
    }

    /* Hash-index the registry before the walk (#1527): unindexed, every
     * resolver lookup scanned the stdlib plus all of this file's definitions,
     * O(calls x defs) per file. First-registered chains keep each duplicated
     * name resolving to the entry the scan returned; resolver additions after
     * this point stay visible through the registry's tail scan. */
    reg.index_first_registered = true;
    cbm_registry_finalize_into(&reg, &idx_arena);

    // Initialize context and run
    CLSPContext ctx;
    c_lsp_init(&ctx, arena, source, source_len, &reg, module_qn, cpp_mode, &result->resolved_calls);
    ctx.source_origin = source_origin;
    ctx.test_definition_owners = test_owners;
    ctx.test_macro_names = cpp_mode && result->cpp_test_macro_names;
    ctx.pp_test_spans = pp_test_spans;
    c_memo_test_stage(&ctx,
                      source_origin == CBM_SOURCE_ORIGIN_PREPROCESSED ? "preprocessed" : "raw");

    c_lsp_process_file(&ctx, root);
    if (ctx.open_types) {
        result->open_type_names =
            result->open_type_names
                ? cbm_arena_sprintf(arena, "%s|%s", result->open_type_names, ctx.open_types)
                : ctx.open_types;
    }
    bool owners_complete;
    if (ctx.eval_failure) {
        /* The walk stopped early and dropped its output (#1527). The failure
         * is reported through lsp_skipped, which the pipeline already treats
         * as unverifiable owners for a file with configured owners; an
         * owner error found before the stop is still returned. */
        cbm_c_lsp_record_failure(result, ctx.eval_failure);
        owners_complete = !ctx.test_owner_error;
    } else {
        c_rewrite_proved_destructor_candidates(result);
        owners_complete = c_test_owners_complete(&ctx);
    }
    cbm_arena_destroy(&idx_arena);
    if (owner_tree)
        ts_tree_delete(owner_tree);
    return owners_complete;
}

// ============================================================================
// Entry point: cross-file LSP
// ============================================================================

/* Register one batch of CBMLSPDef[] into a registry. Shared by the
 * per-file cross-LSP path and the Tier 2 pre-built registry builder.
 * Reads field/return/embedded info from the def strings (def-driven —
 * no per-file AST mutation), so the same defs always yield the same
 * registry entries regardless of which file is being processed. */
static void c_register_lsp_defs(CBMArena *arena, CBMTypeRegistry *reg, const char *module_qn,
                                CBMLSPDef *defs, int def_count) {
    for (int i = 0; i < def_count; i++) {
        CBMLSPDef *d = &defs[i];
        if (!d->qualified_name || !d->short_name)
            continue;

        if (d->label && (strcmp(d->label, "Class") == 0 || strcmp(d->label, "Type") == 0 ||
                         strcmp(d->label, "Interface") == 0)) {
            CBMRegisteredType rt;
            memset(&rt, 0, sizeof(rt));
            rt.qualified_name = d->qualified_name; /* borrowed — d outlives this call */
            rt.short_name = d->short_name;
            rt.is_interface = d->is_interface;
            rt.is_typedef = strcmp(d->label, "Type") == 0;
            rt.origin_module = d->def_module_qn;
            rt.in_source_file = d->in_source_file;

            // Embedded/base types
            if (d->embedded_types) {
                // Parse "|"-separated list
                const char *src = d->embedded_types;
                const char *embeds[32];
                int embed_count = 0;
                while (*src && embed_count < 31) {
                    const char *sep = strchr(src, '|');
                    if (sep) {
                        embeds[embed_count++] = cbm_arena_strndup(arena, src, sep - src);
                        src = sep + 1;
                    } else {
                        embeds[embed_count++] = cbm_arena_strdup(arena, src);
                        break;
                    }
                }
                if (embed_count > 0) {
                    const char **arr = (const char **)cbm_arena_alloc(
                        arena, (embed_count + 1) * sizeof(const char *));
                    for (int j = 0; j < embed_count; j++)
                        arr[j] = embeds[j];
                    arr[embed_count] = NULL;
                    rt.embedded_types = arr;
                }
            }

            // Field defs. Sized from the list itself: a fixed cap here would
            // silently drop the later fields of a large struct, and with them
            // every member-access edge onto those fields.
            if (d->field_defs) {
                int fcap = 1;
                for (const char *c = d->field_defs; *c; c++) {
                    if (*c == '|')
                        fcap++;
                }
                const char **fnarr =
                    (const char **)cbm_arena_alloc(arena, (fcap + 1) * sizeof(const char *));
                const CBMType **ftarr =
                    (const CBMType **)cbm_arena_alloc(arena, (fcap + 1) * sizeof(const CBMType *));
                const char *fsrc = d->field_defs;
                int fcount = 0;
                while (fnarr && ftarr && *fsrc && fcount < fcap) {
                    const char *sep = strchr(fsrc, '|');
                    const char *end = sep ? sep : fsrc + strlen(fsrc);
                    char *pair = cbm_arena_strndup(arena, fsrc, end - fsrc);
                    char *colon = pair ? strchr(pair, ':') : NULL;
                    if (colon) {
                        *colon = '\0';
                        fnarr[fcount] = pair;
                        ftarr[fcount] = c_parse_return_type_text(
                            arena, colon + 1, d->def_module_qn ? d->def_module_qn : module_qn);
                        fcount++;
                    }
                    if (!sep)
                        break;
                    fsrc = sep + 1;
                }
                if (fcount > 0) {
                    fnarr[fcount] = NULL;
                    ftarr[fcount] = NULL;
                    rt.field_names = fnarr;
                    rt.field_types = ftarr;
                }
            }

            cbm_registry_add_type(reg, rt);
        }

        if (d->label && (strcmp(d->label, "Function") == 0 || strcmp(d->label, "Method") == 0)) {
            CBMRegisteredFunc rf;
            memset(&rf, 0, sizeof(rf));
            rf.min_params = -1;
            rf.qualified_name = d->qualified_name; /* borrowed */
            rf.short_name = d->short_name;

            const char *def_module = d->def_module_qn ? d->def_module_qn : module_qn;

            // Return types
            if (d->return_types) {
                // Parse "|"-separated
                const char *rsrc = d->return_types;
                const CBMType *rets[16];
                int rcount = 0;
                while (*rsrc && rcount < 15) {
                    const char *sep = strchr(rsrc, '|');
                    const char *end = sep ? sep : rsrc + strlen(rsrc);
                    char *rt_text = cbm_arena_strndup(arena, rsrc, end - rsrc);
                    rets[rcount++] = c_parse_return_type_text(arena, rt_text, def_module);
                    if (!sep)
                        break;
                    rsrc = sep + 1;
                }
                if (rcount > 0) {
                    const CBMType **rarr = (const CBMType **)cbm_arena_alloc(
                        arena, (rcount + 1) * sizeof(const CBMType *));
                    for (int j = 0; j < rcount; j++)
                        rarr[j] = rets[j];
                    rarr[rcount] = NULL;
                    rf.signature = cbm_type_func(arena, NULL, NULL, rarr);
                }
            }
            if (!rf.signature)
                rf.signature = cbm_type_func(arena, NULL, NULL, NULL);

            const CBMType **param_types_arr = c_parse_signature_param_types(
                arena, d->signature_param_types, d->signature_param_count, def_module);
            const CBMType **return_types_arr =
                rf.signature ? rf.signature->data.func.return_types : NULL;
            rf.signature = cbm_type_func(arena, NULL, param_types_arr, return_types_arr);

            if (d->receiver_type) {
                rf.receiver_type = d->receiver_type; /* borrowed */
            }
            int tp_count = 0;
            rf.type_param_names =
                (const char **)cbm_str_split(arena, d->type_params, '|', &tp_count);

            cbm_registry_add_func(reg, rf);
        }
    }
}

/* -- C++ base resolution (Tier 2) --
 *
 * A base is registered as written ("Base", "detail::buffer"), and the member
 * and field walks try that text as a type QN, then with the CALLER's module in
 * front. That misses every base declared in another file and every base
 * written with "::". So each C++ base entry is resolved here, once per
 * registry and before finalize builds the indexes, to the QN of the C++ type
 * the spelling names from the DERIVED class's position, the way C++ looks a
 * qualified name up: at each enclosing scope of the derived class, innermost
 * first ("ns.Outer", "ns", then the global scope; only the global scope for a
 * spelling that starts with "::"), the spelling under that scope is tried
 *   (a) in the derived class's own file, as an exact QN (its module QN, which
 *       a header and its source file share), then
 *   (b) across files, as a scoped name (a QN without its file's module part),
 *       which exactly one C++ type must carry. Two or more is ambiguous and the
 *       base stays as written: no guess between them. At the global scope a
 *       bare spelling ("Base" alone) is not tried across files.
 * What is not known here also leaves the base as written, as before: `using
 * namespace` directives and namespace aliases (they live in the files, not in
 * the defs), the headers a file includes, and types of C or other languages
 * (only C++ and CUDA type defs are candidates). A base never resolves to its
 * own derived class, and the walks through bases keep their depth bounds
 * (CBM_LSP_MAX_LOOKUP_DEPTH, the field walks' own), so a diamond or a cycle
 * cannot loop. The answer is the project's: cbm_c_resolve_def_bases runs over
 * every def, for the shared registry and for an update that registers only
 * one file's view (its per-file registry), so both name the same base.
 * Memory: a class with a resolved base gets a new `|`-joined base list in the
 * arena (the QNs copied, so roughly the length of its bases' QNs); three
 * tables over the C++ type defs are transient. A project without a C++ class
 * with bases builds none of them. */
typedef struct {
    const char *qn;    /* a C++ type with this scoped name */
    const char *other; /* a second, distinct one */
    bool more;         /* and a third */
} c_base_slot_t;

typedef struct {
    CBMHashTable *types;    /* C++/CUDA type QN -> that QN (the def's string) */
    CBMHashTable *scoped;   /* scoped name ("ns.Outer.B") -> c_base_slot_t */
    CBMHashTable *unplaced; /* short name of a type with no known scope -> itself */
} c_base_index_t;

enum { C_BASE_UNRESOLVED = 0, C_BASE_FOUND = 1, C_BASE_AMBIGUOUS = 2 };
enum { C_BASE_SPELLING_CAP = 512, C_BASE_QN_CAP = 1024 };

static bool c_base_def_is_cpp_type(const CBMLSPDef *d) {
    return (d->lang == CBM_LANG_CPP || d->lang == CBM_LANG_CUDA) && d->qualified_name &&
           d->short_name && d->label &&
           (strcmp(d->label, "Class") == 0 || strcmp(d->label, "Type") == 0 ||
            strcmp(d->label, "Interface") == 0);
}

static bool c_base_def_has_bases(const CBMLSPDef *d) {
    return d->embedded_types && d->embedded_types[0] && c_base_def_is_cpp_type(d);
}

/* Where d's scoped name ("ns.Outer.B") starts in its QN: after the module
 * prefix its file's definitions carry (cbm_fqn_module_symbol_scope_len, whole
 * module QN first). false when that prefix is not there. */
static bool c_base_scope_at(const CBMLSPDef *d, size_t *at) {
    const char *qn = d->qualified_name;
    const char *mod = d->def_module_qn;
    size_t len = mod ? strlen(mod) : 0;
    if (len == 0) {
        return false;
    }
    if (strncmp(qn, mod, len) != 0 || qn[len] != '.' || qn[len + 1] == '\0') {
        len = cbm_fqn_module_symbol_scope_len(mod, d->lang);
        if (len == 0 || strncmp(qn, mod, len) != 0 || qn[len] != '.' || qn[len + 1] == '\0') {
            return false;
        }
    }
    *at = len + 1;
    return true;
}

/* "::detail::buffer" -> "detail.buffer" in out; *rooted for the leading "::",
 * *qualified for any "::". false when the spelling holds anything but
 * identifier characters and "::" (it is left as written). */
static bool c_base_normalize(const char *spelled, char *out, size_t cap, bool *rooted,
                             bool *qualified) {
    const char *p = spelled;
    *rooted = p[0] == ':' && p[1] == ':';
    *qualified = *rooted;
    if (*rooted) {
        p += 2;
    }
    size_t n = 0;
    while (*p) {
        if (p[0] == ':' && p[1] == ':') {
            if (n == 0 || n + 1 >= cap || out[n - 1] == '.') {
                return false;
            }
            out[n++] = '.';
            p += 2;
            *qualified = true;
        } else if (isalnum((unsigned char)*p) || *p == '_') {
            if (n + 1 >= cap) {
                return false;
            }
            out[n++] = *p++;
        } else {
            return false;
        }
    }
    if (n == 0 || out[n - 1] == '.') {
        return false;
    }
    out[n] = '\0';
    return true;
}

/* The one QN in s other than self: C_BASE_FOUND with *out set, else
 * C_BASE_AMBIGUOUS or C_BASE_UNRESOLVED. */
static int c_base_slot_pick(const c_base_slot_t *s, const char *self, const char **out) {
    const char *a = strcmp(s->qn, self) != 0 ? s->qn : NULL;
    const char *b = s->other && strcmp(s->other, self) != 0 ? s->other : NULL;
    if (s->more || (a && b)) {
        return C_BASE_AMBIGUOUS;
    }
    *out = a ? a : b;
    return *out ? C_BASE_FOUND : C_BASE_UNRESOLVED;
}

/* The QN `spelled` names as a base of d, whose scoped name starts at `at` in
 * its QN; NULL leaves the base as written. */
static const char *c_base_resolve(const c_base_index_t *ix, const CBMLSPDef *d, size_t at,
                                  const char *spelled) {
    char norm[C_BASE_SPELLING_CAP];
    bool rooted = false;
    bool qualified = false;
    if (!c_base_normalize(spelled, norm, sizeof(norm), &rooted, &qualified)) {
        return NULL;
    }
    const char *self = d->qualified_name;
    const char *scope = self + at; /* "ns.Outer.D" */
    const char *own = strrchr(scope, '.');
    size_t k = own && !rooted ? (size_t)(own - scope) : 0; /* scope[0..k): "ns.Outer" */
    const char *short_name = strrchr(norm, '.');
    short_name = short_name ? short_name + 1 : norm;
    bool unplaced = cbm_ht_get(ix->unplaced, short_name) != NULL;
    char cand[C_BASE_QN_CAP];
    for (;;) {
        CBM_LSP_WORK(1);
        /* "<module>.<scope[0..k)>.<norm>"; its scoped part starts at `at`. */
        int w = k > 0 ? snprintf(cand, sizeof(cand), "%.*s.%s", (int)(at + k), self, norm)
                      : snprintf(cand, sizeof(cand), "%.*s%s", (int)at, self, norm);
        if (w > 0 && (size_t)w < sizeof(cand)) {
            const char *hit = cbm_ht_get(ix->types, cand);
            if (hit && strcmp(hit, self) != 0) {
                return hit; /* (a) the derived class's own file */
            }
            const c_base_slot_t *s = k > 0 || qualified ? cbm_ht_get(ix->scoped, cand + at) : NULL;
            int r = s ? c_base_slot_pick(s, self, &hit) : C_BASE_UNRESOLVED;
            if (r == C_BASE_AMBIGUOUS || (r == C_BASE_FOUND && unplaced)) {
                return NULL; /* (b) more than one candidate: no edge */
            }
            if (r == C_BASE_FOUND) {
                return hit;
            }
        }
        if (k == 0) {
            return NULL;
        }
        while (k > 0 && scope[k - 1] != '.') {
            k--;
        }
        k = k > 0 ? k - 1 : 0;
    }
}

/* cbm_ht_set of a new key; false when the table could not take it. */
static bool c_base_ht_add(CBMHashTable *ht, const char *key, void *value) {
    uint32_t before = cbm_ht_count(ht);
    cbm_ht_set(ht, key, value);
    return cbm_ht_count(ht) == before + 1;
}

/* Index d if it is a C++ type. false on an allocation failure. */
static bool c_base_index_add(c_base_index_t *ix, CBMArena *tmp, const CBMLSPDef *d) {
    if (!c_base_def_is_cpp_type(d) || cbm_ht_get(ix->types, d->qualified_name)) {
        return true;
    }
    if (!c_base_ht_add(ix->types, d->qualified_name, (void *)d->qualified_name)) {
        return false;
    }
    size_t at = 0;
    if (!c_base_scope_at(d, &at)) {
        return cbm_ht_get(ix->unplaced, d->short_name) ||
               c_base_ht_add(ix->unplaced, d->short_name, (void *)d->short_name);
    }
    const char *key = d->qualified_name + at;
    c_base_slot_t *s = cbm_ht_get(ix->scoped, key);
    if (s) { /* a distinct QN: `types` holds each one once */
        if (s->other) {
            s->more = true;
        } else {
            s->other = d->qualified_name;
        }
        return true;
    }
    s = (c_base_slot_t *)cbm_arena_calloc(tmp, sizeof(*s));
    if (!s) {
        return false;
    }
    s->qn = d->qualified_name;
    return c_base_ht_add(ix->scoped, key, s);
}

/* The bases of d, a C++ type def with bases, with each one the resolver names
 * replaced by its QN: a new `|`-joined list in `arena`, or NULL when none
 * changed (the list stays as written). */
static const char *c_base_resolve_def(CBMArena *arena, CBMArena *tmp, const c_base_index_t *ix,
                                      const CBMLSPDef *d) {
    size_t at = 0;
    if (!c_base_scope_at(d, &at)) {
        return NULL;
    }
    const char *src = d->embedded_types;
    int n = 1;
    for (const char *p = src; *p; p++) {
        n += *p == '|';
    }
    const char **hit = (const char **)cbm_arena_calloc(tmp, (size_t)n * sizeof(*hit));
    if (!hit) {
        return NULL;
    }
    size_t total = 0;
    bool changed = false;
    const char *p = src;
    for (int i = 0; i < n; i++) {
        const char *sep = strchr(p, '|');
        size_t len = sep ? (size_t)(sep - p) : strlen(p);
        char spelled[C_BASE_SPELLING_CAP];
        if (len > 0 && len < sizeof(spelled)) {
            memcpy(spelled, p, len);
            spelled[len] = '\0';
            hit[i] = c_base_resolve(ix, d, at, spelled);
            changed = changed || hit[i];
        }
        total += (hit[i] ? strlen(hit[i]) : len) + 1;
        p = sep ? sep + 1 : p + len;
    }
    char *out = changed ? (char *)cbm_arena_alloc(arena, total) : NULL;
    if (!out) {
        return NULL;
    }
    size_t w = 0;
    p = src;
    for (int i = 0; i < n; i++) {
        const char *sep = strchr(p, '|');
        size_t len = sep ? (size_t)(sep - p) : strlen(p);
        size_t piece = hit[i] ? strlen(hit[i]) : len;
        if (i > 0) {
            out[w++] = '|';
        }
        memcpy(out + w, hit[i] ? hit[i] : p, piece);
        w += piece;
        p = sep ? sep + 1 : p + len;
    }
    out[w] = '\0';
    return out;
}

/* Resolve the bases of every C++ type def in `defs`, against all of them: the
 * project-wide answer, whatever later registers a subset of these defs (the
 * per-file registry of an update that builds no shared one). Rewrites each
 * changed def's embedded_types to a list in `arena`; the old string is left
 * alone. Idempotent: a resolved QN names nothing further. Call it after the
 * surface rows are built from these defs: a stored surface keeps the bases
 * as written, so it depends on its own file only. An allocation failure
 * leaves every base as written: an incomplete index could make an ambiguous
 * name look unique. */
void cbm_c_resolve_def_bases(CBMArena *arena, CBMLSPDef *defs, int def_count) {
    int with_bases = 0;
    for (int i = 0; i < def_count; i++) {
        with_bases += c_base_def_has_bases(&defs[i]);
    }
    if (!arena || with_bases == 0) {
        return; /* a project without such a type builds nothing */
    }
    c_base_index_t ix = {cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 0),
                         cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 0),
                         cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 0)};
    CBMArena tmp;
    cbm_arena_init(&tmp);
    bool ok = ix.types && ix.scoped && ix.unplaced;
    for (int i = 0; ok && i < def_count; i++) {
        ok = c_base_index_add(&ix, &tmp, &defs[i]);
    }
    for (int i = 0; ok && i < def_count; i++) {
        if (c_base_def_has_bases(&defs[i])) {
            const char *resolved = c_base_resolve_def(arena, &tmp, &ix, &defs[i]);
            if (resolved) {
                defs[i].embedded_types = resolved;
            }
        }
    }
    cbm_ht_free(ix.types);
    cbm_ht_free(ix.scoped);
    cbm_ht_free(ix.unplaced);
    cbm_arena_destroy(&tmp);
}

/* Where `qn` carries its scoped symbol name after `mod` (whole module QN first,
 * then cbm_fqn_module_symbol_scope_len). NULL when `mod` is not a prefix. */
static const char *c_scoped_after_module(const char *qn, const char *mod, CBMLanguage lang) {
    size_t len = mod ? strlen(mod) : 0;
    if (!qn || len == 0) {
        return NULL;
    }
    if (strncmp(qn, mod, len) != 0 || qn[len] != '.' || qn[len + 1] == '\0') {
        len = cbm_fqn_module_symbol_scope_len(mod, lang);
        if (len == 0 || strncmp(qn, mod, len) != 0 || qn[len] != '.' || qn[len + 1] == '\0') {
            return NULL;
        }
    }
    return qn + len + 1;
}

/* Decide project-wide declaring-class aliases for C++/CUDA out-of-line methods
 * (#3476), storing the result on CBMLSPDef.cpp_decl_owner_qn, which the shared
 * registry (cbm_c_build_cross_registry) and the per-file filter
 * (cbm_pxc_filter_defs_for_file) both read.
 *
 * A Method `d` receives `d->cpp_decl_owner_qn = class_qn` only when:
 *   1. Its own receiver_type is not already a C++ type in `d`'s module.
 *   2. Its scoped owner name after def_module_qn does not name a namespace
 *      seen anywhere in the C++/CUDA defs (avoids aliasing `void util::Log()`
 *      onto an unrelated `class util`).
 *   3. That scoped owner name uniquely identifies one C++/CUDA type across all
 *      defs, with no unplaced type sharing its short name (matching #3490).
 *   4. Only one defining module defines that method name on that class (avoids
 *      order-dependent aliasing across platform/test-double implementations). */
typedef struct {
    const char *def_module_qn;
    bool conflict;
} c_ool_claim_t;

typedef struct {
    int def_idx;
    const char *owner_qn;
    c_ool_claim_t *claim;
} c_ool_cand_t;

void cbm_c_resolve_out_of_line_methods(CBMLSPDef *defs, int def_count) {
    if (!defs || def_count <= 0) {
        return;
    }
    bool has_type = false;
    int method_count = 0;
    for (int i = 0; i < def_count; i++) {
        if ((defs[i].lang == CBM_LANG_CPP || defs[i].lang == CBM_LANG_CUDA) && defs[i].label &&
            strcmp(defs[i].label, "Method") == 0) {
            defs[i].cpp_decl_owner_qn = NULL;
            if (defs[i].receiver_type && defs[i].def_module_qn && defs[i].short_name) {
                method_count++;
            }
        } else if (!has_type && c_base_def_is_cpp_type(&defs[i])) {
            has_type = true;
        }
    }
    if (!has_type || method_count == 0) {
        return;
    }

    c_base_index_t ix = {cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 0),
                         cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 0),
                         cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 0)};
    CBMHashTable *ns_names = cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 0);
    CBMHashTable *method_claims = cbm_ht_create_in(CBM_MEM_CLASS_RESOLVE, 0);
    c_ool_cand_t *cands =
        (c_ool_cand_t *)cbm_alloc(CBM_MEM_CLASS_RESOLVE, (size_t)method_count * sizeof(*cands));
    CBMArena tmp;
    cbm_arena_init(&tmp);
    bool ok = ix.types && ix.scoped && ix.unplaced && ns_names && method_claims && cands;

    for (int i = 0; ok && i < def_count; i++) {
        ok = c_base_index_add(&ix, &tmp, &defs[i]);
    }

    /* Record every non-type enclosing scope prefix across C++/CUDA defs as a
     * namespace name (e.g. `db` from `proj.a.db.Parser`, `util` from
     * `proj.a.util.Helper`), so an out-of-line namespace function stored as
     * Method (`void util::Log() {}`) is never aliased onto a class named
     * `util`. Lookups use stack buffers; arena copies happen only on insert. */
    for (int i = 0; ok && i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        if ((d->lang != CBM_LANG_CPP && d->lang != CBM_LANG_CUDA) || !d->qualified_name ||
            !d->def_module_qn || !d->label) {
            continue;
        }
        bool is_type_or_func = c_base_def_is_cpp_type(d) || strcmp(d->label, "Function") == 0;
        if (!is_type_or_func) {
            continue;
        }
        const char *scoped = c_scoped_after_module(d->qualified_name, d->def_module_qn, d->lang);
        if (!scoped) {
            continue;
        }
        const char *mod_end = scoped - 1; /* points to '.' right after module */
        size_t mod_prefix_len = (size_t)(mod_end - d->qualified_name);
        for (const char *dot = strchr(scoped, '.'); dot; dot = strchr(dot + 1, '.')) {
            size_t pref_len = (size_t)(dot - scoped);
            size_t full_len = mod_prefix_len + 1 + pref_len;
            char full_buf[C_BASE_QN_CAP];
            const char *full = NULL;
            if (full_len < sizeof(full_buf)) {
                memcpy(full_buf, d->qualified_name, full_len);
                full_buf[full_len] = '\0';
                full = full_buf;
            } else {
                full = cbm_arena_strndup(&tmp, d->qualified_name, full_len);
                if (!full) {
                    ok = false;
                    break;
                }
            }
            if (cbm_ht_get(ix.types, full)) {
                continue;
            }
            char ns_buf[C_BASE_QN_CAP];
            const char *ns_probe = NULL;
            if (pref_len < sizeof(ns_buf)) {
                memcpy(ns_buf, scoped, pref_len);
                ns_buf[pref_len] = '\0';
                ns_probe = ns_buf;
            } else {
                ns_probe = cbm_arena_strndup(&tmp, scoped, pref_len);
                if (!ns_probe) {
                    ok = false;
                    break;
                }
            }
            if (!cbm_ht_get(ns_names, ns_probe)) {
                char *ns_key = (ns_probe == ns_buf) ? cbm_arena_strndup(&tmp, scoped, pref_len)
                                                    : (char *)ns_probe;
                if (!ns_key) {
                    ok = false;
                    break;
                }
                cbm_ht_set(ns_names, ns_key, ns_key);
            }
        }
    }

    /* Pass 1: track defining-module claims per (declaring_class_qn, short_name)
     * using stack-buffer lookups and recording candidates once for Pass 2. */
    int cand_count = 0;
    for (int i = 0; ok && i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        if ((d->lang != CBM_LANG_CPP && d->lang != CBM_LANG_CUDA) || !d->label ||
            strcmp(d->label, "Method") != 0 || !d->receiver_type || !d->def_module_qn ||
            !d->short_name) {
            continue;
        }
        if (cbm_ht_get(ix.types, d->receiver_type)) {
            continue;
        }
        const char *scoped = c_scoped_after_module(d->receiver_type, d->def_module_qn, d->lang);
        if (!scoped || cbm_ht_get(ns_names, scoped)) {
            continue;
        }
        const c_base_slot_t *slot = (const c_base_slot_t *)cbm_ht_get(ix.scoped, scoped);
        if (!slot || !slot->qn || slot->other || slot->more ||
            strcmp(slot->qn, d->receiver_type) == 0) {
            continue;
        }
        const char *short_cls = strrchr(scoped, '.');
        short_cls = short_cls ? short_cls + 1 : scoped;
        if (cbm_ht_get(ix.unplaced, short_cls)) {
            continue;
        }
        char key_buf[C_BASE_QN_CAP];
        int key_len = snprintf(key_buf, sizeof(key_buf), "%s\x1f%s", slot->qn, d->short_name);
        if (key_len < 0) {
            continue;
        }
        const char *key_probe = NULL;
        if ((size_t)key_len < sizeof(key_buf)) {
            key_probe = key_buf;
        } else {
            key_probe = cbm_arena_sprintf(&tmp, "%s\x1f%s", slot->qn, d->short_name);
            if (!key_probe) {
                ok = false;
                break;
            }
        }
        c_ool_claim_t *claim = (c_ool_claim_t *)cbm_ht_get(method_claims, key_probe);
        if (!claim) {
            char *stored_key = (key_probe == key_buf)
                                   ? cbm_arena_strndup(&tmp, key_buf, (size_t)key_len)
                                   : (char *)key_probe;
            claim = (c_ool_claim_t *)cbm_arena_alloc(&tmp, sizeof(*claim));
            if (!stored_key || !claim) {
                ok = false;
                break;
            }
            claim->def_module_qn = d->def_module_qn;
            claim->conflict = false;
            cbm_ht_set(method_claims, stored_key, claim);
        } else if (!claim->conflict && strcmp(claim->def_module_qn, d->def_module_qn) != 0) {
            claim->conflict = true;
        }
        cands[cand_count++] = (c_ool_cand_t){i, slot->qn, claim};
    }

    /* Pass 2: assign cpp_decl_owner_qn only to unambiguous single-module claims. */
    for (int k = 0; ok && k < cand_count; k++) {
        if (!cands[k].claim->conflict) {
            defs[cands[k].def_idx].cpp_decl_owner_qn = cands[k].owner_qn;
        }
    }

    cbm_ht_free(ix.types);
    cbm_ht_free(ix.scoped);
    cbm_ht_free(ix.unplaced);
    cbm_ht_free(ns_names);
    cbm_ht_free(method_claims);
    cbm_free(CBM_MEM_CLASS_RESOLVE, cands);
    cbm_arena_destroy(&tmp);
}

/* Register pre-resolved out-of-line method aliases BEFORE regular defs so that
 * any inline overload declared in the header itself (registered later, and
 * thus found first by type_registry.c) is never shadowed. */
static void c_register_out_of_line_method_aliases(CBMArena *arena, CBMTypeRegistry *reg,
                                                  const CBMLSPDef *defs, int def_count) {
    if (!arena || !reg || !defs || def_count <= 0) {
        return;
    }
    for (int i = 0; i < def_count; i++) {
        const CBMLSPDef *d = &defs[i];
        if (!d->cpp_decl_owner_qn) {
            continue;
        }
        if (d->lang != CBM_LANG_CPP && d->lang != CBM_LANG_CUDA) {
            continue;
        }
        CBMLSPDef alias = *d;
        alias.receiver_type = d->cpp_decl_owner_qn;
        c_register_lsp_defs(arena, reg, "", &alias, 1);
    }
}

/* Tier 2: build a project-wide C/C++/CUDA registry ONCE from all defs.
 * Registers both C and C++ stdlibs (C is a subset; harmless overlap)
 * and all C-family defs. Shared READ-ONLY across resolve workers.
 * Def-driven (no AST field collection) so produces identical entries
 * to the per-file build — zero quality loss. */
CBMTypeRegistry *cbm_c_build_cross_registry(CBMArena *arena, CBMLSPDef *defs, int def_count) {
    if (!arena)
        return NULL;
    CBMTypeRegistry *reg = (CBMTypeRegistry *)cbm_arena_alloc(arena, sizeof(*reg));
    if (!reg)
        return NULL;
    cbm_registry_init(reg, arena);
    cbm_c_stdlib_register(reg, arena);
    cbm_cpp_stdlib_register(reg, arena);
    /* Bases resolved project-wide before any type is registered, so every
     * index finalize builds sees the result. */
    cbm_c_resolve_def_bases(arena, defs, def_count);
    cbm_c_resolve_out_of_line_methods(defs, def_count);
    c_register_out_of_line_method_aliases(arena, reg, defs, def_count);
    for (int i = 0; i < def_count; i++) {
        CBMLSPDef *d = &defs[i];
        if (d->lang != CBM_LANG_C && d->lang != CBM_LANG_CPP && d->lang != CBM_LANG_CUDA) {
            continue;
        }
        c_register_lsp_defs(arena, reg, "", d, 1);
    }
    cbm_registry_finalize(reg);
    cbm_registry_build_type_short_index(reg);
    reg->read_only = true; /* seal: shared Tier-2 registry is read-only during resolve */
    return reg;
}

/* Shared body of the Tier-2 cross entry points. Returns false when the
 * configured owner proof cannot be applied (see c_lsp.h); *status reports a
 * memo or depth failure of the walk (#1527), which dropped the walk's output. */
static bool c_lsp_cross_with_registry_run(
    CBMArena *arena, const char *source, int source_len, const char *module_qn, bool cpp_mode,
    CBMTypeRegistry *reg, const char **include_paths, const char **include_ns_qns,
    int include_count, TSTree *cached_tree, CBMResolvedCallArray *out,
    CBMSourceOrigin source_origin, const CBMFileResult *test_owners, bool test_macro_names,
    const CBMScopeMoveArray *scope_moves, CBMLSPStatus *status) {
    *status = CBM_LSP_COMPLETE;
    /* The retained or re-read source is the file on disk; read it the way the
     * per-file extract did (#1546), so the owner digest, the cached tree and
     * node text agree. */
    source = cbm_c_mask_crlf_splices(arena, source, source_len);
    if ((test_owners && test_owners->has_test_definition_owners &&
         source_origin != CBM_SOURCE_ORIGIN_RAW) ||
        !cbm_test_definition_owners_match(test_owners, source, source_len, cpp_mode,
                                          module_qn)) return false;

    if (!source || source_len == 0 || !out || !reg)
        return false;

    TSParser *parser = NULL;
    /* No source provenance is carried by cached_tree. Preserve the legacy
     * cache fast path only when no configured owner proof is being used. */
    TSTree *tree = test_owners && test_owners->has_test_definition_owners ? NULL : cached_tree;
    bool owns_tree = false;
    if (!tree) {
        parser = ts_parser_new();
        if (!parser)
            return false;
        const TSLanguage *ts_lang = cpp_mode ? tree_sitter_cpp() : tree_sitter_c();
        ts_parser_set_language(parser, ts_lang);
        tree = cbm_parse_source(parser, source, (uint32_t)source_len, (TSParseOptions){0});
        ts_parser_delete(parser);
        owns_tree = true;
        if (!tree)
            return false;
    }
    TSNode root = ts_tree_root_node(tree);

    CLSPContext ctx;
    c_lsp_init(&ctx, arena, source, source_len, reg, module_qn, cpp_mode, out);
    ctx.source_origin = source_origin;
    ctx.test_definition_owners = test_owners;
    ctx.test_macro_names = cpp_mode && test_macro_names;
    ctx.scope_moves = scope_moves;
    ctx.registry_shared = true; /* Tier-2 shared registry: read-only, see flag doc */
    for (int i = 0; i < include_count; i++) {
        c_lsp_add_include(&ctx, include_paths[i], include_ns_qns[i]);
    }
    c_memo_test_stage(&ctx, "cross");
    c_lsp_process_file(&ctx, root);

    if (owns_tree) {
        ts_tree_delete(tree);
    }
    *status = ctx.eval_failure;
    return c_test_owners_complete(&ctx);
}

/* Without a file result the extraction default holds: no configuration, so a
 * C++ file's GoogleTest heads are named (cbm_cpp_test_macro_names_on). */
bool cbm_run_c_lsp_cross_with_registry(CBMArena *arena, const char *source, int source_len,
                                       const char *module_qn, bool cpp_mode, CBMTypeRegistry *reg,
                                       const char **include_paths, const char **include_ns_qns,
                                       int include_count, TSTree *cached_tree,
                                       CBMResolvedCallArray *out) {
    return cbm_run_c_lsp_cross_with_registry_status(
               arena, source, source_len, module_qn, cpp_mode, reg, include_paths, include_ns_qns,
               include_count, cached_tree, out, cpp_mode, NULL) == CBM_LSP_COMPLETE;
}

CBMLSPStatus cbm_run_c_lsp_cross_with_registry_status(
    CBMArena *arena, const char *source, int source_len, const char *module_qn, bool cpp_mode,
    CBMTypeRegistry *reg, const char **include_paths, const char **include_ns_qns,
    int include_count, TSTree *cached_tree, CBMResolvedCallArray *out, bool test_macro_names,
    const CBMScopeMoveArray *scope_moves) {
    CBMLSPStatus status;
    (void)c_lsp_cross_with_registry_run(arena, source, source_len, module_qn, cpp_mode, reg,
                                        include_paths, include_ns_qns, include_count, cached_tree,
                                        out, CBM_SOURCE_ORIGIN_RAW, NULL, test_macro_names,
                                        scope_moves, &status);
    return status;
}

/* A walk stopped by a memo or depth failure (#1527) cannot have proved every
 * configured owner, so it returns false: the caller discards the output and
 * reports the owners as unverified. */
bool cbm_run_c_lsp_cross_with_registry_with_test_owners(
    CBMArena *arena, const char *source, int source_len, const char *module_qn, bool cpp_mode,
    CBMTypeRegistry *reg, const char **include_paths, const char **include_ns_qns,
    int include_count, TSTree *cached_tree, CBMResolvedCallArray *out,
    CBMSourceOrigin source_origin, const CBMFileResult *test_owners, bool test_macro_names) {
    CBMLSPStatus status;
    bool owners_ok = c_lsp_cross_with_registry_run(
        arena, source, source_len, module_qn, cpp_mode, reg, include_paths, include_ns_qns,
        include_count, cached_tree, out, source_origin, test_owners, test_macro_names,
        test_owners ? &test_owners->scope_moves : NULL, &status);
    return owners_ok && status == CBM_LSP_COMPLETE;
}

/* Shared body of the per-file-registry cross entry points; same contract as
 * c_lsp_cross_with_registry_run. */
static bool c_lsp_cross_run(CBMArena *arena, const char *source, int source_len,
                            const char *module_qn, bool cpp_mode, CBMLSPDef *defs, int def_count,
                            const char **include_paths, const char **include_ns_qns,
                            int include_count, TSTree *cached_tree, CBMResolvedCallArray *out,
                            CBMSourceOrigin source_origin, const CBMFileResult *test_owners,
                            bool test_macro_names, const CBMScopeMoveArray *scope_moves,
                            CBMLSPStatus *status) {
    *status = CBM_LSP_COMPLETE;
    /* Same bytes as the per-file extract (#1546); see
     * c_lsp_cross_with_registry_run. */
    source = cbm_c_mask_crlf_splices(arena, source, source_len);
    if ((test_owners && test_owners->has_test_definition_owners &&
         source_origin != CBM_SOURCE_ORIGIN_RAW) ||
        !cbm_test_definition_owners_match(test_owners, source, source_len, cpp_mode,
                                          module_qn)) return false;

    if (!source || source_len == 0 || !out)
        return false;

    CBMTypeRegistry reg;
    cbm_registry_init(&reg, arena);

    // Register stdlib
    cbm_c_stdlib_register(&reg, arena);
    if (cpp_mode)
        cbm_cpp_stdlib_register(&reg, arena);

    // Register pre-resolved out-of-line method aliases first so inline header
    // methods registered below always win plain name lookup.
    if (cpp_mode)
        c_register_out_of_line_method_aliases(arena, &reg, defs, def_count);
    // Register all defs (shared helper — def-driven)
    c_register_lsp_defs(arena, &reg, module_qn, defs, def_count);

    // Use cached tree if available, otherwise parse fresh
    TSParser *parser = NULL;
    /* No source provenance is carried by cached_tree. Preserve the legacy
     * cache fast path only when no configured owner proof is being used. */
    TSTree *tree = test_owners && test_owners->has_test_definition_owners ? NULL : cached_tree;
    bool owns_tree = false;
    if (!tree) {
        parser = ts_parser_new();
        if (!parser)
            return false;
        const TSLanguage *ts_lang = cpp_mode ? tree_sitter_cpp() : tree_sitter_c();
        ts_parser_set_language(parser, ts_lang);
        tree = cbm_parse_source(parser, source, (uint32_t)source_len, (TSParseOptions){0});
        ts_parser_delete(parser);
        owns_tree = true;
        if (!tree)
            return false;
    }

    TSNode root = ts_tree_root_node(tree);

    // Finalize registry — O(1) lookups. See go_lsp.c "3c. Finalize"
    // comment for the rationale (linear-scan fallback otherwise).
    cbm_registry_finalize(&reg);
    cbm_registry_build_type_short_index(&reg);

    // Initialize context and run
    CLSPContext ctx;
    c_lsp_init(&ctx, arena, source, source_len, &reg, module_qn, cpp_mode, out);
    ctx.source_origin = source_origin;
    ctx.test_definition_owners = test_owners;
    ctx.test_macro_names = cpp_mode && test_macro_names;
    ctx.scope_moves = scope_moves;

    // Add include mappings
    for (int i = 0; i < include_count; i++) {
        c_lsp_add_include(&ctx, include_paths[i], include_ns_qns[i]);
    }

    c_memo_test_stage(&ctx, "cross");
    c_lsp_process_file(&ctx, root);

    if (owns_tree) {
        ts_tree_delete(tree);
    }
    *status = ctx.eval_failure;
    return c_test_owners_complete(&ctx);
}

/* No file result: the extraction default without configuration, as for
 * cbm_run_c_lsp_cross_with_registry. */
bool cbm_run_c_lsp_cross(CBMArena *arena, const char *source, int source_len, const char *module_qn,
                         bool cpp_mode, CBMLSPDef *defs, int def_count, const char **include_paths,
                         const char **include_ns_qns, int include_count, TSTree *cached_tree,
                         CBMResolvedCallArray *out) {
    return cbm_run_c_lsp_cross_status(arena, source, source_len, module_qn, cpp_mode, defs,
                                      def_count, include_paths, include_ns_qns, include_count,
                                      cached_tree, out, cpp_mode, NULL) == CBM_LSP_COMPLETE;
}

CBMLSPStatus cbm_run_c_lsp_cross_status(CBMArena *arena, const char *source, int source_len,
                                        const char *module_qn, bool cpp_mode, CBMLSPDef *defs,
                                        int def_count, const char **include_paths,
                                        const char **include_ns_qns, int include_count,
                                        TSTree *cached_tree, CBMResolvedCallArray *out,
                                        bool test_macro_names,
                                        const CBMScopeMoveArray *scope_moves) {
    CBMLSPStatus status;
    (void)c_lsp_cross_run(arena, source, source_len, module_qn, cpp_mode, defs, def_count,
                          include_paths, include_ns_qns, include_count, cached_tree, out,
                          CBM_SOURCE_ORIGIN_RAW, NULL, test_macro_names, scope_moves, &status);
    return status;
}

/* Same owner contract as cbm_run_c_lsp_cross_with_registry_with_test_owners. */
bool cbm_run_c_lsp_cross_with_test_owners(CBMArena *arena, const char *source, int source_len,
                                          const char *module_qn, bool cpp_mode, CBMLSPDef *defs,
                                          int def_count, const char **include_paths,
                                          const char **include_ns_qns, int include_count,
                                          TSTree *cached_tree, CBMResolvedCallArray *out,
                                          CBMSourceOrigin source_origin,
                                          const CBMFileResult *test_owners, bool test_macro_names) {
    CBMLSPStatus status;
    bool owners_ok = c_lsp_cross_run(arena, source, source_len, module_qn, cpp_mode, defs,
                                     def_count, include_paths, include_ns_qns, include_count,
                                     cached_tree, out, source_origin, test_owners, test_macro_names,
                                     test_owners ? &test_owners->scope_moves : NULL, &status);
    return owners_ok && status == CBM_LSP_COMPLETE;
}

// --- Batch cross-file LSP ---

bool cbm_batch_c_lsp_cross(CBMArena *arena, CBMBatchCLSPFile *files, int file_count,
                           CBMResolvedCallArray *out) {
    if (!files || file_count <= 0 || !out)
        return true;

    bool complete = true;
    for (int f = 0; f < file_count; f++) {
        CBMBatchCLSPFile *file = &files[f];
        memset(&out[f], 0, sizeof(CBMResolvedCallArray));

        if (!file->source || file->source_len <= 0 || file->def_count <= 0)
            continue;

        // Per-file arena: registry + temp data freed after each file
        CBMArena file_arena;
        cbm_arena_init(&file_arena);

        CBMResolvedCallArray file_out;
        memset(&file_out, 0, sizeof(file_out));

        // Delegate to existing per-file function
        bool file_complete = cbm_run_c_lsp_cross(
            &file_arena, file->source, file->source_len, file->module_qn, file->cpp_mode,
            file->defs, file->def_count, file->include_paths, file->include_ns_qns,
            file->include_count, file->cached_tree, &file_out);

        complete = complete && file_complete;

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
                dst->source_origin = src->source_origin;
            }
        }

        cbm_arena_destroy(&file_arena);
    }
    return complete;
}
