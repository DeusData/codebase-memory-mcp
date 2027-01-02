#include "cbm.h"
#include "arena.h" // CBMArena, cbm_arena_sprintf
#include "helpers.h"
#include "lang_specs.h"
#include "macro_table.h"
#include "extract_unified.h"
#include "extract_url_fold.h" // URL constant folding (#706, #1147)
#include "foundation/constants.h"
#include "foundation/log.h"
#include "foundation/mem_core.h"
#include "extract_node_stack.h"
#include "service_patterns.h" // cbm_service_pattern_route_method (#952)
#include "tree_sitter/api.h"  // TSNode, ts_node_*
#include <limits.h>           // INT_MAX
#include <stdint.h>           // uint32_t, SIZE_MAX
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include "resolve_stats.h"
#if defined(CBM_KOTLIN_DEDUP_TEST_API) && CBM_KOTLIN_DEDUP_TEST_API
#include <stdatomic.h>
#endif

/* Max ancestor depth for Lean type-position check. */
enum { LEAN_MAX_PARENT_DEPTH = 20 };
/* Max positional args to scan for URL/string. */
enum { MAX_POSITIONAL_SCAN = 3 };
/* Max string arg length before rejection. */
enum { MAX_STRING_ARG_LEN = CBM_SZ_512 };
/* Min printable ASCII (space). */
enum { MIN_PRINTABLE = 0x20 };
/* Handler arg scan start index (skip first positional). */
enum { HANDLER_START_IDX = 1 };

/* Look up a module-level string constant by name. URL-builder entries share the
 * map but are not constants: a bare `thingPath` reference is the function, not
 * the URL it would build (issue #1009). */
static const char *lookup_string_constant(const CBMExtractCtx *ctx, const char *name) {
    if (!name || !name[0]) {
        return NULL;
    }
    const CBMStringConstantMap *map = &ctx->string_constants;
    for (int i = 0; i < map->count; i++) {
        if (!map->is_url_builder[i] && strcmp(map->names[i], name) == 0) {
            return map->values[i];
        }
    }
    return NULL;
}

static const char *lookup_url_builder(const CBMExtractCtx *ctx, const char *name) {
    if (!name || !name[0]) {
        return NULL;
    }
    const CBMStringConstantMap *map = &ctx->string_constants;
    for (int i = 0; i < map->count; i++) {
        if (map->is_url_builder[i] && strcmp(map->names[i], name) == 0) {
            return map->values[i];
        }
    }
    return NULL;
}

/* Check if a node type is a string literal */
static int is_string_like(const char *kind) {
    return (strcmp(kind, "string") == 0 || strcmp(kind, "string_literal") == 0 ||
            strcmp(kind, "interpreted_string_literal") == 0 ||
            strcmp(kind, "raw_string_literal") == 0 || strcmp(kind, "string_content") == 0 ||
            strcmp(kind, "line_string_literal") == 0);
}

/* Strip surrounding quotes from a string, return arena-allocated copy */
static const char *strip_quotes(CBMArena *a, const char *text) {
    if (!text || !text[0]) {
        return NULL;
    }
    int len = (int)strlen(text);
    if (len >= CBM_QUOTE_PAIR && (text[0] == '"' || text[0] == '\'')) {
        return cbm_arena_strndup(a, text + CBM_QUOTE_OFFSET, (size_t)(len - CBM_QUOTE_PAIR));
    }
    return text;
}

/* A constant reference in a folding language (#706, #1147): when it does not
 * fold to a usable value it stays unresolved -- the raw map entry may hold an
 * unresolved "{}" base and is never a URL on its own. */
static bool is_folded_reference(const CBMExtractCtx *ctx, const char *kind) {
    return cbm_url_fold_lang(ctx->language) &&
           (strcmp(kind, "identifier") == 0 || strcmp(kind, "member_expression") == 0);
}

// Callee suffixes for IRIS Python interop string-dispatch. Kept at file scope
// (not inside the function) to satisfy cppcheck variableScope.
static const char *s_py_dispatch_suffixes[] = {".classMethodValue",   ".classMethodVoid",
                                               ".classMethodBoolean", ".classMethodObject",
                                               ".invokeClassMethod",  NULL};

// Per-language callee-suffix dispatch table — returns a NULL-terminated list of
// method-name suffixes whose calls should be resolved by extracting class+method
// from the first two string arguments (e.g. IRIS Python interop). Kept here
// rather than in CBMLangSpec to avoid -Wmissing-field-initializers across 155
// language rows.
const char **cbm_string_dispatch_suffixes(CBMLanguage lang) {
    if (lang == CBM_LANG_PYTHON) {
        return s_py_dispatch_suffixes;
    }
    return NULL;
}

// Forward declarations
static char *extract_callee_name(CBMArena *a, TSNode node, const char *source, CBMLanguage lang);
static char *gotemplate_callee(CBMArena *a, TSNode node, const char *source);
static const char *strip_and_validate_string_arg(CBMArena *a, char *text);

// Lean 4: check if an apply node is inside a type annotation.
// Strategy: walk up to the nearest declaration boundary; if the apply falls
// inside that declaration's explicit_binder/implicit_binder, or before the
// body field, it's a type annotation. We check byte ranges: a call is valid
// only if it overlaps the body range of the enclosing declaration.
static bool lean_is_in_type_position(TSNode node) {
    TSNode cur = ts_node_parent(node);
    for (int depth = 0; depth < LEAN_MAX_PARENT_DEPTH; depth++) {
        if (ts_node_is_null(cur)) {
            return false;
        }
        const char *pk = ts_node_type(cur);
        // Inside a binder — definitely type position
        if (strcmp(pk, "explicit_binder") == 0 || strcmp(pk, "implicit_binder") == 0 ||
            strcmp(pk, "instance_binder") == 0) {
            return true;
        }
        // At a declaration boundary: check if apply is inside the body field
        if (strcmp(pk, "def") == 0 || strcmp(pk, "theorem") == 0 || strcmp(pk, "instance") == 0 ||
            strcmp(pk, "abbrev") == 0 || strcmp(pk, "structure") == 0 ||
            strcmp(pk, "inductive") == 0) {
            // Check if apply comes after the type annotation.
            // Strategy: if the node starts after the end of the "type" field, it's in value
            // position. If there's no "type" field, allow the call (no annotation to filter).
            TSNode type_field = ts_node_child_by_field_name(cur, TS_FIELD("type"));
            if (ts_node_is_null(type_field)) {
                return false; // no type annotation → allow call
            }
            uint32_t type_end = ts_node_end_byte(type_field);
            uint32_t node_start = ts_node_start_byte(node);
            // If apply starts after the type annotation ends, it's a value (call)
            if (node_start > type_end) {
                return false;
            }
            return true; // apply is within or before type annotation → type position
        }
        cur = ts_node_parent(cur);
    }
    return false;
}

/* Resolve a selector_expression that may chain through call_expressions.
 * Go pattern: pb.NewFooClient(conn).GetBar → "pb.NewFooClient.GetBar"
 * Without this, cbm_node_text returns full text including args/parens.
 * Iteratively walks the chain: selector → operand(call) → function(selector) → ... */
static char *resolve_chained_selector(CBMArena *a, TSNode sel, const char *source) {
    TSNode operand = ts_node_child_by_field_name(sel, TS_FIELD("operand"));
    TSNode field = ts_node_child_by_field_name(sel, TS_FIELD("field"));
    if (ts_node_is_null(operand) || ts_node_is_null(field) ||
        strcmp(ts_node_type(operand), "call_expression") != 0) {
        return cbm_node_text(a, sel, source);
    }

    /* Operand is a call_expression — extract its callee iteratively.
     * Walk: call_expression → function field → if selector_expression, repeat. */
    char *method = cbm_node_text(a, field, source);
    TSNode inner = operand;
    enum { MAX_CHAIN_DEPTH = 4 };
    for (int depth = 0; depth < MAX_CHAIN_DEPTH; depth++) {
        TSNode fn = ts_node_child_by_field_name(inner, TS_FIELD("function"));
        if (ts_node_is_null(fn)) {
            break;
        }
        const char *fnk = ts_node_type(fn);
        if (strcmp(fnk, "selector_expression") == 0) {
            /* Check if this selector also chains through a call */
            TSNode inner_op = ts_node_child_by_field_name(fn, TS_FIELD("operand"));
            if (!ts_node_is_null(inner_op) &&
                strcmp(ts_node_type(inner_op), "call_expression") == 0) {
                inner = inner_op;
                continue;
            }
        }
        /* Reached a non-chained callee — extract its text */
        char *base = cbm_node_text(a, fn, source);
        if (base && method) {
            return cbm_arena_sprintf(a, "%s.%s", base, method);
        }
        return method;
    }

    /* Fallback: just return the method name */
    return method;
}

// Strip a trailing generic argument list ("<...>" / "[...]") from a type name,
// returning the bare type identifier. Mutates an arena-owned copy in place.
static char *strip_generic_args(char *t) {
    if (!t) {
        return NULL;
    }
    char *angle = strchr(t, '<');
    if (angle) {
        *angle = '\0';
    }
    char *brack = strchr(t, '[');
    if (brack) {
        *brack = '\0';
    }
    return t;
}

// Pull the constructed type name out of a constructor/instantiation node:
//   new_expression               (TS/JS)  -> `constructor`/`type` field or first type child
//   object_creation_expression   (Java/C#/PHP) -> `type` field or first type child
//   instance_expression          (Scala)  -> nested type in the wrapped type/call
// Returns the bare type name (generic args stripped) or NULL if not a
// constructor node / no type found. Constructor calls resolve to the class's
// constructor (or the class node) downstream, producing a CALLS edge.
static char *extract_constructor_callee(CBMArena *a, TSNode node, const char *source,
                                        const char *nk) {
    if (strcmp(nk, "new_expression") != 0 && strcmp(nk, "object_creation_expression") != 0 &&
        strcmp(nk, "instance_expression") != 0) {
        return NULL;
    }

    // Preferred: explicit fields used by the various grammars.
    static const char *type_fields[] = {"constructor", "type", "name", NULL};
    for (const char **f = type_fields; *f; f++) {
        TSNode tn = ts_node_child_by_field_name(node, *f, (uint32_t)strlen(*f));
        if (!ts_node_is_null(tn)) {
            const char *tk = ts_node_type(tn);
            // For a generic_type wrapper, descend to the bare name child.
            if (strcmp(tk, "generic_type") == 0 && ts_node_named_child_count(tn) > 0) {
                tn = ts_node_named_child(tn, 0);
            }
            char *t = strip_generic_args(cbm_node_text(a, tn, source));
            if (t && t[0]) {
                return t;
            }
        }
    }

    // Fallback: first type-like named child (covers grammars that don't expose
    // a field, e.g. Scala's instance_expression wraps the type directly).
    uint32_t nc = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_named_child(node, i);
        const char *ck = ts_node_type(child);
        if (strcmp(ck, "type_identifier") == 0 || strcmp(ck, "identifier") == 0 ||
            strcmp(ck, "qualified_name") == 0 || strcmp(ck, "scoped_type_identifier") == 0 ||
            strcmp(ck, "qualified_identifier") == 0 || strcmp(ck, "name") == 0 ||
            strcmp(ck, "type") == 0 || strcmp(ck, "generic_type") == 0 ||
            strcmp(ck, "simple_type") == 0 || strcmp(ck, "stable_type_identifier") == 0 ||
            strcmp(ck, "user_type") == 0) {
            // Descend through a generic_type wrapper to the bare name.
            if (strcmp(ck, "generic_type") == 0 && ts_node_named_child_count(child) > 0) {
                child = ts_node_named_child(child, 0);
            }
            char *t = strip_generic_args(cbm_node_text(a, child, source));
            if (t && t[0]) {
                return t;
            }
        }
    }
    return NULL;
}

// Try common field-based callee resolution (function, name, method fields).
static TSNode unwrap_await_callee(TSNode node) {
    if (ts_node_is_null(node) || strcmp(ts_node_type(node), "await_expression") != 0 ||
        ts_node_named_child_count(node) == 0) {
        return node;
    }
    return ts_node_named_child(node, 0);
}

/* The name of the member a C# call's function is: `Run` in `n.Run` and in `n?.Run`, where the
 * binding after the condition has it. A null node for any other (`n?[0]` has none). */
static TSNode csharp_bound_name(TSNode func) {
    const char *kind = ts_node_type(func);
    if (strcmp(kind, "member_access_expression") == 0) {
        return ts_node_child_by_field_name(func, TS_FIELD("name"));
    }
    if (strcmp(kind, "conditional_access_expression") != 0) {
        return (TSNode){0};
    }
    TSNode binding = cbm_find_child_by_kind(func, "member_binding_expression");
    return ts_node_is_null(binding) ? binding
                                    : ts_node_child_by_field_name(binding, TS_FIELD("name"));
}

static char *extract_callee_from_fields(CBMArena *a, TSNode node, const char *source,
                                        CBMLanguage lang) {
    // Try "function" field
    TSNode func_node = ts_node_child_by_field_name(node, TS_FIELD("function"));
    func_node = unwrap_await_callee(func_node);
    if (!ts_node_is_null(func_node)) {
        const char *fk = ts_node_type(func_node);
        /* Rust turbofish calls wrap the ordinary callee in a
         * `generic_function` node. Normalize that wrapper before applying the
         * common callee-kind checks so `f::<T>()`, `path::f::<N>()`, and
         * `receiver.method::<T>()` retain the same callee text as plain calls.
         * Keep this language-gated: other grammars use this node name for
         * different shapes and have their own language-specific handling. */
        if (lang == CBM_LANG_RUST && strcmp(fk, "generic_function") == 0) {
            TSNode inner = ts_node_child_by_field_name(func_node, TS_FIELD("function"));
            if (!ts_node_is_null(inner)) {
                func_node = inner;
                fk = ts_node_type(func_node);
            }
        }
        if (strcmp(fk, "selector_expression") == 0) {
            return resolve_chained_selector(a, func_node, source);
        }
        if (lang == CBM_LANG_CSHARP && (strcmp(fk, "member_access_expression") == 0 ||
                                        strcmp(fk, "conditional_access_expression") == 0)) {
            /* the name alone: csharp_plain_callee puts the receiver before it */
            TSNode name = csharp_bound_name(func_node);
            return ts_node_is_null(name) ? NULL : cbm_node_text(a, name, source);
        }
        TSNode member = strcmp(fk, "field_expression") == 0
                            ? ts_node_child_by_field_name(func_node, TS_FIELD("field"))
                            : (TSNode){0};
        if (!ts_node_is_null(member) && strcmp(ts_node_type(member), "template_method") == 0) {
            TSNode mname = ts_node_child_by_field_name(member, TS_FIELD("name"));
            if (!ts_node_is_null(mname)) {
                uint32_t start = ts_node_start_byte(func_node);
                return cbm_arena_strndup(a, source + start, ts_node_end_byte(mname) - start);
            }
        }
        if (strcmp(fk, "identifier") == 0 || strcmp(fk, "simple_identifier") == 0 ||
            strcmp(fk, "attribute") == 0 || strcmp(fk, "member_expression") == 0 ||
            strcmp(fk, "field_expression") == 0 || strcmp(fk, "dot") == 0 ||
            strcmp(fk, "function") == 0 || strcmp(fk, "dotted_identifier") == 0 ||
            strcmp(fk, "member_access_expression") == 0 || strcmp(fk, "scoped_identifier") == 0 ||
            strcmp(fk, "qualified_identifier") == 0 ||
            /* ReScript: call_expression `function` field is a value_identifier
             * (or value_identifier_path for module-qualified calls). */
            strcmp(fk, "value_identifier") == 0 || strcmp(fk, "value_identifier_path") == 0) {
            return cbm_node_text(a, func_node, source);
        }
        // C++ explicit template call f<T>(args): the `function` field is a
        // template_function whose `name` child is the bare callee (identifier
        // "identity" or qualified_identifier "ns::f"). Without this the whole
        // "identity<int>" text would never be produced as a textual callee, so
        // no CALLS edge — and the LSP's lsp_template resolution has nothing to
        // attach to. Return the name child so the join recovers the bare method.
        if (strcmp(fk, "template_function") == 0) {
            TSNode tname = ts_node_child_by_field_name(func_node, TS_FIELD("name"));
            if (!ts_node_is_null(tname)) {
                return cbm_node_text(a, tname, source);
            }
        }
        // R member call: module$fn() — function node is an extract_operator
        // with lhs (object) and rhs (method). Emit "module.fn" so it resolves
        // like other member calls (#219). Previously dropped → no CALLS edge.
        if (strcmp(fk, "extract_operator") == 0) {
            TSNode lhs = ts_node_child_by_field_name(func_node, TS_FIELD("lhs"));
            TSNode rhs = ts_node_child_by_field_name(func_node, TS_FIELD("rhs"));
            if (!ts_node_is_null(rhs)) {
                char *rt = cbm_node_text(a, rhs, source);
                if (!ts_node_is_null(lhs)) {
                    char *lt = cbm_node_text(a, lhs, source);
                    if (lt && lt[0] && rt && rt[0]) {
                        return cbm_arena_sprintf(a, "%s.%s", lt, rt);
                    }
                }
                return rt;
            }
        }
    }

    // Try "name" field (Java method_invocation)
    TSNode name_node = ts_node_child_by_field_name(node, TS_FIELD("name"));
    if (!ts_node_is_null(name_node)) {
        char *name = cbm_node_text(a, name_node, source);
        TSNode obj = ts_node_child_by_field_name(node, TS_FIELD("object"));
        if (!ts_node_is_null(obj) && name) {
            char *obj_text = cbm_node_text(a, obj, source);
            if (obj_text && obj_text[0]) {
                return cbm_arena_sprintf(a, "%s.%s", obj_text, name);
            }
        }
        return name;
    }

    // Ruby: "method" + "receiver" fields
    TSNode method_node = ts_node_child_by_field_name(node, TS_FIELD("method"));
    if (!ts_node_is_null(method_node)) {
        char *method = cbm_node_text(a, method_node, source);
        TSNode recv = ts_node_child_by_field_name(node, TS_FIELD("receiver"));
        if (!ts_node_is_null(recv) && method) {
            char *recv_text = cbm_node_text(a, recv, source);
            if (recv_text && recv_text[0]) {
                return cbm_arena_sprintf(a, "%s.%s", recv_text, method);
            }
        }
        return method;
    }

    return NULL;
}

// Haskell/OCaml: extract callee from apply/infix nodes.
/* Apply-style node kinds whose function head can nest another application. */
static bool fp_is_apply_kind(const char *kind) {
    return strcmp(kind, "apply") == 0 || strcmp(kind, "application_expression") == 0 ||
           strcmp(kind, "exp_apply") == 0;
}

static char *extract_fp_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    /* Curried application `f a b …` nests one apply node per argument on the
     * function head. Walk that left spine iteratively: recursing once per
     * application makes stack use follow the parse-tree depth of the indexed
     * file, and a long enough chain runs out. The other descendant finders in
     * this tree are already depth-bounded.
     *
     * Reassigning node/nk before continuing leaves the fall-through below
     * operating on the innermost apply node — where the recursive form left it. */
    while (fp_is_apply_kind(nk) && ts_node_child_count(node) > 0) {
        TSNode callee = ts_node_child(node, 0);
        const char *ck = ts_node_type(callee);
        if (strcmp(ck, "identifier") == 0 || strcmp(ck, "variable") == 0 ||
            strcmp(ck, "constructor") == 0 || strcmp(ck, "value_path") == 0 ||
            /* PureScript: exp_apply's function head is an `exp_name` whose
             * text is the (possibly qualified) function name. */
            strcmp(ck, "exp_name") == 0) {
            return cbm_node_text(a, callee, source);
        }
        if (!fp_is_apply_kind(ck)) {
            break;
        }
        node = callee;
        nk = ck;
    }
    if (strcmp(nk, "infix") == 0 || strcmp(nk, "infix_expression") == 0) {
        TSNode op = ts_node_child_by_field_name(node, TS_FIELD("operator"));
        if (!ts_node_is_null(op)) {
            return cbm_node_text(a, op, source);
        }
        enum { INFIX_MIN_CHILDREN = 3, INFIX_OP_IDX = 1 };
        if (ts_node_child_count(node) >= INFIX_MIN_CHILDREN) {
            return cbm_node_text(a, ts_node_child(node, INFIX_OP_IDX), source);
        }
    }
    return NULL;
}

/* Scala's named infix call `xs contains n` is the method call `xs.contains(n)`
 * (#2366): its callee is written that way, so whatever reads a member call's
 * receiver reads it here too. A name that ends in ':' belongs to the right
 * operand. A receiver that is an operator expression itself (`xs map f contains
 * n`) is a value of a type nothing here shows, written `_`: a chain that copied
 * its left side at every step would grow with the square of its length. A
 * symbolic operator (`a + b`, `x :: xs`) stays the bare operator. A line that
 * starts with an operator (`&& check(x)`) parses as `check` between `&&` and
 * `(x)`: an operator is no receiver, and `check` stays the plain call it is. */
static char *extract_scala_infix_callee(CBMArena *a, TSNode node, const char *source) {
    TSNode op = ts_node_child_by_field_name(node, TS_FIELD("operator"));
    char *name = ts_node_is_null(op) ? NULL : cbm_node_text(a, op, source);
    if (!name || strcmp(ts_node_type(op), "identifier") != 0) {
        return name;
    }
    bool right = name[0] && name[strlen(name) - SKIP_ONE] == ':';
    TSNode receiver = right ? ts_node_child_by_field_name(node, TS_FIELD("right"))
                            : ts_node_child_by_field_name(node, TS_FIELD("left"));
    const char *rk = ts_node_is_null(receiver) ? "operator_identifier" : ts_node_type(receiver);
    if (strcmp(rk, "operator_identifier") == 0) {
        return name;
    }
    if (strcmp(rk, "infix_expression") == 0 || strcmp(rk, "prefix_expression") == 0) {
        return cbm_arena_sprintf(a, "_.%s", name);
    }
    return cbm_arena_sprintf(a, "%s.%s", cbm_node_text(a, receiver, source), name);
}

// Wolfram: extract callee from apply, skipping LHS of set definitions.
static char *extract_wolfram_callee(CBMArena *a, TSNode node, const char *source) {
    TSNode parent = ts_node_parent(node);
    if (!ts_node_is_null(parent)) {
        const char *pk = ts_node_type(parent);
        if ((strcmp(pk, "set_delayed_top") == 0 || strcmp(pk, "set_top") == 0 ||
             strcmp(pk, "set_delayed") == 0 || strcmp(pk, "set") == 0) &&
            ts_node_named_child_count(parent) > 0 &&
            ts_node_eq(ts_node_named_child(parent, 0), node)) {
            return NULL;
        }
    }
    if (ts_node_named_child_count(node) > 0) {
        TSNode head = ts_node_named_child(node, 0);
        const char *hk = ts_node_type(head);
        if (strcmp(hk, "user_symbol") == 0 || strcmp(hk, "builtin_symbol") == 0) {
            return cbm_node_text(a, head, source);
        }
    }
    return NULL;
}

// Language-specific callee extraction for FP and niche languages.
// Swift callee extraction from call/constructor expressions.
static TSNode swift_trailing_closure_inner(TSNode node) {
    if (ts_node_is_null(node) || strcmp(ts_node_type(node), "call_expression") != 0) {
        return (TSNode){0};
    }
    TSNode inner = ts_node_named_child(node, 0);
    if (ts_node_is_null(inner) || strcmp(ts_node_type(inner), "call_expression") != 0) {
        return (TSNode){0};
    }
    TSNode suffix = cbm_find_child_by_kind(node, "call_suffix");
    if (ts_node_is_null(suffix) ||
        !ts_node_is_null(cbm_find_child_by_kind(suffix, "value_arguments")) ||
        (ts_node_is_null(cbm_find_child_by_kind(suffix, "lambda_literal")) &&
         ts_node_is_null(cbm_find_child_by_kind(node, "lambda_literal")))) {
        return (TSNode){0};
    }
    return inner;
}

static TSNode swift_call_base(TSNode node) {
    TSNode inner = swift_trailing_closure_inner(node);
    while (!ts_node_is_null(inner)) {
        node = inner;
        inner = swift_trailing_closure_inner(node);
    }
    return node;
}

static char *extract_swift_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "call_expression") != 0 && strcmp(nk, "constructor_expression") != 0) {
        return NULL;
    }
    TSNode wrapped = swift_trailing_closure_inner(ts_node_parent(node));
    if (!ts_node_is_null(wrapped) && ts_node_eq(wrapped, node)) {
        return NULL;
    }
    node = swift_call_base(node);
    if (ts_node_named_child_count(node) > 0) {
        TSNode callee = ts_node_named_child(node, 0);
        const char *ck = ts_node_type(callee);
        if (strcmp(ck, "simple_identifier") == 0 || strcmp(ck, "navigation_expression") == 0) {
            return cbm_node_text(a, callee, source);
        }
    }
    return NULL;
}

// A Perl sub/method name is an identifier: it starts with a letter or '_',
// contains only [A-Za-z0-9_] plus the '::' package separator, and is never a
// string/config literal. tree-sitter-perl mis-parses config lines in .cgi /
// heredoc-heavy files into call-shaped nodes whose "callee" is a dotted config
// token (e.g. "log4perl.appender.File.utf8"); rejecting non-identifier text
// here stops those from becoming bogus CALLS edges. Any '.', whitespace, quote,
// or '/' disqualifies the token.
static bool perl_is_identifier_callee(const char *name) {
    if (!name || !name[0]) {
        return false;
    }
    unsigned char c0 = (unsigned char)name[0];
    if (!(isalpha(c0) || c0 == '_')) {
        return false;
    }
    for (const char *p = name; *p; p++) {
        unsigned char c = (unsigned char)*p;
        if (isalnum(c) || c == '_') {
            continue;
        }
        if (c == ':') {
            // Only the '::' package separator is allowed: require an adjacent
            // pair, and reject a lone ':', ':::', or a trailing '::'.
            if (p[1] != ':' || p[2] == ':' || p[2] == '\0') {
                return false;
            }
            p++; // consume the second ':'; the loop's p++ moves past the pair
            continue;
        }
        return false; // '.', space, quote, '/', etc. → not a sub/method name
    }
    return true;
}

// Callee extraction for scripting languages (Elixir, Perl, PHP, Kotlin, MATLAB).
static char *extract_scripting_callee(CBMArena *a, TSNode node, const char *source,
                                      CBMLanguage lang, const char *nk) {
    if (lang == CBM_LANG_ELIXIR && strcmp(nk, "binary_operator") == 0) {
        /* The grammar exposes the operator as an exact field. Reading the bytes
         * between operands also captured binding punctuation in definition
         * heads; those containers are not invocations. */
        TSNode op = ts_node_child_by_field_name(node, TS_FIELD("operator"));
        if (ts_node_is_null(op)) {
            return NULL;
        }
        char *operator_name = cbm_node_text(a, op, source);
        if (!operator_name || strcmp(operator_name, "=") == 0 || strcmp(operator_name, "<-") == 0 ||
            strcmp(operator_name, "->") == 0 || strcmp(operator_name, "\\\\") == 0 ||
            strcmp(operator_name, "::") == 0 || strcmp(operator_name, "when") == 0) {
            return NULL;
        }
        return operator_name;
    }
    if (lang == CBM_LANG_ELIXIR && strcmp(nk, "call") == 0 && ts_node_child_count(node) > 0) {
        TSNode first = ts_node_child(node, 0);
        const char *fk = ts_node_type(first);
        if (strcmp(fk, "identifier") == 0 || strcmp(fk, "dot") == 0) {
            return cbm_node_text(a, first, source);
        }
        return NULL;
    }
    if (lang == CBM_LANG_PERL && ts_node_child_count(node) > 0) {
        // Pull the actual sub/method name token rather than blindly taking
        // child(0). Grammar (verified against the vendored parser):
        //   method_call_expression   : field `method`   ($obj->m / Class->m)
        //   function_call_expression : field `function` (foo(); name with '.'
        //                              from a config-string misparse lands here)
        //   ambiguous_function_call_expression : field `function`
        //   func1op_call_expression  : builtin keyword as child(0) (no field)
        TSNode name_node = ts_node_child_by_field_name(node, TS_FIELD("method"));
        if (ts_node_is_null(name_node)) {
            name_node = ts_node_child_by_field_name(node, TS_FIELD("function"));
        }
        if (ts_node_is_null(name_node)) {
            name_node = ts_node_child(node, 0);
        }
        char *pn = cbm_node_text(a, name_node, source);
        // Reject anything that is not a bare Perl sub/method identifier (config
        // strings, quoted literals, paths) so no spurious CALLS edge is emitted.
        return perl_is_identifier_callee(pn) ? pn : NULL;
    }
    if (lang == CBM_LANG_PHP) {
        TSNode func_node = ts_node_child_by_field_name(node, TS_FIELD("function"));
        if (ts_node_is_null(func_node)) {
            func_node = ts_node_child_by_field_name(node, TS_FIELD("name"));
        }
        char *pn = ts_node_is_null(func_node) ? NULL : cbm_node_text(a, func_node, source);
        return pn;
    }
    if (lang == CBM_LANG_KOTLIN && ts_node_child_count(node) > 0) {
        return cbm_node_text(a, ts_node_child(node, 0), source);
    }
    if (lang == CBM_LANG_MATLAB && strcmp(nk, "command") == 0 && ts_node_child_count(node) > 0) {
        return cbm_node_text(a, ts_node_child(node, 0), source);
    }
    return NULL;
}

// ObjC: extract callee from message_expression selector.
static char *extract_objc_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "message_expression") != 0) {
        return NULL;
    }
    TSNode selector = ts_node_child_by_field_name(node, TS_FIELD("selector"));
    return ts_node_is_null(selector) ? NULL : cbm_node_text(a, selector, source);
}

/* tree-sitter-elixir gives a call's arguments node no field name, so it is
 * found positionally. Mirrors elixir_call_args() in extract_defs.c, which the
 * definition side has always used for the same reason. */
static TSNode elixir_call_arguments_fallback(TSNode node) {
    TSNode args = ts_node_child_by_field_name(node, TS_FIELD("arguments"));
    if (ts_node_is_null(args) && ts_node_child_count(node) > 1) {
        args = ts_node_child(node, 1);
    }
    return args;
}

// Erlang: extract callee from call node's first child.
static char *extract_erlang_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "call") != 0 || ts_node_child_count(node) == 0) {
        return NULL;
    }
    return cbm_node_text(a, ts_node_child(node, 0), source);
}

static bool call_node_contains(TSNode outer, TSNode inner) {
    return !ts_node_is_null(outer) && !ts_node_is_null(inner) &&
           ts_node_start_byte(outer) <= ts_node_start_byte(inner) &&
           ts_node_end_byte(outer) >= ts_node_end_byte(inner);
}

static bool call_node_text_equals(const char *source, TSNode node, const char *expected) {
    if (!source || ts_node_is_null(node) || !expected) {
        return false;
    }
    uint32_t start = ts_node_start_byte(node);
    uint32_t end = ts_node_end_byte(node);
    size_t expected_len = strlen(expected);
    return end >= start && (size_t)(end - start) == expected_len &&
           memcmp(source + start, expected, expected_len) == 0;
}

static bool call_node_text_in(TSNode node, const char *source, const char *const *values) {
    for (const char *const *value = values; *value; value++) {
        if (call_node_text_equals(source, node, *value)) {
            return true;
        }
    }
    return false;
}

static bool lisp_definition_head(CBMLanguage lang, TSNode head, const char *source) {
    static const char *const clojure_scheme_racket_heads[] = {"defn",
                                                              "defn-",
                                                              "def",
                                                              "defmacro",
                                                              "defmulti",
                                                              "defmethod",
                                                              "defprotocol",
                                                              "defrecord",
                                                              "deftype",
                                                              "definterface",
                                                              "defonce",
                                                              "define",
                                                              "define-syntax",
                                                              "define-values",
                                                              "define-syntax-rule",
                                                              "define-struct",
                                                              "define-record-type",
                                                              "define/contract",
                                                              "struct",
                                                              NULL};
    static const char *const common_lisp_heads[] = {
        "defun",       "defmacro", "defgeneric", "defmethod", "defvar", "defparameter",
        "defconstant", "deftype",  "defstruct",  "defclass",  NULL};

    return call_node_text_in(head, source,
                             lang == CBM_LANG_COMMONLISP ? common_lisp_heads
                                                         : clojure_scheme_racket_heads);
}

static bool lisp_list_is_definition_role(CBMLanguage lang, TSNode node, const char *source) {
    uint32_t count = ts_node_named_child_count(node);
    if (count > 0 && lisp_definition_head(lang, ts_node_named_child(node, 0), source)) {
        return true;
    }

    for (TSNode parent = ts_node_parent(node); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        const char *parent_kind = ts_node_type(parent);
        if (lang == CBM_LANG_COMMONLISP &&
            (strcmp(parent_kind, "defun_header") == 0 || strcmp(parent_kind, "lambda_list") == 0)) {
            return true;
        }
        if (lang == CBM_LANG_EMACSLISP && (strcmp(parent_kind, "function_definition") == 0 ||
                                           strcmp(parent_kind, "macro_definition") == 0)) {
            TSNode parameters = ts_node_child_by_field_name(parent, TS_FIELD("parameters"));
            return call_node_contains(parameters, node);
        }
        if ((strcmp(parent_kind, "list") == 0 || strcmp(parent_kind, "list_lit") == 0) &&
            ts_node_named_child_count(parent) >= 2 &&
            lisp_definition_head(lang, ts_node_named_child(parent, 0), source)) {
            /* `(define (name args) body)` nests the signature list in the
             * definition's second form. Body lists remain genuine calls. */
            return call_node_contains(ts_node_named_child(parent, 1), node);
        }
    }
    return false;
}

static bool call_node_has_direct_token(TSNode node, const char *token) {
    uint32_t count = ts_node_child_count(node);
    for (uint32_t i = 0; i < count; i++) {
        if (strcmp(ts_node_type(ts_node_child(node, i)), token) == 0) {
            return true;
        }
    }
    return false;
}

/* Whether the target of a Julia assignment makes it a short function definition: `f(x) = 1`,
 * `f(x)::Int = 1`, `f(x::T) where T = 1`, `a + b = 1`. Any other target is a place that is
 * written, and the calls in it run: `cells[pick()] = 1`, `table().size = 1`. */
static bool julia_target_is_function_head(TSNode target) {
    while (!ts_node_is_null(target) && (strcmp(ts_node_type(target), "typed_expression") == 0 ||
                                        strcmp(ts_node_type(target), "where_expression") == 0)) {
        target = ts_node_named_child(target, 0);
    }
    return !ts_node_is_null(target) && (strcmp(ts_node_type(target), "call_expression") == 0 ||
                                        strcmp(ts_node_type(target), "binary_expression") == 0);
}

static bool julia_call_is_definition_head(TSNode node) {
    for (TSNode parent = ts_node_parent(node); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "assignment") == 0 || strcmp(kind, "function_definition") == 0 ||
            strcmp(kind, "short_function_definition") == 0) {
            TSNode head = ts_node_named_child(parent, 0);
            if (strcmp(kind, "assignment") == 0 && !julia_target_is_function_head(head)) {
                return false;
            }
            return call_node_contains(head, node);
        }
    }
    return false;
}

static bool typst_call_is_let_pattern(TSNode node) {
    for (TSNode parent = ts_node_parent(node); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        if (strcmp(ts_node_type(parent), "let") == 0) {
            TSNode pattern = ts_node_child_by_field_name(parent, TS_FIELD("pattern"));
            return call_node_contains(pattern, node);
        }
    }
    return false;
}

static bool agda_expr_is_definition_role(TSNode node) {
    for (TSNode parent = ts_node_parent(node); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "lhs") == 0 || strcmp(kind, "typed_binding") == 0 ||
            strcmp(kind, "signature") == 0 || strcmp(kind, "type_signature") == 0 ||
            strcmp(kind, "data_signature") == 0 || strcmp(kind, "record_signature") == 0) {
            return true;
        }
        if (strcmp(kind, "function") == 0) {
            /* A ':' function line is a type signature. In an '=' definition,
             * lhs expressions were rejected above and rhs applications remain
             * executable calls. */
            return call_node_has_direct_token(parent, ":");
        }
    }
    return false;
}

static TSNode elixir_call_arguments(TSNode call) {
    TSNode arguments = ts_node_child_by_field_name(call, TS_FIELD("arguments"));
    if (ts_node_is_null(arguments) && ts_node_child_count(call) > 1) {
        arguments = ts_node_child(call, 1);
    }
    return arguments;
}

static bool elixir_call_head_in(TSNode call, const char *source, const char *const *heads) {
    return ts_node_child_count(call) > 0 &&
           call_node_text_in(ts_node_child(call, 0), source, heads);
}

/* A definition's head declares a name; it is never a call to it. The head under
 * a guard is not the def's first argument -- `def f(x) when g` parses its whole
 * head as a `when` binary_operator -- so the plain node comparison below stopped
 * recognising it, and the inner `f(x)` was recorded as a call to `f`. Under the
 * widened span that phantom lands inside the function's own node, and cbm.c
 * decides self-recursion by line containment, so an ordinary two-clause guarded
 * function reported itself recursive. `recursive` is a queryable node property
 * and seeds the cycle detection in pass_complexity, so that is a load-bearing
 * signal, not a cosmetic one. The suppression therefore travels with the fold
 * rather than following it.
 *
 * The head comes from cbm_elixir_def_head_is (helpers.c) rather than a private
 * peel here, because three files read this same node and all three have to
 * agree on which node is the head, or a node one of them is treating as a
 * definition name is recorded by another as a reference to that very name:
 *   - extract_defs.c, extract_elixir_func_def, unwraps it to NAME the
 *     definition. It and this file disagreeing mints the phantom above.
 *   - extract_usages.c, is_elixir_def_binding, treats an identifier inside that
 *     head as a binding occurrence rather than a reference, which is what keeps
 *     a head suppressed here from re-emerging as a USAGE edge: a suppression in
 *     one extractor of the unified walk only REMOVES a phantom if the others
 *     also decline the node. The two files ask different questions of the same
 *     helper -- this one whether the node IS the head or a `when` wrapper above
 *     it, that one whether the node sits INSIDE the head -- so there is one
 *     definition of the head and they cannot drift apart. That containment
 *     stops at the head rather than covering the whole `when` operator, which
 *     is deliberate in the other direction: only the parameters being BOUND are
 *     excluded, and a parameter READ in the guard is a reference, exactly as
 *     the same read in the body is.
 *   - extract_unified.c, compute_elixir_func_qn, resolves a def's QN to open
 *     the function's call scope and reads the head through the same helper.
 *     Handed the `when` operator instead it returns NULL, no scope is pushed,
 *     and every call in a guarded body is sourced from the File rather than
 *     from the enclosing Function. That failure is independent of the two above
 *     because it decides edge SOURCE, not edge existence.
 *
 * Suppressing the head does not only delete edges; it moves metadata on edges
 * that SURVIVE, and that is worth stating because a caller reading an edge's
 * `line` will see a different number than before. `edges` is UNIQUE on
 * (source, target, type), so where the def-head phantom happened to be the
 * dedup survivor for a pair, deleting it promotes some other row for that same
 * pair and the surviving edge takes that row's `line`.
 *
 * Measured by indexing one 970-file Elixir lib tree with the binary built from
 * this commit's parent and with this one, and diffing the `edges` rows out of
 * the two SQLite stores keyed on (source QN, target QN, type): 2,436 edges go
 * and NONE is added -- 2,104 CALLS and 332 USAGE. Of the 119,696 edges that
 * survive, 1,054 record a different `line`.
 *
 * The typespec attributes -- `@spec f(t) :: u` and the @callback / @type family
 * -- put the declared name in a `call` node too, and are deliberately NOT
 * suppressed here. A def head can be, because extract_usages.c already treats a
 * def's first argument as a binding. Nothing there treats a typespec subject as
 * one, so declining it in this walk would not remove its phantom, it would
 * RELABEL it: handle_usages reaches the bare identifier handle_calls just
 * declined and mints a USAGE onto the same function, which under
 * UNIQUE(source, target, type) is a separate row that no longer collides with
 * the real call it used to hide behind, and which pass_importance then counts.
 * A typespec phantom has to be removed before any extractor sees it, by
 * skipping the whole subtree in the unified walk. */
static bool elixir_call_is_definition_role(TSNode node, const char *source) {
    static const char *const structural_heads[] = {"def", "defp", "defmacro", "defmodule", NULL};
    static const char *const function_heads[] = {"def", "defp", "defmacro", NULL};
    if (elixir_call_head_in(node, source, structural_heads)) {
        return true;
    }

    for (TSNode parent = ts_node_parent(node); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        if (strcmp(ts_node_type(parent), "call") != 0 ||
            !elixir_call_head_in(parent, source, function_heads)) {
            continue;
        }
        TSNode arguments = elixir_call_arguments(parent);
        TSNode signature = ts_node_named_child_count(arguments) > 0
                               ? ts_node_named_child(arguments, 0)
                               : arguments;
        return cbm_elixir_def_head_is(signature, node);
    }
    return false;
}

static bool call_node_is_definition_container(CBMLanguage lang, TSNode node, const char *source) {
    const char *kind = ts_node_type(node);
    if ((lang == CBM_LANG_CLOJURE || lang == CBM_LANG_SCHEME || lang == CBM_LANG_RACKET ||
         lang == CBM_LANG_COMMONLISP || lang == CBM_LANG_EMACSLISP) &&
        (strcmp(kind, "list") == 0 || strcmp(kind, "list_lit") == 0)) {
        return lisp_list_is_definition_role(lang, node, source);
    }
    if (lang == CBM_LANG_JULIA &&
        (strcmp(kind, "call_expression") == 0 || strcmp(kind, "broadcast_call_expression") == 0)) {
        return julia_call_is_definition_head(node);
    }
    if (lang == CBM_LANG_TYPST && strcmp(kind, "call") == 0) {
        return typst_call_is_let_pattern(node);
    }
    if (lang == CBM_LANG_AGDA && strcmp(kind, "expr") == 0) {
        return agda_expr_is_definition_role(node);
    }
    /* A guarded head is a `when` binary_operator, not a `call`, and Elixir's
     * call node types include binary_operator -- so the head reaches this walk
     * and must be able to answer that it is a definition. A paren-less clause
     * (`def f when g`) has no inner call at all, so the operator node itself
     * reaches extract_callee_name and, with no callee of its own, takes that
     * function's last resort -- the first identifier child -- minting a phantom
     * CALLS edge onto the very function being defined.
     *
     * That last resort overrides a deliberate NULL for every Elixir
     * binary_operator extract_scripting_callee declines (`=`, `<-`, `->`, `\\`,
     * `::`, `when`), so `def g(c \\ 2)` still emits a phantom `c` and
     * `e = target(d)` a phantom `e`. That is the pre-existing behaviour for
     * those operators and is untouched here: only a `when` operator is
     * admitted, so an operator definition's own head (`def a + b`) stays an
     * ordinary node, as it was before guards were handled at all. */
    return lang == CBM_LANG_ELIXIR &&
           (strcmp(kind, "call") == 0 || cbm_elixir_is_when_guard(node)) &&
           elixir_call_is_definition_role(node, source);
}

// Lisp dialects: a call is a list (`list` / `list_lit`) whose head (first named
// child) is the function symbol (`symbol` / `sym_lit`). Generic field/first-child
// extraction misses it because the head is not an `identifier` node.
/* Chialisp: a head atom that is a CLVM primitive/opcode, or a Chialisp
 * syntax/binding/def keyword, is NOT a call — emit no CALLS edge. Sourced from
 * the clvm_tools_rs keyword set and the clvm_rs operator set. The def and
 * include heads are here too so `(defun ...)`/`(include ...)` never mint a
 * phantom call to their own keyword. `export` and `namespace` are in THIS set
 * even though they are deliberately NOT definition heads: `(export foo)` names
 * a function already defined in the same file, so it is neither a call nor a
 * second definition of it. Real helpers that merely look primitive —
 * sha256tree, the curry helpers — are deliberately absent, so they pass through
 * and resolve normally. */
static bool chialisp_head_is_not_call(const char *t) {
    if (!t) {
        return true;
    }
    static const char *filtered[] = {
        /* --- CLVM primitives (VM ops) --- */
        "q", "a", "i", "c", "f", "r", "l", "x", "=", ">s", "sha256", "substr", "strlen", "concat",
        "+", "-", "*", "/", "divmod", ">", "ash", "lsh", "logand", "logior", "logxor", "lognot",
        "point_add", "pubkey_for_exp", "not", "any", "all", "softfork", "coinid", "g1_subtract",
        "g1_multiply", "g1_negate", "g2_add", "g2_subtract", "g2_multiply", "g2_negate", "g1_map",
        "g2_map", "bls_pairing_identity", "bls_verify", "modpow", "%", "secp256k1_verify",
        "secp256r1_verify", "keccak256",
        /* --- Chialisp syntax / binding / intrinsics (not calls or defs) --- */
        "quote", "qq", "unquote", "&rest", "let", "let*", "assign", "assign-inline",
        "assign-lambda", "lambda", "mod", "if", "list", "com", "opt", "@", "@*env*", "print",
        /* --- def / export / include heads (never a call) --- */
        "defun", "defun-inline", "defmacro", "defmac", "defconstant", "defconst", "namespace",
        "export", "embed-file", "compile-file", "include", NULL};
    for (int i = 0; filtered[i]; i++) {
        if (strcmp(t, filtered[i]) == 0) {
            return true;
        }
    }
    return false;
}

/* True when `node` (a `list`) sits in a BINDER position rather than an
 * application position: a `(defun NAME (params) ...)` parameter list, a
 * `(mod (ARGS) ...)` curried-argument list, a `(lambda (x) ...)` parameter
 * list, or a `let` binding container / one of its binding pairs.
 *
 * A binder NAMES things; it is not an invocation. Without this every function's
 * parameter list would mint a CALLS edge to its own first parameter — on
 * `(defun check_conditions (HEIGHTLOCK conditions) ...)` that is a phantom call
 * to HEIGHTLOCK, and real Chialisp is mostly such definitions.
 *
 * Cost note: this compares `node` against the parent's first three forms rather
 * than computing `node`'s own index. Searching for the index would scan all of
 * the parent's children, and since this runs once per child, a single list of N
 * forms would cost O(N^2) — `condition_codes.clib` is one list of forty, and a
 * generated table is one list of thousands. Reading forms 1 and 2 is O(1). */
static bool chialisp_node_is_binder_list(CBMArena *a, TSNode node, const char *source) {
    /* At most two levels: the binder itself, and one binding pair inside a
     * `let` binding container. Bounded on purpose — never an ancestor walk. */
    for (int level = 0; level < 2; level++) {
        TSNode parent = ts_node_parent(node);
        if (ts_node_is_null(parent) || strcmp(ts_node_type(parent), "list") != 0) {
            return false;
        }
        TSNode head = cbm_lisp_named_child_skip_comments(parent, 0);
        if (!ts_node_is_null(head) && strcmp(ts_node_type(head), "symbol") == 0) {
            char *ht = cbm_node_text(a, head, source);
            if (!ht) {
                return false;
            }
            /* `(defun NAME (params) ...)` — the params are the third form. */
            if (strcmp(ht, "defun") == 0 || strcmp(ht, "defun-inline") == 0 ||
                strcmp(ht, "defmacro") == 0 || strcmp(ht, "defmac") == 0) {
                TSNode params = cbm_lisp_named_child_skip_comments(parent, 2);
                return !ts_node_is_null(params) && ts_node_eq(params, node);
            }
            /* `(mod (ARGS) ...)`, `(lambda (x) ...)`, `(let ((a 1)) ...)`. */
            if (strcmp(ht, "mod") == 0 || strcmp(ht, "lambda") == 0 || strcmp(ht, "let") == 0 ||
                strcmp(ht, "let*") == 0) {
                TSNode binder = cbm_lisp_named_child_skip_comments(parent, 1);
                return !ts_node_is_null(binder) && ts_node_eq(binder, node);
            }
            return false;
        }
        /* The head is not a symbol, so `parent` may itself be a let-binding
         * container and `node` one of its pairs — retry one level up. */
        node = parent;
    }
    return false;
}

static char *extract_lisp_callee(CBMArena *a, TSNode node, const char *source, const char *nk,
                                 CBMLanguage lang) {
    if (strcmp(nk, "list") != 0 && strcmp(nk, "list_lit") != 0) {
        return NULL;
    }
    if (ts_node_named_child_count(node) > 0) {
        TSNode head = ts_node_named_child(node, 0);
        const char *hk = ts_node_type(head);
        if (strcmp(hk, "symbol") == 0 || strcmp(hk, "sym_lit") == 0 ||
            strcmp(hk, "identifier") == 0) {
            char *ht = cbm_node_text(a, head, source);
            /* Drop CLVM ops / syntax / def heads, binder positions, and
             * anything inside quoted data — a quoted form is a value, not an
             * invocation. */
            if (lang == CBM_LANG_CHIALISP &&
                (chialisp_head_is_not_call(ht) || chialisp_node_is_binder_list(a, node, source) ||
                 cbm_lisp_node_in_quote(a, node, source))) {
                return NULL;
            }
            return ht;
        }
    }
    return NULL;
}

// F#: application_expression head is a long_identifier_or_op wrapper, not a bare
// identifier, so extract_fp_callee's accepted-type list would miss it.
static char *extract_fsharp_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "application_expression") != 0 || ts_node_named_child_count(node) == 0) {
        return NULL;
    }
    TSNode head = ts_node_named_child(node, 0);
    const char *hk = ts_node_type(head);
    if (strcmp(hk, "long_identifier_or_op") == 0 || strcmp(hk, "long_identifier") == 0 ||
        strcmp(hk, "identifier") == 0) {
        return cbm_node_text(a, head, source);
    }
    return NULL;
}

// CSS: a `call_expression` (e.g. `url(...)`, `calc(...)`) carries its callee on a
// plain `function_name` child rather than a `function`/`name` field, so generic
// field/first-child resolution misses it.
static char *extract_css_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "call_expression") != 0) {
        return NULL;
    }
    TSNode fn = cbm_find_child_by_kind(node, "function_name");
    return ts_node_is_null(fn) ? NULL : cbm_node_text(a, fn, source);
}

// Linker scripts expose the builtin in the exact `function:` field as a
// `symbol`. Keep the `arguments:` subtree separate so symbols passed to the
// builtin remain value usages.
static char *extract_linkerscript_callee(CBMArena *a, TSNode node, const char *source,
                                         const char *nk) {
    if (strcmp(nk, "call_expression") != 0) {
        return NULL;
    }
    TSNode function = ts_node_child_by_field_name(node, TS_FIELD("function"));
    if (ts_node_is_null(function) || strcmp(ts_node_type(function), "symbol") != 0) {
        return NULL;
    }
    return cbm_node_text(a, function, source);
}

// PowerShell: a `command` node's callee is its `command_name` child.
static char *extract_powershell_callee(CBMArena *a, TSNode node, const char *source,
                                       const char *nk) {
    if (strcmp(nk, "command") != 0) {
        return NULL;
    }
    uint32_t n = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < n; i++) {
        TSNode c = ts_node_named_child(node, i);
        if (strcmp(ts_node_type(c), "command_name") == 0) {
            return cbm_node_text(a, c, source);
        }
    }
    return NULL;
}

// Ada: procedure_call_statement / function_call carry the callee in a `name` field.
static char *extract_ada_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "procedure_call_statement") != 0 && strcmp(nk, "function_call") != 0) {
        return NULL;
    }
    TSNode name = ts_node_child_by_field_name(node, TS_FIELD("name"));
    if (!ts_node_is_null(name)) {
        return cbm_node_text(a, name, source);
    }
    if (ts_node_named_child_count(node) > 0) {
        TSNode head = ts_node_named_child(node, 0);
        const char *hk = ts_node_type(head);
        if (strcmp(hk, "name") == 0 || strcmp(hk, "identifier") == 0) {
            return cbm_node_text(a, head, source);
        }
    }
    return NULL;
}

/* PL/SQL: ref_call → referenced_element. Package-qualified calls use
 * ref_name_parent.ref_name (e.g. UTIL_PKG.CALC_SALARY); bare calls use
 * ref_name alone. */
static char *extract_plsql_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "ref_call") != 0) {
        return NULL;
    }
    TSNode ref = cbm_find_child_by_kind(node, "referenced_element");
    if (ts_node_is_null(ref)) {
        return NULL;
    }
    TSNode parent = ts_node_child_by_field_name(ref, TS_FIELD("ref_name_parent"));
    TSNode name = ts_node_child_by_field_name(ref, TS_FIELD("ref_name"));
    if (!ts_node_is_null(parent) && !ts_node_is_null(name)) {
        char *p = cbm_node_text(a, parent, source);
        char *n = cbm_node_text(a, name, source);
        if (p && n && p[0] && n[0]) {
            return cbm_arena_sprintf(a, "%s.%s", p, n);
        }
    }
    if (!ts_node_is_null(name)) {
        return cbm_node_text(a, name, source);
    }
    return cbm_node_text(a, ref, source);
}

// Solidity: a call_expression's callee is on the `function` field, wrapped in an
// `expression` node (call_expression -> function:expression -> identifier). Descend
// left-most through expression wrappers until we reach the identifier/member.
static char *extract_solidity_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "call_expression") != 0 && strcmp(nk, "call") != 0) {
        return NULL;
    }
    TSNode head = ts_node_child_by_field_name(node, TS_FIELD("function"));
    if (ts_node_is_null(head) && ts_node_named_child_count(node) > 0) {
        head = ts_node_named_child(node, 0);
    }
    // Unwrap nested `expression` wrappers down to the callee identifier/member.
    for (int depth = 0; depth < 4 && !ts_node_is_null(head); depth++) {
        const char *hk = ts_node_type(head);
        if (strcmp(hk, "identifier") == 0 || strcmp(hk, "member_expression") == 0 ||
            strcmp(hk, "member_access") == 0) {
            return cbm_node_text(a, head, source);
        }
        if (strcmp(hk, "expression") == 0 && ts_node_named_child_count(head) > 0) {
            head = ts_node_named_child(head, 0);
            continue;
        }
        break;
    }
    return NULL;
}

// Groovy: function_call's first named child is the callee identifier (the generic
// first-child fallback misses it because child 0 is anonymous).
static char *extract_groovy_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "function_call") != 0 && strcmp(nk, "juxt_function_call") != 0) {
        return NULL;
    }
    if (ts_node_named_child_count(node) > 0) {
        TSNode head = ts_node_named_child(node, 0);
        if (!ts_node_is_null(head) && strcmp(ts_node_type(head), "identifier") == 0) {
            return cbm_node_text(a, head, source);
        }
    }
    return NULL;
}

// WGSL: callee is nested type_constructor_or_function_call_expression ->
// type_declaration -> identifier. Descend left-most until an identifier.
static char *extract_wgsl_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "type_constructor_or_function_call_expression") != 0) {
        return NULL;
    }
    TSNode head = node;
    while (ts_node_named_child_count(head) > 0 && strcmp(ts_node_type(head), "identifier") != 0) {
        head = ts_node_named_child(head, 0);
    }
    if (strcmp(ts_node_type(head), "identifier") == 0) {
        return cbm_node_text(a, head, source);
    }
    return NULL;
}

static bool dart_selector_has_arguments(TSNode node) {
    return !ts_node_is_null(node) && strcmp(ts_node_type(node), "selector") == 0 &&
           !ts_node_is_null(cbm_find_child_by_kind(node, "argument_part"));
}

static bool dart_node_text_is(TSNode node, const char *source, const char *text) {
    if (ts_node_is_null(node)) {
        return false;
    }
    uint32_t start = ts_node_start_byte(node);
    size_t len = strlen(text);
    return ts_node_end_byte(node) - start == len && memcmp(source + start, text, len) == 0;
}

/* Dart has no call node: each `selector` follows what it applies to. The
 * identifier before one is invoked when that selector is the argument list, or
 * leads to it as `!(...)`, `.call(...)`, `?.call(...)` or `!.call(...)`. A type
 * name also keeps its member selector (`Api.create()`, a static or
 * named-constructor call). Any other member selector reads a field, or calls a
 * method on the value, not the value (#3074). Null when nothing is invoked. */
static TSNode dart_invoked_identifier(TSNode selector, const char *source) {
    TSNode id = ts_node_prev_named_sibling(selector);
    if (ts_node_is_null(id) || strcmp(ts_node_type(id), "identifier") != 0) {
        return (TSNode){0};
    }
    if (dart_selector_has_arguments(selector)) {
        return id;
    }
    TSNode step = selector;
    bool passed = false;
    if (dart_node_text_is(step, source, "!")) {
        step = ts_node_next_named_sibling(step);
        passed = true;
    }
    if (dart_node_text_is(step, source, ".call") || dart_node_text_is(step, source, "?.call")) {
        step = ts_node_next_named_sibling(step);
        passed = true;
    }
    if (passed && dart_selector_has_arguments(step)) {
        return id;
    }
    const char *name = source + ts_node_start_byte(id);
    while (*name == '_') {
        name++;
    }
    return isupper((unsigned char)*name) ? id : (TSNode){0};
}

// Dart: the callee identifier precedes its `selector` as a sibling;
// `new_expression`'s first named child is the type.
static char *extract_dart_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "selector") == 0) {
        TSNode id = dart_invoked_identifier(node, source);
        return ts_node_is_null(id) ? NULL : cbm_node_text(a, id, source);
    }
    if (strcmp(nk, "new_expression") == 0 && ts_node_named_child_count(node) > 0) {
        TSNode head = ts_node_named_child(node, 0);
        const char *hk = ts_node_type(head);
        if (strcmp(hk, "identifier") == 0 || strcmp(hk, "type_identifier") == 0) {
            return cbm_node_text(a, head, source);
        }
    }
    return NULL;
}

// SCSS: an `@include foo;` is an include_statement whose callee is its
// `identifier` child (the mixin name).
static char *extract_scss_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "include_statement") == 0) {
        TSNode id = cbm_find_child_by_kind(node, "identifier");
        return ts_node_is_null(id) ? NULL : cbm_node_text(a, id, source);
    }
    /* SCSS @function call `double($x)` is a call_expression whose callee is a
     * `function_name` child (there is no `function` field), so the generic
     * field-based resolver returns NULL and the call is dropped — no CALLS edge
     * to the in-file @function. */
    if (strcmp(nk, "call_expression") == 0) {
        TSNode fn = cbm_find_child_by_kind(node, "function_name");
        if (!ts_node_is_null(fn)) {
            return cbm_node_text(a, fn, source);
        }
    }
    return NULL;
}

// SQL: an `invocation` node's callee is nested object_reference > `name` field
// (the same shape as a create_function's name).
static char *extract_sql_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "invocation") != 0) {
        return NULL;
    }
    TSNode oref = cbm_find_child_by_kind(node, "object_reference");
    if (ts_node_is_null(oref)) {
        return NULL;
    }
    TSNode nm = ts_node_child_by_field_name(oref, TS_FIELD("name"));
    return ts_node_is_null(nm) ? NULL : cbm_node_text(a, nm, source);
}

// COBOL: a `CALL 'HELPER'` is a call_statement whose `x` field is a string
// literal naming the called program; the callee is that string sans quotes.
static char *extract_cobol_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "call_statement") != 0) {
        return NULL;
    }
    TSNode x = ts_node_child_by_field_name(node, TS_FIELD("x"));
    if (ts_node_is_null(x)) {
        x = cbm_find_child_by_kind(node, "string");
    }
    if (ts_node_is_null(x)) {
        return NULL;
    }
    char *text = cbm_node_text(a, x, source);
    return (char *)strip_and_validate_string_arg(a, text);
}

// Elm: a `function_call_expr` has a `target` field; the callee identifier is
// target > value_expr > `name` field (value_qid) > lower_case_identifier.
static char *extract_elm_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "function_call_expr") != 0) {
        return NULL;
    }
    TSNode target = ts_node_child_by_field_name(node, TS_FIELD("target"));
    if (ts_node_is_null(target)) {
        return NULL;
    }
    TSNode ve = strcmp(ts_node_type(target), "value_expr") == 0
                    ? target
                    : cbm_find_child_by_kind(target, "value_expr");
    if (ts_node_is_null(ve)) {
        return NULL;
    }
    TSNode qid = ts_node_child_by_field_name(ve, TS_FIELD("name"));
    if (ts_node_is_null(qid)) {
        qid = cbm_find_child_by_kind(ve, "value_qid");
    }
    if (ts_node_is_null(qid)) {
        return NULL;
    }
    TSNode id = cbm_find_child_by_kind(qid, "lower_case_identifier");
    if (ts_node_is_null(id)) {
        // module-qualified call: emit the whole qualified id text
        return cbm_node_text(a, qid, source);
    }
    return cbm_node_text(a, id, source);
}

// Jsonnet: a `functioncall` node's callee is its first `id` child (the called
// binding name); the generic field path misses it (no `function`/`name` field).
static char *extract_jsonnet_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "functioncall") != 0) {
        return NULL;
    }
    TSNode id = cbm_find_child_by_kind(node, "id");
    return ts_node_is_null(id) ? NULL : cbm_node_text(a, id, source);
}

// Nickel: function application is `applicative` and curries left-associatively:
// `f x y` parses as `(applicative t1:(applicative t1:f t2:x) t2:y)`. A real call
// node carries a `t2` (argument) field; a bare value (`applicative
// (record_operand (atom (ident))))` wraps every expression and has no `t2`, so it
// is NOT a call. We also skip applicatives whose parent is itself an applicative
// (the inner partial-application nodes) so a curried call emits exactly one edge,
// keyed on the leftmost ident reached by descending the `t1` chain.
// (`infix_expr` is binary operator application, not a call, and is excluded from
// nickel_call_types.)
static char *extract_nickel_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "applicative") != 0) {
        return NULL;
    }
    // Not an application unless it has an argument (`t2`).
    if (ts_node_is_null(ts_node_child_by_field_name(node, TS_FIELD("t2")))) {
        return NULL;
    }
    // Emit only at the outermost applicative of a curried chain.
    TSNode parent = ts_node_parent(node);
    if (!ts_node_is_null(parent) && strcmp(ts_node_type(parent), "applicative") == 0) {
        return NULL;
    }
    enum { NICKEL_APPLY_DEPTH = 8 };
    TSNode cur = node;
    for (int depth = 0; depth < NICKEL_APPLY_DEPTH && !ts_node_is_null(cur); depth++) {
        const char *ck = ts_node_type(cur);
        if (strcmp(ck, "ident") == 0) {
            return cbm_node_text(a, cur, source);
        }
        // Descend the function side: the `t1` field for curried applicatives, or
        // the wrapper's first named child (record_operand -> atom -> ident).
        TSNode next = ts_node_child_by_field_name(cur, TS_FIELD("t1"));
        if (ts_node_is_null(next) && ts_node_named_child_count(cur) > 0) {
            next = ts_node_named_child(cur, 0);
        }
        if (ts_node_is_null(next) || ts_node_eq(next, cur)) {
            break;
        }
        cur = next;
    }
    return NULL;
}

// Pkl: `unqualifiedAccessExpr` / `qualifiedAccessExpr` are the same node whether
// they are a call (`helper(a)`) or a bare property read (`host`) — the only
// discriminator is an `argumentList` child, so both are gated on it. For a
// qualified call the method name is the `identifier` child that is not the
// `receiver`; the receiver is prefixed only when it is itself a plain name
// (`utils.fallback(a)` -> "utils.fallback", module-qualified, which cbm.c
// shortens to the last dotted segment when resolving). A receiver that is itself
// a call must NOT be prefixed: `s.trim().toLowerCase()` -> "toLowerCase", since
// the receiver's text carries parens and would never resolve.
// `newExpr` resolves to its `declaredType` so `new Server {}` links to the class.
static char *extract_pkl_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "newExpr") == 0) {
        // `new { ... }` with an inferred type has no declaredType child.
        TSNode dt = cbm_find_child_by_kind(node, "declaredType");
        return ts_node_is_null(dt) ? NULL : cbm_node_text(a, dt, source);
    }

    bool qualified = strcmp(nk, "qualifiedAccessExpr") == 0;
    if (!qualified && strcmp(nk, "unqualifiedAccessExpr") != 0) {
        return NULL;
    }
    // No argument list -> property read, not a call.
    if (ts_node_is_null(cbm_find_child_by_kind(node, "argumentList"))) {
        return NULL;
    }

    TSNode recv = ts_node_child_by_field_name(node, TS_FIELD("receiver"));
    TSNode name = (TSNode){0};
    uint32_t nc = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_named_child(node, i);
        if (!ts_node_is_null(recv) && ts_node_eq(child, recv)) {
            continue;
        }
        if (strcmp(ts_node_type(child), "identifier") == 0) {
            name = child;
            break;
        }
    }
    if (ts_node_is_null(name)) {
        return NULL;
    }
    char *mn = cbm_node_text(a, name, source);
    if (!mn || !mn[0]) {
        return NULL;
    }
    if (!qualified || ts_node_is_null(recv)) {
        return mn;
    }
    if (strcmp(ts_node_type(recv), "unqualifiedAccessExpr") == 0 &&
        ts_node_is_null(cbm_find_child_by_kind(recv, "argumentList"))) {
        char *rt = cbm_node_text(a, recv, source);
        if (rt && rt[0]) {
            return cbm_arena_sprintf(a, "%s.%s", rt, mn);
        }
    }
    return mn;
}

// Typst: a `call` node's callee is its `item` field (an ident), matching the
// def-side resolution of `#let greet(name) = ...`.
static char *extract_typst_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "call") != 0) {
        return NULL;
    }
    TSNode item = ts_node_child_by_field_name(node, TS_FIELD("item"));
    return ts_node_is_null(item) ? NULL : cbm_node_text(a, item, source);
}

// Meson: a builtin invocation (`executable(...)`, `dependency(...)`) is a
// `normal_command` whose `command` field is the called identifier.
static char *extract_meson_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "normal_command") != 0) {
        return NULL;
    }
    TSNode cmd = ts_node_child_by_field_name(node, TS_FIELD("command"));
    return ts_node_is_null(cmd) ? NULL : cbm_node_text(a, cmd, source);
}

// Descend left-most through wrapper nodes to the first identifier-bearing leaf.
// Used by HDL call nodes whose callee identifier is nested under one or more
// grammar wrappers (Verilog tf_call -> simple_identifier; SystemVerilog
// tf_call -> hierarchical_identifier -> simple_identifier).
static char *first_leaf_identifier(CBMArena *a, TSNode node, const char *source) {
    TSNode cur = node;
    for (int depth = 0; depth < 8 && !ts_node_is_null(cur); depth++) {
        const char *k = ts_node_type(cur);
        if (strcmp(k, "simple_identifier") == 0 || strcmp(k, "identifier") == 0 ||
            strcmp(k, "word") == 0 || strcmp(k, "name") == 0 || strcmp(k, "qid") == 0) {
            char *t = cbm_node_text(a, cur, source);
            return (t && t[0]) ? t : NULL;
        }
        if (ts_node_named_child_count(cur) == 0) {
            return NULL;
        }
        cur = ts_node_named_child(cur, 0);
    }
    return NULL;
}

// Verilog / SystemVerilog: a function_subroutine_call wraps
// subroutine_call -> tf_call -> [hierarchical_identifier ->] simple_identifier.
// Descend to the first identifier leaf to name the callee.
static char *extract_hdl_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "function_subroutine_call") != 0 && strcmp(nk, "subroutine_call") != 0 &&
        strcmp(nk, "tf_call") != 0 && strcmp(nk, "system_tf_call") != 0) {
        return NULL;
    }
    return first_leaf_identifier(a, node, source);
}

// VHDL: `add(x, 1)` parses as `(name (library_function) (parenthesis_group ...))`
// inside a `simple_expression` (the function-call / indexed-name ambiguity). The
// call_node_types set targets `parenthesis_group`; the callee is its immediately
// preceding named sibling (a `library_function`/`identifier`/`name` token).
static char *extract_vhdl_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "parenthesis_group") != 0) {
        return NULL;
    }
    TSNode prev = ts_node_prev_named_sibling(node);
    if (ts_node_is_null(prev)) {
        return NULL;
    }
    const char *pk = ts_node_type(prev);
    if (strcmp(pk, "library_function") == 0 || strcmp(pk, "identifier") == 0 ||
        strcmp(pk, "name") == 0 || strcmp(pk, "simple_name") == 0) {
        char *t = cbm_node_text(a, prev, source);
        return (t && t[0]) ? t : NULL;
    }
    return NULL;
}

// NASM: a `call`/`jmp`-style instruction is an `actual_instruction` whose
// `instruction:` field is the mnemonic word and whose first operand word is the
// target label. Only treat call/jump mnemonics as calls; everything else (add,
// mov, ret, ...) is plain data-flow, not a call.
static char *extract_nasm_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "call_syntax_expression") == 0) {
        TSNode base = ts_node_child_by_field_name(node, TS_FIELD("base"));
        return ts_node_is_null(base) ? NULL : first_leaf_identifier(a, base, source);
    }
    if (strcmp(nk, "actual_instruction") != 0) {
        return NULL;
    }
    TSNode mnem = ts_node_child_by_field_name(node, TS_FIELD("instruction"));
    if (ts_node_is_null(mnem)) {
        return NULL;
    }
    char *m = cbm_node_text(a, mnem, source);
    if (!m || (strcmp(m, "call") != 0 && strcmp(m, "jmp") != 0 && strcmp(m, "je") != 0 &&
               strcmp(m, "jne") != 0 && strcmp(m, "jz") != 0 && strcmp(m, "jnz") != 0)) {
        return NULL;
    }
    TSNode ops = ts_node_child_by_field_name(node, TS_FIELD("operands"));
    if (ts_node_is_null(ops) || ts_node_named_child_count(ops) == 0) {
        return NULL;
    }
    return first_leaf_identifier(a, ts_node_named_child(ops, 0), source);
}

// LLVM-IR: a `call`/`invoke` is an `instruction_call` whose `callee:` field is a
// `value -> var -> global_var` chain (e.g. `@inner`). Strip the leading sigil.
static char *extract_llvm_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "instruction_call") != 0) {
        return NULL;
    }
    TSNode callee = ts_node_child_by_field_name(node, TS_FIELD("callee"));
    if (ts_node_is_null(callee)) {
        return NULL;
    }
    char *t = first_leaf_identifier(a, callee, source);
    if (!t) {
        t = cbm_node_text(a, callee, source);
    }
    if (t && (t[0] == '@' || t[0] == '%')) {
        return t + 1;
    }
    return t;
}

// FunC: a `function_application` carries the callee on its `function:` field.
static char *extract_func_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "function_application") != 0) {
        return NULL;
    }
    TSNode fn = ts_node_child_by_field_name(node, TS_FIELD("function"));
    return ts_node_is_null(fn) ? NULL : cbm_node_text(a, fn, source);
}

// Nix: an `apply_expression` (`f x`) carries the applied function on its
// `function:` field. The head is a `variable_expression` whose `name` is the
// callee identifier; curried application (`f x y`) nests apply_expressions, so
// descend the `function` chain to the head variable_expression. The generic
// field resolver does not recognise `variable_expression`, so without this the
// call to `addOne` would never be captured.
static char *extract_nix_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "apply_expression") != 0) {
        return NULL;
    }
    TSNode fn = ts_node_child_by_field_name(node, TS_FIELD("function"));
    for (int depth = 0; depth < 8 && !ts_node_is_null(fn); depth++) {
        const char *fk = ts_node_type(fn);
        if (strcmp(fk, "apply_expression") == 0) {
            fn = ts_node_child_by_field_name(fn, TS_FIELD("function"));
            continue;
        }
        if (strcmp(fk, "variable_expression") == 0) {
            TSNode nm = ts_node_child_by_field_name(fn, TS_FIELD("name"));
            return ts_node_is_null(nm) ? NULL : cbm_node_text(a, nm, source);
        }
        if (strcmp(fk, "identifier") == 0) {
            return cbm_node_text(a, fn, source);
        }
        return NULL;
    }
    return NULL;
}

// Agda has no fields. A plain application is the exact adjacency shape
// `expr(atom, atom, ...)`; operator/type expressions also have multiple named
// children, but include an anonymous operator token and must not become calls.
static TSNode agda_application_head_atom(TSNode node) {
    if (strcmp(ts_node_type(node), "expr") != 0 || ts_node_named_child_count(node) < 2 ||
        ts_node_child_count(node) != ts_node_named_child_count(node)) {
        return (TSNode){0};
    }
    uint32_t count = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < count; i++) {
        if (strcmp(ts_node_type(ts_node_named_child(node, i)), "atom") != 0) {
            return (TSNode){0};
        }
    }
    return ts_node_named_child(node, 0);
}

static TSNode agda_head_qid(TSNode head) {
    TSNode current = head;
    for (int depth = 0; depth < 8 && !ts_node_is_null(current); depth++) {
        if (strcmp(ts_node_type(current), "qid") == 0) {
            return current;
        }
        if (ts_node_named_child_count(current) == 0) {
            break;
        }
        current = ts_node_named_child(current, 0);
    }
    return (TSNode){0};
}

static char *extract_agda_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "expr") != 0) {
        return NULL;
    }
    TSNode qid = agda_head_qid(agda_application_head_atom(node));
    return ts_node_is_null(qid) ? NULL : cbm_node_text(a, qid, source);
}

// Make: `$(shell ...)` is a `shell_function` node; the callee is the literal
// `shell` keyword. tree-sitter-make also exposes `function_call` for other
// builtins ($(wildcard ...), $(patsubst ...)).
static char *extract_make_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "shell_function") == 0) {
        return cbm_arena_strndup(a, "shell", 5);
    }
    if (strcmp(nk, "function_call") == 0) {
        TSNode fn = ts_node_child_by_field_name(node, TS_FIELD("function"));
        if (ts_node_is_null(fn) && ts_node_named_child_count(node) > 0) {
            fn = ts_node_named_child(node, 0);
        }
        return ts_node_is_null(fn) ? NULL : cbm_node_text(a, fn, source);
    }
    return NULL;
}

// Just: a recipe dependency `recipe: dep` is a `dependency` node whose `name:`
// field is the referenced recipe.
static char *extract_just_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "dependency") != 0) {
        return NULL;
    }
    TSNode name = ts_node_child_by_field_name(node, TS_FIELD("name"));
    if (ts_node_is_null(name) && ts_node_named_child_count(node) > 0) {
        name = ts_node_named_child(node, 0);
    }
    return ts_node_is_null(name) ? NULL : cbm_node_text(a, name, source);
}

// Puppet: `include foo` is an `include_statement`; the callee is the literal
// `include` keyword (the class/identifier args are resolved as separate refs).
static char *extract_puppet_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "include_statement") == 0) {
        return cbm_arena_strndup(a, "include", 7);
    }
    if (strcmp(nk, "function_call") == 0) {
        if (ts_node_named_child_count(node) > 0) {
            TSNode head = ts_node_named_child(node, 0);
            if (strcmp(ts_node_type(head), "identifier") == 0) {
                return cbm_node_text(a, head, source);
            }
        }
    }
    return NULL;
}

// VB6/VBA: resolve the callee text of a call-shaped node.
//   call_statement        `Foo 1` / `Call Foo(1)` / `obj.Bar x`  -> field `callee`
//   call_expression       `y = Foo(1)` / `obj.Items(1)`          -> field `function`
//   raise_event_statement `RaiseEvent Changed(x)`                -> field `event`
// The callee node is an identifier, a qualified_member_expression (`obj.Method`,
// emitted dotted so the resolver's last-segment match finds `Method`), an
// implicit_member_expression (`.Method` inside a With block — bare member name),
// or a nested call_expression (`a(1)(2)` / `obj.Items(1).Name`) that we unwrap.
// The text is returned as written: extract_vb6_callee strips a type character.
// `implicit_member` (may be NULL) is set when the callee is a `.Member`.
static char *vb6_callee_written(CBMArena *a, TSNode node, const char *source, const char *nk,
                                bool *implicit_member) {
    enum { VB6_CALLEE_UNWRAP_MAX = 4 };
    TSNode callee = {0};
    if (strcmp(nk, "call_statement") == 0) {
        callee = ts_node_child_by_field_name(node, TS_FIELD("callee"));
    } else if (strcmp(nk, "call_expression") == 0) {
        callee = ts_node_child_by_field_name(node, TS_FIELD("function"));
    } else if (strcmp(nk, "raise_event_statement") == 0) {
        callee = ts_node_child_by_field_name(node, TS_FIELD("event"));
    }
    for (int depth = 0; depth < VB6_CALLEE_UNWRAP_MAX && !ts_node_is_null(callee); depth++) {
        const char *ck = ts_node_type(callee);
        char *text = NULL;
        if (strcmp(ck, "identifier") == 0 || strcmp(ck, "qualified_member_expression") == 0) {
            text = cbm_node_text(a, callee, source);
        } else if (strcmp(ck, "implicit_member_expression") == 0) {
            TSNode m = ts_node_child_by_field_name(callee, TS_FIELD("member"));
            text = ts_node_is_null(m) ? NULL : cbm_node_text(a, m, source);
            if (text && implicit_member) {
                *implicit_member = true;
            }
        }
        if (text) {
            return text;
        }
        if (strcmp(ck, "implicit_member_expression") == 0) {
            return NULL;
        }
        if (strcmp(ck, "call_expression") == 0) {
            callee = ts_node_child_by_field_name(callee, TS_FIELD("function"));
            continue;
        }
        break;
    }
    return NULL;
}

static char *extract_vb6_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    char *text = vb6_callee_written(a, node, source, nk, NULL);
    if (text) {
        cbm_vb6_strip_type_suffix(text); /* `GetText$()` calls GetText */
    }
    return text;
}

/* The facts a VB6 call's written callee gives: a type character (`Left$(s,
 * 3)`, CBMCall.vb6_type_char) and a `.Member` in a With of another object
 * than Me (CBMCall.vb6_with_member, from the walk's With frame). */
static void vb6_callee_facts(CBMArena *a, TSNode node, const char *source, const WalkState *state,
                             CBMCall *call) {
    bool implicit_member = false;
    char *text = vb6_callee_written(a, node, source, ts_node_type(node), &implicit_member);
    call->vb6_with_member =
        implicit_member && cbm_walk_vb6_with_member(state, ts_node_start_byte(node));
    size_t len = text ? strlen(text) : 0;
    char *stripped = len > 1 ? cbm_arena_strndup(a, text, len) : NULL;
    if (stripped) {
        cbm_vb6_strip_type_suffix(stripped);
        call->vb6_type_char = strlen(stripped) < len;
    }
}

/* VB.NET `New A.B.C(...)`: the grammar parses `New A` as a complete
 * object_creation_expression (no argument list, no initializer) and `.B.C` as
 * member accesses on it, so the enclosing invocation or indexing node is the
 * real constructor call. True for that incomplete `New A` when a member access
 * follows it; `New Foo().Bar()` creates a Foo and calls Bar, and `As New Foo`
 * without parentheses constructs a Foo.
 *
 * The member access is recognised by the '.' after the node (blanks aside),
 * not by ts_node_parent: that descends from the root, scanning siblings at
 * every level, once per `New` in a WinForms InitializeComponent that holds
 * thousands of them. Bytes are read only below the parsed tree's end minus
 * one, which stays inside the source even when the parser was served an
 * absent final newline (#2078). */
static bool vb_new_is_chain_prefix(TSNode creation, const char *source) {
    TSNode ty = ts_node_child_by_field_name(creation, TS_FIELD("type"));
    if (ts_node_is_null(ty) || strcmp(ts_node_type(ty), "array_type") == 0 ||
        !ts_node_is_null(ts_node_child_by_field_name(creation, TS_FIELD("arguments"))) ||
        !ts_node_is_null(ts_node_child_by_field_name(creation, TS_FIELD("initializer")))) {
        return false;
    }
    uint32_t limit = ts_node_end_byte(ts_tree_root_node(creation.tree));
    for (uint32_t i = ts_node_end_byte(creation); i + SKIP_ONE < limit; i++) {
        if (source[i] != ' ' && source[i] != '\t') {
            return source[i] == '.';
        }
    }
    return false;
}

/* The constructed type of a `New A.B.C` chain prefix (vb_new_is_chain_prefix)
 * that no call encloses: `sb = New Text.StringBuilder` has no argument list,
 * so no invocation or indexing node names the type. NULL when the dotted run
 * is followed by '(' -- the enclosing call names it then (vb_callee). */
static char *vb_new_chain_without_call(CBMArena *a, TSNode creation, const char *source) {
    TSNode ty = ts_node_child_by_field_name(creation, TS_FIELD("type"));
    uint32_t start = ts_node_start_byte(ty);
    uint32_t limit = ts_node_end_byte(ts_tree_root_node(creation.tree));
    uint32_t end = start;
    while (end + SKIP_ONE < limit) {
        unsigned char c = (unsigned char)source[end];
        bool name_char = c == '_' || c == '.' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                         (c >= '0' && c <= '9');
        if (!name_char) {
            break;
        }
        end++;
    }
    if (end == start || (end + SKIP_ONE < limit && source[end] == '(')) {
        return NULL;
    }
    return cbm_arena_strndup(a, source + start, (size_t)(end - start));
}

/* Type name text with generic and array suffixes cut (`List(Of T)` -> "List"). */
static char *vb_strip_type_suffix(char *text) {
    if (!text) {
        return NULL;
    }
    char *paren = strchr(text, '(');
    if (paren) {
        *paren = '\0';
    }
    /* `As [Errors]` / `New [Type]()`: the escape brackets are lexical; the
     * resolver's type lookups spell the bare word. */
    cbm_vb_strip_escape_brackets(text);
    return text[0] ? text : NULL;
}

/* VB.NET callee text for a call node (vb_call_types in lang_specs.c), NULL
 * when the node names no callee.
 *  - invocation_expression `F()` names it in `function`, and
 *    array_access_expression `F(x)` in `array`: VB writes calls and indexing
 *    alike, and the grammar reads a call with arguments as indexing.
 *  - `Me.X()` / `MyClass.X()` are self-calls: the member name resolves like a
 *    bare same-class call. The receiver is matched by node kind, so its
 *    spelling (`me.`, `ME.`) does not matter in a case-insensitive language.
 *  - object_creation_expression names the constructed type; an empty argument
 *    list reads as an array rank (`New Customer()`), so an array_type there is
 *    the type's element_type. See vb_new_is_chain_prefix for `New A.B.C()`. */
static char *vb_callee(CBMArena *a, TSNode node, const char *source, const char *nk) {
    if (strcmp(nk, "object_creation_expression") == 0) {
        if (vb_new_is_chain_prefix(node, source)) {
            return vb_new_chain_without_call(a, node, source);
        }
        TSNode ty = ts_node_child_by_field_name(node, TS_FIELD("type"));
        if (!ts_node_is_null(ty) && strcmp(ts_node_type(ty), "array_type") == 0) {
            ty = ts_node_child_by_field_name(ty, TS_FIELD("element_type"));
        }
        return ts_node_is_null(ty) ? NULL : vb_strip_type_suffix(cbm_node_text(a, ty, source));
    }
    TSNode callee = strcmp(nk, "invocation_expression") == 0
                        ? ts_node_child_by_field_name(node, TS_FIELD("function"))
                        : ts_node_child_by_field_name(node, TS_FIELD("array"));
    if (ts_node_is_null(callee)) {
        return NULL;
    }
    if (strcmp(ts_node_type(callee), "member_access_expression") == 0) {
        TSNode obj = ts_node_child_by_field_name(callee, TS_FIELD("object"));
        const char *ok = ts_node_is_null(obj) ? "" : ts_node_type(obj);
        if (strcmp(ok, "me_expression") == 0 || strcmp(ok, "myclass_expression") == 0) {
            TSNode member = ts_node_child_by_field_name(callee, TS_FIELD("member"));
            return ts_node_is_null(member) ? NULL : cbm_node_text(a, member, source);
        }
        /* Walk the access chain to its root; `New A` there makes this call
         * the constructor of A.B.C, spelled from the type to the chain end. */
        TSNode root = obj;
        while (!ts_node_is_null(root) &&
               strcmp(ts_node_type(root), "member_access_expression") == 0) {
            root = ts_node_child_by_field_name(root, TS_FIELD("object"));
        }
        if (!ts_node_is_null(root) &&
            strcmp(ts_node_type(root), "object_creation_expression") == 0 &&
            vb_new_is_chain_prefix(root, source)) {
            TSNode ty = ts_node_child_by_field_name(root, TS_FIELD("type"));
            uint32_t start = ts_node_start_byte(ty);
            uint32_t end = ts_node_end_byte(callee);
            return end > start ? vb_strip_type_suffix(
                                     cbm_arena_strndup(a, source + start, (size_t)(end - start)))
                               : NULL;
        }
    }
    return cbm_node_text(a, callee, source);
}

/* ── VB.NET receiver-type evidence (CBMVbCallReceiver side array) ──
 * A member call x.M(...) resolves by its method name alone today, so a call
 * on a typed variable lands on any class that shares the method name (the
 * 3E generated-code audit, BUG-cbm-vbnet-call-resolution: same-named
 * Execute/Run/Debug methods of unrelated classes and test doubles). The
 * resolve paths (pass_calls.c / pass_parallel.c) instead bind the candidate
 * whose owner the receiver's DECLARED type names, and refuse a weak
 * name-only pick when no candidate matches it. This block reads the declared
 * type from the one file: a Dim/As or As New declaration, a New-typed
 * initializer, a parameter, a class field or property, and the member after
 * Me in a Me.F.M chain. An upper-case root that nothing binds names the type
 * itself (String.Format). Everything else keeps NULL, as before. */

/* VB.NET identifiers fold: `Calculate` and `CALCULATE` are one name. */
static bool vb_name_eq(const char *a, const char *b) {
    return a != NULL && b != NULL && strcasecmp(a, b) == 0;
}

/* Marker for a receiver known to be external to the project
 * (`System.IO.File.Exists`, `My.Settings.Save`): a non-empty string no
 * project type is ever named, so the typed receiver resolve finds no
 * candidate and refuses the weak name-only pick (CBMVbCallReceiver
 * contract, pass_calls.c / pass_parallel.c). */
#define VB_RECEIVER_EXTERNAL "<external>"

/* Marker prefix for a receiver reached through exactly one member hop of a
 * typed root: `<chain>HelpForm.Doc` for `Dim form As HelpForm` +
 * `form.Doc.WriteTips(...)`, `<chain>Application.Log` for
 * `Application.Log.AddException(...)`. The root's type is stated (or the
 * root names a type), but the chain goes through a member whose declared
 * type this file may not hold — the resolve phase reads it from the graph
 * (vb_member_types, registry.c). A chain of two or more hops past the root
 * stays VB_RECEIVER_EXTERNAL: the intermediate member's type is unread. */
#define VB_RECEIVER_CHAIN "<chain>"

/* Marker for a receiver the file DECLARES without a type (`Dim p`, an
 * untyped field or parameter): the local or the field shadows any module
 * global of the name (VB takes it first), so the resolve phase must not
 * type the receiver through the module-globals index. Emitted for member
 * reads only — a call on the same receiver keeps NULL, the same-as-main
 * name match (review #3402). */
#define VB_RECEIVER_UNTYPED "<untyped>"

/* Marker prefix for a receiver that is a bare upper-case name nothing in
 * the file binds (`Regex.Matches`, `RMHomeConst.ADD`): either a type name
 * (a static call — never an extension target) or a module global declared
 * in another file. The resolve phase decides which (review #3402). */
#define VB_RECEIVER_TYPE_NAME "<type>"

/* The member_access_expression of a VB call node (invocation `F(x)` reads
 * its callee in `function`, array_access `F(x)` in `array` — VB writes calls
 * and indexing alike), or NULL for a bare call / constructor. */
static TSNode vb_call_member_access(TSNode node) {
    const char *nk = ts_node_type(node);
    TSNode callee = (TSNode){0};
    if (strcmp(nk, "invocation_expression") == 0) {
        callee = ts_node_child_by_field_name(node, TS_FIELD("function"));
    } else if (strcmp(nk, "array_access_expression") == 0) {
        callee = ts_node_child_by_field_name(node, TS_FIELD("array"));
    }
    if (ts_node_is_null(callee) || strcmp(ts_node_type(callee), "member_access_expression") != 0) {
        return (TSNode){0};
    }
    return callee;
}

/* The declared type of an as_clause: `As T`, `As New T(...)` and
 * `As <Attr(...)> T` alike; generic/array suffixes cut (vb_strip_type_suffix). */
static char *vb_as_clause_type(CBMArena *a, TSNode as_clause, const char *source) {
    TSNode ty = ts_node_child_by_field_name(as_clause, TS_FIELD("declared_type"));
    if (ts_node_is_null(ty)) {
        TSNode creation = cbm_find_child_by_kind(as_clause, "object_creation_expression");
        if (!ts_node_is_null(creation)) {
            ty = ts_node_child_by_field_name(creation, TS_FIELD("type"));
        }
    }
    return ts_node_is_null(ty) ? NULL : vb_strip_type_suffix(cbm_node_text(a, ty, source));
}

/* The type an initializer expression writes out, or NULL: `New HelperB()`,
 * the casts `TryCast(o, MkvMuxer)` / DirectCast / CType (the receiver path
 * reads casts the same way), and `New HelperB(1)`, which the grammar reads
 * as an array creation with bound 1. A real array creation always carries
 * its braces (`New Integer(4) {}`), so only the brace-less form counts. */
static char *vb_written_type(CBMArena *a, TSNode init, const char *source) {
    if (ts_node_is_null(init)) {
        return NULL;
    }
    const char *k = ts_node_type(init);
    bool ctor_as_array =
        strcmp(k, "array_creation_expression") == 0 &&
        ts_node_is_null(ts_node_child_by_field_name(init, TS_FIELD("initializer")));
    if (!ctor_as_array && strcmp(k, "object_creation_expression") != 0 &&
        strcmp(k, "cast_expression") != 0) {
        return NULL;
    }
    TSNode ty = ts_node_child_by_field_name(init, TS_FIELD("type"));
    return ts_node_is_null(ty) ? NULL : vb_strip_type_suffix(cbm_node_text(a, ty, source));
}

/* The type a variable_declarator binds its name to: its as_clause, else the
 * type its initializer writes out (`Dim m = TryCast(o, MkvMuxer)`). */
static char *vb_declarator_type(CBMArena *a, TSNode declarator, const char *source) {
    TSNode as_clause = cbm_find_child_by_kind(declarator, "as_clause");
    if (!ts_node_is_null(as_clause)) {
        return vb_as_clause_type(a, as_clause, source);
    }
    return vb_written_type(a, ts_node_child_by_field_name(declarator, TS_FIELD("initializer")),
                           source);
}

/* The first ancestor of `node` whose kind is in `kinds` (a method or class
 * container), or a NULL node. Ancestor walks stay inside the file's method. */
static TSNode vb_enclosing_kind(TSNode node, const char *const *kinds) {
    for (TSNode p = ts_node_parent(node); !ts_node_is_null(p); p = ts_node_parent(p)) {
        const char *pk = ts_node_type(p);
        for (int i = 0; kinds[i]; i++) {
            if (strcmp(pk, kinds[i]) == 0) {
                return p;
            }
        }
    }
    return (TSNode){0};
}

static const char *const vb_method_kinds[] = {"method_declaration",
                                              "constructor_declaration",
                                              "property_declaration",
                                              "abstract_method_declaration",
                                              "external_method_declaration",
                                              "interface_method_declaration",
                                              NULL};
static const char *const vb_class_kinds[] = {"class_declaration", "module_declaration",
                                             "structure_declaration", NULL};

/* Per-scope declared-type tables (review #3367): the receiver of every VB
 * member call looked the name up by walking the WHOLE enclosing method (and
 * the class) and copying each declarator's name before comparing, so a
 * method with many declarations and many calls grew quadratically. The same
 * bindings are now collected once per method (parameters, then Dim/for-each
 * declarators in the same pre-order the search used, so the same name wins)
 * and once per class (fields and auto-properties), and each call does a
 * case-folded scan of a small table. */
typedef struct {
    const char *name;
    const char *type; /* NULL = declared without a type (Object) */
    bool is_param;    /* a parameter shadows class members even when untyped */
} vb_binding_t;

typedef struct {
    TSNode scope; /* the method or class node the table was built from */
    vb_binding_t *items;
    int count;
    int cap;
} vb_scope_types_t;

typedef struct {
    vb_scope_types_t *scopes;
    int count;
    int cap;
    int mru; /* most recently returned table: calls arrive in document
              * order, so the next lookup is usually the same method */
} vb_scope_cache_t;

/* Append `name`/`type` unless the table already holds the name (the earlier
 * entry wins: parameters come before locals, and the pre-order Dim walk
 * keeps the first declaration of a shadowed name). An untyped entry
 * (`Dim x`, Object) binds too — it shadows the class member and any module
 * global of the name — but a later TYPED declaration of the name supersedes
 * it. A keyword-escaped name (`Dim [Option] As …`) is stored bare:
 * references spell it without the brackets. */
static void vb_binding_add(CBMArena *a, vb_scope_types_t *t, char *name, const char *type,
                           bool is_param) {
    if (!name || !name[0]) {
        return;
    }
    cbm_vb_strip_escape_brackets(name);
    for (int i = 0; i < t->count; i++) {
        if (vb_name_eq(t->items[i].name, name)) {
            if (type && !t->items[i].type) {
                t->items[i].type = type;
                t->items[i].is_param = is_param;
            }
            return;
        }
    }
    if (t->count >= t->cap) {
        int want = t->cap > 0 ? t->cap * 2 : 8;
        vb_binding_t *grown = cbm_arena_alloc(a, (size_t)want * sizeof(vb_binding_t));
        if (!grown) {
            return;
        }
        if (t->count > 0) {
            memcpy(grown, t->items, (size_t)t->count * sizeof(vb_binding_t));
        }
        t->items = grown;
        t->cap = want;
    }
    t->items[t->count++] = (vb_binding_t){name, type, is_param};
}

/* A Dim/for-each binding anywhere in the scope's subtree, in the pre-order
 * the per-call search used (VB Dim declarations are block-scoped but
 * hoisted to the method for name lookup purposes here). */
static void vb_collect_local_bindings(CBMArena *a, TSNode scope, const char *source,
                                      vb_scope_types_t *t) {
    const char *nk = ts_node_type(scope);
    if (strcmp(nk, "declaration_statement") == 0) {
        uint32_t n = ts_node_named_child_count(scope);
        for (uint32_t i = 0; i < n; i++) {
            TSNode child = ts_node_named_child(scope, i);
            if (strcmp(ts_node_type(child), "variable_declarator") != 0) {
                continue;
            }
            TSNode nm = ts_node_child_by_field_name(child, TS_FIELD("name"));
            if (ts_node_is_null(nm)) {
                continue;
            }
            char *type = vb_declarator_type(a, child, source);
            /* An untyped declarator (`Dim x`, Object) binds without a type:
             * it shadows the class member and any module global of the
             * name. A later typed declaration of the name still supersedes
             * it (vb_binding_add). */
            vb_binding_add(a, t, cbm_node_text(a, nm, source), type, false);
        }
    }
    if (strcmp(nk, "for_each_statement") == 0 || strcmp(nk, "for_statement") == 0) {
        TSNode as_clause = cbm_find_child_by_kind(scope, "as_clause");
        /* The loop variable is the "variable" field in this grammar ("name"
         * is the field of declarators and parameters). */
        TSNode nm = ts_node_child_by_field_name(scope, TS_FIELD("variable"));
        if (ts_node_is_null(nm)) {
            nm = ts_node_child_by_field_name(scope, TS_FIELD("name"));
        }
        /* Only a typed loop variable binds: an untyped one matched the name
         * without answering it, and the search moved on. */
        if (!ts_node_is_null(nm) && !ts_node_is_null(as_clause)) {
            vb_binding_add(a, t, cbm_node_text(a, nm, source),
                           vb_as_clause_type(a, as_clause, source), false);
        }
    }
    if (strcmp(nk, "using_statement") == 0) {
        /* `Using x As New T` / `Using x = New T`: the resource is a
         * variable_declarator whose type the declarator rules state. */
        TSNode res = ts_node_child_by_field_name(scope, TS_FIELD("resource"));
        if (!ts_node_is_null(res) && strcmp(ts_node_type(res), "variable_declarator") == 0) {
            TSNode nm = ts_node_child_by_field_name(res, TS_FIELD("name"));
            if (!ts_node_is_null(nm)) {
                char *type = vb_declarator_type(a, res, source);
                if (type) {
                    vb_binding_add(a, t, cbm_node_text(a, nm, source), type, false);
                }
            }
        } else if (!ts_node_is_null(res) && strcmp(ts_node_type(res), "binary_expression") == 0) {
            /* `Using x = New T(...)` without As: the grammar reads the
             * declaration as the comparison `x = New T(...)`. */
            TSNode nm = ts_node_child_by_field_name(res, TS_FIELD("left"));
            if (!ts_node_is_null(nm) && strcmp(ts_node_type(nm), "identifier") == 0) {
                char *type =
                    vb_written_type(a, ts_node_child_by_field_name(res, TS_FIELD("right")), source);
                if (type) {
                    vb_binding_add(a, t, cbm_node_text(a, nm, source), type, false);
                }
            }
        }
    }
    uint32_t n = ts_node_named_child_count(scope);
    for (uint32_t i = 0; i < n; i++) {
        vb_collect_local_bindings(a, ts_node_named_child(scope, i), source, t);
    }
}

static void vb_collect_method_types(CBMArena *a, TSNode method, const char *source,
                                    vb_scope_types_t *t) {
    TSNode params = ts_node_child_by_field_name(method, TS_FIELD("parameters"));
    if (!ts_node_is_null(params)) {
        uint32_t n = ts_node_named_child_count(params);
        for (uint32_t i = 0; i < n; i++) {
            TSNode param = ts_node_named_child(params, i);
            if (strcmp(ts_node_type(param), "parameter") != 0) {
                continue;
            }
            TSNode nm = ts_node_child_by_field_name(param, TS_FIELD("name"));
            if (ts_node_is_null(nm)) {
                continue;
            }
            TSNode as_clause = cbm_find_child_by_kind(param, "as_clause");
            vb_binding_add(
                a, t, cbm_node_text(a, nm, source),
                ts_node_is_null(as_clause) ? NULL : vb_as_clause_type(a, as_clause, source), true);
        }
    }
    vb_collect_local_bindings(a, method, source, t);
}

/* The class-level fields and auto-properties (unqualified access inside the
 * class's own methods). */
static void vb_collect_class_types(CBMArena *a, TSNode class_node, const char *source,
                                   vb_scope_types_t *t) {
    uint32_t n = ts_node_named_child_count(class_node);
    for (uint32_t i = 0; i < n; i++) {
        TSNode child = ts_node_named_child(class_node, i);
        const char *ck = ts_node_type(child);
        if (strcmp(ck, "field_declaration") == 0) {
            uint32_t dn = ts_node_named_child_count(child);
            for (uint32_t d = 0; d < dn; d++) {
                TSNode decl = ts_node_named_child(child, d);
                if (strcmp(ts_node_type(decl), "variable_declarator") != 0) {
                    continue;
                }
                TSNode nm = ts_node_child_by_field_name(decl, TS_FIELD("name"));
                if (!ts_node_is_null(nm)) {
                    vb_binding_add(a, t, cbm_node_text(a, nm, source),
                                   vb_declarator_type(a, decl, source), false);
                }
            }
        } else if (strcmp(ck, "property_declaration") == 0) {
            TSNode nm = ts_node_child_by_field_name(child, TS_FIELD("name"));
            if (!ts_node_is_null(nm)) {
                TSNode as_clause = cbm_find_child_by_kind(child, "as_clause");
                vb_binding_add(a, t, cbm_node_text(a, nm, source),
                               ts_node_is_null(as_clause) ? NULL
                                                          : vb_as_clause_type(a, as_clause, source),
                               false);
            }
        }
    }
}

/* The type table of `scope`, built once and shared by every member call in
 * the file. */
static const vb_scope_types_t *vb_scope_types_for(CBMExtractCtx *ctx, TSNode scope,
                                                  bool class_scope) {
    vb_scope_cache_t *cache = ctx->vb_scope_types;
    if (cache) {
        /* MRU first: member calls arrive in document order, so the next
         * lookup almost always asks for the same method's table (review
         * #3367: a linear scan here was calls x methods on huge files). */
        if (cache->mru >= 0 && cache->mru < cache->count &&
            ts_node_eq(cache->scopes[cache->mru].scope, scope)) {
            return &cache->scopes[cache->mru];
        }
        for (int i = 0; i < cache->count; i++) {
            if (ts_node_eq(cache->scopes[i].scope, scope)) {
                cache->mru = i;
                return &cache->scopes[i];
            }
        }
    }
    /* Everything — the cache, the tables and the name/type strings — lives
     * in ctx->arena: receiver_type strings are read by result_compact after
     * the scratch arena is already destroyed. */
    CBMArena *a = ctx->arena;
    if (!cache) {
        cache = cbm_arena_alloc(a, sizeof(*cache));
        if (!cache) {
            return NULL;
        }
        cache->count = 0;
        cache->cap = 8;
        cache->mru = -1;
        cache->scopes = cbm_arena_alloc(a, (size_t)cache->cap * sizeof(vb_scope_types_t));
        if (!cache->scopes) {
            return NULL;
        }
        ctx->vb_scope_types = cache;
    }
    if (cache->count >= cache->cap) {
        int want = cache->cap * 2;
        vb_scope_types_t *grown = cbm_arena_alloc(a, (size_t)want * sizeof(vb_scope_types_t));
        if (!grown) {
            return NULL;
        }
        memcpy(grown, cache->scopes, (size_t)cache->count * sizeof(vb_scope_types_t));
        cache->scopes = grown;
        cache->cap = want;
    }
    vb_scope_types_t *t = &cache->scopes[cache->count];
    cache->mru = cache->count;
    t->scope = scope;
    t->items = NULL;
    t->count = 0;
    t->cap = 0;
    if (class_scope) {
        vb_collect_class_types(a, scope, ctx->source, t);
    } else {
        vb_collect_method_types(a, scope, ctx->source, t);
    }
    cache->count++;
    return t;
}

static const vb_binding_t *vb_binding_find(const vb_scope_types_t *t, const char *name) {
    if (!t) {
        return NULL;
    }
    for (int i = 0; i < t->count; i++) {
        if (vb_name_eq(t->items[i].name, name)) {
            return &t->items[i];
        }
    }
    return NULL;
}

/* The base type of a class_declaration's Inherits statement (its first name
 * reference), with generic/array suffixes cut. */
static char *vb_class_base_type(CBMArena *a, TSNode class_node, const char *source) {
    uint32_t n = ts_node_named_child_count(class_node);
    for (uint32_t i = 0; i < n; i++) {
        TSNode child = ts_node_named_child(class_node, i);
        if (strcmp(ts_node_type(child), "inherits_statement") != 0) {
            continue;
        }
        uint32_t nn = ts_node_named_child_count(child);
        for (uint32_t j = 0; j < nn; j++) {
            TSNode ref = ts_node_named_child(child, j);
            const char *rk = ts_node_type(ref);
            if (strstr(rk, "name") != NULL || strstr(rk, "type") != NULL ||
                strcmp(rk, "identifier") == 0) {
                return vb_strip_type_suffix(cbm_node_text(a, ref, source));
            }
        }
        return NULL;
    }
    return NULL;
}

/* The answer for a typed root binding (`Dim o As OrderColl`, a typed
 * parameter or a class field): the root's type answers a call directly on
 * the root (`o.Add(x)`). A one-hop chain (`o.Items.Add(x)`) goes through a
 * member OF that type whose declared type this file may not hold — carry the
 * chain marker so the resolve phase reads it from the graph. A longer chain
 * (`o.A.B.M(x)`) goes through a second unread member: explicitly external
 * (review #3402). */
static char *vb_typed_root_answer(CBMExtractCtx *ctx, const char *type, TSNode above, TSNode obj) {
    if (ts_node_is_null(above)) {
        return (char *)type;
    }
    if (ts_node_eq(above, obj)) {
        TSNode member = ts_node_child_by_field_name(above, TS_FIELD("member"));
        char *mtext =
            ts_node_is_null(member) ? NULL : cbm_node_text(ctx->arena, member, ctx->source);
        if (mtext) {
            cbm_vb_strip_escape_brackets(mtext);
        }
        if (mtext && mtext[0] && strchr(mtext, '.') == NULL) {
            return cbm_arena_sprintf(ctx->arena, "%s%s.%s", VB_RECEIVER_CHAIN, type, mtext);
        }
    }
    return cbm_arena_strndup(ctx->arena, VB_RECEIVER_EXTERNAL, sizeof(VB_RECEIVER_EXTERNAL) - 1);
}

/* The receiver's declared type of a VB member access, or NULL when nothing
 * in the file states it. An EMPTY string marks a Me.F.M chain whose member F
 * the class does not declare: F is external (framework), so no same-named
 * project member may answer the call. VB_RECEIVER_UNTYPED marks a receiver
 * the file declares without a type (`Dim p`, an untyped field) — member
 * reads only, so the resolver refuses the module-globals index the local
 * shadows; a call on the same receiver gets NULL (the same-as-main name
 * match). `access` is the member access whose OBJECT is the receiver to
 * type: the callee's access for a call, the reference's own
 * member_access_expression for a member read. */
char *cbm_vb_access_receiver_type(CBMExtractCtx *ctx, TSNode access, bool member_read) {
    if (ts_node_is_null(access)) {
        return NULL;
    }
    /* The access sits exactly where the call/reference does, so the ancestor
     * walks below (vb_enclosing_kind) start from it. */
    TSNode node = access;
    TSNode obj = ts_node_child_by_field_name(access, TS_FIELD("object"));
    if (ts_node_is_null(obj)) {
        return NULL;
    }
    /* Walk the access chain to its root, remembering the access one step
     * above it: on a Me root, that access's member is the property/field the
     * chain goes through (Me.LogMgr.Debug -> LogMgr). */
    TSNode above = (TSNode){0};
    TSNode root = obj;
    while (!ts_node_is_null(root) && strcmp(ts_node_type(root), "member_access_expression") == 0) {
        above = root;
        root = ts_node_child_by_field_name(root, TS_FIELD("object"));
    }
    if (ts_node_is_null(root)) {
        return NULL;
    }
    const char *rk = ts_node_type(root);
    if (strcmp(rk, "me_expression") == 0 || strcmp(rk, "myclass_expression") == 0) {
        /* A plain `Me.F` reference (no deeper chain) has no access above the
         * root: its receiver is the class itself, not a member's type. */
        if (ts_node_is_null(above)) {
            return NULL;
        }
        TSNode member = ts_node_child_by_field_name(above, TS_FIELD("member"));
        if (ts_node_is_null(member)) {
            return NULL;
        }
        char *name = cbm_node_text(ctx->arena, member, ctx->source);
        if (name) {
            cbm_vb_strip_escape_brackets(name);
        }
        TSNode class_node = vb_enclosing_kind(node, vb_class_kinds);
        if (!ts_node_is_null(class_node)) {
            const vb_binding_t *b =
                vb_binding_find(vb_scope_types_for(ctx, class_node, true), name);
            if (b && b->type) {
                return (char *)b->type;
            }
        }
        /* The class does not declare the member: its type is external, so a
         * name-only candidate must not answer. Empty string, not NULL — see
         * the CBMVbCallReceiver contract in cbm.h. */
        return cbm_arena_strndup(ctx->arena, "", 0);
    }
    if (strcmp(rk, "mybase_expression") == 0) {
        /* MyBase.M(...) calls the base implementation: the base type is the
         * enclosing class's Inherits. A longer chain (MyBase.X.M()) goes
         * through a member of the base — its type is not read here. Without
         * an Inherits nothing is known — keep the previous name-only
         * behavior rather than refusing it. */
        if (!ts_node_is_null(above)) {
            return NULL;
        }
        TSNode class_node = vb_enclosing_kind(node, vb_class_kinds);
        return ts_node_is_null(class_node)
                   ? NULL
                   : vb_class_base_type(ctx->arena, class_node, ctx->source);
    }
    if (strcmp(rk, "identifier") == 0) {
        char *name = cbm_node_text(ctx->arena, root, ctx->source);
        if (!name || !name[0]) {
            return NULL;
        }
        /* A keyword-escaped root (`[Errors].FILE_NOT_FOUND`): references and
         * declared names both spell the bare word. */
        cbm_vb_strip_escape_brackets(name);
        TSNode method = vb_enclosing_kind(node, vb_method_kinds);
        bool declared_untyped = false;
        if (!ts_node_is_null(method)) {
            /* The table's strings are arena-owned, so the answer survives
             * the class-table build below growing the cache. */
            const vb_binding_t *b = vb_binding_find(vb_scope_types_for(ctx, method, false), name);
            if (b && b->is_param && !b->type) {
                /* An untyped parameter shadows the class member and any
                 * module global of the name. */
                return member_read ? cbm_arena_strndup(ctx->arena, VB_RECEIVER_UNTYPED,
                                                       sizeof(VB_RECEIVER_UNTYPED) - 1)
                                   : NULL;
            }
            if (b && b->type) {
                /* o.M(...) binds o's type; a deeper chain (o.Items.Add(...))
                 * goes through a member OF that type (review #3402). */
                return vb_typed_root_answer(ctx, b->type, above, obj);
            }
            /* An untyped local (`Dim p`) shadows a module global of the
             * name, but a typed class member still answers: Dim is
             * block-scoped and this table is method-hoisted, so the block's
             * declaration may not even cover this reference. */
            declared_untyped = b != NULL;
        }
        TSNode class_node = vb_enclosing_kind(node, vb_class_kinds);
        if (!ts_node_is_null(class_node)) {
            const vb_binding_t *b =
                vb_binding_find(vb_scope_types_for(ctx, class_node, true), name);
            if (b && b->type) {
                return vb_typed_root_answer(ctx, b->type, above, obj);
            }
            declared_untyped = declared_untyped || b != NULL;
        }
        if (declared_untyped) {
            /* The file declares the receiver without a type: it shadows any
             * module global of the name (review #3402). */
            return member_read ? cbm_arena_strndup(ctx->arena, VB_RECEIVER_UNTYPED,
                                                   sizeof(VB_RECEIVER_UNTYPED) - 1)
                               : NULL;
        }
        /* Nothing binds the root: an upper-case spelling names a type
         * (String.Format), a lower-case one an undeclared value — unknown. */
        if (name[0] < 'A' || name[0] > 'Z') {
            return NULL;
        }
        if (ts_node_is_null(above)) {
            /* Root.Member(...) — a call on the type itself. The marker
             * tells the resolve phase the receiver is a bare type name, so
             * no <Extension()> candidate may answer (extensions are
             * instance-only in VB) — and, when the name is no project type
             * but a module global declared in another file, that the
             * global's declared type answers instead (review #3402). */
            return cbm_arena_sprintf(ctx->arena, "%s%s", VB_RECEIVER_TYPE_NAME, name);
        }
        /* A deeper chain (Root.X.Member(...)) goes through an intermediate
         * member, not the type. Generated code spells the enclosing class
         * instead of Me (`ARListBase.__attributes.Add(...)` inside class
         * ARListBase): resolve the member like a Me chain, so the declared
         * type of __attributes (a framework collection, in that audit) is
         * what the call binds — never an Add of the root's ancestry. On any
         * other root the intermediate member's type is unread HERE, but the
         * graph holds it when the root is a project class with a declared
         * member (`Application.Log.AddException`, review #3402): a one-hop
         * chain carries the chain marker so the resolve phase reads the
         * member's declared type from the graph; a longer chain
         * (`System.IO.File.Exists`, `My.Settings.Save`) stays explicitly
         * external — the resolve paths refuse the weak name-only pick. */
        if (!ts_node_is_null(class_node)) {
            TSNode class_name = ts_node_child_by_field_name(class_node, TS_FIELD("name"));
            char *ctext = ts_node_is_null(class_name)
                              ? NULL
                              : cbm_node_text(ctx->arena, class_name, ctx->source);
            if (vb_name_eq(ctext, name)) {
                TSNode member = ts_node_child_by_field_name(above, TS_FIELD("member"));
                if (ts_node_is_null(member)) {
                    return NULL;
                }
                char *mtext = cbm_node_text(ctx->arena, member, ctx->source);
                const vb_binding_t *b =
                    vb_binding_find(vb_scope_types_for(ctx, class_node, true), mtext);
                if (b && b->type) {
                    return (char *)b->type;
                }
                /* The class does not declare the member: external, refuse
                 * a name-only pick, as for a Me chain. */
                return cbm_arena_strndup(ctx->arena, "", 0);
            }
        }
        return vb_typed_root_answer(ctx, name, above, obj);
    }
    if (strcmp(rk, "cast_expression") == 0) {
        /* DirectCast(x, T) / CType(x, T) / TryCast(x, T): the receiver is
         * the cast result, typed T. A member hop past it goes through a
         * member OF T — the typed-root answer again (review #3402). */
        TSNode ty = ts_node_child_by_field_name(root, TS_FIELD("type"));
        char *t = ts_node_is_null(ty)
                      ? NULL
                      : vb_strip_type_suffix(cbm_node_text(ctx->arena, ty, ctx->source));
        if (!t || !t[0]) {
            return NULL;
        }
        return vb_typed_root_answer(ctx, t, above, obj);
    }
    /* A call-result or other expression root carries no declared type. */
    return NULL;
}

/* Callee container of a routine_tag_call / extrinsic_function. Older routine
 * grammars always wrapped the target in line_ref. Newer ones emit a bare
 * label as method_name (`Do accept`) and a bare routine as routine_ref
 * (`$$^Other`). All three have the same source text. */
static TSNode objectscript_routine_callee_container(TSNode node) {
    static const char *const kinds[] = {"line_ref", "method_name", "routine_ref", NULL};
    for (int i = 0; kinds[i]; i++) {
        TSNode child = cbm_find_child_by_kind(node, kinds[i]);
        if (!ts_node_is_null(child)) {
            return child;
        }
    }
    return (TSNode){0};
}

static char *extract_callee_lang_specific(CBMArena *a, TSNode node, const char *source,
                                          CBMLanguage lang) {
    const char *nk = ts_node_type(node);

    if (lang == CBM_LANG_FORTRAN && strcmp(nk, "subroutine_call") == 0) {
        TSNode subroutine = ts_node_child_by_field_name(node, TS_FIELD("subroutine"));
        if (!ts_node_is_null(subroutine)) {
            return cbm_node_text(a, subroutine, source);
        }
    }

    /* Python dict-dispatch call `funcs["a"](v)`: the call's `function` field is a
     * subscript whose base is the identifier holding the dispatch table. Emit the
     * base identifier ("funcs") as the textual callee so a CALLS edge exists; the
     * py-LSP resolves it to the real target and joins via `reason` (lsp_resolve.h,
     * lsp_dict_dispatch). Gated to the literal-string-key shape the LSP handles so
     * other subscript calls (arr[i]()) are unaffected. */
    if (lang == CBM_LANG_PYTHON && strcmp(nk, "call") == 0) {
        TSNode fnf = ts_node_child_by_field_name(node, TS_FIELD("function"));
        if (!ts_node_is_null(fnf) && strcmp(ts_node_type(fnf), "subscript") == 0) {
            TSNode val = ts_node_child_by_field_name(fnf, TS_FIELD("value"));
            TSNode idx = ts_node_child_by_field_name(fnf, TS_FIELD("subscript"));
            if (!ts_node_is_null(val) && !ts_node_is_null(idx) &&
                strcmp(ts_node_type(val), "identifier") == 0 &&
                strcmp(ts_node_type(idx), "string") == 0) {
                return cbm_node_text(a, val, source);
            }
        }
    }

    if (lang == CBM_LANG_JSONNET) {
        char *c = extract_jsonnet_callee(a, node, source, nk);
        return c ? c : extract_scripting_callee(a, node, source, lang, nk);
    }
    if (lang == CBM_LANG_NICKEL) {
        char *c = extract_nickel_callee(a, node, source, nk);
        return c ? c : extract_scripting_callee(a, node, source, lang, nk);
    }
    if (lang == CBM_LANG_TYPST) {
        char *c = extract_typst_callee(a, node, source, nk);
        return c ? c : extract_scripting_callee(a, node, source, lang, nk);
    }
    if (lang == CBM_LANG_MESON) {
        char *c = extract_meson_callee(a, node, source, nk);
        return c ? c : extract_scripting_callee(a, node, source, lang, nk);
    }

    if (lang == CBM_LANG_SCSS) {
        char *c = extract_scss_callee(a, node, source, nk);
        return c ? c : extract_scripting_callee(a, node, source, lang, nk);
    }
    if (lang == CBM_LANG_CSS) {
        char *c = extract_css_callee(a, node, source, nk);
        return c ? c : extract_scripting_callee(a, node, source, lang, nk);
    }
    if (lang == CBM_LANG_LINKERSCRIPT) {
        char *c = extract_linkerscript_callee(a, node, source, nk);
        return c ? c : extract_scripting_callee(a, node, source, lang, nk);
    }
    if (lang == CBM_LANG_SQL) {
        char *c = extract_sql_callee(a, node, source, nk);
        return c ? c : extract_scripting_callee(a, node, source, lang, nk);
    }
    if (lang == CBM_LANG_COBOL) {
        char *c = extract_cobol_callee(a, node, source, nk);
        return c ? c : extract_scripting_callee(a, node, source, lang, nk);
    }
    if (lang == CBM_LANG_ELM) {
        char *c = extract_elm_callee(a, node, source, nk);
        return c ? c : extract_scripting_callee(a, node, source, lang, nk);
    }

    if (lang == CBM_LANG_CLOJURE || lang == CBM_LANG_COMMONLISP || lang == CBM_LANG_SCHEME ||
        lang == CBM_LANG_FENNEL || lang == CBM_LANG_RACKET || lang == CBM_LANG_EMACSLISP ||
        lang == CBM_LANG_CHIALISP) {
        return extract_lisp_callee(a, node, source, nk, lang);
    }
    if (lang == CBM_LANG_FSHARP) {
        return extract_fsharp_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_POWERSHELL) {
        return extract_powershell_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_ADA) {
        return extract_ada_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_PLSQL) {
        return extract_plsql_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_SOLIDITY) {
        return extract_solidity_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_GROOVY) {
        return extract_groovy_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_WGSL) {
        return extract_wgsl_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_DART) {
        return extract_dart_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_OBJC) {
        return extract_objc_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_ERLANG) {
        return extract_erlang_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_SCALA) {
        return strcmp(nk, "infix_expression") == 0 ? extract_scala_infix_callee(a, node, source)
                                                   : NULL;
    }
    if (lang == CBM_LANG_HASKELL || lang == CBM_LANG_OCAML || lang == CBM_LANG_PURESCRIPT) {
        return extract_fp_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_WOLFRAM && strcmp(nk, "apply") == 0) {
        return extract_wolfram_callee(a, node, source);
    }
    if (lang == CBM_LANG_SWIFT) {
        return extract_swift_callee(a, node, source, nk);
    }
    if (lang == CBM_LANG_VERILOG || lang == CBM_LANG_SYSTEMVERILOG) {
        char *c = extract_hdl_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }
    if (lang == CBM_LANG_VHDL) {
        char *c = extract_vhdl_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }
    if (lang == CBM_LANG_NASM) {
        char *c = extract_nasm_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }
    if (lang == CBM_LANG_LLVM_IR) {
        char *c = extract_llvm_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }
    if (lang == CBM_LANG_FUNC) {
        char *c = extract_func_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }
    if (lang == CBM_LANG_AGDA) {
        char *c = extract_agda_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }
    if (lang == CBM_LANG_NIX) {
        char *c = extract_nix_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }
    if (lang == CBM_LANG_MAKEFILE) {
        char *c = extract_make_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }
    if (lang == CBM_LANG_JUST) {
        char *c = extract_just_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }
    if (lang == CBM_LANG_PUPPET) {
        char *c = extract_puppet_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }
    if (lang == CBM_LANG_OBJECTSCRIPT_UDL || lang == CBM_LANG_OBJECTSCRIPT_ROUTINE) {
        // ##class(Pkg.Class).Method() -> "Pkg.Class.Method"
        if (strcmp(nk, "class_method_call") == 0) {
            TSNode class_ref = cbm_find_child_by_kind(node, "class_ref");
            TSNode method_name = cbm_find_child_by_kind(node, "method_name");
            if (!ts_node_is_null(class_ref) && !ts_node_is_null(method_name)) {
                TSNode cname = cbm_find_child_by_kind(class_ref, "class_name");
                if (ts_node_is_null(cname)) {
                    return NULL;
                }
                char *cls = cbm_node_text(a, cname, source);
                if (!cls || !cls[0]) {
                    return NULL;
                }
                TSNode mname_ident = ts_node_named_child_count(method_name) > 0
                                         ? ts_node_named_child(method_name, 0)
                                         : (TSNode){0};
                if (ts_node_is_null(mname_ident)) {
                    return cls;
                }
                char *meth = cbm_node_text(a, mname_ident, source);
                if (!meth || !meth[0]) {
                    return cls;
                }
                return cbm_arena_sprintf(a, "%s.%s", cls, meth);
            }
            return NULL;
        }
        // $$label^routine extrinsic / routine tag call -> the callee container
        // text. The routine grammar keeps the leading `$$` as an unnamed token,
        // so both call forms have the same exact named callee container.
        if (strcmp(nk, "extrinsic_function") == 0 || strcmp(nk, "routine_tag_call") == 0) {
            TSNode callee = objectscript_routine_callee_container(node);
            if (!ts_node_is_null(callee)) {
                return cbm_node_text(a, callee, source);
            }
            return NULL;
        }
        // $$$Macro(...) -> raw "$$$Name" callee (expanded later in handle_calls)
        if (strcmp(nk, "macro") == 0) {
            char *raw = cbm_node_text(a, node, source);
            if (!raw || raw[0] != '$' || raw[1] != '$' || raw[2] != '$') {
                return NULL;
            }
            char *name_start = raw + 3;
            char *paren = strchr(name_start, '(');
            if (paren) {
                *paren = '\0';
            }
            if (!name_start[0]) {
                return NULL;
            }
            return cbm_arena_sprintf(a, "$$$%s", name_start);
        }
        return NULL;
    }
    if (lang == CBM_LANG_VB6) {
        char *c = extract_vb6_callee(a, node, source, nk);
        if (c) {
            return c;
        }
    }

    return extract_scripting_callee(a, node, source, lang, nk);
}

// Extract callee name from a call node
/* #952: compose Laravel group prefixes into a route path. Walks UP from a
 * route-registration call: every enclosing anonymous function that is the
 * argument of a `->group(...)` member call contributes the `prefix('...')`
 * (or `Route::prefix('...')`) found on that group call's receiver chain.
 * Chain methods that don't shape the path (middleware, name, as, domain)
 * are skipped. Outer groups accumulate before inner ones; nested groups
 * compose left-to-right. Returns the composed path (arena) or NULL when no
 * enclosing group carries a prefix. */
enum { PHP_GROUP_WALK_MAX = 64, PHP_PREFIX_PARTS_MAX = 8 };

static const char *php_chain_prefix_arg(CBMArena *a, TSNode call_node, const char *source) {
    /* call_node is a member_call_expression / scoped_call_expression whose
     * name is `prefix`; return its first string argument (unquoted). */
    TSNode args = ts_node_child_by_field_name(call_node, TS_FIELD("arguments"));
    if (ts_node_is_null(args)) {
        return NULL;
    }
    uint32_t nc = ts_node_named_child_count(args);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode arg = ts_node_named_child(args, i);
        TSNode inner = arg;
        if (strcmp(ts_node_type(arg), "argument") == 0 && ts_node_named_child_count(arg) > 0) {
            inner = ts_node_named_child(arg, 0);
        }
        if (strcmp(ts_node_type(inner), "string") == 0 ||
            strcmp(ts_node_type(inner), "encapsed_string") == 0) {
            char *txt = cbm_node_text(a, inner, source);
            if (txt && txt[0]) {
                size_t len = strlen(txt);
                if (len >= 2 && (txt[0] == '\'' || txt[0] == '"')) {
                    txt[len - 1] = '\0';
                    txt++;
                }
                return txt[0] ? txt : NULL;
            }
        }
    }
    return NULL;
}

/* Compose route-group prefix segments into one path. parts[] is inner-first;
 * the result is outer-first with exactly one '/' between segments and a
 * leading '/'. Returns NULL when no segment contributes or the result would
 * be oversized (the route then stays un-prefixed). Shared by the Laravel
 * (#952) and Go router-group (#686) prefix walks. */
static const char *route_prefix_compose(CBMArena *a, const char *const *parts, int part_count) {
    char buf[CBM_SZ_256];
    size_t pos = 0;
    for (int i = part_count - 1; i >= 0; i--) {
        const char *seg = parts[i];
        while (*seg == '/') {
            seg++;
        }
        size_t sl = strlen(seg);
        if (sl == 0) {
            continue;
        }
        if (pos + sl + 2 >= sizeof(buf)) {
            return NULL; /* oversized — leave path un-prefixed */
        }
        buf[pos++] = '/';
        memcpy(buf + pos, seg, sl);
        pos += sl;
        while (pos > 1 && buf[pos - 1] == '/') {
            pos--; /* strip trailing slash per segment */
        }
    }
    buf[pos] = '\0';
    return pos ? cbm_arena_strndup(a, buf, pos) : NULL;
}

/* Prepend a composed group prefix to a route path ("/x" + "/users" ->
 * "/x/users"; a bare "/" route becomes the prefix itself). */
static const char *route_path_with_prefix(CBMArena *a, const char *prefix, const char *path) {
    const char *rel = path;
    while (*rel == '/') {
        rel++;
    }
    return rel[0] ? cbm_arena_sprintf(a, "%s/%s", prefix, rel)
                  : cbm_arena_strndup(a, prefix, strlen(prefix));
}

/* The value of a plain PHP string literal ('...' or "..." with no
 * interpolation or escapes), "" for an empty one; NULL for anything else. */
static const char *php_plain_string_value(CBMArena *a, TSNode node, const char *source) {
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "string") != 0 && strcmp(kind, "encapsed_string") != 0) {
        return NULL;
    }
    uint32_t nc = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        if (strcmp(ts_node_type(ts_node_named_child(node, i)), "string_content") != 0) {
            return NULL;
        }
    }
    return nc == 0 ? "" : cbm_node_text(a, ts_node_named_child(node, 0), source);
}

/* The first argument's value node of a PHP call (unwrapping `argument`). */
static TSNode php_first_arg_value(TSNode call_node) {
    TSNode none = {0};
    TSNode args = ts_node_child_by_field_name(call_node, TS_FIELD("arguments"));
    if (ts_node_is_null(args) || ts_node_named_child_count(args) == 0) {
        return none;
    }
    TSNode arg = ts_node_named_child(args, 0);
    if (strcmp(ts_node_type(arg), "argument") == 0) {
        return ts_node_named_child_count(arg) == SKIP_ONE ? ts_node_named_child(arg, 0) : none;
    }
    return arg;
}

/* The literal 'prefix' of an attribute-array group (#1146):
 * Route::group(['prefix' => 'v1/autocomplete', 'as' => ...], function () {...}),
 * the form Firefly III's whole API is written in. */
static const char *php_group_array_prefix(CBMArena *a, TSNode group_call, const char *source) {
    TSNode attrs = php_first_arg_value(group_call);
    if (ts_node_is_null(attrs) || strcmp(ts_node_type(attrs), "array_creation_expression") != 0) {
        return NULL;
    }
    uint32_t nc = ts_node_named_child_count(attrs);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode el = ts_node_named_child(attrs, i);
        if (strcmp(ts_node_type(el), "array_element_initializer") != 0 ||
            ts_node_named_child_count(el) != PAIR_LEN) {
            continue;
        }
        const char *key = php_plain_string_value(a, ts_node_named_child(el, 0), source);
        if (key && strcmp(key, "prefix") == 0) {
            return php_plain_string_value(a, ts_node_named_child(el, SKIP_ONE), source);
        }
    }
    return NULL;
}

static const char *php_group_prefix_for_call(CBMArena *a, TSNode node, const char *source) {
    const char *parts[PHP_PREFIX_PARTS_MAX] = {NULL};
    int part_count = 0;
    TSNode cur = ts_node_parent(node);
    for (int depth = 0; depth < PHP_GROUP_WALK_MAX && !ts_node_is_null(cur); depth++) {
        if (strcmp(ts_node_type(cur), "anonymous_function") == 0 ||
            strcmp(ts_node_type(cur), "arrow_function") == 0) {
            /* Is this closure the argument of a ->group(...) call? Walk to
             * the enclosing call and check its method name. */
            TSNode p = ts_node_parent(cur);
            while (!ts_node_is_null(p) && strcmp(ts_node_type(p), "member_call_expression") != 0 &&
                   strcmp(ts_node_type(p), "scoped_call_expression") != 0) {
                if (strcmp(ts_node_type(p), "statement") == 0 ||
                    strcmp(ts_node_type(p), "expression_statement") == 0) {
                    break; /* left the argument position */
                }
                p = ts_node_parent(p);
            }
            if (!ts_node_is_null(p) && (strcmp(ts_node_type(p), "member_call_expression") == 0 ||
                                        strcmp(ts_node_type(p), "scoped_call_expression") == 0)) {
                TSNode gname = ts_node_child_by_field_name(p, TS_FIELD("name"));
                char *gtxt = ts_node_is_null(gname) ? NULL : cbm_node_text(a, gname, source);
                const char *array_prefix = gtxt && strcmp(gtxt, "group") == 0
                                               ? php_group_array_prefix(a, p, source)
                                               : NULL;
                if (array_prefix) {
                    if (part_count < PHP_PREFIX_PARTS_MAX) {
                        parts[part_count++] = array_prefix; /* inner-first */
                    }
                } else if (gtxt && strcmp(gtxt, "group") == 0) {
                    /* Scan the receiver chain for prefix('...'). */
                    TSNode recv = ts_node_child_by_field_name(p, TS_FIELD("object"));
                    for (int hops = 0; hops < PHP_GROUP_WALK_MAX && !ts_node_is_null(recv);
                         hops++) {
                        const char *rk = ts_node_type(recv);
                        if (strcmp(rk, "member_call_expression") == 0 ||
                            strcmp(rk, "scoped_call_expression") == 0) {
                            TSNode rname = ts_node_child_by_field_name(recv, TS_FIELD("name"));
                            char *rtxt =
                                ts_node_is_null(rname) ? NULL : cbm_node_text(a, rname, source);
                            if (rtxt && strcmp(rtxt, "prefix") == 0) {
                                const char *pf = php_chain_prefix_arg(a, recv, source);
                                if (pf && part_count < PHP_PREFIX_PARTS_MAX) {
                                    parts[part_count++] = pf; /* inner-first */
                                }
                                break;
                            }
                            recv = ts_node_child_by_field_name(recv, TS_FIELD("object"));
                        } else {
                            break;
                        }
                    }
                }
            }
        }
        cur = ts_node_parent(cur);
    }
    return route_prefix_compose(a, parts, part_count);
}

/* #686: compose Go router-group prefixes (Fiber, Gin, Echo: `g := app.Group("/admin")`
 * then `g.Post("/x")`). Starting at the route call's receiver, follow:
 *   - an identifier to the latest binding before the use (`:=`, `=`, `var`)
 *     among the preceding statements of the enclosing blocks of the same
 *     function (a re-bound variable uses the binding in effect at the call),
 *   - a `recv.Group("<literal>", ...)` call to its literal prefix and receiver,
 * until the root router (`fiber.New()`, `gin.Default()`, a parameter ...).
 * A non-literal group prefix returns NULL: the route stays un-prefixed rather
 * than carrying a guessed path. Groups passed across functions are not
 * followed (parameters are roots). */
enum { GO_GROUP_HOPS_MAX = 32 };

static const char *go_string_literal_value(CBMArena *a, TSNode n, const char *source) {
    const char *k = ts_node_type(n);
    if (strcmp(k, "interpreted_string_literal") != 0 && strcmp(k, "raw_string_literal") != 0) {
        return NULL;
    }
    char *t = cbm_node_text(a, n, source);
    size_t len = t ? strlen(t) : 0;
    if (len < 2) {
        return NULL;
    }
    t[len - 1] = '\0';
    return t + 1;
}

/* 1 = `recv.Group("<lit>")` (receiver + literal written out), 0 = not a Group
 * call, -1 = a Group call whose prefix is not a string literal. */
static int go_group_call(CBMArena *a, TSNode expr, const char *source, TSNode *recv_out,
                         const char **prefix_out) {
    if (strcmp(ts_node_type(expr), "call_expression") != 0) {
        return 0;
    }
    TSNode fn = ts_node_child_by_field_name(expr, TS_FIELD("function"));
    if (ts_node_is_null(fn) || strcmp(ts_node_type(fn), "selector_expression") != 0) {
        return 0;
    }
    TSNode field = ts_node_child_by_field_name(fn, TS_FIELD("field"));
    const char *ft = ts_node_is_null(field) ? NULL : cbm_node_text(a, field, source);
    if (!ft || strcmp(ft, "Group") != 0) {
        return 0;
    }
    *recv_out = ts_node_child_by_field_name(fn, TS_FIELD("operand"));
    TSNode args = ts_node_child_by_field_name(expr, TS_FIELD("arguments"));
    *prefix_out = NULL;
    if (!ts_node_is_null(args) && ts_node_named_child_count(args) > 0) {
        *prefix_out = go_string_literal_value(a, ts_node_named_child(args, 0), source);
    }
    return *prefix_out ? 1 : -1;
}

/* Value bound to `name` by one var_spec (`var a, b = x, y`), or a null node. */
static TSNode go_var_spec_binding(CBMArena *a, TSNode spec, const char *name, const char *source) {
    TSNode none = {0};
    TSNode value = ts_node_child_by_field_name(spec, TS_FIELD("value"));
    if (ts_node_is_null(value)) {
        return none;
    }
    uint32_t idx = 0;
    uint32_t nc = ts_node_named_child_count(spec);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode c = ts_node_named_child(spec, i);
        if (strcmp(ts_node_type(c), "identifier") != 0) {
            continue;
        }
        const char *t = cbm_node_text(a, c, source);
        if (t && strcmp(t, name) == 0) {
            return idx < ts_node_named_child_count(value) ? ts_node_named_child(value, idx) : none;
        }
        idx++;
    }
    return none;
}

/* Value bound to `name` by statement `stmt`, or a null node. */
static TSNode go_stmt_binding(CBMArena *a, TSNode stmt, const char *name, const char *source) {
    TSNode none = {0};
    const char *k = ts_node_type(stmt);
    if (strcmp(k, "var_declaration") == 0 || strcmp(k, "var_spec_list") == 0) {
        for (uint32_t i = ts_node_named_child_count(stmt); i > 0; i--) {
            TSNode c = ts_node_named_child(stmt, i - 1);
            TSNode v = strcmp(ts_node_type(c), "var_spec") == 0
                           ? go_var_spec_binding(a, c, name, source)
                           : go_stmt_binding(a, c, name, source);
            if (!ts_node_is_null(v)) {
                return v;
            }
        }
        return none;
    }
    if (strcmp(k, "short_var_declaration") != 0 && strcmp(k, "assignment_statement") != 0) {
        return none;
    }
    TSNode left = ts_node_child_by_field_name(stmt, TS_FIELD("left"));
    TSNode right = ts_node_child_by_field_name(stmt, TS_FIELD("right"));
    if (ts_node_is_null(left) || ts_node_is_null(right)) {
        return none;
    }
    uint32_t nl = ts_node_named_child_count(left);
    for (uint32_t i = 0; i < nl; i++) {
        const char *t = cbm_node_text(a, ts_node_named_child(left, i), source);
        if (t && strcmp(t, name) == 0) {
            return i < ts_node_named_child_count(right) ? ts_node_named_child(right, i) : none;
        }
    }
    return none;
}

/* ── go-kit gRPC clients (CBMCall.go_kit_grpc_client) ───────────────── */

/* Where the file declares a name: how often, and the last one's spec and value
 * when it is a constant. */
typedef struct {
    int count;
    TSNode spec;
    TSNode value;
} go_declaration_t;

static bool go_text_is(const CBMExtractCtx *ctx, TSNode node, const char *text) {
    if (ts_node_is_null(node)) {
        return false;
    }
    size_t len = strlen(text);
    uint32_t start = ts_node_start_byte(node);
    return ts_node_end_byte(node) - start == len && memcmp(ctx->source + start, text, len) == 0;
}

/* Add `node` to `out` when it is a statement or a parameter that declares `name`. */
static void go_declaration_add(CBMExtractCtx *ctx, TSNode node, const char *name,
                               go_declaration_t *out) {
    const char *k = ts_node_type(node);
    bool constant = strcmp(k, "const_spec") == 0;
    TSNode names = node;
    if (strcmp(k, "short_var_declaration") == 0 || strcmp(k, "range_clause") == 0 ||
        strcmp(k, "receive_statement") == 0) {
        names = ts_node_child_by_field_name(node, TS_FIELD("left"));
    } else if (strcmp(k, "type_switch_statement") == 0) {
        names = ts_node_child_by_field_name(node, TS_FIELD("alias"));
    } else if (!constant && strcmp(k, "var_spec") != 0 && strcmp(k, "parameter_declaration") != 0 &&
               strcmp(k, "variadic_parameter_declaration") != 0) {
        return;
    }
    uint32_t n = ts_node_is_null(names) ? 0 : ts_node_named_child_count(names);
    for (uint32_t i = 0; i < n; i++) {
        TSNode child = ts_node_named_child(names, i);
        if (strcmp(ts_node_type(child), "identifier") == 0 && go_text_is(ctx, child, name)) {
            out->count++;
            out->spec = node;
            out->value =
                constant ? go_var_spec_binding(ctx->arena, node, name, ctx->source) : (TSNode){0};
        }
    }
}

/* Every declaration of `name` in the tree of `top`. */
static void go_declarations_in(CBMExtractCtx *ctx, TSNode top, const char *name,
                               go_declaration_t *out) {
    TSTreeCursor cursor = ts_tree_cursor_new(top);
    int depth = 0;
    for (;;) {
        go_declaration_add(ctx, ts_tree_cursor_current_node(&cursor), name, out);
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            depth++;
            continue;
        }
        while (depth > 0 && !ts_tree_cursor_goto_next_sibling(&cursor)) {
            (void)ts_tree_cursor_goto_parent(&cursor);
            depth--;
        }
        if (depth == 0) {
            break;
        }
    }
    ts_tree_cursor_delete(&cursor);
}

/* The declarations of `name` in the top-level declaration around `site`
 * (`local`), and among the file's other package-level constants and variables. */
static void go_declarations_of(CBMExtractCtx *ctx, TSNode site, const char *name,
                               go_declaration_t *local, go_declaration_t *package) {
    uint32_t at = ts_node_start_byte(site);
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    bool more = ts_tree_cursor_goto_first_child(&cursor);
    for (; more; more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        TSNode decl = ts_tree_cursor_current_node(&cursor);
        const char *k = ts_node_type(decl);
        if (ts_node_start_byte(decl) <= at && at < ts_node_end_byte(decl)) {
            go_declarations_in(ctx, decl, name, local);
        } else if (strcmp(k, "const_declaration") == 0 || strcmp(k, "var_declaration") == 0) {
            go_declarations_in(ctx, decl, name, package);
        }
    }
    ts_tree_cursor_delete(&cursor);
}

/* The text of a Go string literal, NULL for any other expression. */
static const char *go_string_literal(CBMExtractCtx *ctx, TSNode node) {
    if (ts_node_is_null(node) || (strcmp(ts_node_type(node), "interpreted_string_literal") != 0 &&
                                  strcmp(ts_node_type(node), "raw_string_literal") != 0)) {
        return NULL;
    }
    uint32_t start = ts_node_start_byte(node);
    uint32_t len = ts_node_end_byte(node) - start;
    return len >= CBM_QUOTE_PAIR
               ? cbm_arena_strndup(ctx->arena, ctx->source + start + SKIP_ONE, len - CBM_QUOTE_PAIR)
               : NULL;
}

/* Whether a constant declared inside a function is in scope at `site`. */
static bool go_local_constant_reaches(TSNode spec, TSNode site) {
    TSNode block = ts_node_parent(ts_node_parent(spec));
    return !ts_node_is_null(block) && ts_node_end_byte(spec) <= ts_node_start_byte(site) &&
           ts_node_end_byte(site) <= ts_node_end_byte(block);
}

/* Read a name argument of `site`. False when it is no literal and no constant.
 * `*value` stays NULL for a name this file does not declare. A name declared
 * more than once around the call is not told apart: false. */
static bool go_name_argument(CBMExtractCtx *ctx, TSNode site, TSNode arg, const char **value) {
    *value = go_string_literal(ctx, arg);
    if (*value) {
        return true;
    }
    const char *k = ts_node_type(arg);
    bool selector = strcmp(k, "selector_expression") == 0;
    TSNode root = selector ? ts_node_child_by_field_name(arg, TS_FIELD("operand")) : arg;
    if (ts_node_is_null(root) || strcmp(ts_node_type(root), "identifier") != 0) {
        return false;
    }
    const char *name = cbm_node_text(ctx->arena, root, ctx->source);
    if (!name) {
        return false;
    }
    go_declaration_t local = {0};
    go_declaration_t package = {0};
    go_declarations_of(ctx, site, name, &local, &package);
    if (local.count == 0 && package.count == 0) {
        return true;
    }
    if (selector || (local.count > 0 && (local.count > 1 || ts_node_is_null(local.value) ||
                                         !go_local_constant_reaches(local.spec, site)))) {
        return false;
    }
    if (local.count == 0 && package.count > 1) {
        return false;
    }
    TSNode bound = local.count > 0 ? local.value : package.value;
    *value = go_string_literal(ctx, bound);
    return *value != NULL;
}

/* Mark `call` when it is NewClient of go-kit's gRPC transport and both names can
 * be known, and leave exactly what is known in its arguments. */
static void go_kit_grpc_mark(CBMExtractCtx *ctx, TSNode site, TSNode args, CBMCall *call) {
    enum { SERVICE = 1, METHOD = 2, NAMES_END = 3 };
    TSNode fn = ts_node_child_by_field_name(site, TS_FIELD("function"));
    if (call->arg_count < NAMES_END || ts_node_is_null(fn) ||
        strcmp(ts_node_type(fn), "selector_expression") != 0 ||
        !go_text_is(ctx, ts_node_child_by_field_name(fn, TS_FIELD("field")), "NewClient")) {
        return;
    }
    TSNode package = ts_node_child_by_field_name(fn, TS_FIELD("operand"));
    const char *alias = NULL;
    const CBMImportArray *imports = &ctx->result->imports;
    for (int i = 0; i < imports->count && !alias; i++) {
        const CBMImport *imp = &imports->items[i];
        if (strcmp(imp->module_path, "github.com/go-kit/kit/transport/grpc") == 0 &&
            imp->local_name && go_text_is(ctx, package, imp->local_name)) {
            alias = imp->local_name;
        }
    }
    if (!alias) {
        return;
    }
    go_declaration_t local = {0};
    go_declaration_t other = {0};
    go_declarations_of(ctx, site, alias, &local, &other);
    if (local.count > 0) {
        return;
    }
    const char *names[NAMES_END] = {0};
    int position = 0;
    uint32_t n = ts_node_named_child_count(args);
    for (uint32_t i = 0; i < n && position < NAMES_END; i++) {
        TSNode arg = ts_node_named_child(args, i);
        if (strcmp(ts_node_type(arg), "comment") == 0) {
            continue;
        }
        if (position >= SERVICE && !go_name_argument(ctx, site, arg, &names[position])) {
            return;
        }
        position++;
    }
    call->args[SERVICE].value = names[SERVICE];
    call->args[METHOD].value = names[METHOD];
    call->go_kit_grpc_client = position == NAMES_END;
}

static bool go_is_function_boundary(const char *k) {
    return strcmp(k, "function_declaration") == 0 || strcmp(k, "method_declaration") == 0 ||
           strcmp(k, "func_literal") == 0 || strcmp(k, "source_file") == 0;
}

/* A function of route registrations asks what each receiver is bound to, so one block's bindings
 * are read once: every name each statement binds, by name and then in source order. A statement
 * that names a variable but gives it no value has no row, as go_stmt_binding has no answer. */
typedef struct {
    const char *name;
    uint32_t statement_start;
    uint32_t order;
    TSNode value;
} go_binding_t;

typedef struct {
    const void *block;
    go_binding_t *rows;
    size_t count, capacity;
} go_block_bindings_t;

typedef struct {
    go_block_bindings_t **slots;
    size_t capacity, used;
} go_bindings_table_t;

static bool go_binding_row_add(CBMArena *a, go_block_bindings_t *block, TSNode statement,
                               const char *name, TSNode value) {
    if (ts_node_is_null(value)) {
        return true;
    }
    if (block->count == block->capacity) {
        size_t capacity = block->capacity ? block->capacity * 2 : 16;
        go_binding_t *rows = cbm_arena_alloc(a, capacity * sizeof(*rows));
        if (!rows) {
            return false;
        }
        if (block->count) {
            memcpy(rows, block->rows, block->count * sizeof(*rows));
        }
        block->rows = rows;
        block->capacity = capacity;
    }
    block->rows[block->count] = (go_binding_t){.name = name,
                                               .statement_start = ts_node_start_byte(statement),
                                               .order = (uint32_t)block->count,
                                               .value = value};
    block->count++;
    return true;
}

static bool go_binding_add(CBMArena *a, go_block_bindings_t *block, TSNode statement,
                           const char *name, const char *source) {
    return go_binding_row_add(a, block, statement, name,
                              go_stmt_binding(a, statement, name, source));
}

/* Every name a `var` statement declares, through its specs and their lists. */
static bool go_var_names_add(CBMArena *a, go_block_bindings_t *block, TSNode statement, TSNode list,
                             const char *source) {
    uint32_t count = ts_node_named_child_count(list);
    for (uint32_t i = 0; i < count; i++) {
        TSNode child = ts_node_named_child(list, i);
        const char *kind = ts_node_type(child);
        if (strcmp(kind, "var_spec") == 0) {
            uint32_t parts = ts_node_named_child_count(child);
            for (uint32_t p = 0; p < parts; p++) {
                TSNode part = ts_node_named_child(child, p);
                const char *name = strcmp(ts_node_type(part), "identifier") == 0
                                       ? cbm_node_text(a, part, source)
                                       : NULL;
                if (name && !go_binding_add(a, block, statement, name, source)) {
                    return false;
                }
            }
        } else if (strcmp(kind, "var_spec_list") == 0 &&
                   !go_var_names_add(a, block, statement, child, source)) {
            return false;
        }
    }
    return true;
}

static bool go_statement_names_add(CBMArena *a, go_block_bindings_t *block, TSNode statement,
                                   const char *source) {
    const char *kind = ts_node_type(statement);
    if (strcmp(kind, "var_declaration") == 0 || strcmp(kind, "var_spec_list") == 0) {
        return go_var_names_add(a, block, statement, statement, source);
    }
    if (strcmp(kind, "short_var_declaration") != 0 && strcmp(kind, "assignment_statement") != 0) {
        return true;
    }
    TSNode left = ts_node_child_by_field_name(statement, TS_FIELD("left"));
    uint32_t count = ts_node_is_null(left) ? 0 : ts_node_named_child_count(left);
    for (uint32_t i = 0; i < count; i++) {
        const char *name = cbm_node_text(a, ts_node_named_child(left, i), source);
        if (name && !go_binding_add(a, block, statement, name, source)) {
            return false;
        }
    }
    return true;
}

static int go_binding_order(const void *left, const void *right) {
    const go_binding_t *a = left, *b = right;
    int order = strcmp(a->name, b->name);
    if (order) {
        return order;
    }
    return a->order < b->order ? -1 : a->order > b->order;
}

static go_block_bindings_t *go_block_bindings_build(CBMArena *a, TSNode node, const char *source) {
    go_block_bindings_t *block = cbm_arena_alloc(a, sizeof(*block));
    if (!block) {
        return NULL;
    }
    *block = (go_block_bindings_t){.block = node.id};
    bool ok = true;
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            TSNode statement = ts_tree_cursor_current_node(&cursor);
            cbm_resolve_stats_add(CBM_RESOLVE_STAT_LOOKUP_PROBES, 1);
            ok =
                !ts_node_is_named(statement) || go_statement_names_add(a, block, statement, source);
        } while (ok && ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    if (!ok) {
        return NULL;
    }
    if (block->count > 1) {
        qsort(block->rows, block->count, sizeof(*block->rows), go_binding_order);
    }
    return block;
}

static size_t go_block_hash(const void *id, size_t capacity) {
    uint64_t value = (uint64_t)(uintptr_t)id >> 3;
    value *= UINT64_C(0x9E3779B97F4A7C15);
    return (size_t)(value ^ (value >> 29)) & (capacity - 1);
}

/* This block's bindings, read the first time anything in it asks. */
static go_block_bindings_t *go_block_bindings_of(CBMExtractCtx *ctx, TSNode node) {
    enum { GO_BLOCKS_FIRST = 16 };
    CBMArena *a = ctx->scratch ? ctx->scratch : ctx->arena;
    go_bindings_table_t *table = ctx->go_block_bindings;
    if (!table) {
        table = cbm_arena_calloc(a, sizeof(*table));
        go_block_bindings_t **slots =
            table ? cbm_arena_calloc(a, GO_BLOCKS_FIRST * sizeof(*slots)) : NULL;
        if (!slots) {
            return NULL;
        }
        table->slots = slots;
        table->capacity = GO_BLOCKS_FIRST;
        ctx->go_block_bindings = table;
    }
    size_t at = go_block_hash(node.id, table->capacity);
    while (table->slots[at]) {
        if (table->slots[at]->block == node.id) {
            return table->slots[at];
        }
        at = (at + 1) & (table->capacity - 1);
    }
    go_block_bindings_t *block = go_block_bindings_build(a, node, ctx->source);
    if (!block) {
        return NULL;
    }
    table->slots[at] = block;
    table->used++;
    if (table->used * 2 > table->capacity) {
        size_t capacity = table->capacity * 2;
        go_block_bindings_t **slots = cbm_arena_calloc(a, capacity * sizeof(*slots));
        if (!slots) {
            return NULL;
        }
        for (size_t i = 0; i < table->capacity; i++) {
            if (table->slots[i]) {
                size_t place = go_block_hash(table->slots[i]->block, capacity);
                while (slots[place]) {
                    place = (place + 1) & (capacity - 1);
                }
                slots[place] = table->slots[i];
            }
        }
        table->slots = slots;
        table->capacity = capacity;
    }
    return block;
}

/* The binding of `name` by the last statement in this block that starts before `before`. */
static TSNode go_block_binding(const go_block_bindings_t *block, const char *name,
                               uint32_t before) {
    size_t low = 0, high = block->count;
    while (low < high) {
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_LOOKUP_PROBES, 1);
        size_t middle = low + (high - low) / 2;
        const go_binding_t *row = &block->rows[middle];
        int order = strcmp(row->name, name);
        if (order < 0 || (order == 0 && row->statement_start < before)) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    if (low == 0 || strcmp(block->rows[low - 1].name, name) != 0) {
        return (TSNode){0};
    }
    return block->rows[low - 1].value;
}

/* Latest binding of `name` among the statements preceding `use` in its enclosing blocks, innermost
 * block first; a null node when none. False when memory ran out and the answer is unknown. */
static bool go_find_binding(CBMExtractCtx *ctx, TSNode use, const char *name, TSNode *binding) {
    *binding = (TSNode){0};
    TSNode child = use;
    TSNode cur = ts_node_parent(use);
    while (!ts_node_is_null(cur) && !go_is_function_boundary(ts_node_type(cur))) {
        const char *k = ts_node_type(cur);
        if (strcmp(k, "block") == 0 || strcmp(k, "statement_list") == 0) {
            const go_block_bindings_t *block = go_block_bindings_of(ctx, cur);
            if (!block) {
                return false;
            }
            *binding = go_block_binding(block, name, ts_node_start_byte(child));
            if (!ts_node_is_null(*binding)) {
                return true;
            }
        }
        child = cur;
        cur = ts_node_parent(cur);
    }
    return true;
}

/* gorilla/mux builds a route by chaining: `r.Path("/x").Methods("POST").Handler(h)`,
 * `r.HandleFunc("/x", h).Methods("POST")`, and a subrouter the same way:
 * `r.PathPrefix("/v1").Subrouter()`. These helpers read such a chain. */
static bool go_file_imports_mux(const CBMExtractCtx *ctx) {
    const CBMImportArray *imports = &ctx->result->imports;
    for (int i = 0; i < imports->count; i++) {
        const char *path = imports->items[i].module_path;
        /* minio/mux is a fork with the same API */
        if (path && (strcmp(path, "github.com/gorilla/mux") == 0 ||
                     strcmp(path, "github.com/minio/mux") == 0)) {
            return true;
        }
    }
    return false;
}

/* The method name of a call `recv.Name(args)`, with its receiver and argument
 * list; NULL for any other expression. */
static const char *go_method_call(CBMArena *a, TSNode expr, const char *source, TSNode *recv_out,
                                  TSNode *args_out) {
    if (ts_node_is_null(expr) || strcmp(ts_node_type(expr), "call_expression") != 0) {
        return NULL;
    }
    TSNode fn = ts_node_child_by_field_name(expr, TS_FIELD("function"));
    if (ts_node_is_null(fn) || strcmp(ts_node_type(fn), "selector_expression") != 0) {
        return NULL;
    }
    TSNode field = ts_node_child_by_field_name(fn, TS_FIELD("field"));
    *recv_out = ts_node_child_by_field_name(fn, TS_FIELD("operand"));
    *args_out = ts_node_child_by_field_name(expr, TS_FIELD("arguments"));
    return ts_node_is_null(field) || ts_node_is_null(*args_out) ? NULL
                                                                : cbm_node_text(a, field, source);
}

/* A mux.Route method that only narrows or names the route. */
static bool go_mux_is_matcher(const char *name) {
    static const char *const names[] = {"NewRoute",      "Name",        "Host",
                                        "Schemes",       "Headers",     "Queries",
                                        "HeadersRegexp", "MatcherFunc", "BuildVarsFunc"};
    for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); i++) {
        if (strcmp(names[i], name) == 0) {
            return true;
        }
    }
    return false;
}

/* The only argument of a call, or a null node. */
static TSNode go_sole_arg(TSNode args) {
    TSNode found = {0};
    uint32_t count = ts_node_named_child_count(args);
    for (uint32_t i = 0; i < count; i++) {
        TSNode arg = ts_node_named_child(args, i);
        if (strcmp(ts_node_type(arg), "comment") == 0) {
            continue;
        }
        if (!ts_node_is_null(found)) {
            return (TSNode){0};
        }
        found = arg;
    }
    return found;
}

/* True when `list` (a parameter list) declares `name`. */
static bool go_params_declare(CBMArena *a, TSNode list, const char *name, const char *source) {
    uint32_t count = ts_node_is_null(list) ? 0 : ts_node_named_child_count(list);
    for (uint32_t i = 0; i < count; i++) {
        TSNode param = ts_node_named_child(list, i);
        uint32_t parts = ts_node_named_child_count(param);
        for (uint32_t j = 0; j < parts; j++) {
            TSNode part = ts_node_named_child(param, j);
            const char *text = strcmp(ts_node_type(part), "identifier") == 0
                                   ? cbm_node_text(a, part, source)
                                   : NULL;
            if (text && strcmp(text, name) == 0) {
                return true;
            }
        }
    }
    return false;
}

/* True when `name`, used at `use`, is a parameter or a variable of an enclosing
 * function, so it is no package-level name; also when that is not known. */
static bool go_name_is_local(CBMExtractCtx *ctx, TSNode use, const char *name) {
    TSNode from = use;
    for (;;) {
        TSNode bound = {0};
        if (!go_find_binding(ctx, from, name, &bound) || !ts_node_is_null(bound)) {
            return true;
        }
        TSNode fn = ts_node_parent(from);
        while (!ts_node_is_null(fn) && !go_is_function_boundary(ts_node_type(fn))) {
            fn = ts_node_parent(fn);
        }
        if (ts_node_is_null(fn) || strcmp(ts_node_type(fn), "source_file") == 0) {
            return false;
        }
        if (go_params_declare(ctx->arena, ts_node_child_by_field_name(fn, TS_FIELD("parameters")),
                              name, ctx->source) ||
            go_params_declare(ctx->arena, ts_node_child_by_field_name(fn, TS_FIELD("receiver")),
                              name, ctx->source)) {
            return true;
        }
        from = fn;
    }
}

/* The file's package-level constants by name, read the first time a path asks:
 * a file of generated routes may have as many constants as routes. */
static const go_block_bindings_t *go_file_consts_of(CBMExtractCtx *ctx) {
    if (ctx->go_file_consts) {
        return ctx->go_file_consts;
    }
    CBMArena *a = ctx->scratch ? ctx->scratch : ctx->arena;
    go_block_bindings_t *consts = cbm_arena_calloc(a, sizeof(*consts));
    bool ok = consts != NULL;
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    bool more = ts_tree_cursor_goto_first_child(&cursor);
    while (ok && more) {
        TSNode decl = ts_tree_cursor_current_node(&cursor);
        bool in_const = strcmp(ts_node_type(decl), "const_declaration") == 0 &&
                        ts_tree_cursor_goto_first_child(&cursor);
        for (bool next = in_const; ok && next; next = ts_tree_cursor_goto_next_sibling(&cursor)) {
            TSNode spec = ts_tree_cursor_current_node(&cursor);
            bool is_spec = strcmp(ts_node_type(spec), "const_spec") == 0;
            uint32_t parts = is_spec ? ts_node_named_child_count(spec) : 0;
            for (uint32_t i = 0; ok && i < parts; i++) {
                TSNode part = ts_node_named_child(spec, i);
                const char *name = strcmp(ts_node_type(part), "identifier") == 0
                                       ? cbm_node_text(a, part, ctx->source)
                                       : NULL;
                ok = !name || go_binding_row_add(a, consts, spec, name,
                                                 go_var_spec_binding(a, spec, name, ctx->source));
            }
        }
        if (in_const) {
            (void)ts_tree_cursor_goto_parent(&cursor);
        }
        more = ts_tree_cursor_goto_next_sibling(&cursor);
    }
    ts_tree_cursor_delete(&cursor);
    if (!ok) {
        return NULL;
    }
    if (consts->count > 1) {
        qsort(consts->rows, consts->count, sizeof(*consts->rows), go_binding_order);
    }
    ctx->go_file_consts = consts;
    return consts;
}

/* The value this file's package-level `const name = value` gives, or a null node. */
static TSNode go_file_const(CBMExtractCtx *ctx, const char *name) {
    const go_block_bindings_t *consts = go_file_consts_of(ctx);
    return consts ? go_block_binding(consts, name, UINT32_MAX) : (TSNode){0};
}

/* The exact string of a path expression: a literal, a constant of this file, or
 * a sum of those. NULL when any part is unknown. */
static const char *go_exact_string(CBMExtractCtx *ctx, TSNode expr, int depth) {
    enum { GO_STRING_DEPTH_MAX = 8 };
    if (ts_node_is_null(expr) || depth >= GO_STRING_DEPTH_MAX) {
        return NULL;
    }
    const char *kind = ts_node_type(expr);
    if (strcmp(kind, "parenthesized_expression") == 0) {
        return go_exact_string(ctx, ts_node_named_child(expr, 0), depth + 1);
    }
    if (strcmp(kind, "identifier") == 0) {
        const char *name = cbm_node_text(ctx->arena, expr, ctx->source);
        return name && !go_name_is_local(ctx, expr, name)
                   ? go_exact_string(ctx, go_file_const(ctx, name), depth + 1)
                   : NULL;
    }
    if (strcmp(kind, "binary_expression") == 0) {
        TSNode op = ts_node_child_by_field_name(expr, TS_FIELD("operator"));
        if (ts_node_is_null(op) || strcmp(ts_node_type(op), "+") != 0) {
            return NULL;
        }
        const char *left =
            go_exact_string(ctx, ts_node_child_by_field_name(expr, TS_FIELD("left")), depth + 1);
        const char *right =
            left ? go_exact_string(ctx, ts_node_child_by_field_name(expr, TS_FIELD("right")),
                                   depth + 1)
                 : NULL;
        return right ? cbm_arena_sprintf(ctx->arena, "%s%s", left, right) : NULL;
    }
    return go_string_literal_value(ctx->arena, expr, ctx->source);
}

/* A mux path template, its variables without their patterns: "/x/{id:[0-9]{3}}"
 * reads "/x/{id}". NULL unless it opens with a slash, as mux requires, or is
 * empty: on a subrouter that is the subrouter's own path. */
static const char *go_mux_template(CBMArena *a, const char *path) {
    if (!path || (path[0] && path[0] != '/')) {
        return NULL;
    }
    char *out = cbm_arena_strndup(a, path, strlen(path));
    if (!out) {
        return NULL;
    }
    size_t n = 0;
    int depth = 0;
    bool pattern = false;
    for (const char *p = path; *p; p++) {
        if (*p == '}' && depth > 0 && --depth == 0) {
            pattern = false;
        }
        pattern = pattern || (*p == ':' && depth == 1);
        if (*p == '{') {
            depth++;
        }
        if (!pattern) {
            out[n++] = *p;
        }
    }
    out[n] = '\0';
    return depth == 0 ? out : NULL;
}

/* The methods a `.Methods(...)` call names, comma-separated; NULL when one of
 * them is neither a literal nor a net/http constant. */
static const char *go_mux_methods(CBMExtractCtx *ctx, TSNode args) {
    enum { GO_METHOD_MAX = 15, GO_HTTP_CONST_PREFIX = 11 }; /* strlen("http.Method") */
    const char *list = NULL;
    uint32_t count = ts_node_named_child_count(args);
    for (uint32_t i = 0; i < count; i++) {
        TSNode arg = ts_node_named_child(args, i);
        const char *kind = ts_node_type(arg);
        if (strcmp(kind, "comment") == 0) {
            continue;
        }
        const char *text = NULL;
        if (strcmp(kind, "selector_expression") == 0) {
            text = cbm_node_text(ctx->arena, arg, ctx->source);
            text = text && strncmp(text, "http.Method", GO_HTTP_CONST_PREFIX) == 0
                       ? text + GO_HTTP_CONST_PREFIX
                       : NULL;
        } else {
            text = go_exact_string(ctx, arg, 0);
        }
        size_t len = text ? strlen(text) : 0;
        if (len == 0 || len > GO_METHOD_MAX) {
            return NULL;
        }
        char method[GO_METHOD_MAX + 1];
        for (size_t j = 0; j < len; j++) {
            method[j] = text[j] >= 'a' && text[j] <= 'z' ? (char)(text[j] - 'a' + 'A') : text[j];
            if (method[j] < 'A' || method[j] > 'Z') {
                return NULL;
            }
        }
        method[len] = '\0';
        list = list ? cbm_arena_sprintf(ctx->arena, "%s,%s", list, method)
                    : cbm_arena_strndup(ctx->arena, method, len);
    }
    return list;
}

/* What the receivers of a route registration add to it. */
typedef struct {
    const char *prefix;  /* composed prefix of the groups and subrouters, or NULL */
    const char *path;    /* the path of the route builder itself, or NULL */
    const char *methods; /* its methods, else those of its subrouter, or NULL for any */
    bool unknown;        /* a prefix, path or method that could not be read */
} go_route_scope_t;

/* `builder`: `expr` is a mux.Route under construction (what `.Handler(h)` is
 * called on); otherwise it is the router a route is registered on. */
static go_route_scope_t go_route_scope(CBMExtractCtx *ctx, TSNode expr, bool builder) {
    CBMArena *a = ctx->arena;
    const char *source = ctx->source;
    const go_route_scope_t unknown = {.unknown = true};
    go_route_scope_t scope = {0};
    bool mux = builder || go_file_imports_mux(ctx);
    bool own = builder;    /* still inside the route's own chain */
    bool in_mux = builder; /* inside a chain of mux.Route methods */
    const char *parts[GO_GROUP_HOPS_MAX] = {NULL};
    int part_count = 0;
    TSNode recv = expr;
    for (int hop = 0; !ts_node_is_null(recv); hop++) {
        if (hop >= GO_GROUP_HOPS_MAX) {
            return unknown; /* chain too deep to trust: never a partial prefix */
        }
        const char *k = ts_node_type(recv);
        if (strcmp(k, "parenthesized_expression") == 0 && ts_node_named_child_count(recv) > 0) {
            recv = ts_node_named_child(recv, 0);
            continue;
        }
        if (strcmp(k, "identifier") == 0) {
            const char *name = cbm_node_text(a, recv, source);
            TSNode bound = {0};
            if (name && !go_find_binding(ctx, recv, name, &bound)) {
                return unknown; /* never a partial prefix */
            }
            recv = bound;
            continue; /* unbound (parameter, package var): root reached */
        }
        TSNode inner = {0};
        TSNode args = {0};
        const char *name = mux ? go_method_call(a, recv, source, &inner, &args) : NULL;
        if (name && strcmp(name, "Subrouter") == 0) {
            in_mux = true;
            own = false;
            recv = inner;
            continue;
        }
        if (name && in_mux) {
            if (strcmp(name, "PathPrefix") == 0 || strcmp(name, "Path") == 0) {
                const char *part = go_mux_template(a, go_exact_string(ctx, go_sole_arg(args), 0));
                if (!part) {
                    return unknown;
                }
                if (own) {
                    scope.path = scope.path ? route_path_with_prefix(a, part, scope.path) : part;
                } else {
                    parts[part_count++] = part;
                }
                recv = inner;
                continue;
            }
            if (strcmp(name, "Methods") == 0) {
                const char *methods = go_mux_methods(ctx, args);
                if (!methods) {
                    return unknown;
                }
                scope.methods = scope.methods ? scope.methods : methods;
                recv = inner;
                continue;
            }
            if (go_mux_is_matcher(name)) {
                recv = inner;
                continue;
            }
        }
        const char *prefix = NULL;
        int g = go_group_call(a, recv, source, &inner, &prefix);
        if (g < 0) {
            return unknown; /* dynamic prefix: do not guess */
        }
        if (g == 0) {
            break; /* root router constructor or other expression */
        }
        in_mux = false;
        own = false;
        parts[part_count++] = prefix; /* inner-first */
        recv = inner;
    }
    scope.prefix = route_prefix_compose(a, parts, part_count);
    return scope;
}

/* The router (or route builder) a route call is made on, or a null node. */
static TSNode go_call_receiver(TSNode call) {
    TSNode fn = ts_node_child_by_field_name(call, TS_FIELD("function"));
    return ts_node_is_null(fn) || strcmp(ts_node_type(fn), "selector_expression") != 0
               ? (TSNode){0}
               : ts_node_child_by_field_name(fn, TS_FIELD("operand"));
}

static const char *go_group_prefix_for_call(CBMExtractCtx *ctx, TSNode call) {
    return go_route_scope(ctx, go_call_receiver(call), false).prefix;
}

/* Read the methods chained AFTER a registration, `r.Handle("/x", h).Methods("GET")`.
 * False when the chain goes on in a way that leaves the route unknown. */
static bool go_mux_trailing_methods(CBMExtractCtx *ctx, TSNode call, const char **methods) {
    for (;;) {
        TSNode sel = ts_node_parent(call);
        TSNode next = ts_node_is_null(sel) ? sel : ts_node_parent(sel);
        TSNode recv = {0};
        TSNode args = {0};
        const char *name = go_method_call(ctx->arena, next, ctx->source, &recv, &args);
        if (!name || !ts_node_eq(recv, call)) {
            return true;
        }
        if (strcmp(name, "Methods") == 0) {
            *methods = go_mux_methods(ctx, args);
            if (!*methods) {
                return false;
            }
        } else if (strcmp(name, "Path") == 0 || strcmp(name, "PathPrefix") == 0) {
            return false;
        } else if (!go_mux_is_matcher(name)) {
            return true;
        }
        call = next;
    }
}

/* The handler a `.Handler(h)` call names: a function or method reference, or the
 * callee of `wrap(h)` / `newHandler(d)`, whose arguments the route passes read. A
 * variable or parameter names no function. */
static const char *go_mux_handler_ref(CBMExtractCtx *ctx, TSNode arg) {
    const char *kind = ts_node_type(arg);
    if (strcmp(kind, "call_expression") == 0) {
        arg = ts_node_child_by_field_name(arg, TS_FIELD("function"));
        kind = ts_node_is_null(arg) ? "" : ts_node_type(arg);
    } else if (strcmp(kind, "identifier") == 0) {
        const char *name = cbm_node_text(ctx->arena, arg, ctx->source);
        return name && !go_name_is_local(ctx, arg, name) ? name : NULL;
    }
    if (strcmp(kind, "identifier") != 0 && strcmp(kind, "selector_expression") != 0) {
        return NULL;
    }
    const char *text = cbm_node_text(ctx->arena, arg, ctx->source);
    return text && !strpbrk(text, "([{ \t\r\n") ? text : NULL;
}

/* True for `r.Path("/x")` inside a chain that goes on to `.Handler(h)` or
 * `.Subrouter()`: its path declares a route, it is no request to that URL. A call
 * is asked before the calls it is made on, so the walk ends at the last one asked. */
static bool go_mux_is_step(CBMExtractCtx *ctx, TSNode call) {
    const void *asked = call.id;
    bool step = false;
    for (;;) {
        TSNode sel = ts_node_parent(call);
        TSNode next = ts_node_is_null(sel) ? sel : ts_node_parent(sel);
        TSNode recv = {0};
        TSNode args = {0};
        const char *name = go_method_call(ctx->arena, next, ctx->source, &recv, &args);
        if (!name || !ts_node_eq(recv, call)) {
            break;
        }
        if (strcmp(name, "Handler") == 0 || strcmp(name, "HandlerFunc") == 0 ||
            strcmp(name, "Subrouter") == 0) {
            step = true;
            break;
        }
        if (next.id == ctx->go_mux_step_asked) {
            step = ctx->go_mux_step;
            break;
        }
        if (strcmp(name, "Methods") != 0 && strcmp(name, "Path") != 0 &&
            strcmp(name, "PathPrefix") != 0 && !go_mux_is_matcher(name)) {
            break;
        }
        call = next;
    }
    ctx->go_mux_step_asked = asked;
    ctx->go_mux_step = step;
    return step;
}

/* Fill in the route a gorilla/mux chain registers with this call. */
static void go_mux_route(CBMExtractCtx *ctx, TSNode node, TSNode args, CBMCall *call) {
    TSNode recv = {0};
    TSNode own_args = {0};
    const char *name = go_method_call(ctx->arena, node, ctx->source, &recv, &own_args);
    if (!name) {
        return;
    }
    if (strcmp(name, "Path") == 0 || strcmp(name, "PathPrefix") == 0) {
        if (go_file_imports_mux(ctx) && go_mux_is_step(ctx, node)) {
            call->first_string_arg = NULL;
            call->second_arg_name = NULL;
            call->arg_count = 0;
        }
        return;
    }
    bool builder = strcmp(name, "Handler") == 0 || strcmp(name, "HandlerFunc") == 0;
    if ((!builder && strcmp(name, "Handle") != 0 && strcmp(name, "HandleFunc") != 0) ||
        !go_file_imports_mux(ctx)) {
        return;
    }
    go_route_scope_t scope = go_route_scope(ctx, recv, builder);
    if (scope.unknown || !go_mux_trailing_methods(ctx, node, &scope.methods)) {
        return;
    }
    TSNode handler = {0};
    if (builder) {
        handler = go_sole_arg(args);
    } else if (ts_node_named_child_count(args) == PAIR_LEN) {
        /* `Handle(path, h)`: the path is this call's own */
        scope.path =
            go_mux_template(ctx->arena, go_exact_string(ctx, ts_node_named_child(args, 0), 0));
        handler = ts_node_named_child(args, SKIP_ONE);
    }
    if (!scope.path || (!scope.path[0] && !scope.prefix) || ts_node_is_null(handler)) {
        return;
    }
    call->first_string_arg =
        scope.prefix ? route_path_with_prefix(ctx->arena, scope.prefix, scope.path) : scope.path;
    call->second_arg_name = go_mux_handler_ref(ctx, handler);
    call->http_method = scope.methods;
    call->mux_route = true;
}

/* Routes registered inside router groups must carry the composed path — the
 * resolve passes only see the flat CBMCall, so the enclosing group chain can
 * only be read here where the AST still exists. Laravel `prefix()->group()`
 * closures (#952), Go `x.Group("/p")` receivers (#686) and FastAPI
 * `APIRouter(prefix="/p")` receivers (#678). Returns the route path to store
 * (unchanged when no group prefix applies). */
static const char *route_path_with_group_prefix(CBMExtractCtx *ctx, TSNode node,
                                                const char *callee_name, const char *path) {
    if (ctx->language == CBM_LANG_PYTHON) {
        return cbm_py_router_route_path(ctx, node, path);
    }
    if (!path || path[0] != '/' || !callee_name ||
        cbm_service_pattern_route_method(callee_name) == NULL) {
        return path;
    }
    const char *gp = NULL;
    if (ctx->language == CBM_LANG_PHP) {
        gp = php_group_prefix_for_call(ctx->arena, node, ctx->source);
    } else if (ctx->language == CBM_LANG_GO) {
        gp = go_group_prefix_for_call(ctx, node);
    }
    return (gp && gp[0]) ? route_path_with_prefix(ctx->arena, gp, path) : path;
}

/* A Laravel route registrar receiver (#1146): the Route facade — also at the
 * root of a registrar chain, Route::middleware('auth')->get(...) — or the
 * $router instance route files are loaded with (RouteServiceProvider, Lumen).
 * The same literal `Route` scope the #952 callee qualification accepts. */
static bool php_is_laravel_registrar(CBMArena *a, TSNode call_node, const char *source) {
    TSNode cur = call_node;
    for (int hops = 0; hops < PHP_GROUP_WALK_MAX && !ts_node_is_null(cur); hops++) {
        const char *kind = ts_node_type(cur);
        if (strcmp(kind, "scoped_call_expression") == 0) {
            TSNode scope = ts_node_child_by_field_name(cur, TS_FIELD("scope"));
            const char *st = ts_node_is_null(scope) ? NULL : cbm_node_text(a, scope, source);
            return st && strcmp(st, "Route") == 0;
        }
        if (strcmp(kind, "variable_name") == 0) {
            const char *vt = cbm_node_text(a, cur, source);
            return vt && strcmp(vt, "$router") == 0;
        }
        if (strcmp(kind, "member_call_expression") != 0) {
            return false;
        }
        cur = ts_node_child_by_field_name(cur, TS_FIELD("object"));
    }
    return false;
}

/* Laravel accepts a route URI with or without its leading slash and trims
 * '/' from both ends: Route::get('users', ...) serves /users, and '' is the
 * group root. The route passes only mint a Route for a path that starts with
 * '/', so give a recognised registration's literal URI its slash here, where
 * the first argument is still at hand (#1146). Returns NULL — leave the call
 * alone — for any other call, any non-literal URI, or one already slashed:
 * `$request->get('name')`, `Cache::get('key')` and a collection's get('k')
 * keep their argument. */
static const char *php_laravel_route_uri(CBMArena *a, TSNode call_node, const char *source) {
    static const char *const verbs[] = {"get", "post", "put", "patch", "delete", NULL};
    TSNode mname = ts_node_child_by_field_name(call_node, TS_FIELD("name"));
    const char *verb = ts_node_is_null(mname) ? NULL : cbm_node_text(a, mname, source);
    bool is_verb = false;
    for (int i = 0; verb && verbs[i] && !is_verb; i++) {
        is_verb = strcmp(verb, verbs[i]) == 0;
    }
    if (!is_verb || !php_is_laravel_registrar(a, call_node, source)) {
        return NULL;
    }
    TSNode arg0 = php_first_arg_value(call_node);
    const char *uri = ts_node_is_null(arg0) ? NULL : php_plain_string_value(a, arg0, source);
    if (!uri || uri[0] == '/') {
        return NULL;
    }
    size_t len = strlen(uri);
    while (len > 0 && uri[len - SKIP_ONE] == '/') {
        len--;
    }
    return cbm_arena_sprintf(a, "/%.*s", (int)len, uri);
}

/* Is a Laravel registration's action (its last argument) a string — 'index'
 * inside a Route::controller() group, 'UserController@show'? Such an action
 * does not say which class owns the method, so resolving it could only guess a
 * same-named function anywhere in the repo. */
static bool php_route_action_is_string(TSNode call_node) {
    TSNode args = ts_node_child_by_field_name(call_node, TS_FIELD("arguments"));
    uint32_t nc = ts_node_is_null(args) ? 0 : ts_node_named_child_count(args);
    if (nc < PAIR_LEN) {
        return false;
    }
    TSNode action = ts_node_named_child(args, nc - SKIP_ONE);
    if (strcmp(ts_node_type(action), "argument") == 0 &&
        ts_node_named_child_count(action) == SKIP_ONE) {
        action = ts_node_named_child(action, 0);
    }
    const char *kind = ts_node_type(action);
    return strcmp(kind, "string") == 0 || strcmp(kind, "encapsed_string") == 0;
}

static bool is_nested_verilog_call_wrapper(CBMLanguage lang, TSNode node) {
    if (lang != CBM_LANG_VERILOG || strcmp(ts_node_type(node), "subroutine_call") != 0) {
        return false;
    }

    TSNode parent = ts_node_parent(node);
    return !ts_node_is_null(parent) &&
           strcmp(ts_node_type(parent), "function_subroutine_call") == 0;
}

static char *extract_callee_name(CBMArena *a, TSNode node, const char *source, CBMLanguage lang) {
    if (call_node_is_definition_container(lang, node, source)) {
        return NULL;
    }
    if (is_nested_verilog_call_wrapper(lang, node)) {
        return NULL;
    }

    // Lean 4: skip type-position applies
    if (lang == CBM_LANG_LEAN && strcmp(ts_node_type(node), "apply") == 0) {
        if (lean_is_in_type_position(node)) {
            return NULL;
        }
    }

    /* Pkl: resolve here and return unconditionally — the access-expr call node
     * types double as plain property reads, so falling through to field-based or
     * generic first-identifier resolution would mint a CALLS edge for every
     * property read (a bare `host` has an `identifier` first child, which the
     * generic fallback would happily emit). NULL here means "not a call". */
    if (lang == CBM_LANG_PKL) {
        return extract_pkl_callee(a, node, source, ts_node_type(node));
    }

    /* VB.NET: resolve here and return unconditionally, like Pkl. The generic
     * constructor path would name `New System.Windows.Forms.Button()` after
     * its misparsed `New System` prefix, and the first-identifier fallback
     * would turn indexing into calls of anything. NULL means "not a call". */
    if (lang == CBM_LANG_VISUALBASIC) {
        /* `[Stop]()`, `Me.[Option]()`, `a.[Next]()`: the escape brackets
         * are lexical, and the definitions are stored with the bare word. */
        char *callee = vb_callee(a, node, source, ts_node_type(node));
        cbm_vb_strip_escape_brackets(callee);
        return callee;
    }

    // Helm / Go templates: resolve `include "x"` / `template "x"` to the
    // referenced named template so it links to the define'd Function (#338).
    if (lang == CBM_LANG_GOTEMPLATE) {
        char *g = gotemplate_callee(a, node, source);
        if (g) {
            return g;
        }
    }

    // Constructor / instantiation nodes (new T(), object_creation, instance_expression):
    // resolve to the constructed type so a CALLS edge links to the class/constructor.
    char *ctor = extract_constructor_callee(a, node, source, ts_node_type(node));
    if (ctor) {
        return ctor;
    }

    // Ruby: `Widget.new(...)` is a method call on a constant receiver whose
    // method is `new`.  The constructor body lives in `initialize`, so a callee
    // of "new" never resolves.  Redirect to the receiver type name so the call
    // links to the class/constructor like every other language's `new T()`.
    // Scope-resolved receivers (`Admin::User.new`) get the same treatment —
    // the callee carries the full constant path ("Admin::User"), whose bare
    // leaf ("User") is what resolution joins on.
    if (lang == CBM_LANG_RUBY) {
        TSNode m = ts_node_child_by_field_name(node, TS_FIELD("method"));
        TSNode recv = ts_node_child_by_field_name(node, TS_FIELD("receiver"));
        if (!ts_node_is_null(m) && !ts_node_is_null(recv) &&
            (strcmp(ts_node_type(recv), "constant") == 0 ||
             strcmp(ts_node_type(recv), "scope_resolution") == 0)) {
            char *mt = cbm_node_text(a, m, source);
            if (mt && strcmp(mt, "new") == 0) {
                char *rt = cbm_node_text(a, recv, source);
                if (rt && rt[0]) {
                    return rt;
                }
            }
        }
    }

    /* #952: PHP facade route registrations (`Route::get(...)`, a
     * scoped_call_expression) must carry the scope in the callee text — the
     * empty-resolution route fallback keys on the "::get" suffix table, and
     * the bare "get" that generic field resolution would return deliberately
     * never matches (every $obj->get() would become a route). Runs BEFORE
     * field-based resolution, which short-circuits on the `name` field.
     * Gated to the literal `Route` scope AND a route-method match: any other
     * scope (Cache::get) would suffix-match "::get" too and mint junk routes
     * from slash-prefixed keys. Known limitation: aliased facade imports are
     * not recognized. */
    if (lang == CBM_LANG_PHP && strcmp(ts_node_type(node), "scoped_call_expression") == 0) {
        TSNode scope = ts_node_child_by_field_name(node, TS_FIELD("scope"));
        TSNode mname = ts_node_child_by_field_name(node, TS_FIELD("name"));
        if (!ts_node_is_null(scope) && !ts_node_is_null(mname)) {
            char *sc = cbm_node_text(a, scope, source);
            char *mn = cbm_node_text(a, mname, source);
            if (sc && mn && strcmp(sc, "Route") == 0) {
                char *qual = cbm_arena_sprintf(a, "%s::%s", sc, mn);
                if (qual && cbm_service_pattern_route_method(qual) != NULL) {
                    return qual;
                }
            }
        }
    }

    // Try common field-based resolution first
    char *name = extract_callee_from_fields(a, node, source, lang);
    if (name) {
        if (lang == CBM_LANG_VB6) {
            /* `s = GetText$()` reaches the field path before the VB6 branch:
             * strip the type character here too, so it calls GetText. */
            cbm_vb6_strip_type_suffix(name);
        }
        return name;
    }

    // Language-specific patterns
    name = extract_callee_lang_specific(a, node, source, lang);
    if (name) {
        return name;
    }

    // Generic fallback: first identifier child
    if (ts_node_child_count(node) > 0) {
        TSNode first = ts_node_child(node, 0);
        if (strcmp(ts_node_type(first), "identifier") == 0) {
            return cbm_node_text(a, first, source);
        }
    }

    return NULL;
}

// Strip quotes and validate a string arg. Returns validated text or NULL.
static const char *strip_and_validate_string_arg(CBMArena *a, char *text) {
    if (!text || !text[0]) {
        return NULL;
    }
    int len = (int)strlen(text);
    if (len >= CBM_QUOTE_PAIR && (text[0] == '"' || text[0] == '\'')) {
        text = cbm_arena_strndup(a, text + CBM_QUOTE_OFFSET, (size_t)(len - CBM_QUOTE_PAIR));
        len -= CBM_QUOTE_PAIR;
    }
    if (!text || len <= 0 || len >= MAX_STRING_ARG_LEN) {
        return NULL;
    }
    for (int vi = 0; vi < len; vi++) {
        if ((unsigned char)text[vi] < MIN_PRINTABLE && text[vi] != '\t') {
            return NULL;
        }
    }
    return text;
}

// Return the (dequoted) first string-literal child of a node, or NULL.
static char *gotemplate_string_child(CBMArena *a, TSNode parent, const char *source) {
    TSNode s = cbm_find_child_by_kind(parent, "interpreted_string_literal");
    if (ts_node_is_null(s)) {
        return NULL;
    }
    char *text = cbm_node_text(a, s, source);
    const char *v = strip_and_validate_string_arg(a, text);
    return (char *)v;
}

// Resolve a Go-template / Helm call to the referenced named template:
//   {{ template "x" . }}            -> template_action, name is a string child
//   {{ include "x" . }}             -> function_call(include), name is first string arg
// Returns NULL for any other node so generic resolution names the function.
static char *gotemplate_callee(CBMArena *a, TSNode node, const char *source) {
    const char *k = ts_node_type(node);
    if (strcmp(k, "template_action") == 0) {
        return gotemplate_string_child(a, node, source);
    }
    if (strcmp(k, "function_call") == 0) {
        TSNode fn = cbm_find_child_by_kind(node, "identifier");
        if (ts_node_is_null(fn)) {
            return NULL;
        }
        char *fname = cbm_node_text(a, fn, source);
        if (!fname || (strcmp(fname, "include") != 0 && strcmp(fname, "template") != 0 &&
                       strcmp(fname, "tpl") != 0)) {
            return NULL;
        }
        TSNode args = ts_node_child_by_field_name(node, TS_FIELD("arguments"));
        if (ts_node_is_null(args)) {
            args = cbm_find_child_by_kind(node, "argument_list");
        }
        if (ts_node_is_null(args)) {
            return NULL;
        }
        return gotemplate_string_child(a, args, source);
    }
    return NULL;
}

static const char *extract_nth_string_arg(CBMExtractCtx *ctx, TSNode args, uint32_t n) {
    uint32_t nc = ts_node_named_child_count(args);
    uint32_t found = 0;
    for (uint32_t ai = 0; ai < nc && ai < MAX_POSITIONAL_SCAN + n; ai++) {
        TSNode arg = ts_node_named_child(args, ai);
        const char *ak = ts_node_type(arg);
        if (is_string_like(ak)) {
            if (found == n) {
                char *text = cbm_node_text(ctx->arena, arg, ctx->source);
                return strip_and_validate_string_arg(ctx->arena, text);
            }
            found++;
        }
    }
    return NULL;
}

// IRIS embedded Python names the target class in the receiver:
// iris.cls("Pkg.Class").Method(...) calls ClassMethod Pkg.Class.Method.
// Returns "Pkg.Class.Method", or NULL unless the receiver is iris.cls() with
// a string-literal first argument. A non-literal class names nothing, so it
// gets no class-qualified callee rather than a guessed one.
static const char *python_iris_cls_callee(CBMExtractCtx *ctx, TSNode call_node) {
    TSNode fn = ts_node_child_by_field_name(call_node, TS_FIELD("function"));
    if (ts_node_is_null(fn) || strcmp(ts_node_type(fn), "attribute") != 0) {
        return NULL;
    }
    TSNode recv = ts_node_child_by_field_name(fn, TS_FIELD("object"));
    TSNode meth = ts_node_child_by_field_name(fn, TS_FIELD("attribute"));
    if (ts_node_is_null(recv) || ts_node_is_null(meth) || strcmp(ts_node_type(recv), "call") != 0) {
        return NULL;
    }
    TSNode recv_fn = ts_node_child_by_field_name(recv, TS_FIELD("function"));
    TSNode recv_args = ts_node_child_by_field_name(recv, TS_FIELD("arguments"));
    if (ts_node_is_null(recv_fn) || ts_node_is_null(recv_args) ||
        ts_node_named_child_count(recv_args) == 0) {
        return NULL;
    }
    const char *recv_text = cbm_node_text(ctx->arena, recv_fn, ctx->source);
    if (!recv_text || strcmp(recv_text, "iris.cls") != 0) {
        return NULL;
    }
    TSNode cls_arg = ts_node_named_child(recv_args, 0);
    if (!is_string_like(ts_node_type(cls_arg))) {
        return NULL;
    }
    // Plain quoted literals only: an f-string or other prefixed string is a
    // "string" node too, but its text is not a class name.
    char *cls_text = cbm_node_text(ctx->arena, cls_arg, ctx->source);
    if (!cls_text || (cls_text[0] != '"' && cls_text[0] != '\'')) {
        return NULL;
    }
    const char *cls = strip_and_validate_string_arg(ctx->arena, cls_text);
    const char *mth = cbm_node_text(ctx->arena, meth, ctx->source);
    if (!cls || !cls[0] || !mth || !mth[0]) {
        return NULL;
    }
    return cbm_arena_sprintf(ctx->arena, "%s.%s", cls, mth);
}

// --- Unified handler: called once per node by the cursor walk ---

/* Topic slots carry their literal identity even when a URL projection exists. */
static bool is_topic_keyword(const char *key) {
    static const char *keywords[] = {"topic",    "topic_id", "topic_name", "queue", "queue_name",
                                     "queue_id", "subject",  "channel",    NULL};
    for (int i = 0; key && keywords[i]; i++) {
        if (strcmp(key, keywords[i]) == 0) {
            return true;
        }
    }
    return false;
}

/* Generic argument values stay raw. Only URL consumers may select the separate
 * projection, and explicit topic slots never carry one. */
static void fold_call_arg(CBMExtractCtx *ctx, TSNode node, CBMCallArg *ca) {
    ca->value = cbm_url_fold_exact(ctx, node);
    if (!is_topic_keyword(ca->keyword)) {
        const char *url = cbm_url_fold_call_url(ctx, node);
        if (url && (!ca->value || strcmp(url, ca->value) != 0)) {
            ca->url_value = url;
        }
    }
}

// Process a keyword argument (keyword_argument or pair node).
static void process_keyword_arg(CBMExtractCtx *ctx, TSNode arg_node, CBMCallArg *ca) {
    TSNode key_n = ts_node_child_by_field_name(arg_node, TS_FIELD("name"));
    TSNode val_n = ts_node_child_by_field_name(arg_node, TS_FIELD("value"));
    if (ts_node_is_null(key_n)) {
        key_n = ts_node_child_by_field_name(arg_node, TS_FIELD("key"));
    }
    if (!ts_node_is_null(key_n)) {
        ca->keyword = cbm_node_text(ctx->arena, key_n, ctx->source);
    }
    if (!ts_node_is_null(val_n)) {
        ca->expr = cbm_node_text(ctx->arena, val_n, ctx->source);
        /* Only a fully resolved fold is an exact value (#706, #1147). */
        fold_call_arg(ctx, val_n, ca);
        if (ca->value || is_folded_reference(ctx, ts_node_type(val_n))) {
            return;
        }
        if (strcmp(ts_node_type(val_n), "identifier") == 0 && ca->expr) {
            ca->value = lookup_string_constant(ctx, ca->expr);
        } else if (is_string_like(ts_node_type(val_n)) && ca->expr) {
            ca->value = strip_quotes(ctx->arena, ca->expr);
        }
    }
}

static TSNode swift_argument_value(TSNode arg);
static const char *extract_string_value(CBMExtractCtx *ctx, TSNode val_node, bool url_context);

/* Whether a call's callee is an HTTP client or a global fetch, which selects
 * the URL projection of a folded argument (#706, #1147). The service-pattern
 * scan is a linear strstr over every pattern, so it runs at most once per call
 * and only when an argument reads the answer; computing it for every positional
 * argument of every call made C# extraction 57 % slower. */
typedef struct {
    const char *callee_name;
    int state; /* -1 not computed, 0 no, 1 yes */
} url_context_t;

static bool url_context_get(url_context_t *uc) {
    if (uc->state < 0) {
        uc->state = cbm_service_pattern_match(uc->callee_name) == CBM_SVC_HTTP ||
                    cbm_service_pattern_is_global_fetch(uc->callee_name);
    }
    return uc->state == 1;
}

/* The URL context as the folding functions read it: outside the folding
 * languages they return NULL whatever it is, so it is never computed there. */
static bool url_context_for_fold(const CBMExtractCtx *ctx, url_context_t *uc) {
    return cbm_url_fold_lang(ctx->language) && url_context_get(uc);
}

/* A JS/TS request-config object -- `http({url: `/users/${id}`, method: 'GET'})`,
 * `axios({url: '/orders'})`, the shape Orval and similar generators emit -- names
 * its request URL in the `url` property. Return that URL (template literals
 * flattened to the canonical "{}" form, like a bare template argument), or NULL.
 * Only the `url` key counts: `path`/`endpoint` in an options object name other
 * things too often. Route registrations are excluded: an object there is the
 * route definition (Fastify `route({url, handler})`), not a client request, and
 * its handler lives inside the object where the route pass cannot read it. So is
 * axios `getUri(config)`: it takes the same config but only formats the URL and
 * sends nothing (Orval's `get<Op>Url` helpers). (#2235) */
static bool config_object_callee_eligible(const CBMExtractCtx *ctx, const char *callee_name) {
    if (ctx->language != CBM_LANG_JAVASCRIPT && ctx->language != CBM_LANG_TYPESCRIPT &&
        ctx->language != CBM_LANG_TSX && ctx->language != CBM_LANG_ARKTS) {
        return false;
    }
    if (!callee_name || cbm_service_pattern_route_method(callee_name) != NULL) {
        return false;
    }
    static const char get_uri[] = "getUri";
    size_t clen = strlen(callee_name);
    size_t glen = sizeof(get_uri) - 1;
    return !(clen >= glen && strcmp(callee_name + clen - glen, get_uri) == 0);
}

static TSNode js_config_object_url_node(CBMExtractCtx *ctx, TSNode obj, const char *callee_name) {
    if (strcmp(ts_node_type(obj), "object") != 0 ||
        !config_object_callee_eligible(ctx, callee_name)) {
        return (TSNode){0};
    }
    uint32_t n = ts_node_named_child_count(obj);
    for (uint32_t i = 0; i < n; i++) {
        TSNode pair = ts_node_named_child(obj, i);
        if (strcmp(ts_node_type(pair), "pair") != 0) {
            continue;
        }
        TSNode key_n = ts_node_child_by_field_name(pair, TS_FIELD("key"));
        TSNode val_n = ts_node_child_by_field_name(pair, TS_FIELD("value"));
        if (ts_node_is_null(key_n) || ts_node_is_null(val_n)) {
            continue;
        }
        const char *key = strip_quotes(ctx->arena, cbm_node_text(ctx->arena, key_n, ctx->source));
        if (key && strcmp(key, "url") == 0) {
            return val_n;
        }
    }
    return (TSNode){0};
}

static const char *js_config_object_url(CBMExtractCtx *ctx, TSNode obj, const char *callee_name,
                                        bool url_context) {
    TSNode url = js_config_object_url_node(ctx, obj, callee_name);
    return ts_node_is_null(url) ? NULL : extract_string_value(ctx, url, url_context);
}

/* The URL of a JS/TS client call when it names imported constants, whose
 * values only the resolve passes know (#1147): of an HTTP client, or of
 * `x.get(..)`, where x may be an axios instance. The callee is asked last: that
 * goes through all library patterns, and few calls name an import there. */
static const char *js_imported_url(CBMExtractCtx *ctx, TSNode args, const char *callee_name) {
    if (!callee_name || !cbm_url_fold_lang(ctx->language) || ts_node_is_null(args) ||
        ctx->result->imports.count == 0) {
        return NULL;
    }
    TSNode arg = ts_node_named_child(args, 0);
    if (!ts_node_is_null(arg) && strcmp(ts_node_type(arg), "object") == 0) {
        arg = js_config_object_url_node(ctx, arg, callee_name);
    }
    const char *url = cbm_url_fold_import_ref(ctx, arg);
    url_context_t uc = {callee_name, -1};
    return url && (cbm_service_pattern_route_method(callee_name) || url_context_get(&uc)) ? url
                                                                                          : NULL;
}

/* Match a literal string slice case-insensitively against the 7 standard HTTP
 * verbs and return the canonical uppercase static literal, or NULL. */
static const char *canonical_http_method(const char *s, size_t len) {
    static const char *const methods[] = {"GET",   "POST", "PUT",    "DELETE",
                                          "PATCH", "HEAD", "OPTIONS"};
    for (size_t i = 0; i < sizeof(methods) / sizeof(methods[0]); i++) {
        const char *m = methods[i];
        size_t mlen = strlen(m);
        if (mlen != len) {
            continue;
        }
        bool match = true;
        for (size_t j = 0; j < mlen; j++) {
            if (toupper((unsigned char)s[j]) != (unsigned char)m[j]) {
                match = false;
                break;
            }
        }
        if (match) {
            return m;
        }
    }
    return NULL;
}

/* Extract a literal HTTP verb from a JS/TS string or interpolation-free
 * template literal (unwrapping type-only TS wrappers like `'POST' as const`).
 * Dynamic expressions and unknown verbs return NULL. */
static const char *js_literal_http_method(const CBMExtractCtx *ctx, TSNode val_n) {
    enum { WRAPPER_DEPTH_MAX = 4 };
    for (int depth = 0; depth < WRAPPER_DEPTH_MAX && !ts_node_is_null(val_n); depth++) {
        const char *vk = ts_node_type(val_n);
        if (strcmp(vk, "parenthesized_expression") == 0 || strcmp(vk, "as_expression") == 0 ||
            strcmp(vk, "satisfies_expression") == 0 || strcmp(vk, "non_null_expression") == 0) {
            if (ts_node_named_child_count(val_n) == 0) {
                return NULL;
            }
            val_n = ts_node_named_child(val_n, 0);
            continue;
        }
        break;
    }
    if (ts_node_is_null(val_n)) {
        return NULL;
    }
    const char *vk = ts_node_type(val_n);
    if (strcmp(vk, "string") == 0) {
        uint32_t start = ts_node_start_byte(val_n);
        uint32_t end = ts_node_end_byte(val_n);
        if (end <= start + CBM_QUOTE_PAIR || end > (uint32_t)ctx->source_len) {
            return NULL;
        }
        char q = ctx->source[start];
        if ((q != '\'' && q != '"') || ctx->source[end - SKIP_ONE] != q) {
            return NULL;
        }
        return canonical_http_method(ctx->source + start + CBM_QUOTE_OFFSET,
                                     (size_t)(end - start - CBM_QUOTE_PAIR));
    }
    if (strcmp(vk, "template_string") == 0) {
        if (ts_node_named_child_count(val_n) != SKIP_ONE) {
            return NULL;
        }
        TSNode frag = ts_node_named_child(val_n, 0);
        if (strcmp(ts_node_type(frag), "string_fragment") != 0) {
            return NULL;
        }
        uint32_t start = ts_node_start_byte(frag);
        uint32_t end = ts_node_end_byte(frag);
        if (end <= start || end > (uint32_t)ctx->source_len) {
            return NULL;
        }
        return canonical_http_method(ctx->source + start, (size_t)(end - start));
    }
    return NULL;
}

/* Extract a literal HTTP verb from a JS/TS options/config object argument
 * (`fetch(url, { method: 'POST' })`, `axios({ url: '/x', method: 'PUT' })`).
 * Gated identically to `js_config_object_url`. Returns a static uppercase verb
 * or NULL when absent, dynamic, or not one of the 7 standard HTTP methods. */
static const char *js_config_object_method(const CBMExtractCtx *ctx, TSNode args,
                                           const char *callee_name) {
    if (!ctx->source || ctx->source_len <= 0 || !config_object_callee_eligible(ctx, callee_name)) {
        return NULL;
    }
    uint32_t argc = ts_node_named_child_count(args);
    for (uint32_t ai = 0; ai < argc; ai++) {
        TSNode arg = ts_node_named_child(args, ai);
        enum { OBJ_WRAPPER_MAX = 4 };
        for (int depth = 0; depth < OBJ_WRAPPER_MAX && !ts_node_is_null(arg); depth++) {
            const char *ak = ts_node_type(arg);
            if (strcmp(ak, "parenthesized_expression") == 0 || strcmp(ak, "as_expression") == 0 ||
                strcmp(ak, "satisfies_expression") == 0) {
                if (ts_node_named_child_count(arg) == 0) {
                    break;
                }
                arg = ts_node_named_child(arg, 0);
                continue;
            }
            break;
        }
        if (ts_node_is_null(arg) || strcmp(ts_node_type(arg), "object") != 0) {
            continue;
        }
        uint32_t n = ts_node_named_child_count(arg);
        for (uint32_t i = 0; i < n; i++) {
            TSNode pair = ts_node_named_child(arg, i);
            if (strcmp(ts_node_type(pair), "pair") != 0) {
                continue;
            }
            TSNode key_n = ts_node_child_by_field_name(pair, TS_FIELD("key"));
            TSNode val_n = ts_node_child_by_field_name(pair, TS_FIELD("value"));
            if (ts_node_is_null(key_n) || ts_node_is_null(val_n)) {
                continue;
            }
            uint32_t ks = ts_node_start_byte(key_n);
            uint32_t ke = ts_node_end_byte(key_n);
            if (ke <= ks || ke > (uint32_t)ctx->source_len) {
                continue;
            }
            const char *kp = ctx->source + ks;
            size_t klen = (size_t)(ke - ks);
            if (klen >= CBM_QUOTE_PAIR && (kp[0] == '\'' || kp[0] == '"') &&
                kp[klen - SKIP_ONE] == kp[0]) {
                kp += CBM_QUOTE_OFFSET;
                klen -= CBM_QUOTE_PAIR;
            }
            static const char method_key[] = "method";
            if (klen == sizeof(method_key) - SKIP_ONE && memcmp(kp, method_key, klen) == 0) {
                return js_literal_http_method(ctx, val_n);
            }
        }
    }
    return NULL;
}

/* Extract all arguments from a call expression into call->args[]. */
static void extract_call_args(CBMExtractCtx *ctx, TSNode args, CBMCall *call) {
    uint32_t argc = ts_node_named_child_count(args);
    int positional_idx = 0;
    for (uint32_t ai = 0; ai < argc && call->arg_count < CBM_MAX_CALL_ARGS; ai++) {
        TSNode arg_node = ts_node_named_child(args, ai);
        const char *ak = ts_node_type(arg_node);
        /* tree-sitter lists a comment inside the argument list as a named
         * child (Java block_comment/line_comment, C-family comment). It is
         * not an argument: taken as one, a leading block comment became
         * args[0] and the Route pass read its text as a URL. */
        if (strcmp(ak, "comment") == 0 || strcmp(ak, "line_comment") == 0 ||
            strcmp(ak, "block_comment") == 0) {
            continue;
        }
        if (!call->args) {
            call->args = cbm_arena_calloc(ctx->arena, CBM_MAX_CALL_ARGS * sizeof(CBMCallArg));
            if (!call->args) {
                return;
            }
        }
        CBMCallArg *ca = &call->args[call->arg_count];
        memset(ca, 0, sizeof(*ca));

        if (ctx->language == CBM_LANG_SWIFT && strcmp(ak, "value_argument") == 0) {
            TSNode first = ts_node_named_child(arg_node, 0);
            if (!ts_node_is_null(first) &&
                strcmp(ts_node_type(first), "value_argument_label") == 0) {
                TSNode label = ts_node_named_child(first, 0);
                if (ts_node_is_null(label)) {
                    label = first;
                }
                ca->keyword = cbm_node_text(ctx->arena, label, ctx->source);
                if (ca->keyword) {
                    size_t n = strlen(ca->keyword);
                    if (n > 0 && ca->keyword[n - SKIP_ONE] == ':') {
                        ca->keyword = cbm_arena_strndup(ctx->arena, ca->keyword, n - SKIP_ONE);
                    }
                }
            }
            arg_node = swift_argument_value(arg_node);
            ak = ts_node_type(arg_node);
        }

        if (strcmp(ak, "keyword_argument") == 0 || strcmp(ak, "pair") == 0) {
            process_keyword_arg(ctx, arg_node, ca);
            ca->index = positional_idx++;
            call->arg_count++;
        } else if (strcmp(ak, "list_splat") == 0 || strcmp(ak, "dictionary_splat") == 0 ||
                   strcmp(ak, "spread_element") == 0) {
            positional_idx++;
        } else {
            ca->expr = cbm_node_text(ctx->arena, arg_node, ctx->source);
            ca->index = positional_idx++;
            /* Python / JS / TS: a URL composed from module constants carries its
             * folded value, but only when nothing leading stayed unresolved
             * (#706, #1147); otherwise the long-standing handling below. */
            fold_call_arg(ctx, arg_node, ca);
            if (ca->value || is_folded_reference(ctx, ak)) {
                call->arg_count++;
                continue;
            }
            if (is_string_like(ak) && ca->expr) {
                ca->value = strip_quotes(ctx->arena, ca->expr);
            } else if (strcmp(ak, "template_string") == 0) {
                /* Flattened {} form so downstream url-arg detection joins the
                 * canonical server route shape (issue #1006/#1009). */
                ca->value = cbm_template_string_text(ctx->arena, arg_node, ctx->source);
            } else if (strcmp(ak, "identifier") == 0 && ca->expr) {
                ca->value = lookup_string_constant(ctx, ca->expr);
            } else if (strcmp(ak, "object") == 0) {
                /* Request-config object: its `url` is what the arg-url
                 * heuristic reads for a local fetch wrapper (#2235). */
                ca->value = js_config_object_url(ctx, arg_node, call->callee_name, false);
                const char *url = js_config_object_url(ctx, arg_node, call->callee_name, true);
                if (url && (!ca->value || strcmp(url, ca->value) != 0)) {
                    ca->url_value = url;
                }
            } else if (strcmp(ak, "call_expression") == 0) {
                /* URL-builder helper call (issue #1009): resolve
                 * client(buildPath(id)) through the per-file builder map. */
                TSNode fn = ts_node_child_by_field_name(arg_node, TS_FIELD("function"));
                if (!ts_node_is_null(fn) && strcmp(ts_node_type(fn), "identifier") == 0) {
                    char *fname = cbm_node_text(ctx->arena, fn, ctx->source);
                    if (fname) {
                        ca->value = lookup_url_builder(ctx, fname);
                    }
                }
            }
            call->arg_count++;
        }
    }
}

// Check if a keyword name matches URL or topic patterns.
static bool is_url_or_topic_keyword(const char *key) {
    static const char *url_keywords[] = {"url",        "endpoint", "path", "uri",
                                         "target_url", "base_url", NULL};
    for (int i = 0; url_keywords[i]; i++) {
        if (strcmp(key, url_keywords[i]) == 0) {
            return true;
        }
    }
    return is_topic_keyword(key);
}

// Check if a struct-field name identifies a queue/topic target.  Cloud SDKs pass
// the destination via a composite-literal input struct rather than a bare string
// arg (e.g. Go `SendMessageInput{QueueUrl: ...}`, `PublishInput{TopicArn: ...}`).
// Case-insensitive so QueueUrl/QueueURL/queue_url all match.
static bool is_queue_topic_field(const char *key) {
    static const char *fields[] = {"QueueUrl",  "QueueURL", "TopicArn", "TopicARN",    "QueueName",
                                   "TopicName", "QueueArn", "QueueARN", "Destination", NULL};
    if (!key || !key[0]) {
        return false;
    }
    for (int i = 0; fields[i]; i++) {
        if (strcasecmp(key, fields[i]) == 0) {
            return true;
        }
    }
    return false;
}

// Extract string value from a node (literal or constant reference).
static const char *extract_string_value(CBMExtractCtx *ctx, TSNode val_node, bool url_context) {
    const char *vk = ts_node_type(val_node);
    const char *folded =
        url_context ? cbm_url_fold_call_url(ctx, val_node) : cbm_url_fold_call_raw(ctx, val_node);
    if (folded || is_folded_reference(ctx, vk)) {
        return folded;
    }
    if (strcmp(vk, "template_string") == 0) {
        return cbm_template_string_text(ctx->arena, val_node, ctx->source);
    }
    if (is_string_like(vk)) {
        char *text = cbm_node_text(ctx->arena, val_node, ctx->source);
        if (text && text[0]) {
            return strip_quotes(ctx->arena, text);
        }
    } else if (strcmp(vk, "identifier") == 0) {
        char *const_name = cbm_node_text(ctx->arena, val_node, ctx->source);
        if (const_name) {
            return lookup_string_constant(ctx, const_name);
        }
    }
    return NULL;
}

// Recover a queue/topic identity from a Go composite-literal input struct, e.g.
//   &sqs.SendMessageInput{QueueUrl: queueUrl, MessageBody: body}
//   sns.PublishInput{TopicArn: "arn:aws:sns:..."}
// The dispatch target is carried by a struct field (QueueUrl/TopicArn/...), not a
// bare string arg, so the async edge would otherwise degrade to a plain CALLS.
// Returns the field's value: the string-literal content when present, else the
// referenced identifier text (which still names the queue/topic for edge formation).
static const char *extract_composite_queue_field(CBMExtractCtx *ctx, TSNode node) {
    // Unwrap a pointer-of-composite: `&Type{...}` is a unary_expression whose
    // operand is the composite_literal.
    if (strcmp(ts_node_type(node), "unary_expression") == 0) {
        TSNode operand = ts_node_child_by_field_name(node, TS_FIELD("operand"));
        if (ts_node_is_null(operand)) {
            return NULL;
        }
        node = operand;
    }
    if (strcmp(ts_node_type(node), "composite_literal") != 0) {
        return NULL;
    }
    TSNode body = ts_node_child_by_field_name(node, TS_FIELD("body"));
    if (ts_node_is_null(body)) {
        body = cbm_find_child_by_kind(node, "literal_value");
    }
    if (ts_node_is_null(body)) {
        return NULL;
    }
    uint32_t nc = ts_node_named_child_count(body);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode el = ts_node_named_child(body, i);
        if (strcmp(ts_node_type(el), "keyed_element") != 0) {
            continue;
        }
        // keyed_element children: key then value. Each side may be wrapped in a
        // literal_element; unwrap to the underlying identifier/literal.
        uint32_t ec = ts_node_named_child_count(el);
        if (ec < PAIR_LEN) {
            continue;
        }
        TSNode key_n = ts_node_named_child(el, 0);
        TSNode val_n = ts_node_named_child(el, 1);
        if (strcmp(ts_node_type(key_n), "literal_element") == 0 &&
            ts_node_named_child_count(key_n) > 0) {
            key_n = ts_node_named_child(key_n, 0);
        }
        if (strcmp(ts_node_type(val_n), "literal_element") == 0 &&
            ts_node_named_child_count(val_n) > 0) {
            val_n = ts_node_named_child(val_n, 0);
        }
        char *key = cbm_node_text(ctx->arena, key_n, ctx->source);
        if (!is_queue_topic_field(key)) {
            continue;
        }
        const char *resolved = extract_string_value(ctx, val_n, false);
        if (resolved && resolved[0]) {
            return resolved;
        }
        // Value is a variable/expression (no constant value); use its source text
        // as the queue/topic identity so the async edge still forms.
        char *raw = cbm_node_text(ctx->arena, val_n, ctx->source);
        if (raw && raw[0]) {
            return raw;
        }
    }
    return NULL;
}

// Try to extract URL/topic from a keyword_argument or pair node.
static const char *extract_keyword_url(CBMExtractCtx *ctx, TSNode arg, url_context_t *uc) {
    TSNode key_node = ts_node_child_by_field_name(arg, TS_FIELD("name"));
    TSNode val_node = ts_node_child_by_field_name(arg, TS_FIELD("value"));
    if (ts_node_is_null(key_node)) {
        key_node = ts_node_child_by_field_name(arg, TS_FIELD("key"));
    }
    if (ts_node_is_null(key_node) || ts_node_is_null(val_node)) {
        return NULL;
    }
    char *key = cbm_node_text(ctx->arena, key_node, ctx->source);
    if (!key || !is_url_or_topic_keyword(key)) {
        return NULL;
    }
    bool url_context = !is_topic_keyword(key) && url_context_for_fold(ctx, uc);
    return extract_string_value(ctx, val_node, url_context);
}

// `prefixVar + "/route"` (Go's idiomatic configurable-base-path pattern):
// recover the literal suffix. A right side that is not itself a literal is
// left unresolved rather than guessed (issue #1249).
static const char *extract_binary_concat_suffix(CBMExtractCtx *ctx, TSNode node) {
    TSNode op_node = ts_node_child_by_field_name(node, TS_FIELD("operator"));
    if (!ts_node_is_null(op_node)) {
        char *op = cbm_node_text(ctx->arena, op_node, ctx->source);
        if (!op || strcmp(op, "+") != 0) {
            return NULL;
        }
    }
    TSNode rhs = ts_node_child_by_field_name(node, TS_FIELD("right"));
    if (ts_node_is_null(rhs) || !is_string_like(ts_node_type(rhs))) {
        return NULL;
    }
    return strip_and_validate_string_arg(ctx->arena, cbm_node_text(ctx->arena, rhs, ctx->source));
}

// Try to extract URL/topic from a positional argument (string or constant).
/* Swift names its call arguments, so each one is a value_argument that may lead
 * with a value_argument_label — the `from:` in `data(from: url)`. Return the
 * value itself, and leave any other node exactly as it came in. */
static TSNode swift_argument_value(TSNode arg) {
    if (strcmp(ts_node_type(arg), "value_argument") != 0 || ts_node_named_child_count(arg) == 0) {
        return arg;
    }
    TSNode val = ts_node_named_child(arg, 0);
    if (strcmp(ts_node_type(val), "value_argument_label") == 0 &&
        ts_node_named_child_count(arg) > 1) {
        val = ts_node_named_child(arg, 1);
    }
    return val;
}

/* Swift has no URL literal, so almost no real code passes a bare string to a
 * request. It writes `URL(string: "https://…")!` instead, and the literal then
 * sits two levels down: past the trailing `!`, which the grammar models as a
 * postfix_expression, and inside the constructor's own argument list.
 *
 * Unwrap both so that literal is as reachable as a bare one. Only the three
 * Foundation types that take a URL string are unwrapped — any other call keeps
 * its own meaning, and a non-literal argument such as `URL(string: base + path)`
 * falls through to the ordinary handling unchanged. */
static TSNode swift_unwrap_url_constructor(CBMExtractCtx *ctx, TSNode arg) {
    /* Step past a trailing "!" or "?". */
    if (strcmp(ts_node_type(arg), "postfix_expression") == 0) {
        TSNode target = ts_node_child_by_field_name(arg, TS_FIELD("target"));
        if (!ts_node_is_null(target)) {
            arg = target;
        }
    }
    if (strcmp(ts_node_type(arg), "call_expression") != 0) {
        return arg;
    }
    TSNode callee = ts_node_named_child(arg, 0);
    if (ts_node_is_null(callee) || strcmp(ts_node_type(callee), "simple_identifier") != 0) {
        return arg;
    }
    const char *name = cbm_node_text(ctx->arena, callee, ctx->source);
    if (!name || (strcmp(name, "URL") != 0 && strcmp(name, "URLComponents") != 0 &&
                  strcmp(name, "URLRequest") != 0)) {
        return arg;
    }
    TSNode suffix = cbm_find_child_by_kind(arg, "call_suffix");
    if (ts_node_is_null(suffix)) {
        return arg;
    }
    TSNode inner = cbm_find_child_by_kind(suffix, "value_arguments");
    if (ts_node_is_null(inner) || ts_node_named_child_count(inner) == 0) {
        return arg;
    }
    return swift_argument_value(ts_node_named_child(inner, 0));
}

/* `${BASE}/route` -- the JS/TS twin of #1249's `base + "/route"`. A template
 * that opens with one substitution and continues with a literal path is a
 * configurable base URL (`${process.env.BACKEND_URL}/wallet`), so the route is
 * the literal path after it. Anything else (`${a}${b}`, `${BASE}/`, a template
 * that opens with text) comes back unchanged: no path is fabricated (#2291). */
static const char *template_path_after_base(TSNode tpl, const char *flat) {
    if (ts_node_named_child_count(tpl) < PAIR_LEN ||
        strcmp(ts_node_type(ts_node_named_child(tpl, 0)), "template_substitution") != 0) {
        return flat;
    }
    const char *path = flat + PAIR_LEN; /* past the base's "{}" placeholder */
    /* `${base}/${tail}` has no literal path to recover: "/{}" is not a route. */
    return (path[0] == '/' && cbm_url_has_literal_path(path)) ? path : flat;
}

static const char *extract_positional_url(CBMExtractCtx *ctx, TSNode arg, const char *ak,
                                          url_context_t *uc) {
    /* Python / JS / TS: fold a URL composed from module constants (#706,
     * #1147). A reference that folds to nothing usable stays unresolved; a
     * template or concatenation falls back to the #1006 / #1249 / #2291
     * handling below. */
    const char *folded = url_context_for_fold(ctx, uc) ? cbm_url_fold_call_url(ctx, arg)
                                                       : cbm_url_fold_call_raw(ctx, arg);
    if (folded) {
        return strip_and_validate_string_arg(ctx->arena, (char *)folded);
    }
    if (is_folded_reference(ctx, ak)) {
        return NULL;
    }
    /* JS/TS template literals: `/things/${id}` normalizes to "/things/{}" so the
     * client URL joins the server route's canonical placeholder (issue #1006). */
    if (strcmp(ak, "template_string") == 0) {
        const char *flat = cbm_template_string_text(ctx->arena, arg, ctx->source);
        if (flat) {
            if (url_context_get(uc)) {
                flat = template_path_after_base(arg, flat);
            }
            return strip_and_validate_string_arg(ctx->arena, (char *)flat);
        }
    }
    if (strcmp(ak, "binary_expression") == 0) {
        const char *suffix = extract_binary_concat_suffix(ctx, arg);
        if (suffix) {
            return suffix;
        }
    }
    if (is_string_like(ak)) {
        char *text = cbm_node_text(ctx->arena, arg, ctx->source);
        const char *validated = strip_and_validate_string_arg(ctx->arena, text);
        if (validated) {
            return validated;
        }
    }
    if (strcmp(ak, "identifier") == 0) {
        char *const_name = cbm_node_text(ctx->arena, arg, ctx->source);
        if (const_name) {
            return lookup_string_constant(ctx, const_name);
        }
    }
    return NULL;
}

/* Java requests (#2668). Keep this projection local to URL positions. A
 * formatted string elsewhere may be a topic, a body or a configuration key.
 * Leave the original expressions in CBMCallArg untouched. */
static TSNode java_skip_comments(TSNode arg) {
    while (!ts_node_is_null(arg) && ts_node_is_extra(arg)) {
        arg = ts_node_next_named_sibling(arg);
    }
    return arg;
}

static TSNode java_first_arg(TSNode args) {
    return ts_node_is_null(args) ? (TSNode){0} : java_skip_comments(ts_node_named_child(args, 0));
}

/* A literal format only. Preserve %% and replace the supported conversions
 * with the same holes used by route canonicalization. Never turn a wholly
 * dynamic "%s/%s" or an incomplete format into a Route. */
static const char *java_formatted_url(CBMExtractCtx *ctx, TSNode expr) {
    TSNode name = ts_node_child_by_field_name(expr, TS_FIELD("name"));
    TSNode obj = ts_node_child_by_field_name(expr, TS_FIELD("object"));
    TSNode args = ts_node_child_by_field_name(expr, TS_FIELD("arguments"));
    if (ts_node_is_null(args) || ts_node_is_null(obj)) {
        return NULL;
    }
    TSNode lit = obj;
    TSNode value = java_first_arg(args);
    if (call_node_text_equals(ctx->source, name, "format") &&
        (call_node_text_equals(ctx->source, obj, "String") ||
         call_node_text_equals(ctx->source, obj, "java.lang.String"))) {
        lit = value;
        if (!ts_node_is_null(value)) {
            value = ts_node_next_named_sibling(value);
        }
    } else if (!call_node_text_equals(ctx->source, name, "formatted")) {
        return NULL;
    }
    if (ts_node_is_null(lit) || strcmp(ts_node_type(lit), "string_literal") != 0 ||
        ts_node_end_byte(lit) - ts_node_start_byte(lit) >= MAX_STRING_ARG_LEN + CBM_QUOTE_PAIR) {
        return NULL;
    }
    /* Reuse the arena copy of the quoted literal for the result. Each
     * conversion consumes at least as many bytes as it writes. */
    char *path = cbm_node_text(ctx->arena, lit, ctx->source);
    const char *fmt = strip_and_validate_string_arg(ctx->arena, path);
    if (!fmt) {
        return NULL;
    }
    size_t n = 0;
    for (const char *p = fmt; *p; ++p) {
        if (*p != '%') {
            path[n++] = *p;
        } else if (p[SKIP_ONE] == '%') {
            path[n++] = '%';
            ++p;
        } else {
            ++p;
            value = java_skip_comments(value);
            if ((*p != 's' && *p != 'd') || ts_node_is_null(value)) {
                return NULL;
            }
            path[n++] = '{';
            path[n++] = '}';
            value = ts_node_next_named_sibling(value);
        }
    }
    path[n] = '\0';
    path[strcspn(path, "?#")] = '\0'; /* a literal query is not a literal path */
    const char *url = strncmp(path, "{}/", sizeof("{}/") - SKIP_ONE) == 0 ? path + PAIR_LEN : path;
    return cbm_url_has_literal_path(url) ? url : NULL;
}

/* RestTemplate accepts the URL first. A later string may be the POST body
 * or a URI variable, even if it looks exactly like a path. */
static const char *java_request_url(CBMExtractCtx *ctx, TSNode args) {
    TSNode arg = java_first_arg(args);
    if (ts_node_is_null(arg)) {
        return NULL;
    }
    const char *kind = ts_node_type(arg);
    if (strcmp(kind, "method_invocation") == 0) {
        return java_formatted_url(ctx, arg);
    }
    url_context_t url = {.state = true};
    return extract_positional_url(ctx, arg, kind, &url);
}

static bool java_invokes(CBMExtractCtx *ctx, TSNode node, const char *method) {
    return !ts_node_is_null(node) && strcmp(ts_node_type(node), "method_invocation") == 0 &&
           call_node_text_equals(ctx->source, ts_node_child_by_field_name(node, TS_FIELD("name")),
                                 method);
}

enum { JAVA_REQUEST_LIMIT = 16 };

/* Find the dispatch statement without leaving its straight-line block. */
static TSNode java_request_statement(TSNode stmt) {
    for (int depth = 0; depth < JAVA_REQUEST_LIMIT; depth++) {
        TSNode parent = ts_node_parent(stmt);
        if (ts_node_is_null(parent)) {
            return (TSNode){0};
        }
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "block") == 0) {
            return stmt;
        }
        if (strcmp(kind, "lambda_expression") == 0 || strcmp(kind, "if_statement") == 0 ||
            cbm_is_loop_node_type(kind)) {
            return (TSNode){0};
        }
        stmt = parent;
    }
    return (TSNode){0};
}

/* Stop at writes, branches and scope boundaries. An assignment may itself be
 * nested inside another declaration, e.g. Request copy = (r = other). */
static TSNode java_request_initializer(CBMExtractCtx *ctx, TSNode send, TSNode arg) {
    if (strcmp(ts_node_type(arg), "identifier") != 0) {
        return arg;
    }
    TSNode stmt = java_request_statement(send);
    if (ts_node_is_null(stmt)) {
        return (TSNode){0};
    }
    const char *writes[] = {"assignment_expression", NULL};
    const char *id = cbm_node_text(ctx->arena, arg, ctx->source);
    for (int i = 0; i < JAVA_REQUEST_LIMIT; i++) {
        stmt = ts_node_prev_named_sibling(stmt);
        if (ts_node_is_null(stmt)) {
            break;
        }
        if (ts_node_is_extra(stmt)) {
            continue;
        }
        const char *kind = ts_node_type(stmt);
        if (strcmp(kind, "local_variable_declaration") != 0 &&
            strcmp(kind, "expression_statement") != 0) {
            break;
        }
        if (ts_node_descendant_count(stmt) > CBM_SZ_256 || cbm_count_branching(stmt, writes) != 0) {
            break;
        }
        if (strcmp(kind, "expression_statement") == 0) {
            continue;
        }
        TSNode decl = ts_node_child_by_field_name(stmt, TS_FIELD("declarator"));
        if (ts_node_is_null(decl) || !ts_node_is_null(ts_node_next_named_sibling(decl))) {
            break;
        }
        if (call_node_text_equals(ctx->source, ts_node_child_by_field_name(decl, TS_FIELD("name")),
                                  id)) {
            return ts_node_child_by_field_name(decl, TS_FIELD("value"));
        }
    }
    return (TSNode){0};
}

static bool java_okhttp_builder(CBMExtractCtx *ctx, TSNode node) {
    if (ts_node_is_null(node) || strcmp(ts_node_type(node), "object_creation_expression") != 0) {
        return false;
    }
    TSNode type = ts_node_child_by_field_name(node, TS_FIELD("type"));
    if (call_node_text_equals(ctx->source, type, "okhttp3.Request.Builder")) {
        return true;
    }
    if (!call_node_text_equals(ctx->source, type, "Request.Builder")) {
        return false;
    }
    const CBMImportArray *imports = &ctx->result->imports;
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (imp->module_path && (strcmp(imp->module_path, "okhttp3.Request") == 0 ||
                                 (strcmp(imp->module_path, "okhttp3") == 0 && imp->local_name &&
                                  strcmp(imp->local_name, "*") == 0))) {
            return true;
        }
    }
    return false;
}

static const char *java_okhttp_verb(CBMExtractCtx *ctx, TSNode name, TSNode args) {
    if (ts_node_is_null(name)) {
        return NULL;
    }
    if (call_node_text_equals(ctx->source, name, "method")) {
        TSNode arg = java_first_arg(args);
        if (ts_node_is_null(arg) || strcmp(ts_node_type(arg), "string_literal") != 0) {
            return NULL;
        }
        uint32_t start = ts_node_start_byte(arg);
        uint32_t len = ts_node_end_byte(arg) - start;
        return len > CBM_QUOTE_PAIR ? canonical_http_method(ctx->source + start + CBM_QUOTE_OFFSET,
                                                            len - CBM_QUOTE_PAIR)
                                    : NULL;
    }
    return canonical_http_method(ctx->source + ts_node_start_byte(name),
                                 ts_node_end_byte(name) - ts_node_start_byte(name));
}

/* Walk the fluent chain backwards from build(). Only the last URL and verb
 * setters count. OkHttp defaults a request with no method setter to GET. */
static void java_okhttp_chain(CBMExtractCtx *ctx, TSNode build, CBMCall *call) {
    static const char *const options[] = {
        "header", "addHeader", "removeHeader", "headers", "cacheControl", "tag", NULL,
    };
    const char *url = NULL;
    const char *method = NULL;
    TSNode part = ts_node_child_by_field_name(build, TS_FIELD("object"));
    for (int i = 0; i < JAVA_REQUEST_LIMIT && !ts_node_is_null(part) &&
                    strcmp(ts_node_type(part), "method_invocation") == 0;
         i++) {
        TSNode name = ts_node_child_by_field_name(part, TS_FIELD("name"));
        TSNode params = ts_node_child_by_field_name(part, TS_FIELD("arguments"));
        if (ts_node_is_null(params)) {
            return;
        }
        bool sets_url = call_node_text_equals(ctx->source, name, "url");
        if (sets_url && !url) {
            url = java_request_url(ctx, params);
            if (!url) {
                return;
            }
        } else if (!sets_url && !method && !call_node_text_in(name, ctx->source, options)) {
            method = java_okhttp_verb(ctx, name, params);
            if (!method) {
                return;
            }
        }
        part = ts_node_child_by_field_name(part, TS_FIELD("object"));
    }
    if (url && java_okhttp_builder(ctx, part)) {
        call->first_string_arg = url;
        call->http_method = method ? method : "GET";
    }
}

static void java_okhttp_request(CBMExtractCtx *ctx, TSNode node, TSNode args, CBMCall *call) {
    TSNode send = ts_node_parent(node);
    if ((!java_invokes(ctx, send, "execute") && !java_invokes(ctx, send, "enqueue")) ||
        !ts_node_eq(ts_node_child_by_field_name(send, TS_FIELD("object")), node)) {
        return;
    }
    TSNode arg = java_first_arg(args);
    if (ts_node_is_null(arg)) {
        return;
    }
    TSNode build = java_request_initializer(ctx, send, arg);
    if (java_invokes(ctx, build, "build")) {
        java_okhttp_chain(ctx, build, call);
    }
}

/* True if Java has determined the URL slot (including a dynamic URL).
 * Do not run the generic search for a later string in that case. */
static bool java_http_request(CBMExtractCtx *ctx, TSNode node, TSNode args, CBMCall *call) {
    const char *dot = call->callee_name ? strrchr(call->callee_name, '.') : NULL;
    if (!dot) {
        return false;
    }
    if (strcmp(dot, ".getForObject") == 0 || strcmp(dot, ".getForEntity") == 0 ||
        strcmp(dot, ".postForObject") == 0 || strcmp(dot, ".postForEntity") == 0) {
        call->first_string_arg = java_request_url(ctx, args);
        call->http_method = cbm_service_pattern_http_method(dot);
        return true;
    }
    if (strcmp(dot, ".newCall") == 0) {
        java_okhttp_request(ctx, node, args, call);
        return call->http_method != NULL;
    }
    if (strcmp(dot, ".url") == 0) {
        /* In a fully qualified new okhttp3.Request.Builder().url(...) the
         * package itself matches a service pattern. Even here it is the
         * dispatch, never the URL setter, that makes a request. */
        TSNode part = ts_node_child_by_field_name(node, TS_FIELD("object"));
        for (int i = 0; i < JAVA_REQUEST_LIMIT && !ts_node_is_null(part) &&
                        strcmp(ts_node_type(part), "method_invocation") == 0;
             i++) {
            part = ts_node_child_by_field_name(part, TS_FIELD("object"));
        }
        return java_okhttp_builder(ctx, part);
    }
    return false;
}

/* sarama's NewConsumerGroup / NewConsumerGroupFromClient take a consumer group
 * ID, never a topic (#2539). True for such a call on a package this file
 * imports from a sarama module, under whatever name. A project package's
 * function of the same name is another matter. */
static bool go_consumer_group_id_call(const CBMExtractCtx *ctx, const char *callee) {
    static const char *const names[] = {".NewConsumerGroup", ".NewConsumerGroupFromClient"};
    if (ctx->language != CBM_LANG_GO || !callee) {
        return false;
    }
    const char *dot = strchr(callee, '.');
    if (!dot || strchr(dot + 1, '.')) {
        return false;
    }
    bool named = false;
    for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); i++) {
        named = named || strcmp(dot, names[i]) == 0;
    }
    if (!named) {
        return false;
    }
    size_t root_len = (size_t)(dot - callee);
    const CBMImportArray *imports = &ctx->result->imports;
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (imp->local_name && imp->module_path && strlen(imp->local_name) == root_len &&
            strncmp(imp->local_name, callee, root_len) == 0 &&
            strstr(imp->module_path, "sarama") != NULL) {
            return true;
        }
    }
    return false;
}

// Extract URL/topic from keyword or positional args.
static const char *extract_url_or_topic_arg(CBMExtractCtx *ctx, TSNode args,
                                            const char *callee_name) {
    url_context_t uc = {callee_name, -1};
    uint32_t nc = ts_node_named_child_count(args);
    for (uint32_t ai = 0; ai < nc; ai++) {
        TSNode arg = ts_node_named_child(args, ai);
        /* PHP and C# wrap each positional argument in an `argument` node;
         * unwrap to the underlying value so the URL string is reachable. */
        if (strcmp(ts_node_type(arg), "argument") == 0 && ts_node_named_child_count(arg) > 0) {
            arg = ts_node_named_child(arg, 0);
        }
        /* Swift wraps each argument in a value_argument that may lead with its
         * label, so `data(from: url)` would otherwise yield the label `from`
         * rather than the value. */
        arg = swift_argument_value(arg);
        /* A Swift URL is usually built rather than written bare, and the
         * literal then sits inside that constructor. */
        if (ctx->language == CBM_LANG_SWIFT) {
            arg = swift_unwrap_url_constructor(ctx, arg);
        }
        const char *ak = ts_node_type(arg);

        if (strcmp(ak, "keyword_argument") == 0 || strcmp(ak, "pair") == 0) {
            const char *val = extract_keyword_url(ctx, arg, &uc);
            if (val) {
                return val;
            }
            continue;
        }

        /* JS/TS request-config object: `axios({url: '/orders'})` (#2235). */
        if (strcmp(ak, "object") == 0) {
            const char *val =
                js_config_object_url(ctx, arg, callee_name, url_context_for_fold(ctx, &uc));
            if (val) {
                return val;
            }
            continue;
        }

        /* Cloud SDK dispatch via input struct: the queue/topic target is a field
         * of a composite literal (Go `&sqs.SendMessageInput{QueueUrl: ...}`), not
         * a bare string arg. Recover it so the async edge forms. */
        if (strcmp(ak, "composite_literal") == 0 || strcmp(ak, "unary_expression") == 0) {
            const char *val = extract_composite_queue_field(ctx, arg);
            if (val) {
                return val;
            }
        }

        /* URL-builder helper call (issue #1009): `client(buildPath(id))` — the
         * builder's returned URL was recorded in the per-file constant map. */
        if (strcmp(ak, "call_expression") == 0) {
            TSNode fn = ts_node_child_by_field_name(arg, TS_FIELD("function"));
            if (!ts_node_is_null(fn) && strcmp(ts_node_type(fn), "identifier") == 0) {
                char *fname = cbm_node_text(ctx->arena, fn, ctx->source);
                const char *val = fname ? lookup_url_builder(ctx, fname) : NULL;
                if (val) {
                    return val;
                }
            }
        }

        if (ai < MAX_POSITIONAL_SCAN) {
            /* Unknown/aliased callees keep raw text until service resolution.
             * Relative HTTP candidates remain available in args[].url_value. */
            const char *val = extract_positional_url(ctx, arg, ak, &uc);
            if (val) {
                return val;
            }
        }
    }
    return NULL;
}

static void extract_call_url_or_topic(CBMExtractCtx *ctx, TSNode node, TSNode args, CBMCall *call) {
    if ((ctx->language == CBM_LANG_JAVA && java_http_request(ctx, node, args, call)) ||
        go_consumer_group_id_call(ctx, call->callee_name)) {
        return;
    }
    call->first_string_arg = extract_url_or_topic_arg(ctx, args, call->callee_name);
    if (call->first_string_arg) {
        call->http_method = js_config_object_method(ctx, args, call->callee_name);
    }
}

// Extract second argument name (handler ref for route registrations).
/* Normalize a string-form route handler to a resolvable handler name.
 *   'showUsers'              → showUsers
 *   'UserController@show'    → show   (Laravel "Controller@method")
 * The method segment after '@' is the resolvable function/method name. */
static const char *normalize_string_handler(CBMArena *a, const char *raw) {
    const char *unq = strip_quotes(a, raw);
    if (!unq || !unq[0]) {
        return NULL;
    }
    const char *at = strchr(unq, '@');
    if (at && at[1]) {
        return cbm_arena_strdup(a, at + 1);
    }
    return unq;
}

/* True for a PHP class/namespace name: identifier segments joined by '\'. */
static bool php_is_class_path(const char *s) {
    if (!s || !s[0]) {
        return false;
    }
    for (; *s; s++) {
        if (!((*s >= 'a' && *s <= 'z') || (*s >= 'A' && *s <= 'Z') || (*s >= '0' && *s <= '9') ||
              *s == '_' || *s == '\\')) {
            return false;
        }
    }
    return true;
}

/* Qualify a class name the way PHP resolves it: a leading '\' is already
 * absolute; a first segment that a `use` clause imports (by alias or by last
 * segment) is replaced by the imported name; anything else is relative to the
 * file's namespace. Imports and the namespace are extracted before the call
 * walk, so both are complete here. */
static const char *php_qualify_class(CBMExtractCtx *ctx, const char *written) {
    if (written[0] == '\\') {
        return written + SKIP_ONE;
    }
    const char *sep = strchr(written, '\\');
    size_t first_len = sep ? (size_t)(sep - written) : strlen(written);
    const CBMImportArray *imps = &ctx->result->imports;
    for (int i = 0; i < imps->count; i++) {
        const CBMImport *imp = &imps->items[i];
        const char *path = imp->module_path;
        if (!imp->local_name || !path || strlen(imp->local_name) != first_len ||
            strncmp(imp->local_name, written, first_len) != 0) {
            continue;
        }
        path += path[0] == '\\' ? SKIP_ONE : 0;
        if (php_is_class_path(path)) {
            return cbm_arena_sprintf(ctx->arena, "%s%s", path, sep ? sep : "");
        }
    }
    const char *ns = ctx->result->namespace_name;
    return ns && ns[0] ? cbm_arena_sprintf(ctx->arena, "%s\\%s", ns, written) : written;
}

/* The fully-qualified class a PHP `X::class` expression names (`use` imports
 * and the file namespace applied). NULL for any other expression, including
 * `static::class` and `self::class`. */
static const char *php_class_literal_fqn(CBMExtractCtx *ctx, TSNode node) {
    if (strcmp(ts_node_type(node), "class_constant_access_expression") != 0 ||
        ts_node_named_child_count(node) != PAIR_LEN) {
        return NULL;
    }
    TSNode cls = ts_node_named_child(node, 0);
    const char *ck = ts_node_type(cls);
    const char *member =
        cbm_node_text(ctx->arena, ts_node_named_child(node, SKIP_ONE), ctx->source);
    if ((strcmp(ck, "name") != 0 && strcmp(ck, "qualified_name") != 0) || !member ||
        strcmp(member, "class") != 0) {
        return NULL;
    }
    const char *text = cbm_node_text(ctx->arena, cls, ctx->source);
    return php_is_class_path(text) ? php_qualify_class(ctx, text) : NULL;
}

/* The value of a PHP array element written without a key; a null node for a
 * keyed element (`'uses' => ...`) or anything else. */
static TSNode php_unkeyed_element_value(TSNode elem) {
    TSNode none = {0};
    if (strcmp(ts_node_type(elem), "array_element_initializer") != 0 ||
        ts_node_named_child_count(elem) != SKIP_ONE) {
        return none;
    }
    return ts_node_named_child(elem, 0);
}

static bool php_is_identifier(const char *s) {
    if (!s || !((*s >= 'a' && *s <= 'z') || (*s >= 'A' && *s <= 'Z') || *s == '_')) {
        return false;
    }
    for (; *s; s++) {
        if (!((*s >= 'a' && *s <= 'z') || (*s >= 'A' && *s <= 'Z') || (*s >= '0' && *s <= '9') ||
              *s == '_')) {
            return false;
        }
    }
    return true;
}

/* Laravel's class-based route handlers (#1146), as "Ns\Class::method":
 *   [UserController::class, 'show']  -> App\Http\Controllers\UserController::show
 *   GetCurrentUserController::class   -> App\...\GetCurrentUserController::__invoke
 * with the class qualified through the file's `use` imports; the route passes
 * place it on a method QN (cbm_registry_resolve_handler). NULL for any other
 * expression. */
static const char *php_class_route_handler(CBMExtractCtx *ctx, TSNode arg) {
    const char *kind = ts_node_type(arg);
    if (strcmp(kind, "class_constant_access_expression") == 0) {
        const char *cls = php_class_literal_fqn(ctx, arg);
        return cls ? cbm_arena_sprintf(ctx->arena, "%s::__invoke", cls) : NULL;
    }
    if (strcmp(kind, "array_creation_expression") != 0 ||
        ts_node_named_child_count(arg) != PAIR_LEN) {
        return NULL;
    }
    TSNode cls_node = php_unkeyed_element_value(ts_node_named_child(arg, 0));
    TSNode method_node = php_unkeyed_element_value(ts_node_named_child(arg, SKIP_ONE));
    if (ts_node_is_null(cls_node) || ts_node_is_null(method_node)) {
        return NULL;
    }
    const char *cls = php_class_literal_fqn(ctx, cls_node);
    const char *mk = ts_node_type(method_node);
    if (!cls || (strcmp(mk, "string") != 0 && strcmp(mk, "encapsed_string") != 0)) {
        return NULL;
    }
    const char *method =
        strip_quotes(ctx->arena, cbm_node_text(ctx->arena, method_node, ctx->source));
    return php_is_identifier(method) ? cbm_arena_sprintf(ctx->arena, "%s::%s", cls, method) : NULL;
}

/* axum's method-router constructors (axum::routing::get, ...). */
static bool rust_is_axum_method_router(const char *name) {
    static const char *const verbs[] = {"get",  "post",    "put",   "delete",  "patch",
                                        "head", "options", "trace", "connect", "any"};
    for (size_t i = 0; name && i < sizeof(verbs) / sizeof(verbs[0]); i++) {
        if (strcmp(name, verbs[i]) == 0) {
            return true;
        }
    }
    return false;
}

/* #2883: axum registers `.route("/p", get(handler))`, so the handler sits
 * inside a method-router call. Returns that call's single bare-identifier
 * argument, or NULL for any other call (a factory, a layer, a chained
 * `get(a).post(b)`), which keeps those unbound rather than guessed. */
static const char *rust_axum_route_handler(CBMExtractCtx *ctx, TSNode arg) {
    if (strcmp(ts_node_type(arg), "call_expression") != 0) {
        return NULL;
    }
    TSNode fn = ts_node_child_by_field_name(arg, TS_FIELD("function"));
    TSNode inner = ts_node_child_by_field_name(arg, TS_FIELD("arguments"));
    if (ts_node_is_null(fn) || ts_node_is_null(inner) || ts_node_named_child_count(inner) != 1) {
        return NULL;
    }
    if (strcmp(ts_node_type(fn), "scoped_identifier") == 0) {
        fn = ts_node_child_by_field_name(fn, TS_FIELD("name"));
    }
    if (ts_node_is_null(fn) || strcmp(ts_node_type(fn), "identifier") != 0 ||
        !rust_is_axum_method_router(cbm_node_text(ctx->arena, fn, ctx->source))) {
        return NULL;
    }
    TSNode handler = ts_node_named_child(inner, 0);
    const char *hk = ts_node_type(handler);
    return (strcmp(hk, "identifier") == 0 || strcmp(hk, "scoped_identifier") == 0)
               ? cbm_node_text(ctx->arena, handler, ctx->source)
               : NULL;
}

static bool is_comment_arg_kind(const char *kind) {
    return kind && (strcmp(kind, "comment") == 0 || strcmp(kind, "line_comment") == 0 ||
                    strcmp(kind, "block_comment") == 0);
}

static const char *extract_handler_arg(CBMExtractCtx *ctx, TSNode args) {
    /* The LAST eligible argument wins, and every argument is examined.
     * Express, Fastify, gin and Laravel all put middleware between the route
     * path and the handler, so the first function-shaped argument is usually a
     * middleware. Taking the first one pointed the HANDLES edge at the
     * middleware; stopping the scan early missed the handler outright when the
     * middleware was written inline, because an arrow function matches none of
     * the kinds below. Nothing that follows a handler matches them either — an
     * options argument is an object node — so the last match is the handler. */
    uint32_t nc = ts_node_named_child_count(args);
    uint32_t non_comment_args = 0;
    TSNode first_arg = {0};
    TSNode second_arg = {0};
    for (uint32_t ai = 0; ai < nc; ai++) {
        TSNode child = ts_node_named_child(args, ai);
        if (is_comment_arg_kind(ts_node_type(child))) {
            continue;
        }
        if (non_comment_args == 0) {
            first_arg = child;
        } else if (non_comment_args == SKIP_ONE) {
            second_arg = child;
        }
        non_comment_args++;
    }
    const char *handler = NULL;
    for (uint32_t ai = HANDLER_START_IDX; ai < nc; ai++) {
        TSNode arg2 = ts_node_named_child(args, ai);
        if (is_comment_arg_kind(ts_node_type(arg2))) {
            continue;
        }
        /* PHP wraps each argument in an `argument` node — unwrap to the value. */
        if (strcmp(ts_node_type(arg2), "argument") == 0 && ts_node_named_child_count(arg2) > 0) {
            arg2 = ts_node_named_child(arg2, 0);
        }
        if (ctx->language == CBM_LANG_PHP) {
            const char *class_handler = php_class_route_handler(ctx, arg2);
            if (class_handler) {
                handler = class_handler;
                continue;
            }
        }
        if (ctx->language == CBM_LANG_RUST) {
            const char *axum_handler = rust_axum_route_handler(ctx, arg2);
            if (axum_handler) {
                handler = axum_handler;
                continue;
            }
        }
        const char *ak2 = ts_node_type(arg2);
        /* `name` = PHP bare identifier handler; string = Laravel string handler
         * ('showUsers' or 'Controller@method'). */
        if (strcmp(ak2, "identifier") == 0 || strcmp(ak2, "member_expression") == 0 ||
            strcmp(ak2, "selector_expression") == 0 || strcmp(ak2, "attribute") == 0 ||
            strcmp(ak2, "field_expression") == 0 || strcmp(ak2, "name") == 0) {
            handler = cbm_node_text(ctx->arena, arg2, ctx->source);
            continue;
        }
        if (is_string_like(ak2)) {
            const char *h =
                normalize_string_handler(ctx->arena, cbm_node_text(ctx->arena, arg2, ctx->source));
            if (h && h[0]) {
                handler = h;
            }
        }
    }
    if (handler) {
        return handler;
    }
    /* Go factory / wrapper fallback (#2883): only when a string-literal route
     * path sits right after the verb and a single call sits alone in handler
     * position (`g.GET("/accounts", adminAccountsList(d))`). Requiring the
     * literal path only here keeps prefix-built plain-handler routes such as
     * `r.HandleFunc(baseUrl+"/cart", svc.viewCartHandler)` intact while keeping
     * non-route calls (`cli.Get(b.key+"/waiters", WithPrefix())`) and multi-call
     * Echo routes (`e.GET("/u", listUsers(d), mw.Logger())`) out. */
    if (ctx->language == CBM_LANG_GO && non_comment_args == PAIR_LEN &&
        !ts_node_is_null(first_arg) && is_string_like(ts_node_type(first_arg)) &&
        !ts_node_is_null(second_arg) && strcmp(ts_node_type(second_arg), "call_expression") == 0) {
        TSNode fn = ts_node_child_by_field_name(second_arg, TS_FIELD("function"));
        if (!ts_node_is_null(fn)) {
            const char *fk = ts_node_type(fn);
            if (strcmp(fk, "identifier") == 0 || strcmp(fk, "selector_expression") == 0) {
                return cbm_node_text(ctx->arena, fn, ctx->source);
            }
        }
    }
    return NULL;
}

static TSNode terminal_callee_leaf(const CBMExtractCtx *ctx, TSNode expr);

// Extract JSX component refs (uppercase tags and member-expression tags like
// `<Ns.Part />` or `<low.Panel />`) as CALLS edges. For a member tag, return an
// invocation descriptor so its terminal leaf is no USAGE by its name: `Part` alone names
// anything, and only the resolver can say which one it is. Closing tags (`</Ns.Part>`) emit no
// second CALLS edge, but still consume their leaf. A bare `<App />` names what it uses: where that
// is an object (`const App = memo(...)`), no call can be drawn, and the use is what is left. So it
// is where the resolver does not find App (`const { App } = await import('./app')`).
static CBMInvocationDescriptor extract_jsx_component_ref(CBMExtractCtx *ctx, TSNode node,
                                                         const char *kind,
                                                         const char *enclosing_func_qn) {
    CBMInvocationDescriptor invocation = {0};
    bool is_closing = strcmp(kind, "jsx_closing_element") == 0;
    if (!is_closing && strcmp(kind, "jsx_self_closing_element") != 0 &&
        strcmp(kind, "jsx_opening_element") != 0) {
        return invocation;
    }
    TSNode name_node = ts_node_child_by_field_name(node, TS_FIELD("name"));
    if (ts_node_is_null(name_node) && is_closing) {
        name_node = ts_node_named_child(node, 0);
    }
    if (ts_node_is_null(name_node)) {
        return invocation;
    }
    bool is_member = strcmp(ts_node_type(name_node), "member_expression") == 0;
    char *name = cbm_node_text(ctx->arena, name_node, ctx->source);
    if (name && (is_member || (name[0] >= 'A' && name[0] <= 'Z'))) {
        if (!is_closing) {
            CBMCall call = {0};
            call.callee_name = name;
            call.enclosing_func_qn = enclosing_func_qn;
            call.site_start_byte = ts_node_start_byte(node);
            call.site_end_byte = ts_node_end_byte(node);
            /* A component tag is only a component invocation when the TS
             * resolver proves which lexical value owns it.  In particular, a
             * parameter, local, or unresolved namespace member must not fall
             * through to the textual call resolver. */
            call.requires_lsp_resolution = true;
            cbm_calls_push(&ctx->result->calls, ctx->arena, call);
        }
        invocation.kind = is_closing  ? CBM_INVOCATION_PRIMARY
                          : is_member ? CBM_INVOCATION_ELEMENT
                                      : CBM_INVOCATION_ELEMENT_NAME;
        invocation.site = node;
        invocation.callee_name = name;
        invocation.raw_call_emitted = true;
        invocation.callee_expr = name_node;
        invocation.callee_leaf = terminal_callee_leaf(ctx, name_node);
    }
    return invocation;
}

static bool kotlin_direct_unnamed_token(TSNode node, const char *token) {
    uint32_t count = ts_node_child_count(node);
    for (uint32_t i = 0; i < count; i++) {
        TSNode child = ts_node_child(node, i);
        if (!ts_node_is_named(child) && strcmp(ts_node_type(child), token) == 0) {
            return true;
        }
    }
    return false;
}

static const char *kotlin_binary_operator_method(TSNode node) {
    if (kotlin_direct_unnamed_token(node, "===") || kotlin_direct_unnamed_token(node, "!==")) {
        return NULL; /* identity comparison has no operator method */
    }
    if (kotlin_direct_unnamed_token(node, "==") || kotlin_direct_unnamed_token(node, "!=")) {
        return "equals";
    }
    if (kotlin_direct_unnamed_token(node, "..<"))
        return "rangeUntil";
    if (kotlin_direct_unnamed_token(node, ".."))
        return "rangeTo";
    if (kotlin_direct_unnamed_token(node, "<=") || kotlin_direct_unnamed_token(node, ">=") ||
        kotlin_direct_unnamed_token(node, "<") || kotlin_direct_unnamed_token(node, ">")) {
        return "compareTo";
    }
    if (kotlin_direct_unnamed_token(node, "+"))
        return "plus";
    if (kotlin_direct_unnamed_token(node, "-"))
        return "minus";
    if (kotlin_direct_unnamed_token(node, "*"))
        return "times";
    if (kotlin_direct_unnamed_token(node, "/"))
        return "div";
    if (kotlin_direct_unnamed_token(node, "%"))
        return "rem";
    return NULL;
}

static const char *kotlin_unary_operator_method(TSNode node, const char *kind) {
    if (strcmp(kind, "postfix_expression") == 0) {
        if (kotlin_direct_unnamed_token(node, "++"))
            return "inc";
        if (kotlin_direct_unnamed_token(node, "--"))
            return "dec";
        return NULL; /* `!!` and call/navigation suffixes are not operator calls */
    }
    if (kotlin_direct_unnamed_token(node, "++"))
        return "inc";
    if (kotlin_direct_unnamed_token(node, "--"))
        return "dec";
    if (kotlin_direct_unnamed_token(node, "!"))
        return "not";
    if (kotlin_direct_unnamed_token(node, "-"))
        return "unaryMinus";
    if (kotlin_direct_unnamed_token(node, "+"))
        return "unaryPlus";
    return NULL;
}

static bool kotlin_node_is_update(TSNode node) {
    const char *kind = ts_node_type(node);
    return (strcmp(kind, "prefix_expression") == 0 || strcmp(kind, "postfix_expression") == 0 ||
            strcmp(kind, "unary_expression") == 0) &&
           (kotlin_direct_unnamed_token(node, "++") || kotlin_direct_unnamed_token(node, "--"));
}

static bool kotlin_index_is_write_lhs(TSNode index) {
    for (TSNode parent = ts_node_parent(index); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "assignment") == 0) {
            TSNode lhs = ts_node_child_by_field_name(parent, TS_FIELD("left"));
            if (ts_node_is_null(lhs) && ts_node_named_child_count(parent) > 0) {
                lhs = ts_node_named_child(parent, 0);
            }
            return call_node_contains(lhs, index);
        }
        if (kotlin_node_is_update(parent)) {
            return call_node_contains(parent, index);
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

static bool kotlin_same_call_owner(const char *left, const char *right) {
    return left == right || (left && right && strcmp(left, right) == 0);
}

#if defined(CBM_KOTLIN_DEDUP_TEST_API) && CBM_KOTLIN_DEDUP_TEST_API
static _Atomic uint64_t g_kotlin_operator_dedup_comparisons = 0;

void cbm_kotlin_operator_dedup_test_reset(void) {
    atomic_store_explicit(&g_kotlin_operator_dedup_comparisons, 0, memory_order_relaxed);
}

uint64_t cbm_kotlin_operator_dedup_test_comparisons(void) {
    return atomic_load_explicit(&g_kotlin_operator_dedup_comparisons, memory_order_relaxed);
}

static void count_kotlin_operator_dedup_comparison(void) {
    atomic_fetch_add_explicit(&g_kotlin_operator_dedup_comparisons, 1, memory_order_relaxed);
}
#else
static void count_kotlin_operator_dedup_comparison(void) {}
#endif

static bool kotlin_operator_call_matches(const CBMCall *existing, const char *callee_name,
                                         const char *enclosing_func_qn, uint32_t start,
                                         uint32_t end) {
    count_kotlin_operator_dedup_comparison();
    return existing->callee_name && strcmp(existing->callee_name, callee_name) == 0 &&
           kotlin_same_call_owner(existing->enclosing_func_qn, enclosing_func_qn) &&
           existing->site_start_byte == start && existing->site_end_byte == end;
}

static void push_kotlin_operator_call(CBMExtractCtx *ctx, TSNode node, const char *callee_name,
                                      const char *enclosing_func_qn) {
    if (!callee_name || !callee_name[0])
        return;
    uint32_t start = ts_node_start_byte(node);
    uint32_t end = ts_node_end_byte(node);
    /* Equal-span Kotlin grammar wrappers are visited consecutively by the
     * unified preorder walk. Only the last emitted carrier can therefore be
     * the wrapper duplicate for this node; scanning every prior call made a
     * file with N operator expressions perform O(N^2) comparisons. */
    if (ctx->result->calls.count > 0) {
        const CBMCall *existing = &ctx->result->calls.items[ctx->result->calls.count - SKIP_ONE];
        if (kotlin_operator_call_matches(existing, callee_name, enclosing_func_qn, start, end)) {
            return;
        }
    }
    CBMCall call = {0};
    call.callee_name = callee_name;
    call.enclosing_func_qn = enclosing_func_qn;
    call.start_line = (int)ts_node_start_point(node).row + TS_LINE_OFFSET;
    call.site_start_byte = start;
    call.site_end_byte = end;
    call.requires_lsp_resolution = true;
    cbm_calls_push(&ctx->result->calls, ctx->arena, call);
}

// Kotlin operator syntax desugars to method calls, but these expressions are
// not call_expression nodes. Emit an exact-span, LSP-guarded carrier whose bare
// name can join only the semantic row for the same expression. Operator tokens
// come from direct unnamed AST children, so comments/operand text cannot alter
// the mapping. Writes through an index stay fail-closed until set/compound-set
// semantics are implemented.
static void extract_kotlin_operator_call(CBMExtractCtx *ctx, TSNode node, const char *kind,
                                         const char *enclosing_func_qn) {
    const char *op_method = NULL;
    if (strcmp(kind, "binary_expression") == 0 || strcmp(kind, "additive_expression") == 0 ||
        strcmp(kind, "multiplicative_expression") == 0 ||
        strcmp(kind, "comparison_expression") == 0 || strcmp(kind, "equality_expression") == 0 ||
        strcmp(kind, "range_expression") == 0) {
        if (ts_node_named_child_count(node) < 2)
            return;
        op_method = kotlin_binary_operator_method(node);
    } else if (strcmp(kind, "unary_expression") == 0 || strcmp(kind, "prefix_expression") == 0 ||
               strcmp(kind, "postfix_expression") == 0) {
        if (ts_node_named_child_count(node) < 1)
            return;
        op_method = kotlin_unary_operator_method(node, kind);
    } else if (strcmp(kind, "in_expression") == 0 || strcmp(kind, "check_expression") == 0) {
        if (ts_node_named_child_count(node) < 2 ||
            (!kotlin_direct_unnamed_token(node, "in") &&
             !kotlin_direct_unnamed_token(node, "!in")) ||
            kotlin_direct_unnamed_token(node, "is")) {
            return;
        }
        op_method = "contains";
    } else if (strcmp(kind, "index_expression") == 0 || strcmp(kind, "indexing_expression") == 0) {
        if (ts_node_named_child_count(node) < 1 || kotlin_index_is_write_lhs(node))
            return;
        op_method = "get";
    } else {
        return;
    }
    push_kotlin_operator_call(ctx, node, op_method, enclosing_func_qn);
}

// Kotlin convention-desugared calls that the call walk never sees as
// call_expressions: `val (a,b) = e` -> e.component1()/e.component2(); and
// `for (x in e)` -> e.iterator()/hasNext()/next(). Record textual calls to those
// operator-convention method names so the LSP's lsp_kt_destructure /
// lsp_kt_iterator resolutions have a call site to join (names match the LSP's).
static void kt_push_implicit_call(CBMExtractCtx *ctx, TSNode node, const char *callee,
                                  const char *enclosing_func_qn) {
    CBMCall call = {0};
    call.callee_name = callee;
    call.enclosing_func_qn = enclosing_func_qn;
    call.start_line = (int)ts_node_start_point(node).row + TS_LINE_OFFSET;
    call.site_start_byte = ts_node_start_byte(node);
    call.site_end_byte = ts_node_end_byte(node);
    call.requires_lsp_resolution = true;
    cbm_calls_push(&ctx->result->calls, ctx->arena, call);
}

static void push_cpp_semantic_call_candidate(CBMExtractCtx *ctx, TSNode node,
                                             const char *callee_name,
                                             const char *enclosing_func_qn) {
    if (!callee_name || !callee_name[0] || !enclosing_func_qn) {
        return;
    }
    CBMCall call = {0};
    call.callee_name = callee_name;
    call.enclosing_func_qn = enclosing_func_qn;
    call.start_line = (int)ts_node_start_point(node).row + TS_LINE_OFFSET;
    call.site_start_byte = ts_node_start_byte(node);
    call.site_end_byte = ts_node_end_byte(node);
    call.requires_lsp_resolution = true;
    cbm_calls_push(&ctx->result->calls, ctx->arena, call);
}

static const char *cpp_operator_token(CBMExtractCtx *ctx, TSNode node) {
    for (uint32_t i = 0; i < ts_node_child_count(node); i++) {
        TSNode child = ts_node_child(node, i);
        if (!ts_node_is_named(child)) {
            const char *token = cbm_node_text(ctx->arena, child, ctx->source);
            if (token && token[0]) {
                return token;
            }
        }
    }
    return NULL;
}

static bool cpp_is_compound_assignment_token(const char *token) {
    return token &&
           (strcmp(token, "+=") == 0 || strcmp(token, "-=") == 0 || strcmp(token, "*=") == 0 ||
            strcmp(token, "/=") == 0 || strcmp(token, "%=") == 0 || strcmp(token, "<<=") == 0 ||
            strcmp(token, ">>=") == 0 || strcmp(token, "&=") == 0 || strcmp(token, "|=") == 0 ||
            strcmp(token, "^=") == 0);
}

// C++ operators represented by expression nodes are real invocations only when
// overload resolution finds a concrete function. Emit exact-occurrence raw
// candidates here; requires_lsp_resolution keeps primitive/pointer syntax from
// falling through to textual registry lookup and fabricating CALLS edges.
static void extract_cpp_operator_call(CBMExtractCtx *ctx, TSNode node, const char *kind,
                                      const char *enclosing_func_qn) {
    if (strcmp(kind, "subscript_expression") == 0) {
        TSNode receiver = ts_node_child_by_field_name(node, TS_FIELD("argument"));
        TSNode index = ts_node_child_by_field_name(node, TS_FIELD("index"));
        if (ts_node_is_null(receiver) && ts_node_named_child_count(node) > 0) {
            receiver = ts_node_named_child(node, 0);
        }
        if (ts_node_is_null(index) && ts_node_named_child_count(node) > 1) {
            index = ts_node_named_child(node, 1);
        }
        if (!ts_node_is_null(receiver) && !ts_node_is_null(index)) {
            push_cpp_semantic_call_candidate(ctx, node, "operator[]", enclosing_func_qn);
        }
        return;
    }

    if (strcmp(kind, "unary_expression") == 0 || strcmp(kind, "pointer_expression") == 0 ||
        strcmp(kind, "update_expression") == 0) {
        TSNode operand = ts_node_child_by_field_name(node, TS_FIELD("argument"));
        if (ts_node_is_null(operand)) {
            operand = ts_node_child_by_field_name(node, TS_FIELD("operand"));
        }
        if (ts_node_is_null(operand) && ts_node_named_child_count(node) > 0) {
            operand = ts_node_named_child(node, 0);
        }
        const char *token = cpp_operator_token(ctx, node);
        bool unary_token = token && (strcmp(token, "-") == 0 || strcmp(token, "*") == 0 ||
                                     strcmp(token, "!") == 0);
        bool update_token = token && (strcmp(token, "++") == 0 || strcmp(token, "--") == 0);
        /* `this` has the built-in pointer type in C++. Consequently `*this` is
         * always pointer dereference and can never dispatch an overloaded
         * operator*. Do not manufacture a semantic candidate for it. */
        if (!ts_node_is_null(operand) && token && strcmp(token, "*") == 0 &&
            strcmp(ts_node_type(operand), "this") == 0) {
            return;
        }
        if (!ts_node_is_null(operand) &&
            ((strcmp(kind, "update_expression") == 0 && update_token) ||
             (strcmp(kind, "update_expression") != 0 && unary_token))) {
            push_cpp_semantic_call_candidate(
                ctx, node, cbm_arena_sprintf(ctx->arena, "operator%s", token), enclosing_func_qn);
        }
        return;
    }

    if (strcmp(kind, "field_expression") == 0) {
        TSNode receiver = ts_node_child_by_field_name(node, TS_FIELD("argument"));
        TSNode member = ts_node_child_by_field_name(node, TS_FIELD("field"));
        const char *token = cpp_operator_token(ctx, node);
        if (!ts_node_is_null(receiver) && !ts_node_is_null(member) && token &&
            strcmp(token, "->") == 0) {
            push_cpp_semantic_call_candidate(ctx, node, "operator->", enclosing_func_qn);
        }
        return;
    }

    if (strcmp(kind, "assignment_expression") == 0) {
        TSNode lhs = ts_node_child_by_field_name(node, TS_FIELD("left"));
        TSNode rhs = ts_node_child_by_field_name(node, TS_FIELD("right"));
        const char *token = cpp_operator_token(ctx, node);
        if (!ts_node_is_null(lhs) && !ts_node_is_null(rhs) &&
            cpp_is_compound_assignment_token(token)) {
            push_cpp_semantic_call_candidate(
                ctx, node, cbm_arena_sprintf(ctx->arena, "operator%s", token), enclosing_func_qn);
        }
        return;
    }

    if (strcmp(kind, "binary_expression") != 0) {
        return;
    }
    TSNode lhs = ts_node_child_by_field_name(node, TS_FIELD("left"));
    TSNode rhs = ts_node_child_by_field_name(node, TS_FIELD("right"));
    const char *token = cpp_operator_token(ctx, node);
    if (!ts_node_is_null(lhs) && !ts_node_is_null(rhs) && token) {
        push_cpp_semantic_call_candidate(
            ctx, node, cbm_arena_sprintf(ctx->arena, "operator%s", token), enclosing_func_qn);
    }
}

// C++ implicit calls that produce no textual call node: the destructor
// (`delete p`), the copy/move constructor (`T a = b;` copy-init), and the
// conversion operator (`if (obj)` where obj has `operator bool`). The c-LSP
// resolves each to the corresponding member but there is no call site to join
// to (callable=0). Synthesize a textual call sourced to the enclosing function
// so the lsp_{destructor,copy_constructor,conversion} resolution binds.
//
//   - destructor: the callee QN embeds the type (`T.~T`), which is not textually
//     available from `delete p`. Use a non-textual destructor marker; the exact
//     occurrence is joined only to an LSP-proved, materialized destructor and is
//     rewritten to `~T` when the same-file pass can prove it.
//   - copy constructor: the callee short-name is the constructed type (`T`),
//     which IS textually present as the declaration's type — join by short-name.
//   - conversion: the callee short-name is the type-independent `operator bool`.
//
// Spurious synthesis (a condition/operand that has no such member) resolves to
// nothing and is dropped, so no extra edge is produced.
static void extract_cpp_implicit_calls(CBMExtractCtx *ctx, TSNode node, const char *kind,
                                       const char *enclosing_func_qn) {
    const char *callee = NULL;
    if (strcmp(kind, "delete_expression") == 0) {
        TSNode operand = ts_node_child_by_field_name(node, TS_FIELD("argument"));
        if (ts_node_is_null(operand) && ts_node_named_child_count(node) > 0) {
            operand = ts_node_named_child(node, 0);
        }
        if (!ts_node_is_null(operand)) {
            callee = "~";
        }
    } else if (strcmp(kind, "if_statement") == 0 || strcmp(kind, "while_statement") == 0 ||
               strcmp(kind, "do_statement") == 0) {
        // `if (obj)` invokes obj's `operator bool`. Only a lone-identifier
        // condition triggers it; comparisons/logical exprs evaluate to bool.
        TSNode cond = ts_node_child_by_field_name(node, TS_FIELD("condition"));
        if (!ts_node_is_null(cond)) {
            TSNode inner = cond;
            if (strcmp(ts_node_type(cond), "condition_clause") == 0 &&
                ts_node_named_child_count(cond) == 1) {
                inner = ts_node_named_child(cond, 0);
            }
            if (strcmp(ts_node_type(inner), "identifier") == 0) {
                callee = "operator bool";
            }
        }
    } else if (strcmp(kind, "declaration") == 0) {
        // `T a = b;` — copy-init from an identifier invokes T's copy constructor.
        TSNode type = ts_node_child_by_field_name(node, TS_FIELD("type"));
        TSNode decl = ts_node_child_by_field_name(node, TS_FIELD("declarator"));
        if (!ts_node_is_null(type) && !ts_node_is_null(decl) &&
            strcmp(ts_node_type(decl), "init_declarator") == 0) {
            TSNode value = ts_node_child_by_field_name(decl, TS_FIELD("value"));
            if (!ts_node_is_null(value) && strcmp(ts_node_type(value), "identifier") == 0) {
                char *tn = cbm_node_text(ctx->arena, type, ctx->source);
                if (tn) {
                    const char *colon = strrchr(tn, ':');
                    callee = colon ? colon + 1 : tn;
                }
            }
        }
    }
    if (callee && callee[0]) {
        push_cpp_semantic_call_candidate(ctx, node, callee, enclosing_func_qn);
    }
}

static void extract_kotlin_desugared_calls(CBMExtractCtx *ctx, TSNode node, const char *kind,
                                           const char *enclosing_func_qn) {
    if (strcmp(kind, "property_declaration") == 0) {
        uint32_t nc = ts_node_named_child_count(node);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_named_child(node, i);
            if (strcmp(ts_node_type(c), "multi_variable_declaration") != 0) {
                continue;
            }
            // One componentN() call per destructured variable.
            uint32_t vc = ts_node_named_child_count(c);
            uint32_t comp = 0;
            for (uint32_t j = 0; j < vc; j++) {
                TSNode v = ts_node_named_child(c, j);
                if (strcmp(ts_node_type(v), "variable_declaration") != 0) {
                    continue;
                }
                comp++;
                kt_push_implicit_call(ctx, node, cbm_arena_sprintf(ctx->arena, "component%u", comp),
                                      enclosing_func_qn);
            }
            break;
        }
    } else if (strcmp(kind, "for_statement") == 0) {
        kt_push_implicit_call(ctx, node, "iterator", enclosing_func_qn);
        kt_push_implicit_call(ctx, node, "hasNext", enclosing_func_qn);
        kt_push_implicit_call(ctx, node, "next", enclosing_func_qn);
    }
}

static CBMCallForm php_call_form(TSNode node) {
    const char *kind = ts_node_type(node);
    bool function = strcmp(kind, "function_call_expression") == 0;
    if (!function && strcmp(kind, "member_call_expression") != 0 &&
        strcmp(kind, "nullsafe_member_call_expression") != 0 &&
        strcmp(kind, "scoped_call_expression") != 0) {
        return CBM_CALL_FORM_OTHER;
    }
    TSNode name = function ? ts_node_child_by_field_name(node, TS_FIELD("function"))
                           : ts_node_child_by_field_name(node, TS_FIELD("name"));
    if (ts_node_is_null(name)) {
        return CBM_CALL_FORM_OTHER;
    }
    const char *nk = ts_node_type(name);
    if (strcmp(nk, "name") != 0 &&
        !(function && (strcmp(nk, "qualified_name") == 0 || strcmp(nk, "relative_name") == 0))) {
        return CBM_CALL_FORM_OTHER;
    }
    return function ? CBM_CALL_FORM_FUNCTION : CBM_CALL_FORM_METHOD;
}

/* The inline modules of one file with a name in upper case; `more` when they are not all
 * listed. */
enum { RUST_UPPER_MODULES_MAX = 64 };
typedef struct {
    const char *names[RUST_UPPER_MODULES_MAX];
    int count;
    bool more;
} rust_upper_modules_t;

static void rust_list_upper_modules(CBMExtractCtx *ctx, TSNode items, rust_upper_modules_t *out) {
    TSTreeCursor cursor = ts_tree_cursor_new(items);
    int depth = 0;
    for (bool more = ts_tree_cursor_goto_first_child(&cursor); more;) {
        TSNode item = ts_tree_cursor_current_node(&cursor);
        bool deeper = false;
        if (strcmp(ts_node_type(item), "mod_item") == 0) {
            TSNode name = ts_node_child_by_field_name(item, TS_FIELD("name"));
            const char *text =
                ts_node_is_null(name) ? NULL : cbm_node_text(ctx->arena, name, ctx->source);
            if (text && isupper((unsigned char)text[0])) {
                if (out->count < RUST_UPPER_MODULES_MAX) {
                    out->names[out->count++] = text;
                } else {
                    out->more = true;
                }
            }
            deeper = true;
        } else if (depth > 0 && strcmp(ts_node_type(item), "declaration_list") == 0) {
            deeper = true;
        }
        if (deeper && ts_tree_cursor_goto_first_child(&cursor)) {
            depth++;
            continue;
        }
        while (!(more = ts_tree_cursor_goto_next_sibling(&cursor)) && depth > 0) {
            ts_tree_cursor_goto_parent(&cursor);
            depth--;
        }
    }
    ts_tree_cursor_delete(&cursor);
}

static bool rust_names_own_module(CBMExtractCtx *ctx, const char *name) {
    rust_upper_modules_t *mods = ctx->rust_upper_modules;
    if (!mods) {
        mods = cbm_arena_calloc(ctx->scratch ? ctx->scratch : ctx->arena, sizeof(*mods));
        if (!mods) {
            return true;
        }
        rust_list_upper_modules(ctx, ctx->root, mods);
        ctx->rust_upper_modules = mods;
    }
    for (int i = 0; i < mods->count; i++) {
        if (strcmp(mods->names[i], name) == 0) {
            return true;
        }
    }
    return mods->more;
}

/* The name a path leads through (`T` of `a::T::f`), read as a type: one in upper case, with
 * type arguments, in `<...>`, or a primitive's. One in upper case that the file declares as
 * a module decides nothing. */
static CBMCallForm rust_path_form(CBMExtractCtx *ctx, TSNode path) {
    static const char *const primitives[] = {"str", "bool", "char",  "u8",  "u16", "u32",
                                             "u64", "u128", "usize", "i8",  "i16", "i32",
                                             "i64", "i128", "isize", "f32", "f64", NULL};
    if (!ts_node_is_null(path) && strcmp(ts_node_type(path), "scoped_identifier") == 0) {
        path = ts_node_child_by_field_name(path, TS_FIELD("name"));
    }
    if (ts_node_is_null(path)) {
        return CBM_CALL_FORM_FUNCTION; /* `::f()` */
    }
    const char *kind = ts_node_type(path);
    if (strcmp(kind, "generic_type") == 0 || strcmp(kind, "bracketed_type") == 0) {
        return CBM_CALL_FORM_MEMBER;
    }
    if (strcmp(kind, "metavariable") == 0) {
        return CBM_CALL_FORM_OTHER;
    }
    const char *name = cbm_node_text(ctx->arena, path, ctx->source);
    if (!name || !name[0]) {
        return CBM_CALL_FORM_OTHER;
    }
    for (const char *const *p = primitives; *p; p++) {
        if (strcmp(*p, name) == 0) {
            return CBM_CALL_FORM_MEMBER;
        }
    }
    if (!isupper((unsigned char)name[0])) {
        return CBM_CALL_FORM_FUNCTION;
    }
    return rust_names_own_module(ctx, name) ? CBM_CALL_FORM_OTHER : CBM_CALL_FORM_MEMBER;
}

static CBMCallForm rust_call_form(CBMExtractCtx *ctx, TSNode node) {
    if (strcmp(ts_node_type(node), "macro_invocation") == 0) {
        return CBM_CALL_FORM_FUNCTION;
    }
    TSNode function = ts_node_child_by_field_name(node, TS_FIELD("function"));
    if (!ts_node_is_null(function) && strcmp(ts_node_type(function), "generic_function") == 0) {
        function = ts_node_child_by_field_name(function, TS_FIELD("function"));
    }
    if (ts_node_is_null(function)) {
        return CBM_CALL_FORM_OTHER;
    }
    const char *kind = ts_node_type(function);
    if (strcmp(kind, "identifier") == 0) {
        return CBM_CALL_FORM_FUNCTION;
    }
    if (strcmp(kind, "scoped_identifier") == 0) {
        return rust_path_form(ctx, ts_node_child_by_field_name(function, TS_FIELD("path")));
    }
    return strcmp(kind, "field_expression") == 0 ? CBM_CALL_FORM_MEMBER : CBM_CALL_FORM_OTHER;
}

static bool php_is_first_class_callable(TSNode node) {
    TSNode args = ts_node_child_by_field_name(node, TS_FIELD("arguments"));
    if (ts_node_is_null(args)) {
        return false;
    }
    if (strcmp(ts_node_type(args), "variadic_placeholder") == 0) {
        return true;
    }
    uint32_t count = ts_node_named_child_count(args);
    for (uint32_t i = 0; i < count; i++) {
        if (strcmp(ts_node_type(ts_node_named_child(args, i)), "variadic_placeholder") == 0) {
            return true;
        }
    }
    return false;
}

// ObjectScript: resolve `var.Method(...)` / `..Property.Method(...)` instance
// calls against the per-method variable type map. Returns arena "Class.Method"
// or NULL if the receiver's type is unknown.
static char *resolve_objectscript_instance_call(CBMArena *a, TSNode node, const char *source,
                                                os_type_map_t *type_map) {
    TSNode receiver = {0};
    TSNode oref = {0};
    const char *nk_first = NULL;
    for (uint32_t i = 0; i < ts_node_named_child_count(node); i++) {
        TSNode child = ts_node_named_child(node, i);
        const char *ck = ts_node_type(child);
        if (strcmp(ck, "lvn") == 0 || strcmp(ck, "variable") == 0) {
            receiver = child;
        } else if (strcmp(ck, "relative_dot_property") == 0) {
            receiver = child;
            nk_first = "relative_dot_property";
        } else if (strcmp(ck, "oref_method") == 0) {
            oref = child;
        }
    }
    if (ts_node_is_null(oref)) {
        return NULL;
    }
    TSNode method_name_node = cbm_find_child_by_kind(oref, "method_name");
    if (ts_node_is_null(method_name_node)) {
        return NULL;
    }
    TSNode mn_ident = ts_node_named_child_count(method_name_node) > 0
                          ? ts_node_named_child(method_name_node, 0)
                          : (TSNode){0};
    if (ts_node_is_null(mn_ident)) {
        return NULL;
    }
    char *method = cbm_node_text(a, mn_ident, source);
    if (!method || !method[0]) {
        return NULL;
    }
    if (ts_node_is_null(receiver)) {
        return NULL;
    }
    char *var_text = NULL;
    if (nk_first && strcmp(nk_first, "relative_dot_property") == 0) {
        TSNode prop_name = cbm_find_child_by_kind(receiver, "member_name");
        if (!ts_node_is_null(prop_name)) {
            char *pname = cbm_node_text(a, prop_name, source);
            if (pname && pname[0]) {
                var_text = cbm_arena_sprintf(a, "..%s", pname);
            }
        }
        if (!var_text) {
            var_text = cbm_node_text(a, receiver, source);
        }
    } else {
        var_text = cbm_node_text(a, receiver, source);
    }
    if (!var_text || !var_text[0]) {
        return NULL;
    }
    for (int i = 0; i < type_map->count; i++) {
        if (strcasecmp(type_map->entries[i].var_name, var_text) == 0) {
            return cbm_arena_sprintf(a, "%s.%s", type_map->entries[i].class_name, method);
        }
    }
    return NULL;
}

/* True when a Python attribute-call receiver is EXEMPT from the weak-member
 * guard (#1276). Two exemptions, each because the receiver is in fact known:
 *   - `self.x()` / `cls.x()`  — a direct self/cls receiver keeps class-local
 *     semantics; the enclosing class is the right namespace for a weak match.
 *   - `helper.compute()`      — an identifier bound by one of THIS file's
 *     imports, including the root of an attribute chain (`pkg.sub.fn()`).
 *     module.function() is Python's canonical cross-file call shape and the
 *     import map resolves it; flagging it would kill the true edge.
 * Everything else — a parameter, a local, an attribute of self — has no
 * statically-known type here, so the call must not bind by short name alone.
 * Note `self.client.send()` is NOT exempt: the receiver is `self.client`, an
 * attribute of unknown type, not `self` itself. Nor is `super().x()`: the
 * Python LSP answers it for every base class of the project, so what is left has
 * a base outside the project, and a member found by name is another class's. */
/* True when a Python attribute-call receiver is an attribute chain ROOTED at
 * self/cls but is not self/cls itself: `self.compiler.apply_converters()` has
 * receiver `self.compiler`, an object the class owns. The weak-member guard's
 * unique-name exemption keys on this shape (see cbm_weak_member_unique_name_
 * exempt): a bare parameter (`accelerator.backward()`) carries no ownership
 * evidence and stays suppressed. Direct `self.m()` is already exempt via
 * python_receiver_is_exempt and is deliberately NOT flagged here. */
static bool python_receiver_rooted_at_self(CBMExtractCtx *ctx, TSNode receiver) {
    if (ts_node_is_null(receiver) || strcmp(ts_node_type(receiver), "attribute") != 0) {
        return false;
    }
    TSNode root = receiver;
    while (!ts_node_is_null(root) && strcmp(ts_node_type(root), "attribute") == 0) {
        root = ts_node_child_by_field_name(root, TS_FIELD("object"));
    }
    if (ts_node_is_null(root) || strcmp(ts_node_type(root), "identifier") != 0) {
        return false;
    }
    char *name = cbm_node_text(ctx->arena, root, ctx->source);
    return name && (strcmp(name, "self") == 0 || strcmp(name, "cls") == 0);
}

static bool python_receiver_is_exempt(CBMExtractCtx *ctx, TSNode receiver) {
    if (ts_node_is_null(receiver)) {
        return false;
    }

    /* Walk an attribute chain down to its root identifier: for `pkg.sub.fn()`
     * the receiver is `pkg.sub`, whose root is `pkg` — the name an import binds. */
    bool direct_identifier = strcmp(ts_node_type(receiver), "identifier") == 0;
    TSNode root = receiver;
    while (!ts_node_is_null(root) && strcmp(ts_node_type(root), "attribute") == 0) {
        root = ts_node_child_by_field_name(root, TS_FIELD("object"));
    }
    if (ts_node_is_null(root) || strcmp(ts_node_type(root), "identifier") != 0) {
        return false;
    }

    char *name = cbm_node_text(ctx->arena, root, ctx->source);
    if (!name) {
        return false;
    }
    /* self/cls only as a DIRECT receiver: `self.m()` is class-local, but
     * `self.client.m()` has receiver `self.client` of unknown type. */
    if (direct_identifier && (strcmp(name, "self") == 0 || strcmp(name, "cls") == 0)) {
        return true;
    }
    /* Import-bound root, incl. aliases (`import tools as toolkit` binds
     * local_name "toolkit"). Per-file scan: imports.count is a file-local
     * number (tens), never the corpus, so this stays O(file), not O(corpus). */
    for (int i = 0; i < ctx->result->imports.count; i++) {
        const char *local_name = ctx->result->imports.items[i].local_name;
        /* A def's own import (#2285) binds no root elsewhere in the file. */
        if (local_name && !ctx->result->imports.items[i].function_scope &&
            strcmp(local_name, name) == 0) {
            return true;
        }
    }
    return false;
}

/* Name bound by one Python parameter node, or NULL when the shape binds none.
 * Covers every binding form a `parameters` / `lambda_parameters` list produces:
 * a bare `identifier`, the `name` field of default/typed parameters, and the
 * identifier under a `*args` / `**kwargs` splat. A shape with no identifier (the
 * bare `*` keyword separator) yields NULL and simply matches nothing. */
/* True when the callee of a BARE Python call `foo()` is bound as a parameter of
 * an enclosing function or lambda -- the bare-call counterpart of
 * python_receiver_is_exempt above.
 *
 * A parameter binding shadows any module-level `foo` for the whole body, so
 * resolving such a call to a project Function/Method by short name alone
 * fabricates the edge BY CONSTRUCTION: `def _run_with_heavy_slot(run): run()`
 * must not bind an unrelated `SatoriLive.run`. Unlike a receiver type this is
 * decidable from the AST outright, with no flow analysis and no list of
 * "generic-looking" callee names -- Python forbids `global` on a parameter, and
 * a parameter is in scope for the entire body regardless of position.
 *
 * The answer is CARRIED BY THE WALK rather than recomputed here. The unified
 * walk binds a def's or lambda's parameters when it opens that scope and
 * unwinds them when it closes it, so this is an O(1) map lookup. Deciding it
 * by ascending the tree instead -- with ts_node_parent() or with a copied walk
 * cursor -- costs O(depth) per call, and since every level of f(f(f(...))) is
 * itself a bare call, that is quadratic across the file: the 30,000-deep
 * fixture in tests/test_stack_overflow.c turned it into a hang rather than a
 * slowdown. An O(1) lookup needs no hop cap, so unlike a capped walk this can
 * no longer fail open on deep-but-ordinary code.
 *
 * It still answers false if the walk's own tracking hit an allocation failure,
 * which costs a suppression and never a true edge. */
static bool python_callee_is_bound_parameter(CBMExtractCtx *ctx, WalkState *state,
                                             TSNode callee_ident) {
    const char *callee_name = cbm_node_text(ctx->arena, callee_ident, ctx->source);
    return cbm_walk_python_param_is_bound(state, callee_name);
}

static bool is_objectscript_language(CBMLanguage language) {
    return language == CBM_LANG_OBJECTSCRIPT_UDL || language == CBM_LANG_OBJECTSCRIPT_ROUTINE;
}

// Preserve ObjectScript's grammar/type-map resolution while feeding the
// invocation descriptor used by the exact callee-usage suppression pass.
static const char *resolve_objectscript_callee(CBMExtractCtx *ctx, TSNode node, WalkState *state,
                                               const char *callee) {
    if (!is_objectscript_language(ctx->language)) {
        return callee;
    }

    const char *kind = ts_node_type(node);
    if ((!callee || !callee[0]) && cbm_objectscript_is_instance_call(node)) {
        callee =
            resolve_objectscript_instance_call(ctx->arena, node, ctx->source, &state->os_type_map);
    }

    if ((!callee || !callee[0]) && strcmp(kind, "relative_dot_method") == 0 &&
        state->enclosing_class_qn && state->enclosing_class_qn[0]) {
        TSNode oref = cbm_find_child_by_kind(node, "oref_method");
        TSNode method_name =
            ts_node_is_null(oref) ? (TSNode){0} : cbm_find_child_by_kind(oref, "method_name");
        TSNode identifier =
            !ts_node_is_null(method_name) && ts_node_named_child_count(method_name) > 0
                ? ts_node_named_child(method_name, 0)
                : (TSNode){0};
        if (!ts_node_is_null(identifier)) {
            char *method = cbm_node_text(ctx->arena, identifier, ctx->source);
            if (method && method[0]) {
                callee = cbm_arena_sprintf(ctx->arena, "%s.%s", state->enclosing_class_qn, method);
            }
        }
    }

    if (callee && strncmp(callee, "$$$", 3) == 0 && ctx->macro_table) {
        const CBMMacroEntry *entry = cbm_macro_table_find(ctx->macro_table, callee + 3);
        if (entry) {
            if (entry->resolved_callee) {
                callee = cbm_arena_strdup(ctx->arena, entry->resolved_callee);
            } else if (entry->expansion) {
                callee = cbm_macro_extract_callee(ctx->arena, entry->expansion);
            } else {
                callee = NULL;
            }
        }
    }
    return callee;
}

static TSNode objectscript_call_args(TSNode node) {
    TSNode oref = cbm_find_child_by_kind(node, "oref_method");
    if (!ts_node_is_null(oref)) {
        TSNode args = cbm_find_child_by_kind(oref, "method_args");
        if (!ts_node_is_null(args)) {
            return args;
        }
    }

    TSNode args = cbm_find_child_by_kind(node, "method_args");
    if (!ts_node_is_null(args)) {
        return args;
    }

    /* A macro's optional arguments live below macro_function rather than as a
     * direct child of macro. Keep them as call arguments/data-flow inputs; the
     * macro name is an unnamed token and is handled separately. */
    TSNode macro_function = cbm_find_child_by_kind(node, "macro_function");
    return ts_node_is_null(macro_function) ? (TSNode){0}
                                           : cbm_find_child_by_kind(macro_function, "method_args");
}

/* Swift models a call as a target expression plus a call_suffix, and its grammar
 * declares no "arguments" field at all, so the generic field lookup finds
 * nothing for every Swift call. Reach the argument list through the suffix
 * instead. A trailing closure has a call_suffix with no value_arguments, which
 * returns a null node and leaves the call without a string argument, as before. */
static TSNode swift_call_args(TSNode node) {
    node = swift_call_base(node);
    TSNode suffix = cbm_find_child_by_kind(node, "call_suffix");
    if (ts_node_is_null(suffix)) {
        return (TSNode){0};
    }
    return cbm_find_child_by_kind(suffix, "value_arguments");
}

/* Store one bounded trailing-closure label; closure zero is unlabelled. */
static void swift_store_trailing_label(CBMExtractCtx *ctx, CBMCall *call, uint32_t index,
                                       const char *label, bool has_label) {
    if (index == 0) {
        call->has_trailing_closure = true;
        return;
    }
    if (index >= CBM_MAX_TRAILING_CLOSURES) {
        call->trailing_closure_truncated = true;
        return;
    }
    if (!call->trailing_closure_labels) {
        size_t bytes = CBM_MAX_TRAILING_CLOSURES * sizeof(char *);
        call->trailing_closure_labels = cbm_arena_calloc(ctx->arena, bytes);
    }
    if (!call->trailing_closure_labels) {
        call->trailing_closure_truncated = true;
        return;
    }
    call->trailing_closure_labels[index] = label;
    if (has_label && !label) {
        call->trailing_closure_truncated = true;
    }
}

/* Swift records trailing closures on the call_suffix: the hidden
 * _fn_call_lambda_arguments rule inlines to
 * `lambda_literal (simple_identifier ':')*`, so every closure literal, and the
 * label that precedes all but the first, sit flat among the suffix's children
 * (after an optional value_arguments). Each lambda_literal is a trailing
 * closure; a simple_identifier directly before a closure is that closure's
 * label. Closure 0 is always unlabelled. More closures than the bounded
 * storage marks the call truncated so the overload matcher fails closed. */
static void swift_capture_trailing_closures(CBMExtractCtx *ctx, TSNode call_node, TSNode suffix,
                                            CBMCall *call) {
    if (ts_node_has_error(call_node)) {
        call->trailing_closure_truncated = true;
    }
    uint32_t children = ts_node_child_count(suffix) + ts_node_child_count(call_node);
    uint32_t closures = 0;
    const char *pending_label = NULL;
    bool has_pending_label = false;
    for (uint32_t i = 0; i < children; i++) {
        uint32_t suffix_children = ts_node_child_count(suffix);
        TSNode child = i < suffix_children ? ts_node_child(suffix, i)
                                           : ts_node_child(call_node, i - suffix_children);
        if (i >= suffix_children && ts_node_start_byte(child) < ts_node_end_byte(suffix)) {
            continue;
        }
        const char *kind = ts_node_type(child);
        if (ts_node_is_missing(child) || ts_node_has_error(child)) {
            call->trailing_closure_truncated = true;
        }
        if (strcmp(kind, "lambda_literal") == 0) {
            swift_store_trailing_label(ctx, call, closures, pending_label, has_pending_label);
            closures++;
            pending_label = NULL;
            has_pending_label = false;
        } else if (strcmp(kind, "simple_identifier") == 0) {
            if (has_pending_label) {
                call->trailing_closure_truncated = true;
            }
            pending_label = cbm_node_text(ctx->arena, child, ctx->source);
            has_pending_label = true;
        }
    }
    if (has_pending_label) {
        call->trailing_closure_truncated = true;
    }
    call->trailing_closure_count =
        (uint8_t)(closures > CBM_MAX_TRAILING_CLOSURES ? CBM_MAX_TRAILING_CLOSURES : closures);
}

static bool node_has_token(TSNode node, const char *token) {
    uint32_t count = ts_node_child_count(node);
    for (uint32_t i = 0; i < count; i++) {
        if (strcmp(ts_node_type(ts_node_child(node, i)), token) == 0) {
            return true;
        }
    }
    return false;
}

static bool is_callable_reference_value(CBMLanguage language, TSNode node) {
    const char *kind = ts_node_type(node);
    if (language == CBM_LANG_JAVA && strcmp(kind, "method_reference") == 0) {
        return true;
    }
    if (language == CBM_LANG_KOTLIN && strcmp(kind, "callable_reference") == 0) {
        // `Type::class` shares the callable-reference grammar node but denotes
        // a class literal, not a reference to executable code.
        return !node_has_token(node, "class");
    }
    return language == CBM_LANG_PHP && php_is_first_class_callable(node);
}

static TSNode first_present_field(TSNode node, const char *const *fields) {
    for (const char *const *field = fields; *field; field++) {
        TSNode child = ts_node_child_by_field_name(node, *field, (uint32_t)strlen(*field));
        if (!ts_node_is_null(child)) {
            return child;
        }
    }
    return (TSNode){0};
}

static bool is_constructor_kind(const char *kind) {
    return strcmp(kind, "new_expression") == 0 || strcmp(kind, "object_creation_expression") == 0 ||
           strcmp(kind, "instance_expression") == 0 || strcmp(kind, "constructor_expression") == 0;
}

static bool is_dynamic_callee_expr(const CBMExtractCtx *ctx, TSNode expr) {
    if (ts_node_is_null(expr)) {
        return false;
    }
    const char *kind = ts_node_type(expr);
    if (strstr(kind, "subscript") || strstr(kind, "element_access") ||
        strstr(kind, "index_expression") || strstr(kind, "computed")) {
        return true;
    }

    // JS/TS use member_expression for both `obj.method` and `obj[key]`.
    // A bracketed property is an evaluated value, not a static terminal name.
    static const char *const terminal_fields[] = {"property", "field",  "attribute",
                                                  "name",     "method", NULL};
    TSNode terminal = first_present_field(expr, terminal_fields);
    if (!ts_node_is_null(terminal)) {
        uint32_t start = ts_node_start_byte(terminal);
        uint32_t expr_start = ts_node_start_byte(expr);
        while (start > expr_start && isspace((unsigned char)ctx->source[start - 1])) {
            start--;
        }
        if (start > expr_start && ctx->source[start - 1] == '[') {
            return true;
        }
    }
    return false;
}

static TSNode primary_callee_expr(TSNode node) {
    const char *kind = ts_node_type(node);
    if (is_constructor_kind(kind)) {
        static const char *const constructor_fields[] = {"constructor", "type", "name", NULL};
        TSNode constructor = first_present_field(node, constructor_fields);
        if (!ts_node_is_null(constructor)) {
            return constructor;
        }
    }

    static const char *const callee_fields[] = {"function", "name",       "method", "target",
                                                "macro",    "subroutine", NULL};
    TSNode callee = first_present_field(node, callee_fields);
    if (!ts_node_is_null(callee)) {
        return callee;
    }
    if (ts_node_named_child_count(node) > 0) {
        return ts_node_named_child(node, 0);
    }
    return (TSNode){0};
}

static TSNode terminal_callee_leaf(const CBMExtractCtx *ctx, TSNode expr) {
    static const char *const terminal_fields[] = {"property", "field", "attribute",
                                                  "method",   "name",  NULL};
    // Each step either returns or moves `expr` to the child the search goes
    // on in. Recursing for that step cost one stack frame per wrapper level of
    // the callee — `((((f))))(...)`, or the head of a curried application —
    // so stack use followed the nesting depth of the indexed file and a deep
    // enough callee ran the worker thread out of stack. The loop visits the
    // same nodes in the same order.
    for (;;) {
        if (ts_node_is_null(expr) || is_dynamic_callee_expr(ctx, expr)) {
            return (TSNode){0};
        }

        TSNode terminal = first_present_field(expr, terminal_fields);
        if (!ts_node_is_null(terminal)) {
            expr = terminal;
            continue;
        }

        const char *kind = ts_node_type(expr);
        if (strcmp(kind, "identifier") == 0 || strcmp(kind, "simple_identifier") == 0 ||
            strcmp(kind, "type_identifier") == 0 || strcmp(kind, "field_identifier") == 0 ||
            strcmp(kind, "property_identifier") == 0 || strcmp(kind, "name") == 0 ||
            strcmp(kind, "variable_name") == 0 || strcmp(kind, "attribute") == 0 ||
            strcmp(kind, "symbol") == 0 || strcmp(kind, "sym_lit") == 0 ||
            strcmp(kind, "user_symbol") == 0) {
            return expr;
        }

        // Known wrappers keep their static terminal in one of their named
        // children. Prefer the last child for qualified/member/navigation forms
        // and the first for transparent parentheses and generic wrappers whose
        // name field was not exposed by the grammar.
        uint32_t count = ts_node_named_child_count(expr);
        if (count == 0) {
            return (TSNode){0};
        }
        bool terminal_is_last = strstr(kind, "qualified") || strstr(kind, "scoped") ||
                                strstr(kind, "member") || strstr(kind, "selector") ||
                                strstr(kind, "navigation") || strstr(kind, "field_expression");
        expr = ts_node_named_child(expr, terminal_is_last ? count - 1 : 0);
    }
}

typedef struct {
    const char *name;
    TSNode expr;
    TSNode leaf;
    bool typed_receiver; /* name is `Type.method` (typed_callee) */
} CBMPrimaryCalleeSelection;

static bool node_kind_is_one_of(TSNode node, const char *const *kinds) {
    const char *kind = ts_node_type(node);
    for (const char *const *candidate = kinds; *candidate; candidate++) {
        if (strcmp(kind, *candidate) == 0) {
            return true;
        }
    }
    return false;
}

static TSNode first_named_descendant_of_kind(TSNode node, const char *const *kinds,
                                             int remaining_depth) {
    if (ts_node_is_null(node) || remaining_depth < 0) {
        return (TSNode){0};
    }
    if (node_kind_is_one_of(node, kinds)) {
        return node;
    }
    uint32_t count = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < count; i++) {
        TSNode found = first_named_descendant_of_kind(ts_node_named_child(node, i), kinds,
                                                      remaining_depth - 1);
        if (!ts_node_is_null(found)) {
            return found;
        }
    }
    return (TSNode){0};
}

static TSNode last_named_descendant_of_kind(TSNode node, const char *const *kinds,
                                            int remaining_depth) {
    if (ts_node_is_null(node) || remaining_depth < 0) {
        return (TSNode){0};
    }
    uint32_t count = ts_node_named_child_count(node);
    for (uint32_t i = count; i > 0; i--) {
        TSNode found = last_named_descendant_of_kind(ts_node_named_child(node, i - 1), kinds,
                                                     remaining_depth - 1);
        if (!ts_node_is_null(found)) {
            return found;
        }
    }
    return node_kind_is_one_of(node, kinds) ? node : (TSNode){0};
}

/* ObjectScript call nodes do not expose generic `function`/`name` fields. Keep
 * the descriptor on the grammar-proven callee occurrence instead of falling
 * back to the first named child (which is a receiver for method_call and an
 * argument container for macro). The macro spelling itself is unnamed, so it
 * intentionally has no named callee occurrence to consume. */
static TSNode objectscript_callee_expr(TSNode node) {
    const char *kind = ts_node_type(node);

    if (strcmp(kind, "class_method_call") == 0) {
        return cbm_find_child_by_kind(node, "method_name");
    }
    if (cbm_objectscript_is_instance_call(node) || strcmp(kind, "relative_dot_method") == 0) {
        TSNode oref = cbm_find_child_by_kind(node, "oref_method");
        return ts_node_is_null(oref) ? (TSNode){0} : cbm_find_child_by_kind(oref, "method_name");
    }
    if (strcmp(kind, "extrinsic_function") == 0 || strcmp(kind, "routine_tag_call") == 0) {
        return objectscript_routine_callee_container(node);
    }
    return (TSNode){0};
}

static TSNode objectscript_callee_leaf(TSNode expr) {
    if (ts_node_is_null(expr)) {
        return (TSNode){0};
    }
    const char *kind = ts_node_type(expr);
    if (strcmp(kind, "method_name") == 0 && ts_node_named_child_count(expr) > 0) {
        return ts_node_named_child(expr, 0);
    }
    if (strcmp(kind, "line_ref") == 0) {
        static const char *const identifier_kinds[] = {"objectscript_identifier",
                                                       "objectscript_identifier_special", NULL};
        return first_named_descendant_of_kind(expr, identifier_kinds, 4);
    }
    return (TSNode){0};
}

static TSNode language_specific_callee_expr(CBMLanguage language, TSNode node, const char *source) {
    const char *kind = ts_node_type(node);

    if (is_objectscript_language(language)) {
        return objectscript_callee_expr(node);
    }

    if (language == CBM_LANG_SCALA && strcmp(kind, "infix_expression") == 0) {
        /* Scala exposes `lhs merge rhs` as left/operator/right fields. Consume
         * only the operator occurrence; both operands remain ordinary usages. */
        return ts_node_child_by_field_name(node, TS_FIELD("operator"));
    }

    if (language == CBM_LANG_DART) {
        if (strcmp(kind, "selector") == 0) {
            return dart_invoked_identifier(node, source);
        }
        if (strcmp(kind, "new_expression") == 0) {
            return primary_callee_expr(node);
        }
    }

    if (language == CBM_LANG_VHDL && strcmp(kind, "parenthesis_group") == 0) {
        TSNode previous = ts_node_prev_named_sibling(node);
        if (!ts_node_is_null(previous)) {
            const char *previous_kind = ts_node_type(previous);
            if (strcmp(previous_kind, "library_function") == 0 ||
                strcmp(previous_kind, "identifier") == 0 || strcmp(previous_kind, "name") == 0 ||
                strcmp(previous_kind, "simple_name") == 0) {
                return previous;
            }
        }
        return (TSNode){0};
    }

    if (language == CBM_LANG_CSS && strcmp(kind, "call_expression") == 0) {
        return cbm_find_child_by_kind(node, "function_name");
    }

    if (language == CBM_LANG_NASM) {
        if (strcmp(kind, "call_syntax_expression") == 0) {
            return ts_node_child_by_field_name(node, TS_FIELD("base"));
        }
        if (strcmp(kind, "actual_instruction") == 0) {
            TSNode operands = ts_node_child_by_field_name(node, TS_FIELD("operands"));
            return !ts_node_is_null(operands) && ts_node_named_child_count(operands) > 0
                       ? ts_node_named_child(operands, 0)
                       : (TSNode){0};
        }
    }

    if (language == CBM_LANG_LLVM_IR) {
        return ts_node_child_by_field_name(node, TS_FIELD("callee"));
    }

    if (language == CBM_LANG_AGDA && strcmp(kind, "expr") == 0) {
        return agda_application_head_atom(node);
    }

    if (language == CBM_LANG_ADA &&
        (strcmp(kind, "procedure_call_statement") == 0 || strcmp(kind, "function_call") == 0)) {
        TSNode name = ts_node_child_by_field_name(node, TS_FIELD("name"));
        if (!ts_node_is_null(name)) {
            return name;
        }
        if (ts_node_named_child_count(node) > 0) {
            TSNode head = ts_node_named_child(node, 0);
            const char *head_kind = ts_node_type(head);
            if (strcmp(head_kind, "name") == 0 || strcmp(head_kind, "identifier") == 0) {
                return head;
            }
        }
        return (TSNode){0};
    }

    if (language == CBM_LANG_MAKEFILE) {
        // `shell` is a literal keyword minted by the extractor, not an AST
        // identifier. It must not consume the command/argument child.
        if (strcmp(kind, "shell_function") == 0) {
            return (TSNode){0};
        }
        if (strcmp(kind, "function_call") == 0) {
            TSNode function = ts_node_child_by_field_name(node, TS_FIELD("function"));
            if (ts_node_is_null(function) && ts_node_named_child_count(node) > 0) {
                function = ts_node_named_child(node, 0);
            }
            return function;
        }
    }

    // A Just dependency is build-graph metadata. It deliberately emits the
    // legacy raw call while retaining the recipe name as an ordinary USAGE.
    if (language == CBM_LANG_JUST && strcmp(kind, "dependency") == 0) {
        return (TSNode){0};
    }

    // Puppet `include` is another synthetic literal callee; its named child is
    // the included class and must remain a value/reference occurrence.
    if (language == CBM_LANG_PUPPET && strcmp(kind, "include_statement") == 0) {
        return (TSNode){0};
    }

    return primary_callee_expr(node);
}

static TSNode language_specific_callee_leaf(CBMLanguage language, TSNode expr,
                                            const CBMExtractCtx *ctx) {
    if (ts_node_is_null(expr)) {
        return (TSNode){0};
    }

    if (language == CBM_LANG_LLVM_IR) {
        static const char *const llvm_leaf_kinds[] = {"global_var", "local_var", NULL};
        return first_named_descendant_of_kind(expr, llvm_leaf_kinds, 8);
    }
    if (is_objectscript_language(language)) {
        return objectscript_callee_leaf(expr);
    }
    if (language == CBM_LANG_CSS && strcmp(ts_node_type(expr), "function_name") == 0) {
        return expr;
    }
    if (language == CBM_LANG_NASM) {
        static const char *const nasm_leaf_kinds[] = {"word", NULL};
        return first_named_descendant_of_kind(expr, nasm_leaf_kinds, 8);
    }
    if (language == CBM_LANG_AGDA) {
        return agda_head_qid(expr);
    }
    if (language == CBM_LANG_ELM) {
        static const char *const elm_leaf_kinds[] = {"lower_case_identifier", NULL};
        return first_named_descendant_of_kind(expr, elm_leaf_kinds, 8);
    }
    if (language == CBM_LANG_PURESCRIPT) {
        static const char *const purescript_leaf_kinds[] = {"variable", NULL};
        return first_named_descendant_of_kind(expr, purescript_leaf_kinds, 8);
    }
    if (language == CBM_LANG_NICKEL) {
        static const char *const nickel_leaf_kinds[] = {"ident", NULL};
        return first_named_descendant_of_kind(expr, nickel_leaf_kinds, 8);
    }
    if (language == CBM_LANG_ADA) {
        static const char *const ada_leaf_kinds[] = {"identifier", "simple_identifier", NULL};
        TSNode leaf = last_named_descendant_of_kind(expr, ada_leaf_kinds, 8);
        if (!ts_node_is_null(leaf)) {
            return leaf;
        }
    }
    if (language == CBM_LANG_VHDL) {
        static const char *const vhdl_leaf_kinds[] = {"identifier", "simple_identifier", NULL};
        TSNode leaf = last_named_descendant_of_kind(expr, vhdl_leaf_kinds, 8);
        if (!ts_node_is_null(leaf)) {
            return leaf;
        }
    }
    if (language == CBM_LANG_CSHARP &&
        strcmp(ts_node_type(expr), "conditional_access_expression") == 0) {
        /* `n?.Run`: the bound name, never the receiver; `n?[i](x)` names nothing */
        expr = csharp_bound_name(expr);
    }
    return terminal_callee_leaf(ctx, expr);
}

/* `Base.init` for a `super.init(...)` call: Base is the first entry of the
 * enclosing class's inheritance clause, where Swift requires the superclass to
 * stand. The class node is carried by the walk, so no ancestor climb. NULL (no
 * call) outside a class, without a clause, or when the entry does not read as
 * a plain type name -- a lower-case or attributed root would pass the
 * registry's receiver-chain check and bind by short name, which is the false
 * edge this exists to prevent. */
static const char *swift_superclass_init_callee(CBMExtractCtx *ctx, const WalkState *state) {
    TSNode cls = state ? state->enclosing_class_node : (TSNode){0};
    if (ts_node_is_null(cls) || strcmp(ts_node_type(cls), "class_declaration") != 0) {
        return NULL;
    }
    TSNode spec = cbm_find_child_by_kind(cls, "inheritance_specifier");
    char *base = ts_node_is_null(spec) ? NULL : cbm_node_text(ctx->arena, spec, ctx->source);
    if (!base || base[0] < 'A' || base[0] > 'Z') {
        return NULL;
    }
    size_t len = strcspn(base, "<"); /* Base<T> names Base */
    for (size_t i = 0; i < len; i++) {
        if (!isalnum((unsigned char)base[i]) && base[i] != '_' && base[i] != '.') {
            return NULL;
        }
    }
    base[len] = '\0';
    return cbm_arena_sprintf(ctx->arena, "%s.init", base);
}

/* True for a Swift initializer callee `T.init` (T non-empty). */
static bool swift_callee_is_initializer(const char *callee) {
    static const char suffix[] = ".init";
    size_t n = callee ? strlen(callee) : 0;
    return n > sizeof(suffix) - SKIP_ONE &&
           strcmp(callee + n - (sizeof(suffix) - SKIP_ONE), suffix) == 0;
}

/* Swift initializer delegation (#2379). `super.init(...)` and `self.init(...)`
 * name no type, and a lower-case receiver passes the registry's receiver-chain
 * check, so a short-name match binds them to whichever project `init` is
 * nearest: a nested type's, a sibling type's, or the caller's own. On
 * Alamofire all 8 such edges were false.
 *
 * `super.init` is rewritten to name the superclass (`Base.init`), so the
 * qualified strategies place it on the project's Base.init. When Base is not
 * in the project (UIViewController, NSObject) nothing places it, and the
 * initializer guard in handle_calls keeps a short-name guess from doing so.
 *
 * `self.init` delegates to another initializer of the caller's own type.
 * Keep #2395's no-edge policy until overload-aware delegation is addressed
 * separately; the delegated initializer can live outside the project
 * (`extension Notification { init(...) { self.init(...) } }` calls Foundation's). */
static const char *resolve_swift_delegating_init(CBMExtractCtx *ctx, const WalkState *state,
                                                 const char *callee) {
    if (ctx->language != CBM_LANG_SWIFT || !callee) {
        return callee;
    }
    if (strcmp(callee, "self.init") == 0) {
        return NULL;
    }
    if (strcmp(callee, "super.init") == 0) {
        return swift_superclass_init_callee(ctx, state);
    }
    return callee;
}

/* ---- Method calls through a variable of a declared type ----
 * `c.area()`, `[c area]` and `c%area()` name no class, so with two classes that
 * have an `area` no call found its method. Where the enclosing function states
 * the type of `c`, the callee is written with it: `Circle.area`. */
typedef struct {
    const char *name;
    const char *type;
} receiver_type_t;

typedef struct {
    TSNode scope; /* the function the table was built from */
    receiver_type_t *items;
    int count;
    int cap;
} receiver_types_t;

/* The tables of the functions around the current call, outermost first. Calls
 * arrive in document order, so a function's table is built once, however
 * often a closure inside it is entered and left. */
typedef struct {
    receiver_types_t *items;
    int count;
    int cap;
} receiver_type_stack_t;

static const char *receiver_key(CBMArena *a, CBMLanguage lang, TSNode node, const char *source) {
    char *text = ts_node_is_null(node) ? NULL : cbm_node_text(a, node, source);
    for (char *c = lang == CBM_LANG_FORTRAN ? text : NULL; c && *c; c++) {
        *c = (char)tolower((unsigned char)*c);
    }
    return text;
}

static void receiver_types_add(CBMExtractCtx *ctx, receiver_types_t *t, TSNode name, TSNode type) {
    const char *key = receiver_key(ctx->arena, ctx->language, name, ctx->source);
    const char *type_name = receiver_key(ctx->arena, ctx->language, type, ctx->source);
    if (!key || !type_name) {
        return;
    }
    if (t->count >= t->cap) {
        int want = t->cap ? t->cap * 2 : 16;
        receiver_type_t *grown = cbm_arena_alloc(ctx->arena, (size_t)want * sizeof(*grown));
        if (!grown) {
            return;
        }
        if (t->count) {
            memcpy(grown, t->items, (size_t)t->count * sizeof(*grown));
        }
        t->items = grown;
        t->cap = want;
    }
    t->items[t->count++] = (receiver_type_t){key, type_name};
}

/* The identifier a declarator declares: `*b = x`, `c(3)`, `b`. */
static TSNode receiver_declared_name(TSNode declarator) {
    enum { DECLARATOR_DEPTH = 6 };
    for (int depth = 0; depth < DECLARATOR_DEPTH && !ts_node_is_null(declarator); depth++) {
        if (strcmp(ts_node_type(declarator), "identifier") == 0) {
            return declarator;
        }
        TSNode inner = ts_node_child_by_field_name(declarator, TS_FIELD("declarator"));
        declarator =
            ts_node_is_null(inner) ? cbm_find_child_by_kind(declarator, "identifier") : inner;
    }
    return (TSNode){0};
}

static void receiver_types_visit(CBMExtractCtx *ctx, receiver_types_t *t, TSNode node) {
    const char *kind = ts_node_type(node);
    TSNode type = {0};
    if (ctx->language == CBM_LANG_DART) {
        if (strcmp(kind, "formal_parameter") != 0 &&
            strcmp(kind, "initialized_variable_definition") != 0) {
            return;
        }
        type = cbm_find_child_by_kind(node, "type_identifier");
        receiver_types_add(ctx, t, ts_node_child_by_field_name(node, TS_FIELD("name")), type);
        return;
    }
    if (ctx->language == CBM_LANG_OBJC && strcmp(kind, "method_parameter") == 0) {
        TSNode method_type = cbm_find_child_by_kind(node, "method_type");
        TSNode type_name = ts_node_is_null(method_type)
                               ? method_type
                               : cbm_find_child_by_kind(method_type, "type_name");
        if (!ts_node_is_null(type_name)) {
            type = cbm_find_child_by_kind(type_name, "type_identifier");
        }
        receiver_types_add(ctx, t, cbm_find_child_by_kind(node, "identifier"), type);
        return;
    }
    if (ctx->language == CBM_LANG_FORTRAN
            ? strcmp(kind, "variable_declaration") != 0
            : strcmp(kind, "declaration") != 0 && strcmp(kind, "parameter_declaration") != 0) {
        return;
    }
    type = ts_node_child_by_field_name(node, TS_FIELD("type"));
    if (ctx->language == CBM_LANG_FORTRAN && !ts_node_is_null(type)) {
        type = ts_node_child_by_field_name(type, TS_FIELD("name"));
    }
    if (ts_node_is_null(type) ||
        strcmp(ts_node_type(type),
               ctx->language == CBM_LANG_FORTRAN ? "type_name" : "type_identifier") != 0) {
        return;
    }
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    for (bool more = ts_tree_cursor_goto_first_child(&cursor); more;
         more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        const char *field = ts_tree_cursor_current_field_name(&cursor);
        if (field && strcmp(field, "declarator") == 0) {
            receiver_types_add(ctx, t, receiver_declared_name(ts_tree_cursor_current_node(&cursor)),
                               type);
        }
    }
    ts_tree_cursor_delete(&cursor);
}

/* Whether `node` starts a function whose receivers have a table of their own:
 * Dart's function bodies, and the functions and procedures of the others. */
static bool receiver_scope_boundary(const CBMExtractCtx *ctx, TSNode node) {
    static const char *const functions[] = {"function_definition", "method_definition", "function",
                                            "subroutine",          "module_procedure",  NULL};
    const char *kind = ts_node_type(node);
    if (ctx->language == CBM_LANG_DART) {
        return strcmp(kind, "function_body") == 0;
    }
    for (int i = 0; functions[i]; i++) {
        if (strcmp(kind, functions[i]) == 0) {
            return true;
        }
    }
    return false;
}

static int receiver_type_cmp(const void *a, const void *b) {
    return strcmp(((const receiver_type_t *)a)->name, ((const receiver_type_t *)b)->name);
}

/* The type `name` has in `t`: NULL when it has none, or two. */
static const char *receiver_table_type(const receiver_types_t *t, const char *name) {
    int lo = 0;
    int hi = t ? t->count : 0;
    while (lo < hi) {
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_RECEIVER_LOOKUP_STEPS, 1);
        int mid = lo + (hi - lo) / 2;
        if (strcmp(t->items[mid].name, name) < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    const char *found = NULL;
    for (int i = lo; t && i < t->count && strcmp(t->items[i].name, name) == 0; i++) {
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_RECEIVER_LOOKUP_STEPS, 1);
        if (found && strcmp(found, t->items[i].type) != 0) {
            return NULL;
        }
        found = t->items[i].type;
    }
    return found;
}

/* The table of `scope`, a function around the call at `position`. Tables of
 * functions that end before `position` are done with. */
static receiver_types_t *receiver_types_for(CBMExtractCtx *ctx, TSNode scope, uint32_t position) {
    receiver_type_stack_t *s = ctx->receiver_types;
    if (!s) {
        s = cbm_arena_alloc(ctx->arena, sizeof(*s));
        if (!s) {
            return NULL;
        }
        memset(s, 0, sizeof(*s));
        ctx->receiver_types = s;
    }
    while (s->count > 0 && ts_node_end_byte(s->items[s->count - SKIP_ONE].scope) <= position) {
        s->count--;
    }
    for (int i = s->count - SKIP_ONE; i >= 0; i--) {
        if (ts_node_eq(s->items[i].scope, scope)) {
            return &s->items[i];
        }
    }
    if (s->count >= s->cap) {
        int want = s->cap ? s->cap * 2 : 8;
        receiver_types_t *grown = cbm_arena_alloc(ctx->arena, (size_t)want * sizeof(*grown));
        if (!grown) {
            return NULL;
        }
        if (s->count) {
            memcpy(grown, s->items, (size_t)s->count * sizeof(*grown));
        }
        s->items = grown;
        s->cap = want;
    }
    receiver_types_t *t = &s->items[s->count++];
    memset(t, 0, sizeof(*t));
    t->scope = scope;
    TSTreeCursor cursor = ts_tree_cursor_new(scope);
    for (bool more = true; more;) {
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_RECEIVER_TABLE_STEPS, 1);
        TSNode here = ts_tree_cursor_current_node(&cursor);
        receiver_types_visit(ctx, t, here);
        /* a nested function's variables are its own table's */
        bool nested = !ts_node_eq(here, scope) && receiver_scope_boundary(ctx, here);
        if (!nested && ts_tree_cursor_goto_first_child(&cursor)) {
            continue;
        }
        while (!ts_tree_cursor_goto_next_sibling(&cursor)) {
            if (!ts_tree_cursor_goto_parent(&cursor)) {
                more = false;
                break;
            }
        }
    }
    ts_tree_cursor_delete(&cursor);
    if (t->count > 1) {
        qsort(t->items, (size_t)t->count, sizeof(*t->items), receiver_type_cmp);
    }
    return t;
}

/* The declared type of `receiver` in the function around it, or NULL. A name
 * declared twice with different types has none. */
static const char *receiver_declared_type(CBMExtractCtx *ctx, TSNode receiver) {
    TSNode scope = ts_node_parent(receiver);
    while (!ts_node_is_null(scope) && !receiver_scope_boundary(ctx, scope)) {
        scope = ts_node_parent(scope);
    }
    const char *name = receiver_key(ctx->arena, ctx->language, receiver, ctx->source);
    receiver_types_t *t = ts_node_is_null(scope) || !name
                              ? NULL
                              : receiver_types_for(ctx, scope, ts_node_start_byte(receiver));
    return t ? receiver_table_type(t, name) : NULL;
}

/* Dart keeps a function's parameters in the signature before its body. */
static const char *dart_receiver_type(CBMExtractCtx *ctx, TSNode receiver) {
    const char *type = receiver_declared_type(ctx, receiver);
    TSNode body = ts_node_parent(receiver);
    while (!ts_node_is_null(body) && strcmp(ts_node_type(body), "function_body") != 0) {
        body = ts_node_parent(body);
    }
    TSNode signature = ts_node_is_null(body) ? body : ts_node_prev_named_sibling(body);
    if (type || ts_node_is_null(signature)) {
        return type;
    }
    const char *name = cbm_node_text(ctx->arena, receiver, ctx->source);
    receiver_types_t *t =
        name ? receiver_types_for(ctx, signature, ts_node_start_byte(receiver)) : NULL;
    return t ? receiver_table_type(t, name) : NULL;
}

/* Fortran: which procedure a binding of a type runs, `procedure :: area =>
 * circle_area`, for the types this file defines; one table per file, built
 * when the first `%` call asks. */
typedef struct {
    const char *type;
    const char *binding;
    const char *target;
    uint32_t unit; /* start of the module or program that defines the type */
} fortran_binding_t;

typedef struct {
    fortran_binding_t *items;
    int count;
    int cap;
} fortran_bindings_t;

static int fortran_binding_cmp(const void *a, const void *b) {
    const fortran_binding_t *x = a;
    const fortran_binding_t *y = b;
    int c = strcmp(x->type, y->type);
    c = c ? c : strcmp(x->binding, y->binding);
    return c ? c : (x->unit > y->unit) - (x->unit < y->unit);
}

static void fortran_bindings_add(CBMExtractCtx *ctx, fortran_bindings_t *t, fortran_binding_t b) {
    if (t->count == t->cap) {
        int want = t->cap ? t->cap * 2 : CBM_SZ_64;
        fortran_binding_t *grown = cbm_arena_alloc(ctx->arena, (size_t)want * sizeof(*grown));
        if (!grown) {
            return;
        }
        if (t->count) {
            memcpy(grown, t->items, (size_t)t->count * sizeof(*grown));
        }
        t->items = grown;
        t->cap = want;
    }
    t->items[t->count++] = b;
}

/* The bindings of one derived type definition. */
static void fortran_bindings_of_type(CBMExtractCtx *ctx, fortran_bindings_t *t, TSNode definition,
                                     uint32_t unit) {
    TSNode statement = cbm_find_child_by_kind(definition, "derived_type_statement");
    const char *type =
        ts_node_is_null(statement)
            ? NULL
            : receiver_key(ctx->arena, ctx->language,
                           cbm_find_child_by_kind(statement, "type_name"), ctx->source);
    TSNode procedures = cbm_find_child_by_kind(definition, "derived_type_procedures");
    if (!type || ts_node_is_null(procedures)) {
        return;
    }
    /* cursors: ts_node_named_child(node, i) counts from the first child */
    TSTreeCursor statements = ts_tree_cursor_new(procedures);
    for (bool more = ts_tree_cursor_goto_first_child(&statements); more;
         more = ts_tree_cursor_goto_next_sibling(&statements)) {
        TSNode procedure = ts_tree_cursor_current_node(&statements);
        if (strcmp(ts_node_type(procedure), "procedure_statement") != 0) {
            continue;
        }
        TSTreeCursor bindings = ts_tree_cursor_new(procedure);
        for (bool next = ts_tree_cursor_goto_first_child(&bindings); next;
             next = ts_tree_cursor_goto_next_sibling(&bindings)) {
            cbm_resolve_stats_add(CBM_RESOLVE_STAT_FORTRAN_BINDING_STEPS, 1);
            TSNode bound = ts_tree_cursor_current_node(&bindings);
            if (!ts_node_is_named(bound)) {
                continue;
            }
            TSNode name = cbm_find_child_by_kind(bound, "binding_name");
            TSNode target = cbm_find_child_by_kind(bound, "method_name");
            if (ts_node_is_null(name)) {
                name = bound; /* `procedure :: area` runs `area` */
                target = bound;
            }
            const char *key = receiver_key(ctx->arena, ctx->language, name, ctx->source);
            const char *text =
                ts_node_is_null(target) ? NULL : cbm_node_text(ctx->arena, target, ctx->source);
            if (key && text) {
                fortran_bindings_add(ctx, t, (fortran_binding_t){type, key, text, unit});
            }
        }
        ts_tree_cursor_delete(&bindings);
    }
    ts_tree_cursor_delete(&statements);
}

static fortran_bindings_t *fortran_bindings_of_file(CBMExtractCtx *ctx, TSNode root) {
    if (ctx->fortran_bindings) {
        return ctx->fortran_bindings;
    }
    fortran_bindings_t *t = cbm_arena_alloc(ctx->arena, sizeof(*t));
    if (!t) {
        return NULL;
    }
    memset(t, 0, sizeof(*t));
    ctx->fortran_bindings = t;
    TSTreeCursor units = ts_tree_cursor_new(root);
    for (bool more = ts_tree_cursor_goto_first_child(&units); more;
         more = ts_tree_cursor_goto_next_sibling(&units)) {
        TSNode unit = ts_tree_cursor_current_node(&units);
        TSTreeCursor children = ts_tree_cursor_new(unit);
        for (bool next = ts_tree_cursor_goto_first_child(&children); next;
             next = ts_tree_cursor_goto_next_sibling(&children)) {
            cbm_resolve_stats_add(CBM_RESOLVE_STAT_FORTRAN_BINDING_STEPS, 1);
            TSNode child = ts_tree_cursor_current_node(&children);
            if (strcmp(ts_node_type(child), "derived_type_definition") == 0) {
                fortran_bindings_of_type(ctx, t, child, ts_node_start_byte(unit));
            }
        }
        ts_tree_cursor_delete(&children);
    }
    ts_tree_cursor_delete(&units);
    if (t->count > 1) {
        qsort(t->items, (size_t)t->count, sizeof(*t->items), fortran_binding_cmp);
    }
    return t;
}

/* Fortran: the procedure that `binding` of `type` runs, when the module or
 * program around the call defines the type. */
static const char *fortran_bound_procedure(CBMExtractCtx *ctx, TSNode node, const char *type,
                                           const char *binding) {
    TSNode unit = node;
    TSNode root = ts_node_parent(node);
    while (!ts_node_is_null(root) && strcmp(ts_node_type(root), "translation_unit") != 0) {
        unit = root;
        root = ts_node_parent(root);
    }
    fortran_bindings_t *t = ts_node_is_null(root) ? NULL : fortran_bindings_of_file(ctx, root);
    fortran_binding_t want = {type, binding, NULL, ts_node_start_byte(unit)};
    int lo = 0;
    int hi = t ? t->count : 0;
    while (lo < hi) {
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_FORTRAN_BINDING_STEPS, 1);
        int mid = lo + (hi - lo) / 2;
        if (fortran_binding_cmp(&t->items[mid], &want) < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return t && lo < t->count && fortran_binding_cmp(&t->items[lo], &want) == 0
               ? t->items[lo].target
               : NULL;
}

static const char *typed_callee(CBMExtractCtx *ctx, TSNode node, const char *callee, bool *typed) {
    const char *kind = ts_node_type(node);
    if (ctx->language == CBM_LANG_OBJC && callee && strcmp(kind, "message_expression") == 0) {
        TSNode receiver = ts_node_child_by_field_name(node, TS_FIELD("receiver"));
        if (ts_node_is_null(receiver) || strcmp(ts_node_type(receiver), "identifier") != 0) {
            return callee;
        }
        const char *type = receiver_declared_type(ctx, receiver);
        const char *name = cbm_node_text(ctx->arena, receiver, ctx->source);
        if (!type && name && isupper((unsigned char)name[0])) {
            type = name; /* `[Circle make]` */
        }
        if (!type && name && strcmp(name, "self") == 0) {
            TSNode owner = ts_node_parent(node);
            while (!ts_node_is_null(owner) &&
                   strcmp(ts_node_type(owner), "class_implementation") != 0) {
                owner = ts_node_parent(owner);
            }
            TSNode own =
                ts_node_is_null(owner) ? owner : cbm_find_child_by_kind(owner, "identifier");
            type = ts_node_is_null(own) ? NULL : cbm_node_text(ctx->arena, own, ctx->source);
        }
        TSNode method = ts_node_child_by_field_name(node, TS_FIELD("method"));
        *typed = type && !ts_node_is_null(method);
        return *typed ? cbm_arena_sprintf(ctx->arena, "%s.%s", type,
                                          cbm_node_text(ctx->arena, method, ctx->source))
                      : callee;
    }
    /* `s.area()`: identifier, selector `.area`, selector `()` */
    if (ctx->language == CBM_LANG_DART && !callee && strcmp(kind, "selector") == 0 &&
        dart_selector_has_arguments(node)) {
        TSNode member = ts_node_prev_named_sibling(node);
        TSNode receiver = ts_node_is_null(member) ? member : ts_node_prev_named_sibling(member);
        TSNode access = ts_node_is_null(member)
                            ? member
                            : cbm_find_child_by_kind(member, "unconditional_assignable_selector");
        TSNode name =
            ts_node_is_null(access) ? access : cbm_find_child_by_kind(access, "identifier");
        if (ts_node_is_null(name) || ts_node_is_null(receiver) ||
            strcmp(ts_node_type(receiver), "identifier") != 0) {
            return callee;
        }
        const char *type = dart_receiver_type(ctx, receiver);
        *typed = type != NULL;
        return type ? cbm_arena_sprintf(ctx->arena, "%s.%s", type,
                                        cbm_node_text(ctx->arena, name, ctx->source))
                    : callee;
    }
    if (ctx->language == CBM_LANG_FORTRAN) {
        TSNode member = cbm_find_child_by_kind(node, "derived_type_member_expression");
        TSNode receiver =
            ts_node_is_null(member) ? member : cbm_find_child_by_kind(member, "identifier");
        TSNode binding =
            ts_node_is_null(member) ? member : cbm_find_child_by_kind(member, "type_member");
        if (ts_node_is_null(receiver) || ts_node_is_null(binding)) {
            return callee;
        }
        const char *type = receiver_declared_type(ctx, receiver);
        const char *key = receiver_key(ctx->arena, ctx->language, binding, ctx->source);
        const char *target = type && key ? fortran_bound_procedure(ctx, node, type, key) : NULL;
        return target ? target : callee;
    }
    return callee;
}

/* The next node down the receivers of a C# member, call or index, or a null node. */
static TSNode csharp_receiver_step(TSNode node) {
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "conditional_access_expression") == 0) {
        return cbm_csharp_null_conditional_receiver(node);
    }
    if (strcmp(kind, "invocation_expression") == 0) {
        return ts_node_child_by_field_name(node, TS_FIELD("function"));
    }
    if (strcmp(kind, "member_access_expression") == 0 ||
        strcmp(kind, "element_access_expression") == 0) {
        return ts_node_child_by_field_name(node, TS_FIELD("expression"));
    }
    if (strcmp(kind, "postfix_unary_expression") == 0 && ts_node_named_child_count(node) > 0) {
        return ts_node_named_child(node, 0); /* `n?.Next!` */
    }
    return (TSNode){0};
}

/* Where the `?` of `func` and of the receivers in it stand, last one first, and where the
 * first receiver begins. The walk meets the longest call of a chain first; the others
 * begin at the same byte, reach over that receiver and find theirs in its list. */
static void csharp_find_marks(CBMExtractCtx *ctx, WalkState *state, TSNode func) {
    uint32_t start = ts_node_start_byte(func);
    uint32_t end = ts_node_end_byte(func);
    if (state->cs_chain_start == start && end <= state->cs_chain_end &&
        end > state->cs_chain_receiver) {
        return;
    }
    state->cs_chain_start = start;
    state->cs_chain_end = end;
    state->cs_mark_count = 0;
    for (TSNode at = func; !ts_node_is_null(at); at = csharp_receiver_step(at)) {
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_LOOKUP_PROBES, SKIP_ONE);
        state->cs_chain_receiver = ts_node_start_byte(at);
        if (strcmp(ts_node_type(at), "conditional_access_expression") != 0) {
            continue;
        }
        /* among its own children: a sibling is looked up from the root of the file */
        TSNode mark = cbm_find_child_by_kind(at, "?");
        if (ts_node_is_null(mark)) {
            continue;
        }
        if (state->cs_mark_count == state->cs_mark_cap) {
            int cap = state->cs_mark_cap ? state->cs_mark_cap * 2 : 16;
            uint32_t *grown = cbm_arena_alloc(ctx->arena, (size_t)cap * sizeof(*grown));
            if (!grown) {
                return;
            }
            if (state->cs_mark_count) {
                memcpy(grown, state->cs_marks, (size_t)state->cs_mark_count * sizeof(*grown));
            }
            state->cs_marks = grown;
            state->cs_mark_cap = cap;
        }
        state->cs_marks[state->cs_mark_count++] = ts_node_start_byte(mark);
    }
}

/* Where the callee text of `func` ends: for `n?.Get<int>` after `Get`, the method's name. */
static uint32_t csharp_callee_end(TSNode func) {
    TSNode name = strcmp(ts_node_type(func), "conditional_access_expression") == 0
                      ? csharp_bound_name(func)
                      : (TSNode){0};
    if (!ts_node_is_null(name) && strcmp(ts_node_type(name), "generic_name") == 0 &&
        ts_node_named_child_count(name) > 0) {
        return ts_node_end_byte(ts_node_named_child(name, 0));
    }
    return ts_node_end_byte(func);
}

/* The callee text of a C# member call, written as if no receiver could be null: `n?.Next?.Run`
 * is `n.Next.Run`. Both call the same method, and who reads the text finds the receiver
 * in it. Only the `?` of the receivers go, not those in an argument, and an operator
 * before the first receiver is no part of it. */
static const char *csharp_plain_callee(CBMExtractCtx *ctx, WalkState *state, TSNode call,
                                       const char *callee) {
    TSNode func = ctx->language == CBM_LANG_CSHARP && callee
                      ? unwrap_await_callee(ts_node_child_by_field_name(call, TS_FIELD("function")))
                      : (TSNode){0};
    if (ts_node_is_null(func) || ts_node_is_null(csharp_bound_name(func))) {
        return callee;
    }
    uint32_t from = ts_node_start_byte(func);
    if (!memchr(ctx->source + from, '?', ts_node_end_byte(func) - from)) {
        return cbm_node_text(ctx->arena, func, ctx->source);
    }
    csharp_find_marks(ctx, state, func);
    if (state->cs_mark_count == 0) {
        return cbm_node_text(ctx->arena, func, ctx->source); /* every `?` is in an argument */
    }
    from = state->cs_chain_receiver;
    uint32_t end = csharp_callee_end(func);
    int first = 0; /* the first of the chain's marks that this link has, too */
    for (int past = state->cs_mark_count; first < past;) {
        int middle = first + (past - first) / 2;
        if (state->cs_marks[middle] >= end) {
            first = middle + 1;
        } else {
            past = middle;
        }
    }
    char *text = cbm_arena_alloc(ctx->arena, (size_t)(end - from) + 1);
    if (!text) {
        return callee;
    }
    char *to = text;
    uint32_t at = from;
    for (int i = state->cs_mark_count - 1; i >= first; i--) {
        uint32_t mark = state->cs_marks[i];
        memcpy(to, ctx->source + at, mark - at);
        to += mark - at;
        at = mark + 1;
    }
    memcpy(to, ctx->source + at, end - at);
    to[end - at] = '\0';
    return text;
}

// Produce the textual callee and the AST occurrence from one operation. The
// generic fallback retains the former field/terminal behavior, while grammars
// whose extractor uses a sibling, a special field, or a synthetic literal are
// selected explicitly above. This prevents the descriptor from independently
// guessing that the first named child is the callee (often an argument).
static CBMPrimaryCalleeSelection select_primary_callee(CBMExtractCtx *ctx, TSNode node,
                                                       WalkState *state) {
    CBMPrimaryCalleeSelection selection = {0};
    selection.name = extract_callee_name(ctx->arena, node, ctx->source, ctx->language);
    selection.name = resolve_objectscript_callee(ctx, node, state, selection.name);
    selection.name = resolve_swift_delegating_init(ctx, state, selection.name);
    selection.name = typed_callee(ctx, node, selection.name, &selection.typed_receiver);
    selection.name = csharp_plain_callee(ctx, state, node, selection.name);
    if (!selection.name || !selection.name[0]) {
        return selection;
    }

    const char *site_kind = ts_node_type(node);
    bool scala_named_infix =
        ctx->language == CBM_LANG_SCALA && strcmp(site_kind, "infix_expression") == 0;
    if (!scala_named_infix && (strstr(site_kind, "binary") || strstr(site_kind, "infix"))) {
        return selection;
    }

    TSNode callee_node = ctx->language == CBM_LANG_SWIFT ? swift_call_base(node) : node;
    selection.expr = language_specific_callee_expr(ctx->language, callee_node, ctx->source);
    selection.expr = unwrap_await_callee(selection.expr);
    if (is_dynamic_callee_expr(ctx, selection.expr)) {
        selection.expr = (TSNode){0};
        return selection;
    }
    selection.leaf = language_specific_callee_leaf(ctx->language, selection.expr, ctx);
    return selection;
}

static bool primary_callee_name_is_allowed(const CBMExtractCtx *ctx,
                                           const CBMPrimaryCalleeSelection *callee) {
    if (!callee->name || !callee->name[0]) {
        return false;
    }
    if (!cbm_is_keyword(callee->name, ctx->language) ||
        cbm_is_resolvable_builtin(callee->name, ctx->language)) {
        return true;
    }
    /* CSS function names occupy a grammar-proven callable role. Generic keyword
     * vocabulary includes `var`, but that must not erase `var(...)`. */
    return ctx->language == CBM_LANG_CSS && !ts_node_is_null(callee->expr) &&
           strcmp(ts_node_type(callee->expr), "function_name") == 0;
}

static bool php_callable_reference_has_dynamic_member_name(TSNode call, TSNode callee_expr) {
    if (ts_node_is_null(callee_expr)) {
        return false;
    }

    const char *call_kind = ts_node_type(call);
    if (strcmp(call_kind, "member_call_expression") != 0 &&
        strcmp(call_kind, "nullsafe_member_call_expression") != 0 &&
        strcmp(call_kind, "scoped_call_expression") != 0) {
        return false;
    }

    const char *callee_kind = ts_node_type(callee_expr);
    return strcmp(callee_kind, "variable_name") == 0 ||
           strcmp(callee_kind, "dynamic_variable_name") == 0;
}

/* A callable-reference token inside a branch expression names a possible value,
 * not one statically selected value at that occurrence. Do not consume its leaf
 * as explicit CALL_REFERENCE syntax; the usage walker will retain each named
 * alternative as ordinary USAGE. */
static bool callable_reference_is_branch_alternative(TSNode reference) {
    for (TSNode parent = ts_node_parent(reference); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "ternary_expression") == 0 ||
            strcmp(kind, "conditional_expression") == 0 || strcmp(kind, "if_expression") == 0) {
            return true;
        }
        if (strcmp(kind, "arguments") == 0 || strcmp(kind, "argument_list") == 0 ||
            strcmp(kind, "assignment_expression") == 0 || strcmp(kind, "assignment") == 0 ||
            strcmp(kind, "variable_declarator") == 0) {
            return false;
        }
    }
    return false;
}

static CBMInvocationDescriptor describe_callable_reference(CBMExtractCtx *ctx, TSNode node) {
    CBMInvocationDescriptor descriptor = {0};
    descriptor.kind = CBM_INVOCATION_CALLABLE_REFERENCE;
    descriptor.site = node;

    if (callable_reference_is_branch_alternative(node)) {
        return descriptor;
    }

    uint32_t count = ts_node_named_child_count(node);
    if (ctx->language == CBM_LANG_JAVA && count > 0) {
        // In `Type::new`, `new` is an unnamed token, so the referenced
        // constructor is represented by the left-hand type. For ordinary
        // method references, the final named child is the referenced method.
        descriptor.callee_expr =
            ts_node_named_child(node, node_has_token(node, "new") ? 0 : count - 1);
    } else if (ctx->language == CBM_LANG_KOTLIN && count > 0) {
        descriptor.callee_expr = ts_node_named_child(node, count - 1);
    } else if (ctx->language == CBM_LANG_PHP) {
        descriptor.callee_expr = primary_callee_expr(node);
        /* `$obj->$method(...)` and its nullsafe/static equivalents evaluate the
         * member-name variable; the syntax alone does not prove a callable
         * target. Leave the terminal unconsumed so the usage pass records it as
         * an ordinary value instead of a CALL_REFERENCE. A bare typed
         * `$handler(...)` remains eligible for PHP-LSP `__invoke` resolution. */
        if (php_callable_reference_has_dynamic_member_name(node, descriptor.callee_expr)) {
            descriptor.callee_expr = (TSNode){0};
            return descriptor;
        }
    }

    if (is_dynamic_callee_expr(ctx, descriptor.callee_expr)) {
        descriptor.callee_expr = (TSNode){0};
        return descriptor;
    }
    descriptor.callee_leaf = terminal_callee_leaf(ctx, descriptor.callee_expr);
    TSNode name_node =
        !ts_node_is_null(descriptor.callee_leaf) ? descriptor.callee_leaf : descriptor.callee_expr;
    if (!ts_node_is_null(name_node)) {
        descriptor.callee_name = cbm_node_text(ctx->arena, name_node, ctx->source);
    }
    return descriptor;
}

static CBMInvocationDescriptor describe_emitted_primary_call(
    TSNode node, const CBMPrimaryCalleeSelection *callee) {
    CBMInvocationDescriptor descriptor = {0};
    descriptor.kind = CBM_INVOCATION_PRIMARY;
    descriptor.site = node;
    descriptor.callee_name = callee->name;
    descriptor.raw_call_emitted = true;
    descriptor.callee_expr = callee->expr;
    descriptor.callee_leaf = callee->leaf;
    return descriptor;
}

/* #1128: the node that roots a JS/TS member receiver (`a` in `a.b.c()`). The
 * walk is over this one callee's own member chain, so it stays linear in the
 * file; a chain rooted in a call result stops at that call. */
static TSNode js_receiver_root(TSNode obj) {
    while (!ts_node_is_null(obj) && strcmp(ts_node_type(obj), "member_expression") == 0) {
        obj = ts_node_child_by_field_name(obj, TS_FIELD("object"));
    }
    return obj;
}

static const uint32_t NS_ALIAS_FNV_OFFSET = 2166136261U;
static const uint32_t NS_ALIAS_FNV_PRIME = 16777619U;
static const uint32_t NS_ALIAS_HASH_NONZERO = 1U;
static const uint32_t NS_ALIAS_PROBE_STEP = 1U;

enum {
    NS_ALIAS_EMPTY_HEAD = -1,
    NS_ALIAS_LOAD_NUM = 7,
    NS_ALIAS_LOAD_DEN = 10,
    NS_ALIAS_GROW_FACTOR = 2,
    NS_ALIAS_PENDING_BUF = 24,
    NS_ALIAS_TARGET_MAX = 1024, /* bytes; longer than any namespace name in real code */
};

static uint32_t ns_alias_hash_n(const char *s, size_t len) {
    uint32_t h = NS_ALIAS_FNV_OFFSET;
    for (size_t i = 0; i < len; i++) {
        h = (h ^ (unsigned char)s[i]) * NS_ALIAS_FNV_PRIME;
    }
    return h ? h : NS_ALIAS_HASH_NONZERO; /* 0 marks an empty slot */
}

static size_t ns_alias_prefix_len(const char *name) {
    const char *sep = strstr(name, "::");
    return sep ? (size_t)(sep - name) : strlen(name);
}

static int ns_alias_find_slot_index(const CBMNsAliasSlot *slots, int capacity, const char *name,
                                    size_t len, uint32_t hash) {
    uint32_t mask = (uint32_t)(capacity - SKIP_ONE);
    uint32_t idx = hash & mask;
    for (;;) {
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_LOOKUP_PROBES, SKIP_ONE);
        const CBMNsAliasSlot *slot = &slots[idx];
        if (slot->hash == 0) {
            return (int)idx;
        }
        if (slot->hash == hash && slot->name_len == len && memcmp(slot->name, name, len) == 0) {
            return (int)idx;
        }
        idx = (idx + NS_ALIAS_PROBE_STEP) & mask;
    }
}

static void ns_alias_rebuild_slots(WalkState *state, CBMNsAliasSlot *slots, int capacity) {
    memset(slots, 0, (size_t)capacity * sizeof(*slots));
    state->ns_alias_slots = slots;
    state->ns_alias_slot_capacity = capacity;
    state->ns_alias_slot_used = 0;
    for (int i = 0; i < state->ns_alias_count; i++) {
        CBMNsAlias *entry = &state->ns_aliases[i];
        int slot_idx =
            ns_alias_find_slot_index(slots, capacity, entry->name, entry->name_len, entry->hash);
        CBMNsAliasSlot *slot = &slots[slot_idx];
        if (slot->hash == 0) {
            slot->hash = entry->hash;
            slot->name = entry->name;
            slot->name_len = entry->name_len;
            slot->head = NS_ALIAS_EMPTY_HEAD;
            state->ns_alias_slot_used++;
        }
        entry->prev_for_name = slot->head;
        slot->head = i;
    }
}

/* Pre-order walk visits nodes with non-decreasing start bytes, and nested
 * scopes have non-increasing end bytes, so expired aliases sit at the top of
 * the stack and unwind in LIFO order. */
static void ns_alias_prune(WalkState *state, uint32_t at) {
    while (state->ns_alias_count > 0) {
        int top = state->ns_alias_count - SKIP_ONE;
        const CBMNsAlias *entry = &state->ns_aliases[top];
        if (at < entry->scope_end) {
            break;
        }
        int slot_idx =
            ns_alias_find_slot_index(state->ns_alias_slots, state->ns_alias_slot_capacity,
                                     entry->name, entry->name_len, entry->hash);
        CBMNsAliasSlot *slot = &state->ns_alias_slots[slot_idx];
        if (slot->hash != 0 && slot->head == top) {
            slot->head = entry->prev_for_name;
        }
        state->ns_alias_count--;
    }
}

static bool ns_alias_ensure_slot_capacity(WalkState *state) {
    if ((size_t)(state->ns_alias_slot_used + SKIP_ONE) * NS_ALIAS_LOAD_DEN <
        (size_t)state->ns_alias_slot_capacity * NS_ALIAS_LOAD_NUM) {
        return true;
    }
    int new_cap = 0;
    CBMNsAliasSlot *grown = NULL;
    if (state->ns_alias_slot_capacity <= INT_MAX / NS_ALIAS_GROW_FACTOR) {
        new_cap = state->ns_alias_slot_capacity * NS_ALIAS_GROW_FACTOR;
        if ((size_t)new_cap <= SIZE_MAX / sizeof(*grown)) {
            grown = (CBMNsAliasSlot *)cbm_alloc(CBM_MEM_CLASS_EXTRACT,
                                                (size_t)new_cap * sizeof(*grown));
        }
    }
    if (!grown) {
        char pending[NS_ALIAS_PENDING_BUF];
        snprintf(pending, sizeof(pending), "%d", state->ns_alias_count + SKIP_ONE);
        cbm_log_error("extract.walk_stack_alloc_failed", "walker", "cpp_ns_alias_slots", "pending",
                      pending);
        return false;
    }
    CBMNsAliasSlot *old = state->ns_alias_slots;
    ns_alias_rebuild_slots(state, grown, new_cap);
    if (old != state->inline_ns_alias_slots) {
        cbm_free(CBM_MEM_CLASS_EXTRACT, old);
    }
    return true;
}

static bool ns_alias_target_kind(const char *kind) {
    return strcmp(kind, "namespace_identifier") == 0 ||
           strcmp(kind, "nested_namespace_specifier") == 0 || strcmp(kind, "identifier") == 0;
}

/* Read `namespace <name> = <target>;` via field + cursor so inline comments
 * (named extras in cpp/cuda) or error-recovered trailing tokens cannot displace
 * the alias name or corrupt its target. */
static bool ns_alias_read_parts(const CBMExtractCtx *ctx, CBMArena *scratch, TSNode node,
                                const char **out_alias, const char **out_target) {
    TSNode name_node = ts_node_child_by_field_name(node, TS_FIELD("name"));
    if (ts_node_is_null(name_node) || !ns_alias_target_kind(ts_node_type(name_node))) {
        return false;
    }
    TSNode target_node = {0};
    TSTreeCursor cur = ts_tree_cursor_new(node);
    if (ts_tree_cursor_goto_first_child(&cur)) {
        bool past_name = false;
        do {
            TSNode child = ts_tree_cursor_current_node(&cur);
            if (!past_name) {
                past_name = ts_node_eq(child, name_node);
                continue;
            }
            if (ts_node_is_named(child) && ns_alias_target_kind(ts_node_type(child))) {
                target_node = child;
                break;
            }
        } while (ts_tree_cursor_goto_next_sibling(&cur));
    }
    ts_tree_cursor_delete(&cur);
    if (ts_node_is_null(target_node)) {
        return false;
    }
    const char *alias = cbm_node_text(scratch, name_node, ctx->source);
    const char *target = cbm_node_text(scratch, target_node, ctx->source);
    if (!alias || !alias[0] || !target || !target[0] || strstr(alias, "::") != NULL) {
        return false;
    }
    *out_alias = alias;
    *out_target = target;
    return true;
}

static void ns_alias_push(CBMExtractCtx *ctx, WalkState *state, TSNode node) {
    if (!state->ns_aliases || !state->ns_alias_slots || state->ns_alias_slot_capacity <= 0) {
        return;
    }
    CBMArena *scratch = ctx->scratch ? ctx->scratch : ctx->arena;
    const char *alias = NULL;
    const char *target = NULL;
    if (!ns_alias_read_parts(ctx, scratch, node, &alias, &target)) {
        return;
    }
    size_t name_len = strlen(alias);
    if (name_len > UINT32_MAX || state->ns_alias_count >= INT_MAX) {
        return;
    }
    uint32_t at = ts_node_start_byte(node);
    ns_alias_prune(state, at);
    /* Expand target against active aliases before inserting `alias`, so
     * self-shadowing (`namespace a = a::sub;`) reads the outer binding. */
    const char *expanded_target = cbm_ns_alias_expand(state, scratch, target, at);
    /* `namespace a = a::b;` again and again makes each target longer than the one
     * before: past the limit the target stays as written. */
    if (expanded_target && strlen(expanded_target) > NS_ALIAS_TARGET_MAX) {
        expanded_target = target;
    }
    if (!cbm_walk_stack_reserve((void **)&state->ns_aliases, &state->ns_alias_capacity,
                                state->ns_alias_count + SKIP_ONE, sizeof(CBMNsAlias),
                                state->inline_ns_aliases, "cpp_ns_alias")) {
        return;
    }
    if (!ns_alias_ensure_slot_capacity(state)) {
        return;
    }
    uint32_t hash = ns_alias_hash_n(alias, name_len);
    TSNode scope = ts_node_parent(node);
    uint32_t scope_end = ts_node_is_null(scope) ? UINT32_MAX : ts_node_end_byte(scope);
    int slot_idx = ns_alias_find_slot_index(state->ns_alias_slots, state->ns_alias_slot_capacity,
                                            alias, name_len, hash);
    CBMNsAliasSlot *slot = &state->ns_alias_slots[slot_idx];
    if (slot->hash == 0) {
        slot->hash = hash;
        slot->name = alias;
        slot->name_len = (uint32_t)name_len;
        slot->head = NS_ALIAS_EMPTY_HEAD;
        state->ns_alias_slot_used++;
    }
    int idx = state->ns_alias_count++;
    state->ns_aliases[idx].name = alias;
    state->ns_aliases[idx].target = expanded_target;
    state->ns_aliases[idx].name_len = (uint32_t)name_len;
    state->ns_aliases[idx].scope_end = scope_end;
    state->ns_aliases[idx].hash = hash;
    state->ns_aliases[idx].prev_for_name = slot->head;
    slot->head = idx;
}

void cbm_ns_alias_release(WalkState *state) {
    if (!state) {
        return;
    }
    if (state->ns_aliases && state->ns_aliases != state->inline_ns_aliases) {
        cbm_walk_stack_release(state->ns_aliases, state->inline_ns_aliases);
    }
    state->ns_aliases = state->inline_ns_aliases;
    state->ns_alias_capacity = CBM_NS_ALIAS_INLINE;
    if (state->ns_alias_slots && state->ns_alias_slots != state->inline_ns_alias_slots) {
        cbm_free(CBM_MEM_CLASS_EXTRACT, state->ns_alias_slots);
    }
    memset(state->inline_ns_alias_slots, 0, sizeof(state->inline_ns_alias_slots));
    state->ns_alias_slots = state->inline_ns_alias_slots;
    state->ns_alias_slot_capacity = CBM_NS_ALIAS_SLOT_INLINE;
    state->ns_alias_count = 0;
    state->ns_alias_slot_used = 0;
}

const char *cbm_ns_alias_expand(const WalkState *state, CBMArena *arena, const char *name,
                                uint32_t at) {
    if (!state || !name || !name[0] || state->ns_alias_count == 0 || !state->ns_aliases ||
        !state->ns_alias_slots || state->ns_alias_slot_capacity <= 0) {
        return name;
    }
    size_t prefix_len = ns_alias_prefix_len(name);
    if (prefix_len == 0) {
        return name;
    }
    uint32_t hash = ns_alias_hash_n(name, prefix_len);
    int slot_idx = ns_alias_find_slot_index(state->ns_alias_slots, state->ns_alias_slot_capacity,
                                            name, prefix_len, hash);
    const CBMNsAliasSlot *slot = &state->ns_alias_slots[slot_idx];
    if (slot->hash == 0) {
        return name;
    }
    for (int idx = slot->head; idx >= 0; idx = state->ns_aliases[idx].prev_for_name) {
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_LOOKUP_PROBES, SKIP_ONE);
        const CBMNsAlias *entry = &state->ns_aliases[idx];
        if (at < entry->scope_end) {
            const char *expanded =
                cbm_arena_sprintf(arena, "%s%s", entry->target, name + prefix_len);
            return expanded ? expanded : name;
        }
    }
    return name;
}

static void ns_alias_record(CBMExtractCtx *ctx, WalkState *state, TSNode node) {
    if ((ctx->language == CBM_LANG_CPP || ctx->language == CBM_LANG_CUDA) &&
        strcmp(ts_node_type(node), "namespace_alias_definition") == 0) {
        ns_alias_push(ctx, state, node);
    }
}

static const char *ns_alias_expand_at(WalkState *state, CBMArena *arena, const char *name,
                                      uint32_t at) {
    if (state->ns_alias_count == 0) {
        return name;
    }
    ns_alias_prune(state, at);
    return cbm_ns_alias_expand(state, arena, name, at);
}

CBMInvocationDescriptor handle_calls(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec,
                                     WalkState *state) {
    CBMInvocationDescriptor invocation = {0};
    ns_alias_record(ctx, state, node);
    bool callable_reference = is_callable_reference_value(ctx->language, node);
    if (callable_reference) {
        invocation = describe_callable_reference(ctx, node);
    }

    if (!callable_reference && spec->call_node_types && spec->call_node_types[0] &&
        cbm_is_call_site(ctx->language, node, spec->call_node_types)) {
        CBMPrimaryCalleeSelection callee = select_primary_callee(ctx, node, state);
        // Keyword-filter callees, but keep builtins we mint a node for (len, str,
        // ...) so the LSP-resolved builtin call still forms a CALLS edge.
        if (primary_callee_name_is_allowed(ctx, &callee)) {
            CBMCall call = {0};
            /* VB.NET receiver-type evidence lives in the file result's side
             * array (CBMVbCallReceiver), not in the record — pushed together
             * with the call below. */
            const char *vb_receiver_type = NULL;
            call.callee_name = callee.name;
            call.typed_receiver = callee.typed_receiver;
            call.callee_name =
                ns_alias_expand_at(state, ctx->arena, call.callee_name, ts_node_start_byte(node));
            call.enclosing_func_qn = state->enclosing_func_qn;
            call.loop_depth = state->loop_depth;     // enclosing loop nesting at this call
            call.branch_depth = state->branch_depth; // enclosing branch nesting at this call
            call.start_line = (int)ts_node_start_point(node).row + TS_LINE_OFFSET;
            call.site_start_byte = ts_node_start_byte(node);
            call.site_end_byte = ts_node_end_byte(node);
            call.in_loop_body = call.site_start_byte >= state->loop_body_start &&
                                call.site_start_byte < state->loop_body_end;
            if (ctx->language == CBM_LANG_VB6) {
                vb6_callee_facts(ctx->arena, node, ctx->source, state, &call);
            }
            // Perl-only: flag arrow/method calls ($obj->m / Class->m). The
            // generic short-name resolver cannot place a method without a known
            // receiver type, so the call-resolution pass suppresses those edges.
            // Default false for every other language (struct is zero-init).
            if (ctx->language == CBM_LANG_PERL &&
                strcmp(ts_node_type(node), "method_call_expression") == 0) {
                call.is_method = true;
            }
            // Python receiver-aware guard (#1276; same intent as the Perl and
            // TS/JS flags). Flag an attribute call x.foo() whose receiver is not
            // self/cls and is not rooted in an imported name, so the
            // call-resolution pass can suppress weak short-name matches for it
            // (`accelerator.print()` must not bind MockAccelerator.print).
            // Imported receivers stay unflagged: module.function() is Python's
            // canonical cross-file call and the import map resolves it.
            // A BARE Python call foo() whose callee is bound as a parameter of an
            // enclosing scope cannot be the module-level foo, so short-name
            // resolution would fabricate the edge (`def f(run): run()` must not
            // bind SatoriLive.run). Distinct from is_method: there is no receiver
            // here, so the weak-member guard cannot see this class at all.
            if (ctx->language == CBM_LANG_PYTHON && strcmp(ts_node_type(node), "call") == 0) {
                TSNode fn = ts_node_child_by_field_name(node, TS_FIELD("function"));
                if (!ts_node_is_null(fn) && strcmp(ts_node_type(fn), "attribute") == 0) {
                    TSNode obj = ts_node_child_by_field_name(fn, TS_FIELD("object"));
                    call.is_method = !python_receiver_is_exempt(ctx, obj);
                    call.receiver_is_self_attribute = python_receiver_rooted_at_self(ctx, obj);
                } else if (!ts_node_is_null(fn) && strcmp(ts_node_type(fn), "identifier") == 0) {
                    call.callee_is_locally_bound = python_callee_is_bound_parameter(ctx, state, fn);
                }
            }
            // TS/JS/TSX receiver-aware guard (#592/#606 direction; same intent
            // as the Perl flag above). Flag a member call x.foo() whose receiver
            // is NOT `this`/`super`. When the TS-LSP cannot resolve the receiver
            // type, the call-resolution pass suppresses weak short-name matches
            // for these (so `re.test()` cannot fabricate an edge to a project
            // `test`). this/super receivers stay unflagged — their target is the
            // enclosing class, where a namespace-proximity weak match is usually
            // right. Bare calls (helper()) and new_expression have no member
            // receiver, so they keep is_method=false (struct is zero-init).
            if ((ctx->language == CBM_LANG_JAVASCRIPT || ctx->language == CBM_LANG_TYPESCRIPT ||
                 ctx->language == CBM_LANG_TSX || ctx->language == CBM_LANG_ARKTS) &&
                strcmp(ts_node_type(node), "call_expression") == 0) {
                TSNode fn = ts_node_child_by_field_name(node, TS_FIELD("function"));
                if (!ts_node_is_null(fn) && strcmp(ts_node_type(fn), "member_expression") == 0) {
                    TSNode obj = ts_node_child_by_field_name(fn, TS_FIELD("object"));
                    if (!ts_node_is_null(obj)) {
                        const char *ok = ts_node_type(obj);
                        if (strcmp(ok, "this") != 0 && strcmp(ok, "super") != 0) {
                            call.is_method = true;
                            call.receiver_is_amd_dependency =
                                cbm_walk_amd_dependency_binds(ctx, state, js_receiver_root(obj));
                        }
                    }
                } else if (!ts_node_is_null(fn) && strcmp(ts_node_type(fn), "identifier") == 0) {
                    /* Until the bindings of the file say otherwise
                     * (flag_js_locally_bound_callees). */
                    call.js_callee_unbound = true;
                }
            }
            // Go receiver-aware guard (same direction as the TS/JS flag above).
            // Flag a selector call x.foo(). The Go AST cannot separate a method
            // call on a value from a package-qualified call — but every selector
            // call the Go LSP or the import/qualified registry strategies CAN
            // place never reaches the weak short-name guards, so the flag only
            // bites on unresolvable receivers (`f.Close()` on an os.File,
            // `sha256.New()` behind an unindexed import), where a project-wide
            // short-name match fabricates an edge to an unrelated project
            // symbol sharing the name. Bare calls (helper()) keep
            // is_method=false and resolve same-module/import paths as before.
            if (ctx->language == CBM_LANG_GO &&
                strcmp(ts_node_type(node), "call_expression") == 0) {
                TSNode gofn = ts_node_child_by_field_name(node, TS_FIELD("function"));
                if (!ts_node_is_null(gofn) &&
                    strcmp(ts_node_type(gofn), "selector_expression") == 0) {
                    call.is_method = true;
                }
            }
            if (ctx->language == CBM_LANG_PHP) {
                call.call_form = (uint8_t)php_call_form(node);
            }
            if (ctx->language == CBM_LANG_RUST) {
                call.call_form = (uint8_t)rust_call_form(ctx, node);
            }
            // Swift initializer guard (#2379; same direction). Flag `T.init(...)`,
            // as written or as a rewritten super.init. Nearly every type has an
            // `init`, so a short-name match onto one is a guess: with a project
            // module imported, `UIViewController.init` bound an unrelated
            // project initializer. The registry's qualified / same-module /
            // import strategies still place T.init when T is a project type.
            // No other Swift call carries the flag.
            if (ctx->language == CBM_LANG_SWIFT && swift_callee_is_initializer(call.callee_name)) {
                call.is_method = true;
            }
            /* VB.NET member call (a dotted callee): the receiver's declared
             * type, when the file states it. The resolve paths bind the owner
             * that type names and refuse the weak name-only pick otherwise —
             * same-named methods of unrelated classes and test doubles must
             * not answer (BUG-cbm-vbnet-call-resolution). */
            if (ctx->language == CBM_LANG_VISUALBASIC && call.callee_name &&
                strchr(call.callee_name, '.')) {
                vb_receiver_type =
                    cbm_vb_access_receiver_type(ctx, vb_call_member_access(node), false);
            }
            /* …and a Me.X()/MyClass.X() self-call, which vb_callee reduced
             * to the bare member name: mark the self receiver (the empty
             * marker) so a weak short-name bind onto a Field is refused
             * instead of becoming a USAGE of an unrelated constant (TZ
             * member-access-resolution: Me.Add(x) -> CmHomeConstBase.ADD).
             * A strong same-module bind keeps working (R2). */
            if (ctx->language == CBM_LANG_VISUALBASIC && call.callee_name &&
                !strchr(call.callee_name, '.')) {
                TSNode fn_callee = ts_node_child_by_field_name(node, TS_FIELD("function"));
                if (ts_node_is_null(fn_callee)) {
                    fn_callee = ts_node_child_by_field_name(node, TS_FIELD("array"));
                }
                if (!ts_node_is_null(fn_callee) &&
                    strcmp(ts_node_type(fn_callee), "member_access_expression") == 0) {
                    TSNode object = ts_node_child_by_field_name(fn_callee, TS_FIELD("object"));
                    const char *object_kind = ts_node_is_null(object) ? "" : ts_node_type(object);
                    if (strcmp(object_kind, "me_expression") == 0 ||
                        strcmp(object_kind, "myclass_expression") == 0) {
                        vb_receiver_type = cbm_arena_strndup(ctx->arena, "", 0);
                    }
                }
            }

            TSNode args = ts_node_child_by_field_name(node, TS_FIELD("arguments"));
            /* tree-sitter-elixir attaches NO field name to a call's arguments
             * node — its whole field set is key, left, operand, operator,
             * quoted_start, quoted_end, right, target, value — so the lookup
             * above is always null for Elixir and first_string_arg was never
             * populated for ANY Elixir call. That silently disabled every
             * downstream signal keyed off a call's string argument: Phoenix
             * route paths, HTTP/async service URLs, and config keys.
             * cbm_elixir_call_args is the shared second-child fallback the
             * definition side already uses. Restricted to `call` nodes —
             * Elixir's other call kinds (`dot`, the `|>` binary_operator) have
             * no arguments node in that position. */
            if (ts_node_is_null(args) && ctx->language == CBM_LANG_ELIXIR &&
                strcmp(ts_node_type(node), "call") == 0) {
                args = elixir_call_arguments_fallback(node);
            }
            // ObjectScript stores args under oref_method/method_args, not the
            // generic "arguments" field; macro arguments add one wrapper.
            if (ts_node_is_null(args) && is_objectscript_language(ctx->language)) {
                args = objectscript_call_args(node);
            }
            // Swift has no "arguments" field either; its args hang off call_suffix.
            if (ts_node_is_null(args) && ctx->language == CBM_LANG_SWIFT) {
                args = swift_call_args(node);
            }
            if (ctx->language == CBM_LANG_SWIFT) {
                TSNode suffix = cbm_find_child_by_kind(node, "call_suffix");
                if (!ts_node_is_null(suffix)) {
                    swift_capture_trailing_closures(ctx, node, suffix, &call);
                }
                uint32_t value_arg_count = 0;
                if (!ts_node_is_null(args)) {
                    uint32_t named_count = ts_node_named_child_count(args);
                    for (uint32_t ai = 0; ai < named_count; ai++) {
                        TSNode arg = ts_node_named_child(args, ai);
                        value_arg_count += strcmp(ts_node_type(arg), "value_argument") == 0;
                    }
                }
                if (value_arg_count > CBM_MAX_CALL_ARGS) {
                    call.args_truncated = true;
                }
            }
            if (!ts_node_is_null(args)) {
                extract_call_url_or_topic(ctx, node, args, &call);
                /* #1146: a Laravel registration's slashless URI ('users', '')
                 * becomes '/users' / '/' so it mints and composes below. */
                const char *laravel_uri = NULL;
                if (ctx->language == CBM_LANG_PHP && call.callee_name &&
                    cbm_service_pattern_route_method(call.callee_name) != NULL) {
                    laravel_uri = php_laravel_route_uri(ctx->arena, node, ctx->source);
                    if (laravel_uri) {
                        call.first_string_arg = laravel_uri;
                    }
                }
                /* Laravel prefix()->group() (#952), Go x.Group("/p") (#686) and
                 * FastAPI APIRouter(prefix="/p") (#678). */
                call.first_string_arg = route_path_with_group_prefix(ctx, node, call.callee_name,
                                                                     call.first_string_arg);
                /* A slashless registration's string action would only be
                 * guessed at (#1146): mint its Route without a handler. A Go
                 * ServeMux pattern names its method or host before the slash
                 * ("POST /v1/x", #2537) and keeps its handler. */
                if (call.first_string_arg &&
                    (call.first_string_arg[0] == '/' ||
                     (ctx->language == CBM_LANG_GO &&
                      cbm_service_pattern_mux_route_path(call.callee_name, call.first_string_arg) !=
                          NULL)) &&
                    !(laravel_uri && php_route_action_is_string(node))) {
                    call.second_arg_name = extract_handler_arg(ctx, args);
                }
                if (ctx->language == CBM_LANG_OBJECTSCRIPT_UDL ||
                    ctx->language == CBM_LANG_OBJECTSCRIPT_ROUTINE) {
                    for (uint32_t ai = 0;
                         ai < ts_node_named_child_count(args) && call.arg_count < CBM_MAX_CALL_ARGS;
                         ai++) {
                        TSNode achild = ts_node_named_child(args, ai);
                        const char *ack = ts_node_type(achild);
                        if (strcmp(ack, "bracket") == 0) {
                            continue;
                        }
                        if (strcmp(ack, "method_arg") != 0) {
                            continue;
                        }
                        if (!call.args) {
                            call.args = cbm_arena_calloc(ctx->arena,
                                                         CBM_MAX_CALL_ARGS * sizeof(CBMCallArg));
                            if (!call.args) {
                                break;
                            }
                        }
                        CBMCallArg *ca = &call.args[call.arg_count];
                        memset(ca, 0, sizeof(*ca));
                        ca->index = call.arg_count;
                        ca->expr = cbm_node_text(ctx->arena, achild, ctx->source);
                        if (ca->expr && ca->expr[0]) {
                            call.arg_count++;
                        }
                    }
                } else {
                    extract_call_args(ctx, args, &call);
                }
                if (ctx->language == CBM_LANG_GO) {
                    go_kit_grpc_mark(ctx, node, args, &call);
                    go_mux_route(ctx, node, args, &call);
                }
            }

            // #1260: iris.cls("Pkg.X").M() names its class, so the qualified
            // callee replaces the bare one. Keeping both would let the bare
            // name weak-match an unrelated same-named method.
            if (ctx->language == CBM_LANG_PYTHON) {
                const char *iris_callee = python_iris_cls_callee(ctx, node);
                if (iris_callee) {
                    call.callee_name = iris_callee;
                    call.is_method = false;
                    call.python_iris_class_call = true;
                }
            }
            /* The call first, then its side entry: a failed calls push (OOM)
             * must not leave the receiver evidence to the NEXT call. */
            int vb_calls_before = ctx->result->calls.count;
            cbm_calls_push(&ctx->result->calls, ctx->arena, call);
            if (vb_receiver_type && ctx->result->calls.count > vb_calls_before) {
                cbm_vb_call_receiver_push(&ctx->result->vb_call_receivers, ctx->arena,
                                          (uint32_t)vb_calls_before, vb_receiver_type);
            }
            if (ctx->result->calls.count > vb_calls_before) {
                cbm_call_url_ref_push(&ctx->result->call_url_refs, ctx->arena,
                                      (uint32_t)vb_calls_before,
                                      js_imported_url(ctx, args, call.callee_name));
            }
            invocation = describe_emitted_primary_call(node, &callee);

            const char **dispatch_suffixes = cbm_string_dispatch_suffixes(ctx->language);
            if (dispatch_suffixes && !ts_node_is_null(args)) {
                const char *cn = call.callee_name;
                size_t len = cn ? strlen(cn) : 0;
                for (const char **nm = dispatch_suffixes; *nm; nm++) {
                    size_t nlen = strlen(*nm);
                    if (len >= nlen && strcmp(cn + len - nlen, *nm) == 0) {
                        const char *cls = extract_nth_string_arg(ctx, args, 0);
                        const char *mth = extract_nth_string_arg(ctx, args, 1);
                        if (cls && mth) {
                            CBMCall xcall = {0};
                            xcall.callee_name = cbm_arena_sprintf(ctx->arena, "%s.%s", cls, mth);
                            xcall.enclosing_func_qn = call.enclosing_func_qn;
                            xcall.site_start_byte = call.site_start_byte;
                            xcall.site_end_byte = call.site_end_byte;
                            cbm_calls_push(&ctx->result->calls, ctx->arena, xcall);
                        }
                        break;
                    }
                }
            }
        }
    }

    if (ctx->language == CBM_LANG_TSX || ctx->language == CBM_LANG_JAVASCRIPT) {
        CBMInvocationDescriptor jsx_inv =
            extract_jsx_component_ref(ctx, node, ts_node_type(node), state->enclosing_func_qn);
        if (jsx_inv.raw_call_emitted) {
            invocation = jsx_inv;
        }
    }

    if (ctx->language == CBM_LANG_KOTLIN) {
        extract_kotlin_operator_call(ctx, node, ts_node_type(node), state->enclosing_func_qn);
        extract_kotlin_desugared_calls(ctx, node, ts_node_type(node), state->enclosing_func_qn);
    }

    if (ctx->language == CBM_LANG_CPP || ctx->language == CBM_LANG_CUDA) {
        extract_cpp_operator_call(ctx, node, ts_node_type(node), state->enclosing_func_qn);
        extract_cpp_implicit_calls(ctx, node, ts_node_type(node), state->enclosing_func_qn);
    }
    return invocation;
}
