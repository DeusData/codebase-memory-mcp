#include "cbm.h"
#include "helpers.h"
#include "lang_specs.h"
#include "extract_unified.h"
#include "tree_sitter/api.h" // TSNode, ts_node_*
#include "foundation/constants.h"
#include "extract_node_stack.h"

enum { LAST_IDX = 1 };
#include <stdint.h> // uint32_t
#include <stdlib.h> // qsort
#include <string.h>
#include <strings.h>
#include <ctype.h>

#if defined(CBM_CALL_REFERENCE_LOOKUP_TEST_API) && CBM_CALL_REFERENCE_LOOKUP_TEST_API
#include <stdatomic.h>

static _Thread_local uint64_t js_walk_steps, js_root_lookups;

uint64_t cbm_js_walk_test_take(uint64_t *roots) {
    *roots = js_root_lookups;
    uint64_t steps = js_walk_steps;
    js_walk_steps = js_root_lookups = 0;
    return steps;
}
#define JS_STEP() (++js_walk_steps)
#define JS_ROOT() (++js_root_lookups)

static _Atomic uint64_t g_usage_field_lookup_work = 0;
static _Atomic uint64_t g_usage_slow_parent_fallbacks = 0;

void cbm_usage_field_lookup_test_reset(void) {
    atomic_store_explicit(&g_usage_field_lookup_work, 0, memory_order_relaxed);
    atomic_store_explicit(&g_usage_slow_parent_fallbacks, 0, memory_order_relaxed);
}

uint64_t cbm_usage_field_lookup_test_work(void) {
    return atomic_load_explicit(&g_usage_field_lookup_work, memory_order_relaxed);
}

uint64_t cbm_usage_slow_parent_fallback_test_count(void) {
    return atomic_load_explicit(&g_usage_slow_parent_fallbacks, memory_order_relaxed);
}

static void usage_field_lookup_test_note_work(void) {
    atomic_fetch_add_explicit(&g_usage_field_lookup_work, 1, memory_order_relaxed);
}

static void usage_slow_parent_fallback_test_note(void) {
    atomic_fetch_add_explicit(&g_usage_slow_parent_fallbacks, 1, memory_order_relaxed);
}
#else
#define JS_STEP() ((void)0)
#define JS_ROOT() ((void)0)
static void usage_field_lookup_test_note_work(void) {}
static void usage_slow_parent_fallback_test_note(void) {}
#endif

// Forward declaration
static void walk_usages(CBMExtractCtx *ctx, TSNode root, const CBMLangSpec *spec);
static bool is_direct_argument_value(TSNode node);
static TSNode python_direct_callable_attribute_site(TSNode node);

// Is this an identifier-like node that represents a reference?
static bool is_reference_node(TSNode node, CBMLanguage lang) {
    const char *kind = ts_node_type(node);

    /* Python's attribute node and its terminal identifier describe the same
     * source occurrence. For a direct callable-value argument, keep the leaf
     * as the raw carrier (so unresolved cases retain a useful short-name
     * USAGE) and stamp it with the full attribute span below. Receivers remain
     * independent value references. */
    if (lang == CBM_LANG_PYTHON && strcmp(kind, "attribute") == 0 &&
        !ts_node_is_null(python_direct_callable_attribute_site(node))) {
        return false;
    }

    /* A Rust scoped_identifier owns the complete path occurrence. Its nested
     * path/identifier children are grammar structure, not additional value
     * references; keeping them would let a short-name fallback bind a decoy. */
    if (lang == CBM_LANG_RUST &&
        (strcmp(kind, "identifier") == 0 || strcmp(kind, "scoped_identifier") == 0)) {
        TSNode parent = ts_node_parent(node);
        if (!ts_node_is_null(parent) && strcmp(ts_node_type(parent), "scoped_identifier") == 0) {
            return false;
        }
    }

    /* Some grammars expose the sigil/scope as a named wrapper around a generic
     * identifier. Keep exactly one occurrence: the wrapper carries the source
     * spelling that resolution needs (`$watched`, `a:watched`).
     *
     * The language gate MUST precede the parent fetch: ts_node_parent descends
     * from the root (O(depth)), and fetching it for every identifier in every
     * language made deep-nesting extraction quadratic across the board (the
     * stack_overflow deep tests went 0-1s -> 39-119s and blew the suite
     * budget on every non-M4 venue). */
    if ((lang == CBM_LANG_PUPPET || lang == CBM_LANG_VIMSCRIPT) &&
        strcmp(kind, "identifier") == 0) {
        TSNode parent = ts_node_parent(node);
        if (!ts_node_is_null(parent) &&
            ((lang == CBM_LANG_PUPPET && strcmp(ts_node_type(parent), "variable") == 0) ||
             (lang == CBM_LANG_VIMSCRIPT && strcmp(ts_node_type(parent), "argument") == 0))) {
            return false;
        }
    }

    // Common identifier types across languages
    if (strcmp(kind, "identifier") == 0 || strcmp(kind, "simple_identifier") == 0 ||
        strcmp(kind, "type_identifier") == 0) {
        return true;
    }

    // Language-specific reference types
    switch (lang) {
    case CBM_LANG_JAVASCRIPT:
    case CBM_LANG_TYPESCRIPT:
    case CBM_LANG_TSX:
    case CBM_LANG_ARKTS:
    case CBM_LANG_QML:
    case CBM_LANG_CFSCRIPT:
        return strcmp(kind, "property_identifier") == 0 ||
               strcmp(kind, "private_property_identifier") == 0;
    case CBM_LANG_GO:
        return strcmp(kind, "field_identifier") == 0 || strcmp(kind, "package_identifier") == 0;
    case CBM_LANG_PYTHON:
        return strcmp(kind, "attribute") == 0;
    case CBM_LANG_RUST:
        return strcmp(kind, "field_identifier") == 0 || strcmp(kind, "scoped_identifier") == 0;
    case CBM_LANG_C:
    case CBM_LANG_CPP:
    case CBM_LANG_CUDA:
        return strcmp(kind, "field_identifier") == 0;
    case CBM_LANG_PHP:
        return strcmp(kind, "name") == 0 || strcmp(kind, "variable_name") == 0;
    case CBM_LANG_HASKELL:
        return strcmp(kind, "variable") == 0 || strcmp(kind, "constructor") == 0;
    case CBM_LANG_OCAML:
        return strcmp(kind, "value_path") == 0 || strcmp(kind, "constructor_path") == 0;
    case CBM_LANG_ERLANG:
        return strcmp(kind, "atom") == 0 || strcmp(kind, "var") == 0;
    case CBM_LANG_CSS:
        /* Custom-property reads inside `var(...)` are exposed as plain_value;
         * declarations use the separate property_name alias. */
        return strcmp(kind, "plain_value") == 0;
    case CBM_LANG_SCSS:
        /* SCSS value occurrences retain their `$` spelling in variable_value;
         * declaration parameters use the distinct variable_name node. */
        return strcmp(kind, "variable_value") == 0;
    case CBM_LANG_LLVM_IR:
        return strcmp(kind, "local_var") == 0 || strcmp(kind, "global_var") == 0;
    case CBM_LANG_PUPPET:
    case CBM_LANG_POWERSHELL:
        /* Puppet keeps the sigil in a dedicated `variable` node (`$watched`). */
        return strcmp(kind, "variable") == 0;
    case CBM_LANG_BASH:
    case CBM_LANG_FISH:
    case CBM_LANG_ZSH:
        /* Expansion wrappers retain `$`; their named leaf is the bare variable name. */
        return strcmp(kind, "variable_name") == 0;
    case CBM_LANG_PERL:
        /* Perl's named scalar node retains its sigil (`$watched`). */
        return strcmp(kind, "scalar") == 0;
    case CBM_LANG_CLOJURE:
    case CBM_LANG_COMMONLISP:
        return strcmp(kind, "sym_lit") == 0;
    case CBM_LANG_VIMSCRIPT:
        return strcmp(kind, "scoped_identifier") == 0 || strcmp(kind, "argument") == 0;
    case CBM_LANG_ELM:
        return strcmp(kind, "lower_case_identifier") == 0;
    case CBM_LANG_COBOL:
        return strcmp(kind, "qualified_word") == 0;
    case CBM_LANG_EMACSLISP:
    case CBM_LANG_SCHEME:
    case CBM_LANG_FENNEL:
    case CBM_LANG_RACKET:
    case CBM_LANG_CHIALISP:
    case CBM_LANG_LINKERSCRIPT:
        return strcmp(kind, "symbol") == 0;
    case CBM_LANG_MAKEFILE:
        return strcmp(kind, "variable_reference") == 0;
    case CBM_LANG_CMAKE:
        /* `${watched}` contains a named `variable` leaf spanning only `watched`. */
        return strcmp(kind, "variable") == 0;
    case CBM_LANG_WOLFRAM:
        return strcmp(kind, "user_symbol") == 0;
    case CBM_LANG_TYPST:
        return strcmp(kind, "ident") == 0;
    case CBM_LANG_TCL:
        /* Tcl's value spelling includes the sigil, so retain the substitution wrapper. */
        return strcmp(kind, "variable_substitution") == 0;
    case CBM_LANG_TLAPLUS:
        /* Definition-side names/parameters are `identifier`; expression-side
         * values and operator arguments use the distinct `identifier_ref`. */
        return strcmp(kind, "identifier_ref") == 0;
    case CBM_LANG_AGDA:
        /* `_qid` is hidden and aliases its public expression leaf to `qid`. */
        return strcmp(kind, "qid") == 0;
    case CBM_LANG_RESCRIPT:
        return strcmp(kind, "value_identifier") == 0;
    case CBM_LANG_PURESCRIPT:
        return strcmp(kind, "variable") == 0;
    case CBM_LANG_NICKEL:
        return strcmp(kind, "ident") == 0;
    case CBM_LANG_JSONNET:
        return strcmp(kind, "id") == 0;
    case CBM_LANG_CFML:
        return strcmp(kind, "property_identifier") == 0;
    case CBM_LANG_OBJECTSCRIPT_UDL:
    case CBM_LANG_OBJECTSCRIPT_ROUTINE:
        return strcmp(kind, "objectscript_identifier") == 0 ||
               strcmp(kind, "objectscript_identifier_special") == 0;
    case CBM_LANG_PLSQL:
        return strcmp(kind, "identifier") == 0;
    default:
        return false;
    }
}

static bool node_contains(TSNode outer, TSNode inner) {
    return !ts_node_is_null(outer) && !ts_node_is_null(inner) &&
           ts_node_start_byte(outer) <= ts_node_start_byte(inner) &&
           ts_node_end_byte(outer) >= ts_node_end_byte(inner);
}

static bool vhdl_forward_callee_wrapper(TSNode node) {
    const char *kind = ts_node_type(node);
    return strcmp(kind, "identifier") == 0 || strcmp(kind, "simple_identifier") == 0 ||
           strcmp(kind, "library_function") == 0 || strcmp(kind, "name") == 0 ||
           strcmp(kind, "simple_name") == 0;
}

static TSNode terminal_vhdl_identifier(TSNode node, int remaining_depth) {
    if (ts_node_is_null(node) || remaining_depth < 0) {
        return (TSNode){0};
    }
    uint32_t count = ts_node_named_child_count(node);
    for (uint32_t i = count; i > 0; i--) {
        TSNode found =
            terminal_vhdl_identifier(ts_node_named_child(node, i - 1), remaining_depth - 1);
        if (!ts_node_is_null(found)) {
            return found;
        }
    }
    const char *kind = ts_node_type(node);
    return strcmp(kind, "identifier") == 0 || strcmp(kind, "simple_identifier") == 0 ? node
                                                                                     : (TSNode){0};
}

// Dart and VHDL represent some calls as a callee node immediately followed by
// the invocation node. The unified pre-order walk has already visited that
// callee when the call descriptor is created, so suppress only the exact
// language-specific preceding occurrence. Do not generalize this to arbitrary
// identifiers: a sibling selector/parenthesis group is the grammar contract.
static bool is_forward_sibling_callee(CBMLanguage language, TSNode node) {
    if (language == CBM_LANG_DART && strcmp(ts_node_type(node), "identifier") == 0) {
        TSNode next = ts_node_next_named_sibling(node);
        return !ts_node_is_null(next) && strcmp(ts_node_type(next), "selector") == 0;
    }

    if (language != CBM_LANG_VHDL) {
        return false;
    }

    TSNode owner = node;
    for (int depth = 0; depth < 4 && vhdl_forward_callee_wrapper(owner); depth++) {
        TSNode next = ts_node_next_named_sibling(owner);
        if (!ts_node_is_null(next) && strcmp(ts_node_type(next), "parenthesis_group") == 0) {
            TSNode leaf = terminal_vhdl_identifier(owner, 8);
            return !ts_node_is_null(leaf) && ts_node_eq(node, leaf);
        }
        TSNode parent = ts_node_parent(owner);
        if (ts_node_is_null(parent) || !vhdl_forward_callee_wrapper(parent)) {
            break;
        }
        owner = parent;
    }
    return false;
}

static const char *field_name_for_node(TSNode parent, TSNode child) {
    const char *field = NULL;
    TSTreeCursor cursor = ts_tree_cursor_new(parent);
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            usage_field_lookup_test_note_work();
            if (ts_node_eq(ts_tree_cursor_current_node(&cursor), child)) {
                field = ts_tree_cursor_current_field_name(&cursor);
                break;
            }
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    return field;
}

/* The unified walk already owns the exact cursor path to the current node.
 * Reset one reusable scratch cursor to that path before each occurrence
 * classifier, then walk its parents without restarting a sibling scan at
 * every level. Legacy extraction callers retain the node-based fallback. */
static TSTreeCursor *reset_occurrence_cursor(WalkState *state, TSNode node) {
    if (!state || !state->current_cursor || !state->occurrence_cursor ||
        !ts_node_eq(ts_tree_cursor_current_node(state->current_cursor), node)) {
        return NULL;
    }
    ts_tree_cursor_reset_to(state->occurrence_cursor, state->current_cursor);
    return state->occurrence_cursor;
}

/* Grammars with few fields let a classifier climb to the root from every identifier,
 * so nesting d levels deep costs d per identifier. A climb that reaches the root
 * undecided settles every node on its way for all nodes below them: a level's answer
 * depends only on the path through it, and a node with any extent lies in one child of
 * its parent. The next climb stops where it meets that path: a node no deeper than the
 * settled one and covering it is the settled one or above it. */
static bool occurrence_climb_settled(const CBMOccurrenceClimb *climb, TSNode current,
                                     uint32_t depth) {
    return climb && depth <= climb->depth && node_contains(current, climb->node);
}

static CBMOccurrenceClimb *occurrence_climb_for(TSNode node, CBMOccurrenceClimb *climb) {
    return ts_node_end_byte(node) > ts_node_start_byte(node) ? climb : NULL;
}

static bool occurrence_parent(TSTreeCursor *cursor, TSNode current, TSNode *parent,
                              const char **field) {
    if (cursor) {
        *field = ts_tree_cursor_current_field_name(cursor);
        usage_field_lookup_test_note_work();
        if (!ts_tree_cursor_goto_parent(cursor)) {
            *parent = (TSNode){0};
            return false;
        }
        *parent = ts_tree_cursor_current_node(cursor);
        return true;
    }

    *parent = ts_node_parent(current);
    if (ts_node_is_null(*parent)) {
        *field = NULL;
        return false;
    }
    *field = field_name_for_node(*parent, current);
    return true;
}

/* The occurrence cursor reset to the walk's path to `node`, for a climb from it.
 * ts_node_parent descends from the ROOT at every step, and a binding's parameter,
 * function-name and class-name climbs run up to the function around it or to the
 * root, once per climb and binding: in a chain `n0 = n1 = ... = 1` each name is a
 * level deeper than the one before, and names times levels times descent stopped
 * an index on one line of 31 KB. The reset copies the walk's path, one entry per
 * level above the node; each step up from there is a pop, in a tree with an error
 * too. NULL, for a node the walk is not on, keeps the node-based climb; it is
 * counted as a slow parent fallback, as the other node-based climbs of this file
 * are. A climb consumes the cursor, so each climb takes its own. */
static TSTreeCursor *binding_climb_cursor(const CBMExtractCtx *ctx, WalkState *state, TSNode node) {
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    if (!cursor) {
        usage_slow_parent_fallback_test_note();
    }
    return cursor;
}

/* One step up from `current`: on `cursor` when there is one (the caller keeps
 * it on `current`), else ts_node_parent. Not usage_parent_step: that one counts
 * every node-based step, binding_climb_cursor counts a climb that takes them. */
static TSNode climb_parent(TSTreeCursor *cursor, TSNode current) {
    if (!cursor) {
        return ts_node_parent(current);
    }
    return ts_tree_cursor_goto_parent(cursor) ? ts_tree_cursor_current_node(cursor) : (TSNode){0};
}

static const char *field_name_for_walk_node(WalkState *state, TSNode parent, TSNode node) {
    if (state && state->current_cursor &&
        ts_node_eq(ts_tree_cursor_current_node(state->current_cursor), node)) {
        usage_field_lookup_test_note_work();
        return ts_tree_cursor_current_field_name(state->current_cursor);
    }
    return field_name_for_node(parent, node);
}

static bool is_value_field(const char *field) {
    return field && (strcmp(field, "value") == 0 || strcmp(field, "right") == 0 ||
                     strcmp(field, "initializer") == 0 || strcmp(field, "default") == 0 ||
                     strcmp(field, "default_value") == 0 || strcmp(field, "body") == 0 ||
                     strcmp(field, "arguments") == 0 || strcmp(field, "condition") == 0 ||
                     strcmp(field, "consequence") == 0 || strcmp(field, "alternative") == 0 ||
                     strcmp(field, "expression") == 0 || strcmp(field, "result") == 0);
}

static bool kind_in_exact_set(const char *kind, const char *const *set) {
    if (!kind || !set) {
        return false;
    }
    for (const char *const *candidate = set; *candidate; candidate++) {
        if (strcmp(kind, *candidate) == 0) {
            return true;
        }
    }
    return false;
}

static bool field_contains_node(TSNode parent, const char *field, TSNode node) {
    TSNode value = ts_node_child_by_field_name(parent, field, (uint32_t)strlen(field));
    return node_contains(value, node);
}

typedef enum {
    CBM_OCCURRENCE_STANDARD = 0,
    CBM_OCCURRENCE_LISP_DEF,
    CBM_OCCURRENCE_COMMONLISP_DEFUN,
    CBM_OCCURRENCE_FENNEL_FN,
    CBM_OCCURRENCE_ELIXIR_DEF,
    CBM_OCCURRENCE_JULIA_FUNCTION,
    CBM_OCCURRENCE_WOLFRAM_SET,
    CBM_OCCURRENCE_TYPST_LET,
    CBM_OCCURRENCE_AGDA_FUNCTION,
    CBM_OCCURRENCE_TLAPLUS_OPERATOR,
    CBM_OCCURRENCE_COBOL_MOVE,
    CBM_OCCURRENCE_HCL_ATTRIBUTE,
    CBM_OCCURRENCE_ELM_VALUE,
    CBM_OCCURRENCE_RESCRIPT_LET,
    CBM_OCCURRENCE_PURESCRIPT_LHS,
    CBM_OCCURRENCE_NICKEL_LET,
    CBM_OCCURRENCE_ERLANG_CLAUSE,
    CBM_OCCURRENCE_NIX_FUNCTION,
    CBM_OCCURRENCE_MATLAB_ARGUMENTS,
    CBM_OCCURRENCE_LEAN_BINDER,
    CBM_OCCURRENCE_PASCAL_PROC,
    CBM_OCCURRENCE_TEAL_FUNCTION,
    CBM_OCCURRENCE_VHDL_INTERFACE,
    CBM_OCCURRENCE_PINE_FUNCTION,
    CBM_OCCURRENCE_LLVM_FUNCTION,
    CBM_OCCURRENCE_PKL_DECLARATION,
} CBMOccurrencePolicy;

typedef struct {
    const char *const *whole_binding_nodes;
    const char *const *write_nodes;
    CBMOccurrencePolicy policy;
    bool first_named_child_is_write;
} CBMOccurrenceSpec;

/* These are exact grammar roles, not name fragments.  Default/value/body
 * fields are barriers, so an initializer nested below one of these containers
 * remains a read. */
static const char *const common_whole_binding_nodes[] = {"formal_parameter",
                                                         "formal_parameters",
                                                         "parameter",
                                                         "parameters",
                                                         "parameter_list",
                                                         "parameter_declaration",
                                                         "parameter_specification",
                                                         "required_parameter",
                                                         "optional_parameter",
                                                         "default_parameter",
                                                         "typed_parameter",
                                                         "function_value_parameter",
                                                         "function_value_parameters",
                                                         "lambda_parameter",
                                                         "lambda_parameters",
                                                         "function_parameter_declaration",
                                                         "closure_parameters",
                                                         "block_parameters",
                                                         "receiver",
                                                         NULL};

static const char *const field_binding_nodes[] = {"variable_declarator",
                                                  "init_declarator",
                                                  "variable_declaration",
                                                  "const_declaration",
                                                  "lexical_declaration",
                                                  "short_var_declaration",
                                                  "local_variable_declaration",
                                                  "property_declaration",
                                                  "field_declaration",
                                                  "value_declaration",
                                                  "val_definition",
                                                  "var_definition",
                                                  "let_declaration",
                                                  "local_bind",
                                                  "let_binding",
                                                  "data_declaration",
                                                  "net_declaration",
                                                  "object_declaration",
                                                  "number_declaration",
                                                  "typed_binding",
                                                  "variable_assignment",
                                                  NULL};

static const char *const binding_fields[] = {"name",       "pattern", "declarator", "parameter",
                                             "parameters", "left",    "variable",   "variables",
                                             "key",        NULL};

static const char *const sql_binding_nodes[] = {"function_argument", NULL};
static const char *const haskell_binding_nodes[] = {"patterns", NULL};
static const char *const fsharp_binding_nodes[] = {
    "function_declaration_left", "value_declaration_left", "argument_patterns", NULL};
static const char *const crystal_binding_nodes[] = {"param_list", NULL};
static const char *const awk_binding_nodes[] = {"param_list", NULL};
static const char *const teal_binding_nodes[] = {"function_signature", NULL};
static const char *const systemverilog_binding_nodes[] = {"tf_port_item", "tf_port_item1", NULL};
static const char *const rescript_binding_nodes[] = {"formal_parameters", "labeled_parameter",
                                                     "parameter", NULL};
static const char *const purescript_binding_nodes[] = {"bind_pattern", "pattern", "patterns", NULL};
static const char *const nickel_binding_nodes[] = {"pattern_fun", NULL};
static const char *const jsonnet_binding_nodes[] = {"param", NULL};
static const char *const llvm_binding_nodes[] = {"function_header", NULL};
static const char *const linkerscript_write_nodes[] = {"assignment", NULL};
static const char *const meson_write_nodes[] = {"operatorunit", NULL};
static const char *const gn_write_nodes[] = {"assignment_statement", NULL};
static const char *const objectscript_binding_nodes[] = {"argument", "tag_parameter", NULL};
static const char *const objectscript_write_nodes[] = {"set_argument", NULL};
static const char *const st_binding_nodes[] = {"variable_declaration", NULL};
/* VB6: a Const, an Enum member and a designer line (a control's `Begin`
 * block, a property line) declare the name they carry; it is no reference to
 * that declaration. Their `value` and `initializer` stay reads (`Dark = Light
 * + 1` uses Light), and so does their `type` (#2564). */
static const char *const vb6_binding_nodes[] = {"const_declarator", "enum_member",
                                                "frm_begin_block", "frm_property_statement", NULL};

/* Parallel to lang_specs: occurrence semantics evolve without adding fields to
 * the positional CBMLangSpec initializer used by every language. */
static const CBMOccurrenceSpec occurrence_specs[CBM_LANG_COUNT] = {
    [CBM_LANG_SQL] = {sql_binding_nodes, NULL, CBM_OCCURRENCE_STANDARD, false},
    [CBM_LANG_CLOJURE] = {NULL, NULL, CBM_OCCURRENCE_LISP_DEF, false},
    [CBM_LANG_SCHEME] = {NULL, NULL, CBM_OCCURRENCE_LISP_DEF, false},
    [CBM_LANG_RACKET] = {NULL, NULL, CBM_OCCURRENCE_LISP_DEF, false},
    [CBM_LANG_CHIALISP] = {NULL, NULL, CBM_OCCURRENCE_LISP_DEF, false},
    [CBM_LANG_COMMONLISP] = {NULL, NULL, CBM_OCCURRENCE_COMMONLISP_DEFUN, false},
    [CBM_LANG_FENNEL] = {NULL, NULL, CBM_OCCURRENCE_FENNEL_FN, false},
    [CBM_LANG_ELIXIR] = {NULL, NULL, CBM_OCCURRENCE_ELIXIR_DEF, false},
    [CBM_LANG_JULIA] = {NULL, NULL, CBM_OCCURRENCE_JULIA_FUNCTION, false},
    [CBM_LANG_WOLFRAM] = {NULL, NULL, CBM_OCCURRENCE_WOLFRAM_SET, false},
    [CBM_LANG_TYPST] = {NULL, NULL, CBM_OCCURRENCE_TYPST_LET, false},
    [CBM_LANG_AGDA] = {NULL, NULL, CBM_OCCURRENCE_AGDA_FUNCTION, false},
    [CBM_LANG_TLAPLUS] = {NULL, NULL, CBM_OCCURRENCE_TLAPLUS_OPERATOR, false},
    [CBM_LANG_COBOL] = {NULL, NULL, CBM_OCCURRENCE_COBOL_MOVE, false},
    [CBM_LANG_HCL] = {NULL, NULL, CBM_OCCURRENCE_HCL_ATTRIBUTE, false},
    [CBM_LANG_ELM] = {NULL, NULL, CBM_OCCURRENCE_ELM_VALUE, false},
    [CBM_LANG_RESCRIPT] = {rescript_binding_nodes, NULL, CBM_OCCURRENCE_RESCRIPT_LET, false},
    [CBM_LANG_PURESCRIPT] = {purescript_binding_nodes, NULL, CBM_OCCURRENCE_PURESCRIPT_LHS, false},
    [CBM_LANG_NICKEL] = {nickel_binding_nodes, NULL, CBM_OCCURRENCE_NICKEL_LET, false},
    [CBM_LANG_JSONNET] = {jsonnet_binding_nodes, NULL, CBM_OCCURRENCE_STANDARD, false},
    [CBM_LANG_HASKELL] = {haskell_binding_nodes, NULL, CBM_OCCURRENCE_STANDARD, false},
    [CBM_LANG_ERLANG] = {NULL, NULL, CBM_OCCURRENCE_ERLANG_CLAUSE, false},
    [CBM_LANG_FSHARP] = {fsharp_binding_nodes, NULL, CBM_OCCURRENCE_STANDARD, false},
    [CBM_LANG_NIX] = {NULL, NULL, CBM_OCCURRENCE_NIX_FUNCTION, false},
    [CBM_LANG_MATLAB] = {NULL, NULL, CBM_OCCURRENCE_MATLAB_ARGUMENTS, false},
    [CBM_LANG_LEAN] = {NULL, NULL, CBM_OCCURRENCE_LEAN_BINDER, false},
    [CBM_LANG_PASCAL] = {NULL, NULL, CBM_OCCURRENCE_PASCAL_PROC, false},
    [CBM_LANG_VERILOG] = {systemverilog_binding_nodes, NULL, CBM_OCCURRENCE_STANDARD, false},
    [CBM_LANG_AWK] = {awk_binding_nodes, NULL, CBM_OCCURRENCE_STANDARD, false},
    [CBM_LANG_CRYSTAL] = {crystal_binding_nodes, NULL, CBM_OCCURRENCE_STANDARD, false},
    [CBM_LANG_TEAL] = {teal_binding_nodes, NULL, CBM_OCCURRENCE_TEAL_FUNCTION, false},
    [CBM_LANG_VHDL] = {NULL, NULL, CBM_OCCURRENCE_VHDL_INTERFACE, false},
    [CBM_LANG_SYSTEMVERILOG] = {systemverilog_binding_nodes, NULL, CBM_OCCURRENCE_STANDARD, false},
    [CBM_LANG_PINE] = {NULL, NULL, CBM_OCCURRENCE_PINE_FUNCTION, false},
    [CBM_LANG_PUPPET] = {NULL, NULL, CBM_OCCURRENCE_STANDARD, true},
    [CBM_LANG_LLVM_IR] = {llvm_binding_nodes, NULL, CBM_OCCURRENCE_LLVM_FUNCTION, false},
    [CBM_LANG_PKL] = {NULL, NULL, CBM_OCCURRENCE_PKL_DECLARATION, false},
    [CBM_LANG_MESON] = {NULL, meson_write_nodes, CBM_OCCURRENCE_STANDARD, true},
    [CBM_LANG_GN] = {NULL, gn_write_nodes, CBM_OCCURRENCE_STANDARD, true},
    [CBM_LANG_LINKERSCRIPT] = {NULL, linkerscript_write_nodes, CBM_OCCURRENCE_STANDARD, true},
    [CBM_LANG_OBJECTSCRIPT_UDL] = {objectscript_binding_nodes, objectscript_write_nodes,
                                   CBM_OCCURRENCE_STANDARD, true},
    [CBM_LANG_OBJECTSCRIPT_ROUTINE] = {objectscript_binding_nodes, objectscript_write_nodes,
                                       CBM_OCCURRENCE_STANDARD, true},
    /* IEC 61131-3 ST: every VAR/VAR_INPUT/VAR_OUTPUT/VAR_IN_OUT/VAR_TEMP entry is a
     * variable_declaration whose names sit in the plural `names` field, which
     * binding_fields does not list — so without this row a declared name was
     * emitted as a usage. All VAR sections precede the body and are visible for
     * the whole POU, so parameter-like whole-scope binding is the ST semantics.
     * The `type` field and (see is_binding_occurrence) `initial_value` stay reads. */
    [CBM_LANG_ST] = {st_binding_nodes, NULL, CBM_OCCURRENCE_STANDARD, false},
    [CBM_LANG_VB6] = {vb6_binding_nodes, NULL, CBM_OCCURRENCE_STANDARD, false},
};

static bool text_equals(CBMExtractCtx *ctx, TSNode node, const char *expected) {
    char *text = cbm_node_text(ctx->arena, node, ctx->source);
    return text && strcmp(text, expected) == 0;
}

static bool named_child_contains(TSNode parent, uint32_t index, TSNode node) {
    return ts_node_named_child_count(parent) > index &&
           node_contains(ts_node_named_child(parent, index), node);
}

static bool lisp_def_head(const char *text) {
    static const char *const heads[] = {"defn",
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
                                        "define-struct",
                                        "define-record-type",
                                        "define/contract",
                                        "struct",
                                        NULL};
    return kind_in_exact_set(text, heads);
}

/* Chialisp heads whose THIRD form is a parameter list, so the symbols in it
 * bind rather than refer: `(defun NAME (params) body)`. Deliberately not
 * `defconstant` — its third form is the VALUE expression, whose symbols are
 * genuine usages — and not `mod`, whose binder is the second form and is
 * already covered by the shared named_child(1) rule below. */
static bool chialisp_head_binds_params_at_2(const char *head) {
    return head && (strcmp(head, "defun") == 0 || strcmp(head, "defun-inline") == 0 ||
                    strcmp(head, "defmacro") == 0 || strcmp(head, "defmac") == 0);
}

static bool is_lisp_def_binding(CBMExtractCtx *ctx, TSNode node, TSTreeCursor *cursor) {
    bool chialisp = (ctx->language == CBM_LANG_CHIALISP);
    for (TSNode form = climb_parent(cursor, node); !ts_node_is_null(form);
         form = climb_parent(cursor, form)) {
        const char *kind = ts_node_type(form);
        if ((strcmp(kind, "list") != 0 && strcmp(kind, "list_lit") != 0) ||
            ts_node_named_child_count(form) < 2) {
            continue;
        }
        TSNode head_node =
            chialisp ? cbm_lisp_named_child_skip_comments(form, 0) : ts_node_named_child(form, 0);
        if (ts_node_is_null(head_node)) {
            continue;
        }
        char *head = cbm_node_text(ctx->arena, head_node, ctx->source);
        if (!(chialisp ? cbm_chialisp_is_def_head(head) : lisp_def_head(head))) {
            continue;
        }
        if (node_contains(head_node, node) || named_child_contains(form, 1, node)) {
            return true;
        }
        if ((ctx->language == CBM_LANG_CLOJURE ||
             (chialisp && chialisp_head_binds_params_at_2(head))) &&
            ts_node_named_child_count(form) > 2 && named_child_contains(form, 2, node)) {
            return true;
        }
        return false;
    }
    return false;
}

static bool is_fennel_fn_binding(CBMExtractCtx *ctx, TSNode node, TSTreeCursor *cursor) {
    for (TSNode form = climb_parent(cursor, node); !ts_node_is_null(form);
         form = climb_parent(cursor, form)) {
        if (strcmp(ts_node_type(form), "list") != 0 || ts_node_named_child_count(form) < 2 ||
            !text_equals(ctx, ts_node_named_child(form, 0), "fn")) {
            continue;
        }
        TSNode first = ts_node_named_child(form, 1);
        const char *first_kind = ts_node_type(first);
        bool anonymous = strcmp(first_kind, "sequence") == 0 || strcmp(first_kind, "table") == 0 ||
                         strcmp(first_kind, "vector") == 0;
        if (anonymous) {
            return named_child_contains(form, 0, node) || node_contains(first, node);
        }
        return named_child_contains(form, 0, node) || node_contains(first, node) ||
               (ts_node_named_child_count(form) > 2 && named_child_contains(form, 2, node));
    }
    return false;
}

static bool is_elixir_def_binding(CBMExtractCtx *ctx, TSNode node, TSTreeCursor *cursor) {
    for (TSNode form = climb_parent(cursor, node); !ts_node_is_null(form);
         form = climb_parent(cursor, form)) {
        if (strcmp(ts_node_type(form), "call") != 0 || ts_node_named_child_count(form) < 2) {
            continue;
        }
        TSNode head = ts_node_named_child(form, 0);
        if (!text_equals(ctx, head, "def") && !text_equals(ctx, head, "defp") &&
            !text_equals(ctx, head, "defmacro")) {
            continue;
        }
        TSNode arguments = ts_node_child_by_field_name(form, TS_FIELD("arguments"));
        if (ts_node_is_null(arguments) || ts_node_named_child_count(arguments) == 0) {
            arguments = ts_node_named_child(form, 1);
        }
        TSNode signature = ts_node_named_child_count(arguments) > 0
                               ? ts_node_named_child(arguments, 0)
                               : arguments;
        /* A guard makes that signature the whole `when` operator, which spans the
         * guard expression as well as the head. Unwrapped to the head, only the
         * parameters being BOUND are excluded here; a parameter READ inside the
         * guard stays a usage, as the same read in the body already is. */
        signature = cbm_elixir_def_head_unwrap_guard(signature);
        return node_contains(head, node) || node_contains(signature, node);
    }
    return false;
}

/* Climbs from `node` to its nearest `container_kind` ancestor and reports
 * whether `node` sits in that ancestor's first named child. It runs for every
 * named leaf of ReScript, Julia, Typst, Elm, PureScript and Nickel files, so it
 * climbs the unified walk's cursor (O(1) per hop) whenever the walk is on
 * `node`. ts_node_parent answers by descending from the ROOT and scanning the
 * children at every level: on an error-heavy parse (a binary Godot `.res`
 * resource yields a root with ~170k children per MB) each call is
 * O(root children), and one climb per leaf made the file quadratic (#2176:
 * 1 MB spent 46 s in this walk, 4.7 MB never finished). The node-based climb
 * remains only for callers outside the walk. */
static bool is_first_named_part_of(TSNode node, const char *container_kind, WalkState *state) {
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    TSNode current = node;
    for (;;) {
        TSNode parent;
        if (cursor) {
            if (!ts_tree_cursor_goto_parent(cursor)) {
                return false;
            }
            parent = ts_tree_cursor_current_node(cursor);
        } else {
            usage_slow_parent_fallback_test_note(); /* one root descent per hop */
            parent = ts_node_parent(current);
            if (ts_node_is_null(parent)) {
                return false;
            }
        }
        if (strcmp(ts_node_type(parent), container_kind) == 0) {
            return named_child_contains(parent, 0, node);
        }
        current = parent;
    }
}

static bool is_wolfram_lhs(TSNode node, TSTreeCursor *cursor) {
    static const char *const set_nodes[] = {
        "set",     "set_top",     "set_delayed",     "set_delayed_top",
        "tag_set", "tag_set_top", "tag_set_delayed", "tag_set_delayed_top",
        "up_set",  "up_set_top",  "up_set_delayed",  "up_set_delayed_top",
        NULL};
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (kind_in_exact_set(ts_node_type(parent), set_nodes)) {
            return named_child_contains(parent, 0, node);
        }
    }
    return false;
}

static bool any_field_contains_node(TSNode parent, const char *field, TSNode node);

static bool is_tlaplus_binding(TSNode node, TSTreeCursor *cursor) {
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "operator_definition") == 0) {
            /* `name:` is the callable declaration, while every repeated
             * `parameter:` field is a function-wide lexical binder. */
            return any_field_contains_node(parent, "parameter", node);
        }
        if (strcmp(kind, "function_definition") == 0) {
            /* `F[x \in S] == ...`: only quantifier_bound.intro binds. The set
             * expression S remains an ordinary identifier_ref usage. */
            for (TSNode bound = ts_node_parent(node);
                 !ts_node_is_null(bound) && !ts_node_eq(bound, parent);
                 bound = ts_node_parent(bound)) {
                if (strcmp(ts_node_type(bound), "quantifier_bound") == 0) {
                    return any_field_contains_node(bound, "intro", node);
                }
            }
            return false;
        }
        if (strcmp(kind, "bounded_quantification") == 0) {
            for (TSNode bound = ts_node_parent(node);
                 !ts_node_is_null(bound) && !ts_node_eq(bound, parent);
                 bound = ts_node_parent(bound)) {
                if (strcmp(ts_node_type(bound), "quantifier_bound") == 0) {
                    return any_field_contains_node(bound, "intro", node);
                }
            }
            return false;
        }
        if (strcmp(kind, "unbounded_quantification") == 0) {
            return any_field_contains_node(parent, "intro", node);
        }
    }
    return false;
}

static bool is_cobol_move_destination(TSNode node, TSTreeCursor *cursor) {
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (strcmp(ts_node_type(parent), "move_statement") != 0) {
            continue;
        }
        if (field_contains_node(parent, "destination", node) ||
            field_contains_node(parent, "target", node)) {
            return true;
        }
        uint32_t count = ts_node_named_child_count(parent);
        return count > 1 && named_child_contains(parent, count - 1, node);
    }
    return false;
}

/* Some grammars expose declaration roles as repeated/inherited fields. The
 * public child-by-field helper returns only one match, so inspect every direct
 * child and preserve the exact field role while allowing nested wrappers. */
static bool any_field_contains_node(TSNode parent, const char *field, TSNode node) {
    uint32_t count = ts_node_child_count(parent);
    for (uint32_t i = 0; i < count; i++) {
        const char *child_field = ts_node_field_name_for_child(parent, i);
        if (child_field && strcmp(child_field, field) == 0 &&
            node_contains(ts_node_child(parent, i), node)) {
            return true;
        }
    }
    return false;
}

static bool is_perl_lexical_declaration_binding(TSNode node, TSTreeCursor *cursor) {
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (strcmp(ts_node_type(parent), "variable_declaration") == 0) {
            /* Perl permits repeated `variables:` fields for `my ($a, $b)`;
             * inspect all direct field instances, not only the first. */
            return any_field_contains_node(parent, "variables", node);
        }
        if (strcmp(ts_node_type(parent), "assignment_expression") == 0) {
            return false;
        }
    }
    return false;
}

static bool is_cmake_function_parameter(TSNode node) {
    if (strcmp(ts_node_type(node), "unquoted_argument") != 0) {
        return false;
    }
    TSNode argument = ts_node_parent(node);
    TSNode arguments = ts_node_parent(argument);
    TSNode command = ts_node_parent(arguments);
    if (ts_node_is_null(argument) || strcmp(ts_node_type(argument), "argument") != 0 ||
        ts_node_is_null(arguments) || strcmp(ts_node_type(arguments), "argument_list") != 0 ||
        ts_node_is_null(command) ||
        (strcmp(ts_node_type(command), "function_command") != 0 &&
         strcmp(ts_node_type(command), "macro_command") != 0)) {
        return false;
    }
    uint32_t count = ts_node_named_child_count(arguments);
    for (uint32_t i = 1; i < count; i++) {
        if (node_contains(ts_node_named_child(arguments, i), node)) {
            return true;
        }
    }
    return false;
}

static bool fish_argument_marker(CBMExtractCtx *ctx, TSNode node) {
    char *text = cbm_node_text(ctx->arena, node, ctx->source);
    return text && (strcmp(text, "-a") == 0 || strcmp(text, "--argument") == 0 ||
                    strcmp(text, "--argument-names") == 0);
}

static bool is_fish_function_parameter(CBMExtractCtx *ctx, TSNode node, WalkState *state) {
    if (strcmp(ts_node_type(node), "word") != 0) {
        return false;
    }
    TSNode definition = ts_node_parent(node);
    const char *field =
        ts_node_is_null(definition) ? NULL : field_name_for_walk_node(state, definition, node);
    if (!field || strcmp(field, "option") != 0 ||
        strcmp(ts_node_type(definition), "function_definition") != 0) {
        return false;
    }
    for (TSNode previous = ts_node_prev_named_sibling(node); !ts_node_is_null(previous);
         previous = ts_node_prev_named_sibling(previous)) {
        char *text = cbm_node_text(ctx->arena, previous, ctx->source);
        if (!text || text[0] != '-') {
            continue;
        }
        return fish_argument_marker(ctx, previous);
    }
    return false;
}

static bool is_tcl_procedure_parameter(TSNode node) {
    TSNode argument = ts_node_parent(node);
    if (ts_node_is_null(argument) || strcmp(ts_node_type(argument), "argument") != 0 ||
        !any_field_contains_node(argument, "name", node)) {
        return false;
    }
    TSNode arguments = ts_node_parent(argument);
    TSNode procedure = ts_node_parent(arguments);
    return !ts_node_is_null(arguments) && strcmp(ts_node_type(arguments), "arguments") == 0 &&
           !ts_node_is_null(procedure) && strcmp(ts_node_type(procedure), "procedure") == 0 &&
           any_field_contains_node(procedure, "arguments", node);
}

static bool cfml_argument_tag_name_binding(CBMExtractCtx *ctx, TSNode node) {
    if (strcmp(ts_node_type(node), "attribute_value") != 0) {
        return false;
    }
    TSNode quoted = ts_node_parent(node);
    TSNode attribute = ts_node_parent(quoted);
    if (ts_node_is_null(attribute) || strcmp(ts_node_type(attribute), "cf_attribute") != 0) {
        return false;
    }
    TSNode attribute_name = cbm_find_child_by_kind(attribute, "cf_attribute_name");
    char *name_text = cbm_node_text(ctx->arena, attribute_name, ctx->source);
    if (!name_text || strcasecmp(name_text, "name") != 0) {
        return false;
    }
    TSNode tag = ts_node_parent(attribute);
    if (ts_node_is_null(tag) || strcmp(ts_node_type(tag), "cf_selfclose_tag") != 0) {
        return false;
    }
    char *tag_text = cbm_node_text(ctx->arena, tag, ctx->source);
    static const char argument_tag[] = "<cfargument";
    size_t prefix_length = sizeof(argument_tag) - 1U;
    if (!tag_text || strncasecmp(tag_text, argument_tag, prefix_length) != 0 ||
        (tag_text[prefix_length] != '\0' && !isspace((unsigned char)tag_text[prefix_length]) &&
         tag_text[prefix_length] != '>' && tag_text[prefix_length] != '/')) {
        return false;
    }
    for (TSNode parent = ts_node_parent(tag); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        if (strcmp(ts_node_type(parent), "cf_function_tag") == 0) {
            return true;
        }
    }
    return false;
}

/* Dart: the grammar's pattern nodes are the kinds ending in `_pattern`. */
static bool dart_pattern_kind(const char *kind) {
    static const char suffix[] = "_pattern";
    size_t len = strlen(kind);
    size_t slen = sizeof(suffix) - SKIP_ONE;
    return len > slen && strcmp(kind + len - slen, suffix) == 0;
}

/* Dart local names the generic climb does not see. An identifier binds as:
 * - the `name` of a local variable (initialized_variable_definition), or the
 *   name of a further declarator of it (its initialized_identifier children;
 *   top-level variables and fields use other nodes);
 * - the `name` of a for-in loop that declares it: a type, `var` or `final`
 *   comes before it (`for (x in xs)` assigns an existing variable);
 * - a catch parameter;
 * - a pattern variable: the name of any variable_pattern (`int k`, `var k`,
 *   `final k`), and a bare name (constant_pattern) only where the pattern
 *   declares: a pattern variable declaration or a for-in pattern. In a case
 *   a bare name is a constant, in a pattern assignment an existing local;
 *   `_` is the wildcard and binds nothing.
 * Parent steps go through the walk's occurrence cursor where there is one. */
static bool is_dart_local_binding(CBMExtractCtx *ctx, TSNode node, WalkState *state) {
    const char *nk = ts_node_type(node);
    if (strcmp(nk, "type_identifier") == 0) {
        TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
        TSNode parent;
        const char *field = NULL;
        if (!occurrence_parent(cursor, node, &parent, &field)) {
            return false;
        }
        if (strcmp(ts_node_type(parent), "type_alias") == 0) {
            TSNode alias_name = cbm_dart_type_alias_name(CBM_LANG_DART, parent);
            return !ts_node_is_null(alias_name) && ts_node_eq(alias_name, node);
        }
        return false;
    }
    if (strcmp(nk, "identifier") != 0) {
        return false;
    }
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    TSNode parent;
    const char *field = NULL;
    if (!occurrence_parent(cursor, node, &parent, &field)) {
        return false;
    }
    const char *parent_kind = ts_node_type(parent);
    if (strcmp(parent_kind, "initialized_variable_definition") == 0) {
        return field && strcmp(field, "name") == 0;
    }
    if (strcmp(parent_kind, "for_loop_parts") == 0) {
        return field && strcmp(field, "name") == 0 &&
               !ts_node_is_null(ts_node_prev_named_sibling(node));
    }
    if (strcmp(parent_kind, "catch_parameters") == 0 ||
        strcmp(parent_kind, "variable_pattern") == 0) {
        return true;
    }
    if (strcmp(parent_kind, "initialized_identifier") == 0) {
        TSNode grand;
        const char *grand_field = NULL;
        return ts_node_eq(ts_node_named_child(parent, 0), node) &&
               occurrence_parent(cursor, parent, &grand, &grand_field) &&
               strcmp(ts_node_type(grand), "initialized_variable_definition") == 0;
    }
    uint32_t start = ts_node_start_byte(node);
    if (strcmp(parent_kind, "constant_pattern") != 0 ||
        (ts_node_end_byte(node) == start + SKIP_ONE && ctx->source[start] == '_')) {
        return false;
    }
    TSNode current = parent;
    TSNode up;
    const char *up_field = NULL;
    while (occurrence_parent(cursor, current, &up, &up_field)) {
        const char *up_kind = ts_node_type(up);
        if (!dart_pattern_kind(up_kind)) {
            return strcmp(up_kind, "pattern_variable_declaration") == 0 ||
                   strcmp(up_kind, "for_loop_parts") == 0;
        }
        current = up;
    }
    return false;
}

/* Dart: the name of a member access (`.x`, `?.x`, `..x`), the member half of a
 * selector. It names a member of the receiver, never a local. */
static bool is_dart_member_half(CBMExtractCtx *ctx, WalkState *state, TSNode node) {
    if (ctx->language != CBM_LANG_DART || strcmp(ts_node_type(node), "identifier") != 0) {
        return false;
    }
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    TSNode parent;
    const char *field = NULL;
    if (!occurrence_parent(cursor, node, &parent, &field)) {
        return false;
    }
    const char *kind = ts_node_type(parent);
    return strcmp(kind, "unconditional_assignable_selector") == 0 ||
           strcmp(kind, "conditional_assignable_selector") == 0 ||
           strcmp(kind, "cascade_selector") == 0;
}

/* Java: a local name declared outside a declarator or a parameter list: the
 * variable of a for-each loop, a catch parameter, a resource of a try, and the
 * variable of a pattern (`o instanceof T x`, `case T x`, a record's component).
 * A resource that is only named (`try (reader)`) declares nothing. */
static bool is_java_local_binding(TSNode node, WalkState *state) {
    if (strcmp(ts_node_type(node), "identifier") != 0) {
        return false;
    }
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    TSNode parent;
    const char *field = NULL;
    if (!occurrence_parent(cursor, node, &parent, &field)) {
        return false;
    }
    static const char *const named[] = {"enhanced_for_statement", "catch_formal_parameter",
                                        "resource", "instanceof_expression", NULL};
    const char *kind = ts_node_type(parent);
    if (kind_in_exact_set(kind, named)) {
        return field && strcmp(field, "name") == 0;
    }
    /* The type in front is no identifier. */
    return strcmp(kind, "type_pattern") == 0 || strcmp(kind, "record_pattern_component") == 0;
}

/* Where such a name holds, `to` 0 when as long as the block around it. False for
 * the variable of a pattern: its condition has bound it (cbm_walk_java_patterns). */
static bool java_local_range(WalkState *state, TSNode node, uint32_t *from, uint32_t *to) {
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    TSNode owner = climb_parent(cursor, node);
    const char *kind = ts_node_is_null(owner) ? "" : ts_node_type(owner);
    *from = ts_node_end_byte(node);
    *to = 0;
    if (strcmp(kind, "catch_formal_parameter") == 0) {
        return true;
    }
    bool resource = strcmp(kind, "resource") == 0;
    if (!resource && strcmp(kind, "enhanced_for_statement") != 0) {
        return false;
    }
    if (resource) { /* under the specification, under the try */
        owner = climb_parent(cursor, climb_parent(cursor, owner));
    }
    TSNode body =
        ts_node_is_null(owner) ? owner : ts_node_child_by_field_name(owner, TS_FIELD("body"));
    if (!ts_node_is_null(body)) {
        *to = ts_node_end_byte(body);
        /* `for (T x : x.all())`: the header reads another x. */
        *from = resource ? *from : ts_node_start_byte(body);
    }
    return true;
}

/* Java: the class that declares `node` as the name of a field or of a record's
 * component; null for any other name. */
static TSNode java_member_class(WalkState *state, TSNode node) {
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    TSNode owner = climb_parent(cursor, node);
    const char *kind = ts_node_is_null(owner) ? "" : ts_node_type(owner);
    bool component = strcmp(kind, "formal_parameter") == 0;
    if (!component && strcmp(kind, "variable_declarator") != 0) {
        return (TSNode){0};
    }
    owner = climb_parent(cursor, owner);
    kind = ts_node_is_null(owner) ? "" : ts_node_type(owner);
    TSNode around = climb_parent(cursor, owner);
    bool member =
        component
            ? !ts_node_is_null(around) && strcmp(ts_node_type(around), "record_declaration") == 0
            : strcmp(kind, "field_declaration") == 0 || strcmp(kind, "constant_declaration") == 0;
    return member ? around : (TSNode){0};
}

/* Java: whose x the field half of `this.x` and its like names (CBMJavaOwner). */
static uint8_t java_member_owner(CBMExtractCtx *ctx, WalkState *state, TSNode node) {
    if (ctx->language != CBM_LANG_JAVA) {
        return CBM_JAVA_OWNER_NONE;
    }
    TSNode access;
    const char *field = NULL;
    return occurrence_parent(reset_occurrence_cursor(state, node), node, &access, &field) &&
                   field && strcmp(field, "field") == 0
               ? cbm_walk_java_owner(ctx, state, access)
               : CBM_JAVA_OWNER_NONE;
}

/* Java and Kotlin: the f of `X.f`, where X is a type other than the classes
 * around it (cbm_jvm_other_type). */
static bool is_member_of_other_type(CBMExtractCtx *ctx, WalkState *state, TSNode node) {
    bool java = ctx->language == CBM_LANG_JAVA;
    if (!java && ctx->language != CBM_LANG_KOTLIN) {
        return false;
    }
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    TSNode access;
    const char *field = NULL;
    if (!occurrence_parent(cursor, node, &access, &field)) {
        return false;
    }
    if (java) {
        return strcmp(ts_node_type(access), "field_access") == 0 && field &&
               strcmp(field, "field") == 0 &&
               cbm_jvm_other_type(ctx, ts_node_child_by_field_name(access, TS_FIELD("object")),
                                  state->enclosing_func_qn);
    }
    TSNode suffix = access;
    return strcmp(ts_node_type(suffix), "navigation_suffix") == 0 &&
           occurrence_parent(cursor, suffix, &access, &field) &&
           cbm_jvm_other_type(ctx, ts_node_named_child(access, 0), state->enclosing_func_qn);
}

static bool is_exact_language_binding(CBMExtractCtx *ctx, TSNode node, WalkState *state) {
    const char *kind = ts_node_type(node);
    switch (ctx->language) {
    case CBM_LANG_OCAML: {
        if (strcmp(kind, "value_pattern") != 0) {
            return false;
        }
        TSNode parameter = ts_node_parent(node);
        return !ts_node_is_null(parameter) && strcmp(ts_node_type(parameter), "parameter") == 0 &&
               field_contains_node(parameter, "pattern", node);
    }
    case CBM_LANG_SCSS: {
        if (strcmp(kind, "variable_name") != 0) {
            return false;
        }
        TSNode parameter = ts_node_parent(node);
        return !ts_node_is_null(parameter) && strcmp(ts_node_type(parameter), "parameter") == 0;
    }
    case CBM_LANG_FORM: {
        if (strcmp(kind, "parameter") != 0) {
            return false;
        }
        TSNode parameters = ts_node_parent(node);
        return !ts_node_is_null(parameters) &&
               strcmp(ts_node_type(parameters), "parameter_list") == 0;
    }
    case CBM_LANG_FUNC: {
        if (strcmp(kind, "parameter") != 0) {
            return false;
        }
        TSNode declaration = ts_node_parent(node);
        return !ts_node_is_null(declaration) &&
               strcmp(ts_node_type(declaration), "parameter_declaration") == 0 &&
               field_contains_node(declaration, "name", node);
    }
    case CBM_LANG_PERL:
        return is_perl_lexical_declaration_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_LANG_DART:
        return is_dart_local_binding(ctx, node, state);
    case CBM_LANG_JAVA:
        return is_java_local_binding(node, state);
    case CBM_LANG_CMAKE:
        return is_cmake_function_parameter(node);
    case CBM_LANG_FISH:
        return is_fish_function_parameter(ctx, node, state);
    case CBM_LANG_TCL:
        return is_tcl_procedure_parameter(node);
    case CBM_LANG_CFML:
        return cfml_argument_tag_name_binding(ctx, node);
    default:
        return false;
    }
}

static bool ancestor_field_binds(TSNode node, const char *container_kind, const char *const *fields,
                                 TSTreeCursor *cursor) {
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (strcmp(ts_node_type(parent), container_kind) != 0) {
            continue;
        }
        for (const char *const *field = fields; *field; field++) {
            if (any_field_contains_node(parent, *field, node)) {
                return true;
            }
        }
        return false;
    }
    return false;
}

static bool is_erlang_clause_binding(TSNode node, TSTreeCursor *cursor) {
    static const char *const fields[] = {"args", NULL};
    return ancestor_field_binds(node, "function_clause", fields, cursor);
}

static bool is_nix_function_binding(TSNode node, TSTreeCursor *cursor) {
    /* tree-sitter-nix names a simple `x: body` binder `universal`; set
     * destructuring uses the distinct `formals` field. */
    static const char *const fields[] = {"universal", "formals", NULL};
    return ancestor_field_binds(node, "function_expression", fields, cursor);
}

static bool is_lean_binder_name(TSNode node, TSTreeCursor *cursor) {
    static const char *const binder_kinds[] = {"explicit_binder", "implicit_binder",
                                               "instance_binder", NULL};
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (kind_in_exact_set(ts_node_type(parent), binder_kinds)) {
            return any_field_contains_node(parent, "name", node);
        }
    }
    return false;
}

static bool is_pascal_proc_binding(TSNode node, const char *kind, TSTreeCursor *cursor) {
    static const char *const fields[] = {"args", NULL};
    return ancestor_field_binds(node, kind, fields, cursor);
}

static bool is_teal_function_binding(TSNode node, TSTreeCursor *cursor) {
    TSNode arguments = {0};
    for (TSNode current = climb_parent(cursor, node); !ts_node_is_null(current);
         current = climb_parent(cursor, current)) {
        const char *kind = ts_node_type(current);
        if (ts_node_is_null(arguments) && strcmp(kind, "arguments") == 0) {
            arguments = current;
            continue;
        }
        if (strcmp(kind, "function_signature") == 0) {
            return !ts_node_is_null(arguments) &&
                   any_field_contains_node(current, "arguments", node);
        }
        if (strcmp(kind, "function_statement") == 0) {
            if (ts_node_is_null(arguments)) {
                return false;
            }
            TSNode signature = ts_node_child_by_field_name(current, TS_FIELD("signature"));
            return node_contains(signature, arguments);
        }
    }
    return false;
}

static bool is_commonlisp_defun_binding(TSNode node, TSTreeCursor *cursor) {
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (strcmp(ts_node_type(parent), "defun_header") != 0) {
            continue;
        }
        return field_contains_node(parent, "function_name", node) ||
               field_contains_node(parent, "lambda_list", node);
    }
    return false;
}

static bool is_hcl_attribute_binding(TSNode node, TSTreeCursor *cursor) {
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (strcmp(ts_node_type(parent), "attribute") == 0) {
            /* HCL's attribute production exposes no fields. The first named
             * child is its key; the expression is the second named child. */
            return named_child_contains(parent, 0, node);
        }
    }
    return false;
}

static bool is_matlab_argument_binding(TSNode node, TSTreeCursor *cursor) {
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "function_arguments") == 0 || strcmp(kind, "lambda_arguments") == 0) {
            return true;
        }
    }
    return false;
}

static bool is_vhdl_interface_binding(TSNode node, TSTreeCursor *cursor) {
    static const char *const interface_kinds[] = {
        "interface_constant_declaration", "interface_signal_declaration",
        "interface_variable_declaration", "interface_declaration", NULL};
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (kind_in_exact_set(ts_node_type(parent), interface_kinds)) {
            /* FIELD_COUNT does not name this role; every interface production
             * starts with its identifier_list before mode/type/default. */
            return named_child_contains(parent, 0, node);
        }
    }
    return false;
}

static bool is_pine_function_binding(TSNode node, TSTreeCursor *cursor) {
    static const char *const fields[] = {"argument", NULL};
    return ancestor_field_binds(node, "function_declaration_statement", fields, cursor);
}

/* Pkl declares names positionally: no production labels the declared identifier
 * with a `name` field, so the generic declared-container rule never binds them
 * and every method name, parameter name, and property name would be re-emitted
 * as an ordinary read of itself. Each container below holds its declared name
 * as named child 0; annotations, defaults, and bodies follow it and stay reads.
 * Resolve against the NEAREST container so a nested declaration's own name is
 * the only occurrence its parent can bind. */
static bool is_pkl_declaration_binding(TSNode node, TSTreeCursor *cursor) {
    static const char *const declaration_kinds[] = {"methodHeader",
                                                    "typedIdentifier",
                                                    "classProperty",
                                                    "objectProperty",
                                                    "clazz",
                                                    "typeAlias",
                                                    NULL};
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (kind_in_exact_set(ts_node_type(parent), declaration_kinds)) {
            return named_child_contains(parent, 0, node);
        }
    }
    return false;
}

static bool is_policy_binding(CBMExtractCtx *ctx, TSNode node, const CBMOccurrenceSpec *occurrence,
                              WalkState *state) {
    TSTreeCursor *cursor = NULL;
    switch (occurrence->policy) {
    case CBM_OCCURRENCE_LISP_DEF:
        return is_lisp_def_binding(ctx, node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_COMMONLISP_DEFUN:
        return is_commonlisp_defun_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_FENNEL_FN:
        return is_fennel_fn_binding(ctx, node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_ELIXIR_DEF:
        return is_elixir_def_binding(ctx, node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_JULIA_FUNCTION:
        return is_first_named_part_of(node, "function_definition", state);
    case CBM_OCCURRENCE_WOLFRAM_SET:
        return is_wolfram_lhs(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_TYPST_LET:
        return is_first_named_part_of(node, "let", state);
    case CBM_OCCURRENCE_AGDA_FUNCTION:
        cursor = binding_climb_cursor(ctx, state, node);
        for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
             parent = climb_parent(cursor, parent)) {
            if (strcmp(ts_node_type(parent), "lhs") == 0) {
                return true;
            }
        }
        return false;
    case CBM_OCCURRENCE_TLAPLUS_OPERATOR:
        return is_tlaplus_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_COBOL_MOVE:
        return is_cobol_move_destination(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_HCL_ATTRIBUTE:
        return is_hcl_attribute_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_ELM_VALUE:
        return is_first_named_part_of(node, "value_declaration", state);
    case CBM_OCCURRENCE_RESCRIPT_LET:
        return is_first_named_part_of(node, "let_binding", state);
    case CBM_OCCURRENCE_PURESCRIPT_LHS:
        return is_first_named_part_of(node, "function", state);
    case CBM_OCCURRENCE_NICKEL_LET:
        return is_first_named_part_of(node, "let_binding", state) ||
               is_first_named_part_of(node, "pattern_fun", state);
    case CBM_OCCURRENCE_ERLANG_CLAUSE:
        return is_erlang_clause_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_NIX_FUNCTION:
        return is_nix_function_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_MATLAB_ARGUMENTS:
        return is_matlab_argument_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_LEAN_BINDER:
        return is_lean_binder_name(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_PASCAL_PROC:
        return is_pascal_proc_binding(node, "declProc", binding_climb_cursor(ctx, state, node)) ||
               is_pascal_proc_binding(node, "defProc", binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_TEAL_FUNCTION:
        return is_teal_function_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_VHDL_INTERFACE:
        return is_vhdl_interface_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_PINE_FUNCTION:
        return is_pine_function_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_PKL_DECLARATION:
        return is_pkl_declaration_binding(node, binding_climb_cursor(ctx, state, node));
    case CBM_OCCURRENCE_LLVM_FUNCTION:
        cursor = binding_climb_cursor(ctx, state, node);
        for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
             parent = climb_parent(cursor, parent)) {
            if (strcmp(ts_node_type(parent), "function_header") == 0) {
                return field_contains_node(parent, "arguments", node);
            }
        }
        return false;
    case CBM_OCCURRENCE_STANDARD:
    default:
        return false;
    }
}

static bool elixir_binary_operator_binds(CBMExtractCtx *ctx, TSNode node) {
    if (ctx->language != CBM_LANG_ELIXIR || strcmp(ts_node_type(node), "binary_operator") != 0) {
        return false;
    }
    TSNode operator_node = ts_node_child_by_field_name(node, TS_FIELD("operator"));
    return text_equals(ctx, operator_node, "=") || text_equals(ctx, operator_node, "<-") ||
           text_equals(ctx, operator_node, "->") || text_equals(ctx, operator_node, "\\\\");
}

/* A declaration field whose symbols are reads, not the declared name.
 * A declaration container binds its name/pattern, not the symbols used by its
 * type annotation. Both TypeScript (`cfg: Config`) and Go (`cfg Config`)
 * expose that annotation through the exact `type` field; stop before the
 * whole-parameter binding rule can swallow `Config`. The emitted occurrence
 * remains an ordinary USAGE, never a callable reference merely because the
 * target happens to be a type. ST names a declaration's initializer
 * `initial_value` ("f : INT := g;"): a read like any value field, but
 * is_value_field stays generic, since Pine exposes a field of the same name
 * with its own occurrence policy. */
static bool is_non_binding_decl_field(const CBMExtractCtx *ctx, const char *field) {
    if (!field) {
        return false;
    }
    if (strcmp(field, "type") == 0) {
        return true;
    }
    return ctx->language == CBM_LANG_ST && strcmp(field, "initial_value") == 0;
}

static bool is_binding_occurrence(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec,
                                  WalkState *state) {
    const CBMOccurrenceSpec *occurrence = &occurrence_specs[ctx->language];
    if (is_exact_language_binding(ctx, node, state)) {
        return true;
    }
    if (is_policy_binding(ctx, node, occurrence, state)) {
        return true;
    }

    TSNode current = node;
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    CBMOccurrenceClimb *climb = cursor ? occurrence_climb_for(node, &state->binding_climb) : NULL;
    uint32_t depth = cursor ? state->walk_depth : 0;
    TSNode first_parent = {0};
    while (!ts_node_is_null(current)) {
        TSNode parent;
        const char *field;
        if (occurrence_climb_settled(climb, current, depth)) {
            break;
        }
        if (!occurrence_parent(cursor, current, &parent, &field)) {
            break;
        }
        depth--;
        if (ts_node_is_null(first_parent)) {
            first_parent = parent;
        }
        if (is_value_field(field)) {
            return false;
        }
        if (is_non_binding_decl_field(ctx, field)) {
            return false;
        }

        const char *kind = ts_node_type(parent);
        /* PL/SQL: `parameter` is a ref_call ARGUMENT wrapper (upstream grammar
         * naming), not a declaration; definition-side bindings use the distinct
         * parameter_declaration kind. Skip it so call arguments stay ordinary
         * value usages. */
        if (ctx->language == CBM_LANG_PLSQL && strcmp(kind, "parameter") == 0) {
            current = parent;
            continue;
        }
        if (kind_in_exact_set(kind, common_whole_binding_nodes) ||
            kind_in_exact_set(kind, occurrence->whole_binding_nodes)) {
            return true;
        }

        bool variable_container =
            spec->variable_node_types && cbm_kind_in_set(parent, spec->variable_node_types);
        if (ctx->language == CBM_LANG_ELIXIR && strcmp(kind, "binary_operator") == 0) {
            variable_container = elixir_binary_operator_binds(ctx, parent);
        }
        bool declared_container =
            kind_in_exact_set(kind, field_binding_nodes) ||
            (spec->function_node_types && cbm_kind_in_set(parent, spec->function_node_types)) ||
            (spec->class_node_types && cbm_kind_in_set(parent, spec->class_node_types)) ||
            (spec->field_node_types && cbm_kind_in_set(parent, spec->field_node_types)) ||
            variable_container;
        if (declared_container) {
            for (const char *const *binding_field = binding_fields; *binding_field;
                 binding_field++) {
                if (field_contains_node(parent, *binding_field, node)) {
                    return true;
                }
            }
        }
        current = parent;
    }
    if (climb && !ts_node_is_null(first_parent)) {
        *climb = (CBMOccurrenceClimb){first_parent, state->walk_depth - 1};
    }
    return false;
}

static bool assignment_reads_target(TSNode assignment) {
    static const char *const read_write_nodes[] = {"augmented_assignment",
                                                   "augmented_assignment_expression",
                                                   "compound_assignment_expr",
                                                   "compound_assignment_expression",
                                                   "operator_assignment",
                                                   "operator_assign",
                                                   "update_exp",
                                                   "postfix_unary_expression",
                                                   "prefix_unary_expression",
                                                   NULL};
    if (kind_in_exact_set(ts_node_type(assignment), read_write_nodes)) {
        return true;
    }
    static const char *const read_write_operators[] = {"+=",
                                                       "-=",
                                                       "*=",
                                                       "/=",
                                                       "%=",
                                                       "&=",
                                                       "|=",
                                                       "^=",
                                                       "<<=",
                                                       ">>=",
                                                       "?"
                                                       "?=",
                                                       "++",
                                                       "--",
                                                       NULL};
    uint32_t count = ts_node_child_count(assignment);
    for (uint32_t i = 0; i < count; i++) {
        if (kind_in_exact_set(ts_node_type(ts_node_child(assignment, i)), read_write_operators)) {
            return true;
        }
    }
    return false;
}

static bool is_write_occurrence(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec,
                                WalkState *state) {
    const CBMOccurrenceSpec *occurrence = &occurrence_specs[ctx->language];
    TSNode current = node;
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    CBMOccurrenceClimb *climb = cursor ? occurrence_climb_for(node, &state->write_climb) : NULL;
    uint32_t depth = cursor ? state->walk_depth : 0;
    TSNode first_parent = {0};
    while (!ts_node_is_null(current)) {
        TSNode parent;
        const char *field;
        if (occurrence_climb_settled(climb, current, depth)) {
            break;
        }
        if (!occurrence_parent(cursor, current, &parent, &field)) {
            break;
        }
        depth--;
        if (ts_node_is_null(first_parent)) {
            first_parent = parent;
        }
        if (is_value_field(field)) {
            return false;
        }
        bool assignment =
            (spec->assignment_node_types && cbm_kind_in_set(parent, spec->assignment_node_types)) ||
            kind_in_exact_set(ts_node_type(parent), occurrence->write_nodes);
        if (ctx->language == CBM_LANG_ELIXIR &&
            strcmp(ts_node_type(parent), "binary_operator") == 0) {
            assignment = elixir_binary_operator_binds(ctx, parent);
        }
        if (assignment) {
            if (assignment_reads_target(parent)) {
                return false;
            }
            if (ctx->language == CBM_LANG_LINKERSCRIPT &&
                strcmp(ts_node_type(parent), "assignment") == 0) {
                /* This grammar's assignment production has no field map. Its
                 * first direct child is the lhs, even when that child is the
                 * anonymous location-counter token `.`. */
                return ts_node_child_count(parent) > 0 &&
                       node_contains(ts_node_child(parent, 0), node);
            }
            TSNode left = ts_node_child_by_field_name(parent, TS_FIELD("left"));
            if (node_contains(left, node) || field_contains_node(parent, "target", node) ||
                field_contains_node(parent, "destination", node)) {
                return true;
            }
            return occurrence->first_named_child_is_write && named_child_contains(parent, 0, node);
        }
        current = parent;
    }
    if (climb && !ts_node_is_null(first_parent)) {
        *climb = (CBMOccurrenceClimb){first_parent, state->walk_depth - 1};
    }
    return false;
}

static bool is_argument_container_kind(const char *kind) {
    return kind && (strcmp(kind, "arguments") == 0 || strcmp(kind, "argument_list") == 0 ||
                    strcmp(kind, "value_arguments") == 0);
}

static bool is_labeled_argument_kind(const char *kind) {
    return kind && (strcmp(kind, "keyword_argument") == 0 || strcmp(kind, "named_argument") == 0 ||
                    strcmp(kind, "labeled_argument") == 0);
}

/* A named/labeled argument's key describes the callee parameter; it is not a
 * value read in the caller. Keep this separate from binding detection: the
 * label must neither emit USAGE nor create a caller-local lexical binding. */
static bool is_call_argument_label(TSNode node) {
    usage_slow_parent_fallback_test_note();
    for (TSNode current = node; !ts_node_is_null(current);) {
        TSNode parent = ts_node_parent(current);
        if (ts_node_is_null(parent)) {
            return false;
        }
        const char *parent_kind = ts_node_type(parent);
        if (is_labeled_argument_kind(parent_kind)) {
            return field_contains_node(parent, "name", node) ||
                   field_contains_node(parent, "label", node) ||
                   field_contains_node(parent, "key", node);
        }
        if (is_argument_container_kind(parent_kind)) {
            return false;
        }
        current = parent;
    }
    return false;
}

static bool is_call_argument_label_walk(TSNode node, WalkState *state) {
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    if (!cursor)
        return is_call_argument_label(node);
    CBMOccurrenceClimb *climb = occurrence_climb_for(node, &state->label_climb);
    uint32_t depth = state->walk_depth;
    TSNode first_parent = {0};
    TSNode current = node;
    while (!ts_node_is_null(current)) {
        TSNode parent;
        const char *field;
        if (occurrence_climb_settled(climb, current, depth) ||
            !occurrence_parent(cursor, current, &parent, &field))
            break;
        depth--;
        if (ts_node_is_null(first_parent))
            first_parent = parent;
        const char *parent_kind = ts_node_type(parent);
        if (is_labeled_argument_kind(parent_kind)) {
            return field && (strcmp(field, "name") == 0 || strcmp(field, "label") == 0 ||
                             strcmp(field, "key") == 0);
        }
        if (is_argument_container_kind(parent_kind))
            return false;
        current = parent;
    }
    if (climb && !ts_node_is_null(first_parent))
        *climb = (CBMOccurrenceClimb){first_parent, state->walk_depth - 1};
    return false;
}

static bool is_direct_argument_value(TSNode node) {
    /* A labeled argument (keyword_argument and kin) is itself what the call
     * site holds, so when `node` is its value the question moves one level up.
     * That step used to recurse; the loop asks it in place and takes the
     * slow-parent note once per level, as each recursive entry did. */
    for (;;) {
        usage_slow_parent_fallback_test_note();
        TSNode parent = ts_node_parent(node);
        if (ts_node_is_null(parent)) {
            return false;
        }
        if (is_labeled_argument_kind(ts_node_type(parent))) {
            TSNode value = ts_node_child_by_field_name(parent, TS_FIELD("value"));
            if (ts_node_is_null(value) || !ts_node_eq(value, node)) {
                return false;
            }
            node = parent;
            continue;
        }
        TSNode direct_arguments = ts_node_child_by_field_name(parent, TS_FIELD("arguments"));
        if (!ts_node_is_null(direct_arguments) && ts_node_eq(direct_arguments, node)) {
            return true;
        }
        if (is_argument_container_kind(ts_node_type(parent))) {
            return true;
        }
        const char *parent_kind = ts_node_type(parent);
        if (strcmp(parent_kind, "list_expression") == 0) {
            TSNode call = ts_node_parent(parent);
            if (!ts_node_is_null(call)) {
                TSNode arguments = ts_node_child_by_field_name(call, TS_FIELD("arguments"));
                return !ts_node_is_null(arguments) && ts_node_eq(arguments, parent);
            }
            return false;
        }
        if (strcmp(parent_kind, "argument") != 0 && strcmp(parent_kind, "value_argument") != 0) {
            return false;
        }
        TSNode grandparent = ts_node_parent(parent);
        return !ts_node_is_null(grandparent) &&
               is_argument_container_kind(ts_node_type(grandparent));
    }
}

/* The body of the walk above, entered one level in: for a caller that has
 * ALREADY stepped the cursor onto `parent` and knows which `field` of it the
 * node below occupies. A caller that climbed to find its site has that pair in
 * hand, and re-deriving it would mean either stepping the cursor twice or
 * paying ts_node_parent for what the cursor just told us. */
static bool is_direct_argument_value_from(TSNode parent, const char *field, TSTreeCursor *cursor) {
    for (;;) {
        const char *parent_kind = ts_node_type(parent);
        if (is_labeled_argument_kind(parent_kind)) {
            if (!field || strcmp(field, "value") != 0)
                return false;
            /* The labeled argument now has to be the argument value itself. */
            if (!occurrence_parent(cursor, parent, &parent, &field))
                return false;
            continue;
        }
        if (field && strcmp(field, "arguments") == 0)
            return true;
        if (is_argument_container_kind(parent_kind))
            return true;
        if (strcmp(parent_kind, "list_expression") == 0) {
            TSNode call;
            const char *list_field;
            return occurrence_parent(cursor, parent, &call, &list_field) && list_field &&
                   strcmp(list_field, "arguments") == 0;
        }
        if (strcmp(parent_kind, "argument") != 0 && strcmp(parent_kind, "value_argument") != 0) {
            return false;
        }
        TSNode grandparent;
        const char *argument_field;
        return occurrence_parent(cursor, parent, &grandparent, &argument_field) &&
               is_argument_container_kind(ts_node_type(grandparent));
    }
}

/* Cursor-backed counterpart for the unified walker. `cursor` must currently
 * point at `node`; it is consumed while walking toward the argument owner. */
static bool is_direct_argument_value_cursor(TSNode node, TSTreeCursor *cursor) {
    TSNode parent;
    const char *field;
    if (!occurrence_parent(cursor, node, &parent, &field))
        return false;
    return is_direct_argument_value_from(parent, field, cursor);
}

static bool is_direct_argument_value_walk(TSNode node, WalkState *state) {
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    return cursor ? is_direct_argument_value_cursor(node, cursor) : is_direct_argument_value(node);
}

static TSNode python_direct_callable_attribute_site(TSNode node) {
    usage_slow_parent_fallback_test_note();
    if (ts_node_is_null(node) || strcmp(ts_node_type(node), "attribute") != 0) {
        return (TSNode){0};
    }
    TSNode site = node;
    TSNode parent = ts_node_parent(site);
    while (!ts_node_is_null(parent) &&
           strcmp(ts_node_type(parent), "parenthesized_expression") == 0) {
        TSNode inner = ts_node_child_by_field_name(parent, TS_FIELD("expression"));
        if (ts_node_is_null(inner) && ts_node_named_child_count(parent) == 1) {
            inner = ts_node_named_child(parent, 0);
        }
        if (ts_node_is_null(inner) || !ts_node_eq(inner, site)) {
            return (TSNode){0};
        }
        site = parent;
        parent = ts_node_parent(site);
    }
    return is_direct_argument_value(site) ? site : (TSNode){0};
}

static bool language_may_stamp_exact_callable_value_candidate(CBMLanguage language) {
    switch (language) {
    case CBM_LANG_JAVASCRIPT:
    case CBM_LANG_TYPESCRIPT:
    case CBM_LANG_TSX:
    case CBM_LANG_ARKTS:
    case CBM_LANG_GO:
    case CBM_LANG_PYTHON:
    case CBM_LANG_C:
    case CBM_LANG_CPP:
    case CBM_LANG_CUDA:
    case CBM_LANG_RUST:
    case CBM_LANG_CSHARP:
    case CBM_LANG_KOTLIN:
        return true;
    default:
        return false;
    }
}

/* Direct identifiers and direct, statically-named TS member values passed as
 * arguments are narrow syntactic candidates only. A language LSP must still
 * prove one target at this exact occurrence before the graph upgrades USAGE to
 * CALL_REFERENCE; unresolved, reassigned, and composite expressions stay USAGE. */
/* One step up from `site`, on the walk cursor when the caller has one. Every
 * other language branch in call_reference_candidate_site climbs this way; C#
 * used ts_node_parent, which tree-sitter answers by descending from the ROOT,
 * so each step costs O(depth) with a child scan at every level. On the
 * generated .NET JIT tests — single expressions megabytes deep — that was
 * 18-48 us per visited node and ~85% of the whole unified walk (sampled
 * 2026-09-19: stamp_usage_site -> ts_node_parent ->
 * ts_node_child_with_descendant). Those files are also the ones the old CPU
 * deadline used to cut off mid-walk, so the slow path and the nondeterminism
 * it forced were the same defect seen from two ends. */
static bool csharp_site_parent(TSTreeCursor *cursor, TSNode site, TSNode *parent,
                               const char **field) {
    if (!cursor) {
        usage_slow_parent_fallback_test_note();
    }
    return occurrence_parent(cursor, site, parent, field);
}

static TSNode csharp_callable_value_site(TSNode node, TSNode parent, const char *parent_field,
                                         TSTreeCursor *cursor) {
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "identifier") != 0 && strcmp(kind, "simple_identifier") != 0) {
        return (TSNode){0};
    }

    /* The caller has already resolved node's parent (and the field it occupies)
     * with the cursor, so the climb starts from that pair instead of asking for
     * it again. Invariant below: `parent`/`field` always describe `site`. */
    TSNode site = node;
    const char *field = parent_field;
    if (!ts_node_is_null(parent) && strcmp(ts_node_type(parent), "generic_name") == 0) {
        TSNode name = ts_node_child_by_field_name(parent, TS_FIELD("name"));
        if (ts_node_is_null(name) && ts_node_named_child_count(parent) > 0) {
            name = ts_node_named_child(parent, 0);
        }
        if (ts_node_is_null(name) || !ts_node_eq(name, node)) {
            return (TSNode){0};
        }
        site = parent;
        if (!csharp_site_parent(cursor, site, &parent, &field)) {
            return (TSNode){0};
        }
    }

    if (!ts_node_is_null(parent) && strcmp(ts_node_type(parent), "member_access_expression") == 0) {
        TSNode member = ts_node_child_by_field_name(parent, TS_FIELD("name"));
        if (ts_node_is_null(member) || !ts_node_eq(member, site)) {
            return (TSNode){0};
        }
        site = parent;
        if (!csharp_site_parent(cursor, site, &parent, &field)) {
            return (TSNode){0};
        }
    }

    while (!ts_node_is_null(parent) &&
           strcmp(ts_node_type(parent), "parenthesized_expression") == 0) {
        TSNode inner = ts_node_child_by_field_name(parent, TS_FIELD("expression"));
        if (ts_node_is_null(inner) && ts_node_named_child_count(parent) == 1) {
            inner = ts_node_named_child(parent, 0);
        }
        if (ts_node_is_null(inner) || !ts_node_eq(inner, site)) {
            return (TSNode){0};
        }
        site = parent;
        if (!csharp_site_parent(cursor, site, &parent, &field)) {
            return (TSNode){0};
        }
    }

    /* The wrapper chain proves admission, but the semantic row is keyed to the
     * terminal method-name identifier. Keep the raw carrier on that leaf. */
    if (ts_node_is_null(parent)) {
        return (TSNode){0};
    }
    return is_direct_argument_value_from(parent, field, cursor) ? node : (TSNode){0};
}

/* Climb out of the parentheses wrapping a direct argument and return the
 * outermost wrapper, or null when the node is not a parenthesised direct
 * argument. Mirrors python_direct_callable_attribute_site so the bare
 * identifier and bound method forms agree on one occurrence. */
static TSNode paren_wrapped_direct_argument_site(TSNode node, TSNode parent, TSTreeCursor *cursor,
                                                 WalkState *state) {
    /* The caller already resolved `parent`; checking its kind first keeps the
     * common case (an identifier that is not parenthesised at all) free of any
     * extra parent resolution. Walking up with ts_node_parent here instead
     * costs one slow fallback per identifier in the file, which the linearity
     * guard in test_extraction.c rightly rejects. */
    if (ts_node_is_null(parent) || strcmp(ts_node_type(parent), "parenthesized_expression") != 0) {
        return (TSNode){0};
    }
    TSNode site = node;
    TSNode wrapper = parent;
    for (int depth = 0; depth < 64; depth++) {
        TSNode inner = ts_node_child_by_field_name(wrapper, TS_FIELD("expression"));
        if (ts_node_is_null(inner) && ts_node_named_child_count(wrapper) == 1) {
            inner = ts_node_named_child(wrapper, 0);
        }
        if (ts_node_is_null(inner) || !ts_node_eq(inner, site)) {
            return (TSNode){0};
        }
        site = wrapper;
        TSNode next = {0};
        const char *field = NULL;
        if (cursor) {
            if (!occurrence_parent(cursor, site, &next, &field)) {
                next = (TSNode){0};
            }
        } else {
            usage_slow_parent_fallback_test_note();
            next = ts_node_parent(site);
        }
        if (ts_node_is_null(next) || strcmp(ts_node_type(next), "parenthesized_expression") != 0) {
            break;
        }
        wrapper = next;
    }
    return is_direct_argument_value_walk(site, state) ? site : (TSNode){0};
}

static TSNode call_reference_candidate_site(CBMExtractCtx *ctx, TSNode node, const char *name,
                                            WalkState *state) {
    if (!ctx || !name || !language_may_stamp_exact_callable_value_candidate(ctx->language)) {
        return (TSNode){0};
    }
    const char *kind = ts_node_type(node);
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    TSNode parent = {0};
    const char *parent_field = NULL;
    if (!cursor) {
        usage_slow_parent_fallback_test_note();
    }
    /* Resolve the parent AND the field node occupies in it, on both paths. The
     * C# site walk below carries that field into the argument test, and
     * ts_node_parent on its own would leave it NULL there — silently losing the
     * "this node IS the arguments" case whenever no cursor is available. */
    (void)occurrence_parent(cursor, node, &parent, &parent_field);
    bool ts_family = ctx->language == CBM_LANG_JAVASCRIPT || ctx->language == CBM_LANG_TYPESCRIPT ||
                     ctx->language == CBM_LANG_TSX || ctx->language == CBM_LANG_ARKTS;
    if (ts_family && strcmp(kind, "property_identifier") == 0 && !ts_node_is_null(parent) &&
        strcmp(ts_node_type(parent), "member_expression") == 0) {
        TSNode property = ts_node_child_by_field_name(parent, TS_FIELD("property"));
        TSNode arguments = {0};
        const char *member_field = NULL;
        if (cursor) {
            (void)occurrence_parent(cursor, parent, &arguments, &member_field);
        } else {
            usage_slow_parent_fallback_test_note();
            arguments = ts_node_parent(parent);
        }
        return !ts_node_is_null(property) && ts_node_eq(property, node) &&
                       !ts_node_is_null(arguments) &&
                       strcmp(ts_node_type(arguments), "arguments") == 0
                   ? node
                   : (TSNode){0};
    }
    if (ctx->language == CBM_LANG_PYTHON && strcmp(kind, "identifier") == 0 &&
        !ts_node_is_null(parent) && strcmp(ts_node_type(parent), "attribute") == 0) {
        TSNode attribute = ts_node_child_by_field_name(parent, TS_FIELD("attribute"));
        return !ts_node_is_null(attribute) && ts_node_eq(attribute, node)
                   ? python_direct_callable_attribute_site(parent)
                   : (TSNode){0};
    }
    if (ctx->language == CBM_LANG_GO && strcmp(kind, "field_identifier") == 0 &&
        !ts_node_is_null(parent) && strcmp(ts_node_type(parent), "selector_expression") == 0) {
        TSNode field = ts_node_child_by_field_name(parent, TS_FIELD("field"));
        return !ts_node_is_null(field) && ts_node_eq(field, node) &&
                       (cursor ? is_direct_argument_value_cursor(parent, cursor)
                               : is_direct_argument_value(parent))
                   ? parent
                   : (TSNode){0};
    }
    if (ctx->language == CBM_LANG_RUST && strcmp(kind, "scoped_identifier") == 0) {
        return is_direct_argument_value_walk(node, state) ? node : (TSNode){0};
    }
    if (ctx->language == CBM_LANG_CSHARP) {
        return csharp_callable_value_site(node, parent, parent_field, cursor);
    }
    if (strcmp(kind, "identifier") != 0 && strcmp(kind, "simple_identifier") != 0) {
        return (TSNode){0};
    }
    /* Kotlin: a navigation member read (`obj.member`, and `value::member`,
     * which the vendored grammar also parses as navigation) is a candidate at
     * the member occurrence, so a receiver-typed LSP row can claim it instead
     * of the name-only registry fallback (maintainer decision, option B). With
     * no row at the occurrence the join finds nothing and behavior is exactly
     * as before. */
    if (ctx->language == CBM_LANG_KOTLIN && !ts_node_is_null(parent) &&
        strcmp(ts_node_type(parent), "navigation_suffix") == 0) {
        return node;
    }
    /* Python: the right-hand side of `callback = handler` is a genuine value
     * occurrence of handler, and when the LSP proves its exact callable
     * identity it becomes a CALL_REFERENCE like any proven argument value
     * (maintainer decision on the local-alias fixture). Bare identifier RHS
     * only, in lockstep with the row py_lsp.c emits -- a candidate the LSP
     * never matches would change nothing, but the asymmetry would be a trap. */
    if (ctx->language == CBM_LANG_PYTHON && !ts_node_is_null(parent) &&
        strcmp(ts_node_type(parent), "assignment") == 0) {
        TSNode right = ts_node_child_by_field_name(parent, TS_FIELD("right"));
        return !ts_node_is_null(right) && ts_node_eq(right, node) ? node : (TSNode){0};
    }
    if (is_direct_argument_value_walk(node, state)) {
        return node;
    }
    /* `f((handler))` passes handler just as directly as `f(handler)`. The
     * semantic row is recorded on the outermost parenthesised wrapper -- the
     * site python_direct_callable_attribute_site already returns for the bound
     * method form -- so climb to that same wrapper here. A bare identifier
     * previously stopped at the parentheses and became no candidate at all, so
     * the occurrence-exact join had nothing to join and a parenthesised
     * callable argument produced no reference. */
    return paren_wrapped_direct_argument_site(node, parent, cursor, state);
}

static char *reference_name(CBMExtractCtx *ctx, TSNode node) {
    char *name = cbm_node_text(ctx->arena, node, ctx->source);
    if (name && ctx->language == CBM_LANG_VB6) {
        /* A type character is no part of a VB6 name: `gPath$` reads gPath,
         * the name its definition carries (cbm_vb6_strip_type_suffix). */
        cbm_vb6_strip_type_suffix(name);
        return name;
    }
    if (!name || ctx->language != CBM_LANG_MAKEFILE ||
        strcmp(ts_node_type(node), "variable_reference") != 0) {
        return name;
    }

    /* Make exposes `$(watched)` as one named reference node.
     * Normalize only that grammar wrapper; the recorded site still spans the
     * exact source occurrence for occurrence-sensitive resolution. */
    size_t length = strlen(name);
    bool parenthesized = length > 3 && name[0] == '$' && name[1] == '(' && name[length - 1] == ')';
    return parenthesized ? cbm_arena_strndup(ctx->arena, name + 2, length - 3) : name;
}

static bool lexical_identifier_case_insensitive(CBMLanguage language) {
    switch (language) {
    case CBM_LANG_POWERSHELL:
    case CBM_LANG_FORTRAN:
    case CBM_LANG_ADA:
    case CBM_LANG_PASCAL:
    case CBM_LANG_COBOL:
    case CBM_LANG_VHDL:
    case CBM_LANG_VB6:
    case CBM_LANG_VISUALBASIC:
        return true;
    default:
        return false;
    }
}

static const char *lexical_binding_key(CBMExtractCtx *ctx, WalkState *state, const char *name) {
    if (!ctx || !name) {
        return name;
    }
    /* Preserve language namespaces: Perl sigils and Vim prefixes distinguish
     * different variables. Tcl's grammar is asymmetric (`name` versus
     * `$name`), so unwrap only that language-defined reference sigil. */
    if (ctx->language == CBM_LANG_TCL && name[0] == '$') {
        name++;
    }
    if (!lexical_identifier_case_insensitive(ctx->language)) {
        return name;
    }
    size_t n = strlen(name);
    char *folded = (char *)cbm_arena_alloc(ctx->arena, n + 1U);
    if (!folded) {
        if (state) {
            state->lexical_binding_tracking_failed = true;
        }
        return NULL;
    }
    for (size_t i = 0; i < n; i++) {
        folded[i] = (char)tolower((unsigned char)name[i]);
    }
    folded[n] = '\0';
    return folded;
}

static void stamp_usage_site(CBMExtractCtx *ctx, CBMUsage *usage, TSNode node, const char *name,
                             WalkState *state) {
    TSNode candidate_site = call_reference_candidate_site(ctx, node, name, state);
    TSNode site = ts_node_is_null(candidate_site) ? node : candidate_site;
    usage->site_start_byte = ts_node_start_byte(site);
    usage->site_end_byte = ts_node_end_byte(site);
    usage->may_be_call_reference = !ts_node_is_null(candidate_site);
}

static const CBMLexicalScope *usage_lexical_scope(const WalkState *state, uint32_t id) {
    return state && id > 0 && id <= (uint32_t)state->lexical_scope_count
               ? &state->lexical_scopes[id - 1U]
               : NULL;
}

static uint32_t active_lexical_scope_id(const WalkState *state) {
    if (!state) {
        return 0;
    }
    for (int i = state->scope_top - 1; i >= 0; i--) {
        if (state->scopes[i].lexical_scope_id != 0) {
            return state->scopes[i].lexical_scope_id;
        }
    }
    return state->root_lexical_scope_id;
}

static uint32_t lexical_ancestor_of_kind(const WalkState *state, uint32_t start_id,
                                         bool want_function, bool want_block);

/* One step up: on the occurrence cursor when there is one, else with
 * ts_node_parent, which descends from the ROOT, so a climb costs O(depth^2). */
static TSNode usage_parent_step(TSTreeCursor *cursor, TSNode current) {
    if (cursor) {
        return ts_tree_cursor_goto_parent(cursor) ? ts_tree_cursor_current_node(cursor)
                                                  : (TSNode){0};
    }
    usage_slow_parent_fallback_test_note();
    return ts_node_parent(current);
}

/* Asked for every Python usage, and a deep expression puts O(depth) parents
 * above each one: climbed on the walk cursor. */
static bool python_default_value_reference(WalkState *state, TSNode node) {
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    for (TSNode parent = usage_parent_step(cursor, node); !ts_node_is_null(parent);
         parent = usage_parent_step(cursor, parent)) {
        const char *kind = ts_node_type(parent);
        /* A nested executable scope inside the default owns its own lookups;
         * only a direct default expression is evaluated in the declaring
         * function's structural parent namespace. */
        if (strcmp(kind, "lambda") == 0 || strcmp(kind, "list_comprehension") == 0 ||
            strcmp(kind, "set_comprehension") == 0 ||
            strcmp(kind, "dictionary_comprehension") == 0 ||
            strcmp(kind, "generator_expression") == 0) {
            return false;
        }
        if ((strcmp(kind, "default_parameter") == 0 ||
             strcmp(kind, "typed_default_parameter") == 0) &&
            (field_contains_node(parent, "value", node) ||
             field_contains_node(parent, "default", node))) {
            return true;
        }
    }
    return false;
}

static uint32_t usage_lexical_scope_id_for_node(CBMExtractCtx *ctx, WalkState *state, TSNode node) {
    uint32_t scope_id = active_lexical_scope_id(state);
    if (!ctx || ctx->language != CBM_LANG_PYTHON || !python_default_value_reference(state, node)) {
        return scope_id;
    }
    uint32_t function_id = lexical_ancestor_of_kind(state, scope_id, true, false);
    const CBMLexicalScope *function_scope = usage_lexical_scope(state, function_id);
    /* Method bodies intentionally skip their class lookup parent, but Python
     * evaluates the method's default expressions while the class namespace is
     * executing. Use structural ownership here, not body lookup ownership. */
    return function_scope ? function_scope->parent_id : scope_id;
}

static uint32_t lexical_ancestor_of_kind(const WalkState *state, uint32_t start_id,
                                         bool want_function, bool want_block) {
    uint32_t id = start_id;
    int remaining = state ? state->lexical_scope_count : 0;
    while (id != 0 && remaining-- > 0) {
        const CBMLexicalScope *scope = usage_lexical_scope(state, id);
        if (!scope) {
            return 0;
        }
        bool function_scope = scope->kind == CBM_LEXICAL_SCOPE_FUNCTION ||
                              scope->kind == CBM_LEXICAL_SCOPE_COMPREHENSION;
        bool block_scope = scope->kind == CBM_LEXICAL_SCOPE_BLOCK;
        if ((want_function && function_scope) || (want_block && block_scope)) {
            return id;
        }
        id = scope->parent_id;
    }
    return 0;
}

static uint32_t python_nearest_namespace(const WalkState *state, uint32_t start_id) {
    uint32_t id = start_id;
    int remaining = state ? state->lexical_scope_count : 0;
    while (id != 0 && remaining-- > 0) {
        const CBMLexicalScope *scope = usage_lexical_scope(state, id);
        if (!scope) {
            return 0;
        }
        if (scope->kind == CBM_LEXICAL_SCOPE_FUNCTION ||
            scope->kind == CBM_LEXICAL_SCOPE_COMPREHENSION ||
            scope->kind == CBM_LEXICAL_SCOPE_CLASS || scope->kind == CBM_LEXICAL_SCOPE_MODULE) {
            return id;
        }
        id = scope->parent_id;
    }
    return 0;
}

static bool ensure_lexical_binding_capacity(WalkState *state) {
    if (!state->lexical_bindings) {
        state->lexical_bindings = state->inline_lexical_bindings;
        state->lexical_binding_capacity = INLINE_LEXICAL_BINDINGS;
        memset(state->inline_lexical_bindings, 0, sizeof(state->inline_lexical_bindings));
    }
    if (state->lexical_binding_count < state->lexical_binding_capacity) {
        return true;
    }
    if (state->lexical_binding_capacity > INT32_MAX / PAIR_LEN) {
        state->lexical_binding_tracking_failed = true;
        return false;
    }
    int new_capacity = state->lexical_binding_capacity * PAIR_LEN;
    CBMLexicalBinding *grown =
        (CBMLexicalBinding *)cbm_arena_alloc(state->arena, (size_t)new_capacity * sizeof(*grown));
    if (!grown) {
        state->lexical_binding_tracking_failed = true;
        return false;
    }
    memcpy(grown, state->lexical_bindings, (size_t)state->lexical_binding_count * sizeof(*grown));
    state->lexical_bindings = grown;
    state->lexical_binding_capacity = new_capacity;
    return true;
}

static bool lexical_ancestor_kind(TSNode node, const char *kind, TSTreeCursor *cursor) {
    for (TSNode parent = usage_parent_step(cursor, node); !ts_node_is_null(parent);
         parent = usage_parent_step(cursor, parent)) {
        if (strcmp(ts_node_type(parent), kind) == 0) {
            return true;
        }
    }
    return false;
}

/* Is `node` a name listed by a Python global/nonlocal statement? The grammar
 * makes those names direct children of the statement, so in a tree without
 * errors one parent step on the walk cursor answers it. Error recovery can put a
 * name under an ERROR child of the statement, so a tree with errors climbs all
 * the way, on the cursor as well: asked for every Python identifier, a climb by
 * ts_node_parent, which descends from the ROOT each time, is cubic in one deep
 * expression. */
static CBMPythonDirectiveKind python_scope_directive_kind(CBMExtractCtx *ctx, WalkState *state,
                                                          TSNode node) {
    if (ts_node_has_error(ctx->root)) {
        if (lexical_ancestor_kind(node, "global_statement", reset_occurrence_cursor(state, node))) {
            return CBM_PYTHON_DIRECTIVE_GLOBAL;
        }
        return lexical_ancestor_kind(node, "nonlocal_statement",
                                     reset_occurrence_cursor(state, node))
                   ? CBM_PYTHON_DIRECTIVE_NONLOCAL
                   : 0;
    }
    TSNode parent;
    const char *field;
    if (!occurrence_parent(reset_occurrence_cursor(state, node), node, &parent, &field)) {
        return 0;
    }
    const char *kind = ts_node_type(parent);
    if (strcmp(kind, "global_statement") == 0) {
        return CBM_PYTHON_DIRECTIVE_GLOBAL;
    }
    return strcmp(kind, "nonlocal_statement") == 0 ? CBM_PYTHON_DIRECTIVE_NONLOCAL : 0;
}

static TSNode declared_function_name_owner(TSNode node, const CBMLangSpec *spec,
                                           TSTreeCursor *cursor) {
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (spec->function_node_types && cbm_kind_in_set(parent, spec->function_node_types)) {
            return field_contains_node(parent, "name", node) ? parent : (TSNode){0};
        }
    }
    return (TSNode){0};
}

static TSNode declared_class_name_owner(TSNode node, const CBMLangSpec *spec,
                                        TSTreeCursor *cursor) {
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (spec->class_node_types && cbm_kind_in_set(parent, spec->class_node_types)) {
            return field_contains_node(parent, "name", node) ? parent : (TSNode){0};
        }
    }
    return (TSNode){0};
}

static bool ensure_python_directive_capacity(WalkState *state) {
    if (!state->python_directives) {
        state->python_directives = state->inline_python_directives;
        state->python_directive_capacity = INLINE_PYTHON_DIRECTIVES;
        memset(state->inline_python_directives, 0, sizeof(state->inline_python_directives));
    }
    if (state->python_directive_count < state->python_directive_capacity) {
        return true;
    }
    if (state->python_directive_capacity > INT32_MAX / PAIR_LEN) {
        state->lexical_binding_tracking_failed = true;
        return false;
    }
    int new_capacity = state->python_directive_capacity * PAIR_LEN;
    CBMPythonDirective *grown =
        (CBMPythonDirective *)cbm_arena_alloc(state->arena, (size_t)new_capacity * sizeof(*grown));
    if (!grown) {
        state->lexical_binding_tracking_failed = true;
        return false;
    }
    memcpy(grown, state->python_directives, (size_t)state->python_directive_count * sizeof(*grown));
    state->python_directives = grown;
    state->python_directive_capacity = new_capacity;
    return true;
}

static void record_python_directive(WalkState *state, uint32_t function_scope_id, const char *name,
                                    CBMPythonDirectiveKind kind) {
    if (!function_scope_id || !name || !ensure_python_directive_capacity(state)) {
        return;
    }
    for (int i = 0; i < state->python_directive_count; i++) {
        CBMPythonDirective *directive = &state->python_directives[i];
        if (directive->function_scope_id == function_scope_id &&
            strcmp(directive->name, name) == 0) {
            directive->kind = (uint8_t)kind;
            return;
        }
    }
    CBMPythonDirective *directive = &state->python_directives[state->python_directive_count++];
    directive->function_scope_id = function_scope_id;
    directive->name = name;
    directive->kind = (uint8_t)kind;
}

static CBMPythonDirectiveKind python_directive_for(const WalkState *state,
                                                   uint32_t function_scope_id, const char *name) {
    for (int i = state ? state->python_directive_count - 1 : -1; i >= 0; i--) {
        const CBMPythonDirective *directive = &state->python_directives[i];
        if (directive->function_scope_id == function_scope_id && directive->name &&
            strcmp(directive->name, name) == 0) {
            return (CBMPythonDirectiveKind)directive->kind;
        }
    }
    return 0;
}

static uint32_t python_enclosing_function_namespace(const WalkState *state,
                                                    uint32_t inner_function_id) {
    const CBMLexicalScope *inner = usage_lexical_scope(state, inner_function_id);
    uint32_t id = inner ? inner->parent_id : 0;
    int remaining = state ? state->lexical_scope_count : 0;
    while (id != 0 && remaining-- > 0) {
        const CBMLexicalScope *scope = usage_lexical_scope(state, id);
        if (!scope) {
            return 0;
        }
        if (scope->kind == CBM_LEXICAL_SCOPE_FUNCTION ||
            scope->kind == CBM_LEXICAL_SCOPE_COMPREHENSION) {
            return id;
        }
        id = scope->parent_id;
    }
    return 0;
}

static bool binding_is_parameter(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec,
                                 TSTreeCursor *cursor) {
    const CBMOccurrenceSpec *occurrence = &occurrence_specs[ctx->language];
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        const char *kind = ts_node_type(parent);
        if (kind_in_exact_set(kind, common_whole_binding_nodes) ||
            kind_in_exact_set(kind, occurrence->whole_binding_nodes)) {
            return true;
        }
        if (spec->function_node_types && cbm_kind_in_set(parent, spec->function_node_types)) {
            return field_contains_node(parent, "parameter", node) ||
                   field_contains_node(parent, "parameters", node);
        }
    }
    return false;
}

static bool js_var_binding(TSNode node) {
    for (TSNode parent = ts_node_parent(node); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        const char *kind = ts_node_type(parent);
        if (strcmp(kind, "variable_declaration") == 0) {
            return true;
        }
        if (strcmp(kind, "lexical_declaration") == 0) {
            return false;
        }
    }
    return false;
}

static uint32_t js_binding_scope(const WalkState *state, uint32_t current, bool is_var) {
    uint32_t scope = lexical_ancestor_of_kind(state, current, is_var, !is_var);
    if (!scope && !is_var)
        scope = lexical_ancestor_of_kind(state, current, true, false);
    return scope ? scope : state->root_lexical_scope_id;
}

static bool js_family_language(CBMLanguage language) {
    return language == CBM_LANG_JAVASCRIPT || language == CBM_LANG_TYPESCRIPT ||
           language == CBM_LANG_TSX || language == CBM_LANG_ARKTS;
}

/* Require a direct loader with a literal module specifier. */
static bool js_loader_call(CBMExtractCtx *ctx, TSNode call) {
    if (ts_node_is_null(call) || strcmp(ts_node_type(call), "call_expression") != 0)
        return false;
    TSNode fn = ts_node_child_by_field_name(call, TS_FIELD("function"));
    if (ts_node_is_null(fn) || strcmp(ts_node_type(fn), "identifier") != 0)
        return false;
    uint32_t start = ts_node_start_byte(fn), end = ts_node_end_byte(fn);
    if (end > (uint32_t)ctx->source_len)
        return false;
    const char *name = ctx->source + start;
    size_t len = end - start;
    if (!(len == sizeof("require") - 1 && !memcmp(name, "require", len)) &&
        !(len >= sizeof("loadPackage") - 1 &&
          !memcmp(name, "loadPackage", sizeof("loadPackage") - 1)))
        return false;
    TSNode args = ts_node_child_by_field_name(call, TS_FIELD("arguments"));
    if (ts_node_is_null(args))
        return false;
    TSNode module = ts_node_named_child(args, 0);
    return !ts_node_is_null(module) && strcmp(ts_node_type(module), "string") == 0;
}

/* Does a JS/TS declarator's initializer clearly make a value no project
 * definition is named for? A call or `new` (`useCallback(...)`, `useState()`),
 * a literal, an object, array or template literal. Everything else may alias a
 * real function and keeps the short-name match: an identifier
 * (`const h = originalH`), a member access, `x.bind(...)`, and any
 * parenthesised, cast, conditional or logical initializer (not looked into). */
static bool js_value_makes_value(CBMExtractCtx *ctx, TSNode value) {
    const char *kind = ts_node_type(value);
    if (strcmp(kind, "call_expression") == 0) {
        TSNode callee = ts_node_child_by_field_name(value, TS_FIELD("function"));
        if (!ts_node_is_null(callee) && strcmp(ts_node_type(callee), "member_expression") == 0) {
            return !text_equals(ctx, ts_node_child_by_field_name(callee, TS_FIELD("property")),
                                "bind");
        }
        return true;
    }
    static const char *const value_kinds[] = {
        "new_expression", "string",    "template_string", "number", "true",  "false",
        "null",           "undefined", "regex",           "object", "array", NULL};
    for (int k = 0; value_kinds[k]; k++) {
        if (strcmp(kind, value_kinds[k]) == 0) {
            return true;
        }
    }
    return false;
}

/* True when a JS/TS binding names no definition of the project: a parameter,
 * a declarator whose initializer clearly makes a value (js_value_makes_value:
 * `const save = useCallback(...)`), or an array-pattern element
 * (`const [open, setOpen] = useState()`). The declaration chose the name, so a
 * project function that merely shares it is unrelated.
 *
 * Deliberately NOT flagged: a nested function declaration and a function-valued
 * declarator (real definitions), an initializer that may alias a function
 * (`const h = originalH`, `x.bind(...)`, a wrapped or conditional one), a
 * renamed object-pattern value and a declarator without initializer (assigned
 * later, unknown). A shorthand from a factory call can name a real
 * member in the factory's module (js_bind_factory_calls). */
static bool js_binding_names_no_definition(CBMExtractCtx *ctx, TSNode node, bool parameter) {
    if (parameter) {
        return true;
    }
    TSNode parent = ts_node_parent(node);
    if (ts_node_is_null(parent)) {
        return false;
    }
    const char *kind = ts_node_type(parent);
    if (strcmp(kind, "array_pattern") == 0) {
        return true;
    }
    if (strcmp(kind, "variable_declarator") != 0) {
        return false;
    }
    TSNode name = ts_node_child_by_field_name(parent, TS_FIELD("name"));
    TSNode value = ts_node_child_by_field_name(parent, TS_FIELD("value"));
    return !ts_node_is_null(name) && ts_node_eq(name, node) && !ts_node_is_null(value) &&
           js_value_makes_value(ctx, value);
}

/* `value` without the parentheses, casts and `!` around it. */
static TSNode js_bare_value(TSNode value) {
    static const char *const wrappers[] = {"parenthesized_expression", "as_expression",
                                           "satisfies_expression", "non_null_expression", NULL};
    while (!ts_node_is_null(value) && kind_in_exact_set(ts_node_type(value), wrappers)) {
        value = ts_node_named_child(value, 0);
    }
    return value;
}

static bool js_next_node(TSTreeCursor *cursor, bool descend);

static bool js_same_text(const CBMExtractCtx *ctx, TSNode a, TSNode b) {
    uint32_t length = ts_node_end_byte(a) - ts_node_start_byte(a);
    return ts_node_end_byte(b) - ts_node_start_byte(b) == length &&
           memcmp(ctx->source + ts_node_start_byte(a), ctx->source + ts_node_start_byte(b),
                  length) == 0;
}

/* Whether the constant `name` is a component of its own: its value is a function or a class, or
 * wraps or chooses one of that same name, which the graph holds under it
 * (`const Row = memo(forwardRef(function Row() {..}))`). One pass over the calls of the value
 * and their arguments, at any depth, into no body. */
static bool js_value_is_component(CBMExtractCtx *ctx, TSNode value, TSNode name) {
    static const char *const components[] = {"arrow_function", "function_expression",
                                             "generator_function", "class", NULL};
    static const char *const calls[] = {"call_expression",
                                        "arguments",
                                        "parenthesized_expression",
                                        "as_expression",
                                        "satisfies_expression",
                                        "non_null_expression",
                                        "ternary_expression",
                                        "binary_expression",
                                        NULL};
    value = js_bare_value(value);
    if (ts_node_is_null(value) || kind_in_exact_set(ts_node_type(value), components)) {
        return !ts_node_is_null(value);
    }
    TSTreeCursor cursor = ts_tree_cursor_new(value);
    bool found = false;
    for (bool more = true; more && !found;) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        if (kind_in_exact_set(kind, components)) {
            TSNode own = ts_node_child_by_field_name(node, TS_FIELD("name"));
            found = !ts_node_is_null(own) && js_same_text(ctx, own, name);
        }
        more = js_next_node(&cursor, kind_in_exact_set(kind, calls));
    }
    ts_tree_cursor_delete(&cursor);
    return found;
}

static const char *const js_patterns[] = {"object_pattern",
                                          "array_pattern",
                                          "pair_pattern",
                                          "assignment_pattern",
                                          "object_assignment_pattern",
                                          "rest_pattern",
                                          NULL};

static bool js_has_elements(const CBMExtractCtx *ctx) {
    return ctx->language == CBM_LANG_TSX || ctx->language == CBM_LANG_JAVASCRIPT;
}

/* JSX files: say on `binding`, the one of `node`, whether it gives the name to something that is
 * no component of the project. A parameter, a name out of a pattern (with a default too), and the
 * variable of a loop or a catch hide whatever else has the name. A constant is its value
 * (js_value_is_component), and what comes out of `require('./row')` is an import. */
static void js_note_component(CBMExtractCtx *ctx, WalkState *state, TSNode node, bool parameter,
                              CBMLexicalBinding *binding) {
    static const char *const names[] = {"identifier", "shorthand_property_identifier_pattern",
                                        NULL};
    static const char *const classes[] = {"class_declaration", "abstract_class_declaration", NULL};
    static const char *const parameters[] = {"formal_parameters", "required_parameter",
                                             "optional_parameter", "arrow_function", NULL};
    if (!js_has_elements(ctx)) {
        return;
    }
    TSTreeCursor *cursor = binding_climb_cursor(ctx, state, node);
    TSNode parent = climb_parent(cursor, node);
    /* `type Row = ..`, `(p: Row)` and `{ Row: r }` bind no value named Row, a class does */
    binding->js_no_value =
        !kind_in_exact_set(ts_node_type(node), names) &&
        (ts_node_is_null(parent) || !kind_in_exact_set(ts_node_type(parent), classes));
    if (binding->js_no_value) {
        return;
    }
    bool pattern = false;
    while (!ts_node_is_null(parent) && kind_in_exact_set(ts_node_type(parent), js_patterns)) {
        pattern = true;
        parent = climb_parent(cursor, parent);
    }
    if (ts_node_is_null(parent)) {
        return;
    }
    const char *kind = ts_node_type(parent);
    if (parameter) {
        binding->js_no_value = !kind_in_exact_set(kind, parameters); /* `(p: typeof Row)` */
        binding->js_no_component = binding->js_no_namespace = !binding->js_no_value;
        return;
    }
    if (strcmp(kind, "for_in_statement") == 0 || strcmp(kind, "catch_clause") == 0) {
        binding->js_no_component = binding->js_no_namespace = true;
    }
    if (strcmp(kind, "variable_declarator") != 0) {
        return;
    }
    TSNode value = ts_node_child_by_field_name(parent, TS_FIELD("value"));
    TSNode loaded = js_bare_value(value);
    while (!ts_node_is_null(loaded) && strcmp(ts_node_type(loaded), "member_expression") == 0) {
        loaded = js_bare_value(ts_node_child_by_field_name(loaded, TS_FIELD("object")));
    }
    if (ts_node_is_null(value) || js_loader_call(ctx, loaded)) {
        return;
    }
    binding->js_no_namespace = pattern;
    binding->js_no_component = pattern || !js_value_is_component(ctx, value, node);
}

static bool import_kind_matches(TSNode node, const CBMLangSpec *spec) {
    /* Like the unified walker, preserve ordinary expressions in CFML tags. */
    return spec->language != CBM_LANG_CFML &&
           ((spec->import_node_types && cbm_kind_in_set(node, spec->import_node_types)) ||
            (spec->import_from_types && cbm_kind_in_set(node, spec->import_from_types)));
}

static TSNode nearest_import_ancestor(TSNode node, const CBMLangSpec *spec) {
    for (TSNode parent = ts_node_parent(node); !ts_node_is_null(parent);
         parent = ts_node_parent(parent)) {
        if (import_kind_matches(parent, spec)) {
            return parent;
        }
    }
    return (TSNode){0};
}

static TSNode first_named_leaf(TSNode node) {
    while (!ts_node_is_null(node) && ts_node_named_child_count(node) > 0) {
        node = ts_node_named_child(node, 0);
    }
    return node;
}

static bool import_alias_contains(TSNode node, TSNode boundary) {
    for (TSNode parent = ts_node_parent(node);
         !ts_node_is_null(parent) && !ts_node_eq(parent, boundary);
         parent = ts_node_parent(parent)) {
        if (field_contains_node(parent, "alias", node)) {
            return true;
        }
    }
    return false;
}

static bool rust_use_list_has_direct_self(TSNode list) {
    uint32_t count = ts_node_named_child_count(list);
    for (uint32_t i = 0; i < count; i++) {
        if (strcmp(ts_node_type(ts_node_named_child(list, i)), "self") == 0) {
            return true;
        }
    }
    return false;
}

/* Import subtrees are excluded from ordinary usage emission, but their local
 * names still participate in lexical lookup. Keep this classifier narrow: it
 * identifies only the binding side, never a module path or imported source
 * name. */
static bool is_import_binding_occurrence(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec) {
    TSNode boundary = nearest_import_ancestor(node, spec);
    if (ts_node_is_null(boundary)) {
        return false;
    }
    /* Rust's extern-crate alias is a direct field of the import boundary,
     * unlike the nested alias containers used by Python and ES imports. */
    if (field_contains_node(boundary, "alias", node)) {
        return true;
    }
    if (import_alias_contains(node, boundary)) {
        return true;
    }

    switch (ctx->language) {
    case CBM_LANG_PYTHON: {
        const char *boundary_kind = ts_node_type(boundary);
        if (strcmp(boundary_kind, "future_import_statement") == 0) {
            return false;
        }
        for (TSNode parent = ts_node_parent(node);
             !ts_node_is_null(parent) && !ts_node_eq(parent, boundary);
             parent = ts_node_parent(parent)) {
            /* In an aliased import, only the alias binds. */
            if (strcmp(ts_node_type(parent), "aliased_import") == 0) {
                return false;
            }
        }
        bool from_import = strcmp(boundary_kind, "import_from_statement") == 0;
        if (from_import) {
            if (field_contains_node(boundary, "module_name", node) ||
                field_contains_node(boundary, "module", node)) {
                return false;
            }
            /* Older Python grammar variants omit the module field. Their first
             * named child is still the source module, never a local binding. */
            if (ts_node_named_child_count(boundary) > 1 &&
                node_contains(ts_node_named_child(boundary, 0), node)) {
                return false;
            }
            return strcmp(ts_node_type(node), "identifier") == 0;
        }

        TSNode entry = node;
        TSNode parent = ts_node_parent(entry);
        while (!ts_node_is_null(parent) && !ts_node_eq(parent, boundary)) {
            entry = parent;
            parent = ts_node_parent(parent);
        }
        TSNode first = first_named_leaf(entry);
        return !ts_node_is_null(first) && ts_node_eq(first, node);
    }
    case CBM_LANG_JAVASCRIPT:
    case CBM_LANG_TYPESCRIPT:
    case CBM_LANG_TSX:
    case CBM_LANG_ARKTS: {
        if (strcmp(ts_node_type(boundary), "import_statement") != 0) {
            return false;
        }
        for (TSNode parent = ts_node_parent(node);
             !ts_node_is_null(parent) && !ts_node_eq(parent, boundary);
             parent = ts_node_parent(parent)) {
            const char *kind = ts_node_type(parent);
            if (strcmp(kind, "import_specifier") == 0) {
                TSNode alias = ts_node_child_by_field_name(parent, TS_FIELD("alias"));
                if (!ts_node_is_null(alias)) {
                    return false;
                }
                return field_contains_node(parent, "name", node) ||
                       ts_node_eq(first_named_leaf(parent), node);
            }
            if (strcmp(kind, "namespace_import") == 0) {
                return field_contains_node(parent, "name", node) ||
                       ts_node_eq(first_named_leaf(parent), node);
            }
            if (strcmp(kind, "import_clause") == 0) {
                /* A direct identifier is the default import. Named and
                 * namespace imports were handled by their inner containers. */
                return ts_node_eq(first_named_leaf(parent), node);
            }
            if (strcmp(kind, "import_require_clause") == 0) {
                /* TypeScript `import local = require("module")` and
                 * `import local = Namespace.member` put the binding first.
                 * Current grammar variants expose only the source field, so
                 * retain the first-leaf fallback as the exact role check. */
                return field_contains_node(parent, "name", node) ||
                       ts_node_eq(first_named_leaf(parent), node);
            }
        }
        return false;
    }
    case CBM_LANG_RUST: {
        TSNode boundary_alias = ts_node_child_by_field_name(boundary, TS_FIELD("alias"));
        if (!ts_node_is_null(boundary_alias) && field_contains_node(boundary, "name", node)) {
            /* `extern crate source as local` binds only local. */
            return false;
        }
        bool terminal = false;
        for (TSNode parent = ts_node_parent(node);
             !ts_node_is_null(parent) && !ts_node_eq(parent, boundary);
             parent = ts_node_parent(parent)) {
            if (field_contains_node(parent, "path", node)) {
                /* `use foo::{self}` imports the module itself under the final
                 * segment of the prefix (`foo`). An aliased `self as x` is a
                 * use_as_clause child rather than a direct self entry and is
                 * already handled by the alias rule above. */
                if (strcmp(ts_node_type(parent), "scoped_use_list") == 0 &&
                    strcmp(ts_node_type(node), "identifier") == 0) {
                    TSNode path = ts_node_child_by_field_name(parent, TS_FIELD("path"));
                    TSNode list = ts_node_child_by_field_name(parent, TS_FIELD("list"));
                    bool terminal_path = terminal || ts_node_eq(path, node);
                    if (terminal_path && !ts_node_is_null(list) &&
                        rust_use_list_has_direct_self(list)) {
                        return true;
                    }
                }
                return false;
            }
            if (field_contains_node(parent, "name", node)) {
                terminal = true;
            }
        }
        return terminal || strcmp(ts_node_type(node), "identifier") == 0;
    }
    default:
        return false;
    }
}

static uint32_t lexical_import_scope(const WalkState *state, uint32_t start_id) {
    uint32_t id = start_id;
    int remaining = state ? state->lexical_scope_count : 0;
    while (id != 0 && remaining-- > 0) {
        const CBMLexicalScope *scope = usage_lexical_scope(state, id);
        if (!scope) {
            return 0;
        }
        if (scope->kind == CBM_LEXICAL_SCOPE_MODULE || scope->kind == CBM_LEXICAL_SCOPE_FUNCTION ||
            scope->kind == CBM_LEXICAL_SCOPE_COMPREHENSION ||
            scope->kind == CBM_LEXICAL_SCOPE_BLOCK) {
            return id;
        }
        id = scope->parent_id;
    }
    return 0;
}

/* Dart: an initializing formal (`this.v`, `super.v`) declares no local of the
 * constructor's body; there `v` is the member. */
static bool dart_initializing_formal(TSNode node, TSTreeCursor *cursor) {
    TSNode parent = climb_parent(cursor, node);
    const char *kind = ts_node_is_null(parent) ? "" : ts_node_type(parent);
    return strcmp(kind, "constructor_param") == 0 || strcmp(kind, "super_formal_parameter") == 0;
}

/* Dart: a local function is `local_function_declaration > lambda_expression >
 * function_signature`, and the lambda has a scope of its own around the
 * signature's. The name binds the block around the declaration: climb out of
 * every scope that lies inside the lambda. */
static uint32_t dart_local_function_scope(const WalkState *state, uint32_t scope_id,
                                          TSNode signature) {
    TSNode lambda = ts_node_parent(signature);
    if (ts_node_is_null(lambda) || strcmp(ts_node_type(lambda), "lambda_expression") != 0) {
        return scope_id;
    }
    uint32_t start = ts_node_start_byte(lambda);
    uint32_t end = ts_node_end_byte(lambda);
    const CBMLexicalScope *scope = usage_lexical_scope(state, scope_id);
    int remaining = state->lexical_scope_count;
    while (scope && scope->start_byte >= start && scope->end_byte <= end && remaining-- > 0) {
        scope = usage_lexical_scope(state, scope->parent_id);
    }
    return scope ? lexical_ancestor_of_kind(state, scope->id, true, true) : 0;
}

/* Dart: the scope of a local binding, and where its activity ends before that
 * scope does (`active_end`, 0 = with the scope). A catch parameter belongs to
 * the scope around the try statement and lasts to the end of its catch body,
 * the block after the clause. A case's pattern variable lasts to the end of
 * its branch: the `if` consequence (a statement or a collection element), the
 * switch case or the switch expression arm. The variable of a collection
 * `for` lasts to the end of its element. */
static uint32_t dart_local_binding_scope(const WalkState *state, TSNode node, uint32_t current_id,
                                         uint32_t *active_end, TSTreeCursor *cursor) {
    *active_end = 0;
    uint32_t scope_id = lexical_ancestor_of_kind(state, current_id, true, true);
    TSNode parent = climb_parent(cursor, node);
    if (ts_node_is_null(parent)) {
        return scope_id;
    }
    if (strcmp(ts_node_type(parent), "catch_parameters") == 0) {
        /* The cursor leaves `parent` here; every path below returns. */
        TSNode clause = climb_parent(cursor, parent);
        TSNode body = ts_node_is_null(clause) ? clause : ts_node_next_named_sibling(clause);
        const CBMLexicalScope *own = usage_lexical_scope(state, scope_id);
        if (ts_node_is_null(body) || strcmp(ts_node_type(body), "block") != 0 || !own ||
            own->start_byte != ts_node_start_byte(clause) ||
            own->end_byte != ts_node_end_byte(clause)) {
            return scope_id;
        }
        *active_end = ts_node_end_byte(body);
        return lexical_ancestor_of_kind(state, own->parent_id, true, true);
    }
    TSNode context = parent;
    while (!ts_node_is_null(context) && dart_pattern_kind(ts_node_type(context))) {
        context = climb_parent(cursor, context);
    }
    const char *context_kind = ts_node_is_null(context) ? "" : ts_node_type(context);
    if (strcmp(context_kind, "if_statement") == 0 || strcmp(context_kind, "if_element") == 0) {
        TSNode branch = ts_node_child_by_field_name(context, TS_FIELD("consequence"));
        *active_end = ts_node_end_byte(ts_node_is_null(branch) ? context : branch);
    } else if (strcmp(context_kind, "switch_statement_case") == 0 ||
               strcmp(context_kind, "switch_expression_case") == 0) {
        *active_end = ts_node_end_byte(context);
    } else if (strcmp(context_kind, "for_loop_parts") == 0) {
        TSNode owner = climb_parent(cursor, context);
        if (!ts_node_is_null(owner) && strcmp(ts_node_type(owner), "for_element") == 0) {
            *active_end = ts_node_end_byte(owner);
        }
    }
    return scope_id;
}

/* One deferred binding of `name` in `scope_id`, active from `active_start` to
 * `active_end` (0 = the scope's finalized end), hiding the reads and/or the
 * member accesses of its name. */
static void append_lexical_binding(WalkState *state, uint32_t scope_id, uint32_t active_start,
                                   uint32_t active_end, const char *name, bool hides_reads,
                                   bool hides_members) {
    if (!usage_lexical_scope(state, scope_id) || !ensure_lexical_binding_capacity(state)) {
        return;
    }
    CBMLexicalBinding *binding = &state->lexical_bindings[state->lexical_binding_count++];
    binding->scope_id = scope_id;
    binding->active_start = active_start;
    binding->active_end = active_end;
    binding->name = name;
    binding->hides_reads = hides_reads;
    binding->hides_members = hides_members;
    binding->names_no_definition = false;
    binding->names_local_value = false;
    binding->names_definition = false;
    binding->js_name_byte = 0;
    binding->js_local_target = false;
    binding->js_loader = false;
    binding->js_no_component = false;
    binding->js_no_namespace = false;
    binding->js_no_value = false;
    binding->js_elements_only = false;
}

/* Java: the scope around a class inside a block, 0 for any other class. */
static uint32_t java_scope_around(const WalkState *state, uint32_t scope_id, TSNode class_node) {
    uint32_t start = ts_node_is_null(class_node) ? 0 : ts_node_start_byte(class_node);
    const CBMLexicalScope *scope = start ? usage_lexical_scope(state, scope_id) : NULL;
    while (scope && scope->start_byte >= start) {
        scope = usage_lexical_scope(state, scope->parent_id);
    }
    return scope ? lexical_ancestor_of_kind(state, scope->id, true, true) : 0;
}

/* Java: `name` is a member of a class inside the scope `around`. In that class it
 * is what the bare name means. Behind it `t.x` may be that member,
 * too, with `t` an object of the class, so there ".x" is bound. */
static void java_bind_inner_member(WalkState *state, uint32_t around, TSNode class_node,
                                   const char *name) {
    uint32_t end = ts_node_end_byte(class_node);
    append_lexical_binding(state, around, ts_node_start_byte(class_node), end, name, true, true);
    const char *of_object = cbm_arena_sprintf(state->arena, ".%s", name);
    if (of_object) {
        append_lexical_binding(state, around, end, 0, of_object, true, true);
        state->java_inner_members = true;
    }
}

/* Fortran: whether the declaration of `node` gives it dimensions, on the name
 * (`integer :: level(3)`) or on the whole statement (`integer, dimension(3) ::
 * level`). Without any, `INTEGER TAX` may just as well state the result type of
 * an external function, and `TAX(I)` calls it. */
static bool fortran_declares_array(CBMExtractCtx *ctx, TSNode node) {
    TSNode declarator = ts_node_parent(node);
    if (ts_node_is_null(declarator)) {
        return false;
    }
    if (strcmp(ts_node_type(declarator), "sized_declarator") == 0) {
        /* `level(n)`: the name comes first, `n` is a read */
        return ts_node_eq(ts_node_named_child(declarator, 0), node);
    }
    TSNode declaration = node;
    enum { FORTRAN_DECLARATOR_DEPTH = 4 };
    for (int depth = 0; depth < FORTRAN_DECLARATOR_DEPTH && !ts_node_is_null(declaration) &&
                        strcmp(ts_node_type(declaration), "variable_declaration") != 0;
         depth++) {
        declaration = ts_node_parent(declaration);
    }
    if (ts_node_is_null(declaration) ||
        strcmp(ts_node_type(declaration), "variable_declaration") != 0) {
        return false;
    }
    /* The qualifiers stand before the names: stop at the first declarator,
     * so `integer :: a, b, c` does not cost names times names. */
    bool dimension = false;
    TSTreeCursor cursor = ts_tree_cursor_new(declaration);
    for (bool more = ts_tree_cursor_goto_first_child(&cursor); more && !dimension;
         more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        const char *field = ts_tree_cursor_current_field_name(&cursor);
        if (field && strcmp(field, "declarator") == 0) {
            break;
        }
        TSNode child = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(child), "type_qualifier") == 0) {
            const char *text = cbm_node_text(ctx->arena, child, ctx->source);
            dimension = text && strncasecmp(text, "dimension", sizeof("dimension") - 1) == 0;
        }
    }
    ts_tree_cursor_delete(&cursor);
    return dimension;
}

static void record_lexical_binding(CBMExtractCtx *ctx, WalkState *state, TSNode node,
                                   const CBMLangSpec *spec, const char *raw_name,
                                   bool import_binding) {
    if (!ctx || !state || !raw_name || !raw_name[0] || state->lexical_binding_tracking_failed) {
        return;
    }
    /* Java: no parameter and no function's or class's name: nothing to climb for. */
    bool java_local = ctx->language == CBM_LANG_JAVA && is_java_local_binding(node, state);
    bool parameter = !java_local &&
                     binding_is_parameter(ctx, node, spec, binding_climb_cursor(ctx, state, node));
    if (ctx->language == CBM_LANG_VIMSCRIPT && parameter && !strchr(raw_name, ':')) {
        raw_name = cbm_arena_sprintf(ctx->arena, "a:%s", raw_name);
        if (!raw_name) {
            state->lexical_binding_tracking_failed = true;
            return;
        }
    }
    const char *name = lexical_binding_key(ctx, state, raw_name);
    if (!name || !name[0]) {
        return;
    }
    /* Dart: an initializing formal declares no local of the body. */
    bool dart = ctx->language == CBM_LANG_DART;
    if (dart && dart_initializing_formal(node, binding_climb_cursor(ctx, state, node))) {
        return;
    }
    /* Dart: what the binding hides. A type name inside a parameter
     * (`Linter linter`, `List<Job> jobs`) hides no read of the type: the
     * grammar gives the type no field of its own, so the climb that finds the
     * parameter finds its type too. A member access is hidden only by what
     * hid it before Dart's local names were bound: a parameter of a function,
     * method, closure or local function, the type in such a parameter, and a
     * local function's name inside that local function. */
    bool hides_reads = !(dart && parameter && strcmp(ts_node_type(node), "type_identifier") == 0);
    bool hides_members = !(dart && is_dart_local_binding(ctx, node, state));
    if (ctx->language == CBM_LANG_JAVA && !java_local) {
        /* A method's name hides no field (JLS 6.4.1). */
        TSNode declared = climb_parent(reset_occurrence_cursor(state, node), node);
        if (!ts_node_is_null(declared) &&
            strcmp(ts_node_type(declared), "method_declaration") == 0) {
            return;
        }
        /* A member of a class inside a block holds in that class. */
        TSNode java_class = java_member_class(state, node);
        uint32_t around = java_scope_around(state, active_lexical_scope_id(state), java_class);
        if (around != 0) {
            java_bind_inner_member(state, around, java_class, name);
            return;
        }
        hides_members = false;
    } else if (java_local) {
        hides_members = false;
    }

    uint32_t current_id = active_lexical_scope_id(state);
    uint32_t scope_id = 0;
    uint32_t active_start = ts_node_end_byte(node);
    uint32_t active_end = 0;
    bool whole_scope = false;
    TSNode function_declaration = {0};
    TSNode class_declaration = {0};
    if (!java_local) {
        function_declaration =
            declared_function_name_owner(node, spec, binding_climb_cursor(ctx, state, node));
        class_declaration =
            declared_class_name_owner(node, spec, binding_climb_cursor(ctx, state, node));
    }

    CBMPythonDirectiveKind scope_directive =
        ctx->language == CBM_LANG_PYTHON ? python_scope_directive_kind(ctx, state, node) : 0;
    if (scope_directive) {
        uint32_t function_id = lexical_ancestor_of_kind(state, current_id, true, false);
        record_python_directive(state, function_id, name, scope_directive);
        return;
    }

    if (!ts_node_is_null(function_declaration)) {
        uint32_t function_id = lexical_ancestor_of_kind(state, current_id, true, false);
        const CBMLexicalScope *function_scope = usage_lexical_scope(state, function_id);
        uint32_t parent_id = function_scope ? function_scope->parent_id : 0;
        if (ctx->language == CBM_LANG_PYTHON) {
            scope_id = python_nearest_namespace(state, parent_id);
            const CBMLexicalScope *owner = usage_lexical_scope(state, scope_id);
            if (!owner || (owner->kind != CBM_LEXICAL_SCOPE_FUNCTION &&
                           owner->kind != CBM_LEXICAL_SCOPE_COMPREHENSION)) {
                return;
            }
        } else {
            scope_id = lexical_ancestor_of_kind(state, parent_id, true, true);
            if (ctx->language == CBM_LANG_DART) {
                uint32_t own_id = scope_id;
                scope_id = dart_local_function_scope(state, scope_id, function_declaration);
                /* The binding the name had before, in the local function's own
                 * scope, still hides a member access of its name there. */
                const CBMLexicalScope *own = usage_lexical_scope(state, own_id);
                if (own && own_id != scope_id) {
                    append_lexical_binding(state, own_id, own->start_byte, 0, name, false, true);
                    hides_members = false;
                }
            }
        }
        /* Top-level/class callable declarations are themselves semantic
         * targets, not local-value blockers. Nested declarations still bind
         * their enclosing executable scope and must block raw-name fallback. */
        if (scope_id == 0) {
            return;
        }
        whole_scope = true;
    } else if (ctx->language == CBM_LANG_PYTHON && !ts_node_is_null(class_declaration)) {
        uint32_t class_id = python_nearest_namespace(state, current_id);
        const CBMLexicalScope *class_scope = usage_lexical_scope(state, class_id);
        scope_id = python_nearest_namespace(state, class_scope ? class_scope->parent_id : 0);
        const CBMLexicalScope *owner = usage_lexical_scope(state, scope_id);
        if (!owner || (owner->kind != CBM_LEXICAL_SCOPE_FUNCTION &&
                       owner->kind != CBM_LEXICAL_SCOPE_COMPREHENSION)) {
            return;
        }
        whole_scope = true;
    } else if (parameter) {
        scope_id = lexical_ancestor_of_kind(state, current_id, true, false);
        whole_scope = true;
        /* Dart: a constructor, getter, setter or operator binds its parameters
         * in the scope the walk opens for it alone (no QN, see the split
         * signature in extract_unified.c); nothing hid a member access there. */
        if (dart && scope_id != 0 && scope_id == state->split_function_scope_id &&
            !state->split_function_qn) {
            hides_members = false;
        }
    } else if (ctx->language == CBM_LANG_PYTHON) {
        uint32_t namespace_id = python_nearest_namespace(state, current_id);
        const CBMLexicalScope *namespace_scope = usage_lexical_scope(state, namespace_id);
        uint32_t function_id =
            namespace_scope && (namespace_scope->kind == CBM_LEXICAL_SCOPE_FUNCTION ||
                                namespace_scope->kind == CBM_LEXICAL_SCOPE_COMPREHENSION)
                ? namespace_id
                : lexical_ancestor_of_kind(state, current_id, true, false);
        CBMPythonDirectiveKind directive = python_directive_for(state, function_id, name);
        if (directive == CBM_PYTHON_DIRECTIVE_GLOBAL) {
            scope_id = state->root_lexical_scope_id;
        } else if (directive == CBM_PYTHON_DIRECTIVE_NONLOCAL) {
            scope_id = python_enclosing_function_namespace(state, function_id);
        } else {
            scope_id = namespace_id;
        }
        const CBMLexicalScope *owner = usage_lexical_scope(state, scope_id);
        if (!owner) {
            return;
        }
        whole_scope = directive == 0 && (owner->kind == CBM_LEXICAL_SCOPE_FUNCTION ||
                                         owner->kind == CBM_LEXICAL_SCOPE_COMPREHENSION);
    } else if (ctx->language == CBM_LANG_POWERSHELL) {
        scope_id = lexical_ancestor_of_kind(state, current_id, true, false);
        whole_scope = true;
    } else if (js_family_language(ctx->language)) {
        scope_id = js_binding_scope(state, current_id, js_var_binding(node));
        whole_scope = true; /* var hoisting and let/const TDZ */
    } else if (ctx->language == CBM_LANG_RUST && import_binding) {
        scope_id = lexical_import_scope(state, current_id);
        if (scope_id == 0) {
            scope_id = state->root_lexical_scope_id;
        }
        /* A Rust use/extern-crate declaration is an item whose name is in
         * scope for the complete containing block or module, independent of
         * textual declaration order. */
        whole_scope = true;
    } else if (ctx->language == CBM_LANG_DART) {
        scope_id = dart_local_binding_scope(state, node, current_id, &active_end,
                                            binding_climb_cursor(ctx, state, node));
        if (scope_id == 0) {
            scope_id = state->root_lexical_scope_id;
        }
    } else {
        scope_id = lexical_ancestor_of_kind(state, current_id, true, true);
        if (scope_id == 0) {
            scope_id = state->root_lexical_scope_id;
        }
        if (java_local && !java_local_range(state, node, &active_start, &active_end)) {
            return;
        }
    }
    const CBMLexicalScope *scope = usage_lexical_scope(state, scope_id);
    if (!scope || (!hides_reads && !hides_members)) {
        return;
    }
    /* An active end of zero means "the finalized end of this concrete scope".
     * Split signature/body languages extend the scope after parameters are
     * seen. Dart and Java end some bindings earlier (dart_local_binding_scope,
     * java_local_range). */
    int count_before = state->lexical_binding_count;
    append_lexical_binding(state, scope_id, whole_scope ? scope->start_byte : active_start,
                           active_end, name, hides_reads, hides_members);
    if (state->lexical_binding_count > count_before &&
        cbm_lang_indexes_with_parens(ctx->language)) {
        CBMLexicalBinding *binding = &state->lexical_bindings[count_before];
        binding->names_definition =
            import_binding || !ts_node_is_null(function_declaration) ||
            (!ts_node_is_null(class_declaration) &&
             /* Ada lists its variables among the class kinds */
             strcmp(ts_node_type(class_declaration), "object_declaration") != 0);
        binding->names_local_value =
            !binding->names_definition &&
            (ctx->language != CBM_LANG_FORTRAN || fortran_declares_array(ctx, node));
    }
    if (state->lexical_binding_count > count_before && js_family_language(ctx->language)) {
        CBMLexicalBinding *binding = &state->lexical_bindings[count_before];
        binding->js_name_byte = ts_node_start_byte(node) + 1;
        if (!import_binding && ts_node_is_null(function_declaration)) {
            js_note_component(ctx, state, node, parameter, binding);
        }
        binding->names_no_definition = !import_binding && ts_node_is_null(function_declaration) &&
                                       js_binding_names_no_definition(ctx, node, parameter);
        if (binding->names_no_definition && !parameter) {
            TSNode decl = ts_node_parent(node);
            binding->js_loader =
                js_loader_call(ctx, ts_node_child_by_field_name(decl, TS_FIELD("value")));
        }
    }
}

/* The name `b` of `{ a: b }` or `{ a: b = 1 }` in a JS/TS object pattern. */
static bool js_renamed_member(TSNode node, TSTreeCursor *cursor) {
    TSNode parent = climb_parent(cursor, node);
    if (!ts_node_is_null(parent) && strcmp(ts_node_type(parent), "assignment_pattern") == 0 &&
        field_contains_node(parent, "left", node)) {
        node = parent;
        parent = climb_parent(cursor, node);
    }
    return !ts_node_is_null(parent) && strcmp(ts_node_type(parent), "pair_pattern") == 0 &&
           field_contains_node(parent, "value", node);
}

/* JS family: `take` in `const { take } = api` or `function f({ take })`. The
 * member may be a method, so a bare `take()` can still reach one: record the
 * name for CBMCall.js_callee_unbound. It hides nothing, as before. */
static void js_note_destructured_member(CBMExtractCtx *ctx, WalkState *state, TSNode node,
                                        const CBMLangSpec *spec) {
    char *name = cbm_node_text(ctx->arena, node, ctx->source);
    if (!name || !name[0]) {
        state->lexical_binding_tracking_failed |= !name;
        return;
    }
    uint32_t current_id = active_lexical_scope_id(state);
    bool parameter = binding_is_parameter(ctx, node, spec, binding_climb_cursor(ctx, state, node));
    uint32_t scope_id = parameter ? lexical_ancestor_of_kind(state, current_id, true, false)
                                  : js_binding_scope(state, current_id, js_var_binding(node));
    const CBMLexicalScope *scope = usage_lexical_scope(state, scope_id);
    int count_before = state->lexical_binding_count;
    if (scope) {
        append_lexical_binding(state, scope_id, scope->start_byte, 0, name, false, false);
    }
    if (state->lexical_binding_count > count_before) {
        js_note_component(ctx, state, node, parameter, &state->lexical_bindings[count_before]);
    }
}

/* JSX files: `Row` of `for (const Row of rows)` and of `catch (Row)`, also out of a pattern. It is
 * noted for the elements alone; what a plain call makes of such a name stays as it is. Only an
 * upper-case name can be an element's. */
static void js_note_loop_variable(CBMExtractCtx *ctx, WalkState *state, TSNode node) {
    if (!js_has_elements(ctx) || strcmp(ts_node_type(node), "identifier") != 0) {
        return;
    }
    char first = ctx->source[ts_node_start_byte(node)];
    if (first < 'A' || first > 'Z') {
        return;
    }
    TSTreeCursor *cursor = binding_climb_cursor(ctx, state, node);
    TSNode inner = node;
    TSNode parent = climb_parent(cursor, node);
    while (!ts_node_is_null(parent) && kind_in_exact_set(ts_node_type(parent), js_patterns)) {
        /* not the key of `{ key: Row }`, nor the default of `Row = Other` */
        TSNode key = ts_node_child_by_field_name(parent, TS_FIELD("key"));
        TSNode other = ts_node_child_by_field_name(parent, TS_FIELD("right"));
        if ((!ts_node_is_null(key) && ts_node_eq(key, inner)) ||
            (!ts_node_is_null(other) && ts_node_eq(other, inner))) {
            return;
        }
        inner = parent;
        parent = climb_parent(cursor, parent);
    }
    const char *kind = ts_node_is_null(parent) ? "" : ts_node_type(parent);
    TSNode variable = {0};
    if (strcmp(kind, "catch_clause") == 0) {
        variable = ts_node_child_by_field_name(parent, TS_FIELD("parameter"));
    } else if (strcmp(kind, "for_in_statement") == 0 &&
               !ts_node_is_null(ts_node_child_by_field_name(parent, TS_FIELD("kind")))) {
        variable = ts_node_child_by_field_name(parent, TS_FIELD("left"));
    }
    if (ts_node_is_null(variable) || !ts_node_eq(variable, inner)) {
        return;
    }
    uint32_t scope_id = js_binding_scope(state, active_lexical_scope_id(state), false);
    const CBMLexicalScope *scope = usage_lexical_scope(state, scope_id);
    const char *name = cbm_node_text(ctx->arena, node, ctx->source);
    int count_before = state->lexical_binding_count;
    if (scope && name) {
        append_lexical_binding(state, scope_id, scope->start_byte, 0, name, false, false);
    }
    if (state->lexical_binding_count > count_before) {
        CBMLexicalBinding *binding = &state->lexical_bindings[count_before];
        binding->js_no_component = binding->js_no_namespace = binding->js_elements_only = true;
    }
}

static int compare_lexical_bindings(const void *left_ptr, const void *right_ptr) {
    const CBMLexicalBinding *left = (const CBMLexicalBinding *)left_ptr;
    const CBMLexicalBinding *right = (const CBMLexicalBinding *)right_ptr;
    if (left->scope_id != right->scope_id) {
        return left->scope_id < right->scope_id ? -1 : 1;
    }
    int name_order = strcmp(left->name, right->name);
    if (name_order != 0) {
        return name_order;
    }
    if (left->active_start != right->active_start) {
        return left->active_start < right->active_start ? -1 : 1;
    }
    if (left->active_end != right->active_end) {
        return left->active_end < right->active_end ? -1 : 1;
    }
    return 0;
}

/* Whether the class `node` is declared among statements. */
static bool java_class_is_local(const char *parent_kind) {
    return strcmp(parent_kind, "block") == 0 || strcmp(parent_kind, "constructor_body") == 0 ||
           strcmp(parent_kind, "switch_block_statement_group") == 0 ||
           strstr(parent_kind, "_statement") != NULL;
}

uint32_t cbm_walk_java_class(CBMExtractCtx *ctx, WalkState *state, TSNode node) {
    static const char *const named[] = {
        "class_declaration",  "interface_declaration",       "enum_declaration",
        "record_declaration", "annotation_type_declaration", NULL};
    bool body = strcmp(ts_node_type(node), "class_body") == 0;
    if (!body && !kind_in_exact_set(ts_node_type(node), named)) {
        return state->java_class;
    }
    TSNode parent = climb_parent(reset_occurrence_cursor(state, node), node);
    const char *around = ts_node_is_null(parent) ? "" : ts_node_type(parent);
    bool anonymous = body && (strcmp(around, "object_creation_expression") == 0 ||
                              strcmp(around, "enum_constant") == 0);
    if (body && !anonymous) {
        return state->java_class; /* its declaration has made it */
    }
    if (state->java_class_count == state->java_class_cap) {
        uint32_t cap = state->java_class_cap ? state->java_class_cap * 2 : 16;
        CBMJavaClass *grown = cbm_arena_alloc(ctx->arena, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return state->java_class;
        }
        if (state->java_class_count > 0) {
            memcpy(grown, state->java_classes, (size_t)state->java_class_count * sizeof(*grown));
        }
        state->java_classes = grown;
        state->java_class_cap = cap;
    }
    TSNode name = anonymous ? (TSNode){0} : ts_node_child_by_field_name(node, TS_FIELD("name"));
    bool outer_known =
        state->java_class == 0 || state->java_classes[state->java_class - 1].in_graph;
    state->java_classes[state->java_class_count] =
        (CBMJavaClass){.name_start = ts_node_is_null(name) ? 0 : ts_node_start_byte(name),
                       .name_end = ts_node_is_null(name) ? 0 : ts_node_end_byte(name),
                       .outer = state->java_class,
                       .in_graph = !anonymous && outer_known && !java_class_is_local(around)};
    return ++state->java_class_count;
}

/* The innermost class around that has the name in [start, end), 0 for none. */
static uint32_t java_class_named(const CBMExtractCtx *ctx, const WalkState *state, uint32_t start,
                                 uint32_t end) {
    uint32_t at = state->java_class;
    while (at != 0) {
        const CBMJavaClass *java_class = &state->java_classes[at - 1];
        if (java_class->name_end - java_class->name_start == end - start && end > start &&
            memcmp(ctx->source + java_class->name_start, ctx->source + start, end - start) == 0) {
            break;
        }
        at = java_class->outer;
    }
    return at;
}

uint8_t cbm_walk_java_owner(CBMExtractCtx *ctx, const WalkState *state, TSNode access) {
    if (ctx->language != CBM_LANG_JAVA || ts_node_is_null(access) ||
        strcmp(ts_node_type(access), "field_access") != 0) {
        return CBM_JAVA_OWNER_NONE;
    }
    TSNode object = ts_node_child_by_field_name(access, TS_FIELD("object"));
    while (!ts_node_is_null(object) &&
           strcmp(ts_node_type(object), "parenthesized_expression") == 0) {
        object = ts_node_named_child(object, 0);
    }
    if (ts_node_is_null(object)) {
        return CBM_JAVA_OWNER_NONE;
    }
    const char *kind = ts_node_type(object);
    /* `T.super.x`: the `super` stands beside the T. */
    TSNode second = ts_node_named_child(access, 1);
    bool inherited = strcmp(kind, "super") == 0 ||
                     (!ts_node_is_null(second) && strcmp(ts_node_type(second), "super") == 0);
    uint32_t owner = state->java_class;
    if (strcmp(kind, "this") != 0 && strcmp(kind, "super") != 0) {
        TSNode type = object;
        if (strcmp(kind, "field_access") == 0) {
            TSNode own = ts_node_child_by_field_name(object, TS_FIELD("field"));
            if (ts_node_is_null(own) || strcmp(ts_node_type(own), "this") != 0) {
                return CBM_JAVA_OWNER_NONE;
            }
            type = ts_node_child_by_field_name(object, TS_FIELD("object")); /* `A.T.this.x` */
            TSNode last = ts_node_is_null(type) || strcmp(ts_node_type(type), "field_access") != 0
                              ? type
                              : ts_node_child_by_field_name(type, TS_FIELD("field"));
            type = last;
        }
        if (ts_node_is_null(type) || strcmp(ts_node_type(type), "identifier") != 0) {
            return CBM_JAVA_OWNER_NONE;
        }
        owner = java_class_named(ctx, state, ts_node_start_byte(type), ts_node_end_byte(type));
        if (owner == 0) {
            return CBM_JAVA_OWNER_NONE; /* an object, or another type (of_other_type) */
        }
    }
    if (owner == 0) {
        return inherited ? CBM_JAVA_OWNER_SUPER : CBM_JAVA_OWNER_THIS;
    }
    if (!state->java_classes[owner - 1].in_graph) {
        return CBM_JAVA_OWNER_UNKNOWN;
    }
    uint32_t farther = 0;
    for (uint32_t at = state->java_class; at != owner; at = state->java_classes[at - 1].outer) {
        farther += state->java_classes[at - 1].in_graph;
    }
    if (inherited) {
        return farther == 0 ? CBM_JAVA_OWNER_SUPER : CBM_JAVA_OWNER_UNKNOWN;
    }
    return farther <= CBM_JAVA_OWNER_FARTHEST - CBM_JAVA_OWNER_THIS
               ? (uint8_t)(CBM_JAVA_OWNER_THIS + farther)
               : CBM_JAVA_OWNER_UNKNOWN;
}

typedef struct {
    CBMExtractCtx *ctx;
    WalkState *state;
    uint32_t scope_id;
} java_range_sink_t;

static void java_bind_range(void *context, const cbm_java_pattern_var_t *var, uint32_t from,
                            uint32_t to) {
    java_range_sink_t *sink = context;
    char *raw = cbm_node_text(sink->ctx->arena, var->name, sink->ctx->source);
    const char *name = raw ? lexical_binding_key(sink->ctx, sink->state, raw) : NULL;
    if (name && name[0]) {
        append_lexical_binding(sink->state, sink->scope_id, from, to, name, true, false);
    }
}

void cbm_walk_java_patterns(CBMExtractCtx *ctx, WalkState *state, TSNode place,
                            uint32_t block_end) {
    java_range_sink_t sink = {
        ctx, state, lexical_ancestor_of_kind(state, active_lexical_scope_id(state), true, true)};
    if (sink.scope_id == 0) {
        sink.scope_id = state->root_lexical_scope_id;
    }
    state->java_scope.arena = ctx->arena;
    cbm_java_pattern_ranges(&state->java_scope, place, block_end, java_bind_range, &sink);
}

static int compare_binding_key(const CBMLexicalBinding *binding, uint32_t scope_id,
                               const char *name) {
    if (binding->scope_id != scope_id) {
        return binding->scope_id < scope_id ? -1 : 1;
    }
    return strcmp(binding->name, name);
}

static int lexical_binding_lower_bound(const WalkState *state, uint32_t scope_id,
                                       const char *name) {
    int low = 0;
    int high = state->lexical_binding_count;
    while (low < high) {
        int middle = low + (high - low) / PAIR_LEN;
        if (compare_binding_key(&state->lexical_bindings[middle], scope_id, name) < 0) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    return low;
}

/* After the sort: how far the bindings of one scope and name reach, so that a
 * lookup reads one of them, however many there are. */
static void note_binding_ends(WalkState *state) {
    for (int i = 0; i < state->lexical_binding_count; i++) {
        CBMLexicalBinding *binding = &state->lexical_bindings[i];
        const CBMLexicalBinding *before = i > 0 ? binding - 1 : NULL;
        if (before && compare_binding_key(before, binding->scope_id, binding->name) != 0) {
            before = NULL;
        }
        binding->reads_hidden_to = before ? before->reads_hidden_to : 0;
        binding->members_hidden_to = before ? before->members_hidden_to : 0;
        const CBMLexicalScope *scope = usage_lexical_scope(state, binding->scope_id);
        uint32_t end = binding->active_end ? binding->active_end : scope ? scope->end_byte : 0;
        if (binding->hides_reads && end > binding->reads_hidden_to) {
            binding->reads_hidden_to = end;
        }
        if (binding->hides_members && end > binding->members_hidden_to) {
            binding->members_hidden_to = end;
        }
    }
}

static bool lexical_binding_active_at(const WalkState *state, uint32_t scope_id, const char *name,
                                      uint32_t position, bool member_access) {
    /* The last binding of the name in the scope that starts at or before the position. */
    int low = 0;
    int high = state->lexical_binding_count;
    while (low < high) {
        int middle = low + (high - low) / PAIR_LEN;
        const CBMLexicalBinding *binding = &state->lexical_bindings[middle];
        int order = compare_binding_key(binding, scope_id, name);
        if (order < 0 || (order == 0 && binding->active_start <= position)) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    const CBMLexicalBinding *last = low > 0 ? &state->lexical_bindings[low - 1] : NULL;
    return last && compare_binding_key(last, scope_id, name) == 0 &&
           position < (member_access ? last->members_hidden_to : last->reads_hidden_to);
}

/* The scope whose binding of `name` hides an occurrence at `position` in the
 * lexical scope `scope_id`. A Dart member access is looked up among the
 * bindings that hide member accesses, everything else among the bindings that
 * hide reads (both, for every other language). */
static const CBMLexicalScope *lexical_binding_scope_at(const WalkState *state, uint32_t scope_id,
                                                       const char *name, uint32_t position,
                                                       bool member_access) {
    int remaining = state ? state->lexical_scope_count : 0;
    while (scope_id != 0 && remaining-- > 0) {
        const CBMLexicalScope *scope = usage_lexical_scope(state, scope_id);
        if (!scope) {
            return NULL;
        }
        if (lexical_binding_active_at(state, scope_id, name, position, member_access)) {
            return scope;
        }
        scope_id = scope->lookup_parent_id;
    }
    return NULL;
}

/* Innermost lexical scope holding `position`, 0 when none does. Scopes are
 * appended as the walk opens them, so their start bytes never decrease: the
 * last one starting at or before the position is the innermost candidate, and
 * each one that already closed hands over to its parent. */
static uint32_t lexical_scope_at(const WalkState *state, uint32_t position) {
    int low = 0;
    int high = state->lexical_scope_count;
    while (low < high) {
        int middle = low + (high - low) / PAIR_LEN;
        if (state->lexical_scopes[middle].start_byte <= position) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    uint32_t scope_id = (uint32_t)low;
    int remaining = state->lexical_scope_count;
    while (scope_id != 0 && remaining-- > 0) {
        const CBMLexicalScope *scope = usage_lexical_scope(state, scope_id);
        if (!scope || position < scope->end_byte) {
            break;
        }
        scope_id = scope->parent_id;
    }
    return scope_id;
}

/* Each factory call owns the scope of its object pattern until the walk ends.
 * Keep a file index, never a pointer into a growable call array. */
static void js_note_factory(CBMExtractCtx *ctx, WalkState *state, TSNode node) {
    CBMCallArray *calls = &ctx->result->calls;
    if (calls->count <= state->call_start_index)
        return;
    CBMCall *call = &calls->items[calls->count - 1];
    if (call->site_start_byte != ts_node_start_byte(node) ||
        call->site_end_byte != ts_node_end_byte(node) || !call->callee_name ||
        strcmp(call->callee_name, "require") == 0)
        return;
    TSTreeCursor *cursor = reset_occurrence_cursor(state, node);
    TSNode decl = climb_parent(cursor, node);
    if (ts_node_is_null(decl) || strcmp(ts_node_type(decl), "variable_declarator") != 0 ||
        !ts_node_eq(ts_node_child_by_field_name(decl, TS_FIELD("value")), node))
        return;
    TSNode pattern = ts_node_child_by_field_name(decl, TS_FIELD("name"));
    TSNode fn = ts_node_child_by_field_name(node, TS_FIELD("function"));
    if (ts_node_is_null(pattern) || strcmp(ts_node_type(pattern), "object_pattern") != 0 ||
        ts_node_is_null(fn) || strcmp(ts_node_type(fn), "identifier") != 0 ||
        js_loader_call(ctx, node))
        return;
    TSNode declaration = climb_parent(cursor, decl);
    bool is_var = !ts_node_is_null(declaration) &&
                  strcmp(ts_node_type(declaration), "variable_declaration") == 0;
    uint32_t scope = js_binding_scope(state, active_lexical_scope_id(state), is_var);
    if (scope && scope != state->root_lexical_scope_id)
        call->js_producer_call = -(int)scope;
}

static bool js_call_before(const CBMCall *a, const CBMCall *b) {
    int by_name = strcmp(a->callee_name, b->callee_name);
    return by_name < 0 || (by_name == 0 && a->site_start_byte < b->site_start_byte);
}

/* In-place heapsort keeps the file context on the stack and does not need
 * qsort's implementation-dependent scratch buffer or a TLS comparator. */
static void js_sift_calls(const CBMCall *calls, uint32_t *order, int root, int count) {
    uint32_t saved = order[root];
    while (root < count / PAIR_LEN) {
        int child = root * PAIR_LEN + 1;
        if (child + 1 < count && js_call_before(&calls[order[child]], &calls[order[child + 1]]))
            ++child;
        if (!js_call_before(&calls[saved], &calls[order[child]]))
            break;
        order[root] = order[child];
        root = child;
    }
    order[root] = saved;
}

/* Seek the first occurrence in this scope, then prefer the innermost
 * declaring scope. Scope IDs increase in walk order. */
static void js_bind_factory_member(CBMExtractCtx *ctx, TSNode key, const CBMLexicalScope *scope,
                                   int producer, const uint32_t *owners, const uint32_t *order,
                                   int count) {
    CBMCallArray *calls = &ctx->result->calls;
    uint32_t start = ts_node_start_byte(key), end = ts_node_end_byte(key);
    if (start >= end || end > (uint32_t)ctx->source_len)
        return;
    const char *name = ctx->source + start;
    size_t length = end - start;
    int lo = 0, hi = count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        const CBMCall *site = &calls->items[order[mid]];
        int cmp = strncmp(site->callee_name, name, length);
        if (cmp < 0 ||
            (!cmp && !site->callee_name[length] && site->site_start_byte < scope->start_byte))
            lo = mid + 1;
        else
            hi = mid;
    }
    for (; lo < count; ++lo) {
        CBMCall *site = &calls->items[order[lo]];
        if (site->site_start_byte >= scope->end_byte || strncmp(site->callee_name, name, length) ||
            site->callee_name[length])
            break;
        if (!site->js_producer_call || owners[site->js_producer_call - 1] < scope->id)
            site->js_producer_call = producer + 1;
    }
}

/* Parent lookups also descend from the root in Tree-sitter. */
static TSNode js_parent(TSNode node) {
    JS_ROOT();
    return ts_node_parent(node);
}

static bool js_next_node(TSTreeCursor *cursor, bool descend) {
    if (descend && ts_tree_cursor_goto_first_child(cursor))
        return true;
    while (!ts_tree_cursor_goto_next_sibling(cursor))
        if (!ts_tree_cursor_goto_parent(cursor))
            return false;
    return true;
}

/* The unified walk emits calls in source order. Reuse its spare cursor and
 * skip finished subtrees. A synthetic/out-of-order site must not rewind it. */
static TSNode js_call_site(CBMExtractCtx *ctx, TSTreeCursor *cursor, const CBMCall *site,
                           TSNode *decl) {
    uint32_t start = site->site_start_byte, end = site->site_end_byte;
    *decl = (TSNode){0};
    if (cursor) {
        do {
            JS_STEP();
            TSNode node = ts_tree_cursor_current_node(cursor);
            if (ts_node_start_byte(node) > start)
                break;
            if (ts_node_end_byte(node) < end) {
                if (!js_next_node(cursor, false))
                    break;
                continue;
            }
            /* A semicolon-free statement (or the whole script) can span exactly
             * its expression. Descend through those wrappers for the actual site. */
            const char *kind = ts_node_type(node);
            if (ts_node_start_byte(node) == start && ts_node_end_byte(node) == end &&
                strcmp(kind, "expression_statement") && strcmp(kind, "program"))
                return node;
            if (!strcmp(kind, "variable_declarator"))
                *decl = node;
            if (!ts_tree_cursor_goto_first_child(cursor))
                break;
        } while (true);
    }
    JS_ROOT();
    TSNode node = ts_node_named_descendant_for_byte_range(ctx->root, start, end);
    if (!ts_node_is_null(node))
        *decl = js_parent(node);
    return node;
}

/* Use the existing call names as the dictionary. A pattern with a thousand
 * unused properties costs exactly as much as a pattern with one. */
static uint32_t *js_bind_factory_calls(CBMExtractCtx *ctx, const WalkState *state) {
    CBMCallArray *calls = &ctx->result->calls;
    int first = state->call_start_index;
    while (first < calls->count && calls->items[first].js_producer_call >= 0)
        first++;
    if (first == calls->count)
        return NULL;
    /* Embedded scripts append to one file. Allocate and number producers
     * only within this walk, or the scratch space grows quadratically. */
    const int base = state->call_start_index;
    size_t n = (size_t)(calls->count - base);
    /* Together these fit in the eight bytes per call freed by packing CBMCall. */
    uint32_t *owners = cbm_arena_calloc(ctx->arena, n * PAIR_LEN * sizeof(*owners));
    uint32_t *order = owners ? owners + n : NULL;
    int count = 0;
    for (int i = state->call_start_index; i < calls->count; ++i) {
        CBMCall *call = &calls->items[i];
        if (call->js_producer_call < 0) {
            if (owners)
                owners[i - base] = (uint32_t)-call->js_producer_call;
            call->js_producer_call = 0;
        }
        if (order && call->callee_name && *call->callee_name && call->site_end_byte &&
            !strchr(call->callee_name, '.'))
            order[count++] = (uint32_t)i;
    }
    if (!owners)
        return NULL;
    for (int i = count / PAIR_LEN; i > 0; --i)
        js_sift_calls(calls->items, order, i - 1, count);
    for (int end = count; end > 1; --end) {
        uint32_t largest = order[0];
        order[0] = order[end - 1];
        order[end - 1] = largest;
        js_sift_calls(calls->items, order, 0, end - 1);
    }
    if (state->occurrence_cursor)
        ts_tree_cursor_reset(state->occurrence_cursor, ctx->root);
    for (int i = first; i < calls->count; ++i) {
        const CBMLexicalScope *scope = usage_lexical_scope(state, owners[i - base]);
        if (!scope)
            continue;
        const CBMCall *factory = &calls->items[i];
        TSNode decl;
        TSNode value = js_call_site(ctx, state->occurrence_cursor, factory, &decl);
        if (ts_node_is_null(value) || ts_node_is_null(decl))
            continue;
        TSNode pattern = ts_node_child_by_field_name(decl, TS_FIELD("name"));
        if (ts_node_is_null(pattern))
            continue;
        TSTreeCursor keys = ts_tree_cursor_new(pattern);
        if (ts_tree_cursor_goto_first_child(&keys)) {
            do {
                TSNode key = ts_tree_cursor_current_node(&keys);
                if (strcmp(ts_node_type(key), "shorthand_property_identifier_pattern") != 0)
                    continue;
                js_bind_factory_member(ctx, key, scope, i - base, owners, order, count);
            } while (ts_tree_cursor_goto_next_sibling(&keys));
        }
        ts_tree_cursor_delete(&keys);
    }
    return owners;
}

/* A call can return a named definition or pass one into a same-named
 * parameter. Keep these facts on the exact lexical binding, not the name. */
static CBMLexicalBinding *js_binding_at(const WalkState *state, const char *name, uint32_t pos) {
    const CBMLexicalScope *scope =
        lexical_binding_scope_at(state, lexical_scope_at(state, pos), name, pos, false);
    if (!scope)
        return NULL;
    int i = lexical_binding_lower_bound(state, scope->id, name);
    if (i + 1 < state->lexical_binding_count &&
        !compare_binding_key(&state->lexical_bindings[i + 1], scope->id, name))
        return NULL;
    return &state->lexical_bindings[i];
}

static TSNode js_binding_function(CBMExtractCtx *ctx, const CBMLexicalBinding *binding) {
    if (!binding || !binding->js_name_byte)
        return (TSNode){0};
    uint32_t start = binding->js_name_byte - 1;
    JS_ROOT();
    TSNode id = ts_node_named_descendant_for_byte_range(ctx->root, start, start + 1);
    if (ts_node_is_null(id))
        return (TSNode){0};
    TSNode fn = js_parent(id);
    if (ts_node_is_null(fn))
        return (TSNode){0};
    if (strcmp(ts_node_type(fn), "function_declaration") == 0)
        return fn;
    if (strcmp(ts_node_type(fn), "variable_declarator") == 0) {
        TSNode value = ts_node_child_by_field_name(fn, TS_FIELD("value"));
        if (!ts_node_is_null(value) && (strcmp(ts_node_type(value), "arrow_function") == 0 ||
                                        strcmp(ts_node_type(value), "function_expression") == 0))
            return value;
    }
    return (TSNode){0};
}

static bool js_matches_name(CBMExtractCtx *ctx, TSNode id, const char *name) {
    if (ts_node_is_null(id))
        return false;
    uint32_t start = ts_node_start_byte(id), end = ts_node_end_byte(id);
    return end <= (uint32_t)ctx->source_len && end - start == strlen(name) &&
           memcmp(ctx->source + start, name, end - start) == 0;
}

/* Module declarations do not hide reads and have no local binding row.
 * Consult them only for an assignment or a locally defined callback. */
static TSNode js_module_function(CBMExtractCtx *ctx, const char *name, uint32_t *budget) {
    TSNode found = {0};
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    for (bool more = ts_tree_cursor_goto_first_child(&cursor); more && *budget;
         more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        JS_STEP();
        --*budget;
        TSNode fn = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(fn), "export_statement") == 0)
            fn = ts_node_child_by_field_name(fn, TS_FIELD("declaration"));
        if (!ts_node_is_null(fn) && strcmp(ts_node_type(fn), "function_declaration") == 0 &&
            js_matches_name(ctx, ts_node_child_by_field_name(fn, TS_FIELD("name")), name)) {
            found = fn;
            break;
        }
    }
    ts_tree_cursor_delete(&cursor);
    return found;
}

static bool js_identifier_name(CBMExtractCtx *ctx, TSNode id, char name[CBM_SZ_256]) {
    if (ts_node_is_null(id) || strcmp(ts_node_type(id), "identifier") != 0)
        return false;
    uint32_t start = ts_node_start_byte(id), end = ts_node_end_byte(id);
    if (end > (uint32_t)ctx->source_len || end - start >= CBM_SZ_256)
        return false;
    memcpy(name, ctx->source + start, end - start);
    name[end - start] = 0;
    return true;
}

static CBMLexicalBinding *js_identifier_binding(CBMExtractCtx *ctx, const WalkState *state,
                                                TSNode id) {
    char name[CBM_SZ_256];
    return js_identifier_name(ctx, id, name) ? js_binding_at(state, name, ts_node_start_byte(id))
                                             : NULL;
}

static bool js_same_binding(CBMExtractCtx *ctx, const WalkState *state, TSNode a, TSNode b) {
    const CBMLexicalBinding *binding = js_identifier_binding(ctx, state, a);
    return binding && binding == js_identifier_binding(ctx, state, b);
}

/* Keep a reference to an existing literal, never a copy of the path.
 * Negative indices name imports, positive indices name require.resolve calls. */
static int js_require_origin(CBMExtractCtx *ctx, const WalkState *state, TSNode call,
                             TSNode resolved, uint32_t *budget) {
    TSNode args = ts_node_child_by_field_name(call, TS_FIELD("arguments"));
    if (ts_node_is_null(args))
        return 0;
    TSNode arg = ts_node_named_child(args, 0);
    if (ts_node_is_null(arg))
        return 0;
    if (!strcmp(ts_node_type(arg), "string")) {
        uint32_t start = ts_node_start_byte(arg), end = ts_node_end_byte(arg);
        if (end <= start + 2 || end > (uint32_t)ctx->source_len)
            return 0;
        for (int i = 0; *budget && i < ctx->result->imports.count; i++) {
            JS_STEP();
            --*budget;
            const char *path = ctx->result->imports.items[i].module_path;
            if (path && strlen(path) == end - start - 2 &&
                !memcmp(ctx->source + start + 1, path, end - start - 2))
                return -(i + 1);
        }
    } else if (!ts_node_is_null(resolved) && !strcmp(ts_node_type(arg), "identifier")) {
        TSNode decl = js_parent(resolved);
        TSNode id = ts_node_child_by_field_name(decl, TS_FIELD("name"));
        if (ts_node_is_null(id) || !js_same_binding(ctx, state, id, arg))
            return 0;
        for (int i = 0; *budget && i < ctx->result->calls.count; i++) {
            JS_STEP();
            --*budget;
            const CBMCall *site = &ctx->result->calls.items[i];
            if (site->site_start_byte == ts_node_start_byte(resolved) && site->first_string_arg)
                return i + 1;
        }
    }
    return 0;
}

/* Built-in names can be declared locally but are filtered out of the binding
 * table. Reuse the cursor to prove a single unshadowed local without storing
 * more bindings. Decline any other use that could hide or replace the value. */
static bool js_returned_assignment(CBMExtractCtx *ctx, const WalkState *state, TSNode body,
                                   TSNode assigned, TSNode returned, TSTreeCursor *cursor,
                                   uint32_t *budget) {
    if (ts_node_is_null(returned) || strcmp(ts_node_type(returned), "identifier") ||
        strcmp(ts_node_type(assigned), "identifier"))
        return false;
    const CBMLexicalBinding *binding = js_identifier_binding(ctx, state, assigned);
    if (binding)
        return binding == js_identifier_binding(ctx, state, returned);
    char name[CBM_SZ_256];
    if (!js_identifier_name(ctx, returned, name) || !cbm_is_keyword(name, ctx->language) ||
        !js_matches_name(ctx, assigned, name))
        return false;
    bool declared = false;
    ts_tree_cursor_reset(cursor, body);
    while (js_next_node(cursor, true)) {
        if (!*budget)
            return false;
        JS_STEP();
        --*budget;
        TSNode node = ts_tree_cursor_current_node(cursor);
        if (ts_node_eq(node, returned) || !ts_node_is_named(node) || ts_node_child_count(node) ||
            !js_matches_name(ctx, node, name))
            continue;
        TSNode parent = js_parent(node);
        if (ts_node_eq(node, assigned) && !strcmp(ts_node_type(parent), "assignment_expression"))
            continue;
        if (declared || strcmp(ts_node_type(parent), "variable_declarator") ||
            !ts_node_eq(ts_node_child_by_field_name(parent, TS_FIELD("name")), node) ||
            !ts_node_eq(js_parent(js_parent(parent)), body) ||
            ts_node_start_byte(node) > ts_node_start_byte(assigned))
            return false;
        declared = true;
    }
    return declared;
}

/* Trace direct returns and one local assignment. Ignore unrelated requires
 * and reject ambiguous results rather than treating a wrapper name as proof. */
static int js_factory_module(CBMExtractCtx *ctx, const WalkState *state, TSNode fn,
                             const char *producer, uint32_t *budget) {
    TSNode body =
        ts_node_is_null(fn) ? ctx->root : ts_node_child_by_field_name(fn, TS_FIELD("body"));
    if (ts_node_is_null(body))
        return 0;
    TSNode resolved = {0}, assigned = {0}, returned = {0}, required = {0};
    TSTreeCursor cursor = ts_tree_cursor_new(body);
    bool more = ts_tree_cursor_goto_first_child(&cursor);
    while (more && *budget) {
        JS_STEP();
        --*budget;
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        if (ts_node_is_null(fn) && !strcmp(kind, "variable_declarator")) {
            TSNode pattern = ts_node_child_by_field_name(node, TS_FIELD("name"));
            if (!ts_node_is_null(pattern) && !strcmp(ts_node_type(pattern), "object_pattern")) {
                TSNode value = ts_node_child_by_field_name(node, TS_FIELD("value"));
                if (!ts_node_is_null(value) && !strcmp(ts_node_type(value), "call_expression") &&
                    js_matches_name(ctx, ts_node_child_by_field_name(value, TS_FIELD("function")),
                                    "require")) {
                    for (uint32_t i = 0; *budget && i < ts_node_named_child_count(pattern); ++i) {
                        JS_STEP();
                        --*budget;
                        TSNode key = ts_node_named_child(pattern, i);
                        if (js_matches_name(ctx, key, producer)) {
                            required = value;
                            break;
                        }
                    }
                }
            }
            if (!ts_node_is_null(required))
                break;
        }
        if (!ts_node_is_null(fn) && !strcmp(kind, "return_statement") &&
            ts_tree_cursor_current_depth(&cursor) == 1) {
            if (!ts_node_is_null(returned)) {
                required = (TSNode){0};
                break;
            }
            returned = ts_node_named_child(node, 0);
        }
        if (!ts_node_is_null(fn) && !strcmp(kind, "call_expression")) {
            TSNode callee = ts_node_child_by_field_name(node, TS_FIELD("function"));
            if (js_matches_name(ctx, callee, "require.resolve") &&
                !strcmp(ts_node_type(js_parent(node)), "variable_declarator"))
                resolved = node;
            if (js_matches_name(ctx, callee, "require") &&
                !js_binding_at(state, "require", ts_node_start_byte(callee))) {
                TSNode value = node;
                TSNode parent = ts_node_eq(returned, node) ? (TSNode){0} : js_parent(node);
                if (!ts_node_is_null(parent) && !strcmp(ts_node_type(parent), "as_expression")) {
                    value = parent;
                    parent = js_parent(parent);
                }
                if (ts_node_eq(returned, value)) {
                    required = node;
                    assigned = (TSNode){0};
                } else if (!strcmp(ts_node_type(parent), "assignment_expression") ||
                           !strcmp(ts_node_type(parent), "variable_declarator")) {
                    if (!ts_node_is_null(required)) {
                        required = (TSNode){0};
                        break;
                    }
                    required = node;
                    assigned = ts_node_named_child(parent, 0);
                    if (ts_node_is_null(assigned)) {
                        required = (TSNode){0};
                        break;
                    }
                }
            }
        }
        bool descend = !ts_node_is_null(fn) || !strcmp(kind, "lexical_declaration") ||
                       !strcmp(kind, "variable_declaration") || !strcmp(kind, "export_statement");
        more = js_next_node(&cursor, descend);
    }
    bool valid = !ts_node_is_null(required) &&
                 (ts_node_is_null(assigned) ||
                  js_returned_assignment(ctx, state, body, assigned, returned, &cursor, budget));
    ts_tree_cursor_delete(&cursor);
    if (!valid)
        return 0;
    return js_require_origin(ctx, state, required, resolved, budget);
}

/* Accept a direct returned definition, or a returned identifier declared in
 * this body. A same-named helper somewhere inside the factory is insufficient. */
static bool js_returns_definition(CBMExtractCtx *ctx, const WalkState *state, TSNode fn,
                                  const char *name, uint32_t *budget) {
    TSNode body = ts_node_child_by_field_name(fn, TS_FIELD("body"));
    if (ts_node_is_null(body))
        return false;
    bool defined = false, returned = false;
    TSTreeCursor cursor = ts_tree_cursor_new(body);
    for (bool more = ts_tree_cursor_goto_first_child(&cursor); more && *budget;
         more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        JS_STEP();
        --*budget;
        TSNode stmt = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(stmt);
        if (strcmp(kind, "return_statement") == 0) {
            TSNode value = ts_node_named_child(stmt, 0);
            if (ts_node_is_null(value))
                continue;
            const char *type = ts_node_type(value);
            if ((strcmp(type, "function_expression") == 0 || strcmp(type, "class") == 0) &&
                js_matches_name(ctx, ts_node_child_by_field_name(value, TS_FIELD("name")), name)) {
                defined = returned = true;
                break;
            }
            if (strcmp(type, "identifier") == 0 && js_matches_name(ctx, value, name)) {
                returned = true;
                const CBMLexicalBinding *local =
                    js_binding_at(state, name, ts_node_start_byte(value));
                TSNode def = js_binding_function(ctx, local);
                if (!ts_node_is_null(def) && node_contains(body, def))
                    defined = true;
            }
        } else if ((strcmp(kind, "class_declaration") == 0 ||
                    strcmp(kind, "function_declaration") == 0) &&
                   js_matches_name(ctx, ts_node_child_by_field_name(stmt, TS_FIELD("name")), name))
            defined = true;
    }
    ts_tree_cursor_delete(&cursor);
    return defined && returned;
}

static CBMLexicalBinding *js_result_binding(CBMExtractCtx *ctx, const WalkState *state,
                                            TSNode value, TSNode decl) {
    if (ts_node_is_null(decl) || strcmp(ts_node_type(decl), "variable_declarator") != 0 ||
        !ts_node_eq(value, ts_node_child_by_field_name(decl, TS_FIELD("value"))))
        return NULL;
    TSNode id = ts_node_child_by_field_name(decl, TS_FIELD("name"));
    CBMLexicalBinding *target = js_identifier_binding(ctx, state, id);
    return target && target->js_name_byte == ts_node_start_byte(id) + 1 ? target : NULL;
}

static bool js_callback_candidate(const char *arg) {
    return arg && (isalpha((unsigned char)*arg) || *arg == '_' || *arg == '$' ||
                   (unsigned char)*arg >= 128);
}

static void js_note_local_targets(CBMExtractCtx *ctx, const WalkState *state,
                                  const uint32_t *owners, int32_t *origins) {
    /* Bound repeated sibling scans to linear work per script. On exhaustion
     * retain the ordinary shadowing rules for unproven targets. */
    uint32_t budget = ts_node_end_byte(ctx->root) - ts_node_start_byte(ctx->root);
    if (state->occurrence_cursor)
        ts_tree_cursor_reset(state->occurrence_cursor, ctx->root);
    /* Repeated callbacks often share one declaration. Key by binding, not spelling. */
    const CBMLexicalBinding *last = NULL;
    TSNode last_fn = {0};
    for (int i = state->call_start_index; budget && i < ctx->result->calls.count; i++) {
        JS_STEP();
        const CBMCall *call = &ctx->result->calls.items[i];
        if (!call->callee_name || !call->site_end_byte || strchr(call->callee_name, '.'))
            continue;
        TSNode decl;
        TSNode value = js_call_site(ctx, state->occurrence_cursor, call, &decl);
        if (ts_node_is_null(value) || strcmp(ts_node_type(value), "call_expression"))
            continue;
        int local = i - state->call_start_index;
        bool factory = owners && owners[local];
        CBMLexicalBinding *target = js_result_binding(ctx, state, value, decl);
        bool result = target && target->names_no_definition && !target->js_loader &&
                      target->scope_id != state->root_lexical_scope_id;
        int first_arg = 0;
        while (call->args && first_arg < call->arg_count &&
               !js_callback_candidate(call->args[first_arg].expr))
            first_arg++;
        if (!factory && !result && (!call->args || first_arg == call->arg_count))
            continue;
        CBMLexicalBinding *binding = js_binding_at(state, call->callee_name, call->site_start_byte);
        if (binding && last != binding) {
            last = binding;
            last_fn = js_binding_function(ctx, binding);
        }
        TSNode fn = binding ? last_fn : (TSNode){0};
        if (binding && ts_node_is_null(fn))
            continue;
        bool searched = binding || factory || result;
        if (!binding && searched)
            fn = js_module_function(ctx, call->callee_name, &budget);
        if (factory)
            origins[local] = js_factory_module(ctx, state, fn, call->callee_name, &budget);
        if (result && !ts_node_is_null(fn) &&
            js_returns_definition(ctx, state, fn, target->name, &budget))
            target->js_local_target = true;
        for (int j = first_arg; call->args && j < call->arg_count; ++j) {
            const char *arg = call->args[j].expr;
            if (!js_callback_candidate(arg))
                continue;
            if (!searched) {
                fn = js_module_function(ctx, call->callee_name, &budget);
                searched = true;
            }
            if (ts_node_is_null(fn))
                break;
            TSNode params = ts_node_child_by_field_name(fn, TS_FIELD("parameters"));
            if (ts_node_is_null(params))
                break;
            TSNode param = ts_node_named_child(params, call->args[j].index);
            if (ts_node_is_null(param))
                continue;
            TSNode id = ts_node_child_by_field_name(param, TS_FIELD("pattern"));
            if (ts_node_is_null(id))
                id = param;
            if (!js_matches_name(ctx, id, arg))
                continue;
            CBMLexicalBinding *formal = js_binding_at(state, arg, ts_node_start_byte(id));
            if (!formal || formal->js_local_target ||
                formal->js_name_byte != ts_node_start_byte(id) + 1)
                continue;
            CBMLexicalBinding *actual = js_binding_at(state, arg, call->site_start_byte);
            TSNode callback =
                actual ? js_binding_function(ctx, actual) : js_module_function(ctx, arg, &budget);
            if (!ts_node_is_null(callback))
                formal->js_local_target = true;
        }
    }
}

/* `<Row />`, `<Row.Cell />`: whether the nearest scope that binds Row binds it to nothing an
 * element of the project could mean (js_note_component). */
static void flag_js_element(CBMExtractCtx *ctx, const WalkState *state, CBMCall *call) {
    const char *name = call->callee_name;
    size_t length = name ? strcspn(name, ".") : 0;
    bool dotted = length > 0 && name[length] == '.';
    const char *head = dotted ? cbm_arena_strndup(ctx->arena, name, length) : name;
    if (length == 0 || !head) {
        return;
    }
    uint32_t scope_id = lexical_scope_at(state, call->site_start_byte);
    for (int remaining = state->lexical_scope_count; scope_id != 0 && remaining > 0; remaining--) {
        bool bound = false;
        bool none = true;
        for (int b = lexical_binding_lower_bound(state, scope_id, head);
             b < state->lexical_binding_count &&
             compare_binding_key(&state->lexical_bindings[b], scope_id, head) == 0;
             b++) {
            const CBMLexicalBinding *binding = &state->lexical_bindings[b];
            if (!binding->js_no_value) {
                bound = true;
                none = none && (dotted ? binding->js_no_namespace : binding->js_no_component);
            }
        }
        if (bound) {
            call->callee_is_locally_bound = none;
            return;
        }
        const CBMLexicalScope *scope = usage_lexical_scope(state, scope_id);
        scope_id = scope ? scope->lookup_parent_id : 0;
    }
}

/* JS/TS: flag every bare call `name()` whose nearest binding of `name` is a
 * local one that names no definition (js_binding_names_no_definition). The
 * resolver then refuses a weak short-name match for it, as it does for a
 * Python parameter: `const submit = useCallback(...)` followed by `submit()`
 * must not become a CALLS edge to an unrelated `submit` in a file the caller
 * never imports.
 *
 * Runs after the walk because let/const/var bind their whole scope: a handler
 * may call a local that is declared further down. A scope that binds the name
 * more than once is flagged only when every active binding agrees, so a real
 * nested definition always keeps its edge. On an allocation failure nothing is
 * flagged, which costs a suppression and never a true edge. */
static void flag_js_locally_bound_callees(CBMExtractCtx *ctx, const WalkState *state) {
    uint32_t *owners = js_bind_factory_calls(ctx, state);
    /* Sorting is finished. Reuse the order array for module origins. */
    size_t count = ctx->result->calls.count - state->call_start_index;
    int32_t *origins = owners ? (int32_t *)(owners + count) : NULL;
    if (origins)
        memset(origins, 0, count * sizeof(*origins));
    js_note_local_targets(ctx, state, owners, origins);
    for (int i = state->call_start_index; i < ctx->result->calls.count; i++) {
        CBMCall *call = &ctx->result->calls.items[i];
        const char *name = call->callee_name;
        if (call->requires_lsp_resolution) {
            flag_js_element(ctx, state, call);
            continue;
        }
        if (!name || !name[0] || strchr(name, '.') || call->site_end_byte == 0) {
            continue;
        }
        uint32_t scope_id = lexical_scope_at(state, call->site_start_byte);
        int remaining = state->lexical_scope_count;
        while (scope_id != 0 && remaining-- > 0) {
            const CBMLexicalScope *scope = usage_lexical_scope(state, scope_id);
            if (!scope) {
                break;
            }
            bool bound = false;
            bool no_definition = true;
            for (int b = lexical_binding_lower_bound(state, scope_id, name);
                 b < state->lexical_binding_count; b++) {
                const CBMLexicalBinding *binding = &state->lexical_bindings[b];
                if (binding->scope_id != scope_id || strcmp(binding->name, name) != 0) {
                    break;
                }
                if (binding->js_elements_only) {
                    continue;
                }
                uint32_t active_end = binding->active_end ? binding->active_end : scope->end_byte;
                if (binding->active_start <= call->site_start_byte &&
                    call->site_start_byte < active_end) {
                    call->js_callee_unbound = false;
                    if (!binding->hides_reads) {
                        continue;
                    }
                    bound = true;
                    no_definition = no_definition && binding->names_no_definition;
                    call->js_local_target |= binding->js_local_target;
                    call->js_loader |= binding->js_loader;
                }
            }
            if (bound) {
                call->js_producer_call = 0;
                call->callee_is_locally_bound =
                    no_definition && scope->kind != CBM_LEXICAL_SCOPE_MODULE;
                break;
            }
            if (owners && call->js_producer_call && owners[call->js_producer_call - 1] == scope_id)
                break;
            scope_id = scope->lookup_parent_id;
        }
        /* Publish a file-wide call index after all block-local lookups. */
        if (call->js_producer_call) {
            int origin = origins ? origins[call->js_producer_call - 1] : 0;
            if (origin) {
                call->js_loader = true;
                call->js_producer_call = origin;
            } else {
                call->js_producer_call += state->call_start_index;
            }
        }
    }
}

static const CBMLexicalScope *lexical_binding_scope_for_usage(const WalkState *state,
                                                              const CBMUsage *usage,
                                                              const char *name,
                                                              bool member_access) {
    return lexical_binding_scope_at(state, usage->lexical_scope_id, name, usage->site_start_byte,
                                    member_access);
}

/* Java: the scope that binds the x of `t.x` (java_bind_inner_member). */
static const CBMLexicalScope *java_inner_member_scope(CBMExtractCtx *ctx, WalkState *state,
                                                      const CBMUsage *usage, const char *name) {
    if (!state->java_inner_members) {
        return NULL;
    }
    uint32_t at = usage->site_start_byte;
    while (at > 0 && isspace((unsigned char)ctx->source[at - 1])) {
        at--;
    }
    const char *of_object =
        at > 0 && ctx->source[at - 1] == '.' ? cbm_arena_sprintf(ctx->arena, ".%s", name) : NULL;
    return of_object ? lexical_binding_scope_for_usage(state, usage, of_object, false) : NULL;
}

/* Dart: a bare call whose name a local binding hides at the call is locally
 * bound (CBMCall.callee_is_locally_bound); a binding of the module is none.
 * When binding tracking failed (an allocation or a push failed, or too many
 * signatures nested), every kept call counts as bound, and no call of the file
 * keeps a class fact (CBMCall.enclosing_class), so the record says nothing a
 * reader could answer from: a call that could not be kept is not among the
 * kept ones, and its class fact would otherwise stand. Other languages record
 * no class fact, so the clearing changes nothing for them. */
static void dart_finalize_call_bindings(CBMExtractCtx *ctx, WalkState *state) {
    if (state->lexical_binding_tracking_failed) {
        for (int i = 0; i < ctx->result->calls.count; i++) {
            ctx->result->calls.items[i].enclosing_class = CBM_CALL_CLASS_UNKNOWN;
        }
    }
    for (int i = 0; i < state->dart_call_site_count; i++) {
        const CBMDartCallSite *site = &state->dart_call_sites[i];
        if (site->call_index < 0 || site->call_index >= ctx->result->calls.count) {
            continue;
        }
        CBMCall *call = &ctx->result->calls.items[site->call_index];
        if (state->lexical_binding_tracking_failed) {
            call->callee_is_locally_bound = true;
            continue;
        }
        const char *name = lexical_binding_key(ctx, state, site->name);
        const CBMLexicalScope *scope =
            name ? lexical_binding_scope_at(state, site->scope_id, name, site->position, false)
                 : NULL;
        call->callee_is_locally_bound = scope && scope->kind != CBM_LEXICAL_SCOPE_MODULE;
    }
}

/* Languages that index with parentheses: whether the nearest scope that binds
 * `name` at `position` binds it to a variable or a parameter. A nested function
 * or an import of that name is a target, so the call keeps its edge. VB6 has
 * neither and is answered by name_locally_bound. */
static bool paren_index_names_value(CBMExtractCtx *ctx, WalkState *state, const char *name,
                                    uint32_t position) {
    const char *key = lexical_binding_key(ctx, state, name);
    uint32_t scope_id = key ? lexical_scope_at(state, position) : 0;
    int remaining = state->lexical_scope_count;
    while (scope_id != 0 && remaining-- > 0) {
        const CBMLexicalScope *scope = usage_lexical_scope(state, scope_id);
        if (!scope || scope->kind == CBM_LEXICAL_SCOPE_MODULE) {
            return false;
        }
        bool value = false;
        for (int b = lexical_binding_lower_bound(state, scope_id, key);
             b < state->lexical_binding_count; b++) {
            const CBMLexicalBinding *binding = &state->lexical_bindings[b];
            if (binding->scope_id != scope_id || strcmp(binding->name, key) != 0) {
                break;
            }
            if (binding->names_definition) {
                return false;
            }
            uint32_t end = binding->active_end ? binding->active_end : scope->end_byte;
            value = value || (binding->names_local_value && binding->active_start <= position &&
                              position < end);
        }
        if (value) {
            return true;
        }
        scope_id = scope->lookup_parent_id;
    }
    return false;
}

/* VB6: whether a local or a parameter of the enclosing procedure binds `name`
 * at `position` (a module-level declaration does not). */
static bool name_locally_bound(CBMExtractCtx *ctx, WalkState *state, const char *name,
                               uint32_t position) {
    const char *key = lexical_binding_key(ctx, state, name);
    if (!key) {
        return false;
    }
    const CBMLexicalScope *scope =
        lexical_binding_scope_at(state, lexical_scope_at(state, position), key, position, false);
    return scope && scope->kind != CBM_LEXICAL_SCOPE_MODULE;
}

/* Java: whether the x of `this.x` in an anonymous or a local class cannot be one that
 * the class inherits from a class of the graph, because it declares x itself. Its
 * methods have no node, the file makes their references, and there nothing tells the
 * classes around from the others: then a field x of any class in the file counts. */
static bool java_inherits_no(CBMExtractCtx *ctx, WalkState *state, const char *name,
                             uint32_t position, const char *enclosing_qn) {
    const char *key = lexical_binding_key(ctx, state, name);
    const CBMLexicalScope *own =
        key ? lexical_binding_scope_at(state, lexical_scope_at(state, position), key, position,
                                       true)
            : NULL;
    if (own && own->kind != CBM_LEXICAL_SCOPE_MODULE) {
        return true;
    }
    const CBMLexicalScope *file = usage_lexical_scope(state, state->root_lexical_scope_id);
    bool of_file = enclosing_qn && ctx->module_qn && strcmp(enclosing_qn, ctx->module_qn) == 0;
    return key && of_file && file && file->end_byte > 0 &&
           lexical_binding_active_at(state, state->root_lexical_scope_id, key, file->end_byte - 1,
                                     false);
}

/* Whether a call's occurrence starts with its bare callee: `level(i)`. A
 * constructor (`New Level()`) and a member call on the own object
 * (`Me.Level()`) carry the bare word as their callee too, but their
 * occurrence starts with `New` or `Me`, and a local of the same name, which
 * VB.NET compares without case, says nothing about them. */
static bool paren_index_site_is_bare_name(const CBMExtractCtx *ctx, const CBMCall *call) {
    size_t n = strlen(call->callee_name);
    size_t at = call->site_start_byte;
    if (!ctx->source || ctx->source_len < 0 || at + n > (size_t)ctx->source_len ||
        strncasecmp(ctx->source + at, call->callee_name, n) != 0) {
        return false;
    }
    char next = at + n < (size_t)ctx->source_len ? ctx->source[at + n] : '\0';
    return !isalnum((unsigned char)next) && next != '_';
}

/* VB6: a bare call whose name a local or a parameter binds (`Dim DayState()
 * As Long` ... `DayState(1)`) indexes or reads that local and calls nothing
 * (CBMCall.callee_is_locally_bound). A procedure's own name on the left of its
 * body (`Load = x` in Function Load) is its return value: no local binds it, so
 * that write is left as it was (flag_local_writes). When binding tracking failed nothing is
 * flagged: the resolver then answers as before. */
static void flag_paren_index_bindings(CBMExtractCtx *ctx, WalkState *state) {
    if (!cbm_lang_indexes_with_parens(ctx->language) || state->lexical_binding_tracking_failed) {
        return;
    }
    for (int i = state->call_start_index; i < ctx->result->calls.count; i++) {
        CBMCall *call = &ctx->result->calls.items[i];
        const char *name = call->callee_name;
        if (name && name[0] && !strchr(name, '.') && call->site_end_byte != 0) {
            call->callee_is_locally_bound =
                ctx->language == CBM_LANG_VB6
                    ? name_locally_bound(ctx, state, name, call->site_start_byte)
                    : paren_index_site_is_bare_name(ctx, call) &&
                          paren_index_names_value(ctx, state, name, call->site_start_byte);
        }
    }
}

/* VB6 and Java: a write to a name that a local or a parameter binds there
 * (`int n; n = 3;`) writes that, never a member of the class
 * (CBMReadWrite.local_shadow). `this.n = 3` writes the member. */
static void flag_local_writes(CBMExtractCtx *ctx, WalkState *state) {
    if ((ctx->language != CBM_LANG_VB6 && ctx->language != CBM_LANG_JAVA) ||
        state->lexical_binding_tracking_failed) {
        return;
    }
    for (int i = 0; i < ctx->result->rw.count; i++) {
        CBMReadWrite *rw = &ctx->result->rw.items[i];
        bool unknown = rw->java_owner == CBM_JAVA_OWNER_UNKNOWN;
        if (rw->var_name && rw->var_name[0] && (unknown || !rw->is_member_access) &&
            rw->site_start_byte != 0) {
            rw->local_shadow =
                unknown ? java_inherits_no(ctx, state, rw->var_name, rw->site_start_byte,
                                           rw->enclosing_func_qn)
                        : name_locally_bound(ctx, state, rw->var_name, rw->site_start_byte);
        }
    }
}

/* A parameter or a local that hides an imported constant is not that constant
 * (#1147): the URL that names it is dropped. */
static void drop_hidden_url_refs(CBMExtractCtx *ctx, const WalkState *state) {
    for (int i = 0; i < ctx->result->call_url_refs.count; i++) {
        CBMCallUrlRef *ref = &ctx->result->call_url_refs.items[i];
        if (ref->call_index < (uint32_t)state->call_start_index) {
            continue;
        }
        uint32_t pos = ctx->result->calls.items[ref->call_index].site_start_byte;
        const char *p = ref->url;
        while (p && (p = strstr(p, "{@")) != NULL) {
            p += PAIR_LEN;
            const char *name = cbm_arena_strndup(ctx->arena, p, strcspn(p, ".}"));
            const CBMLexicalScope *scope =
                name ? lexical_binding_scope_at(state, lexical_scope_at(state, pos), name, pos,
                                                false)
                     : NULL;
            if (scope && scope->kind != CBM_LEXICAL_SCOPE_MODULE) {
                ref->url = NULL;
                break;
            }
        }
    }
}

/* `Part` of `<Ns.Part />` is no name of the file, so none that the file binds is meant. Only
 * such a use is marked before the bindings are looked up (handle_usages). */
static bool usage_is_element_part(const CBMUsage *usage) {
    return usage->semantic_reference_blocked && usage->semantic_reference_local_shadow;
}

void cbm_finalize_lexical_usages(CBMExtractCtx *ctx, WalkState *state) {
    if (!ctx || !state) {
        return;
    }
    if (state->lexical_binding_count > 1) {
        qsort(state->lexical_bindings, (size_t)state->lexical_binding_count,
              sizeof(*state->lexical_bindings), compare_lexical_bindings);
    }
    note_binding_ends(state);
    if (js_family_language(ctx->language)) {
        if (state->lexical_binding_tracking_failed) {
            for (int i = state->call_start_index; i < ctx->result->calls.count; ++i) {
                ctx->result->calls.items[i].js_producer_call = 0;
                ctx->result->calls.items[i].js_callee_unbound = false;
            }
        } else {
            flag_js_locally_bound_callees(ctx, state);
            drop_hidden_url_refs(ctx, state);
        }
    }
    for (int i = state->usage_start_index; i < ctx->result->usages.count; i++) {
        CBMUsage *usage = &ctx->result->usages.items[i];
        if (!usage->ref_name || !usage->ref_name[0] || usage_is_element_part(usage)) {
            continue;
        }
        if (usage->java_owner == CBM_JAVA_OWNER_UNKNOWN &&
            java_inherits_no(ctx, state, usage->ref_name, usage->site_start_byte,
                             usage->enclosing_func_qn)) {
            usage->semantic_reference_blocked = true;
            usage->semantic_reference_local_shadow = true;
        }
        /* VB.NET: `M.Attachments` reads a member, whatever local a name
         * without case matches (a parameter `attachments`). Java: `this.x`. */
        if ((ctx->language == CBM_LANG_VISUALBASIC || ctx->language == CBM_LANG_JAVA) &&
            usage->is_member_access) {
            continue;
        }
        const char *name = lexical_binding_key(ctx, state, usage->ref_name);
        if (!name) {
            continue;
        }
        const CBMLexicalScope *binding_scope = lexical_binding_scope_for_usage(
            state, usage, name, ctx->language == CBM_LANG_DART && usage->is_member_access);
        const CBMLexicalScope *inner = java_inner_member_scope(ctx, state, usage, name);
        binding_scope = inner ? inner : binding_scope;
        if (!binding_scope) {
            continue;
        }
        usage->semantic_reference_blocked = true;
        usage->semantic_reference_local_shadow = binding_scope->kind != CBM_LEXICAL_SCOPE_MODULE;
    }

    dart_finalize_call_bindings(ctx, state);
    flag_paren_index_bindings(ctx, state);
    flag_local_writes(ctx, state);

    /* Allocation failure must never widen textual fallback. Exact semantic
     * occurrence proof still runs first, but every unproven value fails closed
     * until the next clean extraction. */
    if (state->lexical_binding_tracking_failed) {
        for (int i = state->usage_start_index; i < ctx->result->usages.count; i++) {
            CBMUsage *usage = &ctx->result->usages.items[i];
            if (usage_is_element_part(usage)) {
                continue;
            }
            usage->semantic_reference_blocked = true;
            const CBMLexicalScope *scope = usage_lexical_scope(state, usage->lexical_scope_id);
            usage->semantic_reference_local_shadow =
                scope && scope->kind != CBM_LEXICAL_SCOPE_MODULE;
        }
    }
}

static char *perl_direct_coderef_name(CBMExtractCtx *ctx, TSNode node) {
    if (!ctx || ctx->language != CBM_LANG_PERL ||
        strcmp(ts_node_type(node), "refgen_expression") != 0 || !is_direct_argument_value(node)) {
        return NULL;
    }
    char *text = cbm_node_text(ctx->arena, node, ctx->source);
    const char *amp = text ? strchr(text, '&') : NULL;
    if (!amp) {
        return NULL;
    }
    const char *start = amp + 1;
    while (*start && isspace((unsigned char)*start)) {
        start++;
    }
    const char *end = start;
    while (*end && (isalnum((unsigned char)*end) || *end == '_' || *end == ':')) {
        end++;
    }
    return end > start ? cbm_arena_strndup(ctx->arena, start, (size_t)(end - start)) : NULL;
}

static bool inside_direct_perl_coderef(CBMExtractCtx *ctx, TSNode node, WalkState *state) {
    if (!ctx || ctx->language != CBM_LANG_PERL) {
        return false;
    }
    TSTreeCursor *cursor = binding_climb_cursor(ctx, state, node);
    for (TSNode parent = climb_parent(cursor, node); !ts_node_is_null(parent);
         parent = climb_parent(cursor, parent)) {
        if (strcmp(ts_node_type(parent), "refgen_expression") == 0) {
            return is_direct_argument_value(parent);
        }
        if (is_argument_container_kind(ts_node_type(parent))) {
            return false;
        }
    }
    return false;
}

static bool emit_direct_perl_coderef_usage(CBMExtractCtx *ctx, TSNode node,
                                           const char *enclosing_func_qn,
                                           uint32_t lexical_scope_id) {
    char *name = perl_direct_coderef_name(ctx, node);
    if (!name || !name[0]) {
        return false;
    }
    CBMUsage usage = {0};
    usage.ref_name = name;
    usage.enclosing_func_qn = enclosing_func_qn;
    usage.kind = CBM_USAGE_CALL_REFERENCE;
    usage.may_be_call_reference = true;
    usage.lexical_scope_id = lexical_scope_id;
    usage.site_start_byte = ts_node_start_byte(node);
    usage.site_end_byte = ts_node_end_byte(node);
    cbm_usages_push(&ctx->result->usages, ctx->arena, usage);
    return true;
}

// Try to emit a usage for a reference node. Returns early if the node should be skipped.
static void try_emit_usage(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec,
                           bool inside_call, bool inside_import) {
    if (emit_direct_perl_coderef_usage(ctx, node, cbm_enclosing_func_qn_cached(ctx, node), 0)) {
        return;
    }
    if (inside_direct_perl_coderef(ctx, node, NULL)) {
        return;
    }
    if (!is_reference_node(node, ctx->language)) {
        return;
    }
    if (is_call_argument_label(node)) {
        return;
    }
    if (inside_call || inside_import) {
        return;
    }
    if (is_binding_occurrence(ctx, node, spec, NULL) ||
        is_write_occurrence(ctx, node, spec, NULL)) {
        return;
    }
    char *name = reference_name(ctx, node);
    if (name && name[0] && !cbm_is_keyword(name, ctx->language)) {
        CBMUsage usage = {0};
        usage.ref_name = name;
        usage.enclosing_func_qn = cbm_enclosing_func_qn_cached(ctx, node);
        stamp_usage_site(ctx, &usage, node, name, NULL);
        cbm_usages_push(&ctx->result->usages, ctx->arena, usage);
    }
}

// Iterative usage walker — explicit stack.
//
// The call/import ancestry that gates usage emission is maintained as ENTER/
// EXIT counters on the walk instead of per-node ancestor re-walks: the old
// is_inside_call/is_inside_import helpers climbed every ancestor via
// ts_node_parent, and tree-sitter's ts_node_parent RE-DESCENDS from the root
// scanning siblings — O(depth x sibling-position) per node, which went
// quadratic on wide nodes (a 1,536-argument call in dotnet/runtime's JIT
// torture tests put 92% of extract time into these walks; 490 s for one
// 147 KB file). Counter semantics match the helpers exactly: strict ancestors
// only — a node is emitted BEFORE its own kind increments the counters, so a
// call node itself does not count as "inside a call".
static void walk_usages(CBMExtractCtx *ctx, TSNode root, const CBMLangSpec *spec) {
    typedef struct {
        TSNode node;
        uint32_t next_child;
        bool counts_call;
        bool counts_import;
    } UsageFrame;
    int cap = 256;
    UsageFrame *frames = (UsageFrame *)cbm_arena_alloc(ctx->arena, (size_t)cap * sizeof(*frames));
    if (!frames) {
        return;
    }
    bool has_imports =
        spec->language != CBM_LANG_CFML && spec->import_node_types && spec->import_node_types[0];
    bool has_from_imports = spec->import_from_types && spec->import_from_types[0];
    int call_depth = 0;
    int import_depth = 0;
    int top = 0;
    frames[top++] = (UsageFrame){root, 0, false, false};
    bool entering = true;

    while (top > 0) {
        UsageFrame *f = &frames[top - 1];
        if (entering) {
            try_emit_usage(ctx, f->node, spec, call_depth > 0, import_depth > 0);
            f->counts_call = cbm_is_call_site(ctx->language, f->node, spec->call_node_types);
            f->counts_import =
                (has_imports && cbm_kind_in_set(f->node, spec->import_node_types)) ||
                (has_from_imports && cbm_kind_in_set(f->node, spec->import_from_types));
            if (f->counts_call) {
                call_depth++;
            }
            if (f->counts_import) {
                import_depth++;
            }
        }
        uint32_t count = ts_node_child_count(f->node);
        if (f->next_child < count) {
            TSNode child = ts_node_child(f->node, f->next_child);
            f->next_child++;
            if (top == cap) {
                int new_cap = cap * 2;
                UsageFrame *grown =
                    (UsageFrame *)cbm_arena_alloc(ctx->arena, (size_t)new_cap * sizeof(*grown));
                if (!grown) {
                    return;
                }
                memcpy(grown, frames, (size_t)cap * sizeof(*frames));
                frames = grown;
                cap = new_cap;
            }
            frames[top++] = (UsageFrame){child, 0, false, false};
            entering = true;
        } else {
            if (f->counts_call) {
                call_depth--;
            }
            if (f->counts_import) {
                import_depth--;
            }
            top--;
            entering = false;
        }
    }
}

void cbm_extract_usages(CBMExtractCtx *ctx) {
    const CBMLangSpec *spec = cbm_lang_spec(ctx->language);
    if (!spec) {
        return;
    }

    walk_usages(ctx, ctx->root, spec);
}

// --- Unified handler: called once per node by the cursor walk ---
// Uses WalkState flags instead of parent-chain walks for O(1) context checks.

void handle_usages(CBMExtractCtx *ctx, TSNode node, const CBMLangSpec *spec, WalkState *state) {
    if (emit_direct_perl_coderef_usage(ctx, node, state->enclosing_func_qn,
                                       active_lexical_scope_id(state))) {
        return;
    }
    if (inside_direct_perl_coderef(ctx, node, state)) {
        return;
    }
    if (js_family_language(ctx->language) && strcmp(ts_node_type(node), "call_expression") == 0)
        js_note_factory(ctx, state, node);
    if (js_family_language(ctx->language) &&
        strcmp(ts_node_type(node), "shorthand_property_identifier_pattern") == 0) {
        js_note_destructured_member(ctx, state, node, spec);
    }
    bool reference_node = is_reference_node(node, ctx->language);
    const CBMOccurrenceSpec *occurrence = &occurrence_specs[ctx->language];
    bool possible_binding_leaf =
        ts_node_is_named(node) && ts_node_named_child_count(node) == 0 &&
        (state->inside_import || is_exact_language_binding(ctx, node, state) ||
         is_policy_binding(ctx, node, occurrence, state));
    if (!reference_node && !possible_binding_leaf) {
        return;
    }

    // An invocation relationship replaces only the exact AST occurrence it
    // consumes. Receivers, qualifiers, computed keys, arguments, and nested
    // bodies remain ordinary value references. Explicit callable syntax keeps
    // that exact occurrence as a typed reference instead of erasing it.
    bool exact_callee =
        (!ts_node_is_null(state->callee_expr) && ts_node_eq(node, state->callee_expr)) ||
        (!ts_node_is_null(state->callee_leaf) && ts_node_eq(node, state->callee_leaf));
    bool element_name = exact_callee && state->invocation_kind == CBM_INVOCATION_ELEMENT_NAME;
    if (exact_callee && !element_name) {
        if (state->invocation_kind == CBM_INVOCATION_ELEMENT &&
            ts_node_eq(node, state->callee_leaf)) {
            /* `Part` of `<Ns.Part />`: a use where the resolver knows its definition,
             * and never one by its name. */
            CBMUsage usage = {.ref_name = reference_name(ctx, node),
                              .enclosing_func_qn = state->enclosing_func_qn,
                              .lexical_scope_id = usage_lexical_scope_id_for_node(ctx, state, node),
                              .site_start_byte = ts_node_start_byte(node),
                              .site_end_byte = ts_node_end_byte(node),
                              .kind = CBM_USAGE_VALUE,
                              .may_be_call_reference = true,
                              .semantic_reference_blocked = true,
                              .semantic_reference_local_shadow = true};
            if (usage.ref_name && usage.ref_name[0]) {
                cbm_usages_push(&ctx->result->usages, ctx->arena, usage);
            }
            return;
        }
        if (reference_node && state->invocation_kind == CBM_INVOCATION_CALLABLE_REFERENCE) {
            char *name = reference_name(ctx, node);
            if (name && name[0] && !cbm_is_keyword(name, ctx->language)) {
                CBMUsage usage = {0};
                usage.ref_name = name;
                usage.enclosing_func_qn = state->enclosing_func_qn;
                usage.lexical_scope_id = usage_lexical_scope_id_for_node(ctx, state, node);
                /* Kotlin callable-reference syntax is only a precision
                 * candidate. The semantic pass decides whether `::name`
                 * denotes one exact callable; unresolved properties and
                 * ambiguous values must remain ordinary USAGE. */
                if (ctx->language == CBM_LANG_KOTLIN) {
                    usage.kind = CBM_USAGE_VALUE;
                    usage.may_be_call_reference = true;
                } else {
                    usage.kind = CBM_USAGE_CALL_REFERENCE;
                }
                usage.site_start_byte = ts_node_start_byte(node);
                usage.site_end_byte = ts_node_end_byte(node);
                cbm_usages_push(&ctx->result->usages, ctx->arena, usage);
            }
        }
        return;
    }
    if (is_forward_sibling_callee(ctx->language, node)) {
        return;
    }
    if (is_call_argument_label_walk(node, state)) {
        return;
    }
    // Imports do not emit ordinary usages, but their binding occurrence must
    // be recorded before the subtree is skipped.
    if (state->inside_import) {
        if (is_import_binding_occurrence(ctx, node, spec)) {
            char *binding_name = reference_name(ctx, node);
            if (binding_name && binding_name[0] && !cbm_is_keyword(binding_name, ctx->language)) {
                record_lexical_binding(ctx, state, node, spec, binding_name, true);
            }
        }
        return;
    }

    bool python_scope_directive =
        ctx->language == CBM_LANG_PYTHON && python_scope_directive_kind(ctx, state, node) != 0;
    if (python_scope_directive || is_binding_occurrence(ctx, node, spec, state)) {
        char *binding_name = reference_name(ctx, node);
        if (binding_name && binding_name[0] && !cbm_is_keyword(binding_name, ctx->language)) {
            record_lexical_binding(ctx, state, node, spec, binding_name, false);
        }
        return;
    }
    if (!reference_node) {
        return;
    }
    if (js_family_language(ctx->language) &&
        js_renamed_member(node, binding_climb_cursor(ctx, state, node))) {
        js_note_destructured_member(ctx, state, node, spec);
    }
    js_note_loop_variable(ctx, state, node);
    if (is_write_occurrence(ctx, node, spec, state)) {
        if (ctx->language == CBM_LANG_OBJECTSCRIPT_UDL ||
            ctx->language == CBM_LANG_OBJECTSCRIPT_ROUTINE) {
            char *binding_name = reference_name(ctx, node);
            if (binding_name && binding_name[0] && !cbm_is_keyword(binding_name, ctx->language)) {
                record_lexical_binding(ctx, state, node, spec, binding_name, false);
            }
        }
        return;
    }

    char *name = reference_name(ctx, node);
    /* VB keyword-escaped reference (`[Errors].FILE_NOT_FOUND`): the brackets
     * are lexical, the declared name is the bare word (review #3402). */
    if (name && ctx->language == CBM_LANG_VISUALBASIC) {
        cbm_vb_strip_escape_brackets(name);
    }
    if (name && name[0] && !cbm_is_keyword(name, ctx->language)) {
        CBMUsage usage = {0};
        usage.ref_name = name;
        usage.enclosing_func_qn = state->enclosing_func_qn;
        usage.lexical_scope_id = usage_lexical_scope_id_for_node(ctx, state, node);
        /* The member half of a selector is its own reference node
         * (field_identifier); record that shape — the name alone cannot carry
         * it, and the Go Field guard keys on it (#1962). Dart's member half is
         * the identifier of a `.x`, `?.x` or `..x` selector. */
        usage.java_owner = java_member_owner(ctx, state, node);
        usage.is_member_access = strcmp(ts_node_type(node), "field_identifier") == 0 ||
                                 is_dart_member_half(ctx, state, node) ||
                                 usage.java_owner != CBM_JAVA_OWNER_NONE;
        usage.of_other_type = is_member_of_other_type(ctx, state, node);
        /* VB.NET: the member half of a member_access_expression
         * (`x.Count`, `list.Add`) — with the receiver's source text, so the
         * resolve passes can keep qualified references (`RMHomeConst.ADD`)
         * and self receivers while refusing the weak short-name Field bind
         * (TZ member-access-resolution R1/R2). The receiver's declared type
         * goes along when the file states it (review #3402: `npu.ChildDevices`
         * with `Dim npu As X` binds X's field). The pair lands in the
         * vb_usage_members side array, so CBMUsage keeps main's packing. */
        const char *vb_receiver = NULL;
        const char *vb_receiver_type = NULL;
        if (ctx->language == CBM_LANG_VISUALBASIC && !usage.is_member_access) {
            TSNode parent = ts_node_parent(node);
            if (!ts_node_is_null(parent) &&
                strcmp(ts_node_type(parent), "member_access_expression") == 0) {
                TSNode member = ts_node_child_by_field_name(parent, TS_FIELD("member"));
                if (!ts_node_is_null(member) && ts_node_eq(member, node)) {
                    usage.is_member_access = true;
                    TSNode object = ts_node_child_by_field_name(parent, TS_FIELD("object"));
                    if (!ts_node_is_null(object)) {
                        char *recv = cbm_node_text(ctx->arena, object, ctx->source);
                        cbm_vb_strip_escape_brackets(recv);
                        vb_receiver = recv;
                    }
                    vb_receiver_type = cbm_vb_access_receiver_type(ctx, parent, true);
                }
            }
        }
        stamp_usage_site(ctx, &usage, node, name, state);
        usage.element_name = element_name;
        /* The usage first, then its side entry: a failed usages push (OOM)
         * must not leave the member evidence to the NEXT usage. */
        int vb_usages_before = ctx->result->usages.count;
        cbm_usages_push(&ctx->result->usages, ctx->arena, usage);
        if (ctx->result->usages.count > vb_usages_before) {
            cbm_vb_usage_member_push(&ctx->result->vb_usage_members, ctx->arena,
                                     (uint32_t)vb_usages_before, vb_receiver, vb_receiver_type);
        }
    }
}
