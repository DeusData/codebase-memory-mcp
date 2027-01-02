#include "cbm.h"
#include "arena.h" // CBMArena, cbm_arena_strdup/strndup/sprintf
#include "helpers.h"
#include "lang_specs.h"      // CBMLangSpec, CBMEmbeddedLangSpec, cbm_lang_spec, cbm_ts_language
#include "tree_sitter/api.h" // TSNode, ts_node_*
#include "foundation/constants.h"
#include "foundation/compat.h"     /* CBM_TLS */
#include "foundation/hash_table.h" /* the names a Svelte component declares */
#include "foundation/mem_core.h"   /* cbm_realloc/cbm_free -- Svelte block scopes */
#include "extract_node_stack.h"
#include <stdint.h> // uint32_t
#include <limits.h>
#include <string.h>
#include <ctype.h>

/* Local constants for magic number elimination. */
enum {
    MIN_WOLFRAM_CHILDREN = 2,
    /* Nested `#if` branches followed while collecting C includes. */
    C_INCLUDE_NEST_LIMIT = 64,
    SECOND_IDX = 1,
};

// Field name length for ts_node_child_by_field_name() calls.
#define FIELD_LEN_MODULE_NAME 11 // strlen("module_name")

// Forward declarations
static void parse_go_imports(CBMExtractCtx *ctx);
static void parse_python_imports(CBMExtractCtx *ctx);
static void parse_es_imports(CBMExtractCtx *ctx);
static void parse_java_imports(CBMExtractCtx *ctx);
static void parse_scala_imports(CBMExtractCtx *ctx);
static void parse_rust_imports(CBMExtractCtx *ctx);
static void parse_c_imports(CBMExtractCtx *ctx);
static void parse_ruby_imports(CBMExtractCtx *ctx);
static void parse_lua_imports(CBMExtractCtx *ctx);
static void parse_r_imports(CBMExtractCtx *ctx);
static void parse_kotlin_imports(CBMExtractCtx *ctx);
static void parse_dart_imports(CBMExtractCtx *ctx);
static void parse_haskell_imports(CBMExtractCtx *ctx);
static void parse_zig_imports(CBMExtractCtx *ctx);
static void parse_generic_imports(CBMExtractCtx *ctx, const char *node_type);
static void parse_perl_imports(CBMExtractCtx *ctx);
static void parse_wolfram_imports(CBMExtractCtx *ctx);
static void parse_php_imports(CBMExtractCtx *ctx);
static void parse_csharp_imports(CBMExtractCtx *ctx);
static void parse_visual_basic_imports(CBMExtractCtx *ctx);
static void parse_spec_imports(CBMExtractCtx *ctx);
static void parse_julia_imports(CBMExtractCtx *ctx);
static void parse_hare_imports(CBMExtractCtx *ctx);
static void parse_pascal_imports(CBMExtractCtx *ctx);
static void parse_powershell_imports(CBMExtractCtx *ctx);
static void parse_lisp_imports(CBMExtractCtx *ctx);
static void parse_starlark_imports(CBMExtractCtx *ctx);
static void parse_tcl_imports(CBMExtractCtx *ctx);
static void parse_teal_imports(CBMExtractCtx *ctx);
static void parse_shell_source_imports(CBMExtractCtx *ctx);
static void parse_make_imports(CBMExtractCtx *ctx);
static void parse_css_imports(CBMExtractCtx *ctx);
static void parse_html_imports(CBMExtractCtx *ctx);
static void parse_cmake_imports(CBMExtractCtx *ctx);
static void parse_bitbake_imports(CBMExtractCtx *ctx);
static void parse_kconfig_imports(CBMExtractCtx *ctx);
static void parse_gn_imports(CBMExtractCtx *ctx);
static void parse_just_imports(CBMExtractCtx *ctx);
static void parse_nix_imports(CBMExtractCtx *ctx);
static void parse_jsonnet_imports(CBMExtractCtx *ctx);
static void parse_pkl_imports(CBMExtractCtx *ctx);
static void parse_nickel_imports(CBMExtractCtx *ctx);
static void parse_thrift_imports(CBMExtractCtx *ctx);
static void parse_capnp_imports(CBMExtractCtx *ctx);
static void parse_dlang_imports(CBMExtractCtx *ctx);
static void parse_tablegen_imports(CBMExtractCtx *ctx);
static void parse_crystal_imports(CBMExtractCtx *ctx);
static void parse_fsharp_imports(CBMExtractCtx *ctx);
static void parse_ada_imports(CBMExtractCtx *ctx);
static void parse_elm_imports(CBMExtractCtx *ctx);
static void parse_move_imports(CBMExtractCtx *ctx);
static void parse_smali_imports(CBMExtractCtx *ctx);
static void parse_tlaplus_imports(CBMExtractCtx *ctx);
static void parse_vhdl_imports(CBMExtractCtx *ctx);
static void parse_wit_imports(CBMExtractCtx *ctx);
static void parse_smithy_imports(CBMExtractCtx *ctx);
static void parse_hyprlang_imports(CBMExtractCtx *ctx);

// Helper: strip quotes from a string literal
static char *strip_quotes(CBMArena *a, const char *s) {
    if (!s) {
        return NULL;
    }
    size_t len = strlen(s);
    if (len >= CBM_QUOTE_PAIR && (s[0] == '"' || s[0] == '\'') && s[len - SKIP_ONE] == s[0]) {
        return cbm_arena_strndup(a, s + SKIP_ONE, len - PAIR_LEN);
    }
    return cbm_arena_strdup(a, s);
}

// Helper: get last path component as local name.
// Recognizes every separator used across the supported import syntaxes:
//   '/'  (Go / TS / JS paths), '.' (Java / Kotlin / C# / Python dotted names),
//   '::' (Rust / C++ scope), '\\' (PHP namespaces).  The last separator of any
//   kind wins, so "std::collections::HashMap" → "HashMap" and
//   "App\\Http\\Controller" → "Controller".
static const char *path_last(CBMArena *a, const char *path) {
    if (!path) {
        return NULL;
    }
    const char *last_sep = NULL;
    for (const char *p = path; *p; p++) {
        if (*p == '/' || *p == '.' || *p == ':' || *p == '\\') {
            last_sep = p;
        }
    }
    if (last_sep) {
        return cbm_arena_strdup(a, last_sep + SKIP_ONE);
    }
    return path;
}

/* An unaliased dotted Python import binds its first component, not its last:
 * `import xml.etree` introduces `xml`.  Keep module_path intact for dependency
 * resolution while recording the language-correct local spelling. */
static const char *python_import_root(CBMArena *a, const char *path) {
    if (!path) {
        return NULL;
    }
    const char *dot = strchr(path, '.');
    return dot ? cbm_arena_strndup(a, path, (size_t)(dot - path)) : path;
}

/* Spell `from <module> import <name>` as one dotted path. A package-relative
 * module (`from . import x`, `from .. import x`) is nothing but dots, which
 * already end in the separator: joining with another '.' would add a level and
 * name the PARENT package ("..x"), so the import resolved one package too high
 * and fell to a same-named definition anywhere in the project. */
static const char *python_join_from_import(CBMArena *a, const char *module, const char *name) {
    size_t len = strlen(module);
    if (len > 0 && module[len - SKIP_ONE] == '.') {
        return cbm_arena_sprintf(a, "%s%s", module, name);
    }
    return cbm_arena_sprintf(a, "%s.%s", module, name);
}

// --- Go imports ---
// import_declaration -> import_spec_list -> import_spec -> (name, path)

/* `m/store/v2`: the folder `store` and the version `v2`. False for any other
 * path, also when the folder cannot be a package identifier. */
static bool go_split_version(CBMArena *a, const char *path, const char **folder,
                             const char **version) {
    const char *slash = strrchr(path, '/');
    if (!slash || slash == path || slash[1] != 'v' || slash[2] < '2' || slash[2] > '9') {
        return false;
    }
    const char *end = slash + 2;
    while (*end >= '0' && *end <= '9') {
        end++;
    }
    const char *parent = slash;
    while (parent > path && parent[-1] != '/') {
        parent--;
    }
    bool valid = *end == '\0' && parent < slash &&
                 ((*parent >= 'a' && *parent <= 'z') || (*parent >= 'A' && *parent <= 'Z') ||
                  *parent == '_');
    for (const char *p = parent + SKIP_ONE; valid && p < slash; p++) {
        valid = (*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') || (*p >= '0' && *p <= '9') ||
                *p == '_';
    }
    if (valid) {
        *folder = cbm_arena_strndup(a, parent, (size_t)(slash - parent));
        *version = slash + SKIP_ONE;
    }
    return valid && *folder;
}

/* An import `m/store/v2` without a name of its own. */
typedef struct GoVersionImport {
    const char *folder;
    const char *version;
    struct GoVersionImport *next;
} GoVersionImport;

/* The names of a Go file: `written` holds each x of an `x.y`, `declared` what the
 * file declares itself, a variable or an import. Both NULL until read. */
typedef struct {
    CBMHashTable *written;
    CBMHashTable *declared;
    GoVersionImport *imports;
} GoFileNames;

static void go_add_name(CBMExtractCtx *ctx, CBMHashTable *set, TSNode node) {
    const char *kind = ts_node_is_null(node) ? "" : ts_node_type(node);
    if (strcmp(kind, "identifier") == 0 || strcmp(kind, "type_identifier") == 0 ||
        strcmp(kind, "package_identifier") == 0) {
        const char *name = cbm_node_text(ctx->arena, node, ctx->source);
        if (name && !cbm_ht_get(set, name)) {
            cbm_ht_set(set, name, (void *)name);
        }
    }
}

static void go_add_version_import(CBMExtractCtx *ctx, GoFileNames *names, TSNode spec) {
    CBMArena *a = ctx->arena;
    TSNode path_node = ts_node_child_by_field_name(spec, TS_FIELD("path"));
    GoVersionImport *imp = (GoVersionImport *)cbm_arena_alloc(a, sizeof(*imp));
    if (!imp || ts_node_is_null(path_node) ||
        !ts_node_is_null(ts_node_child_by_field_name(spec, TS_FIELD("name")))) {
        return;
    }
    const char *path = strip_quotes(a, cbm_node_text(a, path_node, ctx->source));
    if (path && go_split_version(a, path, &imp->folder, &imp->version)) {
        imp->next = names->imports;
        names->imports = imp;
    }
}

static void go_add_node_names(CBMExtractCtx *ctx, GoFileNames *names, TSNode node,
                              const char *field) {
    const char *kind = ts_node_type(node);
    TSNode list = {0};
    if (strcmp(kind, "selector_expression") == 0) {
        go_add_name(ctx, names->written, ts_node_child_by_field_name(node, TS_FIELD("operand")));
    } else if (strcmp(kind, "qualified_type") == 0) {
        go_add_name(ctx, names->written, ts_node_child_by_field_name(node, TS_FIELD("package")));
    } else if (strcmp(kind, "import_spec") == 0) {
        go_add_version_import(ctx, names, node);
    } else if (field && strcmp(field, "name") == 0) {
        go_add_name(ctx, names->declared, node);
    } else if (strcmp(kind, "short_var_declaration") == 0 || strcmp(kind, "range_clause") == 0 ||
               strcmp(kind, "receive_statement") == 0) {
        list = ts_node_child_by_field_name(node, TS_FIELD("left"));
    } else if (strcmp(kind, "type_switch_statement") == 0) {
        list = ts_node_child_by_field_name(node, TS_FIELD("alias"));
    }
    uint32_t count = ts_node_is_null(list) ? 0 : ts_node_named_child_count(list);
    for (uint32_t i = 0; i < count; i++) {
        go_add_name(ctx, names->declared, ts_node_named_child(list, i));
    }
}

/* The tree and not the text: a comment and a string write no name. */
static void go_read_names(CBMExtractCtx *ctx, GoFileNames *names) {
    names->written = cbm_ht_create(CBM_SZ_64);
    names->declared = cbm_ht_create(CBM_SZ_64);
    if (!names->written || !names->declared) {
        return;
    }
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    bool more = true;
    while (more) {
        go_add_node_names(ctx, names, ts_tree_cursor_current_node(&cursor),
                          ts_tree_cursor_current_field_name(&cursor));
        more = ts_tree_cursor_goto_first_child(&cursor);
        while (!more) {
            more = ts_tree_cursor_goto_next_sibling(&cursor);
            if (!more && !ts_tree_cursor_goto_parent(&cursor)) {
                break;
            }
        }
    }
    ts_tree_cursor_delete(&cursor);
    /* An import whose folder is not written is named by its version. */
    for (const GoVersionImport *imp = names->imports; imp; imp = imp->next) {
        if (!cbm_ht_get(names->written, imp->folder)) {
            cbm_ht_set(names->declared, imp->version, (void *)imp->version);
        }
    }
}

/* A semantic-import version suffix (`/v2`, `/v3`, ...) versions the module;
 * it is not the package identifier used by Go source. Prefer the preceding
 * path component when it is a plausible package identifier. This is the same
 * conventional fallback used when the target package clause is unavailable;
 * an explicit import name remains authoritative in parse_go_import_spec.
 * A package can be named `v2` as well (`k8s.io/api/autoscaling/v2`), and the file
 * says so: Go refuses an unused import, so a file that writes `v2.X` and never
 * `autoscaling.X` names it v2. One that writes both does too (`autoscaling` is a
 * variable), unless v2 is declared: a variable, or another import named v2. */
static const char *go_import_local_name(CBMExtractCtx *ctx, const char *path, GoFileNames *names) {
    const char *folder = NULL;
    const char *version = NULL;
    if (!go_split_version(ctx->arena, path, &folder, &version)) {
        return path_last(ctx->arena, path);
    }
    if (!names->written) {
        go_read_names(ctx, names);
    }
    if (!names->written || !names->declared || !cbm_ht_get(names->written, version)) {
        return folder;
    }
    bool folder_named = cbm_ht_get(names->written, folder) && cbm_ht_get(names->declared, version);
    return folder_named ? folder : version;
}

// Parse a single Go import_spec node.
static void parse_go_import_spec(CBMExtractCtx *ctx, TSNode spec, GoFileNames *names) {
    CBMArena *a = ctx->arena;
    TSNode path_node = ts_node_child_by_field_name(spec, TS_FIELD("path"));
    if (ts_node_is_null(path_node)) {
        return;
    }
    char *path = strip_quotes(a, cbm_node_text(a, path_node, ctx->source));
    if (!path || !path[0]) {
        return;
    }

    /* cgo: `import "C"` names the cgo PSEUDO-package, not a real one — "C" is
     * reserved by go/build and no package with that import path can exist.
     * Emitting it as an ordinary import makes the import resolver fall through
     * to its symbol-name fallback (cbm_pipeline_resolve_import_node Strategy 3,
     * pass_pkgmap.c), which matches the literal name "C" against every project
     * node called C and picks the lexicographically smallest: on a real Go repo
     * all 27 cgo files pointed their IMPORTS edge at the same unrelated `C`
     * member of a test helper. Drop it — the C side is not a graph package, and
     * the file's remaining imports are unaffected. */
    if (strcmp(path, "C") == 0) {
        return;
    }

    TSNode name_node = ts_node_child_by_field_name(spec, TS_FIELD("name"));
    const char *local_name = !ts_node_is_null(name_node) ? cbm_node_text(a, name_node, ctx->source)
                                                         : go_import_local_name(ctx, path, names);

    CBMImport imp = {.local_name = local_name, .module_path = path};
    cbm_imports_push(&ctx->result->imports, a, imp);
}

static void parse_go_imports(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    GoFileNames names = {0};
    do {
        TSNode decl = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(decl), "import_declaration") != 0) {
            continue;
        }

        uint32_t dc = ts_node_child_count(decl);
        for (uint32_t j = 0; j < dc; j++) {
            TSNode child = ts_node_child(decl, j);
            const char *ck = ts_node_type(child);
            if (strcmp(ck, "import_spec") == 0) {
                parse_go_import_spec(ctx, child, &names);
            } else if (strcmp(ck, "import_spec_list") == 0) {
                uint32_t sc = ts_node_child_count(child);
                for (uint32_t k = 0; k < sc; k++) {
                    TSNode spec = ts_node_child(child, k);
                    if (strcmp(ts_node_type(spec), "import_spec") == 0) {
                        parse_go_import_spec(ctx, spec, &names);
                    }
                }
            }
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    cbm_ht_free(names.written);
    cbm_ht_free(names.declared);
    ts_tree_cursor_delete(&cursor);
}

// --- Python imports ---
// import_statement: import X, import X as Y
// import_from_statement: from X import Y, from X import Y as Z

// Emit a Python aliased_import (import X as Y / from X import Y as Z).
static void emit_py_aliased_import(CBMExtractCtx *ctx, TSNode child, const char *mod_prefix) {
    CBMArena *a = ctx->arena;
    TSNode mod_node = ts_node_child_by_field_name(child, TS_FIELD("name"));
    TSNode alias_node = ts_node_child_by_field_name(child, TS_FIELD("alias"));
    if (ts_node_is_null(mod_node)) {
        return;
    }
    char *name = cbm_node_text(a, mod_node, ctx->source);
    if (!name || !name[0]) {
        return;
    }
    const char *local = !ts_node_is_null(alias_node) ? cbm_node_text(a, alias_node, ctx->source)
                                                     : path_last(a, name);
    const char *full = mod_prefix ? python_join_from_import(a, mod_prefix, name) : name;
    CBMImport imp = {.local_name = local, .module_path = full};
    cbm_imports_push(&ctx->result->imports, a, imp);
}

// Process a single Python import_statement node (import X, import X as Y).
// `import a, b as c` gives every module the `name` field, so walk all the
// children: ts_node_child_by_field_name would return only the first one.
static void process_py_import_stmt(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t j = 0; j < nc; j++) {
        TSNode child = ts_node_child(node, j);
        const char *ck = ts_node_type(child);
        if (strcmp(ck, "dotted_name") == 0 || strcmp(ck, "identifier") == 0) {
            char *mod = cbm_node_text(a, child, ctx->source);
            if (mod && mod[0]) {
                CBMImport imp = {.local_name = python_import_root(a, mod), .module_path = mod};
                cbm_imports_push(&ctx->result->imports, a, imp);
            }
        } else if (strcmp(ck, "aliased_import") == 0) {
            /* `import util as u`: take the real module name, not "util as u". */
            emit_py_aliased_import(ctx, child, NULL);
        }
    }
}

// Resolve the module_name node for a Python import_from_statement.
static TSNode resolve_py_module_node(TSNode node) {
    TSNode module_node = ts_node_child_by_field_name(node, "module_name", FIELD_LEN_MODULE_NAME);
    if (ts_node_is_null(module_node)) {
        uint32_t nc = ts_node_child_count(node);
        for (uint32_t j = 0; j < nc; j++) {
            TSNode c = ts_node_child(node, j);
            if (strcmp(ts_node_type(c), "dotted_name") == 0 ||
                strcmp(ts_node_type(c), "relative_import") == 0) {
                return c;
            }
        }
    }
    return module_node;
}

// Emit a Python import-from name child (identifier/dotted_name).
static void emit_py_import_from_name(CBMExtractCtx *ctx, TSNode child, const char *mod_path) {
    CBMArena *a = ctx->arena;
    char *name = cbm_node_text(a, child, ctx->source);
    if (name && name[0]) {
        const char *full = mod_path ? python_join_from_import(a, mod_path, name) : name;
        CBMImport imp = {.local_name = name, .module_path = full};
        cbm_imports_push(&ctx->result->imports, a, imp);
    }
}

// Process a single Python import_from_statement node (from X import Y [as Z]).
static void process_py_import_from(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    // `from __future__ import annotations` is a dedicated node type whose first
    // child is the literal `__future__` keyword (an identifier, not a
    // dotted_name).  Emit a single import for `__future__` and return.
    if (strcmp(ts_node_type(node), "future_import_statement") == 0) {
        CBMImport imp = {.local_name = cbm_arena_strdup(a, "__future__"),
                         .module_path = cbm_arena_strdup(a, "__future__")};
        cbm_imports_push(&ctx->result->imports, a, imp);
        return;
    }
    TSNode module_node = resolve_py_module_node(node);
    char *mod_path =
        ts_node_is_null(module_node) ? NULL : cbm_node_text(a, module_node, ctx->source);

    uint32_t nc = ts_node_child_count(node);
    bool emitted = false;
    for (uint32_t j = 0; j < nc; j++) {
        TSNode child = ts_node_child(node, j);
        const char *ck = ts_node_type(child);
        if (strcmp(ck, "identifier") == 0 || strcmp(ck, "dotted_name") == 0) {
            if (!ts_node_is_null(module_node) &&
                ts_node_start_byte(child) == ts_node_start_byte(module_node)) {
                continue;
            }
            emit_py_import_from_name(ctx, child, mod_path);
            emitted = true;
        } else if (strcmp(ck, "aliased_import") == 0) {
            emit_py_aliased_import(ctx, child, mod_path);
            emitted = true;
        } else if (strcmp(ck, "wildcard_import") == 0) {
            // `from os.path import *` — the module itself is the import.
            if (mod_path && mod_path[0]) {
                CBMImport imp = {.local_name = path_last(a, mod_path), .module_path = mod_path};
                cbm_imports_push(&ctx->result->imports, a, imp);
                emitted = true;
            }
        }
    }
    // Defensive: a from-import with a module but no recognized name child
    // (grammar variant) still records the module as an import.
    if (!emitted && mod_path && mod_path[0]) {
        CBMImport imp = {.local_name = path_last(a, mod_path), .module_path = mod_path};
        cbm_imports_push(&ctx->result->imports, a, imp);
    }
}

/* `TYPE_CHECKING` or `<module>.TYPE_CHECKING` (typing.TYPE_CHECKING, t.TYPE_CHECKING). */
static bool py_is_type_checking_condition(CBMExtractCtx *ctx, TSNode cond) {
    if (ts_node_is_null(cond)) {
        return false;
    }
    TSNode name = cond;
    if (strcmp(ts_node_type(cond), "attribute") == 0) {
        name = ts_node_child_by_field_name(cond, TS_FIELD("attribute"));
    }
    if (ts_node_is_null(name) || strcmp(ts_node_type(name), "identifier") != 0) {
        return false;
    }
    const char *text = cbm_node_text(ctx->arena, name, ctx->source);
    return text && strcmp(text, "TYPE_CHECKING") == 0;
}

/* One import statement; `type_only` flags every import it records. */
static void process_py_import_node(CBMExtractCtx *ctx, TSNode node, bool type_only) {
    const char *kind = ts_node_type(node);
    int before = ctx->result->imports.count;
    if (strcmp(kind, "import_statement") == 0) {
        process_py_import_stmt(ctx, node);
    } else if (strcmp(kind, "import_from_statement") == 0 ||
               strcmp(kind, "future_import_statement") == 0) {
        // `from __future__ import annotations` is a distinct node type in
        // tree-sitter-python but has the same shape (module + name list).
        process_py_import_from(ctx, node);
    }
    for (int i = before; type_only && i < ctx->result->imports.count; i++) {
        ctx->result->imports.items[i].type_checking_only = true;
    }
}

static bool py_is_import_node(TSNode node) {
    const char *kind = ts_node_type(node);
    return strcmp(kind, "import_statement") == 0 || strcmp(kind, "import_from_statement") == 0 ||
           strcmp(kind, "future_import_statement") == 0;
}

static bool py_import_is_wildcard(TSNode import_node) {
    uint32_t n = ts_node_child_count(import_node);
    for (uint32_t i = 0; i < n; i++) {
        if (strcmp(ts_node_type(ts_node_child(import_node, i)), "wildcard_import") == 0) {
            return true;
        }
    }
    return false;
}

/* Records, unflagged, every import statement anywhere under `root` (the
 * runtime alternative of a TYPE_CHECKING block usually nests them in
 * try/except ImportError). An iterative pre-order walk: adversarially deep
 * nesting must not exhaust the stack. Returns true when one of them is a star
 * import. */
static bool py_record_subtree_imports(CBMExtractCtx *ctx, TSNode root) {
    bool star = false;
    TSTreeCursor cursor = ts_tree_cursor_new(root);
    for (;;) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        bool is_import = py_is_import_node(node);
        if (is_import) {
            process_py_import_node(ctx, node, false);
            star = star || py_import_is_wildcard(node);
        }
        if (!is_import && ts_tree_cursor_goto_first_child(&cursor)) {
            continue;
        }
        while (!ts_tree_cursor_goto_next_sibling(&cursor)) {
            if (!ts_tree_cursor_goto_parent(&cursor)) {
                ts_tree_cursor_delete(&cursor);
                return star;
            }
        }
    }
}

/* Drops the imports [first, mark) whose local name an import at [mark, count)
 * binds as well (every one when `star`), then the imports [mark, count). */
static void py_drop_rebound_imports(CBMImportArray *imports, int first, int mark, bool star) {
    int keep = first;
    for (int i = first; i < mark; i++) {
        const CBMImport *imp = &imports->items[i];
        bool rebound = star;
        for (int j = mark; !rebound && j < imports->count; j++) {
            rebound = imp->local_name && imports->items[j].local_name &&
                      strcmp(imp->local_name, imports->items[j].local_name) == 0;
        }
        if (!rebound) {
            imports->items[keep++] = *imp;
        }
    }
    imports->count = keep;
}

/* A module-level `if TYPE_CHECKING:` holds imports a type checker sees and
 * the interpreter never runs (#1277: an annotated field's type is usually
 * imported exactly there, to avoid an import cycle). Record the imports of
 * its consequence block, flagged type_checking_only. Its elif/else branches
 * are runtime alternatives and stay unrecorded, as every other compound
 * statement's imports do; a name they bind again (the compat shape: the same
 * name imported in `else:` under try/except ImportError) is bound at runtime,
 * so its TYPE_CHECKING import is no annotation-only import and is dropped as
 * well, and a star import there may bind any name. */
static void process_py_type_checking_block(CBMExtractCtx *ctx, TSNode if_node) {
    if (!py_is_type_checking_condition(
            ctx, ts_node_child_by_field_name(if_node, TS_FIELD("condition")))) {
        return;
    }
    TSNode body = ts_node_child_by_field_name(if_node, TS_FIELD("consequence"));
    if (ts_node_is_null(body)) {
        return;
    }
    int first = ctx->result->imports.count;
    TSTreeCursor cursor = ts_tree_cursor_new(body);
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            process_py_import_node(ctx, ts_tree_cursor_current_node(&cursor), true);
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    int mark = ctx->result->imports.count;
    bool star = false;
    uint32_t n = ts_node_child_count(if_node);
    for (uint32_t i = 0; i < n; i++) {
        TSNode alt = ts_node_child(if_node, i);
        const char *kind = ts_node_type(alt);
        if (strcmp(kind, "elif_clause") == 0 || strcmp(kind, "else_clause") == 0) {
            star = py_record_subtree_imports(ctx, alt) || star;
        }
    }
    py_drop_rebound_imports(&ctx->result->imports, first, mark, star);
}

/* An import inside a def body binds a local of that function (#2285): `def f():
 * from pkg.store import Store; Store().load()`. Record every such import, at
 * any depth of the body (try/if/with, nested defs), flagged function_scope:
 * no module-scope import map binds it, and the Python LSP binds it where the
 * statement stands. A local name a module-level import binds as well stays
 * unrecorded: every per-name consumer would conflate the two bindings, and
 * the LSP then binds the function's own import as UNKNOWN (fail closed). An
 * iterative walk: adversarially deep nesting must not exhaust the stack. */
static void py_record_function_imports(CBMExtractCtx *ctx) {
    CBMImportArray *imports = &ctx->result->imports;
    int module_count = imports->count;
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    for (bool walking = true; walking;) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        bool is_def = strcmp(ts_node_type(node), "function_definition") == 0;
        if (is_def) {
            TSNode body = ts_node_child_by_field_name(node, TS_FIELD("body"));
            if (!ts_node_is_null(body)) {
                (void)py_record_subtree_imports(ctx, body);
            }
        }
        if (!is_def && ts_tree_cursor_goto_first_child(&cursor)) {
            continue;
        }
        while (walking && !ts_tree_cursor_goto_next_sibling(&cursor)) {
            walking = ts_tree_cursor_goto_parent(&cursor);
        }
    }
    ts_tree_cursor_delete(&cursor);
    int keep = module_count;
    for (int i = module_count; i < imports->count; i++) {
        CBMImport imp = imports->items[i];
        bool module_bound = false;
        for (int j = 0; j < module_count && !module_bound; j++) {
            module_bound = imp.local_name && imports->items[j].local_name &&
                           strcmp(imp.local_name, imports->items[j].local_name) == 0;
        }
        if (!module_bound) {
            imp.function_scope = true;
            imports->items[keep++] = imp;
        }
    }
    imports->count = keep;
}

static void py_drop_absolute_imports(CBMImportArray *imports, int first) {
    int keep = first;
    for (int i = first; i < imports->count; i++) {
        if (imports->items[i].module_path[0] == '.') {
            imports->items[keep++] = imports->items[i];
        }
    }
    imports->count = keep;
}

/* Writes `text` and `end` at `at`, which has the room. Returns the place after them. */
static char *py_put_text(char *at, const char *text, char end) {
    size_t len = strlen(text);
    memcpy(at, text, len);
    at[len] = end;
    return at + len + 1;
}

/* What the module binds by an import that may have no edge: a star and the imports
 * under a compound statement (`try: import a except ImportError: ...`), which are
 * not recorded above, and the relative ones, which have none when their name is
 * only handed on. The names go on the module's node as CBM_PROP_IMPORT_PATHS,
 * each with the path it is taken from, so that a reader of the graph can tell a
 * name that the module has from one that it has not. */
static void py_note_import_paths(CBMExtractCtx *ctx) {
    CBMImportArray *imports = &ctx->result->imports;
    int first = imports->count;
    bool star = false;
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    for (bool more = ts_tree_cursor_goto_first_child(&cursor); more;
         more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        bool is_if = strcmp(kind, "if_statement") == 0;
        if (py_is_import_node(node)) {
            star = star || py_import_is_wildcard(node);
            int mark = imports->count;
            process_py_import_node(ctx, node, false);
            py_drop_absolute_imports(imports, mark);
        } else if (is_if && py_is_type_checking_condition(
                                ctx, ts_node_child_by_field_name(node, TS_FIELD("condition")))) {
            uint32_t n = ts_node_child_count(node);
            for (uint32_t i = 0; i < n; i++) {
                TSNode alt = ts_node_child(node, i);
                const char *alt_kind = ts_node_type(alt);
                if (strcmp(alt_kind, "elif_clause") == 0 || strcmp(alt_kind, "else_clause") == 0) {
                    star = py_record_subtree_imports(ctx, alt) || star;
                }
            }
        } else if (is_if || strcmp(kind, "try_statement") == 0 ||
                   strcmp(kind, "with_statement") == 0 || strcmp(kind, "for_statement") == 0 ||
                   strcmp(kind, "while_statement") == 0 || strcmp(kind, "match_statement") == 0) {
            star = py_record_subtree_imports(ctx, node) || star;
        }
    }
    ts_tree_cursor_delete(&cursor);
    size_t len = sizeof("*|");
    for (int i = first; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        len += strlen(imp->local_name) + strlen(imp->module_path) + sizeof("=|");
    }
    CBMArena *a = ctx->arena;
    char *names = star || imports->count > first ? (char *)cbm_arena_alloc(a, len) : NULL;
    if (names && ctx->result->defs.count > 0) {
        char *at = star ? py_put_text(names, "*", '|') : names;
        for (int i = first; i < imports->count; i++) {
            at = py_put_text(at, imports->items[i].local_name, '=');
            at = py_put_text(at, imports->items[i].module_path, '|');
        }
        *at = '\0';
        CBMDefinition *module = &ctx->result->defs.items[0];
        module->extra_props =
            cbm_props_with_pair(a, module->extra_props, CBM_PROP_IMPORT_PATHS, names);
    }
    imports->count = first;
}

static void parse_python_imports(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(node), "if_statement") == 0) {
            process_py_type_checking_block(ctx, node);
        } else {
            process_py_import_node(ctx, node, false);
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
    py_record_function_imports(ctx);
    py_note_import_paths(ctx);
}

/* A proven same-module function (its OWN_DEF fact and definition), and
 * whether a top-level call of it leaves the namespace intact (see
 * py_ns_allowed_call). */
typedef enum {
    PY_NS_CALL_UNCHECKED = 0,
    PY_NS_CALL_ALLOWED = 1,
    PY_NS_CALL_EFFECT = 2,
} PyNsCallVerdict;

typedef struct {
    int fact;
    TSNode node;
    PyNsCallVerdict verdict;
    const char **shadows; /* submodules the body imports into the package */
    int shadow_count;
} PyNsFunction;

/* Ordered Python namespace facts are a separate content-only pass. The older
 * import records keep their existing graph/heuristic meaning. */
typedef struct {
    CBMExtractCtx *ctx;
    CBMPyNamespaceFacts facts;
    CBMPyNamespaceFailure failure;
    PyNsFunction *functions; /* in fact order; scratch, never part of the result */
    int function_count;
    int function_cap;
    uint32_t *allowed_calls; /* start bytes of the calls py_ns_allowed_call proved */
    int allowed_call_count;
    int allowed_call_cap;
} PyNamespaceBuilder;

#ifdef CBM_ENABLE_TEST_SEAMS
static CBM_TLS int py_namespace_capture_left = -1;
void cbm_py_namespace_test_capture_fail_after(int successful_allocations) {
    py_namespace_capture_left = successful_allocations;
}
#endif

static void *py_ns_alloc(PyNamespaceBuilder *b, size_t size) {
    if (b->failure)
        return NULL;
#ifdef CBM_ENABLE_TEST_SEAMS
    if (py_namespace_capture_left == 0) {
        b->failure = CBM_PY_NS_FAILURE_ALLOCATION;
        return NULL;
    }
    if (py_namespace_capture_left > 0)
        py_namespace_capture_left--;
#endif
    void *p = cbm_arena_alloc(b->ctx->arena, size);
    if (!p)
        b->failure = CBM_PY_NS_FAILURE_ALLOCATION;
    return p;
}

/* Builder bookkeeping nothing in the result points at: the extraction scratch
 * when the context has one. */
static void *py_ns_scratch_alloc(PyNamespaceBuilder *b, size_t size) {
    if (b->failure)
        return NULL;
    CBMArena *arena = b->ctx->scratch ? b->ctx->scratch : b->ctx->arena;
    void *p = cbm_arena_alloc(arena, size);
    if (!p)
        b->failure = CBM_PY_NS_FAILURE_ALLOCATION;
    return p;
}

static const char *py_ns_copy(PyNamespaceBuilder *b, const char *text, size_t len) {
    if (len == SIZE_MAX) {
        b->failure = CBM_PY_NS_FAILURE_LIMIT;
        return NULL;
    }
    char *copy = py_ns_alloc(b, len + 1);
    if (!copy)
        return NULL;
    memcpy(copy, text, len);
    copy[len] = '\0';
    return copy;
}

static bool py_ns_slice(PyNamespaceBuilder *b, TSNode node, const char **text, size_t *len) {
    if (ts_node_is_null(node))
        return false;
    uint32_t start = ts_node_start_byte(node), end = ts_node_end_byte(node);
    if (end < start || end > (uint32_t)b->ctx->source_len)
        return false;
    *text = b->ctx->source + start;
    *len = (size_t)(end - start);
    return memchr(*text, '\0', *len) == NULL;
}

static bool py_ns_identifier_bytes(const char *s, size_t n, bool dotted) {
    bool initial = true;
    if (!n)
        return false;
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        if (dotted && c == '.' && !initial) {
            initial = true;
            continue;
        }
        if (c == '_' || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
            (!initial && c >= '0' && c <= '9')) {
            initial = false;
            continue;
        }
        return false;
    }
    return !initial;
}

static const char *py_ns_name(PyNamespaceBuilder *b, TSNode node, bool dotted) {
    const char *text = NULL;
    size_t len = 0;
    if (!py_ns_slice(b, node, &text, &len) || !py_ns_identifier_bytes(text, len, dotted))
        return NULL;
    return py_ns_copy(b, text, len);
}

static bool py_ns_push(PyNamespaceBuilder *b, CBMPyNamespaceFact fact) {
    if (b->failure)
        return false;
    if (b->facts.count == b->facts.cap) {
        if (b->facts.cap > INT_MAX / 2) {
            b->failure = CBM_PY_NS_FAILURE_LIMIT;
            return false;
        }
        int cap = b->facts.cap ? b->facts.cap * 2 : 8;
        if ((size_t)cap > SIZE_MAX / sizeof(*b->facts.items)) {
            b->failure = CBM_PY_NS_FAILURE_LIMIT;
            return false;
        }
        CBMPyNamespaceFact *items = py_ns_alloc(b, (size_t)cap * sizeof(*items));
        if (!items)
            return false;
        if (b->facts.count)
            memcpy(items, b->facts.items, (size_t)b->facts.count * sizeof(*items));
        b->facts.items = items;
        b->facts.cap = cap;
    }
    b->facts.items[b->facts.count++] = fact;
    return true;
}

static bool py_ns_unknown(PyNamespaceBuilder *b, CBMPyNamespaceUnknownReason reason) {
    return py_ns_push(b, (CBMPyNamespaceFact){.kind = CBM_PY_NS_UNKNOWN, .reason = reason});
}

/* The reason a statement the facts do not model is unknown: IMPORT for an
 * import statement they reject (its names are in the import list, with no
 * import fact), UNSUPPORTED for any other. */
static CBMPyNamespaceUnknownReason py_ns_rejected_reason(TSNode node) {
    return py_is_import_node(node) ? CBM_PY_NS_REASON_IMPORT : CBM_PY_NS_REASON_UNSUPPORTED;
}

static bool py_ns_plain_string(PyNamespaceBuilder *b, TSNode node, const char **text, size_t *len) {
    if (strcmp(ts_node_type(node), "string") != 0 || !py_ns_slice(b, node, text, len) || *len < 2)
        return false;
    char quote = (*text)[0];
    if ((quote != '\'' && quote != '"') || (*text)[*len - 1] != quote)
        return false;
    for (size_t i = 1; i + 1 < *len; i++) {
        if ((*text)[i] == '\\' || (*text)[i] == quote || (*text)[i] == '\n' || (*text)[i] == '\r')
            return false;
    }
    (*text)++;
    *len -= 2;
    return true;
}

/* One string of a literal: any quoting or prefix (r, b, u, rb), unless it is an
 * f-string with a replacement field, whose __format__ / __str__ may run code. */
static bool py_ns_string_without_field(TSNode node) {
    if (strcmp(ts_node_type(node), "string") != 0)
        return false;
    uint32_t count = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < count; i++) {
        if (strcmp(ts_node_type(ts_node_named_child(node, i)), "interpolation") == 0)
            return false;
    }
    return true;
}

/* A string literal, implicit concatenations included, evaluates nothing: a
 * docstring (module, class or attribute) is no namespace effect. */
static bool py_ns_literal_string(TSNode node) {
    if (strcmp(ts_node_type(node), "concatenated_string") != 0)
        return py_ns_string_without_field(node);
    uint32_t count = ts_node_named_child_count(node);
    bool parts = false;
    for (uint32_t i = 0; i < count; i++) {
        TSNode part = ts_node_named_child(node, i);
        if (strcmp(ts_node_type(part), "comment") == 0)
            continue;
        if (!py_ns_string_without_field(part))
            return false;
        parts = true;
    }
    return parts;
}

/* Bounded syntactic proof only. Unsupported or deep expressions become an
 * unknown-effect barrier; no evaluator or source execution is involved. */
static bool py_ns_safe_expr(PyNamespaceBuilder *b, TSNode node, int depth) {
    if (ts_node_is_null(node))
        return true;
    if (depth >= 64)
        return false;
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "identifier") == 0 || strcmp(kind, "integer") == 0 ||
        strcmp(kind, "float") == 0 || strcmp(kind, "true") == 0 || strcmp(kind, "false") == 0 ||
        strcmp(kind, "none") == 0 || strcmp(kind, "comment") == 0)
        return true;
    if (strcmp(kind, "string") == 0 || strcmp(kind, "concatenated_string") == 0)
        return py_ns_literal_string(node);
    bool container =
        strcmp(kind, "tuple") == 0 || strcmp(kind, "list") == 0 ||
        strcmp(kind, "parenthesized_expression") == 0 || strcmp(kind, "parameters") == 0 ||
        strcmp(kind, "default_parameter") == 0 || strcmp(kind, "typed_parameter") == 0 ||
        strcmp(kind, "typed_default_parameter") == 0 || strcmp(kind, "list_splat_pattern") == 0 ||
        strcmp(kind, "dictionary_splat_pattern") == 0 || strcmp(kind, "type") == 0;
    if (!container)
        return false;
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    bool safe = true;
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            TSNode child = ts_tree_cursor_current_node(&cursor);
            if (ts_node_is_named(child) && !py_ns_safe_expr(b, child, depth + 1)) {
                safe = false;
                break;
            }
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    return safe;
}

static bool py_ns_signature_safe(PyNamespaceBuilder *b, TSNode node) {
    return py_ns_safe_expr(b, ts_node_child_by_field_name(node, TS_FIELD("parameters")), 0) &&
           py_ns_safe_expr(b, ts_node_child_by_field_name(node, TS_FIELD("return_type")), 0);
}

static bool py_ns_class_safe(PyNamespaceBuilder *b, TSNode node) {
    if (!ts_node_is_null(ts_node_child_by_field_name(node, TS_FIELD("superclasses"))))
        return false;
    TSNode body = ts_node_child_by_field_name(node, TS_FIELD("body"));
    if (ts_node_is_null(body))
        return false;
    TSTreeCursor cursor = ts_tree_cursor_new(body);
    bool safe = true;
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            TSNode child = ts_tree_cursor_current_node(&cursor);
            if (!ts_node_is_named(child))
                continue;
            const char *kind = ts_node_type(child);
            if (strcmp(kind, "pass_statement") == 0 || strcmp(kind, "comment") == 0)
                continue;
            if (strcmp(kind, "function_definition") == 0 && py_ns_signature_safe(b, child))
                continue;
            if (strcmp(kind, "expression_statement") == 0 &&
                ts_node_named_child_count(child) == 1) {
                if (py_ns_literal_string(ts_node_named_child(child, 0)))
                    continue;
                /* Even an identifier assignment can install a descriptor whose
                 * __set_name__ hook executes during class creation. */
            }
            safe = false;
            break;
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    return safe;
}

/* One imported name of an import statement: `import a.b [as c]` binds the root
 * `a` (or the alias), `from m import x [as y]` binds `x` (or the alias), and
 * `from m import *` is a star. False for an unsupported child or a failed copy. */
static bool py_ns_import_fact(PyNamespaceBuilder *b, TSNode child, bool from,
                              const char *module_name, uint32_t level, CBMPyNamespaceFact *out) {
    const char *kind = ts_node_type(child);
    CBMPyNamespaceFact f = {.kind = from ? CBM_PY_NS_IMPORT_NAME : CBM_PY_NS_IMPORT_MODULE,
                            .module_name = module_name,
                            .relative_level = level};
    if (from && strcmp(kind, "wildcard_import") == 0) {
        f.kind = CBM_PY_NS_IMPORT_STAR;
        *out = f;
        return true;
    }
    bool alias = strcmp(kind, "aliased_import") == 0;
    if (!alias && strcmp(kind, "dotted_name") != 0 && strcmp(kind, "identifier") != 0)
        return false;
    TSNode name = alias ? ts_node_child_by_field_name(child, TS_FIELD("name")) : child;
    const char *imported = py_ns_name(b, name, !from);
    if (!imported)
        return false;
    if (from)
        f.member_name = imported;
    else
        f.module_name = imported;
    if (alias) {
        f.local_name = py_ns_name(b, ts_node_child_by_field_name(child, TS_FIELD("alias")), false);
    } else if (from) {
        f.local_name = imported;
    } else {
        f.local_name = py_ns_copy(b, imported, strcspn(imported, "."));
        f.flags = CBM_PY_NS_IMPORT_BINDS_ROOT;
    }
    *out = f;
    return f.local_name != NULL;
}

static bool py_ns_import(PyNamespaceBuilder *b, TSNode node, bool from) {
    TSNode module = from ? ts_node_child_by_field_name(node, TS_FIELD("module_name")) : (TSNode){0};
    const char *module_name = NULL;
    uint32_t level = 0;
    if (from) {
        const char *text = NULL;
        size_t len = 0;
        if (!py_ns_slice(b, module, &text, &len))
            return false;
        while ((size_t)level < len && text[level] == '.')
            level++;
        if (level == len ? level == 0 : !py_ns_identifier_bytes(text + level, len - level, true))
            return false;
        module_name = py_ns_copy(b, text + level, len - level);
        if (!module_name)
            return false;
    }
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    bool ok = true;
    int emitted = 0;
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            TSNode child = ts_tree_cursor_current_node(&cursor);
            /* a plain import has no module node: the null node equals no child */
            if (!ts_node_is_named(child) || ts_node_eq(child, module) ||
                strcmp(ts_node_type(child), "comment") == 0)
                continue;
            CBMPyNamespaceFact f;
            if (!py_ns_import_fact(b, child, from, module_name, level, &f) || !py_ns_push(b, f)) {
                ok = false;
                break;
            }
            emitted++;
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    return ok && emitted > 0;
}

static bool py_ns_all_literal(PyNamespaceBuilder *b, TSNode node, CBMPyNamespaceFact *fact) {
    if (ts_node_is_null(node))
        return false;
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "list") != 0 && strcmp(kind, "tuple") != 0)
        return false;
    /* One bound for both limits, on every platform: the names are counted in an
     * int, and count * sizeof(*names) <= INT_MAX fits even a 32-bit size_t. */
    uint32_t count = ts_node_named_child_count(node);
    if (count > INT_MAX / sizeof(*fact->names)) {
        b->failure = CBM_PY_NS_FAILURE_LIMIT;
        return false;
    }
    const char **names = count ? py_ns_alloc(b, (size_t)count * sizeof(*names)) : NULL;
    if (count && !names)
        return false;
    int used = 0;
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    bool ok = true;
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            TSNode child = ts_tree_cursor_current_node(&cursor);
            if (!ts_node_is_named(child) || strcmp(ts_node_type(child), "comment") == 0)
                continue;
            const char *text = NULL;
            size_t len = 0;
            if (!py_ns_plain_string(b, child, &text, &len) ||
                !(names[used] = py_ns_copy(b, text, len))) {
                ok = false;
                break;
            }
            used++;
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    if (!ok)
        return false;
    fact->sequence_kind =
        strcmp(kind, "list") == 0 ? CBM_PY_NS_SEQUENCE_LIST : CBM_PY_NS_SEQUENCE_TUPLE;
    fact->names = used ? names : NULL;
    fact->name_count = used;
    return true;
}

static bool py_ns_assignment(PyNamespaceBuilder *b, TSNode node) {
    TSNode left = ts_node_child_by_field_name(node, TS_FIELD("left"));
    TSNode right = ts_node_child_by_field_name(node, TS_FIELD("right"));
    TSNode annotation = ts_node_child_by_field_name(node, TS_FIELD("type"));
    const char *name = py_ns_name(b, left, false);
    if (!name)
        return false;
    if (!py_ns_safe_expr(b, right, 0) || !py_ns_safe_expr(b, annotation, 0)) {
        if (!py_ns_unknown(b, CBM_PY_NS_REASON_EFFECT))
            return false;
    }
    if (ts_node_is_null(right))
        return true; /* annotation alone does not bind the target */
    bool augmented = strcmp(ts_node_type(node), "augmented_assignment") == 0;
    if (strcmp(name, "__all__") != 0) {
        if (augmented)
            return py_ns_unknown(b, CBM_PY_NS_REASON_UNSUPPORTED);
        return py_ns_push(b, (CBMPyNamespaceFact){.kind = CBM_PY_NS_SHADOW,
                                                  .local_name = name,
                                                  .reason = CBM_PY_NS_REASON_VALUE});
    }
    CBMPyNamespaceFact fact = {.kind = augmented ? CBM_PY_NS_ALL_APPEND : CBM_PY_NS_ALL_SET};
    bool plus = true;
    if (augmented) {
        const char *op = NULL;
        size_t len = 0;
        plus = py_ns_slice(b, ts_node_child_by_field_name(node, TS_FIELD("operator")), &op, &len) &&
               len == 2 && memcmp(op, "+=", 2) == 0;
    }
    if (plus && py_ns_all_literal(b, right, &fact))
        return py_ns_push(b, fact);
    return py_ns_push(
        b, (CBMPyNamespaceFact){.kind = CBM_PY_NS_ALL_UNKNOWN, .reason = CBM_PY_NS_REASON_VALUE});
}

static bool py_ns_delete(PyNamespaceBuilder *b, TSNode node, int depth) {
    if (depth > 2)
        return false;
    if (strcmp(ts_node_type(node), "identifier") == 0) {
        const char *name = py_ns_name(b, node, false);
        if (!name)
            return false;
        return py_ns_push(b,
                          strcmp(name, "__all__") == 0
                              ? (CBMPyNamespaceFact){.kind = CBM_PY_NS_ALL_DELETE}
                              : (CBMPyNamespaceFact){.kind = CBM_PY_NS_DELETE, .local_name = name});
    }
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "delete_statement") != 0 && strcmp(kind, "expression_list") != 0)
        return false;
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    bool ok = true;
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            TSNode child = ts_tree_cursor_current_node(&cursor);
            if (ts_node_is_named(child) && strcmp(ts_node_type(child), "comment") != 0 &&
                !py_ns_delete(b, child, depth + 1)) {
                ok = false;
                break;
            }
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    return ok;
}

static bool py_ns_statement(PyNamespaceBuilder *b, TSNode node);

/* `if TYPE_CHECKING:` / `if <module>.TYPE_CHECKING:` */
static bool py_ns_is_type_checking_if(PyNamespaceBuilder *b, TSNode node) {
    TSNode cond = ts_node_child_by_field_name(node, TS_FIELD("condition"));
    if (ts_node_is_null(cond))
        return false;
    TSNode name = cond;
    if (strcmp(ts_node_type(cond), "attribute") == 0)
        name = ts_node_child_by_field_name(cond, TS_FIELD("attribute"));
    const char *text = NULL;
    size_t len = 0;
    return !ts_node_is_null(name) && strcmp(ts_node_type(name), "identifier") == 0 &&
           py_ns_slice(b, name, &text, &len) && len == strlen("TYPE_CHECKING") &&
           memcmp(text, "TYPE_CHECKING", len) == 0;
}

/* An import in an elif/else branch of a TYPE_CHECKING block rebinds its names
 * at runtime from wherever that branch says (the compat shape: `else: try:
 * from runtime.place import name`). A static reader cannot tell which source
 * the module ends up exporting, so every name such an import binds becomes a
 * SHADOW (reason UNSUPPORTED: the re-export is withdrawn, as for a later
 * assignment); a star import, or an import form the builder does not read,
 * may bind any name, so the whole namespace becomes unknown. An iterative
 * walk of the branch: deep nesting must not exhaust the stack. */
static bool py_ns_alternative_imports(PyNamespaceBuilder *b, TSNode root) {
    TSTreeCursor cursor = ts_tree_cursor_new(root);
    bool done = false;
    while (!done && !b->failure) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        bool from = strcmp(kind, "import_from_statement") == 0;
        bool is_import = from || strcmp(kind, "import_statement") == 0;
        if (is_import) {
            int start = b->facts.count;
            bool star = !py_ns_import(b, node, from);
            for (int i = start; !star && i < b->facts.count; i++) {
                star = b->facts.items[i].kind == CBM_PY_NS_IMPORT_STAR;
                b->facts.items[i] = (CBMPyNamespaceFact){.kind = CBM_PY_NS_SHADOW,
                                                         .local_name = b->facts.items[i].local_name,
                                                         .reason = CBM_PY_NS_REASON_UNSUPPORTED};
            }
            if (star && !b->failure) {
                b->facts.count = start;
                py_ns_unknown(b, CBM_PY_NS_REASON_COMPOUND);
            }
        }
        if (!is_import && ts_tree_cursor_goto_first_child(&cursor))
            continue;
        while (!ts_tree_cursor_goto_next_sibling(&cursor)) {
            if (!ts_tree_cursor_goto_parent(&cursor)) {
                done = true;
                break;
            }
        }
    }
    ts_tree_cursor_delete(&cursor);
    return !b->failure;
}

/* The type checker view of a module-level `if TYPE_CHECKING:`: its
 * consequence runs, its elif/else branches never do. Packages that load
 * their public names lazily at runtime (`else: sys.modules[...] =
 * _LazyModule(...)`) publish them exactly there, so a static reader of the
 * namespace must take this branch to see them; every other compound
 * statement stays a whole-namespace unknown. A name an elif/else branch
 * imports again is withdrawn (py_ns_alternative_imports). */
static bool py_ns_type_checking_block(PyNamespaceBuilder *b, TSNode node) {
    TSNode body = ts_node_child_by_field_name(node, TS_FIELD("consequence"));
    if (ts_node_is_null(body))
        return py_ns_unknown(b, CBM_PY_NS_REASON_COMPOUND);
    uint32_t count = ts_node_named_child_count(body);
    for (uint32_t i = 0; i < count && !b->failure; i++) {
        TSNode stmt = ts_node_named_child(body, i);
        int start = b->facts.count;
        if (!py_ns_statement(b, stmt) && !b->failure) {
            b->facts.count = start;
            if (!py_ns_unknown(b, py_ns_rejected_reason(stmt)))
                return false;
        }
    }
    uint32_t children = ts_node_child_count(node);
    for (uint32_t i = 0; i < children && !b->failure; i++) {
        TSNode alt = ts_node_child(node, i);
        const char *kind = ts_node_type(alt);
        if (strcmp(kind, "elif_clause") == 0 || strcmp(kind, "else_clause") == 0)
            py_ns_alternative_imports(b, alt);
    }
    return !b->failure;
}

/* `from __future__ import x [as y]` is its own node type, without a module
 * field: a compiler directive that also binds x (or y) to the feature object,
 * like a from-import of module `__future__`. */
static bool py_ns_future_import(PyNamespaceBuilder *b, TSNode node) {
    const char *module_name = py_ns_copy(b, "__future__", strlen("__future__"));
    if (!module_name)
        return false;
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    bool ok = true;
    int emitted = 0;
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            const char *field = ts_tree_cursor_current_field_name(&cursor);
            if (!field || strcmp(field, "name") != 0)
                continue;
            CBMPyNamespaceFact f;
            if (!py_ns_import_fact(b, ts_tree_cursor_current_node(&cursor), true, module_name, 0,
                                   &f) ||
                !py_ns_push(b, f)) {
                ok = false;
                break;
            }
            emitted++;
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    return ok && emitted > 0;
}

/* ── A top-level call the namespace survives ──────────────────────────────
 * Any top-level call may rebind any name of the module, so it withdraws the
 * whole namespace (UNKNOWN, reason EFFECT). sqlalchemy's sql/__init__.py ends
 * with `__go(locals())`, which withdrew all of its 108 re-exports. A call is
 * allowed when its callee provably cannot rebind the caller's names:
 *   - the callee is the latest binding of its name, a proven (undecorated)
 *     same-module function, with no star import or unknown effect since;
 *   - every argument is a safe expression or a bare `locals()` / `globals()`
 *     the module does not rebind;
 *   - the body, nested scopes included, has no `global` / `nonlocal` and never
 *     names a parameter, a function or class this module defined earlier (it
 *     could rebind through `global`), the module's own name, or a name that
 *     reaches a namespace (py_ns_namespace_names).
 * The body may import: each submodule of this package it imports becomes a
 * package attribute, so in a package `__init__` those names are shadowed at
 * the call. Every other call stays a whole-namespace effect. */

static const char *const py_ns_namespace_names[] = {
    "globals",    "vars",     "locals",    "exec",      "eval",     "setattr",     "delattr",
    "__import__", "sys",      "importlib", "__name__",  "__dict__", "__globals__", "__builtins__",
    "builtins",   "__self__", "inspect",   "f_globals", "f_locals", "f_back",      "gc",
};

typedef struct {
    const char *text;
    size_t len;
} PyNsSlice;

typedef struct {
    PyNamespaceBuilder *b;
    PyNsSlice own;
    bool package;
    PyNsSlice *params;
    int param_count;
    const char **defs; /* earlier same-module functions and classes, sorted */
    int def_count;
    const char **shadows;
    int shadow_count;
    int shadow_cap;
} PyNsCallCheck;

static bool py_ns_text_is(const char *text, size_t len, const char *s) {
    return strlen(s) == len && memcmp(text, s, len) == 0;
}

/* strcmp of a NUL-terminated string against a slice. */
static int py_ns_slice_cmp(const char *s, const char *text, size_t len) {
    int r = strncmp(s, text, len);
    if (r != 0)
        return r;
    return s[len] ? 1 : 0;
}

static int py_ns_cmp_cstr(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

/* `pkg/sub/__init__.py` -> "sub", a package; `pkg/mod.py` -> "mod". */
static bool py_ns_own_name(const char *rel_path, PyNsSlice *own, bool *package) {
    if (!rel_path)
        return false;
    const char *slash = strrchr(rel_path, '/');
    const char *file = slash ? slash + 1 : rel_path;
    const char *ext = strrchr(file, '.');
    if (!ext || ext == file)
        return false;
    size_t stem = (size_t)(ext - file);
    *package = py_ns_text_is(file, stem, "__init__");
    if (!*package) {
        *own = (PyNsSlice){file, stem};
    } else {
        if (!slash)
            return false;
        const char *dir = slash;
        while (dir > rel_path && dir[-1] != '/')
            dir--;
        *own = (PyNsSlice){dir, (size_t)(slash - dir)};
    }
    return py_ns_identifier_bytes(own->text, own->len, false);
}

static bool py_ns_reaches_namespace(const char *text, size_t len) {
    for (size_t i = 0; i < sizeof(py_ns_namespace_names) / sizeof(py_ns_namespace_names[0]); i++) {
        if (py_ns_text_is(text, len, py_ns_namespace_names[i]))
            return true;
    }
    return false;
}

/* A name of the body (not a module path) the call cannot allow. */
static bool py_ns_forbidden_name(const PyNsCallCheck *c, const char *text, size_t len) {
    if (py_ns_reaches_namespace(text, len) ||
        (len == c->own.len && memcmp(text, c->own.text, len) == 0))
        return true;
    for (int i = 0; i < c->param_count; i++) {
        if (len == c->params[i].len && memcmp(text, c->params[i].text, len) == 0)
            return true;
    }
    int lo = 0, hi = c->def_count - 1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / 2;
        int r = py_ns_slice_cmp(c->defs[mid], text, len);
        if (r == 0)
            return true;
        if (r < 0)
            lo = mid + 1;
        else
            hi = mid - 1;
    }
    return false;
}

static bool py_ns_node_forbidden(const PyNsCallCheck *c, TSNode node) {
    const char *text = NULL;
    size_t len = 0;
    return ts_node_is_null(node) || !py_ns_slice(c->b, node, &text, &len) ||
           py_ns_forbidden_name(c, text, len);
}

static bool py_ns_add_shadow(PyNsCallCheck *c, const char *text, size_t len) {
    if (!py_ns_identifier_bytes(text, len, false))
        return false;
    if (c->shadow_count == c->shadow_cap) {
        int cap = c->shadow_cap ? c->shadow_cap * 2 : 8;
        const char **items = py_ns_scratch_alloc(c->b, (size_t)cap * sizeof(*items));
        if (!items)
            return false;
        if (c->shadow_count)
            memcpy(items, c->shadows, (size_t)c->shadow_count * sizeof(*items));
        c->shadows = items;
        c->shadow_cap = cap;
    }
    const char *name = py_ns_copy(c->b, text, len);
    if (!name)
        return false;
    c->shadows[c->shadow_count++] = name;
    return true;
}

/* The segments of a dotted module path: none may reach a namespace. Sets
 * *own_at to the index of the segment naming this module (-1: none) and
 * *next to the slice after it (empty when it is the last segment). */
static bool py_ns_check_path(const PyNsCallCheck *c, const char *text, size_t len, int *own_at,
                             PyNsSlice *next) {
    *own_at = -1;
    *next = (PyNsSlice){NULL, 0};
    int index = 0;
    size_t start = 0;
    while (start <= len && len > 0) {
        size_t end = start;
        while (end < len && text[end] != '.')
            end++;
        const char *seg = text + start;
        size_t seg_len = end - start;
        if (py_ns_reaches_namespace(seg, seg_len))
            return false;
        if (*own_at >= 0 && *own_at == index - 1)
            *next = (PyNsSlice){seg, seg_len};
        if (*own_at < 0 && seg_len == c->own.len && memcmp(seg, c->own.text, seg_len) == 0)
            *own_at = index;
        index++;
        start = end + 1;
    }
    return true;
}

/* The relative level of a `from` module path: its leading dots. */
static size_t py_ns_leading_dots(const char *text, size_t len) {
    const char *end = text + len;
    const char *p = text;
    while (p != end && *p == '.')
        p++;
    return (size_t)(p - text);
}

/* An import in the callee's body. When its module is this package, the
 * submodule it installs as a package attribute is shadowed: the first
 * segment after the package, or every imported member when the import names
 * the package itself. A relative import of a package `__init__` is relative
 * to the package (level 1) or to its parent (level 2, whose first segment
 * then names this package or a sibling). Deeper relative imports that name
 * this module cannot be placed and are refused. The names an import binds are
 * checked like every name of the body; this module's own name is allowed in a
 * module path only. */
static bool py_ns_check_import(PyNsCallCheck *c, TSNode node, bool from) {
    TSNode module = from ? ts_node_child_by_field_name(node, TS_FIELD("module_name")) : (TSNode){0};
    bool into_package = false; /* the import's module is this package */
    PyNsSlice sub = {NULL, 0}; /* the submodule after the package, if any */
    if (from) {
        const char *text = NULL;
        size_t len = 0;
        if (!py_ns_slice(c->b, module, &text, &len))
            return false;
        size_t level = py_ns_leading_dots(text, len);
        PyNsSlice rest = {text + level, len - level};
        if (rest.len && !py_ns_identifier_bytes(rest.text, rest.len, true))
            return false;
        int own_at = -1;
        PyNsSlice next;
        if (!py_ns_check_path(c, rest.text, rest.len, &own_at, &next))
            return false;
        if (c->package && level == 1) {
            /* `from . import x` names the package; `from .x.y import z` installs x */
            const char *dot = rest.len ? memchr(rest.text, '.', rest.len) : NULL;
            into_package = rest.len == 0;
            sub = (PyNsSlice){rest.text, dot ? (size_t)(dot - rest.text) : rest.len};
        } else if (c->package && (level == 0 || (level == 2 && own_at == 0)) && own_at >= 0) {
            /* level 2: the parent's child of this name is this package; a
             * later segment of the same name is a package further down */
            if (next.len)
                sub = next;
            else
                into_package = true;
        } else if (c->package && level > 2 && own_at >= 0) {
            return false;
        }
        if (sub.len && !py_ns_add_shadow(c, sub.text, sub.len))
            return false;
    }
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    bool ok = true;
    if (ts_tree_cursor_goto_first_child(&cursor)) {
        do {
            TSNode child = ts_tree_cursor_current_node(&cursor);
            if (!ts_node_is_named(child) || ts_node_eq(child, module) ||
                strcmp(ts_node_type(child), "comment") == 0)
                continue;
            const char *kind = ts_node_type(child);
            bool alias = strcmp(kind, "aliased_import") == 0;
            if (!alias && strcmp(kind, "dotted_name") != 0) {
                ok = false; /* a star import, or a form this check does not read */
                break;
            }
            TSNode name = alias ? ts_node_child_by_field_name(child, TS_FIELD("name")) : child;
            const char *text = NULL;
            size_t len = 0;
            if (!py_ns_slice(c->b, name, &text, &len)) {
                ok = false;
                break;
            }
            if (alias &&
                py_ns_node_forbidden(c, ts_node_child_by_field_name(child, TS_FIELD("alias")))) {
                ok = false;
                break;
            }
            if (from) {
                /* a member is a name the import binds (or a submodule) */
                if (py_ns_forbidden_name(c, text, len) ||
                    (into_package && !py_ns_add_shadow(c, text, len))) {
                    ok = false;
                    break;
                }
                continue;
            }
            int own_at = -1;
            PyNsSlice next;
            if (!py_ns_identifier_bytes(text, len, true) ||
                !py_ns_check_path(c, text, len, &own_at, &next) ||
                (alias && own_at >= 0 && !next.len)) {
                ok = false; /* `import pkg.own as alias` hands out this module */
                break;
            }
            if (c->package && own_at >= 0 && next.len &&
                !py_ns_add_shadow(c, next.text, next.len)) {
                ok = false;
                break;
            }
        } while (ts_tree_cursor_goto_next_sibling(&cursor));
    }
    ts_tree_cursor_delete(&cursor);
    return ok;
}

static bool py_ns_collect_params(PyNsCallCheck *c, TSNode def) {
    TSNode params = ts_node_child_by_field_name(def, TS_FIELD("parameters"));
    if (ts_node_is_null(params))
        return false;
    uint32_t count = ts_node_named_child_count(params);
    c->params = count ? py_ns_scratch_alloc(c->b, (size_t)count * sizeof(*c->params)) : NULL;
    if (count && !c->params)
        return false;
    for (uint32_t i = 0; i < count; i++) {
        TSNode p = ts_node_named_child(params, i);
        const char *kind = ts_node_type(p);
        if (strcmp(kind, "comment") == 0 || strcmp(kind, "keyword_separator") == 0 ||
            strcmp(kind, "positional_separator") == 0)
            continue;
        TSNode name = p;
        if (strcmp(kind, "default_parameter") == 0 ||
            strcmp(kind, "typed_default_parameter") == 0) {
            name = ts_node_child_by_field_name(p, TS_FIELD("name"));
        } else if (strcmp(kind, "typed_parameter") == 0 ||
                   strcmp(kind, "list_splat_pattern") == 0 ||
                   strcmp(kind, "dictionary_splat_pattern") == 0) {
            name = ts_node_named_child(p, 0);
            const char *inner = ts_node_is_null(name) ? "" : ts_node_type(name);
            if (strcmp(inner, "list_splat_pattern") == 0 ||
                strcmp(inner, "dictionary_splat_pattern") == 0)
                name = ts_node_named_child(name, 0);
        } else if (strcmp(kind, "identifier") != 0) {
            return false;
        }
        PyNsSlice s;
        if (ts_node_is_null(name) || strcmp(ts_node_type(name), "identifier") != 0 ||
            !py_ns_slice(c->b, name, &s.text, &s.len))
            return false;
        c->params[c->param_count++] = s;
    }
    return true;
}

static bool py_ns_collect_defs(PyNsCallCheck *c, int before) {
    c->defs = before ? py_ns_scratch_alloc(c->b, (size_t)before * sizeof(*c->defs)) : NULL;
    if (before && !c->defs)
        return false;
    for (int i = 0; i < before; i++) {
        const CBMPyNamespaceFact *f = &c->b->facts.items[i];
        bool def = f->kind == CBM_PY_NS_OWN_DEF ||
                   (f->kind == CBM_PY_NS_SHADOW && (f->reason == CBM_PY_NS_REASON_DECORATED ||
                                                    f->reason == CBM_PY_NS_REASON_UNPROVEN_CLASS));
        if (def && f->local_name)
            c->defs[c->def_count++] = f->local_name;
    }
    if (c->def_count > 1)
        qsort(c->defs, (size_t)c->def_count, sizeof(*c->defs), py_ns_cmp_cstr);
    return true;
}

/* Walk the callee's body (iteratively: nesting must not exhaust the stack). */
static bool py_ns_check_body(PyNsCallCheck *c, TSNode body) {
    TSTreeCursor cursor = ts_tree_cursor_new(body);
    bool ok = true;
    bool done = false;
    while (ok && !done && !c->b->failure) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        bool from = strcmp(kind, "import_from_statement") == 0;
        bool is_import = from || strcmp(kind, "import_statement") == 0;
        if (strcmp(kind, "global_statement") == 0 || strcmp(kind, "nonlocal_statement") == 0 ||
            strcmp(kind, "future_import_statement") == 0) {
            ok = false;
        } else if (is_import) {
            ok = py_ns_check_import(c, node, from);
        } else if (strcmp(kind, "identifier") == 0) {
            ok = !py_ns_node_forbidden(c, node);
        }
        if (!ok)
            break;
        if (!is_import && ts_tree_cursor_goto_first_child(&cursor))
            continue;
        while (!ts_tree_cursor_goto_next_sibling(&cursor)) {
            if (!ts_tree_cursor_goto_parent(&cursor)) {
                done = true;
                break;
            }
        }
    }
    ts_tree_cursor_delete(&cursor);
    return ok && !c->b->failure;
}

static PyNsCallVerdict py_ns_check_function(PyNamespaceBuilder *b, PyNsFunction *fn) {
    PyNsCallCheck c = {.b = b};
    TSNode body = ts_node_child_by_field_name(fn->node, TS_FIELD("body"));
    if (ts_node_is_null(body) || !py_ns_own_name(b->ctx->rel_path, &c.own, &c.package) ||
        !py_ns_collect_params(&c, fn->node) || !py_ns_collect_defs(&c, fn->fact) ||
        !py_ns_check_body(&c, body))
        return PY_NS_CALL_EFFECT;
    if (!c.package)
        c.shadow_count = 0; /* a plain module's imports install nothing in it */
    fn->shadows = c.shadows;
    fn->shadow_count = c.shadow_count;
    return PY_NS_CALL_ALLOWED;
}

static void py_ns_note_function(PyNamespaceBuilder *b, int fact, TSNode node) {
    if (b->function_count == b->function_cap) {
        int cap = b->function_cap ? b->function_cap * 2 : 16;
        PyNsFunction *items = py_ns_scratch_alloc(b, (size_t)cap * sizeof(*items));
        if (!items)
            return;
        if (b->function_count)
            memcpy(items, b->functions, (size_t)b->function_count * sizeof(*items));
        b->functions = items;
        b->function_cap = cap;
    }
    b->functions[b->function_count++] = (PyNsFunction){.fact = fact, .node = node};
}

enum { PY_NS_UNBOUND = -1, PY_NS_BARRIER = -2 };

/* The index of the latest fact binding `name`: PY_NS_UNBOUND when none did,
 * PY_NS_BARRIER when a star import or an unknown effect may have since. */
static int py_ns_latest_binding(const PyNamespaceBuilder *b, const char *name, size_t len) {
    for (int i = b->facts.count - 1; i >= 0; i--) {
        const CBMPyNamespaceFact *f = &b->facts.items[i];
        if (f->kind == CBM_PY_NS_UNKNOWN || f->kind == CBM_PY_NS_IMPORT_STAR)
            return PY_NS_BARRIER;
        if (f->local_name && py_ns_slice_cmp(f->local_name, name, len) == 0)
            return i;
    }
    return PY_NS_UNBOUND;
}

/* Safe expressions, or a bare `locals()` / `globals()` of the builtins (the
 * body never names the parameter that receives it). */
static bool py_ns_call_arguments_safe(PyNamespaceBuilder *b, TSNode args) {
    if (ts_node_is_null(args) || strcmp(ts_node_type(args), "argument_list") != 0)
        return false;
    uint32_t count = ts_node_named_child_count(args);
    for (uint32_t i = 0; i < count; i++) {
        TSNode arg = ts_node_named_child(args, i);
        if (py_ns_safe_expr(b, arg, 0))
            continue;
        if (strcmp(ts_node_type(arg), "call") != 0)
            return false;
        TSNode fn = ts_node_child_by_field_name(arg, TS_FIELD("function"));
        TSNode inner = ts_node_child_by_field_name(arg, TS_FIELD("arguments"));
        const char *text = NULL;
        size_t len = 0;
        if (ts_node_is_null(fn) || strcmp(ts_node_type(fn), "identifier") != 0 ||
            !py_ns_slice(b, fn, &text, &len) ||
            !(py_ns_text_is(text, len, "locals") || py_ns_text_is(text, len, "globals")) ||
            ts_node_is_null(inner) || ts_node_named_child_count(inner) != 0 ||
            py_ns_latest_binding(b, text, len) != PY_NS_UNBOUND)
            return false;
    }
    return true;
}

static bool py_ns_note_allowed_call(PyNamespaceBuilder *b, uint32_t start) {
    if (b->allowed_call_count == b->allowed_call_cap) {
        int cap = b->allowed_call_cap ? b->allowed_call_cap * 2 : 4;
        uint32_t *items = py_ns_scratch_alloc(b, (size_t)cap * sizeof(*items));
        if (!items)
            return false;
        if (b->allowed_call_count)
            memcpy(items, b->allowed_calls, (size_t)b->allowed_call_count * sizeof(*items));
        b->allowed_calls = items;
        b->allowed_call_cap = cap;
    }
    b->allowed_calls[b->allowed_call_count++] = start;
    return true;
}

/* True when the top-level call `call` cannot rebind a name of this module's
 * namespace; the submodules its callee imports into the package are then
 * shadowed here. False when it stays a whole-namespace effect. */
static bool py_ns_allowed_call(PyNamespaceBuilder *b, TSNode call) {
    TSNode callee = ts_node_child_by_field_name(call, TS_FIELD("function"));
    const char *name = NULL;
    size_t len = 0;
    if (ts_node_is_null(callee) || strcmp(ts_node_type(callee), "identifier") != 0 ||
        !py_ns_slice(b, callee, &name, &len) ||
        !py_ns_call_arguments_safe(b, ts_node_child_by_field_name(call, TS_FIELD("arguments"))))
        return false;
    int at = py_ns_latest_binding(b, name, len);
    if (at < 0 || b->facts.items[at].kind != CBM_PY_NS_OWN_DEF ||
        b->facts.items[at].def_kind != CBM_PY_NS_DEF_FUNCTION)
        return false;
    int lo = 0, hi = b->function_count - 1;
    PyNsFunction *fn = NULL;
    while (lo <= hi && !fn) {
        int mid = lo + (hi - lo) / 2;
        if (b->functions[mid].fact == at)
            fn = &b->functions[mid];
        else if (b->functions[mid].fact < at)
            lo = mid + 1;
        else
            hi = mid - 1;
    }
    if (!fn)
        return false;
    if (fn->verdict == PY_NS_CALL_UNCHECKED)
        fn->verdict = py_ns_check_function(b, fn);
    if (fn->verdict != PY_NS_CALL_ALLOWED || b->failure)
        return false;
    for (int i = 0; i < fn->shadow_count; i++) {
        if (!py_ns_push(b, (CBMPyNamespaceFact){.kind = CBM_PY_NS_SHADOW,
                                                .local_name = fn->shadows[i],
                                                .reason = CBM_PY_NS_REASON_VALUE}))
            return false;
    }
    return py_ns_note_allowed_call(b, ts_node_start_byte(call));
}

static bool py_ns_statement(PyNamespaceBuilder *b, TSNode node) {
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "comment") == 0 || strcmp(kind, "pass_statement") == 0)
        return true;
    if (strcmp(kind, "import_statement") == 0)
        return py_ns_import(b, node, false);
    if (strcmp(kind, "import_from_statement") == 0)
        return py_ns_import(b, node, true);
    if (strcmp(kind, "future_import_statement") == 0)
        return py_ns_future_import(b, node);
    bool decorated = strcmp(kind, "decorated_definition") == 0;
    TSNode def = decorated ? ts_node_child_by_field_name(node, TS_FIELD("definition")) : node;
    if (!ts_node_is_null(def)) {
        const char *dk = ts_node_type(def);
        bool function = strcmp(dk, "function_definition") == 0;
        bool class_def = strcmp(dk, "class_definition") == 0;
        if (function || class_def) {
            const char *name =
                py_ns_name(b, ts_node_child_by_field_name(def, TS_FIELD("name")), false);
            if (!name)
                return false;
            bool proven = !decorated && (function || py_ns_class_safe(b, def));
            if (!proven || (function && !py_ns_signature_safe(b, def))) {
                if (!py_ns_unknown(b, CBM_PY_NS_REASON_EFFECT))
                    return false;
            }
            if (!py_ns_push(
                    b, proven ? (CBMPyNamespaceFact){.kind = CBM_PY_NS_OWN_DEF,
                                                     .local_name = name,
                                                     .def_kind = function ? CBM_PY_NS_DEF_FUNCTION
                                                                          : CBM_PY_NS_DEF_CLASS}
                              : (CBMPyNamespaceFact){
                                    .kind = CBM_PY_NS_SHADOW,
                                    .local_name = name,
                                    .reason = decorated ? CBM_PY_NS_REASON_DECORATED
                                                        : CBM_PY_NS_REASON_UNPROVEN_CLASS}))
                return false;
            if (proven && function)
                py_ns_note_function(b, b->facts.count - 1, def);
            return !b->failure;
        }
    }
    if (strcmp(kind, "delete_statement") == 0)
        return py_ns_delete(b, node, 0);
    if (strcmp(kind, "expression_statement") == 0 && ts_node_named_child_count(node) == 1) {
        TSNode expr = ts_node_named_child(node, 0);
        const char *ek = ts_node_type(expr);
        if (strcmp(ek, "assignment") == 0 || strcmp(ek, "augmented_assignment") == 0)
            return py_ns_assignment(b, expr);
        if (py_ns_safe_expr(b, expr, 0) || (strcmp(ek, "call") == 0 && py_ns_allowed_call(b, expr)))
            return true;
        return py_ns_unknown(b, CBM_PY_NS_REASON_EFFECT);
    }
    if (strcmp(kind, "if_statement") == 0 && py_ns_is_type_checking_if(b, node))
        return py_ns_type_checking_block(b, node);
    if (strcmp(kind, "if_statement") == 0 || strcmp(kind, "try_statement") == 0 ||
        strcmp(kind, "for_statement") == 0 || strcmp(kind, "while_statement") == 0 ||
        strcmp(kind, "with_statement") == 0 || strcmp(kind, "match_statement") == 0)
        return py_ns_unknown(b, CBM_PY_NS_REASON_COMPOUND);
    return false;
}

/* ── Imports that keep their name ─────────────────────────────────────────
 * An UNKNOWN fact withdraws what the imports before it bound: the statement
 * may bind any name. Most such statements bind none (`logger = getLogger()`, a
 * class with a base), so an import is marked SETTLED when nothing in the module
 * can take its name away. Both must hold:
 *
 * 1. The module binds the name once. Every place counts that binds in the
 *    module's scope, in blocks too: def and class, assignment, for, with and
 *    except targets, `:=`, match captures, imports, `del x`, and `global x` in a
 *    function or class. So `try: import a as j` / `except ImportError: import b
 *    as j` is not settled, nor is a name only one branch of an `if` imports: the
 *    facts hold no import for it at all.
 *
 * 2. No place writes the module's namespace without naming the target.
 *    The namespace is globals(); locals() and vars() outside functions and
 *    classes; vars(M); M.__dict__; x.f_globals, x.f_locals, x.__globals__; and a
 *    name assigned one of these, also by `x or N`. The module object M is
 *    sys.modules[k], sys.modules.get(k), import_module(k) and __import__(k),
 *    unless k is a text that names another module (for the last two: k is
 *    __name__, in a package __package__, or names this one);
 *    inspect.getmodule(); a name an import of this very module binds, own of
 *    `import own.sub` too; and a name assigned one of these. A name assigned
 *    sys.modules, or imported for it, is followed as sys.modules.
 *    Harmless with the namespace: reading an item, .get .keys .values .items
 *    .copy, a comparison, iterating, `**`, `%`, f"{N}". Harmless with M: reading an
 *    attribute, getattr with a text, a comparison. Harmless with both: a call of
 *    py_settle_readers. Whatever else is done with either is a write, handing it
 *    to a call included, except to a call py_ns_allowed_call proved. So are exec
 *    and eval without a namespace of their own, `globals`, `exec` or `eval`
 *    themselves as a value, `vars` or `locals` given to another name, N, M or
 *    sys.modules as an attribute, an import that gives one of py_settle_givers
 *    another name, changing sys.modules as a whole, and a star import in a block.
 *    One write is harmless: `globals()[name] = v` in the module's own
 *    `def __getattr__(name)`. Python calls it for a name the module lacks, so
 *    the name is none of the settled, unless it is called by hand.
 *
 * Not counted: `__name__` handed to a call (getLogger(__name__)), a decorator or
 * a callee of another module that finds this one through sys.modules or is given
 * it, a loop over its values, getattr(builtins, "globals"), another module's
 * `pkg.x = y`, the submodule x that `from .x import y` makes an attribute of the
 * package, and a module __getattr__, which Python asks only for a name that is
 * not bound.
 *
 * Not seen either, with or without the mark:
 *  - The module a name comes from gives it another value after its def (`f =
 *    wrap(f)` in m, for `from .m import f`): the import still ends at the def.
 *  - A module without a statement that withdraws its imports is not looked at.
 *    What its functions do to them goes unseen there: `global f` with an
 *    assignment or `del f`, and `own.f = v`.
 *  - An import under `if TYPE_CHECKING:` wins over an earlier one that runs.
 *
 * A literal __all__ is settled in the same way: written by top-level assignments
 * only, and never handed on or changed through a method. */

/* Sorted (strcmp). */
static const char *const py_settle_readers[] = {
    "__import__", "all",       "any",        "bool",    "dict",  "dir",
    "enumerate",  "frozenset", "getmembers", "hasattr", "id",    "import_module",
    "isinstance", "iter",      "len",        "list",    "print", "repr",
    "set",        "sorted",    "str",        "tuple",   "type",
};
static const char *const py_settle_read_methods[] = {"copy", "get", "items", "keys", "values"};
/* What gives the namespace, a module or a way to run code. */
static const char *const py_settle_givers[] = {
    "__import__", "eval", "exec", "globals", "import_module", "locals", "vars",
};
/* A source without any of these words cannot reach its namespace. */
static const char *const py_settle_words[] = {
    "__globals__", "__import__",    "eval",     "exec",      "exec_",
    "execfile",    "f_globals",     "f_locals", "getmodule", "global",
    "globals",     "import_module", "locals",   "modules",   "vars",
};
#define PY_SETTLE_COUNT(a) ((int)(sizeof(a) / sizeof((a)[0])))

typedef enum { PY_SCOPE_MODULE = 0, PY_SCOPE_CLASS, PY_SCOPE_FUNCTION } PySettleScope;

/* A node on the way from the root to the current one. */
typedef struct {
    TSNode node;
    const char *kind;
    const char *field;   /* its field in the parent; NULL: none */
    PySettleScope scope; /* where a name it binds lives */
    bool top;            /* a statement the facts list one by one */
    bool lists;          /* its children are such statements */
    bool capture;        /* every identifier below it is a match capture */
    unsigned hidden;     /* the py_settle_builtins that are parameters here */
    PyNsSlice asked;     /* the parameter of the module's __getattr__, in its body */
} PySettleNode;

typedef struct {
    const char *name;
    int bindings;
    uint32_t last; /* where the last one is */
    bool other;    /* bound by more than a listed import, def or class */
} PySettleName;

/* Names that hold the namespace or the module; more of them is a doubt. */
enum { PY_SETTLE_ALIASES = 32 };
typedef struct {
    const char *names[PY_SETTLE_ALIASES];
    int count;
} PySettleAliases;

typedef struct {
    PyNamespaceBuilder *b;
    PyNsSlice own;
    bool package;
    CBMHashTable *index; /* name -> its PySettleName */
    PySettleName **names;
    int name_count;
    int name_cap;
    PySettleAliases spaces;  /* names that hold the namespace */
    PySettleAliases modules; /* names that hold the module object */
    PySettleAliases tables;  /* names that hold sys.modules */
    PySettleNode *path;
    int depth;
    int path_cap;
    uint32_t star;  /* where the first star import is */
    bool starred;   /* there is one */
    bool deep;      /* read expressions and function bodies too */
    bool doubt;     /* the namespace may be written: nothing is settled */
    bool all_doubt; /* __all__ may change */
    bool cached;    /* the module's __getattr__ keeps what it was asked for */
    bool rekeyed;   /* .. and may be asked for, or keep, another name */
} PySettle;

static int py_settle_cmp(const void *key, const void *item) {
    const PyNsSlice *k = (const PyNsSlice *)key;
    int r = py_ns_slice_cmp(*(const char *const *)item, k->text, k->len);
    return r < 0 ? 1 : r > 0 ? -1 : 0;
}

static bool py_settle_in(const char *const *sorted, int count, PyNsSlice s) {
    return s.text && bsearch(&s, sorted, (size_t)count, sizeof(*sorted), py_settle_cmp) != NULL;
}

static bool py_settle_kind(const PySettleNode *n, const char *kind) {
    return strcmp(n->kind, kind) == 0;
}

static bool py_settle_field(const PySettleNode *n, const char *field) {
    return n->field && strcmp(n->field, field) == 0;
}

static const PySettleNode *py_settle_at(const PySettle *s, int up) {
    return s->depth > up ? &s->path[s->depth - 1 - up] : NULL;
}

/* The text of an identifier; {NULL, 0} for any other node. */
static PyNsSlice py_settle_identifier(const PySettle *s, TSNode node) {
    PyNsSlice t = {NULL, 0};
    if (ts_node_is_null(node) || strcmp(ts_node_type(node), "identifier") != 0 ||
        !py_ns_slice(s->b, node, &t.text, &t.len))
        return (PyNsSlice){NULL, 0};
    return t;
}

static bool py_settle_is(PyNsSlice t, const char *word) {
    return t.text && py_ns_text_is(t.text, t.len, word);
}

/* A scratch array with room for one more element; NULL without memory. */
static void *py_settle_grow(PySettle *s, void *items, int count, int *cap, size_t size) {
    if (count < *cap)
        return items;
    int grown_cap = *cap ? *cap * PAIR_LEN : CBM_SZ_16;
    void *grown = py_ns_scratch_alloc(s->b, (size_t)grown_cap * size);
    if (!grown) {
        s->doubt = true;
        return NULL;
    }
    if (count)
        memcpy(grown, items, (size_t)count * size);
    *cap = grown_cap;
    return grown;
}

static const char *py_settle_text(PySettle *s, PyNsSlice t) {
    char *copy = py_ns_scratch_alloc(s->b, t.len + 1);
    if (!copy) {
        s->doubt = true;
        return NULL;
    }
    memcpy(copy, t.text, t.len);
    copy[t.len] = '\0';
    return copy;
}

/* The module binds `t`. `other`: not by a listed import, def or class. */
static void py_settle_bind(PySettle *s, PyNsSlice t, bool other) {
    char buf[CBM_SZ_256];
    if (!t.text || !t.len || s->doubt)
        return;
    const char *key = buf;
    if (t.len < sizeof(buf)) {
        memcpy(buf, t.text, t.len);
        buf[t.len] = '\0';
    } else if (!(key = py_settle_text(s, t))) {
        return;
    }
    PySettleName *n = (PySettleName *)cbm_ht_get(s->index, key);
    if (!n) {
        n = py_ns_scratch_alloc(s->b, sizeof(*n));
        const char *own = n ? py_settle_text(s, t) : NULL;
        PySettleName **names =
            py_settle_grow(s, s->names, s->name_count, &s->name_cap, sizeof(*s->names));
        if (!own || !names) {
            s->doubt = true;
            return;
        }
        *n = (PySettleName){.name = own};
        s->names = names;
        s->names[s->name_count++] = n;
        cbm_ht_set(s->index, own, n);
    }
    n->bindings++;
    n->last = ts_node_start_byte(s->path[s->depth - 1].node);
    n->other = n->other || other;
}

enum { PY_SETTLE_PATTERN_DEPTH = 32 };

/* Every name an assignment target binds; items and attributes bind none. */
static void py_settle_targets(PySettle *s, TSNode node, int depth) {
    if (ts_node_is_null(node))
        return;
    PyNsSlice t = py_settle_identifier(s, node);
    if (t.text) {
        py_settle_bind(s, t, true);
        return;
    }
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "attribute") == 0 || strcmp(kind, "subscript") == 0)
        return;
    if (depth >= PY_SETTLE_PATTERN_DEPTH) {
        s->doubt = true;
        return;
    }
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    for (bool more = ts_tree_cursor_goto_first_child(&cursor); more && !s->doubt;
         more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        TSNode child = ts_tree_cursor_current_node(&cursor);
        if (ts_node_is_named(child))
            py_settle_targets(s, child, depth + 1);
    }
    ts_tree_cursor_delete(&cursor);
}

static bool py_settle_same(PyNsSlice a, PyNsSlice b) {
    return a.text && b.text && a.len == b.len && memcmp(a.text, b.text, a.len) == 0;
}

static bool py_settle_has(const PySettleAliases *a, PyNsSlice t) {
    for (int i = 0; t.text && i < a->count; i++) {
        if (py_ns_slice_cmp(a->names[i], t.text, t.len) == 0)
            return true;
    }
    return false;
}

static void py_settle_alias(PySettle *s, PySettleAliases *a, PyNsSlice t) {
    if (!t.text || py_settle_has(a, t))
        return;
    const char *copy = py_settle_text(s, t);
    if (a->count == PY_SETTLE_ALIASES)
        s->doubt = true;
    else if (copy)
        a->names[a->count++] = copy;
}

/* An import binds `local` to `path`, a module or (`member`) what a module holds:
 * is that this very module? A module own.py that says `import own` means another
 * one, a package own/__init__.py itself. */
static void py_settle_note_import(PySettle *s, PyNsSlice path, PyNsSlice local, bool member) {
    size_t at = path.len;
    while (at > 0 && path.text[at - 1] != '.')
        at--;
    PyNsSlice leaf = {path.text + at, path.len - at};
    PyNsSlice first = {path.text, local.len};
    /* `import a.own` binds a; in own/__init__.py `import own.sub` binds own */
    bool root = at > 0 && local.len < path.len && path.text[local.len] == '.' &&
                py_settle_same(first, local);
    if (py_settle_same(root ? local : leaf, s->own) &&
        (s->package || (!root && (member || at > 0))))
        py_settle_alias(s, &s->modules, local);
    if (root || py_settle_same(leaf, local))
        return;
    if (py_settle_is(leaf, "modules"))
        py_settle_alias(s, &s->tables, local);
    if (py_settle_in(py_settle_givers, PY_SETTLE_COUNT(py_settle_givers), leaf))
        s->doubt = true;
}

/* One name of an import statement: `x`, `x as y` (y), `a.b` of a plain import
 * (a). */
static void py_settle_import_name(PySettle *s, const PySettleNode *n, TSNode child) {
    bool plain = py_settle_kind(n, "import_statement");
    bool alias = strcmp(ts_node_type(child), "aliased_import") == 0;
    TSNode name = alias ? ts_node_child_by_field_name(child, TS_FIELD("name")) : child;
    PyNsSlice path;
    PyNsSlice t;
    if (!py_ns_slice(s->b, name, &path.text, &path.len) ||
        !py_ns_slice(s->b, alias ? ts_node_child_by_field_name(child, TS_FIELD("alias")) : child,
                     &t.text, &t.len)) {
        s->doubt = true;
        return;
    }
    const char *dot = alias ? NULL : memchr(t.text, '.', t.len);
    if (dot)
        t.len = (size_t)(dot - t.text);
    py_settle_note_import(s, path, t, !plain);
    py_settle_bind(s, t, plain || !n->top);
}

static void py_settle_import(PySettle *s, const PySettleNode *n) {
    TSTreeCursor cursor = ts_tree_cursor_new(n->node);
    bool more = ts_tree_cursor_goto_first_child(&cursor);
    while (more && !s->doubt) {
        const char *field = ts_tree_cursor_current_field_name(&cursor);
        TSNode child = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(child), "wildcard_import") == 0) {
            s->doubt = !n->top;
            if (!s->starred)
                s->star = ts_node_start_byte(n->node);
            s->starred = true;
        } else if (field && strcmp(field, "name") == 0) {
            py_settle_import_name(s, n, child);
        }
        more = ts_tree_cursor_goto_next_sibling(&cursor);
    }
    ts_tree_cursor_delete(&cursor);
}

/* The name a parameter binds. */
static PyNsSlice py_settle_parameter(const PySettle *s, TSNode parameter) {
    const char *kind = ts_node_type(parameter);
    if (strcmp(kind, "default_parameter") == 0 || strcmp(kind, "typed_default_parameter") == 0)
        return py_settle_identifier(s, ts_node_child_by_field_name(parameter, TS_FIELD("name")));
    return py_settle_identifier(
        s, strcmp(kind, "typed_parameter") == 0 ? ts_node_named_child(parameter, 0) : parameter);
}

/* The builtins that give the namespace or run code in it; the last ones are
 * common names of variables. */
static const char *const py_settle_builtins[] = {"globals", "exec", "eval", "vars", "locals"};
enum { PY_SETTLE_VARIABLE_WORDS = 3 };

static int py_settle_builtin_index(PyNsSlice t) {
    for (int i = 0; t.text && i < PY_SETTLE_COUNT(py_settle_builtins); i++) {
        if (py_settle_is(t, py_settle_builtins[i]))
            return i;
    }
    return CBM_NOT_FOUND;
}

/* The first two arguments of a call, or parameters of a function; how many. */
static int py_settle_first_two(TSNode list, TSNode two[PAIR_LEN]) {
    int n = 0;
    two[0] = two[SKIP_ONE] = (TSNode){0};
    if (ts_node_is_null(list))
        return 0;
    TSTreeCursor cursor = ts_tree_cursor_new(list);
    bool more = ts_tree_cursor_goto_first_child(&cursor);
    for (; more && n < PAIR_LEN; more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        TSNode a = ts_tree_cursor_current_node(&cursor);
        if (ts_node_is_named(a) && strcmp(ts_node_type(a), "comment") != 0)
            two[n++] = a;
    }
    ts_tree_cursor_delete(&cursor);
    return n;
}

/* The body `n` of the function `f`: read once what its parameters say. */
static void py_settle_enter_function(const PySettle *s, const PySettleNode *f, PySettleNode *n) {
    TSNode all = ts_node_child_by_field_name(f->node, TS_FIELD("parameters"));
    if (ts_node_is_null(all))
        return;
    TSTreeCursor cursor = ts_tree_cursor_new(all);
    for (bool more = ts_tree_cursor_goto_first_child(&cursor); more;
         more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        TSNode parameter = ts_tree_cursor_current_node(&cursor);
        int i = ts_node_is_named(parameter)
                    ? py_settle_builtin_index(py_settle_parameter(s, parameter))
                    : CBM_NOT_FOUND;
        n->hidden |= i >= 0 ? 1U << i : 0;
    }
    ts_tree_cursor_delete(&cursor);
    TSNode name = ts_node_child_by_field_name(f->node, TS_FIELD("name"));
    TSNode two[PAIR_LEN];
    if (s->depth == PAIR_LEN && py_settle_is(py_settle_identifier(s, name), "__getattr__") &&
        py_settle_first_two(all, two) == SKIP_ONE)
        n->asked = py_settle_parameter(s, two[0]);
}

static bool py_settle_push(PySettle *s, const TSTreeCursor *cursor) {
    PySettleNode *path = py_settle_grow(s, s->path, s->depth, &s->path_cap, sizeof(*s->path));
    if (!path)
        return false;
    s->path = path;
    PySettleNode n = {.node = ts_tree_cursor_current_node(cursor)};
    n.kind = ts_node_type(n.node);
    n.field = ts_tree_cursor_current_field_name(cursor);
    n.lists = s->depth == 0;
    if (s->depth > 0) {
        const PySettleNode *p = &s->path[s->depth - 1];
        n.scope = p->scope;
        n.hidden = p->hidden;
        n.asked = p->asked;
        if (py_settle_field(&n, "body")) {
            bool function = py_settle_kind(p, "function_definition") || py_settle_kind(p, "lambda");
            if (function && s->deep)
                py_settle_enter_function(s, p, &n);
            if (function)
                n.scope = PY_SCOPE_FUNCTION;
            else if (py_settle_kind(p, "class_definition") && p->scope == PY_SCOPE_MODULE)
                n.scope = PY_SCOPE_CLASS;
        }
        n.top = p->lists || (p->top && py_settle_kind(p, "decorated_definition"));
        n.lists = p->top && py_settle_field(&n, "consequence") &&
                  py_settle_kind(p, "if_statement") && py_ns_is_type_checking_if(s->b, p->node);
        n.capture = p->capture || py_settle_kind(&n, "case_pattern") ||
                    (py_settle_kind(p, "type_alias_statement") && py_settle_field(&n, "left"));
    }
    s->path[s->depth++] = n;
    return true;
}

/* Visit the tree in source order; `visit` says whether to go below a node. */
static void py_settle_walk(PySettle *s, bool (*visit)(PySettle *s)) {
    TSTreeCursor cursor = ts_tree_cursor_new(s->b->ctx->root);
    s->depth = 0;
    bool more = py_settle_push(s, &cursor);
    while (more && !s->doubt) {
        if (visit(s) && ts_tree_cursor_goto_first_child(&cursor)) {
            more = py_settle_push(s, &cursor);
            continue;
        }
        for (;;) {
            s->depth--;
            if (ts_tree_cursor_goto_next_sibling(&cursor)) {
                more = py_settle_push(s, &cursor);
                break;
            }
            if (!ts_tree_cursor_goto_parent(&cursor)) {
                more = false;
                break;
            }
        }
    }
    ts_tree_cursor_delete(&cursor);
}

/* The nodes that hold statements or their targets: a walk that needs no
 * expression goes below these only. */
static bool py_settle_holds_statements(const PySettleNode *n) {
    size_t len = strlen(n->kind);
    return (len > 10 && strcmp(n->kind + len - 10, "_statement") == 0) ||
           (len > 7 && strcmp(n->kind + len - 7, "_clause") == 0) || n->capture ||
           py_settle_kind(n, "module") || py_settle_kind(n, "block") ||
           py_settle_kind(n, "assignment") || py_settle_kind(n, "with_item") ||
           py_settle_kind(n, "as_pattern") || py_settle_kind(n, "decorated_definition");
}

/* First walk: count the bindings of every name of the module's scope. */
static bool py_settle_visit_names(PySettle *s) {
    const PySettleNode *n = py_settle_at(s, 0);
    if (n->scope != PY_SCOPE_MODULE) {
        if (py_settle_kind(n, "global_statement")) {
            py_settle_targets(s, n->node, 0);
            py_settle_targets(s, n->node, 0); /* twice: never the only binding */
        }
        return s->deep;
    }
    bool def = py_settle_kind(n, "function_definition") || py_settle_kind(n, "class_definition");
    if (def) {
        TSNode name = ts_node_child_by_field_name(n->node, TS_FIELD("name"));
        py_settle_bind(s, py_settle_identifier(s, name), !n->top);
        return s->deep;
    }
    if (py_settle_kind(n, "assignment")) {
        if (!ts_node_is_null(ts_node_child_by_field_name(n->node, TS_FIELD("right"))))
            py_settle_targets(s, ts_node_child_by_field_name(n->node, TS_FIELD("left")), 0);
    } else if (py_settle_kind(n, "augmented_assignment") || py_settle_kind(n, "for_statement")) {
        py_settle_targets(s, ts_node_child_by_field_name(n->node, TS_FIELD("left")), 0);
    } else if (py_settle_kind(n, "named_expression")) {
        py_settle_targets(s, ts_node_child_by_field_name(n->node, TS_FIELD("name")), 0);
    } else if (py_settle_kind(n, "as_pattern_target") || py_settle_kind(n, "delete_statement")) {
        py_settle_targets(s, n->node, 0);
    } else if (py_settle_kind(n, "import_statement") ||
               py_settle_kind(n, "import_from_statement") ||
               py_settle_kind(n, "future_import_statement")) {
        py_settle_import(s, n);
        return false;
    } else if (n->capture) {
        py_settle_bind(s, py_settle_identifier(s, n->node), true);
    }
    /* `with (open(p) as f):` has its `as` in parentheses or in a tuple */
    const PySettleNode *p = py_settle_at(s, 1);
    return s->deep || py_settle_holds_statements(n) || (p && py_settle_kind(p, "with_item"));
}

/* The arguments of a call: 0, 1 or 2 for more, and the first. */
static int py_settle_arguments(TSNode call, TSNode *first) {
    TSNode two[PAIR_LEN];
    int n = py_settle_first_two(ts_node_child_by_field_name(call, TS_FIELD("arguments")), two);
    *first = two[0];
    return n;
}

/* The last name of a callee: `f`, and `f` of `m.f`. */
static PyNsSlice py_settle_callee(const PySettle *s, TSNode call) {
    TSNode f = ts_node_child_by_field_name(call, TS_FIELD("function"));
    if (!ts_node_is_null(f) && strcmp(ts_node_type(f), "attribute") == 0)
        f = ts_node_child_by_field_name(f, TS_FIELD("attribute"));
    return py_settle_identifier(s, f);
}

/* A builtin a call names: `f`, `builtins.f`. */
static PyNsSlice py_settle_builtin(const PySettle *s, TSNode call) {
    TSNode f = ts_node_child_by_field_name(call, TS_FIELD("function"));
    if (ts_node_is_null(f) || strcmp(ts_node_type(f), "attribute") != 0)
        return py_settle_identifier(s, f);
    PyNsSlice of = py_settle_identifier(s, ts_node_child_by_field_name(f, TS_FIELD("object")));
    return py_settle_is(of, "builtins") || py_settle_is(of, "__builtins__")
               ? py_settle_callee(s, call)
               : (PyNsSlice){NULL, 0};
}

/* sys.modules, also `modules` alone and under another name of sys; not a
 * member an object calls modules. */
static bool py_settle_is_sys_modules(const PySettle *s, TSNode node) {
    if (ts_node_is_null(node))
        return false;
    if (strcmp(ts_node_type(node), "attribute") != 0) {
        PyNsSlice t = py_settle_identifier(s, node);
        return py_settle_is(t, "modules") || py_settle_has(&s->tables, t);
    }
    PyNsSlice of = py_settle_identifier(s, ts_node_child_by_field_name(node, TS_FIELD("object")));
    return of.text && !py_settle_is(of, "self") && !py_settle_is(of, "cls") &&
           py_settle_is(
               py_settle_identifier(s, ts_node_child_by_field_name(node, TS_FIELD("attribute"))),
               "modules");
}

/* The same without a doubt: `modules` alone is also some program's own. */
static bool py_settle_is_surely_sys_modules(const PySettle *s, TSNode node) {
    if (!py_settle_is_sys_modules(s, node))
        return false;
    if (strcmp(ts_node_type(node), "attribute") != 0)
        return py_settle_has(&s->tables, py_settle_identifier(s, node));
    PyNsSlice of = py_settle_identifier(s, ts_node_child_by_field_name(node, TS_FIELD("object")));
    return py_settle_is(of, "sys") || py_settle_is(of, "_sys");
}

typedef enum { PY_KEY_OTHER = 0, PY_KEY_OWN, PY_KEY_UNKNOWN } PySettleKey;

/* What module the key `node` names: __name__, in a package __package__, and a
 * text that ends in this module's name or in a dot are its own. */
static PySettleKey py_settle_key(const PySettle *s, TSNode node) {
    PyNsSlice key;
    if (ts_node_is_null(node))
        return PY_KEY_UNKNOWN;
    PyNsSlice variable = py_settle_identifier(s, node);
    if (py_settle_is(variable, "__name__") || (s->package && py_settle_is(variable, "__package__")))
        return PY_KEY_OWN;
    if (!py_ns_plain_string(s->b, node, &key.text, &key.len))
        return PY_KEY_UNKNOWN;
    size_t at = key.len;
    while (at > 0 && key.text[at - 1] != '.')
        at--;
    PyNsSlice leaf = {key.text + at, key.len - at};
    return (at > 0 && !leaf.len) || py_settle_same(leaf, s->own) ? PY_KEY_OWN : PY_KEY_OTHER;
}

/* Whether __import__(node) gives this module: `__import__("own.sub")` gives own. */
static bool py_settle_imports_own(const PySettle *s, TSNode node) {
    PyNsSlice key;
    if (py_settle_key(s, node) == PY_KEY_OWN)
        return true;
    if (!s->package || ts_node_is_null(node) ||
        !py_ns_plain_string(s->b, node, &key.text, &key.len))
        return false;
    const char *dot = memchr(key.text, '.', key.len);
    return dot && py_settle_same((PyNsSlice){key.text, (size_t)(dot - key.text)}, s->own);
}

/* `sys.modules.<method>(key, ..)`: the method's name, and the key. */
static PyNsSlice py_settle_modules_method(const PySettle *s, TSNode call, TSNode *key) {
    TSNode f = ts_node_child_by_field_name(call, TS_FIELD("function"));
    if (ts_node_is_null(f) || strcmp(ts_node_type(f), "attribute") != 0 ||
        !py_settle_is_sys_modules(s, ts_node_child_by_field_name(f, TS_FIELD("object"))))
        return (PyNsSlice){NULL, 0};
    (void)py_settle_arguments(call, key);
    return py_settle_callee(s, call);
}

/* Whether an expression is the module object (the list above). */
static bool py_settle_is_module(const PySettle *s, TSNode node) {
    if (ts_node_is_null(node))
        return false;
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "identifier") == 0)
        return py_settle_has(&s->modules, py_settle_identifier(s, node));
    TSNode first = {0};
    if (strcmp(kind, "call") == 0) {
        PyNsSlice f = py_settle_callee(s, node);
        if (py_settle_is(f, "getmodule"))
            return true;
        PyNsSlice method = py_settle_modules_method(s, node, &first);
        if (py_settle_is(method, "get") || py_settle_is(method, "__getitem__"))
            return py_settle_key(s, first) != PY_KEY_OTHER;
        bool builtin = py_settle_is(f, "__import__");
        if ((!builtin && !py_settle_is(f, "import_module")) || !py_settle_arguments(node, &first))
            return false;
        return builtin ? py_settle_imports_own(s, first) : py_settle_key(s, first) == PY_KEY_OWN;
    }
    return strcmp(kind, "subscript") == 0 &&
           py_settle_is_sys_modules(s, ts_node_child_by_field_name(node, TS_FIELD("value"))) &&
           py_settle_key(s, ts_node_child_by_field_name(node, TS_FIELD("subscript"))) !=
               PY_KEY_OTHER;
}

/* Whether an expression in `scope` is the module's namespace (the list above). */
static bool py_settle_is_space(const PySettle *s, TSNode node, PySettleScope scope) {
    if (ts_node_is_null(node))
        return false;
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "identifier") == 0)
        return py_settle_has(&s->spaces, py_settle_identifier(s, node));
    if (strcmp(kind, "attribute") == 0) {
        PyNsSlice a =
            py_settle_identifier(s, ts_node_child_by_field_name(node, TS_FIELD("attribute")));
        return py_settle_is(a, "f_globals") || py_settle_is(a, "f_locals") ||
               py_settle_is(a, "__globals__") ||
               (py_settle_is(a, "__dict__") &&
                py_settle_is_module(s, ts_node_child_by_field_name(node, TS_FIELD("object"))));
    }
    if (strcmp(kind, "call") != 0)
        return false;
    PyNsSlice f = py_settle_builtin(s, node);
    if (py_settle_is(f, "globals"))
        return true;
    bool vars = py_settle_is(f, "vars");
    if (!vars && !py_settle_is(f, "locals"))
        return false;
    TSNode first = {0};
    int args = py_settle_arguments(node, &first);
    return args == 0 ? scope == PY_SCOPE_MODULE : vars && py_settle_is_module(s, first);
}

/* An expression that gives one of its parts: `x or y`, `a if c else b`, `(x)`. */
static bool py_settle_hands_on(const char *kind) {
    return strcmp(kind, "boolean_operator") == 0 || strcmp(kind, "conditional_expression") == 0 ||
           strcmp(kind, "parenthesized_expression") == 0;
}

/* Whether an expression gives the namespace or the module object. Nested too
 * deep to tell: both. */
static void py_settle_gives(const PySettle *s, TSNode node, PySettleScope scope, int depth,
                            bool *space, bool *module) {
    if (ts_node_is_null(node))
        return;
    if (!py_settle_hands_on(ts_node_type(node))) {
        *space = *space || py_settle_is_space(s, node, scope);
        *module = *module || py_settle_is_module(s, node);
        return;
    }
    if (depth >= PY_SETTLE_PATTERN_DEPTH) {
        *space = true;
        *module = true;
        return;
    }
    uint32_t count = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < count; i++)
        py_settle_gives(s, ts_node_named_child(node, i), scope, depth + 1, space, module);
}

/* Second walk: the names that are assigned the namespace or the module. */
static bool py_settle_visit_aliases(PySettle *s) {
    const PySettleNode *n = py_settle_at(s, 0);
    if (py_settle_kind(n, "assignment")) {
        TSNode right = ts_node_child_by_field_name(n->node, TS_FIELD("right"));
        PyNsSlice left =
            py_settle_identifier(s, ts_node_child_by_field_name(n->node, TS_FIELD("left")));
        bool space = false;
        bool module = false;
        py_settle_gives(s, right, n->scope, 0, &space, &module);
        bool table = py_settle_is_sys_modules(s, right);
        /* `K.ns`, `self.mods`: an attribute is not followed */
        bool attribute = !left.text || n->scope == PY_SCOPE_CLASS;
        s->doubt = s->doubt || (attribute && py_settle_is_surely_sys_modules(s, right)) ||
                   ((space || module) && n->scope == PY_SCOPE_CLASS);
        if (space)
            py_settle_alias(s, &s->spaces, left);
        if (module)
            py_settle_alias(s, &s->modules, left);
        if (table)
            py_settle_alias(s, &s->tables, left);
    }
    return true;
}

/* Whether the node `up` levels above the current one is stored to or deleted. */
static bool py_settle_is_target(const PySettle *s, int up) {
    for (const PySettleNode *p; (p = py_settle_at(s, up + 1)) != NULL; up++) {
        const PySettleNode *n = py_settle_at(s, up);
        if (py_settle_kind(p, "assignment") || py_settle_kind(p, "augmented_assignment") ||
            py_settle_kind(p, "for_statement") || py_settle_kind(p, "for_in_clause"))
            return py_settle_field(n, "left");
        if (py_settle_kind(p, "delete_statement") || py_settle_kind(p, "as_pattern_target"))
            return true;
        if (!py_settle_kind(p, "pattern_list") && !py_settle_kind(p, "tuple_pattern") &&
            !py_settle_kind(p, "list_pattern") && !py_settle_kind(p, "list_splat_pattern") &&
            !py_settle_kind(p, "expression_list"))
            return false;
    }
    return false;
}

/* An identifier that is read, not a name something is given or a member's. */
static bool py_settle_is_read(const PySettle *s) {
    static const char *const names[] = {
        "aliased_import",    "as_pattern_target", "dotted_name",        "global_statement",
        "lambda_parameters", "list_pattern",      "list_splat_pattern", "nonlocal_statement",
        "parameters",        "pattern_list",      "tuple_pattern",      "typed_parameter",
    };
    const PySettleNode *n = py_settle_at(s, 0);
    const PySettleNode *p = py_settle_at(s, 1);
    if (!p || py_settle_field(n, "name") || py_settle_field(n, "attribute"))
        return false;
    /* `x = y` gives x a value; `x |= y` and `x or y` read it */
    if (py_settle_field(n, "left") &&
        (py_settle_kind(p, "assignment") || py_settle_kind(p, "for_statement") ||
         py_settle_kind(p, "for_in_clause")))
        return false;
    return !py_settle_in(names, PY_SETTLE_COUNT(names), (PyNsSlice){p->kind, strlen(p->kind)});
}

/* `getattr(M, "x")` reads; `getattr(N, "update")` and `getattr(M, "__dict__")`
 * give a way to write. */
static bool py_settle_getattr_reads(const PySettle *s, TSNode call, bool space) {
    TSNode args = ts_node_child_by_field_name(call, TS_FIELD("arguments"));
    if (space || ts_node_is_null(args) || ts_node_named_child_count(args) < PAIR_LEN)
        return false;
    PyNsSlice name;
    if (!py_ns_plain_string(s->b, ts_node_named_child(args, SKIP_ONE), &name.text, &name.len))
        return false;
    return !py_settle_is(name, "__dict__") && !py_settle_is(name, "__setattr__") &&
           !py_settle_is(name, "__delattr__");
}

/* Whether a call is one of py_settle_readers: a builtin, or inspect's and
 * importlib's by the last name; any other method is some object's own. */
static bool py_settle_is_reader(const PySettle *s, TSNode call) {
    PyNsSlice f = py_settle_builtin(s, call);
    if (!f.text) {
        f = py_settle_callee(s, call);
        return py_settle_is(f, "getmembers") || py_settle_is(f, "import_module");
    }
    return py_settle_in(py_settle_readers, PY_SETTLE_COUNT(py_settle_readers), f);
}

/* An argument of a call that only reads it; `up`: the argument's level. */
static bool py_settle_read_by_call(const PySettle *s, int up, bool space) {
    const PySettleNode *call = py_settle_at(s, up + 2);
    if (!call || !py_settle_kind(call, "call"))
        return false;
    if (py_settle_is(py_settle_builtin(s, call->node), "getattr"))
        return py_settle_getattr_reads(s, call->node, space);
    if (py_settle_is_reader(s, call->node))
        return true;
    if (!space)
        return false;
    uint32_t start = ts_node_start_byte(call->node);
    int lo = 0;
    int hi = s->b->allowed_call_count - 1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (s->b->allowed_calls[mid] == start)
            return true;
        if (s->b->allowed_calls[mid] < start)
            lo = mid + 1;
        else
            hi = mid - 1;
    }
    return false;
}

/* Whether the place the expression `up` levels above stands in only reads it. */
static bool py_settle_place_reads(const PySettle *s, int up) {
    static const char *const places[] = {
        "assert_statement", "binary_operator",      "comparison_operator", "dictionary_splat",
        "elif_clause",      "expression_statement", "for_in_clause",       "for_statement",
        "if_clause",        "if_statement",         "interpolation",       "list_splat",
        "while_statement",
    };
    const PySettleNode *p = py_settle_at(s, up + 1);
    return p &&
           py_settle_in(places, PY_SETTLE_COUNT(places), (PyNsSlice){p->kind, strlen(p->kind)});
}

/* Whether the use of the namespace (`space`) or of the module object at the
 * current node leaves the namespace alone. */
static bool py_settle_harmless(const PySettle *s, bool space) {
    if (!space && py_settle_kind(py_settle_at(s, 0), "subscript") && py_settle_is_target(s, 0))
        return py_settle_at(s, 1) && /* sys.modules[k] = y replaces it */
               py_settle_kind(py_settle_at(s, 1), "delete_statement");
    int up = 0; /* the level of the whole value */
    while (py_settle_at(s, up + 1) && py_settle_hands_on(py_settle_at(s, up + 1)->kind))
        up++;
    const PySettleNode *n = py_settle_at(s, up);
    const PySettleNode *p = py_settle_at(s, up + 1);
    if (!p)
        return false;
    if (py_settle_kind(p, "subscript") && py_settle_field(n, "value"))
        return !space || !py_settle_is_target(s, up + 1);
    if (py_settle_kind(p, "attribute")) {
        if (py_settle_is_target(s, up + 1))
            return false;
        const PySettleNode *call = py_settle_at(s, up + 2);
        PyNsSlice a =
            py_settle_identifier(s, ts_node_child_by_field_name(p->node, TS_FIELD("attribute")));
        if (!space)
            return !py_settle_is(a, "__setattr__") && !py_settle_is(a, "__delattr__");
        return (call && py_settle_kind(call, "call") && py_settle_field(p, "function") &&
                py_settle_in(py_settle_read_methods, PY_SETTLE_COUNT(py_settle_read_methods), a));
    }
    if (py_settle_kind(p, "call"))
        return true; /* what is called is neither: `from setuptools import setup` in setup.py */
    if (py_settle_kind(p, "argument_list"))
        return py_settle_read_by_call(s, up, space);
    if (py_settle_kind(p, "assignment")) {
        const PySettleNode *outer = py_settle_at(s, up + 2);
        TSNode left = ts_node_child_by_field_name(p->node, TS_FIELD("left"));
        return py_settle_field(n, "right") && py_settle_identifier(s, left).text && outer &&
               !py_settle_kind(outer, "assignment"); /* one name: judged where it is used */
    }
    return py_settle_place_reads(s, up);
}

/* Whether __all__ keeps its value at the current mention of it. */
static bool py_settle_all_kept(const PySettle *s) {
    const PySettleNode *n = py_settle_at(s, 0);
    const PySettleNode *p = py_settle_at(s, 1);
    const PySettleNode *up = py_settle_at(s, 2);
    if (!p || !up)
        return false;
    if (py_settle_kind(p, "dotted_name"))
        return py_settle_kind(up, "aliased_import"); /* another module's, under another name */
    if (py_settle_field(n, "left"))
        return up->top &&
               (py_settle_kind(p, "assignment") || py_settle_kind(p, "augmented_assignment"));
    if (py_settle_kind(p, "attribute"))
        return !py_settle_field(n, "object"); /* m.__all__ is another module's */
    if (py_settle_kind(p, "subscript"))
        return py_settle_field(n, "value") && !py_settle_is_target(s, 1);
    if (py_settle_kind(p, "argument_list"))
        return py_settle_read_by_call(s, 0, false);
    return py_settle_place_reads(s, 0);
}

/* Whether exec or eval gets a namespace of its own: a second argument other
 * than None. */
static bool py_settle_runs_apart(const PySettle *s, TSNode call) {
    TSNode two[PAIR_LEN];
    if (py_settle_first_two(ts_node_child_by_field_name(call, TS_FIELD("arguments")), two) <
        PAIR_LEN)
        return false;
    TSNode given = two[SKIP_ONE];
    if (strcmp(ts_node_type(given), "keyword_argument") == 0) {
        if (!py_settle_is(
                py_settle_identifier(s, ts_node_child_by_field_name(given, TS_FIELD("name"))),
                "globals"))
            return false;
        given = ts_node_child_by_field_name(given, TS_FIELD("value"));
    }
    return !ts_node_is_null(given) && strcmp(ts_node_type(given), "none") != 0 &&
           strcmp(ts_node_type(given), "list_splat") != 0;
}

/* A call that writes the namespace by itself. */
static bool py_settle_call_writes(const PySettle *s, TSNode call) {
    TSNode first = {0};
    PyNsSlice f = py_settle_callee(s, call);
    PyNsSlice builtin = py_settle_builtin(s, call);
    if (py_settle_is(builtin, "exec") || py_settle_is(builtin, "eval") ||
        py_settle_is(f, "exec_") || py_settle_is(f, "execfile"))
        return !py_settle_runs_apart(s, call);
    PyNsSlice method = py_settle_modules_method(s, call, &first);
    return py_settle_is(method, "update") ||
           ((py_settle_is(method, "setdefault") || py_settle_is(method, "__setitem__")) &&
            py_settle_key(s, first) != PY_KEY_OTHER);
}

/* `globals`, `exec` or `eval` as a value, `vars` or `locals` given to another
 * name (both are names of variables, too): `g = globals`. */
static bool py_settle_builtin_escapes(const PySettle *s) {
    const PySettleNode *n = py_settle_at(s, 0);
    int i = py_settle_builtin_index(py_settle_identifier(s, n->node));
    if (i < 0 || py_settle_field(n, "function") || (n->hidden & (1U << i)))
        return false;
    return i < PY_SETTLE_VARIABLE_WORDS ||
           (py_settle_field(n, "right") && py_settle_kind(py_settle_at(s, 1), "assignment"));
}

/* Whether the namespace at the current node is the one of `globals()[name] = v`
 * in the module's own __getattr__(name). */
static bool py_settle_caches(const PySettle *s) {
    const PySettleNode *n = py_settle_at(s, 0);
    const PySettleNode *p = py_settle_at(s, 1);
    if (!n->asked.text || !p || !py_settle_kind(p, "subscript") || !py_settle_field(p, "left"))
        return false;
    return py_settle_same(
        py_settle_identifier(s, ts_node_child_by_field_name(p->node, TS_FIELD("subscript"))),
        n->asked);
}

/* Whether the current identifier gives the parameter of the module's
 * __getattr__ another value, or uses that function as any other. */
static bool py_settle_rekeys(const PySettle *s, bool read) {
    const PySettleNode *n = py_settle_at(s, 0);
    const PySettleNode *p = py_settle_at(s, 1);
    PyNsSlice t = py_settle_identifier(s, n->node);
    if (read && py_settle_is(t, "__getattr__"))
        return true;
    if (!py_settle_same(t, n->asked))
        return false;
    if (read)
        return py_settle_kind(p, "augmented_assignment") && py_settle_field(n, "left");
    return !py_settle_field(n, "attribute") && !py_settle_kind(p, "keyword_argument");
}

/* Third walk: the first write of the namespace ends it. */
static bool py_settle_visit_writes(PySettle *s) {
    const PySettleNode *n = py_settle_at(s, 0);
    if (py_settle_kind(n, "exec_statement")) {
        s->doubt = true;
        return false;
    }
    bool identifier = py_settle_kind(n, "identifier");
    if (py_settle_kind(n, "call")) {
        if (py_settle_call_writes(s, n->node)) {
            s->doubt = true;
            return false;
        }
    } else if (identifier) {
        if (py_settle_is(py_settle_identifier(s, n->node), "__all__"))
            s->all_doubt = s->all_doubt || !py_settle_all_kept(s);
        bool read = py_settle_is_read(s);
        s->rekeyed = s->rekeyed || py_settle_rekeys(s, read);
        if (!read)
            return true;
        if (py_settle_builtin_escapes(s)) {
            s->doubt = true;
            return false;
        }
    } else if (!py_settle_kind(n, "attribute") && !py_settle_kind(n, "subscript")) {
        s->rekeyed = s->rekeyed || py_settle_kind(n, "nonlocal_statement");
        return true;
    }
    bool space = py_settle_is_space(s, n->node, n->scope);
    if (space && py_settle_caches(s))
        s->cached = true;
    else if (space || py_settle_is_module(s, n->node))
        s->doubt = !py_settle_harmless(s, space);
    return true;
}

/* What the source's words say: whether an expression or a function body can
 * matter (py_settle_words, `:=`), and how often it says __all__. */
static bool py_settle_scan_words(const CBMExtractCtx *ctx, int *all_words) {
    bool deep = false;
    const char *p = ctx->source;
    const char *end = p + ctx->source_len;
    while (p < end) {
        unsigned char c = (unsigned char)*p;
        if (c == ':' && p + 1 < end && p[1] == '=')
            deep = true;
        if (c != '_' && !isalpha(c)) {
            p++;
            continue;
        }
        const char *start = p;
        while (p < end && (*p == '_' || isalnum((unsigned char)*p)))
            p++;
        PyNsSlice t = {start, (size_t)(p - start)};
        deep = deep || py_settle_in(py_settle_words, PY_SETTLE_COUNT(py_settle_words), t);
        *all_words += py_settle_is(t, "__all__");
    }
    return deep;
}

/* The imports in functions, which the first walk need not see. */
static void py_settle_function_imports(PySettle *s) {
    const CBMImportArray *imports = &s->b->ctx->result->imports;
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (imp->module_path && imp->local_name)
            py_settle_note_import(s, (PyNsSlice){imp->module_path, strlen(imp->module_path)},
                                  (PyNsSlice){imp->local_name, strlen(imp->local_name)}, false);
    }
}

/* Whether an UNKNOWN withdraws something, and the number of __all__ facts. */
static bool py_settle_needed(const CBMPyNamespaceFacts *facts, int *all_facts) {
    bool bound = false;
    bool needed = false;
    for (int i = 0; i < facts->count; i++) {
        const CBMPyNamespaceFact *f = &facts->items[i];
        bool all = f->kind == CBM_PY_NS_ALL_SET || f->kind == CBM_PY_NS_ALL_APPEND;
        *all_facts += all || f->kind == CBM_PY_NS_ALL_UNKNOWN || f->kind == CBM_PY_NS_ALL_DELETE;
        bound =
            bound || all || f->kind == CBM_PY_NS_IMPORT_NAME || f->kind == CBM_PY_NS_IMPORT_STAR;
        needed = needed || (bound && f->kind == CBM_PY_NS_UNKNOWN);
    }
    return needed;
}

/* Whether the module, not its first star import, decides a name: it binds it in
 * a way the facts do not list, or more than once and again after the star. (Of a
 * name bound twice before the star the star has the last word.) A later star
 * uses the same answer, which can only leave out too much. */
static bool py_settle_beats_star(const PySettle *s, const PySettleName *n) {
    return n->other || (n->bindings > 1 && n->last > s->star);
}

/* The names no star import decides. */
static const char **py_settle_other_names(PySettle *s, int *count) {
    int n = 0;
    for (int i = 0; i < s->name_count; i++)
        n += py_settle_beats_star(s, s->names[i]);
    *count = 0;
    const char **out = n ? py_ns_alloc(s->b, (size_t)n * sizeof(*out)) : NULL;
    for (int i = 0; out && i < s->name_count; i++) {
        const PySettleName *name = s->names[i];
        if (!py_settle_beats_star(s, name))
            continue;
        out[*count] = py_ns_copy(s->b, name->name, strlen(name->name));
        if (!out[*count])
            return NULL;
        (*count)++;
    }
    return out;
}

static void py_settle_mark(PySettle *s) {
    CBMPyNamespaceFacts *facts = &s->b->facts;
    bool listed = false;
    for (int i = 0; i < facts->count && !s->b->failure; i++) {
        CBMPyNamespaceFact *f = &facts->items[i];
        if (f->kind == CBM_PY_NS_IMPORT_NAME) {
            const PySettleName *n = (const PySettleName *)cbm_ht_get(s->index, f->local_name);
            if (n && n->bindings == 1)
                f->flags |= CBM_PY_NS_SETTLED;
        } else if (f->kind == CBM_PY_NS_IMPORT_STAR) {
            f->flags |= CBM_PY_NS_SETTLED;
            if (!listed)
                f->names = py_settle_other_names(s, &f->name_count);
            listed = true;
        } else if ((f->kind == CBM_PY_NS_ALL_SET || f->kind == CBM_PY_NS_ALL_APPEND) &&
                   !s->all_doubt) {
            f->flags |= CBM_PY_NS_SETTLED;
        }
    }
}

enum { PY_SETTLE_ALIAS_ROUNDS = 4 };

/* Mark the settled facts of a module whose facts are complete. */
static void py_settle_facts(PyNamespaceBuilder *b) {
    PySettle s = {.b = b};
    int all_facts = 0;
    int all_words = 0;
    if (!py_settle_needed(&b->facts, &all_facts) || !b->ctx->result ||
        !py_ns_own_name(b->ctx->rel_path, &s.own, &s.package))
        return;
    s.deep = py_settle_scan_words(b->ctx, &all_words) || all_words > all_facts;
    s.index = cbm_ht_create(CBM_SZ_64);
    if (!s.index)
        return;
    py_settle_function_imports(&s);
    py_settle_walk(&s, py_settle_visit_names);
    s.deep = s.deep || s.modules.count > 0;
    int before = CBM_NOT_FOUND;
    for (int round = 0;
         s.deep && !s.doubt && before != s.spaces.count + s.modules.count + s.tables.count;
         round++) {
        before = s.spaces.count + s.modules.count + s.tables.count;
        py_settle_walk(&s, py_settle_visit_aliases);
        s.doubt = s.doubt || round == PY_SETTLE_ALIAS_ROUNDS;
    }
    if (s.deep && !s.doubt)
        py_settle_walk(&s, py_settle_visit_writes);
    s.doubt = s.doubt || (s.cached && s.rekeyed);
    if (!s.doubt && !b->failure)
        py_settle_mark(&s);
    cbm_ht_free(s.index);
}

CBMPyNamespaceStatus cbm_extract_python_namespace_facts(CBMExtractCtx *ctx) {
    if (!ctx || !ctx->result)
        return CBM_PY_NS_INCOMPLETE;
    PyNamespaceBuilder b = {.ctx = ctx,
                            .facts = {.version = CBM_PY_NAMESPACE_FACTS_VERSION,
                                      .language = ctx->language,
                                      .status = CBM_PY_NS_COMPLETE}};
    if (ctx->language != CBM_LANG_PYTHON) {
        b.facts.status = CBM_PY_NS_NOT_APPLICABLE;
    } else if (!ctx->arena || !ctx->source || ctx->source_len < 0) {
        b.failure = CBM_PY_NS_FAILURE_INVALID_INPUT;
    } else if (ts_node_is_null(ctx->root) || ts_node_has_error(ctx->root)) {
        py_ns_unknown(&b, CBM_PY_NS_REASON_PARSE);
    } else {
        TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            do {
                TSNode node = ts_tree_cursor_current_node(&cursor);
                if (!ts_node_is_named(node))
                    continue;
                int start = b.facts.count;
                if (!py_ns_statement(&b, node) && !b.failure) {
                    b.facts.count = start;
                    py_ns_unknown(&b, py_ns_rejected_reason(node));
                }
                if (b.failure)
                    break;
            } while (ts_tree_cursor_goto_next_sibling(&cursor));
        }
        ts_tree_cursor_delete(&cursor);
        if (!b.failure)
            py_settle_facts(&b);
    }
    if (!b.failure && !cbm_py_namespace_facts_valid(&b.facts))
        b.failure = CBM_PY_NS_FAILURE_INVALID_INPUT;
    if (b.failure) {
        b.facts = (CBMPyNamespaceFacts){.version = CBM_PY_NAMESPACE_FACTS_VERSION,
                                        .language = ctx->language,
                                        .status = CBM_PY_NS_INCOMPLETE,
                                        .failure = b.failure};
    }
    ctx->result->py_namespace = b.facts;
    return b.facts.status;
}

// --- ES module imports (JS/TS/TSX) ---
// import X from "Y"; import {A, B} from "Y"; import * as X from "Y"
// const X = require("Y")

// Find the source string node in an ES import_statement.
static TSNode find_es_source_node(TSNode node) {
    TSNode source_node = ts_node_child_by_field_name(node, TS_FIELD("source"));
    if (ts_node_is_null(source_node)) {
        uint32_t nc = ts_node_child_count(node);
        for (int j = (int)nc - SKIP_ONE; j >= 0; j--) {
            TSNode c = ts_node_child(node, (uint32_t)j);
            const char *ck = ts_node_type(c);
            if (strcmp(ck, "string") == 0 || strcmp(ck, "string_literal") == 0) {
                return c;
            }
        }
    }
    return source_node;
}

// Process named_imports: import {A, B as C} from "path".
static bool process_named_imports(CBMExtractCtx *ctx, TSNode sub, const char *path) {
    CBMArena *a = ctx->arena;
    bool found = false;
    uint32_t nc2 = ts_node_child_count(sub);
    for (uint32_t m = 0; m < nc2; m++) {
        TSNode imp_spec = ts_node_child(sub, m);
        if (strcmp(ts_node_type(imp_spec), "import_specifier") != 0) {
            continue;
        }
        TSNode local = ts_node_child_by_field_name(imp_spec, TS_FIELD("alias"));
        TSNode orig = ts_node_child_by_field_name(imp_spec, TS_FIELD("name"));
        if (ts_node_is_null(orig) && ts_node_child_count(imp_spec) > 0) {
            orig = ts_node_child(imp_spec, 0);
        }
        if (!ts_node_is_null(orig)) {
            char *member = cbm_node_text(a, orig, ctx->source);
            char *local_name =
                !ts_node_is_null(local) ? cbm_node_text(a, local, ctx->source) : member;
            /* The member the local binds survives an alias: a call through
             * `navigate` from `{ get as navigate }` is the module's `get`. */
            CBMImport imp = {.local_name = local_name, .module_path = path, .member = member};
            cbm_imports_push(&ctx->result->imports, a, imp);
            found = true;
        }
    }
    return found;
}

// Process an import_clause node: default, namespace, and named imports.
static bool process_import_clause(CBMExtractCtx *ctx, TSNode clause, const char *path) {
    CBMArena *a = ctx->arena;
    bool found = false;
    uint32_t cc = ts_node_child_count(clause);
    for (uint32_t k = 0; k < cc; k++) {
        TSNode sub = ts_node_child(clause, k);
        const char *sk = ts_node_type(sub);
        if (strcmp(sk, "identifier") == 0) {
            char *name = cbm_node_text(a, sub, ctx->source);
            CBMImport imp = {.local_name = name, .module_path = path, .is_default = true};
            cbm_imports_push(&ctx->result->imports, a, imp);
            found = true;
        } else if (strcmp(sk, "namespace_import") == 0) {
            TSNode as_name = ts_node_child_by_field_name(sub, TS_FIELD("name"));
            if (ts_node_is_null(as_name) && ts_node_child_count(sub) > 0) {
                as_name = ts_node_child(sub, ts_node_child_count(sub) - SKIP_ONE);
            }
            if (!ts_node_is_null(as_name)) {
                char *name = cbm_node_text(a, as_name, ctx->source);
                CBMImport imp = {.local_name = name, .module_path = path};
                cbm_imports_push(&ctx->result->imports, a, imp);
                found = true;
            }
        } else if (strcmp(sk, "named_imports") == 0) {
            if (process_named_imports(ctx, sub, path)) {
                found = true;
            }
        }
    }
    return found;
}

/* Process a single ES import_statement node. Returns true if fully handled. */
static bool process_es_import_statement(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    TSNode source_node = find_es_source_node(node);
    if (ts_node_is_null(source_node)) {
        return false;
    }
    char *path = strip_quotes(a, cbm_node_text(a, source_node, ctx->source));
    if (!path || !path[0]) {
        return false;
    }
    uint32_t nc = ts_node_child_count(node);
    bool found = false;
    for (uint32_t j = 0; j < nc; j++) {
        TSNode child = ts_node_child(node, j);
        const char *ck = ts_node_type(child);
        if (strcmp(ck, "identifier") == 0) {
            char *name = cbm_node_text(a, child, ctx->source);
            CBMImport imp = {.local_name = name, .module_path = path};
            cbm_imports_push(&ctx->result->imports, a, imp);
            found = true;
        } else if (strcmp(ck, "import_clause") == 0) {
            if (process_import_clause(ctx, child, path)) {
                found = true;
            }
        }
    }
    if (!found) {
        /* A side-effect import (`import './polyfills'`) binds no name. */
        CBMImport imp = {
            .local_name = path_last(a, path), .module_path = path, .local_name_synthesized = true};
        cbm_imports_push(&ctx->result->imports, a, imp);
    }
    return true;
}

/* The identifier a require call is bound to when no declarator holds the call
 * itself: a lazy assignment `winston = require('winston')`, or a declarator
 * over one member `const dns = require('dns').promises`. NULL otherwise. */
static const char *commonjs_require_bound_name(CBMExtractCtx *ctx, TSNode parent) {
    if (ts_node_is_null(parent)) {
        return NULL;
    }
    TSNode name = {0};
    const char *kind = ts_node_type(parent);
    if (strcmp(kind, "assignment_expression") == 0) {
        name = ts_node_child_by_field_name(parent, TS_FIELD("left"));
    } else if (strcmp(kind, "member_expression") == 0) {
        TSNode declarator = ts_node_parent(parent);
        if (!ts_node_is_null(declarator) &&
            strcmp(ts_node_type(declarator), "variable_declarator") == 0) {
            name = ts_node_child_by_field_name(declarator, TS_FIELD("name"));
        }
    }
    if (ts_node_is_null(name) || strcmp(ts_node_type(name), "identifier") != 0) {
        return NULL;
    }
    return cbm_node_text(ctx->arena, name, ctx->source);
}

/* #3406: `const { a, b: c } = require('./m')` binds `a` and `c`; `c` keeps the
 * exported member `b`, as `import { b as c }` does. */
static void push_commonjs_pattern_imports(CBMExtractCtx *ctx, TSNode pattern, const char *path) {
    uint32_t n = ts_node_named_child_count(pattern);
    for (uint32_t i = 0; i < n; i++) {
        TSNode member;
        TSNode local;
        if (!cbm_cjs_flat_pattern_entry(ts_node_named_child(pattern, i), &member, &local)) {
            continue;
        }
        CBMImport imp = {
            .local_name = cbm_node_text(ctx->arena, local, ctx->source),
            .module_path = path,
            .member = cbm_node_text(ctx->arena, member, ctx->source),
            .kind = CBM_IMPORT_KIND_REQUIRE_MEMBER,
        };
        cbm_imports_push(&ctx->result->imports, ctx->arena, imp);
    }
}

/* Handle CommonJS `require("path")` call_expression nodes.  The local name
 * is derived from the enclosing variable_declarator / assignment when
 * possible (so `const foo = require('./foo')` emits local_name="foo"),
 * otherwise falls back to the last path component. */
static bool process_commonjs_require(CBMExtractCtx *ctx, TSNode call) {
    CBMArena *a = ctx->arena;
    if (ts_node_child_count(call) < MIN_WOLFRAM_CHILDREN) {
        return false;
    }
    /* Callee must be the identifier "require". */
    TSNode fn = ts_node_child_by_field_name(call, TS_FIELD("function"));
    if (ts_node_is_null(fn)) {
        fn = ts_node_child(call, 0);
    }
    if (ts_node_is_null(fn)) {
        return false;
    }
    const char *fn_kind = ts_node_type(fn);
    if (strcmp(fn_kind, "identifier") != 0) {
        return false;
    }
    char *fn_name = cbm_node_text(a, fn, ctx->source);
    if (!fn_name || strcmp(fn_name, "require") != 0) {
        return false;
    }

    /* First string literal child of the argument list is the module path. */
    TSNode args = ts_node_child_by_field_name(call, TS_FIELD("arguments"));
    if (ts_node_is_null(args)) {
        return false;
    }
    uint32_t argc = ts_node_named_child_count(args);
    char *path = NULL;
    for (uint32_t i = 0; i < argc; i++) {
        TSNode arg = ts_node_named_child(args, i);
        const char *ak = ts_node_type(arg);
        if (strcmp(ak, "string") == 0 || strcmp(ak, "string_literal") == 0 ||
            strcmp(ak, "template_string") == 0) {
            path = strip_quotes(a, cbm_node_text(a, arg, ctx->source));
            break;
        }
    }
    if (!path || !path[0]) {
        return false;
    }

    /* Infer local name from enclosing variable_declarator.  Tree-sitter's JS
     * grammar wraps `const foo = require(..)` as
     *   lexical_declaration → variable_declarator { name: identifier, value: call } */
    const char *local_name = NULL;
    TSNode parent = ts_node_parent(call);
    if (!ts_node_is_null(parent) && strcmp(ts_node_type(parent), "variable_declarator") == 0) {
        TSNode name_node = ts_node_child_by_field_name(parent, TS_FIELD("name"));
        if (!ts_node_is_null(name_node) && strcmp(ts_node_type(name_node), "identifier") == 0) {
            local_name = cbm_node_text(a, name_node, ctx->source);
        }
    }
    /* No declarator binds the module (`require('x').y`, a destructuring, a
     * lazy assignment or a bare side-effect require): the path's last segment
     * stands in. It is still a real binding when the statement binds exactly
     * that name (#1128). */
    bool synthesized = local_name == NULL;
    if (synthesized) {
        local_name = path_last(a, path);
        const char *bound = commonjs_require_bound_name(ctx, parent);
        synthesized = !(bound && local_name && strcmp(bound, local_name) == 0);
    }

    CBMImport imp = {
        .local_name = local_name, .module_path = path, .local_name_synthesized = synthesized};
    cbm_imports_push(&ctx->result->imports, a, imp);
    if (!ts_node_is_null(parent) && cbm_cjs_flat_require_pattern(parent, ctx->source)) {
        push_commonjs_pattern_imports(ctx, ts_node_child_by_field_name(parent, TS_FIELD("name")),
                                      path);
    }
    return true;
}

/* Re-export: `export { x } from './mod'` / `export * from './mod'`. It carries
 * a `source` string just like an import and creates the same module
 * dependency, one row per exported name. A re-export binds no local name in
 * this file (local_name_synthesized), so no reader treats it as a binding. */
static void process_es_export_statement(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    TSNode src = ts_node_child_by_field_name(node, TS_FIELD("source"));
    if (ts_node_is_null(src)) {
        return;
    }
    char *path = strip_quotes(a, cbm_node_text(a, src, ctx->source));
    if (!path || !path[0]) {
        return;
    }
    uint32_t nc = ts_node_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_child(node, i);
        const char *kind = ts_node_type(child);
        if (strcmp(kind, "export_clause") == 0) {
            uint32_t sc = ts_node_child_count(child);
            for (uint32_t j = 0; j < sc; j++) {
                TSNode spec = ts_node_child(child, j);
                if (strcmp(ts_node_type(spec), "export_specifier") != 0) {
                    continue;
                }
                TSNode original = ts_node_child_by_field_name(spec, TS_FIELD("name"));
                TSNode alias = ts_node_child_by_field_name(spec, TS_FIELD("alias"));
                if (ts_node_is_null(original)) {
                    continue;
                }
                const char *member = cbm_node_text(a, original, ctx->source);
                const char *exported =
                    ts_node_is_null(alias) ? member : cbm_node_text(a, alias, ctx->source);
                CBMImport imp = {.local_name = exported,
                                 .module_path = path,
                                 .member = member,
                                 .local_name_synthesized = true,
                                 .reexport = CBM_REEXPORT_NAMED};
                cbm_imports_push(&ctx->result->imports, a, imp);
            }
            return;
        }
        if (strcmp(kind, "*") == 0) {
            CBMImport imp = {.local_name = "*",
                             .module_path = path,
                             .local_name_synthesized = true,
                             .reexport = CBM_REEXPORT_STAR};
            cbm_imports_push(&ctx->result->imports, a, imp);
            return;
        }
        if (strcmp(kind, "namespace_export") == 0) {
            /* `export * as ns from './m'` (the `*` sits inside this node):
             * one name, `ns`, so the module dependency stays and no name of
             * the module is re-exported. `ns` may be a string name. */
            TSNode name = ts_node_named_child(child, 0);
            for (uint32_t j = SKIP_ONE;
                 !ts_node_is_null(name) && strcmp(ts_node_type(name), "comment") == 0; j++) {
                name = ts_node_named_child(child, j);
            }
            const char *ns =
                ts_node_is_null(name) ? NULL : strip_quotes(a, cbm_node_text(a, name, ctx->source));
            if (ns && ns[0]) {
                CBMImport imp = {.local_name = ns,
                                 .module_path = path,
                                 .local_name_synthesized = true,
                                 .reexport = CBM_REEXPORT_NAMESPACE};
                cbm_imports_push(&ctx->result->imports, a, imp);
            }
            return;
        }
    }
}

static void walk_es_imports(CBMExtractCtx *ctx, TSNode root) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, root);

    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *kind = ts_node_type(node);
        bool push_children = true;

        if (strcmp(kind, "import_statement") == 0) {
            if (process_es_import_statement(ctx, node)) {
                push_children = false;
            }
        } else if (strcmp(kind, "export_statement") == 0) {
            process_es_export_statement(ctx, node);
        } else if (strcmp(kind, "call_expression") == 0) {
            /* CommonJS require() — only consume the node if we recognized
             * it as a require call; otherwise keep traversing the children. */
            if (process_commonjs_require(ctx, node)) {
                push_children = false;
            }
        }

        if (push_children) {
            ts_nstack_push_children(&stack, node);
        }
    }
}

static void parse_es_imports(CBMExtractCtx *ctx) {
    walk_es_imports(ctx, ctx->root);
}

// --- Java imports ---
// import_declaration -> scoped_identifier [ "." asterisk ]
//
// A single-type import (`import a.b.C;`) binds its last segment. An on-demand
// import (`import a.b.*;`, and `import static a.b.C.*;` over a type's static
// members) binds no name: it opens every name of the package or type, so it
// is recorded under the local name "*" with the package or type as its path
// (the open-import key of the declared-type step, type_scope.h).

static void parse_java_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;

    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(node), "import_declaration") != 0) {
            continue;
        }

        // The full import path (skip "import" and "static" keywords), and
        // whether an asterisk follows it.
        char *path = NULL;
        bool on_demand = false;
        uint32_t nc = ts_node_child_count(node);
        for (uint32_t j = 0; j < nc; j++) {
            TSNode child = ts_node_child(node, j);
            const char *ck = ts_node_type(child);
            if (!path && (strcmp(ck, "scoped_identifier") == 0 || strcmp(ck, "identifier") == 0)) {
                path = cbm_node_text(a, child, ctx->source);
            } else if (path && strcmp(ck, "asterisk") == 0) {
                on_demand = true;
            }
        }
        if (path && path[0]) {
            CBMImport imp = {.local_name =
                                 on_demand ? cbm_arena_strdup(a, "*") : path_last(a, path),
                             .module_path = path};
            cbm_imports_push(&ctx->result->imports, a, imp);
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- Rust imports ---
// use_declaration -> use_list or scoped_use_list

static TSNode rust_import_field(TSNode node, const char *field) {
    return ts_node_child_by_field_name(node, field, (uint32_t)strlen(field));
}

static char *rust_import_node_text_compact(CBMArena *a, TSNode node, const char *source) {
    if (ts_node_is_null(node)) {
        return NULL;
    }
    uint32_t start = ts_node_start_byte(node);
    uint32_t end = ts_node_end_byte(node);
    if (end <= start) {
        return cbm_arena_strdup(a, "");
    }
    char *out = (char *)cbm_arena_alloc(a, (size_t)(end - start) + SKIP_ONE);
    if (!out) {
        return NULL;
    }
    size_t w = 0;
    for (uint32_t i = start; i < end; i++) {
        if (!isspace((unsigned char)source[i])) {
            out[w++] = source[i];
        }
    }
    out[w] = '\0';
    return out;
}

static char *rust_import_join(CBMArena *a, const char *prefix, const char *suffix) {
    if (!prefix || !prefix[0]) {
        return cbm_arena_strdup(a, suffix ? suffix : "");
    }
    if (!suffix || !suffix[0]) {
        return cbm_arena_strdup(a, prefix);
    }
    return cbm_arena_sprintf(a, "%s::%s", prefix, suffix);
}

static bool rust_import_exists(const CBMImportArray *imports, const char *local,
                               const char *module_path) {
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (imp->local_name && imp->module_path && strcmp(imp->local_name, local) == 0 &&
            strcmp(imp->module_path, module_path) == 0) {
            return true;
        }
    }
    return false;
}

static void rust_import_push(CBMExtractCtx *ctx, const char *full, const char *alias) {
    static const char self_suffix[] = "::self";
    CBMArena *a = ctx->arena;
    if (!full || !full[0]) {
        return;
    }

    const char *module_path = full;
    size_t len = strlen(full);
    size_t self_len = sizeof(self_suffix) - SKIP_ONE;
    if (len > self_len && strcmp(full + len - self_len, self_suffix) == 0) {
        module_path = cbm_arena_strndup(a, full, len - self_len);
    }

    const char *local = alias && alias[0] ? alias : path_last(a, module_path);
    if (!local || !local[0]) {
        return;
    }
    bool keyword =
        strcmp(local, "crate") == 0 || strcmp(local, "super") == 0 || strcmp(local, "self") == 0;
    if (keyword && (!alias || !alias[0])) {
        return;
    }
    if (rust_import_exists(&ctx->result->imports, local, module_path)) {
        return;
    }

    CBMImport imp = {.local_name = local, .module_path = module_path};
    cbm_imports_push(&ctx->result->imports, a, imp);
}

static void rust_import_walk(CBMExtractCtx *ctx, TSNode node, const char *prefix) {
    if (ts_node_is_null(node)) {
        return;
    }

    CBMArena *a = ctx->arena;
    const char *kind = ts_node_type(node);
    if (strcmp(kind, "use_list") == 0) {
        uint32_t count = ts_node_named_child_count(node);
        for (uint32_t i = 0; i < count; i++) {
            rust_import_walk(ctx, ts_node_named_child(node, i), prefix);
        }
        return;
    }
    if (strcmp(kind, "scoped_use_list") == 0) {
        char *path = rust_import_node_text_compact(a, rust_import_field(node, "path"), ctx->source);
        char *next_prefix = rust_import_join(a, prefix, path);
        rust_import_walk(ctx, rust_import_field(node, "list"), next_prefix);
        return;
    }
    if (strcmp(kind, "use_as_clause") == 0) {
        char *path = rust_import_node_text_compact(a, rust_import_field(node, "path"), ctx->source);
        char *alias =
            rust_import_node_text_compact(a, rust_import_field(node, "alias"), ctx->source);
        char *full = rust_import_join(a, prefix, path);
        rust_import_push(ctx, full, alias);
        return;
    }
    if (strcmp(kind, "use_wildcard") == 0) {
        TSNode inner =
            ts_node_named_child_count(node) > 0 ? ts_node_named_child(node, 0) : (TSNode){0};
        char *path = rust_import_node_text_compact(a, inner, ctx->source);
        char *base = rust_import_join(a, prefix, path);
        char *full =
            base && base[0] ? cbm_arena_sprintf(a, "%s::*", base) : cbm_arena_strdup(a, "*");
        rust_import_push(ctx, full, NULL);
        return;
    }
    if (strcmp(kind, "line_comment") == 0 || strcmp(kind, "block_comment") == 0) {
        return;
    }

    char *path = rust_import_node_text_compact(a, node, ctx->source);
    char *full = rust_import_join(a, prefix, path);
    rust_import_push(ctx, full, NULL);
}

static void parse_rust_imports(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(node), "use_declaration") != 0) {
            continue;
        }

        rust_import_walk(ctx, rust_import_field(node, "argument"), "");
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- C/C++ imports ---
// preproc_include -> path or string_literal

// Find the path node inside a preproc_include/preproc_import node.
static TSNode find_include_path_node(TSNode node) {
    TSNode path_node = ts_node_child_by_field_name(node, TS_FIELD("path"));
    if (ts_node_is_null(path_node)) {
        uint32_t nc = ts_node_child_count(node);
        for (uint32_t j = 0; j < nc; j++) {
            TSNode c = ts_node_child(node, j);
            const char *ck = ts_node_type(c);
            if (strcmp(ck, "string_literal") == 0 || strcmp(ck, "system_lib_string") == 0) {
                return c;
            }
        }
    }
    return path_node;
}

// Strip angle brackets from a system include path (<stdio.h> → stdio.h).
static char *strip_angle_brackets(CBMArena *a, char *path) {
    if (path && path[0] == '<') {
        size_t len = strlen(path);
        if (len > SKIP_ONE && path[len - SKIP_ONE] == '>') {
            return cbm_arena_strndup(a, path + SKIP_ONE, len - PAIR_LEN);
        }
    }
    return path;
}

/* Node kinds that only group file-level items: the branches of `#if` /
 * `#ifdef` (an include guard is one) and the body of `extern "C" { ... }`. */
static bool is_c_include_container(const char *kind) {
    return strcmp(kind, "preproc_if") == 0 || strcmp(kind, "preproc_ifdef") == 0 ||
           strcmp(kind, "preproc_else") == 0 || strcmp(kind, "preproc_elif") == 0 ||
           strcmp(kind, "preproc_elifdef") == 0 || strcmp(kind, "linkage_specification") == 0 ||
           strcmp(kind, "declaration_list") == 0;
}

/* Collect the includes among `parent`'s children, descending into
 * preprocessor branches: every header keeps its includes inside its include
 * guard, so the top level alone gave a guarded header no imports at all. */
static void parse_c_imports_in(CBMExtractCtx *ctx, TSNode parent, int depth) {
    CBMArena *a = ctx->arena;

    TSTreeCursor cursor = ts_tree_cursor_new(parent);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        if (strcmp(kind, "preproc_include") != 0 && strcmp(kind, "preproc_import") != 0) {
            if (depth < C_INCLUDE_NEST_LIMIT && is_c_include_container(kind)) {
                parse_c_imports_in(ctx, node, depth + SKIP_ONE);
            }
            continue;
        }

        TSNode path_node = find_include_path_node(node);
        if (ts_node_is_null(path_node)) {
            continue;
        }

        char *path = strip_quotes(a, cbm_node_text(a, path_node, ctx->source));
        path = strip_angle_brackets(a, path);
        if (!path || !path[0]) {
            continue;
        }

        CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
        cbm_imports_push(&ctx->result->imports, a, imp);
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

static void parse_c_imports(CBMExtractCtx *ctx) {
    parse_c_imports_in(ctx, ctx->root, 0);
}

// --- Ruby imports ---
// call nodes: require("X"), require_relative("X")

// Check if a Ruby call node is a require/require_relative, return method name or NULL.
static const char *ruby_require_method(CBMArena *a, TSNode node, const char *source) {
    TSNode method = ts_node_child_by_field_name(node, TS_FIELD("method"));
    if (ts_node_is_null(method) && ts_node_child_count(node) > 0) {
        method = ts_node_child(node, 0);
    }
    if (ts_node_is_null(method)) {
        return NULL;
    }
    char *name = cbm_node_text(a, method, source);
    if (!name || (strcmp(name, "require") != 0 && strcmp(name, "require_relative") != 0)) {
        return NULL;
    }
    return name;
}

// Extract string argument from a Ruby require/require_relative call.
static char *extract_ruby_require_arg(CBMArena *a, TSNode node, const char *source) {
    TSNode args = ts_node_child_by_field_name(node, TS_FIELD("arguments"));
    if (ts_node_is_null(args)) {
        if (ts_node_child_count(node) > SECOND_IDX) {
            args = ts_node_child(node, SECOND_IDX);
        }
    }
    if (ts_node_is_null(args)) {
        return NULL;
    }

    uint32_t ac = ts_node_child_count(args);
    for (uint32_t j = 0; j < ac; j++) {
        TSNode c = ts_node_child(args, j);
        const char *ck = ts_node_type(c);
        if (strcmp(ck, "string") == 0 || strcmp(ck, "string_literal") == 0) {
            return strip_quotes(a, cbm_node_text(a, c, source));
        }
    }
    return strip_quotes(a, cbm_node_text(a, args, source));
}

static void parse_ruby_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;

    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        if (strcmp(kind, "call") != 0 && strcmp(kind, "command_call") != 0) {
            continue;
        }

        if (!ruby_require_method(a, node, ctx->source)) {
            continue;
        }

        char *arg_text = extract_ruby_require_arg(a, node, ctx->source);
        if (!arg_text || !arg_text[0]) {
            continue;
        }

        CBMImport imp = {.local_name = path_last(a, arg_text), .module_path = arg_text};
        cbm_imports_push(&ctx->result->imports, a, imp);
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- Lua imports ---
// function_call: require("X")

static void parse_lua_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;

    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        // Lua: local X = require("Y") → assignment_statement or variable_declaration
        // containing function_call(require, "Y")
        char *text = cbm_node_text(a, node, ctx->source);
        if (!text) {
            continue;
        }
        if (strstr(text, "require") == NULL) {
            continue;
        }

        // Simple extraction: find require("...") pattern in node text
        const char *req = strstr(text, "require");
        if (!req) {
            continue;
        }

        // Find the string argument
        const char *open = strchr(req, '(');
        if (!open) {
            open = strchr(req, '"');
        }
        if (!open) {
            open = strchr(req, '\'');
        }
        if (!open) {
            continue;
        }

        const char *q1 = strchr(open, '"');
        const char *q2 = strchr(open, '\'');
        if (!q1 && !q2) {
            continue;
        }
        const char *start = q1 && (!q2 || q1 < q2) ? q1 : q2;
        char delim = *start;
        start++;
        const char *end = strchr(start, delim);
        if (!end) {
            continue;
        }

        char *mod = cbm_arena_strndup(a, start, (size_t)(end - start));
        CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
        cbm_imports_push(&ctx->result->imports, a, imp);
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- R imports: library()/require()/source() + box::use() (#218) ---

// Emit an IMPORTS edge for a module path string (strips a trailing [symbols]
// list and surrounding quotes; uses the last path segment as the local name).
static void r_push_import(CBMExtractCtx *ctx, const char *raw) {
    CBMArena *a = ctx->arena;
    if (!raw || !raw[0]) {
        return;
    }
    char *mod = strip_quotes(a, raw);
    // box::use specs look like "shiny[moduleServer, NS]" or
    // "app/logic/validation[validate_input]" — the module path is the part
    // before the '[' symbol list.
    char *bracket = strchr(mod, '[');
    if (bracket) {
        *bracket = '\0';
    }
    // Trim trailing whitespace left by truncation.
    size_t len = strlen(mod);
    while (len > 0 && (mod[len - SKIP_ONE] == ' ' || mod[len - SKIP_ONE] == '\t' ||
                       mod[len - SKIP_ONE] == '\n')) {
        mod[--len] = '\0';
    }
    if (mod[0] == '\0') {
        return;
    }
    CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
    cbm_imports_push(&ctx->result->imports, a, imp);
}

// Recursively scan R for import-producing calls.
static void r_collect_imports(CBMExtractCtx *ctx, TSNode node) { // NOLINT(misc-no-recursion)
    if (strcmp(ts_node_type(node), "call") == 0) {
        TSNode fn = ts_node_child_by_field_name(node, TS_FIELD("function"));
        TSNode args = ts_node_child_by_field_name(node, TS_FIELD("arguments"));
        if (!ts_node_is_null(fn) && !ts_node_is_null(args)) {
            const char *ft = ts_node_type(fn);
            if (strcmp(ft, "namespace_operator") == 0) {
                // box::use(mod[syms], pkg/path[syms], ...) — one IMPORTS per arg.
                TSNode lhs = ts_node_child_by_field_name(fn, TS_FIELD("lhs"));
                TSNode rhs = ts_node_child_by_field_name(fn, TS_FIELD("rhs"));
                char *lt =
                    ts_node_is_null(lhs) ? NULL : cbm_node_text(ctx->arena, lhs, ctx->source);
                char *rt =
                    ts_node_is_null(rhs) ? NULL : cbm_node_text(ctx->arena, rhs, ctx->source);
                if (lt && rt && strcmp(lt, "box") == 0 && strcmp(rt, "use") == 0) {
                    uint32_t na = ts_node_named_child_count(args);
                    for (uint32_t i = 0; i < na; i++) {
                        TSNode arg = ts_node_named_child(args, i);
                        if (strcmp(ts_node_type(arg), "argument") != 0) {
                            continue;
                        }
                        TSNode val = ts_node_child_by_field_name(arg, TS_FIELD("value"));
                        if (!ts_node_is_null(val)) {
                            r_push_import(ctx, cbm_node_text(ctx->arena, val, ctx->source));
                        }
                    }
                }
            } else if (strcmp(ft, "identifier") == 0) {
                // library(pkg) / require(pkg) / requireNamespace("pkg") /
                // loadNamespace("pkg") / source("file.R") — first arg is the module.
                char *fname = cbm_node_text(ctx->arena, fn, ctx->source);
                if (fname &&
                    (strcmp(fname, "library") == 0 || strcmp(fname, "require") == 0 ||
                     strcmp(fname, "requireNamespace") == 0 ||
                     strcmp(fname, "loadNamespace") == 0 || strcmp(fname, "source") == 0)) {
                    uint32_t na = ts_node_named_child_count(args);
                    for (uint32_t i = 0; i < na; i++) {
                        TSNode arg = ts_node_named_child(args, i);
                        if (strcmp(ts_node_type(arg), "argument") != 0) {
                            continue;
                        }
                        TSNode val = ts_node_child_by_field_name(arg, TS_FIELD("value"));
                        if (!ts_node_is_null(val)) {
                            r_push_import(ctx, cbm_node_text(ctx->arena, val, ctx->source));
                        }
                        break; // first positional argument only
                    }
                }
            }
        }
    }
    uint32_t n = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < n; i++) {
        r_collect_imports(ctx, ts_node_named_child(node, i));
    }
}

static void parse_r_imports(CBMExtractCtx *ctx) {
    r_collect_imports(ctx, ctx->root);
}

// --- Generic import parsing for languages with simple import_declaration ---

// Try known field names (path/source/module/name) to extract import path.
static bool try_generic_path_fields(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    static const char *path_fields[] = {"path", "source", "module", "name", NULL};
    for (const char **f = path_fields; *f; f++) {
        TSNode path_node = ts_node_child_by_field_name(node, *f, (uint32_t)strlen(*f));
        if (!ts_node_is_null(path_node)) {
            char *path = strip_quotes(a, cbm_node_text(a, path_node, ctx->source));
            if (path && path[0]) {
                CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
                cbm_imports_push(&ctx->result->imports, a, imp);
            }
            return true;
        }
    }
    return false;
}

// Fallback: extract import path from full node text, stripping keyword and semicolon.
static void generic_import_from_text(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    char *text = cbm_node_text(a, node, ctx->source);
    if (!text || !text[0]) {
        return;
    }
    char *space = strchr(text, ' ');
    if (space) {
        text = space + SKIP_ONE;
    }
    size_t len = strlen(text);
    if (len > 0 && text[len - SKIP_ONE] == ';') {
        text[len - SKIP_ONE] = '\0';
    }
    /* Strip surrounding quotes (Pony `use "util"`, func `#include "utils.fc"`)
     * so the module path is a clean filename the resolver can match. */
    text = strip_quotes(a, text);
    if (text && text[0]) {
        CBMImport imp = {.local_name = path_last(a, text), .module_path = text};
        cbm_imports_push(&ctx->result->imports, a, imp);
    }
}

static void parse_generic_imports(CBMExtractCtx *ctx, const char *node_type) {
    /* Use TSTreeCursor for O(1)-per-step sibling traversal. */
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(node), node_type) != 0) {
            continue;
        }

        if (ctx->language == CBM_LANG_SWIFT) {
            /* Attributes and scoped import kinds precede the actual module path. */
            TSNode identifier = cbm_find_child_by_kind(node, "identifier");
            const char *path = ts_node_is_null(identifier)
                                   ? NULL
                                   : cbm_node_text(ctx->arena, identifier, ctx->source);
            if (path && path[0]) {
                CBMImport imp = {.local_name = path_last(ctx->arena, path), .module_path = path};
                cbm_imports_push(&ctx->result->imports, ctx->arena, imp);
            }
            continue;
        }
        if (!try_generic_path_fields(ctx, node)) {
            generic_import_from_text(ctx, node);
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- Perl imports ---

/* `require My::Other` and `require 'My/Other.pm'`: a module or file known from
 * the text. `require $class`, an interpolated string and `require 5.010` are
 * none. */
static void perl_require_import(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    if (ts_node_named_child_count(node) == 0) {
        return;
    }
    TSNode arg = ts_node_named_child(node, 0);
    const char *kind = ts_node_type(arg);
    bool quoted = strstr(kind, "string_literal") != NULL;
    if (!quoted && strcmp(kind, "bareword") != 0) {
        return;
    }
    char *path = strip_quotes(a, cbm_node_text(a, arg, ctx->source));
    if (!path || !path[0] || (quoted && strpbrk(path, "$@\\"))) {
        return;
    }
    /* The name bound is the module's last part: Other for My/Other.pm. */
    const char *slash = strrchr(path, '/');
    char *local = cbm_arena_strdup(a, slash ? slash + SKIP_ONE : path_last(a, path));
    char *dot = quoted && local ? strrchr(local, '.') : NULL;
    if (dot && dot != local) {
        *dot = '\0';
    }
    CBMImport imp = {.local_name = local, .module_path = path};
    cbm_imports_push(&ctx->result->imports, a, imp);
}

/* `use` and `require`, at any depth: `package Foo { use Bar; }`, a `require`
 * in a sub or behind a condition. */
static void parse_perl_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *kind = ts_node_type(node);
        if (strcmp(kind, "use_statement") == 0) {
            if (!try_generic_path_fields(ctx, node)) {
                generic_import_from_text(ctx, node);
            }
            continue;
        }
        if (strcmp(kind, "require_expression") == 0) {
            perl_require_import(ctx, node);
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Scala imports ---

static char *scala_trim_span(CBMArena *a, const char *start, const char *end) {
    while (start < end && isspace((unsigned char)*start)) {
        start++;
    }
    while (end > start && isspace((unsigned char)end[-1])) {
        end--;
    }
    return cbm_arena_strndup(a, start, (size_t)(end - start));
}

/* One import statement being read: its start byte, and for a selector group
 * the names it hides from its wildcard (`{A => _, B => C, _}` hides A and B). */
typedef struct {
    uint32_t start_byte;
    const char **hidden;
    int hidden_count;
    int hidden_cap;
} scala_import_stmt_t;

static void scala_emit_import_vis(CBMExtractCtx *ctx, const scala_import_stmt_t *st,
                                  const char *path, const char *local, uint8_t vis) {
    if (!path || !path[0] || !local || !local[0]) {
        return;
    }
    CBMImport imp = {.local_name = cbm_arena_strdup(ctx->arena, local),
                     .module_path = cbm_arena_strdup(ctx->arena, path),
                     .start_byte = st ? st->start_byte : 0,
                     .vis = vis};
    if (vis == CBM_VIS_OPEN && st && st->hidden_count > 0) {
        imp.hidden = st->hidden;
        imp.hidden_count = st->hidden_count;
    }
    cbm_imports_push(&ctx->result->imports, ctx->arena, imp);
}

static void scala_emit_import(CBMExtractCtx *ctx, const scala_import_stmt_t *st, const char *path,
                              const char *local) {
    uint8_t vis = strcmp(local ? local : "", "*") == 0 ? CBM_VIS_OPEN : CBM_VIS_NAMED;
    scala_emit_import_vis(ctx, st, path, local, vis);
}

static void scala_hide(CBMExtractCtx *ctx, scala_import_stmt_t *st, const char *name) {
    if (!st || !name || !name[0]) {
        return;
    }
    if (st->hidden_count >= st->hidden_cap) {
        int ncap = st->hidden_cap ? st->hidden_cap * 2 : 4;
        const char **nh = cbm_arena_alloc(ctx->arena, (size_t)ncap * sizeof(*nh));
        if (!nh) {
            return;
        }
        if (st->hidden_count) {
            memcpy(nh, st->hidden, (size_t)st->hidden_count * sizeof(*nh));
        }
        st->hidden = nh;
        st->hidden_cap = ncap;
    }
    st->hidden[st->hidden_count++] = name;
}

/* A selector's name and local name, split at its rename (`A => B`, `A as B`);
 * false for an empty one. */
static bool scala_split_selector(CBMExtractCtx *ctx, char *selector, char **name, char **local) {
    char *rename = strstr(selector, "=>");
    size_t op_len = 2;
    if (!rename) {
        rename = strstr(selector, " as ");
        op_len = 4;
    }
    *name = selector;
    *local = selector;
    if (rename) {
        *local = scala_trim_span(ctx->arena, rename + op_len, selector + strlen(selector));
        *name = scala_trim_span(ctx->arena, selector, rename);
    }
    return (*name)[0] && (*local)[0];
}

static bool scala_given_selector(const char *selector) {
    return strncmp(selector, "given", 5) == 0 &&
           (selector[5] == '\0' || isspace((unsigned char)selector[5]));
}

/* First pass over a selector group: what it hides from its wildcard. */
static void scala_collect_hidden(CBMExtractCtx *ctx, scala_import_stmt_t *st, const char *start,
                                 const char *end) {
    char *selector = scala_trim_span(ctx->arena, start, end);
    char *name = NULL;
    char *local = NULL;
    if (!selector || !selector[0] || scala_given_selector(selector) || strcmp(selector, "*") == 0 ||
        strcmp(selector, "_") == 0 || !scala_split_selector(ctx, selector, &name, &local) ||
        name == local) {
        return;
    }
    scala_hide(ctx, st, name); /* renamed or hidden: not brought by the wildcard */
}

static void scala_parse_selector(CBMExtractCtx *ctx, const scala_import_stmt_t *st,
                                 const char *prefix, const char *start, const char *end) {
    char *selector = scala_trim_span(ctx->arena, start, end);
    if (!selector || !selector[0] || scala_given_selector(selector)) {
        return;
    }
    if (strcmp(selector, "*") == 0 || strcmp(selector, "_") == 0) {
        scala_emit_import(ctx, st, prefix, "*");
        return;
    }

    char *rename = strstr(selector, "=>");
    size_t op_len = 2;
    if (!rename) {
        rename = strstr(selector, " as ");
        op_len = 4;
    }
    char *name = selector;
    char *local = selector;
    if (rename) {
        local = scala_trim_span(ctx->arena, rename + op_len, selector + strlen(selector));
        name = scala_trim_span(ctx->arena, selector, rename);
        if (strcmp(local, "_") == 0 || strcmp(local, "*") == 0) {
            return; // Scala 2 hidden selector: `Name => _`
        }
    }
    if (!name[0] || !local[0]) {
        return;
    }
    const char *path =
        prefix && prefix[0] ? cbm_arena_sprintf(ctx->arena, "%s.%s", prefix, name) : name;
    scala_emit_import(ctx, st, path, local);
}

static void scala_parse_import_expr(CBMExtractCtx *ctx, uint32_t start_byte, const char *start,
                                    const char *end) {
    char *expr = scala_trim_span(ctx->arena, start, end);
    if (!expr || !expr[0]) {
        return;
    }
    scala_import_stmt_t st = {.start_byte = start_byte};
    char *open = strchr(expr, '{');
    char *close = strrchr(expr, '}');
    if (open && close && close > open) {
        char *prefix = scala_trim_span(ctx->arena, expr, open);
        size_t plen = strlen(prefix);
        while (plen > 0 && (prefix[plen - 1] == '.' || isspace((unsigned char)prefix[plen - 1]))) {
            prefix[--plen] = '\0';
        }
        for (int pass = 0; pass < 2; pass++) { /* what the group hides, then its rows */
            const char *part = open + 1;
            for (const char *p = part;; p++) {
                if (p == close || *p == ',') {
                    if (pass == 0) {
                        scala_collect_hidden(ctx, &st, part, p);
                    } else {
                        scala_parse_selector(ctx, &st, prefix, part, p);
                    }
                    if (p == close) {
                        break;
                    }
                    part = p + 1;
                }
            }
        }
        return;
    }

    char *rename = strstr(expr, " as ");
    if (rename) {
        char *path = scala_trim_span(ctx->arena, expr, rename);
        char *local = scala_trim_span(ctx->arena, rename + 4, expr + strlen(expr));
        scala_emit_import(ctx, &st, path, local);
        return;
    }
    size_t len = strlen(expr);
    if ((len > 2 && strcmp(expr + len - 2, ".*") == 0) ||
        (len > 2 && strcmp(expr + len - 2, "._") == 0)) {
        expr[len - 2] = '\0';
        scala_emit_import(ctx, &st, expr, "*");
        return;
    }
    if (len > 6 && strcmp(expr + len - 6, ".given") == 0) {
        expr[len - 6] = '\0';
        /* givens only: which names it binds is not read here */
        scala_emit_import_vis(ctx, &st, expr, "*", CBM_VIS_DEFAULT);
        return;
    }
    scala_emit_import(ctx, &st, expr, path_last(ctx->arena, expr));
}

static void parse_scala_imports(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(node), "import_declaration") != 0) {
            continue;
        }
        char *text = cbm_node_text(ctx->arena, node, ctx->source);
        if (!text || strncmp(text, "import", 6) != 0) {
            continue;
        }
        const char *part = text + 6;
        int brace_depth = 0;
        for (const char *p = part;; p++) {
            if (*p == '{') {
                brace_depth++;
            } else if (*p == '}') {
                brace_depth--;
            }
            if (*p == '\0' || (*p == ',' && brace_depth == 0)) {
                scala_parse_import_expr(ctx, ts_node_start_byte(node), part, p);
                if (*p == '\0') {
                    break;
                }
                part = p + 1;
            }
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- Kotlin imports ---
// tree-sitter-kotlin nests imports: source_file -> import_list -> import_header*.
// parse_generic_imports only scans the DIRECT children of root, and "import" is
// the keyword token (anon_sym_import), not a statement node — so a generic
// match on "import" finds nothing.  Descend into import_list (and accept a bare
// import_header for grammar variants) and reuse the generic path extractors.
//
// The header's text runs to the end of the line, comments included
// (`import a.B // why`): they go, and a run of blanks (`a.B   as  C`) is one.
// An alias (`import a.B as C`) binds C to the path a.B.
static void extract_one_import_header(CBMExtractCtx *ctx, TSNode header) {
    if (try_generic_path_fields(ctx, header)) {
        return;
    }
    char *text = cbm_node_text(ctx->arena, header, ctx->source);
    size_t n = 0;
    for (const char *p = text; p && *p && strncmp(p, "//", 2) != 0; p++) {
        const char *close = strncmp(p, "/*", 2) == 0 ? strstr(p + 2, "*/") : NULL;
        bool blank = close || isspace((unsigned char)*p);
        if (!blank) {
            text[n++] = *p;
        } else if (n > 0 && text[n - 1] != ' ') {
            text[n++] = ' ';
        }
        p = close ? close + 1 : p;
    }
    while (n > 0 && (text[n - 1] == ' ' || text[n - 1] == ';')) {
        n--;
    }
    if (n > strlen("import ") && strncmp(text, "import ", strlen("import ")) == 0) {
        text[n] = '\0';
        text += strlen("import ");
        char *as = strstr(text, " as ");
        const char *local = as ? as + strlen(" as ") : NULL;
        if (as) {
            *as = '\0';
        }
        CBMImport imp = {.local_name = local ? local : path_last(ctx->arena, text),
                         .module_path = text};
        cbm_imports_push(&ctx->result->imports, ctx->arena, imp);
    }
}

static void parse_kotlin_imports(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        if (strcmp(kind, "import_header") == 0) {
            extract_one_import_header(ctx, node);
        } else if (strcmp(kind, "import_list") == 0) {
            uint32_t nc = ts_node_child_count(node);
            for (uint32_t j = 0; j < nc; j++) {
                TSNode child = ts_node_child(node, j);
                if (strcmp(ts_node_type(child), "import_header") == 0) {
                    extract_one_import_header(ctx, child);
                }
            }
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// Find the first descendant node of `type` (DFS, pre-order). Returns true and
// writes *out on the first match. Shared by the Dart/Zig import parsers, whose
// URI/string is nested several levels below the import node.
static bool find_first_descendant_of(TSNode node, const char *type, // NOLINT(misc-no-recursion)
                                     TSNode *out) {
    if (strcmp(ts_node_type(node), type) == 0) {
        *out = node;
        return true;
    }
    uint32_t n = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < n; i++) {
        if (find_first_descendant_of(ts_node_named_child(node, i), type, out)) {
            return true;
        }
    }
    return false;
}

// --- Dart imports ---
// tree-sitter-dart wraps each top-level import as `import_or_export`; the URI is
// a `string_literal` nested under library_import -> import_specification ->
// configurable_uri -> uri. The old dispatch matched "import_declaration" (which
// tree-sitter-dart never emits) -> 0 imports. Find the first string_literal under
// each import_or_export and strip its quotes.
static void parse_dart_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(node), "import_or_export") != 0) {
            continue;
        }
        TSNode uri = node;
        if (find_first_descendant_of(node, "string_literal", &uri)) {
            char *path = strip_quotes(a, cbm_node_text(a, uri, ctx->source));
            if (path && path[0]) {
                CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
                cbm_imports_push(&ctx->result->imports, a, imp);
            }
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- Haskell imports ---
// tree-sitter-haskell nests imports under an `imports` container (and/or lists
// `import` nodes); each `import` carries a `module` field. parse_generic_imports
// only scanned root children for "import", missing the container -> 0 imports.
// Descend into `imports` (and accept a root-level `import`) and reuse the generic
// path extractors, which pick up the "module" field.
//
// `import qualified Data.Map as M` binds M, not Map: the `alias` field is the
// local name of the module.
static void haskell_record_import(CBMExtractCtx *ctx, TSNode node) {
    TSNode module = ts_node_child_by_field_name(node, TS_FIELD("module"));
    TSNode alias = ts_node_child_by_field_name(node, TS_FIELD("alias"));
    if (ts_node_is_null(module) || ts_node_is_null(alias)) {
        extract_one_import_header(ctx, node);
        return;
    }
    char *path = cbm_node_text(ctx->arena, module, ctx->source);
    char *local = cbm_node_text(ctx->arena, alias, ctx->source);
    if (path && path[0] && local && local[0]) {
        CBMImport imp = {.local_name = local, .module_path = path};
        cbm_imports_push(&ctx->result->imports, ctx->arena, imp);
    }
}

static void parse_haskell_imports(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        if (strcmp(kind, "import") == 0) {
            haskell_record_import(ctx, node);
        } else if (strcmp(kind, "imports") == 0) {
            uint32_t nc = ts_node_child_count(node);
            for (uint32_t j = 0; j < nc; j++) {
                TSNode child = ts_node_child(node, j);
                if (strcmp(ts_node_type(child), "import") == 0) {
                    haskell_record_import(ctx, child);
                }
            }
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- Zig imports ---
// Zig imports are `const std = @import("std");` — a `builtin_function` (@import)
// nested inside a variable_declaration, NOT a root child. The old dispatch scanned
// root for "builtin_function" -> 0. DFS the whole tree for builtin_function nodes
// whose text starts with @import/@cImport and take their first string argument.
static void parse_zig_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "builtin_function") == 0) {
            char *bf = cbm_node_text(a, node, ctx->source);
            if (bf && (strncmp(bf, "@import", sizeof("@import") - 1) == 0 ||
                       strncmp(bf, "@cImport", sizeof("@cImport") - 1) == 0)) {
                TSNode str = node;
                if (find_first_descendant_of(node, "string", &str)) {
                    char *path = strip_quotes(a, cbm_node_text(a, str, ctx->source));
                    if (path && path[0]) {
                        CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
                        cbm_imports_push(&ctx->result->imports, a, imp);
                    }
                }
            }
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Wolfram imports ---
// get_top: << "package" (Get["file"])
// apply where first child is builtin_symbol "Needs" with string arg

// Handle Wolfram get_top: << "path" → import.
static void process_wolfram_get_top(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    uint32_t nc = ts_node_named_child_count(node);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_named_child(node, i);
        const char *ck = ts_node_type(child);
        if (strcmp(ck, "string") == 0 || strcmp(ck, "user_symbol") == 0) {
            char *text = cbm_node_text(a, child, ctx->source);
            if (text && text[0]) {
                char *path = strip_quotes(a, text);
                CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
                cbm_imports_push(&ctx->result->imports, a, imp);
            }
            break;
        }
    }
}

// Handle Wolfram Needs["package`"] — apply where head is builtin_symbol "Needs".
static void process_wolfram_needs(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    if (ts_node_named_child_count(node) < MIN_WOLFRAM_CHILDREN) {
        return;
    }
    TSNode head = ts_node_named_child(node, 0);
    if (strcmp(ts_node_type(head), "builtin_symbol") != 0) {
        return;
    }
    char *name = cbm_node_text(a, head, ctx->source);
    if (!name || strcmp(name, "Needs") != 0) {
        return;
    }
    TSNode arg = ts_node_named_child(node, SECOND_IDX);
    char *text = cbm_node_text(a, arg, ctx->source);
    if (text && text[0]) {
        char *path = strip_quotes(a, text);
        CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
        cbm_imports_push(&ctx->result->imports, a, imp);
    }
}

static void walk_wolfram_imports(CBMExtractCtx *ctx, TSNode root) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, root);

    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *kind = ts_node_type(node);

        if (strcmp(kind, "get_top") == 0) {
            process_wolfram_get_top(ctx, node);
        } else if (strcmp(kind, "apply") == 0) {
            process_wolfram_needs(ctx, node);
        }

        ts_nstack_push_children(&stack, node);
    }
}

static void parse_wolfram_imports(CBMExtractCtx *ctx) {
    walk_wolfram_imports(ctx, ctx->root);
}

// --- PHP imports ---
// tree-sitter-php models `use Foo\Bar;` as a `namespace_use_declaration`
// containing one or more `namespace_use_clause` nodes (each a qualified_name,
// optionally aliased via `as`).  Grouped `use Foo\{A, B};` uses a
// `namespace_use_group` with `namespace_use_group_clause` children.  The bare
// require/include forms remain `expression_statement`s and are still handled by
// the text fallback.  Take the first qualified_name/name descendant of each
// clause as the module path.
// `use function` / `use const` carry the keyword as an anonymous direct child
// of the declaration (flat form) or of the clause (grouped form
// `use A\{function f, const C, K}`). DEFAULT when neither is present.
static CBMImportKind php_use_kind(TSNode node) {
    uint32_t n = ts_node_child_count(node);
    for (uint32_t i = 0; i < n; i++) {
        TSNode c = ts_node_child(node, i);
        if (ts_node_is_named(c)) {
            continue;
        }
        const char *k = ts_node_type(c);
        if (strcmp(k, "function") == 0) {
            return CBM_IMPORT_KIND_FUNCTION;
        }
        if (strcmp(k, "const") == 0) {
            return CBM_IMPORT_KIND_CONST;
        }
    }
    return CBM_IMPORT_KIND_DEFAULT;
}

static void emit_php_use_clause(CBMExtractCtx *ctx, TSNode clause, const char *group_prefix,
                                CBMImportKind decl_kind) {
    CBMArena *a = ctx->arena;
    // The path node is the qualified_name / namespace_name / name child.
    TSNode path_node = clause;
    bool found = false;
    static const char *path_kinds[] = {"qualified_name", "namespace_name", "name", NULL};
    for (const char **k = path_kinds; *k && !found; k++) {
        if (find_first_descendant_of(clause, *k, &path_node)) {
            found = true;
        }
    }
    if (!found) {
        return;
    }
    char *path = cbm_node_text(a, path_node, ctx->source);
    if (!path || !path[0]) {
        return;
    }
    if (group_prefix && group_prefix[0]) {
        path = cbm_arena_sprintf(a, "%s\\%s", group_prefix, path);
    }
    // Alias: an `as` clause provides a trailing identifier (the second name).
    TSNode alias = ts_node_child_by_field_name(clause, TS_FIELD("alias"));
    const char *local =
        !ts_node_is_null(alias) ? cbm_node_text(a, alias, ctx->source) : path_last(a, path);
    CBMImportKind kind = decl_kind != CBM_IMPORT_KIND_DEFAULT ? decl_kind : php_use_kind(clause);
    CBMImport imp = {.local_name = local, .module_path = path, .kind = kind};
    cbm_imports_push(&ctx->result->imports, a, imp);
}

static void emit_php_use_decl(CBMExtractCtx *ctx, TSNode decl) {
    CBMArena *a = ctx->arena;
    const CBMImportKind decl_kind = php_use_kind(decl);
    // Grouped form: namespace_use_group with a leading prefix qualified_name.
    TSNode group = decl;
    if (find_first_descendant_of(decl, "namespace_use_group", &group)) {
        // The prefix is the qualified_name sibling preceding the group within decl.
        char *prefix = NULL;
        uint32_t dc = ts_node_named_child_count(decl);
        for (uint32_t i = 0; i < dc; i++) {
            TSNode c = ts_node_named_child(decl, i);
            const char *ck = ts_node_type(c);
            if (strcmp(ck, "qualified_name") == 0 || strcmp(ck, "namespace_name") == 0 ||
                strcmp(ck, "name") == 0) {
                prefix = cbm_node_text(a, c, ctx->source);
                break;
            }
        }
        uint32_t gc = ts_node_named_child_count(group);
        for (uint32_t i = 0; i < gc; i++) {
            TSNode clause = ts_node_named_child(group, i);
            const char *ck = ts_node_type(clause);
            if (strcmp(ck, "namespace_use_group_clause") == 0 ||
                strcmp(ck, "namespace_use_clause") == 0) {
                emit_php_use_clause(ctx, clause, prefix, decl_kind);
            }
        }
        return;
    }
    // Flat form: one or more namespace_use_clause children.
    uint32_t dc = ts_node_named_child_count(decl);
    bool any = false;
    for (uint32_t i = 0; i < dc; i++) {
        TSNode clause = ts_node_named_child(decl, i);
        if (strcmp(ts_node_type(clause), "namespace_use_clause") == 0) {
            emit_php_use_clause(ctx, clause, NULL, decl_kind);
            any = true;
        }
    }
    if (!any) {
        // Some grammar versions inline the path directly under the declaration.
        emit_php_use_clause(ctx, decl, NULL, decl_kind);
    }
}

static void parse_php_imports(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        if (strcmp(kind, "namespace_use_declaration") == 0) {
            emit_php_use_decl(ctx, node);
        } else if (strcmp(kind, "expression_statement") == 0) {
            // require / include / require_once / include_once
            if (!try_generic_path_fields(ctx, node)) {
                generic_import_from_text(ctx, node);
            }
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- C# imports ---
// tree-sitter-c-sharp models `using System.Text;` as a `using_directive`.
// The namespace path is a `qualified_name`/`identifier` child.  For an alias
// form `using F = System.IO.File;` the directive has a `name` field holding the
// alias identifier `F` and a separate qualified_name on the right of `=` — the
// generic path-field extractor wrongly returns the alias `F`, so we instead
// take the LAST qualified_name/identifier (the real namespace/type), and use
// the `name` field as local_name when present.
static void csharp_record_using(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    TSNode alias = ts_node_child_by_field_name(node, TS_FIELD("name"));
    TSNode path_node = node;
    bool found = false;
    uint32_t nc = ts_node_named_child_count(node);
    for (int i = (int)nc - 1; i >= 0; i--) {
        TSNode c = ts_node_named_child(node, (uint32_t)i);
        if (!ts_node_is_null(alias) && ts_node_eq(c, alias)) {
            continue;
        }
        const char *ck = ts_node_type(c);
        if (strcmp(ck, "qualified_name") == 0 || strcmp(ck, "identifier") == 0 ||
            strcmp(ck, "member_access_expression") == 0 || strcmp(ck, "name") == 0) {
            path_node = c;
            found = true;
            break;
        }
    }
    char *path = found ? cbm_node_text(a, path_node, ctx->source) : NULL;
    if (!path || !path[0]) {
        // Fallback to text stripping (handles `using static X;`).
        if (!try_generic_path_fields(ctx, node)) {
            generic_import_from_text(ctx, node);
        }
        return;
    }
    const char *local =
        !ts_node_is_null(alias) ? cbm_node_text(a, alias, ctx->source) : path_last(a, path);
    CBMImport imp = {.local_name = local, .module_path = path};
    cbm_imports_push(&ctx->result->imports, a, imp);
}

// Using directives sit at the top level or in a block-scoped namespace's
// declaration_list (`namespace N { using X; }`), so descend into those.
static void csharp_walk_usings(CBMExtractCtx *ctx, TSNode parent) {
    uint32_t nc = ts_node_named_child_count(parent);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode node = ts_node_named_child(parent, i);
        const char *kind = ts_node_type(node);
        if (strcmp(kind, "using_directive") == 0) {
            csharp_record_using(ctx, node);
        } else if (strcmp(kind, "namespace_declaration") == 0) {
            TSNode body = ts_node_child_by_field_name(node, TS_FIELD("body"));
            if (!ts_node_is_null(body)) {
                csharp_walk_usings(ctx, body);
            }
        }
    }
}

static void parse_csharp_imports(CBMExtractCtx *ctx) {
    csharp_walk_usings(ctx, ctx->root);
}

// --- VB.NET imports ---
// `Imports System.Text` and `Imports Col = System.Collections.Generic` are
// top-level imports_statement nodes with the path in the `namespace` field and
// the alias, if any, in `alias`. A cursor walks the file's top-level nodes.
static void parse_visual_basic_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    bool more = ts_tree_cursor_goto_first_child(&cursor);
    while (more) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        more = ts_tree_cursor_goto_next_sibling(&cursor);
        if (strcmp(ts_node_type(node), "imports_statement") != 0) {
            continue;
        }
        TSNode path_node = ts_node_child_by_field_name(node, TS_FIELD("namespace"));
        if (ts_node_is_null(path_node)) {
            continue;
        }
        char *path = cbm_node_text(a, path_node, ctx->source);
        if (!path || !path[0]) {
            continue;
        }
        TSNode alias = ts_node_child_by_field_name(node, TS_FIELD("alias"));
        const char *local =
            ts_node_is_null(alias) ? path_last(a, path) : cbm_node_text(a, alias, ctx->source);
        CBMImport imp = {.local_name = local, .module_path = path};
        cbm_imports_push(&ctx->result->imports, a, imp);
    }
    ts_tree_cursor_delete(&cursor);
}

// --- Generic spec-driven imports ---
// For grammar-only languages that have no dedicated parser above, consume the
// `import_node_types` declared in the language's CBMLangSpec.  Each root-level
// child whose type matches one of those node types is treated as an import:
// first try the known path fields (path/source/module/name), then fall back to
// stripping the leading keyword + trailing ';' from the node text.  This is the
// same extraction strategy the dedicated `parse_generic_imports` used, but the
// node-type set comes from the spec instead of a hardcoded string, so every
// language with `import_node_types` configured gets imports extracted.
static bool spec_type_matches(const char **types, const char *kind) {
    if (!types) {
        return false;
    }
    for (const char **t = types; *t; t++) {
        if (strcmp(*t, kind) == 0) {
            return true;
        }
    }
    return false;
}

static void parse_spec_imports(CBMExtractCtx *ctx) {
    const CBMLangSpec *spec = cbm_lang_spec(ctx->language);
    if (!spec || !spec->import_node_types) {
        return;
    }
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        if (!spec_type_matches(spec->import_node_types, kind)) {
            continue;
        }
        int first = ctx->result->imports.count;
        if (!try_generic_path_fields(ctx, node)) {
            generic_import_from_text(ctx, node);
        }
        /* the statement every row came from (CBMImport.start_byte) */
        for (int i = first; i < ctx->result->imports.count; i++) {
            ctx->result->imports.items[i].start_byte = ts_node_start_byte(node);
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- Julia imports ---
// `using A, B` and `import C: d, e` list several names in one statement:
// tree-sitter-julia gives each module its own identifier/import_path child, an
// `X as Y` an import_alias, and `M: a, b` a selected_import whose first child
// is the module and the rest the names it binds. Each name is its own import
// (`C: d` binds d with the path C.d, as a Python `from C import d` does).
// The spec's other import kinds keep the generic text handling.
static bool julia_import_name(CBMExtractCtx *ctx, TSNode node, const char **path,
                              const char **local) {
    CBMArena *a = ctx->arena;
    if (strcmp(ts_node_type(node), "import_alias") == 0) {
        if (ts_node_named_child_count(node) < PAIR_LEN) {
            return false;
        }
        *path = cbm_node_text(a, ts_node_named_child(node, 0), ctx->source);
        *local = cbm_node_text(a, ts_node_named_child(node, SKIP_ONE), ctx->source);
    } else {
        *path = cbm_node_text(a, node, ctx->source);
        *local = *path ? path_last(a, *path) : NULL;
    }
    return *path && (*path)[0] && *local && (*local)[0];
}

static void julia_push_import(CBMExtractCtx *ctx, TSNode stmt, const char *path,
                              const char *local) {
    CBMImport imp = {.local_name = local, .module_path = path};
    imp.start_byte = ts_node_start_byte(stmt);
    cbm_imports_push(&ctx->result->imports, ctx->arena, imp);
}

static void julia_record_import(CBMExtractCtx *ctx, TSNode stmt) {
    CBMArena *a = ctx->arena;
    uint32_t nc = ts_node_named_child_count(stmt);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode child = ts_node_named_child(stmt, i);
        const char *path = NULL;
        const char *local = NULL;
        if (strcmp(ts_node_type(child), "selected_import") != 0) {
            if (julia_import_name(ctx, child, &path, &local)) {
                julia_push_import(ctx, stmt, path, local);
            }
            continue;
        }
        uint32_t sc = ts_node_named_child_count(child);
        char *mod = sc > 0 ? cbm_node_text(a, ts_node_named_child(child, 0), ctx->source) : NULL;
        if (!mod || !mod[0]) {
            continue;
        }
        for (uint32_t k = SKIP_ONE; k < sc; k++) {
            if (julia_import_name(ctx, ts_node_named_child(child, k), &path, &local)) {
                julia_push_import(ctx, stmt, python_join_from_import(a, mod, path), local);
            }
        }
    }
}

static void parse_julia_imports(CBMExtractCtx *ctx) {
    const CBMLangSpec *spec = cbm_lang_spec(ctx->language);
    uint32_t nc = ts_node_named_child_count(ctx->root);
    for (uint32_t i = 0; i < nc; i++) {
        TSNode node = ts_node_named_child(ctx->root, i);
        const char *kind = ts_node_type(node);
        if (strcmp(kind, "using_statement") == 0 || strcmp(kind, "import_statement") == 0) {
            julia_record_import(ctx, node);
        } else if (spec && spec->import_node_types &&
                   spec_type_matches(spec->import_node_types, kind)) {
            int first = ctx->result->imports.count;
            if (!try_generic_path_fields(ctx, node)) {
                generic_import_from_text(ctx, node);
            }
            for (int k = first; k < ctx->result->imports.count; k++) {
                ctx->result->imports.items[k].start_byte = ts_node_start_byte(node);
            }
        }
    }
}

// --- Embedded-language structure and imports ---
// Generic walker for host grammars (Svelte, Vue, HTML, Astro, CFML, ...) whose
// AST keeps embedded sub-language source as raw_text (or similar) without
// parsing it.  The host's CBMLangSpec.embedded_imports declares which content
// nodes hold which sub-language; we re-parse each match with the embedded
// grammar and run the definition, import and call extractors over the inner
// AST, so a component's script contributes symbols like a standalone file.
//
// No grammar symbols are referenced here — the embedded TSLanguage is
// resolved through cbm_ts_language(spec->embedded_language), the same hook
// that the main parser uses.  Adding another host language is a one-line
// declaration in lang_specs.c.

static bool ascii_trimmed_equals(const char *value, const char *expected) {
    if (!value || !expected) {
        return false;
    }
    while (*value && isspace((unsigned char)*value)) {
        value++;
    }
    size_t len = strlen(value);
    while (len > 0 && isspace((unsigned char)value[len - 1])) {
        len--;
    }
    size_t expected_len = strlen(expected);
    if (len != expected_len) {
        return false;
    }
    for (size_t i = 0; i < len; i++) {
        if (tolower((unsigned char)value[i]) != tolower((unsigned char)expected[i])) {
            return false;
        }
    }
    return true;
}

/* The text of a <script> attribute's value, or "" when it carries none
 * (`<script type>`), so every attribute reads through one path. */
static const char *script_attribute_value(CBMExtractCtx *ctx, TSNode attribute) {
    TSNode value_node = attribute;
    if (!find_first_descendant_of(attribute, "attribute_value", &value_node)) {
        return "";
    }
    return cbm_node_text(ctx->arena, value_node, ctx->source);
}

/* Apply one <script> attribute to the parse decision. Returns false when the
 * attribute rules the block out of inline extraction:
 *   src=   always names an external program, so nothing inline is extracted,
 *          even for malformed mixed markup;
 *   lang=  selects the JavaScript or TypeScript grammar; any other language
 *          has no parser here;
 *   type=  plain HTML routinely carries non-program blocks (application/json,
 *          importmap, text/x-template, application/ld+json) that would parse
 *          into garbage definitions and calls. Only the JavaScript forms in
 *          current use pass — absent or empty, module, text/javascript,
 *          application/javascript — and the rest bail. */
static bool apply_script_attribute(CBMExtractCtx *ctx, TSNode attribute, CBMLanguage *language) {
    if (ts_node_named_child_count(attribute) == 0) {
        return false;
    }
    const char *name = cbm_node_text(ctx->arena, ts_node_named_child(attribute, 0), ctx->source);
    if (ascii_trimmed_equals(name, "src")) {
        return false;
    }
    if (ascii_trimmed_equals(name, "lang")) {
        const char *value = script_attribute_value(ctx, attribute);
        if (ascii_trimmed_equals(value, "js") || ascii_trimmed_equals(value, "javascript")) {
            *language = CBM_LANG_JAVASCRIPT;
            return true;
        }
        if (ascii_trimmed_equals(value, "ts") || ascii_trimmed_equals(value, "typescript")) {
            *language = CBM_LANG_TYPESCRIPT;
            return true;
        }
        return false;
    }
    if (ascii_trimmed_equals(name, "type")) {
        const char *value = script_attribute_value(ctx, attribute);
        return ascii_trimmed_equals(value, "") || ascii_trimmed_equals(value, "module") ||
               ascii_trimmed_equals(value, "text/javascript") ||
               ascii_trimmed_equals(value, "application/javascript");
    }
    return true;
}

/* Markup hosts (Vue, Svelte, HTML, Astro) hang the attributes that decide
 * whether and how an inline program is parsed off the <script> start tag.
 * *language enters holding the spec row's default and leaves holding the
 * grammar to parse with; an attribute-free block (Astro's frontmatter fence)
 * keeps the row's language rather than falling through to JavaScript.
 * Pre-order cursor walk that does not descend into an attribute: no
 * pending-node stack, so a start tag with many attributes is still read in
 * full instead of dropping the block (#2388). */
static bool script_embedded_language(CBMExtractCtx *ctx, TSNode script, CBMLanguage *language) {
    TSTreeCursor cursor = ts_tree_cursor_new(script);
    bool parse = true;
    for (;;) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        bool is_attribute = ts_node_is_named(node) && strcmp(ts_node_type(node), "attribute") == 0;
        if (is_attribute && !apply_script_attribute(ctx, node, language)) {
            parse = false;
            break;
        }
        if (!is_attribute && ts_tree_cursor_goto_first_child(&cursor)) {
            continue;
        }
        bool done = false;
        while (!ts_tree_cursor_goto_next_sibling(&cursor)) {
            if (!ts_tree_cursor_goto_parent(&cursor)) {
                done = true;
                break;
            }
        }
        if (done) {
            break;
        }
    }
    ts_tree_cursor_delete(&cursor);
    return parse;
}

/* CFML's <cfscript> carries no attributes and its embedded language is fixed
 * by the spec row; only the markup hosts consult the <script> tag. */
static bool markup_script_host(CBMLanguage language) {
    return language == CBM_LANG_VUE || language == CBM_LANG_SVELTE || language == CBM_LANG_HTML ||
           language == CBM_LANG_ASTRO;
}

static void parse_one_embedded_block(CBMExtractCtx *ctx, TSNode content,
                                     CBMLanguage embedded_language) {
    const TSLanguage *language = cbm_ts_language(embedded_language);
    if (!language || ctx->source_len < 0) {
        return;
    }
    TSRange range = {
        .start_point = ts_node_start_point(content),
        .end_point = ts_node_end_point(content),
        .start_byte = ts_node_start_byte(content),
        .end_byte = ts_node_end_byte(content),
    };
    if (range.end_byte <= range.start_byte || range.end_byte > (uint32_t)ctx->source_len) {
        return;
    }

    /* One fresh parser/tree per block prevents parser state or error recovery
     * from one script from changing the next script's result. Parsing the full
     * original buffer through the absolute included range preserves byte and
     * point coordinates across CRLF and UTF-8 prefixes. */
    TSParser *parser = ts_parser_new();
    if (!parser) {
        return;
    }
    if (!ts_parser_set_language(parser, language) ||
        !ts_parser_set_included_ranges(parser, &range, 1)) {
        ts_parser_delete(parser);
        return;
    }
    TSTree *tree = ts_parser_parse_string(parser, NULL, ctx->source, (uint32_t)ctx->source_len);
    if (!tree) {
        ts_parser_delete(parser);
        return;
    }

    CBMExtractCtx sub_ctx = {
        .arena = ctx->arena,
        .result = ctx->result,
        .source = ctx->source,
        .source_len = ctx->source_len,
        .language = embedded_language,
        .project = ctx->project,
        .rel_path = ctx->rel_path,
        .module_qn = ctx->module_qn,
        .root = ts_tree_root_node(tree),
        .macro_table = ctx->macro_table,
        .return_type_table = ctx->return_type_table,
        .js_callback_names = ctx->js_callback_names,
    };
    cbm_extract_definitions_without_module(&sub_ctx);
    walk_es_imports(&sub_ctx, sub_ctx.root);
    cbm_extract_unified(&sub_ctx);

    ts_tree_delete(tree);
    ts_parser_delete(parser);
}

/* The void-tag production hides its name in the bytes after <cf. */
static bool cfml_template_prefix(CBMExtractCtx *ctx, TSNode prefix, uint32_t limit) {
    if (ts_node_is_null(prefix) || ts_node_is_missing(prefix) ||
        strcmp(ts_node_type(prefix), "<cf") != 0) {
        return false;
    }
    uint32_t start = ts_node_end_byte(prefix);
    uint32_t end = start;
    while (end < limit && !isspace((unsigned char)ctx->source[end]) && ctx->source[end] != '/' &&
           ctx->source[end] != '>') {
        end++;
    }
    if (end - start != sizeof("include") - 1 && end - start != sizeof("module") - 1) {
        return false;
    }
    const char *text = cbm_arena_strndup(ctx->arena, ctx->source + start, end - start);
    return ascii_trimmed_equals(text, "include") || ascii_trimmed_equals(text, "module");
}

static bool cfml_template_tag(CBMExtractCtx *ctx, TSNode node) {
    TSNode name = cbm_find_child_by_kind(node, "cf_tag_name");
    if (!ts_node_is_null(name)) {
        const char *text = cbm_node_text(ctx->arena, name, ctx->source);
        return ascii_trimmed_equals(text, "include") || ascii_trimmed_equals(text, "module");
    }
    return cfml_template_prefix(ctx, ts_node_child(node, 0), ts_node_end_byte(node));
}

/* The grammar splits an escaped single quote across the value boundary.
 * Continue after the split pair, stopping at the surrounding markup. */
static uint32_t cfml_single_quote_end(const char *source, uint32_t end, uint32_t limit) {
    for (uint32_t i = end + SKIP_ONE; i < limit; i++) {
        if (source[i] == '<' || source[i] == '>') {
            break;
        }
        if (source[i] == '\'') {
            if (i + SKIP_ONE < limit && source[i + SKIP_ONE] == '\'') {
                i++;
                continue;
            }
            uint32_t next = i + SKIP_ONE;
            if (next < limit && (isspace((unsigned char)source[next]) || source[next] == '/' ||
                                 source[next] == '>')) {
                return next;
            }
            break;
        }
    }
    return 0;
}

/* CFML doubles the surrounding quote to spell a literal quote. Leave
 * interpolated values intact for the path rule to decline. */
static char *cfml_template_path(CBMExtractCtx *ctx, TSNode value, bool recover_only) {
    if (strcmp(ts_node_type(value), "quoted_cf_attribute_value") != 0) {
        return recover_only ? NULL : cbm_node_text(ctx->arena, value, ctx->source);
    }
    uint32_t start = ts_node_start_byte(value);
    uint32_t end = ts_node_end_byte(value);
    uint32_t limit = (uint32_t)ctx->source_len;
    if (end - start < PAIR_LEN || end > limit) {
        return NULL;
    }
    char quote = ctx->source[start];
    if (quote == '\'' && end < limit && ctx->source[end] == '\'' &&
        ctx->source[end - SKIP_ONE] == '\'') {
        end = cfml_single_quote_end(ctx->source, end, limit);
        if (end == 0) {
            return NULL;
        }
    } else if (recover_only) {
        return NULL;
    }
    if ((quote != '\'' && quote != '"') || ctx->source[end - SKIP_ONE] != quote) {
        return NULL;
    }
    char *path =
        cbm_arena_strndup(ctx->arena, ctx->source + start + SKIP_ONE, end - start - PAIR_LEN);
    if (!path) {
        return NULL;
    }
    if (!ts_node_is_null(cbm_find_child_by_kind(value, "hash_expression"))) {
        return path;
    }
    char *out = path;
    for (const char *in = path; *in; in++) {
        if (*in == quote && in[1] == quote) {
            in++;
        }
        *out++ = *in;
    }
    *out = '\0';
    return path;
}

/* Like extract_cfml_function_tag, find the value through the attribute name.
 * Keep the entire value so interpolated templates reach the path rule too. */
static bool cfml_record_template_attribute(CBMExtractCtx *ctx, TSNode attr, uint32_t tag_start,
                                           bool recover_only) {
    TSNode name = cbm_find_child_by_kind(attr, "cf_attribute_name");
    if (ts_node_is_null(name) ||
        !ascii_trimmed_equals(cbm_node_text(ctx->arena, name, ctx->source), "template")) {
        return false;
    }
    TSNode value = cbm_find_child_by_kind(attr, "quoted_cf_attribute_value");
    if (ts_node_is_null(value)) {
        value = cbm_find_child_by_kind(attr, "cf_attribute_value");
    }
    if (!ts_node_is_null(value)) {
        const char *path = cfml_template_path(ctx, value, recover_only);
        if (path && path[0]) {
            CBMImport imp = {
                .module_path = path, .start_byte = tag_start, .kind = CBM_IMPORT_KIND_TEMPLATE};
            cbm_imports_push(&ctx->result->imports, ctx->arena, imp);
        }
    }
    return true;
}

static void cfml_record_template(CBMExtractCtx *ctx, TSNode tag) {
    uint32_t count = ts_node_named_child_count(tag);
    for (uint32_t i = 0; i < count; i++) {
        TSNode attr = ts_node_named_child(tag, i);
        const char *kind = ts_node_type(attr);
        /* A generic start tag wraps each attribute separately. */
        if (strcmp(kind, "cf_tag_attributes") == 0) {
            attr = cbm_find_child_by_kind(attr, "cf_attribute");
        } else if (strcmp(kind, "cf_attribute") != 0) {
            continue;
        }
        if (!ts_node_is_null(attr) &&
            cfml_record_template_attribute(ctx, attr, ts_node_start_byte(tag), false)) {
            return;
        }
    }
}

/* A void include with the split quote can leave its attributes in ERROR.
 * Use only a template attribute directly following its own tag prefix. */
static void cfml_recover_template(CBMExtractCtx *ctx, TSNode attr) {
    TSNode prefix = ts_node_prev_sibling(attr);
    while (!ts_node_is_null(prefix) && strcmp(ts_node_type(prefix), "cf_attribute") == 0) {
        prefix = ts_node_prev_sibling(prefix);
    }
    if (cfml_template_prefix(ctx, prefix, ts_node_start_byte(attr))) {
        cfml_record_template_attribute(ctx, attr, ts_node_start_byte(prefix), true);
    }
}

/* Includes in conditional and custom-tag bodies are imports too, so walk
 * the whole tree rather than the root children used by parse_spec_imports. */
static void parse_cfml_imports(CBMExtractCtx *ctx) {
    const CBMLangSpec *spec = cbm_lang_spec(ctx->language);
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    for (;;) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        if (spec_type_matches(spec->import_node_types, ts_node_type(node)) &&
            cfml_template_tag(ctx, node)) {
            cfml_record_template(ctx, node);
        } else if (strcmp(ts_node_type(node), "cf_attribute") == 0 &&
                   ts_node_is_error(ts_node_parent(node))) {
            cfml_recover_template(ctx, node);
        }
        if (ts_tree_cursor_goto_first_child(&cursor)) {
            continue;
        }
        while (!ts_tree_cursor_goto_next_sibling(&cursor)) {
            if (!ts_tree_cursor_goto_parent(&cursor)) {
                ts_tree_cursor_delete(&cursor);
                return;
            }
        }
    }
}

/* Parse the first content node of one script element, unless its tag rules
 * inline extraction out. */
static void parse_script_element(CBMExtractCtx *ctx, const CBMEmbeddedLangSpec *spec,
                                 TSNode script) {
    uint32_t cc = ts_node_child_count(script);
    for (uint32_t k = 0; k < cc; k++) {
        TSNode c = ts_node_child(script, k);
        if (strcmp(ts_node_type(c), spec->content_node_type) != 0) {
            continue;
        }
        CBMLanguage embedded_language = spec->embedded_language;
        if (markup_script_host(ctx->language) &&
            !script_embedded_language(ctx, script, &embedded_language)) {
            return;
        }
        parse_one_embedded_block(ctx, c, embedded_language);
        return; /* one content node per script element */
    }
}

/* Iterative pre-order cursor walk: no pending-node stack and no block cap, so
 * neither a wide page nor a run of data or template blocks ahead of the
 * programs drops a block, and deep nesting cannot exhaust the C stack
 * (#2388). Each block is filtered and parsed as it is found, in source
 * order. */
static void parse_embedded_blocks(CBMExtractCtx *ctx, const CBMEmbeddedLangSpec *spec) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    for (;;) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        bool is_script = strcmp(ts_node_type(node), spec->script_node_type) == 0;
        if (is_script) {
            parse_script_element(ctx, spec, node);
        }
        /* Do not descend into <script>'s children: content already taken. */
        if (!is_script && ts_tree_cursor_goto_first_child(&cursor)) {
            continue;
        }
        while (!ts_tree_cursor_goto_next_sibling(&cursor)) {
            if (!ts_tree_cursor_goto_parent(&cursor)) {
                ts_tree_cursor_delete(&cursor);
                return;
            }
        }
    }
}

/* Names the enclosing Svelte blocks bind, innermost last. A markup expression
 * reads them as free identifiers, which must not bind to a definition of the
 * same name elsewhere. */
typedef struct {
    const char **names;
    int count;
    int cap;
} svelte_scope_t;

/* A scope that ends when the walk leaves the node at `depth`. */
typedef struct {
    uint32_t depth;
    int mark; /* names.count before the scope's names */
} svelte_mark_t;

typedef struct {
    svelte_scope_t names;
    svelte_mark_t *marks;
    int mark_count;
    int mark_cap;
    /* What the component's <script> blocks declare at their top level or
     * import (svelte_component_names); NULL when it could not be built. */
    CBMHashTable *declared;
    /* A scope could not grow: from here on no name counts as bound and every
     * usage passes, so a lost name or a lost scope end never drops one. */
    bool failed;
} svelte_binders_t;

static bool svelte_ident_start(char c) {
    return isalpha((unsigned char)c) || c == '_' || c == '$';
}

static void svelte_bind_name(CBMExtractCtx *ctx, svelte_binders_t *sb, const char *start,
                             size_t len) {
    if (sb->names.count == sb->names.cap) {
        int cap = sb->names.cap ? sb->names.cap * PAIR_LEN : CBM_SZ_32;
        const char **grown = cbm_realloc(CBM_MEM_CLASS_EXTRACT, (void *)sb->names.names,
                                         (size_t)cap * sizeof(const char *));
        if (!grown) {
            sb->failed = true;
            return;
        }
        sb->names.names = grown;
        sb->names.cap = cap;
    }
    const char *name = cbm_arena_strndup(ctx->arena, start, len);
    if (!name) {
        sb->failed = true;
        return;
    }
    sb->names.names[sb->names.count++] = name;
}

/* Bind the identifiers of a binding pattern written in a block tag: `it`,
 * `{ a, b }, i`, `[x, y]`. What follows a top-level `(` is an {#each} key
 * expression, which reads names rather than binds them; a name after `.` is a
 * property. */
static void svelte_bind_pattern(CBMExtractCtx *ctx, svelte_binders_t *sb, const char *text) {
    int nest = 0;
    for (const char *c = text; *c;) {
        if (*c == '{' || *c == '[') {
            nest++;
        } else if (*c == '}' || *c == ']') {
            nest--;
        } else if (*c == '(' && nest <= 0) {
            return;
        }
        if (svelte_ident_start(*c) &&
            (c == text || (c[-1] != '.' && !isalnum((unsigned char)c[-1])))) {
            const char *e = c;
            while (isalnum((unsigned char)*e) || *e == '_' || *e == '$') {
                e++;
            }
            svelte_bind_name(ctx, sb, c, (size_t)(e - c));
            c = e;
            continue;
        }
        c++;
    }
}

static void svelte_push_mark(svelte_binders_t *sb, uint32_t depth, int mark) {
    if (sb->mark_count == sb->mark_cap) {
        int cap = sb->mark_cap ? sb->mark_cap * PAIR_LEN : CBM_SZ_32;
        svelte_mark_t *grown =
            cbm_realloc(CBM_MEM_CLASS_EXTRACT, sb->marks, (size_t)cap * sizeof(svelte_mark_t));
        if (!grown) {
            sb->failed = true;
            return;
        }
        sb->marks = grown;
        sb->mark_cap = cap;
    }
    sb->marks[sb->mark_count++] = (svelte_mark_t){depth, mark};
}

/* Drop the scopes opened by the node at `depth` and by its descendants. */
static void svelte_pop_scopes(svelte_binders_t *sb, uint32_t depth) {
    while (sb->mark_count > 0 && sb->marks[sb->mark_count - 1].depth >= depth) {
        sb->names.count = sb->marks[--sb->mark_count].mark;
    }
}

static bool svelte_is_bound(const svelte_binders_t *sb, const char *name) {
    if (!name || sb->failed) {
        return false;
    }
    size_t root = strcspn(name, ".:");
    for (int i = 0; i < sb->names.count; i++) {
        if (strlen(sb->names.names[i]) == root && strncmp(sb->names.names[i], name, root) == 0) {
            return true;
        }
    }
    return false;
}

/* Add `name` to the table; false when the table could not take it. */
static bool svelte_declare(CBMHashTable *names, const char *name) {
    cbm_ht_set(names, name, (void *)name);
    return cbm_ht_has(names, name);
}

/* The names a component's markup reaches by name: what its <script> blocks
 * declare at their top level (`let`/`const`, `export let` props, `$props()`
 * destructuring, functions, classes: the definitions whose QN is the
 * component's symbol scope plus the name) and the names its imports bind.
 * The scope is the module QN without a last `index` segment: a definition in
 * `routes/index.svelte` is named proj.routes.color, its module
 * proj.routes.index (cbm_fqn_compute). `import './theme'` binds no name; its
 * local name is synthesized. Built once per component, before the walk; NULL,
 * so that every usage passes, when it could not be built whole. */
static CBMHashTable *svelte_component_names(const CBMExtractCtx *ctx) {
    const CBMFileResult *r = ctx->result;
    const char *scope = cbm_fqn_symbol_scope(ctx->arena, ctx->project, ctx->rel_path);
    size_t slen = scope ? strlen(scope) : 0;
    CBMHashTable *names = slen > 0 ? cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, CBM_SZ_64) : NULL;
    if (!names) {
        return NULL;
    }
    bool whole = true;
    for (int i = 0; whole && i < r->defs.count; i++) {
        const CBMDefinition *d = &r->defs.items[i];
        const char *qn = d->qualified_name;
        if (d->name && qn && !d->parent_class && strncmp(qn, scope, slen) == 0 && qn[slen] == '.' &&
            strcmp(qn + slen + SKIP_ONE, d->name) == 0) {
            whole = svelte_declare(names, d->name);
        }
    }
    for (int i = 0; whole && i < r->imports.count; i++) {
        const CBMImport *imp = &r->imports.items[i];
        if (imp->local_name && imp->local_name[0] && !imp->local_name_synthesized) {
            whole = svelte_declare(names, imp->local_name);
        }
    }
    if (!whole) {
        cbm_ht_free(names);
        return NULL;
    }
    return names;
}

/* Does a markup usage name something its component declares or imports?
 * TypeScript usages are single identifiers (is_reference_node in
 * extract_usages.c), so `{user.name}` arrives as `user` and `name`, each
 * decided on its own: a member name passes only when the component has a
 * name of that spelling.
 * Without a name table, or after a failed allocation, every usage passes. */
static bool svelte_is_declared(const svelte_binders_t *sb, const char *ref) {
    if (!sb->declared || sb->failed) {
        return true;
    }
    return ref && cbm_ht_has(sb->declared, ref);
}

/* Parse one markup expression as TypeScript (JavaScript parses unchanged) and
 * extract its calls and usages, sourced to the component like a call at the
 * top level of its <script>. A fresh parse per expression: the pieces are not
 * one program. What the expression reads from an enclosing block's binding is
 * dropped again, and so is a usage of a name the component neither declares
 * nor imports: its script locals and props are visible to its own markup only,
 * so such a name stays unresolved instead of binding a same-named local of
 * another file. */
static void parse_markup_expression(CBMExtractCtx *ctx, TSParser *parser, TSNode raw,
                                    const svelte_binders_t *sb) {
    TSRange range = {
        .start_point = ts_node_start_point(raw),
        .end_point = ts_node_end_point(raw),
        .start_byte = ts_node_start_byte(raw),
        .end_byte = ts_node_end_byte(raw),
    };
    if (range.end_byte <= range.start_byte || range.end_byte > (uint32_t)ctx->source_len ||
        !ts_parser_set_included_ranges(parser, &range, 1)) {
        return;
    }
    TSTree *tree = ts_parser_parse_string(parser, NULL, ctx->source, (uint32_t)ctx->source_len);
    if (!tree) {
        return;
    }
    CBMExtractCtx sub_ctx = {
        .arena = ctx->arena,
        .result = ctx->result,
        .source = ctx->source,
        .source_len = ctx->source_len,
        .language = CBM_LANG_TYPESCRIPT,
        .project = ctx->project,
        .rel_path = ctx->rel_path,
        .module_qn = ctx->module_qn,
        .root = ts_tree_root_node(tree),
        .macro_table = ctx->macro_table,
        .return_type_table = ctx->return_type_table,
    };
    int calls0 = ctx->result->calls.count;
    int usages0 = ctx->result->usages.count;
    int rw0 = ctx->result->rw.count;
    cbm_extract_unified(&sub_ctx);
    ts_tree_delete(tree);
    CBMFileResult *r = ctx->result;
    int n = usages0;
    for (int i = usages0; i < r->usages.count; i++) {
        const char *ref = r->usages.items[i].ref_name;
        if (!svelte_is_bound(sb, ref) && svelte_is_declared(sb, ref)) {
            r->usages.items[n++] = r->usages.items[i];
        }
    }
    r->usages.count = n;
    if (sb->names.count == 0) {
        return;
    }
    n = calls0;
    for (int i = calls0; i < r->calls.count; i++) {
        if (!svelte_is_bound(sb, r->calls.items[i].callee_name)) {
            r->calls.items[n++] = r->calls.items[i];
        }
    }
    r->calls.count = n;
    n = rw0;
    for (int i = rw0; i < r->rw.count; i++) {
        if (!svelte_is_bound(sb, r->rw.items[i].var_name)) {
            r->rw.items[n++] = r->rw.items[i];
        }
    }
    r->rw.count = n;
}

/* The text of a raw-text node, or NULL when there is none. */
static const char *svelte_raw_text_of(CBMExtractCtx *ctx, TSNode raw) {
    return ts_node_is_null(raw) ? NULL : cbm_node_text(ctx->arena, raw, ctx->source);
}

static const char *svelte_raw_child_text(CBMExtractCtx *ctx, TSNode node) {
    return svelte_raw_text_of(ctx, cbm_find_child_by_kind(node, "svelte_raw_text"));
}

/* The names a block statement binds for its whole body: `{#each ... as P}`,
 * `{#await ... then P}` / `{:then P}` / `{:catch P}`, `{#snippet name(P)}`. */
static void svelte_bind_statement(CBMExtractCtx *ctx, svelte_binders_t *sb, TSNode stmt,
                                  const char *kind) {
    uint32_t cc = ts_node_child_count(stmt);
    for (uint32_t i = 0; i < cc; i++) {
        TSNode c = ts_node_child(stmt, i);
        const char *ck = ts_node_type(c);
        if (strcmp(kind, "each_statement") == 0 && strcmp(ck, "each_start") == 0) {
            const char *p =
                svelte_raw_text_of(ctx, ts_node_child_by_field_name(c, TS_FIELD("parameter")));
            if (p) {
                svelte_bind_pattern(ctx, sb, p);
            }
        } else if (strcmp(kind, "snippet_statement") == 0 && strcmp(ck, "snippet_start") == 0) {
            const char *p = svelte_raw_child_text(ctx, c);
            if (p) {
                svelte_bind_pattern(ctx, sb, p);
            }
        } else if (strcmp(kind, "await_statement") == 0) {
            const char *p = NULL;
            if (strcmp(ck, "await_start") == 0) {
                /* `{#await promise then value}`: the pattern follows ` then `. */
                const char *t = svelte_raw_child_text(ctx, c);
                p = t ? strstr(t, " then ") : NULL;
                p = p ? p + sizeof(" then ") - 1 : NULL;
            } else if (strcmp(ck, "then_block") == 0 || strcmp(ck, "catch_block") == 0) {
                TSNode start = cbm_find_child_by_kind(c, "then_start");
                if (ts_node_is_null(start)) {
                    start = cbm_find_child_by_kind(c, "catch_start");
                }
                p = ts_node_is_null(start) ? NULL : svelte_raw_child_text(ctx, start);
            }
            if (p) {
                svelte_bind_pattern(ctx, sb, p);
            }
        }
    }
}

/* One node of the walk: parse the markup expression it holds, open the scope it
 * binds, and say whether its subtree is done (`*skip`). `depth` is the node's
 * depth below the root. Deciding here, at the parent of the raw text, keeps the
 * walk linear: no node asks for its parent. */
static void svelte_visit(CBMExtractCtx *ctx, TSParser *parser, svelte_binders_t *sb, TSNode node,
                         uint32_t depth, bool *skip) {
    const char *kind = ts_node_type(node);
    *skip = false;
    if (strcmp(kind, "script_element") == 0 || strcmp(kind, "style_element") == 0) {
        *skip = true; /* no markup */
    } else if (strcmp(kind, "expression") == 0) {
        TSNode raw = cbm_find_child_by_kind(node, "svelte_raw_text");
        if (!ts_node_is_null(raw)) {
            parse_markup_expression(ctx, parser, raw, sb);
        }
        *skip = true;
    } else if (strcmp(kind, "if_start") == 0 || strcmp(kind, "else_if_start") == 0 ||
               strcmp(kind, "each_start") == 0) {
        /* The condition, or the collection an {#each} loops over. */
        TSNode raw = strcmp(kind, "each_start") == 0
                         ? ts_node_child_by_field_name(node, TS_FIELD("identifier"))
                         : ts_node_child_by_field_name(node, TS_FIELD("condition"));
        if (!ts_node_is_null(raw)) {
            parse_markup_expression(ctx, parser, raw, sb);
        }
        *skip = true;
    } else if (strcmp(kind, "each_statement") == 0 || strcmp(kind, "await_statement") == 0 ||
               strcmp(kind, "snippet_statement") == 0) {
        int mark = sb->names.count;
        svelte_bind_statement(ctx, sb, node, kind);
        if (sb->names.count != mark) {
            svelte_push_mark(sb, depth, mark);
        }
    } else if (strcmp(kind, "const_tag") == 0 && depth > 0) {
        /* `{@const name = ...}` binds for the rest of the enclosing block. */
        const char *t = svelte_raw_child_text(ctx, node);
        int mark = sb->names.count;
        if (t) {
            const char *eq = strchr(t, '=');
            char *lhs = eq ? cbm_arena_strndup(ctx->arena, t, (size_t)(eq - t)) : NULL;
            if (lhs) {
                svelte_bind_pattern(ctx, sb, lhs);
            }
        }
        if (sb->names.count != mark) {
            svelte_push_mark(sb, depth - 1, mark);
        }
        *skip = true;
    } else if (strcmp(kind, "attribute") == 0 && depth > PAIR_LEN) {
        /* `let:item` and `let:item={alias}` bind for the element's children
         * (the attribute sits in the start tag of the element). */
        TSNode name = cbm_find_child_by_kind(node, "attribute_name");
        const char *text =
            ts_node_is_null(name) ? NULL : cbm_node_text(ctx->arena, name, ctx->source);
        if (text && strncmp(text, "let:", sizeof("let:") - 1) == 0) {
            int mark = sb->names.count;
            TSNode raw = cbm_find_child_by_kind(node, "expression");
            const char *alias = ts_node_is_null(raw) ? NULL : svelte_raw_child_text(ctx, raw);
            svelte_bind_pattern(ctx, sb, alias ? alias : text + sizeof("let:") - 1);
            svelte_push_mark(sb, depth - PAIR_LEN, mark);
            *skip = true;
        }
    }
}

/* Svelte calls from its markup (#3125): the host grammar keeps each expression
 * as svelte_raw_text, so they are re-parsed one by one, like a <script> body. */
static void parse_svelte_markup_expressions(CBMExtractCtx *ctx) {
    const TSLanguage *language = cbm_ts_language(CBM_LANG_TYPESCRIPT);
    if (!language || ctx->source_len < 0) {
        return;
    }
    TSParser *parser = ts_parser_new();
    if (!parser) {
        return;
    }
    svelte_binders_t sb = {.declared = svelte_component_names(ctx)};
    if (ts_parser_set_language(parser, language)) {
        TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
        uint32_t depth = 0;
        bool done = false;
        while (!done) {
            bool skip = false;
            svelte_visit(ctx, parser, &sb, ts_tree_cursor_current_node(&cursor), depth, &skip);
            if (!skip && ts_tree_cursor_goto_first_child(&cursor)) {
                depth++;
                continue;
            }
            for (;;) {
                svelte_pop_scopes(&sb, depth);
                if (ts_tree_cursor_goto_next_sibling(&cursor)) {
                    break;
                }
                if (!ts_tree_cursor_goto_parent(&cursor)) {
                    done = true;
                    break;
                }
                depth--;
            }
        }
        ts_tree_cursor_delete(&cursor);
    }
    cbm_free(CBM_MEM_CLASS_EXTRACT, (void *)sb.names.names);
    cbm_free(CBM_MEM_CLASS_EXTRACT, sb.marks);
    if (sb.declared) {
        cbm_ht_free(sb.declared);
    }
    ts_parser_delete(parser);
}

static void parse_embedded_imports(CBMExtractCtx *ctx) {
    const CBMLangSpec *spec = cbm_lang_spec(ctx->language);
    if (!spec || !spec->embedded_imports) {
        return;
    }
    /* The programs of a page are one module, whichever entry finds them, so the
     * names of object members count over all of them (cbm.h
     * CBM_JS_CALLBACK_QN_SUFFIX). */
    CBMHashTable *names = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, CBM_SZ_16);
    ctx->js_callback_names = names;
    for (const CBMEmbeddedLangSpec *e = spec->embedded_imports; e->script_node_type != NULL; e++) {
        parse_embedded_blocks(ctx, e);
    }
    ctx->js_callback_names = NULL;
    cbm_ht_free(names);
    if (ctx->language == CBM_LANG_SVELTE) {
        parse_svelte_markup_expressions(ctx);
    }
}

// Scala chains braceless clauses: `package a` followed by `package b` puts the
// file's symbols in a.b. Append every directly following braceless
// package_clause to the namespace already recorded from the first one. A
// braced clause (`package b { ... }`) scopes only its body and is left alone.
static void join_chained_scala_packages(CBMExtractCtx *ctx, TSTreeCursor *cursor) {
    while (ts_tree_cursor_goto_next_sibling(cursor)) {
        TSNode next = ts_tree_cursor_current_node(cursor);
        const char *next_kind = ts_node_type(next);
        if (strcmp(next_kind, "comment") == 0 || strcmp(next_kind, "block_comment") == 0) {
            continue;
        }
        if (strcmp(next_kind, "package_clause") != 0) {
            return;
        }
        TSNode body = next;
        if (find_first_descendant_of(next, "template_body", &body)) {
            return;
        }
        TSNode name_node = next;
        if (!find_first_descendant_of(next, "package_identifier", &name_node)) {
            return;
        }
        char *segment = cbm_node_text(ctx->arena, name_node, ctx->source);
        if (!segment || !segment[0]) {
            return;
        }
        ctx->result->namespace_name =
            cbm_arena_sprintf(ctx->arena, "%s.%s", ctx->result->namespace_name, segment);
    }
}

// --- Namespace / package declaration capture ---
// Java/Kotlin/C#/PHP put the file's symbols inside a namespace/package whose
// name is NOT reflected in the path-based QN scheme.  Capturing it lets the
// pipeline resolve `using App.Utils` / `import com.example.Foo` to the File
// node(s) that declare that namespace, which the path-derived QN alone cannot.
static void capture_namespace_decl(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    static const char *ns_kinds[] = {"namespace_declaration",             // C#
                                     "file_scoped_namespace_declaration", // C# 10
                                     "package_declaration",               // Java / Kotlin
                                     "package_header",                    // Kotlin
                                     "package_clause",                    // Scala
                                     "namespace_definition",              // PHP
                                     "groovy_package",                    // Groovy
                                     NULL};
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        if (!spec_type_matches(ns_kinds, kind)) {
            continue;
        }
        // The namespace name is the first qualified_name / scoped_identifier /
        // namespace_name / identifier descendant.
        static const char *name_kinds[] = {"qualified_name",
                                           "package_identifier",
                                           "scoped_identifier",
                                           "namespace_name",
                                           "dotted_identifier",
                                           "identifier",
                                           "dotted_name",
                                           "name",
                                           NULL};
        for (const char **nk = name_kinds; *nk; nk++) {
            TSNode nn = node;
            if (find_first_descendant_of(node, *nk, &nn)) {
                char *ns = cbm_node_text(a, nn, ctx->source);
                if (ns && ns[0]) {
                    ctx->result->namespace_name = ns;
                }
                break;
            }
        }
        if (ctx->result->namespace_name) {
            if (strcmp(kind, "package_clause") == 0) {
                join_chained_scala_packages(ctx, &cursor);
            }
            break;
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// The Java package of a .proto: `option java_package = "a.b";`, else its own
// `package a.b;`. The classes generated from its messages stand in it, so
// `import a.b.Order` is resolved to the file that has the message Order.
static void capture_java_package(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    bool more = ts_tree_cursor_goto_first_child(&cursor);
    for (bool option = false; more && !option; more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *kind = ts_node_type(node);
        bool package = strcmp(kind, "package") == 0;
        if (!package && strcmp(kind, "option") != 0) {
            continue;
        }
        const char *text = cbm_node_text(ctx->arena, node, ctx->source);
        const char *name = text ? strstr(text, package ? "package" : "java_package") : NULL;
        name = name && !package ? strpbrk(name, "\"'") : name;
        if (!name) {
            continue;
        }
        option = !package;
        name += package ? strlen("package") : 1;
        name += strspn(name, " \t\r\n");
        size_t len =
            strspn(name, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.");
        if (len > 0) {
            ctx->result->namespace_name = cbm_arena_strndup(ctx->arena, name, len);
        }
    }
    ts_tree_cursor_delete(&cursor);
}

// --- Hare imports ---
// tree-sitter-hare nests imports: module -> imports -> use_statement* ->
// identifier. The use_statement is not a root child, so a generic scan misses
// it. Descend into the `imports` container and take each use_statement's
// identifier text (a `::`-separated module path).
static void parse_hare_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "use_statement") == 0) {
            uint32_t nc = ts_node_named_child_count(node);
            for (uint32_t j = 0; j < nc; j++) {
                TSNode c = ts_node_named_child(node, j);
                const char *ck = ts_node_type(c);
                if (strcmp(ck, "identifier") == 0 || strcmp(ck, "scoped_identifier") == 0) {
                    char *mod = cbm_node_text(a, c, ctx->source);
                    if (mod && mod[0]) {
                        CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                        cbm_imports_push(&ctx->result->imports, a, imp);
                    }
                    break;
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Pascal imports ---
// tree-sitter-pascal: declUses (uses Foo, Bar, Baz;) is nested under
// unit -> interface (or implementation), NOT a root child, and carries one
// `moduleName` child per imported unit. DFS for declUses nodes and emit one
// import per moduleName.
static void parse_pascal_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "declUses") == 0) {
            uint32_t nc = ts_node_named_child_count(node);
            for (uint32_t j = 0; j < nc; j++) {
                TSNode c = ts_node_named_child(node, j);
                if (strcmp(ts_node_type(c), "moduleName") != 0) {
                    continue;
                }
                char *mod = cbm_node_text(a, c, ctx->source);
                if (mod && mod[0]) {
                    CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                    cbm_imports_push(&ctx->result->imports, a, imp);
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- PowerShell imports ---
// tree-sitter-powershell models `using module ./M` / `using namespace System.IO`
// as a plain `command` whose command_name is "using" — deeply nested under
// statement_list -> pipeline -> pipeline_chain. The module path is the LAST
// generic_token child of command_elements (after the "module"/"namespace"/
// "assembly" qualifier). DFS for such commands.
static void parse_powershell_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "command") == 0) {
            TSNode name = ts_node_child_by_field_name(node, TS_FIELD("command_name"));
            char *nm = ts_node_is_null(name) ? NULL : cbm_node_text(a, name, ctx->source);
            if (nm && strcmp(nm, "using") == 0) {
                /* Find the last generic_token anywhere under the command — that
                 * is the module path / namespace / assembly being imported. */
                TSNodeStack inner;
                ts_nstack_init(&inner, ctx, CBM_SZ_512);
                ts_nstack_push(&inner, node);
                const char *last_tok = NULL;
                uint32_t last_start = 0;
                while (inner.count > 0) {
                    TSNode c = ts_nstack_pop(&inner);
                    if (strcmp(ts_node_type(c), "generic_token") == 0) {
                        char *t = cbm_node_text(a, c, ctx->source);
                        uint32_t sb = ts_node_start_byte(c);
                        if (t && t[0] && strcmp(t, "module") != 0 && strcmp(t, "namespace") != 0 &&
                            strcmp(t, "assembly") != 0 && (last_tok == NULL || sb > last_start)) {
                            last_tok = t;
                            last_start = sb;
                        }
                    }
                    ts_nstack_push_children(&inner, c);
                }
                if (last_tok && last_tok[0]) {
                    CBMImport imp = {.local_name = path_last(a, last_tok),
                                     .module_path = (char *)last_tok};
                    cbm_imports_push(&ctx->result->imports, a, imp);
                }
            }
            continue; /* commands don't nest imports further */
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Lisp-family imports (Scheme, Racket) ---
// S-expression grammars model (import (lib ...)) / (require mod) / (load "f")
// as a `list` whose first named child is a `symbol` naming the form. Walk
// top-level lists; for import/require/load/use, take the remaining children as
// module references (a symbol, a string, or a nested list whose meaningful
// module symbol we take as-is).
static void lisp_push_module(CBMExtractCtx *ctx, TSNode mod_node) {
    CBMArena *a = ctx->arena;
    const char *mk = ts_node_type(mod_node);
    char *mod = NULL;
    if (strcmp(mk, "symbol") == 0 || strcmp(mk, "string") == 0 || strcmp(mk, "sym_lit") == 0 ||
        strcmp(mk, "str_lit") == 0 || strcmp(mk, "kwd_lit") == 0) {
        mod = strip_quotes(a, cbm_node_text(a, mod_node, ctx->source));
        /* Clojure/Fennel keyword module refs carry a leading ':' (e.g. `:util`,
         * `(require :util)`); strip it so the name matches the sibling file. */
        if (mod && mod[0] == ':') {
            mod = cbm_arena_strdup(a, mod + 1);
        }
    } else if (strcmp(mk, "list") == 0 || strcmp(mk, "list_lit") == 0 ||
               strcmp(mk, "vec_lit") == 0) {
        /* (only-in racket/math pi) → take first symbol after a leading keyword,
         * else join inner symbols with '/'. Simplest robust choice: the whole
         * list text minus the parens. */
        mod = cbm_node_text(a, mod_node, ctx->source);
        if (mod) {
            size_t len = strlen(mod);
            if (len >= 2 && mod[0] == '(' && mod[len - 1] == ')') {
                mod = cbm_arena_strndup(a, mod + 1, len - 2);
            }
        }
    }
    if (mod && mod[0]) {
        CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
        cbm_imports_push(&ctx->result->imports, a, imp);
    }
}

/* Strip a leading ':' from a lisp keyword/symbol token (Clojure/Fennel/CL
 * package keywords carry it: `:util` → `util`).  Returns an arena copy. */
static char *lisp_strip_kw(CBMArena *a, const char *s) {
    if (!s) {
        return NULL;
    }
    if (s[0] == ':') {
        s++;
    }
    return cbm_arena_strdup(a, s);
}

/* Record the file's declared namespace/package so the pipeline namespace map
 * can resolve `(:require ns)` / `(:use :pkg)` to the declaring file.  First
 * declaration wins (mirrors capture_namespace_decl). */
static void lisp_set_namespace(CBMExtractCtx *ctx, TSNode name_node) {
    CBMArena *a = ctx->arena;
    char *ns = lisp_strip_kw(a, cbm_node_text(a, name_node, ctx->source));
    if (ns && ns[0] && !ctx->result->namespace_name) {
        ctx->result->namespace_name = ns;
    }
}

/* Clojure `(ns app.core (:require [app.util :as u]) (:use app.io))` and Common
 * Lisp `(defpackage :main (:use :cl :util))` carry their dependency list inside
 * nested keyword clauses (`:require`/`:use`/`:import`).  Walk such a clause and
 * push each referenced module/package as an import.  `clause` is the
 * `(:require ...)` / `(:use ...)` list. */
static void lisp_push_clause_modules(CBMExtractCtx *ctx, TSNode clause) {
    uint32_t cc = ts_node_named_child_count(clause);
    for (uint32_t j = 1; j < cc; j++) { /* skip the leading keyword head */
        TSNode item = ts_node_named_child(clause, j);
        const char *ik = ts_node_type(item);
        /* `[app.util :as u]` — the module is the vector's first symbol. */
        if (strcmp(ik, "vec_lit") == 0 || strcmp(ik, "list_lit") == 0 || strcmp(ik, "list") == 0) {
            uint32_t vc = ts_node_named_child_count(item);
            if (vc > 0) {
                lisp_push_module(ctx, ts_node_named_child(item, 0));
            }
        } else {
            /* bare symbol/keyword: `:util`, `app.io`. */
            lisp_push_module(ctx, item);
        }
    }
}

/* The s-expression head symbol text, or NULL if the list has no symbol head. */
static char *lisp_head_text(CBMExtractCtx *ctx, TSNode list, TSNode *out_head) {
    if (ts_node_named_child_count(list) < 1) {
        return NULL;
    }
    TSNode head = ts_node_named_child(list, 0);
    const char *ht = ts_node_type(head);
    if (strcmp(ht, "symbol") != 0 && strcmp(ht, "sym_lit") != 0) {
        return NULL;
    }
    if (out_head) {
        *out_head = head;
    }
    return cbm_node_text(ctx->arena, head, ctx->source);
}

/* Process one s-expression list as a potential import/namespace form. */
static void lisp_process_list(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    (void)a;
    TSNode head = node;
    char *hn = lisp_head_text(ctx, node, &head);
    if (!hn) {
        return;
    }
    uint32_t nc = ts_node_named_child_count(node);

    /* Clojure namespace form: `(ns app.core (:require ...) (:use ...))`.
     * 2nd child is the namespace symbol; later keyword-headed lists are
     * dependency clauses. */
    if (strcmp(hn, "ns") == 0 && nc >= 2) {
        lisp_set_namespace(ctx, ts_node_named_child(node, 1));
        for (uint32_t j = 2; j < nc; j++) {
            TSNode clause = ts_node_named_child(node, j);
            const char *ck = ts_node_type(clause);
            if (strcmp(ck, "list_lit") == 0 || strcmp(ck, "list") == 0) {
                lisp_push_clause_modules(ctx, clause);
            }
        }
        return;
    }

    /* Common Lisp package form: `(defpackage :main (:use :cl :util) ...)`.
     * 2nd child is the package name keyword; nested `(:use ...)` lists name the
     * imported packages. */
    if (strcmp(hn, "defpackage") == 0 && nc >= 2) {
        lisp_set_namespace(ctx, ts_node_named_child(node, 1));
        for (uint32_t j = 2; j < nc; j++) {
            TSNode clause = ts_node_named_child(node, j);
            const char *ck = ts_node_type(clause);
            if (strcmp(ck, "list_lit") != 0 && strcmp(ck, "list") != 0) {
                continue;
            }
            /* Only `:use` / `:import-from` clauses denote dependencies. */
            char *chn = lisp_head_text(ctx, clause, NULL);
            if (chn && (strcmp(chn, ":use") == 0 || strstr(chn, "import-from"))) {
                lisp_push_clause_modules(ctx, clause);
            } else if (ts_node_named_child_count(clause) > 0) {
                TSNode ch0 = ts_node_named_child(clause, 0);
                const char *c0k = ts_node_type(ch0);
                /* CL `(:use ...)` head is a `kwd_lit`, not a symbol. */
                if (strcmp(c0k, "kwd_lit") == 0) {
                    char *kw = cbm_node_text(ctx->arena, ch0, ctx->source);
                    if (kw && (strstr(kw, "use") || strstr(kw, "import-from"))) {
                        lisp_push_clause_modules(ctx, clause);
                    }
                }
            }
        }
        return;
    }

    /* Common Lisp `(in-package :util)` also declares the file's package. */
    if (strcmp(hn, "in-package") == 0 && nc >= 2) {
        lisp_set_namespace(ctx, ts_node_named_child(node, 1));
        return;
    }

    /* Chialisp include/embed forms.
     *
     * `(include *standard-cl-26*)` selects a dialect; every `*...*` sigil is a
     * compiler directive, not a file dependency. The Chialisp compiler filters
     * these with its own `!name.starts_with("*")` check and so do we — recording
     * one as an import would invent a dependency on a file that does not exist.
     *
     * `(embed-file NAME kind "file")` / `(compile-file NAME "file")` DO create a
     * real dependency on the embedded/compiled artifact; the path is the string
     * argument. There is no dedicated EMBEDS edge type, so it is recorded as an
     * import — which is what it is for reachability. */
    if (ctx->language == CBM_LANG_CHIALISP) {
        if (strcmp(hn, "include") == 0) {
            for (uint32_t j = 1; j < nc; j++) {
                TSNode mod_node = ts_node_named_child(node, j);
                const char *mk = ts_node_type(mod_node);
                if (strcmp(mk, "symbol") == 0 || strcmp(mk, "sym_lit") == 0) {
                    char *sig = cbm_node_text(ctx->arena, mod_node, ctx->source);
                    if (sig && sig[0] == '*') {
                        continue; /* dialect sigil, not a file */
                    }
                }
                lisp_push_module(ctx, mod_node);
            }
            return;
        }
        if (strcmp(hn, "embed-file") == 0 || strcmp(hn, "compile-file") == 0) {
            /* the embedded/compiled path is the last string argument. */
            for (uint32_t j = nc; j-- > 1;) {
                TSNode arg = ts_node_named_child(node, j);
                const char *ak = ts_node_type(arg);
                if (strcmp(ak, "string") == 0 || strcmp(ak, "str_lit") == 0) {
                    lisp_push_module(ctx, arg);
                    break;
                }
            }
            return;
        }
    }

    /* Plain import head: `(require :util)`, `(import ...)`, `(use ...)`. */
    if (strcmp(hn, "import") == 0 || strcmp(hn, "require") == 0 || strcmp(hn, "load") == 0 ||
        strcmp(hn, "use") == 0 || strcmp(hn, "include") == 0) {
        for (uint32_t j = 1; j < nc; j++) {
            TSNode mod_node = ts_node_named_child(node, j);
            const char *mk = ts_node_type(mod_node);
            /* (require 'json) — the quoted datum is a `quote` wrapping a symbol. */
            if ((strcmp(mk, "quote") == 0 || strcmp(mk, "quoting_lit") == 0) &&
                ts_node_named_child_count(mod_node) > 0) {
                lisp_push_module(ctx, ts_node_named_child(mod_node, 0));
            } else {
                lisp_push_module(ctx, mod_node);
            }
        }
    }
}

/* Iteratively walk lisp lists.  Fennel binds requires inside other forms
 * (`(local util (require :util))`), so we must descend into every list, not
 * just root children. Stack-based (not recursive) to avoid deep-nesting stack
 * overflow, matching the other walkers in this file. */
static void parse_lisp_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *nt = ts_node_type(node);
        if (strcmp(nt, "list") == 0 || strcmp(nt, "list_lit") == 0) {
            lisp_process_list(ctx, node);
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Starlark imports ---
// load("//pkg:file.bzl", "sym", ...) — an expression_statement -> call whose
// function identifier is "load"; the first string argument is the module path.
static void parse_starlark_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "call") == 0) {
            TSNode fn = ts_node_child_by_field_name(node, TS_FIELD("function"));
            char *fname = ts_node_is_null(fn) ? NULL : cbm_node_text(a, fn, ctx->source);
            if (fname && strcmp(fname, "load") == 0) {
                TSNode args = ts_node_child_by_field_name(node, TS_FIELD("arguments"));
                if (!ts_node_is_null(args)) {
                    TSNode str = args;
                    if (find_first_descendant_of(args, "string", &str)) {
                        char *path = strip_quotes(a, cbm_node_text(a, str, ctx->source));
                        /* string node may carry string_start/_content/_end; if the
                         * stripped text still has quotes, fall back to content. */
                        if (path && path[0] && (path[0] == '"' || path[0] == '\'')) {
                            TSNode content = str;
                            if (find_first_descendant_of(str, "string_content", &content)) {
                                path = cbm_node_text(a, content, ctx->source);
                            }
                        }
                        if (path && path[0]) {
                            CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
                            cbm_imports_push(&ctx->result->imports, a, imp);
                        }
                    }
                }
            }
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Tcl imports ---
// source path / package require name — `command` nodes whose `name` field is
// "source" (file include) or "package" (package require). Take the first
// simple_word argument as the module.
static void parse_tcl_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "command") == 0) {
            TSNode name = ts_node_child_by_field_name(node, TS_FIELD("name"));
            char *nm = ts_node_is_null(name) ? NULL : cbm_node_text(a, name, ctx->source);
            if (nm && strcmp(nm, "source") == 0) {
                TSNode args = ts_node_child_by_field_name(node, TS_FIELD("arguments"));
                if (!ts_node_is_null(args)) {
                    uint32_t nc = ts_node_named_child_count(args);
                    for (uint32_t j = 0; j < nc; j++) {
                        TSNode c = ts_node_named_child(args, j);
                        char *mod = strip_quotes(a, cbm_node_text(a, c, ctx->source));
                        if (mod && mod[0]) {
                            CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                            cbm_imports_push(&ctx->result->imports, a, imp);
                            break;
                        }
                    }
                }
            }
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Teal imports ---
// Teal is a typed Lua dialect: `local m = require("mod")` — a function_call
// whose called_object identifier is "require"; the first string argument is the
// module. DFS for such calls (mirrors the Lua require pattern at AST level).
static void parse_teal_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "function_call") == 0) {
            TSNode callee = ts_node_child_by_field_name(node, "called_object", 13);
            char *cn = ts_node_is_null(callee) ? NULL : cbm_node_text(a, callee, ctx->source);
            if (cn && strcmp(cn, "require") == 0) {
                TSNode args = ts_node_child_by_field_name(node, TS_FIELD("arguments"));
                TSNode str = ts_node_is_null(args) ? node : args;
                if (!ts_node_is_null(args) && find_first_descendant_of(args, "string", &str)) {
                    char *mod = strip_quotes(a, cbm_node_text(a, str, ctx->source));
                    if (mod && mod[0] && (mod[0] == '"' || mod[0] == '\'')) {
                        TSNode content = str;
                        if (find_first_descendant_of(str, "string_content", &content)) {
                            mod = cbm_node_text(a, content, ctx->source);
                        }
                    }
                    if (mod && mod[0]) {
                        CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                        cbm_imports_push(&ctx->result->imports, a, imp);
                    }
                }
            }
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Bash / Zsh imports ---
// source file / . file — `command` nodes whose command_name is "source" or ".".
// The argument field carries the sourced path. Every other command is a call,
// not an import: read as an import, `set -e` imported "set", which the import
// resolver then bound to whatever project symbol is named set (a TSX method),
// and every `set` call in the script followed it.
static void parse_shell_source_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "command") == 0) {
            TSNode name = ts_node_child_by_field_name(node, TS_FIELD("name"));
            char *nm = ts_node_is_null(name) ? NULL : cbm_node_text(a, name, ctx->source);
            if (nm && (strcmp(nm, "source") == 0 || strcmp(nm, ".") == 0)) {
                TSNode arg = ts_node_child_by_field_name(node, TS_FIELD("argument"));
                if (ts_node_is_null(arg)) {
                    arg = ts_node_child_by_field_name(node, TS_FIELD("arguments"));
                }
                if (!ts_node_is_null(arg)) {
                    char *mod = strip_quotes(a, cbm_node_text(a, arg, ctx->source));
                    if (mod && mod[0]) {
                        CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                        cbm_imports_push(&ctx->result->imports, a, imp);
                    }
                }
            }
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Make imports: include / -include / sinclude FILE... ---
// Every name of an include directive -- outside recipes, conditionals
// included -- imports that file; its local name is the file's base name. A
// name holding a variable reference is known only to make and stays out.
// (The generic text fallback kept the directive's trailing newlines in the
// path and split it at the extension's dot.)
static void push_make_include(CBMExtractCtx *ctx, TSNode word) {
    CBMArena *a = ctx->arena;
    char *path = cbm_node_text(a, word, ctx->source);
    if (!path || !path[0] || strchr(path, '$')) {
        return;
    }
    const char *slash = strrchr(path, '/');
    CBMImport imp = {.local_name = slash ? slash + SKIP_ONE : path, .module_path = path};
    cbm_imports_push(&ctx->result->imports, a, imp);
}

static void parse_make_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *k = ts_node_type(node);
        if (strcmp(k, "recipe") == 0) {
            continue;
        }
        if (strcmp(k, "include_directive") != 0) {
            ts_nstack_push_children(&stack, node);
            continue;
        }
        TSNode names = ts_node_child_by_field_name(node, TS_FIELD("filenames"));
        if (ts_node_is_null(names)) {
            continue;
        }
        uint32_t n = ts_node_named_child_count(names);
        if (strcmp(ts_node_type(names), "list") != 0 || n == 0) {
            push_make_include(ctx, names);
            continue;
        }
        for (uint32_t i = 0; i < n; i++) {
            push_make_include(ctx, ts_node_named_child(names, i));
        }
    }
}

// --- CSS / SCSS imports ---
// CSS @import "x.css" and SCSS @use/@forward 'x' are top-level statements that
// carry a `string_value` (whose `string_content` is the unquoted path). The
// generic text fallback mangled these (kept the surrounding quotes), so the
// resolver couldn't match the target file. Extract the clean string content.
static void css_push_import_from_stmt(CBMExtractCtx *ctx, TSNode stmt) {
    CBMArena *a = ctx->arena;
    TSNode sv = stmt;
    if (!find_first_descendant_of(stmt, "string_value", &sv)) {
        /* CSS @import url("x") uses a `call_expression`/`plain_value`; fall back
         * to the first string node. */
        if (!find_first_descendant_of(stmt, "string_content", &sv)) {
            return;
        }
    }
    /* Prefer the inner string_content (already unquoted) when present. */
    TSNode content = sv;
    char *path = NULL;
    if (find_first_descendant_of(sv, "string_content", &content)) {
        path = cbm_node_text(a, content, ctx->source);
    } else {
        path = strip_quotes(a, cbm_node_text(a, sv, ctx->source));
    }
    if (!path || !path[0]) {
        return;
    }
    CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
    cbm_imports_push(&ctx->result->imports, a, imp);
}

static void parse_css_imports(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *k = ts_node_type(node);
        if (strcmp(k, "import_statement") == 0 || strcmp(k, "use_statement") == 0 ||
            strcmp(k, "forward_statement") == 0 || strcmp(k, "include_statement") == 0) {
            css_push_import_from_stmt(ctx, node);
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- HTML imports ---
// Mark src/href values (e.g. <script src="app.js"> and <link href="style.css">)
// as HTML URLs. Imports in inline scripts come from parse_embedded_imports.
static void html_extract_tag_src(CBMExtractCtx *ctx, TSNode tag) {
    CBMArena *a = ctx->arena;
    uint32_t nc = ts_node_named_child_count(tag);
    for (uint32_t j = 0; j < nc; j++) {
        TSNode attr = ts_node_named_child(tag, j);
        if (strcmp(ts_node_type(attr), "attribute") != 0) {
            continue;
        }
        TSNode name = ts_node_named_child_count(attr) > 0 ? ts_node_named_child(attr, 0) : attr;
        char *an = cbm_node_text(a, name, ctx->source);
        if (!an || (strcmp(an, "src") != 0 && strcmp(an, "href") != 0)) {
            continue;
        }
        TSNode val = attr;
        char *path = NULL;
        if (find_first_descendant_of(attr, "attribute_value", &val)) {
            path = cbm_node_text(a, val, ctx->source);
        }
        if (path && path[0]) {
            CBMImport imp = {
                .local_name = path_last(a, path),
                .module_path = path,
                .kind = CBM_IMPORT_KIND_HTML_URL,
            };
            cbm_imports_push(&ctx->result->imports, a, imp);
        }
    }
}

static void parse_html_imports(CBMExtractCtx *ctx) {
    /* First run the embedded-language walker (inline <script> JS imports). */
    parse_embedded_imports(ctx);

    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "start_tag") == 0 ||
            strcmp(ts_node_type(node), "self_closing_tag") == 0) {
            html_extract_tag_src(ctx, node);
        }
        ts_nstack_push_children(&stack, node);
    }
}

// Shared: push an import whose path is the (quote-stripped) text of `node`.
// Strips a leading "./" so relative-import resolution matches the sibling file.
static void push_path_import(CBMExtractCtx *ctx, TSNode node) {
    CBMArena *a = ctx->arena;
    char *path = strip_quotes(a, cbm_node_text(a, node, ctx->source));
    if (!path || !path[0]) {
        return;
    }
    /* Trim surrounding whitespace (some grammars include a leading space). */
    while (*path == ' ' || *path == '\t') {
        path++;
    }
    size_t len = strlen(path);
    while (len > 0 && (path[len - 1] == ' ' || path[len - 1] == '\t' || path[len - 1] == '\n')) {
        path[--len] = '\0';
    }
    if (!path[0]) {
        return;
    }
    CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
    cbm_imports_push(&ctx->result->imports, a, imp);
}

// Shared: find a node's clean string path — prefers an inner unquoted content
// child (string_content / str_literal / …); else an inner quoted `string`
// (whose quotes push_path_import strips); else the node's own text. Never falls
// back to text that still contains a directive keyword.
static void push_string_descendant_import(CBMExtractCtx *ctx, TSNode node) {
    TSNode hit = node;
    static const char *content_kinds[] = {
        "string_content",  "str_literal",     "slStringLiteralPart",
        "include_path",    "attribute_value", "path_fragment",
        "string_fragment", "literal_content", NULL};
    for (const char **k = content_kinds; *k; k++) {
        if (find_first_descendant_of(node, *k, &hit)) {
            push_path_import(ctx, hit);
            return;
        }
    }
    /* Quoted string nodes (Just/Pkl/Jsonnet variants): strip the quotes. */
    static const char *string_kinds[] = {"string",        "string_value",   "string_literal",
                                         "static_string", "stringConstant", NULL};
    for (const char **k = string_kinds; *k; k++) {
        if (find_first_descendant_of(node, *k, &hit)) {
            push_path_import(ctx, hit);
            return;
        }
    }
    push_path_import(ctx, node);
}

// --- CMake imports: include(path) / add_subdirectory(dir) ---
static void parse_cmake_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "normal_command") == 0) {
            TSNode id = ts_node_named_child_count(node) > 0 ? ts_node_named_child(node, 0) : node;
            char *cmd = cbm_node_text(a, id, ctx->source);
            if (cmd && (strcmp(cmd, "include") == 0 || strcmp(cmd, "add_subdirectory") == 0)) {
                TSNode args = cbm_find_child_by_kind(node, "argument_list");
                if (!ts_node_is_null(args)) {
                    uint32_t nc = ts_node_named_child_count(args);
                    for (uint32_t j = 0; j < nc; j++) {
                        TSNode arg = ts_node_named_child(args, j);
                        push_string_descendant_import(ctx, arg);
                        break; /* first argument is the module/dir */
                    }
                }
            }
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- BitBake imports: require/include path ---
static void parse_bitbake_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *k = ts_node_type(node);
        if (strcmp(k, "require_directive") == 0 || strcmp(k, "include_directive") == 0 ||
            strcmp(k, "inherit_directive") == 0) {
            push_string_descendant_import(ctx, node);
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Meson imports: subdir('name') → descend into name/meson.build ---
// Meson's subdir() includes a child directory's meson.build into the build.
// The grammar models a call as `function_expression` (id + argument_list).
// Find subdir() calls and push the directory name as the module path; the
// pipeline resolver maps "name" → "name/meson.build".
static void parse_meson_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *k = ts_node_type(node);
        /* tree-sitter-meson models a call as `normal_command` (identifier +
         * arguments) and string arguments as `string`. */
        if (strcmp(k, "normal_command") == 0) {
            uint32_t nc = ts_node_named_child_count(node);
            if (nc >= 1) {
                TSNode fn = ts_node_named_child(node, 0);
                char *fname = cbm_node_text(a, fn, ctx->source);
                if (fname && strcmp(fname, "subdir") == 0) {
                    TSNode str = node;
                    if (find_first_descendant_of(node, "string", &str)) {
                        char *path = strip_quotes(a, cbm_node_text(a, str, ctx->source));
                        if (path && path[0]) {
                            CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
                            cbm_imports_push(&ctx->result->imports, a, imp);
                        }
                    }
                }
            }
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Kconfig imports: source "path" ---
static void parse_kconfig_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (ts_node_is_named(node) && strcmp(ts_node_type(node), "source") == 0) {
            push_string_descendant_import(ctx, node);
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- GN imports: import("//path") ---
static void parse_gn_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "import_statement") == 0) {
            push_string_descendant_import(ctx, node);
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Just imports: import 'path' ---
static void parse_just_imports(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        if (strcmp(ts_node_type(node), "import") == 0) {
            push_string_descendant_import(ctx, node);
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- Nix imports: import ./path ---
static void parse_nix_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "apply_expression") == 0) {
            /* import <path> — the function position is the identifier "import",
             * the argument a path_expression / path_fragment / string. */
            TSNode fn = ts_node_named_child_count(node) > 0 ? ts_node_named_child(node, 0) : node;
            char *fname = cbm_node_text(a, fn, ctx->source);
            if (fname && strcmp(fname, "import") == 0 && ts_node_named_child_count(node) > 1) {
                TSNode arg = ts_node_named_child(node, 1);
                TSNode frag = arg;
                if (find_first_descendant_of(arg, "path_fragment", &frag) ||
                    find_first_descendant_of(arg, "string_content", &frag)) {
                    push_path_import(ctx, frag);
                } else {
                    push_path_import(ctx, arg);
                }
            }
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Jsonnet imports: import 'path' / importstr 'path' ---
static void parse_jsonnet_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *k = ts_node_type(node);
        if (ts_node_is_named(node) && (strcmp(k, "import") == 0 || strcmp(k, "importstr") == 0 ||
                                       strcmp(k, "importbin") == 0)) {
            push_string_descendant_import(ctx, node);
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Pkl imports: amends/extends/import "path" ---
static void parse_pkl_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *k = ts_node_type(node);
        if (strcmp(k, "extendsOrAmendsClause") == 0 || strcmp(k, "importClause") == 0 ||
            strcmp(k, "importExpr") == 0) {
            push_string_descendant_import(ctx, node);
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Nickel imports: import "path" ---
static void parse_nickel_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        /* The grammar emits an anonymous `import` token followed by a
         * static_string sibling. Detect any node carrying a static_string whose
         * preceding sibling text is "import". Simpler: scan children for the
         * "import" keyword token and take the next static_string. */
        uint32_t nc = ts_node_child_count(node);
        for (uint32_t j = 0; j + 1 < nc; j++) {
            TSNode c = ts_node_child(node, j);
            char *t = cbm_node_text(a, c, ctx->source);
            if (t && strcmp(t, "import") == 0) {
                for (uint32_t m = j + 1; m < nc; m++) {
                    TSNode s = ts_node_child(node, m);
                    if (strcmp(ts_node_type(s), "static_string") == 0) {
                        push_string_descendant_import(ctx, s);
                        break;
                    }
                }
            }
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Thrift imports: include "path" ---
static void parse_thrift_imports(CBMExtractCtx *ctx) {
    TSTreeCursor cursor = ts_tree_cursor_new(ctx->root);
    if (!ts_tree_cursor_goto_first_child(&cursor)) {
        ts_tree_cursor_delete(&cursor);
        return;
    }
    do {
        TSNode node = ts_tree_cursor_current_node(&cursor);
        const char *k = ts_node_type(node);
        if (strcmp(k, "include_statement") == 0 || strcmp(k, "cpp_include_statement") == 0) {
            push_string_descendant_import(ctx, node);
        }
    } while (ts_tree_cursor_goto_next_sibling(&cursor));
    ts_tree_cursor_delete(&cursor);
}

// --- Cap'n Proto imports: using X = import "path" ---
static void parse_capnp_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *k = ts_node_type(node);
        if (ts_node_is_named(node) &&
            (strcmp(k, "import_using") == 0 || strcmp(k, "import_path") == 0)) {
            push_string_descendant_import(ctx, node);
            continue; /* don't double-emit from nested import_path */
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- D imports: import module.path; (nested under module_def) ---
static void parse_dlang_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "import_declaration") == 0) {
            TSNode fqn = node;
            if (find_first_descendant_of(node, "module_fqn", &fqn)) {
                char *mod = cbm_node_text(a, fqn, ctx->source);
                if (mod && mod[0]) {
                    CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                    cbm_imports_push(&ctx->result->imports, a, imp);
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- TableGen imports: include "path.td" ---
static void parse_tablegen_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *k = ts_node_type(node);
        if (ts_node_is_named(node) &&
            (strcmp(k, "include_directive") == 0 || strcmp(k, "include") == 0)) {
            push_string_descendant_import(ctx, node);
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Crystal imports: require "./path" ---
static void parse_crystal_imports(CBMExtractCtx *ctx) {
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (ts_node_is_named(node) && strcmp(ts_node_type(node), "require") == 0) {
            push_string_descendant_import(ctx, node);
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- F# imports: open Module.Path ---
static void parse_fsharp_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *k = ts_node_type(node);
        if (strcmp(k, "import_decl") == 0 || strcmp(k, "open_expression") == 0) {
            TSNode id = node;
            if (find_first_descendant_of(node, "long_identifier", &id) ||
                find_first_descendant_of(node, "identifier", &id)) {
                char *mod = cbm_node_text(a, id, ctx->source);
                if (mod && mod[0]) {
                    CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                    cbm_imports_push(&ctx->result->imports, a, imp);
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Ada imports: with Pkg.Child; ---
static void parse_ada_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "with_clause") == 0) {
            uint32_t nc = ts_node_named_child_count(node);
            for (uint32_t j = 0; j < nc; j++) {
                TSNode c = ts_node_named_child(node, j);
                const char *ck = ts_node_type(c);
                if (strcmp(ck, "identifier") == 0 || strcmp(ck, "selected_component") == 0 ||
                    strcmp(ck, "name") == 0) {
                    char *mod = cbm_node_text(a, c, ctx->source);
                    if (mod && mod[0]) {
                        CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                        cbm_imports_push(&ctx->result->imports, a, imp);
                    }
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Elm imports: `import Module.Path [as X] [exposing (..)]` ---
// AST: file -> import_clause(moduleName: upper_case_qid). The module path maps
// to a sibling file (`import Utils` -> Utils.elm), resolved by the pipeline's
// sibling-file resolver.
static void parse_elm_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "import_clause") == 0) {
            TSNode name = node;
            if (find_first_descendant_of(node, "upper_case_qid", &name)) {
                char *mod = cbm_node_text(a, name, ctx->source);
                if (mod && mod[0]) {
                    /* Elm module dots map to directory separators on disk
                     * (Math.Util -> Math/Util.elm); '.'-> '/' so the sibling
                     * resolver builds the right path. */
                    for (char *p = mod; *p; p++) {
                        if (*p == '.') {
                            *p = '/';
                        }
                    }
                    CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                    cbm_imports_push(&ctx->result->imports, a, imp);
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Move imports: `use 0xADDR::module [::member];` ---
// AST: use_declaration with `argument: identifier` = the module name. The
// leading hex address parses as an error node but the module identifier is
// captured cleanly via the `argument` field. Resolves to a sibling file.
static void parse_move_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "use_declaration") == 0) {
            TSNode arg = ts_node_child_by_field_name(node, TS_FIELD("argument"));
            char *mod = NULL;
            if (!ts_node_is_null(arg)) {
                mod = cbm_node_text(a, arg, ctx->source);
            } else if (find_first_descendant_of(node, "identifier", &arg)) {
                mod = cbm_node_text(a, arg, ctx->source);
            }
            if (mod && mod[0]) {
                CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                cbm_imports_push(&ctx->result->imports, a, imp);
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Smali imports: `.super Lpkg/Name;` / `.implements Lpkg/Iface;` ---
// AST: super_directive / implements_directive -> class_identifier holding a JVM
// type descriptor `Lpkg/Name;`. Demangle the descriptor (drop leading 'L',
// trailing ';', '/'->'.') so the bare class name resolves to its sibling file.
static char *smali_demangle_descriptor(CBMArena *a, const char *desc) {
    if (!desc || !desc[0]) {
        return NULL;
    }
    const char *start = desc;
    if (start[0] == 'L') {
        start++;
    }
    size_t len = strlen(start);
    if (len > 0 && start[len - 1] == ';') {
        len--;
    }
    char *out = cbm_arena_strndup(a, start, len);
    if (out) {
        for (char *p = out; *p; p++) {
            if (*p == '/') {
                *p = '.';
            }
        }
    }
    return out;
}

static void parse_smali_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *k = ts_node_type(node);
        if (strcmp(k, "super_directive") == 0 || strcmp(k, "implements_directive") == 0) {
            TSNode cid = node;
            if (find_first_descendant_of(node, "class_identifier", &cid)) {
                char *mod = smali_demangle_descriptor(a, cbm_node_text(a, cid, ctx->source));
                if (mod && mod[0]) {
                    CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                    cbm_imports_push(&ctx->result->imports, a, imp);
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- TLA+ imports: `EXTENDS Foo, Bar` / `INSTANCE Foo` ---
// AST: extends -> identifier_ref* (one per extended module). Each module maps
// to a sibling `Foo.tla` file.
static void parse_tlaplus_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        const char *k = ts_node_type(node);
        if (strcmp(k, "extends") == 0 || strcmp(k, "instance") == 0) {
            uint32_t nc = ts_node_named_child_count(node);
            for (uint32_t j = 0; j < nc; j++) {
                TSNode c = ts_node_named_child(node, j);
                const char *ck = ts_node_type(c);
                if (strcmp(ck, "identifier_ref") == 0 || strcmp(ck, "identifier") == 0) {
                    char *mod = cbm_node_text(a, c, ctx->source);
                    if (mod && mod[0]) {
                        CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                        cbm_imports_push(&ctx->result->imports, a, imp);
                    }
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- VHDL imports: `use work.pkg.all;` ---
// AST: use_clause -> selected_name(library:, package:, ...). The `package`
// field names the imported package, which maps to a sibling file (math_pkg ->
// math_pkg.vhd) declaring `package math_pkg`. `library_clause` (`library work;`)
// names no file and is skipped.
static void parse_vhdl_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "use_clause") == 0) {
            TSNode sel = node;
            if (find_first_descendant_of(node, "selected_name", &sel)) {
                TSNode pkg = ts_node_child_by_field_name(sel, TS_FIELD("package"));
                char *mod = NULL;
                if (!ts_node_is_null(pkg)) {
                    mod = cbm_node_text(a, pkg, ctx->source);
                }
                if (mod && mod[0]) {
                    CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                    cbm_imports_push(&ctx->result->imports, a, imp);
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- WIT imports: `use types.{point};` / `use pkg/iface;` ---
// AST: use_item -> use_path(id...). The leading path segment names the imported
// interface/package, mapping to a sibling `types.wit` file.
static void parse_wit_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "use_item") == 0) {
            TSNode path = node;
            if (find_first_descendant_of(node, "use_path", &path)) {
                /* First `id` child of the path is the interface/package name. */
                TSNode idn = path;
                if (find_first_descendant_of(path, "id", &idn)) {
                    char *mod = cbm_node_text(a, idn, ctx->source);
                    if (mod && mod[0]) {
                        CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                        cbm_imports_push(&ctx->result->imports, a, imp);
                    }
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Smithy imports: `use com.example.common#Shape` ---
// AST: use_statement -> absolute_root_shape_id(namespace, identifier). Emit a
// dotted path `<namespace>.<Shape>` so the pipeline's symbol-name fallback links
// it to the declaring shape (a Class/Struct node) in the namespace's file.
static void parse_smithy_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "use_statement") == 0) {
            TSNode sid = node;
            if (find_first_descendant_of(node, "absolute_root_shape_id", &sid) ||
                find_first_descendant_of(node, "shape_id", &sid)) {
                char *mod = cbm_node_text(a, sid, ctx->source);
                if (mod && mod[0]) {
                    /* `com.example.common#Timestamp` -> dotted path so the last
                     * segment (Timestamp) resolves to the declaring shape. */
                    for (char *p = mod; *p; p++) {
                        if (*p == '#') {
                            *p = '.';
                        }
                    }
                    CBMImport imp = {.local_name = path_last(a, mod), .module_path = mod};
                    cbm_imports_push(&ctx->result->imports, a, imp);
                }
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Hyprlang imports: `source = ~/path/to/file.conf` ---
// AST: source -> string. Emit the referenced path; the pipeline's sibling-file
// resolver matches it (by full path, then by basename) to the included file.
static void parse_hyprlang_imports(CBMExtractCtx *ctx) {
    CBMArena *a = ctx->arena;
    TSNodeStack stack;
    ts_nstack_init(&stack, ctx, CBM_SZ_512);
    ts_nstack_push(&stack, ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (strcmp(ts_node_type(node), "source") == 0) {
            TSNode str = node;
            char *path = NULL;
            if (find_first_descendant_of(node, "string", &str)) {
                path = strip_quotes(a, cbm_node_text(a, str, ctx->source));
            } else {
                path = strip_quotes(a, cbm_node_text(a, node, ctx->source));
            }
            if (path && path[0]) {
                CBMImport imp = {.local_name = path_last(a, path), .module_path = path};
                cbm_imports_push(&ctx->result->imports, a, imp);
            }
            continue;
        }
        ts_nstack_push_children(&stack, node);
    }
}

// --- Main dispatch ---

void cbm_extract_imports(CBMExtractCtx *ctx) {
    switch (ctx->language) {
    case CBM_LANG_JAVA:
    case CBM_LANG_KOTLIN:
    case CBM_LANG_SCALA:
    case CBM_LANG_CSHARP:
    case CBM_LANG_VISUALBASIC:
    case CBM_LANG_PHP:
    case CBM_LANG_GROOVY:
        capture_namespace_decl(ctx);
        break;
    case CBM_LANG_PROTOBUF:
        capture_java_package(ctx);
        break;
    default:
        break;
    }
    switch (ctx->language) {
    case CBM_LANG_GO:
        parse_go_imports(ctx);
        break;
    case CBM_LANG_PYTHON:
        parse_python_imports(ctx);
        break;
    case CBM_LANG_JAVASCRIPT:
    case CBM_LANG_TYPESCRIPT:
    case CBM_LANG_TSX:
    case CBM_LANG_ARKTS:
        parse_es_imports(ctx);
        break;
    case CBM_LANG_JAVA:
        parse_java_imports(ctx);
        break;
    case CBM_LANG_KOTLIN:
        parse_kotlin_imports(ctx);
        break;
    case CBM_LANG_SCALA:
        parse_scala_imports(ctx);
        break;
    case CBM_LANG_CSHARP:
        parse_csharp_imports(ctx);
        break;
    case CBM_LANG_VISUALBASIC:
        parse_visual_basic_imports(ctx);
        break;
    case CBM_LANG_RUST:
        parse_rust_imports(ctx);
        break;
    case CBM_LANG_C:
    case CBM_LANG_CPP:
    case CBM_LANG_OBJC:
        parse_c_imports(ctx);
        break;
    case CBM_LANG_PHP:
        // PHP `use Foo\Bar;` is a namespace_use_declaration; require/include are
        // expression_statements.  parse_php_imports handles both.
        parse_php_imports(ctx);
        break;
    case CBM_LANG_RUBY:
        parse_ruby_imports(ctx);
        break;
    case CBM_LANG_LUA:
        parse_lua_imports(ctx);
        break;
    case CBM_LANG_R:
        parse_r_imports(ctx);
        break;
    case CBM_LANG_ELIXIR:
        // Elixir: import/use/alias/require are call nodes
        parse_generic_imports(ctx, "call");
        break;
    case CBM_LANG_BASH:
        parse_shell_source_imports(ctx);
        break;
    case CBM_LANG_MAKEFILE:
        parse_make_imports(ctx);
        break;
    case CBM_LANG_ZIG:
        parse_zig_imports(ctx);
        break;
    case CBM_LANG_ERLANG:
        parse_generic_imports(ctx, "module_attribute");
        break;
    case CBM_LANG_HASKELL:
        parse_haskell_imports(ctx);
        break;
    case CBM_LANG_OCAML:
        parse_generic_imports(ctx, "open_module");
        break;
    case CBM_LANG_CSS:
    case CBM_LANG_SCSS:
        parse_css_imports(ctx);
        break;
    case CBM_LANG_PERL:
        parse_perl_imports(ctx);
        break;
    case CBM_LANG_GROOVY:
        parse_generic_imports(ctx, "groovy_import");
        break;
    case CBM_LANG_SWIFT:
        parse_generic_imports(ctx, "import_declaration");
        break;
    case CBM_LANG_DART:
        parse_dart_imports(ctx);
        break;
    case CBM_LANG_LEAN:
        parse_generic_imports(ctx, "import");
        break;
    case CBM_LANG_FORM:
        parse_generic_imports(ctx, "include_directive");
        break;
    case CBM_LANG_MAGMA:
        parse_generic_imports(ctx, "load_statement");
        break;
    case CBM_LANG_VB6: // `Implements IFoo` is the only cross-module reference syntax
        parse_generic_imports(ctx, "implements_statement");
        break;
    case CBM_LANG_WOLFRAM:
        parse_wolfram_imports(ctx);
        break;
    case CBM_LANG_HARE:
        parse_hare_imports(ctx);
        break;
    case CBM_LANG_PASCAL:
        parse_pascal_imports(ctx);
        break;
    case CBM_LANG_POWERSHELL:
        parse_powershell_imports(ctx);
        break;
    case CBM_LANG_SCHEME:
    case CBM_LANG_RACKET:
    case CBM_LANG_EMACSLISP:
    case CBM_LANG_FENNEL:
    case CBM_LANG_COMMONLISP:
    case CBM_LANG_CLOJURE:
    case CBM_LANG_CHIALISP:
        parse_lisp_imports(ctx);
        break;
    case CBM_LANG_STARLARK:
        parse_starlark_imports(ctx);
        break;
    case CBM_LANG_TCL:
        parse_tcl_imports(ctx);
        break;
    case CBM_LANG_TEAL:
        parse_teal_imports(ctx);
        break;
    case CBM_LANG_ZSH:
        parse_shell_source_imports(ctx);
        break;
    case CBM_LANG_CMAKE:
        parse_cmake_imports(ctx);
        break;
    case CBM_LANG_BITBAKE:
        parse_bitbake_imports(ctx);
        break;
    case CBM_LANG_KCONFIG:
        parse_kconfig_imports(ctx);
        break;
    case CBM_LANG_GN:
        parse_gn_imports(ctx);
        break;
    case CBM_LANG_JUST:
        parse_just_imports(ctx);
        break;
    case CBM_LANG_MESON:
        parse_meson_imports(ctx);
        break;
    case CBM_LANG_NIX:
        parse_nix_imports(ctx);
        break;
    case CBM_LANG_JSONNET:
        parse_jsonnet_imports(ctx);
        break;
    case CBM_LANG_PKL:
        parse_pkl_imports(ctx);
        break;
    case CBM_LANG_NICKEL:
        parse_nickel_imports(ctx);
        break;
    case CBM_LANG_THRIFT:
        parse_thrift_imports(ctx);
        break;
    case CBM_LANG_CAPNP:
        parse_capnp_imports(ctx);
        break;
    case CBM_LANG_DLANG:
        parse_dlang_imports(ctx);
        break;
    case CBM_LANG_TABLEGEN:
        parse_tablegen_imports(ctx);
        break;
    case CBM_LANG_CRYSTAL:
        parse_crystal_imports(ctx);
        break;
    case CBM_LANG_FSHARP:
        parse_fsharp_imports(ctx);
        break;
    case CBM_LANG_ADA:
        parse_ada_imports(ctx);
        break;
    case CBM_LANG_ELM:
        parse_elm_imports(ctx);
        break;
    case CBM_LANG_MOVE:
        parse_move_imports(ctx);
        break;
    case CBM_LANG_SMALI:
        parse_smali_imports(ctx);
        break;
    case CBM_LANG_TLAPLUS:
        parse_tlaplus_imports(ctx);
        break;
    case CBM_LANG_VHDL:
        parse_vhdl_imports(ctx);
        break;
    case CBM_LANG_WIT:
        parse_wit_imports(ctx);
        break;
    case CBM_LANG_SMITHY:
        parse_smithy_imports(ctx);
        break;
    case CBM_LANG_HYPRLANG:
        parse_hyprlang_imports(ctx);
        break;
    /* Host languages whose tree-sitter grammar leaves <script> bodies as raw
     * text — re-parse the embedded slice via the embedded-language spec. */
    case CBM_LANG_HTML:
        parse_html_imports(ctx);
        break;
    case CBM_LANG_SVELTE:
    case CBM_LANG_VUE:
    case CBM_LANG_ASTRO:
        parse_embedded_imports(ctx);
        break;
    /* Tag-dialect CFML: <cfscript> bodies are opaque cf_script_content to the
     * cfml grammar; the embedded spec re-parses them as CFSCRIPT (#1412). */
    case CBM_LANG_CFML:
        parse_embedded_imports(ctx);
        parse_cfml_imports(ctx);
        break;
    case CBM_LANG_JULIA:
        parse_julia_imports(ctx);
        break;
    default:
        // Grammar-only languages with no dedicated parser: consume the
        // import_node_types declared in their CBMLangSpec generically.
        parse_spec_imports(ctx);
        break;
    }
}
