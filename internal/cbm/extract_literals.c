/*
 * extract_literals.c — TypeScript: the types that object literals are written with.
 *
 * `const ops: Store = { save() {} }` implements Store as a class does, and its members
 * override the methods of Store. For each such literal the file result holds one record
 * (CBMTypedLiteral): the names of its types, each with the declaration or the import it
 * means where it stands, and the keys that Omit and Pick take away. Its members refer to
 * the record (CBMDefinition.typed_literal), so a literal's types are read once, however
 * many members it has. The semantic pass draws the edges (pass_semantic.c).
 *
 * A name is looked up as TypeScript does, from the place where the type is written
 * outwards: type parameters, the types declared in a block, a namespace, the file, the
 * imports. What is found nowhere belongs to the platform, and nothing is guessed for it.
 */
#include "cbm.h"
#include "arena.h"
#include "helpers.h"
#include "foundation/constants.h"
#include "foundation/hash_table.h"
#include "foundation/mem_core.h"
#include "tree_sitter/api.h"

#include <stdint.h>
#include <stdio.h>
#include <string.h>

#ifdef CBM_ENABLE_TEST_SEAMS
#include <stdatomic.h>
static _Atomic uint64_t g_literal_work = 0;
uint64_t cbm_ts_literal_test_work(void) {
    return atomic_load_explicit(&g_literal_work, memory_order_relaxed);
}
/* One type, key, declaration or scope looked at. */
#define LITERAL_WORK() ((void)atomic_fetch_add_explicit(&g_literal_work, 1, memory_order_relaxed))
#else
#define LITERAL_WORK() ((void)0)
#endif

/* What a name of a scope stands for. An interface and a namespace may share one. */
enum {
    LIT_TYPE = 1 << 0,      /* a class, interface, enum or type alias */
    LIT_NAMESPACE = 1 << 1, /* `namespace N {}` */
    LIT_IMPORT = 1 << 2,
    LIT_ALIAS = 1 << 3, /* `import X = A.B`: hides a name, and has no node */
    LIT_PARAM = 1 << 4, /* a type parameter: the same, but N.Store is not one's member */
};

typedef struct lit_body {
    TSNode node;
    struct lit_body *next;
} lit_body_t;

typedef struct {
    int kinds;
    uint32_t line;      /* of the first type */
    lit_body_t *bodies; /* of the namespaces */
} lit_decl_t;

/* The scopes met so far, by what opens them, and the names of all of them. */
typedef struct CBMLiteralScopes {
    CBMHashTable *scopes;   /* key of the scope -> its number, or -1 when it declares nothing */
    CBMHashTable *names;    /* "number:name" -> lit_decl_t */
    CBMHashTable *literals; /* address of the object -> 1 + its record, or -1 for none */
    int count;
} CBMLiteralScopes;

static CBMArena *lit_scratch(const CBMExtractCtx *ctx) {
    return ctx->scratch ? ctx->scratch : ctx->arena;
}

static bool lit_kind(TSNode node, const char *kind) {
    return !ts_node_is_null(node) && strcmp(ts_node_type(node), kind) == 0;
}

static bool lit_kind_in(TSNode node, const char *const *kinds) {
    const char *kind = ts_node_is_null(node) ? "" : ts_node_type(node);
    for (; *kinds; kinds++) {
        if (strcmp(kind, *kinds) == 0) {
            return true;
        }
    }
    return false;
}

static bool lit_text_is(const CBMExtractCtx *ctx, TSNode node, const char *text) {
    uint32_t start = ts_node_is_null(node) ? 0 : ts_node_start_byte(node);
    size_t length = ts_node_is_null(node) ? 0 : ts_node_end_byte(node) - start;
    return length == strlen(text) && length > 0 && memcmp(ctx->source + start, text, length) == 0;
}

/* Named child `at`, comments not counted. */
static TSNode lit_child(TSNode node, uint32_t at) {
    uint32_t n = ts_node_is_null(node) ? 0 : ts_node_named_child_count(node);
    for (uint32_t i = 0; i < n; i++) {
        TSNode child = ts_node_named_child(node, i);
        if (!lit_kind(child, "comment") && at-- == 0) {
            return child;
        }
    }
    return (TSNode){0};
}

/* The last named child that is no comment. */
static TSNode lit_last_child(TSNode node) {
    uint32_t n = ts_node_is_null(node) ? 0 : ts_node_named_child_count(node);
    while (n > 0) {
        TSNode child = ts_node_named_child(node, --n);
        if (!lit_kind(child, "comment")) {
            return child;
        }
    }
    return (TSNode){0};
}

static TSNode lit_field(TSNode node, const char *field) {
    return ts_node_is_null(node)
               ? node
               : ts_node_child_by_field_name(node, field, (uint32_t)strlen(field));
}

/* ── Scopes ─────────────────────────────────────────────────────── */

static lit_decl_t *lit_declare(CBMExtractCtx *ctx, CBMLiteralScopes *s, int scope, TSNode name,
                               int kind) {
    CBMArena *a = lit_scratch(ctx);
    LITERAL_WORK();
    if (ts_node_is_null(name)) {
        return NULL;
    }
    uint32_t start = ts_node_start_byte(name);
    const char *key = cbm_arena_sprintf(a, "%d:%.*s", scope, (int)(ts_node_end_byte(name) - start),
                                        ctx->source + start);
    lit_decl_t *decl = key ? cbm_ht_get(s->names, key) : NULL;
    if (!decl && key) {
        decl = cbm_arena_calloc(a, sizeof(*decl));
        if (decl) {
            cbm_ht_set(s->names, key, decl);
        }
    }
    if (decl) {
        decl->kinds |= kind;
    }
    return decl;
}

/* The names of an import statement or clause. */
static bool lit_declare_import(CBMExtractCtx *ctx, CBMLiteralScopes *s, int scope, TSNode import) {
    static const char *const parts[] = {"import_clause", "named_imports", "namespace_import",
                                        "import_require_clause", NULL};
    bool any = false;
    TSTreeCursor cursor = ts_tree_cursor_new(import);
    bool more = ts_tree_cursor_goto_first_child(&cursor);
    for (; more; more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        TSNode part = ts_tree_cursor_current_node(&cursor);
        if (lit_kind(part, "identifier")) {
            any = lit_declare(ctx, s, scope, part, LIT_IMPORT) || any;
        } else if (lit_kind(part, "import_specifier")) {
            TSNode alias = lit_field(part, "alias");
            TSNode name = ts_node_is_null(alias) ? lit_field(part, "name") : alias;
            any = lit_declare(ctx, s, scope, name, LIT_IMPORT) || any;
        } else if (lit_kind_in(part, parts)) {
            /* a clause holds named imports, and those hold specifiers: three levels at most */
            any = lit_declare_import(ctx, s, scope, part) || any;
        }
    }
    ts_tree_cursor_delete(&cursor);
    return any;
}

/* The statement behind `export`, `declare` and, for a namespace, the expression statement that
 * the grammar puts around it. */
static TSNode lit_statement(TSNode node) {
    static const char *const around[] = {"export_statement", "ambient_declaration",
                                         "expression_statement", NULL};
    while (lit_kind_in(node, around)) {
        TSNode inner = lit_field(node, "declaration");
        node = ts_node_is_null(inner) ? lit_child(node, 0) : inner;
    }
    return node;
}

/* `namespace N` and the older `module N`, but not `declare module 'name'`. */
static bool lit_is_namespace(TSNode node) {
    return lit_kind(node, "internal_module") ||
           (lit_kind(node, "module") && !lit_kind(lit_field(node, "name"), "string"));
}

static bool lit_declare_statement(CBMExtractCtx *ctx, CBMLiteralScopes *s, int scope, TSNode node) {
    static const char *const types[] = {"class_declaration",      "abstract_class_declaration",
                                        "interface_declaration",  "enum_declaration",
                                        "type_alias_declaration", NULL};
    LITERAL_WORK();
    if (lit_kind(node, "import_statement")) {
        return lit_declare_import(ctx, s, scope, node);
    }
    node = lit_statement(node);
    if (lit_kind(node, "import_alias")) {
        return lit_declare(ctx, s, scope, lit_child(node, 0), LIT_ALIAS) != NULL;
    }
    if (lit_kind_in(node, types)) {
        lit_decl_t *decl = lit_declare(ctx, s, scope, lit_field(node, "name"), LIT_TYPE);
        if (decl && decl->line == 0) {
            decl->line = ts_node_start_point(node).row + TS_LINE_OFFSET;
        }
        return decl != NULL;
    }
    if (!lit_is_namespace(node)) {
        return false;
    }
    TSNode name = lit_field(node, "name");
    bool nested = lit_kind(name, "nested_identifier"); /* `namespace A.B` declares A */
    while (lit_kind(name, "nested_identifier")) {
        name = lit_child(name, 0);
    }
    lit_decl_t *decl = lit_declare(ctx, s, scope, name, LIT_NAMESPACE);
    lit_body_t *body = decl && !nested ? cbm_arena_alloc(lit_scratch(ctx), sizeof(*body)) : NULL;
    if (body) {
        *body = (lit_body_t){lit_field(node, "body"), decl->bodies};
        decl->bodies = body;
    }
    return decl != NULL;
}

static bool lit_declare_children(CBMExtractCtx *ctx, CBMLiteralScopes *s, int scope, TSNode node) {
    if (ts_node_is_null(node)) {
        return false;
    }
    static const char *const cases[] = {"switch_case", "switch_default", NULL};
    bool any = false;
    bool params = lit_kind(node, "type_parameters");
    TSTreeCursor cursor = ts_tree_cursor_new(node);
    bool more = ts_tree_cursor_goto_first_child(&cursor);
    for (; more; more = ts_tree_cursor_goto_next_sibling(&cursor)) {
        TSNode child = ts_tree_cursor_current_node(&cursor);
        if (params && lit_kind(child, "type_parameter")) {
            any = lit_declare(ctx, s, scope, lit_field(child, "name"), LIT_PARAM) || any;
        } else if (!params && lit_kind_in(child, cases)) { /* the body of a switch is one scope */
            any = lit_declare_children(ctx, s, scope, child) || any;
        } else if (!params && ts_node_is_named(child)) {
            any = lit_declare_statement(ctx, s, scope, child) || any;
        }
    }
    ts_tree_cursor_delete(&cursor);
    return any;
}

/* The number of the scope that `node` opens, or -1 when it declares no name. A namespace of
 * the scope `outer` is one scope with the other blocks of its name (`same`). */
static int lit_scope(CBMExtractCtx *ctx, CBMLiteralScopes *s, TSNode node, int outer,
                     const char *name, const lit_decl_t *same) {
    char address[CBM_SZ_64];
    const char *key = address;
    if (same) {
        key = cbm_arena_sprintf(lit_scratch(ctx), "%d/%s", outer, name);
    } else {
        snprintf(address, sizeof(address), "%p", node.id);
    }
    LITERAL_WORK();
    intptr_t known = key ? (intptr_t)cbm_ht_get(s->scopes, key) : -1;
    if (known) {
        return (int)known;
    }
    int scope = s->count + SKIP_ONE;
    bool any = false;
    if (same) {
        for (const lit_body_t *b = same->bodies; b; b = b->next) {
            any = lit_declare_children(ctx, s, scope, b->node) || any;
        }
    } else {
        any = lit_declare_children(ctx, s, scope, node);
    }
    s->count += any;
    const char *kept = same ? key : cbm_arena_strdup(lit_scratch(ctx), key);
    if (kept) {
        cbm_ht_set(s->scopes, kept, (void *)(intptr_t)(any ? scope : -1));
    }
    return any ? scope : -1;
}

/* A scope around the place where a type is written, the innermost first. */
typedef struct lit_place {
    int scope;
    const char *path; /* of the namespaces around: "" or "A.B." */
    bool local;       /* in a function or a block: a name of its own may be declared twice */
    struct lit_place *outer;
} lit_place_t;

static const lit_decl_t *lit_lookup(const CBMLiteralScopes *s, const lit_place_t *place,
                                    const char *name, size_t length) {
    char small[CBM_SZ_256];
    LITERAL_WORK();
    int n = snprintf(small, sizeof(small), "%d:%.*s", place->scope, (int)length, name);
    if (n < (int)sizeof(small)) {
        return cbm_ht_get(s->names, small);
    }
    char *key = cbm_alloc(CBM_MEM_CLASS_EXTRACT, (size_t)n + SKIP_ONE);
    if (!key) {
        return NULL;
    }
    snprintf(key, (size_t)n + SKIP_ONE, "%d:%.*s", place->scope, (int)length, name);
    const lit_decl_t *decl = cbm_ht_get(s->names, key);
    cbm_free(CBM_MEM_CLASS_EXTRACT, key);
    return decl;
}

/* The declaration that the name `node` means at `place`, which becomes its scope; of a name
 * with dots the first part, which is a namespace or an import. NULL: none of the file. */
static const lit_decl_t *lit_find(const CBMExtractCtx *ctx, const CBMLiteralScopes *s, TSNode node,
                                  const lit_place_t **place, bool *dotted) {
    const char *name = ctx->source + ts_node_start_byte(node);
    size_t length = ts_node_end_byte(node) - ts_node_start_byte(node);
    const char *dot = memchr(name, '.', length);
    *dotted = dot != NULL;
    int wanted = LIT_IMPORT | LIT_ALIAS | (dot ? LIT_NAMESPACE : LIT_TYPE | LIT_PARAM);
    length = dot ? (size_t)(dot - name) : length;
    while (length > 0 && (name[length - SKIP_ONE] == ' ' || name[length - SKIP_ONE] == '\n')) {
        length--;
    }
    for (; *place; *place = (*place)->outer) {
        const lit_decl_t *decl = lit_lookup(s, *place, name, length);
        if (decl && (decl->kinds & wanted)) {
            return decl;
        }
    }
    return NULL;
}

/* ── The type of a literal ──────────────────────────────────────── */

/* The type of `x as T`, `x satisfies T` and `<T>x`. */
static TSNode lit_cast_type(TSNode node) {
    static const char *const behind[] = {"as_expression", "satisfies_expression", NULL};
    return lit_kind_in(node, behind)          ? lit_last_child(node)
           : lit_kind(node, "type_assertion") ? lit_child(lit_child(node, 0), 0)
                                              : (TSNode){0};
}

/* What is between the root and a literal: the node that gives the literal its type. */
static TSNode lit_giver(const CBMExtractCtx *ctx, TSNode object) {
    static const char *const functions[] = {"function_declaration",
                                            "function_expression",
                                            "arrow_function",
                                            "method_definition",
                                            "generator_function_declaration",
                                            "generator_function",
                                            NULL};
    static const char *const holders[] = {"variable_declarator", "required_parameter",
                                          "optional_parameter", NULL};
    static const char *const casts[] = {"as_expression", "satisfies_expression", "type_assertion",
                                        NULL};
    static const char *const same_value[] = {"parenthesized_expression", "non_null_expression",
                                             NULL};
    TSNode function = {0};
    TSNode giver = {0};
    /* One way down instead of a climb: every step up starts at the root again. */
    for (TSNode at = ctx->root; !ts_node_eq(at, object);) {
        TSNode next = ts_node_child_with_descendant(at, object);
        if (ts_node_is_null(next)) {
            return next;
        }
        if (lit_kind_in(at, functions)) {
            function = at;
            giver = lit_kind(at, "arrow_function") && ts_node_eq(lit_field(at, "body"), next)
                        ? at
                        : (TSNode){0};
        } else if (lit_kind(at, "return_statement")) {
            giver = function;
        } else if (lit_kind_in(at, holders)) {
            giver = ts_node_eq(lit_field(at, "value"), next) ? at : (TSNode){0};
        } else if (lit_kind_in(at, casts)) {
            /* `as const` names no type, and `as unknown as Store` the one behind it */
            TSNode type = lit_cast_type(at);
            giver = ts_node_is_null(type) || ts_node_eq(type, next) ||
                            lit_text_is(ctx, type, "unknown") || lit_text_is(ctx, type, "any") ||
                            lit_text_is(ctx, type, "const")
                        ? giver
                        : at;
        } else if (lit_kind(at, "ternary_expression")) {
            giver = ts_node_eq(lit_field(at, "condition"), next) ? (TSNode){0} : giver;
        } else if (lit_kind(at, "binary_expression")) {
            TSNode op = lit_field(at, "operator");
            bool value = lit_kind(op, "||") || lit_kind(op, "??") ||
                         (lit_kind(op, "&&") && ts_node_eq(lit_field(at, "right"), next));
            giver = value ? giver : (TSNode){0};
        } else if (!lit_kind_in(at, same_value)) {
            giver = (TSNode){0};
        }
        at = next;
    }
    return giver;
}

/* The scopes around the type of `giver`, the innermost first. The parameters of a function
 * are in sight of its result type, the types declared in its body are not. */
static const lit_place_t *lit_places(CBMExtractCtx *ctx, CBMLiteralScopes *s, TSNode giver) {
    static const char *const blocks[] = {"statement_block", "switch_body", NULL};
    CBMArena *a = lit_scratch(ctx);
    lit_place_t *place = NULL;
    const char *path = "";
    bool local = false;
    for (TSNode at = ctx->root; !ts_node_is_null(at);) {
        bool last = ts_node_eq(at, giver);
        TSNode next = last ? (TSNode){0} : ts_node_child_with_descendant(at, giver);
        int scope = -1;
        TSNode params = lit_field(at, "type_parameters");
        if (!place || lit_kind_in(at, blocks)) {
            scope = lit_scope(ctx, s, at, 0, NULL, NULL);
        } else if (!ts_node_is_null(params)) {
            scope = lit_scope(ctx, s, params, 0, NULL, NULL);
            local = true;
        } else if (lit_is_namespace(at)) {
            TSNode name = lit_field(at, "name");
            TSNode body = lit_field(at, "body");
            const char *text = ts_node_is_null(name) ? NULL : cbm_node_text(a, name, ctx->source);
            const lit_decl_t *decl = text ? lit_lookup(s, place, text, strlen(text)) : NULL;
            bool merged = decl && decl->bodies;
            scope = lit_scope(ctx, s, body, place->scope, text, merged ? decl : NULL);
            const char *longer = text ? cbm_arena_sprintf(a, "%s%s.", path, text) : NULL;
            path = longer ? longer : path;
            /* the block of the body is no scope of its own */
            next = !ts_node_is_null(body) && ts_node_eq(next, body)
                       ? ts_node_child_with_descendant(body, giver)
                       : next;
        }
        /* a place without names is left out, but for the file's own, which starts the list */
        if (!place || scope > 0) {
            lit_place_t *inner = cbm_arena_alloc(a, sizeof(*inner));
            if (!inner) {
                return NULL;
            }
            *inner = (lit_place_t){scope, path, local, place};
            place = inner;
        }
        local = local || lit_kind(next, "statement_block") || lit_kind(next, "switch_body");
        at = next;
    }
    return place;
}

/* The type that `giver` writes for its value: of a function its result, and of an async one
 * what the result promises. None for a generator, whose return is no value of its type. */
static TSNode lit_written_type(const CBMExtractCtx *ctx, const CBMLiteralScopes *s, TSNode giver,
                               const lit_place_t *place) {
    TSNode cast = lit_cast_type(giver);
    if (!ts_node_is_null(cast)) {
        return cast;
    }
    TSNode annotation = lit_field(giver, "type");
    if (!ts_node_is_null(annotation)) {
        return lit_child(annotation, 0);
    }
    TSNode type = lit_child(lit_field(giver, "return_type"), 0);
    bool is_async = false;
    for (uint32_t i = 0; !ts_node_is_null(type) && i < ts_node_child_count(giver); i++) {
        TSNode child = ts_node_child(giver, i);
        if (lit_kind(child, "*")) {
            return (TSNode){0};
        }
        if (lit_kind(child, "formal_parameters") || lit_kind(child, "identifier")) {
            break;
        }
        is_async = is_async || lit_kind(child, "async");
    }
    if (!is_async) {
        return type;
    }
    TSNode name = lit_field(type, "name");
    bool dotted = false;
    return lit_kind(type, "generic_type") && lit_text_is(ctx, name, "Promise") &&
                   !lit_find(ctx, s, name, &place, &dotted)
               ? lit_child(lit_field(type, "type_arguments"), 0)
               : (TSNode){0};
}

/* Of `A | null`, the one side that an object can be; none when there are several. */
static TSNode lit_only_object_side(const CBMExtractCtx *ctx, TSNode type) {
    static const char *const no_object[] = {
        "literal_type", "template_literal_type", "function_type", "array_type", "tuple_type", NULL};
    TSNode only = {0};
    while (!ts_node_is_null(type)) {
        LITERAL_WORK();
        bool more = lit_kind(type, "union_type");
        TSNode side = more ? lit_last_child(type) : type;
        TSNode next = more ? lit_child(type, 0) : (TSNode){0};
        if (ts_node_is_null(side)) {
            break;
        }
        if (more && ts_node_eq(side, next)) { /* `| A | B` starts with one */
            type = next;
            continue;
        }
        TSNode inner = side;
        while (lit_kind(inner, "parenthesized_type")) {
            inner = lit_child(inner, 0);
        }
        bool open = lit_text_is(ctx, inner, "any") || lit_text_is(ctx, inner, "unknown") ||
                    lit_text_is(ctx, inner, "object");
        if (!lit_kind_in(inner, no_object) && (!lit_kind(inner, "predefined_type") || open)) {
            if (!ts_node_is_null(only)) {
                return (TSNode){0};
            }
            only = side;
        }
        type = next;
    }
    return only;
}

typedef struct {
    const char **items;
    int count;
    int cap;
} lit_strings_t;

static bool lit_add_string(CBMArena *a, lit_strings_t *to, const char *text) {
    if (to->count + SKIP_ONE >= to->cap) { /* room for the NULL behind the last one */
        int cap = to->cap ? to->cap * PAIR_LEN : CBM_SZ_8;
        const char **grown = cbm_arena_alloc(a, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return false;
        }
        if (to->count > 0) {
            memcpy(grown, to->items, (size_t)to->count * sizeof(*grown));
        }
        to->items = grown;
        to->cap = cap;
    }
    to->items[to->count++] = text;
    to->items[to->count] = NULL;
    return text != NULL;
}

/* The keys of `Omit<T, keys>` and `Pick<T, keys>`, or NULL when they are not all written as
 * plain strings, so that they stand elsewhere. */
static const char **lit_keys(CBMExtractCtx *ctx, TSNode keys) {
    lit_strings_t list = {0};
    for (TSNode rest = keys; !ts_node_is_null(rest);) {
        LITERAL_WORK();
        TSNode key = rest;
        TSNode next = {0};
        if (lit_kind(rest, "union_type") || lit_kind(rest, "parenthesized_type")) {
            key = lit_last_child(rest);
            next = lit_child(rest, 0);
            if (ts_node_eq(key, next)) {
                rest = next;
                continue;
            }
        }
        TSNode string = lit_kind(key, "literal_type") ? lit_child(key, 0) : key;
        TSNode text = lit_kind(string, "string") && ts_node_named_child_count(string) == SKIP_ONE
                          ? lit_child(string, 0)
                          : (TSNode){0};
        if (!lit_kind(text, "string_fragment") ||
            !lit_add_string(ctx->arena, &list, cbm_node_text(ctx->arena, text, ctx->source))) {
            return NULL;
        }
        rest = next;
    }
    return list.items;
}

/* ── One record per literal ─────────────────────────────────────── */

typedef struct lit_todo {
    TSNode type;
    int filter; /* 1 + the Omit or Pick around it, 0: none */
    struct lit_todo *next;
} lit_todo_t;

static lit_todo_t *lit_push(CBMExtractCtx *ctx, lit_todo_t *list, TSNode type, int filter) {
    lit_todo_t *todo =
        ts_node_is_null(type) ? NULL : cbm_arena_alloc(lit_scratch(ctx), sizeof(*todo));
    if (!todo) {
        return list;
    }
    *todo = (lit_todo_t){type, filter, list};
    return todo;
}

typedef struct {
    CBMTypedLiteral record;
    int types_cap;
    int filters_cap;
} lit_build_t;

static void *lit_grow(CBMArena *a, void *items, int count, int *cap, size_t size) {
    if (count < *cap) {
        return items;
    }
    int more = *cap ? *cap * PAIR_LEN : PAIR_LEN;
    void *grown = cbm_arena_alloc(a, (size_t)more * size);
    if (grown) {
        if (count > 0) {
            memcpy(grown, items, (size_t)count * size);
        }
        *cap = more;
    }
    return grown;
}

/* The type `node` of the file: what its name means at `place`. */
static void lit_add_type(CBMExtractCtx *ctx, const CBMLiteralScopes *s, lit_build_t *b, TSNode node,
                         const lit_place_t *place, int filter) {
    bool dotted = false;
    const lit_decl_t *decl = lit_find(ctx, s, node, &place, &dotted);
    bool page = !decl && ctx->js_callback_names; /* another script block may declare it */
    if (!page && (!decl || (decl->kinds & (LIT_ALIAS | (dotted ? 0 : LIT_PARAM))))) {
        return;
    }
    const char *name = cbm_node_text(ctx->arena, node, ctx->source);
    CBMLiteralType type = {.filter = filter};
    if (decl && (decl->kinds & (dotted ? LIT_NAMESPACE : LIT_TYPE))) {
        type.name = name && place->path[0]
                        ? cbm_arena_sprintf(ctx->arena, "%s%s", place->path, name)
                        : name;
        type.line = !dotted && place->local ? decl->line : 0;
    } else {
        type.name = name;
        type.from = page ? CBM_LITERAL_TYPE_OF_PAGE : CBM_LITERAL_TYPE_IMPORTED;
    }
    CBMLiteralType *types = type.name ? lit_grow(ctx->arena, b->record.types, b->record.type_count,
                                                 &b->types_cap, sizeof(*types))
                                      : NULL;
    if (types) {
        b->record.types = types;
        types[b->record.type_count++] = type;
    }
}

/* Partial, Required, Readonly and NonNullable are the type they wrap; Omit and Pick are it for
 * the members they leave. Type arguments of any other type are dropped. A type of the file or
 * an import that has one of these names is that type. */
static lit_todo_t *lit_generic(CBMExtractCtx *ctx, const CBMLiteralScopes *s, lit_build_t *b,
                               const lit_todo_t *at, const lit_place_t *place, lit_todo_t *todo) {
    static const char *const whole[] = {"Partial", "Required", "Readonly", "NonNullable", NULL};
    TSNode name = lit_field(at->type, "name");
    TSNode args = lit_field(at->type, "type_arguments");
    bool omit = lit_text_is(ctx, name, "Omit");
    bool pick = lit_text_is(ctx, name, "Pick");
    bool wraps = omit || pick;
    for (const char *const *w = whole; *w && !wraps; w++) {
        wraps = lit_text_is(ctx, name, *w);
    }
    const lit_place_t *own = place;
    bool dotted = false;
    if (!wraps || lit_find(ctx, s, name, &own, &dotted)) {
        return lit_push(ctx, todo, name, at->filter);
    }
    int filter = at->filter;
    if (omit || pick) {
        const char **keys = lit_keys(ctx, lit_child(args, SKIP_ONE));
        CBMLiteralFilter *filters =
            keys ? lit_grow(ctx->arena, b->record.filters, b->record.filter_count, &b->filters_cap,
                            sizeof(*filters))
                 : NULL;
        if (!filters) {
            return todo;
        }
        b->record.filters = filters;
        filters[b->record.filter_count++] =
            (CBMLiteralFilter){.keys = keys, .outer = filter, .pick = pick};
        filter = b->record.filter_count;
    }
    return lit_push(ctx, todo, lit_child(args, 0), filter);
}

/* The types that the members of an object literal implement, when `giver` writes its type. */
static int ts_literal_member_type(CBMExtractCtx *ctx, CBMLiteralScopes *s, TSNode giver) {
    const lit_place_t *place = lit_places(ctx, s, giver);
    TSNode type = place ? lit_written_type(ctx, s, giver, place) : (TSNode){0};
    lit_build_t b = {0};
    for (lit_todo_t *todo = lit_push(ctx, NULL, type, 0); todo;) {
        const lit_todo_t *at = todo;
        TSNode t = at->type;
        todo = todo->next;
        LITERAL_WORK();
        if (lit_kind(t, "parenthesized_type")) {
            todo = lit_push(ctx, todo, lit_child(t, 0), at->filter);
        } else if (lit_kind(t, "union_type")) {
            todo = lit_push(ctx, todo, lit_only_object_side(ctx, t), at->filter);
        } else if (lit_kind(t, "intersection_type")) {
            TSNode right = lit_last_child(t);
            TSNode left = lit_child(t, 0);
            todo = lit_push(ctx, todo, right, at->filter);
            todo = ts_node_eq(left, right) ? todo : lit_push(ctx, todo, left, at->filter);
        } else if (lit_kind(t, "generic_type")) {
            todo = lit_generic(ctx, s, &b, at, place, todo);
        } else if (lit_kind(t, "type_identifier") || lit_kind(t, "nested_type_identifier")) {
            lit_add_type(ctx, s, &b, t, place, at->filter);
        }
    }
    if (b.record.type_count == 0) {
        return -1;
    }
    CBMTypedLiteralArray *to = &ctx->result->typed_literals;
    CBMTypedLiteral *items = lit_grow(ctx->arena, to->items, to->count, &to->cap, sizeof(*items));
    if (!items) {
        return -1;
    }
    to->items = items;
    items[to->count++] = b.record;
    return to->count;
}

static CBMLiteralScopes *lit_scopes(CBMExtractCtx *ctx) {
    if (!ctx->ts_literals) {
        CBMLiteralScopes *s = cbm_arena_calloc(lit_scratch(ctx), sizeof(*s));
        if (!s) {
            return NULL;
        }
        s->scopes = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, CBM_SZ_16);
        s->names = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, CBM_SZ_64);
        s->literals = cbm_ht_create_in(CBM_MEM_CLASS_EXTRACT, CBM_SZ_64);
        ctx->ts_literals = s;
    }
    CBMLiteralScopes *s = ctx->ts_literals;
    return s->scopes && s->names && s->literals ? s : NULL;
}

void cbm_ts_note_literal_member(CBMExtractCtx *ctx, TSNode object, CBMDefinition *def) {
    if ((ctx->language != CBM_LANG_TYPESCRIPT && ctx->language != CBM_LANG_TSX) || !def->name ||
        strcmp(def->name, "constructor") == 0) {
        return;
    }
    CBMLiteralScopes *s = lit_scopes(ctx);
    if (!s) {
        return;
    }
    /* Members of a literal may stand on both sides of another literal's. */
    char key[CBM_SZ_64];
    snprintf(key, sizeof(key), "%p", object.id);
    intptr_t record = (intptr_t)cbm_ht_get(s->literals, key);
    if (!record) {
        TSNode giver = lit_giver(ctx, object);
        record = ts_node_is_null(giver) ? -1 : ts_literal_member_type(ctx, s, giver);
        const char *kept = cbm_arena_strdup(lit_scratch(ctx), key);
        if (kept) {
            cbm_ht_set(s->literals, kept, (void *)record);
        }
    }
    def->typed_literal = record > 0 ? (int)record : 0;
}

void cbm_ts_literals_done(CBMExtractCtx *ctx) {
    CBMLiteralScopes *s = ctx->ts_literals;
    if (s) {
        cbm_ht_free(s->scopes);
        cbm_ht_free(s->names);
        cbm_ht_free(s->literals);
        ctx->ts_literals = NULL;
    }
}
