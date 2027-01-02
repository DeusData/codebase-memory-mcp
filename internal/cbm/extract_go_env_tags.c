/*
 * extract_go_env_tags.c -- Go: environment variables a struct's field tags
 * name (`env:"DB_HOST"` of github.com/caarlos0/env, `envconfig:"DB_HOST"` of
 * github.com/kelseyhightower/envconfig).
 *
 * The library reads the variables by reflection, so no call names them. Each
 * is an env access like os.Getenv("DB_HOST"), made by the struct that declares
 * the field (a struct without a name of its own: by the function around it).
 *
 * A tag counts only in a file that imports its library: another library may
 * give the key `env` another meaning. The names are the libraries' own:
 *   - caarlos0/env: the envPrefix of every field on the way down to the tag,
 *     then the tag's name. A struct held under two prefixes reads two names.
 *   - envconfig: the tag's name in upper case. Process(prefix, ...) tries
 *     PREFIX_NAME first and the bare NAME next, at any depth; only the bare
 *     name is recorded.
 * What this file alone cannot spell is left out: a field without a name in its
 * tag, a slice of structs (its names carry an index), a struct type another
 * file declares, and every `env` tag of a file that sets Prefix, TagName or
 * PrefixTagName in the parser's Options. A struct already open on the way down
 * is not entered again: a struct can hold itself only behind a nil pointer.
 */
#include "cbm.h"
#include "extract_node_stack.h"
#include "foundation/arena.h"
#include "foundation/constants.h"
#include "foundation/hash_table.h"
#include "foundation/log.h"
#include "helpers.h"
#include "resolve_stats.h"
#include "tree_sitter/api.h"
#include <ctype.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

enum {
    GE_STACK_CAP = 256,
    GE_ITEMS_CAP = 32,
    GE_MAX_REPEATS = 4096,      /* fields read again per file: shared structs multiply */
    GE_MAX_PREFIX = CBM_SZ_256, /* no variable has a longer one; nested, they grow as a square */
};

/* A type the file declares, or a struct type without a name. Of several types
 * with one name, the first stands for all in `twins` and `held`. */
typedef struct {
    const char *name;  /* NULL: no name */
    const char *owner; /* QN of the reader its names belong to */
    TSNode fields;     /* field_declaration_list; null when no struct */
    bool twins;        /* the file declares the name more than once */
    bool held;         /* a field of another struct of this file has this type */
    bool prefixed;     /* ... and gives it an envPrefix */
    bool open;         /* being read */
    bool read;         /* read at least once */
    bool bare;         /* ... with no prefix */
} ge_type_t;

/* A struct being read: its fields still to read are those of ge_t.pending from
 * `base` on, their names stand under `prefix`. */
typedef struct {
    ge_type_t *type; /* NULL: a field's struct type without a name */
    const char *owner;
    const char *prefix;
    int base;
    bool tagged; /* a field of its own carries a tag of caarlos0/env */
    bool again;  /* in a struct that was read before */
} ge_frame_t;

typedef struct {
    CBMExtractCtx *ctx;
    CBMArena *scratch;
    ge_type_t *types;
    int count;
    int cap;
    CBMHashTable *by_name; /* type name -> ge_type_t */
    CBMHashTable *defs;    /* "line:name" -> QN of the definition there */
    bool env;              /* the file imports caarlos0/env and leaves its names alone */
    bool envconfig;        /* the file imports kelseyhightower/envconfig */
    const char *options;   /* how the file writes caarlos0/env's Options type */
    bool has_options;      /* ... and it does */
    bool sets_names;       /* a field named as those that change the names is assigned */
    TSNodeStack pending;
    ge_frame_t *frames;
    int depth;
    int frames_cap;
    int repeats;
    const char *cut; /* why names were left out, for the log */
} ge_t;

typedef enum { GE_UNKNOWN, GE_VALUE, GE_STRUCT, GE_STRUCT_LIST } ge_kind_t;

/* What a field holds: a value, a struct (`type` when it has a name), a list of
 * structs, or a type this file does not declare. */
typedef struct {
    ge_kind_t kind;
    ge_type_t *type;
    TSNode fields;
} ge_target_t;

static bool ge_is(TSNode n, const char *kind) {
    return !ts_node_is_null(n) && strcmp(ts_node_type(n), kind) == 0;
}

/* `path` is `base` or a major version of it (base/v11). */
static bool ge_module_is(const char *path, const char *base) {
    size_t n = strlen(base);
    if (!path || strncmp(path, base, n) != 0) {
        return false;
    }
    path += n;
    if (!*path) {
        return true;
    }
    if (strncmp(path, "/v", strlen("/v")) != 0 || !path[strlen("/v")]) {
        return false;
    }
    path += strlen("/v");
    return strspn(path, "0123456789") == strlen(path);
}

/* The value of `key` in a raw struct tag, read as reflect.StructTag does;
 * NULL when absent. An escaped value is not decoded and counts as absent. */
static const char *ge_tag(CBMArena *a, const char *tag, const char *key) {
    const char *p = tag ? tag : "";
    size_t klen = strlen(key);
    for (;;) {
        p += strspn(p, " ");
        size_t n = strcspn(p, " :\"");
        if (n == 0 || p[n] != ':' || p[n + SKIP_ONE] != '"') {
            return NULL;
        }
        const char *val = p + n + PAIR_LEN;
        size_t vlen = 0;
        while (val[vlen] && val[vlen] != '"') {
            vlen += val[vlen] == '\\' && val[vlen + SKIP_ONE] ? PAIR_LEN : SKIP_ONE;
        }
        if (!val[vlen]) {
            return NULL;
        }
        if (n == klen && strncmp(p, key, n) == 0) {
            return memchr(val, '\\', vlen) ? NULL : cbm_arena_strndup(a, val, vlen);
        }
        p = val + vlen + SKIP_ONE;
    }
}

/* The field's tag without its backquotes, or NULL. */
static const char *ge_field_tag(const ge_t *g, TSNode field) {
    TSNode tag = ts_node_child_by_field_name(field, TS_FIELD("tag"));
    if (!ge_is(tag, "raw_string_literal")) {
        return NULL;
    }
    const char *text = cbm_node_text(g->ctx->arena, tag, g->ctx->source);
    size_t len = text ? strlen(text) : 0;
    return len < PAIR_LEN ? NULL
                          : cbm_arena_strndup(g->ctx->arena, text + SKIP_ONE, len - PAIR_LEN);
}

/* `items` with room for one more after `count`; NULL when out of memory. */
static void *ge_room(const ge_t *g, void *items, int count, int *cap, size_t size) {
    if (count < *cap) {
        return items;
    }
    int next = *cap ? *cap * PAIR_LEN : GE_ITEMS_CAP;
    void *grown = cbm_arena_alloc(g->scratch, (size_t)next * size);
    if (grown) {
        if (count > 0) {
            memcpy(grown, items, (size_t)count * size);
        }
        *cap = next;
    }
    return grown;
}

static ge_type_t *ge_add_type(ge_t *g) {
    ge_type_t *types = ge_room(g, g->types, g->count, &g->cap, sizeof(*types));
    if (!types) {
        return NULL;
    }
    g->types = types;
    ge_type_t *t = &types[g->count++];
    memset(t, 0, sizeof(*t));
    return t;
}

static void *ge_get(const CBMHashTable *table, const char *key) {
    cbm_resolve_stats_add(CBM_RESOLVE_STAT_LOOKUP_PROBES, SKIP_ONE);
    return table && key ? cbm_ht_get(table, key) : NULL;
}

/* The one type of the file with this name; NULL for none or several (a type
 * declared inside a function may hide another). */
static ge_type_t *ge_find_type(const ge_t *g, const char *name) {
    ge_type_t *found = ge_get(g->by_name, name);
    return found && !found->twins ? found : NULL;
}

static void ge_index_types(ge_t *g) {
    g->by_name = cbm_ht_create((uint32_t)g->count);
    for (int i = 0; g->by_name && i < g->count; i++) {
        ge_type_t *first = ge_get(g->by_name, g->types[i].name);
        if (first) {
            first->twins = true;
        } else if (g->types[i].name) {
            cbm_ht_set(g->by_name, g->types[i].name, &g->types[i]);
        }
    }
}

static bool ge_is_builtin(const char *name) {
    static const char *const names[] = {
        "string", "bool",   "int",    "int8",    "int16",   "int32", "int64", "uint", "uint8",
        "uint16", "uint32", "uint64", "float32", "float64", "byte",  "rune",  NULL,
    };
    for (int i = 0; name && names[i]; i++) {
        if (strcmp(name, names[i]) == 0) {
            return true;
        }
    }
    return false;
}

static ge_target_t ge_resolve(const ge_t *g, TSNode type) {
    ge_target_t t = {.kind = GE_UNKNOWN};
    bool list = false;
    while (ge_is(type, "pointer_type") || ge_is(type, "parenthesized_type") ||
           ge_is(type, "slice_type")) {
        bool slice = ge_is(type, "slice_type");
        list = list || slice;
        type = slice ? ts_node_child_by_field_name(type, TS_FIELD("element"))
                     : ts_node_named_child(type, 0);
    }
    if (ts_node_is_null(type)) {
        return t;
    }
    if (ge_is(type, "struct_type")) {
        t.fields = cbm_find_child_by_kind(type, "field_declaration_list");
        t.kind = GE_STRUCT;
    } else if (ge_is(type, "map_type")) {
        t.kind = GE_VALUE;
    } else {
        const char *name = cbm_node_text(g->ctx->arena, type, g->ctx->source);
        ge_type_t *own = ge_is(type, "type_identifier") ? ge_find_type(g, name) : NULL;
        if (own) {
            t.type = own;
            t.fields = own->fields;
            t.kind = ts_node_is_null(own->fields) ? GE_VALUE : GE_STRUCT;
        } else if (ge_is_builtin(name) ||
                   (name && (strcmp(name, "time.Duration") == 0 || strcmp(name, "url.URL") == 0))) {
            t.kind = GE_VALUE;
        }
    }
    if (list && t.kind == GE_STRUCT) {
        t.kind = GE_STRUCT_LIST;
    }
    return t;
}

static bool ge_exported(const ge_t *g, TSNode name) {
    if (ts_node_is_null(name)) {
        return false;
    }
    char c = g->ctx->source[ts_node_start_byte(name)];
    return c != '_' && !(c >= 'a' && c <= 'z');
}

/* The library can set the field: one of its names, or an embedded field's type
 * name, is exported. */
static bool ge_settable(const ge_t *g, TSNode field) {
    bool named = false;
    TSTreeCursor *cursor = cbm_thread_cursor(field);
    for (bool more = ts_tree_cursor_goto_first_child(cursor); more;
         more = ts_tree_cursor_goto_next_sibling(cursor)) {
        const char *role = ts_tree_cursor_current_field_name(cursor);
        if (role && strcmp(role, "name") == 0) {
            named = true;
            if (ge_exported(g, ts_tree_cursor_current_node(cursor))) {
                return true;
            }
        }
    }
    if (named) {
        return false;
    }
    TSNode type = ts_node_child_by_field_name(field, TS_FIELD("type"));
    if (ge_is(type, "generic_type")) {
        type = ts_node_child_by_field_name(type, TS_FIELD("type"));
    }
    if (ge_is(type, "qualified_type")) {
        type = ts_node_child_by_field_name(type, TS_FIELD("name"));
    }
    return ge_exported(g, type);
}

/* One of the pending fields from `base` on carries a tag of caarlos0/env. */
static bool ge_has_env_tag(const ge_t *g, int base) {
    for (int i = base; i < g->pending.count; i++) {
        const char *tag = ge_field_tag(g, g->pending.items[i]);
        if (ge_tag(g->ctx->arena, tag, "env") || ge_tag(g->ctx->arena, tag, "envPrefix")) {
            return true;
        }
    }
    return false;
}

/* A field whose type name the file declares more than once: which of them it
 * holds is not known, so none is read on its own. */
static void ge_hold_ambiguous(const ge_t *g, TSNode field) {
    const char *name = cbm_node_text(
        g->ctx->arena, ts_node_child_by_field_name(field, TS_FIELD("type")), g->ctx->source);
    name = name ? name + strspn(name, "*[] ") : NULL;
    ge_type_t *first = ge_get(g->by_name, name);
    if (first) {
        first->held = true;
    }
}

/* Note which types of the file the struct `self` holds, and under an envPrefix;
 * also through its fields' struct types without a name. */
static void ge_mark_held(ge_t *g, const ge_type_t *self) {
    TSNodeStack *stack = &g->pending;
    ts_nstack_push_children(stack, self->fields);
    while (stack->count > 0) {
        TSNode field = ts_nstack_pop(stack);
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_SYNTAX_CHILD_STEPS, SKIP_ONE);
        if (!ge_is(field, "field_declaration") || !ge_settable(g, field)) {
            continue;
        }
        ge_target_t t = ge_resolve(g, ts_node_child_by_field_name(field, TS_FIELD("type")));
        if (t.type && t.type != self) {
            t.type->held = true;
            const char *prefix = ge_tag(g->ctx->arena, ge_field_tag(g, field), "envPrefix");
            t.type->prefixed = t.type->prefixed || (prefix && prefix[0]);
        } else if (!t.type && t.kind == GE_STRUCT && !ts_node_is_null(t.fields)) {
            ts_nstack_push_children(stack, t.fields);
        } else if (t.kind == GE_UNKNOWN) {
            ge_hold_ambiguous(g, field);
        }
    }
}

static void ge_push(const ge_t *g, const char *name, const char *owner) {
    if (!cbm_env_key_valid(name)) {
        return;
    }
    CBMEnvAccess ea = {.env_key = name, .enclosing_func_qn = owner};
    cbm_envaccess_push(&g->ctx->result->env_accesses, g->ctx->arena, ea);
}

/* The name an `env` tag gives; *skip when the tag says to leave the field. */
static const char *ge_env_name(CBMArena *a, const char *tag, bool *skip) {
    const char *val = ge_tag(a, tag, "env");
    if (!val) {
        return NULL;
    }
    const char *name = cbm_arena_strndup(a, val, strcspn(val, ","));
    for (const char *o = strchr(val, ','); o; o = strchr(o, ',')) {
        o++;
        *skip = *skip || (o[0] == '-' && (!o[SKIP_ONE] || o[SKIP_ONE] == ','));
    }
    *skip = *skip || (name && strcmp(name, "-") == 0);
    return name;
}

static const char *ge_upper(CBMArena *a, const char *s) {
    char *up = s ? cbm_arena_strdup(a, s) : NULL;
    for (char *p = up; p && *p; p++) {
        *p = (char)toupper((unsigned char)*p);
    }
    return up;
}

/* Start to read a struct, if that can give a name not recorded yet. The first
 * time always counts; only repeats are limited. */
static void ge_open(ge_t *g, ge_type_t *type, TSNode fields, ge_frame_t frame) {
    if (ts_node_is_null(fields) || !frame.prefix) {
        return;
    }
    if (type && (type->open || (type->bare && !frame.prefix[0]))) {
        return;
    }
    if (strlen(frame.prefix) > GE_MAX_PREFIX) {
        g->cut = "name_length";
        return;
    }
    if (type && type->read && g->repeats >= GE_MAX_REPEATS) {
        g->cut = "repeated_structs";
        return;
    }
    ge_frame_t *frames = ge_room(g, g->frames, g->depth, &g->frames_cap, sizeof(*frames));
    if (!frames) {
        return;
    }
    g->frames = frames;
    frame.type = type;
    frame.base = g->pending.count;
    frame.again = type ? type->read : frame.again;
    ts_nstack_push_children(&g->pending, fields);
    frame.tagged = ge_has_env_tag(g, frame.base);
    g->repeats += frame.again ? g->pending.count - frame.base : 0;
    frames[g->depth++] = frame;
    if (type) {
        type->open = true;
        type->read = true;
        type->bare = type->bare || !frame.prefix[0];
    }
}

/* Record the variable `field` of `at` names, and open the struct it holds. */
static void ge_read_field(ge_t *g, const ge_frame_t *at, TSNode field) {
    CBMArena *a = g->ctx->arena;
    ge_target_t t = ge_resolve(g, ts_node_child_by_field_name(field, TS_FIELD("type")));
    const char *tag = ge_field_tag(g, field);
    const char *prefix = NULL;
    if (g->env) {
        bool skip = false;
        const char *name = ge_env_name(a, tag, &skip);
        if (skip) {
            return;
        }
        /* A struct type without a name is only descended into. */
        if (name && name[0] && (t.type || t.kind != GE_STRUCT)) {
            ge_push(g, cbm_arena_sprintf(a, "%s%s", at->prefix, name), at->owner);
        }
        prefix = ge_tag(a, tag, "envPrefix");
    }
    if (g->envconfig) {
        const char *ignored = ge_tag(a, tag, "ignored");
        if (ignored && ignored[0] && strchr("1tT", ignored[0])) { /* strconv.ParseBool */
            return;
        }
        /* On a struct the name is a prefix, not a variable; a type of another
         * file may be one. */
        if (t.kind == GE_VALUE) {
            ge_push(g, ge_upper(a, ge_tag(a, tag, "envconfig")), at->owner);
        }
    }
    bool prefixed = prefix && prefix[0];
    /* `type App struct { DB DBConfig }` beside a config that holds DBConfig
     * under a prefix: App is no config, its DB reads nothing. */
    if (t.kind != GE_STRUCT || (t.type && t.type->prefixed && !prefixed && !at->tagged)) {
        return;
    }
    ge_frame_t inner = {
        .owner = t.type ? t.type->owner : at->owner,
        .prefix = prefixed ? cbm_arena_sprintf(a, "%s%s", at->prefix, prefix) : at->prefix,
        .again = at->again,
    };
    ge_open(g, t.type, t.fields, inner);
}

/* Every variable the struct `root` reads, those of the structs it holds too. */
static void ge_read_struct(ge_t *g, ge_type_t *root) {
    ge_open(g, root, root->fields, (ge_frame_t){.owner = root->owner, .prefix = ""});
    while (g->depth > 0) {
        ge_frame_t at = g->frames[g->depth - SKIP_ONE];
        if (g->pending.count <= at.base) {
            g->depth--;
            if (at.type) {
                at.type->open = false;
            }
            continue;
        }
        TSNode field = ts_nstack_pop(&g->pending);
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_SYNTAX_CHILD_STEPS, SKIP_ONE);
        if (ge_is(field, "field_declaration") && ge_settable(g, field)) {
            ge_read_field(g, &at, field);
        }
    }
}

static const char *ge_def_key(const ge_t *g, uint32_t line, const char *name) {
    return name ? cbm_arena_sprintf(g->scratch, "%u:%s", (unsigned)line, name) : NULL;
}

static void ge_index_defs(ge_t *g) {
    const CBMDefArray *defs = &g->ctx->result->defs;
    g->defs = cbm_ht_create((uint32_t)defs->count);
    for (int i = 0; g->defs && i < defs->count; i++) {
        const CBMDefinition *d = &defs->items[i];
        const char *key = ge_def_key(g, d->start_line, d->name);
        if (key && d->qualified_name && !ge_get(g->defs, key)) {
            cbm_ht_set(g->defs, key, (void *)d->qualified_name);
        }
    }
}

/* The QN of the definition `node` declares as `name`, else `outer`. */
static const char *ge_owner(const ge_t *g, TSNode node, const char *name, const char *outer) {
    uint32_t line = ts_node_start_point(node).row + TS_LINE_OFFSET;
    const char *qn = ge_get(g->defs, ge_def_key(g, line, name));
    return qn ? qn : outer;
}

static const char *ge_name(const ge_t *g, TSNode node) {
    return cbm_node_text(g->ctx->arena, ts_node_child_by_field_name(node, TS_FIELD("name")),
                         g->ctx->source);
}

/* How a file with this import of caarlos0/env writes its Options type. The
 * package is `env` under every major version; an import without a name of its
 * own may carry the end of its path (`v11`) as the local one. */
static const char *ge_options_type(const ge_t *g, const CBMImport *imp) {
    const char *end = strrchr(imp->module_path, '/');
    const char *name = imp->local_name;
    return cbm_arena_sprintf(g->scratch, "%s.Options",
                             name && strcmp(name, end + SKIP_ONE) != 0 ? name : "env");
}

/* `type` is the Options of caarlos0/env, or a pointer to it. */
static bool ge_is_options(const ge_t *g, TSNode type) {
    const char *name = cbm_node_text(g->scratch, type, g->ctx->source);
    return name && g->options && strcmp(name + strspn(name, "*"), g->options) == 0;
}

/* A field of Options that changes the names the file's tags give. */
static bool ge_sets_names(const ge_t *g, TSNode field) {
    const char *key = cbm_node_text(g->scratch, field, g->ctx->source);
    return key && (strcmp(key, "Prefix") == 0 || strcmp(key, "TagName") == 0 ||
                   strcmp(key, "PrefixTagName") == 0);
}

/* `env.Options{Prefix: ...}`: names this file's tags alone do not give. */
static bool ge_renames(const ge_t *g, TSNode literal) {
    if (!ge_is_options(g, ts_node_child_by_field_name(literal, TS_FIELD("type")))) {
        return false;
    }
    TSNode body = ts_node_child_by_field_name(literal, TS_FIELD("body"));
    uint32_t n = ts_node_named_child_count(body);
    for (uint32_t i = 0; i < n; i++) {
        TSNode el = ts_node_named_child(body, i);
        if (ge_is(el, "keyed_element") && ge_sets_names(g, ts_node_named_child(el, 0))) {
            return true;
        }
    }
    return false;
}

/* `opts.Prefix = ...`, whatever `opts` is. */
static bool ge_assigns_names(const ge_t *g, TSNode assignment) {
    TSNode left = ts_node_child_by_field_name(assignment, TS_FIELD("left"));
    uint32_t n = ts_node_named_child_count(left);
    for (uint32_t i = 0; i < n; i++) {
        TSNode to = ts_node_named_child(left, i);
        if (ge_is(to, "selector_expression") &&
            ge_sets_names(g, ts_node_child_by_field_name(to, TS_FIELD("field")))) {
            return true;
        }
    }
    return false;
}

/* What a node says about the Options of the file's parser calls. */
static void ge_note_options(ge_t *g, TSNode node) {
    if (ge_is(node, "qualified_type")) {
        g->has_options = g->has_options || ge_is_options(g, node);
    } else if (ge_is(node, "field_declaration")) {
        g->has_options =
            g->has_options || ge_is_options(g, ts_node_child_by_field_name(node, TS_FIELD("type")));
    } else if (ge_is(node, "assignment_statement")) {
        g->sets_names = g->sets_names || ge_assigns_names(g, node);
    } else if (ge_is(node, "composite_literal") && ge_renames(g, node)) {
        g->env = false;
    }
}

/* Every type the file declares and every struct type without a name that is
 * not a field's. */
static void ge_collect(ge_t *g) {
    TSNodeStack *stack = &g->pending;
    TSNode declared = {0};      /* the type of the last type_spec */
    const char *func_qn = NULL; /* the last function, up to func_end */
    uint32_t func_end = 0;
    ts_nstack_push(stack, g->ctx->root);
    while (stack->count > 0) {
        TSNode node = ts_nstack_pop(stack);
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_SYNTAX_CHILD_STEPS, SKIP_ONE);
        ge_note_options(g, node);
        if (ge_is(node, "field_declaration")) {
            continue;
        }
        const char *module = g->ctx->module_qn;
        if (ge_is(node, "function_declaration") || ge_is(node, "method_declaration")) {
            func_qn = ge_owner(g, node, ge_name(g, node), module);
            func_end = ts_node_end_byte(node);
        }
        TSNode type = {0};
        const char *name = NULL;
        if (ge_is(node, "type_spec")) {
            type = ts_node_child_by_field_name(node, TS_FIELD("type"));
            name = ge_name(g, node);
            declared = type;
        } else if (ge_is(node, "struct_type") && !ts_node_eq(node, declared)) {
            type = node;
        }
        ge_type_t *t = ts_node_is_null(type) ? NULL : ge_add_type(g);
        if (t) {
            t->name = name;
            if (ge_is(type, "struct_type")) {
                t->fields = cbm_find_child_by_kind(type, "field_declaration_list");
                t->owner =
                    ge_owner(g, node, name, ts_node_start_byte(node) < func_end ? func_qn : module);
            }
        }
        ts_nstack_push_children(stack, node);
    }
    g->env = g->env && !(g->has_options && g->sets_names);
}

static void ge_read(ge_t *g) {
    for (int i = 0; i < g->count; i++) {
        if (!ts_node_is_null(g->types[i].fields)) {
            ge_mark_held(g, &g->types[i]);
        }
    }
    /* A struct another one holds is read through its holder, with its prefix. */
    for (int i = 0; i < g->count; i++) {
        ge_type_t *t = &g->types[i];
        const ge_type_t *first = t->name ? ge_get(g->by_name, t->name) : t;
        if (first && !first->held) {
            ge_read_struct(g, t);
        }
    }
    if (g->cut) {
        cbm_log_warn("extract.go_env_tags.truncated", "reason", g->cut, "path", g->ctx->rel_path);
    }
}

void cbm_extract_go_env_tags(CBMExtractCtx *ctx) {
    if (ctx->language != CBM_LANG_GO) {
        return;
    }
    ge_t g = {.ctx = ctx, .scratch = ctx->scratch ? ctx->scratch : ctx->arena};
    const CBMImportArray *imports = &ctx->result->imports;
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (ge_module_is(imp->module_path, "github.com/caarlos0/env")) {
            g.env = true;
            g.options = ge_options_type(&g, imp);
        }
        g.envconfig =
            g.envconfig || ge_module_is(imp->module_path, "github.com/kelseyhightower/envconfig");
    }
    if (!g.env && !g.envconfig) {
        return;
    }
    ts_nstack_init(&g.pending, ctx, GE_STACK_CAP);
    ge_index_defs(&g);
    ge_collect(&g);
    ge_index_types(&g);
    ge_read(&g);
    cbm_ht_free(g.defs);
    cbm_ht_free(g.by_name);
}
