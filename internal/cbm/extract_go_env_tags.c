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
 * PrefixTagName in the parser's Options.
 */
#include "cbm.h"
#include "extract_node_stack.h"
#include "foundation/arena.h"
#include "foundation/constants.h"
#include "helpers.h"
#include "tree_sitter/api.h"
#include <ctype.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

enum {
    GE_STACK_CAP = 256,
    GE_TYPES_CAP = 32,
    GE_MAX_DEPTH = 16,   /* structs inside structs */
    GE_MAX_STEPS = 4096, /* fields visited per file: shared structs multiply */
};

/* A type the file declares, or a struct type without a name. */
typedef struct {
    const char *name;  /* NULL: no name */
    const char *owner; /* QN of the reader its names belong to */
    TSNode fields;     /* field_declaration_list; null when no struct */
    bool held;         /* a field of another struct of this file has this type */
    bool prefixed;     /* ... and gives it an envPrefix */
} ge_type_t;

typedef struct {
    CBMExtractCtx *ctx;
    ge_type_t *types;
    int count;
    int cap;
    bool env;       /* the file imports caarlos0/env and leaves its names alone */
    bool envconfig; /* the file imports kelseyhightower/envconfig */
    int steps;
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

static ge_type_t *ge_add_type(ge_t *g) {
    if (g->count == g->cap) {
        int cap = g->cap ? g->cap * PAIR_LEN : GE_TYPES_CAP;
        ge_type_t *grown = cbm_arena_alloc(g->ctx->arena, (size_t)cap * sizeof(*grown));
        if (!grown) {
            return NULL;
        }
        if (g->count > 0) {
            memcpy(grown, g->types, (size_t)g->count * sizeof(*grown));
        }
        g->types = grown;
        g->cap = cap;
    }
    ge_type_t *t = &g->types[g->count++];
    memset(t, 0, sizeof(*t));
    return t;
}

/* The one type of the file with this name; NULL for none or several (a type
 * declared inside a function may hide another). */
static ge_type_t *ge_find_type(const ge_t *g, const char *name) {
    ge_type_t *found = NULL;
    for (int i = 0; name && i < g->count; i++) {
        if (g->types[i].name && strcmp(g->types[i].name, name) == 0) {
            if (found) {
                return NULL;
            }
            found = &g->types[i];
        }
    }
    return found;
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

/* The library can set the field: its name, or an embedded field's type name,
 * is exported. */
static bool ge_settable(const ge_t *g, TSNode field) {
    TSNode name = ts_node_child_by_field_name(field, TS_FIELD("name"));
    if (ts_node_is_null(name)) {
        name = ts_node_child_by_field_name(field, TS_FIELD("type"));
        if (ge_is(name, "generic_type")) {
            name = ts_node_child_by_field_name(name, TS_FIELD("type"));
        }
        if (ge_is(name, "qualified_type")) {
            name = ts_node_child_by_field_name(name, TS_FIELD("name"));
        }
    }
    if (ts_node_is_null(name)) {
        return false;
    }
    char c = g->ctx->source[ts_node_start_byte(name)];
    return c != '_' && !(c >= 'a' && c <= 'z');
}

/* A field of `fields` carries a tag of caarlos0/env. */
static bool ge_has_env_tag(const ge_t *g, TSNode fields) {
    uint32_t n = ts_node_named_child_count(fields);
    for (uint32_t i = 0; i < n; i++) {
        const char *tag = ge_field_tag(g, ts_node_named_child(fields, i));
        if (ge_tag(g->ctx->arena, tag, "env") || ge_tag(g->ctx->arena, tag, "envPrefix")) {
            return true;
        }
    }
    return false;
}

/* A field whose type name the file declares more than once: which of them it
 * holds is not known, so none is read on its own. */
static void ge_hold_ambiguous(ge_t *g, TSNode field) {
    const char *name = cbm_node_text(
        g->ctx->arena, ts_node_child_by_field_name(field, TS_FIELD("type")), g->ctx->source);
    name = name ? name + strspn(name, "*[] ") : NULL;
    for (int i = 0; name && i < g->count; i++) {
        if (g->types[i].name && strcmp(g->types[i].name, name) == 0) {
            g->types[i].held = true;
        }
    }
}

/* Note which types of the file the struct `self` holds, and under an envPrefix;
 * also through its fields' struct types without a name. */
static void ge_mark_held(ge_t *g, const ge_type_t *self) {
    TSNodeStack stack;
    ts_nstack_init(&stack, g->ctx, GE_STACK_CAP);
    ts_nstack_push(&stack, self->fields);
    while (stack.count > 0) {
        TSNode fields = ts_nstack_pop(&stack);
        uint32_t n = ts_node_named_child_count(fields);
        for (uint32_t i = 0; i < n; i++) {
            TSNode field = ts_node_named_child(fields, i);
            if (!ge_is(field, "field_declaration") || !ge_settable(g, field)) {
                continue;
            }
            ge_target_t t = ge_resolve(g, ts_node_child_by_field_name(field, TS_FIELD("type")));
            if (t.type && t.type != self) {
                t.type->held = true;
                const char *prefix = ge_tag(g->ctx->arena, ge_field_tag(g, field), "envPrefix");
                t.type->prefixed = t.type->prefixed || (prefix && prefix[0]);
            } else if (!t.type && t.kind == GE_STRUCT && !ts_node_is_null(t.fields)) {
                ts_nstack_push(&stack, t.fields);
            } else if (t.kind == GE_UNKNOWN) {
                ge_hold_ambiguous(g, field);
            }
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

/* A struct being read: its fields from `next` on, the names under `prefix`. */
typedef struct {
    TSNode fields;
    const char *owner;
    const char *prefix;
    uint32_t next;
    uint32_t count;
    bool tagged; /* a field of its own carries a tag of caarlos0/env */
} ge_frame_t;

static ge_frame_t ge_frame(const ge_t *g, TSNode fields, const char *owner, const char *prefix) {
    bool none = !prefix || ts_node_is_null(fields);
    return (ge_frame_t){
        .fields = fields,
        .owner = owner,
        .prefix = prefix,
        .count = none ? 0 : ts_node_named_child_count(fields),
        .tagged = !none && ge_has_env_tag(g, fields),
    };
}

/* Record the variable `field` of `at` names. True when it holds a struct to
 * read next, as `inner`. */
static bool ge_read_field(const ge_t *g, const ge_frame_t *at, TSNode field, ge_frame_t *inner) {
    CBMArena *a = g->ctx->arena;
    ge_target_t t = ge_resolve(g, ts_node_child_by_field_name(field, TS_FIELD("type")));
    const char *tag = ge_field_tag(g, field);
    const char *prefix = NULL;
    if (g->env) {
        bool skip = false;
        const char *name = ge_env_name(a, tag, &skip);
        if (skip) {
            return false;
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
            return false;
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
        return false;
    }
    *inner = ge_frame(g, t.fields, t.type ? t.type->owner : at->owner,
                      prefixed ? cbm_arena_sprintf(a, "%s%s", at->prefix, prefix) : at->prefix);
    return true;
}

/* Every variable the struct `root` reads, those of the structs it holds too. */
static void ge_read_struct(ge_t *g, const ge_type_t *root) {
    ge_frame_t frames[GE_MAX_DEPTH];
    int depth = 0;
    frames[0] = ge_frame(g, root->fields, root->owner, "");
    while (depth >= 0 && g->steps < GE_MAX_STEPS) {
        ge_frame_t *at = &frames[depth];
        if (at->next == at->count) {
            depth--;
            continue;
        }
        TSNode field = ts_node_named_child(at->fields, at->next++);
        if (!ge_is(field, "field_declaration") || !ge_settable(g, field)) {
            continue;
        }
        g->steps++;
        ge_frame_t inner;
        if (ge_read_field(g, at, field, &inner) && depth + SKIP_ONE < GE_MAX_DEPTH) {
            frames[++depth] = inner;
        }
    }
}

/* The QN of the struct a type_spec declares, else of what is around it. */
static const char *ge_owner(const ge_t *g, TSNode node, const char *name) {
    const CBMDefArray *defs = &g->ctx->result->defs;
    uint32_t line = ts_node_start_point(node).row + TS_LINE_OFFSET;
    for (int i = 0; name && i < defs->count; i++) {
        const CBMDefinition *d = &defs->items[i];
        if (d->start_line == line && d->name && strcmp(d->name, name) == 0) {
            return d->qualified_name;
        }
    }
    return cbm_enclosing_func_qn_cached(g->ctx, node);
}

/* `env.Options{Prefix: ...}`: names this file's tags alone do not give. */
static bool ge_renames(const ge_t *g, TSNode literal) {
    CBMArena *a = g->ctx->arena;
    TSNode type = ts_node_child_by_field_name(literal, TS_FIELD("type"));
    if (!ge_is(type, "qualified_type")) {
        return false;
    }
    const char *name = cbm_node_text(a, type, g->ctx->source);
    const char *dot = name ? strrchr(name, '.') : NULL;
    if (!dot || strcmp(dot, ".Options") != 0) {
        return false;
    }
    TSNode body = ts_node_child_by_field_name(literal, TS_FIELD("body"));
    uint32_t n = ts_node_named_child_count(body);
    for (uint32_t i = 0; i < n; i++) {
        TSNode el = ts_node_named_child(body, i);
        const char *key = ge_is(el, "keyed_element")
                              ? cbm_node_text(a, ts_node_named_child(el, 0), g->ctx->source)
                              : NULL;
        if (key && (strcmp(key, "Prefix") == 0 || strcmp(key, "TagName") == 0 ||
                    strcmp(key, "PrefixTagName") == 0)) {
            return true;
        }
    }
    return false;
}

/* Every type the file declares and every struct type without a name that is
 * not a field's. */
static void ge_collect(ge_t *g) {
    TSNodeStack stack;
    ts_nstack_init(&stack, g->ctx, GE_STACK_CAP);
    ts_nstack_push(&stack, g->ctx->root);
    while (stack.count > 0) {
        TSNode node = ts_nstack_pop(&stack);
        if (ge_is(node, "field_declaration")) {
            continue;
        }
        if (ge_is(node, "composite_literal") && ge_renames(g, node)) {
            g->env = false;
        }
        TSNode type = {0};
        const char *name = NULL;
        if (ge_is(node, "type_spec")) {
            type = ts_node_child_by_field_name(node, TS_FIELD("type"));
            name = cbm_node_text(g->ctx->arena, ts_node_child_by_field_name(node, TS_FIELD("name")),
                                 g->ctx->source);
        } else if (ge_is(node, "struct_type") && !ge_is(ts_node_parent(node), "type_spec")) {
            type = node;
        }
        ge_type_t *t = ts_node_is_null(type) ? NULL : ge_add_type(g);
        if (t) {
            t->name = name;
            if (ge_is(type, "struct_type")) {
                t->fields = cbm_find_child_by_kind(type, "field_declaration_list");
                t->owner = ge_owner(g, node, name);
            }
        }
        ts_nstack_push_children(&stack, node);
    }
}

void cbm_extract_go_env_tags(CBMExtractCtx *ctx) {
    if (ctx->language != CBM_LANG_GO) {
        return;
    }
    ge_t g = {.ctx = ctx};
    const CBMImportArray *imports = &ctx->result->imports;
    for (int i = 0; i < imports->count; i++) {
        const char *path = imports->items[i].module_path;
        g.env = g.env || ge_module_is(path, "github.com/caarlos0/env");
        g.envconfig = g.envconfig || ge_module_is(path, "github.com/kelseyhightower/envconfig");
    }
    if (!g.env && !g.envconfig) {
        return;
    }
    ge_collect(&g);
    for (int i = 0; i < g.count; i++) {
        if (!ts_node_is_null(g.types[i].fields)) {
            ge_mark_held(&g, &g.types[i]);
        }
    }
    /* A struct another one holds is read through its holder, with its prefix. */
    for (int i = 0; i < g.count; i++) {
        if (!g.types[i].held) {
            ge_read_struct(&g, &g.types[i]);
        }
    }
}
