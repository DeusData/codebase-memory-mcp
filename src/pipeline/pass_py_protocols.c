/*
 * pass_py_protocols.c — Python classes that satisfy a typing.Protocol.
 *
 * A class satisfies a Protocol without naming it, so nothing in its source leads
 * from a call of the Protocol's method to the method that runs. This step finds
 * the pairs and links them as Go's implicit interfaces are linked: IMPLEMENTS
 * from the class to the Protocol, OVERRIDE from each method to the one it stands
 * for. Both carry `"via":"protocol"`: they are inferred. CALLS edges stay as they
 * are.
 *
 * Member names alone pair too much, so a pair is dropped when a member proves
 * that it does not fit: a parameter that is missing, named otherwise or needed
 * in addition, `async` against a plain def, two known types of which neither
 * leads to the other. A type that cannot be read is no proof. A Protocol of
 * attributes and properties alone is left out: nothing calls through it.
 *
 * All inputs are node properties and the INHERITS / DEFINES_METHOD edges, so an
 * update drops the inferred edges and makes them again from the whole graph
 * (cbm_delta_link_py_protocols) and equals a full index.
 */
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "graph_buffer/graph_buffer.h"
#include "foundation/arena.h"
#include "foundation/constants.h"
#include "foundation/hash_table.h"
#include "foundation/log.h"
#include "foundation/mem.h"
#include "cbm.h"
#include <yyjson/yyjson.h>

#include <ctype.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum {
    PP_MAX_DEPTH = 32, /* base chains, type texts and Protocols inside each other */
    PP_PAIR_BUCKETS = 1024,
};

typedef enum { PP_POSITIONAL, PP_POSITIONAL_ONLY, PP_KEYWORD, PP_ARGS, PP_KWARGS } pp_kind_t;

typedef struct {
    const char *name;
    const char *type; /* normalized, "" when not annotated */
    pp_kind_t kind;
    bool has_default;
    bool used; /* scratch of one comparison */
} pp_param_t;

/* A method, or an attribute (id 0). */
typedef struct {
    const char *name;
    const char *type; /* the attribute's or property's type, the method's result */
    int64_t id;
    int owner;
    bool is_method; /* called with (): neither an attribute nor a property */
    bool is_async;
    bool sig_read;
    pp_param_t *params;
    int param_count;
} pp_member_t;

typedef struct {
    int64_t id;
    const char *qn;
    const char *name;
    const char *file;
    const char **base_texts; /* as written, NULL-terminated */
    const char *type_params; /* "|T|U|" or "" */
    pp_member_t *members;    /* sorted by name, methods before attributes */
    int member_count;
    int member_cap;
    int *bases; /* class indices, in source order */
    int base_count;
    int *subs; /* classes that name this one as a base */
    int sub_count;
    int sub_cap;
    int stamp;
    bool is_protocol;
} pp_class_t;

typedef struct {
    int64_t from;
    int64_t to;
} pp_base_edge_t;

/* The answer for one (class, Protocol) pair. */
typedef struct pp_pair {
    int cls;
    int protocol;
    bool fits;
    struct pp_pair *next;
} pp_pair_t;

struct cbm_py_protocols {
    CBMArena arena;
    pp_class_t *classes;
    int count;
    int cap;
    pp_base_edge_t *base_edges;
    int base_edge_count;
    int base_edge_cap;
    CBMHashTable *by_name; /* class name -> index + 1, or -1 when several have it */
    CBMHashTable *by_file; /* "file:name" -> index + 1 */
    CBMHashTable *owners;  /* method name -> pp_owners_t */
    pp_pair_t *pairs[PP_PAIR_BUCKETS];
    int stamp;
    bool failed;
};

typedef struct {
    int *items;
    int count;
    int cap;
} pp_owners_t;

/* ── Loading ──────────────────────────────────────────────────────── */

cbm_py_protocols_t *cbm_py_protocols_new(void) {
    cbm_py_protocols_t *pp = cbm_calloc(CBM_MEM_CLASS_SEMANTIC, sizeof(*pp));
    if (pp) {
        cbm_arena_init(&pp->arena);
    }
    return pp;
}

void cbm_py_protocols_free(cbm_py_protocols_t *pp) {
    if (!pp) {
        return;
    }
    cbm_ht_free(pp->by_name);
    cbm_ht_free(pp->by_file);
    cbm_ht_free(pp->owners);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, pp->classes);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, pp->base_edges);
    cbm_arena_destroy(&pp->arena);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, pp);
}

static void *pp_alloc(cbm_py_protocols_t *pp, size_t n) {
    void *p = cbm_arena_alloc(&pp->arena, n);
    if (p) {
        memset(p, 0, n);
    } else {
        pp->failed = true;
    }
    return p;
}

static const char *pp_dup(cbm_py_protocols_t *pp, const char *s, size_t n) {
    char *p = cbm_arena_strndup(&pp->arena, s, n);
    if (!p) {
        pp->failed = true;
    }
    return p ? p : "";
}

/* Room for one more item in a heap array of the step. */
static bool pp_room(cbm_py_protocols_t *pp, void **items, int count, int *cap, size_t size) {
    if (count < *cap) {
        return true;
    }
    int grown_cap = *cap ? *cap * PAIR_LEN : CBM_SZ_256;
    void *grown = cbm_realloc(CBM_MEM_CLASS_SEMANTIC, *items, (size_t)grown_cap * size);
    if (!grown) {
        pp->failed = true;
        return false;
    }
    *items = grown;
    *cap = grown_cap;
    return true;
}

/* As pp_room, for an array that lives in the arena. */
static bool pp_arena_room(cbm_py_protocols_t *pp, void **items, int count, int *cap, size_t size) {
    if (count < *cap) {
        return true;
    }
    int grown_cap = *cap ? *cap * PAIR_LEN : CBM_SZ_8;
    void *grown = pp_alloc(pp, (size_t)grown_cap * size);
    if (!grown) {
        return false;
    }
    if (count) {
        memcpy(grown, *items, (size_t)count * size);
    }
    *items = grown;
    *cap = grown_cap;
    return true;
}

static bool pp_text_is(const char *s, size_t n, const char *want) {
    return strlen(want) == n && memcmp(s, want, n) == 0;
}

/* The last segment of the dotted name a type text or a base starts with. */
static const char *pp_head(const char *text, size_t *len) {
    const char *from = text;
    const char *p = text;
    for (; *p == '_' || *p == '.' || isalnum((unsigned char)*p) || (unsigned char)*p >= 0x80; p++) {
        if (*p == '.') {
            from = p + SKIP_ONE;
        }
    }
    *len = (size_t)(p - from);
    return from;
}

static bool pp_is_protocol_base(const char *text) {
    size_t n = 0;
    const char *head = pp_head(text, &n);
    return pp_text_is(head, n, "Protocol") && (head[n] == '\0' || head[n] == '[');
}

/* A type text without whitespace and quotes. */
static const char *pp_normalize(cbm_py_protocols_t *pp, const char *s, size_t n) {
    char *out = pp_alloc(pp, n + SKIP_ONE);
    size_t at = 0;
    for (size_t i = 0; out && i < n; i++) {
        if (s[i] == '#') { /* a comment between the lines of a signature */
            while (i < n && s[i] != '\n') {
                i++;
            }
        } else if (!isspace((unsigned char)s[i]) && s[i] != '"' && s[i] != '\'' && s[i] != '\\') {
            out[at++] = s[i];
        }
    }
    return out ? out : "";
}

static pp_member_t *pp_add_member(cbm_py_protocols_t *pp, pp_class_t *c) {
    if (!pp_arena_room(pp, (void **)&c->members, c->member_count, &c->member_cap,
                       sizeof(pp_member_t))) {
        return NULL;
    }
    return &c->members[c->member_count++];
}

/* CBM_PROP_PY_ATTRS (cbm.h). */
static void pp_read_attrs(cbm_py_protocols_t *pp, pp_class_t *c, const char *attrs) {
    while (attrs && *attrs) {
        /* What a method of a Protocol assigns is no member of the Protocol. */
        bool skipped = *attrs == '.' && c->is_protocol;
        attrs += *attrs == '.';
        size_t n = strcspn(attrs, ";");
        size_t name_len = strcspn(attrs, ":=;");
        pp_member_t *m = name_len && !skipped ? pp_add_member(pp, c) : NULL;
        if (m) {
            m->name = pp_dup(pp, attrs, name_len);
            const char *type = attrs + name_len;
            size_t type_len = n - name_len;
            /* `:type` is taken as written; `=Class(` keeps its mark. */
            size_t skip = type_len && *type == ':' ? SKIP_ONE : 0;
            m->type = pp_dup(pp, type + skip, type_len - skip);
        }
        attrs += n;
        attrs += *attrs == ';';
    }
}

static const char *pp_json_str(yyjson_val *root, const char *key) {
    const char *s = yyjson_get_str(yyjson_obj_get(root, key));
    return s ? s : "";
}

void cbm_py_protocols_add_class(cbm_py_protocols_t *pp, int64_t id, const char *qn,
                                const char *name, const char *file, const char *props) {
    if (!pp || !qn || !name || !file ||
        !pp_room(pp, (void **)&pp->classes, pp->count, &pp->cap, sizeof(pp_class_t))) {
        return;
    }
    pp_class_t *c = &pp->classes[pp->count++];
    memset(c, 0, sizeof(*c));
    c->id = id;
    c->qn = pp_dup(pp, qn, strlen(qn));
    c->name = pp_dup(pp, name, strlen(name));
    c->file = pp_dup(pp, file, strlen(file));
    c->type_params = "";
    yyjson_doc *doc = props ? yyjson_read(props, strlen(props), 0) : NULL;
    yyjson_val *root = yyjson_doc_get_root(doc);
    yyjson_val *bases = yyjson_obj_get(root, "base_classes");
    c->base_texts = pp_alloc(pp, (yyjson_arr_size(bases) + SKIP_ONE) * sizeof(char *));
    size_t i;
    size_t max;
    size_t kept = 0;
    yyjson_val *base;
    yyjson_arr_foreach(bases, i, max, base) {
        const char *text = yyjson_get_str(base);
        if (text && c->base_texts) {
            c->base_texts[kept++] = pp_normalize(pp, text, strlen(text));
            c->is_protocol = c->is_protocol || pp_is_protocol_base(text);
        }
    }
    const char *type_params = pp_json_str(root, CBM_PROP_PY_TYPE_PARAMS);
    if (type_params[0]) {
        char *framed = cbm_arena_sprintf(&pp->arena, "|%s|", type_params);
        c->type_params = framed ? framed : "";
    }
    pp_read_attrs(pp, c, pp_json_str(root, CBM_PROP_PY_ATTRS));
    yyjson_doc_free(doc);
}

void cbm_py_protocols_add_base(cbm_py_protocols_t *pp, int64_t cls, int64_t base) {
    if (pp && cls != base &&
        pp_room(pp, (void **)&pp->base_edges, pp->base_edge_count, &pp->base_edge_cap,
                sizeof(pp_base_edge_t))) {
        pp->base_edges[pp->base_edge_count++] = (pp_base_edge_t){cls, base};
    }
}

bool cbm_py_protocols_any(const cbm_py_protocols_t *pp) {
    for (int i = 0; pp && i < pp->count; i++) {
        if (pp->classes[i].is_protocol) {
            return true;
        }
    }
    return false;
}

static int pp_cmp_class_id(const void *a, const void *b) {
    const pp_class_t *x = a;
    const pp_class_t *y = b;
    return (x->id > y->id) - (x->id < y->id);
}

static pp_class_t *pp_class_by_id(cbm_py_protocols_t *pp, int64_t id) {
    pp_class_t key = {.id = id};
    return bsearch(&key, pp->classes, (size_t)pp->count, sizeof(key), pp_cmp_class_id);
}

void cbm_py_protocols_classes_done(cbm_py_protocols_t *pp) {
    if (pp && pp->count > 0) {
        qsort(pp->classes, (size_t)pp->count, sizeof(pp_class_t), pp_cmp_class_id);
    }
}

/* Whether a decorator (`@x.setter`, `@functools.cached_property`) ends in `want`. */
static bool pp_decorator_is(const char *decorator, const char *want) {
    const char *from = decorator;
    from += *from == '@';
    size_t n = 0;
    const char *head = pp_head(from, &n);
    return pp_text_is(head, n, want);
}

/* One parameter text: name, annotation, default. */
static void pp_read_param(cbm_py_protocols_t *pp, pp_param_t *p, const char *s, size_t n) {
    size_t name_len = 0;
    while (name_len < n && (s[name_len] == '_' || isalnum((unsigned char)s[name_len]) ||
                            (unsigned char)s[name_len] >= 0x80)) {
        name_len++;
    }
    p->name = pp_dup(pp, s, name_len);
    p->type = "";
    int depth = 0;
    char quote = 0;
    size_t eq = n;
    for (size_t i = name_len; i < n && eq == n; i++) {
        char ch = s[i];
        if (quote) {
            quote = ch == quote ? 0 : quote;
        } else if (ch == '"' || ch == '\'') {
            quote = ch;
        } else if (strchr("([{", ch)) {
            depth++;
        } else if (strchr(")]}", ch)) {
            depth--;
        } else if (ch == '=' && depth == 0) {
            eq = i;
        }
    }
    p->has_default = eq < n;
    const char *colon = memchr(s + name_len, ':', eq - name_len);
    if (colon) {
        p->type = pp_normalize(pp, colon + SKIP_ONE, (size_t)(s + eq - colon) - SKIP_ONE);
    }
}

/* One item of a parameter list, between two commas. */
static void pp_read_item(cbm_py_protocols_t *pp, pp_member_t *m, int *cap, pp_kind_t *kind,
                         const char *s, size_t n) {
    for (;;) { /* whitespace and comment lines before it */
        while (n && isspace((unsigned char)*s)) {
            s++;
            n--;
        }
        if (!n || *s != '#') {
            break;
        }
        while (n && *s != '\n') {
            s++;
            n--;
        }
    }
    while (n && isspace((unsigned char)s[n - SKIP_ONE])) {
        n--;
    }
    if (!n) {
        return;
    }
    if (*s == '/') {
        for (int i = 0; i < m->param_count; i++) {
            m->params[i].kind = PP_POSITIONAL_ONLY;
        }
        return;
    }
    pp_kind_t own = *kind;
    if (*s == '*') {
        *kind = PP_KEYWORD;
        size_t stars = n > SKIP_ONE && s[SKIP_ONE] == '*' ? PAIR_LEN : SKIP_ONE;
        own = stars == PAIR_LEN ? PP_KWARGS : PP_ARGS;
        s += stars;
        n -= stars;
        while (n && isspace((unsigned char)*s)) {
            s++;
            n--;
        }
        if (!n || *s == '#') {
            return; /* the bare `*` */
        }
    }
    if (!pp_arena_room(pp, (void **)&m->params, m->param_count, cap, sizeof(pp_param_t))) {
        return;
    }
    pp_param_t *p = &m->params[m->param_count++];
    pp_read_param(pp, p, s, n);
    p->kind = own;
}

/* The parameters of `(self, a: int, *, b: str = "x")`, without the receiver. */
static void pp_read_signature(cbm_py_protocols_t *pp, pp_member_t *m, const char *sig,
                              bool is_static) {
    size_t len = sig ? strlen(sig) : 0;
    if (len < PAIR_LEN || sig[0] != '(' || sig[len - SKIP_ONE] != ')') {
        return;
    }
    m->sig_read = true;
    int cap = 0;
    int depth = 0;
    char quote = 0;
    pp_kind_t kind = PP_POSITIONAL;
    size_t from = SKIP_ONE;
    for (size_t i = SKIP_ONE; i < len; i++) {
        char ch = sig[i];
        if (quote) {
            quote = ch == quote ? 0 : quote;
        } else if (ch == '#') {
            while (i + SKIP_ONE < len && sig[i] != '\n') {
                i++;
            }
        } else if (ch == '"' || ch == '\'') {
            quote = ch;
        } else if (strchr("([{", ch)) {
            depth++;
        } else if (depth > 0 && strchr(")]}", ch)) {
            depth--;
        } else if (depth == 0 && (ch == ',' || i == len - SKIP_ONE)) {
            pp_read_item(pp, m, &cap, &kind, sig + from, i - from);
            from = i + SKIP_ONE;
        }
    }
    if (!is_static && m->param_count > 0 && m->params[0].kind <= PP_POSITIONAL_ONLY) {
        m->params++;
        m->param_count--;
    }
}

void cbm_py_protocols_add_method(cbm_py_protocols_t *pp, int64_t cls, int64_t id, const char *name,
                                 const char *props) {
    pp_class_t *c = pp && name ? pp_class_by_id(pp, cls) : NULL;
    pp_member_t *m = c ? pp_add_member(pp, c) : NULL;
    if (!m) {
        return;
    }
    m->name = pp_dup(pp, name, strlen(name));
    m->id = id;
    m->is_method = true;
    m->type = "";
    yyjson_doc *doc = props ? yyjson_read(props, strlen(props), 0) : NULL;
    yyjson_val *root = yyjson_doc_get_root(doc);
    bool is_static = false;
    size_t i;
    size_t max;
    yyjson_val *decorator;
    yyjson_arr_foreach(yyjson_obj_get(root, "decorators"), i, max, decorator) {
        const char *text = yyjson_get_str(decorator);
        if (!text) {
            continue;
        }
        is_static = is_static || pp_decorator_is(text, "staticmethod");
        if (pp_decorator_is(text, "property") || pp_decorator_is(text, "cached_property") ||
            pp_decorator_is(text, "setter") || pp_decorator_is(text, "deleter")) {
            m->is_method = false;
        }
    }
    const char *result = pp_json_str(root, "return_type");
    m->type = pp_normalize(pp, result, strlen(result));
    m->is_async = pp_json_str(root, CBM_PROP_PY_ASYNC)[0] != '\0';
    if (m->is_method) {
        pp_read_signature(pp, m, pp_json_str(root, "signature"), is_static);
    }
    yyjson_doc_free(doc);
}

/* ── Lookups ──────────────────────────────────────────────────────── */

static int pp_cmp_class_qn(const void *a, const void *b) {
    const pp_class_t *x = a;
    const pp_class_t *y = b;
    int by_qn = strcmp(x->qn, y->qn);
    return by_qn ? by_qn : strcmp(x->file, y->file);
}

/* A method stands before an attribute of the same name. */
static int pp_cmp_member(const void *a, const void *b) {
    const pp_member_t *x = a;
    const pp_member_t *y = b;
    int by_name = strcmp(x->name, y->name);
    return by_name ? by_name : (x->id == 0) - (y->id == 0);
}

static int pp_index(const void *slot) {
    return (int)((intptr_t)slot - SKIP_ONE);
}

static int pp_class_in_file(cbm_py_protocols_t *pp, const char *file, const char *name, size_t n) {
    char key[CBM_SZ_1K];
    int len = snprintf(key, sizeof(key), "%s:%.*s", file, (int)n, name);
    return len > 0 && (size_t)len < sizeof(key) ? pp_index(cbm_ht_get(pp->by_file, key)) : -1;
}

/* The class a name written in class `at` means: one of the same file, else the
 * only one of the project with that name; -1 when it is not known. */
static int pp_find_class(cbm_py_protocols_t *pp, int at, const char *name, size_t n) {
    if (!n || n >= CBM_SZ_256) {
        return -1;
    }
    int found = pp_class_in_file(pp, pp->classes[at].file, name, n);
    if (found >= 0) {
        return found;
    }
    char key[CBM_SZ_256];
    memcpy(key, name, n);
    key[n] = '\0';
    void *slot = cbm_ht_get(pp->by_name, key);
    return (intptr_t)slot > 0 ? pp_index(slot) : -1;
}

/* Where the base text of a class that names `base` stands, for source order. */
static int pp_base_position(const pp_class_t *c, const pp_class_t *base) {
    int i = 0;
    for (; c->base_texts && c->base_texts[i]; i++) {
        size_t n = 0;
        const char *head = pp_head(c->base_texts[i], &n);
        if (pp_text_is(head, n, base->name)) {
            return i;
        }
    }
    return i;
}

static void pp_link_base(cbm_py_protocols_t *pp, int cls, int base) {
    pp_class_t *c = &pp->classes[cls];
    pp_class_t *b = &pp->classes[base];
    int at = c->base_count;
    int *bases = pp_alloc(pp, (size_t)(c->base_count + SKIP_ONE) * sizeof(int));
    if (!bases || !pp_arena_room(pp, (void **)&b->subs, b->sub_count, &b->sub_cap, sizeof(int))) {
        return;
    }
    for (int i = 0; i < c->base_count; i++) {
        bases[i] = c->bases[i];
    }
    int position = pp_base_position(c, b);
    while (at > 0) {
        int before = pp_base_position(c, &pp->classes[bases[at - SKIP_ONE]]);
        if (before < position || (before == position && bases[at - SKIP_ONE] < base)) {
            break;
        }
        bases[at] = bases[at - SKIP_ONE];
        at--;
    }
    bases[at] = base;
    c->bases = bases;
    c->base_count++;
    b->subs[b->sub_count++] = cls;
}

static void pp_add_owner(cbm_py_protocols_t *pp, const char *name, int cls) {
    pp_owners_t *list = cbm_ht_get(pp->owners, name);
    if (!list) {
        list = pp_alloc(pp, sizeof(*list));
        if (!list) {
            return;
        }
        cbm_ht_set(pp->owners, name, list);
    }
    if (pp_arena_room(pp, (void **)&list->items, list->count, &list->cap, sizeof(int))) {
        list->items[list->count++] = cls;
    }
}

static int pp_cmp_id(const void *a, const void *b) {
    int64_t x = *(const int64_t *)a;
    int64_t y = *(const int64_t *)b;
    return (x > y) - (x < y);
}

/* Orders the classes by name, which no id decides, and builds the lookups. */
static bool pp_build(cbm_py_protocols_t *pp) {
    int64_t *ids = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, (size_t)pp->count * sizeof(*ids));
    int *index = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, (size_t)pp->count * sizeof(*index));
    pp->by_name = cbm_ht_create_in(CBM_MEM_CLASS_SEMANTIC, (uint32_t)pp->count);
    pp->by_file = cbm_ht_create_in(CBM_MEM_CLASS_SEMANTIC, (uint32_t)pp->count);
    pp->owners = cbm_ht_create_in(CBM_MEM_CLASS_SEMANTIC, (uint32_t)CBM_SZ_1K);
    bool ok = ids && index && pp->by_name && pp->by_file && pp->owners;
    if (ok) {
        /* id order -> name order: the base edges name ids. */
        for (int i = 0; i < pp->count; i++) {
            ids[i] = pp->classes[i].id;
        }
        qsort(pp->classes, (size_t)pp->count, sizeof(pp_class_t), pp_cmp_class_qn);
        for (int i = 0; i < pp->count; i++) {
            const int64_t *at =
                bsearch(&pp->classes[i].id, ids, (size_t)pp->count, sizeof(*ids), pp_cmp_id);
            index[at - ids] = i;
        }
        for (int e = 0; e < pp->base_edge_count; e++) {
            const pp_base_edge_t *edge = &pp->base_edges[e];
            const int64_t *from =
                bsearch(&edge->from, ids, (size_t)pp->count, sizeof(*ids), pp_cmp_id);
            const int64_t *to = bsearch(&edge->to, ids, (size_t)pp->count, sizeof(*ids), pp_cmp_id);
            if (from && to) {
                pp_link_base(pp, index[from - ids], index[to - ids]);
            }
        }
    }
    for (int i = 0; ok && i < pp->count; i++) {
        pp_class_t *c = &pp->classes[i];
        if (c->member_count > 0) {
            qsort(c->members, (size_t)c->member_count, sizeof(pp_member_t), pp_cmp_member);
        }
        for (int m = 0; m < c->member_count; m++) {
            c->members[m].owner = i;
            if (c->members[m].is_method) {
                pp_add_owner(pp, c->members[m].name, i);
            }
        }
        bool taken = cbm_ht_has(pp->by_name, c->name);
        cbm_ht_set(pp->by_name, c->name, (void *)(intptr_t)(taken ? -1 : i + SKIP_ONE));
        char *key = cbm_arena_sprintf(&pp->arena, "%s:%s", c->file, c->name);
        if (!key) {
            pp->failed = true;
        } else if (!cbm_ht_has(pp->by_file, key)) {
            cbm_ht_set(pp->by_file, key, (void *)(intptr_t)(i + SKIP_ONE));
        }
    }
    cbm_free(CBM_MEM_CLASS_SEMANTIC, ids);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, index);
    return ok && !pp->failed;
}

static const pp_member_t *pp_own_member(const pp_class_t *c, const char *name) {
    int lo = 0;
    int hi = c->member_count;
    while (lo < hi) { /* the first of the name: the method before the attribute */
        int mid = lo + (hi - lo) / PAIR_LEN;
        if (strcmp(c->members[mid].name, name) < 0) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    return lo < c->member_count && strcmp(c->members[lo].name, name) == 0 ? &c->members[lo] : NULL;
}

static const pp_member_t *pp_member_walk(cbm_py_protocols_t *pp, int cls, const char *name,
                                         int depth) {
    pp_class_t *c = &pp->classes[cls];
    if (c->stamp == pp->stamp || depth > PP_MAX_DEPTH) {
        return NULL;
    }
    c->stamp = pp->stamp;
    const pp_member_t *m = pp_own_member(c, name);
    for (int i = 0; !m && i < c->base_count; i++) {
        m = pp_member_walk(pp, c->bases[i], name, depth + SKIP_ONE);
    }
    return m;
}

/* A member of the class or of a base, the nearest first. */
static const pp_member_t *pp_member(cbm_py_protocols_t *pp, int cls, const char *name) {
    pp->stamp++;
    return pp_member_walk(pp, cls, name, 0);
}

static bool pp_descends_walk(cbm_py_protocols_t *pp, int cls, int from, int depth) {
    pp_class_t *c = &pp->classes[cls];
    if (cls == from) {
        return true;
    }
    if (c->stamp == pp->stamp || depth > PP_MAX_DEPTH) {
        return false;
    }
    c->stamp = pp->stamp;
    for (int i = 0; i < c->base_count; i++) {
        if (pp_descends_walk(pp, c->bases[i], from, depth + SKIP_ONE)) {
            return true;
        }
    }
    return false;
}

static bool pp_descends(cbm_py_protocols_t *pp, int cls, int from) {
    pp->stamp++;
    return pp_descends_walk(pp, cls, from, 0);
}

/* ── Types ────────────────────────────────────────────────────────── */

/* A slice of a normalized type text, and the class it is written in. */
typedef struct {
    const char *s;
    size_t n;
    int at;
    int self; /* the class that is compared: what `Self` means */
} pp_type_t;

static bool pp_fits(cbm_py_protocols_t *pp, int cls, int protocol, int depth);
static bool pp_assignable(cbm_py_protocols_t *pp, pp_type_t a, pp_type_t b, int depth);

static pp_type_t pp_type_of(const char *type, const pp_member_t *in, int cls) {
    return (pp_type_t){type, strlen(type), in->owner, cls};
}

/* The last segment of the dotted name the type starts with. */
static const char *pp_type_head(pp_type_t t, size_t *len) {
    size_t from = 0;
    size_t i = 0;
    for (; i < t.n && (t.s[i] == '_' || t.s[i] == '.' || isalnum((unsigned char)t.s[i]) ||
                       (unsigned char)t.s[i] >= 0x80);
         i++) {
        from = t.s[i] == '.' ? i + SKIP_ONE : from;
    }
    *len = i - from;
    return t.s + from;
}

static bool pp_type_is(pp_type_t t, const char *want) {
    return pp_text_is(t.s, t.n, want);
}

/* Whether `t` is `Name[...]` as a whole; `args` is what stands inside. */
static bool pp_subscript(pp_type_t t, pp_type_t *args, const char **head, size_t *head_len) {
    size_t open = 0;
    while (open < t.n && t.s[open] != '[' && t.s[open] != '|') {
        open++;
    }
    if (open == 0 || open >= t.n || t.s[open] != '[' || t.s[t.n - SKIP_ONE] != ']') {
        return false;
    }
    int depth = 0;
    for (size_t i = open; i < t.n; i++) {
        depth += t.s[i] == '[' || t.s[i] == '(';
        depth -= t.s[i] == ']' || t.s[i] == ')';
        if (depth == 0 && i + SKIP_ONE < t.n) {
            return false; /* `list[A]|list[B]` */
        }
    }
    size_t last = 0;
    for (size_t i = 0; i < open; i++) {
        last = t.s[i] == '.' ? i + SKIP_ONE : last;
    }
    *head = t.s + last;
    *head_len = open - last;
    *args = (pp_type_t){t.s + open + SKIP_ONE, t.n - open - PAIR_LEN, t.at, t.self};
    return true;
}

/* Takes the next part of `rest` up to `sep` outside brackets. */
static bool pp_next_part(pp_type_t *rest, char sep, pp_type_t *part) {
    if (!rest->n) {
        return false;
    }
    int depth = 0;
    size_t i = 0;
    for (; i < rest->n; i++) {
        char ch = rest->s[i];
        depth += ch == '[' || ch == '(';
        depth -= ch == ']' || ch == ')';
        if (ch == sep && depth == 0) {
            break;
        }
    }
    *part = (pp_type_t){rest->s, i, rest->at, rest->self};
    size_t skip = i < rest->n ? i + SKIP_ONE : i;
    rest->s += skip;
    rest->n -= skip;
    return true;
}

/* Removes the wrappers that do not change what a value is. */
static pp_type_t pp_unwrap(pp_type_t t) {
    static const char *const wrappers[] = {"ClassVar", "Final",    "Annotated",
                                           "ReadOnly", "Required", "NotRequired"};
    pp_type_t args;
    const char *head = NULL;
    size_t head_len = 0;
    for (int guard = 0; guard < PP_MAX_DEPTH && pp_subscript(t, &args, &head, &head_len); guard++) {
        bool wraps = false;
        for (size_t i = 0; i < sizeof(wrappers) / sizeof(wrappers[0]); i++) {
            wraps = wraps || pp_text_is(head, head_len, wrappers[i]);
        }
        if (!wraps || !pp_next_part(&args, ',', &t)) {
            break;
        }
    }
    return t;
}

/* Whether a type text names a type variable: a type parameter of its class or
 * of a base, a name in the brackets of a base that is no class of the project
 * (`Protocol[T]`), or, inside brackets, an all-capital name that is none. */
static bool pp_is_type_variable(cbm_py_protocols_t *pp, int at, const char *name, size_t n,
                                bool bracketed) {
    if (pp_find_class(pp, at, name, n) >= 0) {
        return false;
    }
    bool capital = bracketed;
    for (size_t i = 0; capital && i < n; i++) {
        capital = name[i] == '_' || (name[i] >= 'A' && name[i] <= 'Z');
    }
    if (capital) {
        return true;
    }
    const pp_class_t *c = &pp->classes[at];
    for (const char *p = c->type_params; (p = strchr(p, '|')) != NULL && p[SKIP_ONE];) {
        p++;
        if (strncmp(p, name, n) == 0 && p[n] == '|') {
            return true;
        }
    }
    for (int i = 0; c->base_texts && c->base_texts[i]; i++) {
        const char *p = strchr(c->base_texts[i], '[');
        while (p && *p) {
            p += strcspn(p, "_ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz");
            size_t len = 0;
            const char *word = pp_head(p, &len);
            if (len == n && memcmp(word, name, n) == 0) {
                return true;
            }
            p = word + len;
        }
    }
    return false;
}

static bool pp_has_type_variable(cbm_py_protocols_t *pp, pp_type_t t) {
    bool bracketed = memchr(t.s, '[', t.n) != NULL;
    size_t i = 0;
    while (i < t.n) {
        size_t from = i;
        while (i < t.n && (t.s[i] == '_' || isalnum((unsigned char)t.s[i]))) {
            i++;
        }
        if (i > from && pp_is_type_variable(pp, t.at, t.s + from, i - from, bracketed)) {
            return true;
        }
        i += i == from;
    }
    return false;
}

static const char *const pp_builtins[] = {"int",  "str",  "bytes", "float", "bool",
                                          "None", "dict", "list",  "set",   "tuple"};

static int pp_builtin(const char *name, size_t n) {
    for (size_t i = 0; i < sizeof(pp_builtins) / sizeof(pp_builtins[0]); i++) {
        if (pp_text_is(name, n, pp_builtins[i])) {
            return (int)i;
        }
    }
    return -1;
}

/* bool is an int, and both are taken where a float is asked. */
static bool pp_builtin_assignable(int a, int b) {
    const char *from = pp_builtins[a];
    const char *to = pp_builtins[b];
    return a == b || (strcmp(from, "bool") == 0 && strcmp(to, "int") == 0) ||
           (strcmp(to, "float") == 0 && (strcmp(from, "int") == 0 || strcmp(from, "bool") == 0));
}

/* Whether a base of the class is not in the project. */
static bool pp_has_outer_base(const cbm_py_protocols_t *pp, int cls) {
    const pp_class_t *c = &pp->classes[cls];
    int n = 0;
    while (c->base_texts && c->base_texts[n]) {
        n++;
    }
    return n > c->base_count;
}

/* `A|B` and `Optional[A]` against `C|D`: every part of `a` needs one of `b`. */
static bool pp_union_assignable(cbm_py_protocols_t *pp, pp_type_t a, pp_type_t b, int depth) {
    pp_type_t part;
    while (pp_next_part(&a, '|', &part)) {
        pp_type_t rest = b;
        pp_type_t want;
        bool fits = false;
        while (!fits && pp_next_part(&rest, '|', &want)) {
            fits = pp_assignable(pp, part, want, depth + SKIP_ONE);
        }
        if (!fits) {
            return false;
        }
    }
    return true;
}

static bool pp_args_assignable(cbm_py_protocols_t *pp, pp_type_t a, pp_type_t b, int depth) {
    pp_type_t x;
    pp_type_t y;
    for (;;) {
        bool more_a = pp_next_part(&a, ',', &x);
        bool more_b = pp_next_part(&b, ',', &y);
        if (!more_a || !more_b) {
            return true; /* `tuple[A,...]` and `tuple[()]`: the count is no proof */
        }
        if (!pp_assignable(pp, x, y, depth + SKIP_ONE)) {
            return false;
        }
    }
}

/* The type a class body gives by value: `=Name(` is a Name, `=Name.` is one
 * when Name is an Enum. An empty type when it is not known. */
static pp_type_t pp_value_type(cbm_py_protocols_t *pp, pp_type_t t) {
    if (!t.n || t.s[0] != '=') {
        return t;
    }
    pp_type_t name = {t.s + SKIP_ONE, t.n - PAIR_LEN, t.at, t.self};
    int cls = pp_find_class(pp, t.at, name.s, name.n);
    bool known = cls >= 0 && t.s[t.n - SKIP_ONE] == '(';
    if (cls >= 0 && !known) {
        const pp_class_t *c = &pp->classes[cls];
        for (int i = 0; c->base_texts && c->base_texts[i]; i++) {
            size_t n = 0;
            const char *head = pp_head(c->base_texts[i], &n);
            known = known || (n >= sizeof("Enum") - SKIP_ONE &&
                              pp_text_is(head + n - (sizeof("Enum") - SKIP_ONE),
                                         sizeof("Enum") - SKIP_ONE, "Enum"));
        }
    }
    return known ? name : (pp_type_t){"", 0, t.at, t.self};
}

/* `Optional[X]` as the two parts of a union. */
static bool pp_optional(pp_type_t t, pp_type_t *inner) {
    const char *head = NULL;
    size_t n = 0;
    return pp_subscript(t, inner, &head, &n) && pp_text_is(head, n, "Optional");
}

static bool pp_is_union(pp_type_t t) {
    pp_type_t rest = t;
    pp_type_t part;
    return pp_next_part(&rest, '|', &part) && part.n < t.n;
}

/* False only when it is proven that a value of type `a` is not taken where `b`
 * is asked. */
static bool pp_assignable(cbm_py_protocols_t *pp, pp_type_t a, pp_type_t b, int depth) {
    a = pp_unwrap(pp_value_type(pp, a));
    b = pp_unwrap(pp_value_type(pp, b));
    if (!a.n || !b.n || depth > PP_MAX_DEPTH || (a.n == b.n && memcmp(a.s, b.s, a.n) == 0)) {
        return true;
    }
    size_t head_a_len = 0;
    size_t head_b_len = 0;
    const char *head_a = pp_type_head(a, &head_a_len);
    const char *head_b = pp_type_head(b, &head_b_len);
    if (pp_text_is(head_a, head_a_len, "Any") || pp_text_is(head_b, head_b_len, "Any") ||
        pp_type_is(b, "object") || pp_has_type_variable(pp, a) || pp_has_type_variable(pp, b)) {
        return true;
    }
    pp_type_t inner;
    if (pp_optional(b, &inner)) {
        return pp_type_is(a, "None") || pp_assignable(pp, a, inner, depth + SKIP_ONE) ||
               (pp_is_union(a) && pp_union_assignable(pp, a, b, depth));
    }
    if (pp_optional(a, &inner)) {
        pp_type_t none = {"None", sizeof("None") - SKIP_ONE, a.at, a.self};
        return pp_assignable(pp, none, b, depth + SKIP_ONE) &&
               pp_assignable(pp, inner, b, depth + SKIP_ONE);
    }
    if (pp_is_union(a) || pp_is_union(b)) {
        return pp_union_assignable(pp, a, b, depth);
    }
    pp_type_t args_a;
    pp_type_t args_b;
    const char *name_a = NULL;
    const char *name_b = NULL;
    size_t name_a_len = 0;
    size_t name_b_len = 0;
    if (pp_subscript(a, &args_a, &name_a, &name_a_len) &&
        pp_subscript(b, &args_b, &name_b, &name_b_len) && name_a_len == name_b_len &&
        memcmp(name_a, name_b, name_a_len) == 0) {
        return pp_args_assignable(pp, args_a, args_b, depth);
    }
    int builtin_a = pp_builtin(head_a, head_a_len);
    int builtin_b = pp_builtin(head_b, head_b_len);
    if (builtin_a >= 0 && builtin_b >= 0) {
        return pp_builtin_assignable(builtin_a, builtin_b);
    }
    int class_a = pp_text_is(head_a, head_a_len, "Self")
                      ? a.self
                      : pp_find_class(pp, a.at, head_a, head_a_len);
    int class_b = pp_text_is(head_b, head_b_len, "Self")
                      ? b.self
                      : pp_find_class(pp, b.at, head_b, head_b_len);
    if (class_a >= 0 && class_b >= 0) {
        if (pp_descends(pp, class_a, class_b)) {
            return true;
        }
        return pp->classes[class_b].is_protocol && pp_fits(pp, class_a, class_b, depth + SKIP_ONE);
    }
    if (class_a >= 0 && builtin_b >= 0) {
        return pp_has_outer_base(pp, class_a); /* `class Amount(int)` */
    }
    return !(class_b >= 0 && builtin_a >= 0 && !pp->classes[class_b].is_protocol);
}

/* ── A member against a member ────────────────────────────────────── */

/* A plain def that hands out an awaitable or an iterator stands for `async def`. */
static bool pp_result_is_async(const char *type) {
    return strstr(type, "Awaitable") || strstr(type, "Coroutine") || strstr(type, "Iterator") ||
           strstr(type, "Generator") || strstr(type, "Iterable");
}

static pp_param_t *pp_param_named(const pp_member_t *m, const char *name) {
    for (int i = 0; i < m->param_count; i++) {
        pp_param_t *p = &m->params[i];
        if ((p->kind == PP_POSITIONAL || p->kind == PP_KEYWORD) && strcmp(p->name, name) == 0) {
            return p;
        }
    }
    return NULL;
}

static bool pp_takes(const pp_member_t *m, pp_kind_t kind) {
    for (int i = 0; i < m->param_count; i++) {
        if (m->params[i].kind == kind) {
            return true;
        }
    }
    return false;
}

/* The parameter of `have` that takes what the Protocol passes as `want`. False:
 * none does. *slot is NULL when `*args` or `**kwargs` takes it. */
static bool pp_param_slot(const pp_member_t *have, const pp_param_t *want, int *position,
                          pp_param_t **slot) {
    *slot = NULL;
    if (want->kind == PP_ARGS || want->kind == PP_KWARGS) {
        return pp_takes(have, want->kind);
    }
    if (want->kind == PP_KEYWORD) {
        *slot = pp_param_named(have, want->name);
        return *slot || pp_takes(have, PP_KWARGS);
    }
    if (*position < have->param_count && have->params[*position].kind <= PP_POSITIONAL_ONLY) {
        *slot = &have->params[(*position)++];
        /* A caller may pass it by name, unless the name says it is private. */
        return want->kind == PP_POSITIONAL_ONLY || strncmp(want->name, "__", PAIR_LEN) == 0 ||
               ((*slot)->kind == PP_POSITIONAL && strcmp((*slot)->name, want->name) == 0);
    }
    return pp_takes(have, PP_ARGS) &&
           (want->kind == PP_POSITIONAL_ONLY || strncmp(want->name, "__", PAIR_LEN) == 0 ||
            pp_takes(have, PP_KWARGS));
}

/* `*args, **kwargs` without types stand for any parameters. */
static bool pp_takes_anything(const pp_member_t *m) {
    int open = 0;
    for (int i = 0; i < m->param_count; i++) {
        const pp_param_t *p = &m->params[i];
        open += (p->kind == PP_ARGS || p->kind == PP_KWARGS) &&
                (p->type[0] == '\0' || strcmp(p->type, "Any") == 0);
    }
    return open == PAIR_LEN && m->param_count == PAIR_LEN;
}

static bool pp_method_fits(cbm_py_protocols_t *pp, int cls, const pp_member_t *have,
                           const pp_member_t *want, int depth) {
    if (have->is_async != want->is_async && !pp_result_is_async(have->type) &&
        !pp_result_is_async(want->type)) {
        return false;
    }
    if (have->sig_read && want->sig_read && !pp_takes_anything(want)) {
        for (int i = 0; i < have->param_count; i++) {
            have->params[i].used = false;
        }
        int position = 0;
        for (int i = 0; i < want->param_count; i++) {
            const pp_param_t *p = &want->params[i];
            pp_param_t *slot = NULL;
            if (!pp_param_slot(have, p, &position, &slot)) {
                return false;
            }
            if (slot) {
                slot->used = true;
                if (p->has_default && !slot->has_default) {
                    return false;
                }
            }
        }
        for (int i = 0; i < have->param_count; i++) {
            const pp_param_t *p = &have->params[i];
            if (p->kind <= PP_KEYWORD && !p->used && !p->has_default) {
                return false; /* asked for in addition */
            }
        }
        /* The types last: they may lead to other Protocols and back to these
         * parameters' marks. */
        position = 0;
        for (int i = 0; i < want->param_count; i++) {
            const pp_param_t *p = &want->params[i];
            pp_param_t *slot = NULL;
            (void)pp_param_slot(have, p, &position, &slot);
            if (slot && !pp_assignable(pp, pp_type_of(p->type, want, cls),
                                       pp_type_of(slot->type, have, cls), depth)) {
                return false;
            }
        }
    }
    return pp_assignable(pp, pp_type_of(have->type, have, cls), pp_type_of(want->type, want, cls),
                         depth);
}

/* ── A class against a Protocol ───────────────────────────────────── */

typedef bool (*pp_member_fn)(cbm_py_protocols_t *pp, const pp_member_t *want, void *ud);

static bool pp_each_member_walk(cbm_py_protocols_t *pp, int protocol, int root, pp_member_fn fn,
                                void *ud, int depth) {
    const pp_class_t *c = &pp->classes[protocol];
    if (depth > PP_MAX_DEPTH) {
        return true;
    }
    for (int i = 0; i < c->member_count; i++) {
        const char *name = c->members[i].name;
        bool again = i > 0 && strcmp(c->members[i - SKIP_ONE].name, name) == 0;
        if (again || strcmp(name, "__init__") == 0 || strcmp(name, "__slots__") == 0) {
            continue;
        }
        /* The nearest declaration is the one that counts. */
        const pp_member_t *nearest = depth ? pp_member(pp, root, name) : &c->members[i];
        if (nearest == &c->members[i] && !fn(pp, nearest, ud)) {
            return false;
        }
    }
    for (int i = 0; i < c->base_count; i++) {
        if (!pp_each_member_walk(pp, c->bases[i], root, fn, ud, depth + SKIP_ONE)) {
            return false;
        }
    }
    return true;
}

/* Every member the Protocol asks for, those of its base Protocols too, until
 * `fn` answers false. */
static bool pp_each_member(cbm_py_protocols_t *pp, int protocol, pp_member_fn fn, void *ud) {
    return pp_each_member_walk(pp, protocol, protocol, fn, ud, 0);
}

typedef struct {
    int cls;
    int depth;
} pp_check_t;

// pp_member_fn fixes the parameter types.
// cppcheck-suppress constParameterCallback
static bool pp_check_member(cbm_py_protocols_t *pp, const pp_member_t *want, void *ud) {
    const pp_check_t *check = ud;
    int cls = check->cls;
    const pp_member_t *have = pp_member(pp, cls, want->name);
    if (!have || have->is_method != want->is_method) {
        return false;
    }
    if (want->is_method) {
        return pp_method_fits(pp, cls, have, want, check->depth);
    }
    pp_type_t from = pp_type_of(have->type, have, cls);
    pp_type_t to = pp_type_of(want->type, want, cls);
    /* An attribute can be written through the Protocol: its type is the same one.
     * A property is only read. A type taken from a value is not declared. */
    bool written = want->id == 0 && have->id == 0 && have->type[0] != '=' && want->type[0] != '=';
    return pp_assignable(pp, from, to, check->depth) &&
           (!written || pp_assignable(pp, to, from, check->depth));
}

/* The members a Protocol gets from a base outside the project, by the name of
 * the base; without methods it asks for nothing a class could lack. */
static const char *const *pp_outer_members(const char *name, size_t n) {
    static const char *const known[][5] = {
        {"Protocol", NULL},
        {"Generic", NULL},
        {"ABC", NULL},
        {"object", NULL},
        {"Hashable", NULL},
        {"Sized", "__len__", NULL},
        {"Container", "__contains__", NULL},
        {"Iterable", "__iter__", NULL},
        {"Iterator", "__iter__", "__next__", NULL},
        {"Reversible", "__iter__", "__reversed__", NULL},
        {"Collection", "__len__", "__iter__", "__contains__", NULL},
        {"Callable", "__call__", NULL},
        {"Awaitable", "__await__", NULL},
        {"AsyncIterable", "__aiter__", NULL},
        {"AsyncIterator", "__aiter__", "__anext__", NULL},
        {"AbstractContextManager", "__enter__", "__exit__", NULL},
        {"ContextManager", "__enter__", "__exit__", NULL},
        {"AbstractAsyncContextManager", "__aenter__", "__aexit__", NULL},
        {"AsyncContextManager", "__aenter__", "__aexit__", NULL},
        {"SupportsInt", "__int__", NULL},
        {"SupportsFloat", "__float__", NULL},
        {"SupportsIndex", "__index__", NULL},
        {"SupportsAbs", "__abs__", NULL},
        {"SupportsBytes", "__bytes__", NULL},
    };
    for (size_t i = 0; i < sizeof(known) / sizeof(known[0]); i++) {
        if (pp_text_is(name, n, known[i][0])) {
            return &known[i][SKIP_ONE];
        }
    }
    return NULL;
}

/* Whether the class has what the Protocol takes from bases outside the project.
 * A base that is not known may ask for more: no class is said to fit. */
static bool pp_outer_fits(cbm_py_protocols_t *pp, int cls, int protocol, int depth) {
    const pp_class_t *c = &pp->classes[protocol];
    for (int i = 0; c->base_texts && c->base_texts[i]; i++) {
        size_t n = 0;
        const char *head = pp_head(c->base_texts[i], &n);
        bool inside = false;
        for (int b = 0; b < c->base_count; b++) {
            inside = inside || pp_text_is(head, n, pp->classes[c->bases[b]].name);
        }
        if (inside) {
            continue;
        }
        const char *const *members = pp_outer_members(head, n);
        if (!members) {
            return false;
        }
        for (; *members; members++) {
            if (!pp_member(pp, cls, *members)) {
                return false;
            }
        }
    }
    for (int b = 0; b < c->base_count; b++) {
        if (depth > PP_MAX_DEPTH || !pp_outer_fits(pp, cls, c->bases[b], depth + SKIP_ONE)) {
            return false;
        }
    }
    return true;
}

/* Whether nothing proves that the class does not satisfy the Protocol. A pair
 * that is asked again while it is being answered counts as fitting. */
static bool pp_fits(cbm_py_protocols_t *pp, int cls, int protocol, int depth) {
    unsigned slot = ((unsigned)cls * 31U + (unsigned)protocol) % PP_PAIR_BUCKETS;
    for (const pp_pair_t *p = pp->pairs[slot]; p; p = p->next) {
        if (p->cls == cls && p->protocol == protocol) {
            return p->fits;
        }
    }
    pp_pair_t *pair = pp_alloc(pp, sizeof(*pair));
    if (!pair) {
        return false;
    }
    *pair = (pp_pair_t){cls, protocol, true, pp->pairs[slot]};
    pp->pairs[slot] = pair;
    pp_check_t check = {cls, depth};
    pair->fits =
        pp_descends(pp, cls, protocol) || (pp_outer_fits(pp, cls, protocol, 0) &&
                                           pp_each_member(pp, protocol, pp_check_member, &check));
    return pair->fits;
}

/* ── The edges ────────────────────────────────────────────────────── */

// pp_member_fn fixes the parameter types.
// cppcheck-suppress constParameterCallback
static bool pp_find_rarest(cbm_py_protocols_t *pp, const pp_member_t *want, void *ud) {
    const pp_owners_t **fewest = ud;
    if (want->is_method) {
        const pp_owners_t *owners = cbm_ht_get(pp->owners, want->name);
        if (owners && (!*fewest || owners->count < (*fewest)->count)) {
            *fewest = owners;
        }
    }
    return true;
}

typedef struct {
    int cls;
    cbm_py_protocol_edge_fn fn;
    void *ud;
} pp_emit_t;

// pp_member_fn fixes the parameter types.
// cppcheck-suppress constParameterCallback
static bool pp_emit_override(cbm_py_protocols_t *pp, const pp_member_t *want, void *ud) {
    const pp_emit_t *emit = ud;
    const pp_member_t *have = want->is_method ? pp_member(pp, emit->cls, want->name) : NULL;
    if (have && have->id && have->id != want->id) {
        emit->fn(have->id, want->id, "OVERRIDE", emit->ud);
    }
    return true;
}

static int pp_cmp_int(const void *a, const void *b) {
    return *(const int *)a - *(const int *)b;
}

/* The classes that may have a method: its owners and all that inherit it. */
static int pp_collect(cbm_py_protocols_t *pp, const pp_owners_t *owners, char *marked, int *out) {
    int n = 0;
    memset(marked, 0, (size_t)pp->count);
    for (int i = 0; i < owners->count; i++) {
        if (!marked[owners->items[i]]) {
            marked[owners->items[i]] = 1;
            out[n++] = owners->items[i];
        }
    }
    for (int i = 0; i < n; i++) {
        const pp_class_t *c = &pp->classes[out[i]];
        for (int s = 0; s < c->sub_count; s++) {
            if (!marked[c->subs[s]]) {
                marked[c->subs[s]] = 1;
                out[n++] = c->subs[s];
            }
        }
    }
    /* The order of the answers may not depend on the order of the edges. */
    qsort(out, (size_t)n, sizeof(*out), pp_cmp_int);
    return n;
}

int cbm_py_protocols_link(cbm_py_protocols_t *pp, cbm_py_protocol_edge_fn fn, void *ud) {
    if (!pp || pp->failed) {
        return -1;
    }
    if (!cbm_py_protocols_any(pp)) {
        return 0;
    }
    char *marked = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, (size_t)pp->count);
    int *found = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, (size_t)pp->count * sizeof(*found));
    int linked = marked && found && pp_build(pp) ? 0 : -1;
    for (int q = 0; linked >= 0 && q < pp->count; q++) {
        const pp_owners_t *rarest = NULL;
        if (!pp->classes[q].is_protocol) {
            continue;
        }
        pp_each_member(pp, q, pp_find_rarest, &rarest);
        int n = rarest ? pp_collect(pp, rarest, marked, found) : 0;
        for (int i = 0; i < n; i++) {
            /* A class that names the Protocol has its explicit edges. */
            if (pp->classes[found[i]].is_protocol || pp_descends(pp, found[i], q) ||
                !pp_fits(pp, found[i], q, 0)) {
                continue;
            }
            pp_emit_t emit = {found[i], fn, ud};
            fn(pp->classes[found[i]].id, pp->classes[q].id, "IMPLEMENTS", ud);
            pp_each_member(pp, q, pp_emit_override, &emit);
            linked++;
        }
    }
    cbm_free(CBM_MEM_CLASS_SEMANTIC, marked);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, found);
    return pp->failed ? -1 : linked;
}

/* ── Over the graph buffer ────────────────────────────────────────── */

bool cbm_py_protocols_is_python(const char *path) {
    size_t n = path ? strlen(path) : 0;
    return (n > 3 && strcmp(path + n - 3, ".py") == 0) ||
           (n > 4 && strcmp(path + n - 4, ".pyi") == 0);
}

void cbm_pipeline_unlink_py_protocols(cbm_gbuf_t *gb) {
    static const char *const types[] = {"IMPLEMENTS", "OVERRIDE"};
    for (size_t t = 0; gb && t < sizeof(types) / sizeof(types[0]); t++) {
        const cbm_gbuf_edge_t **edges = NULL;
        int count = 0;
        if (cbm_gbuf_find_edges_by_type(gb, types[t], &edges, &count) != 0 || count == 0) {
            continue;
        }
        const cbm_gbuf_edge_t **drop =
            cbm_alloc(CBM_MEM_CLASS_SEMANTIC, (size_t)count * sizeof(*drop));
        int n = 0;
        for (int i = 0; drop && i < count; i++) {
            if (edges[i]->properties_json &&
                strcmp(edges[i]->properties_json, CBM_PY_PROTOCOL_EDGE_PROPS) == 0) {
                drop[n++] = edges[i];
            }
        }
        if (n > 0) {
            (void)cbm_gbuf_delete_edges(gb, drop, n);
        }
        cbm_free(CBM_MEM_CLASS_SEMANTIC, drop);
    }
}

typedef struct {
    int64_t from;
    int64_t to;
    const char *type;
} pp_edge_t;

typedef struct {
    pp_edge_t *items;
    int count;
    int cap;
    bool failed;
} pp_edges_t;

static void pp_keep_edge(int64_t from, int64_t to, const char *type, void *ud) {
    pp_edges_t *out = ud;
    if (out->count == out->cap) {
        int cap = out->cap ? out->cap * PAIR_LEN : CBM_SZ_256;
        pp_edge_t *grown =
            cbm_realloc(CBM_MEM_CLASS_SEMANTIC, out->items, (size_t)cap * sizeof(*grown));
        if (!grown) {
            out->failed = true;
            return;
        }
        out->items = grown;
        out->cap = cap;
    }
    out->items[out->count++] = (pp_edge_t){from, to, type};
}

/* An edge the source states stays as it is. */
static bool pp_has_edge(const cbm_gbuf_t *gb, const pp_edge_t *e) {
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_source_type(gb, e->from, e->type, &edges, &count);
    for (int i = 0; i < count; i++) {
        if (edges[i]->target_id == e->to) {
            return true;
        }
    }
    return false;
}

int cbm_pipeline_link_py_protocols(cbm_gbuf_t *gb) {
    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    if (!gb || cbm_gbuf_find_by_label(gb, "Class", &nodes, &count) != 0) {
        return 0;
    }
    cbm_py_protocols_t *pp = cbm_py_protocols_new();
    for (int i = 0; pp && i < count; i++) {
        const cbm_gbuf_node_t *n = nodes[i];
        if (cbm_py_protocols_is_python(n->file_path)) {
            cbm_py_protocols_add_class(pp, n->id, n->qualified_name, n->name, n->file_path,
                                       n->properties_json);
        }
    }
    int linked = pp ? 0 : -1;
    if (cbm_py_protocols_any(pp)) {
        cbm_py_protocols_classes_done(pp);
        for (int i = 0; i < count; i++) {
            const cbm_gbuf_edge_t **edges = NULL;
            int edge_count = 0;
            if (!cbm_py_protocols_is_python(nodes[i]->file_path)) {
                continue;
            }
            cbm_gbuf_find_edges_by_source_type(gb, nodes[i]->id, "DEFINES_METHOD", &edges,
                                               &edge_count);
            for (int e = 0; e < edge_count; e++) {
                const cbm_gbuf_node_t *m = cbm_gbuf_find_by_id(gb, edges[e]->target_id);
                if (m) {
                    cbm_py_protocols_add_method(pp, nodes[i]->id, m->id, m->name,
                                                m->properties_json);
                }
            }
            edge_count = 0;
            cbm_gbuf_find_edges_by_source_type(gb, nodes[i]->id, "INHERITS", &edges, &edge_count);
            for (int e = 0; e < edge_count; e++) {
                cbm_py_protocols_add_base(pp, nodes[i]->id, edges[e]->target_id);
            }
        }
        /* The edges are kept first: an insert moves the lists read above. */
        pp_edges_t edges = {0};
        linked = cbm_py_protocols_link(pp, pp_keep_edge, &edges);
        for (int i = 0; linked >= 0 && i < edges.count; i++) {
            if (!pp_has_edge(gb, &edges.items[i])) {
                cbm_gbuf_insert_edge(gb, edges.items[i].from, edges.items[i].to,
                                     edges.items[i].type, CBM_PY_PROTOCOL_EDGE_PROPS);
            }
        }
        linked = edges.failed ? -1 : linked;
        cbm_free(CBM_MEM_CLASS_SEMANTIC, edges.items);
    }
    cbm_py_protocols_free(pp);
    if (linked < 0) {
        cbm_log_error("pass.py_protocols.err", "reason", "out_of_memory");
    }
    return linked;
}
