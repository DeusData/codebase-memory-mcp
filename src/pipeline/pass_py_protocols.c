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
 * A name in an annotation is what Python finds under it: a class inside the one
 * it stands in, of a function around it or of the module, else what the file
 * imports, else not known.
 *
 * All inputs are node properties and the INHERITS, DEFINES_METHOD and IMPORTS
 * edges, so an update drops the inferred edges and makes them again from the whole graph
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
#include "helpers.h"
#include <yyjson/yyjson.h>

#include <ctype.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum { PP_MAX_DEPTH = 32 }; /* type texts and Protocols inside each other */

#ifdef CBM_ENABLE_TEST_SEAMS
_Atomic uint64_t cbm_py_protocols_steps = 0;
#define PP_STEPS(n) \
    atomic_fetch_add_explicit(&cbm_py_protocols_steps, (uint64_t)(n), memory_order_relaxed)
#else
#define PP_STEPS(n) ((void)0)
#endif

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
    size_t qn_len;
    size_t module_len; /* of the part of it that the file's top names share */
    const char *name;
    const char *file;
    const char **base_texts; /* as written, NULL-terminated */
    const char *type_params; /* "|T|U|" or "" */
    pp_member_t *members;    /* its own */
    int member_count;
    int member_cap;
    int *bases; /* class indices, in source order */
    int base_count;
    int *subs; /* classes that name this one as a base */
    int sub_count;
    int sub_cap;
    int *line; /* the class and all its bases, each once and before its own bases */
    int line_count;
    const pp_member_t **all; /* its own and inherited members by name, the nearest of each */
    int all_count;
    bool all_read;
    int stamp;
    bool is_protocol;
    const char *protocol_base; /* the base that is typing.Protocol, as written, or "" */
} pp_class_t;

typedef struct {
    int64_t from;
    int64_t to;
} pp_base_edge_t;

/* What a name that a file imports leads to. */
typedef struct {
    int64_t target;
    const char *file;  /* the target's; NULL when the file imports the name twice */
    const char *scope; /* what the names of that file start with; NULL until asked */
} pp_import_t;

/* The answer for one (class, Protocol) pair. */
typedef enum { PP_UNASKED, PP_OPEN, PP_FITS, PP_MISFIT } pp_answer_t;
typedef struct {
    pp_answer_t answer;
    int rests_on; /* of an open one: the outermost open question it rests on */
} pp_pair_t;

struct cbm_py_protocols {
    CBMArena arena;
    const char *project;
    pp_class_t *classes;
    int count;
    int cap;
    pp_base_edge_t *base_edges;
    int base_edge_count;
    int base_edge_cap;
    CBMHashTable *by_qn;   /* "file:qualified name" -> index + 1 */
    CBMHashTable *imports; /* "file:local name" -> pp_import_t */
    CBMHashTable *owners;  /* method name -> pp_owners_t */
    CBMHashTable *pairs;   /* "class:Protocol" -> pp_pair_t */
    pp_pair_t **open;      /* the pairs without a final answer, in the order they were asked */
    int open_count;
    int open_cap;
    int asking;   /* questions that are being answered, one inside the other */
    int rests_on; /* the outermost of them that the current answer rests on */
    int *walk;    /* scratch of pp_line: three times the number of classes */
    int64_t *ids; /* the nodes of the classes in order, and the class of each */
    int *index;
    int stamp;
    bool failed;
};

typedef struct {
    int *items;
    int count;
    int cap;
} pp_owners_t;

/* ── Loading ──────────────────────────────────────────────────────── */

cbm_py_protocols_t *cbm_py_protocols_new(const char *project) {
    cbm_py_protocols_t *pp = cbm_calloc(CBM_MEM_CLASS_SEMANTIC, sizeof(*pp));
    if (pp) {
        cbm_arena_init(&pp->arena);
        pp->imports = cbm_ht_create_in(CBM_MEM_CLASS_SEMANTIC, (uint32_t)CBM_SZ_1K);
        pp->project = cbm_arena_strdup(&pp->arena, project);
        pp->failed = !pp->imports || !pp->project;
    }
    return pp;
}

void cbm_py_protocols_free(cbm_py_protocols_t *pp) {
    if (!pp) {
        return;
    }
    cbm_ht_free(pp->by_qn);
    cbm_ht_free(pp->imports);
    cbm_ht_free(pp->owners);
    cbm_ht_free(pp->pairs);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, pp->open);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, pp->walk);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, pp->ids);
    cbm_free(CBM_MEM_CLASS_SEMANTIC, pp->index);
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

static bool pp_in_name(char ch) {
    return ch == '_' || isalnum((unsigned char)ch) || (unsigned char)ch >= 0x80;
}

/* The last segment of the dotted name a type text or a base starts with. */
static const char *pp_head(const char *text, size_t *len) {
    const char *from = text;
    const char *p = text;
    for (; *p == '.' || pp_in_name(*p); p++) {
        if (*p == '.') {
            from = p + SKIP_ONE;
        }
    }
    *len = (size_t)(p - from);
    return from;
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
    c->qn_len = strlen(c->qn);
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
        }
    }
    const char *protocol_base = pp_json_str(root, CBM_PROP_PY_PROTOCOL);
    c->protocol_base = pp_dup(pp, protocol_base, strlen(protocol_base));
    c->is_protocol = protocol_base[0] != '\0';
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

void cbm_py_protocols_add_import(cbm_py_protocols_t *pp, const char *file, const char *local_name,
                                 int64_t target, const char *target_file) {
    if (!pp || pp->failed || !file || !local_name || !local_name[0] || !target_file) {
        return;
    }
    char *key = cbm_arena_sprintf(&pp->arena, "%s:%s", file, local_name);
    pp_import_t *known = key ? cbm_ht_get(pp->imports, key) : NULL;
    if (known) {
        known->file = known->target == target ? known->file : NULL;
        return;
    }
    pp_import_t *import = key ? pp_alloc(pp, sizeof(*import)) : NULL;
    if (!import) {
        pp->failed = true;
        return;
    }
    *import = (pp_import_t){target, pp_dup(pp, target_file, strlen(target_file)), NULL};
    cbm_ht_set(pp->imports, key, import);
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
    while (name_len < n && pp_in_name(s[name_len])) {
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
    bool has_result = true;
    size_t i;
    size_t max;
    yyjson_val *decorator;
    yyjson_arr_foreach(yyjson_obj_get(root, "decorators"), i, max, decorator) {
        const char *text = yyjson_get_str(decorator);
        if (!text) {
            continue;
        }
        is_static = is_static || pp_decorator_is(text, "staticmethod");
        /* The last definition is the node: what a setter returns is not the type. */
        if (pp_decorator_is(text, "setter") || pp_decorator_is(text, "deleter")) {
            m->is_method = false;
            has_result = false;
        } else if (pp_decorator_is(text, "property") || pp_decorator_is(text, "cached_property")) {
            m->is_method = false;
        }
    }
    const char *result = has_result ? pp_json_str(root, "return_type") : "";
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

static int pp_index(const void *slot) {
    return (int)((intptr_t)slot - SKIP_ONE);
}

static int pp_cmp_id(const void *a, const void *b) {
    int64_t x = *(const int64_t *)a;
    int64_t y = *(const int64_t *)b;
    return (x > y) - (x < y);
}

/* The class with this node, or -1. */
static int pp_index_of(const cbm_py_protocols_t *pp, int64_t id) {
    const int64_t *at = bsearch(&id, pp->ids, (size_t)pp->count, sizeof(*pp->ids), pp_cmp_id);
    return at ? pp->index[at - pp->ids] : -1;
}

static void *pp_in_file(const CBMHashTable *table, const char *file, const char *name, size_t n) {
    char key[CBM_SZ_1K];
    int len = snprintf(key, sizeof(key), "%s:%.*s", file, (int)n, name);
    return n && len > 0 && (size_t)len < sizeof(key) ? cbm_ht_get(table, key) : NULL;
}

/* The class `name` (`Inner`, `Outer.Inner`) directly in a scope of `file`, or -1. */
static int pp_class_in(const cbm_py_protocols_t *pp, const char *file, const char *scope,
                       size_t scope_len, const char *name, size_t n) {
    char qn[CBM_SZ_1K];
    int len = snprintf(qn, sizeof(qn), "%.*s.%.*s", (int)scope_len, scope, (int)n, name);
    return n && len > 0 && (size_t)len < sizeof(qn)
               ? pp_index(pp_in_file(pp->by_qn, file, qn, (size_t)len))
               : -1;
}

/* What the names at the top of a file start with. */
static const char *pp_module_scope(cbm_py_protocols_t *pp, const char *file) {
    char *qn = cbm_fqn_module(&pp->arena, pp->project, file);
    if (!qn) {
        pp->failed = true;
        return "";
    }
    qn[cbm_fqn_symbol_scope_len(qn)] = '\0';
    return qn;
}

/* The class that the dotted name at the start of `text` means in class `at`, as
 * Python looks it up: first in the scope that takes `from` bytes of the class's
 * qualified name, then in those around it, where a class does not count, then
 * among what the file imports. -1 when it is not known: a class of the project
 * that only has the same name says nothing. */
static int pp_find_class(cbm_py_protocols_t *pp, int at, size_t from, const char *text, size_t n) {
    const pp_class_t *c = &pp->classes[at];
    size_t first = 0; /* `first.rest`, or the one name */
    while (first < n && pp_in_name(text[first])) {
        first++;
    }
    size_t whole = first;
    while (whole < n && (text[whole] == '.' || pp_in_name(text[whole]))) {
        whole++;
    }
    const char *rest = text + first + SKIP_ONE;
    size_t rest_len = whole > first ? whole - first - SKIP_ONE : 0;
    for (size_t scope = from; first;) {
        bool counts = scope == from || !pp_in_file(pp->by_qn, c->file, c->qn, scope);
        int own = counts ? pp_class_in(pp, c->file, c->qn, scope, text, first) : -1;
        if (own >= 0) {
            const pp_class_t *outer = &pp->classes[own];
            return whole == first
                       ? own
                       : pp_class_in(pp, c->file, outer->qn, outer->qn_len, rest, rest_len);
        }
        if (scope <= c->module_len) {
            break;
        }
        do {
            scope--;
        } while (scope > c->module_len && c->qn[scope] != '.');
    }
    pp_import_t *import = pp_in_file(pp->imports, c->file, text, first);
    if (!import || !import->file) {
        return -1;
    }
    int target = pp_index_of(pp, import->target);
    if (whole == first) {
        return target;
    }
    if (target >= 0) {
        const pp_class_t *outer = &pp->classes[target];
        return pp_class_in(pp, outer->file, outer->qn, outer->qn_len, rest, rest_len);
    }
    if (!import->scope) {
        import->scope = pp_module_scope(pp, import->file);
    }
    return pp_class_in(pp, import->file, import->scope, strlen(import->scope), rest, rest_len);
}

/* Whether a base text of class `at` names the class `base`. The text stands
 * outside of the class. */
static bool pp_names(cbm_py_protocols_t *pp, int at, const char *text, int base) {
    const pp_class_t *c = &pp->classes[at];
    const char *dot = strrchr(c->qn, '.');
    int found = pp_find_class(pp, at, dot ? (size_t)(dot - c->qn) : 0, text, strlen(text));
    size_t n = 0;
    const char *head = pp_head(text, &n);
    return found >= 0 ? found == base : pp_text_is(head, n, pp->classes[base].name);
}

/* Where the base text of class `cls` that names `base` stands, for source order. */
static int pp_base_position(cbm_py_protocols_t *pp, int cls, int base) {
    const char **texts = pp->classes[cls].base_texts;
    int i = 0;
    while (texts && texts[i] && !pp_names(pp, cls, texts[i], base)) {
        i++;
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
    int position = pp_base_position(pp, cls, base);
    while (at > 0) {
        int before = pp_base_position(pp, cls, bases[at - SKIP_ONE]);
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

/* Orders the classes by name, which no id decides, and builds the lookups. */
static bool pp_build(cbm_py_protocols_t *pp) {
    size_t n = (size_t)pp->count;
    pp->ids = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, n * sizeof(*pp->ids));
    pp->index = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, n * sizeof(*pp->index));
    pp->walk = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, 3 * n * sizeof(*pp->walk));
    pp->by_qn = cbm_ht_create_in(CBM_MEM_CLASS_SEMANTIC, (uint32_t)pp->count);
    pp->owners = cbm_ht_create_in(CBM_MEM_CLASS_SEMANTIC, (uint32_t)CBM_SZ_1K);
    pp->pairs = cbm_ht_create_in(CBM_MEM_CLASS_SEMANTIC, (uint32_t)CBM_SZ_1K);
    if (!pp->ids || !pp->index || !pp->walk || !pp->by_qn || !pp->owners || !pp->pairs) {
        return false;
    }
    for (int i = 0; i < pp->count; i++) {
        pp->ids[i] = pp->classes[i].id;
    }
    qsort(pp->classes, n, sizeof(pp_class_t), pp_cmp_class_qn);
    for (int i = 0; i < pp->count; i++) {
        pp_class_t *c = &pp->classes[i];
        const int64_t *at = bsearch(&c->id, pp->ids, n, sizeof(*pp->ids), pp_cmp_id);
        pp->index[at - pp->ids] = i;
        for (int m = 0; m < c->member_count; m++) {
            c->members[m].owner = i;
            if (c->members[m].is_method) {
                pp_add_owner(pp, c->members[m].name, i);
            }
        }
        c->module_len = cbm_pipeline_fqn_symbol_prefix_len(pp->project, c->file);
        char *key = cbm_arena_sprintf(&pp->arena, "%s:%s", c->file, c->qn);
        if (!key) {
            pp->failed = true;
        } else {
            cbm_ht_set(pp->by_qn, key, (void *)(intptr_t)(i + SKIP_ONE));
        }
    }
    for (int e = 0; e < pp->base_edge_count; e++) {
        int from = pp_index_of(pp, pp->base_edges[e].from);
        int to = pp_index_of(pp, pp->base_edges[e].to);
        if (from >= 0 && to >= 0) {
            pp_link_base(pp, from, to);
        }
    }
    return !pp->failed;
}

/* ── The bases and members of a class ─────────────────────────────── */

/* Lists the class and all its bases, each once: a class before its bases and
 * these in source order, as Python looks a member up. */
static void pp_line(cbm_py_protocols_t *pp, pp_class_t *c) {
    if (c->line) {
        return;
    }
    int *stack = pp->walk;
    int *left = stack + pp->count; /* of each class on the stack: bases still to visit */
    int *done = left + pp->count;  /* bases before the classes that name them */
    int depth = 0;
    int n = 0;
    pp->stamp++;
    c->stamp = pp->stamp;
    stack[depth] = (int)(c - pp->classes);
    left[depth++] = c->base_count;
    while (depth > 0) {
        int top = depth - SKIP_ONE;
        const pp_class_t *at = &pp->classes[stack[top]];
        PP_STEPS(1);
        if (left[top] == 0) {
            done[n++] = stack[top];
            depth--;
            continue;
        }
        int base = at->bases[--left[top]];
        if (pp->classes[base].stamp != pp->stamp) {
            pp->classes[base].stamp = pp->stamp;
            stack[depth] = base;
            left[depth++] = pp->classes[base].base_count;
        }
    }
    c->line = pp_alloc(pp, (size_t)n * sizeof(int));
    for (int i = 0; c->line && i < n; i++) {
        c->line[i] = done[n - SKIP_ONE - i];
    }
    c->line_count = c->line ? n : 0;
}

typedef struct {
    const pp_member_t *member;
    int at; /* the place of its class in the line */
} pp_found_t;

/* By name; of one name the nearest first, a method before an attribute. */
static int pp_cmp_found(const void *a, const void *b) {
    const pp_found_t *x = a;
    const pp_found_t *y = b;
    int by_name = strcmp(x->member->name, y->member->name);
    if (by_name) {
        return by_name;
    }
    return x->at != y->at ? (x->at > y->at) - (x->at < y->at)
                          : (x->member->id == 0) - (y->member->id == 0);
}

/* Lists the members of a class, inherited ones too, once for all questions. */
static const pp_class_t *pp_members(cbm_py_protocols_t *pp, int cls) {
    pp_class_t *c = &pp->classes[cls];
    if (c->all_read) {
        return c;
    }
    c->all_read = true;
    pp_line(pp, c);
    int total = 0;
    for (int i = 0; i < c->line_count; i++) {
        total += pp->classes[c->line[i]].member_count;
    }
    if (!total) {
        return c;
    }
    pp_found_t *found = cbm_alloc(CBM_MEM_CLASS_SEMANTIC, (size_t)total * sizeof(*found));
    c->all = pp_alloc(pp, (size_t)total * sizeof(const pp_member_t *));
    if (!found || !c->all) {
        pp->failed = true;
        cbm_free(CBM_MEM_CLASS_SEMANTIC, found);
        return c;
    }
    int n = 0;
    for (int i = 0; i < c->line_count; i++) {
        const pp_class_t *from = &pp->classes[c->line[i]];
        for (int m = 0; m < from->member_count; m++) {
            found[n++] = (pp_found_t){&from->members[m], i};
        }
    }
    PP_STEPS(total);
    qsort(found, (size_t)total, sizeof(*found), pp_cmp_found);
    for (int i = 0; i < total; i++) {
        if (i == 0 || strcmp(found[i].member->name, found[i - SKIP_ONE].member->name) != 0) {
            c->all[c->all_count++] = found[i].member;
        }
    }
    cbm_free(CBM_MEM_CLASS_SEMANTIC, found);
    return c;
}

/* A member of the class or of a base, the nearest first. */
static const pp_member_t *pp_member(cbm_py_protocols_t *pp, int cls, const char *name) {
    const pp_class_t *c = pp_members(pp, cls);
    int lo = 0;
    int hi = c->all_count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        int order = strcmp(c->all[mid]->name, name);
        if (order == 0) {
            return c->all[mid];
        }
        if (order < 0) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    return NULL;
}

static bool pp_descends(cbm_py_protocols_t *pp, int cls, int from) {
    pp_class_t *c = &pp->classes[cls];
    pp_line(pp, c);
    for (int i = 0; i < c->line_count; i++) {
        if (c->line[i] == from) {
            return true;
        }
    }
    return false;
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

/* The class a type names, -1 when it is not known. */
static int pp_class_of(cbm_py_protocols_t *pp, pp_type_t t) {
    return pp_find_class(pp, t.at, pp->classes[t.at].qn_len, t.s, t.n);
}

static pp_type_t pp_type_of(const char *type, const pp_member_t *in, int cls) {
    return (pp_type_t){type, strlen(type), in->owner, cls};
}

/* The last segment of the dotted name the type starts with. */
static const char *pp_type_head(pp_type_t t, size_t *len) {
    size_t from = 0;
    size_t i = 0;
    for (; i < t.n && (t.s[i] == '.' || pp_in_name(t.s[i])); i++) {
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

/* Whether a type text names a type variable: a type parameter of its class, or,
 * inside brackets, an all-capital name (`KT`, `T_co`) that is no class of the
 * project. */
static bool pp_is_type_variable(cbm_py_protocols_t *pp, int at, const char *name, size_t n,
                                bool bracketed) {
    if (pp_find_class(pp, at, pp->classes[at].qn_len, name, n) >= 0) {
        return false;
    }
    static const char *const variance[] = {"_co", "_contra"};
    size_t stem = n;
    for (size_t i = 0; i < sizeof(variance) / sizeof(variance[0]); i++) {
        size_t len = strlen(variance[i]);
        if (n > len && memcmp(name + n - len, variance[i], len) == 0) {
            stem = n - len;
        }
    }
    bool capital = bracketed;
    for (size_t i = 0; capital && i < stem; i++) {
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
    return false;
}

static bool pp_has_type_variable(cbm_py_protocols_t *pp, pp_type_t t) {
    bool bracketed = memchr(t.s, '[', t.n) != NULL;
    size_t i = 0;
    while (i < t.n) {
        size_t from = i;
        bool dotted = false; /* `module.Name` is no variable */
        while (i < t.n && (t.s[i] == '.' || pp_in_name(t.s[i]))) {
            dotted = dotted || t.s[i] == '.';
            i++;
        }
        if (i > from && !dotted && pp_is_type_variable(pp, t.at, t.s + from, i - from, bracketed)) {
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

/* The members a Protocol gets from a base outside the project, by the name of
 * the base; without methods it asks for nothing a class could lack. */
static const char *const *pp_outer_members(const char *name, size_t n) {
    static const char *const known[][5] = {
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

/* Whether a base text of the class is typing's Protocol or names a class of the
 * project. */
static bool pp_base_is_known(cbm_py_protocols_t *pp, int cls, const char *text) {
    const pp_class_t *c = &pp->classes[cls];
    bool known = pp_text_is(text, strcspn(text, "["), c->protocol_base);
    for (int b = 0; !known && b < c->base_count; b++) {
        known = pp_names(pp, cls, text, c->bases[b]);
    }
    return known;
}

/* Whether the class gets what it is from outside the project, itself or through
 * a base: `class Amount(int)`. ABC and the like add nothing to it. */
static bool pp_has_outer_base(cbm_py_protocols_t *pp, int cls) {
    pp_class_t *c = &pp->classes[cls];
    pp_line(pp, c);
    for (int l = 0; l < c->line_count; l++) {
        const char **texts = pp->classes[c->line[l]].base_texts;
        for (int i = 0; texts && texts[i]; i++) {
            size_t n = 0;
            const char *head = pp_head(texts[i], &n);
            if (!pp_outer_members(head, n) && !pp_base_is_known(pp, c->line[l], texts[i])) {
                return true;
            }
        }
    }
    return false;
}

/* The parts of a union that are still to be read. */
typedef struct {
    pp_type_t rest;
    char sep;
    bool none; /* None comes last */
} pp_parts_t;

/* Whether `t` is `A|B`, `Union[A,B]` or `Optional[A]`. */
static bool pp_is_union(pp_type_t t, pp_parts_t *parts) {
    pp_type_t rest = t;
    pp_type_t part;
    *parts = (pp_parts_t){t, '|', false};
    if (pp_next_part(&rest, '|', &part) && part.n < t.n) {
        return true;
    }
    const char *head = NULL;
    size_t n = 0;
    if (!pp_subscript(t, &parts->rest, &head, &n)) {
        return false;
    }
    parts->sep = ',';
    parts->none = pp_text_is(head, n, "Optional");
    return parts->none || pp_text_is(head, n, "Union");
}

static bool pp_next_of_union(pp_parts_t *parts, pp_type_t *part) {
    if (pp_next_part(&parts->rest, parts->sep, part)) {
        return true;
    }
    *part = (pp_type_t){"None", sizeof("None") - SKIP_ONE, parts->rest.at, parts->rest.self};
    bool none = parts->none;
    parts->none = false;
    return none;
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
    int cls = pp_class_of(pp, name);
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

/* False only when it is proven that a value of type `a` is not taken where `b`
 * is asked. */
static bool pp_assignable(cbm_py_protocols_t *pp, pp_type_t a, pp_type_t b, int depth) {
    a = pp_unwrap(pp_value_type(pp, a));
    b = pp_unwrap(pp_value_type(pp, b));
    if (depth > PP_MAX_DEPTH) {
        pp->rests_on = -1; /* not read to its end */
        return true;
    }
    /* The same text in one file is the same type, in two files it need not be. */
    bool one_file = strcmp(pp->classes[a.at].file, pp->classes[b.at].file) == 0;
    if (!a.n || !b.n || (one_file && a.n == b.n && memcmp(a.s, b.s, a.n) == 0)) {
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
    pp_parts_t parts;
    pp_type_t part;
    if (pp_is_union(a, &parts)) {
        while (pp_next_of_union(&parts, &part)) {
            if (!pp_assignable(pp, part, b, depth + SKIP_ONE)) {
                return false;
            }
        }
        return true;
    }
    if (pp_is_union(b, &parts)) {
        while (pp_next_of_union(&parts, &part)) {
            if (pp_assignable(pp, a, part, depth + SKIP_ONE)) {
                return true;
            }
        }
        return false;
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
    int class_a = pp_text_is(head_a, head_a_len, "Self") ? a.self : pp_class_of(pp, a);
    int class_b = pp_text_is(head_b, head_b_len, "Self") ? b.self : pp_class_of(pp, b);
    if (class_a >= 0 && class_b >= 0) {
        if (pp_descends(pp, class_a, class_b)) {
            return true;
        }
        return pp->classes[class_b].is_protocol && pp_fits(pp, class_a, class_b, depth + SKIP_ONE);
    }
    if (class_a >= 0 && builtin_b >= 0) {
        return pp_has_outer_base(pp, class_a);
    }
    return !(class_b >= 0 && builtin_a >= 0 && !pp->classes[class_b].is_protocol);
}

/* ── A member against a member ────────────────────────────────────── */

static bool pp_is_one_of(const char *name, size_t n, const char *const *names) {
    for (; *names; names++) {
        if (pp_text_is(name, n, *names)) {
            return true;
        }
    }
    return false;
}

/* `Awaitable[X]` and `Coroutine[A, B, X]`; `result` is X, empty when not given. */
static bool pp_is_awaitable(pp_type_t t, pp_type_t *result) {
    size_t n = 0;
    const char *head = pp_type_head(t, &n);
    bool coroutine = pp_text_is(head, n, "Coroutine") || pp_text_is(head, n, "CoroutineType");
    if (!coroutine && !pp_text_is(head, n, "Awaitable")) {
        return false;
    }
    pp_type_t args = {"", 0, t.at, t.self};
    (void)pp_subscript(t, &args, &head, &n);
    *result = args;
    int place = coroutine ? 2 : 0;
    for (int i = 0; i <= place; i++) {
        if (!pp_next_part(&args, ',', result)) {
            *result = (pp_type_t){"", 0, t.at, t.self};
        }
    }
    return true;
}

/* Whether the plain def's result may be an awaitable although it does not say so.
 * A name that is not known may stand for one, but not a type variable, and not the
 * name that the `async def` gives too: then the two are twins, one of them
 * blocking. */
static bool pp_may_be_awaitable(cbm_py_protocols_t *pp, pp_type_t plain, pp_type_t awaited) {
    static const char *const never[] = {"Self",
                                        "Type",
                                        "type",
                                        "Literal",
                                        "List",
                                        "Dict",
                                        "Set",
                                        "Tuple",
                                        "FrozenSet",
                                        "frozenset",
                                        "Generator",
                                        "Sequence",
                                        "MutableSequence",
                                        "Mapping",
                                        "MutableMapping",
                                        "AsyncGenerator",
                                        NULL};
    size_t n = 0;
    const char *head = pp_type_head(plain, &n);
    if (!plain.n || pp_type_is(plain, "object")) {
        return true;
    }
    int cls = pp_class_of(pp, plain);
    if (cls >= 0) {
        return pp_member(pp, cls, "__await__") != NULL;
    }
    size_t awaited_len = 0;
    const char *awaited_head = pp_type_head(awaited, &awaited_len);
    bool twin = n == awaited_len && memcmp(head, awaited_head, n) == 0;
    const char *const *members = pp_outer_members(head, n); /* `Iterable`: no coroutine has them */
    return !twin && pp_builtin(head, n) < 0 && !(members && *members) &&
           !pp_is_one_of(head, n, never) && !pp_is_type_variable(pp, plain.at, head, n, true);
}

/* Whether a plain def with the result `plain` and an `async def` with the result
 * `awaited` can be the same method; `asked`: the plain one is the Protocol's. */
static bool pp_awaits(cbm_py_protocols_t *pp, pp_type_t plain, pp_type_t awaited, bool asked,
                      int depth) {
    plain = pp_unwrap(plain);
    if (depth > PP_MAX_DEPTH) {
        pp->rests_on = -1; /* not read to its end */
        return true;
    }
    pp_parts_t parts;
    pp_type_t part;
    if (pp_is_union(plain, &parts)) {
        /* The Protocol takes any part, the class may hand out each of them. */
        while (pp_next_of_union(&parts, &part)) {
            if (pp_awaits(pp, part, awaited, asked, depth + SKIP_ONE) == asked) {
                return asked;
            }
        }
        return !asked;
    }
    if (pp_is_awaitable(plain, &part)) {
        return asked ? pp_assignable(pp, awaited, part, depth + SKIP_ONE)
                     : pp_assignable(pp, part, awaited, depth + SKIP_ONE);
    }
    size_t n = 0;
    const char *head = pp_type_head(plain, &n);
    return pp_text_is(head, n, "Any") || (asked && pp_may_be_awaitable(pp, plain, awaited));
}

static bool pp_results_fit(cbm_py_protocols_t *pp, int cls, const pp_member_t *have,
                           const pp_member_t *want, int depth) {
    static const char *const yielded[] = {"AsyncIterator", "AsyncIterable", "AsyncGenerator", NULL};
    pp_type_t from = pp_type_of(have->type, have, cls);
    pp_type_t to = pp_type_of(want->type, want, cls);
    size_t n = 0;
    const char *head = pp_type_head(have->is_async ? from : to, &n);
    /* An `async def` that yields is not awaited. */
    if (have->is_async == want->is_async || pp_is_one_of(head, n, yielded)) {
        return pp_assignable(pp, from, to, depth);
    }
    return have->is_async ? pp_awaits(pp, to, from, true, depth)
                          : pp_awaits(pp, from, to, false, depth);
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

/* `*args` and `**kwargs`, both without a type or Any, leave open what follows the
 * other parameters. */
static bool pp_is_open_ended(const pp_member_t *m) {
    int open = 0;
    for (int i = 0; i < m->param_count; i++) {
        const pp_param_t *p = &m->params[i];
        size_t n = 0;
        const char *head = pp_head(p->type, &n);
        open += (p->kind == PP_ARGS || p->kind == PP_KWARGS) &&
                (p->type[0] == '\0' || pp_text_is(head, n, "Any"));
    }
    return open == PAIR_LEN;
}

static bool pp_method_fits(cbm_py_protocols_t *pp, int cls, const pp_member_t *have,
                           const pp_member_t *want, int depth) {
    if (have->sig_read && want->sig_read) {
        bool open = pp_is_open_ended(want);
        for (int i = 0; i < have->param_count; i++) {
            have->params[i].used = false;
        }
        int position = 0;
        for (int i = 0; i < want->param_count; i++) {
            const pp_param_t *p = &want->params[i];
            pp_param_t *slot = NULL;
            if (!pp_param_slot(have, p, &position, &slot) && !(open && p->kind >= PP_ARGS)) {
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
            if (!open && p->kind <= PP_KEYWORD && !p->used && !p->has_default) {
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
    return pp_results_fit(pp, cls, have, want, depth);
}

/* ── A class against a Protocol ───────────────────────────────────── */

typedef bool (*pp_member_fn)(cbm_py_protocols_t *pp, const pp_member_t *want, void *ud);

/* Every member the Protocol asks for, those of its base Protocols too, until
 * `fn` answers false. */
static bool pp_each_member(cbm_py_protocols_t *pp, int protocol, pp_member_fn fn, void *ud) {
    const pp_class_t *c = pp_members(pp, protocol);
    PP_STEPS(c->all_count);
    for (int i = 0; i < c->all_count; i++) {
        const char *name = c->all[i]->name;
        if (strcmp(name, "__init__") != 0 && strcmp(name, "__slots__") != 0 &&
            !fn(pp, c->all[i], ud)) {
            return false;
        }
    }
    return true;
}

typedef struct {
    int cls;
    int depth;
} pp_check_t;

/* What a class has without writing it. */
static bool pp_every_object_has(const char *name) {
    static const char *const members[] = {
        "__class__",        "__delattr__", "__dict__",          "__dir__",
        "__doc__",          "__eq__",      "__format__",        "__getattribute__",
        "__getstate__",     "__hash__",    "__init_subclass__", "__module__",
        "__ne__",           "__new__",     "__reduce__",        "__reduce_ex__",
        "__repr__",         "__setattr__", "__sizeof__",        "__str__",
        "__subclasshook__", NULL};
    return pp_is_one_of(name, strlen(name), members);
}

// pp_member_fn fixes the parameter types.
// cppcheck-suppress constParameterCallback
static bool pp_check_member(cbm_py_protocols_t *pp, const pp_member_t *want, void *ud) {
    const pp_check_t *check = ud;
    int cls = check->cls;
    const pp_member_t *have = pp_member(pp, cls, want->name);
    if (!have) {
        return pp_every_object_has(want->name);
    }
    if (have->is_method != want->is_method) {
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

/* Whether the class has what the Protocol takes from bases outside the project.
 * A base that is not known may ask for more: no class is said to fit. */
static bool pp_outer_fits(cbm_py_protocols_t *pp, int cls, int protocol) {
    pp_class_t *p = &pp->classes[protocol];
    pp_line(pp, p);
    for (int l = 0; l < p->line_count; l++) {
        const pp_class_t *c = &pp->classes[p->line[l]];
        PP_STEPS(1);
        for (int i = 0; c->base_texts && c->base_texts[i]; i++) {
            const char *text = c->base_texts[i];
            bool known = pp_base_is_known(pp, p->line[l], text);
            size_t n = 0;
            const char *head = pp_head(text, &n);
            const char *const *members = known ? NULL : pp_outer_members(head, n);
            if (!known && !members) {
                return false;
            }
            for (; members && *members; members++) {
                if (!pp_member(pp, cls, *members)) {
                    return false;
                }
            }
        }
    }
    return true;
}

static pp_pair_t *pp_pair(cbm_py_protocols_t *pp, int cls, int protocol) {
    char key[CBM_SZ_32];
    snprintf(key, sizeof(key), "%d:%d", cls, protocol);
    pp_pair_t *pair = cbm_ht_get(pp->pairs, key);
    if (!pair) {
        pair = pp_alloc(pp, sizeof(*pair));
        const char *kept = pp_dup(pp, key, strlen(key));
        if (pair && kept[0]) {
            cbm_ht_set(pp->pairs, kept, pair);
        }
    }
    return pair;
}

/* Ends every open pair from `first` on. */
static void pp_close(cbm_py_protocols_t *pp, int first, pp_answer_t answer) {
    while (pp->open_count > first) {
        pp->open[--pp->open_count]->answer = answer;
    }
}

/* Whether nothing proves that the class does not satisfy the Protocol.
 *
 * Two Protocols may name each other, so a pair that is asked again while it is
 * being answered counts as fitting. A "no" holds all the same: it was found
 * although everything open was taken for a "yes". A "yes" that rests on an open
 * question stays open until that one has its answer, and is asked again when
 * the answer is "no". */
static bool pp_fits(cbm_py_protocols_t *pp, int cls, int protocol, int depth) {
    pp_pair_t *pair = pp_pair(pp, cls, protocol);
    if (!pair || pair->answer == PP_MISFIT) {
        return false;
    }
    if (pair->answer == PP_OPEN && pair->rests_on < pp->rests_on) {
        pp->rests_on = pair->rests_on;
    }
    if (pair->answer != PP_UNASKED) {
        return true;
    }
    int first = pp->open_count;
    if (!pp_room(pp, (void **)&pp->open, first, &pp->open_cap, sizeof(pp_pair_t *))) {
        return false;
    }
    int own = pp->asking++;
    int outer = pp->rests_on;
    pp->open[pp->open_count++] = pair;
    *pair = (pp_pair_t){PP_OPEN, own};
    pp->rests_on = own;
    pp_check_t check = {cls, depth};
    bool fits =
        pp_descends(pp, cls, protocol) ||
        (pp_outer_fits(pp, cls, protocol) && pp_each_member(pp, protocol, pp_check_member, &check));
    int rests_on = pp->rests_on;
    pp->rests_on = outer;
    pp->asking--;
    if (!fits) {
        pp_close(pp, first, PP_UNASKED);
        pair->answer = PP_MISFIT;
    } else if (rests_on == own) {
        pp_close(pp, first, PP_FITS);
    } else if (own == 0) {
        pp_close(pp, first, PP_UNASKED); /* a part was not read to its end */
    } else {
        for (int i = first; i < pp->open_count; i++) {
            pp->open[i]->rests_on = rests_on;
        }
        pp->rests_on = rests_on < outer ? rests_on : outer;
    }
    return fits;
}

/* ── The edges ────────────────────────────────────────────────────── */

// pp_member_fn fixes the parameter types.
// cppcheck-suppress constParameterCallback
static bool pp_find_rarest(cbm_py_protocols_t *pp, const pp_member_t *want, void *ud) {
    const pp_owners_t **fewest = ud;
    if (want->is_method && !pp_every_object_has(want->name)) {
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

static void pp_read_imports(cbm_py_protocols_t *pp, const cbm_gbuf_t *gb) {
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    if (cbm_gbuf_find_edges_by_type(gb, "IMPORTS", &edges, &count) != 0) {
        return;
    }
    for (int i = 0; i < count; i++) {
        const cbm_gbuf_node_t *from = cbm_gbuf_find_by_id(gb, edges[i]->source_id);
        const cbm_gbuf_node_t *to = cbm_gbuf_find_by_id(gb, edges[i]->target_id);
        const char *props = edges[i]->properties_json;
        if (!from || !to || !props || !cbm_py_protocols_is_python(from->file_path)) {
            continue;
        }
        yyjson_doc *doc = yyjson_read(props, strlen(props), 0);
        cbm_py_protocols_add_import(pp, from->file_path,
                                    pp_json_str(yyjson_doc_get_root(doc), "local_name"), to->id,
                                    to->file_path);
        yyjson_doc_free(doc);
    }
}

int cbm_pipeline_link_py_protocols(cbm_gbuf_t *gb, const char *project) {
    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    if (!gb || cbm_gbuf_find_by_label(gb, "Class", &nodes, &count) != 0) {
        return 0;
    }
    cbm_py_protocols_t *pp = cbm_py_protocols_new(project);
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
        pp_read_imports(pp, gb);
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
