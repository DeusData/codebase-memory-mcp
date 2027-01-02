/*
 * extract_scope.c — what one file defines and includes, in source order: the
 * per-file facts of the shared cross-file layer (cbm.h, CBMScopeEvent).
 *
 * One walk, the same for every language with a row below. A row names syntax
 * only: which node kinds define a type (and the label of the definition the
 * extractor made for it), which are include statements, which are qualified
 * type references, which statement names the file's package, and which type
 * kind names the types nested in it. A definition event is the definition
 * result->defs already holds (same start line, name and label); a
 * definition-shaped node without one is an ASSIGN (a name defined here that
 * the graph has no node for). Include events are result->imports, matched by
 * the statement's start byte (the import parser records it). Every event
 * takes effect after its statement: its position is the node's end byte. A
 * parse error is an OPAQUE event, and what it holds is CONDITIONAL. Nothing
 * is resolved here.
 *
 * Lifted from the parked include-scope branch (round 5): its neutral walk and
 * its Protobuf handlers. The shell and Make handlers and their event kinds
 * come with their own rows.
 */
#include "cbm.h"
#include "arena.h"
#include "helpers.h"
#include "tree_sitter/api.h"
#include "foundation/constants.h"
#include "foundation/compat.h" /* CBM_TLS */

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef enum {
    SC_ROLE_NONE = 0,
    SC_ROLE_TYPE,    /* defines a type (Protobuf message, enum) */
    SC_ROLE_INCLUDE, /* an include statement, when an import starts here */
    SC_ROLE_QREF,    /* a qualified type reference: its text, qualifier included */
    SC_ROLE_SERVICE, /* a service: its methods are symbols an rpc's types meet first */
} sc_role_t;

typedef struct {
    const char *kind;
    sc_role_t role;
    const char *label; /* TYPE: the label of the definition the extractor makes for it */
} sc_rule_t;

typedef struct {
    CBMLanguage lang;
    const sc_rule_t *rules;
    const char *const *name_kinds; /* the kinds of the child naming a definition */
    const char *package_kind;      /* the statement naming the file's package; NULL: none */
    const char *nest_kind;         /* a type kind whose nested types it names; NULL: none */
    bool public_reexports;         /* `import public` re-exports what it imports */
    /* a symbol scope that is no type (Protobuf: a service, its methods), the
     * kinds of their name children ("<kind>_name"); NULL: none */
    const char *service_kind;
    const char *method_kind;
} sc_lang_t;

static const sc_rule_t SC_PROTO_RULES[] = {
    {"message", SC_ROLE_TYPE, "Class"}, {"enum", SC_ROLE_TYPE, "Class"},
    {"import", SC_ROLE_INCLUDE, NULL},  {"message_or_enum_type", SC_ROLE_QREF, NULL},
    {"service", SC_ROLE_SERVICE, NULL}, {NULL, SC_ROLE_NONE, NULL},
};
static const char *const SC_PROTO_NAMES[] = {"message_name", "enum_name", NULL};

static const sc_lang_t SC_LANGS[] = {
    {CBM_LANG_PROTOBUF, SC_PROTO_RULES, SC_PROTO_NAMES, "package", "message", true, "service",
     "rpc"},
};

static _Atomic uint64_t g_scope_nodes_visited = 0;

uint64_t cbm_extract_scope_nodes_visited(void) {
    return atomic_load_explicit(&g_scope_nodes_visited, memory_order_relaxed);
}

/* Steps of the walk on its own (cbm_scope_walk_rest), on this thread: none
 * while it steps inside the unified walk. */
static CBM_TLS uint64_t g_scope_solo_steps = 0;

uint64_t cbm_extract_scope_solo_steps(void) {
    return g_scope_solo_steps;
}

static const sc_lang_t *sc_lang(CBMLanguage lang) {
    for (size_t i = 0; i < sizeof(SC_LANGS) / sizeof(SC_LANGS[0]); i++) {
        if (SC_LANGS[i].lang == lang) {
            return &SC_LANGS[i];
        }
    }
    return NULL;
}

bool cbm_extract_scope_has_row(CBMLanguage lang) {
    return sc_lang(lang) != NULL || lang == CBM_LANG_SCALA || lang == CBM_LANG_DART;
}

/* ── Definitions by start line, imports by start byte ─────────────── */

typedef struct {
    uint32_t key; /* a definition's start line, an import's start byte */
    int index;
} sc_ref_t;

static int sc_ref_cmp(const void *a, const void *b) {
    const sc_ref_t *x = a;
    const sc_ref_t *y = b;
    if (x->key != y->key) {
        return x->key < y->key ? -1 : 1;
    }
    return (x->index > y->index) - (x->index < y->index);
}

/* The first entry of refs[0..n) whose key is at least `key`. */
static int sc_lower_bound(const sc_ref_t *refs, int n, uint32_t key, uint64_t *steps) {
    int lo = 0;
    int hi = n;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        (*steps)++;
        if (refs[mid].key < key) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    return lo;
}

typedef struct CBMScopeWalk {
    CBMExtractCtx *ctx;
    const sc_lang_t *lang;
    sc_ref_t *defs; /* result->defs by start line */
    int ndefs;
    sc_ref_t *imps; /* result->imports with a module path, by start byte */
    int nimps;
    const char *pkg; /* the file's package ("" when none) */
    uint32_t depth;  /* the cursor depth of the node being visited */
    uint64_t steps;  /* index probes (growth tests read them with the nodes) */
    /* the enclosing nesting types of the cursor, outermost first (their full
     * names and depths): a nested type's full name in O(1) */
    const char **nest_full;
    uint32_t *nest_depth;
    uint32_t nnest;
    uint32_t cap_nest;
    /* depths of the parse errors above the cursor: what they hold may or may
     * not be what the source means */
    uint32_t *cond_depth;
    uint32_t ncond;
    uint32_t cap_cond;
    /* symbols that are no type: the file's services, and the methods of the
     * service holding bytes [svc_start, svc_end); each sorted by name */
    const char **svcs;
    uint32_t nsvcs;
    const char **methods;
    uint32_t nmethods;
    uint32_t svc_start;
    uint32_t svc_end;
    uint64_t visited; /* nodes visited (growth tests read them with the steps) */
    /* the depth of the node whose subtree the walk does not visit, while
     * `muted`: a step below it does nothing */
    uint32_t mute_depth;
    bool muted;
    bool failed;        /* memory ran out: the walk visits nothing more */
    struct sx_walk *sx; /* the Scala walk's own state; NULL for any other language */
} sc_walk_t;

/* The Scala parts of a step and of the end (defined with the Scala row). */
static void sx_step_leave(struct sx_walk *x, uint32_t depth);
static bool sx_step_visit(struct sx_walk *x, TSNode n, uint32_t depth, bool *failed);
static void sx_end(struct sx_walk *x);

/* The definition of `label` named `name` that starts on `line`; -1 when there
 * is none. */
static int sc_find_def(sc_walk_t *w, uint32_t line, const char *name, const char *label) {
    for (int i = sc_lower_bound(w->defs, w->ndefs, line, &w->steps);
         i < w->ndefs && w->defs[i].key == line; i++) {
        w->steps++;
        const CBMDefinition *d = &w->ctx->result->defs.items[w->defs[i].index];
        if ((!label || (d->label && strcmp(d->label, label) == 0)) && d->name &&
            strcmp(d->name, name) == 0) {
            return w->defs[i].index;
        }
    }
    return -1;
}

/* ── Events ────────────────────────────────────────────────────────── */

static void sc_emit(sc_walk_t *w, uint8_t kind, const char *name, const char *qual, int32_t index,
                    uint32_t pos, uint8_t flags) {
    if (w->ncond > 0) {
        flags |= (uint8_t)CBM_SCOPE_CONDITIONAL;
    }
    CBMScopeEvent ev = {
        .name = name, .qual = qual, .pos = pos, .index = index, .kind = kind, .flags = flags};
    cbm_scope_events_push(&w->ctx->result->scope, w->ctx->arena, ev);
}

/* The child naming a definition: its first named child of a name kind. */
static TSNode sc_name_node(const sc_walk_t *w, TSNode n) {
    TSNode none = {{0}, NULL, NULL};
    for (const char *const *k = w->lang->name_kinds; k && *k; k++) {
        uint32_t c = ts_node_named_child_count(n);
        for (uint32_t i = 0; i < c; i++) {
            TSNode ch = ts_node_named_child(n, i);
            if (strcmp(ts_node_type(ch), *k) == 0) {
                return ch;
            }
        }
    }
    return none;
}

static const char *sc_text(const sc_walk_t *w, TSNode n) {
    return ts_node_is_null(n) ? NULL : cbm_node_text(w->ctx->arena, n, w->ctx->source);
}

/* A definition's full name: package, enclosing nesting types and the name
 * ("a.b.Outer.Inner"); NULL for a row without packages and nesting, or inside
 * a nesting type whose own full name is unknown. */
static const char *sc_full_name(sc_walk_t *w, const char *name) {
    if (!w->lang->package_kind && !w->lang->nest_kind) {
        return NULL;
    }
    const char *outer = w->nnest > 0 ? w->nest_full[w->nnest - SKIP_ONE] : w->pkg;
    if (!outer) {
        return NULL;
    }
    return outer[0] ? cbm_arena_sprintf(w->ctx->arena, "%s.%s", outer, name)
                    : cbm_arena_strdup(w->ctx->arena, name);
}

/* Grow a pair of parallel arrays (pointer-sized and uint32 entries). */
static bool sc_grow(CBMArena *a, void **ptrs, size_t ptr_size, uint32_t **depths, uint32_t n,
                    uint32_t *cap) {
    if (n < *cap) {
        return true;
    }
    uint32_t ncap = *cap ? *cap * PAIR_LEN : CBM_SZ_16;
    void *np = ptrs ? cbm_arena_alloc(a, ncap * ptr_size) : NULL;
    uint32_t *nd = cbm_arena_alloc(a, ncap * sizeof(*nd));
    if ((ptrs && !np) || !nd) {
        return false;
    }
    if (n) {
        if (ptrs) {
            memcpy(np, *ptrs, n * ptr_size);
        }
        memcpy(nd, *depths, n * sizeof(*nd));
    }
    if (ptrs) {
        *ptrs = np;
    }
    *depths = nd;
    *cap = ncap;
    return true;
}

/* A nesting type's full name (NULL: unknown) for the types nested in it. */
static bool sc_push_nest(sc_walk_t *w, const char *full) {
    if (!sc_grow(w->ctx->arena, (void **)&w->nest_full, sizeof(*w->nest_full), &w->nest_depth,
                 w->nnest, &w->cap_nest)) {
        return false;
    }
    w->nest_full[w->nnest] = full;
    w->nest_depth[w->nnest] = w->depth;
    w->nnest++;
    return true;
}

static bool sc_type(sc_walk_t *w, TSNode n, const sc_rule_t *rule) {
    const char *name = sc_text(w, sc_name_node(w, n));
    const char *full = name ? sc_full_name(w, name) : NULL;
    if (w->lang->nest_kind && strcmp(ts_node_type(n), w->lang->nest_kind) == 0 &&
        !sc_push_nest(w, full)) {
        return false; /* what is nested in it is named from here */
    }
    if (!name) {
        return true;
    }
    uint32_t line = ts_node_start_point(n).row + TS_LINE_OFFSET;
    int d = sc_find_def(w, line, name, rule->label);
    sc_emit(w, d >= 0 ? (uint8_t)CBM_SCOPE_DEF : (uint8_t)CBM_SCOPE_ASSIGN, name,
            d >= 0 ? full : NULL, d, ts_node_end_byte(n), 0);
    return true;
}

/* An include statement: one INCLUDE event per import row it made. */
static void sc_include(sc_walk_t *w, TSNode n) {
    uint32_t at = ts_node_start_byte(n);
    uint8_t flags = 0;
    if (w->lang && w->lang->public_reexports) {
        /* `import public "x.proto";`: the grammar's own `public` token (a
         * comment holding the word is no keyword) */
        uint32_t nc = ts_node_child_count(n);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode ch = ts_node_child(n, i);
            if (!ts_node_is_named(ch) && strcmp(ts_node_type(ch), "public") == 0) {
                flags |= CBM_SCOPE_REEXPORT;
                break;
            }
        }
    }
    /* the importing file's package, which its references are relative to */
    const char *pkg = w->lang && w->lang->package_kind ? w->pkg : NULL;
    for (int k = sc_lower_bound(w->imps, w->nimps, at, &w->steps);
         k < w->nimps && w->imps[k].key == at; k++) {
        w->steps++;
        const char *name = NULL;
        uint8_t f = flags;
        if (!w->lang) { /* Scala: names, not files */
            const CBMImport *imp = &w->ctx->result->imports.items[w->imps[k].index];
            if (imp->vis == CBM_VIS_NAMED) {
                name = imp->local_name;
            } else if (imp->vis != CBM_VIS_OPEN) {
                f |= (uint8_t)CBM_SCOPE_IMPORT_GIVEN;
            }
            if (imp->hidden_count > 0) {
                f |= (uint8_t)CBM_SCOPE_IMPORT_HIDES;
            }
        }
        sc_emit(w, CBM_SCOPE_INCLUDE, name, pkg, w->imps[k].index, ts_node_end_byte(n), f);
    }
}

static int sc_str_cmp(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

/* The names of `n`'s children of kind `kind` (each through its "<kind>_name"
 * child), sorted, into an arena array; false when memory ran out. */
static bool sc_names_of(sc_walk_t *w, TSNode n, const char *kind, const char ***out,
                        uint32_t *count) {
    char name_kind[CBM_SZ_64];
    *out = NULL;
    *count = 0;
    if (snprintf(name_kind, sizeof(name_kind), "%s_name", kind) >= (int)sizeof(name_kind)) {
        return true;
    }
    uint32_t c = ts_node_named_child_count(n);
    const char **v = c ? cbm_arena_alloc(w->ctx->arena, c * sizeof(*v)) : NULL;
    if (c && !v) {
        return false;
    }
    for (uint32_t i = 0; i < c; i++) {
        TSNode ch = ts_node_named_child(n, i);
        if (strcmp(ts_node_type(ch), kind) != 0) {
            continue;
        }
        uint32_t cc = ts_node_named_child_count(ch);
        for (uint32_t j = 0; j < cc; j++) {
            TSNode nm = ts_node_named_child(ch, j);
            if (strcmp(ts_node_type(nm), name_kind) == 0) {
                const char *t = sc_text(w, nm);
                if (t) {
                    v[(*count)++] = t;
                }
                break;
            }
        }
    }
    if (*count > SKIP_ONE) {
        qsort(v, *count, sizeof(*v), sc_str_cmp);
    }
    *out = v;
    return true;
}

/* Entering a service: its methods, which an rpc's types meet first. */
static bool sc_service(sc_walk_t *w, TSNode n) {
    w->svc_start = ts_node_start_byte(n);
    w->svc_end = ts_node_end_byte(n);
    return sc_names_of(w, n, w->lang->method_kind, &w->methods, &w->nmethods);
}

static bool sc_sorted_has(sc_walk_t *w, const char *const *v, uint32_t n, const char *key) {
    w->steps++; /* one search */
    return n > 0 && bsearch(&key, v, n, sizeof(*v), sc_str_cmp) != NULL;
}

/* Whether, on the way out from the reference at byte `at`, its first
 * component names a symbol that is no type before any type: in an rpc a
 * method of its service (protoc searches the service first and resolves any
 * symbol there), or a service of the file; elsewhere a service only when the
 * reference is qualified (an unqualified field type skips what is no type). */
static bool sc_meets_no_type(sc_walk_t *w, const char *text, uint32_t at) {
    if (!w->lang->service_kind || text[0] == '.') {
        return false; /* from the root: no scope is searched */
    }
    size_t fl = strcspn(text, ".");
    char first[CBM_SZ_256];
    if (fl >= sizeof(first)) {
        return true; /* not read: never proven */
    }
    memcpy(first, text, fl);
    first[fl] = '\0';
    bool in_rpc = at >= w->svc_start && at < w->svc_end;
    if (in_rpc && sc_sorted_has(w, w->methods, w->nmethods, first)) {
        return true;
    }
    return (in_rpc || text[fl] == '.') && sc_sorted_has(w, w->svcs, w->nsvcs, first);
}

/* A qualified type reference as written, blanks and comments between its
 * parts dropped: "google.protobuf.Empty", ".a.B", "Empty". */
static void sc_qref(sc_walk_t *w, TSNode n) {
    uint32_t b = ts_node_start_byte(n);
    uint32_t e = ts_node_end_byte(n);
    char *text = cbm_arena_alloc(w->ctx->arena, (size_t)(e - b) + SKIP_ONE);
    if (!text) {
        return;
    }
    size_t k = 0;
    uint32_t c = ts_node_child_count(n);
    for (uint32_t i = 0; i < c; i++) {
        TSNode ch = ts_node_child(n, i);
        if (strcmp(ts_node_type(ch), "comment") == 0) {
            continue;
        }
        uint32_t cb = ts_node_start_byte(ch);
        uint32_t ce = ts_node_end_byte(ch);
        memcpy(text + k, w->ctx->source + cb, ce - cb);
        k += ce - cb;
    }
    text[k] = '\0';
    /* the innermost scope around it: the enclosing message (NULL when its
     * full name is unknown), else the file's package */
    const char *scope = w->lang->package_kind ? w->pkg : NULL;
    if (w->nnest > 0) {
        scope = w->nest_full[w->nnest - SKIP_ONE];
    }
    if (k > 0) {
        uint8_t flags = sc_meets_no_type(w, text, b) ? (uint8_t)CBM_SCOPE_NOT_A_TYPE : 0;
        sc_emit(w, CBM_SCOPE_QREF, text, scope, (int32_t)b, e, flags);
    }
}

/* Whether the walk descends into n; false also when memory ran out (the
 * caller stops the walk). */
static bool sc_visit(sc_walk_t *w, TSNode n, bool *failed) {
    if (!ts_node_is_named(n)) {
        return true; /* a keyword token (`import`, `message`) is no statement of its kind */
    }
    const char *k = ts_node_type(n);
    for (const sc_rule_t *r = w->lang->rules; r->kind; r++) {
        if (strcmp(r->kind, k) != 0) {
            continue;
        }
        switch (r->role) {
        case SC_ROLE_TYPE:
            *failed = !sc_type(w, n, r);
            return true;
        case SC_ROLE_INCLUDE:
            sc_include(w, n);
            return true;
        case SC_ROLE_QREF:
            sc_qref(w, n);
            return false;
        case SC_ROLE_SERVICE:
            *failed = !sc_service(w, n);
            return true;
        case SC_ROLE_NONE:
        default:
            return true;
        }
    }
    return true;
}

/* Source order; one statement's events by kind, index, then name: a total
 * order, so the array never depends on the sort's stability. */
static int sc_event_cmp(const void *a, const void *b) {
    const CBMScopeEvent *x = a;
    const CBMScopeEvent *y = b;
    if (x->pos != y->pos) {
        return x->pos < y->pos ? -1 : 1;
    }
    if (x->kind != y->kind) {
        return x->kind < y->kind ? -1 : 1;
    }
    if (x->index != y->index) {
        return x->index < y->index ? -1 : 1;
    }
    return strcmp(x->name ? x->name : "", y->name ? y->name : "");
}

/* Leaving every node at `depth` or deeper: their parse errors and nesting
 * types no longer enclose the cursor. */
static void sc_leave(sc_walk_t *w, uint32_t depth) {
    while (w->ncond > 0 && w->cond_depth[w->ncond - SKIP_ONE] >= depth) {
        w->ncond--;
    }
    while (w->nnest > 0 && w->nest_depth[w->nnest - SKIP_ONE] >= depth) {
        w->nnest--;
    }
}

/* ── The walk: begin, one step per node, end ──────────────────────── */

/* One node at cursor depth `depth`, in depth-first order (a node before its
 * children). Returns whether the walk descends into it. A step below a node
 * the walk does not descend into, or after memory ran out, does nothing:
 * that node is not visited. */
bool cbm_scope_step(CBMScopeWalk *w, TSNode n, uint32_t depth) {
    if (w->failed) {
        return false;
    }
    if (w->muted) {
        if (depth > w->mute_depth) {
            return false;
        }
        w->muted = false;
    }
    w->visited++;
    sc_leave(w, depth);
    if (w->sx) {
        sx_step_leave(w->sx, depth);
    }
    w->depth = depth;
    if (w->sx ? ts_node_is_error(n) : strcmp(ts_node_type(n), "ERROR") == 0) {
        /* a parse the facts cannot trust: what follows is not proven, and
         * what it holds may or may not be meant */
        if (!sc_grow(w->ctx->arena, NULL, 0, &w->cond_depth, w->ncond, &w->cap_cond)) {
            w->failed = true;
            return false;
        }
        w->cond_depth[w->ncond++] = depth;
        sc_emit(w, CBM_SCOPE_OPAQUE, NULL, NULL, -1, ts_node_end_byte(n), 0);
    }
    bool failed = false;
    bool descend = w->sx ? sx_step_visit(w->sx, n, depth, &failed) : sc_visit(w, n, &failed);
    if (failed) {
        w->failed = true;
        return false;
    }
    if (!descend) {
        w->muted = true;
        w->mute_depth = depth;
    }
    return descend;
}

/* The walk on its own, from the cursor's node (at `depth`) to the end of the
 * cursor's tree, descending only where a step says so. */
void cbm_scope_walk_rest(CBMScopeWalk *w, TSTreeCursor *cur, uint32_t depth) {
    if (!w) {
        return;
    }
    for (;;) {
        g_scope_solo_steps++;
        bool descend = cbm_scope_step(w, ts_tree_cursor_current_node(cur), depth);
        if (w->failed) {
            return;
        }
        if (descend && ts_tree_cursor_goto_first_child(cur)) {
            depth++;
            continue;
        }
        bool moved = false;
        while (!moved) {
            if (ts_tree_cursor_goto_next_sibling(cur)) {
                moved = true;
            } else if (depth == 0 || !ts_tree_cursor_goto_parent(cur)) {
                break;
            } else {
                depth--;
            }
        }
        if (!moved) {
            return;
        }
    }
}

void cbm_scope_walk_tree(CBMScopeWalk *w) {
    if (!w) {
        return;
    }
    TSTreeCursor cur = ts_tree_cursor_new(w->ctx->root);
    cbm_scope_walk_rest(w, &cur, 0);
    ts_tree_cursor_delete(&cur);
}

/* The file's package: the first named child of its package statement. */
static const char *sc_package(sc_walk_t *w, TSNode root) {
    uint32_t c = ts_node_named_child_count(root);
    for (uint32_t i = 0; i < c; i++) {
        TSNode ch = ts_node_named_child(root, i);
        if (strcmp(ts_node_type(ch), w->lang->package_kind) == 0 &&
            ts_node_named_child_count(ch) > 0) {
            const char *pk = sc_text(w, ts_node_named_child(ch, 0));
            return pk ? pk : "";
        }
    }
    return "";
}

/* ── Scala ──────────────────────────────────────────────────────────────
 *
 * The Scala row records what the shared layer reads to answer a name at a
 * call site (site_bind.c): the file's package chain (PACKAGE, one per leading
 * clause: `package a; package b` makes a and a.b visible, `package a.b` only
 * a.b); every member of a package, object, class or trait as a DEF (ASSIGN
 * without a node), full name in `qual`, STATIC when reachable by its full
 * name (a package's or an object's member), OBJECT for an object, PARENTS
 * when its members may be inherited or exported; the extent of every
 * template (BODY); the top-level imports (INCLUDE); and every binding the
 * layer does not read (SHADOW: parameters, local definitions, patterns, an
 * import inside a body, which may bind any name), each over the bytes it is
 * in scope (a conservative extent: a whole block, a whole function). A braced
 * package region or a top-level export makes the file OPAQUE. */

typedef enum { SX_TOP, SX_TEMPLATE, SX_LOCAL } sx_kind_t;

/* What the walk does with the parameter lists among the children of the node
 * that opened a context, when it reaches them. */
typedef enum {
    SX_PARAMS_NONE = 0,
    SX_PARAMS_SHADOW,  /* each name bound in the node's extent */
    SX_PARAMS_MEMBERS, /* that, and the class parameters' names as MEMBER facts */
} sx_params_t;

typedef struct {
    sx_kind_t kind;
    uint32_t depth; /* cursor depth of the node that opened it */
    uint32_t start;
    uint32_t end;
    const char *full; /* TEMPLATE: its full name (members are named from it) */
    bool object;      /* TEMPLATE: an object, so its members are static */
    bool parents;     /* TEMPLATE: members may be inherited or exported */
    int def;          /* TEMPLATE: its definition in result->defs, -1 when none */
    const char *name; /* TEMPLATE: its own name */
    uint32_t def_pos; /* TEMPLATE: the end byte its DEF/BODY events carry */
    uint8_t def_flags;
    bool body_import;       /* an import inside its body came before the cursor */
    uint8_t acc;            /* TEMPLATE: its own access, CBM_SCOPE_ACC_* (0: public) */
    const char *acc_domain; /* TEMPLATE: where it is visible (NULL: unplaced) */
    uint8_t params;         /* sx_params_t: its node's parameter lists */
} sx_ctx_t;

/* One definition of the file in the Scala walk's own index, ordered by line,
 * then name, then kind (a term before a type), then template (its
 * `parent_class`, NULL first), then index: the definitions of one name and
 * kind on one line, and those of one template among them, are each one run
 * that a binary search finds. */
typedef struct {
    uint32_t line;
    const char *name;
    uint8_t type; /* a template's or a type's definition (Class, Interface, Type) */
    const char *owner;
    int index;
} sx_def_ref_t;

typedef struct sx_walk {
    sc_walk_t *w;
    sx_def_ref_t *defs; /* every named definition of the file (sx_find_def) */
    int ndefs;
    /* per definition of the file: its qualified name is another definition's
     * of a different label (the graph keeps one node for both) */
    bool *shared;
    sx_ctx_t *stack;
    int n;
    int cap;
    const char *pkg; /* the file's package chain so far ("" none) */
    bool failed;
    /* the walk's cursor for reading a node's children, reset to each node it
     * reads (one cursor per file, not one per read) */
    TSTreeCursor kids;
    bool kids_made;
    /* inside a type the walk descended into (at `type_depth`): the types
     * below it are walked without reading their text again */
    bool in_type;
    uint32_t type_depth;
} sx_walk_t;

static bool sx_push(sx_walk_t *x, sx_ctx_t c) {
    if (x->n >= x->cap) {
        int ncap = x->cap ? x->cap * PAIR_LEN : CBM_SZ_16;
        sx_ctx_t *ns = cbm_arena_alloc(x->w->ctx->arena, (size_t)ncap * sizeof(*ns));
        if (!ns) {
            x->failed = true;
            return false;
        }
        if (x->n) {
            memcpy(ns, x->stack, (size_t)x->n * sizeof(*ns));
        }
        x->stack = ns;
        x->cap = ncap;
    }
    x->stack[x->n++] = c;
    return true;
}

static sx_ctx_t *sx_top(sx_walk_t *x) {
    return x->n > 0 ? &x->stack[x->n - SKIP_ONE] : NULL;
}

/* Two templates (`parent_class`), NULL before any. */
static int sx_owner_cmp(const char *a, const char *b) {
    if (!a || !b) {
        return (a != NULL) - (b != NULL);
    }
    return strcmp(a, b);
}

static int sx_def_ref_cmp(const void *left, const void *right) {
    const sx_def_ref_t *a = left;
    const sx_def_ref_t *b = right;
    if (a->line != b->line) {
        return a->line < b->line ? -1 : 1;
    }
    int c = strcmp(a->name, b->name);
    c = c ? c : (a->type > b->type) - (a->type < b->type);
    c = c ? c : sx_owner_cmp(a->owner, b->owner);
    return c ? c : (a->index > b->index) - (a->index < b->index);
}

/* The definition labels a template's or a type's event takes (a type: no
 * term); every other label is a term's. */
static bool sx_type_label(const char *label) {
    return label && (strcmp(label, "Class") == 0 || strcmp(label, "Interface") == 0 ||
                     strcmp(label, "Type") == 0);
}

/* The first entry of the index not ordered before (line, name, type) and, with
 * `by_owner`, the template `owner`. */
static int sx_def_lower(const sx_walk_t *x, uint32_t line, const char *name, uint8_t type,
                        bool by_owner, const char *owner) {
    int lo = 0;
    int hi = x->ndefs;
    while (lo < hi) {
        int mid = lo + (hi - lo) / PAIR_LEN;
        x->w->steps++;
        const sx_def_ref_t *e = &x->defs[mid];
        int c = e->line != line ? (e->line < line ? -1 : 1) : strcmp(e->name, name);
        c = c ? c : (e->type > type) - (e->type < type);
        if (c == 0 && by_owner) {
            c = sx_owner_cmp(e->owner, owner);
        }
        if (c < 0) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    return lo;
}

/* Whether entry `i` of the index is a definition of `name` and `type` on
 * `line` and, with `owner`, of that template. */
static bool sx_def_at(const sx_walk_t *x, int i, uint32_t line, const char *name, uint8_t type,
                      const char *owner) {
    if (i < 0 || i >= x->ndefs) {
        return false;
    }
    const sx_def_ref_t *e = &x->defs[i];
    return e->line == line && e->type == type && strcmp(e->name, name) == 0 &&
           (!owner || (e->owner && strcmp(e->owner, owner) == 0));
}

/* Whether entry `i` of the index is a definition of `name` on `line`, of
 * either kind. */
static bool sx_def_named(const sx_walk_t *x, int i, uint32_t line, const char *name) {
    return i >= 0 && i < x->ndefs && x->defs[i].line == line && strcmp(x->defs[i].name, name) == 0;
}

/* The plain lookup by line, name and template, whatever the kind: the only
 * definition of the name on the line, else the only one of the template
 * `owner`; -1 when none. */
static int sx_find_plain(sx_walk_t *x, uint32_t line, const char *name, const char *owner) {
    int i = sx_def_lower(x, line, name, 0, false, NULL); /* the run's first, of either kind */
    x->w->steps++;
    if (!sx_def_named(x, i, line, name)) {
        return -1;
    }
    if (!sx_def_named(x, i + SKIP_ONE, line, name)) {
        return x->defs[i].index;
    }
    int found = -1;
    int count = 0;
    for (uint8_t k = 0; owner && k <= SKIP_ONE && count < PAIR_LEN; k++) {
        int j = sx_def_lower(x, line, name, k, true, owner);
        x->w->steps++;
        if (sx_def_at(x, j, line, name, k, owner)) {
            found = x->defs[j].index;
            count += sx_def_at(x, j + SKIP_ONE, line, name, k, owner) ? PAIR_LEN : SKIP_ONE;
        }
    }
    return count == SKIP_ONE ? found : -1;
}

/* Where an event's name is defined, for sx_find_def. */
typedef enum {
    SX_IN_PACKAGE,  /* at package level: a definition without a template */
    SX_IN_TEMPLATE, /* in a template with a definition: that one's, or none's */
    SX_IN_UNKNOWN,  /* in a named template without a definition (a package object) */
    SX_IN_NOTHING,  /* in an anonymous class, or a `given`: no definition of its own */
} sx_in_t;

/* The definition a Scala event of `name` on `line` stands for, among those of
 * its kind (`type`: a template's or a type's event takes only Class,
 * Interface and Type, any other only the rest). A definition records its line,
 * its name and, for a member, its template (`parent_class`) but no position on
 * the line. The only one of that name there is taken when it belongs where
 * the event is (`in`): at package level only one without a template; in a
 * template with a definition (`owner`, its qualified name) one of that
 * template or of none; in a named template without a definition any; in an
 * anonymous class and for a `given` none. Where there are more, the one of
 * the template `owner`. A value (`val`, `var`: its qualified name is the
 * file's, which a template of its name has too) and a definition whose
 * qualified name another of a different label shares (one node for both) are
 * taken by no event. The links made here are a subset of the plain lookup's
 * (sx_find_plain): where the kind's answer differs from that one, nothing is
 * linked. -1 when nothing is taken: the name is then defined but linked to no
 * node, so it shadows and gets no answer. Each question is a binary search
 * and a look at the run's next entry, a few per event. */
static int sx_find_def(sx_walk_t *x, uint32_t line, const char *name, bool type, sx_in_t in,
                       const char *owner) {
    if (in == SX_IN_NOTHING) {
        return -1;
    }
    uint8_t kind = type ? SKIP_ONE : 0;
    int i = sx_def_lower(x, line, name, kind, false, NULL);
    x->w->steps++; /* the look at the run's first two entries */
    if (!sx_def_at(x, i, line, name, kind, NULL)) {
        return -1;
    }
    int found = -1;
    if (!sx_def_at(x, i + SKIP_ONE, line, name, kind, NULL)) {
        const sx_def_ref_t *only = &x->defs[i]; /* the only one of that name on the line */
        bool here = in == SX_IN_UNKNOWN || !only->owner ||
                    (in == SX_IN_TEMPLATE && owner && strcmp(only->owner, owner) == 0);
        found = here ? only->index : -1;
    } else if (in == SX_IN_TEMPLATE && owner) {
        int j = sx_def_lower(x, line, name, kind, true, owner);
        x->w->steps++;
        bool one = sx_def_at(x, j, line, name, kind, owner) &&
                   !sx_def_at(x, j + SKIP_ONE, line, name, kind, owner);
        found = one ? x->defs[j].index : -1;
    }
    if (found < 0 || sx_find_plain(x, line, name, owner) != found || x->shared[found]) {
        return -1;
    }
    const char *label = x->w->ctx->result->defs.items[found].label;
    return label && strcmp(label, "Variable") == 0 ? -1 : found;
}

/* A name as written, backquotes dropped. */
static const char *sx_name_text(sc_walk_t *w, TSNode n) {
    const char *t = sc_text(w, n);
    if (t && t[0] == '`') {
        size_t l = strlen(t);
        return l > PAIR_LEN ? cbm_arena_strndup(w->ctx->arena, t + SKIP_ONE, l - PAIR_LEN) : NULL;
    }
    return t;
}

/* The node kinds the Scala walk dispatches on, by symbol. A grammar's
 * symbols are resolved once per thread (a node's public symbol stands for
 * every symbol of its name, named or not, so a kind matches exactly the nodes
 * whose type string it names; a name the grammar does not have matches
 * nothing, as its string would). */
typedef enum {
    SXK_NONE = 0,
    SXK_PACKAGE_CLAUSE,
    SXK_SELF_TYPE,
    SXK_IMPORT_DECLARATION,
    SXK_EXPORT_DECLARATION,
    SXK_CLASS_DEFINITION,
    SXK_OBJECT_DEFINITION,
    SXK_TRAIT_DEFINITION,
    SXK_ENUM_DEFINITION,
    SXK_PACKAGE_OBJECT,
    SXK_FUNCTION_DEFINITION,
    SXK_FUNCTION_DECLARATION,
    SXK_GIVEN_DEFINITION,
    SXK_VAL_DEFINITION,
    SXK_VAR_DEFINITION,
    SXK_VAL_DECLARATION,
    SXK_VAR_DECLARATION,
    SXK_TYPE_DEFINITION,
    SXK_INFIX_EXPRESSION,
    SXK_INSTANCE_EXPRESSION,
    SXK_LAMBDA_EXPRESSION,
    SXK_CASE_CLAUSE,
    SXK_FOR_EXPRESSION,
    SXK_EXTENSION_DEFINITION,
    SXK_BLOCK,
    SXK_INDENTED_BLOCK,
    SXK_TEMPLATE_BODY,
    SXK_EXTENDS_CLAUSE,
    SXK_PARAMETERS,
    SXK_CLASS_PARAMETERS,
    SXK_MODIFIERS,
    SXK_ACCESS_MODIFIER,
    SXK_IDENTIFIER,
    SXK_CASE,
    SXK_CLASS,
    /* types: the walk descends into one only where something in it may act */
    SXK_GENERIC_TYPE,
    SXK_TYPE_ARGUMENTS,
    SXK_TYPE_PARAMETERS,
    SXK_FUNCTION_TYPE,
    SXK_TUPLE_TYPE,
    SXK_COMPOUND_TYPE,
    SXK_INFIX_TYPE,
    SXK_PROJECTED_TYPE,
    SXK_SINGLETON_TYPE,
    SXK_LITERAL_TYPE,
    SXK_STABLE_TYPE_IDENTIFIER,
    SXK_LAZY_PARAMETER_TYPE,
    SXK_REPEATED_PARAMETER_TYPE,
    SXK_MATCH_TYPE,
    SXK_TYPE_LAMBDA,
    SXK_NAMED_TUPLE_TYPE,
    SXK_PARAMETER_TYPES,
    SXK_UPPER_BOUND,
    SXK_LOWER_BOUND,
    SXK_VIEW_BOUND,
    SXK_CONTEXT_BOUND,
    SXK_COUNT
} sxk_t;

static const char *const SXK_NAMES[SXK_COUNT] = {
    [SXK_PACKAGE_CLAUSE] = "package_clause",
    [SXK_SELF_TYPE] = "self_type",
    [SXK_IMPORT_DECLARATION] = "import_declaration",
    [SXK_EXPORT_DECLARATION] = "export_declaration",
    [SXK_CLASS_DEFINITION] = "class_definition",
    [SXK_OBJECT_DEFINITION] = "object_definition",
    [SXK_TRAIT_DEFINITION] = "trait_definition",
    [SXK_ENUM_DEFINITION] = "enum_definition",
    [SXK_PACKAGE_OBJECT] = "package_object",
    [SXK_FUNCTION_DEFINITION] = "function_definition",
    [SXK_FUNCTION_DECLARATION] = "function_declaration",
    [SXK_GIVEN_DEFINITION] = "given_definition",
    [SXK_VAL_DEFINITION] = "val_definition",
    [SXK_VAR_DEFINITION] = "var_definition",
    [SXK_VAL_DECLARATION] = "val_declaration",
    [SXK_VAR_DECLARATION] = "var_declaration",
    [SXK_TYPE_DEFINITION] = "type_definition",
    [SXK_INFIX_EXPRESSION] = "infix_expression",
    [SXK_INSTANCE_EXPRESSION] = "instance_expression",
    [SXK_LAMBDA_EXPRESSION] = "lambda_expression",
    [SXK_CASE_CLAUSE] = "case_clause",
    [SXK_FOR_EXPRESSION] = "for_expression",
    [SXK_EXTENSION_DEFINITION] = "extension_definition",
    [SXK_BLOCK] = "block",
    [SXK_INDENTED_BLOCK] = "indented_block",
    [SXK_TEMPLATE_BODY] = "template_body",
    [SXK_EXTENDS_CLAUSE] = "extends_clause",
    [SXK_PARAMETERS] = "parameters",
    [SXK_CLASS_PARAMETERS] = "class_parameters",
    [SXK_MODIFIERS] = "modifiers",
    [SXK_ACCESS_MODIFIER] = "access_modifier",
    [SXK_IDENTIFIER] = "identifier",
    [SXK_CASE] = "case",
    [SXK_CLASS] = "class",
    [SXK_GENERIC_TYPE] = "generic_type",
    [SXK_TYPE_ARGUMENTS] = "type_arguments",
    [SXK_TYPE_PARAMETERS] = "type_parameters",
    [SXK_FUNCTION_TYPE] = "function_type",
    [SXK_TUPLE_TYPE] = "tuple_type",
    [SXK_COMPOUND_TYPE] = "compound_type",
    [SXK_INFIX_TYPE] = "infix_type",
    [SXK_PROJECTED_TYPE] = "projected_type",
    [SXK_SINGLETON_TYPE] = "singleton_type",
    [SXK_LITERAL_TYPE] = "literal_type",
    [SXK_STABLE_TYPE_IDENTIFIER] = "stable_type_identifier",
    [SXK_LAZY_PARAMETER_TYPE] = "lazy_parameter_type",
    [SXK_REPEATED_PARAMETER_TYPE] = "repeated_parameter_type",
    [SXK_MATCH_TYPE] = "match_type",
    [SXK_TYPE_LAMBDA] = "type_lambda",
    [SXK_NAMED_TUPLE_TYPE] = "named_tuple_type",
    [SXK_PARAMETER_TYPES] = "parameter_types",
    [SXK_UPPER_BOUND] = "upper_bound",
    [SXK_LOWER_BOUND] = "lower_bound",
    [SXK_VIEW_BOUND] = "view_bound",
    [SXK_CONTEXT_BOUND] = "context_bound",
};

/* The fields the walk reads, by id. */
typedef enum {
    SXF_NAME = 0,
    SXF_BODY,
    SXF_OPERATOR,
    SXF_PARAMETERS,
    SXF_PATTERN,
    SXF_EXTEND,
    SXF_TYPE_PARAMETERS,
    SXF_COUNT
} sxf_t;

static const char *const SXF_NAMES[SXF_COUNT] = {
    [SXF_NAME] = "name",
    [SXF_BODY] = "body",
    [SXF_OPERATOR] = "operator",
    [SXF_PARAMETERS] = "parameters",
    [SXF_PATTERN] = "pattern",
    [SXF_EXTEND] = "extend",
    [SXF_TYPE_PARAMETERS] = "type_parameters",
};

enum { SX_SYMS_MAX = 1024 };

/* The map from symbol to kind, for the grammar it was built for: filled once
 * for the process by the first thread that walks a Scala tree and only read
 * after that (no thread-local copy: static TLS is carved from every thread's
 * stack). */
static struct {
    const TSLanguage *lang;
    bool exact; /* false: the grammar has more symbols than the map: by string */
    uint8_t kind[SX_SYMS_MAX];
    TSFieldId field[SXF_COUNT]; /* 0: the grammar has no such field */
} sx_syms;
static atomic_int sx_syms_state; /* 0 not built, 1 being built, 2 built */

static void sx_syms_fill(const TSLanguage *lang) {
    memset(sx_syms.kind, 0, sizeof(sx_syms.kind));
    sx_syms.lang = lang;
    sx_syms.exact = ts_language_symbol_count(lang) <= SX_SYMS_MAX;
    for (int f = 0; f < SXF_COUNT; f++) {
        sx_syms.field[f] =
            ts_language_field_id_for_name(lang, SXF_NAMES[f], (uint32_t)strlen(SXF_NAMES[f]));
    }
    for (int k = SXK_NONE + SKIP_ONE; sx_syms.exact && k < SXK_COUNT; k++) {
        uint32_t len = (uint32_t)strlen(SXK_NAMES[k]);
        TSSymbol named = ts_language_symbol_for_name(lang, SXK_NAMES[k], len, true);
        TSSymbol anon = ts_language_symbol_for_name(lang, SXK_NAMES[k], len, false);
        if (named != 0 && named < SX_SYMS_MAX) {
            sx_syms.kind[named] = (uint8_t)k;
        }
        if (anon != 0 && anon < SX_SYMS_MAX) {
            sx_syms.kind[anon] = (uint8_t)k;
        }
    }
}

/* Whether the built map answers for `lang` (built by this call when nobody
 * has started it). */
static bool sx_syms_ready(const TSLanguage *lang) {
    int st = atomic_load_explicit(&sx_syms_state, memory_order_acquire);
    if (st == 0) {
        int expect = 0;
        if (atomic_compare_exchange_strong_explicit(&sx_syms_state, &expect, 1,
                                                    memory_order_acq_rel, memory_order_acquire)) {
            sx_syms_fill(lang);
            atomic_store_explicit(&sx_syms_state, 2, memory_order_release);
            st = 2;
        } else {
            st = expect;
        }
    }
    return st == 2 && sx_syms.lang == lang && sx_syms.exact;
}

/* The kind of `n` (SXK_NONE for every other node, an error node included). */
static sxk_t sx_kind(TSNode n) {
    if (sx_syms_ready(ts_node_language(n))) {
        TSSymbol s = ts_node_symbol(n);
        return s < SX_SYMS_MAX ? (sxk_t)sx_syms.kind[s] : SXK_NONE;
    }
    const char *k = ts_node_type(n);
    for (int i = SXK_NONE + SKIP_ONE; k && i < SXK_COUNT; i++) {
        if (strcmp(k, SXK_NAMES[i]) == 0) {
            return (sxk_t)i;
        }
    }
    return SXK_NONE;
}

/* The child of `n` in field `f` (a null node when none), by the field's id
 * resolved with the symbol map, by its name otherwise. */
static TSNode sx_field(TSNode n, sxf_t f) {
    if (ts_node_is_null(n)) {
        return n;
    }
    if (sx_syms_ready(ts_node_language(n))) {
        return ts_node_child_by_field_id(n, sx_syms.field[f]);
    }
    return ts_node_child_by_field_name(n, SXF_NAMES[f], (uint32_t)strlen(SXF_NAMES[f]));
}

/* Children of a node by cursor (ts_node_named_child(n, i) walks from the first
 * child each time): sx_child_first, then sx_child_next until false. With
 * `named`, only the named ones, as ts_node_named_child counts them. */
typedef struct {
    TSTreeCursor cur;
    bool named;
    bool live;
} sx_children_t;

static bool sx_child_settle(sx_children_t *it, TSNode *out) {
    while (it->live) {
        TSNode c = ts_tree_cursor_current_node(&it->cur);
        if (!it->named || ts_node_is_named(c)) {
            *out = c;
            return true;
        }
        it->live = ts_tree_cursor_goto_next_sibling(&it->cur);
    }
    return false;
}

static bool sx_child_first(sx_children_t *it, TSNode n, bool named, TSNode *out) {
    it->cur = ts_tree_cursor_new(n);
    it->named = named;
    it->live = ts_tree_cursor_goto_first_child(&it->cur);
    return sx_child_settle(it, out);
}

static bool sx_child_next(sx_children_t *it, TSNode *out) {
    it->live = it->live && ts_tree_cursor_goto_next_sibling(&it->cur);
    return sx_child_settle(it, out);
}

static void sx_child_done(sx_children_t *it) {
    ts_tree_cursor_delete(&it->cur);
}

/* The walk's child cursor, reset to `n`. */
static TSTreeCursor *sx_kids(sx_walk_t *x, TSNode n) {
    if (x->kids_made) {
        ts_tree_cursor_reset(&x->kids, n);
    } else {
        x->kids = ts_tree_cursor_new(n);
        x->kids_made = true;
    }
    return &x->kids;
}

/* From the cursor's position (`live`: it is on a child) to the first child
 * there or after it that is named, when `named`; false when none is left. */
static bool sx_kid_settle(TSTreeCursor *c, bool live, bool named) {
    while (live) {
        if (!named || ts_node_is_named(ts_tree_cursor_current_node(c))) {
            return true;
        }
        live = ts_tree_cursor_goto_next_sibling(c);
    }
    return false;
}

static bool sx_has_child(sx_walk_t *x, TSNode n, sxk_t kind) {
    TSTreeCursor *c = sx_kids(x, n);
    for (bool more = sx_kid_settle(c, ts_tree_cursor_goto_first_child(c), true); more;
         more = sx_kid_settle(c, ts_tree_cursor_goto_next_sibling(c), true)) {
        if (sx_kind(ts_tree_cursor_current_node(c)) == kind) {
            return true;
        }
    }
    return false;
}

/* The innermost local scope's extent (a block, function, lambda or case). */
static const sx_ctx_t *sx_local(sx_walk_t *x) {
    for (int i = x->n - SKIP_ONE; i >= 0; i--) {
        if (x->stack[i].kind == SX_LOCAL) {
            return &x->stack[i];
        }
        if (x->stack[i].kind == SX_TEMPLATE) {
            return NULL;
        }
    }
    return NULL;
}

static bool sx_in_local(sx_walk_t *x) {
    return sx_local(x) != NULL;
}

static void sx_shadow(sx_walk_t *x, const char *name, uint32_t start, uint32_t end) {
    sc_emit(x->w, CBM_SCOPE_SHADOW, name, NULL, (int32_t)start, end, 0);
}

static void sx_fact(sx_walk_t *x, uint8_t kind, const char *name, const sx_ctx_t *of);

/* Every identifier in a subtree (a pattern, a parameter list): bound in
 * [start, end), or with `member_of` a member of that template. */
static void sx_identifiers(sx_walk_t *x, TSNode n, uint32_t start, uint32_t end,
                           const sx_ctx_t *member_of) {
    if (ts_node_is_null(n)) {
        return;
    }
    TSTreeCursor *cur = sx_kids(x, n);
    uint32_t depth = 0;
    for (;;) {
        TSNode c = ts_tree_cursor_current_node(cur);
        x->w->steps++;
        bool id = sx_kind(c) == SXK_IDENTIFIER;
        if (id && member_of) {
            const char *name = sx_name_text(x->w, c);
            if (name) {
                sx_fact(x, CBM_SCOPE_MEMBER, name, member_of);
            }
        } else if (id) {
            sx_shadow(x, sx_name_text(x->w, c), start, end);
        }
        if (ts_tree_cursor_goto_first_child(cur)) {
            depth++;
            continue;
        }
        bool moved = false;
        while (!moved) {
            if (ts_tree_cursor_goto_next_sibling(cur)) {
                moved = true;
            } else if (depth == 0 || !ts_tree_cursor_goto_parent(cur)) {
                break;
            } else {
                depth--;
            }
        }
        if (!moved || depth == 0) {
            break;
        }
    }
}

static void sx_shadow_identifiers(sx_walk_t *x, TSNode n, uint32_t start, uint32_t end) {
    sx_identifiers(x, n, start, end, NULL);
}

/* What one read of a definition's or template's children finds (its
 * parameter lists are read by the walk itself when it reaches them). */
typedef struct {
    TSNode access;  /* the first access modifier among its modifiers; null when none */
    TSNode extends; /* its first extends clause; null when none */
    bool is_case;   /* written `case class` or `case object` */
} sx_scan_t;

/* One read of the children of `n` (and of its modifiers'). */
static void sx_scan(sx_walk_t *x, TSNode n, sx_scan_t *s) {
    TSNode none = {{0}, NULL, NULL};
    s->access = none;
    s->extends = none;
    s->is_case = false;
    bool before_class = true; /* `case` counts only before `class` */
    TSTreeCursor *c = sx_kids(x, n);
    for (bool more = ts_tree_cursor_goto_first_child(c); more;
         more = ts_tree_cursor_goto_next_sibling(c)) {
        TSNode ch = ts_tree_cursor_current_node(c);
        sxk_t k = sx_kind(ch);
        if (before_class && (k == SXK_CASE || k == SXK_CLASS)) {
            s->is_case = k == SXK_CASE;
            before_class = false;
        }
        if (!ts_node_is_named(ch)) {
            continue;
        }
        if (k == SXK_MODIFIERS && ts_node_is_null(s->access)) {
            bool down = ts_tree_cursor_goto_first_child(c);
            for (bool mm = sx_kid_settle(c, down, true); mm;
                 mm = sx_kid_settle(c, ts_tree_cursor_goto_next_sibling(c), true)) {
                TSNode m = ts_tree_cursor_current_node(c);
                if (sx_kind(m) == SXK_ACCESS_MODIFIER) {
                    s->access = m;
                    break;
                }
            }
            if (down) {
                ts_tree_cursor_goto_parent(c);
            }
        } else if (k == SXK_EXTENDS_CLAUSE && ts_node_is_null(s->extends)) {
            s->extends = ch;
        }
    }
}

/* Each parameter name of the list `list`: a SHADOW in [start, end), or with
 * `member_of` a MEMBER fact of that template. */
static void sx_list_names(sx_walk_t *x, TSNode list, uint32_t start, uint32_t end,
                          const sx_ctx_t *member_of) {
    TSTreeCursor *c = sx_kids(x, list);
    for (bool more = sx_kid_settle(c, ts_tree_cursor_goto_first_child(c), true); more;
         more = sx_kid_settle(c, ts_tree_cursor_goto_next_sibling(c), true)) {
        TSNode nm = sx_field(ts_tree_cursor_current_node(c), SXF_NAME);
        const char *name = ts_node_is_null(nm) ? NULL : sx_name_text(x->w, nm);
        if (name && member_of) {
            sx_fact(x, CBM_SCOPE_MEMBER, name, member_of);
        } else if (name) {
            sx_shadow(x, name, start, end);
        }
    }
}

/* A parameter list `list` the walk reached, of kind `k`: when it is a child of
 * the node that opened the innermost context (at `depth` - 1) and that
 * context reads its node's lists, each name bound in the node's extent, and
 * for a template's class parameters each name also a MEMBER fact. */
static void sx_parameter_list(sx_walk_t *x, TSNode list, sxk_t k, uint32_t depth) {
    const sx_ctx_t *o = sx_top(x);
    if (!o || o->params == SX_PARAMS_NONE || o->depth + SKIP_ONE != depth) {
        return;
    }
    sx_list_names(x, list, o->start, o->end, NULL);
    if (o->params == SX_PARAMS_MEMBERS && k == SXK_CLASS_PARAMETERS) {
        sx_list_names(x, list, 0, 0, o);
    }
}

/* The access of a definition, from its access modifier `a` (sx_scan; null:
 * none), as ACCESS flags (0: public), and in *domain the full name of the
 * package or template inside which it is visible: its owner for `private`,
 * `protected` and `[this]` (`owner`, the innermost template around it, or the
 * package for a member of the package), the enclosing template or package a
 * qualifier names; NULL with flags set: a qualifier no enclosing scope of the
 * facts names. */
static uint8_t sx_access(sx_walk_t *x, TSNode a, const sx_ctx_t *owner, const char **domain) {
    *domain = NULL;
    const char *t = ts_node_is_null(a) ? NULL : sc_text(x->w, a);
    if (!t) {
        return 0;
    }
    static const char prot[] = "protected";
    uint8_t flags = strncmp(t, prot, sizeof(prot) - SKIP_ONE) == 0
                        ? (uint8_t)CBM_SCOPE_ACC_PROTECTED
                        : (uint8_t)CBM_SCOPE_ACC_PRIVATE;
    const char *open = strchr(t, '[');
    const char *close = open ? strchr(open, ']') : NULL;
    const char *q = open ? open + SKIP_ONE : NULL;
    while (q && close && q < close && (*q == ' ' || *q == '\t')) {
        q++;
    }
    size_t ql = q && close ? (size_t)(close - q) : 0;
    while (ql > 0 && (q[ql - SKIP_ONE] == ' ' || q[ql - SKIP_ONE] == '\t')) {
        ql--;
    }
    static const char self[] = "this";
    if (!open || (ql == sizeof(self) - SKIP_ONE && strncmp(q, self, ql) == 0)) {
        if (open) {
            flags |= (uint8_t)CBM_SCOPE_ACC_THIS;
        }
        if (owner) {
            *domain = owner->full;
            flags |= owner->object ? (uint8_t)CBM_SCOPE_ACC_OBJECT : 0;
        } else {
            *domain = x->pkg;
            flags |= (uint8_t)CBM_SCOPE_ACC_PACKAGE;
        }
        return flags;
    }
    flags |= (uint8_t)CBM_SCOPE_ACC_QUALIFIED;
    /* an enclosing template of that name, innermost first */
    for (int i = x->n - SKIP_ONE; i >= 0 && ql > 0; i--) {
        const sx_ctx_t *e = &x->stack[i];
        if (e->kind == SX_TEMPLATE && e->name && strlen(e->name) == ql &&
            strncmp(e->name, q, ql) == 0) {
            *domain = e->full;
            return flags;
        }
    }
    /* a package of the chain the file is in, innermost first */
    const char *pkg = x->pkg ? x->pkg : "";
    for (size_t end = strlen(pkg); end > 0 && ql > 0;) {
        size_t start = end;
        while (start > 0 && pkg[start - SKIP_ONE] != '.') {
            start--;
        }
        if (end - start == ql && strncmp(pkg + start, q, ql) == 0) {
            *domain = cbm_arena_strndup(x->w->ctx->arena, pkg, end);
            return (uint8_t)(flags | CBM_SCOPE_ACC_PACKAGE);
        }
        end = start > 0 ? start - SKIP_ONE : 0;
    }
    return flags; /* no enclosing scope of that name: *domain stays NULL */
}

/* An ACCESS event for the definition whose full name is `full`, when it is
 * not public. */
static void sx_emit_access(sx_walk_t *x, uint8_t acc, const char *domain, const char *full,
                           uint32_t pos) {
    if (acc && full) {
        sc_emit(x->w, CBM_SCOPE_ACCESS, domain, full, -1, pos, acc);
    }
}

/* Where a name defined directly in `t` is, for sx_find_def (`t` a template,
 * else the package level), and in `*owner` the qualified name of `t`'s
 * definition when it has one. */
static sx_in_t sx_in(const sx_walk_t *x, const sx_ctx_t *t, const char **owner) {
    *owner = NULL;
    if (!t || t->kind != SX_TEMPLATE) {
        return SX_IN_PACKAGE;
    }
    if (!t->name) {
        return SX_IN_NOTHING; /* an anonymous class: the extractor defines none of it */
    }
    if (t->def >= 0) {
        *owner = x->w->ctx->result->defs.items[t->def].qualified_name;
    }
    return *owner ? SX_IN_TEMPLATE : SX_IN_UNKNOWN;
}

/* A member of the innermost template or the package: DEF (or ASSIGN), and
 * ACCESS from its access modifier `acc` (sx_scan). */
static void sx_member(sx_walk_t *x, TSNode n, const char *name, uint8_t extra, TSNode acc) {
    const sx_ctx_t *t = sx_top(x);
    for (int i = x->n - SKIP_ONE; i >= 0; i--) {
        if (x->stack[i].kind == SX_TEMPLATE) {
            t = &x->stack[i];
            break;
        }
    }
    bool in_template = t && t->kind == SX_TEMPLATE;
    const char *outer = in_template ? t->full : x->pkg;
    const char *full = !outer     ? NULL
                       : outer[0] ? cbm_arena_sprintf(x->w->ctx->arena, "%s.%s", outer, name)
                                  : cbm_arena_strdup(x->w->ctx->arena, name);
    uint8_t flags = extra;
    if (!in_template || t->object) {
        flags |= (uint8_t)CBM_SCOPE_STATIC;
    }
    uint32_t line = ts_node_start_point(n).row + TS_LINE_OFFSET;
    const char *owner = NULL;
    sx_in_t in = sx_in(x, in_template ? t : NULL, &owner);
    if (sx_kind(n) == SXK_GIVEN_DEFINITION) {
        in = SX_IN_NOTHING; /* a `given`: the extractor defines none */
    }
    /* a type alias is a type's event; every other member a term's */
    int d = sx_find_def(x, line, name, (extra & CBM_SCOPE_TYPE) != 0, in, owner);
    sc_emit(x->w, d >= 0 ? (uint8_t)CBM_SCOPE_DEF : (uint8_t)CBM_SCOPE_ASSIGN, name, full, d,
            ts_node_end_byte(n), flags);
    const char *domain = NULL;
    uint8_t flags_acc = sx_access(x, acc, in_template ? t : NULL, &domain);
    sx_emit_access(x, flags_acc, domain, full, ts_node_end_byte(n));
}

/* A PARENT or MEMBER event of the template `of`, with its OBJECT and STATIC
 * flags. */
static void sx_fact(sx_walk_t *x, uint8_t kind, const char *name, const sx_ctx_t *of) {
    sc_emit(x->w, kind, name, of->full, -1, of->start,
            (uint8_t)(of->def_flags & (CBM_SCOPE_OBJECT | CBM_SCOPE_STATIC)));
}

/* Whether `name` is one of the type parameters `tps` (a parent naming one is
 * no template). */
static bool sx_is_type_param(sc_walk_t *w, TSNode tps, const char *name) {
    if (ts_node_is_null(tps)) {
        return false;
    }
    sx_children_t it;
    TSNode p;
    bool found = false;
    for (bool more = sx_child_first(&it, tps, true, &p); more && !found;
         more = sx_child_next(&it, &p)) {
        TSNode id = sx_kind(p) == SXK_IDENTIFIER ? p : ts_node_named_child(p, 0);
        const char *t = ts_node_is_null(id) ? NULL : sc_text(w, id);
        found = t && strcmp(t, name) == 0;
    }
    sx_child_done(&it);
    return found;
}

/* Whether the first component of `name` is a type parameter of a definition
 * around `n` (a class, trait, method or given). */
static bool sx_type_param_around(sc_walk_t *w, TSNode n, const char *name) {
    size_t fl = strcspn(name, ".");
    char first[CBM_SZ_256];
    if (fl == 0 || fl >= sizeof(first)) {
        return true; /* cannot be told */
    }
    memcpy(first, name, fl);
    first[fl] = '\0';
    for (TSNode p = ts_node_parent(n); !ts_node_is_null(p); p = ts_node_parent(p)) {
        w->steps++;
        TSNode tps = sx_field(p, SXF_TYPE_PARAMETERS);
        if (!ts_node_is_null(tps) && sx_is_type_param(w, tps, first)) {
            return true;
        }
    }
    return false;
}

/* One written parent type as PARENT events of the template `full`: a plain
 * type path by its text (type arguments and annotations dropped, each part of
 * a compound type), NULL for anything else. */
static void sx_parent_type(sx_walk_t *x, TSNode t, const sx_ctx_t *of, bool shadowed, TSNode tps) {
    if (ts_node_is_null(t)) {
        return;
    }
    const char *k = ts_node_type(t);
    if (strcmp(k, "generic_type") == 0 || strcmp(k, "annotated_type") == 0) {
        sx_parent_type(x, ts_node_named_child(t, 0), of, shadowed, tps);
        return;
    }
    if (strcmp(k, "compound_type") == 0) {
        uint32_t c = ts_node_named_child_count(t);
        for (uint32_t i = 0; i < c; i++) {
            sx_parent_type(x, ts_node_named_child(t, i), of, shadowed, tps);
        }
        return;
    }
    const char *name = NULL;
    if (strcmp(k, "type_identifier") == 0 || strcmp(k, "stable_type_identifier") == 0) {
        name = sc_text(x->w, t);
        if (name && (shadowed || sx_is_type_param(x->w, tps, name) ||
                     sx_type_param_around(x->w, t, name))) {
            name = NULL;
        }
    }
    sx_fact(x, CBM_SCOPE_PARENT, name, of);
}

/* The written parents of a template (its `extend` field, else its first
 * extends clause `clause`, from sx_scan). */
static void sx_parents(sx_walk_t *x, TSNode n, TSNode clause, const sx_ctx_t *of, bool shadowed) {
    TSNode ext = sx_field(n, SXF_EXTEND);
    if (ts_node_is_null(ext)) {
        ext = clause;
    }
    if (ts_node_is_null(ext)) {
        return;
    }
    TSNode tps = sx_field(n, SXF_TYPE_PARAMETERS);
    uint32_t ec = ts_node_named_child_count(ext);
    for (uint32_t i = 0; i < ec; i++) {
        TSNode ch = ts_node_named_child(ext, i);
        if (strcmp(ts_node_type(ch), "arguments") == 0) {
            continue; /* the constructor's arguments */
        }
        sx_parent_type(x, ch, of, shadowed, tps);
    }
}

/* The innermost template around the cursor outside any local scope, or NULL. */
static sx_ctx_t *sx_member_template(sx_walk_t *x) {
    if (sx_in_local(x)) {
        return NULL;
    }
    for (int i = x->n - SKIP_ONE; i >= 0; i--) {
        if (x->stack[i].kind == SX_TEMPLATE) {
            return x->stack[i].full ? &x->stack[i] : NULL;
        }
    }
    return NULL;
}

/* Whether a body import before the cursor may bind names in any enclosing
 * context. */
static bool sx_body_import(const sx_walk_t *x) {
    for (int i = 0; i < x->n; i++) {
        if (x->stack[i].body_import) {
            return true;
        }
    }
    return false;
}

/* Entering a class, object, trait, enum or package object. */
static void sx_template(sx_walk_t *x, TSNode n, sxk_t kind, uint32_t depth) {
    bool pobj = kind == SXK_PACKAGE_OBJECT;
    bool object = pobj || kind == SXK_OBJECT_DEFINITION;
    TSNode nm = sx_field(n, SXF_NAME);
    const char *name = ts_node_is_null(nm) ? NULL : sx_name_text(x->w, nm);
    uint32_t start = ts_node_start_byte(n);
    uint32_t end = ts_node_end_byte(n);
    const sx_ctx_t *local = sx_local(x);
    if (local) {
        /* a local class: its name is bound in the block, its body is local
         * (its parameter lists: when the walk reaches them) */
        if (name) {
            sx_shadow(x, name, local->start, local->end);
        }
        sx_push(x, (sx_ctx_t){.kind = SX_LOCAL,
                              .depth = depth,
                              .start = start,
                              .end = end,
                              .params = SX_PARAMS_SHADOW});
        return;
    }
    sx_scan_t s; /* its modifiers, extends clause and `case` */
    sx_scan(x, n, &s);
    const sx_ctx_t *t = NULL;
    for (int i = x->n - SKIP_ONE; i >= 0; i--) {
        if (x->stack[i].kind == SX_TEMPLATE) {
            t = &x->stack[i];
            break;
        }
    }
    const char *outer = t ? t->full : x->pkg;
    const char *full = !name || !outer ? NULL
                       : outer[0]      ? cbm_arena_sprintf(x->w->ctx->arena, "%s.%s", outer, name)
                                       : cbm_arena_strdup(x->w->ctx->arena, name);
    /* written parents, or implicit ones: a case class or object (Product,
     * Serializable), an enum (scala.reflect.Enum) */
    bool parents = !ts_node_is_null(sx_field(n, SXF_EXTEND)) || !ts_node_is_null(s.extends) ||
                   kind == SXK_ENUM_DEFINITION || s.is_case;
    uint8_t flags = object ? (uint8_t)CBM_SCOPE_OBJECT : 0;
    if (!t || t->object) {
        flags |= (uint8_t)CBM_SCOPE_STATIC;
    }
    if (kind == SXK_TRAIT_DEFINITION || (kind == SXK_CLASS_DEFINITION && !s.is_case)) {
        flags |= (uint8_t)CBM_SCOPE_TYPE;
    }
    flags |= (uint8_t)CBM_SCOPE_TEMPLATE;
    const char *owner = NULL;
    sx_in_t in = sx_in(x, t, &owner);
    int d = name
                ? sx_find_def(x, ts_node_start_point(n).row + TS_LINE_OFFSET, name, true, in, owner)
                : -1;
    /* class parameters are in scope in the whole class, and (with a full
     * name) members no DEF carries: read when the walk reaches them */
    sx_params_t params = object ? SX_PARAMS_NONE : full ? SX_PARAMS_MEMBERS : SX_PARAMS_SHADOW;
    sx_ctx_t self = {.kind = SX_TEMPLATE,
                     .depth = depth,
                     .start = start,
                     .end = end,
                     .full = full,
                     .object = object,
                     .parents = parents,
                     .def = d,
                     .name = name,
                     .def_pos = end,
                     .def_flags = flags,
                     .params = (uint8_t)params};
    self.acc = sx_access(x, s.access, t, &self.acc_domain);
    if (full) {
        bool shadowed = sx_body_import(x);
        sx_parents(x, n, s.extends, &self, shadowed);
        if (kind == SXK_ENUM_DEFINITION) {
            sx_fact(x, CBM_SCOPE_PARENT, NULL, &self); /* scala.reflect.Enum: not read */
        } else if (s.is_case) {
            /* a case class or object: Product and Serializable, and copy */
            sx_fact(x, CBM_SCOPE_PARENT, "_root_.scala.Product", &self);
            sx_fact(x, CBM_SCOPE_PARENT, "_root_.scala.Serializable", &self);
            if (!object) {
                sx_fact(x, CBM_SCOPE_MEMBER, "copy", &self);
                /* its companion object's synthetic apply and unapply */
                sx_ctx_t companion = self;
                companion.def_flags =
                    (uint8_t)((self.def_flags & CBM_SCOPE_STATIC) | CBM_SCOPE_OBJECT);
                sx_fact(x, CBM_SCOPE_MEMBER, "apply", &companion);
                sx_fact(x, CBM_SCOPE_MEMBER, "unapply", &companion);
            }
        }
    }
    sx_push(x, self);
}

/* Leaving a template: its DEF and BODY, now that its flags are known. */
static void sx_leave_template(sx_walk_t *x, const sx_ctx_t *t) {
    uint8_t flags = t->def_flags;
    if (t->parents) {
        flags |= (uint8_t)CBM_SCOPE_PARENTS;
    }
    if (t->name) {
        sc_emit(x->w, t->def >= 0 ? (uint8_t)CBM_SCOPE_DEF : (uint8_t)CBM_SCOPE_ASSIGN, t->name,
                t->full, t->def, t->def_pos, flags);
        sx_emit_access(x, t->acc, t->acc_domain, t->full, t->def_pos);
    }
    if (t->full) {
        sc_emit(x->w, CBM_SCOPE_BODY, t->full, NULL, (int32_t)t->start, t->end,
                (uint8_t)(flags & (CBM_SCOPE_OBJECT | CBM_SCOPE_PARENTS)));
    }
}

static void sx_leave(sx_walk_t *x, uint32_t depth) {
    while (x->n > 0 && x->stack[x->n - SKIP_ONE].depth >= depth) {
        const sx_ctx_t *c = &x->stack[x->n - SKIP_ONE];
        if (c->kind == SX_TEMPLATE) {
            sx_leave_template(x, c);
        }
        x->n--;
    }
}

/* Whether the walk descends into the type `n`. Inside a type only an
 * annotation's arguments (`@`), a refinement or structural type (`{`), an
 * applied constructor type (`(`) or a parse error can hold a node the walk
 * reads; a type without any of them holds none, so its nodes are not visited. */
static bool sx_type_descends(sx_walk_t *x, TSNode n) {
    if (ts_node_has_error(n)) {
        return true;
    }
    uint32_t start = ts_node_start_byte(n);
    uint32_t end = ts_node_end_byte(n);
    const char *src = x->w->ctx->source;
    if (!src || end > (uint32_t)x->w->ctx->source_len || start > end) {
        return true;
    }
    for (uint32_t i = start; i < end; i++) {
        x->w->steps++; /* each byte read is counted work */
        char c = src[i];
        if (c == '@' || c == '{' || c == '(') {
            return true;
        }
    }
    return false;
}

/* One node: what it defines, binds or opens; false: do not descend. */
static bool sx_visit(sx_walk_t *x, TSNode n, uint32_t depth) {
    if (!ts_node_is_named(n)) {
        return true;
    }
    if (x->in_type && depth <= x->type_depth) {
        x->in_type = false; /* past the type the walk entered */
    }
    sxk_t k = sx_kind(n);
    if (k == SXK_NONE || k > SXK_INDENTED_BLOCK) {
        if (k == SXK_PARAMETERS || k == SXK_CLASS_PARAMETERS) {
            sx_parameter_list(x, n, k, depth);
            return true;
        }
        /* nothing else here is read; a type only where something in it may
         * act, its text read once: the types inside one the walk entered are
         * walked without reading theirs again */
        if (k < SXK_GENERIC_TYPE || x->in_type) {
            return true;
        }
        if (!sx_type_descends(x, n)) {
            return false;
        }
        x->in_type = true;
        x->type_depth = depth;
        return true;
    }
    if (k == SXK_CLASS_DEFINITION || k == SXK_OBJECT_DEFINITION || k == SXK_TRAIT_DEFINITION ||
        k == SXK_ENUM_DEFINITION || k == SXK_PACKAGE_OBJECT) {
        sx_template(x, n, k, depth);
        return true;
    }
    if (k == SXK_PACKAGE_CLAUSE) {
        TSNode nm = sx_field(n, SXF_NAME);
        const char *name = ts_node_is_null(nm) ? NULL : sc_text(x->w, nm);
        bool braced =
            sx_has_child(x, n, SXK_TEMPLATE_BODY) || !ts_node_is_null(sx_field(n, SXF_BODY));
        if (braced || depth != SKIP_ONE || !name) {
            /* a braced package region: names in it are not read here */
            sc_emit(x->w, CBM_SCOPE_OPAQUE, NULL, NULL, -1, ts_node_end_byte(n), 0);
            return false;
        }
        const char *pkg = x->pkg[0] ? cbm_arena_sprintf(x->w->ctx->arena, "%s.%s", x->pkg, name)
                                    : cbm_arena_strdup(x->w->ctx->arena, name);
        if (!pkg) {
            x->failed = true; /* memory ran out: the chain so far stays, the walk stops */
            return false;
        }
        x->pkg = pkg;
        sc_emit(x->w, CBM_SCOPE_PACKAGE, x->pkg, NULL, -1, 0, 0);
        return false;
    }
    if (k == SXK_SELF_TYPE) {
        /* `self: Other =>`: Other's members are in scope as a parent's are */
        for (int i = x->n - SKIP_ONE; i >= 0; i--) {
            if (x->stack[i].kind != SX_TEMPLATE) {
                continue;
            }
            sx_ctx_t *t = &x->stack[i];
            t->parents = true;
            if (t->full) {
                TSNode none = {{0}, NULL, NULL};
                uint32_t c = ts_node_named_child_count(n);
                for (uint32_t j = 0; j < c; j++) {
                    TSNode ch = ts_node_named_child(n, j);
                    if (j == 0 && strcmp(ts_node_type(ch), "identifier") == 0) {
                        continue; /* the self name */
                    }
                    sx_parent_type(x, ch, t, sx_body_import(x), none);
                }
            }
            break;
        }
        return false;
    }
    uint32_t start = ts_node_start_byte(n);
    uint32_t end = ts_node_end_byte(n);
    if (k == SXK_IMPORT_DECLARATION) {
        if (depth == SKIP_ONE) {
            sc_include(x->w, n); /* a top-level import: its rows */
        } else {
            /* an import inside a body: from here to the end of its scope it
             * may bind any name */
            TSNode parent = ts_node_parent(n);
            sx_shadow(x, NULL, start, ts_node_is_null(parent) ? end : ts_node_end_byte(parent));
            if (x->n > 0) {
                x->stack[x->n - SKIP_ONE].body_import = true; /* for the templates after it */
            }
        }
        return false;
    }
    if (k == SXK_EXPORT_DECLARATION) {
        sx_ctx_t *t = NULL;
        for (int i = x->n - SKIP_ONE; i >= 0; i--) {
            if (x->stack[i].kind == SX_TEMPLATE) {
                t = &x->stack[i];
                break;
            }
        }
        if (t && !sx_in_local(x)) {
            t->parents = true; /* exported members are not read here */
            if (t->full) {
                sx_fact(x, CBM_SCOPE_PARENT, NULL, t);
            }
        } else if (!t) {
            sc_emit(x->w, CBM_SCOPE_OPAQUE, NULL, NULL, -1, end, 0);
        }
        return false;
    }
    bool is_def =
        k == SXK_FUNCTION_DEFINITION || k == SXK_FUNCTION_DECLARATION || k == SXK_GIVEN_DEFINITION;
    if (is_def) {
        TSNode nm = sx_field(n, SXF_NAME);
        const char *name = ts_node_is_null(nm) ? NULL : sx_name_text(x->w, nm);
        const sx_ctx_t *local = sx_local(x);
        if (name && local) {
            sx_shadow(x, name, local->start, local->end);
        } else if (name) {
            sx_scan_t s; /* its access modifier */
            sx_scan(x, n, &s);
            sx_member(x, n, name, 0, s.access);
        }
        /* its parameter names are bound in it: when the walk reaches them */
        sx_push(x, (sx_ctx_t){.kind = SX_LOCAL,
                              .depth = depth,
                              .start = start,
                              .end = end,
                              .params = SX_PARAMS_SHADOW});
        return true;
    }
    if (k == SXK_VAL_DEFINITION || k == SXK_VAR_DEFINITION || k == SXK_VAL_DECLARATION ||
        k == SXK_VAR_DECLARATION || k == SXK_TYPE_DEFINITION) {
        TSNode pat = sx_field(n, SXF_PATTERN);
        if (ts_node_is_null(pat)) {
            pat = sx_field(n, SXF_NAME);
        }
        const sx_ctx_t *local = sx_local(x);
        if (local) {
            sx_shadow_identifiers(x, pat, local->start, local->end);
        } else if (!ts_node_is_null(pat) && strcmp(ts_node_type(pat), "identifier") == 0) {
            const char *name = sx_name_text(x->w, pat);
            if (name) {
                sx_scan_t s;
                sx_scan(x, n, &s);
                sx_member(x, n, name, 0, s.access);
            }
        } else if (!ts_node_is_null(pat) && strcmp(ts_node_type(pat), "type_identifier") == 0) {
            const char *name = sx_name_text(x->w, pat);
            if (name) {
                sx_scan_t s;
                sx_scan(x, n, &s);
                sx_member(x, n, name, (uint8_t)CBM_SCOPE_TYPE, s.access); /* a type: no term */
            }
        } else if (!ts_node_is_null(pat)) {
            /* a pattern definition (`val (a, b) = ...`): its names, no node */
            const sx_ctx_t *t = sx_top(x);
            sx_shadow_identifiers(x, pat, t ? t->start : 0, t ? t->end : UINT32_MAX);
            const sx_ctx_t *m = sx_member_template(x);
            if (m) {
                sx_identifiers(x, pat, 0, 0, m); /* members of the template */
            }
        }
        sx_push(x, (sx_ctx_t){.kind = SX_LOCAL, .depth = depth, .start = start, .end = end});
        return true;
    }
    if (k == SXK_INFIX_EXPRESSION) {
        TSNode op = sx_field(n, SXF_OPERATOR);
        if (!ts_node_is_null(op) && strcmp(ts_node_type(op), "identifier") == 0) {
            const char *nm = sx_name_text(x->w, op);
            if (nm) {
                /* the call's site may start at the left operand: the whole
                 * expression, for this name only */
                sx_shadow(x, nm, start, end);
            }
        }
        return true;
    }
    if (k == SXK_INSTANCE_EXPRESSION) {
        TSNode ty = ts_node_named_child(n, 0);
        if (!ts_node_is_null(ty) && strcmp(ts_node_type(ty), "template_body") != 0) {
            /* from `new` through the type: the constructor call's site starts
             * at `new`; a call among the arguments starts after the type */
            sc_emit(x->w, CBM_SCOPE_NEW, NULL, NULL, (int32_t)ts_node_start_byte(n),
                    ts_node_end_byte(ty), 0);
        }
        if (sx_has_child(x, n, SXK_TEMPLATE_BODY)) {
            const sx_ctx_t *t = NULL;
            for (int i = x->n - SKIP_ONE; i >= 0; i--) {
                if (x->stack[i].kind == SX_TEMPLATE) {
                    t = &x->stack[i];
                    break;
                }
            }
            const char *outer = t ? t->full : x->pkg;
            const char *full =
                cbm_arena_sprintf(x->w->ctx->arena, "%s%s<new@%u>", outer ? outer : "",
                                  outer && outer[0] ? "." : "", start);
            sx_ctx_t anon = {.kind = SX_TEMPLATE,
                             .depth = depth,
                             .start = start,
                             .end = end,
                             .full = full,
                             .object = false,
                             .parents = true,
                             .def = -1,
                             .name = NULL,
                             .def_pos = end,
                             .def_flags = !t || t->object ? (uint8_t)CBM_SCOPE_STATIC : 0};
            if (full) {
                TSNode nt = {{0}, NULL, NULL};
                if (!ts_node_is_null(ty) && strcmp(ts_node_type(ty), "template_body") != 0) {
                    nt = ty;
                }
                if (ts_node_is_null(nt) || sx_in_local(x)) {
                    /* no type, or one a local definition may name */
                    sx_fact(x, CBM_SCOPE_PARENT, NULL, &anon);
                } else {
                    TSNode none = {{0}, NULL, NULL};
                    sx_parent_type(x, nt, &anon, sx_body_import(x), none);
                }
            }
            sx_push(x, anon);
        }
        return true;
    }
    if (k == SXK_LAMBDA_EXPRESSION) {
        sx_shadow_identifiers(x, sx_field(n, SXF_PARAMETERS), start, end);
        sx_push(x, (sx_ctx_t){.kind = SX_LOCAL, .depth = depth, .start = start, .end = end});
        return true;
    }
    if (k == SXK_CASE_CLAUSE) {
        sx_shadow_identifiers(x, sx_field(n, SXF_PATTERN), start, end);
        sx_push(x, (sx_ctx_t){.kind = SX_LOCAL, .depth = depth, .start = start, .end = end});
        return true;
    }
    if (k == SXK_FOR_EXPRESSION) {
        uint32_t nc = ts_node_named_child_count(n);
        for (uint32_t i = 0; i < nc; i++) {
            TSNode c = ts_node_named_child(n, i);
            const char *ck = ts_node_type(c);
            if (strstr(ck, "enumerator") || strstr(ck, "generator")) {
                sx_shadow_identifiers(x, c, start, end);
            }
        }
        sx_push(x, (sx_ctx_t){.kind = SX_LOCAL, .depth = depth, .start = start, .end = end});
        return true;
    }
    if (k == SXK_EXTENSION_DEFINITION || k == SXK_BLOCK || k == SXK_INDENTED_BLOCK) {
        sx_ctx_t *m = k == SXK_EXTENSION_DEFINITION ? sx_member_template(x) : NULL;
        if (m) {
            /* its methods are the template's members, not read here */
            sx_fact(x, CBM_SCOPE_MEMBER, NULL, m);
            m->parents = true;
        }
        if (k == SXK_EXTENSION_DEFINITION || sx_in_local(x)) {
            sx_push(x, (sx_ctx_t){.kind = SX_LOCAL,
                                  .depth = depth,
                                  .start = start,
                                  .end = end,
                                  .params = SX_PARAMS_SHADOW});
        }
        return true;
    }
    return true;
}

/* A definition's qualified name and label, to find the names two labels share. */
typedef struct {
    const char *qn;
    const char *label;
    int index;
} sx_qn_ref_t;

static int sx_qn_ref_cmp(const void *left, const void *right) {
    const sx_qn_ref_t *a = left;
    const sx_qn_ref_t *b = right;
    int c = strcmp(a->qn, b->qn);
    return c ? c : strcmp(a->label, b->label);
}

/* x->shared, made once per file: the definitions whose qualified name another
 * definition of the file with a different label has (the graph keeps one node
 * for both, so neither is that node alone). Sorted by name and label, each
 * run of one name read once. False when memory ran out. */
static bool sx_shared_marks(sx_walk_t *x) {
    const CBMDefArray *defs = &x->w->ctx->result->defs;
    x->shared = cbm_arena_alloc(x->w->ctx->arena, (size_t)defs->count * sizeof(*x->shared));
    sx_qn_ref_t *byqn = cbm_arena_alloc(x->w->ctx->arena, (size_t)defs->count * sizeof(*byqn));
    if (!x->shared || !byqn) {
        return false;
    }
    memset(x->shared, 0, (size_t)defs->count * sizeof(*x->shared));
    int n = 0;
    for (int i = 0; i < defs->count; i++) {
        const CBMDefinition *d = &defs->items[i];
        if (d->qualified_name && d->label) {
            byqn[n++] = (sx_qn_ref_t){d->qualified_name, d->label, i};
        }
    }
    qsort(byqn, (size_t)n, sizeof(*byqn), sx_qn_ref_cmp);
    for (int a = 0; a < n;) {
        int b = a + SKIP_ONE;
        while (b < n && strcmp(byqn[b].qn, byqn[a].qn) == 0) {
            b++;
        }
        /* sorted by label within the run: its first and last differ when two do */
        bool two_labels = strcmp(byqn[a].label, byqn[b - SKIP_ONE].label) != 0;
        for (int k = a; k < b; k++) {
            x->w->steps++; /* each definition read once */
            x->shared[byqn[k].index] = two_labels;
        }
        a = b;
    }
    return true;
}

/* The Scala part of the walk's begin, step and end (cbm_scope_begin,
 * cbm_scope_step, cbm_scope_end). */
static struct sx_walk *sx_begin(sc_walk_t *w) {
    sx_walk_t *x = cbm_arena_alloc(w->ctx->arena, sizeof(*x));
    if (!x) {
        return NULL;
    }
    *x = (sx_walk_t){.w = w, .pkg = ""};
    /* the definitions by line, name, kind and template, once per file */
    const CBMDefArray *defs = &w->ctx->result->defs;
    int named = 0;
    for (int i = 0; i < defs->count; i++) {
        named += defs->items[i].name != NULL;
    }
    if (named > 0) {
        x->defs = cbm_arena_alloc(w->ctx->arena, (size_t)named * sizeof(*x->defs));
        if (!x->defs || !sx_shared_marks(x)) {
            return NULL;
        }
        for (int i = 0; i < defs->count; i++) {
            const CBMDefinition *d = &defs->items[i];
            if (d->name) {
                x->defs[x->ndefs++] =
                    (sx_def_ref_t){d->start_line, d->name, sx_type_label(d->label) ? SKIP_ONE : 0,
                                   d->parent_class, i};
            }
        }
        qsort(x->defs, (size_t)x->ndefs, sizeof(*x->defs), sx_def_ref_cmp);
    }
    return x;
}

/* Leaving every context opened at `depth` or deeper. Right after a move to a
 * first child there is none (each context is opened at its node's depth and
 * the parent's step closed the deeper ones), so the step calls it at every
 * node. */
static void sx_step_leave(struct sx_walk *x, uint32_t depth) {
    sx_leave(x, depth);
}

static bool sx_step_visit(struct sx_walk *x, TSNode n, uint32_t depth, bool *failed) {
    bool descend = sx_visit(x, n, depth);
    *failed = x->failed;
    return descend;
}

/* The templates still open at the end of the file: no generic leave before
 * it, so what they emit keeps the parse errors still open around the walk's
 * last node. */
static void sx_end(struct sx_walk *x) {
    sx_leave(x, 0);
    if (x->kids_made) {
        ts_tree_cursor_delete(&x->kids);
    }
}

/* ── Dart ──────────────────────────────────────────────────────────────
 *
 * A library's names are its top-level declarations, those of its parts and
 * what its directives import. All of them stand at the top level of a file,
 * so the facts come from the root's children (and, for a class, from its
 * body's) and not from a walk. */

static const char *SD_VARIABLES[] = {"initialized_identifier_list", "static_final_declaration_list",
                                     "identifier_list", NULL};
static const char *SD_CONSTRUCTORS[] = {"constructor_signature", "constant_constructor_signature",
                                        "factory_constructor_signature",
                                        "redirecting_factory_constructor_signature", NULL};
static const char *SD_CLASSES[] = {"class_definition",           "mixin_declaration",
                                   "enum_declaration",           "extension_declaration",
                                   "extension_type_declaration", NULL};
static const char *SD_BODIES[] = {"class_body", "enum_body", "extension_body", NULL};
static const char *SD_FUNCTIONS[] = {"function_signature", "getter_signature", NULL};
/* The kinds that bind the identifiers right below them: the one in the field
 * `name` where there is one. */
static const char *SD_BINDERS[] = {"formal_parameter",
                                   "constructor_param",
                                   "super_formal_parameter",
                                   "for_loop_parts",
                                   "initialized_variable_definition",
                                   "initialized_identifier",
                                   "variable_pattern",
                                   "constant_pattern",
                                   "catch_parameters",
                                   "function_signature",
                                   NULL};

static bool sd_is(TSNode n, const char *kind) {
    return strcmp(ts_node_type(n), kind) == 0;
}

/* The children of `n`, tokens included, read in one pass. */
static const TSNode *sd_children(sc_walk_t *w, TSNode n, uint32_t *count) {
    uint32_t c = ts_node_child_count(n);
    TSNode *v = c ? cbm_arena_alloc(w->ctx->arena, c * sizeof(*v)) : NULL;
    w->failed = w->failed || (c && !v);
    *count = 0;
    TSTreeCursor cur = ts_tree_cursor_new(n);
    for (bool more = v && ts_tree_cursor_goto_first_child(&cur); more && *count < c;
         more = ts_tree_cursor_goto_next_sibling(&cur)) {
        v[(*count)++] = ts_tree_cursor_current_node(&cur);
    }
    ts_tree_cursor_delete(&cur);
    w->visited += *count;
    return v;
}

/* The text of the plain string literal in a `uri` node (no raw string, no
 * escape, no interpolation, no adjacent strings), or NULL. */
static const char *sd_uri(const sc_walk_t *w, TSNode uri) {
    TSNode lit = ts_node_is_null(uri) ? uri : cbm_find_child_by_kind(uri, "string_literal");
    if (ts_node_is_null(lit)) {
        return NULL;
    }
    const char *s = w->ctx->source + ts_node_start_byte(lit);
    size_t n = ts_node_end_byte(lit) - ts_node_start_byte(lit);
    if (n <= PAIR_LEN || (s[0] != '\'' && s[0] != '"') || s[n - SKIP_ONE] != s[0] ||
        memchr(s + SKIP_ONE, s[0], n - PAIR_LEN) || memchr(s, '\\', n) || memchr(s, '$', n)) {
        return NULL;
    }
    return cbm_arena_strndup(w->ctx->arena, s + SKIP_ONE, n - PAIR_LEN);
}

/* An import or export: its INCLUDE event, with its prefix and combinators in
 * the form cbm.h gives. */
static void sd_include(sc_walk_t *w, TSNode n) {
    TSNode lib = cbm_find_child_by_kind(n, "library_import");
    bool exports = ts_node_is_null(lib);
    TSNode spec = exports ? cbm_find_child_by_kind(n, "library_export")
                          : cbm_find_child_by_kind(lib, "import_specification");
    uint32_t at = ts_node_start_byte(n);
    int k = sc_lower_bound(w->imps, w->nimps, at, &w->steps);
    if (ts_node_is_null(spec) || k >= w->nimps || w->imps[k].key != at) {
        return;
    }
    /* `'a.dart' if (dart.library.io) 'b.dart'` has a second child: which
     * file it names is not read */
    TSNode uri = cbm_find_child_by_kind(spec, "configurable_uri");
    bool read = ts_node_is_null(uri) || ts_node_named_child_count(uri) == SKIP_ONE;
    uri = cbm_find_child_by_kind(ts_node_is_null(uri) ? spec : uri, "uri");
    read = read && sd_uri(w, uri) != NULL;
    /* in the source a byte at least follows each name and each operator */
    char *filter = cbm_arena_alloc(w->ctx->arena, ts_node_end_byte(n) - at + PAIR_LEN);
    size_t used = 0;
    uint32_t c;
    const TSNode *part = sd_children(w, spec, &c);
    for (uint32_t i = 0; filter && i < c; i++) {
        uint32_t names = SKIP_ONE;
        bool prefix = sd_is(part[i], "identifier");
        const TSNode *word = &part[i];
        if (!prefix) {
            word = sd_is(part[i], "combinator") ? sd_children(w, part[i], &names) : NULL;
        }
        for (uint32_t j = 0; word && j < names; j++) {
            if (sd_is(word[j], "show") || sd_is(word[j], "hide")) {
                filter[used++] = sd_is(word[j], "show") ? '+' : '-';
            } else if (sd_is(word[j], "identifier")) {
                size_t len = ts_node_end_byte(word[j]) - ts_node_start_byte(word[j]);
                memcpy(filter + used, w->ctx->source + ts_node_start_byte(word[j]), len);
                used += len;
                if (!prefix) {
                    filter[used++] = ',';
                }
            }
        }
    }
    if (!filter) {
        w->failed = true;
        return;
    }
    filter[used] = '\0';
    sc_emit(w, CBM_SCOPE_INCLUDE, used ? filter : NULL, NULL, w->imps[k].index, ts_node_end_byte(n),
            (uint8_t)((exports ? CBM_SCOPE_REEXPORT : 0) | (read ? 0 : CBM_SCOPE_CONDITIONAL)));
}

/* A top-level declaration's name: DEF with its definition, ASSIGN without. */
static void sd_declare(sc_walk_t *w, TSNode decl, TSNode name, uint8_t flags) {
    const char *text = sc_text(w, name);
    if (text) {
        int d = sc_find_def(w, ts_node_start_point(decl).row + TS_LINE_OFFSET, text, NULL);
        sc_emit(w, d >= 0 ? CBM_SCOPE_DEF : CBM_SCOPE_ASSIGN, text, NULL, d, ts_node_end_byte(decl),
                flags);
    }
}

/* `name` means a member or a local in all of `range`. */
static void sd_shadow(sc_walk_t *w, TSNode name, TSNode range) {
    const char *text = sc_text(w, name);
    if (text) {
        sc_emit(w, CBM_SCOPE_SHADOW, text, NULL, (int32_t)ts_node_start_byte(range),
                ts_node_end_byte(range), 0);
    }
}

/* The names bound anywhere in `code`, a top-level or class-level declaration:
 * the walk opens no scope for a parameter of an initialiser list or a variable
 * of a collection there (extract_usages.c), so each hides its name in all of
 * `range`. */
static void sd_bindings(sc_walk_t *w, TSNode code, TSNode range) {
    TSTreeCursor cur = ts_tree_cursor_new(code);
    for (bool more = true; more;) {
        TSNode n = ts_tree_cursor_current_node(&cur);
        w->visited++;
        if (cbm_kind_in_set(n, SD_BINDERS)) {
            TSNode name = ts_node_child_by_field_name(n, TS_FIELD("name"));
            uint32_t c = SKIP_ONE;
            const TSNode *bound = ts_node_is_null(name) ? sd_children(w, n, &c) : &name;
            for (uint32_t i = 0; i < c; i++) {
                if (sd_is(bound[i], "identifier")) {
                    sd_shadow(w, bound[i], range);
                }
            }
        }
        more = ts_tree_cursor_goto_first_child(&cur) || ts_tree_cursor_goto_next_sibling(&cur);
        while (!more && ts_tree_cursor_goto_parent(&cur)) {
            more = ts_tree_cursor_goto_next_sibling(&cur);
        }
    }
    ts_tree_cursor_delete(&cur);
}

/* The declarators of a variable list: members of `body`, or top-level
 * declarations when it is NULL. */
static void sd_variables(sc_walk_t *w, TSNode list, const TSNode *body) {
    uint32_t c;
    const TSNode *one = sd_children(w, list, &c);
    for (uint32_t i = 0; i < c; i++) {
        uint32_t parts;
        const TSNode *part = sd_children(w, one[i], &parts);
        bool bare = sd_is(one[i], "identifier");
        if (!bare && (parts == 0 || !sd_is(part[0], "identifier"))) {
            continue; /* a comma */
        }
        TSNode id = bare ? one[i] : part[0];
        if (body) {
            sd_shadow(w, id, *body);
        } else {
            sd_declare(w, one[i], id, 0);
        }
        for (uint32_t j = SKIP_ONE; j < parts; j++) {
            sd_bindings(w, part[j], part[j]); /* its initialiser */
        }
    }
}

/* One member of the class `cls` (NULL: it has no name) with the body `body`. */
static void sd_member(sc_walk_t *w, TSNode member, const char *cls, TSNode body) {
    if (sd_is(member, "function_body")) {
        return; /* of the signature before it: the unified walk models its scopes */
    }
    uint32_t end = ts_node_end_byte(member);
    bool is_static = false;
    uint32_t c;
    const TSNode *part = sd_children(w, member, &c);
    for (uint32_t i = 0; i < c; i++) {
        if (sd_is(part[i], "static")) {
            is_static = true;
        } else if (sd_is(part[i], "identifier")) {
            sd_shadow(w, part[i], body); /* an enum's value, `external int x;` */
        } else if (cbm_kind_in_set(part[i], SD_VARIABLES)) {
            sd_variables(w, part[i], &body);
        } else if (cbm_kind_in_set(part[i], SD_FUNCTIONS)) {
            TSNode name = ts_node_child_by_field_name(part[i], TS_FIELD("name"));
            sd_shadow(w, name, body);
            if (is_static && cls && sd_is(part[i], "function_signature")) {
                sc_emit(w, CBM_SCOPE_MEMBER, sc_text(w, name), cls, -1, end, CBM_SCOPE_STATIC);
            } else if (!cls && sd_is(body, "extension_body") && sc_text(w, name)) {
                sc_emit(w, CBM_SCOPE_MEMBER, sc_text(w, name), "extension", -1, end, 0);
            }
        } else if (cbm_kind_in_set(part[i], SD_CONSTRUCTORS)) {
            TSNode owner = cbm_find_child_by_kind(part[i], "identifier");
            TSNode name = ts_node_is_null(owner) ? owner : ts_node_next_named_sibling(owner);
            if (cls && !ts_node_is_null(name) && sd_is(name, "identifier")) {
                sc_emit(w, CBM_SCOPE_MEMBER, sc_text(w, name), cls, -1, end, 0);
            }
            sd_bindings(w, member, member);
        }
    }
}

static void sd_class(sc_walk_t *w, TSNode n) {
    TSNode name = ts_node_child_by_field_name(n, TS_FIELD("name"));
    if (ts_node_is_null(name)) {
        name = cbm_dart_mixin_name(CBM_LANG_DART, n);
    }
    if (ts_node_is_null(name)) { /* `class C = A with M;` */
        TSNode application = cbm_find_child_by_kind(n, "mixin_application_class");
        name = ts_node_is_null(application) ? application
                                            : cbm_find_child_by_kind(application, "identifier");
    }
    const char *cls = sc_text(w, name);
    TSNode field = cbm_find_child_by_kind(n, "representation_declaration");
    uint32_t c;
    const TSNode *part = sd_children(w, n, &c);
    for (uint32_t i = 0; i < c; i++) {
        if (!cbm_kind_in_set(part[i], SD_BODIES)) {
            continue;
        }
        if (!ts_node_is_null(field)) { /* `extension type T(int field)` */
            sd_shadow(w, ts_node_child_by_field_name(field, TS_FIELD("name")), part[i]);
        }
        uint32_t members;
        const TSNode *member = sd_children(w, part[i], &members);
        for (uint32_t j = 0; j < members; j++) {
            sd_member(w, member[j], cls, part[i]);
        }
    }
    if (cls) { /* an extension is no class: its name alone calls nothing */
        sd_declare(w, n, name, sd_is(n, "extension_declaration") ? CBM_SCOPE_TYPE : 0);
    }
}

/* `library;`: the grammar wants a name and inserts an empty one, an error that
 * touches nothing else. */
static bool sd_unnamed_library(TSNode n) {
    TSNode names = sd_is(n, "library_name") ? cbm_find_child_by_kind(n, "dotted_identifier_list")
                                            : (TSNode){0};
    return !ts_node_is_null(names) && ts_node_start_byte(names) == ts_node_end_byte(names);
}

/* The file's facts: directives and declarations, in source order. */
static void sd_facts(sc_walk_t *w) {
    bool broken = false;
    uint32_t c;
    const TSNode *top = sd_children(w, w->ctx->root, &c);
    for (uint32_t i = 0; i < c; i++) {
        TSNode n = top[i];
        broken = broken || (ts_node_has_error(n) && !sd_unnamed_library(n));
        if (sd_is(n, "import_or_export")) {
            sd_include(w, n);
        } else if (sd_is(n, "part_directive") || sd_is(n, "part_of_directive")) {
            sc_emit(w, sd_is(n, "part_directive") ? CBM_SCOPE_PART : CBM_SCOPE_PART_OF,
                    sd_uri(w, cbm_find_child_by_kind(n, "uri")), NULL, -1, ts_node_end_byte(n), 0);
        } else if (cbm_kind_in_set(n, SD_CLASSES)) {
            sd_class(w, n);
        } else if (sd_is(n, "type_alias")) {
            sd_declare(w, n, cbm_dart_type_alias_name(CBM_LANG_DART, n), CBM_SCOPE_TYPE);
        } else if (cbm_kind_in_set(n, SD_FUNCTIONS)) {
            sd_declare(w, n, ts_node_child_by_field_name(n, TS_FIELD("name")), 0);
        } else if (cbm_kind_in_set(n, SD_VARIABLES)) {
            sd_variables(w, n, NULL);
        } else if (sd_is(n, "setter_signature") && i + SKIP_ONE < c &&
                   sd_is(top[i + SKIP_ONE], "function_body")) {
            sd_bindings(w, n, top[i + SKIP_ONE]); /* its body: the walk opens no scope for it */
        }
    }
    if (broken || w->failed) {
        sc_emit(w, CBM_SCOPE_OPAQUE, NULL, NULL, -1, ts_node_end_byte(w->ctx->root), 0);
    }
    atomic_fetch_add_explicit(&g_scope_nodes_visited, w->visited + w->steps, memory_order_relaxed);
}

/* The walk of one file, before its first step: NULL for a language without a
 * row, and when memory ran out (no events then). Lives in the file's arena. */
CBMScopeWalk *cbm_scope_begin(CBMExtractCtx *ctx) {
    bool scala = ctx && ctx->language == CBM_LANG_SCALA;
    bool dart = ctx && ctx->language == CBM_LANG_DART;
    const sc_lang_t *lang = ctx ? sc_lang(ctx->language) : NULL;
    if ((!lang && !scala && !dart) || ts_node_is_null(ctx->root)) {
        return NULL;
    }
    sc_walk_t *w = cbm_arena_alloc(ctx->arena, sizeof(*w));
    if (!w) {
        return NULL;
    }
    *w = (sc_walk_t){.ctx = ctx, .lang = lang, .pkg = ""};
    if (lang && lang->package_kind) {
        w->pkg = sc_package(w, ctx->root);
    }
    if (lang && lang->service_kind &&
        !sc_names_of(w, ctx->root, lang->service_kind, &w->svcs, &w->nsvcs)) {
        return NULL;
    }
    const CBMDefArray *defs = &ctx->result->defs;
    /* the definitions by start line: read by the rules' lookup (sc_find_def)
     * only; Scala has no rules and its walk keeps its own index (sx_begin) */
    if ((lang || dart) && defs->count > 0) {
        w->defs = cbm_arena_alloc(ctx->arena, (size_t)defs->count * sizeof(*w->defs));
        if (!w->defs) {
            return NULL;
        }
        for (int i = 0; i < defs->count; i++) {
            w->defs[w->ndefs++] = (sc_ref_t){defs->items[i].start_line, i};
        }
        qsort(w->defs, (size_t)w->ndefs, sizeof(*w->defs), sc_ref_cmp);
    }
    const CBMImportArray *imps = &ctx->result->imports;
    if (imps->count > 0) {
        w->imps = cbm_arena_alloc(ctx->arena, (size_t)imps->count * sizeof(*w->imps));
        if (!w->imps) {
            return NULL;
        }
        for (int i = 0; i < imps->count; i++) {
            if (imps->items[i].module_path) {
                w->imps[w->nimps++] = (sc_ref_t){imps->items[i].start_byte, i};
            }
        }
        qsort(w->imps, (size_t)w->nimps, sizeof(*w->imps), sc_ref_cmp);
    }
    if (dart) {
        sd_facts(w); /* top-level and class-level code: no walk follows */
        return NULL;
    }
    if (scala && !(w->sx = sx_begin(w))) {
        return NULL;
    }
    return w;
}

/* After the last step, also when memory ran out during the walk. */
void cbm_scope_end(CBMScopeWalk *w) {
    if (!w) {
        return;
    }
    CBMExtractCtx *ctx = w->ctx;
    if (w->sx) {
        sx_end(w->sx);
    }
    if (ts_node_has_error(ctx->root)) {
        /* a tree with an error the walk may not meet as an ERROR node (a
         * MISSING token the parser inserted): the compiler rejects the file,
         * so nothing in it is proven */
        sc_emit(w, CBM_SCOPE_OPAQUE, NULL, NULL, -1, ts_node_end_byte(ctx->root), 0);
    }
    atomic_fetch_add_explicit(&g_scope_nodes_visited, w->visited + w->steps, memory_order_relaxed);
    CBMScopeEventArray *ev = &ctx->result->scope;
#ifdef CBM_ENABLE_TEST_SEAMS
    /* CBM_TEST_SCOPE_UNSORTED: the events stay in the order the walk emitted
     * them (tests compare two routes before the sort as well as after it). */
    const char *unsorted = getenv("CBM_TEST_SCOPE_UNSORTED");
    if (unsorted && unsorted[0]) {
        return;
    }
#endif
    if (ev->count > SKIP_ONE) {
        qsort(ev->items, (size_t)ev->count, sizeof(*ev->items), sc_event_cmp);
    }
}
