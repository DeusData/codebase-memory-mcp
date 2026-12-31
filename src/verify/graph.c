/* V1 graph binding. Claims concern only one edge kind of the stored graph.
 * No confidence threshold, query paging, path depth, or test-file filter is
 * allowed to remove a counterexample from the checker input. */
#include "verify/graph.h"
#include "verify/api.h"
#include "verify/graph_internal.h"

#include "foundation/sha256.h"
#include "foundation/json_writer.h"
#include <sqlite3.h>
#include <yyjson/yyjson.h>

#include "foundation/mem_core.h"
#include <stdio.h>
#include <string.h>

enum {
    MAX_SELECTORS = 32,
    QN_BYTES = 8192,
    POOL_BYTES = 64 * 1024 * 1024,
    PATH_PREVIEW = 64,
    BINDING_BYTES = CBM_SHA256_HEX_LEN + 1
};

typedef struct {
    const char *rule, *type, *from, *to, *via, *scope, *certificate, *expected_generation;
} graph_args;

typedef struct {
    const char *text;
    size_t len;
    hv_role role;
    bool prefix;
    uint32_t raw_matches, retained;
} selector;

typedef struct {
    yyjson_doc *doc;
    selector selectors[MAX_SELECTORS];
    unsigned count, present;
    uint8_t *roles;
    uint32_t sources, targets, wrappers, excluded, removed_edges;
} scope_spec;

typedef struct {
    int64_t id;
    uint32_t name_offset;
} vertex;

/* What the index run recorded about its own completeness. Kinds beyond the
 * fixed list are counted in more. Absence of rows is not completeness. */
enum { COVERAGE_KINDS = 16, COVERAGE_NAME = 48 };
typedef struct {
    char kind[COVERAGE_NAME];
    int64_t files;
} coverage_gap;
typedef struct {
    char recording[COVERAGE_NAME];
    bool calls_complete, more;
    unsigned count;
    coverage_gap gaps[COVERAGE_KINDS];
} coverage_state;

typedef struct {
    hv_projection g;
    coverage_state coverage;
    graph_args args;
    scope_spec scope;
    hv_graph_work work;
    const char *project, *status, *reason;
    char generation[64];
    char binding[BINDING_BYTES];
    vertex *nodes;
    char *names;
    size_t names_len, names_cap;
    char *certificate;
    hv_graph_evidence evidence;
} graph_run;

/* The statement pins the same read snapshot for adjacent graph claims only.
 * Never key a cache by a generation counter alone. Direct inserts need not
 * advance it. The batch owns exactly one immutable set of rows. */
typedef struct hv_projection_data {
    sqlite3_stmt *anchor;
    char type[QN_BYTES + 1], project[QN_BYTES + 1], generation[64];
    uint32_t n, m;
    vertex *nodes;
    char *names;
    hv_arc *arcs;
    coverage_state coverage;
} projection_data;

bool hv_graph_release(hv_graph_batch *batch) {
    projection_data *p = batch ? batch->data : NULL;
    if (!p)
        return true;
    batch->data = NULL;
    bool ok = sqlite3_step(p->anchor) == SQLITE_DONE;
    ok = sqlite3_finalize(p->anchor) == SQLITE_OK && ok;
    cbm_free(CBM_MEM_CLASS_OTHER, p->nodes);
    cbm_free(CBM_MEM_CLASS_OTHER, p->names);
    cbm_free(CBM_MEM_CLASS_OTHER, p->arcs);
    cbm_free(CBM_MEM_CLASS_OTHER, p);
    return ok;
}

static bool fail(graph_run *r, const char *status, const char *reason) {
    r->status = status;
    r->reason = reason;
    return false;
}

static bool unavailable(graph_run *r) {
    return fail(r, "unavailable", "Cannot read the complete graph projection");
}

/* Check duplicates before looking up any value. A decoded embedded NUL must
 * never shorten a name, rule or replay artifact passed to a C string API. */
static bool canonical_input(yyjson_val *root) {
    if (!yyjson_is_obj(root) || yyjson_obj_size(root) > 32)
        return false;
    size_t i, n;
    yyjson_val *key, *value;
    yyjson_obj_foreach(root, i, n, key, value) {
        const char *s = yyjson_get_str(key);
        if (!s || strlen(s) != yyjson_get_len(key) || yyjson_obj_get(root, s) != value)
            return false;
        if (yyjson_is_str(value) && yyjson_get_len(value) != strlen(yyjson_get_str(value)))
            return false;
    }
    return true;
}

/* A selector is an exact qualified name or a strict dotted descendant
 * prefix. Preserve the final dot in the comparison to keep ui.* disjoint
 * from both ui and ui2. No general globbing or unbounded regular expressions. */
static bool append_selector(scope_spec *s, yyjson_val *item, hv_role role) {
    const char *name = yyjson_get_str(item);
    size_t n = yyjson_get_len(item);
    if (!name || !n || n > QN_BYTES || strlen(name) != n || s->count == MAX_SELECTORS)
        return false;
    const char *star = strchr(name, '*');
    if (star && (n < 3 || star != name + n - 1 || name[n - 2] != '.' || name[n - 3] == '.'))
        return false;
    if ((unsigned char)name[0] <= ' ' || (unsigned char)name[n - 1] <= ' ')
        return false;
    for (size_t i = 0; i < n; i++)
        if ((unsigned char)name[i] < ' ' || name[i] == 127)
            return false;
    s->selectors[s->count++] =
        (selector){.text = name, .len = n - (star != NULL), .prefix = star != NULL, .role = role};
    return true;
}

static bool load_selectors(scope_spec *s, yyjson_val *obj, const char *key, hv_role role) {
    yyjson_val *array = yyjson_obj_get(obj, key);
    if (!array)
        return true;
    if (!yyjson_arr_size(array) || yyjson_arr_size(array) > MAX_SELECTORS - s->count)
        return false;
    for (size_t i = 0; i < yyjson_arr_size(array); i++)
        if (!append_selector(s, yyjson_arr_get(array, i), role))
            return false;
    s->present |= role;
    return true;
}

static bool scoped_rule(graph_run *r) {
    const graph_args *a = &r->args;
    if (a->from || a->to || a->via)
        return false;
    scope_spec *s = &r->scope;
    s->doc = yyjson_read(a->scope, strlen(a->scope), 0);
    yyjson_val *o = yyjson_doc_get_root(s->doc);
    if (!canonical_input(o) || !yyjson_obj_size(o) || yyjson_obj_size(o) > 4)
        return false;
    const char *keys[] = {"from", "to", "via", "exclude"};
    const hv_role roles[] = {HV_FROM, HV_TO, HV_THROUGH, HV_EXCLUDE};
    size_t expected = 0;
    for (size_t i = 0; i < 4; i++) {
        if (!load_selectors(s, o, keys[i], roles[i]))
            return false;
        if (s->present & roles[i])
            expected++;
    }
    if (expected != yyjson_obj_size(o))
        return false;
    unsigned required = s->present & ~HV_EXCLUDE;
    if (!strcmp(a->rule, "no_path") && required == (HV_FROM | HV_TO))
        r->g.rule = HV_NO_PATH;
    else if (!strcmp(a->rule, "via") && required == (HV_FROM | HV_TO | HV_THROUGH))
        r->g.rule = HV_VIA;
    else if (!strcmp(a->rule, "direct") && required == (HV_TO | HV_THROUGH))
        r->g.rule = HV_DIRECT;
    else if (!strcmp(a->rule, "acyclic") && !required)
        r->g.rule = HV_ACYCLIC;
    else
        return false;
    return true;
}

static bool select_rule(graph_run *r) {
    graph_args a = r->args;
    if (!a.type || !*a.type || strlen(a.type) > 128 || !a.rule)
        return false;
    if (a.scope)
        return scoped_rule(r);
    if (strcmp(a.rule, "acyclic") == 0) {
        r->g.rule = HV_ACYCLIC;
        return !a.from && !a.to && !a.via;
    }
    if (!a.to)
        return false;
    if (strcmp(a.rule, "direct") == 0) {
        r->g.rule = HV_DIRECT;
        return !a.from && a.via;
    }
    if (!a.from)
        return false;
    if (strcmp(a.rule, "via") == 0) {
        r->g.rule = HV_VIA;
        return a.via && strcmp(a.via, a.from) != 0 && strcmp(a.via, a.to) != 0;
    }
    r->g.rule = HV_NO_PATH;
    return !a.via && strcmp(a.rule, "no_path") == 0;
}

static bool parse(graph_run *r, yyjson_val *root) {
    if (!canonical_input(root))
        return false;
    graph_args *a = &r->args;
    const char *action = NULL, *project = NULL, *format = NULL;
    const char *keys[] = {"rule",
                          "edge_type",
                          "from",
                          "to",
                          "via",
                          "scope",
                          "certificate",
                          "action",
                          "project",
                          "format",
                          "expected_generation"};
    const char **fields[] = {&a->rule,
                             &a->type,
                             &a->from,
                             &a->to,
                             &a->via,
                             &a->scope,
                             &a->certificate,
                             &action,
                             &project,
                             &format,
                             &a->expected_generation};
    size_t seen = 0;
    for (size_t i = 0; i < sizeof(keys) / sizeof(*keys); i++) {
        yyjson_val *v = yyjson_obj_get(root, keys[i]);
        if (!v)
            continue;
        const char *s = yyjson_get_str(v);
        size_t max = fields[i] == &a->certificate ? HV_PUBLIC_CERT_BYTES : QN_BYTES;
        if (!s || !*s || strlen(s) > max)
            return false;
        *fields[i] = s;
        seen++;
    }
    if (seen != yyjson_obj_size(root) || (format && strcmp(format, "json")))
        return false;
    if (a->certificate ? (!action || strcmp(action, "replay"))
                       : (action && strcmp(action, "check")))
        return false;
    return select_rule(r);
}

/* Length-framed, fixed-endian binding of the exact claim and the complete
 * selected topology. Changing an edge invalidates replay even if a fixture
 * built by direct store inserts did not advance its generation counter. */
static void add_u32(cbm_sha256_ctx *ctx, uint32_t x) {
    uint8_t bytes[] = {(uint8_t)(x >> 24), (uint8_t)(x >> 16), (uint8_t)(x >> 8), (uint8_t)x};
    cbm_sha256_update(ctx, bytes, sizeof(bytes));
}

static void add_text(cbm_sha256_ctx *ctx, const char *s) {
    size_t len = s ? strlen(s) : 0;
    add_u32(ctx, (uint32_t)len);
    if (len)
        cbm_sha256_update(ctx, s, len);
}

static const char *node_name(const graph_run *r, uint32_t i) {
    return r->names + r->nodes[i].name_offset;
}

static void bind_projection(graph_run *r) {
    cbm_sha256_ctx ctx;
    cbm_sha256_init(&ctx);
    const char *parts[] = {r->args.scope ? "CBM graph proof 2" : "CBM graph proof 1",
                           r->project,
                           r->generation,
                           r->args.rule,
                           r->args.type,
                           r->args.from,
                           r->args.to,
                           r->args.via};
    for (size_t i = 0; i < sizeof(parts) / sizeof(*parts); i++)
        add_text(&ctx, parts[i]);
    if (r->args.scope)
        add_text(&ctx, r->args.scope);
    add_u32(&ctx, r->g.n);
    for (uint32_t i = 0; i < r->g.n; i++)
        add_text(&ctx, node_name(r, i));
    add_u32(&ctx, r->g.m);
    for (uint32_t i = 0; i < r->g.m; i++) {
        add_u32(&ctx, r->g.arcs[i].src);
        add_u32(&ctx, r->g.arcs[i].dst);
    }
    uint8_t digest[CBM_SHA256_DIGEST_LEN];
    cbm_sha256_final(&ctx, digest);
    for (size_t i = 0; i < sizeof(digest); i++) {
        r->binding[2 * i] = "0123456789abcdef"[digest[i] >> 4];
        r->binding[2 * i + 1] = "0123456789abcdef"[digest[i] & 15];
    }
}

/* Each vertex is tested against a fixed maximum of 32 selectors. Resolve
 * over the frozen names, without a store lookup for each match. Reject
 * overlapping selectors within each role. An exclusion may narrow a broad
 * selector, but it may never remove the last match of any selector. */
static bool assign_roles(graph_run *r, uint32_t v) {
    scope_spec *s = &r->scope;
    const char *name = node_name(r, v);
    size_t len = strlen(name);
    uint8_t flags = 0;
    uint32_t matched = 0;
    for (unsigned i = 0; i < s->count; i++) {
        selector *q = &s->selectors[i];
        r->work.selector_checks++;
        if ((q->prefix ? len <= q->len : len != q->len) || memcmp(name, q->text, q->len))
            continue;
        if ((flags & q->role) || (!q->prefix && q->raw_matches))
            return fail(r, "input_error", "Duplicate or overlapping graph selectors");
        flags |= q->role;
        q->raw_matches++;
        matched |= 1u << i;
    }
    if ((flags & HV_THROUGH) && (flags & (HV_FROM | HV_TO)))
        return fail(r, "input_error",
                    "Allowed callers and wrappers must be distinct from endpoints");
    bool excluded = (flags & HV_EXCLUDE) != 0;
    for (unsigned i = 0; i < s->count; i++) {
        selector *q = &s->selectors[i];
        if ((matched & (1u << i)) && (!excluded || q->role == HV_EXCLUDE))
            q->retained++;
    }
    s->roles[v] = excluded ? HV_EXCLUDE : flags;
    if (excluded)
        s->excluded++;
    else {
        if (flags & HV_FROM)
            s->sources++;
        if (flags & HV_TO)
            s->targets++;
        if (flags & HV_THROUGH)
            s->wrappers++;
    }
    return true;
}

/* Commit the entire topology to the binding before removing excluded
 * vertices' incident edges. Retain the original dense indices. Filtering
 * preserves the order of the surviving arcs, so producer and replay agree
 * on witness edge numbers. */
static bool apply_scope(graph_run *r) {
    scope_spec *s = &r->scope;
    s->roles = cbm_calloc(CBM_MEM_CLASS_OTHER, r->g.n);
    if (!s->roles)
        return unavailable(r);
    r->g.roles = s->roles;
    for (uint32_t i = 0; i < r->g.n; i++)
        if (!assign_roles(r, i))
            return false;
    for (unsigned i = 0; i < s->count; i++)
        if (!s->selectors[i].retained)
            return fail(r, "unavailable", "A graph selector is absent or entirely excluded");
    uint32_t retained = 0, covered = 0;
    enum { HAS_CALLER = 16 };
    for (uint32_t i = 0; i < r->g.m; i++) {
        hv_arc e = r->g.arcs[i];
        if ((s->roles[e.src] | s->roles[e.dst]) & HV_EXCLUDE)
            continue;
        if ((s->roles[e.dst] & HV_TO) && !(s->roles[e.dst] & HAS_CALLER)) {
            s->roles[e.dst] |= HAS_CALLER;
            covered++;
        }
        r->g.arcs[retained++] = e;
    }
    s->removed_edges = r->g.m - retained;
    r->g.m = retained;
    if (!retained)
        return fail(r, "unavailable", "Empty selected edge set after exclusions");
    if (r->g.rule == HV_DIRECT && covered != s->targets)
        return fail(r, "unavailable", "Every target needs a represented incoming edge");
    return true;
}

static bool save_node(graph_run *r, uint32_t i, sqlite3_stmt *st) {
    if (sqlite3_column_type(st, 0) != SQLITE_INTEGER || sqlite3_column_type(st, 1) != SQLITE_TEXT)
        return unavailable(r);
    int64_t id = sqlite3_column_int64(st, 0);
    const char *name = (const char *)sqlite3_column_text(st, 1);
    size_t len = (size_t)sqlite3_column_bytes(st, 1);
    if (!name || !len || (i && id <= r->nodes[i - 1].id))
        return unavailable(r);
    if (len > QN_BYTES || len + 1 > POOL_BYTES - r->names_len)
        return fail(r, "budget_exhausted", "Graph name storage limit exceeded");
    if (memchr(name, 0, len))
        return unavailable(r);
    if (r->names_len + len + 1 > r->names_cap) {
        size_t cap = r->names_cap ? r->names_cap * 2 : 16384;
        char *pool = cbm_realloc(CBM_MEM_CLASS_OTHER, r->names, cap);
        if (!pool)
            return unavailable(r);
        r->names = pool;
        r->names_cap = cap;
    }
    r->nodes[i] = (vertex){id, (uint32_t)r->names_len};
    memcpy(r->names + r->names_len, name, len + 1);
    r->names_len += len + 1;
    return true;
}

static bool resolve_target(graph_run *r, uint32_t i) {
    const char *name = node_name(r, i);
    const char *targets[] = {r->args.from, r->args.to, r->args.via};
    uint32_t *indices[] = {&r->g.from, &r->g.to, &r->g.via};
    for (int j = 0; j < 3; j++) {
        if (targets[j] && !strcmp(name, targets[j])) {
            if (*indices[j] < r->g.n)
                return unavailable(r);
            *indices[j] = i;
        }
    }
    return true;
}

static uint32_t dense_id(const graph_run *r, int64_t id) {
    uint32_t lo = 0, hi = r->g.n;
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (id == r->nodes[mid].id)
            return mid;
        if (id < r->nodes[mid].id)
            hi = mid;
        else
            lo = mid + 1;
    }
    return UINT32_MAX;
}

static bool save_edge(graph_run *r, uint32_t i, sqlite3_stmt *st) {
    if (sqlite3_column_type(st, 0) != SQLITE_INTEGER ||
        sqlite3_column_type(st, 1) != SQLITE_INTEGER)
        return unavailable(r);
    uint32_t src = dense_id(r, sqlite3_column_int64(st, 0));
    uint32_t dst = dense_id(r, sqlite3_column_int64(st, 1));
    if (src >= r->g.n || dst >= r->g.n || (i && src < r->g.arcs[i - 1].src))
        return unavailable(r);
    r->g.arcs[i] = (hv_arc){src, dst};
    return true;
}

static bool prepare(sqlite3 *db, graph_run *r, const char *sql, sqlite3_stmt **out) {
    return sqlite3_prepare_v2(db, sql, -1, out, NULL) == SQLITE_OK &&
           sqlite3_bind_text(*out, 1, r->project, -1, SQLITE_TRANSIENT) == SQLITE_OK &&
           (sqlite3_bind_parameter_count(*out) < 2 ||
            sqlite3_bind_text(*out, 2, r->args.type, -1, SQLITE_TRANSIENT) == SQLITE_OK);
}

static bool read_rows(sqlite3 *db, graph_run *r, bool edges) {
    const char *sql = edges
                          ? "SELECT source_id,target_id FROM main.edges "
                            "WHERE project=?1 AND type=?2 ORDER BY source_id,target_id"
                          : "SELECT id,qualified_name FROM main.nodes WHERE project=?1 ORDER BY id";
    sqlite3_stmt *st = NULL;
    uint32_t count = edges ? r->g.m : r->g.n;
    bool ok = prepare(db, r, sql, &st);
    for (uint32_t i = 0; ok && i < count; i++) {
        ok = sqlite3_step(st) == SQLITE_ROW && (edges ? save_edge(r, i, st) : save_node(r, i, st));
    }
    ok = ok && sqlite3_step(st) == SQLITE_DONE;
    if (sqlite3_finalize(st) != SQLITE_OK || !ok) {
        if (!r->status)
            unavailable(r);
        return false;
    }
    return true;
}

static bool read_projection(sqlite3 *db, graph_run *r, sqlite3_stmt *anchor) {
    r->g.n = (uint32_t)sqlite3_column_int64(anchor, 0);
    r->g.m = (uint32_t)sqlite3_column_int64(anchor, 1);
    if (r->g.n > HV_GRAPH_NODES || r->g.m > HV_GRAPH_EDGES)
        return fail(r, "budget_exhausted", "Graph exceeds the complete projection budget");
    if (!r->g.n || !r->g.m)
        return fail(r, "unavailable", "Empty graph or selected edge set");
    r->nodes = cbm_alloc(CBM_MEM_CLASS_OTHER, r->g.n * sizeof(*r->nodes));
    r->g.arcs = cbm_alloc(CBM_MEM_CLASS_OTHER, r->g.m * sizeof(*r->g.arcs));
    if (!r->nodes || !r->g.arcs)
        return unavailable(r);
    return read_rows(db, r, false) && read_rows(db, r, true);
}

/* Read under the same pinned snapshot as the edges. A store without coverage
 * tables leaves the state unavailable, which the response reports. */
static bool read_coverage(cbm_store_t *s, graph_run *r) {
    coverage_state *c = &r->coverage;
    snprintf(c->recording, sizeof(c->recording), "unavailable");
    cbm_coverage_meta_t meta = {0};
    int rc = cbm_store_coverage_meta_get(s, r->project, &meta);
    if (rc == CBM_STORE_OK && meta.recording_status) {
        snprintf(c->recording, sizeof(c->recording), "%s", meta.recording_status);
        c->calls_complete = meta.coverage_version >= CBM_UNRESOLVED_CALL_COVERAGE_VERSION &&
                            meta.unresolved_calls_complete;
    }
    cbm_store_coverage_meta_clear(&meta);
    sqlite3_stmt *st = NULL;
    if (!prepare(cbm_store_get_db(s), r,
                 "SELECT kind,count(DISTINCT rel_path) FROM main.index_coverage "
                 "WHERE project=?1 GROUP BY kind ORDER BY kind",
                 &st)) {
        sqlite3_finalize(st);
        snprintf(c->recording, sizeof(c->recording), "unavailable");
        return true;
    }
    int step;
    while ((step = sqlite3_step(st)) == SQLITE_ROW) {
        const char *kind = (const char *)sqlite3_column_text(st, 0);
        if (!kind || c->count == COVERAGE_KINDS || strlen(kind) >= COVERAGE_NAME) {
            c->more = true;
            continue;
        }
        snprintf(c->gaps[c->count].kind, COVERAGE_NAME, "%s", kind);
        c->gaps[c->count++].files = sqlite3_column_int64(st, 1);
    }
    return sqlite3_finalize(st) == SQLITE_OK && step == SQLITE_DONE;
}

static bool resolve_endpoints(graph_run *r) {
    r->g.from = r->g.to = r->g.via = UINT32_MAX;
    if (r->args.from || r->args.to || r->args.via)
        for (uint32_t i = 0; i < r->g.n; i++)
            if (!resolve_target(r, i))
                return false;
    if ((r->args.from && r->g.from >= r->g.n) || (r->args.to && r->g.to >= r->g.n) ||
        (r->args.via && r->g.via >= r->g.n))
        return fail(r, "unavailable", "Qualified name absent from this project");
    if (!r->args.scope && r->g.rule == HV_DIRECT) {
        for (uint32_t i = 0; i < r->g.m; i++)
            if (r->g.arcs[i].dst == r->g.to)
                return true;
        return fail(r, "unavailable", "No represented incoming edges to the target");
    }
    return true;
}

/* The count statement stays on SQLITE_ROW throughout all reads. This pins
 * one SQLite read snapshot without opening or closing a caller transaction.
 * Standalone checks release before search. In a batch, close on a change
 * of projection or before any non-graph operation. */
static bool snapshot(cbm_store_t *s, graph_run *r, hv_graph_batch *batch) {
    sqlite3 *db = s ? cbm_store_get_db(s) : NULL;
    if (!db || !sqlite3_get_autocommit(db))
        return unavailable(r);
    projection_data *p = batch ? batch->data : NULL;
    if (p && sqlite3_db_handle(p->anchor) == db && !strcmp(p->project, r->project) &&
        !strcmp(p->type, r->args.type)) {
        if (r->args.expected_generation && strcmp(p->generation, r->args.expected_generation))
            return fail(r, "stale", "Store generation changed since discovery");
        batch->reuses++;
        memcpy(r->generation, p->generation, sizeof(r->generation));
        r->nodes = p->nodes;
        r->names = p->names;
        r->g.n = p->n;
        r->g.m = p->m;
        r->g.arcs = p->arcs;
        r->coverage = p->coverage;
        return true;
    }
    if (!hv_graph_release(batch))
        return unavailable(r);
    const char *sql =
        "SELECT (SELECT count(*) FROM (SELECT 1 FROM main.nodes WHERE project=?1 LIMIT ?3)),"
        "(SELECT count(*) FROM (SELECT 1 FROM main.edges WHERE project=?1 AND type=?2 LIMIT ?4))";
    sqlite3_stmt *anchor = NULL;
    bool ok =
        prepare(db, r, sql, &anchor) &&
        sqlite3_bind_int(anchor, 3, HV_GRAPH_NODES + 1) == SQLITE_OK &&
        sqlite3_bind_int(anchor, 4, HV_GRAPH_EDGES + 1) == SQLITE_OK &&
        sqlite3_step(anchor) == SQLITE_ROW &&
        cbm_store_generation(s, r->generation, sizeof(r->generation)) == CBM_STORE_OK &&
        (!r->args.expected_generation || !strcmp(r->generation, r->args.expected_generation) ||
         fail(r, "stale", "Store generation changed since discovery")) &&
        read_projection(db, r, anchor) && read_coverage(s, r);
    if (ok && batch) {
        batch->loads++;
        p = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*p));
        if (p) {
            batch->data = p;
            p->anchor = anchor;
            memcpy(p->project, r->project, strlen(r->project) + 1);
            memcpy(p->type, r->args.type, strlen(r->args.type) + 1);
            memcpy(p->generation, r->generation, sizeof(p->generation));
            p->nodes = r->nodes;
            p->names = r->names;
            p->n = r->g.n;
            p->m = r->g.m;
            p->arcs = r->g.arcs;
            p->coverage = r->coverage;
            return true;
        }
    }
    ok = ok && sqlite3_step(anchor) == SQLITE_DONE;
    if (sqlite3_finalize(anchor) != SQLITE_OK || !ok) {
        if (!r->status)
            unavailable(r);
        return false;
    }
    return true;
}

static bool select_projection(graph_run *r, const projection_data *shared) {
    if (!resolve_endpoints(r))
        return false;
    bind_projection(r);
    if (!r->args.scope)
        return true;
    if (shared) {
        size_t bytes = (size_t)r->g.m * sizeof(hv_arc);
        hv_arc *private_arcs = cbm_alloc(CBM_MEM_CLASS_OTHER, bytes);
        if (!private_arcs)
            return unavailable(r);
        memcpy(private_arcs, shared->arcs, bytes);
        r->g.arcs = private_arcs;
    }
    return apply_scope(r);
}

/* The header binds replay to one claim and projection. Matching the header
 * alone never suffices; fresh and replayed payloads go through the same proof
 * checker. Search is unreachable when a caller supplies evidence. */
static bool verify(graph_run *r) {
    const char *replay = r->args.certificate;
    const char *version = r->args.scope ? "HG2." : "HG1.";
    enum { HEADER = 4 + CBM_SHA256_HEX_LEN + 1 };
    if (replay) {
        if (strlen(replay) <= HEADER || strncmp(replay, version, 4) || replay[HEADER - 1] != '.')
            return fail(r, "invalid_evidence", "Malformed graph certificate");
        if (memcmp(replay + 4, r->binding, CBM_SHA256_HEX_LEN))
            return fail(r, "stale", "Certificate binding differs from the graph or claim");
    }
    char *derived = NULL;
#ifndef CBM_VERIFY_REPLAY_ONLY
    if (!replay)
        derived = hv_graph_derive(&r->g);
#endif
    const char *payload = replay ? replay + HEADER : derived;
    if (r->work.no_connection)
        return fail(r, "unavailable", "No nonempty path connects the selected endpoints");
    if (!payload)
        return fail(r, "unavailable", "Cannot construct a graph certificate");
    size_t len = strlen(payload);
    if (len + HEADER > HV_PUBLIC_CERT_BYTES) {
        cbm_free(CBM_MEM_CLASS_OTHER, derived);
        return fail(r, "budget_exhausted", "Graph certificate exceeds the replay limit");
    }
    if (!hv_graph_recheck(&r->g, payload, &r->evidence)) {
        cbm_free(CBM_MEM_CLASS_OTHER, derived);
        return fail(r, replay ? "invalid_evidence" : "checker_error", "Graph proof rejected");
    }
    r->certificate = cbm_alloc(CBM_MEM_CLASS_OTHER, HEADER + len + 1);
    if (!r->certificate) {
        cbm_free(CBM_MEM_CLASS_OTHER, derived);
        return unavailable(r);
    }
    memcpy(r->certificate, version, 4);
    memcpy(r->certificate + 4, r->binding, CBM_SHA256_HEX_LEN);
    r->certificate[HEADER - 1] = '.';
    memcpy(r->certificate + HEADER, payload, len + 1);
    cbm_free(CBM_MEM_CLASS_OTHER, derived);
    return true;
}

static const char *explanation(const graph_run *r) {
    if (r->reason)
        return r->reason;
    bool refuted = r->evidence.path_len > 0;
    switch (r->g.rule) {
    case HV_ACYCLIC:
        return refuted ? "Directed cycle" : "Rank increases on every selected edge";
    case HV_NO_PATH:
        return refuted ? "Nonempty path to target" : "Closed set excludes the target";
    case HV_VIA:
        return refuted ? "Path bypasses via" : "Closed set excludes the target after removing via";
    case HV_DIRECT:
        return refuted ? "Unapproved direct caller" : "Every direct caller is approved";
    }
    return "Unknown rule";
}

static bool describe_scope(yyjson_mut_doc *d, yyjson_mut_val *o, const graph_run *r) {
    if (!r->args.scope)
        return true;
    const scope_spec *s = &r->scope;
    yyjson_mut_val *selectors = yyjson_val_mut_copy(d, yyjson_doc_get_root(s->doc));
    yyjson_mut_val *counts = yyjson_mut_obj_add_obj(d, o, "scope_counts");
    yyjson_mut_val *work = yyjson_mut_obj_add_obj(d, o, "work");
    return selectors && counts && work && yyjson_mut_obj_add_val(d, o, "selectors", selectors) &&
           yyjson_mut_obj_add_uint(d, counts, "from", s->sources) &&
           yyjson_mut_obj_add_uint(d, counts, "to", s->targets) &&
           yyjson_mut_obj_add_uint(d, counts, "via", s->wrappers) &&
           yyjson_mut_obj_add_uint(d, counts, "excluded_nodes", s->excluded) &&
           yyjson_mut_obj_add_uint(d, counts, "excluded_edges", s->removed_edges) &&
           yyjson_mut_obj_add_uint(d, work, "selector_checks", r->work.selector_checks) &&
           yyjson_mut_obj_add_uint(d, work, "projection_edges", r->g.m + s->removed_edges) &&
           yyjson_mut_obj_add_uint(d, work, "search_edge_visits", r->work.search_edges) &&
           yyjson_mut_obj_add_uint(d, work, "checker_edge_visits", r->work.checker_edges);
}

static bool describe_coverage(yyjson_mut_doc *d, yyjson_mut_val *o, const coverage_state *c) {
    yyjson_mut_val *v = yyjson_mut_obj_add_obj(d, o, "coverage");
    if (!v || !yyjson_mut_obj_add_str(d, v, "recording_status", c->recording) ||
        !yyjson_mut_obj_add_bool(d, v, "unresolved_calls_complete", c->calls_complete))
        return false;
    yyjson_mut_val *gaps = yyjson_mut_obj_add_obj(d, v, "files_with_gaps");
    for (unsigned i = 0; gaps && i < c->count; i++)
        if (!yyjson_mut_obj_add_int(d, gaps, c->gaps[i].kind, c->gaps[i].files))
            return false;
    return gaps && (!c->more || yyjson_mut_obj_add_bool(d, v, "more_kinds", true));
}

static bool describe(yyjson_mut_doc *doc, yyjson_mut_val *o, const graph_run *r) {
    graph_args a = r->args;
    if (!yyjson_mut_obj_add_str(doc, o, "project", r->project) ||
        !yyjson_mut_obj_add_str(doc, o, "rule", a.rule) ||
        !yyjson_mut_obj_add_str(doc, o, "edge_type", a.type) ||
        !yyjson_mut_obj_add_str(doc, o, "generation", r->generation) ||
        !yyjson_mut_obj_add_str(doc, o, "binding", r->binding) ||
        !yyjson_mut_obj_add_str(doc, o, "scope",
                                "stored graph projection only, source completeness unknown") ||
        !yyjson_mut_obj_add_uint(doc, o, "nodes", r->g.n) ||
        !yyjson_mut_obj_add_uint(doc, o, "edges", r->g.m) ||
        !yyjson_mut_obj_add_bool(doc, o, "replay", a.certificate != NULL) ||
        !yyjson_mut_obj_add_str(doc, o, "certificate", r->certificate))
        return false;
    return describe_coverage(doc, o, &r->coverage) && describe_scope(doc, o, r) &&
           (!a.from || yyjson_mut_obj_add_str(doc, o, "from", a.from)) &&
           (!a.to || yyjson_mut_obj_add_str(doc, o, "to", a.to)) &&
           (!a.via || yyjson_mut_obj_add_str(doc, o, "via", a.via));
}

static bool preview(yyjson_mut_doc *doc, yyjson_mut_val *o, const graph_run *r) {
    yyjson_mut_val *path = yyjson_mut_obj_add_arr(doc, o, "path");
    uint32_t length = r->evidence.path_len;
    if (!path || !yyjson_mut_obj_add_uint(doc, o, "path_nodes", length) ||
        !yyjson_mut_obj_add_bool(doc, o, "path_truncated", length > PATH_PREVIEW))
        return false;
    for (uint32_t i = 0; i < length && i < PATH_PREVIEW; i++) {
        const char *name = node_name(r, r->evidence.path[i]);
        if (!yyjson_mut_arr_add_str(doc, path, name))
            return false;
    }
    return true;
}

static char *response(const graph_run *r) {
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    if (!doc)
        return NULL;
    yyjson_mut_val *o = yyjson_mut_obj(doc);
    bool witness = r->evidence.path_len != 0;
    const char *verdict = r->status ? "UNKNOWN" : witness ? "DISPROVEN" : "PROVEN";
    const char *evidence = r->status ? "none" : witness ? "witness" : "proof";
    char *out = NULL;
    if (o && yyjson_mut_obj_add_str(doc, o, "subject", "graph") &&
        yyjson_mut_obj_add_str(doc, o, "verdict", verdict) &&
        yyjson_mut_obj_add_str(doc, o, "status", r->status ? r->status : "current") &&
        yyjson_mut_obj_add_str(doc, o, "evidence", evidence) &&
        yyjson_mut_obj_add_str(doc, o, "reason", explanation(r)) &&
        (r->status || (describe(doc, o, r) && (!witness || preview(doc, o, r))))) {
        yyjson_mut_doc_set_root(doc, o);
        out = yyjson_mut_write_opts(doc, 0, cbm_json_writer_allocator(), NULL, NULL);
    }
    yyjson_mut_doc_free(doc);
    return out;
}

char *hv_graph_check(cbm_store_t *store, const char *project, const char *args) {
    return hv_graph_evaluate(store, project, args, NULL);
}

char *hv_graph_evaluate(cbm_store_t *store, const char *project, const char *args,
                        hv_graph_batch *batch) {
    graph_run run = {.project = project};
    run.g.work = &run.work;
    size_t len = args ? strlen(args) : 0;
    yyjson_doc *doc = len && len <= 2 * HV_PUBLIC_CERT_BYTES ? yyjson_read(args, len, 0) : NULL;
    if (!doc || !project || !*project || strlen(project) > QN_BYTES ||
        !parse(&run, yyjson_doc_get_root(doc)))
        fail(&run, "input_error", "Invalid graph rule, endpoints, edge type or certificate");
    else if (snapshot(store, &run, batch) && select_projection(&run, batch ? batch->data : NULL))
        verify(&run);
    char *out = response(&run);
    yyjson_doc_free(run.scope.doc);
    cbm_free(CBM_MEM_CLASS_OTHER, run.scope.roles);
    cbm_free(CBM_MEM_CLASS_OTHER, run.certificate);
    cbm_free(CBM_MEM_CLASS_OTHER, run.evidence.path);
    const projection_data *shared = batch ? batch->data : NULL;
    if (!shared || shared->nodes != run.nodes) {
        cbm_free(CBM_MEM_CLASS_OTHER, run.nodes);
        cbm_free(CBM_MEM_CLASS_OTHER, run.names);
    }
    if (!shared || shared->arcs != run.g.arcs)
        cbm_free(CBM_MEM_CLASS_OTHER, run.g.arcs);
    yyjson_doc_free(doc);
    return out;
}
