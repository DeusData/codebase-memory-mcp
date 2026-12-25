/*
 * pass_router_mounts.c -- full paths of routes whose router crosses functions.
 *
 *   r.Route("/v1", func(r chi.Router) { orders.Register(r) })     // main.go
 *   func (h *Orders) Register(r chi.Router) { r.Get("/list", h.list) }
 *
 * Extraction reads each function alone (extract_calls.c, CBMRouterFact): which
 * of its routers a route is registered on and which router it hands to which
 * call, with the prefix between them. The resolve passes note that in the graph:
 *   the function,           "waiting_routes":[{"on","path","handler","method","callee"}]
 *   CALLS caller -> callee, "mounts":[{"of","on","at"}]
 * (CALL_REFERENCE for a callee that is handed over by its name), and this pass
 * joins them: a route is served under every prefix its function is known to be
 * mounted at, and gets
 *   CALLS function -> Route, "routers":[{"on","path","handler","method","callee"}]
 * A function nobody is known to mount keeps the path it writes. One that is only
 * mounted under a prefix the source does not say serves paths nobody can name:
 * it has no Route, and its registrations go on waiting. The facts stay in the
 * graph, so an update joins them again without reading the unchanged files
 * (pipeline_delta.c cbm_delta_router_routes).
 */
#include "foundation/arena.h"
#include "foundation/constants.h"
#include "foundation/hash_table.h"
#include "foundation/log.h"
#include "foundation/str_util.h"
#include "graph_buffer/graph_buffer.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "pipeline/lsp_resolve.h"

#include <yyjson/yyjson.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* The functions a router goes through, the mounts looked at for one router, and
 * the prefixes it may get. Past them the prefix is not known. */
enum { ROUTER_DEPTH_MAX = 32, ROUTER_STEPS_MAX = 4096, ROUTER_PREFIXES_MAX = 64 };

#define ROUTERS_KEY "\"routers\":["
#define ROUTER_READ_FLAGS YYJSON_READ_ALLOW_INVALID_UNICODE

/* `text` as it stands between the quotes of a JSON string. */
static const char *router_json(CBMArena *a, const char *text) {
    enum { ESCAPED_MAX = 6 }; /* \u0001 */
    size_t size = (strlen(text) * ESCAPED_MAX) + CBM_SZ_8;
    char *out = cbm_arena_alloc(a, size);
    if (out) {
        (void)cbm_json_escape(out, (int)size, text);
    }
    return out;
}

/* The item of a registration: at `path`, as its function writes it, on the
 * router `on` of that function. */
static const char *router_item(CBMArena *a, const char *callee, const char *path, int on,
                               const char *handler, const char *method) {
    callee = router_json(a, callee);
    path = router_json(a, path);
    handler = router_json(a, handler);
    method = router_json(a, method);
    return callee && path && handler && method
               ? cbm_arena_sprintf(
                     a,
                     "{\"on\":%d,\"path\":\"%s\",\"handler\":\"%s\",\"method\":\"%s\","
                     "\"callee\":\"%s\"}",
                     on, path, handler, method, callee)
               : NULL;
}

bool cbm_pipeline_emit_router_route(cbm_gbuf_t *gbuf, int64_t source_id, const CBMCall *call,
                                    const char *method, const char *path, int on,
                                    const cbm_gbuf_node_t *handler) {
    CBMArena arena;
    cbm_arena_init_lazy(&arena, CBM_SZ_4K);
    const char *item = router_item(
        &arena, call->callee_name ? call->callee_name : "", path, on,
        handler && handler->qualified_name ? handler->qualified_name : "", method ? method : "ANY");
    if (item) {
        cbm_gbuf_note_item(gbuf, source_id, 0, NULL, "waiting_routes", item);
    }
    cbm_arena_destroy(&arena);
    return item != NULL;
}

void cbm_pipeline_emit_router_mounts(cbm_gbuf_t *gbuf, const cbm_gbuf_t *nodes, const char *project,
                                     const cbm_gbuf_node_t *source, const CBMCall *call,
                                     const CBMFileResult *result, const CBMResolvedCall *lsp) {
    int index = (int)(call - result->calls.items);
    const CBMRouterFact *end = result->router_facts.items + result->router_facts.count;
    for (const CBMRouterFact *fact = cbm_router_facts_of(result, index);
         fact && fact < end && fact->call_index == (uint32_t)index; fact++) {
        /* Only what the types say: a callee found by its name may be another one. */
        const cbm_gbuf_node_t *callee =
            fact->ref ? cbm_pipeline_go_handler_by_type(nodes, project, call, fact->ref, result)
            : lsp && lsp->callee_qn && lsp->confidence >= CBM_LSP_CONFIDENCE_FLOOR
                ? cbm_pipeline_lsp_target_node(nodes, project, lsp->callee_qn, false)
                : NULL;
        /* A function that calls itself is mounted by who calls it first. */
        if (fact->of == CBM_ROUTER_ROUTE || !callee || callee->id == source->id || !callee->label ||
            (strcmp(callee->label, "Function") != 0 && strcmp(callee->label, "Method") != 0)) {
            continue;
        }
        char at[CBM_SZ_2K]; /* a prefix has at most CBM_SZ_256 bytes, each escaped to 6 */
        char item[CBM_SZ_4K];
        cbm_json_escape(at, sizeof(at), fact->at);
        snprintf(item, sizeof(item), "{\"of\":%d,\"on\":%d,\"at\":\"%s\"}", fact->of, fact->on, at);
        /* The resolver of the call, or of the reference, gives the edge its
         * own properties, which win over none. */
        const char *type = fact->ref ? "CALL_REFERENCE" : "CALLS";
        if (cbm_gbuf_insert_edge(gbuf, source->id, callee->id, type, "{}") > 0) {
            cbm_gbuf_note_item(gbuf, source->id, callee->id, type, "mounts", item);
        }
    }
}

/* The prefixes the router `slot` of a function is mounted under. */
typedef struct {
    const char *items[ROUTER_PREFIXES_MAX];
    int count;
    bool unknown; /* mounted under a prefix the source does not say, too */
} router_prefixes_t;

typedef struct {
    int64_t function;
    const char *owner; /* the function's qualified name */
    const char *callee;
    const char *path;
    const char *handler;
    const char *method;
    int on;
} router_route_t;

typedef struct {
    cbm_gbuf_t *gb;
    CBMArena arena;
    CBMHashTable *known;   /* "function:slot" -> router_prefixes_t */
    CBMHashTable *targets; /* the Route qualified names the old edges lead to */
    router_route_t *routes;
    int count;
    int cap;
    const cbm_gbuf_edge_t **old; /* the edges this pass makes anew */
    int old_count;
    int old_cap;
    bool failed;
} router_join_t;

/* One router asked for: every way from it out to a router that nobody mounts. */
typedef struct {
    router_join_t *j;
    router_prefixes_t *out;
    router_prefixes_t cyclic; /* of ways that end where all mounts lead back */
    int64_t function[ROUTER_DEPTH_MAX];
    int slot[ROUTER_DEPTH_MAX];
    int steps;
    bool much; /* more than the limits above */
} router_walk_t;

static void router_prefix_add(router_walk_t *w, router_prefixes_t *to, const char *prefix) {
    for (int i = 0; i < to->count; i++) {
        if (strcmp(to->items[i], prefix) == 0) {
            return;
        }
    }
    if (to->count == ROUTER_PREFIXES_MAX) {
        w->much = true;
        return;
    }
    to->items[to->count++] = prefix;
}

static int router_cmp_text(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

static bool router_on_way(const router_walk_t *w, int depth, int64_t function, int slot) {
    for (int i = 0; i <= depth; i++) {
        if (w->function[i] == function && w->slot[i] == slot) {
            return true;
        }
    }
    return false;
}

/* What the mounts of a router gave. */
typedef enum { ROUTER_NOT_MOUNTED = 0, ROUTER_MOUNTED_BACK, ROUTER_MOUNTED } router_mounted_t;

static void router_walk(router_walk_t *w, int64_t function, int slot, const char *inner, int depth);

/* Go on over the mounts that one edge onto `function` holds. */
static router_mounted_t router_walk_edge(router_walk_t *w, const cbm_gbuf_edge_t *edge, int slot,
                                         const char *inner, int depth) {
    router_mounted_t found = ROUTER_NOT_MOUNTED;
    const char *props = edge->properties_json;
    if (!props || !strstr(props, CBM_ROUTER_MOUNTS_KEY)) {
        return found;
    }
    const cbm_gbuf_node_t *caller = cbm_gbuf_find_by_id(w->j->gb, edge->source_id);
    if (!caller || cbm_node_is_test(caller) ||
        (caller->file_path && cbm_is_test_path(caller->file_path))) {
        return found; /* a test serves the routes under a path of its own */
    }
    yyjson_doc *doc = yyjson_read(props, strlen(props), ROUTER_READ_FLAGS);
    yyjson_arr_iter it = yyjson_arr_iter_with(yyjson_obj_get(yyjson_doc_get_root(doc), "mounts"));
    for (yyjson_val *m = yyjson_arr_iter_next(&it); m; m = yyjson_arr_iter_next(&it)) {
        const char *at = yyjson_get_str(yyjson_obj_get(m, "at"));
        int on = yyjson_get_int(yyjson_obj_get(m, "on"));
        if (!at || yyjson_get_int(yyjson_obj_get(m, "of")) != slot) {
            continue;
        }
        if (router_on_way(w, depth, caller->id, on)) {
            found = found ? found : ROUTER_MOUNTED_BACK;
            continue;
        }
        found = ROUTER_MOUNTED;
        if (strcmp(at, CBM_ROUTER_AT_UNKNOWN) == 0) {
            w->out->unknown = true;
            continue;
        }
        const char *full =
            cbm_arena_sprintf(&w->j->arena, "%s%s", strcmp(at, "/") == 0 ? "" : at, inner);
        if (!full) {
            w->j->failed = true;
            break;
        }
        router_walk(w, caller->id, on, full, depth + 1);
    }
    yyjson_doc_free(doc);
    return found;
}

/* `inner` is the prefix from the router `slot` of `function` in to the one asked
 * for. A way does not go through one router twice, so what it gives does not
 * depend on which function is asked for first. */
static void router_walk(router_walk_t *w, int64_t function, int slot, const char *inner,
                        int depth) {
    static const char *const types[] = {"CALLS", "CALL_REFERENCE"};
    if (w->much || w->j->failed) {
        return;
    }
    if (slot == CBM_ROUTER_HERE) {
        router_prefix_add(w, w->out, inner);
        return;
    }
    if (depth == ROUTER_DEPTH_MAX || ++w->steps > ROUTER_STEPS_MAX) {
        w->much = true;
        return;
    }
    w->function[depth] = function;
    w->slot[depth] = slot;
    router_mounted_t mounted = ROUTER_NOT_MOUNTED;
    for (size_t t = 0; t < sizeof(types) / sizeof(types[0]); t++) {
        const cbm_gbuf_edge_t **edges = NULL;
        int count = 0;
        (void)cbm_gbuf_find_edges_by_target_type(w->j->gb, function, types[t], &edges, &count);
        for (int e = 0; e < count && !w->much && !w->j->failed; e++) {
            router_mounted_t one = router_walk_edge(w, edges[e], slot, inner, depth);
            mounted = one > mounted ? one : mounted;
        }
    }
    if (mounted == ROUTER_NOT_MOUNTED) {
        router_prefix_add(w, w->out, inner); /* nobody mounts it: as it is written */
    } else if (mounted == ROUTER_MOUNTED_BACK) {
        router_prefix_add(w, &w->cyclic, inner);
    }
}

static const router_prefixes_t *router_prefixes(router_join_t *j, int64_t function, int slot) {
    char key[CBM_SZ_64];
    snprintf(key, sizeof(key), "%lld:%d", (long long)function, slot);
    router_prefixes_t *out = cbm_ht_get(j->known, key);
    if (out) {
        return out;
    }
    out = cbm_arena_calloc(&j->arena, sizeof(*out));
    const char *kept = cbm_arena_strdup(&j->arena, key);
    if (!out || !kept) {
        j->failed = true;
        return NULL;
    }
    (void)cbm_ht_set(j->known, kept, out);
    router_walk_t w = {.j = j, .out = out};
    router_walk(&w, function, slot, "", 0);
    if (w.much) {
        out->count = 0; /* more than can be told: no path is known */
        out->unknown = true;
    } else if (out->count == 0 && !out->unknown) {
        /* only functions that mount each other: any of them may be the first */
        *out = w.cyclic;
    }
    qsort((void *)out->items, (size_t)out->count, sizeof(*out->items), router_cmp_text);
    return out;
}

static bool router_grow(router_join_t *j, void **items, int count, int *cap, size_t size) {
    if (count < *cap) {
        return true;
    }
    int wider = *cap ? *cap * 2 : CBM_SZ_64;
    void *grown = cbm_arena_alloc(&j->arena, (size_t)wider * size);
    if (!grown) {
        j->failed = true;
        return false;
    }
    if (count > 0) {
        memcpy(grown, *items, (size_t)count * size);
    }
    *items = grown;
    *cap = wider;
    return true;
}

static void router_old_edge(router_join_t *j, const cbm_gbuf_edge_t *edge) {
    if (router_grow(j, (void **)&j->old, j->old_count, &j->old_cap, sizeof(*j->old))) {
        j->old[j->old_count++] = edge;
    }
}

/* The registrations of `function` in the list `list` of the properties `props`. */
static void router_read_list(router_join_t *j, const char *props, const char *list,
                             int64_t function) {
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_id(j->gb, function);
    if (!node || !node->qualified_name) {
        return;
    }
    yyjson_doc *doc = yyjson_read(props, strlen(props), ROUTER_READ_FLAGS);
    yyjson_arr_iter it = yyjson_arr_iter_with(yyjson_obj_get(yyjson_doc_get_root(doc), list));
    for (yyjson_val *r = yyjson_arr_iter_next(&it); r; r = yyjson_arr_iter_next(&it)) {
        const char *path = yyjson_get_str(yyjson_obj_get(r, "path"));
        const char *handler = yyjson_get_str(yyjson_obj_get(r, "handler"));
        const char *method = yyjson_get_str(yyjson_obj_get(r, "method"));
        const char *callee = yyjson_get_str(yyjson_obj_get(r, "callee"));
        if (!path || !router_grow(j, (void **)&j->routes, j->count, &j->cap, sizeof(*j->routes))) {
            continue;
        }
        router_route_t *route = &j->routes[j->count++];
        *route = (router_route_t){.function = function,
                                  .owner = node->qualified_name,
                                  .callee = cbm_arena_strdup(&j->arena, callee ? callee : ""),
                                  .path = cbm_arena_strdup(&j->arena, path),
                                  .handler = cbm_arena_strdup(&j->arena, handler ? handler : ""),
                                  .method = cbm_arena_strdup(&j->arena, method ? method : "ANY"),
                                  .on = yyjson_get_int(yyjson_obj_get(r, "on"))};
        j->failed =
            j->failed || !route->callee || !route->path || !route->handler || !route->method;
    }
    yyjson_doc_free(doc);
}

/* The registrations that wait at a function (router_wait). */
static void router_read_waiting(const cbm_gbuf_node_t *node, void *userdata) {
    router_join_t *j = userdata;
    size_t len = node->file_path ? strlen(node->file_path) : 0;
    if (j->failed || len < strlen(".go") || !node->properties_json ||
        strcmp(node->file_path + len - strlen(".go"), ".go") != 0 ||
        !strstr(node->properties_json, CBM_ROUTER_WAITING_KEY)) {
        return;
    }
    router_read_list(j, node->properties_json, "waiting_routes", node->id);
    /* the ones that still wait are noted again */
    cbm_gbuf_note_item(j->gb, node->id, 0, NULL, "waiting_routes", NULL);
}

/* Read the registrations on the edges into one Route. */
static void router_read_route(router_join_t *j, const cbm_gbuf_node_t *route) {
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    int before = j->old_count;
    (void)cbm_gbuf_find_edges_by_target_type(j->gb, route->id, "HANDLES", &edges, &count);
    for (int e = 0; e < count; e++) {
        const char *props = edges[e]->properties_json;
        if (props && strstr(props, "\"via\":\"router\"")) {
            router_old_edge(j, edges[e]);
        }
    }
    edges = NULL;
    count = 0;
    (void)cbm_gbuf_find_edges_by_target_type(j->gb, route->id, "CALLS", &edges, &count);
    for (int e = 0; e < count; e++) {
        const char *props = edges[e]->properties_json;
        if (!props || !strstr(props, ROUTERS_KEY)) {
            continue;
        }
        router_old_edge(j, edges[e]);
        router_read_list(j, props, "routers", edges[e]->source_id);
    }
    if (j->old_count > before) {
        const char *qn = cbm_arena_strdup(&j->arena, route->qualified_name);
        if (qn) {
            (void)cbm_ht_set(j->targets, qn, (void *)qn);
        }
    }
}

/* Keep a registration whose path is not known, for an update that says it. */
static void router_wait(router_join_t *j, const router_route_t *r) {
    const char *item = router_item(&j->arena, r->callee, r->path, r->on, r->handler, r->method);
    if (!item) {
        j->failed = true;
        return;
    }
    cbm_gbuf_note_item(j->gb, r->function, 0, NULL, "waiting_routes", item);
}

/* Serve one registration under one prefix. */
static void router_serve(router_join_t *j, const router_route_t *r, const char *prefix) {
    char path[CBM_SZ_256];
    const char *own = r->path[0] == '/' && !r->path[1] && prefix[0] ? "" : r->path;
    int n = snprintf(path, sizeof(path), "%s%s", prefix, own);
    if (n <= 0 || (size_t)n >= sizeof(path)) {
        router_wait(j, r); /* a cut path would be the path of another route */
        return;
    }
    char canon[CBM_SZ_256];
    char qn[CBM_ROUTE_QN_SIZE];
    char props[CBM_SZ_64];
    snprintf(qn, sizeof(qn), "__route__%s__%s", r->method,
             cbm_route_canon_path(path, canon, sizeof(canon)));
    snprintf(props, sizeof(props), "{\"method\":\"%s\"}", r->method);
    /* a Route something else describes, an OpenAPI file, stays as it is */
    const cbm_gbuf_node_t *there = cbm_gbuf_find_by_qn(j->gb, qn);
    int64_t id =
        there ? there->id : cbm_gbuf_upsert_node(j->gb, "Route", path, qn, "", 0, 0, props);
    const char *callee = router_json(&j->arena, r->callee);
    const char *url = router_json(&j->arena, path);
    const char *name = router_json(&j->arena, r->handler);
    if (id <= 0 || !callee || !url || !name) {
        j->failed = true;
        return;
    }
    const char *call = cbm_arena_sprintf(
        &j->arena, "{\"callee\":\"%s\",\"url_path\":\"%s\"," CBM_ROUTE_REGISTRATION_PROP "}",
        callee, url);
    const char *item = router_item(&j->arena, r->callee, r->path, r->on, r->handler, r->method);
    const char *handles =
        cbm_arena_sprintf(&j->arena, "{\"handler\":\"%s\",\"via\":\"router\"}", name);
    if (!call || !item || !handles ||
        cbm_gbuf_insert_edge(j->gb, r->function, id, "CALLS", call) <= 0) {
        j->failed = true;
        return;
    }
    cbm_gbuf_note_item(j->gb, r->function, id, "CALLS", "routers", item);
    const cbm_gbuf_node_t *handler = r->handler[0] ? cbm_gbuf_find_by_qn(j->gb, r->handler) : NULL;
    j->failed = handler && cbm_gbuf_insert_edge(j->gb, handler->id, id, "HANDLES", handles) <= 0;
}

/* By content, not by node number: the first one names a Route that two of them
 * write with other parameter names. */
static int router_cmp_route(const void *a, const void *b) {
    const router_route_t *x = a;
    const router_route_t *y = b;
    int order = strcmp(x->owner, y->owner);
    order = order ? order : strcmp(x->path, y->path);
    order = order ? order : strcmp(x->method, y->method);
    order = order ? order : x->on - y->on;
    order = order ? order : strcmp(x->handler, y->handler);
    return order ? order : strcmp(x->callee, y->callee);
}

/* A Route one of the old edges led to. */
// cppcheck-suppress constParameterCallback
static bool router_was_target(const cbm_gbuf_node_t *node, void *userdata) {
    const router_join_t *j = userdata;
    return node->qualified_name && cbm_ht_has(j->targets, node->qualified_name);
}

static bool router_any(const cbm_gbuf_node_t *node, void *userdata) {
    (void)node;
    (void)userdata;
    return true;
}

int cbm_pipeline_join_router_routes(cbm_gbuf_t *gb) {
    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    if (!gb) {
        return 0;
    }
    cbm_gbuf_settle_items(gb); /* the lists the resolve passes noted */
    (void)cbm_gbuf_find_by_label(gb, "Route", &nodes, &count);
    router_join_t j = {.gb = gb};
    cbm_arena_init(&j.arena);
    j.known = cbm_ht_create(CBM_SZ_64);
    j.targets = cbm_ht_create(CBM_SZ_64);
    j.failed = !j.known || !j.targets;
    for (int i = 0; !j.failed && i < count; i++) {
        router_read_route(&j, nodes[i]);
    }
    if (!j.failed) {
        cbm_gbuf_foreach_node(gb, router_read_waiting, &j);
    }
    bool any = j.count > 0 || j.old_count > 0;
    if (!j.failed && any) {
        /* A route served under two prefixes is written on two edges. */
        qsort(j.routes, (size_t)j.count, sizeof(*j.routes), router_cmp_route);
        for (int i = 0; !j.failed && i < j.count; i++) {
            (void)router_prefixes(&j, j.routes[i].function, j.routes[i].on);
        }
        if (!j.failed) {
            (void)cbm_gbuf_delete_edges(gb, j.old, j.old_count);
        }
        for (int i = 0; !j.failed && i < j.count; i++) {
            const router_route_t *r = &j.routes[i];
            if (i > 0 && router_cmp_route(r - 1, r) == 0) {
                continue;
            }
            const router_prefixes_t *under = router_prefixes(&j, r->function, r->on);
            for (int p = 0; !j.failed && under && p < under->count; p++) {
                router_serve(&j, r, under->items[p]);
            }
            if (!j.failed && under && under->count == 0) {
                router_wait(&j, r);
            }
        }
        /* Now, not on export: later passes read the properties. */
        cbm_gbuf_settle_items(gb);
        /* Of the Routes the old edges led to, drop those nothing leads to now:
         * under a label of their own, so that no other Route is looked at. */
        cbm_gbuf_relabel_nodes(gb, "Route", "RouteLeft", router_was_target, &j);
        (void)cbm_gbuf_delete_edgeless(gb, "RouteLeft");
        cbm_gbuf_relabel_nodes(gb, "RouteLeft", "Route", router_any, NULL);
        char buf[CBM_SZ_16];
        snprintf(buf, sizeof(buf), "%d", j.count);
        cbm_log_info("pass.router_mounts", "routes", buf);
    }
    int rc = j.failed ? CBM_NOT_FOUND : any;
    cbm_ht_free(j.known);
    cbm_ht_free(j.targets);
    cbm_arena_destroy(&j.arena);
    return rc;
}
