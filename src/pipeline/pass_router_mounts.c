/*
 * pass_router_mounts.c -- full paths of routes whose router crosses functions.
 *
 *   r.Route("/v1", func(r chi.Router) { orders.Register(r) })     // main.go
 *   func (h *Orders) Register(r chi.Router) { r.Get("/list", h.list) }
 *
 * Extraction reads each function alone (extract_calls.c, CBMRouterFact): which
 * of its routers a route is registered on and which router it hands to which
 * call, with the prefix between them. The resolve passes put that on edges:
 *   CALLS        function -> Route, "routers":[{"on","path","handler"}]
 *   MOUNTS_ROUTES caller -> callee, "routers":[{"of","on","at"}]
 * and this pass joins them: a route is served under every prefix its function
 * is known to be mounted at. A function nobody is known to mount keeps the path
 * it writes. One that is only mounted under a prefix the source does not say
 * serves paths nobody can name: it has no Route, and its registrations wait on
 * a MOUNTS_ROUTES edge from the function to itself. The facts stay on the edges,
 * so an update joins them again without reading the unchanged files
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

/* The functions a router goes through, and the prefixes one function may get. */
enum { ROUTER_DEPTH_MAX = 32, ROUTER_PREFIXES_MAX = 64 };

#define ROUTERS_KEY ",\"routers\":["

bool cbm_pipeline_emit_router_route(cbm_gbuf_t *gbuf, int64_t source_id, int64_t route_id,
                                    const CBMCall *call, const char *path, int on,
                                    const cbm_gbuf_node_t *handler) {
    char callee[CBM_SZ_256];
    char url[CBM_SZ_512];
    char target[CBM_SZ_512] = "";
    cbm_json_escape(callee, sizeof(callee), call->callee_name);
    cbm_json_escape(url, sizeof(url), path);
    if (handler && handler->qualified_name) {
        cbm_json_escape(target, sizeof(target), handler->qualified_name);
    }
    char head[CBM_SZ_1K];
    char item[CBM_SZ_2K];
    snprintf(head, sizeof(head),
             "{\"callee\":\"%s\",\"url_path\":\"%s\",\"via\":\"route_registration\"" ROUTERS_KEY,
             callee, url);
    snprintf(item, sizeof(item), "{\"on\":%d,\"path\":\"%s\",\"handler\":\"%s\"}", on, url, target);
    bool emitted = cbm_gbuf_insert_edge_item(gbuf, source_id, route_id, "CALLS", head, item) > 0;
    if (target[0]) {
        snprintf(item, sizeof(item), "{\"handler\":\"%s\",\"via\":\"router\"}", target);
        (void)cbm_gbuf_insert_edge(gbuf, handler->id, route_id, "HANDLES", item);
    }
    return emitted;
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
        if (fact->of == CBM_ROUTER_ROUTE || !callee || !callee->label ||
            (strcmp(callee->label, "Function") != 0 && strcmp(callee->label, "Method") != 0)) {
            continue;
        }
        char at[CBM_SZ_512];
        char item[CBM_SZ_1K];
        cbm_json_escape(at, sizeof(at), fact->at);
        snprintf(item, sizeof(item), "{\"of\":%d,\"on\":%d,\"at\":\"%s\"}", fact->of, fact->on, at);
        (void)cbm_gbuf_insert_edge_item(gbuf, source->id, callee->id, "MOUNTS_ROUTES",
                                        "{\"via\":\"router\"" ROUTERS_KEY, item);
    }
}

/* The prefixes the router `slot` of a function is mounted under. */
typedef struct {
    const char **items;
    int count;
    bool open;    /* being computed: a function that mounts itself adds nothing */
    bool unknown; /* mounted under a prefix the source does not say, too */
} router_prefixes_t;

typedef struct {
    int64_t function;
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

static bool router_prefix_add(router_join_t *j, router_prefixes_t *to, const char *outer,
                              const char *at) {
    while (at[0] == '/' && at[1] == '\0') {
        at++;
    }
    const char *full = cbm_arena_sprintf(&j->arena, "%s%s", outer, at);
    if (!full) {
        j->failed = true;
        return false;
    }
    for (int i = 0; i < to->count; i++) {
        if (strcmp(to->items[i], full) == 0) {
            return true;
        }
    }
    if (to->count == ROUTER_PREFIXES_MAX) {
        return false;
    }
    to->items[to->count++] = full;
    return true;
}

static int router_cmp_text(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

static const router_prefixes_t *router_prefixes(router_join_t *j, int64_t function, int slot,
                                                int depth) {
    char key[CBM_SZ_64];
    snprintf(key, sizeof(key), "%lld:%d", (long long)function, slot);
    router_prefixes_t *out = cbm_ht_get(j->known, key);
    if (out) {
        return out;
    }
    out = cbm_arena_calloc(&j->arena, sizeof(*out));
    const char *kept = cbm_arena_strdup(&j->arena, key);
    if (out) {
        out->items = cbm_arena_calloc(&j->arena, ROUTER_PREFIXES_MAX * sizeof(*out->items));
    }
    if (!out || !out->items || !kept) {
        j->failed = true;
        return NULL;
    }
    (void)cbm_ht_set(j->known, kept, out);
    out->open = true;
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    bool full = depth < ROUTER_DEPTH_MAX;
    if (slot != CBM_ROUTER_HERE) {
        (void)cbm_gbuf_find_edges_by_target_type(j->gb, function, "MOUNTS_ROUTES", &edges, &count);
    }
    for (int e = 0; full && !j->failed && e < count; e++) {
        const cbm_gbuf_node_t *caller = cbm_gbuf_find_by_id(j->gb, edges[e]->source_id);
        if (!caller || cbm_node_is_test(caller) ||
            (caller->file_path && cbm_is_test_path(caller->file_path))) {
            continue; /* a test serves the routes under a path of its own */
        }
        const char *props = edges[e]->properties_json;
        yyjson_doc *doc = props ? yyjson_read(props, strlen(props), 0) : NULL;
        yyjson_arr_iter it =
            yyjson_arr_iter_with(yyjson_obj_get(yyjson_doc_get_root(doc), "routers"));
        for (yyjson_val *m = yyjson_arr_iter_next(&it); full && m; m = yyjson_arr_iter_next(&it)) {
            const char *at = yyjson_get_str(yyjson_obj_get(m, "at"));
            if (!at || yyjson_get_int(yyjson_obj_get(m, "of")) != slot) {
                continue;
            }
            const router_prefixes_t *outer =
                router_prefixes(j, caller->id, yyjson_get_int(yyjson_obj_get(m, "on")), depth + 1);
            if (strcmp(at, CBM_ROUTER_AT_UNKNOWN) == 0 || (outer && outer->unknown)) {
                out->unknown = true;
            }
            if (strcmp(at, CBM_ROUTER_AT_UNKNOWN) == 0) {
                continue;
            }
            for (int i = 0; full && outer && !outer->open && i < outer->count; i++) {
                full = router_prefix_add(j, out, outer->items[i], at);
            }
        }
        yyjson_doc_free(doc);
    }
    if (!full) {
        out->count = 0; /* more than can be told: no path is known */
        out->unknown = true;
    } else if (out->count == 0 && !out->unknown) {
        (void)router_prefix_add(j, out, "", ""); /* nobody mounts it: as it is written */
    }
    qsort((void *)out->items, (size_t)out->count, sizeof(*out->items), router_cmp_text);
    out->open = false;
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

/* The registrations of one edge; `method` is that of the Route it leads to. */
static void router_read_edge(router_join_t *j, const cbm_gbuf_edge_t *edge, const char *method) {
    const char *props = edge->properties_json;
    yyjson_doc *doc = yyjson_read(props, strlen(props), 0);
    yyjson_val *root = yyjson_doc_get_root(doc);
    const char *callee = yyjson_get_str(yyjson_obj_get(root, "callee"));
    yyjson_arr_iter it = yyjson_arr_iter_with(yyjson_obj_get(root, "routers"));
    for (yyjson_val *r = yyjson_arr_iter_next(&it); r; r = yyjson_arr_iter_next(&it)) {
        const char *path = yyjson_get_str(yyjson_obj_get(r, "path"));
        const char *handler = yyjson_get_str(yyjson_obj_get(r, "handler"));
        const char *own_method = yyjson_get_str(yyjson_obj_get(r, "method"));
        const char *own_callee = yyjson_get_str(yyjson_obj_get(r, "callee"));
        own_method = own_method ? own_method : method;
        own_callee = own_callee ? own_callee : callee;
        if (!path || !router_grow(j, (void **)&j->routes, j->count, &j->cap, sizeof(*j->routes))) {
            continue;
        }
        router_route_t *route = &j->routes[j->count++];
        *route =
            (router_route_t){.function = edge->source_id,
                             .callee = cbm_arena_strdup(&j->arena, own_callee ? own_callee : ""),
                             .path = cbm_arena_strdup(&j->arena, path),
                             .handler = cbm_arena_strdup(&j->arena, handler ? handler : ""),
                             .method = cbm_arena_strdup(&j->arena, own_method ? own_method : "ANY"),
                             .on = yyjson_get_int(yyjson_obj_get(r, "on"))};
        j->failed =
            j->failed || !route->callee || !route->path || !route->handler || !route->method;
    }
    yyjson_doc_free(doc);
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
        yyjson_doc *doc = route->properties_json ? yyjson_read(route->properties_json,
                                                               strlen(route->properties_json), 0)
                                                 : NULL;
        router_read_edge(j, edges[e],
                         yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "method")));
        yyjson_doc_free(doc);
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
    char callee[CBM_SZ_256];
    char path[CBM_SZ_512];
    char handler[CBM_SZ_512];
    char item[CBM_SZ_2K];
    cbm_json_escape(callee, sizeof(callee), r->callee);
    cbm_json_escape(path, sizeof(path), r->path);
    cbm_json_escape(handler, sizeof(handler), r->handler);
    snprintf(item, sizeof(item),
             "{\"on\":%d,\"path\":\"%s\",\"handler\":\"%s\",\"method\":\"%s\",\"callee\":\"%s\"}",
             r->on, path, handler, r->method, callee);
    j->failed = cbm_gbuf_insert_edge_item(j->gb, r->function, r->function, "MOUNTS_ROUTES",
                                          "{\"via\":\"router\"" ROUTERS_KEY, item) <= 0;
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
    char callee[CBM_SZ_256];
    char url[CBM_SZ_512];
    char local[CBM_SZ_512];
    char handler[CBM_SZ_512];
    char head[CBM_SZ_1K];
    char item[CBM_SZ_2K];
    cbm_json_escape(callee, sizeof(callee), r->callee);
    cbm_json_escape(url, sizeof(url), path);
    cbm_json_escape(local, sizeof(local), r->path);
    cbm_json_escape(handler, sizeof(handler), r->handler);
    snprintf(head, sizeof(head),
             "{\"callee\":\"%s\",\"url_path\":\"%s\",\"via\":\"route_registration\"" ROUTERS_KEY,
             callee, url);
    snprintf(item, sizeof(item), "{\"on\":%d,\"path\":\"%s\",\"handler\":\"%s\"}", r->on, local,
             handler);
    if (id <= 0 || cbm_gbuf_insert_edge_item(j->gb, r->function, id, "CALLS", head, item) <= 0) {
        j->failed = true;
        return;
    }
    const cbm_gbuf_node_t *h = r->handler[0] ? cbm_gbuf_find_by_qn(j->gb, r->handler) : NULL;
    if (h) {
        snprintf(item, sizeof(item), "{\"handler\":\"%s\",\"via\":\"router\"}", handler);
        j->failed = cbm_gbuf_insert_edge(j->gb, h->id, id, "HANDLES", item) <= 0;
    }
}

static int router_cmp_route(const void *a, const void *b) {
    const router_route_t *x = a;
    const router_route_t *y = b;
    int order = x->function < y->function ? -1 : x->function > y->function;
    order = order ? order : strcmp(x->path, y->path);
    order = order ? order : strcmp(x->method, y->method);
    order = order ? order : x->on - y->on;
    order = order ? order : strcmp(x->handler, y->handler);
    return order ? order : strcmp(x->callee, y->callee);
}

/* A Route one of the old edges led to and nothing leads to now. */
static bool router_left_alone(const cbm_gbuf_node_t *node, void *userdata) {
    static const char *const types[] = {"CALLS",       "HANDLES",    "HTTP_CALLS",
                                        "ASYNC_CALLS", "INFRA_MAPS", "TESTS"};
    router_join_t *j = userdata;
    if (!node->qualified_name || !cbm_ht_get(j->targets, node->qualified_name)) {
        return false;
    }
    for (size_t i = 0; i < sizeof(types) / sizeof(types[0]); i++) {
        const cbm_gbuf_edge_t **edges = NULL;
        int count = 0;
        (void)cbm_gbuf_find_edges_by_target_type(j->gb, node->id, types[i], &edges, &count);
        if (count > 0) {
            return false;
        }
    }
    return true;
}

int cbm_pipeline_join_router_routes(cbm_gbuf_t *gb) {
    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    const cbm_gbuf_edge_t **mounts = NULL;
    int mount_count = 0;
    if (!gb || cbm_gbuf_find_by_label(gb, "Route", &nodes, &count) != 0 ||
        cbm_gbuf_find_edges_by_type(gb, "MOUNTS_ROUTES", &mounts, &mount_count) != 0) {
        return 0;
    }
    router_join_t j = {.gb = gb};
    cbm_arena_init(&j.arena);
    j.known = cbm_ht_create(CBM_SZ_64);
    j.targets = cbm_ht_create(CBM_SZ_64);
    j.failed = !j.known || !j.targets;
    for (int i = 0; !j.failed && i < count; i++) {
        router_read_route(&j, nodes[i]);
    }
    for (int i = 0; !j.failed && i < mount_count; i++) {
        if (mounts[i]->source_id == mounts[i]->target_id && mounts[i]->properties_json) {
            router_old_edge(&j, mounts[i]);
            router_read_edge(&j, mounts[i], NULL);
        }
    }
    if (!j.failed && j.old_count > 0) {
        /* A route served under two prefixes is written on two edges. */
        qsort(j.routes, (size_t)j.count, sizeof(*j.routes), router_cmp_route);
        for (int i = 0; !j.failed && i < j.count; i++) {
            (void)router_prefixes(&j, j.routes[i].function, j.routes[i].on, 0);
        }
        if (!j.failed) {
            (void)cbm_gbuf_delete_edges(gb, j.old, j.old_count);
        }
        for (int i = 0; !j.failed && i < j.count; i++) {
            const router_route_t *r = &j.routes[i];
            if (i > 0 && router_cmp_route(r - 1, r) == 0) {
                continue;
            }
            const router_prefixes_t *under = router_prefixes(&j, r->function, r->on, 0);
            for (int p = 0; !j.failed && under && p < under->count; p++) {
                router_serve(&j, r, under->items[p]);
            }
            if (!j.failed && under && under->count == 0) {
                router_wait(&j, r);
            }
        }
        cbm_gbuf_relabel_nodes(gb, "Route", "RouteLeft", router_left_alone, &j);
        (void)cbm_gbuf_delete_edgeless(gb, "RouteLeft");
        char buf[CBM_SZ_16];
        snprintf(buf, sizeof(buf), "%d", j.count);
        cbm_log_info("pass.router_mounts", "routes", buf);
    }
    int rc = j.failed ? CBM_NOT_FOUND : j.old_count > 0;
    cbm_ht_free(j.known);
    cbm_ht_free(j.targets);
    cbm_arena_destroy(&j.arena);
    return rc;
}
