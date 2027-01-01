/*
 * pass_route_nodes.c — Create Route nodes for HTTP_CALLS/ASYNC_CALLS edges.
 *
 * After parallel resolve merges edges into the main gbuf, HTTP_CALLS and
 * ASYNC_CALLS edges have url_path/method/broker in properties but point to
 * the library function (e.g., requests.get). This pass:
 *
 *   1. Scans all HTTP_CALLS/ASYNC_CALLS edges
 *   2. Extracts url_path from edge properties
 *   3. Creates Route nodes with deterministic QNs (__route__METHOD__/path)
 *   4. Re-targets edges from library function → Route node
 *
 * Route nodes are the rendezvous point for cross-service communication:
 *   Service A: checkout() → HTTP_CALLS → Route("POST /api/orders")
 *   Service B: create_order() → HANDLES → Route("POST /api/orders")
 */
#include "foundation/constants.h"
#include "foundation/hash_table.h" // the post-resolve file scope
#include "foundation/str_util.h"   // cbm_json_escape
#include <yyjson/yyjson.h>         // validate assembled DATA_FLOWS props

enum {
    RN_MAX_SCHEME = 12,
    RN_MIN_SCHEME = 3,
    RN_STRIP_PASSES = 2,
    RN_SCHEME_SKIP = 3,
    RN_ARGS_SKIP = 7,
    RN_PROPS_MARGIN = 100,
    RN_CALLEE_SKIP = 14, /* strlen('"callee_args":[') - 1 */
};

#define SLEN(s) (sizeof(s) - 1)
#include "pipeline/pipeline_internal.h"
#include <ctype.h>
#include <stdint.h>
#include "graph_buffer/graph_buffer.h"
#include "foundation/log.h"
#include "service_patterns.h"  /* cbm_service_pattern_is_http_route_literal */
#include "helpers.h"           /* cbm_is_test_file */
#include "discover/discover.h" /* cbm_language_for_filename */

#include <ctype.h>
#include <stdio.h>
#include <string.h>

/* Extract a JSON string value by key from properties.
 * Returns pointer into buf (caller provides buffer). NULL if not found. */
static const char *json_extract(const char *json, const char *key, char *buf, int bufsz) {
    if (!json || !key) {
        return NULL;
    }
    /* Build "key":" pattern */
    char pattern[CBM_SZ_128];
    snprintf(pattern, sizeof(pattern), "\"%s\":\"", key);
    const char *start = strstr(json, pattern);
    if (!start) {
        return NULL;
    }
    start += strlen(pattern);
    const char *end = strchr(start, '"');
    if (!end || end == start) {
        return NULL;
    }
    int len = (int)(end - start);
    if (len >= bufsz) {
        len = bufsz - SKIP_ONE;
    }
    memcpy(buf, start, (size_t)len);
    buf[len] = '\0';
    return buf;
}

/* Visitor context for edge scanning */
typedef struct {
    cbm_gbuf_t *gb;
    int created;
} route_ctx_t;

static void route_edge_visitor(const cbm_gbuf_edge_t *edge, void *userdata) {
    route_ctx_t *ctx = (route_ctx_t *)userdata;

    /* Only process HTTP_CALLS and ASYNC_CALLS */
    if (strcmp(edge->type, "HTTP_CALLS") != 0 && strcmp(edge->type, "ASYNC_CALLS") != 0) {
        return;
    }
    /* A script's request (pass_shell.c) names its host and already ends at
     * its Route, which keeps the host for one outside the repository: a
     * path-only Route made from its url_path would meet a handler it never
     * calls. A code client's edge names none and refreshes its Route here. */
    char host_buf[CBM_SZ_256];
    if (json_extract(edge->properties_json, "host", host_buf, sizeof(host_buf))) {
        const cbm_gbuf_node_t *target = cbm_gbuf_find_by_id(ctx->gb, edge->target_id);
        if (target && target->label && strcmp(target->label, "Route") == 0) {
            return;
        }
    }

    /* Extract url_path from properties */
    char url_buf[CBM_SZ_512];
    const char *url = json_extract(edge->properties_json, "url_path", url_buf, sizeof(url_buf));
    if (!url || !url[0]) {
        return;
    }
    char callee_buf[CBM_SZ_256];
    const char *callee =
        json_extract(edge->properties_json, "callee", callee_buf, sizeof(callee_buf));
    if (strcmp(edge->type, "HTTP_CALLS") == 0 &&
        !cbm_service_pattern_is_http_route_literal(url, callee)) {
        return;
    }

    /* Extract method or broker */
    char method_buf[CBM_SZ_16];
    char broker_buf[CBM_SZ_64];
    const char *method =
        json_extract(edge->properties_json, "method", method_buf, sizeof(method_buf));
    const char *broker =
        json_extract(edge->properties_json, "broker", broker_buf, sizeof(broker_buf));

    /* Build Route QN */
    char route_qn[CBM_ROUTE_QN_SIZE];
    if (strcmp(edge->type, "HTTP_CALLS") == 0) {
        char cpath[CBM_SZ_256];
        snprintf(route_qn, sizeof(route_qn), "__route__%s__%s", method ? method : "ANY",
                 cbm_route_canon_path(url, cpath, sizeof(cpath)));
    } else {
        snprintf(route_qn, sizeof(route_qn), "__route__%s__%s", broker ? broker : "async", url);
    }

    /* Build properties for Route node */
    char route_props[CBM_SZ_256];
    if (method) {
        snprintf(route_props, sizeof(route_props), "{\"method\":\"%s\"}", method);
    } else if (broker) {
        snprintf(route_props, sizeof(route_props), "{\"broker\":\"%s\"}", broker);
    } else {
        snprintf(route_props, sizeof(route_props), "{}");
    }

    /* Create or find Route node (deduped by QN) */
    cbm_gbuf_upsert_node(ctx->gb, "Route", url, route_qn, "", 0, 0, route_props);
    ctx->created++;

    /* Note: we do NOT re-target the edge here because modifying edges during
     * iteration is unsafe. The edge stays pointing to the library function.
     * The URL-in-args detection in pass_parallel will create Route→handler HANDLES
     * edge separately. The caller→Route edge is created by pass_calls for
     * the sequential path; for the parallel path, the caller→library edge
     * with url_path in properties is sufficient for query_graph to find
     * the Route via: caller → HTTP_CALLS(url_path="/api/x") + Route("/api/x"). */
}

/* Extract URL path from full URL: "https://host/path/" → "/path/" */
static const char *url_path(const char *url) {
    if (!url) {
        return NULL;
    }
    const char *scheme_end = strstr(url, "://");
    if (!scheme_end) {
        return url; /* Already a path */
    }
    const char *path = strchr(scheme_end + RN_SCHEME_SKIP, '/');
    return path ? path : "/";
}

/* Route path `needle` inside URL path `hay`, ending where a segment does:
 * `/items` is in `/api/items` and `/items/42`; `/a` is not in `/acidjunk`
 * (fastapi: a `/a` prefix route matched every github.com/a... URL). */
static bool path_has_route(const char *hay, const char *needle) {
    size_t n = strlen(needle);
    if (n == 0) {
        return false;
    }
    for (const char *p = strstr(hay, needle); p; p = strstr(p + SKIP_ONE, needle)) {
        char c = p[n];
        bool start = needle[0] == '/' || p == hay || p[-SKIP_ONE] == '/';
        bool end = needle[n - SKIP_ONE] == '/' || c == '\0' || c == '/' || c == '?' || c == '#';
        if (start && end) {
            return true;
        }
    }
    return false;
}

/* A route prefix's segments (`items`, `api/v1`) as whole segments of a file
 * path: `app/routers/items.py`, `items/views.py`; `a` is not in
 * `docs_src/app_testing/main.py`. */
static bool file_has_segments(const char *path, const char *segs) {
    size_t n = strlen(segs);
    if (n == 0) {
        return false;
    }
    for (const char *p = strstr(path, segs); p; p = strstr(p + SKIP_ONE, segs)) {
        char c = p[n];
        bool start = p == path || p[-SKIP_ONE] == '/';
        bool end = segs[n - SKIP_ONE] == '/' || c == '\0' || c == '/' || c == '.';
        if (start && end) {
            return true;
        }
    }
    return false;
}

/* Check if a trailing dash-segment is a hash/project-number (strippable).
 * Returns true if the segment is short alphanumeric but not a meaningful word. */
static bool is_hash_segment(const char *seg, size_t slen) {
    if (slen > RN_MAX_SCHEME || slen == 0) {
        return false;
    }
    int has_letter = 0;
    for (size_t si = 0; si < slen; si++) {
        if (!((seg[si] >= '0' && seg[si] <= '9') || (seg[si] >= 'a' && seg[si] <= 'z'))) {
            return false;
        }
        if (seg[si] >= 'a' && seg[si] <= 'z') {
            has_letter = SKIP_ONE;
        }
    }
    /* Don't strip meaningful words (>=3 chars with letters like "api", "endpoint") */
    return !(has_letter && slen >= RN_MIN_SCHEME);
}

/* Strip up to 2 trailing hash/project-number segments from a Cloud Run hostname. */
static void strip_cloud_run_suffixes(char *hostname) {
    for (int strip = 0; strip < RN_STRIP_PASSES; strip++) {
        char *last_dash = strrchr(hostname, '-');
        if (!last_dash) {
            break;
        }
        if (!is_hash_segment(last_dash + SKIP_ONE, strlen(last_dash + SKIP_ONE))) {
            break;
        }
        *last_dash = '\0';
    }
}

/* Extract service name from Cloud Run URL hostname.
 * "my-svc-ab12cd34ef-uc.a.run.app/path" → "my-svc" */
static const char *extract_service_name(const char *url, char *buf, int bufsz) {
    if (!url) {
        return NULL;
    }
    const char *scheme_end = strstr(url, "://");
    if (!scheme_end) {
        return NULL;
    }
    const char *host_start = scheme_end + RN_SCHEME_SKIP;
    const char *end = host_start;
    while (*end && *end != '.' && *end != '/') {
        end++;
    }
    int hlen = (int)(end - host_start);
    if (hlen <= 0 || hlen >= bufsz) {
        return NULL;
    }

    char tmp[CBM_SZ_256];
    if (hlen >= (int)sizeof(tmp)) {
        return NULL;
    }
    memcpy(tmp, host_start, (size_t)hlen);
    tmp[hlen] = '\0';

    strip_cloud_run_suffixes(tmp);

    snprintf(buf, (size_t)bufsz, "%s", tmp);
    return buf;
}

/* Phase 2: Match infra Route URLs to handler Route nodes by URL path + service name. */
/* Check if a Route QN indicates an infra/async/broker Route (not a handler). */
static bool is_broker_route(const char *qn) {
    static const char *const prefixes[] = {
        "__route__infra__", "__route__pubsub__",          "__route__cloud_tasks__",
        "__route__async__", "__route__cloud_scheduler__", "__route__kafka__",
        "__route__sqs__",   "__route__ingress__"};
    if (!qn) {
        return false;
    }
    for (int i = 0; i < (int)(sizeof(prefixes) / sizeof(prefixes[0])); i++) {
        if (strstr(qn, prefixes[i]) == qn) {
            return true;
        }
    }
    return false;
}

/* Try to match a single infra Route to a handler Route and create HANDLES bridge.
 * Returns 1 if matched, 0 otherwise. */
/* Total order over candidates, so "which handler" never depends on the order
 * nodes happened to land in the graph buffer. Qualified names are unique per
 * node, so this is a tie-break that always decides; a NULL name sorts last and
 * therefore only wins when nothing else matched. */
static bool infra_candidate_is_better(const cbm_gbuf_node_t *candidate,
                                      const cbm_gbuf_node_t *best) {
    if (!best) {
        return true;
    }
    if (!candidate->qualified_name) {
        return false;
    }
    if (!best->qualified_name) {
        return true;
    }
    return strcmp(candidate->qualified_name, best->qualified_name) < 0;
}

static int match_one_infra_route(cbm_gbuf_t *gb, const cbm_gbuf_node_t *infra,
                                 const char *infra_path, const char *svc_name,
                                 const cbm_gbuf_node_t **all_routes, int route_count) {
    /* The FIRST match in array order used to win, and that array is in graph
     * buffer insertion order — parallel worker interleaving. Two runs of the
     * same corpus linked the same infra route to different handlers, so the
     * HANDLES edge set moved between runs (kubernetes, 2026-09-18: 229 vs 242
     * HANDLES with an identical node set). Collect the best candidate under a
     * total order instead, and match on it. */
    const cbm_gbuf_node_t *best = NULL;
    for (int j = 0; j < route_count; j++) {
        const cbm_gbuf_node_t *handler_route = all_routes[j];
        if (is_broker_route(handler_route->qualified_name)) {
            continue;
        }
        int file_matches = (handler_route->file_path != NULL &&
                            strstr(handler_route->file_path, svc_name) != NULL);
        int is_prefix_route =
            (handler_route->qualified_name != NULL &&
             strncmp(handler_route->qualified_name, "__route__ANY__", SLEN("__route__ANY__")) == 0);
        if (!file_matches && !is_prefix_route) {
            continue;
        }
        const char *handler_name = handler_route->name;
        if (!handler_name) {
            continue;
        }
        const char *handler_path = strchr(handler_name, '/');
        if (!handler_path) {
            continue;
        }

        int path_match =
            (strlen(handler_path) > SKIP_ONE && path_has_route(infra_path, handler_path)) ||
            (strlen(infra_path) > SKIP_ONE && path_has_route(handler_path, infra_path));
        /* a root route stands for a URL's service only when its file is that
         * service's; any prefix or ANY route at `/` matched every URL (a docs
         * site's chat link took the root handlers) */
        int root_svc_match = file_matches && strcmp(handler_path, "/") == 0;
        if (path_match || root_svc_match) {
            if (infra_candidate_is_better(handler_route, best)) {
                best = handler_route;
            }
        }
    }
    if (!best) {
        return 0;
    }
    const cbm_gbuf_edge_t **fn_handles = NULL;
    int fn_hcount = 0;
    cbm_gbuf_find_edges_by_target_type(gb, best->id, "HANDLES", &fn_handles, &fn_hcount);
    for (int fh = 0; fh < fn_hcount; fh++) {
        cbm_gbuf_insert_edge(gb, fn_handles[fh]->source_id, infra->id, "HANDLES",
                             "{\"source\":\"infra_match\"}");
    }
    return SKIP_ONE;
}

/* Phase 2: Match infra Route URLs to handler Route nodes by URL path + service name. */
static void match_infra_routes(cbm_gbuf_t *gb) {
    const cbm_gbuf_node_t **all_routes = NULL;
    int route_count = 0;
    if (cbm_gbuf_find_by_label(gb, "Route", &all_routes, &route_count) != 0 || route_count == 0) {
        return;
    }

    int matched = 0;

    for (int i = 0; i < route_count; i++) {
        const cbm_gbuf_node_t *infra = all_routes[i];
        if (!infra->qualified_name ||
            strncmp(infra->qualified_name, "__route__infra__", SLEN("__route__infra__")) != 0) {
            continue;
        }
        if (!infra->name || !strstr(infra->name, "://")) {
            continue;
        }

        const char *infra_path = url_path(infra->name);
        char svc_buf[CBM_SZ_128];
        const char *svc_name = extract_service_name(infra->name, svc_buf, sizeof(svc_buf));
        if (!infra_path || !svc_name) {
            continue;
        }

        matched += match_one_infra_route(gb, infra, infra_path, svc_name, all_routes, route_count);
    }

    if (matched > 0) {
        char buf[CBM_SZ_16];
        snprintf(buf, sizeof(buf), "%d", matched);
        cbm_log_info("pass.route_match", "infra_matched", buf);
    }
}

/* A client interface method's declared request (Retrofit): an HTTP_CALLS edge
 * to the Route, with the url_path/method properties a call site's edge carries,
 * so the endpoint is matched to its server like any other outbound call. */
static void emit_client_route_call(cbm_gbuf_t *gb, int64_t func_id, const char *path,
                                   const char *method) {
    const char *rm = method ? method : "ANY";
    char route_qn[CBM_ROUTE_QN_SIZE];
    char cpath[CBM_SZ_256];
    snprintf(route_qn, sizeof(route_qn), "__route__%s__%s", rm,
             cbm_route_canon_path(path, cpath, sizeof(cpath)));
    char esc_m[CBM_SZ_128];
    cbm_json_escape(esc_m, sizeof(esc_m), rm);
    char rprops[CBM_SZ_256];
    (void)snprintf(rprops, sizeof(rprops), "{\"method\":\"%s\"}", esc_m);
    int64_t route_id = cbm_gbuf_upsert_node(gb, "Route", path, route_qn, "", 0, 0, rprops);
    char esc_p[CBM_SZ_512];
    cbm_json_escape(esc_p, sizeof(esc_p), path);
    char eprops[CBM_SZ_1K];
    (void)snprintf(eprops, sizeof(eprops),
                   "{\"callee\":\"%s\",\"url_path\":\"%s\",\"method\":\"%s\"}", esc_m, esc_p,
                   esc_m);
    cbm_gbuf_insert_edge(gb, func_id, route_id, "HTTP_CALLS", eprops);
}

void cbm_pipeline_emit_def_route(cbm_gbuf_t *gb, int64_t func_id, const CBMDefinition *def,
                                 const char *rel) {
    if (def->client_route_path && def->client_route_path[0]) {
        emit_client_route_call(gb, func_id, def->client_route_path, def->route_method);
        return;
    }
    if (!def->route_path || def->route_path[0] == '\0') {
        return;
    }
    /* A Route shares its QN with the Routes of unmarked handlers: a definition
     * only typed rules reach adds none, as in ensure_one_decorator_route. */
    if (cbm_def_props_typed_only(def->extra_props)) {
        return;
    }
    const char *rm = def->route_method ? def->route_method : "ANY";
    char route_qn[CBM_ROUTE_QN_SIZE];
    char cpath[CBM_SZ_256];
    snprintf(route_qn, sizeof(route_qn), "__route__%s__%s", rm,
             cbm_route_canon_path(def->route_path, cpath, sizeof(cpath)));
    char rprops[CBM_SZ_256];
    char esc_m[CBM_SZ_128];
    cbm_json_escape(esc_m, sizeof(esc_m), rm);
    (void)snprintf(rprops, sizeof(rprops), "{\"method\":\"%s\",\"source\":\"decorator\"}", esc_m);
    int64_t route_id = cbm_gbuf_upsert_node(gb, "Route", def->route_path, route_qn,
                                            def->file_path ? def->file_path : rel, 0, 0, rprops);
    char hprops[CBM_SZ_1K]; /* must exceed escaped value + wrapper or snprintf cuts the
                               closing brace */
    char esc_h[CBM_SZ_512];
    cbm_json_escape(esc_h, sizeof(esc_h), def->qualified_name);
    (void)snprintf(hprops, sizeof(hprops), "{\"handler\":\"%s\"}", esc_h);
    cbm_gbuf_insert_edge(gb, func_id, route_id, "HANDLES", hprops);
}

bool cbm_pipeline_emit_route_registration(cbm_gbuf_t *gb, int64_t source_id, int64_t route_id,
                                          const char *callee, const char *path,
                                          const cbm_gbuf_node_t *handler) {
    char esc_callee[CBM_SZ_256]; /* sliced source text: escape quotes/newlines */
    char esc_path[CBM_SZ_512];
    char props[CBM_SZ_1K];
    cbm_json_escape(esc_callee, sizeof(esc_callee), callee);
    cbm_json_escape(esc_path, sizeof(esc_path), path);
    (void)snprintf(props, sizeof(props),
                   "{\"callee\":\"%s\",\"url_path\":\"%s\"," CBM_ROUTE_REGISTRATION_PROP "}",
                   esc_callee, esc_path);
    bool emitted = cbm_gbuf_insert_edge(gb, source_id, route_id, "CALLS", props) > 0;
    if (handler && handler->qualified_name) {
        char esc_handler[CBM_SZ_512];
        cbm_json_escape(esc_handler, sizeof(esc_handler), handler->qualified_name);
        (void)snprintf(props, sizeof(props), "{\"handler\":\"%s\"}", esc_handler);
        cbm_gbuf_insert_edge(gb, handler->id, route_id, "HANDLES", props);
        cbm_gbuf_note_handler(gb, source_id, route_id, handler->qualified_name);
    }
    return emitted;
}

/* Phase 2a: Ensure all functions with route_path properties have Route+HANDLES edges.
 * During incremental indexing, only changed files get Route nodes from extraction.
 * This pass scans ALL Function/Method nodes and creates missing Route+HANDLES. */
/* Extract the string property `key` of a parsed properties object into buf,
 * with its escapes decoded. Returns true if found: a non-empty string with no
 * NUL that fits buf. Nothing is copied otherwise. */
static bool extract_json_prop(yyjson_val *root, const char *key, char *buf, size_t bufsz) {
    yyjson_val *val = yyjson_obj_get(root, key);
    const char *str = yyjson_get_str(val);
    size_t len = yyjson_get_len(val);
    if (!str || len == 0 || len >= bufsz || memchr(str, '\0', len)) {
        return false;
    }
    memcpy(buf, str, len + SKIP_ONE);
    return true;
}

/* The Route a definition's own decorator, annotation or file makes. */
typedef struct {
    char path[CBM_SZ_256]; /* empty when it does not fit; the QN takes any length */
    char method[CBM_SZ_16];
    char qn[CBM_ROUTE_QN_SIZE];
} decorator_route_t;

/* Read it from the properties of the definition's node; false for none. */
static bool decorator_route(const char *properties_json, decorator_route_t *out) {
    /* Most nodes carry no route: skip them before parsing their properties. */
    if (!properties_json || !strstr(properties_json, "\"route_path\"")) {
        return false;
    }
    /* Properties hold source text as its bytes, which need not be UTF-8. */
    yyjson_doc *doc =
        yyjson_read(properties_json, strlen(properties_json), YYJSON_READ_ALLOW_INVALID_UNICODE);
    yyjson_val *root = yyjson_doc_get_root(doc);
    (void)snprintf(out->method, sizeof(out->method), "ANY");
    const char *path = yyjson_get_str(yyjson_obj_get(root, "route_path"));
    bool routed = path && path[0] == '/';
    if (!extract_json_prop(root, "route_path", out->path, sizeof(out->path))) {
        out->path[0] = '\0';
    }
    if (routed) {
        extract_json_prop(root, "route_method", out->method, sizeof(out->method));
    }
    char cpath[CBM_SZ_256]; /* cut as cbm_pipeline_emit_def_route cuts it */
    (void)snprintf(out->qn, sizeof(out->qn), "__route__%s__%s", out->method,
                   routed ? cbm_route_canon_path(path, cpath, sizeof(cpath)) : "");
    yyjson_doc_free(doc);
    return routed;
}

bool cbm_pipeline_decorates_route(const char *properties_json, const char *route_qn) {
    decorator_route_t route;
    return route_qn && decorator_route(properties_json, &route) && strcmp(route.qn, route_qn) == 0;
}

/* Process a single Function/Method node: create Route+HANDLES if it has route_path.
 * Returns 1 if a new HANDLES edge was created, 0 otherwise. */
static int ensure_one_decorator_route(cbm_gbuf_t *gb, const cbm_gbuf_node_t *func) {
    /* A Route shares its QN with the Routes of unmarked handlers: a node only
     * typed rules reach adds none (cbm.h CBM_PROP_TYPED_ONLY). */
    decorator_route_t route;
    if (!cbm_gbuf_node_name_lookup(func) || !decorator_route(func->properties_json, &route) ||
        !route.path[0]) {
        return 0;
    }
    const char *path = route.path;
    const char *method = route.method;
    const char *route_qn = route.qn;
    const cbm_gbuf_node_t *existing = cbm_gbuf_find_by_qn(gb, route_qn);

    char rprops[CBM_SZ_256];
    char esc_m[CBM_SZ_128];
    cbm_json_escape(esc_m, sizeof(esc_m), method);
    (void)snprintf(rprops, sizeof(rprops), "{\"method\":\"%s\",\"source\":\"decorator\"}", esc_m);
    int64_t route_id = cbm_gbuf_upsert_node(gb, "Route", path, route_qn,
                                            func->file_path ? func->file_path : "", 0, 0, rprops);

    if (existing) {
        const cbm_gbuf_edge_t **existing_handles = NULL;
        int eh_count = 0;
        cbm_gbuf_find_edges_by_target_type(gb, route_id, "HANDLES", &existing_handles, &eh_count);
        for (int eh = 0; eh < eh_count; eh++) {
            if (existing_handles[eh]->source_id == func->id) {
                return 0;
            }
        }
    }

    /* The same properties cbm_pipeline_emit_def_route gives the edge. */
    char hprops[CBM_SZ_1K]; /* must exceed escaped value + wrapper or snprintf cuts the
                               closing brace */
    char esc_h[CBM_SZ_512];
    cbm_json_escape(esc_h, sizeof(esc_h), func->qualified_name ? func->qualified_name : "");
    (void)snprintf(hprops, sizeof(hprops), "{\"handler\":\"%s\"}", esc_h);
    cbm_gbuf_insert_edge(gb, func->id, route_id, "HANDLES", hprops);
    return SKIP_ONE;
}

/* Phase 2a: Ensure all functions with route_path properties have Route+HANDLES edges. */
static void ensure_decorator_routes(cbm_gbuf_t *gb) {
    /* "Module" is here for Blazor: a .razor component's class is implicit, so
     * its @page route is carried by the file's Module def. Extraction's own
     * insert_def_into_gbuf is label-agnostic and creates the Route either way —
     * this backstop is what runs on an INCREMENTAL re-index, so leaving Module
     * out would make a component's Route appear on a full index and vanish the
     * next time that one file changed.
     * Bound comes from the array, not the unrelated RN_STRIP_PASSES it used to
     * borrow, so adding a label cannot silently skip it. */
    const char *labels[] = {"Function", "Method", "Module"};
    const int label_count = (int)(sizeof(labels) / sizeof(labels[0]));
    int created = 0;

    for (int li = 0; li < label_count; li++) {
        const cbm_gbuf_node_t **nodes = NULL;
        int count = 0;
        if (cbm_gbuf_find_by_label(gb, labels[li], &nodes, &count) != 0) {
            continue;
        }
        for (int i = 0; i < count; i++) {
            created += ensure_one_decorator_route(gb, nodes[i]);
        }
    }

    if (created > 0) {
        char buf[CBM_SZ_16];
        snprintf(buf, sizeof(buf), "%d", created);
        cbm_log_info("pass.ensure_decorator_routes", "created", buf);
    }
}

/* Phase 2b: Connect prefix Routes to decorator handler Functions.
 * For each prefix Route (__route__ANY__/path), find the CALLS edge leading to it
 * (from the registering file), derive the service directory, then find decorator
 * Routes in that directory tree and create HANDLES from their handler Functions
 * to the prefix Route. This bridges include_router → decorator → handler. */
/* Bridge decorator handler Functions to a prefix Route. Returns number connected. */
static int bridge_funcs_to_prefix(cbm_gbuf_t *gb, const cbm_gbuf_node_t *prefix_route,
                                  const char *registrar_path, int dir_len,
                                  const char *prefix_segs) {
    const cbm_gbuf_node_t **funcs = NULL;
    int func_count = 0;
    cbm_gbuf_find_by_label(gb, "Function", &funcs, &func_count);

    int connected = 0;
    for (int fi = 0; fi < func_count; fi++) {
        const cbm_gbuf_node_t *func = funcs[fi];
        if (!func->file_path) {
            continue;
        }
        if (strncmp(func->file_path, registrar_path, (size_t)dir_len) != 0) {
            continue;
        }
        if (!func->properties_json || !strstr(func->properties_json, "\"route_path\"")) {
            continue;
        }
        if (prefix_segs && prefix_segs[0] && !file_has_segments(func->file_path, prefix_segs)) {
            continue;
        }
        if (!cbm_gbuf_node_name_lookup(func)) {
            continue; /* never a node only typed rules reach */
        }
        cbm_gbuf_insert_edge(gb, func->id, prefix_route->id, "HANDLES",
                             "{\"source\":\"prefix_decorator_bridge\"}");
        connected++;
    }
    return connected;
}

/* Phase 2b: Connect prefix Routes to decorator handler Functions. */
static void connect_prefix_to_decorators(cbm_gbuf_t *gb) {
    const cbm_gbuf_node_t **routes = NULL;
    int route_count = 0;
    if (cbm_gbuf_find_by_label(gb, "Route", &routes, &route_count) != 0) {
        return;
    }

    int connected = 0;

    for (int ri = 0; ri < route_count; ri++) {
        const cbm_gbuf_node_t *prefix_route = routes[ri];
        if (!prefix_route->qualified_name ||
            strncmp(prefix_route->qualified_name, "__route__ANY__/", SLEN("__route__ANY__/")) !=
                0) {
            continue;
        }

        const char *prefix_path = prefix_route->name;
        const char *prefix_segs =
            (prefix_path && prefix_path[0] == '/') ? prefix_path + SKIP_ONE : prefix_path;
        /* A root mount (`app.mount("/", ...)`) names no part of a handler's
         * path, so nothing tells its handlers from the rest of the directory:
         * bridging it linked every decorated function there (fastapi: 702
         * handlers to `/`, then to every infra URL through it). */
        if (!prefix_segs || !prefix_segs[0]) {
            continue;
        }

        const cbm_gbuf_edge_t **calls_in = NULL;
        int calls_count = 0;
        cbm_gbuf_find_edges_by_target_type(gb, prefix_route->id, "CALLS", &calls_in, &calls_count);

        /* Every registrar's directory, not the first CALLS edge's: their
         * order is the workers' merge order, so the first one moved between
         * runs of the same corpus. Edges dedup, so the union is order-free. */
        for (int ci = 0; ci < calls_count; ci++) {
            const cbm_gbuf_node_t *registrar = cbm_gbuf_find_by_id(gb, calls_in[ci]->source_id);
            if (!registrar || !registrar->file_path) {
                continue;
            }
            const char *last_slash = strrchr(registrar->file_path, '/');
            if (!last_slash) {
                continue;
            }
            int dir_len = (int)(last_slash - registrar->file_path) + SKIP_ONE;
            connected += bridge_funcs_to_prefix(gb, prefix_route, registrar->file_path, dir_len,
                                                prefix_segs);
        }
    }

    if (connected > 0) {
        char buf[CBM_SZ_16];
        snprintf(buf, sizeof(buf), "%d", connected);
        cbm_log_info("pass.prefix_bridge", "connected", buf);
    }
}

/* Phase 3: Create DATA_FLOWS edges by linking callers through Route to handlers.
 * For each HTTP_CALLS/ASYNC_CALLS edge (caller → Route), find the HANDLES edge
 * (handler → Route) and create DATA_FLOWS (caller → handler) with route context. */
/* Check if a direct CALLS edge already exists between two nodes */
static int has_direct_call(const cbm_gbuf_t *gb, int64_t source, int64_t target) {
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_source_type(gb, source, "CALLS", &edges, &count);
    for (int i = 0; i < count; i++) {
        if (edges[i]->target_id == target) {
            return SKIP_ONE;
        }
    }
    return 0;
}

/* Extract param_names from a node's properties_json.
 * Returns a comma-separated string in buf, or empty string. */
static void extract_param_names(const cbm_gbuf_node_t *node, char *buf, int bufsize) {
    buf[0] = '\0';
    if (!node || !node->properties_json) {
        return;
    }
    const char *p = strstr(node->properties_json, "\"param_names\":");
    if (!p) {
        return;
    }
    p = strchr(p, '[');
    if (!p) {
        return;
    }
    p++; /* skip '[' */
    const char *end = strchr(p, ']');
    if (!end || end <= p) {
        return;
    }
    int len = (int)(end - p);
    if (len >= bufsize) {
        len = bufsize - SKIP_ONE;
    }
    memcpy(buf, p, (size_t)len);
    buf[len] = '\0';
}

/* Extract the "args" JSON fragment from an edge's properties.
 * Returns pointer into the properties string (not copied). */
static const char *find_args_in_props(const char *props) {
    if (!props) {
        return NULL;
    }
    const char *p = strstr(props, "\"args\":[");
    if (!p) {
        return NULL;
    }
    return p + RN_ARGS_SKIP; /* skip "args":[ , points to first { or ] */
}

/* Append handler_params and caller_args to DATA_FLOWS props. Closes with '}'. */
static void finish_data_flow_props(char *props, size_t propsz, size_t pos,
                                   const char *handler_params, const char *args_json) {
    if (handler_params[0]) {
        int w = snprintf(props + pos, propsz - pos, ",\"handler_params\":[%s]", handler_params);
        if (w > 0) {
            pos += (size_t)w;
        }
    }
    if (args_json) {
        int w = snprintf(props + pos, propsz - pos, ",\"caller_args\":[%.*s", 400, args_json);
        if (w > 0) {
            pos += (size_t)w;
            char *close = strchr(props + (pos - (size_t)w) + RN_CALLEE_SKIP, ']');
            if (close && close < props + propsz - PAIR_LEN) {
                pos = (size_t)(close - props) + SKIP_ONE;
            }
        }
    }
    if (pos < propsz - SKIP_ONE) {
        props[pos] = '}';
        props[pos + SKIP_ONE] = '\0';
    }
}

static bool http_call_edge_has_valid_route(const cbm_gbuf_edge_t *edge) {
    char url_buf[CBM_SZ_512];
    const char *url = json_extract(edge->properties_json, "url_path", url_buf, sizeof(url_buf));
    char callee_buf[CBM_SZ_256];
    const char *callee =
        json_extract(edge->properties_json, "callee", callee_buf, sizeof(callee_buf));
    return cbm_service_pattern_is_http_route_literal(url, callee);
}

/* try_create_data_flow's refusal for a pair across the test-file boundary. */
enum { RN_FLOW_TEST_SCOPED = -2 };

/* Is this node defined in a test file, by the extraction's own per-language rule? */
static bool node_in_test_file(const cbm_gbuf_node_t *n) {
    if (!n || !n->file_path || !n->file_path[0]) {
        return false;
    }
    const char *slash = strrchr(n->file_path, '/');
    const char *base = slash ? slash + SKIP_ONE : n->file_path;
    return cbm_is_test_file(n->file_path, cbm_language_for_filename(base));
}

/* R1 + R2 (user decision, 2026-10-18): a handler defined in a test file pairs only with
 * callers in that same file, and a caller in a test file pairs only with handlers in that same
 * file. A test's request to the application, a production caller matched to a test's mock
 * server, and two tests' private mock servers pairing across files are not data flows of the
 * application. The HTTP_CALLS / HANDLES edges themselves stay; only the pairing is scoped. */
static bool data_flow_crosses_test_scope(const cbm_gbuf_t *gb, int64_t caller_id,
                                         int64_t handler_id) {
    const cbm_gbuf_node_t *caller = cbm_gbuf_find_by_id(gb, caller_id);
    const cbm_gbuf_node_t *handler = cbm_gbuf_find_by_id(gb, handler_id);
    if (!caller || !handler) {
        return false;
    }
    const char *cf = caller->file_path ? caller->file_path : "";
    const char *hf = handler->file_path ? handler->file_path : "";
    if (strcmp(cf, hf) == 0) {
        return false;
    }
    return node_in_test_file(caller) || node_in_test_file(handler);
}

/* Try to create a DATA_FLOWS edge between caller and handler via a route.
 * Returns: 1=created, 0=skipped (self/duplicate), -1=skipped (has direct call),
 * RN_FLOW_TEST_SCOPED=skipped (the pair crosses the test-file boundary, R1 + R2). */
static int try_create_data_flow(cbm_gbuf_t *gb, int64_t caller_id, int64_t handler_id,
                                const cbm_gbuf_node_t *route, const char *edge_type,
                                const char *caller_props, bool via_infra) {
    if (caller_id == handler_id) {
        return 0;
    }
    if (data_flow_crosses_test_scope(gb, caller_id, handler_id)) {
        return RN_FLOW_TEST_SCOPED;
    }
    if (has_direct_call(gb, caller_id, handler_id)) {
        return CBM_NOT_FOUND;
    }

    const char *args_json = find_args_in_props(caller_props);
    const cbm_gbuf_node_t *handler_node = cbm_gbuf_find_by_id(gb, handler_id);
    char handler_params[CBM_SZ_512];
    extract_param_names(handler_node, handler_params, sizeof(handler_params));

    /* Route names/QNs are sliced source text (URL strings, decorator args) and
     * can contain quotes — escape them or the edge properties JSON is
     * malformed (aborts json_extract consumers incl. integrity_check). */
    char esc_rname[CBM_SZ_256];
    char esc_rqn[CBM_SZ_512];
    cbm_json_escape(esc_rname, sizeof(esc_rname), route->name ? route->name : "");
    cbm_json_escape(esc_rqn, sizeof(esc_rqn), route->qualified_name ? route->qualified_name : "");
    char props[CBM_SZ_2K];
    int n;
    if (via_infra) {
        n = snprintf(props, sizeof(props),
                     "{\"via\":\"%s\",\"route\":\"%s\",\"edge_type\":\"%s\",\"via_infra\":true",
                     esc_rname, esc_rqn, edge_type);
    } else {
        n = snprintf(props, sizeof(props), "{\"via\":\"%s\",\"route\":\"%s\",\"edge_type\":\"%s\"",
                     esc_rname, esc_rqn, edge_type);
    }

    if (n > 0 && (size_t)n < sizeof(props) - RN_PROPS_MARGIN) {
        finish_data_flow_props(props, sizeof(props), (size_t)n, handler_params, args_json);
    }
    /* handler_params/args_json are sliced text fragments; truncation or stray
     * quotes can leave the assembled JSON malformed, which aborts every
     * json_extract consumer downstream. Validate and fall back to the minimal
     * envelope rather than persisting invalid properties. */
    {
        yyjson_doc *vdoc = yyjson_read(props, strlen(props), 0);
        if (!vdoc) {
            snprintf(props, sizeof(props), "{\"via\":\"%s\",\"edge_type\":\"%s\"}", esc_rname,
                     edge_type);
        } else {
            yyjson_doc_free(vdoc);
        }
    }
    cbm_gbuf_insert_edge(gb, caller_id, handler_id, "DATA_FLOWS", props);
    return SKIP_ONE;
}

/* One route's DATA_FLOWS context: its direct handlers (handler -[HANDLES]-> route) and its
 * INFRA_MAPS hops (route -[INFRA_MAPS]-> endpoint, whose handlers are reached via the endpoint).
 * The edge arrays are the graph buffer's own index arrays. Inserting DATA_FLOWS never appends to
 * a HANDLES, INFRA_MAPS, HTTP_CALLS or ASYNC_CALLS array, so they stay valid while flows are added
 * (only edge deletion rebuilds the indexes). */
typedef struct {
    cbm_gbuf_t *gb;
    const cbm_gbuf_node_t *route;
    const cbm_gbuf_edge_t **handles;
    int handles_count;
    const cbm_gbuf_edge_t **infra;
    int infra_count;
    /* The files of a scoped run (cbm_pipeline_route_data_flows_scoped): only
     * pairs with an end in one of them. NULL in a full build: every pair. */
    CBMHashTable *scope;
    int flows;
    int skipped;
    int test_scoped;
} route_flows_t;

typedef struct {
    int flows;
    int skipped;     /* the caller already CALLS the handler */
    int test_scoped; /* the pair crosses the test-file boundary (R1 + R2) */
} data_flow_stats_t;

/* A node of one of a scoped run's files. */
static bool flow_node_in_scope(const cbm_gbuf_t *gb, CBMHashTable *scope, int64_t id) {
    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_id(gb, id);
    return n && n->file_path && n->file_path[0] && cbm_ht_has(scope, n->file_path);
}

/* Whether phase 3 of a full build meets this HANDLES edge. The gRPC and
 * SvelteKit phases run after it (cbm_pipeline_post_resolve_routes_all), so
 * a full build never pairs their HANDLES; a scoped run finds them in the
 * buffer and skips them to give the same flows. */
static bool handles_seen_by_phase3(const cbm_gbuf_edge_t *handles) {
    char buf[CBM_SZ_32];
    const char *framework = json_extract(handles->properties_json, "framework", buf, sizeof(buf));
    if (framework && strcmp(framework, "sveltekit") == 0) {
        return false;
    }
    const char *via = json_extract(handles->properties_json, "via", buf, sizeof(buf));
    return !via || (strcmp(via, "proto_rpc") != 0 && strcmp(via, CBM_GRPC_VIA_NAME) != 0 &&
                    strcmp(via, CBM_GRPC_VIA_PATH) != 0 && strcmp(via, CBM_GRPC_VIA_SERVER) != 0);
}

static void route_flow_add(route_flows_t *rf, const cbm_gbuf_edge_t *caller, int64_t handler_id,
                           const char *edge_type, bool via_infra) {
    if (rf->scope && !flow_node_in_scope(rf->gb, rf->scope, caller->source_id) &&
        !flow_node_in_scope(rf->gb, rf->scope, handler_id)) {
        return; /* neither end changed: the flow a full build makes is on disk */
    }
    int rc = try_create_data_flow(rf->gb, caller->source_id, handler_id, rf->route, edge_type,
                                  caller->properties_json, via_infra);
    if (rc > 0) {
        rf->flows++;
    } else if (rc == RN_FLOW_TEST_SCOPED) {
        rf->test_scoped++;
    } else if (rc < 0) {
        rf->skipped++;
    }
}

/* DATA_FLOWS from one caller edge to every handler of the route, direct and via infra. */
static void caller_data_flows(route_flows_t *rf, const cbm_gbuf_edge_t *caller,
                              const char *edge_type) {
    for (int hi = 0; hi < rf->handles_count; hi++) {
        if (rf->scope && !handles_seen_by_phase3(rf->handles[hi])) {
            continue;
        }
        route_flow_add(rf, caller, rf->handles[hi]->source_id, edge_type, false);
    }
    for (int ie = 0; ie < rf->infra_count; ie++) {
        const cbm_gbuf_edge_t **ep_handles = NULL;
        int ep_hcount = 0;
        cbm_gbuf_find_edges_by_target_type(rf->gb, rf->infra[ie]->target_id, "HANDLES", &ep_handles,
                                           &ep_hcount);
        for (int eh = 0; eh < ep_hcount; eh++) {
            if (rf->scope && !handles_seen_by_phase3(ep_handles[eh])) {
                continue;
            }
            route_flow_add(rf, caller, ep_handles[eh]->source_id, edge_type, true);
        }
    }
}

/* Create DATA_FLOWS between EVERY caller (HTTP_CALLS + ASYNC_CALLS) and EVERY handler of one
 * route node.
 *
 * Callers were copied into a 64-slot buffer and infra handlers into a 32-slot one, each keeping the
 * first entries in edge-insertion order -- i.e. in parallel worker interleaving. Which DATA_FLOWS
 * existed therefore changed between two indexes of the same tree with the same binary
 * (thingsboard, 2026-10-17), and every caller past the 64th lost its flow outright. The flow set
 * is now the full caller x handler product. A (caller, handler) pair reached twice -- through two
 * routes, or directly and via infra -- keeps the order-free property winner of
 * cbm_gbuf_insert_edge. */
static void create_route_data_flows(cbm_gbuf_t *gb, const cbm_gbuf_node_t *route,
                                    data_flow_stats_t *st, CBMHashTable *scope) {
    route_flows_t rf = {.gb = gb, .route = route, .scope = scope};
    cbm_gbuf_find_edges_by_target_type(gb, route->id, "HANDLES", &rf.handles, &rf.handles_count);
    cbm_gbuf_find_edges_by_source_type(gb, route->id, "INFRA_MAPS", &rf.infra, &rf.infra_count);

    const cbm_gbuf_edge_t **http_edges = NULL;
    int http_count = 0;
    cbm_gbuf_find_edges_by_target_type(gb, route->id, "HTTP_CALLS", &http_edges, &http_count);
    for (int i = 0; i < http_count; i++) {
        if (http_call_edge_has_valid_route(http_edges[i])) {
            caller_data_flows(&rf, http_edges[i], "HTTP_CALLS");
        }
    }
    const cbm_gbuf_edge_t **async_edges = NULL;
    int async_count = 0;
    cbm_gbuf_find_edges_by_target_type(gb, route->id, "ASYNC_CALLS", &async_edges, &async_count);
    for (int i = 0; i < async_count; i++) {
        caller_data_flows(&rf, async_edges[i], "ASYNC_CALLS");
    }
    st->flows += rf.flows;
    st->skipped += rf.skipped;
    st->test_scoped += rf.test_scoped;
}

/* Find the enclosing proto service for a function by file + line range. */
static const cbm_gbuf_node_t *find_enclosing_service(const cbm_gbuf_node_t *fn,
                                                     const cbm_gbuf_node_t **services,
                                                     int svc_count) {
    for (int s = 0; s < svc_count; s++) {
        if (strcmp(fn->file_path, services[s]->file_path) != 0) {
            continue;
        }
        if (fn->start_line >= services[s]->start_line && fn->end_line <= services[s]->end_line) {
            return services[s];
        }
    }
    return NULL;
}

bool cbm_pipeline_grpc_service(const cbm_gbuf_node_t *node, char *out, size_t out_size) {
    return node && json_extract(node->properties_json, CBM_PROP_GRPC_SERVICE, out, (int)out_size) &&
           out[0];
}

/* The Route key of a service known by its full proto name; one without a package
 * gets a leading dot, which sets it apart from the short key. */
void cbm_pipeline_grpc_route_qn(char *out, size_t out_size, const char *full_name,
                                const char *method) {
    snprintf(out, out_size, CBM_GRPC_ROUTE_PREFIX "%s%s/%s", strchr(full_name, '.') ? "" : ".",
             full_name, method);
}

/* Whether `name` can be a proto name; a service may be dotted. */
static bool grpc_proto_name(const char *name, bool dotted) {
    for (const char *p = name; *p; p++) {
        if (!isalnum((unsigned char)*p) && *p != '_' &&
            !(dotted && *p == '.' && p > name && p[-1] != '.' && p[1])) {
            return false;
        }
    }
    return name[0] != '\0';
}

/* The service a constant of another file names: `Name` of the caller's package,
 * or `pkg.Name` of an imported one. */
static bool go_constant_service(const cbm_gbuf_t *graph, const char *expr, const char *module_qn,
                                const char **imp_keys, const char **imp_vals, int imp_count,
                                char *out, size_t out_size) {
    const char *dot = strchr(expr, '.');
    const cbm_gbuf_node_t *node = NULL;
    char qn[CBM_SZ_1K];
    if (!dot && module_qn) {
        snprintf(qn, sizeof(qn), "%s.%s", module_qn, expr);
        node = cbm_gbuf_find_by_qn(graph, qn);
    }
    for (int i = 0; dot && i < imp_count && !node; i++) {
        size_t len = (size_t)(dot - expr);
        if (imp_keys[i] && imp_vals[i] && strlen(imp_keys[i]) == len &&
            memcmp(imp_keys[i], expr, len) == 0) {
            snprintf(qn, sizeof(qn), "%s%s", imp_vals[i], dot);
            node = cbm_gbuf_find_by_qn(graph, qn);
        }
    }
    return node && strcmp(node->label, "Variable") == 0 &&
           cbm_pipeline_grpc_service(node, out, out_size);
}

void cbm_pipeline_emit_go_kit_grpc(cbm_gbuf_t *out, const cbm_gbuf_t *graph,
                                   const cbm_gbuf_node_t *source, const CBMCall *call,
                                   const char *module_qn, const char **imp_keys,
                                   const char **imp_vals, int imp_count) {
    if (!call->go_kit_grpc_client) {
        return;
    }
    const CBMCallArg *service_arg = &call->args[1];
    const char *method = call->args[2].value;
    const char *service = service_arg->value;
    char constant[CBM_SZ_256];
    if (!service && service_arg->expr &&
        go_constant_service(graph, service_arg->expr, module_qn, imp_keys, imp_vals, imp_count,
                            constant, sizeof(constant))) {
        service = constant;
    }
    if (!service || !method || !grpc_proto_name(service, true) || !grpc_proto_name(method, false) ||
        strlen(service) + strlen(method) >= CBM_SZ_256) {
        return;
    }
    char name[CBM_SZ_512];
    snprintf(name, sizeof(name), "%s/%s", service, method);
    /* The string is the full proto name, so one without a dot is a service
     * without a package, keyed as its .proto keys it. */
    char qn[CBM_ROUTE_QN_SIZE];
    cbm_pipeline_grpc_route_qn(qn, sizeof(qn), service, method);
    int64_t route = cbm_gbuf_upsert_node(out, "Route", name, qn, "", 0, 0, "{\"source\":\"grpc\"}");
    char callee[CBM_SZ_256];
    cbm_json_escape(callee, sizeof(callee), call->callee_name);
    char props[CBM_SZ_1K];
    snprintf(props, sizeof(props),
             "{\"callee\":\"%s\",\"service\":\"%s\",\"method\":\"%s\",\"confidence\":1.00}", callee,
             service, method);
    cbm_gbuf_insert_edge(out, source->id, route, "GRPC_CALLS", props);
}

/* The files one post-resolve run covers (cbm_pipeline_post_resolve_routes). A
 * NULL scope is every file in the buffer, as the full build runs it. */
typedef struct {
    CBMHashTable *paths; /* rel_path -> non-NULL; keys borrowed from the file list */
    bool has_proto;      /* some path in scope is a .proto file */
    bool has_go;         /* some path in scope is a Go file */
    bool has_python;     /* some path in scope is a Python file */
    bool has_sveltekit;  /* some path in scope is a SvelteKit server file */
} route_scope_t;

static bool is_go_file(const char *path) {
    size_t len = path ? strlen(path) : 0;
    return len > strlen(".go") && strcmp(path + len - strlen(".go"), ".go") == 0;
}

static bool is_python_file(const char *path) {
    size_t len = path ? strlen(path) : 0;
    return len > strlen(".py") && strcmp(path + len - strlen(".py"), ".py") == 0;
}

static bool route_scope_has(const route_scope_t *scope, const char *file_path) {
    return !scope || (file_path && cbm_ht_has(scope->paths, file_path));
}

/* Phase 4: Create __grpc__ Route nodes from protobuf service definitions,
 * of the .proto files in scope. 0, or CBM_NOT_FOUND when memory ran out
 * (the full build ignores it, as it always did; a repair fails over). */
static int create_grpc_routes(cbm_gbuf_t *gb, const route_scope_t *scope) {
    if (scope && !scope->has_proto) {
        return 0;
    }
    const cbm_gbuf_node_t **classes = NULL;
    int class_count = 0;
    if (cbm_gbuf_find_by_label(gb, "Class", &classes, &class_count) != 0 || class_count == 0) {
        return 0;
    }

    /* EVERY proto service, not a fixed-size prefix of them.
     *
     * This array held 64 and the loop stopped at that many, so WHICH services
     * were considered depended on the order Class nodes happened to land in the
     * graph buffer — i.e. on parallel worker interleaving. Two indexes of the
     * same corpus with the same binary produced different __grpc__ Routes
     * (kubernetes, 2026-09-18: 5 Routes present in one run and absent from the
     * other, 4 the other way, plus their HANDLES edges). It was a silent
     * quality cut as well: every service past the 64th got no Routes at all,
     * and a repository with more than 64 services is not unusual. */
    int svc_total = 0;
    for (int i = 0; i < class_count; i++) {
        if (classes[i]->file_path && strstr(classes[i]->file_path, ".proto") &&
            route_scope_has(scope, classes[i]->file_path)) {
            svc_total++;
        }
    }
    if (svc_total == 0) {
        return 0;
    }
    const cbm_gbuf_node_t **services =
        cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)svc_total * sizeof(*services));
    if (!services) {
        return CBM_NOT_FOUND; /* the borrowed `classes` array belongs to the graph buffer */
    }
    int svc_count = 0;
    for (int i = 0; i < class_count && svc_count < svc_total; i++) {
        if (classes[i]->file_path && strstr(classes[i]->file_path, ".proto") &&
            route_scope_has(scope, classes[i]->file_path)) {
            services[svc_count++] = classes[i];
        }
    }

    const cbm_gbuf_node_t **funcs = NULL;
    int func_count = 0;
    if (cbm_gbuf_find_by_label(gb, "Function", &funcs, &func_count) != 0 || func_count == 0) {
        cbm_free(CBM_MEM_CLASS_OTHER, services);
        return 0;
    }

    int grpc_routes = 0;
    for (int f = 0; f < func_count; f++) {
        const cbm_gbuf_node_t *fn = funcs[f];
        if (!fn->file_path || !strstr(fn->file_path, ".proto") || !fn->name ||
            !cbm_gbuf_node_name_lookup(fn) || !route_scope_has(scope, fn->file_path)) {
            continue;
        }
        const cbm_gbuf_node_t *svc = find_enclosing_service(fn, services, svc_count);
        if (!svc) {
            continue;
        }
        char full[CBM_SZ_256];
        /* The property is absent when the .proto has no package. */
        const char *service = cbm_pipeline_grpc_service(svc, full, sizeof(full)) ? full : svc->name;
        char route_qn[CBM_ROUTE_QN_SIZE];
        cbm_pipeline_grpc_route_qn(route_qn, sizeof(route_qn), service, fn->name);

        char props[CBM_SZ_512];
        snprintf(props, sizeof(props), "{\"source\":\"proto\",\"service\":\"%s\"}", service);
        /* The key of a call that does not know the package. */
        char handles[CBM_SZ_1K];
        snprintf(handles, sizeof(handles),
                 "{\"via\":\"proto_rpc\",\"short\":\"" CBM_GRPC_ROUTE_PREFIX "%s/%s\"}", svc->name,
                 fn->name);

        int64_t route_id = cbm_gbuf_upsert_node(gb, "Route", fn->name, route_qn, fn->file_path,
                                                fn->start_line, fn->end_line, props);
        cbm_gbuf_insert_edge(gb, fn->id, route_id, "HANDLES", handles);
        grpc_routes++;
    }
    cbm_free(CBM_MEM_CLASS_OTHER, services);
    if (grpc_routes > 0) {
        char buf[CBM_SZ_16];
        char svc_buf[CBM_SZ_16];
        snprintf(buf, sizeof(buf), "%d", grpc_routes);
        snprintf(svc_buf, sizeof(svc_buf), "%d", svc_count);
        cbm_log_info("pass.route_nodes.grpc", "routes", buf, "services", svc_buf);
    }
    return 0;
}

/* -- gRPC servers --
 * A Go server embeds the generated Unimplemented<X>Server, a Python one has the
 * base <X>Servicer (CBM_PROP_GRPC_SERVES), and the methods that belong to the
 * service handle the service's Routes. */

/* Whether `text` names something of package `alias` ("*cartpb.Cart"). */
static bool go_text_names_package(const char *text, const char *alias) {
    size_t len = strlen(alias);
    for (const char *p = text; (p = strstr(p, alias)) != NULL; p += len) {
        bool starts = p == text || !(isalnum((unsigned char)p[-1]) || p[-1] == '_' || p[-1] == '.');
        if (starts && p[len] == '.') {
            return true;
        }
    }
    return false;
}

/* Whether a Go method has the signature protoc-gen-go-grpc gives an rpc of
 * service `name`, whose generated package the file imports as `alias`:
 *   (context.Context, *Request) (*Response, error)
 *   ([*Request,] <alias>.<name>_<Method>Server) error
 *   ([*Request,] grpc.ServerStreamingServer[Response]) error, and its kin
 * with a type of that package. This is the evidence when the list of rpcs is in
 * another module. */
static bool go_grpc_rpc_signature(const cbm_gbuf_node_t *method, const char *name,
                                  const char *alias) {
    const char *json = method->properties_json;
    yyjson_doc *doc = yyjson_read(json, strlen(json), YYJSON_READ_ALLOW_INVALID_UNICODE);
    yyjson_val *root = yyjson_doc_get_root(doc);
    const char *signature = yyjson_get_str(yyjson_obj_get(root, "signature"));
    const char *result = yyjson_get_str(yyjson_obj_get(root, "return_type"));
    yyjson_val *types = yyjson_obj_get(root, "param_types");
    size_t params = yyjson_arr_size(types);
    const char *first = yyjson_get_str(yyjson_arr_get_first(types));
    const char *last = yyjson_get_str(yyjson_arr_get_last(types));
    bool matches = false;
    if (signature && result && first && last && params <= 2 &&
        (go_text_names_package(signature, alias) || go_text_names_package(result, alias))) {
        size_t len = strcspn(result, ")");
        const char *comma = strchr(result, ',');
        bool error = len >= strlen("error") &&
                     strncmp(result + len - strlen("error"), "error", strlen("error")) == 0;
        if (comma) {
            const char *star = strchr(result, '*');
            matches = error && params == 2 && strcmp(first, "context.Context") == 0 &&
                      strchr(signature, '*') && star && star < comma && !strchr(comma + 1, ',');
        } else {
            char stream[CBM_SZ_512];
            snprintf(stream, sizeof(stream), "%s.%s_%sServer", alias, name, method->name);
            matches = error &&
                      (strcmp(last, stream) == 0 || (strncmp(last, "grpc.", strlen("grpc.")) == 0 &&
                                                     strstr(last, "StreamingServer") != NULL));
        }
    }
    yyjson_doc_free(doc);
    return matches;
}

/* The generated Unimplemented<name>Server in the project that `path` imports,
 * or that is in the directory of `server` when `path` is empty; else NULL. */
static const cbm_gbuf_node_t *go_grpc_server_base(const cbm_gbuf_t *gb,
                                                  const cbm_gbuf_node_t *server, const char *name,
                                                  const char *path) {
    char type[CBM_SZ_256];
    snprintf(type, sizeof(type), "Unimplemented%sServer", name);
    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    if (cbm_gbuf_find_by_name(gb, type, &nodes, &count) != 0) {
        return NULL;
    }
    const cbm_gbuf_node_t *best = NULL;
    size_t best_len = 0;
    size_t path_len = strlen(path);
    for (int i = 0; i < count; i++) {
        const char *file = nodes[i]->file_path;
        const char *slash = file ? strrchr(file, '/') : NULL;
        size_t len = slash ? (size_t)(slash - file) : 0;
        if (!file || strcmp(nodes[i]->label, "Struct") != 0) {
            continue;
        }
        if (!path_len) {
            const char *own = strrchr(server->file_path, '/');
            size_t own_len = own ? (size_t)(own - server->file_path) : 0;
            if (len == own_len && strncmp(file, server->file_path, len) == 0) {
                return nodes[i];
            }
            continue;
        }
        /* The import path ends in the directory: "example.com/shop/gen/cartpb". */
        if (len > best_len && len <= path_len && memcmp(path + path_len - len, file, len) == 0 &&
            (len == path_len || path[path_len - len - SKIP_ONE] == '/')) {
            best = nodes[i];
            best_len = len;
        }
    }
    return best;
}

/* Whether a Python method looks like an rpc of a servicer: a capital first
 * letter, as .proto names have and Python methods do not, and (self, request,
 * context). The evidence when the generated file is not in the project. */
static bool py_grpc_rpc_signature(const cbm_gbuf_node_t *method) {
    const char *json = method->properties_json;
    if (!json || !isupper((unsigned char)method->name[0])) {
        return false;
    }
    yyjson_doc *doc = yyjson_read(json, strlen(json), YYJSON_READ_ALLOW_INVALID_UNICODE);
    const char *text = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "signature"));
    int depth = 0;
    int params = 0;
    bool inside = false; /* past the first character of a parameter */
    bool plain = true;   /* no *args, bare * or static method */
    for (const char *p = text; plain && p && *p; p++) {
        if (depth == SKIP_ONE && *p == ',') {
            inside = false;
        } else if (depth == SKIP_ONE && !inside && !isspace((unsigned char)*p) && *p != ')') {
            plain = (isalpha((unsigned char)*p) || *p == '_') &&
                    (params > 0 || strncmp(p, "self", strlen("self")) == 0);
            inside = true;
            params++;
        }
        depth += strchr("([{", *p) ? SKIP_ONE : strchr(")]}", *p) ? -SKIP_ONE : 0;
    }
    yyjson_doc_free(doc);
    return plain && params == 3;
}

/* The generated class <name>Servicer in the project that `module` names in the
 * file of `server`: next to that file, else the only one the name fits. */
static const cbm_gbuf_node_t *py_grpc_server_base(const cbm_gbuf_t *gb,
                                                  const cbm_gbuf_node_t *server, const char *name,
                                                  const char *module) {
    module += strspn(module, ".");
    char tail[CBM_SZ_2K];
    snprintf(tail, sizeof(tail), ".%s.%sServicer", module, name);
    size_t tail_len = strlen(tail);
    const char *end = server->qualified_name + strlen(server->qualified_name);
    for (int up = 0; up < 2 && end > server->qualified_name;) { /* the class, its module */
        up += *--end == '.';
    }
    size_t package_len = (size_t)(end - server->qualified_name);
    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    if (cbm_gbuf_find_by_name(gb, strrchr(tail, '.') + SKIP_ONE, &nodes, &count) != 0) {
        return NULL;
    }
    const cbm_gbuf_node_t *found = NULL;
    int fits = 0;
    for (int i = 0; i < count; i++) {
        const char *qn = nodes[i]->qualified_name;
        size_t len = qn ? strlen(qn) : 0;
        if (len <= tail_len || strcmp(qn + len - tail_len, tail) != 0) {
            continue;
        }
        if (len - tail_len == package_len &&
            strncmp(qn, server->qualified_name, package_len) == 0) {
            return nodes[i];
        }
        found = nodes[i];
        fits++;
    }
    return fits == SKIP_ONE ? found : NULL;
}

/* The HANDLES edge from a method to the Route of its rpc. `full` is the full
 * proto name the generated base gives, keyed as a .proto service and a client
 * of it are (cbm_pipeline_grpc_route_qn: a leading dot when it has no package);
 * NULL when the package is not known, and then the Route has the short key of
 * `name`, the service without its package, and the edge keeps `path`, the import
 * path of the generated code (CBM_GRPC_GO_PACKAGE), when there is one. */
static void grpc_handle(cbm_gbuf_t *gb, const cbm_gbuf_node_t *method, const char *full,
                        const char *name, const char *path) {
    char route_qn[CBM_ROUTE_QN_SIZE];
    char handles[CBM_SZ_2K] = "{\"via\":\"" CBM_GRPC_VIA_SERVER "\"}";
    if (full) {
        cbm_pipeline_grpc_route_qn(route_qn, sizeof(route_qn), full, method->name);
        snprintf(handles, sizeof(handles),
                 "{\"via\":\"" CBM_GRPC_VIA_SERVER "\",\"short\":\"" CBM_GRPC_ROUTE_PREFIX
                 "%s/%s\"}",
                 name, method->name);
    } else {
        snprintf(route_qn, sizeof(route_qn), CBM_GRPC_ROUTE_PREFIX "%s/%s", name, method->name);
        if (path[0] && !strpbrk(path, "\"\\")) {
            snprintf(handles, sizeof(handles),
                     "{\"via\":\"" CBM_GRPC_VIA_SERVER "\",\"" CBM_GRPC_GO_PACKAGE "\":\"%s\"}",
                     path);
        }
    }
    int64_t method_id = method->id;
    /* A .proto rpc's Route keeps its file; a new one is as a call makes it. */
    const cbm_gbuf_node_t *route = cbm_gbuf_find_by_qn(gb, route_qn);
    char route_name[CBM_SZ_512];
    snprintf(route_name, sizeof(route_name), "%s/%s", full ? full : name, method->name);
    int64_t route_id = route ? route->id
                             : cbm_gbuf_upsert_node(gb, "Route", route_name, route_qn, "", 0, 0,
                                                    "{\"source\":\"grpc\"}");
    cbm_gbuf_insert_edge(gb, method_id, route_id, "HANDLES", handles);
}

/* Link `method` of the type `server` to the rpcs it serves. The generated
 * base lists them when it is in the project; else the signature must tell, and
 * two services it may belong to give none. */
static int grpc_link_method(cbm_gbuf_t *gb, const cbm_gbuf_node_t *method,
                            const cbm_gbuf_node_t *server, char *serves) {
    int links = 0;
    bool python = is_python_file(method->file_path);
    char guess[CBM_SZ_256] = "";
    char guess_path[CBM_SZ_1K] = "";
    int guesses = 0;
    char *save = NULL;
    for (char *row = strtok_r(serves, "|", &save); row; row = strtok_r(NULL, "|", &save)) {
        char name[CBM_SZ_256];
        char alias[CBM_SZ_256] = "";
        char path[CBM_SZ_1K] = "";
        if (sscanf(row, "%255s %255s %1023s", name, alias, path) < SKIP_ONE) {
            continue;
        }
        const cbm_gbuf_node_t *base = python ? py_grpc_server_base(gb, server, name, path)
                                             : go_grpc_server_base(gb, server, name, path);
        if (base) {
            char rpc[CBM_SZ_2K];
            snprintf(rpc, sizeof(rpc), "%s.%s", base->qualified_name, method->name);
            if (cbm_gbuf_find_by_qn(gb, rpc)) {
                char full[CBM_SZ_256];
                bool packaged = cbm_pipeline_grpc_service(base, full, sizeof(full));
                grpc_handle(gb, method, packaged ? full : NULL, name, "");
                links++;
            }
        } else if (python ? py_grpc_rpc_signature(method)
                          : alias[0] && go_grpc_rpc_signature(method, name, alias)) {
            snprintf(guess, sizeof(guess), "%s", name);
            /* a Python row holds a module there, no Go package */
            snprintf(guess_path, sizeof(guess_path), "%s", python ? "" : path);
            guesses++;
        }
    }
    /* A Python signature does not name the service: one that lists it goes first. */
    if (guesses == SKIP_ONE && !(python && links > 0)) {
        grpc_handle(gb, method, NULL, guess, guess_path);
        links++;
    }
    return links;
}

/* The second half of phase 4: HANDLES from the methods, in the files in scope,
 * that serve a gRPC rpc. A test's server is no handler of the project. */
static void create_grpc_handles(cbm_gbuf_t *gb, const route_scope_t *scope) {
    const cbm_gbuf_node_t **methods = NULL;
    int count = 0;
    if ((scope && !scope->has_go && !scope->has_python) ||
        cbm_gbuf_find_by_label(gb, "Method", &methods, &count) != 0) {
        return;
    }
    int links = 0;
    for (int i = 0; i < count; i++) {
        const cbm_gbuf_node_t *method = methods[i];
        const char *dot = method->qualified_name ? strrchr(method->qualified_name, '.') : NULL;
        char owner[CBM_SZ_2K];
        char serves[CBM_SZ_2K];
        bool exported = is_go_file(method->file_path) && method->name &&
                        isupper((unsigned char)method->name[0]);
        if (!dot || !method->name || !(exported || is_python_file(method->file_path)) ||
            !route_scope_has(scope, method->file_path) ||
            (size_t)(dot - method->qualified_name) >= sizeof(owner)) {
            continue;
        }
        snprintf(owner, sizeof(owner), "%.*s", (int)(dot - method->qualified_name),
                 method->qualified_name);
        const cbm_gbuf_node_t *server = cbm_gbuf_find_by_qn(gb, owner);
        if (server && server->file_path &&
            json_extract(server->properties_json, CBM_PROP_GRPC_SERVES, serves, sizeof(serves)) &&
            !cbm_is_test_path(method->file_path) &&
            !cbm_registry_test_double_path(method->file_path)) {
            links += grpc_link_method(gb, method, server, serves);
        }
    }
    if (links > 0) {
        char buf[CBM_SZ_16];
        snprintf(buf, sizeof(buf), "%d", links);
        cbm_log_info("pass.route_nodes.grpc_servers", "handles", buf);
    }
}

/* An rpc of a .proto file, in the list of those with its short key. */
typedef struct grpc_proto_rpc {
    const char *route_qn;
    const char *path;
    struct grpc_proto_rpc *next;
} grpc_proto_rpc_t;

static const char GRPC_MODULE_SUFFIX[] = "_pb2_grpc";
enum { GRPC_MODULE_SUFFIX_LEN = sizeof(GRPC_MODULE_SUFFIX) - 1 };

/* Split a module key: the module without its suffix, and the rest,
 * "<Service>/<Method>". False for any other key. */
static bool grpc_module_key_split(const char *route_qn, const char **module, size_t *len,
                                  const char **rest) {
    size_t prefix = strlen(CBM_GRPC_ROUTE_PREFIX);
    const char *slash = strrchr(route_qn, '/');
    if (!slash || strncmp(route_qn, CBM_GRPC_ROUTE_PREFIX, prefix) != 0) {
        return false;
    }
    const char *dot = slash;
    while (dot > route_qn && *dot != '.') {
        dot--;
    }
    *module = route_qn + prefix;
    if (dot <= *module || (size_t)(dot - *module) <= GRPC_MODULE_SUFFIX_LEN ||
        memcmp(dot - GRPC_MODULE_SUFFIX_LEN, GRPC_MODULE_SUFFIX, GRPC_MODULE_SUFFIX_LEN) != 0) {
        return false;
    }
    *len = (size_t)(dot - *module) - GRPC_MODULE_SUFFIX_LEN;
    *rest = dot + SKIP_ONE;
    return true;
}

bool cbm_grpc_module_key(const char *route_qn) {
    const char *module;
    const char *rest;
    size_t len;
    return grpc_module_key_split(route_qn, &module, &len, &rest);
}

/* Whether protoc makes the module `module` from the .proto of `rpc` (see
 * CBM_GRPC_VIA_PATH). It turns '/' into '.' and '-' into '_'. */
static bool grpc_module_fits(const char *module, size_t len, const grpc_proto_rpc_t *rpc) {
    size_t path_len = strlen(rpc->path);
    size_t extension = strlen(".proto");
    if (path_len <= extension || strcmp(rpc->path + path_len - extension, ".proto") != 0) {
        return false;
    }
    path_len -= extension;
    size_t same = 0; /* the common end, in whole names */
    for (size_t i = 1;; i++) {
        bool module_ends = i > len || module[len - i] == '.';
        bool path_ends = i > path_len || rpc->path[path_len - i] == '/';
        if (module_ends && path_ends) {
            same = i - SKIP_ONE;
        }
        if (i > len || i > path_len || module_ends != path_ends) {
            break;
        }
        char c = rpc->path[path_len - i];
        if (!module_ends && module[len - i] != (c == '-' ? '_' : c)) {
            break;
        }
    }
    if (same == len) {
        return true;
    }
    /* `package`, a dot and the file's own name */
    const char *package = rpc->route_qn + strlen(CBM_GRPC_ROUTE_PREFIX);
    const char *slash = strrchr(package, '/');
    const char *service = slash;
    while (service && service > package && *service != '.') {
        service--;
    }
    size_t package_len = service ? (size_t)(service - package) : 0;
    const char *name = module + len;
    while (name > module && name[-SKIP_ONE] != '.') {
        name--;
    }
    size_t own = package_len + SKIP_ONE + (size_t)(module + len - name);
    return package_len > 0 && own <= same && (own == len || module[len - own - SKIP_ONE] == '.') &&
           memcmp(module + len - own, package, package_len) == 0 &&
           module[len - own + package_len] == '.';
}

bool cbm_grpc_protos_add(cbm_grpc_protos_t *protos, const char *short_qn, const char *route_qn,
                         const char *proto_path) {
    if (!protos->by_short) {
        cbm_arena_init(&protos->arena);
        protos->by_short = cbm_ht_create(CBM_SZ_64);
        if (!protos->by_short) {
            cbm_arena_destroy(&protos->arena);
            return false;
        }
    }
    grpc_proto_rpc_t *first = cbm_ht_get(protos->by_short, short_qn);
    grpc_proto_rpc_t *rpc = cbm_arena_alloc(&protos->arena, sizeof(*rpc));
    const char *key = first ? cbm_ht_get_key(protos->by_short, short_qn)
                            : cbm_arena_strdup(&protos->arena, short_qn);
    if (!rpc || !key) {
        return false;
    }
    *rpc = (grpc_proto_rpc_t){.route_qn = cbm_arena_strdup(&protos->arena, route_qn),
                              .path = cbm_arena_strdup(&protos->arena, proto_path),
                              .next = first};
    cbm_ht_set(protos->by_short, key, rpc);
    return rpc->route_qn && rpc->path;
}

const char *cbm_grpc_protos_find(const cbm_grpc_protos_t *protos, const char *route_qn) {
    const char *module;
    const char *rest;
    size_t len;
    if (!protos->by_short || !grpc_module_key_split(route_qn, &module, &len, &rest)) {
        return NULL;
    }
    char key[CBM_ROUTE_QN_SIZE];
    snprintf(key, sizeof(key), CBM_GRPC_ROUTE_PREFIX "%s", rest);
    const char *found = NULL;
    for (const grpc_proto_rpc_t *rpc = cbm_ht_get(protos->by_short, key); rpc; rpc = rpc->next) {
        if (!grpc_module_fits(module, len, rpc)) {
            continue;
        }
        if (found && strcmp(found, rpc->route_qn) != 0) {
            return "";
        }
        found = rpc->route_qn; /* the same service in two files is one service */
    }
    return found;
}

void cbm_grpc_protos_free(cbm_grpc_protos_t *protos) {
    if (protos->by_short) {
        cbm_ht_free(protos->by_short);
        cbm_arena_destroy(&protos->arena);
    }
    protos->by_short = NULL;
}

void cbm_pipeline_unlink_grpc_short_routes(cbm_gbuf_t *gb) {
    const cbm_gbuf_edge_t **handles = NULL;
    int count = 0;
    if (!gb || cbm_gbuf_find_edges_by_type(gb, "HANDLES", &handles, &count) != 0 || count == 0) {
        return;
    }
    const cbm_gbuf_edge_t **drop = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)count * sizeof(*drop));
    int n = 0;
    for (int i = 0; drop && i < count; i++) {
        char via[CBM_SZ_32];
        if (json_extract(handles[i]->properties_json, "via", via, sizeof(via)) &&
            (strcmp(via, CBM_GRPC_VIA_NAME) == 0 || strcmp(via, CBM_GRPC_VIA_PATH) == 0)) {
            drop[n++] = handles[i];
        }
    }
    if (n > 0) {
        (void)cbm_gbuf_delete_edges(gb, drop, n);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, drop);
}

/* One rpc, the Route of its full key, and the short-key Route of its name. */
typedef struct {
    int64_t rpc;
    int64_t full_route;
    int64_t short_route;
} grpc_short_link_t;

static int grpc_short_link_cmp(const void *a, const void *b) {
    const grpc_short_link_t *x = a;
    const grpc_short_link_t *y = b;
    if (x->short_route != y->short_route) {
        return x->short_route < y->short_route ? -1 : 1;
    }
    return (x->full_route > y->full_route) - (x->full_route < y->full_route);
}

/* The HANDLES half of a module key: the edges on the service's own Route. */
static void link_grpc_module_route(cbm_gbuf_t *gb, int64_t route_id, const char *full_qn) {
    const cbm_gbuf_node_t *full = cbm_gbuf_find_by_qn(gb, full_qn);
    const cbm_gbuf_edge_t **handles = NULL;
    int count = 0;
    if (!full ||
        cbm_gbuf_find_edges_by_target_type(gb, full->id, "HANDLES", &handles, &count) != 0) {
        return;
    }
    int64_t *rpcs = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)(count + SKIP_ONE) * sizeof(*rpcs));
    for (int i = 0; rpcs && i < count; i++) {
        rpcs[i] = handles[i]->source_id; /* an insert may move the array */
    }
    for (int i = 0; rpcs && i < count; i++) {
        cbm_gbuf_insert_edge(gb, rpcs[i], route_id, "HANDLES",
                             "{\"via\":\"" CBM_GRPC_VIA_PATH "\"}");
    }
    cbm_free(CBM_MEM_CLASS_OTHER, rpcs);
}

/* Link the Routes that have a module key. */
static void link_grpc_module_routes(cbm_gbuf_t *gb) {
    const cbm_gbuf_node_t **routes = NULL;
    const cbm_gbuf_edge_t **handles = NULL;
    int route_count = 0;
    int count = 0;
    bool any = false;
    if (cbm_gbuf_find_by_label(gb, "Route", &routes, &route_count) != 0) {
        return;
    }
    for (int i = 0; !any && i < route_count; i++) {
        any = cbm_grpc_module_key(routes[i]->qualified_name);
    }
    if (!any || cbm_gbuf_find_edges_by_type(gb, "HANDLES", &handles, &count) != 0) {
        return;
    }
    cbm_grpc_protos_t protos = {0};
    bool ok = true;
    for (int i = 0; ok && i < count; i++) {
        char via[CBM_SZ_32];
        char key[CBM_ROUTE_QN_SIZE];
        const char *json = handles[i]->properties_json;
        const cbm_gbuf_node_t *rpc = cbm_gbuf_find_by_id(gb, handles[i]->source_id);
        const cbm_gbuf_node_t *route = cbm_gbuf_find_by_id(gb, handles[i]->target_id);
        if (rpc && rpc->file_path && route && json_extract(json, "via", via, sizeof(via)) &&
            strcmp(via, "proto_rpc") == 0 && json_extract(json, "short", key, sizeof(key))) {
            ok = cbm_grpc_protos_add(&protos, key, route->qualified_name, rpc->file_path);
        }
    }
    for (int i = 0; ok && i < route_count; i++) {
        const char *full = cbm_grpc_protos_find(&protos, routes[i]->qualified_name);
        if (full && full[0]) {
            link_grpc_module_route(gb, routes[i]->id, full);
        }
    }
    cbm_grpc_protos_free(&protos);
}

void cbm_pipeline_link_grpc_short_routes(cbm_gbuf_t *gb) {
    const cbm_gbuf_edge_t **handles = NULL;
    int count = 0;
    if (!gb || cbm_gbuf_find_edges_by_type(gb, "HANDLES", &handles, &count) != 0 || count == 0) {
        return;
    }
    grpc_short_link_t *links = cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)count * sizeof(*links));
    int n = 0;
    for (int i = 0; links && i < count; i++) {
        char key[CBM_ROUTE_QN_SIZE];
        if (!json_extract(handles[i]->properties_json, "short", key, sizeof(key))) {
            continue;
        }
        const cbm_gbuf_node_t *route = cbm_gbuf_find_by_qn(gb, key);
        if (route) {
            links[n++] = (grpc_short_link_t){.rpc = handles[i]->source_id,
                                             .full_route = handles[i]->target_id,
                                             .short_route = route->id};
        }
    }
    if (n > 0) {
        qsort(links, (size_t)n, sizeof(*links), grpc_short_link_cmp);
    }
    for (int i = 0, end = 0; i < n; i = end) {
        for (end = i; end < n && links[end].short_route == links[i].short_route; end++) {}
        if (links[i].full_route != links[end - 1].full_route) {
            continue; /* two services share the name: no link is certain */
        }
        for (int k = i; k < end; k++) {
            cbm_gbuf_insert_edge(gb, links[k].rpc, links[k].short_route, "HANDLES",
                                 "{\"via\":\"" CBM_GRPC_VIA_NAME "\"}");
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, links);
    link_grpc_module_routes(gb);
}

static void log_data_flow_stats(const char *event, const data_flow_stats_t *st) {
    if (st->flows > 0 || st->skipped > 0 || st->test_scoped > 0) {
        char buf1[CBM_SZ_16];
        char buf2[CBM_SZ_16];
        char buf3[CBM_SZ_16];
        snprintf(buf1, sizeof(buf1), "%d", st->flows);
        snprintf(buf2, sizeof(buf2), "%d", st->skipped);
        snprintf(buf3, sizeof(buf3), "%d", st->test_scoped);
        cbm_log_info(event, "created", buf1, "skipped_has_call", buf2, "skipped_test_scope", buf3);
    }
}

/* Phase 3: Create DATA_FLOWS edges by linking callers through Route to handlers. */
static void create_data_flows(cbm_gbuf_t *gb) {
    const cbm_gbuf_node_t **routes = NULL;
    int route_count = 0;
    if (cbm_gbuf_find_by_label(gb, "Route", &routes, &route_count) != 0 || route_count == 0) {
        return;
    }

    data_flow_stats_t st = {0};

    for (int ri = 0; ri < route_count; ri++) {
        create_route_data_flows(gb, routes[ri], &st, NULL);
    }
    log_data_flow_stats("pass.data_flows", &st);
}

/* Routes a full build makes only after phase 3, so it never pairs through
 * them: gRPC rpc Routes (phase 4) and ObjectScript ensemble Routes (the
 * ensemble pass). SvelteKit Routes share the call sites' QNs; only their
 * HANDLES are later (handles_seen_by_phase3). */
static bool route_made_after_phase3(const cbm_gbuf_node_t *route) {
    const char *qn = route->qualified_name ? route->qualified_name : "";
    return strncmp(qn, "__grpc__", SLEN("__grpc__")) == 0 ||
           strncmp(qn, "__route__ensemble__", SLEN("__route__ensemble__")) == 0;
}

/* Whether a caller or handler of `route` is in the scope, directly or behind
 * an INFRA_MAPS hop: only then can one of its pairs have an end there. */
static bool route_touched(const cbm_gbuf_t *gb, const cbm_gbuf_node_t *route, CBMHashTable *scope) {
    static const char *const in_types[] = {"HTTP_CALLS", "ASYNC_CALLS", "HANDLES"};
    for (size_t t = 0; t < sizeof(in_types) / sizeof(in_types[0]); t++) {
        const cbm_gbuf_edge_t **edges = NULL;
        int count = 0;
        cbm_gbuf_find_edges_by_target_type(gb, route->id, in_types[t], &edges, &count);
        for (int i = 0; i < count; i++) {
            if (flow_node_in_scope(gb, scope, edges[i]->source_id)) {
                return true;
            }
        }
    }
    const cbm_gbuf_edge_t **infra = NULL;
    int infra_count = 0;
    cbm_gbuf_find_edges_by_source_type(gb, route->id, "INFRA_MAPS", &infra, &infra_count);
    for (int i = 0; i < infra_count; i++) {
        const cbm_gbuf_edge_t **handles = NULL;
        int count = 0;
        cbm_gbuf_find_edges_by_target_type(gb, infra[i]->target_id, "HANDLES", &handles, &count);
        for (int k = 0; k < count; k++) {
            if (flow_node_in_scope(gb, scope, handles[k]->source_id)) {
                return true;
            }
        }
    }
    return false;
}

int cbm_pipeline_route_data_flows_scoped(cbm_gbuf_t *gb, const cbm_file_info_t *files,
                                         int file_count) {
    if (!gb || !files || file_count <= 0) {
        return 0; /* no re-parsed file: no pair can have an end in one */
    }
    CBMHashTable *scope = cbm_ht_create((uint32_t)file_count);
    if (!scope) {
        return CBM_NOT_FOUND;
    }
    for (int i = 0; i < file_count; i++) {
        if (files[i].rel_path) {
            cbm_ht_set(scope, files[i].rel_path, (void *)files[i].rel_path);
        }
    }
    data_flow_stats_t st = {0};
    const cbm_gbuf_node_t **routes = NULL;
    int route_count = 0;
    if (cbm_gbuf_find_by_label(gb, "Route", &routes, &route_count) == 0) {
        for (int ri = 0; ri < route_count; ri++) {
            if (!route_made_after_phase3(routes[ri]) && route_touched(gb, routes[ri], scope)) {
                create_route_data_flows(gb, routes[ri], &st, scope);
            }
        }
    }
    cbm_ht_free(scope);
    log_data_flow_stats("pass.data_flows_scoped", &st);
    return st.flows;
}

/* ── SvelteKit filesystem-based route extractor ──────────────────────
 *
 * SvelteKit derives REST endpoints and SSR loaders from the filesystem
 * layout under `src/routes/`. No `app.get(...)` style call exists for
 * pass_calls.c to pick up, so we walk File nodes and synthesise Route
 * nodes + HANDLES edges directly here.
 *
 * Recognised filenames (TypeScript and JavaScript variants):
 *
 *   +server.{ts,js}            → REST endpoints, exports GET/POST/...
 *   +page.server.{ts,js}       → SSR page server module: load + actions
 *   +layout.server.{ts,js}     → SSR layout server module: load
 *
 * Route path is derived from the directory chain under `routes/`:
 *
 *   apps/x/src/routes/foo/+server.ts        → /foo
 *   apps/x/src/routes/api/items/+server.ts  → /api/items
 *   apps/x/src/routes/(grp)/foo/+server.ts  → /foo            (group stripped)
 *   apps/x/src/routes/[slug]/+server.ts     → /:slug          (param rewrite)
 *   apps/x/src/routes/+server.ts            → /               (root)
 */

enum {
    SKR_PATH_BUF = 1024,
    SKR_NAME_BUF = 64,
};

/* Detect the SvelteKit kind of a file path. Returns 1 for +server,
 * 2 for +page.server, 3 for +layout.server; 0 if not a SvelteKit
 * server-side route file. */
static int sveltekit_file_kind(const char *file_path) {
    if (!file_path) {
        return 0;
    }
    /* The basename must match one of the three patterns. We also require
     * a "/routes/" segment somewhere in the path so we don't snag files
     * in unrelated directories that happen to be named "+server.ts". */
    if (!strstr(file_path, "/routes/")) {
        return 0;
    }
    const char *slash = strrchr(file_path, '/');
    const char *base = slash ? slash + 1 : file_path;
    if (strcmp(base, "+server.ts") == 0 || strcmp(base, "+server.js") == 0) {
        return 1;
    }
    if (strcmp(base, "+page.server.ts") == 0 || strcmp(base, "+page.server.js") == 0) {
        return 2;
    }
    if (strcmp(base, "+layout.server.ts") == 0 || strcmp(base, "+layout.server.js") == 0) {
        return 3;
    }
    return 0;
}

/* Compute the URL route path for a SvelteKit file path. Writes into
 * `out` (caller-provided buffer) and returns the buffer or NULL on
 * error. The leading "/" is always present; "/" is used for the root
 * route. Group segments wrapped in parentheses are stripped. Dynamic
 * params `[slug]` become `:slug`, and rest params `[...slug]` become
 * `*slug` so the result is recognisable as a path pattern. */
static const char *sveltekit_route_path(const char *file_path, char *out, int outsz) {
    if (!file_path || !out || outsz <= 1) {
        return NULL;
    }
    const char *routes_seg = strstr(file_path, "/routes/");
    if (!routes_seg) {
        return NULL;
    }
    /* Walk segment-by-segment between "/routes/" and the trailing "+...". */
    const char *p = routes_seg + strlen("/routes/");
    const char *last_slash = strrchr(file_path, '/');
    if (!last_slash || last_slash < p) {
        /* File is directly under /routes/ — root route. */
        out[0] = '/';
        out[1] = '\0';
        return out;
    }
    /* p points at first char after /routes/, last_slash points at the
     * slash before the +...filename. Iterate segments between them. */
    int pos = 0;
    out[pos] = '\0';
    while (p < last_slash) {
        const char *seg_end = strchr(p, '/');
        if (!seg_end || seg_end > last_slash) {
            seg_end = last_slash;
        }
        size_t seg_len = (size_t)(seg_end - p);
        if (seg_len > 0) {
            /* Group `(name)` — skip entirely. */
            if (p[0] == '(' && p[seg_len - 1] == ')') {
                p = seg_end + 1;
                continue;
            }
            /* Emit "/" then rewritten segment. */
            if (pos + 1 < outsz - 1) {
                out[pos++] = '/';
            }
            /* Dynamic param: `[slug]` → `:slug`, `[...slug]` → `*slug`. */
            if (seg_len >= 2 && p[0] == '[' && p[seg_len - 1] == ']') {
                const char *inner = p + 1;
                size_t inner_len = seg_len - 2;
                if (inner_len >= 3 && strncmp(inner, "...", 3) == 0) {
                    if (pos < outsz - 1) {
                        out[pos++] = '*';
                    }
                    inner += 3;
                    inner_len -= 3;
                } else {
                    if (pos < outsz - 1) {
                        out[pos++] = ':';
                    }
                }
                /* Strip an optional `=matcher` suffix after the param name. */
                size_t copy_len = inner_len;
                for (size_t i = 0; i < inner_len; i++) {
                    if (inner[i] == '=') {
                        copy_len = i;
                        break;
                    }
                }
                if ((int)copy_len > outsz - 1 - pos) {
                    copy_len = (size_t)(outsz - 1 - pos);
                }
                memcpy(out + pos, inner, copy_len);
                pos += (int)copy_len;
            } else {
                size_t copy_len = seg_len;
                if ((int)copy_len > outsz - 1 - pos) {
                    copy_len = (size_t)(outsz - 1 - pos);
                }
                memcpy(out + pos, p, copy_len);
                pos += (int)copy_len;
            }
            out[pos] = '\0';
        }
        p = seg_end + 1;
    }
    if (pos == 0) {
        out[pos++] = '/';
        out[pos] = '\0';
    }
    return out;
}

/* Returns the HTTP method string a function name maps to for a +server
 * file, or NULL if the function isn't a SvelteKit REST handler. The set
 * mirrors SvelteKit's documented HTTP verb exports. */
static const char *sveltekit_server_method(const char *name) {
    if (!name) {
        return NULL;
    }
    static const char *const verbs[] = {
        "GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD",
    };
    for (size_t i = 0; i < sizeof(verbs) / sizeof(verbs[0]); i++) {
        if (strcmp(name, verbs[i]) == 0) {
            return verbs[i];
        }
    }
    /* `fallback` catches any verb not explicitly exported. */
    if (strcmp(name, "fallback") == 0) {
        return "ANY";
    }
    return NULL;
}

typedef struct {
    cbm_gbuf_t *gb;
    int routes_created;
    int handles_created;
    int files_seen;
} sveltekit_ctx_t;

/* The properties of a SvelteKit handler's HANDLES edge: its QN, escaped as
 * every HANDLES edge's handler is. */
static void sveltekit_handles_props(char *out, size_t outsz, const cbm_gbuf_node_t *child,
                                    bool is_actions) {
    char esc_h[CBM_SZ_512];
    cbm_json_escape(esc_h, sizeof(esc_h),
                    child->qualified_name ? child->qualified_name : child->name);
    (void)snprintf(out, outsz, "{\"handler\":\"%s\",\"framework\":\"sveltekit\"%s}", esc_h,
                   is_actions ? ",\"via\":\"actions_object\"" : "");
}

/* Process one File node: if it matches a SvelteKit server-side file,
 * synthesise a Route node and HANDLES edges from any handler functions
 * (or actions Variable) defined in the file. */
static void sveltekit_file_visitor(const cbm_gbuf_node_t *node, void *userdata) {
    sveltekit_ctx_t *ctx = (sveltekit_ctx_t *)userdata;
    if (!node || !node->label || strcmp(node->label, "File") != 0) {
        return;
    }
    int kind = sveltekit_file_kind(node->file_path);
    if (kind == 0) {
        return;
    }
    ctx->files_seen++;

    char route_path[SKR_PATH_BUF];
    if (!sveltekit_route_path(node->file_path, route_path, sizeof(route_path))) {
        return;
    }

    /* Find every DEFINES edge from this file to a Function or Variable. */
    const cbm_gbuf_edge_t **edges = NULL;
    int edge_count = 0;
    if (cbm_gbuf_find_edges_by_source_type(ctx->gb, node->id, "DEFINES", &edges, &edge_count) !=
            0 ||
        edge_count == 0) {
        return;
    }

    for (int i = 0; i < edge_count; i++) {
        const cbm_gbuf_node_t *child = cbm_gbuf_find_by_id(ctx->gb, edges[i]->target_id);
        if (!child || !child->name || !child->label) {
            continue;
        }
        bool is_fn = strcmp(child->label, "Function") == 0;
        bool is_var = strcmp(child->label, "Variable") == 0;
        if (!is_fn && !is_var) {
            continue;
        }

        const char *method = NULL;
        bool is_actions = false;
        if (kind == 1) {
            method = sveltekit_server_method(child->name);
        } else if (kind == 2) {
            if (is_fn && strcmp(child->name, "load") == 0) {
                method = "LOAD";
            } else if (strcmp(child->name, "actions") == 0) {
                /* SvelteKit form actions: emit a single Route at this
                 * path with method=ACTIONS; finer-grained action names
                 * aren't exposed as top-level identifiers. */
                method = "ACTIONS";
                is_actions = is_var;
            }
        } else if (kind == 3) {
            if (is_fn && strcmp(child->name, "load") == 0) {
                method = "LOAD";
            }
        }
        /* The handler is the file's definition of that name: never a node
         * only typed rules reach (cbm.h CBM_PROP_TYPED_ONLY), such as a
         * function local to a method body. */
        if (!method || !cbm_gbuf_node_name_lookup(child)) {
            continue;
        }

        char route_qn[CBM_ROUTE_QN_SIZE];
        char cpath[CBM_SZ_256];
        snprintf(route_qn, sizeof(route_qn), "__route__%s__%s", method,
                 cbm_route_canon_path(route_path, cpath, sizeof(cpath)));
        char route_props[CBM_SZ_256];
        snprintf(route_props, sizeof(route_props),
                 "{\"method\":\"%s\",\"framework\":\"sveltekit\"}", method);
        int64_t route_id =
            cbm_gbuf_upsert_node(ctx->gb, "Route", route_path, route_qn, "", 0, 0, route_props);
        if (route_id == 0) {
            continue;
        }
        ctx->routes_created++;

        char hprops[CBM_SZ_1K]; /* must exceed escaped value + wrapper or snprintf cuts the
                                   closing brace */
        sveltekit_handles_props(hprops, sizeof(hprops), child, is_actions);
        cbm_gbuf_insert_edge(ctx->gb, child->id, route_id, "HANDLES", hprops);
        ctx->handles_created++;
    }
}

/* Scan the File nodes in scope for SvelteKit server modules and synthesise
 * Route + HANDLES nodes from the filesystem convention. */
static void create_sveltekit_routes(cbm_gbuf_t *gb, const route_scope_t *scope) {
    if (!gb || (scope && !scope->has_sveltekit)) {
        return;
    }
    sveltekit_ctx_t ctx = {.gb = gb, .routes_created = 0, .handles_created = 0, .files_seen = 0};
    if (!scope) {
        cbm_gbuf_foreach_node(gb, sveltekit_file_visitor, &ctx);
    } else {
        /* Only the scoped files' File nodes: an unchanged file's proxy in a
         * repair buffer carries no DEFINES edges, so visiting it would only
         * cost time. */
        const cbm_gbuf_node_t **file_nodes = NULL;
        int file_count = 0;
        if (cbm_gbuf_find_by_label(gb, "File", &file_nodes, &file_count) == 0) {
            for (int i = 0; i < file_count; i++) {
                if (route_scope_has(scope, file_nodes[i]->file_path)) {
                    sveltekit_file_visitor(file_nodes[i], &ctx);
                }
            }
        }
    }
    if (ctx.files_seen > 0) {
        char b1[CBM_SZ_16];
        char b2[CBM_SZ_16];
        char b3[CBM_SZ_16];
        snprintf(b1, sizeof(b1), "%d", ctx.files_seen);
        snprintf(b2, sizeof(b2), "%d", ctx.routes_created);
        snprintf(b3, sizeof(b3), "%d", ctx.handles_created);
        cbm_log_info("pass.sveltekit_routes", "files", b1, "routes", b2, "handles", b3);
    }
}

void cbm_pipeline_post_resolve_routes_all(cbm_gbuf_t *gb) {
    if (!gb) {
        return;
    }
    /* Phase 4: gRPC Route nodes from protobuf service definitions: Class nodes
     * from .proto files, their rpc methods by line range, one
     * __grpc__ServiceName/MethodName Route each; and the methods that serve
     * an rpc, as handlers of its Route.
     * Phase 5: filesystem-based SvelteKit routes (+server / +page.server /
     * +layout.server) -- no call-site equivalent for pass_calls.c to pick up,
     * so the File nodes are walked directly. */
    (void)create_grpc_routes(gb, NULL);
    create_grpc_handles(gb, NULL);
    cbm_pipeline_link_grpc_short_routes(gb);
    create_sveltekit_routes(gb, NULL);
}

int cbm_pipeline_post_resolve_routes(cbm_gbuf_t *gb, const cbm_file_info_t *files, int file_count) {
    if (!gb || !files || file_count <= 0) {
        return 0; /* no files: nothing to rebuild (an update that only deletes) */
    }
    route_scope_t scope = {0};
    for (int i = 0; i < file_count; i++) {
        const char *rel = files[i].rel_path;
        if (!rel) {
            continue;
        }
        if (strstr(rel, ".proto")) {
            scope.has_proto = true;
        }
        if (is_go_file(rel)) {
            scope.has_go = true;
        }
        if (is_python_file(rel)) {
            scope.has_python = true;
        }
        if (sveltekit_file_kind(rel) != 0) {
            scope.has_sveltekit = true;
        }
    }
    if (!scope.has_proto && !scope.has_go && !scope.has_python && !scope.has_sveltekit) {
        return 0; /* no file of these kinds: nothing to rebuild */
    }
    scope.paths = cbm_ht_create((uint32_t)file_count);
    if (!scope.paths) {
        return CBM_NOT_FOUND; /* fail over to a full rebuild, never drop routes */
    }
    for (int i = 0; i < file_count; i++) {
        if (files[i].rel_path) {
            cbm_ht_set(scope.paths, files[i].rel_path, (void *)files[i].rel_path);
        }
    }
    int rc = create_grpc_routes(gb, &scope);
    if (rc == 0) {
        create_grpc_handles(gb, &scope);
        create_sveltekit_routes(gb, &scope);
    }
    cbm_ht_free(scope.paths);
    return rc;
}

bool cbm_pipeline_declares_route(const char *edge_type, const char *edge_props,
                                 const char *source_props, const char *route_qn) {
    if (strcmp(edge_type, "CALLS") == 0) {
        return edge_props && strstr(edge_props, CBM_ROUTE_REGISTRATION_PROP);
    }
    /* A registration names its handler in a HANDLES edge too: only a handler
     * that makes the Route by itself declares it. */
    return strcmp(edge_type, "HANDLES") == 0 &&
           ((edge_props && strstr(edge_props, "\"framework\":\"sveltekit\"")) ||
            cbm_pipeline_decorates_route(source_props, route_qn));
}

const char *cbm_pipeline_pick_route_file(const char *a, const char *b) {
    if (!a || !a[0] || !b || !b[0]) {
        return a && a[0] ? a : b;
    }
    bool a_test = cbm_is_test_file_path(a);
    if (a_test != cbm_is_test_file_path(b)) {
        return a_test ? b : a;
    }
    return strcmp(a, b) <= 0 ? a : b;
}

void cbm_pipeline_attribute_routes(cbm_gbuf_t *gb) {
    static const char *const types[] = {"CALLS", "HANDLES"};
    const cbm_gbuf_node_t **routes = NULL;
    int route_count = 0;
    if (!gb || cbm_gbuf_find_by_label(gb, "Route", &routes, &route_count) != 0) {
        return;
    }
    for (int i = 0; i < route_count; i++) {
        const char *file = NULL;
        for (size_t t = 0; t < sizeof(types) / sizeof(types[0]); t++) {
            const cbm_gbuf_edge_t **edges = NULL;
            int count = 0;
            cbm_gbuf_find_edges_by_target_type(gb, routes[i]->id, types[t], &edges, &count);
            for (int e = 0; e < count; e++) {
                const cbm_gbuf_node_t *source = cbm_gbuf_find_by_id(gb, edges[e]->source_id);
                if (source && cbm_pipeline_declares_route(types[t], edges[e]->properties_json,
                                                          source->properties_json,
                                                          routes[i]->qualified_name)) {
                    file = cbm_pipeline_pick_route_file(file, source->file_path);
                }
            }
        }
        if (file && file[0]) {
            cbm_gbuf_set_file_path(gb, routes[i]->id, file);
        }
    }
}

/* Whether a file outside `purged` declares or calls the Route. */
static bool route_outlives(const cbm_gbuf_t *gb, const cbm_gbuf_node_t *route,
                           const CBMHashTable *purged) {
    static const char *const types[] = {"CALLS", "HANDLES", "HTTP_CALLS", "ASYNC_CALLS"};
    enum { DECLARING_TYPES = 2 };
    for (int t = 0; t < (int)(sizeof(types) / sizeof(types[0])); t++) {
        const cbm_gbuf_edge_t **edges = NULL;
        int count = 0;
        cbm_gbuf_find_edges_by_target_type(gb, route->id, types[t], &edges, &count);
        for (int e = 0; e < count; e++) {
            const cbm_gbuf_node_t *source = cbm_gbuf_find_by_id(gb, edges[e]->source_id);
            if (source && !(source->file_path && cbm_ht_has(purged, source->file_path)) &&
                (t >= DECLARING_TYPES ||
                 cbm_pipeline_declares_route(types[t], edges[e]->properties_json,
                                             source->properties_json, route->qualified_name))) {
                return true;
            }
        }
    }
    return false;
}

void cbm_pipeline_release_routes(cbm_gbuf_t *gb, const char *const *paths, int path_count) {
    const cbm_gbuf_node_t **routes = NULL;
    int route_count = 0;
    CBMHashTable *purged = cbm_ht_create((uint32_t)path_count);
    for (int i = 0; purged && i < path_count; i++) {
        cbm_ht_set(purged, paths[i], (void *)paths[i]);
    }
    if (purged && cbm_gbuf_find_by_label(gb, "Route", &routes, &route_count) == 0) {
        for (int i = 0; i < route_count; i++) {
            if (routes[i]->file_path && routes[i]->file_path[0] &&
                route_outlives(gb, routes[i], purged)) {
                cbm_gbuf_set_file_path(gb, routes[i]->id, "");
            }
        }
    }
    cbm_ht_free(purged);
}

void cbm_pipeline_create_route_nodes(cbm_gbuf_t *gb) {
    if (!gb) {
        return;
    }

    route_ctx_t ctx = {.gb = gb, .created = 0};
    cbm_gbuf_foreach_edge(gb, route_edge_visitor, &ctx);

    if (ctx.created > 0) {
        char buf[CBM_SZ_16];
        snprintf(buf, sizeof(buf), "%d", ctx.created);
        cbm_log_info("pass.route_nodes", "created", buf);
    }

    /* Phase 2a: ensure all functions with route_path have Route+HANDLES.
     * Handles incremental mode where unchanged files don't re-extract. */
    ensure_decorator_routes(gb);

    /* Phase 2b: connect prefix Routes to decorator handler Functions.
     * Must run BEFORE match_infra_routes so infra matching can find
     * HANDLES edges on prefix Routes for the bridge. */
    connect_prefix_to_decorators(gb);

    /* Phase 2b: match infra Routes to handler Routes by URL path */
    match_infra_routes(gb);

    /* Phase 3: create DATA_FLOWS edges through Routes */
    create_data_flows(gb);

    /* Phases 4 and 5, gRPC and SvelteKit Routes, are the post-resolve step's
     * routes slot: decided by each file alone, so the incremental repair runs
     * the same code for the files it re-parsed. They stay after phase 3, which
     * never pairs callers with them in a full build. */
    cbm_pipeline_post_resolve_routes_all(gb);

    /* Last, when every edge that declares a Route is there. */
    cbm_pipeline_attribute_routes(gb);
}
