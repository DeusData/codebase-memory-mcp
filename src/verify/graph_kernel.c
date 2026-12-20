/* Native V5 graph checker. The checker only needs the immutable projection,
 * never the producer's queue, adjacency offsets, parents, or traversal order. */
#include "verify/graph_internal.h"
#include "foundation/mem_core.h"
#include <string.h>

static hv_arc checked_edge(const hv_projection *g, uint32_t i) {
    if (g->work)
        g->work->checker_edges++;
    return g->arcs[i];
}

/* Each index occupies exactly six lowercase hex characters (24 bits). */
static uint32_t decode(const char *p) {
    uint32_t x = 0;
    for (int i = 0; i < HV_GRAPH_DIGITS; ++i) {
        char c = p[i];
        x <<= 4;
        if (c >= '0' && c <= '9')
            x += (uint32_t)(c - '0');
        else if (c >= 'a' && c <= 'f')
            x += (uint32_t)(c - 'a') + 10;
        else
            return UINT32_MAX;
    }
    return x;
}

static bool witness(const hv_projection *g, const char *p, hv_graph_evidence *ev);

/* Every nonempty path starts with an edge out of a source. Its endpoint
 * must be marked, and marks must be closed under all remaining edges.
 * This permits overlapping source and target sets without counting the
 * empty path as a cycle. */
static bool closure(const hv_projection *g, const char *marks) {
    bool guarded = g->rule == HV_VIA && g->roles;
    size_t size = strlen(marks);
    if ((g->rule != HV_NO_PATH && g->rule != HV_VIA) ||
        (guarded ? size <= g->n || marks[g->n] != 'w' : size != g->n))
        return false;
    for (uint32_t i = 0; i < g->n; i++) {
        if (marks[i] != '0' && marks[i] != '1')
            return false;
        if (marks[i] == '1' && hv_member(g, i, HV_TO))
            return false;
    }
    for (uint32_t i = 0; i < g->m; i++) {
        hv_arc e = checked_edge(g, i);
        if (g->rule == HV_VIA &&
            (hv_member(g, e.src, HV_THROUGH) || hv_member(g, e.dst, HV_THROUGH)))
            continue;
        if ((hv_member(g, e.src, HV_FROM) || marks[e.src] == '1') && marks[e.dst] != '1')
            return false;
    }
    if (guarded) {
        /* Prove that the wrapper rule has a path to constrain. The earlier
         * closure ensures every such path must meet the wrapper set. */
        hv_projection all = *g;
        all.rule = HV_NO_PATH;
        hv_graph_evidence trace = {0};
        bool valid = witness(&all, marks + g->n + 1, &trace);
        cbm_free(CBM_MEM_CLASS_OTHER, trace.path);
        return valid;
    }
    return true;
}

/* Strict increase on every edge precludes a directed cycle. There is no
 * need for ranks on incomparable vertices to be distinct. */
static bool ranks(const hv_projection *g, const char *p) {
    if (g->rule != HV_ACYCLIC || strlen(p) != (size_t)g->n * HV_GRAPH_DIGITS)
        return false;
    for (uint32_t i = 0; i < g->n; i++)
        if (decode(p + i * HV_GRAPH_DIGITS) >= g->n)
            return false;
    for (uint32_t i = 0; i < g->m; i++) {
        hv_arc e = checked_edge(g, i);
        if (decode(p + e.src * HV_GRAPH_DIGITS) >= decode(p + e.dst * HV_GRAPH_DIGITS))
            return false;
    }
    return true;
}

static bool direct(const hv_projection *g) {
    if (g->rule != HV_DIRECT)
        return false;
    /* Check coverage independently of the selector resolver. In singleton
     * mode one matching edge suffices, with no scratch storage. */
    uint8_t *incoming = g->roles ? cbm_calloc(CBM_MEM_CLASS_OTHER, g->n) : NULL;
    if (g->roles && !incoming)
        return false;
    bool seen = false;
    for (uint32_t i = 0; i < g->m; i++) {
        hv_arc e = checked_edge(g, i);
        if (!hv_member(g, e.dst, HV_TO))
            continue;
        if (!hv_member(g, e.src, HV_THROUGH)) {
            seen = false;
            break;
        }
        seen = true;
        if (incoming)
            incoming[e.dst] = 1;
    }
    if (incoming && seen) {
        for (uint32_t v = 0; v < g->n; v++) {
            if (hv_member(g, v, HV_TO) && !incoming[v]) {
                seen = false;
                break;
            }
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, incoming);
    return seen;
}

static bool endpoints(const hv_projection *g, uint32_t start, uint32_t end, uint32_t count) {
    switch (g->rule) {
    case HV_ACYCLIC:
        return start == end;
    case HV_DIRECT:
        return count == 1 && hv_member(g, end, HV_TO) && !hv_member(g, start, HV_THROUGH);
    case HV_VIA:
    case HV_NO_PATH:
        return hv_member(g, start, HV_FROM) && hv_member(g, end, HV_TO);
    }
    return false;
}

static bool witness(const hv_projection *g, const char *p, hv_graph_evidence *ev) {
    size_t size = strlen(p);
    if (!size || size % HV_GRAPH_DIGITS != 0 || size / HV_GRAPH_DIGITS > g->n)
        return false;
    uint32_t count = (uint32_t)(size / HV_GRAPH_DIGITS);
    uint32_t *path = cbm_alloc(CBM_MEM_CLASS_OTHER, (count + 1) * sizeof(*path));
    if (!path)
        return false;
    for (uint32_t i = 0; i < count; i++) {
        uint32_t id = decode(p + i * HV_GRAPH_DIGITS);
        if (id >= g->m)
            goto invalid;
        hv_arc e = checked_edge(g, id);
        if (i && path[i] != e.src)
            goto invalid;
        if (g->rule == HV_VIA &&
            (hv_member(g, e.src, HV_THROUGH) || hv_member(g, e.dst, HV_THROUGH)))
            goto invalid;
        path[i] = e.src;
        path[i + 1] = e.dst;
    }
    if (!endpoints(g, path[0], path[count], count))
        goto invalid;
    ev->path = path;
    ev->path_len = count + 1;
    return true;
invalid:
    cbm_free(CBM_MEM_CLASS_OTHER, path);
    return false;
}

bool hv_graph_recheck(const hv_projection *g, const char *proof, hv_graph_evidence *ev) {
    *ev = (hv_graph_evidence){0};
    if (!proof || !*proof || !g->n || !g->m || g->n > HV_GRAPH_NODES || g->m > HV_GRAPH_EDGES)
        return false;
    switch (*proof) {
    case 'c':
        return closure(g, proof + 1);
    case 'r':
        return ranks(g, proof + 1);
    case 'd':
        return !proof[1] && direct(g);
    case 'w':
        return witness(g, proof + 1, ev);
    default:
        return false;
    }
}
