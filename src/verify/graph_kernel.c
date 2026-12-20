/* Native V5 graph checker. The checker only needs the immutable projection,
 * never the producer's queue, adjacency offsets, parents, or traversal order. */
#include "verify/graph_internal.h"
#include "foundation/mem_core.h"
#include <string.h>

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

/* Every nonempty path starts with an edge out of 'from'. Its endpoint
 * must be marked, and all marks must be closed under all remaining edges.
 * This handles from == to without counting the empty path as a cycle. */
static bool closure(const hv_projection *g, const char *marks) {
    if ((g->rule != HV_NO_PATH && g->rule != HV_VIA) || strlen(marks) != g->n ||
        marks[g->to] != '0')
        return false;
    for (uint32_t i = 0; i < g->n; i++)
        if (marks[i] != '0' && marks[i] != '1')
            return false;
    for (uint32_t i = 0; i < g->m; i++) {
        hv_arc e = g->arcs[i];
        if (g->rule == HV_VIA && (e.src == g->via || e.dst == g->via))
            continue;
        if ((e.src == g->from || marks[e.src] == '1') && marks[e.dst] != '1')
            return false;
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
        hv_arc e = g->arcs[i];
        if (decode(p + e.src * HV_GRAPH_DIGITS) >= decode(p + e.dst * HV_GRAPH_DIGITS))
            return false;
    }
    return true;
}

static bool direct(const hv_projection *g) {
    if (g->rule != HV_DIRECT)
        return false;
    bool seen = false;
    for (uint32_t i = 0; i < g->m; i++) {
        hv_arc e = g->arcs[i];
        if (e.dst != g->to)
            continue;
        if (e.src != g->via)
            return false;
        seen = true;
    }
    return seen;
}

static bool endpoints(const hv_projection *g, uint32_t start, uint32_t end, uint32_t count) {
    switch (g->rule) {
    case HV_ACYCLIC:
        return start == end;
    case HV_DIRECT:
        return count == 1 && end == g->to && start != g->via;
    case HV_VIA:
    case HV_NO_PATH:
        return start == g->from && end == g->to;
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
        hv_arc e = g->arcs[id];
        if (i && path[i] != e.src)
            goto invalid;
        if (g->rule == HV_VIA && (e.src == g->via || e.dst == g->via))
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
