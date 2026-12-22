/* Native V1 proof search. Input edges are sorted by (source, target). */
#include "verify/graph_internal.h"

#include "foundation/mem_core.h"
#include <string.h>

static hv_arc search_edge(const hv_projection *g, uint32_t i) {
    if (g->work)
        g->work->search_edges++;
    return g->arcs[i];
}

static void encode(char *dst, uint32_t value) {
    for (int i = HV_GRAPH_DIGITS - 1; i >= 0; --i) {
        dst[i] = "0123456789abcdef"[value & 15];
        value >>= 4;
    }
}

static char *path(const hv_projection *g, const uint32_t *pred, uint32_t start, uint32_t end) {
    uint32_t len = 0, v = end;
    do {
        if (len >= g->n || pred[v] >= g->m)
            return NULL;
        v = search_edge(g, pred[v]).src;
        ++len;
    } while (v != start);
    char *result = cbm_alloc(CBM_MEM_CLASS_OTHER, 2 + len * HV_GRAPH_DIGITS);
    if (!result)
        return NULL;
    result[0] = 'w';
    result[1 + len * HV_GRAPH_DIGITS] = '\0';
    v = end;
    while (len) {
        encode(result + 1 + (--len) * HV_GRAPH_DIGITS, pred[v]);
        v = search_edge(g, pred[v]).src;
    }
    return result;
}

static char *prove_direct(const hv_projection *g) {
    bool found = false;
    for (uint32_t i = 0; i < g->m; i++) {
        hv_arc e = search_edge(g, i);
        if (!hv_member(g, e.dst, HV_TO))
            continue;
        found = true;
        if (hv_member(g, e.src, HV_THROUGH))
            continue;
        char *witness = cbm_alloc(CBM_MEM_CLASS_OTHER, 2 + HV_GRAPH_DIGITS);
        if (!witness)
            return NULL;
        witness[0] = 'w';
        encode(witness + 1, i);
        witness[1 + HV_GRAPH_DIGITS] = '\0';
        return witness;
    }
    if (!found)
        return NULL;
    char *result = cbm_alloc(CBM_MEM_CLASS_OTHER, 2);
    if (result)
        memcpy(result, "d", 2);
    return result;
}

/* Initialize all sources at once. A source may be a target as well, but
 * only following an actual edge can make that target reachable. To recover
 * the witness, trace back to the first source after at least one edge. */
static char *source_path(const hv_projection *g, const uint32_t *pred, uint32_t target) {
    uint32_t v = target;
    for (uint32_t i = 0; i < g->n; i++) {
        if (pred[v] >= g->m)
            return NULL;
        v = search_edge(g, pred[v]).src;
        if (hv_member(g, v, HV_FROM))
            return path(g, pred, v, target);
    }
    return NULL;
}

static char *prove_closure(const hv_projection *g, const uint32_t *offset, uint32_t *pred,
                           uint32_t *queue) {
    for (uint32_t i = 0; i < g->n; i++)
        pred[i] = UINT32_MAX;
    uint32_t tail = 0;
    for (uint32_t i = 0; i < g->n; i++)
        if (hv_member(g, i, HV_FROM))
            queue[tail++] = i;
    for (uint32_t head = 0; head < tail; head++) {
        uint32_t u = queue[head];
        for (uint32_t i = offset[u]; i < offset[u + 1]; i++) {
            uint32_t v = search_edge(g, i).dst;
            if ((g->rule == HV_VIA && hv_member(g, v, HV_THROUGH)) || pred[v] != UINT32_MAX)
                continue;
            pred[v] = i;
            if (hv_member(g, v, HV_TO))
                return source_path(g, pred, v);
            if (!hv_member(g, v, HV_FROM))
                queue[tail++] = v;
        }
    }
    char *marks = cbm_alloc(CBM_MEM_CLASS_OTHER, g->n + 2);
    if (!marks)
        return NULL;
    marks[0] = 'c';
    for (uint32_t i = 0; i < g->n; i++)
        marks[1 + i] = (pred[i] == UINT32_MAX ? '0' : '1');
    marks[g->n + 1] = '\0';
    return marks;
}

/* Every vertex left by Kahn has a predecessor in the residue. Walking n
 * such edges puts us inside a cycle, even if we started downstream of it. */
static char *cycle(const hv_projection *g, const uint32_t *degree, uint32_t *pred) {
    uint32_t v = UINT32_MAX;
    for (uint32_t i = 0; i < g->m; i++) {
        hv_arc edge = search_edge(g, i);
        if (degree[edge.src] && degree[edge.dst]) {
            pred[edge.dst] = i;
            v = edge.dst;
        }
    }
    if (v == UINT32_MAX)
        return NULL;
    for (uint32_t i = 0; i < g->n; i++)
        v = search_edge(g, pred[v]).src;
    return path(g, pred, v, v);
}

static char *prove_acyclic(const hv_projection *g, const uint32_t *offset, uint32_t *degree,
                           uint32_t *queue) {
    for (uint32_t i = 0; i < g->m; i++)
        degree[search_edge(g, i).dst]++;
    uint32_t tail = 0;
    for (uint32_t i = 0; i < g->n; i++)
        if (!degree[i])
            queue[tail++] = i;
    for (uint32_t head = 0; head < tail; head++) {
        uint32_t u = queue[head];
        for (uint32_t i = offset[u]; i < offset[u + 1]; i++) {
            uint32_t v = search_edge(g, i).dst;
            if (!--degree[v])
                queue[tail++] = v;
        }
    }
    if (tail < g->n)
        return cycle(g, degree, queue);
    char *ranks = cbm_alloc(CBM_MEM_CLASS_OTHER, 2 + g->n * HV_GRAPH_DIGITS);
    if (!ranks)
        return NULL;
    ranks[0] = 'r';
    for (uint32_t i = 0; i < tail; i++)
        encode(ranks + 1 + queue[i] * HV_GRAPH_DIGITS, i);
    ranks[1 + g->n * HV_GRAPH_DIGITS] = '\0';
    return ranks;
}

/* A scoped wrapper proof must also demonstrate a nonempty connection in
 * the unreduced graph. The additional trace has the same wire format as a
 * path refutation and must independently replay against this projection. */
static char *require_connection(const hv_projection *g, const uint32_t *offset, uint32_t *pred,
                                uint32_t *queue, char *closure) {
    hv_projection all = *g;
    all.rule = HV_NO_PATH;
    char *trace = prove_closure(&all, offset, pred, queue);
    char *result = NULL;
    if (trace && trace[0] == 'w') {
        size_t len = strlen(trace) + 1;
        result = cbm_alloc(CBM_MEM_CLASS_OTHER, g->n + 1 + len);
        if (result) {
            memcpy(result, closure, g->n + 1);
            memcpy(result + g->n + 1, trace, len);
        }
    } else if (trace && g->work)
        g->work->no_connection = true;
    cbm_free(CBM_MEM_CLASS_OTHER, trace);
    cbm_free(CBM_MEM_CLASS_OTHER, closure);
    return result;
}

char *hv_graph_derive(const hv_projection *g) {
    if (g->rule == HV_DIRECT)
        return prove_direct(g);
    uint32_t *offset = cbm_calloc(CBM_MEM_CLASS_OTHER, (g->n + 1) * sizeof(*offset));
    uint32_t *scratch = cbm_calloc(CBM_MEM_CLASS_OTHER, (g->n) * sizeof(*scratch));
    uint32_t *queue = cbm_alloc(CBM_MEM_CLASS_OTHER, g->n * sizeof(*queue));
    char *proof = NULL;
    if (offset && scratch && queue) {
        for (uint32_t i = 0; i < g->m; i++)
            offset[search_edge(g, i).src + 1]++;
        for (uint32_t i = 1; i <= g->n; i++)
            offset[i] += offset[i - 1];
        proof = g->rule == HV_ACYCLIC ? prove_acyclic(g, offset, scratch, queue)
                                      : prove_closure(g, offset, scratch, queue);
        if (g->roles && g->rule == HV_VIA && proof && proof[0] == 'c')
            proof = require_connection(g, offset, scratch, queue, proof);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, offset);
    cbm_free(CBM_MEM_CLASS_OTHER, scratch);
    cbm_free(CBM_MEM_CLASS_OTHER, queue);
    return proof;
}
