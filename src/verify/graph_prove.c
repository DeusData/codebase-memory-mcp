/* Native V1 proof search. Input edges are sorted by (source, target). */
#include "verify/graph_internal.h"

#include "foundation/mem_core.h"
#include <string.h>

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
        v = g->arcs[pred[v]].src;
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
        v = g->arcs[pred[v]].src;
    }
    return result;
}

static char *prove_direct(const hv_projection *g) {
    bool found = false;
    for (uint32_t i = 0; i < g->m; i++) {
        hv_arc e = g->arcs[i];
        if (e.dst != g->to)
            continue;
        found = true;
        if (e.src == g->via)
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

/* Initially the queue contains the source but its predecessor is empty.
 * Record return edges to the source so cycles have positive length. */
static char *prove_closure(const hv_projection *g, const uint32_t *offset, uint32_t *pred,
                           uint32_t *queue) {
    for (uint32_t i = 0; i < g->n; i++)
        pred[i] = UINT32_MAX;
    uint32_t tail = 0;
    queue[tail++] = g->from;
    for (uint32_t head = 0; head < tail; head++) {
        uint32_t u = queue[head];
        for (uint32_t i = offset[u]; i < offset[u + 1]; i++) {
            uint32_t v = g->arcs[i].dst;
            if ((g->rule == HV_VIA && v == g->via) || pred[v] != UINT32_MAX)
                continue;
            pred[v] = i;
            if (v == g->to)
                return path(g, pred, g->from, v);
            if (v != g->from)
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
        hv_arc edge = g->arcs[i];
        if (degree[edge.src] && degree[edge.dst]) {
            pred[edge.dst] = i;
            v = edge.dst;
        }
    }
    if (v == UINT32_MAX)
        return NULL;
    for (uint32_t i = 0; i < g->n; i++)
        v = g->arcs[pred[v]].src;
    return path(g, pred, v, v);
}

static char *prove_acyclic(const hv_projection *g, const uint32_t *offset, uint32_t *degree,
                           uint32_t *queue) {
    for (uint32_t i = 0; i < g->m; i++)
        degree[g->arcs[i].dst]++;
    uint32_t tail = 0;
    for (uint32_t i = 0; i < g->n; i++)
        if (!degree[i])
            queue[tail++] = i;
    for (uint32_t head = 0; head < tail; head++) {
        uint32_t u = queue[head];
        for (uint32_t i = offset[u]; i < offset[u + 1]; i++) {
            uint32_t v = g->arcs[i].dst;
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

char *hv_graph_derive(const hv_projection *g) {
    if (g->rule == HV_DIRECT)
        return prove_direct(g);
    uint32_t *offset = cbm_calloc(CBM_MEM_CLASS_OTHER, (g->n + 1) * sizeof(*offset));
    uint32_t *scratch = cbm_calloc(CBM_MEM_CLASS_OTHER, (g->n) * sizeof(*scratch));
    uint32_t *queue = cbm_alloc(CBM_MEM_CLASS_OTHER, g->n * sizeof(*queue));
    char *proof = NULL;
    if (offset && scratch && queue) {
        for (uint32_t i = 0; i < g->m; i++)
            offset[g->arcs[i].src + 1]++;
        for (uint32_t i = 1; i <= g->n; i++)
            offset[i] += offset[i - 1];
        proof = g->rule == HV_ACYCLIC ? prove_acyclic(g, offset, scratch, queue)
                                      : prove_closure(g, offset, scratch, queue);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, offset);
    cbm_free(CBM_MEM_CLASS_OTHER, scratch);
    cbm_free(CBM_MEM_CLASS_OTHER, queue);
    return proof;
}
