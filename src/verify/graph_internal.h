#ifndef CBM_VERIFY_GRAPH_INTERNAL_H
#define CBM_VERIFY_GRAPH_INTERNAL_H

#include <stdint.h>
#include <stdbool.h>

/* The input reader constructs a dense, immutable projection. All vertex
 * indices are below n; all edges, including parallel edges, are retained. */
typedef struct {
    uint32_t src, dst;
} hv_arc;

typedef enum { HV_NO_PATH, HV_VIA, HV_ACYCLIC, HV_DIRECT } hv_graph_rule;

typedef struct {
    hv_graph_rule rule;
    uint32_t from, to, via;
    uint32_t n, m;
    hv_arc *arcs;
} hv_projection;

enum {
    HV_GRAPH_NODES = 1000000,
    HV_GRAPH_EDGES = 4000000,
    HV_GRAPH_DIGITS = 6, /* hex digits per dense edge index or rank */
};

/* A NULL-terminated string with a rule-specific derivation. The independent
 * checker below always validates the producer's output, even on a fresh run. */
char *hv_graph_derive(const hv_projection *g);

typedef struct {
    uint32_t *path; /* caller frees. Nonempty for checked counterexamples only */
    uint32_t path_len;
} hv_graph_evidence;
bool hv_graph_recheck(const hv_projection *g, const char *proof, hv_graph_evidence *evidence);

#endif
