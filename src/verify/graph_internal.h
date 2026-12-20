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

typedef enum { HV_FROM = 1u, HV_TO = 2u, HV_THROUGH = 4u, HV_EXCLUDE = 8u } hv_role;

typedef struct {
    uint64_t selector_checks, search_edges, checker_edges;
    bool no_connection;
} hv_graph_work;

typedef struct {
    hv_graph_rule rule;
    uint32_t from, to, via;
    uint32_t n, m;
    hv_arc *arcs;
    const uint8_t *roles;
    hv_graph_work *work;
} hv_projection;

/* Legacy singleton claims use the original fields. Scoped claims map each
 * dense vertex to a bit set. Source and target sets may overlap; disjoint
 * wrapper and exclusion checks happen when freezing the projection. */
static inline bool hv_member(const hv_projection *g, uint32_t v, hv_role role) {
    if (g->roles)
        return (g->roles[v] & role) != 0;
    switch (role) {
    case HV_FROM:
        return v == g->from;
    case HV_TO:
        return v == g->to;
    case HV_THROUGH:
        return v == g->via;
    default:
        return false;
    }
}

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
