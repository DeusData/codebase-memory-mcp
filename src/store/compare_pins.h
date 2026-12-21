#ifndef CBM_STORE_COMPARE_PINS_H
#define CBM_STORE_COMPARE_PINS_H

#include "store/store.h"

/* Store generations belong to the read snapshots, independently of the
 * projects' coverage timestamps. Request them only for a follow-up check. */
typedef struct {
    char base[64], target[64];
} cbm_compare_pins_t;

int cbm_store_compare_graphs_pinned(cbm_store_t *base_store, const char *base_project,
                                    cbm_store_t *target_store, const char *target_project,
                                    uint64_t scan_limit, cbm_graph_compare_cancel_fn cancel,
                                    cbm_graph_compare_node_fn on_node,
                                    cbm_graph_compare_edge_fn on_edge, void *context,
                                    cbm_graph_compare_result_t *out, cbm_compare_pins_t *pins);

#endif
