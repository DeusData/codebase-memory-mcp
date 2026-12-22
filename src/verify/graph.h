#ifndef CBM_VERIFY_GRAPH_H
#define CBM_VERIFY_GRAPH_H

#include "store/store.h"

/* Owned by one synchronous batch. Release before changing subjects, stores
 * or returning to the caller, including every failed publication. */
typedef struct {
    struct hv_projection_data *data;
    unsigned loads, reuses;
} hv_graph_batch;
bool hv_graph_release(hv_graph_batch *batch);
char *hv_graph_evaluate(cbm_store_t *store, const char *project, const char *args,
                        hv_graph_batch *batch);
char *hv_verify_member(cbm_store_t *store, const char *project, const char *args,
                       hv_graph_batch *batch);

/* Evaluate a rule over a complete, pinned projection or replay a certificate.
 * The caller uses cbm_free(CBM_MEM_CLASS_OTHER, result) and lends the store
 * for this call. No user source, initializers or SQL fragments are executed. */
char *hv_graph_check(cbm_store_t *store, const char *project, const char *args);

#endif
