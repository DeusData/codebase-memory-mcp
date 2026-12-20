#ifndef CBM_VERIFY_GRAPH_H
#define CBM_VERIFY_GRAPH_H

#include "store/store.h"

/* Evaluate a rule over a complete, pinned projection or replay a certificate.
 * The caller uses cbm_free(CBM_MEM_CLASS_OTHER, result) and lends the store
 * for this call. No user source, initializers or SQL fragments are executed. */
char *hv_graph_check(cbm_store_t *store, const char *project, const char *args);

#endif
