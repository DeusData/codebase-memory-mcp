#ifndef CBM_VERIFY_SLICE_H
#define CBM_VERIFY_SLICE_H

#include "store/store.h"

/* Caller holds the transaction that pinned the exact, NUL-free file bytes.
 * An extracted model is a standalone claim only. Validate the entire returned
 * text with the requested language adapter before accepting it. On success
 * release *slice with cbm_free(CBM_MEM_CLASS_OTHER, *slice). */
bool hv_extract_model(cbm_store_t *store, const char *project, const char *file, const char *symbol,
                      const char *qn, const char *bytes, char **slice, int *start_line,
                      char *reason, size_t reason_size);

#endif
