#ifndef CBM_VERIFY_LEDGER_H
#define CBM_VERIFY_LEDGER_H
#include "store/store.h"

/* Read-only check of a bounded manifest and optional baseline without a file. */
char *hv_live_batch(cbm_store_t *store, const char *project, const char *manifest,
                    const char *baseline, const char *claim_id, const char **error);

char *hv_compare_revisions(cbm_store_t *base_store, const char *base_project, const char *base,
                           cbm_store_t *store, const char *project, const char *manifest,
                           int *exit_code);

/* Explicit CLI-only append. The caller must release the returned JSON with
 * cbm_free(CBM_MEM_CLASS_OTHER, result). No source bytes enter the ledger. */
char *hv_ledger_run(const char *path, const char *manifest, cbm_store_t *store, const char *project,
                    int *exit_code);
#endif
