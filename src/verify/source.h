#ifndef CBM_VERIFY_SOURCE_H
#define CBM_VERIFY_SOURCE_H
#include "verify/api.h"
typedef struct {
    char *source;
    char *generation;
    int start_line;
    char file_digest[65];
    char store_generation[64];
    const char *status;
    const char *reason;
} hv_snapshot;
hv_snapshot hv_capture(cbm_store_t *store, const char *project, const char *file,
                       const char *symbol, const char *qn);
#endif
