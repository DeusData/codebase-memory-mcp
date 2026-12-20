#ifndef CBM_VERIFY_API_H
#define CBM_VERIFY_API_H
#include "store/store.h"

enum { HV_SOURCE_BYTES = 65536, HV_PUBLIC_CERT_BYTES = 1024 * 1024 };
/* Result is a JSON object owned by CBM_MEM_CLASS_OTHER. No implicit cache writes. */
char *cbm_verify(cbm_store_t *store, const char *project, const char *args);
int cbm_verify_batch_cli(int argc, char **argv);
int cbm_verify_exit_status(const char *mcp_result);

#endif
