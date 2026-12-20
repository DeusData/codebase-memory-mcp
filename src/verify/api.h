#ifndef CBM_VERIFY_API_H
#define CBM_VERIFY_API_H
#include "store/store.h"

/* Keep MCP discovery and the service's capabilities response in sync. */
#ifdef CBM_VERIFY_REPLAY_ONLY
#define CBM_VERIFY_ACTIONS_JSON "[\"capabilities\",\"replay\",\"explain\"]"
#else
#define CBM_VERIFY_ACTIONS_JSON "[\"capabilities\",\"check\",\"replay\",\"explain\",\"compare\"]"
#endif

enum { HV_SOURCE_BYTES = 65536, HV_PUBLIC_CERT_BYTES = 1024 * 1024 };
/* Result is a JSON object owned by CBM_MEM_CLASS_OTHER. No implicit cache writes. */
char *cbm_verify(cbm_store_t *store, const char *project, const char *args);
int cbm_verify_batch_cli(int argc, char **argv);
int cbm_verify_exit_status(const char *mcp_result);

#endif
