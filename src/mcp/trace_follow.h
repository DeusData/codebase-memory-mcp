/* trace_follow.h -- trace_path with follow_projects: one path through the
 * stores of several linked projects. */
#ifndef CBM_TRACE_FOLLOW_H
#define CBM_TRACE_FOLLOW_H

#include "mcp/mcp.h"
#include "store/store.h"

#include <stdbool.h>
#include <stddef.h>

/* The default depth: one service is often four calls deep. */
enum { CBM_TRACE_FOLLOW_DEPTH = 10 };

typedef struct {
    const char *function;
    const char *direction; /* "outbound", "inbound" or "both" */
    int depth;             /* over the whole path */
    int limit;             /* rows to show */
    int max_rows;          /* rows to walk, in each direction */
    size_t budget;         /* bytes of the answer */
    bool include_tests;
    bool json;
} cbm_trace_follow_request_t;

/* NULL when the trace_path arguments go together with follow_projects, else
 * what to change. */
const char *cbm_trace_follow_refuses(const char *args, const char *mode);

/* The tool result; the traced functions are `roots`, nodes of `store`. The
 * caller frees it. */
char *cbm_trace_follow_answer(cbm_mcp_server_t *srv, cbm_store_t *store, const cbm_node_t *roots,
                              int root_count, const cbm_trace_follow_request_t *request);

#endif
