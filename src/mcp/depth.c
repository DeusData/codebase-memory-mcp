#include "mcp/mcp_internal.h"

/* Keep the bound on the sampled value independent of logging and configuration. */
int cbm_mcp_bounded_depth(int depth, int cap) {
    return depth > cap ? cap : depth;
}
