#ifndef CBM_VERIFY_BOUNDS_H
#define CBM_VERIFY_BOUNDS_H

#include "vir.h"
#include <yyjson/yyjson.h>

/* Attach advisory interval analysis and structural immediate dominators.
 * This never decides a claim. On failure it leaves the destination unchanged. */
bool hv_describe_flow(const hv_program *p, const hv_contract *c, yyjson_mut_doc *d,
                      yyjson_mut_val *o);

#endif
