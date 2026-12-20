#ifndef CBM_VERIFY_REFINE_H
#define CBM_VERIFY_REFINE_H
#include "document.h"
#include <yyjson/yyjson.h>

/* Check substitution of the candidate specification for the old one.
 * A countermodel here concerns contracts, not concrete execution. */
const char *hv_refine(const hv_document *base, const hv_document *candidate, const char *cert,
                      yyjson_mut_doc *d, yyjson_mut_val *o);
#endif
