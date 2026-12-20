#ifndef CBM_VERIFY_PROTOCOL_H
#define CBM_VERIFY_PROTOCOL_H

/* Check an explicit JSON protocol model. A non-NULL certificate selects
 * replay only. Release the JSON response with cbm_free(CBM_MEM_CLASS_OTHER,
 * response). The result is deliberately scoped to the supplied model. */
char *hv_protocol_check(const char *model, const char *certificate);

#endif
